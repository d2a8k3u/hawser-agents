import { test, type TestContext, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as nextTurn, setTimeout as sleep } from "node:timers/promises";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import type { AgentOptions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import { AgentMismatch, MemoryIdExists, MemoryUnavailable, RunCancelled, StoreUnavailable } from "../src/errors.ts";
import {
  Memory,
  type DeleteOptions,
  type Embed,
  type MemoryFilter,
  type MemoryHit,
  type MemoryPort,
  type MemoryRow,
  type WriteOptions,
} from "../src/memory.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresMemory } from "../src/stores/postgres-memory.ts";
import type { Store } from "../src/stores/store.ts";
import { fake, openaiAt, openaiReply, openaiToolContents, type Call } from "./agent-helpers.ts";
import type { FakeProvider, FakeReply } from "./fake-provider.ts";
import { ExactMemory } from "./memory-port.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { logCapture, spanCapture } from "./telemetry.ts";

const TENANT = "tenant-a";
const OTHER_TENANT = "tenant-b";
const MEMORY_NAME = "facts";
const NAMESPACE = "notes";
const DIMENSIONS = 4;
const WIDER_DIMENSIONS = 8;
const FAST_TIMEOUT_S = 0.1;
const CANARY = "canary-7f3a9c2e51d84b06";
const MAX_ITEMS = 100;
const TEXT_MAX_BYTES = 16 * 1024;
const MEMORY_TOOLS = ["memory_write", "memory_search"] as const;
const NEVER: Promise<never> = new Promise(() => {});

type PortCalls = { write: number; search: number; delete: number; readonly writes: WriteOptions[] };

class CountingPort implements MemoryPort {
  readonly calls: PortCalls = { write: 0, search: 0, delete: 0, writes: [] };
  readonly #inner: MemoryPort;

  constructor(inner: MemoryPort = new ExactMemory()) {
    this.#inner = inner;
  }

  write(tenant: string, namespace: string, items: readonly MemoryRow[], options: WriteOptions): Promise<string[]> {
    this.calls.write += 1;
    this.calls.writes.push(options);
    return this.#inner.write(tenant, namespace, items, options);
  }

  search(
    tenant: string,
    namespace: string,
    vector: readonly number[],
    k: number,
    filter: MemoryFilter | undefined,
  ): Promise<MemoryHit[]> {
    this.calls.search += 1;
    return this.#inner.search(tenant, namespace, vector, k, filter);
  }

  delete(tenant: string, namespace: string, options: DeleteOptions): Promise<number> {
    this.calls.delete += 1;
    return this.#inner.delete(tenant, namespace, options);
  }

  migrate(): ReturnType<MemoryPort["migrate"]> {
    return this.#inner.migrate();
  }
}

class EmbedderDown extends Error {
  static {
    this.prototype.name = "EmbedderDown";
  }
}

class AdapterDown extends Error {
  static {
    this.prototype.name = "AdapterDown";
  }
}

function vectorOf(text: string): number[] {
  const codes = [...text].map((character) => character.codePointAt(0) ?? 0);
  return [1, text.length, codes.reduce((sum, code) => sum + code, 0) % 97, codes.filter((code) => code % 2 === 0).length];
}

const embed: Embed = async (texts) => texts.map(vectorOf);

function memoryOf(adapter: MemoryPort, options: Partial<{ embed: Embed; timeoutS: number; namespace: string }> = {}) {
  return new Memory({ name: MEMORY_NAME, adapter, embed, namespace: NAMESPACE, ...options });
}

async function vectorPool(t: TestContext): Promise<pg.Pool> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    if (!pool.ended) {
      await pool.end();
    }
    await database.drop();
  });
  await pool.query("CREATE EXTENSION vector");
  return pool;
}

async function postgresMemory(pool: pg.Pool, dimensions = DIMENSIONS): Promise<PostgresMemory> {
  const memory = new PostgresMemory(pool, { dimensions });
  await memory.migrate();
  return memory;
}

type Stored = { readonly id: string; readonly tenant: string; readonly namespace: string; readonly text: string; readonly runId: string | null };

async function storedRows(pool: pg.Pool): Promise<Stored[]> {
  const { rows } = await pool.query<{ id: string; tenant: string; namespace: string; text: string; run_id: string | null }>(
    "SELECT id, tenant, namespace, text, run_id FROM hawser_agents_memory ORDER BY tenant, namespace, id",
  );
  return rows.map(({ id, tenant, namespace, text, run_id: runId }) => ({ id, tenant, namespace, text, runId }));
}

function calling(...calls: readonly Call[]): FakeReply {
  return openaiReply({ calls });
}

function answering(text: string): FakeReply {
  return openaiReply({ text });
}

function writing(...texts: readonly string[]): FakeReply {
  return calling({ name: "memory_write", arguments: { items: texts.map((text) => ({ text })) } });
}

function searching(query: string): FakeReply {
  return calling({ name: "memory_search", arguments: { query } });
}

type Wiring = Partial<AgentOptions> & { readonly memory: Memory; readonly store?: Store };

function memoryAgent(server: FakeProvider, options: Wiring): Agent {
  return new Agent({
    name: "assistant",
    model: "gpt-5.5",
    providers: openaiAt(server.url),
    permissions: { allow: MEMORY_TOOLS.map((tool) => ({ tool })) },
    ...options,
  });
}

function toolResults(server: FakeProvider): string[] {
  return server.requests.flatMap(openaiToolContents);
}

function lastToolOutput(server: FakeProvider): JsonObject {
  const last = toolResults(server).at(-1);
  assert.ok(last !== undefined, "no tool result reached the model");
  return JSON.parse(last) as JsonObject;
}

function errorResult(message: string): string {
  return JSON.stringify({ error: message });
}

function hitsOf(server: FakeProvider): MemoryHit[] {
  return lastToolOutput(server).hits as MemoryHit[];
}

function memoryWarnings(logs: readonly JsonObject[]): JsonObject[] {
  return logs.filter((message) => message.event === "memory_unavailable");
}

test("granted write then search", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  const server = await fake(t, {
    replies: [writing("likes green tea", "lives in Prague"), answering("noted"), searching("tea"), answering("found")],
  });
  const agent = memoryAgent(server, { memory });

  const writer = await agent.run("remember", { tenant: TENANT });
  const reader = await agent.run("recall", { tenant: TENANT });

  assert.equal(writer.status, "completed");
  assert.equal(reader.status, "completed");
  const rows = await storedRows(pool);
  assert.deepEqual(
    rows.map(({ tenant, namespace, text, runId }) => ({ tenant, namespace, text, runId })).sort((left, right) =>
      left.text.localeCompare(right.text),
    ),
    [
      { tenant: TENANT, namespace: NAMESPACE, text: "likes green tea", runId: writer.runId },
      { tenant: TENANT, namespace: NAMESPACE, text: "lives in Prague", runId: writer.runId },
    ],
  );
  const hits = hitsOf(server);
  assert.deepEqual(hits.map((hit) => hit.id).sort(), rows.map((row) => row.id).sort());
  assert.ok(hits.every((hit) => typeof hit.score === "number" && hit.score > -1 && hit.score <= 1));
});

test("ungranted → 0 adapter calls", async (t) => {
  const port = new CountingPort();
  const server = await fake(t, { replies: [writing("likes tea"), searching("tea"), answering("done")] });
  const agent = memoryAgent(server, { memory: memoryOf(port), permissions: undefined });

  const result = await agent.run("remember", { tenant: TENANT });

  assert.equal(result.status, "completed");
  assert.deepEqual([port.calls.write, port.calls.search, port.calls.delete], [0, 0, 0]);
  const lastRequest = server.requests.at(-1);
  assert.ok(lastRequest !== undefined);
  assert.deepEqual(openaiToolContents(lastRequest), [
    errorResult("Tool call not permitted"),
    errorResult("Tool call not permitted"),
  ]);
});

test("two users one tenant", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  const server = await fake(t, {
    replies: [writing("u1 likes tea"), answering("noted"), searching("u1 likes tea"), answering("found")],
  });
  const agent = memoryAgent(server, { memory });

  await agent.run("remember", { tenant: TENANT, memoryNamespace: "u1" });
  await agent.run("recall", { tenant: TENANT, memoryNamespace: "u2" });

  assert.deepEqual(
    (await storedRows(pool)).map(({ namespace }) => namespace),
    ["u1"],
  );
  assert.deepEqual(hitsOf(server), []);
});

test("two tenants identical text", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  const server = await fake(t, {
    replies: [writing("shared fact"), answering("noted"), writing("shared fact"), answering("noted"), searching("shared fact"), answering("found")],
  });
  const agent = memoryAgent(server, { memory });

  await agent.run("remember", { tenant: TENANT });
  await agent.run("remember", { tenant: OTHER_TENANT });
  await agent.run("recall", { tenant: OTHER_TENANT });

  const rows = await storedRows(pool);
  assert.deepEqual(
    rows.map(({ tenant }) => tenant),
    [TENANT, OTHER_TENANT],
  );
  const otherIds = rows.filter((row) => row.tenant === OTHER_TENANT).map((row) => row.id);
  assert.deepEqual(
    hitsOf(server).map((hit) => hit.id),
    otherIds,
  );
});

test("canary never reaches the adapter", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  const server = await fake(t, {
    replies: [
      calling({
        name: "memory_write",
        arguments: { items: [{ text: `the key is ${CANARY}`, metadata: { source: CANARY } }] },
      }),
      answering("noted"),
    ],
  });
  const agent = memoryAgent(server, { memory, secrets: { vault: CANARY } });

  const result = await agent.run("remember", { tenant: TENANT });

  assert.equal(result.status, "completed");
  const { rows } = await pool.query<{ text: string; metadata: string }>(
    "SELECT text, metadata::text AS metadata FROM hawser_agents_memory",
  );
  assert.equal(rows.length, 1);
  assert.ok(!JSON.stringify(rows).includes(CANARY), JSON.stringify(rows));
});

type Fault = {
  readonly name: string;
  readonly options: TestOptions;
  readonly memory: (t: TestContext) => Promise<Memory>;
  readonly causeClass: string;
};

const FAULTS: readonly Fault[] = [
  {
    name: "closed pool",
    options: needsPostgres,
    memory: async (t) => {
      const pool = await vectorPool(t);
      const adapter = await postgresMemory(pool);
      await pool.end();
      return memoryOf(adapter);
    },
    causeClass: "Error",
  },
  {
    name: "embedder sleeping past timeoutS",
    options: {},
    memory: async () => memoryOf(new CountingPort(), { embed: () => NEVER, timeoutS: FAST_TIMEOUT_S }),
    causeClass: "MemoryUnavailable",
  },
  {
    name: "embedder raising",
    options: {},
    memory: async () =>
      memoryOf(new CountingPort(), {
        embed: async () => {
          throw new EmbedderDown("embedding service refused");
        },
      }),
    causeClass: "EmbedderDown",
  },
  {
    name: "embedder returning the wrong count",
    options: {},
    memory: async () => memoryOf(new CountingPort(), { embed: async () => [] }),
    causeClass: "MemoryUnavailable",
  },
];

for (const fault of FAULTS) {
  test(`faults keep the run alive: ${fault.name}`, fault.options, async (t) => {
    const logs = logCapture(t);
    const memory = await fault.memory(t);
    const server = await fake(t, { replies: [writing("likes tea"), answering("carried on"), answering("next run")] });
    const agent = memoryAgent(server, { memory });

    const faulted = await agent.run("remember", { tenant: TENANT });
    const next = await agent.run("hello", { tenant: TENANT });

    assert.equal(faulted.status, "completed");
    assert.equal(faulted.output, "carried on");
    assert.equal(next.status, "completed");
    assert.equal(toolResults(server)[0], errorResult("memory_unavailable"));
    assert.deepEqual(memoryWarnings(logs), [
      {
        event: "memory_unavailable",
        level: "warn",
        run_id: faulted.runId,
        namespace: NAMESPACE,
        class: fault.causeClass,
        tenant: TENANT,
      },
    ]);
  });
}

test("dimension mismatch", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const wider = await postgresMemory(pool, WIDER_DIMENSIONS);
  await memoryOf(wider, { embed: async (texts) => texts.map(() => [1, 0, 0, 0, 0, 0, 0, 1]) }).write([{ text: "wide" }], {
    tenant: TENANT,
  });
  const server = await fake(t, { replies: [writing("narrow"), answering("carried on")] });
  const agent = memoryAgent(server, { memory: memoryOf(await postgresMemory(pool)) });

  const result = await agent.run("remember", { tenant: TENANT });

  assert.equal(result.status, "completed");
  assert.equal(toolResults(server)[0], errorResult("memory_dimension_mismatch"));
  assert.deepEqual(
    (await storedRows(pool)).map(({ text }) => text),
    ["wide"],
  );
});

test("extension missing", needsPostgres, async (t) => {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  const server = await fake(t, { replies: [writing("likes tea"), answering("carried on")] });
  const agent = memoryAgent(server, { memory: memoryOf(new PostgresMemory(pool, { dimensions: DIMENSIONS })) });

  const result = await agent.run("remember", { tenant: TENANT });

  assert.equal(result.status, "completed");
  assert.equal(toolResults(server)[0], errorResult("memory_extension_missing"));
});

test("id owned by another run", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  const owned = (text: string): FakeReply =>
    calling({ name: "memory_write", arguments: { items: [{ id: "fact-1", text }] } });
  const server = await fake(t, { replies: [owned("original"), answering("noted"), owned("overwrite"), answering("refused")] });
  const agent = memoryAgent(server, { memory });

  const first = await agent.run("remember", { tenant: TENANT });
  const second = await agent.run("remember again", { tenant: TENANT });

  assert.equal(second.status, "completed");
  assert.equal(toolResults(server)[1], errorResult("memory_id_exists"));
  assert.deepEqual(await storedRows(pool), [
    { id: "fact-1", tenant: TENANT, namespace: NAMESPACE, text: "original", runId: first.runId },
  ]);
});

test("app API limits", async () => {
  const port = new CountingPort();
  const memory = memoryOf(port);
  const item = { text: "fact" };
  const rejected: readonly [string, () => Promise<unknown>][] = [
    ["101 items", () => memory.write(Array.from({ length: MAX_ITEMS + 1 }, () => item), { tenant: TENANT })],
    ["text 16 KiB + 1", () => memory.write([{ text: "x".repeat(TEXT_MAX_BYTES + 1) }], { tenant: TENANT })],
    ["invalid tenant", () => memory.write([item], { tenant: "a/b" })],
    ["invalid namespace", () => memory.search("fact", { tenant: TENANT, namespace: "a/b" })],
    ["k over 50", () => memory.search("fact", { tenant: TENANT, k: 51 })],
    ["ids and runIds", () => memory.delete({ tenant: TENANT, ids: ["a"], runIds: ["r"] })],
    ["neither ids nor runIds", () => memory.delete({ tenant: TENANT })],
    ["1,001 ids", () => memory.delete({ tenant: TENANT, ids: Array.from({ length: 1_001 }, (_, i) => `i${i}`) })],
  ];
  for (const [name, call] of rejected) {
    await assert.rejects(call(), RangeError, name);
  }
  assert.deepEqual([port.calls.write, port.calls.search, port.calls.delete], [0, 0, 0]);

  await memory.write([{ id: "pref", text: "likes tea" }], { tenant: TENANT });
  await memory.write([{ id: "pref", text: "likes coffee" }], { tenant: TENANT });
  const hits = await memory.search("likes coffee", { tenant: TENANT });
  const deleted = await memory.delete({ tenant: TENANT, ids: ["pref"] });

  assert.deepEqual(port.calls.writes, [{ runId: undefined }, { runId: undefined }]);
  assert.deepEqual(
    hits.map(({ id, text }) => ({ id, text })),
    [{ id: "pref", text: "likes coffee" }],
  );
  assert.equal(deleted, 1);
});

test("app API: embedder and adapter failures → MemoryUnavailable with cause, typed outcomes propagate", async () => {
  const transient: MemoryPort = Object.assign(new ExactMemory(), {
    search: async (): Promise<MemoryHit[]> => {
      throw new StoreUnavailable("memory store unavailable during search");
    },
  });
  const crashing: MemoryPort = Object.assign(new ExactMemory(), {
    delete: async (): Promise<number> => {
      throw new AdapterDown("adapter crashed");
    },
  });
  const held: MemoryPort = Object.assign(new ExactMemory(), {
    write: async (): Promise<string[]> => {
      throw new MemoryIdExists(["tea"]);
    },
  });
  const sleeping = memoryOf(new CountingPort(), { embed: () => NEVER, timeoutS: FAST_TIMEOUT_S });
  const raising = memoryOf(new ExactMemory(), {
    embed: async () => {
      throw new EmbedderDown("embedding service refused");
    },
  });

  await assert.rejects(sleeping.search("tea", { tenant: TENANT }), MemoryUnavailable);
  await assert.rejects(memoryOf(transient).search("tea", { tenant: TENANT }), MemoryUnavailable);
  await assert.rejects(
    raising.write([{ text: "tea" }], { tenant: TENANT }),
    (error: unknown) => error instanceof MemoryUnavailable && error.cause instanceof EmbedderDown,
  );
  await assert.rejects(
    memoryOf(crashing).delete({ tenant: TENANT, ids: ["tea"] }),
    (error: unknown) => error instanceof MemoryUnavailable && error.cause instanceof AdapterDown,
  );
  await assert.rejects(memoryOf(held).write([{ id: "tea", text: "tea" }], { tenant: TENANT }), MemoryIdExists);
});

const SETTLE_POLL_MS = 20;
const SETTLE_TIMEOUT_MS = 5_000;

async function busyBackends(pool: pg.Pool): Promise<number> {
  const { rows } = await pool.query<{ busy: string }>(
    "SELECT count(*) AS busy FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'",
  );
  return Number(rows[0].busy);
}

async function untilNoBackendIsBusy(pool: pg.Pool): Promise<void> {
  const deadline = Date.now() + SETTLE_TIMEOUT_MS;
  while ((await busyBackends(pool)) > 0) {
    assert.ok(Date.now() < deadline, "a backend is still busy");
    await sleep(SETTLE_POLL_MS);
  }
}

test("a write that timed out never commits afterwards", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool), { timeoutS: FAST_TIMEOUT_S });
  await memory.search("warm up the schema check", { tenant: TENANT });
  const blocker = await pool.connect();
  await blocker.query("BEGIN");
  await blocker.query("LOCK TABLE hawser_agents_memory_namespaces IN ACCESS EXCLUSIVE MODE");

  await assert.rejects(memory.write([{ id: "tea", text: "likes tea" }], { tenant: TENANT }), MemoryUnavailable);
  await blocker.query("ROLLBACK");
  blocker.release();
  await untilNoBackendIsBusy(pool);

  assert.deepEqual(await storedRows(pool), []);
});

test("history comes from the journal", needsPostgres, async (t) => {
  const pool = await vectorPool(t);
  const memory = memoryOf(await postgresMemory(pool));
  await memory.write([{ id: "tea", text: "likes green tea" }], { tenant: TENANT });
  const replies = [searching("tea"), answering("found")];
  const reference = new InMemoryStore();
  const uninterruptedServer = await fake(t, { replies });
  const uninterrupted = await memoryAgent(uninterruptedServer, { memory, store: reference }).run("recall", {
    tenant: TENANT,
  });
  const journal = await reference.load(TENANT, uninterrupted.runId);
  assert.ok(journal !== undefined);
  const afterSearch = journal.entries.findIndex((entry) => entry.includes('"type":"tool_returned"')) + 1;
  assert.ok(afterSearch > 0);
  const interrupted = new InMemoryStore();
  await interrupted.create(TENANT, uninterrupted.runId, journal.entries.slice(0, afterSearch), journal.journalVersion, false, undefined);
  const port = new CountingPort(await postgresMemory(pool));
  const resumedServer = await fake(t, { replies: [answering("found")] });

  const resumed = await memoryAgent(resumedServer, { memory: memoryOf(port), store: interrupted }).resume(
    uninterrupted.runId,
    { tenant: TENANT },
  );

  assert.equal(resumed.status, "completed");
  assert.equal(port.calls.search, 0);
  assert.equal(resumedServer.requests[0]?.body, uninterruptedServer.requests[1]?.body);
  assert.deepEqual((await interrupted.load(TENANT, uninterrupted.runId))?.entries, journal.entries);
});

test("resume with an Agent lacking the journaled memory → AgentMismatch", async (t) => {
  const server = await fake(t, { replies: [searching("tea"), answering("found")] });
  const store = new InMemoryStore();
  const started = await memoryAgent(server, { memory: memoryOf(new ExactMemory()), store }).run("recall", {
    tenant: TENANT,
  });
  const journal = await store.load(TENANT, started.runId);
  assert.ok(journal !== undefined);
  const interrupted = new InMemoryStore();
  await interrupted.create(TENANT, started.runId, journal.entries.slice(0, 2), journal.journalVersion, false, undefined);
  const forgetful = new Agent({ name: "assistant", model: "gpt-5.5", providers: openaiAt(server.url), store: interrupted });

  await assert.rejects(forgetful.resume(started.runId, { tenant: TENANT }), AgentMismatch);
});

test("memory span", async (t) => {
  const spans = spanCapture();
  const server = await fake(t, { replies: [searching("tea"), answering("found")] });
  const agent = memoryAgent(server, { memory: memoryOf(new ExactMemory()), tracer: spans.tracer });

  await agent.run("recall", { tenant: TENANT, memoryNamespace: "u1" });

  const searched = spans.spans().find((span) => span.name === "execute_tool memory_search");
  assert.ok(searched !== undefined);
  assert.equal(searched.attributes["hawser_agents.memory.namespace"], "u1");
  assert.equal(searched.attributes["hawser_agents.memory.fallback"], false);
  assert.equal(searched.attributes["hawser_agents.tenant"], TENANT);
});

test("abort during embed", async (t) => {
  const logs = logCapture(t);
  const port = new CountingPort();
  const embedding = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let gated = true;
  const gatedEmbed: Embed = async (texts) => {
    if (gated) {
      gated = false;
      embedding.resolve();
      await release.promise;
    }
    return texts.map(vectorOf);
  };
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [writing("likes tea"), answering("noted")] });
  const agent = memoryAgent(server, { memory: memoryOf(port, { embed: gatedEmbed }), store });
  const controller = new AbortController();
  const runId = "abort-during-embed";

  const running = agent.run("remember", { tenant: TENANT, runId, signal: controller.signal });
  await embedding.promise;
  controller.abort();
  await assert.rejects(running, RunCancelled);
  release.resolve();
  await nextTurn();
  await nextTurn();

  assert.equal(port.calls.write, 0);
  assert.deepEqual(memoryWarnings(logs), []);
  const resumed = await agent.resume(runId, { tenant: TENANT });
  assert.equal(resumed.status, "completed");
  assert.equal(port.calls.write, 1);
  assert.deepEqual(port.calls.writes, [{ runId }]);
});
