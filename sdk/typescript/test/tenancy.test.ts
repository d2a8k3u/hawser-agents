import { test, type TestContext, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import { InvalidTenant, RunConflict, RunNotFound, TenantRunCap } from "../src/errors.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import type { Journal, Store, StoreOptions } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { fake, openaiAt } from "./agent-helpers.ts";
import { RACE_TENANT, type CapRaceOutcome } from "./cap-race-child.ts";
import { CHILD_BUDGET_MS } from "./child-process.ts";
import { SCRIPT_USAGE, type Script } from "./fake-provider.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const JOURNAL_VERSION = 0;
const ROOT = undefined;
const RACE_CAP = 10;
const RACE_PROCESSES = 2;
const RACE_CREATES_PER_PROCESS = 10;
const RACE_CHILD_ENTRY = fileURLToPath(new URL("./cap-race-child.ts", import.meta.url));
const COUNT_JOURNAL_ROWS =
  "SELECT (SELECT count(*) FROM hawser_agents_runs) AS runs, (SELECT count(*) FROM hawser_agents_entries) AS entries";
const SELECT_OPEN_RUNS = "SELECT tenant, open_runs FROM hawser_agents_tenants";

type Row = Readonly<Record<string, unknown>>;

type SqlAccess = {
  readonly childSpec: string;
  query(sql: string): Promise<readonly Row[]>;
};

type Opened<Sql extends SqlAccess | undefined> = { readonly store: Store; readonly sql: Sql };

type Fixture<Sql extends SqlAccess | undefined> = {
  readonly name: string;
  readonly options: TestOptions;
  open(t: TestContext, options: StoreOptions): Promise<Opened<Sql>>;
};

async function openSqlite(t: TestContext, options: StoreOptions): Promise<Opened<SqlAccess>> {
  const path = join(temporaryDirectory(t), "journal.db");
  const store = new SqliteStore(path, options);
  const inspector = openJournalDatabase(path);
  t.after(() => {
    inspector.close();
    store.close();
  });
  return { store, sql: { childSpec: `sqlite:${path}`, query: async (sql) => inspector.prepare(sql).all() } };
}

async function openPostgres(t: TestContext, options: StoreOptions): Promise<Opened<SqlAccess>> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  const store = new PostgresStore(pool, options);
  await store.createSchema();
  return {
    store,
    sql: { childSpec: `postgres:${database.connectionString}`, query: async (sql) => (await pool.query(sql)).rows },
  };
}

const SQL_STORES: ReadonlyArray<Fixture<SqlAccess>> = [
  { name: "sqlite", options: {}, open: openSqlite },
  { name: "postgres", options: needsPostgres, open: openPostgres },
];

const STORES: ReadonlyArray<Fixture<SqlAccess | undefined>> = [
  { name: "memory", options: {}, open: async (_t, options) => ({ store: new InMemoryStore(options), sql: undefined }) },
  ...SQL_STORES,
];

async function openRunsByTenant(sql: SqlAccess): Promise<Record<string, number>> {
  const tenants = await sql.query(SELECT_OPEN_RUNS);
  return Object.fromEntries(tenants.map((row) => [String(row["tenant"]), Number(row["open_runs"])]));
}

async function storedRows(sql: SqlAccess): Promise<unknown> {
  const [counts] = await sql.query(COUNT_JOURNAL_ROWS);
  return {
    runs: Number(counts["runs"]),
    entries: Number(counts["entries"]),
    openRuns: await openRunsByTenant(sql),
  };
}

class Racer {
  readonly #process: ChildProcessWithoutNullStreams;
  readonly #closed: Promise<unknown[]>;
  #stdout = "";
  #stderr = "";

  constructor(t: TestContext, args: readonly string[]) {
    this.#process = spawn(process.execPath, [RACE_CHILD_ENTRY, ...args], {
      timeout: CHILD_BUDGET_MS,
      killSignal: "SIGKILL",
    });
    this.#closed = once(this.#process, "close");
    this.#process.stdout.on("data", (chunk: Buffer) => {
      this.#stdout += chunk.toString("utf8");
    });
    this.#process.stderr.on("data", (chunk: Buffer) => {
      this.#stderr += chunk.toString("utf8");
    });
    t.after(async () => {
      this.#process.kill("SIGKILL");
      await this.#closed;
    });
  }

  async ready(): Promise<void> {
    const exited = this.#closed.then(() => "exited");
    const first = await Promise.race([once(this.#process.stdout, "data"), exited]);
    assert.notEqual(first, "exited", `racer exited before it was ready: ${this.#stderr}`);
  }

  start(): void {
    this.#process.stdin.end("go\n");
  }

  async outcome(): Promise<CapRaceOutcome> {
    const [code, signal] = await this.#closed;
    assert.deepEqual([code, signal], [0, null], `racer failed: ${this.#stderr}`);
    return JSON.parse(this.#stdout.trimEnd().split("\n").at(-1) ?? "") as CapRaceOutcome;
  }
}

for (const fixture of STORES) {
  test(`store contract is tenant scoped (${fixture.name})`, fixture.options, async (t) => {
    const { store } = await fixture.open(t, {});
    const runId = randomUUID();
    await store.create("tenant-a", runId, ["zero"], JOURNAL_VERSION, false, ROOT);

    assert.equal(await store.load("tenant-b", runId), undefined);
    await assert.rejects(store.claim("tenant-b", runId, 1, 1), RunConflict);
    await assert.rejects(store.append("tenant-b", runId, 1, 1, ["intruder"], false), RunConflict);
    assert.equal(await store.create("tenant-b", runId, ["other"], JOURNAL_VERSION, false, ROOT), 1);

    assert.deepEqual((await store.load("tenant-a", runId))?.entries, ["zero"]);
    assert.deepEqual((await store.load("tenant-b", runId))?.entries, ["other"]);
  });

  test(`cap rejects N+1 before any write (${fixture.name})`, fixture.options, async (t) => {
    const { store, sql } = await fixture.open(t, { tenantRunCap: 2 });
    await store.create("tenant-a", "first", ["start"], JOURNAL_VERSION, false, ROOT);
    await store.create("tenant-a", "second", ["start"], JOURNAL_VERSION, false, ROOT);
    await store.append("tenant-a", "first", 1, 1, ["still open"], false);
    const before = sql === undefined ? undefined : await storedRows(sql);

    await assert.rejects(store.create("tenant-a", "third", ["start"], JOURNAL_VERSION, false, ROOT), TenantRunCap);

    assert.equal(await store.load("tenant-a", "third"), undefined);
    assert.deepEqual(sql === undefined ? undefined : await storedRows(sql), before);
    assert.equal(await store.create("tenant-b", "third", ["start"], JOURNAL_VERSION, false, ROOT), 1);
  });

  test(`finishing a run frees its slot (${fixture.name})`, fixture.options, async (t) => {
    const { store, sql } = await fixture.open(t, { tenantRunCap: 1 });
    await store.create("tenant-a", "first", ["start"], JOURNAL_VERSION, false, ROOT);
    await assert.rejects(store.create("tenant-a", "second", ["start"], JOURNAL_VERSION, false, ROOT), TenantRunCap);

    await store.append("tenant-a", "first", 1, 1, ["end"], true);

    assert.equal(await store.create("tenant-a", "second", ["start"], JOURNAL_VERSION, false, ROOT), 1);
    await assert.rejects(store.append("tenant-a", "first", 1, 2, ["again"], true), RunConflict);
    await assert.rejects(store.create("tenant-a", "third", ["start"], JOURNAL_VERSION, false, ROOT), TenantRunCap);
    if (sql !== undefined) {
      assert.deepEqual(await openRunsByTenant(sql), { "tenant-a": 1 });
    }
  });

  test(`child run is a tenant scoped run that takes a slot (${fixture.name})`, fixture.options, async (t) => {
    const { store } = await fixture.open(t, { tenantRunCap: 2 });
    const parent = { runId: "parent", effect: 3 };
    await store.create("tenant-a", parent.runId, ["start"], JOURNAL_VERSION, false, ROOT);

    await store.create("tenant-a", "child", ["start"], JOURNAL_VERSION, false, parent);

    await assert.rejects(store.create("tenant-a", "sibling", ["start"], JOURNAL_VERSION, false, parent), TenantRunCap);
    assert.equal(await store.load("tenant-b", "child"), undefined);
    assert.deepEqual((await store.load("tenant-a", "child"))?.parent, parent);
  });

  test(`run terminal at create holds no slot (${fixture.name})`, fixture.options, async (t) => {
    const { store, sql } = await fixture.open(t, { tenantRunCap: 1 });
    await store.create("tenant-a", "terminal-below-cap", ["stopped"], JOURNAL_VERSION, true, ROOT);
    await store.create("tenant-a", "open", ["start"], JOURNAL_VERSION, false, ROOT);

    assert.equal(await store.create("tenant-a", "terminal", ["stopped"], JOURNAL_VERSION, true, ROOT), 1);
    assert.equal((await store.load("tenant-a", "terminal"))?.closed, true);
    await assert.rejects(store.create("tenant-a", "open", ["again"], JOURNAL_VERSION, true, ROOT), RunConflict);
    assert.deepEqual(await store.load("tenant-a", "open"), {
      entries: ["start"],
      epoch: 1,
      journalVersion: JOURNAL_VERSION,
      closed: false,
      parent: ROOT,
    });

    await store.append("tenant-a", "open", 1, 1, ["end"], true);

    assert.equal(await store.create("tenant-a", "next", ["start"], JOURNAL_VERSION, false, ROOT), 1);
    if (sql !== undefined) {
      assert.deepEqual(await openRunsByTenant(sql), { "tenant-a": 1 });
    }
  });
}

for (const fixture of SQL_STORES) {
  test(`cap race two processes exactly N (${fixture.name})`, fixture.options, async (t) => {
    const { sql } = await fixture.open(t, {});
    const racers = Array.from(
      { length: RACE_PROCESSES },
      () => new Racer(t, [sql.childSpec, String(RACE_CAP), String(RACE_CREATES_PER_PROCESS)]),
    );
    await Promise.all(racers.map((racer) => racer.ready()));

    for (const racer of racers) {
      racer.start();
    }
    const outcomes = await Promise.all(racers.map((racer) => racer.outcome()));

    assert.deepEqual(
      {
        accepted: outcomes.reduce((total, outcome) => total + outcome.accepted, 0),
        capped: outcomes.reduce((total, outcome) => total + outcome.capped, 0),
        failed: outcomes.flatMap((outcome) => outcome.failed),
      },
      { accepted: RACE_CAP, capped: RACE_PROCESSES * RACE_CREATES_PER_PROCESS - RACE_CAP, failed: [] },
    );
    assert.deepEqual(await storedRows(sql), {
      runs: RACE_CAP,
      entries: RACE_CAP,
      openRuns: { [RACE_TENANT]: RACE_CAP },
    });
  });

  test(`open_runs check constraint (${fixture.name})`, fixture.options, async (t) => {
    const { store, sql } = await fixture.open(t, {});
    await store.create("tenant-a", "first", ["start"], JOURNAL_VERSION, false, ROOT);

    await assert.rejects(sql.query("UPDATE hawser_agents_tenants SET open_runs = -1"), /check constraint/i);

    assert.deepEqual(await openRunsByTenant(sql), { "tenant-a": 1 });
  });
}

const GUARDED_STEP: Script = { steps: [[{ name: "guarded", arguments: {} }]], final: "done", usage: SCRIPT_USAGE };
const GUARDED_CALL_ID = "call_0_0";
const INVALID_TENANTS = ["", "t".repeat(129), "a/b"];

class TouchRecordingStore implements Store {
  readonly touched: string[] = [];
  readonly #inner = new InMemoryStore();

  create(...args: Parameters<Store["create"]>): Promise<number> {
    this.touched.push("create");
    return this.#inner.create(...args);
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    this.touched.push("load");
    return this.#inner.load(...args);
  }

  claim(...args: Parameters<Store["claim"]>): Promise<number> {
    this.touched.push("claim");
    return this.#inner.claim(...args);
  }

  append(...args: Parameters<Store["append"]>): Promise<void> {
    this.touched.push("append");
    return this.#inner.append(...args);
  }
}

type TenantCall = readonly [api: string, call: (agent: Agent, runId: string, tenant: string) => Promise<RunResult>];

const RUN_ADDRESSED_CALLS: readonly TenantCall[] = [
  ["resume", (agent, runId, tenant) => agent.resume(runId, { tenant })],
  ["approve", (agent, runId, tenant) => agent.approve(runId, GUARDED_CALL_ID, { tenant })],
  ["deny", (agent, runId, tenant) => agent.deny(runId, GUARDED_CALL_ID, { reason: "no", tenant })],
  ["get", (agent, runId, tenant) => agent.get(runId, { tenant })],
  ["closeRun", (agent, runId, tenant) => agent.closeRun(runId, { tenant })],
];

const EVERY_CALL: readonly TenantCall[] = [
  ["run", (agent, runId, tenant) => agent.run("hello", { runId, tenant })],
  ...RUN_ADDRESSED_CALLS,
];

const guarded = tool({ name: "guarded", description: "Guarded", requiresApproval: true, execute: async () => "ok" });

type Guarded = { readonly agent: Agent; readonly requests: () => number };

async function guardedAgent(t: TestContext, store: Store): Promise<Guarded> {
  const server = await fake(t, { script: GUARDED_STEP });
  const providers = openaiAt(server.url);
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [guarded], store, providers });
  return { agent, requests: () => server.requests.length };
}

async function snapshot(store: Store, sql: SqlAccess | undefined, runId: string): Promise<unknown> {
  return { journal: await store.load("tenant-a", runId), rows: sql === undefined ? undefined : await storedRows(sql) };
}

test("invalid tenant zero effects", async (t) => {
  const store = new TouchRecordingStore();
  const { agent, requests } = await guardedAgent(t, store);

  for (const tenant of INVALID_TENANTS) {
    for (const [api, call] of EVERY_CALL) {
      await assert.rejects(call(agent, "run-1", tenant), InvalidTenant, `${api} ${JSON.stringify(tenant)}`);
    }
  }

  assert.deepEqual(store.touched, []);
  assert.equal(requests(), 0);
});

async function rejection(call: Promise<unknown>): Promise<Error> {
  try {
    await call;
  } catch (error) {
    assert.ok(error instanceof Error, `rejected with a non-error ${String(error)}`);
    return error;
  }
  assert.fail("call resolved");
}

for (const fixture of STORES) {
  test(`cross tenant equals not found (${fixture.name})`, fixture.options, async (t) => {
    const { store, sql } = await fixture.open(t, {});
    const { agent } = await guardedAgent(t, store);
    const { runId } = await agent.run("clean up", { tenant: "tenant-a" });
    const before = await snapshot(store, sql, runId);

    for (const [api, call] of RUN_ADDRESSED_CALLS) {
      const foreign = await rejection(call(agent, runId, "tenant-b"));
      const missing = await rejection(call(agent, "missing-run", "tenant-a"));

      assert.ok(foreign instanceof RunNotFound, `${api}: ${foreign.name}`);
      assert.equal(foreign.constructor, missing.constructor, api);
      assert.equal(foreign.message, missing.message.replace("missing-run", runId), api);
    }

    assert.deepEqual(await snapshot(store, sql, runId), before);
    assert.equal(await store.load("tenant-b", runId), undefined);
  });
}

test("same runId in two tenants gets distinct tool keys", async (t) => {
  const server = await fake(t, { script: { steps: [[{ name: "record", arguments: {} }]], final: "done", usage: SCRIPT_USAGE } });
  const keys: string[] = [];
  const record = tool({
    name: "record",
    description: "Record",
    execute: async (_args, ctx) => {
      keys.push(ctx.idempotencyKey);
      return "ok";
    },
  });
  const providers = openaiAt(server.url);
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [record], store: new InMemoryStore(), providers });

  for (const tenant of ["tenant-a", "tenant-b"]) {
    await agent.run("record", { runId: "shared-run", tenant });
  }

  assert.deepEqual(keys, ["tenant-a/shared-run/3", "tenant-b/shared-run/3"]);
});

test("version 1 journal has tenant and v1", async (t) => {
  const store = new InMemoryStore();
  const { agent } = await guardedAgent(t, store);

  const suspended = await agent.run("clean up", { tenant: "acme" });
  const completed = await agent.approve(suspended.runId, GUARDED_CALL_ID, { tenant: "acme" });

  const stored = await store.load("acme", suspended.runId);
  assert.ok(stored !== undefined, "run is not stored under its tenant");
  const entries = stored.entries.map((entry) => JSON.parse(entry) as Readonly<Record<string, unknown>>);
  assert.deepEqual(new Set(entries.map((entry) => entry["v"])), new Set([1]));
  assert.equal(entries[0]["tenant"], "acme");
  assert.equal(stored.journalVersion, 1);
  assert.deepEqual([suspended.journalVersion, completed.journalVersion], [1, 1]);
  assert.equal(completed.status, "completed");
});

test("tenant run cap typed before write", async (t) => {
  const store = new InMemoryStore({ tenantRunCap: 1 });
  const { agent, requests } = await guardedAgent(t, store);
  const holding = await agent.run("clean up", { tenant: "acme" });
  const requestsBefore = requests();

  await assert.rejects(agent.run("clean up", { runId: "capped", tenant: "acme" }), TenantRunCap);

  assert.equal(await store.load("acme", "capped"), undefined);
  assert.equal(requests(), requestsBefore);
  assert.equal((await agent.approve(holding.runId, GUARDED_CALL_ID, { tenant: "acme" })).status, "completed");
  assert.equal((await agent.run("clean up", { runId: "capped", tenant: "acme" })).status, "suspended");
});

test("cap construction bounds", (t) => {
  const directory = temporaryDirectory(t);
  const neverQueried = {
    query: () => Promise.reject(new Error("pool was queried")),
    connect: () => Promise.reject(new Error("pool was connected")),
  };
  const constructors: ReadonlyArray<readonly [name: string, construct: (options: StoreOptions) => void]> = [
    ["memory", (options) => void new InMemoryStore(options)],
    ["sqlite", (options) => new SqliteStore(join(directory, "bounds.db"), options).close()],
    ["postgres", (options) => void new PostgresStore(neverQueried, options)],
  ];

  for (const [name, construct] of constructors) {
    for (const tenantRunCap of [0, -1, 1.5, Number.NaN, true as never]) {
      assert.throws(() => construct({ tenantRunCap }), RangeError, `${name} ${String(tenantRunCap)}`);
    }
    construct({ tenantRunCap: 1 });
    construct({});
  }
});
