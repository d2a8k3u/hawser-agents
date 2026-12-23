import { createSecretKey } from "node:crypto";
import { copyFileSync, readFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import type { DatabaseSync } from "node:sqlite";
import { test, type TestContext, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { inspect } from "node:util";
import workerThreads from "node:worker_threads";

import { Agent } from "../src/agent.ts";
import { JournalIncompatible, JournalKeyMissing, JournalSealCap, JournalTampered, RunConflict } from "../src/errors.ts";
import type { RunResult } from "../src/result.ts";
import { StoreCalls } from "../src/store-calls.ts";
import { entryCodec, keyId, openEntry, runKey, sealEntry, type EntryAad } from "../src/stores/journal-cipher.ts";
import { PostgresStore, type PostgresClient, type PostgresPool } from "../src/stores/postgres.ts";
import type { MigrateOptions, MigrationReport } from "../src/stores/schema-version.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import { DEFAULT_TENANT, type Journal, type Parent, type RunCatalog } from "../src/stores/store.ts";
import type { Store, StoreOptions } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { FirstAppendAckDroppedStore } from "./ack-dropped-store.ts";
import { entryTypes, fake, openaiAt } from "./agent-helpers.ts";
import { postgresStore, sqliteStore } from "./durable-stores.ts";
import { SCRIPT_USAGE, type Script } from "./fake-provider.ts";
import { needsPostgres } from "./pg.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

type VectorParent = { readonly run_id: string; readonly effect: number } | null;

type SealCase = {
  readonly name: string;
  readonly key: string;
  readonly tenant: string;
  readonly run_id: string;
  readonly seq: number;
  readonly nonce: string;
  readonly entry: string;
  readonly kid: string;
  readonly run_key: string;
  readonly text: string;
  readonly envelope?: string;
  readonly final?: boolean;
  readonly binding?: { readonly journal_version: number; readonly parent: VectorParent };
};

type OpenExpectation = { readonly entries: readonly string[] } | { readonly error: string; readonly seq: number };

type OpenCase = {
  readonly name: string;
  readonly ring: readonly string[];
  readonly allow_plaintext_rows: boolean;
  readonly tenant: string;
  readonly run_id: string;
  readonly rows: readonly string[];
  readonly expect: OpenExpectation;
  readonly closed?: boolean;
  readonly journal_version?: number;
  readonly parent?: VectorParent;
};

type Vectors = {
  readonly keys: Readonly<Record<string, string>>;
  readonly seal_cases: readonly SealCase[];
  readonly open_cases: readonly OpenCase[];
};

type DurableStore = Store & RunCatalog & { migrate(options?: MigrateOptions): Promise<MigrationReport> };

type RunRow = { readonly nextSeq: number; readonly epoch: number; readonly entryCount: number };

type Backend = {
  readonly kind: "sqlite" | "postgres";
  readonly store: DurableStore;
  open(options: StoreOptions): DurableStore;
  storedTexts(): Promise<string[]>;
  storedEntries(runId: string): Promise<string[]>;
  setEntry(runId: string, seq: number, text: string): Promise<void>;
  execute(statement: string): Promise<void>;
  runRow(runId: string): Promise<RunRow>;
};

type BackendFixture = {
  readonly name: "sqlite" | "postgres";
  readonly options: TestOptions;
  open(t: TestContext, options: StoreOptions): Promise<Backend>;
};

type Recorded = { readonly agent: Agent; readonly executions: string[] };

type WorkerTraffic = { readonly workerData: readonly unknown[]; readonly requests: readonly unknown[] };

type Tamper = {
  readonly name: string;
  readonly loaded: string;
  readonly tamper: (backend: Backend) => Promise<void>;
};

type RunRowEdit = {
  readonly name: string;
  readonly parent: Parent | undefined;
  readonly closes: boolean;
  readonly statements: readonly string[];
  readonly tamperedSeq: number;
};

type Operation = (agent: Agent, runId: string, callId: string) => Promise<RunResult>;

type Scenario = {
  readonly name: string;
  readonly script: Script;
  readonly act: (agent: Agent, runId: string) => Promise<readonly RunResult[]>;
};

const VECTORS = JSON.parse(
  readFileSync(new URL("../../../conformance/encryption/vectors.json", import.meta.url), "utf8"),
) as Vectors;
const V2_SQLITE_STORE = new URL("../../../conformance/stores/v2/sqlite.db", import.meta.url);
const V2_TENANT = "fixture";
const V2_COMPLETED = "tree-completed";
const V2_SUSPENDED = "tree-suspended";
const V2_SUSPENDED_LENGTH = 5;
const K1 = vectorKey("k1");
const K2 = vectorKey("k2");
const KID_1 = keyId(createSecretKey(K1));
const KID_2 = keyId(createSecretKey(K2));
const WITH_K1: StoreOptions = { encryption: { keys: [K1] } };
const WITH_K2: StoreOptions = { encryption: { keys: [K2] } };
const ROTATED: StoreOptions = { encryption: { keys: [K2, K1] } };
const K1_WITH_PLAINTEXT: StoreOptions = { encryption: { keys: [K1], allowPlaintextRows: true } };
const NO_KEY: StoreOptions = {};
const ENVELOPE_V1 = "hae1";
const SEALED_PREFIX = "hae2:";
const MARK = "MARK-";
const INSTRUCTIONS = `${MARK}instructions`;
const INPUT = `${MARK}input`;
const TOOL_RESULT = `${MARK}tool-result`;
const DENY_REASON = `${MARK}deny-reason`;
const FINAL_TEXT = `${MARK}final-text`;
const MODEL = "gpt-5.5";
const JOURNAL_VERSION = 1;
const ENTRIES = ['{"type":"first"}', '{"type":"second"}', '{"type":"third"}'];
const APPENDED = '{"type":"appended"}';
const CLOSING = '{"type":"closing"}';
const RUN_A = "run-a";
const RUN_B = "run-b";
const PARENT: Parent = { runId: "parent-run", effect: 4 };
const UPDATE_RUN = "UPDATE hawser_agents_runs SET";
const OF_RUN_A = `WHERE run_id = '${RUN_A}'`;
const REOPEN_RUN_A = `${UPDATE_RUN} closed = false, closed_at = NULL ${OF_RUN_A}`;
const EFFECT_PAST_SAFE_INTEGERS = "9007199254740993";
const RUN_ROW_UNREADABLE = "has a run row parent or journal version that cannot be authenticated";
const SEAL_CAP = 2 ** 30;
const RUN_A_PAST_SEAL_CAP = `run ${RUN_A} entry ${SEAL_CAP} is past the seal cap of ${SEAL_CAP} entries per run key; start a new run`;
const NONCE_BYTES = 12;
const PURGE_EVERYTHING_CLOSED_MS = 60_000;
const INSPECT_ALL = { showHidden: true, depth: Infinity } as const;
const RETRIED_ENTRY_TYPES = [
  "run_started",
  "model_called",
  "model_responded",
  "tool_called",
  "tool_returned",
  "model_called",
  "model_responded",
  "run_completed",
];
const JOURNAL_ERRORS: Readonly<Record<string, typeof JournalTampered>> = {
  JournalTampered,
  JournalKeyMissing,
  JournalIncompatible,
};

const ONE_TOOL: Script = { steps: [[{ name: "record", arguments: {} }]], final: "done", usage: SCRIPT_USAGE };
const APPROVAL: Script = { steps: [[{ name: "guarded", arguments: {} }]], final: "done", usage: SCRIPT_USAGE };
const MARKED: Script = {
  steps: [
    [{ name: "record", arguments: { note: `${MARK}tool-args` } }],
    [{ name: "guarded", arguments: { note: `${MARK}guarded-args` } }],
  ],
  final: FINAL_TEXT,
  usage: SCRIPT_USAGE,
};

const SQLITE_STATEMENTS = {
  entries: "SELECT entry FROM hawser_agents_entries WHERE tenant = ? AND run_id = ? ORDER BY seq",
  setEntry: "UPDATE hawser_agents_entries SET entry = ? WHERE tenant = ? AND run_id = ? AND seq = ?",
  run: "SELECT next_seq, epoch, (SELECT count(*) FROM hawser_agents_entries AS e WHERE e.tenant = r.tenant AND e.run_id = r.run_id) AS entry_count FROM hawser_agents_runs AS r WHERE tenant = ? AND run_id = ?",
};

const POSTGRES_STATEMENTS = {
  entries: "SELECT entry FROM hawser_agents_entries WHERE tenant = $1 AND run_id = $2 ORDER BY seq",
  setEntry: "UPDATE hawser_agents_entries SET entry = $1 WHERE tenant = $2 AND run_id = $3 AND seq = $4",
  run: "SELECT next_seq, epoch, (SELECT count(*) FROM hawser_agents_entries AS e WHERE e.tenant = r.tenant AND e.run_id = r.run_id) AS entry_count FROM hawser_agents_runs AS r WHERE tenant = $1 AND run_id = $2",
};

function vectorKey(name: string): Uint8Array {
  return new Uint8Array(Buffer.from(VECTORS.keys[name], "hex"));
}

function vectorParent(parent: VectorParent | undefined): Parent | undefined {
  return parent === undefined || parent === null ? undefined : { runId: parent.run_id, effect: parent.effect };
}

function vectorAad(vector: SealCase): EntryAad {
  return {
    envelope: vector.envelope ?? ENVELOPE_V1,
    kid: vector.kid,
    tenant: vector.tenant,
    runId: vector.run_id,
    seq: vector.seq,
    final: vector.final ?? false,
    binding:
      vector.binding === undefined
        ? undefined
        : { journalVersion: vector.binding.journal_version, parent: vectorParent(vector.binding.parent) },
  };
}

function runRowOf(row: Readonly<Record<string, unknown>> | undefined): RunRow {
  assert.ok(row !== undefined);
  return { nextSeq: Number(row["next_seq"]), epoch: Number(row["epoch"]), entryCount: Number(row["entry_count"]) };
}

function inJournalDatabase<T>(file: string, work: (database: DatabaseSync) => T): T {
  const database = openJournalDatabase(file);
  try {
    return work(database);
  } finally {
    database.close();
  }
}

function sqliteEntries(file: string, tenant: string, runId: string): string[] {
  return inJournalDatabase(file, (database) =>
    database
      .prepare(SQLITE_STATEMENTS.entries)
      .all(tenant, runId)
      .map((row) => String(row["entry"])),
  );
}

async function sqliteBackend(t: TestContext, options: StoreOptions): Promise<Backend> {
  const { store, file, storedTexts } = sqliteStore(t, options);
  t.after(() => store.close());
  const inspected = <T>(work: (database: DatabaseSync) => T): T => inJournalDatabase(file, work);
  return {
    kind: "sqlite",
    store,
    open(more) {
      const opened = new SqliteStore(file, more);
      t.after(() => opened.close());
      return opened;
    },
    storedTexts,
    storedEntries: async (runId) => sqliteEntries(file, DEFAULT_TENANT, runId),
    setEntry: async (runId, seq, text) => {
      inspected((database) => database.prepare(SQLITE_STATEMENTS.setEntry).run(text, DEFAULT_TENANT, runId, seq));
    },
    execute: async (statement) => {
      inspected((database) => database.exec(statement));
    },
    runRow: async (runId) =>
      runRowOf(inspected((database) => database.prepare(SQLITE_STATEMENTS.run).get(DEFAULT_TENANT, runId))),
  };
}

async function postgresBackend(t: TestContext, options: StoreOptions): Promise<Backend> {
  const { store, pool, storedTexts } = await postgresStore(t, options);
  return {
    kind: "postgres",
    store,
    open: (more) => new PostgresStore(pool, more),
    storedTexts,
    storedEntries: async (runId) =>
      (await pool.query(POSTGRES_STATEMENTS.entries, [DEFAULT_TENANT, runId])).rows.map((row) => String(row.entry)),
    setEntry: async (runId, seq, text) => {
      await pool.query(POSTGRES_STATEMENTS.setEntry, [text, DEFAULT_TENANT, runId, seq]);
    },
    execute: async (statement) => {
      await pool.query(statement);
    },
    runRow: async (runId) => runRowOf((await pool.query(POSTGRES_STATEMENTS.run, [DEFAULT_TENANT, runId])).rows.at(0)),
  };
}

const SQLITE: BackendFixture = { name: "sqlite", options: {}, open: sqliteBackend };
const POSTGRES: BackendFixture = { name: "postgres", options: needsPostgres, open: postgresBackend };
const BACKENDS: readonly BackendFixture[] = [SQLITE, POSTGRES];

async function agentOn(t: TestContext, store: Store, script: Script): Promise<Recorded> {
  const server = await fake(t, { script });
  const executions: string[] = [];
  const recorded = (name: string, requiresApproval: boolean) =>
    tool({
      name,
      description: name,
      requiresApproval,
      execute: async (_args, ctx) => {
        executions.push(ctx.idempotencyKey);
        return TOOL_RESULT;
      },
    });
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    instructions: INSTRUCTIONS,
    tools: [recorded("record", false), recorded("guarded", true)],
    store,
    providers: openaiAt(server.url),
  });
  return { agent, executions };
}

async function suspendedRun(t: TestContext, store: Store, runId: string): Promise<string> {
  const { agent } = await agentOn(t, store, APPROVAL);
  const suspended = await agent.run(INPUT, { runId });
  assert.equal(suspended.status, "suspended");
  const [approval] = suspended.pendingApprovals;
  return approval.callId;
}

async function createRun(store: Store, runId: string): Promise<number> {
  return store.create(DEFAULT_TENANT, runId, ENTRIES, JOURNAL_VERSION, false, undefined);
}

function hae1Rows(runId: string, entries: readonly string[]): string[] {
  const key = runKey(createSecretKey(K1), DEFAULT_TENANT, runId);
  return entries.map((entry, seq) =>
    sealEntry(
      key,
      { envelope: ENVELOPE_V1, kid: KID_1, tenant: DEFAULT_TENANT, runId, seq, final: false, binding: undefined },
      Buffer.alloc(NONCE_BYTES, seq),
      entry,
    ),
  );
}

function withMiddleCharChanged(text: string): string {
  const position = Math.floor((text.lastIndexOf(":") + 1 + text.length) / 2);
  const replacement = text.charAt(position) === "A" ? "B" : "A";
  return `${text.slice(0, position)}${replacement}${text.slice(position + 1)}`;
}

function rejectedWith(name: string, seq: number): { readonly name: string; readonly message: RegExp } {
  return { name, message: new RegExp(`entry ${seq} `) };
}

function exposes(text: string, secrets: readonly Uint8Array[]): boolean {
  const flat = text.replace(/\s+/g, "");
  return secrets.some((secret) =>
    [Buffer.from(secret).toString("hex"), Buffer.from(secret).toString("base64"), secret.join(",")].some((form) =>
      flat.includes(form),
    ),
  );
}

function watchedWorkerTraffic(t: TestContext): () => WorkerTraffic {
  const requests = t.mock.method(workerThreads.Worker.prototype, "postMessage").mock;
  const workers = t.mock.method(workerThreads, "Worker").mock;
  syncBuiltinESMExports();
  t.after(() => {
    t.mock.restoreAll();
    syncBuiltinESMExports();
  });
  return () => ({
    workerData: workers.calls.map(({ arguments: [, options] }) => options?.workerData),
    requests: requests.calls.map(({ arguments: [request] }) => request),
  });
}

function outcomes(results: readonly RunResult[]): readonly (readonly [string, string | undefined])[] {
  return results.map((result) => [result.status, result.output]);
}

const TAMPERS: readonly Tamper[] = [
  {
    name: "seq 1 and 2 swapped",
    loaded: RUN_A,
    tamper: async (backend) => {
      const [, second, third] = await backend.storedEntries(RUN_A);
      await backend.setEntry(RUN_A, 1, third);
      await backend.setEntry(RUN_A, 2, second);
    },
  },
  {
    name: "run A seq 0 copied into run B",
    loaded: RUN_B,
    tamper: async (backend) => {
      const [first] = await backend.storedEntries(RUN_A);
      await backend.setEntry(RUN_B, 0, first);
    },
  },
  {
    name: "middle payload char flipped",
    loaded: RUN_A,
    tamper: async (backend) => {
      const [, second] = await backend.storedEntries(RUN_A);
      await backend.setEntry(RUN_A, 1, withMiddleCharChanged(second));
    },
  },
];

const RUN_ROW_EDITS: readonly RunRowEdit[] = [
  {
    name: "parent run id changed",
    parent: PARENT,
    closes: false,
    statements: [`${UPDATE_RUN} parent_run_id = 'other-run' ${OF_RUN_A}`],
    tamperedSeq: 0,
  },
  {
    name: "parent effect changed",
    parent: PARENT,
    closes: false,
    statements: [`${UPDATE_RUN} parent_effect = 5 ${OF_RUN_A}`],
    tamperedSeq: 0,
  },
  {
    name: "parent added to a root",
    parent: undefined,
    closes: false,
    statements: [`${UPDATE_RUN} parent_run_id = 'parent-run', parent_effect = 4 ${OF_RUN_A}`],
    tamperedSeq: 0,
  },
  {
    name: "parent removed",
    parent: PARENT,
    closes: false,
    statements: [`${UPDATE_RUN} parent_run_id = NULL, parent_effect = NULL ${OF_RUN_A}`],
    tamperedSeq: 0,
  },
  {
    name: "journal version changed",
    parent: PARENT,
    closes: false,
    statements: [`${UPDATE_RUN} journal_version = 3 ${OF_RUN_A}`],
    tamperedSeq: 0,
  },
  {
    name: "open run closed",
    parent: PARENT,
    closes: false,
    statements: [`${UPDATE_RUN} closed = true, closed_at = created_at ${OF_RUN_A}`],
    tamperedSeq: 2,
  },
  {
    name: "close entry deleted",
    parent: PARENT,
    closes: true,
    statements: [
      `DELETE FROM hawser_agents_entries ${OF_RUN_A} AND seq = 2`,
      `${UPDATE_RUN} next_seq = 2 ${OF_RUN_A}`,
    ],
    tamperedSeq: 1,
  },
  { name: "closed run reopened", parent: PARENT, closes: true, statements: [REOPEN_RUN_A], tamperedSeq: 2 },
];

const OPERATIONS: Readonly<Record<string, Operation>> = {
  resume: (agent, runId) => agent.resume(runId),
  approve: (agent, runId, callId) => agent.approve(runId, callId),
  deny: (agent, runId, callId) => agent.deny(runId, callId),
  get: (agent, runId) => agent.get(runId),
};

const SCENARIOS: readonly Scenario[] = [
  {
    name: "run, get, approve",
    script: APPROVAL,
    act: async (agent, runId) => {
      const suspended = await agent.run(INPUT, { runId });
      const read = await agent.get(runId);
      const approved = await agent.approve(runId, suspended.pendingApprovals[0].callId);
      return [suspended, read, approved];
    },
  },
  {
    name: "run, deny",
    script: APPROVAL,
    act: async (agent, runId) => {
      const suspended = await agent.run(INPUT, { runId });
      const denied = await agent.deny(runId, suspended.pendingApprovals[0].callId, { reason: DENY_REASON });
      return [suspended, denied];
    },
  },
  {
    name: "completed run, resume",
    script: ONE_TOOL,
    act: async (agent, runId) => [await agent.run(INPUT, { runId }), await agent.resume(runId)],
  },
];

test("vectors: seal cases reproduce Python text", () => {
  for (const vector of VECTORS.seal_cases) {
    const secret = createSecretKey(vectorKey(vector.key));
    const key = runKey(secret, vector.tenant, vector.run_id);
    const nonce = Buffer.from(vector.nonce, "hex");

    assert.equal(keyId(secret), vector.kid, vector.name);
    assert.equal(key.export().toString("hex"), vector.run_key, vector.name);
    assert.equal(sealEntry(key, vectorAad(vector), nonce, vector.entry), vector.text, vector.name);
    assert.equal(openEntry(key, vectorAad(vector), vector.text), vector.entry, vector.name);
  }
});

test("vectors: open cases match Python verdicts", () => {
  for (const vector of VECTORS.open_cases) {
    const codec = entryCodec(
      vector.ring.length === 0
        ? NO_KEY
        : { encryption: { keys: vector.ring.map(vectorKey), allowPlaintextRows: vector.allow_plaintext_rows } },
    );
    const journal: Journal = {
      entries: vector.rows,
      epoch: 1,
      journalVersion: vector.journal_version ?? JOURNAL_VERSION,
      closed: vector.closed ?? false,
      parent: vectorParent(vector.parent),
    };
    const open = () => codec.open(vector.tenant, vector.run_id, journal);
    const expected = vector.expect;

    if ("entries" in expected) {
      assert.deepEqual(open().entries, expected.entries, vector.name);
    } else {
      assert.throws(
        open,
        (error: unknown) => {
          assert.ok(error instanceof Error, vector.name);
          assert.equal(Object.getPrototypeOf(error), JOURNAL_ERRORS[expected.error].prototype, vector.name);
          assert.match(error.message, new RegExp(`entry ${expected.seq} `), vector.name);
          return true;
        },
        vector.name,
      );
    }
  }
});

for (const fixture of BACKENDS) {
  test(`sealed store holds no plaintext content (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const { agent } = await agentOn(t, backend.store, MARKED);
    const runId = "marked-run";

    const suspended = await agent.run(INPUT, { runId });
    const denied = await agent.deny(runId, suspended.pendingApprovals[0].callId, { reason: DENY_REASON });

    assert.equal(denied.output, FINAL_TEXT);
    const stored = await backend.storedTexts();
    assert.ok(stored.length > 0);
    assert.deepEqual(
      stored.filter((text) => text.includes(MARK)),
      [],
    );
    const rows = await backend.storedEntries(runId);
    assert.ok(rows.length > 0);
    assert.deepEqual(
      rows.filter((row) => !row.startsWith(SEALED_PREFIX)),
      [],
    );
  });

  for (const { name, loaded, tamper } of TAMPERS) {
    test(`moved or edited row fails authentication: ${name} (${fixture.name})`, fixture.options, async (t) => {
      const backend = await fixture.open(t, WITH_K1);
      await createRun(backend.store, RUN_A);
      await createRun(backend.store, RUN_B);

      await tamper(backend);

      await assert.rejects(backend.store.load(DEFAULT_TENANT, loaded), { name: "JournalTampered" });
    });
  }

  for (const edit of RUN_ROW_EDITS) {
    test(`edited run row is tampered: ${edit.name} (${fixture.name})`, fixture.options, async (t) => {
      const backend = await fixture.open(t, WITH_K1);
      await backend.store.create(DEFAULT_TENANT, RUN_A, ENTRIES, JOURNAL_VERSION, edit.closes, edit.parent);

      for (const statement of edit.statements) {
        await backend.execute(statement);
      }

      await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), {
        name: "JournalTampered",
        message: `run ${RUN_A} entry ${edit.tamperedSeq} failed authentication`,
      });
    });
  }

  test(`entry after final is tampered (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const epoch = await backend.store.create(DEFAULT_TENANT, RUN_A, ENTRIES, JOURNAL_VERSION, true, undefined);

    await backend.execute(REOPEN_RUN_A);
    await backend.store.append(DEFAULT_TENANT, RUN_A, epoch, ENTRIES.length, [APPENDED], false);

    await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), {
      name: "JournalTampered",
      message: `run ${RUN_A} entry ${ENTRIES.length - 1} failed authentication`,
    });
  });

  test(`hae1 run resumes with hae2 appends (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    await createRun(backend.store, RUN_A);
    for (const [seq, text] of hae1Rows(RUN_A, ENTRIES).entries()) {
      await backend.setEntry(RUN_A, seq, text);
    }

    const resumed = await backend.store.load(DEFAULT_TENANT, RUN_A);
    assert.ok(resumed !== undefined);
    const epoch = await backend.store.claim(DEFAULT_TENANT, RUN_A, resumed.epoch, resumed.entries.length);
    await backend.store.append(DEFAULT_TENANT, RUN_A, epoch, ENTRIES.length, [APPENDED], false);
    await backend.store.append(DEFAULT_TENANT, RUN_A, epoch, ENTRIES.length + 1, [CLOSING], true);
    const closed = await backend.store.load(DEFAULT_TENANT, RUN_A);

    assert.deepEqual(resumed.entries, ENTRIES);
    assert.deepEqual(closed?.entries, [...ENTRIES, APPENDED, CLOSING]);
    assert.equal(closed?.closed, true);
    assert.deepEqual(
      (await backend.storedEntries(RUN_A)).map((row) => row.slice(0, SEALED_PREFIX.length)),
      ["hae1:", "hae1:", "hae1:", SEALED_PREFIX, SEALED_PREFIX],
    );
  });

  test(`append at seal cap writes nothing (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const epoch = await createRun(backend.store, RUN_A);
    const appendAt = async (seq: number): Promise<void> => {
      await backend.execute(`${UPDATE_RUN} next_seq = ${seq} ${OF_RUN_A}`);
      await backend.store.append(DEFAULT_TENANT, RUN_A, epoch, seq, [APPENDED], false);
    };

    await assert.rejects(appendAt(SEAL_CAP), { name: "JournalSealCap", message: RUN_A_PAST_SEAL_CAP });
    assert.deepEqual(await backend.runRow(RUN_A), { nextSeq: SEAL_CAP, epoch, entryCount: ENTRIES.length });

    await appendAt(SEAL_CAP - 1);
    assert.deepEqual(await backend.runRow(RUN_A), { nextSeq: SEAL_CAP, epoch, entryCount: ENTRIES.length + 1 });
  });

  for (const [operation, act] of Object.entries(OPERATIONS)) {
    test(`wrong ring raises before any write: ${operation} (${fixture.name})`, fixture.options, async (t) => {
      const backend = await fixture.open(t, WITH_K1);
      const runId = "suspended-run";
      const callId = await suspendedRun(t, backend.store, runId);
      const before = await backend.runRow(runId);
      const { agent } = await agentOn(t, backend.open(WITH_K2), APPROVAL);

      await assert.rejects(act(agent, runId, callId), {
        name: "JournalKeyMissing",
        message: new RegExp(`journal key ${KID_1}`),
      });

      assert.deepEqual(await backend.runRow(runId), before);
    });
  }

  test(`store without key refuses sealed rows (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const runId = "sealed-run";
    await suspendedRun(t, backend.store, runId);
    const plain = backend.open(NO_KEY);
    const { agent } = await agentOn(t, plain, APPROVAL);

    await assert.rejects(plain.load(DEFAULT_TENANT, runId), rejectedWith("JournalKeyMissing", 0));
    await assert.rejects(agent.resume(runId), { name: "JournalKeyMissing" });
  });

  test(`run operations with key match operations without (${fixture.name})`, fixture.options, async (t) => {
    const plain = await fixture.open(t, NO_KEY);
    const sealed = await fixture.open(t, WITH_K1);
    for (const [position, { name, script, act }] of SCENARIOS.entries()) {
      const runId = `scenario-${position}`;
      const plainResults = await act((await agentOn(t, plain.store, script)).agent, runId);
      const sealedResults = await act((await agentOn(t, sealed.store, script)).agent, runId);

      assert.deepEqual(outcomes(sealedResults), outcomes(plainResults), name);
      assert.deepEqual(await entryTypes(sealed.store, runId), await entryTypes(plain.store, runId), name);
      assert.ok((await sealed.storedEntries(runId)).every((row) => row.startsWith(SEALED_PREFIX)), name);
    }
  });

  test(`catalog operations with key (${fixture.name})`, fixture.options, async (t) => {
    const catalogOutcome = async (options: StoreOptions) => {
      const backend = await fixture.open(t, options);
      const { agent } = await agentOn(t, backend.store, ONE_TOOL);
      await agent.run(INPUT, { runId: "done-a" });
      await agent.run(INPUT, { runId: "done-b" });
      await suspendedRun(t, backend.store, "open-c");
      const summaries = async () =>
        (await agent.listRuns()).runs.map(({ runId, closed }) => [runId, closed] as const);
      const listed = await summaries();
      await agent.deleteTree("done-a");
      const purged = await agent.purgeRuns(new Date(Date.now() + PURGE_EVERYTHING_CLOSED_MS));
      return { listed, purged, remaining: await summaries(), report: await backend.store.migrate({ dryRun: true }) };
    };

    const plain = await catalogOutcome(NO_KEY);
    const sealed = await catalogOutcome(WITH_K1);

    assert.deepEqual(sealed, plain);
    assert.equal(plain.purged, 1);
  });

  test(`append conflict retry compares plaintext (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const runId = "retried-run";
    const ackDropped = new FirstAppendAckDroppedStore(backend.store, async () => {});
    const { agent, executions } = await agentOn(t, ackDropped, ONE_TOOL);

    const completed = await agent.run(INPUT, { runId });

    assert.equal(completed.status, "completed");
    assert.deepEqual(executions, [`${DEFAULT_TENANT}/${runId}/3`]);
    assert.deepEqual(await entryTypes(backend.store, runId), RETRIED_ENTRY_TYPES);
    assert.ok((await backend.storedEntries(runId)).every((row) => row.startsWith(SEALED_PREFIX)));
  });

  test(`racing appends keep one sealed row (${fixture.name})`, fixture.options, async (t) => {
    const backend = await fixture.open(t, WITH_K1);
    const rival = backend.open(WITH_K1);
    const [first] = ENTRIES;
    const epoch = await backend.store.create(DEFAULT_TENANT, RUN_A, [first], JOURNAL_VERSION, false, undefined);
    const contenders = [
      { store: backend.store, entry: '{"type":"from-first"}' },
      { store: rival, entry: '{"type":"from-second"}' },
    ];

    const settled = await Promise.allSettled(
      contenders.map(({ store, entry }) => store.append(DEFAULT_TENANT, RUN_A, epoch, 1, [entry], false)),
    );

    const rejected = settled.flatMap((outcome) => (outcome.status === "rejected" ? [outcome.reason] : []));
    assert.equal(rejected.length, 1);
    assert.ok(rejected[0] instanceof RunConflict, String(rejected[0]));
    const winner = contenders[settled.findIndex((outcome) => outcome.status === "fulfilled")];
    assert.deepEqual((await backend.store.load(DEFAULT_TENANT, RUN_A))?.entries, [first, winner.entry]);
    const rows = await backend.storedEntries(RUN_A);
    assert.equal(rows.length, 2);
    assert.ok(rows.every((row) => row.startsWith(SEALED_PREFIX)));
  });

  test(`no key material in stores or errors (${fixture.name})`, fixture.options, async (t) => {
    const workerTraffic = watchedWorkerTraffic(t);
    const backend = await fixture.open(t, WITH_K1);
    const epoch = await createRun(backend.store, RUN_A);
    const [, second] = await backend.storedEntries(RUN_A);
    await backend.setEntry(RUN_A, 1, withMiddleCharChanged(second));

    let tampered: unknown;
    await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), (error: unknown) => {
      tampered = error;
      return error instanceof JournalTampered;
    });
    let pastSealCap: unknown;
    await assert.rejects(
      backend.store.append(DEFAULT_TENANT, RUN_A, epoch, SEAL_CAP, [APPENDED], false),
      (error: unknown) => {
        pastSealCap = error;
        return error instanceof JournalSealCap;
      },
    );

    const runKeyBytes = new Uint8Array(runKey(createSecretKey(K1), DEFAULT_TENANT, RUN_A).export());
    const secrets = [K1, runKeyBytes];
    assert.equal(exposes(inspect(backend.store, INSPECT_ALL), secrets), false);
    assert.equal(exposes(inspect(tampered, INSPECT_ALL), secrets), false);
    assert.equal(exposes(inspect(pastSealCap, INSPECT_ALL), secrets), false);
    if (backend.kind === "sqlite") {
      const traffic = workerTraffic();
      assert.ok(traffic.workerData.length > 0 && traffic.requests.length > 0);
      assert.equal(exposes(inspect(traffic, INSPECT_ALL), secrets), false);
    }
  });
}

test("rotated ring reads rows of earlier key (sqlite)", async (t) => {
  const backend = await SQLITE.open(t, WITH_K1);
  const runId = "rotated-run";
  const callId = await suspendedRun(t, backend.store, runId);
  const suspendedLength = (await backend.storedEntries(runId)).length;
  const rotated = backend.open(ROTATED);
  const { agent } = await agentOn(t, rotated, APPROVAL);

  const approved = await agent.approve(runId, callId);

  assert.equal(approved.status, "completed");
  const rows = await backend.storedEntries(runId);
  assert.ok(rows.length > suspendedLength);
  assert.ok(rows.slice(0, suspendedLength).every((row) => row.startsWith(`${SEALED_PREFIX}${KID_1}:`)));
  assert.ok(rows.slice(suspendedLength).every((row) => row.startsWith(`${SEALED_PREFIX}${KID_2}:`)));
  await assert.rejects(backend.open(WITH_K2).load(DEFAULT_TENANT, runId), rejectedWith("JournalKeyMissing", 0));
});

test("v2 store with key", async (t) => {
  const file = join(temporaryDirectory(t), "journal.db");
  copyFileSync(V2_SQLITE_STORE, file);
  const opened = (options: StoreOptions) => {
    const store = new SqliteStore(file, options);
    t.after(() => store.close());
    return store;
  };
  const strict = opened(WITH_K1);
  const window = opened(K1_WITH_PLAINTEXT);
  const plain = opened(NO_KEY);

  await assert.rejects(strict.load(V2_TENANT, V2_COMPLETED), rejectedWith("JournalTampered", 0));
  assert.deepEqual(await window.load(V2_TENANT, V2_COMPLETED), await plain.load(V2_TENANT, V2_COMPLETED));

  const suspended = await window.load(V2_TENANT, V2_SUSPENDED);
  assert.ok(suspended !== undefined);
  await window.append(V2_TENANT, V2_SUSPENDED, suspended.epoch, V2_SUSPENDED_LENGTH, [APPENDED], false);

  const rows = sqliteEntries(file, V2_TENANT, V2_SUSPENDED);
  assert.equal(rows.length, V2_SUSPENDED_LENGTH + 1);
  assert.ok(rows.at(-1)?.startsWith(SEALED_PREFIX));
  const appended = await window.load(V2_TENANT, V2_SUSPENDED);
  assert.equal(appended?.entries.length, V2_SUSPENDED_LENGTH + 1);
  assert.equal(appended?.entries.at(-1), APPENDED);
});

test("window rejects plaintext after sealed row (sqlite)", async (t) => {
  const backend = await SQLITE.open(t, WITH_K1);
  await createRun(backend.store, RUN_A);
  await backend.setEntry(RUN_A, 1, ENTRIES[1]);

  await assert.rejects(
    backend.open(K1_WITH_PLAINTEXT).load(DEFAULT_TENANT, RUN_A),
    rejectedWith("JournalTampered", 1),
  );
});

test("seal cap is not retried", async (t) => {
  const backend = await SQLITE.open(t, WITH_K1);
  const epoch = await createRun(backend.store, RUN_A);
  const appends = t.mock.method(backend.store, "append").mock;

  await assert.rejects(
    new StoreCalls(backend.store).append(DEFAULT_TENANT, RUN_A, epoch, SEAL_CAP, [APPENDED], false),
    { name: "JournalSealCap", message: RUN_A_PAST_SEAL_CAP },
  );

  assert.equal(appends.callCount(), 1);
});

test("postgres row effect above 2^53 is tampered", needsPostgres, async (t) => {
  const backend = await POSTGRES.open(t, WITH_K1);
  await backend.store.create(DEFAULT_TENANT, RUN_A, ENTRIES, JOURNAL_VERSION, false, PARENT);

  await backend.execute(`${UPDATE_RUN} parent_effect = ${EFFECT_PAST_SAFE_INTEGERS} ${OF_RUN_A}`);

  await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), {
    name: "JournalTampered",
    message: `run ${RUN_A} entry 0 ${RUN_ROW_UNREADABLE}`,
  });
});

const SQLITE_BOUND_VALUE_EDITS: Readonly<Record<string, string>> = {
  "journal version as text": "journal_version = 'two'",
  "journal version as real": "journal_version = 2.5",
  "journal version as blob": "journal_version = x'02'",
  "parent effect as text": "parent_effect = 'four'",
  "parent effect as real": "parent_effect = 4.5",
  "parent effect as blob": "parent_effect = x'05'",
};

for (const [name, assignment] of Object.entries(SQLITE_BOUND_VALUE_EDITS)) {
  test(`sqlite bound value of another type is tampered: ${name}`, async (t) => {
    const backend = await SQLITE.open(t, WITH_K1);
    await backend.store.create(DEFAULT_TENANT, RUN_A, ENTRIES, JOURNAL_VERSION, false, PARENT);

    await backend.execute(`${UPDATE_RUN} ${assignment} ${OF_RUN_A}`);

    await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), rejectedWith("JournalTampered", 0));
  });
}

const SQLITE_NON_TEXT_EDITS: Readonly<Record<string, string>> = {
  "parent run id as blob": `${UPDATE_RUN} parent_run_id = x'00' ${OF_RUN_A}`,
  "entry as blob": `UPDATE hawser_agents_entries SET entry = x'00' ${OF_RUN_A} AND seq = 1`,
};

for (const [name, statement] of Object.entries(SQLITE_NON_TEXT_EDITS)) {
  test(`sqlite non-text value is a journal error: ${name}`, async (t) => {
    const backend = await SQLITE.open(t, WITH_K1);
    await backend.store.create(DEFAULT_TENANT, RUN_A, ENTRIES, JOURNAL_VERSION, false, PARENT);

    await backend.execute(statement);

    await assert.rejects(backend.store.load(DEFAULT_TENANT, RUN_A), { name: "JournalError" });
  });
}

test("key adds no query (postgres)", needsPostgres, async (t) => {
  const { pool } = await postgresStore(t);
  const queryTexts = async (options: StoreOptions, runId: string): Promise<string[]> => {
    const texts: string[] = [];
    const store = new PostgresStore(recordingPool(pool, texts), options);
    const epoch = await store.create(DEFAULT_TENANT, runId, ENTRIES, JOURNAL_VERSION, false, undefined);
    await store.load(DEFAULT_TENANT, runId);
    await store.append(DEFAULT_TENANT, runId, epoch, ENTRIES.length, [APPENDED], false);
    return texts;
  };

  const plain = await queryTexts(NO_KEY, RUN_A);
  const sealed = await queryTexts(WITH_K1, RUN_B);

  assert.ok(plain.length > 0);
  assert.deepEqual(sealed, plain);
});

function recordingPool(pool: PostgresPool, texts: string[]): PostgresPool {
  return {
    query: (text, values) => {
      texts.push(text);
      return pool.query(text, values);
    },
    connect: async (): Promise<PostgresClient> => {
      const client = await pool.connect();
      return {
        query: (text, values) => {
          texts.push(text);
          return client.query(text, values);
        },
        release: (destroy) => client.release(destroy),
        on: (event, listener) => client.on(event, listener),
        removeListener: (event, listener) => client.removeListener(event, listener),
      };
    },
  };
}
