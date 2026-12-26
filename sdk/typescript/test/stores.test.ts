import { after, before, describe, test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import pg from "pg";

import * as errors from "../src/errors.ts";
import {
  HawserAgentsError,
  JournalError,
  RunConflict,
  StoreMisconfigured,
  StoreSchemaNewer,
  StoreSchemaOutdated,
  StoreUnavailable,
} from "../src/errors.ts";
import { StoreCalls } from "../src/store-calls.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import {
  BEGIN_READ_COMMITTED,
  FORCE_DURABLE_COMMIT,
  PostgresStore,
  SELECT_SESSION_SETTINGS,
  inTransaction,
  isTransientDriverFailure,
  type PostgresPool,
} from "../src/stores/postgres.ts";
import { SCHEMA_VERSION } from "../src/stores/schema-version.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import {
  DEFAULT_TENANT as TENANT,
  type Journal,
  type Parent,
  type Store,
  type StoreOptions,
} from "../src/stores/store.ts";
import { Child } from "./child-process.ts";
import { READY_SIGNAL as CREATE_SCHEMA_READY } from "./create-schema-child.ts";
import { HALF_PARENT_LINK_UPDATES, PARENT_CHECK, SQLITE_PARENT_CHECK_VIOLATION } from "./parent-link.ts";
import { createTestDatabase, needsPostgres, type TestDatabase } from "./pg.ts";
import {
  CLOSED_AT_BREACHES,
  CLOSED_AT_CHECK,
  POSTGRES_CLOCK_MS,
  POSTGRES_RUN_TIMES,
  SQLITE_RUN_TIMES,
  runTimesOf,
  type RunTimes,
} from "./run-times.ts";

const JOURNAL_VERSION = 0;
const LARGEST_JOURNAL_VERSION = 32767;
const EMPTY_SCHEMA_VERSION = 0;
const NEWER_SCHEMA_VERSION = SCHEMA_VERSION + 1;
const UNWRITTEN_SCHEMA_VERSION = -1;
const STORED_RUN = "stored-run";
const ROOT = undefined;
const PARENT: Parent = { runId: "parent-run", effect: 7 };
const CHECK_VIOLATION_SQLSTATE = "23514";
const DUPLICATE_CREATE_BUDGET_MS = 1500;
const LOCK_WAIT_BUDGET_MS = 5000;
const LOCK_POLL_INTERVAL_MS = 10;
const ENTRY_SIZE = 4096;
const RACE_ROUNDS = 50;
const ENTRY_MARKER = "entry-text-marker";
const DSN_MARKER = "dsn-password-marker";
const LOCK_HOLD_MS = 15_000;
const SHORT_LOCK_HOLD_MS = 1000;
const LOOP_TICK_MS = 5;
const LOST_CONNECTION_SETTLE_MS = 200;
const LOOP_BLOCK_BUDGET_MS = 250;
const SQLITE_BUSY_TIMEOUT_MS = 5000;
const SQLITE_SYNCHRONOUS_FULL = 2;
const CONCURRENT_SCHEMA_CALLERS = 8;
const CONCURRENT_SCHEMA_PROCESSES = 2;
const SCHEMA_RACE_ROUNDS = 10;
const CREATE_SCHEMA_CHILD = fileURLToPath(new URL("./create-schema-child.ts", import.meta.url));
const POOL_ACQUIRE_TIMEOUT_MS = 100;
const CLOSED_PORT_DSN = `postgresql://postgres:${DSN_MARKER}@127.0.0.1:1/postgres`;
const NON_DURABLE_COMMIT = "off";
const DURABLE_COMMIT = "on";
const LOCAL_FLUSH_COMMIT = "local";
const TEST_ROLE_PREFIX = "hawser_agents_ts_role_";
const TEST_ROLE_SUFFIX_BYTES = 8;
const FAR_FUTURE_CUTOFF_MS = Date.UTC(9999, 0, 1);
const PURGE_PAGE = 100;
const OBSERVE_SETTING_AT_COMMIT = `
CREATE TABLE durability_seen (setting text NOT NULL);
GRANT INSERT ON durability_seen TO PUBLIC;
CREATE FUNCTION record_setting_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO durability_seen VALUES (current_setting('synchronous_commit'));
  RETURN NULL;
END
$$;
CREATE CONSTRAINT TRIGGER setting_at_commit
AFTER INSERT OR UPDATE OR DELETE ON hawser_agents_runs
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION record_setting_at_commit()`;
const FORGET_SETTINGS_SEEN_AT_COMMIT = "TRUNCATE durability_seen";
const SETTINGS_SEEN_AT_COMMIT = "SELECT DISTINCT setting FROM durability_seen ORDER BY setting";
const TOUCH_RUN_OUTSIDE_STORE = "UPDATE hawser_agents_runs SET epoch = epoch WHERE run_id = $1";

const HOLD_WRITE_LOCK_SCRIPT = `
const { DatabaseSync } = require("node:sqlite");
const database = new DatabaseSync(process.argv[1]);
database.exec("BEGIN IMMEDIATE");
process.stdout.write("locked");
setTimeout(() => {}, Number(process.argv[2]));
`;

function atLeastEntrySize(seed: string): string {
  return seed.repeat(Math.ceil(ENTRY_SIZE / seed.length));
}

const EXACT_BYTE_ENTRIES: readonly string[] = [
  atLeastEntrySize('{"b":1,"a":2}'),
  atLeastEntrySize('{"text":"příliš žluťoučký kůň 🐎 \\"quoted\\" back\\\\slash \\u0000"}'),
  atLeastEntrySize('{ "spaced" : [ 1 , 2 ] ,"line":"a\\nb", "word": NULL }  '),
];

type StoreConnections = readonly [Store, Store];

type JournalTables = {
  deleteEntry(runId: string, seq: number): Promise<void>;
  renumberEntry(runId: string, seq: number, newSeq: number): Promise<void>;
  tenantOfEveryRow(runId: string): Promise<unknown[]>;
};

type SdkErrorClass = new (message?: string, options?: ErrorOptions) => HawserAgentsError;

type StoreOperation = readonly [name: string, call: (store: Store) => Promise<unknown>];

const EVERY_STORE_OPERATION: readonly StoreOperation[] = [
  ["create", (store) => store.create(TENANT, "refused-run", [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT)],
  ["load", (store) => store.load(TENANT, STORED_RUN)],
  ["claim", (store) => store.claim(TENANT, STORED_RUN, 1, 2)],
  ["append", (store) => store.append(TENANT, STORED_RUN, 1, 2, [ENTRY_MARKER], true)],
];

function openJournal(entries: readonly string[], epoch: number): Journal {
  return { entries, epoch, journalVersion: JOURNAL_VERSION, closed: false, parent: ROOT };
}

function schemaNewer(error: unknown): true {
  assert.ok(error instanceof StoreSchemaNewer, `expected StoreSchemaNewer, got ${String(error)}`);
  assert.deepEqual([error.found, error.expected], [NEWER_SCHEMA_VERSION, SCHEMA_VERSION], error.message);
  return true;
}

type OwnDatabase = {
  readonly connectionString: string;
  readonly superuser: pg.Pool;
  openPool(config?: pg.PoolConfig): pg.Pool;
  afterTest(cleanup: () => Promise<unknown>): void;
};

async function inOwnDatabase(work: (own: OwnDatabase) => Promise<void>): Promise<void> {
  const database = await createTestDatabase();
  const cleanups: (() => Promise<unknown>)[] = [() => database.drop()];
  const afterTest = (cleanup: () => Promise<unknown>): void => {
    cleanups.push(cleanup);
  };
  const openPool = (config: pg.PoolConfig = {}): pg.Pool => {
    const pool = new pg.Pool({ connectionString: database.connectionString, ...config });
    afterTest(() => pool.end());
    return pool;
  };
  try {
    await work({ connectionString: database.connectionString, superuser: openPool(), openPool, afterTest });
  } finally {
    for (const cleanup of cleanups.reverse()) {
      await cleanup();
    }
  }
}

async function settingsSeenAtCommit(superuser: pg.Pool): Promise<string[]> {
  return (await superuser.query(SETTINGS_SEEN_AT_COMMIT)).rows.map((row) => String(row.setting));
}

async function settingsSeenCommitting(superuser: pg.Pool, write: () => Promise<unknown>): Promise<string[]> {
  await superuser.query(FORGET_SETTINGS_SEEN_AT_COMMIT);
  await write();
  return settingsSeenAtCommit(superuser);
}

type NonDurableSource = (own: OwnDatabase) => Promise<pg.Pool>;

const NON_DURABLE_SOURCES: Readonly<Record<string, NonDurableSource>> = {
  role: async (own) => {
    const role = `${TEST_ROLE_PREFIX}${randomBytes(TEST_ROLE_SUFFIX_BYTES).toString("hex")}`;
    await own.superuser.query(`CREATE ROLE ${role} LOGIN`);
    own.afterTest(() => own.superuser.query(`DROP OWNED BY ${role}; DROP ROLE ${role}`));
    await own.superuser.query(
      `GRANT ALL ON SCHEMA public TO ${role}; ALTER ROLE ${role} SET synchronous_commit = ${NON_DURABLE_COMMIT}`,
    );
    const asRole = new URL(own.connectionString);
    asRole.username = role;
    return own.openPool({ connectionString: asRole.href });
  },
  database: async (own) => {
    const database = new URL(own.connectionString).pathname.slice(1);
    await own.superuser.query(`ALTER DATABASE ${database} SET synchronous_commit = ${NON_DURABLE_COMMIT}`);
    return own.openPool();
  },
  startup: async (own) => own.openPool({ options: `-c synchronous_commit=${NON_DURABLE_COMMIT}` }),
  session: async (own) => {
    const pool = own.openPool({ max: 1, idleTimeoutMillis: 0 });
    await pool.query(`SET synchronous_commit = ${NON_DURABLE_COMMIT}`);
    return pool;
  },
};

const JOURNAL_TABLES = ["hawser_agents_runs", "hawser_agents_entries", "hawser_agents_tenants"] as const;

function sqliteContents(file: string, tables: readonly string[]): unknown {
  const database = new DatabaseSync(file);
  try {
    return {
      version: database.prepare("PRAGMA user_version").get(),
      schema: database.prepare("SELECT name, sql FROM sqlite_schema ORDER BY name").all(),
      rows: tables.map((table) => sortedRows(database.prepare(`SELECT * FROM ${table}`).all())),
    };
  } finally {
    database.close();
  }
}

function sortedRows(rows: readonly unknown[]): string[] {
  return rows.map((row) => JSON.stringify(row)).sort();
}

async function postgresContents(pool: pg.Pool, tables: readonly string[]): Promise<unknown> {
  const columns = await pool.query(
    "SELECT table_name, column_name, data_type, column_default FROM information_schema.columns WHERE table_schema = current_schema() ORDER BY table_name, column_name",
  );
  const rows = [];
  for (const table of tables) {
    rows.push(sortedRows((await pool.query(`SELECT * FROM ${table}`)).rows));
  }
  return { columns: columns.rows, rows };
}

async function onFreshDatabase(work: (pool: pg.Pool) => Promise<void>): Promise<void> {
  const fresh = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: fresh.connectionString });
  try {
    await work(pool);
  } finally {
    await pool.end();
    await fresh.drop();
  }
}

function failure(ErrorClass: SdkErrorClass, ...messageFragments: readonly string[]) {
  return (error: unknown): true => {
    assert.ok(error instanceof ErrorClass, `expected ${ErrorClass.name}, got ${String(error)}`);
    for (const fragment of messageFragments) {
      assert.ok(error.message.includes(fragment), `"${error.message}" lacks "${fragment}"`);
    }
    assert.ok(!error.message.includes(ENTRY_MARKER), "message leaks entry text");
    assert.ok(!error.message.includes(DSN_MARKER), "message leaks the connection string");
    return true;
  };
}

async function waitForLockWaiters(observer: pg.PoolClient, sessions: number): Promise<void> {
  const deadline = Date.now() + LOCK_WAIT_BUDGET_MS;
  while (Date.now() < deadline) {
    const waiters = await observer.query(
      "SELECT count(*)::integer AS waiting FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
    );
    if (waiters.rows[0].waiting >= sessions) {
      return;
    }
    await delay(LOCK_POLL_INTERVAL_MS);
  }
  assert.fail(`fewer than ${sessions} sessions waited for a lock within ${LOCK_WAIT_BUDGET_MS} ms`);
}

function soleWinner(outcomes: readonly PromiseSettledResult<unknown>[]): number {
  const winners = outcomes.flatMap((outcome, index) => (outcome.status === "fulfilled" ? [index] : []));
  assert.equal(winners.length, 1, `${winners.length} winners`);
  for (const outcome of outcomes) {
    if (outcome.status === "rejected") {
      assert.ok(outcome.reason instanceof RunConflict, `loser failed with ${String(outcome.reason)}`);
    }
  }
  return winners[0];
}

function storeContract(connections: () => StoreConnections): void {
  test("create load round trip exact bytes", async () => {
    const [writer, reader] = connections();
    const runId = randomUUID();

    assert.equal(await writer.create(TENANT, runId, EXACT_BYTE_ENTRIES, JOURNAL_VERSION, false, ROOT), 1);

    assert.deepEqual(await reader.load(TENANT, runId), openJournal(EXACT_BYTE_ENTRIES, 1));
  });

  test("create existing run conflicts", async () => {
    const [first, second] = connections();
    const runId = randomUUID();
    await first.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);

    await assert.rejects(second.create(TENANT, runId, [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT), failure(RunConflict, runId, "create"));

    assert.deepEqual(await first.load(TENANT, runId), openJournal(["start"], 1));
  });

  test("append rejects wrong seq or epoch", async () => {
    const [store] = connections();
    const runId = randomUUID();
    await store.create(TENANT, runId, ["zero", "one"], JOURNAL_VERSION, false, ROOT);
    const mismatches: ReadonlyArray<readonly [epoch: number, seq: number]> = [
      [1, 1],
      [1, 3],
      [2, 2],
      [0, 2],
    ];

    for (const [epoch, seq] of mismatches) {
      await assert.rejects(
        store.append(TENANT, runId, epoch, seq, [ENTRY_MARKER], false),
        failure(RunConflict, runId, "append"),
        `epoch ${epoch} seq ${seq}`,
      );
    }

    assert.deepEqual(await store.load(TENANT, runId), openJournal(["zero", "one"], 1));
  });

  test("append at seq 0 is a defect before any write", async () => {
    const [store] = connections();
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);

    await assert.rejects(store.append(TENANT, runId, 1, 0, [ENTRY_MARKER], false), {
      name: "RangeError",
      message: `an append to run ${runId} starts at entry 1 or later, got entry 0`,
    });

    assert.deepEqual(await store.load(TENANT, runId), openJournal(["start"], 1));
  });

  test("claim fences previous epoch", async () => {
    const [previousOwner, claimer] = connections();
    const runId = randomUUID();
    await previousOwner.create(TENANT, runId, ["zero", "one"], JOURNAL_VERSION, false, ROOT);

    await assert.rejects(claimer.claim(TENANT, runId, 1, 1), failure(RunConflict, runId, "claim"));
    assert.equal(await claimer.claim(TENANT, runId, 1, 2), 2);

    await assert.rejects(
      previousOwner.append(TENANT, runId, 1, 2, [ENTRY_MARKER], false),
      failure(RunConflict, runId, "append"),
    );
    await claimer.append(TENANT, runId, 2, 2, ["two", "three"], false);
    assert.deepEqual(await previousOwner.load(TENANT, runId), openJournal(["zero", "one", "two", "three"], 2));
  });

  test("concurrent appends one winner", async () => {
    const [first, second] = connections();
    const runId = randomUUID();
    await first.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    const expected = ["start"];

    for (let round = 0; round < RACE_ROUNDS; round += 1) {
      const candidates = [`first ${round}`, `second ${round}`];
      const outcomes = await Promise.allSettled([
        first.append(TENANT, runId, 1, expected.length, [candidates[0]], false),
        second.append(TENANT, runId, 1, expected.length, [candidates[1]], false),
      ]);
      expected.push(candidates[soleWinner(outcomes)]);
    }

    assert.deepEqual(await first.load(TENANT, runId), openJournal(expected, 1));
  });

  test("concurrent claims one winner", async () => {
    const [first, second] = connections();
    const runId = randomUUID();
    let epoch = await first.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);

    for (let round = 0; round < RACE_ROUNDS; round += 1) {
      const outcomes = await Promise.allSettled([
        first.claim(TENANT, runId, epoch, 1),
        second.claim(TENANT, runId, epoch, 1),
      ]);
      const won = outcomes[soleWinner(outcomes)];
      assert.deepEqual(won, { status: "fulfilled", value: epoch + 1 });
      epoch += 1;
    }

    assert.deepEqual(await second.load(TENANT, runId), openJournal(["start"], 1 + RACE_ROUNDS));
  });

  test("load missing is undefined", async () => {
    const [store] = connections();

    assert.equal(await store.load(TENANT, randomUUID()), undefined);
  });

  test("empty entries are rejected before any write", async () => {
    const [store] = connections();
    const neverCreated = randomUUID();
    const existing = randomUUID();
    await store.create(TENANT, existing, ["start"], JOURNAL_VERSION, false, ROOT);

    await assert.rejects(store.create(TENANT, neverCreated, [], JOURNAL_VERSION, false, ROOT), RangeError);
    await assert.rejects(store.append(TENANT, existing, 1, 1, [], false), RangeError);

    assert.equal(await store.load(TENANT, neverCreated), undefined);
    assert.deepEqual(await store.load(TENANT, existing), openJournal(["start"], 1));
  });

  test("journal version and closed round trip", async () => {
    const [writer, reader] = connections();
    const runId = randomUUID();
    await writer.create(TENANT, runId, ["start"], LARGEST_JOURNAL_VERSION, false, ROOT);

    assert.deepEqual(await reader.load(TENANT, runId), {
      entries: ["start"],
      epoch: 1,
      journalVersion: LARGEST_JOURNAL_VERSION,
      closed: false,
      parent: ROOT,
    });
    await writer.append(TENANT, runId, 1, 1, ["end"], true);

    assert.deepEqual(await reader.load(TENANT, runId), {
      entries: ["start", "end"],
      epoch: 1,
      journalVersion: LARGEST_JOURNAL_VERSION,
      closed: true,
      parent: ROOT,
    });
  });

  test("parent link round trip", async () => {
    const [writer, reader] = connections();
    const links: readonly Parent[] = [PARENT, { runId: "first-effect-parent", effect: 0 }];

    for (const parent of links) {
      const child = randomUUID();
      await writer.create(TENANT, child, ["start"], JOURNAL_VERSION, false, parent);

      assert.deepEqual((await reader.load(TENANT, child))?.parent, parent);
    }
    const root = randomUUID();
    await writer.create(TENANT, root, ["start"], JOURNAL_VERSION, false, ROOT);
    assert.equal((await reader.load(TENANT, root))?.parent, ROOT);
  });

  test("half parent link is rejected before any write", async () => {
    const [store] = connections();
    const runId = randomUUID();
    const halfLinks: readonly Parent[] = [
      { runId: "", effect: PARENT.effect },
      { runId: PARENT.runId, effect: -1 },
      { runId: PARENT.runId, effect: 1.5 },
      { runId: PARENT.runId, effect: Number.MAX_SAFE_INTEGER + 1 },
    ];

    for (const parent of halfLinks) {
      await assert.rejects(
        store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, parent),
        RangeError,
        JSON.stringify(parent),
      );
    }

    assert.equal(await store.load(TENANT, runId), undefined);
  });

  test("journal version outside smallint is rejected before any write", async () => {
    const [store] = connections();
    const runId = randomUUID();

    for (const journalVersion of [-1, 1.5, LARGEST_JOURNAL_VERSION + 1, Number.NaN]) {
      await assert.rejects(store.create(TENANT, runId, ["start"], journalVersion, false, ROOT), RangeError, String(journalVersion));
    }

    assert.equal(await store.load(TENANT, runId), undefined);
  });
}

function sqlJournalContract(connections: () => StoreConnections, tables: () => JournalTables): void {
  test("load detects gap", async () => {
    const [store] = connections();
    const corruptions: ReadonlyArray<(runId: string) => Promise<void>> = [
      (runId) => tables().deleteEntry(runId, 1),
      (runId) => tables().renumberEntry(runId, 2, 3),
    ];

    for (const corrupt of corruptions) {
      const runId = randomUUID();
      await store.create(TENANT, runId, ["zero", "one", "two"], JOURNAL_VERSION, false, ROOT);
      await corrupt(runId);

      await assert.rejects(store.load(TENANT, runId), failure(JournalError, runId));
    }
  });

  test("key columns hold the tenant", async () => {
    const [store] = connections();
    const runId = randomUUID();
    await store.create("tenant-a", runId, ["zero"], JOURNAL_VERSION, false, ROOT);
    await store.append("tenant-a", runId, 1, 1, ["one"], false);

    assert.deepEqual(await tables().tenantOfEveryRow(runId), ["tenant-a", "tenant-a", "tenant-a"]);
  });
}

type RunTimesInspector = {
  times(runId: string): Promise<RunTimes>;
  clockMs(): Promise<number>;
};

function assertWithin(valueMs: number | null, earliestMs: number, latestMs: number): void {
  assert.ok(
    valueMs !== null && earliestMs <= valueMs && valueMs <= latestMs,
    `${String(valueMs)} outside ${earliestMs}..${latestMs}`,
  );
}

function runTimesContract(connections: () => StoreConnections, inspector: () => RunTimesInspector): void {
  test("writes stamp times and closed matches closed_at", async () => {
    const [store] = connections();
    const { times, clockMs } = inspector();
    const runId = randomUUID();
    const closedAtCreateRunId = randomUUID();
    const startedMs = await clockMs();

    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    await store.create(TENANT, closedAtCreateRunId, ["start", "end"], JOURNAL_VERSION, true, ROOT);
    const createdMs = await clockMs();
    const created = await times(runId);
    await store.append(TENANT, runId, 1, 1, ["step"], false);
    const appended = await times(runId);
    const claimedEpoch = await store.claim(TENANT, runId, 1, 2);
    const claimed = await times(runId);
    await store.append(TENANT, runId, claimedEpoch, 2, ["end"], true);
    const closedMs = await clockMs();
    const closed = await times(runId);
    const closedAtCreate = await times(closedAtCreateRunId);

    for (const stamped of [created, appended, claimed, closed, closedAtCreate]) {
      assert.equal(stamped.closed, stamped.closedAtMs !== null, JSON.stringify(stamped));
      assert.ok(Number.isInteger(stamped.createdAtMs), `created_at ${stamped.createdAtMs} is not whole ms`);
      assert.ok(stamped.closedAtMs === null || Number.isInteger(stamped.closedAtMs), `closed_at ${stamped.closedAtMs}`);
    }
    assertWithin(created.createdAtMs, startedMs, createdMs);
    assert.equal(created.closedAtMs, null);
    assert.deepEqual(appended, created);
    assert.deepEqual(claimed, created);
    assert.equal(closed.createdAtMs, created.createdAtMs);
    assertWithin(closed.closedAtMs, createdMs, closedMs);
    assertWithin(closedAtCreate.createdAtMs, startedMs, createdMs);
    assert.equal(closedAtCreate.closedAtMs, closedAtCreate.createdAtMs);
  });
}

test("sdk errors are named after their class", () => {
  const constructed: Readonly<Record<keyof typeof errors, HawserAgentsError>> = {
    HawserAgentsError: new errors.HawserAgentsError("message"),
    StartError: new errors.StartError("message"),
    AgentCycle: new errors.AgentCycle("message"),
    InvalidWorkflow: new errors.InvalidWorkflow("workflow.steps[0]", "problem"),
    McpServerUnavailable: new errors.McpServerUnavailable("docs"),
    McpLegacyServer: new errors.McpLegacyServer("docs", "2026-07-28"),
    MissingApiKey: new errors.MissingApiKey("message"),
    RunConflict: new errors.RunConflict("message"),
    RunNotFound: new errors.RunNotFound("message"),
    RunNotDeletable: new errors.RunNotDeletable("run-1", "open_run"),
    ApprovalNotPending: new errors.ApprovalNotPending("message"),
    ApprovalUnauthorized: new errors.ApprovalUnauthorized("run-1", "call-1"),
    AmbiguousApproval: new errors.AmbiguousApproval("call-1", ["run-1", "run-2"]),
    AgentMismatch: new errors.AgentMismatch("message"),
    StoreUnavailable: new errors.StoreUnavailable("message"),
    StoreMisconfigured: new errors.StoreMisconfigured("message"),
    TenantRunCap: new errors.TenantRunCap("message"),
    InvalidTenant: new errors.InvalidTenant("message"),
    StoreSchemaOutdated: new errors.StoreSchemaOutdated(EMPTY_SCHEMA_VERSION, SCHEMA_VERSION, "migrate"),
    StoreSchemaNewer: new errors.StoreSchemaNewer(NEWER_SCHEMA_VERSION, SCHEMA_VERSION),
    JournalError: new errors.JournalError("message"),
    JournalIncompatible: new errors.JournalIncompatible("message"),
    JournalKeyMissing: new errors.JournalKeyMissing("message"),
    JournalTampered: new errors.JournalTampered("message"),
    JournalSealCap: new errors.JournalSealCap("message"),
    MemoryExtensionMissing: new errors.MemoryExtensionMissing("CREATE EXTENSION vector", "0.8.0"),
    MemoryDimensionMismatch: new errors.MemoryDimensionMismatch("notes", 4, 3),
    MemoryIdExists: new errors.MemoryIdExists(["tea"]),
    MemoryUnavailable: new errors.MemoryUnavailable("message"),
    AgentFileError: new errors.AgentFileError("agent.json", "problem"),
    RunCancelled: new errors.RunCancelled("run-1"),
    CoreDefect: new errors.CoreDefect("message"),
  };

  for (const [exportName, error] of Object.entries(constructed)) {
    assert.equal(error.name, exportName);
    assert.ok(error instanceof HawserAgentsError);
  }
});

describe("memory", () => {
  const store = new InMemoryStore();

  storeContract(() => [store, store]);
});

test("InMemoryStore refuses encryption", () => {
  const options: StoreOptions = { encryption: { keys: [randomBytes(32)] } };

  assert.throws(() => new InMemoryStore(options), {
    name: "TypeError",
    message: "InMemoryStore takes no encryption: it keeps journals in memory only",
  });
});

test("InMemoryStore keeps tenantRunCap", async () => {
  const store = new InMemoryStore({ tenantRunCap: 2 });

  await store.create(TENANT, "first", [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT);
  await store.create(TENANT, "second", [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT);

  await assert.rejects(
    store.create(TENANT, "third", [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT),
    errors.TenantRunCap,
  );
});

describe("sqlite", () => {
  let directory: string;
  let file: string;
  let stores: readonly [SqliteStore, SqliteStore];
  let inspector: DatabaseSync;

  before(() => {
    directory = mkdtempSync(join(tmpdir(), "hawser-agents-sqlite-"));
    file = join(directory, "journal.db");
    stores = [new SqliteStore(file), new SqliteStore(file)];
    inspector = new DatabaseSync(file);
  });

  after(() => {
    inspector.close();
    for (const store of stores) {
      store.close();
    }
    rmSync(directory, { recursive: true });
  });

  storeContract(() => stores);

  sqlJournalContract(
    () => stores,
    () => ({
      deleteEntry: async (runId, seq) => {
        inspector.prepare("DELETE FROM hawser_agents_entries WHERE run_id = ? AND seq = ?").run(runId, seq);
      },
      renumberEntry: async (runId, seq, newSeq) => {
        inspector.prepare("UPDATE hawser_agents_entries SET seq = ? WHERE run_id = ? AND seq = ?").run(newSeq, runId, seq);
      },
      tenantOfEveryRow: async (runId) =>
        inspector
          .prepare(
            "SELECT tenant FROM hawser_agents_runs WHERE run_id = ? UNION ALL SELECT tenant FROM hawser_agents_entries WHERE run_id = ?",
          )
          .all(runId, runId)
          .map((row) => row["tenant"]),
    }),
  );

  runTimesContract(
    () => stores,
    () => ({
      times: async (runId) => {
        const row = inspector.prepare(`${SQLITE_RUN_TIMES} WHERE tenant = ? AND run_id = ?`).get(TENANT, runId);
        assert.ok(row !== undefined, `run ${runId} is not stored`);
        return runTimesOf(row);
      },
      clockMs: async () => Date.now(),
    }),
  );

  test("fresh store has v2 columns and indexes", async () => {
    await stores[0].load(TENANT, STORED_RUN);

    const timeColumns = inspector
      .prepare(
        "SELECT cid, name, type, \"notnull\", dflt_value, pk FROM pragma_table_xinfo('hawser_agents_runs') WHERE name IN ('created_at', 'closed_at') ORDER BY cid",
      )
      .all();
    const indexes = inspector
      .prepare("SELECT name, sql FROM sqlite_schema WHERE type = 'index' AND sql IS NOT NULL ORDER BY name")
      .all();

    assert.deepEqual(
      timeColumns.map((column) => ({ ...column })),
      [
        { cid: 8, name: "created_at", type: "INTEGER", notnull: 1, dflt_value: "0", pk: 0 },
        { cid: 9, name: "closed_at", type: "INTEGER", notnull: 0, dflt_value: null, pk: 0 },
      ],
    );
    assert.deepEqual(
      indexes.map((index) => ({ ...index })),
      [
        {
          name: "hawser_agents_runs_children",
          sql: "CREATE INDEX hawser_agents_runs_children ON hawser_agents_runs (tenant, parent_run_id) WHERE parent_run_id IS NOT NULL",
        },
        {
          name: "hawser_agents_runs_closed_roots",
          sql: "CREATE INDEX hawser_agents_runs_closed_roots ON hawser_agents_runs (tenant, closed_at, run_id) WHERE parent_run_id IS NULL AND closed_at IS NOT NULL",
        },
        {
          name: "hawser_agents_runs_open",
          sql: "CREATE INDEX hawser_agents_runs_open ON hawser_agents_runs (tenant, run_id) WHERE closed = 0",
        },
        {
          name: "hawser_agents_runs_roots",
          sql: "CREATE INDEX hawser_agents_runs_roots ON hawser_agents_runs (tenant, run_id) WHERE parent_run_id IS NULL",
        },
      ],
    );
  });

  test("durability pragmas", () => {
    const database = openJournalDatabase(join(directory, "pragmas.db"));

    try {
      assert.equal(database.prepare("PRAGMA journal_mode").get()?.["journal_mode"], "wal");
      assert.equal(database.prepare("PRAGMA synchronous").get()?.["synchronous"], SQLITE_SYNCHRONOUS_FULL);
      assert.equal(database.prepare("PRAGMA busy_timeout").get()?.["timeout"], SQLITE_BUSY_TIMEOUT_MS);
    } finally {
      database.close();
    }
  });

  test("locked is store unavailable", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    const holder = spawn(process.execPath, ["-e", HOLD_WRITE_LOCK_SCRIPT, file, String(LOCK_HOLD_MS)], {
      stdio: ["ignore", "pipe", "inherit"],
    });
    const holderExit = once(holder, "exit");

    try {
      await once(holder.stdout, "data");

      await assert.rejects(
        store.append(TENANT, runId, 1, 1, [ENTRY_MARKER], false),
        failure(StoreUnavailable, runId, "append"),
      );
    } finally {
      holder.kill();
      await holderExit;
    }

    await store.append(TENANT, runId, 1, 1, ["after lock"], false);
    assert.deepEqual(await store.load(TENANT, runId), openJournal(["start", "after lock"], 1));
  });

  test("waiting for a write lock held by another process leaves the event loop running", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    const holder = spawn(process.execPath, ["-e", HOLD_WRITE_LOCK_SCRIPT, file, String(SHORT_LOCK_HOLD_MS)], {
      stdio: ["ignore", "pipe", "inherit"],
    });
    const holderExit = once(holder, "exit");
    let lastTick = performance.now();
    let longestTickGapMs = 0;
    const ticker = setInterval(() => {
      const now = performance.now();
      longestTickGapMs = Math.max(longestTickGapMs, now - lastTick);
      lastTick = now;
    }, LOOP_TICK_MS);

    try {
      await once(holder.stdout, "data");
      lastTick = performance.now();

      await store.append(TENANT, runId, 1, 1, ["after short lock"], false);
      await delay(2 * LOOP_TICK_MS);
    } finally {
      clearInterval(ticker);
      holder.kill();
      await holderExit;
    }

    assert.ok(longestTickGapMs < LOOP_BLOCK_BUDGET_MS, `event loop stalled for ${longestTickGapMs} ms`);
    assert.deepEqual((await store.load(TENANT, runId))?.entries, ["start", "after short lock"]);
  });

  test("appends issued in one tick commit independently of a conflicting neighbour", async () => {
    const [store] = stores;
    const runId = randomUUID();
    const otherRunId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    await store.create(TENANT, otherRunId, ["start"], JOURNAL_VERSION, false, ROOT);

    const outcomes = await Promise.allSettled([
      store.append(TENANT, runId, 1, 1, ["first"], false),
      store.append(TENANT, runId, 1, 1, ["stale"], false),
      store.append(TENANT, otherRunId, 1, 1, ["other"], false),
      store.append(TENANT, runId, 1, 2, ["second"], false),
    ]);

    assert.deepEqual(
      outcomes.map(({ status }) => status),
      ["fulfilled", "rejected", "fulfilled", "fulfilled"],
    );
    assert.ok(outcomes[1].status === "rejected" && outcomes[1].reason instanceof RunConflict);
    assert.deepEqual((await store.load(TENANT, runId))?.entries, ["start", "first", "second"]);
    assert.deepEqual((await store.load(TENANT, otherRunId))?.entries, ["start", "other"]);
  });

  test("load of a half parent link written outside the store is a journal error", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    inspector.exec("PRAGMA ignore_check_constraints = ON");
    try {
      inspector.prepare("UPDATE hawser_agents_runs SET parent_effect = 1 WHERE run_id = ?").run(runId);
    } finally {
      inspector.exec("PRAGMA ignore_check_constraints = OFF");
    }

    await assert.rejects(store.load(TENANT, runId), failure(JournalError, runId, "parent"));
  });

  test("half parent link violates the parent check", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, PARENT);

    for (const half of HALF_PARENT_LINK_UPDATES) {
      assert.throws(
        () => inspector.prepare(`UPDATE hawser_agents_runs SET ${half} WHERE run_id = ?`).run(runId),
        SQLITE_PARENT_CHECK_VIOLATION,
      );
    }

    assert.deepEqual((await store.load(TENANT, runId))?.parent, PARENT);
  });

  test("newer store is refused without a write", async () => {
    const newerFile = join(directory, "newer.db");
    const current = new SqliteStore(newerFile);
    await current.create(TENANT, STORED_RUN, ["zero", "one"], JOURNAL_VERSION, false, ROOT);
    current.close();
    const upgrade = new DatabaseSync(newerFile);
    upgrade.exec(`PRAGMA user_version = ${NEWER_SCHEMA_VERSION}`);
    upgrade.close();
    const before = sqliteContents(newerFile, JOURNAL_TABLES);
    const store = new SqliteStore(newerFile);

    try {
      for (const [name, call] of EVERY_STORE_OPERATION) {
        await assert.rejects(call(store), schemaNewer, name);
      }
    } finally {
      store.close();
    }

    assert.deepEqual(sqliteContents(newerFile, JOURNAL_TABLES), before);
  });

  test("createSchema from two processes at once writes one schema", async (t) => {
    for (let round = 0; round < SCHEMA_RACE_ROUNDS; round += 1) {
      const racedFile = join(directory, `race-${round}.db`);
      const children = Array.from({ length: CONCURRENT_SCHEMA_PROCESSES }, () => new Child(t, CREATE_SCHEMA_CHILD, [racedFile]));
      for (const child of children) {
        assert.ok(await child.signalled(CREATE_SCHEMA_READY), `round ${round}: child exited before it was ready`);
      }

      for (const child of children) {
        child.release();
      }
      await Promise.all(children.map((child) => child.outcome()));

      const inspected = new DatabaseSync(racedFile);
      try {
        assert.equal(inspected.prepare("PRAGMA user_version").get()?.["user_version"], SCHEMA_VERSION, `round ${round}`);
      } finally {
        inspected.close();
      }
    }
  });

  test("createSchema is idempotent and refuses a newer store", async () => {
    const preparedFile = join(directory, "prepared.db");
    const prepared = new SqliteStore(preparedFile);
    try {
      await prepared.createSchema();
      await prepared.createSchema();
      assert.equal(await prepared.create(TENANT, STORED_RUN, ["start"], JOURNAL_VERSION, false, ROOT), 1);
    } finally {
      prepared.close();
    }
    const inspected = new DatabaseSync(preparedFile);
    inspected.exec(`PRAGMA user_version = ${NEWER_SCHEMA_VERSION}`);
    inspected.close();
    const newer = new SqliteStore(preparedFile);

    try {
      await assert.rejects(newer.createSchema(), schemaNewer);
    } finally {
      newer.close();
    }
  });

  test("an outdated store names its migrate command with the path quoted", async () => {
    const quotedDirectory = join(directory, "with space");
    mkdirSync(quotedDirectory);
    const outdatedFile = join(quotedDirectory, "outdated.db");
    const outdated = new DatabaseSync(outdatedFile);
    outdated.exec(`PRAGMA user_version = ${UNWRITTEN_SCHEMA_VERSION}`);
    outdated.close();
    const store = new SqliteStore(outdatedFile);

    try {
      await assert.rejects(
        store.load(TENANT, STORED_RUN),
        (error: unknown) =>
          error instanceof StoreSchemaOutdated &&
          error.command === `hawser-agents-migrate --sqlite '${outdatedFile}'`,
      );
    } finally {
      store.close();
    }
  });

  test("migrate refuses a schema version no release wrote", async () => {
    const unwrittenFile = join(directory, "unwritten.db");
    const unwritten = new DatabaseSync(unwrittenFile);
    unwritten.exec(`PRAGMA user_version = ${UNWRITTEN_SCHEMA_VERSION}`);
    unwritten.close();
    const store = new SqliteStore(unwrittenFile);

    try {
      await assert.rejects(store.migrate(), {
        name: "RangeError",
        message: `store schema version ${UNWRITTEN_SCHEMA_VERSION} is not a version hawser-agents ever wrote`,
      });
    } finally {
      store.close();
    }

    const inspected = new DatabaseSync(unwrittenFile);
    try {
      assert.equal(inspected.prepare("PRAGMA user_version").get()?.["user_version"], UNWRITTEN_SCHEMA_VERSION);
    } finally {
      inspected.close();
    }
  });
});

describe("postgres", needsPostgres, () => {
  let database: TestDatabase;
  let stores: readonly [PostgresStore, PostgresStore];
  let inspector: pg.Pool;
  const pools: pg.Pool[] = [];

  function openPool(config: pg.PoolConfig = {}): pg.Pool {
    const pool = new pg.Pool({ connectionString: database.connectionString, ...config });
    pools.push(pool);
    return pool;
  }

  before(async () => {
    database = await createTestDatabase();
    stores = [new PostgresStore(openPool()), new PostgresStore(openPool())];
    inspector = openPool();
    await stores[0].createSchema();
  });

  after(async () => {
    await Promise.all(pools.map((pool) => pool.end()));
    await database.drop();
  });

  storeContract(() => stores);

  sqlJournalContract(
    () => stores,
    () => ({
      deleteEntry: async (runId, seq) => {
        await inspector.query("DELETE FROM hawser_agents_entries WHERE run_id = $1 AND seq = $2", [runId, seq]);
      },
      renumberEntry: async (runId, seq, newSeq) => {
        await inspector.query("UPDATE hawser_agents_entries SET seq = $3 WHERE run_id = $1 AND seq = $2", [
          runId,
          seq,
          newSeq,
        ]);
      },
      tenantOfEveryRow: async (runId) => {
        const result = await inspector.query(
          "SELECT tenant FROM hawser_agents_runs WHERE run_id = $1 UNION ALL SELECT tenant FROM hawser_agents_entries WHERE run_id = $1",
          [runId],
        );
        return result.rows.map((row) => row.tenant);
      },
    }),
  );

  runTimesContract(
    () => stores,
    () => ({
      times: async (runId) => {
        const row = (await inspector.query(`${POSTGRES_RUN_TIMES} WHERE tenant = $1 AND run_id = $2`, [TENANT, runId])).rows.at(0);
        assert.ok(row !== undefined, `run ${runId} is not stored`);
        return runTimesOf(row);
      },
      clockMs: async () => Number((await inspector.query(POSTGRES_CLOCK_MS)).rows[0].now_ms),
    }),
  );

  test("fresh store has v2 columns, indexes and check", async () => {
    const timeColumns = await inspector.query(
      "SELECT column_name, ordinal_position, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_name = 'hawser_agents_runs' AND column_name IN ('created_at', 'closed_at') ORDER BY ordinal_position",
    );
    const indexes = await inspector.query(
      "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'hawser_agents_runs' AND indexname <> 'hawser_agents_runs_pkey' ORDER BY indexname",
    );
    const check = await inspector.query(
      "SELECT pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conname = $1",
      [CLOSED_AT_CHECK],
    );

    assert.deepEqual(timeColumns.rows, [
      {
        column_name: "created_at",
        ordinal_position: 9,
        data_type: "timestamp with time zone",
        is_nullable: "NO",
        column_default: null,
      },
      {
        column_name: "closed_at",
        ordinal_position: 10,
        data_type: "timestamp with time zone",
        is_nullable: "YES",
        column_default: null,
      },
    ]);
    assert.deepEqual(indexes.rows, [
      {
        indexname: "hawser_agents_runs_children",
        indexdef:
          "CREATE INDEX hawser_agents_runs_children ON public.hawser_agents_runs USING btree (tenant, parent_run_id) WHERE (parent_run_id IS NOT NULL)",
      },
      {
        indexname: "hawser_agents_runs_closed_roots",
        indexdef:
          "CREATE INDEX hawser_agents_runs_closed_roots ON public.hawser_agents_runs USING btree (tenant, closed_at, run_id) WHERE ((parent_run_id IS NULL) AND (closed_at IS NOT NULL))",
      },
      {
        indexname: "hawser_agents_runs_open",
        indexdef: "CREATE INDEX hawser_agents_runs_open ON public.hawser_agents_runs USING btree (tenant, run_id) WHERE (NOT closed)",
      },
      {
        indexname: "hawser_agents_runs_roots",
        indexdef:
          "CREATE INDEX hawser_agents_runs_roots ON public.hawser_agents_runs USING btree (tenant, run_id) WHERE (parent_run_id IS NULL)",
      },
    ]);
    assert.deepEqual(check.rows, [{ definition: "CHECK ((closed = (closed_at IS NOT NULL)))" }]);
  });

  test("closing without closed_at violates the check", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);

    for (const breach of CLOSED_AT_BREACHES) {
      await assert.rejects(inspector.query(`UPDATE hawser_agents_runs SET ${breach} WHERE run_id = $1`, [runId]), {
        code: CHECK_VIOLATION_SQLSTATE,
        constraint: CLOSED_AT_CHECK,
      });
    }

    assert.equal((await store.load(TENANT, runId))?.closed, false);
  });

  for (const [source, openNonDurablePool] of Object.entries(NON_DURABLE_SOURCES)) {
    test(`durable commit is forced whatever the source: ${source}`, () =>
      inOwnDatabase(async (own) => {
        const pool = await openNonDurablePool(own);
        const store = new PostgresStore(pool);
        await store.createSchema();
        await own.superuser.query(OBSERVE_SETTING_AT_COMMIT);
        const seenCommitting = (write: () => Promise<unknown>): Promise<string[]> =>
          settingsSeenCommitting(own.superuser, write);
        const [runA, runB] = ["run-a", "run-b"];

        const seen = {
          create: await seenCommitting(() => store.create(TENANT, runA, ["start"], JOURNAL_VERSION, false, ROOT)),
          control: await seenCommitting(() => pool.query(TOUCH_RUN_OUTSIDE_STORE, [runA])),
          claim: await seenCommitting(() => store.claim(TENANT, runA, 1, 1)),
          append: await seenCommitting(() => store.append(TENANT, runA, 2, 1, ["next"], false)),
          closingAppend: await seenCommitting(() => store.append(TENANT, runA, 2, 2, ["end"], true)),
          deleteTree: await seenCommitting(() => store.deleteTree(TENANT, runA)),
          closedCreate: await seenCommitting(() => store.create(TENANT, runB, ["start"], JOURNAL_VERSION, true, ROOT)),
          purgeClosed: await seenCommitting(() => store.purgeClosed(TENANT, FAR_FUTURE_CUTOFF_MS, undefined, PURGE_PAGE)),
        };

        assert.deepEqual(seen, {
          create: [DURABLE_COMMIT],
          control: [NON_DURABLE_COMMIT],
          claim: [DURABLE_COMMIT],
          append: [DURABLE_COMMIT],
          closingAppend: [DURABLE_COMMIT],
          deleteTree: [DURABLE_COMMIT],
          closedCreate: [DURABLE_COMMIT],
          purgeClosed: [DURABLE_COMMIT],
        });
      }),
    );
  }

  test("synchronous_commit local is kept", () =>
    inOwnDatabase(async (own) => {
      const store = new PostgresStore(own.openPool({ options: `-c synchronous_commit=${LOCAL_FLUSH_COMMIT}` }));
      await store.createSchema();
      await own.superuser.query(OBSERVE_SETTING_AT_COMMIT);
      const runId = randomUUID();

      await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
      await store.append(TENANT, runId, 1, 1, ["next"], false);

      assert.deepEqual(await settingsSeenAtCommit(own.superuser), [LOCAL_FLUSH_COMMIT]);
    }));

  test("a connection lost between statements of a transaction fails it without an unhandled error event", async () => {
    const pool = openPool();
    const poolErrors: Error[] = [];
    pool.on("error", (error) => poolErrors.push(error));

    await assert.rejects(
      inTransaction(pool, BEGIN_READ_COMMITTED, async (client) => {
        const { pid } = (await client.query("SELECT pg_backend_pid() AS pid")).rows[0] ?? {};
        await inspector.query("SELECT pg_terminate_backend($1)", [pid]);
        await delay(LOST_CONNECTION_SETTLE_MS);
        await client.query("SELECT 1");
      }),
      isTransientDriverFailure,
    );

    assert.deepEqual(poolErrors, []);
  });

  test("a store misconfiguration is reported once instead of retried", () =>
    inOwnDatabase(async (own) => {
      const serializablePool = own.openPool({ options: "-c default_transaction_isolation=serializable" });
      const settingProbes: string[] = [];
      const recording: PostgresPool = {
        query: (text, values) => {
          if (text === SELECT_SESSION_SETTINGS) {
            settingProbes.push(text);
          }
          return serializablePool.query(text, values);
        },
        connect: () => serializablePool.connect(),
      };

      await assert.rejects(
        new StoreCalls(new PostgresStore(recording)).load(TENANT, STORED_RUN),
        failure(StoreMisconfigured, "default_transaction_isolation"),
      );

      assert.equal(settingProbes.length, 1);
    }));

  test("createSchema idempotent and text column", async () => {
    const [first, second] = stores;
    const runId = randomUUID();
    await first.create(TENANT, runId, ["kept"], JOURNAL_VERSION, false, ROOT);

    await first.createSchema();
    await second.createSchema();

    assert.deepEqual(await first.load(TENANT, runId), openJournal(["kept"], 1));
    const column = await inspector.query(
      "SELECT data_type FROM information_schema.columns WHERE table_name = 'hawser_agents_entries' AND column_name = 'entry'",
    );
    assert.deepEqual(column.rows, [{ data_type: "text" }]);
  });

  test("concurrent createSchema writes one marker row", async () => {
    await onFreshDatabase(async (pool) => {
      const store = new PostgresStore(pool);

      await Promise.all(Array.from({ length: CONCURRENT_SCHEMA_CALLERS }, () => store.createSchema()));

      const marker = await pool.query("SELECT id, version FROM hawser_agents_schema");
      assert.deepEqual(marker.rows, [{ id: true, version: SCHEMA_VERSION }]);
      assert.equal(await store.create(TENANT, randomUUID(), ["start"], JOURNAL_VERSION, false, ROOT), 1);
    });
  });

  test("newer store is refused without a write", async () => {
    await onFreshDatabase(async (pool) => {
      const current = new PostgresStore(pool);
      await current.createSchema();
      await current.create(TENANT, STORED_RUN, ["zero", "one"], JOURNAL_VERSION, false, ROOT);
      await pool.query("UPDATE hawser_agents_schema SET version = $1", [NEWER_SCHEMA_VERSION]);
      const before = await postgresContents(pool, JOURNAL_TABLES);
      const store = new PostgresStore(pool);

      for (const [name, call] of EVERY_STORE_OPERATION) {
        await assert.rejects(call(store), schemaNewer, name);
      }
      await assert.rejects(store.createSchema(), schemaNewer);

      assert.deepEqual(await postgresContents(pool, JOURNAL_TABLES), before);
    });
  });

  test("empty database is an outdated store", async () => {
    await onFreshDatabase(async (pool) => {
      const store = new PostgresStore(pool);

      for (const [name, call] of EVERY_STORE_OPERATION) {
        await assert.rejects(
          call(store),
          (error: unknown) =>
            error instanceof StoreSchemaOutdated &&
            error.found === EMPTY_SCHEMA_VERSION &&
            error.expected === SCHEMA_VERSION,
          name,
        );
      }
    });
  });

  test("half parent link violates the parent check", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, PARENT);

    for (const half of HALF_PARENT_LINK_UPDATES) {
      await assert.rejects(inspector.query(`UPDATE hawser_agents_runs SET ${half} WHERE run_id = $1`, [runId]), {
        code: CHECK_VIOLATION_SQLSTATE,
        constraint: PARENT_CHECK,
      });
    }

    assert.deepEqual((await store.load(TENANT, runId))?.parent, PARENT);
  });

  test("create of an existing run does not wait for its uncommitted append", async () => {
    const [store] = stores;
    const runId = randomUUID();
    await store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    const appender = await inspector.connect();

    try {
      await appender.query("BEGIN");
      await appender.query("UPDATE hawser_agents_runs SET next_seq = next_seq WHERE run_id = $1", [runId]);
      const duplicate = store.create(TENANT, runId, [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT).then(
        () => "created",
        (error: unknown) => error,
      );
      const stillWaiting = delay(DUPLICATE_CREATE_BUDGET_MS, "still waiting", { ref: false });

      assert.ok(failure(RunConflict, runId, "create")(await Promise.race([duplicate, stillWaiting])));
    } finally {
      await appender.query("ROLLBACK");
      appender.release();
    }
  });

  test("same id creates of a new run take one slot and the rest conflict", async () => {
    const [store] = stores;
    const tenant = randomUUID();
    const runId = randomUUID();
    await store.create(tenant, randomUUID(), ["start"], JOURNAL_VERSION, false, ROOT);
    const holder = await inspector.connect();
    const observing = await inspector.connect();
    let created: Promise<PromiseSettledResult<number>[]>;

    try {
      await holder.query("BEGIN");
      await holder.query("SELECT 1 FROM hawser_agents_tenants WHERE tenant = $1 FOR UPDATE", [tenant]);
      created = Promise.allSettled(
        Array.from({ length: CONCURRENT_SCHEMA_CALLERS }, () => store.create(tenant, runId, ["start"], JOURNAL_VERSION, false, ROOT)),
      );
      await waitForLockWaiters(observing, CONCURRENT_SCHEMA_CALLERS);
    } finally {
      await holder.query("ROLLBACK");
      holder.release();
      observing.release();
    }

    soleWinner(await created);
    const openRuns = await inspector.query("SELECT open_runs FROM hawser_agents_tenants WHERE tenant = $1", [tenant]);
    assert.deepEqual(openRuns.rows, [{ open_runs: 2 }]);
    assert.deepEqual(await store.load(tenant, runId), openJournal(["start"], 1));
  });

  test("closing append locks the tenant row before the run row", async () => {
    const [store] = stores;
    const tenant = randomUUID();
    const runId = randomUUID();
    await store.create(tenant, runId, ["start"], JOURNAL_VERSION, false, ROOT);
    const creating = await inspector.connect();
    const observing = await inspector.connect();

    try {
      await creating.query("BEGIN");
      await creating.query("SELECT 1 FROM hawser_agents_tenants WHERE tenant = $1 FOR UPDATE", [tenant]);
      const closing = store.append(tenant, runId, 1, 1, ["end"], true);
      try {
        await waitForLockWaiters(observing, 1);
        await observing.query("BEGIN");
        await observing.query("SELECT 1 FROM hawser_agents_runs WHERE tenant = $1 AND run_id = $2 FOR UPDATE NOWAIT", [
          tenant,
          runId,
        ]);
        await observing.query("ROLLBACK");
      } finally {
        await creating.query("ROLLBACK");
        await closing;
      }
    } finally {
      await observing.query("ROLLBACK");
      observing.release();
      creating.release();
    }

    assert.equal((await store.load(tenant, runId))?.closed, true);
  });

  test("pool that does not default to read committed is store unavailable without a write", async () => {
    const [durable] = stores;
    const runId = randomUUID();

    for (const isolation of ["repeatable\\ read", "serializable"]) {
      const pool = openPool({ options: `-c default_transaction_isolation=${isolation}` });

      await assert.rejects(new PostgresStore(pool).createSchema(), failure(StoreUnavailable, "default_transaction_isolation"));
      await assert.rejects(
        new PostgresStore(pool).create(TENANT, runId, [ENTRY_MARKER], JOURNAL_VERSION, false, ROOT),
        failure(StoreUnavailable, "default_transaction_isolation"),
        isolation,
      );
    }
    assert.equal(await durable.load(TENANT, runId), undefined);
  });

  test("hot writes add no query", () =>
    inOwnDatabase(async (own) => {
      const pool = own.openPool();
      const statements: string[] = [];
      const counted = <T>(text: string, sent: Promise<T>): Promise<T> => {
        statements.push(text);
        return sent;
      };
      const store = new PostgresStore({
        query: (text, values) => counted(text, pool.query(text, values)),
        connect: async () => {
          const client = await pool.connect();
          return {
            query: (text, values) => counted(text, client.query(text, values)),
            release: (destroy) => client.release(destroy),
            on: (event, listener) => client.on(event, listener),
            removeListener: (event, listener) => client.removeListener(event, listener),
          };
        },
      });
      await store.createSchema();
      const runId = randomUUID();
      await store.load(TENANT, runId);
      const statementsOf = async (write: () => Promise<unknown>): Promise<string[]> => {
        const start = statements.length;
        await write();
        return statements.slice(start);
      };
      const leadingKeywords = (sent: readonly string[]): string[] =>
        sent.map((text) => text.trimStart().split(/\s/, 1)[0] ?? "");

      const creating = await statementsOf(() => store.create(TENANT, runId, ["start"], JOURNAL_VERSION, false, ROOT));
      const claiming = await statementsOf(() => store.claim(TENANT, runId, 1, 1));
      const appending = await statementsOf(() => store.append(TENANT, runId, 2, 1, ["end"], true));
      const deleting = await statementsOf(() => store.deleteTree(TENANT, runId));
      const purging = await statementsOf(() => store.purgeClosed(TENANT, FAR_FUTURE_CUTOFF_MS, undefined, PURGE_PAGE));

      assert.deepEqual(leadingKeywords([...creating, ...claiming, ...appending]), ["WITH", "UPDATE", "WITH"]);
      assert.deepEqual(deleting.slice(0, 2), [BEGIN_READ_COMMITTED, FORCE_DURABLE_COMMIT]);
      assert.deepEqual(purging.slice(0, 2), [BEGIN_READ_COMMITTED, FORCE_DURABLE_COMMIT]);
    }));

  test("unreachable server is store unavailable", async () => {
    const runId = randomUUID();
    const unreachable = new PostgresStore(openPool({ connectionString: CLOSED_PORT_DSN }));

    await assert.rejects(unreachable.load(TENANT, runId), failure(StoreUnavailable, runId, "load"));
  });

  test("exhausted pool is store unavailable", async () => {
    const runId = randomUUID();
    const pool = openPool({ max: 1, connectionTimeoutMillis: POOL_ACQUIRE_TIMEOUT_MS });
    const onlyClient = await pool.connect();

    try {
      await assert.rejects(new PostgresStore(pool).load(TENANT, runId), failure(StoreUnavailable, runId, "load"));
    } finally {
      onlyClient.release();
    }
  });

  test("driver failure classification", async () => {
    const cases: ReadonlyArray<readonly [code: string, transient: boolean]> = [
      ["57P01", true],
      ["08006", true],
      ["ECONNRESET", true],
      ["23505", false],
      ["57014", false],
    ];

    for (const [code, transient] of cases) {
      const driverFailure = Object.assign(new Error("driver failure"), { code });
      const failingPool = {
        query: () => Promise.reject(driverFailure),
        connect: () => Promise.reject(driverFailure),
      };
      const runId = randomUUID();
      const appended = new PostgresStore(failingPool).append(TENANT, runId, 1, 1, [ENTRY_MARKER], false);

      if (transient) {
        await assert.rejects(appended, failure(StoreUnavailable, runId, "append"), code);
      } else {
        await assert.rejects(appended, (error) => error === driverFailure, code);
      }
    }
  });
});
