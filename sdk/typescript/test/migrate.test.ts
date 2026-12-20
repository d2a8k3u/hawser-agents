import { describe, test, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { once } from "node:events";
import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { StoreSchemaNewer } from "../src/errors.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SCHEMA_VERSION, migrationStepsFrom } from "../src/stores/schema-version.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { DEFAULT_TENANT as TENANT } from "../src/stores/store.ts";
import { STORE_TABLES, createTestDatabase, needsPostgres, snapshotDatabase } from "./pg.ts";
import {
  CLOSED_AT_BREACHES,
  CLOSED_AT_CHECK,
  POSTGRES_CLOCK_MS,
  POSTGRES_RUN_TIMES,
  SQLITE_RUN_TIMES,
  runTimesOf,
  type RunTimes,
} from "./run-times.ts";

const EMPTY_SCHEMA_VERSION = 0;
const V1_SCHEMA_VERSION = 1;
const NEWER_SCHEMA_VERSION = SCHEMA_VERSION + 1;
const UNWRITTEN_SCHEMA_VERSION = -1;
const CREATE_SCHEMA_STEP = "create schema version 2";
const UPGRADE_V1_STEP = "upgrade schema version 1 to 2: add run times and run indexes";
const V1_STORES = fileURLToPath(new URL("../../../conformance/stores/v1/", import.meta.url));
const V1_RUN_COLUMNS =
  "SELECT tenant, run_id, next_seq, epoch, journal_version, closed, parent_run_id, parent_effect FROM hawser_agents_runs ORDER BY tenant, run_id";
const V1_ENTRIES = "SELECT tenant, run_id, seq, entry FROM hawser_agents_entries ORDER BY tenant, run_id, seq";
const V1_TENANTS = "SELECT tenant, open_runs FROM hawser_agents_tenants ORDER BY tenant";
const ORDERED_BY_RUN = " ORDER BY tenant, run_id";
const CHECK_VIOLATION_SQLSTATE = "23514";
const LOCK_NOT_AVAILABLE_SQLSTATE = "55P03";
const LOCKED_MIGRATE_BUDGET_MS = 4000;
const CREATE_MEMORY_SCHEMA_STEP = "create memory schema version 1";
const ROLLBACK_JOURNAL_MODE = "delete";
const JOURNAL_VERSION = 1;
const EXIT_DONE = 0;
const EXIT_FAILED = 1;
const EXIT_DRIVER_MISSING = 2;
const EXIT_MEMORY_DIMENSIONS_MISUSED = 2;
const SPAWN_BUDGET_MS = 60_000;
const PG_ADMIN_DSN_VARIABLE = "HAWSER_AGENTS_PG_DSN";
const DSN_VARIABLE = "HAWSER_AGENTS_MIGRATE_TEST_DSN";
const UNSET_VARIABLE = "HAWSER_AGENTS_MIGRATE_UNSET_DSN";
const DSN_MARKER = "dsn-password-marker";
const UNKNOWN_ROLE = "hawser_agents_unknown_role";
const INVALID_AUTHORIZATION_SQLSTATE = "28000";
const TEST_ONLY_FUNCTION = "test_only_key";
const CREATE_UNRELATED_TABLE = "CREATE TABLE unrelated (key INTEGER)";
const INDEX_BY_TEST_ONLY_FUNCTION = `CREATE INDEX unrelated_by_test_only_key ON unrelated (${TEST_ONLY_FUNCTION}(key))`;
const DROP_INDEX_BY_TEST_ONLY_FUNCTION = "DROP INDEX unrelated_by_test_only_key";

const SOURCE_BIN = fileURLToPath(new URL("../src/migrate.ts", import.meta.url));
const BUILT_DIST = fileURLToPath(new URL("../dist/", import.meta.url));
const BUILT_BIN = join(BUILT_DIST, "migrate.js");

type Migrating = SqliteStore | PostgresStore;

type Invocation = { readonly args: readonly string[]; readonly env: NodeJS.ProcessEnv };

type Exited = { readonly code: number | null; readonly output: string };

type Backend = {
  readonly store: Migrating;
  readonly bin: Invocation;
  rows(sql: string): Promise<readonly unknown[]>;
  contents(): Promise<unknown>;
  catalog(): Promise<unknown>;
  runTimes(): Promise<readonly RunTimes[]>;
  clockMs(): Promise<number>;
  version(): Promise<number>;
  markNewer(): Promise<void>;
  close(): Promise<void>;
};

type BackendFactory = {
  readonly name: string;
  readonly options: TestOptions;
  empty(): Promise<Backend>;
  v1(): Promise<Backend>;
};

function collectOutput(child: ChildProcessWithoutNullStreams): () => string {
  let output = "";
  child.stdout.setEncoding("utf8").on("data", (chunk: string) => (output += chunk));
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => (output += chunk));
  return () => output;
}

async function runProcess(command: string, args: readonly string[], env: NodeJS.ProcessEnv): Promise<Exited> {
  const child = spawn(command, args, { env, timeout: SPAWN_BUDGET_MS });
  const output = collectOutput(child);
  const closed = once(child, "close");
  child.stdin.end();
  const [code] = (await closed) as [number | null];
  return { code, output: output() };
}

function runNode(script: string, { args, env }: Invocation): Promise<Exited> {
  return runProcess(process.execPath, [script, ...args], env);
}

function sqliteRows(file: string, sql: string): Record<string, unknown>[] {
  const database = new DatabaseSync(file);
  try {
    return database
      .prepare(sql)
      .all()
      .map((row) => ({ ...row }));
  } finally {
    database.close();
  }
}

function sqliteBackend(file: string, directory: string): Backend {
  const store = new SqliteStore(file);
  return {
    store,
    bin: { args: ["--sqlite", file], env: process.env },
    rows: async (sql) => sqliteRows(file, sql),
    contents: async () => {
      const tables = sqliteRows(file, "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name");
      return {
        version: sqliteRows(file, "PRAGMA user_version"),
        schema: sqliteRows(file, "SELECT type, name, sql FROM sqlite_schema ORDER BY name"),
        rows: tables.map(({ name }) => sqliteRows(file, `SELECT * FROM ${String(name)}`).map((row) => JSON.stringify(row)).sort()),
      };
    },
    catalog: async () => ({
      columns: STORE_TABLES.map((table) => sqliteRows(file, `SELECT * FROM pragma_table_xinfo('${table}')`)),
      indexes: sqliteRows(file, "SELECT name, tbl_name, sql FROM sqlite_schema WHERE type = 'index' ORDER BY name"),
    }),
    runTimes: async () => sqliteRows(file, `${SQLITE_RUN_TIMES}${ORDERED_BY_RUN}`).map(runTimesOf),
    clockMs: async () => Date.now(),
    version: async () => Number(sqliteRows(file, "PRAGMA user_version")[0]?.["user_version"]),
    markNewer: async () => {
      sqliteRows(file, `PRAGMA user_version = ${NEWER_SCHEMA_VERSION}`);
    },
    close: async () => {
      store.close();
      rmSync(directory, { recursive: true, force: true });
    },
  };
}

const sqliteFactory: BackendFactory = {
  name: "sqlite",
  options: {},
  empty: async () => {
    const directory = mkdtempSync(join(tmpdir(), "hawser-agents-migrate-"));
    return sqliteBackend(join(directory, "empty.db"), directory);
  },
  v1: async () => {
    const { file, directory } = copyV1SqliteStore();
    return sqliteBackend(file, directory);
  },
};

function copyV1SqliteStore(): { readonly file: string; readonly directory: string } {
  const directory = mkdtempSync(join(tmpdir(), "hawser-agents-migrate-v1-"));
  const file = join(directory, "v1.db");
  cpSync(join(V1_STORES, "sqlite.db"), file);
  return { file, directory };
}

function indexByAFunctionTheStoreLacks(file: string): void {
  const database = new DatabaseSync(file);
  try {
    database.function(TEST_ONLY_FUNCTION, { deterministic: true }, (key) => Number(key));
    database.exec(CREATE_UNRELATED_TABLE);
    database.exec(INDEX_BY_TEST_ONLY_FUNCTION);
  } finally {
    database.close();
  }
}

async function restoreV1Dump(connectionString: string): Promise<void> {
  const client = new pg.Client({ connectionString });
  await client.connect();
  try {
    await client.query(readFileSync(join(V1_STORES, "postgres.sql"), "utf8"));
  } finally {
    await client.end();
  }
}

async function postgresBackend(seed?: (connectionString: string) => Promise<void>): Promise<Backend> {
  const database = await createTestDatabase();
  await seed?.(database.connectionString);
  const pool = new pg.Pool({ connectionString: database.connectionString });
  return {
    store: new PostgresStore(pool),
    bin: {
      args: ["--postgres-env", DSN_VARIABLE],
      env: { ...process.env, [DSN_VARIABLE]: database.connectionString },
    },
    rows: async (sql) => (await pool.query(sql)).rows,
    contents: () => snapshotDatabase(pool),
    catalog: async () => (await snapshotDatabase(pool)).catalog,
    runTimes: async () => (await pool.query(`${POSTGRES_RUN_TIMES}${ORDERED_BY_RUN}`)).rows.map(runTimesOf),
    clockMs: async () => Number((await pool.query(POSTGRES_CLOCK_MS)).rows[0].now_ms),
    version: async () => {
      const markers = (await pool.query("SELECT version FROM hawser_agents_schema")).rows;
      assert.equal(markers.length, 1, `${markers.length} schema marker rows`);
      return Number(markers[0].version);
    },
    markNewer: async () => {
      await pool.query("UPDATE hawser_agents_schema SET version = $1", [NEWER_SCHEMA_VERSION]);
    },
    close: async () => {
      await pool.end();
      await database.drop();
    },
  };
}

const postgresFactory: BackendFactory = {
  name: "postgres",
  options: needsPostgres,
  empty: () => postgresBackend(),
  v1: () => postgresBackend(restoreV1Dump),
};

async function withBackend(open: () => Promise<Backend>, work: (backend: Backend) => Promise<void>): Promise<void> {
  const backend = await open();
  try {
    await work(backend);
  } finally {
    await backend.close();
  }
}

function schemaNewer(error: unknown): true {
  assert.ok(error instanceof StoreSchemaNewer, `expected StoreSchemaNewer, got ${String(error)}`);
  assert.deepEqual([error.found, error.expected], [NEWER_SCHEMA_VERSION, SCHEMA_VERSION]);
  return true;
}

async function keptV1Rows(backend: Backend): Promise<readonly (readonly unknown[])[]> {
  return [await backend.rows(V1_RUN_COLUMNS), await backend.rows(V1_ENTRIES), await backend.rows(V1_TENANTS)];
}

function migrationContract(factory: BackendFactory): void {
  test("migrate v1 to v2", () =>
    withBackend(factory.v1, async (backend) => {
      const before = await backend.contents();
      const v1Rows = await keptV1Rows(backend);
      const upgrade = { found: V1_SCHEMA_VERSION, target: SCHEMA_VERSION, steps: [UPGRADE_V1_STEP] };

      assert.deepEqual(await backend.store.migrate({ dryRun: true }), { ...upgrade, applied: false });
      assert.deepEqual(await backend.contents(), before);

      const startedMs = await backend.clockMs();
      const applied = await backend.store.migrate();
      const finishedMs = await backend.clockMs();
      const rerun = await backend.store.migrate();

      assert.deepEqual(applied, { ...upgrade, applied: true });
      assert.deepEqual(rerun.steps, []);
      assert.equal(await backend.version(), SCHEMA_VERSION);
      assert.deepEqual(await keptV1Rows(backend), v1Rows);
      const times = await backend.runTimes();
      const migratedAtMs = times[0]?.createdAtMs ?? Number.NaN;
      assert.ok(startedMs <= migratedAtMs && migratedAtMs <= finishedMs, `${migratedAtMs} outside ${startedMs}..${finishedMs}`);
      assert.deepEqual(
        new Set(times.map(({ closed }) => closed)),
        new Set([true, false]),
        "fixture lacks an open or a closed run",
      );
      assert.deepEqual(
        times,
        times.map(({ closed }) => ({ closed, createdAtMs: migratedAtMs, closedAtMs: closed ? migratedAtMs : null })),
      );
    }));

  test("migrated schema equals fresh", () =>
    withBackend(factory.empty, (fresh) =>
      withBackend(factory.v1, async (migrated) => {
        await fresh.store.migrate();
        await migrated.store.migrate();

        assert.deepEqual(await migrated.catalog(), await fresh.catalog());
      }),
    ));

  test("failed upgrade leaves v1", () =>
    withBackend(factory.v1, async (backend) => {
      await backend.rows("CREATE INDEX hawser_agents_runs_open ON hawser_agents_runs (run_id)");
      const before = await backend.contents();

      await assert.rejects(backend.store.migrate(), (error: unknown) => {
        assert.ok(error instanceof Error && error.message.includes("hawser_agents_runs_open"), String(error));
        return true;
      });

      assert.equal(await backend.version(), V1_SCHEMA_VERSION);
      assert.deepEqual(await backend.contents(), before);
    }));

  test("empty store migrate creates the schema at the current version", () =>
    withBackend(factory.empty, async (backend) => {
      const report = await backend.store.migrate();

      assert.deepEqual([report.found, report.target, report.applied], [EMPTY_SCHEMA_VERSION, SCHEMA_VERSION, true]);
      assert.ok(report.steps.length > 0, "migrate lists no steps");
      assert.equal(await backend.version(), SCHEMA_VERSION);
      assert.equal(await backend.store.create(TENANT, "first-run", ["start"], JOURNAL_VERSION, false, undefined), 1);
    }));

  test("current store migrate is a no-op", () =>
    withBackend(factory.empty, async (backend) => {
      await backend.store.migrate();
      const created = await backend.contents();

      assert.deepEqual(await backend.store.migrate(), {
        found: SCHEMA_VERSION,
        target: SCHEMA_VERSION,
        steps: [],
        applied: false,
      });
      const bin = await runNode(SOURCE_BIN, backend.bin);

      assert.equal(bin.code, EXIT_DONE, bin.output);
      assert.deepEqual(await backend.contents(), created);
    }));

  test("dry run on an empty store writes nothing", () =>
    withBackend(factory.empty, async (backend) => {
      const before = await backend.contents();

      const planned = await backend.store.migrate({ dryRun: true });

      assert.deepEqual([planned.found, planned.target, planned.applied], [EMPTY_SCHEMA_VERSION, SCHEMA_VERSION, false]);
      assert.deepEqual(planned.steps, [CREATE_SCHEMA_STEP]);
      assert.deepEqual(await backend.contents(), before);
      assert.deepEqual((await backend.store.migrate()).steps, planned.steps);
    }));

  test("newer store migrate refused", () =>
    withBackend(factory.empty, async (backend) => {
      await backend.store.migrate();
      await backend.markNewer();
      const before = await backend.contents();

      await assert.rejects(backend.store.migrate(), schemaNewer);
      await assert.rejects(backend.store.migrate({ dryRun: true }), schemaNewer);
      const bin = await runNode(SOURCE_BIN, backend.bin);

      assert.equal(bin.code, EXIT_FAILED, bin.output);
      assert.ok(
        bin.output.includes(
          `failed: ${StoreSchemaNewer.name}: store schema is version ${NEWER_SCHEMA_VERSION}, newer than version ${SCHEMA_VERSION} this SDK supports; upgrade the SDK`,
        ),
        bin.output,
      );
      assert.deepEqual(await backend.contents(), before);
    }));
}

test("memory migrate reports the current schema", async () => {
  assert.deepEqual(await new InMemoryStore().migrate(), {
    found: SCHEMA_VERSION,
    target: SCHEMA_VERSION,
    steps: [],
    applied: false,
  });
});

test("migration steps by found version", () => {
  assert.deepEqual(migrationStepsFrom(EMPTY_SCHEMA_VERSION), [CREATE_SCHEMA_STEP]);
  assert.deepEqual(migrationStepsFrom(V1_SCHEMA_VERSION), [UPGRADE_V1_STEP]);
  assert.deepEqual(migrationStepsFrom(SCHEMA_VERSION), []);
  assert.throws(() => migrationStepsFrom(NEWER_SCHEMA_VERSION), schemaNewer);
  assert.throws(() => migrationStepsFrom(UNWRITTEN_SCHEMA_VERSION), RangeError);
});

for (const factory of [sqliteFactory, postgresFactory]) {
  describe(factory.name, factory.options, () => migrationContract(factory));
}

describe("sqlite upgrade", () => {
  test("failed VACUUM leaves v1 until a rerun", () =>
    withBackend(
      async () => {
        const { file, directory } = copyV1SqliteStore();
        indexByAFunctionTheStoreLacks(file);
        return sqliteBackend(file, directory);
      },
      async (backend) => {
        const before = await backend.contents();
        const upgrade = { found: V1_SCHEMA_VERSION, target: SCHEMA_VERSION, steps: [UPGRADE_V1_STEP] };

        await assert.rejects(backend.store.migrate(), (error: unknown) => {
          assert.ok(error instanceof Error && error.message.includes(`no such function: ${TEST_ONLY_FUNCTION}`), String(error));
          return true;
        });

        assert.equal(await backend.version(), V1_SCHEMA_VERSION);
        assert.deepEqual(await backend.contents(), before);
        assert.deepEqual(await backend.store.migrate({ dryRun: true }), { ...upgrade, applied: false });

        await backend.rows(DROP_INDEX_BY_TEST_ONLY_FUNCTION);
        assert.deepEqual(await backend.store.migrate(), { ...upgrade, applied: true });
        assert.equal(await backend.version(), SCHEMA_VERSION);
      },
    ));
});

describe("postgres upgrade", needsPostgres, () => {
  test("postgres upgrade keeps relfilenode", () =>
    withBackend(postgresFactory.v1, async (backend) => {
      const filenode = "SELECT pg_relation_filenode('hawser_agents_runs') AS filenode";
      const before = await backend.rows(filenode);

      await backend.store.migrate();

      assert.deepEqual(await backend.rows(filenode), before);
    }));

  test("closing without closed_at violates the check on a migrated store", () =>
    withBackend(postgresFactory.v1, async (backend) => {
      await backend.store.migrate();

      for (const breach of CLOSED_AT_BREACHES) {
        await assert.rejects(backend.rows(`UPDATE hawser_agents_runs SET ${breach} WHERE NOT closed`), {
          code: CHECK_VIOLATION_SQLSTATE,
          constraint: CLOSED_AT_CHECK,
        });
      }
      await assert.rejects(backend.rows("UPDATE hawser_agents_runs SET closed_at = NULL WHERE closed"), {
        code: CHECK_VIOLATION_SQLSTATE,
        constraint: CLOSED_AT_CHECK,
      });
    }));

  test("postgres migrate fails fast while the app holds runs", () =>
    withBackend(postgresFactory.v1, async (backend) => {
      const app = new pg.Client({ connectionString: backend.bin.env[DSN_VARIABLE] });
      await app.connect();
      let bin: Exited;
      let elapsedMs: number;
      try {
        await app.query("BEGIN");
        await app.query("SELECT 1 FROM hawser_agents_runs LIMIT 1");
        const startedMs = performance.now();
        bin = await runNode(SOURCE_BIN, backend.bin);
        elapsedMs = performance.now() - startedMs;
      } finally {
        await app.query("ROLLBACK");
        await app.end();
      }

      assert.equal(bin.code, EXIT_FAILED, bin.output);
      assert.ok(elapsedMs < LOCKED_MIGRATE_BUDGET_MS, `migrate waited ${elapsedMs} ms`);
      assert.ok(
        bin.output.includes(
          `(SQLSTATE ${LOCK_NOT_AVAILABLE_SQLSTATE}): another session holds a lock: stop the app, then rerun migrate`,
        ),
        bin.output,
      );
      assert.equal(await backend.version(), V1_SCHEMA_VERSION);
    }));

  test("concurrent postgres migrates upgrade once", () =>
    withBackend(postgresFactory.v1, async (backend) => {
      const reports = await Promise.all([backend.store.migrate(), backend.store.migrate()]);

      assert.deepEqual(
        reports.map(({ steps }) => steps).sort((left, right) => left.length - right.length),
        [[], [UPGRADE_V1_STEP]],
      );
      assert.equal(await backend.version(), SCHEMA_VERSION);
    }));
});

describe("hawser-agents-migrate", () => {
  function deniedRoleDsn(): string {
    const admin = process.env[PG_ADMIN_DSN_VARIABLE];
    assert.ok(admin !== undefined && admin !== "", `${PG_ADMIN_DSN_VARIABLE} is not set`);
    const dsn = new URL(admin);
    dsn.username = UNKNOWN_ROLE;
    dsn.password = DSN_MARKER;
    return dsn.href;
  }

  function assertHidesDsn(output: string, dsn: string): void {
    for (const secret of [dsn, DSN_MARKER, UNKNOWN_ROLE]) {
      assert.ok(!output.includes(secret), `output leaks ${secret}: ${output}`);
    }
  }

  test("bin bad password hides DSN", needsPostgres, async () => {
    const dsn = deniedRoleDsn();

    const bin = await runNode(SOURCE_BIN, {
      args: ["--postgres-env", DSN_VARIABLE],
      env: { ...process.env, [DSN_VARIABLE]: dsn },
    });

    assert.equal(bin.code, EXIT_FAILED, bin.output);
    assert.ok(bin.output.includes(INVALID_AUTHORIZATION_SQLSTATE), bin.output);
    assertHidesDsn(bin.output, dsn);
  });

  test("bin DSN on the command line refused without echo", needsPostgres, async () => {
    const dsn = deniedRoleDsn();

    for (const args of [["--postgres-env", dsn], ["--postgres-env", DSN_VARIABLE, dsn]]) {
      const bin = await runNode(SOURCE_BIN, { args, env: process.env });

      assert.equal(bin.code, EXIT_FAILED, bin.output);
      assertHidesDsn(bin.output, dsn);
    }
  });

  test("bin env var unset", async () => {
    const env = { ...process.env };
    delete env[UNSET_VARIABLE];

    const bin = await runNode(SOURCE_BIN, { args: ["--postgres-env", UNSET_VARIABLE], env });

    assert.equal(bin.code, EXIT_FAILED, bin.output);
    assert.ok(bin.output.includes(UNSET_VARIABLE), bin.output);
  });

  test("bin driver missing", needsPostgres, async () => {
    const directory = mkdtempSync(join(tmpdir(), "hawser-agents-migrate-without-pg-"));
    try {
      cpSync(BUILT_DIST, join(directory, "dist"), { recursive: true });
      writeFileSync(join(directory, "package.json"), JSON.stringify({ type: "module" }));

      const bin = await runNode(join(directory, "dist", "migrate.js"), {
        args: ["--postgres-env", DSN_VARIABLE],
        env: { ...process.env, [DSN_VARIABLE]: deniedRoleDsn() },
      });

      assert.equal(bin.code, EXIT_DRIVER_MISSING, bin.output);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("bin sqlite dry run of a missing file creates nothing", async () => {
    const directory = mkdtempSync(join(tmpdir(), "hawser-agents-migrate-missing-"));
    try {
      const bin = await runNode(SOURCE_BIN, {
        args: ["--sqlite", join(directory, "typo.db"), "--dry-run"],
        env: process.env,
      });

      assert.equal(bin.code, EXIT_DONE, bin.output);
      assert.deepEqual(readdirSync(directory), []);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("sqlite dry run leaves the journal mode alone", async () => {
    const directory = mkdtempSync(join(tmpdir(), "hawser-agents-migrate-journal-mode-"));
    const file = join(directory, "existing.db");
    const existing = new DatabaseSync(file);
    existing.exec("CREATE TABLE unrelated (id INTEGER)");
    existing.close();
    const store = new SqliteStore(file);
    try {
      const planned = await store.migrate({ dryRun: true });

      assert.ok(planned.steps.length > 0, "dry run lists no steps");
      assert.deepEqual(sqliteRows(file, "PRAGMA journal_mode"), [{ journal_mode: ROLLBACK_JOURNAL_MODE }]);
    } finally {
      store.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });

  test("bin sqlite happy path", () =>
    withBackend(sqliteFactory.empty, async (backend) => {
      const dryRun = await runNode(BUILT_BIN, { ...backend.bin, args: [...backend.bin.args, "--dry-run"] });
      assert.equal(dryRun.code, EXIT_DONE, dryRun.output);
      assert.ok(
        dryRun.output.startsWith(
          `schema version found: ${EMPTY_SCHEMA_VERSION}, target: ${SCHEMA_VERSION}\nstep: ${CREATE_SCHEMA_STEP}\n`,
        ),
        dryRun.output,
      );
      assert.ok(dryRun.output.endsWith("dry run, nothing written\n"), dryRun.output);
      assert.equal(await backend.version(), EMPTY_SCHEMA_VERSION);

      const migrated = await runNode(BUILT_BIN, backend.bin);
      assert.equal(migrated.code, EXIT_DONE, migrated.output);
      assert.ok(migrated.output.endsWith("migrated\n"), migrated.output);
      assert.equal(await backend.version(), SCHEMA_VERSION);
    }));
});

describe("hawser-agents-migrate --memory-dimensions", () => {
  const TWO_DIMENSIONS = ["--memory-dimensions", "8", "--memory-dimensions", "3"];
  const STEP_LINE = "step: ";
  const HNSW_INDEXES =
    "SELECT indexname FROM pg_indexes WHERE indexname LIKE 'hawser\\_agents\\_memory\\_hnsw\\_%' ORDER BY indexname";
  const MEMORY_TABLES = "SELECT to_regclass('hawser_agents_memory') IS NOT NULL AS created";

  function memoryMigration(backend: Backend, ...options: readonly string[]): Promise<Exited> {
    return runNode(SOURCE_BIN, { ...backend.bin, args: [...backend.bin.args, ...TWO_DIMENSIONS, ...options] });
  }

  function withVectorDatabase(work: (backend: Backend) => Promise<void>): Promise<void> {
    return withBackend(postgresFactory.empty, async (backend) => {
      await backend.rows("CREATE EXTENSION vector");
      await work(backend);
    });
  }

  test("creates the memory schema and one index per dimension, then has no steps", needsPostgres, () =>
    withVectorDatabase(async (backend) => {
      const first = await memoryMigration(backend);
      const marker = await backend.rows("SELECT version FROM hawser_agents_memory_schema");
      const indexes = await backend.rows(HNSW_INDEXES);
      const rerun = await memoryMigration(backend);

      assert.equal(first.code, EXIT_DONE, first.output);
      assert.ok(first.output.includes("memory schema version found: 0, target: 1\n"), first.output);
      assert.ok(first.output.endsWith("migrated\n"), first.output);
      assert.deepEqual(marker, [{ version: 1 }]);
      assert.deepEqual(indexes, [{ indexname: "hawser_agents_memory_hnsw_3" }, { indexname: "hawser_agents_memory_hnsw_8" }]);
      assert.equal(await backend.version(), SCHEMA_VERSION);
      assert.equal(rerun.code, EXIT_DONE, rerun.output);
      assert.ok(!rerun.output.includes(STEP_LINE), rerun.output);
      assert.ok(
        rerun.output.includes("memory schema version found: 1, target: 1\nalready current, nothing to do\n"),
        rerun.output,
      );
    }));

  test("adds only the index of a dimension that is new", needsPostgres, () =>
    withVectorDatabase(async (backend) => {
      await memoryMigration(backend);

      const added = await runNode(SOURCE_BIN, {
        ...backend.bin,
        args: [...backend.bin.args, "--memory-dimensions", "16"],
      });

      const steps = added.output.split("\n").filter((line) => line.startsWith(STEP_LINE));
      assert.equal(added.code, EXIT_DONE, added.output);
      assert.deepEqual(steps, [`${STEP_LINE}create index hawser_agents_memory_hnsw_16`], added.output);
    }));

  test("a dry run lists the memory steps and writes nothing", needsPostgres, () =>
    withVectorDatabase(async (backend) => {
      const dryRun = await memoryMigration(backend, "--dry-run");

      assert.equal(dryRun.code, EXIT_DONE, dryRun.output);
      assert.ok(dryRun.output.includes(`${STEP_LINE}${CREATE_MEMORY_SCHEMA_STEP}\n`), dryRun.output);
      assert.ok(dryRun.output.includes(`${STEP_LINE}create index hawser_agents_memory_hnsw_8\n`), dryRun.output);
      assert.ok(dryRun.output.includes(`${STEP_LINE}create index hawser_agents_memory_hnsw_3\n`), dryRun.output);
      assert.ok(dryRun.output.endsWith("dry run, nothing written\n"), dryRun.output);
      assert.deepEqual(await backend.rows(MEMORY_TABLES), [{ created: false }]);
    }));

  test("without the extension it fails and names the command to run", needsPostgres, () =>
    withBackend(postgresFactory.empty, async (backend) => {
      const bin = await memoryMigration(backend);

      assert.equal(bin.code, EXIT_FAILED, bin.output);
      assert.ok(bin.output.includes("MemoryExtensionMissing"), bin.output);
      assert.ok(bin.output.includes("CREATE EXTENSION vector"), bin.output);
      assert.deepEqual(await backend.rows(MEMORY_TABLES), [{ created: false }]);
    }));

  test("is a usage error with a SQLite store or a dimension outside 1 to 2,000", () =>
    withBackend(sqliteFactory.empty, async (backend) => {
      const outOfRange = ["0", "2001", "1.5", "eight", ""];
      const misuses = [
        [...backend.bin.args, "--memory-dimensions", "8"],
        ...outOfRange.map((dimensions) => ["--postgres-env", DSN_VARIABLE, "--memory-dimensions", dimensions]),
      ];

      for (const args of misuses) {
        const bin = await runNode(SOURCE_BIN, { args, env: process.env });

        assert.equal(bin.code, EXIT_MEMORY_DIMENSIONS_MISUSED, `${args.join(" ")}: ${bin.output}`);
        assert.ok(bin.output.startsWith("usage: hawser-agents-migrate "), bin.output);
      }
      assert.equal(await backend.version(), EMPTY_SCHEMA_VERSION);
    }));
});
