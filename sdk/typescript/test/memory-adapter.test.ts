import { describe, test, type TestContext, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import pg from "pg";

import {
  HawserAgentsError,
  MemoryDimensionMismatch,
  MemoryExtensionMissing,
  MemoryIdExists,
  StoreSchemaOutdated,
  StoreUnavailable,
} from "../src/errors.ts";
import { Memory, type MemoryHit, type MemoryPort, type MemoryRow } from "../src/memory.ts";
import { MIN_EXTENSION_VERSION } from "../src/stores/memory-schema.ts";
import { EXACT_SCAN_MAX_ITEMS, PostgresMemory } from "../src/stores/postgres-memory.ts";
import type { PostgresClient, PostgresPool } from "../src/stores/postgres.ts";
import { ExactMemory } from "./memory-port.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { logCapture } from "./telemetry.ts";

const TENANT = "tenant-a";
const OTHER_TENANT = "tenant-b";
const NAMESPACE = "notes";
const SMALL_DIMENSIONS = 3;
const WIDER_DIMENSIONS = 4;
const LARGE_DIMENSIONS = 8;
const FALLBACK_SCAN_ROWS = 3;
const APP_WRITE = { runId: undefined };
const DEFAULT_SHAPED_ID = `m${"0123456789abcdef".repeat(2)}:0`;
const MIGRATE_COMMAND = "hawser-agents-migrate --postgres-env <ENV_VAR_WITH_DSN> --memory-dimensions";
const READINESS_QUERY = "SELECT extversion FROM pg_extension WHERE extname = 'vector'";
const TENANT_PREDICATE = "tenant = $1";
const MEMORY_TABLES = /hawser_agents_memory(_namespaces)?(?![_a-z])/;
const LCG_SEED_SPREAD = 2_654_435_761;
const LCG_MULTIPLIER = 1_664_525;
const LCG_INCREMENT = 1_013_904_223;
const LCG_HALF_RANGE = 2 ** 31;
const SESSION_SETTING = /^SET LOCAL /;
const PER_ROW_QUERY_VECTOR = `<=> ($3)::vector(${LARGE_DIMENSIONS})`;
const PINNED_CUSTOM_PLAN = "SET LOCAL plan_cache_mode = force_custom_plan";
const UNFILTERED_HNSW_SETTINGS = [
  "SET LOCAL hnsw.iterative_scan = strict_order",
  "SET LOCAL hnsw.ef_search = 400",
  "SET LOCAL hnsw.max_scan_tuples = 100000",
  "SET LOCAL hnsw.scan_mem_multiplier = 4",
  "SET LOCAL enable_sort = off",
  PINNED_CUSTOM_PLAN,
];
const FILTERED_HNSW_SETTINGS = [
  "SET LOCAL hnsw.iterative_scan = strict_order",
  "SET LOCAL hnsw.ef_search = 100",
  "SET LOCAL hnsw.max_scan_tuples = 100000",
  "SET LOCAL hnsw.scan_mem_multiplier = 4",
  PINNED_CUSTOM_PLAN,
];
const HNSW_ORDER = "ORDER BY embedding::vector(";
const NAMESPACE_LOCK = "INSERT INTO hawser_agents_memory_namespaces";
const SEED_BATCH_ITEMS = 100;
const HNSW_ITEMS = 6_000;
const RARE_ITEMS = 3;
const PROBED_ITEM = 4_242;
const WRITERS = 2;
const WRITES_PER_WRITER = 50;
const LOCK_WAIT_POLL_MS = 20;
const LOCK_WAIT_POLLS = 250;
const DELETE_MAX_TARGETS = 1_000;
const SCORE_TOLERANCE = 1e-6;
const DEADLOCK_SQLSTATE = "40P01";
const LOCK_NOT_AVAILABLE_SQLSTATE = "55P03";
const READ_ONLY_TRANSACTION = "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY";
const INDEX_LOCK_WAIT_BUDGET_MS = 10_000;

type Recorded = { readonly text: string; readonly values: readonly unknown[] };

type Query = PostgresPool["query"];

type Database = {
  readonly raw: pg.Pool;
  readonly pool: PostgresPool;
  readonly statements: readonly Recorded[];
};

type OpenPort = (dimensions: number) => Promise<MemoryPort>;

function row(
  id: string,
  vector: readonly number[],
  metadata: MemoryRow["metadata"] = {},
  text = `text of ${id}`,
): MemoryRow {
  return { id, text, metadata, vector };
}

function intercepted(raw: pg.Pool, around: (query: Query) => Query): PostgresPool {
  return {
    query: around((text, values) => raw.query(text, values)),
    connect: async (): Promise<PostgresClient> => {
      const client = await raw.connect();
      return {
        query: around((text, values) => client.query(text, values)),
        release: (destroy) => client.release(destroy),
        on: (event, listener) => client.on(event, listener),
        removeListener: (event, listener) => client.removeListener(event, listener),
      };
    },
  };
}

async function openDatabase(t: TestContext): Promise<Database> {
  const database = await createTestDatabase();
  const raw = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await raw.end();
    await database.drop();
  });
  const statements: Recorded[] = [];
  const pool = intercepted(raw, (query) => (text, values) => {
    statements.push({ text, values: values ?? [] });
    return query(text, values);
  });
  return { raw, pool, statements };
}

async function openVectorDatabase(t: TestContext): Promise<Database> {
  const database = await openDatabase(t);
  await database.raw.query("CREATE EXTENSION vector");
  return database;
}

async function migrated(pool: PostgresPool, dimensions: number): Promise<PostgresMemory> {
  const memory = new PostgresMemory(pool, { dimensions });
  await memory.migrate();
  return memory;
}

async function accounting(raw: pg.Pool): Promise<{ items: number; rows: number }> {
  const counted = await raw.query(
    "SELECT (SELECT items FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2) AS items, (SELECT count(*)::int FROM hawser_agents_memory WHERE tenant = $1 AND namespace = $2) AS rows",
    [TENANT, NAMESPACE],
  );
  return { items: counted.rows[0].items, rows: counted.rows[0].rows };
}

function rejectedWith<E extends Error>(
  type: abstract new (...args: never[]) => E,
  check: (error: E) => void,
): (error: unknown) => true {
  return (error) => {
    assert.ok(error instanceof type, String(error));
    check(error);
    return true;
  };
}

function ids(hits: readonly MemoryHit[]): string[] {
  return hits.map((hit) => hit.id);
}

function assertTenantBound(statements: readonly Recorded[], tenant: string): void {
  const onMemoryTables = statements.filter(({ text }) => MEMORY_TABLES.test(text));
  assert.ok(onMemoryTables.length > 0, "no statement reached the memory tables");
  for (const { text, values } of onMemoryTables) {
    assert.ok(text.includes(TENANT_PREDICATE), `statement without a tenant predicate: ${text}`);
    assert.equal(values[0], tenant, `statement bound to another tenant: ${text}`);
  }
}

function largeVector(index: number): number[] {
  let state = (index + 1) * LCG_SEED_SPREAD;
  return Array.from({ length: LARGE_DIMENSIONS }, () => {
    state = (Math.imul(state, LCG_MULTIPLIER) + LCG_INCREMENT) >>> 0;
    return state / LCG_HALF_RANGE - 1;
  });
}

function largeItem(index: number): MemoryRow {
  return row(`item-${index}`, largeVector(index), index < RARE_ITEMS ? { rare: true } : { rare: false });
}

function sqlLiteral(value: unknown): string {
  if (value === null) {
    return "NULL";
  }
  return typeof value === "number" ? String(value) : `'${String(value).replaceAll("'", "''")}'`;
}

async function genericPlan(raw: pg.Pool, statement: Recorded): Promise<string> {
  const client = await raw.connect();
  try {
    await client.query("BEGIN");
    await client.query("SET LOCAL plan_cache_mode = force_generic_plan");
    await client.query(`PREPARE searched AS ${statement.text}`);
    const explained = await client.query<{ "QUERY PLAN": string }>(
      `EXPLAIN (VERBOSE) EXECUTE searched(${statement.values.map(sqlLiteral).join(", ")})`,
    );
    return explained.rows.map((line) => line["QUERY PLAN"]).join("\n");
  } finally {
    await client.query("ROLLBACK");
    await client.query("DEALLOCATE ALL");
    client.release();
  }
}

async function seed(memory: MemoryPort, from: number, until: number): Promise<void> {
  for (let start = from; start < until; start += SEED_BATCH_ITEMS) {
    const batchItems = Math.min(SEED_BATCH_ITEMS, until - start);
    const batch = Array.from({ length: batchItems }, (_, offset) => largeItem(start + offset));
    await memory.write(TENANT, NAMESPACE, batch, APP_WRITE);
  }
}

async function untilABackendWaitsForALock(raw: pg.Pool): Promise<void> {
  for (let poll = 0; poll < LOCK_WAIT_POLLS; poll += 1) {
    const waiting = await raw.query(
      "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
    );
    if (waiting.rows.length > 0) {
      return;
    }
    await sleep(LOCK_WAIT_POLL_MS);
  }
  assert.fail("no backend waited for a lock");
}

const portFactories: readonly {
  readonly name: string;
  readonly options: TestOptions;
  open(t: TestContext): Promise<OpenPort>;
}[] = [
  {
    name: "PostgresMemory",
    options: needsPostgres,
    open: async (t) => {
      const database = await openVectorDatabase(t);
      return (dimensions) => migrated(database.pool, dimensions);
    },
  },
  {
    name: "exact in-memory port",
    options: {},
    open: async () => {
      const port = new ExactMemory();
      return async () => port;
    },
  },
];

for (const factory of portFactories) {
  describe(`memory port contract: ${factory.name}`, factory.options, () => {
    test("ranks by cosine, narrows by filter and counts deleted items", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);

      const written = await memory.write(
        TENANT,
        NAMESPACE,
        [
          row("east", [1, 0, 0], { kind: "fact" }),
          row("north-east", [1, 1, 0], { kind: "fact" }),
          row("north", [0, 1, 0], { kind: "note" }),
        ],
        APP_WRITE,
      );
      const nearest = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 2, undefined);
      const notes = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 3, { kind: "note" });
      const deleted = await memory.delete(TENANT, NAMESPACE, { ids: ["east", "never-written"] });
      const remaining = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 3, undefined);
      const deletedFromUnwrittenNamespace = await memory.delete(TENANT, "never-written", { ids: ["east"] });
      const foundInUnwrittenNamespace = await memory.search(TENANT, "never-written", [1, 0, 0], 3, undefined);

      assert.equal(deletedFromUnwrittenNamespace, 0);
      assert.deepEqual(ids(foundInUnwrittenNamespace), []);
      assert.deepEqual(written, ["east", "north-east", "north"]);
      assert.deepEqual(
        nearest.map(({ id, text, metadata }) => ({ id, text, metadata })),
        [
          { id: "east", text: "text of east", metadata: { kind: "fact" } },
          { id: "north-east", text: "text of north-east", metadata: { kind: "fact" } },
        ],
      );
      assert.ok(Math.abs((nearest[0]?.score ?? 0) - 1) < SCORE_TOLERANCE, `score ${nearest[0]?.score}`);
      assert.ok(Math.abs((nearest[1]?.score ?? 0) - Math.SQRT1_2) < SCORE_TOLERANCE, `score ${nearest[1]?.score}`);
      assert.deepEqual(ids(notes), ["north"]);
      assert.equal(deleted, 1);
      assert.deepEqual(ids(remaining), ["north-east", "north"]);
    });

    test("a tenant neither finds nor deletes another tenant's items", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      await memory.write(TENANT, NAMESPACE, [row("a-1", [1, 0, 0], {}, "the same fact")], APP_WRITE);
      await memory.write(OTHER_TENANT, NAMESPACE, [row("b-1", [1, 0, 0], {}, "the same fact")], APP_WRITE);

      const found = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined);
      const deletedAcrossTenants = await memory.delete(OTHER_TENANT, NAMESPACE, { ids: ["a-1"] });
      const kept = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined);

      assert.deepEqual(ids(found), ["a-1"]);
      assert.equal(deletedAcrossTenants, 0);
      assert.deepEqual(ids(kept), ["a-1"]);
    });

    test("a model write cannot take an id another run or the app owns", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      await memory.write(TENANT, NAMESPACE, [row("x", [1, 0, 0], {}, "first")], { runId: "r1" });

      await assert.rejects(
        memory.write(TENANT, NAMESPACE, [row("x", [0, 1, 0], {}, "planted"), row("y", [0, 1, 0])], { runId: "r2" }),
        rejectedWith(MemoryIdExists, (error) => {
          assert.ok(error instanceof HawserAgentsError);
          assert.deepEqual(error.ids, ["x"]);
        }),
      );
      const afterRefusal = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined);
      await memory.write(TENANT, NAMESPACE, [row("x", [1, 0, 0], {}, "rewritten by its run")], { runId: "r1" });
      const afterOwnRewrite = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined);
      await memory.write(TENANT, NAMESPACE, [row("x", [1, 0, 0], {}, "replaced by the app")], APP_WRITE);
      const afterAppWrite = await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined);
      await assert.rejects(memory.write(TENANT, NAMESPACE, [row("x", [1, 0, 0])], { runId: "r1" }), MemoryIdExists);

      assert.deepEqual(
        afterRefusal.map(({ id, text }) => ({ id, text })),
        [{ id: "x", text: "first" }],
      );
      assert.deepEqual(
        afterOwnRewrite.map(({ text }) => text),
        ["rewritten by its run"],
      );
      assert.deepEqual(
        afterAppWrite.map(({ text }) => text),
        ["replaced by the app"],
      );
    });

    test("delete by run ids removes only those runs' items", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      await memory.write(TENANT, NAMESPACE, [row("r1-a", [1, 0, 0]), row("r1-b", [1, 1, 0])], { runId: "r1" });
      const secondRun = [row("r2-a", [0, 1, 0]), row(DEFAULT_SHAPED_ID, [0, 1, 1])];
      await memory.write(TENANT, NAMESPACE, secondRun, { runId: "r2" });
      await memory.write(TENANT, NAMESPACE, [row("app-a", [0, 0, 1])], APP_WRITE);

      const deletedByRun = await memory.delete(TENANT, NAMESPACE, { runIds: ["r1"] });
      const afterRunDelete = await memory.search(TENANT, NAMESPACE, [1, 1, 1], 5, undefined);
      const deletedById = await memory.delete(TENANT, NAMESPACE, { ids: [DEFAULT_SHAPED_ID] });
      const afterIdDelete = await memory.search(TENANT, NAMESPACE, [1, 1, 1], 5, undefined);

      assert.equal(deletedByRun, 2);
      assert.deepEqual(ids(afterRunDelete).sort(), ["app-a", DEFAULT_SHAPED_ID, "r2-a"].sort());
      assert.equal(deletedById, 1);
      assert.deepEqual(ids(afterIdDelete).sort(), ["app-a", "r2-a"]);
    });

    test("a namespace refuses vectors of another dimension", async (t) => {
      const open = await factory.open(t);
      const narrow = await open(SMALL_DIMENSIONS);
      const wide = await open(WIDER_DIMENSIONS);
      await narrow.write(TENANT, NAMESPACE, [row("kept", [1, 0, 0])], APP_WRITE);

      await assert.rejects(
        wide.write(TENANT, NAMESPACE, [row("refused", [1, 0, 0, 0])], APP_WRITE),
        rejectedWith(MemoryDimensionMismatch, ({ namespace, found, expected }) =>
          assert.deepEqual([namespace, found, expected], [NAMESPACE, WIDER_DIMENSIONS, SMALL_DIMENSIONS]),
        ),
      );
      await assert.rejects(wide.search(TENANT, NAMESPACE, [1, 0, 0, 0], 5, undefined), MemoryDimensionMismatch);

      assert.deepEqual(ids(await narrow.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined)), ["kept"]);
    });

    test("a vector without a finite direction is refused", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      await memory.write(TENANT, NAMESPACE, [row("east", [1, 0, 0])], APP_WRITE);

      for (const vector of [
        [0, 0, 0],
        [Number.NaN, 0, 1],
        [Number.POSITIVE_INFINITY, 0, 1],
      ]) {
        await assert.rejects(memory.write(TENANT, NAMESPACE, [row("refused", vector)], APP_WRITE), RangeError);
        await assert.rejects(memory.search(TENANT, NAMESPACE, vector, 2, undefined), RangeError);
      }

      assert.deepEqual(ids(await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined)), ["east"]);
    });

    test("a write refuses one id twice", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);

      await assert.rejects(
        memory.write(TENANT, NAMESPACE, [row("twice", [1, 0, 0]), row("twice", [0, 1, 0])], APP_WRITE),
        RangeError,
      );

      assert.deepEqual(ids(await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, undefined)), []);
    });

    test("items of equal score rank by id", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      await memory.write(TENANT, NAMESPACE, [row("b", [1, 0, 0]), row("c", [2, 0, 0]), row("a", [3, 0, 0])], APP_WRITE);

      assert.deepEqual(ids(await memory.search(TENANT, NAMESPACE, [1, 0, 0], 2, undefined)), ["a", "b"]);
    });

    test("delete takes exactly one list of 1 to 1,000 targets", async (t) => {
      const memory = await (await factory.open(t))(SMALL_DIMENSIONS);
      const tooMany = Array.from({ length: DELETE_MAX_TARGETS + 1 }, (_, index) => `id-${index}`);

      const refused = [
        {},
        { ids: ["a"], runIds: ["r1"] },
        { ids: [] },
        { runIds: [] },
        { ids: tooMany },
        { runIds: tooMany },
      ];

      for (const options of refused) {
        await assert.rejects(memory.delete(TENANT, NAMESPACE, options), RangeError);
      }
    });
  });
}

describe("PostgresMemory", () => {
  test("every statement on the memory tables is bound to the caller's tenant", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    const afterMigration = database.statements.length;

    await memory.write(TENANT, NAMESPACE, [row("a", [1, 0, 0])], APP_WRITE);
    await memory.write(TENANT, NAMESPACE, [row("b", [0, 1, 0])], { runId: "r1" });
    await memory.search(TENANT, NAMESPACE, [1, 0, 0], 5, { kind: "fact" });
    await memory.delete(TENANT, NAMESPACE, { ids: ["a"] });
    await memory.delete(TENANT, NAMESPACE, { runIds: ["r1"] });

    assertTenantBound(database.statements.slice(afterMigration), TENANT);
  });

  test("a write runs as one transaction of two statements", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    await memory.search(TENANT, NAMESPACE, [1, 0, 0], 1, undefined);
    const beforeWrite = database.statements.length;

    await memory.write(TENANT, NAMESPACE, [row("a", [1, 0, 0]), row("b", [0, 1, 0])], APP_WRITE);

    const sent = database.statements.slice(beforeWrite).map(({ text }) => text);
    assert.equal(sent.length, 4, sent.join("\n"));
    assert.match(sent[0] ?? "", /^BEGIN/);
    assert.equal(sent[3], "COMMIT");
  });

  test("a dimension mismatch adds no item rows and leaves items unchanged", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const narrow = await migrated(database.pool, SMALL_DIMENSIONS);
    const wide = await migrated(database.pool, WIDER_DIMENSIONS);
    await narrow.write(TENANT, NAMESPACE, [row("kept", [1, 0, 0])], APP_WRITE);

    await assert.rejects(
      wide.write(TENANT, NAMESPACE, [row("refused", [1, 0, 0, 0])], APP_WRITE),
      MemoryDimensionMismatch,
    );
    await assert.rejects(
      narrow.write(TENANT, NAMESPACE, [row("too-long", [1, 0, 0, 0])], APP_WRITE),
      rejectedWith(MemoryDimensionMismatch, (error) =>
        assert.deepEqual([error.found, error.expected], [WIDER_DIMENSIONS, SMALL_DIMENSIONS]),
      ),
    );

    assert.deepEqual(await accounting(database.raw), { items: 1, rows: 1 });
  });

  test("concurrent writers keep items exact", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);

    await Promise.all(
      Array.from({ length: WRITERS }, async (_, writer) => {
        for (let write = 0; write < WRITES_PER_WRITER; write += 1) {
          await memory.write(TENANT, NAMESPACE, [row(`w${writer}-${write}`, [1, writer, write])], APP_WRITE);
        }
      }),
    );

    assert.deepEqual(await accounting(database.raw), {
      items: WRITERS * WRITES_PER_WRITER,
      rows: WRITERS * WRITES_PER_WRITER,
    });
  });

  test("items counts only newly inserted rows", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    await memory.write(TENANT, NAMESPACE, [row("app", [1, 0, 0])], APP_WRITE);
    await memory.write(TENANT, NAMESPACE, [row("model", [0, 1, 0])], { runId: "r1" });

    await memory.write(TENANT, NAMESPACE, [row("app", [1, 1, 0])], APP_WRITE);
    const afterAppUpsert = await accounting(database.raw);
    await memory.write(TENANT, NAMESPACE, [row("model", [0, 1, 1])], { runId: "r1" });
    const afterSameRunRewrite = await accounting(database.raw);
    await memory.write(TENANT, NAMESPACE, [row("app", [1, 0, 1]), row("fresh", [0, 0, 1])], APP_WRITE);
    const afterMixedWrite = await accounting(database.raw);

    assert.deepEqual(afterAppUpsert, { items: 2, rows: 2 });
    assert.deepEqual(afterSameRunRewrite, { items: 2, rows: 2 });
    assert.deepEqual(afterMixedWrite, { items: 3, rows: 3 });
  });

  test("a refused model write changes no row and no count", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    await memory.write(TENANT, NAMESPACE, [row("x", [1, 0, 0])], { runId: "r1" });

    await assert.rejects(
      memory.write(TENANT, NAMESPACE, [row("x", [0, 1, 0]), row("y", [0, 1, 0])], { runId: "r2" }),
      MemoryIdExists,
    );

    assert.deepEqual(await accounting(database.raw), { items: 1, rows: 1 });
  });

  test("deletes decrement items by the rows they removed", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    await memory.write(TENANT, NAMESPACE, [row("r1-a", [1, 0, 0]), row("r1-b", [1, 1, 0])], { runId: "r1" });
    await memory.write(TENANT, NAMESPACE, [row("app-a", [0, 0, 1]), row("app-b", [0, 1, 1])], APP_WRITE);

    await memory.delete(TENANT, NAMESPACE, { runIds: ["r1"] });
    const afterRunDelete = await accounting(database.raw);
    await memory.delete(TENANT, NAMESPACE, { ids: ["app-a", "never-written"] });
    const afterIdDelete = await accounting(database.raw);

    assert.deepEqual(afterRunDelete, { items: 2, rows: 2 });
    assert.deepEqual(afterIdDelete, { items: 1, rows: 1 });
  });

  test("a delete racing a write of the same id finishes with items exact", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, SMALL_DIMENSIONS);
    await memory.write(TENANT, NAMESPACE, [row("contested", [1, 0, 0])], APP_WRITE);
    const namespaceLocked = Promise.withResolvers<void>();
    const writerMayContinue = Promise.withResolvers<void>();
    const heldAfterNamespaceLock = intercepted(database.raw, (query) => async (text, values) => {
      const result = await query(text, values);
      if (text.includes(NAMESPACE_LOCK)) {
        namespaceLocked.resolve();
        await writerMayContinue.promise;
      }
      return result;
    });
    const writer = new PostgresMemory(heldAfterNamespaceLock, { dimensions: SMALL_DIMENSIONS });

    const writing = writer.write(TENANT, NAMESPACE, [row("contested", [0, 1, 0])], APP_WRITE);
    await namespaceLocked.promise;
    const deleting = memory.delete(TENANT, NAMESPACE, { ids: ["contested"] });
    await untilABackendWaitsForALock(database.raw);
    writerMayContinue.resolve();
    const outcomes = await Promise.allSettled([writing, deleting]);

    const sqlstates = outcomes.map((outcome) => (outcome.status === "rejected" ? outcome.reason?.code : undefined));
    assert.ok(!sqlstates.includes(DEADLOCK_SQLSTATE), "the delete and the write deadlocked");
    assert.deepEqual(
      outcomes.map((outcome) => outcome.status),
      ["fulfilled", "fulfilled"],
    );
    const counted = await accounting(database.raw);
    assert.equal(counted.items, counted.rows);
  });

  test("without the extension it stops after the readiness query", needsPostgres, async (t) => {
    const database = await openDatabase(t);
    const memory = new PostgresMemory(database.pool, { dimensions: SMALL_DIMENSIONS });

    await assert.rejects(
      memory.write(TENANT, NAMESPACE, [row("a", [1, 0, 0])], APP_WRITE),
      rejectedWith(MemoryExtensionMissing, (error) => assert.equal(error.command, "CREATE EXTENSION vector")),
    );
    const sentByTheWrite = database.statements.map(({ text }) => text);
    await assert.rejects(memory.migrate(), MemoryExtensionMissing);
    const tables = await database.raw.query("SELECT to_regclass('hawser_agents_memory_schema') IS NULL AS absent");

    assert.deepEqual(sentByTheWrite, [READINESS_QUERY]);
    assert.equal(tables.rows[0].absent, true);
  });

  test("an extension older than 0.8.0 names the update command", async () => {
    const outdated: PostgresPool = {
      query: async () => ({ rows: [{ extversion: "0.7.4" }], rowCount: 1 }),
      connect: async () => assert.fail("no transaction is opened"),
    };
    const memory = new PostgresMemory(outdated, { dimensions: SMALL_DIMENSIONS });

    await assert.rejects(
      memory.search(TENANT, NAMESPACE, [1, 0, 0], 1, undefined),
      rejectedWith(MemoryExtensionMissing, (error) => {
        assert.equal(error.command, "ALTER EXTENSION vector UPDATE");
        assert.ok(error.message.includes(`version ${MIN_EXTENSION_VERSION} or newer`), error.message);
      }),
    );
  });

  test("a missing schema or dimension index names the migrate command", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const unmigrated = new PostgresMemory(database.pool, { dimensions: SMALL_DIMENSIONS });

    await assert.rejects(
      unmigrated.search(TENANT, NAMESPACE, [1, 0, 0], 1, undefined),
      rejectedWith(StoreSchemaOutdated, ({ found, expected, command }) =>
        assert.deepEqual([found, expected, command], [0, 1, `${MIGRATE_COMMAND} ${SMALL_DIMENSIONS}`]),
      ),
    );
    await unmigrated.migrate();
    const withoutItsIndex = new PostgresMemory(database.pool, { dimensions: WIDER_DIMENSIONS });

    await assert.rejects(
      withoutItsIndex.search(TENANT, NAMESPACE, [1, 0, 0, 0], 1, undefined),
      rejectedWith(StoreSchemaOutdated, ({ command }) =>
        assert.equal(command, `${MIGRATE_COMMAND} ${WIDER_DIMENSIONS}`),
      ),
    );
    assert.deepEqual(ids(await unmigrated.search(TENANT, NAMESPACE, [1, 0, 0], 1, undefined)), []);
  });

  test("migrate lists its steps on a dry run, applies them once and then has none", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = new PostgresMemory(database.pool, { dimensions: SMALL_DIMENSIONS });

    const dryRun = await memory.migrate({ dryRun: true });
    const tablesAfterDryRun = await database.raw.query("SELECT to_regclass('hawser_agents_memory') IS NULL AS absent");
    const applied = await memory.migrate();
    const rerun = await memory.migrate();

    assert.deepEqual([dryRun.found, dryRun.target, dryRun.applied], [0, 1, false]);
    assert.deepEqual(dryRun.steps, ["create memory schema version 1", "create index hawser_agents_memory_hnsw_3"]);
    assert.equal(tablesAfterDryRun.rows[0].absent, true);
    assert.deepEqual(applied, { ...dryRun, applied: true });
    assert.deepEqual(rerun, { found: 1, target: 1, steps: [], applied: false });
  });

  test(
    "migrate stops waiting for an index lock a writer holds",
    { ...needsPostgres, timeout: INDEX_LOCK_WAIT_BUDGET_MS },
    async (t) => {
    const database = await openVectorDatabase(t);
    await migrated(database.pool, SMALL_DIMENSIONS);
    const writer = await database.raw.connect();
    try {
      await writer.query("BEGIN");
      await writer.query("LOCK TABLE hawser_agents_memory IN ROW EXCLUSIVE MODE");

      await assert.rejects(
        new PostgresMemory(database.pool, { dimensions: WIDER_DIMENSIONS }).migrate(),
        (error: unknown) => {
          assert.equal(Reflect.get(Object(error), "code"), LOCK_NOT_AVAILABLE_SQLSTATE, String(error));
          return true;
        },
      );
    } finally {
      await writer.query("ROLLBACK");
      writer.release();
    }
  });

  test("a transient driver failure surfaces as StoreUnavailable", async () => {
    const refused = Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" });
    const unreachable: PostgresPool = {
      query: async () => {
        throw refused;
      },
      connect: async () => {
        throw refused;
      },
    };
    const memory = new PostgresMemory(unreachable, { dimensions: SMALL_DIMENSIONS });

    await assert.rejects(
      memory.search(TENANT, NAMESPACE, [1, 0, 0], 1, undefined),
      rejectedWith(StoreUnavailable, (error) => assert.equal(error.cause, refused)),
    );
    await assert.rejects(memory.migrate(), StoreUnavailable);
  });

  test("a small namespace is searched with one exact statement", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, LARGE_DIMENSIONS);
    await seed(memory, 0, 10);
    const beforeSearch = database.statements.length;

    const hits = await memory.search(TENANT, NAMESPACE, largeVector(7), 3, undefined);

    const sent = database.statements.slice(beforeSearch);
    assert.equal(hits[0]?.id, "item-7");
    assert.equal(hits.length, 3);
    assert.equal(hits.fallback, false);
    assert.equal(sent.length, 1, sent.map(({ text }) => text).join("\n"));
    assert.ok(!sent[0]?.text.includes(HNSW_ORDER));
  });

  test("an exact search reads the query vector once in a generic plan", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, LARGE_DIMENSIONS);
    await seed(memory, 0, 10);
    const beforeSearch = database.statements.length;

    await memory.search(TENANT, NAMESPACE, largeVector(7), 3, undefined);
    await memory.search(TENANT, NAMESPACE, largeVector(7), 3, { rare: true });

    const searched = database.statements.slice(beforeSearch);
    assert.equal(searched.length, 2);
    for (const statement of searched) {
      const plan = await genericPlan(database.raw, statement);
      assert.ok(!plan.includes(PER_ROW_QUERY_VECTOR), plan);
    }
  });

  test("searches exactly up to 5,000 items, through HNSW beyond, and exactly again on a shortfall", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const memory = await migrated(database.pool, LARGE_DIMENSIONS);
    const logs = logCapture(t);
    const probe = largeVector(PROBED_ITEM);
    const searchStatements = async (search: () => Promise<unknown>): Promise<readonly Recorded[]> => {
      const before = database.statements.length;
      await search();
      return database.statements.slice(before);
    };

    await seed(memory, 0, EXACT_SCAN_MAX_ITEMS);
    const atThreshold = await searchStatements(() => memory.search(TENANT, NAMESPACE, probe, 5, undefined));
    await seed(memory, EXACT_SCAN_MAX_ITEMS, EXACT_SCAN_MAX_ITEMS + 1);
    const pastThreshold = await searchStatements(() => memory.search(TENANT, NAMESPACE, probe, 5, undefined));
    await seed(memory, EXACT_SCAN_MAX_ITEMS + 1, HNSW_ITEMS);

    const beforeApproximate = database.statements.length;
    const approximate = await memory.search(TENANT, NAMESPACE, probe, 5, undefined);
    const approximateStatements = database.statements.slice(beforeApproximate);
    const logsBeforeShortfall = logs.length;
    const beforeShortfall = database.statements.length;
    const rare = await memory.search(TENANT, NAMESPACE, probe, 5, { rare: true });
    const shortfallStatements = database.statements.slice(beforeShortfall);
    const shortfallLogs = logs.slice(logsBeforeShortfall);
    const cutShort = new PostgresMemory(
      intercepted(database.raw, (query) => async (text, values) => {
        const result = await query(text, values);
        return text.includes(HNSW_ORDER) ? { ...result, rows: result.rows.slice(0, 1) } : result;
      }),
      { dimensions: LARGE_DIMENSIONS },
    );
    const recovered = await cutShort.search(TENANT, NAMESPACE, probe, 5, undefined);

    assert.equal(atThreshold.length, 1);
    assert.deepEqual(
      pastThreshold.map(({ text }) => text).filter((text) => SESSION_SETTING.test(text)),
      UNFILTERED_HNSW_SETTINGS,
    );
    assert.deepEqual(await accounting(database.raw), { items: HNSW_ITEMS, rows: HNSW_ITEMS });

    assert.equal(approximate[0]?.id, `item-${PROBED_ITEM}`);
    assert.equal(approximate.length, 5);
    assert.equal(approximate.fallback, false);
    const approximateTexts = approximateStatements.map(({ text }) => text);
    const beginAt = approximateTexts.findIndex((text) => text.startsWith("BEGIN"));
    const searchAt = approximateTexts.findIndex((text) => text.includes(HNSW_ORDER));
    assert.deepEqual(approximateTexts.slice(beginAt + 1, searchAt), UNFILTERED_HNSW_SETTINGS);
    assert.equal(approximateStatements.filter(({ text }) => text.includes(HNSW_ORDER)).length, 1);
    assert.deepEqual(
      approximateStatements.filter(({ text }) => text.startsWith("BEGIN")).map(({ text }) => text),
      [READ_ONLY_TRANSACTION],
    );
    assert.equal(approximateStatements.length, 10, approximateTexts.join("\n"));
    assertTenantBound(approximateStatements, TENANT);

    assert.deepEqual(ids(rare).sort(), ["item-0", "item-1", "item-2"]);
    assert.equal(rare.fallback, true);
    assert.deepEqual(
      shortfallStatements.map(({ text }) => text).filter((text) => SESSION_SETTING.test(text)),
      FILTERED_HNSW_SETTINGS,
    );
    assert.equal(shortfallStatements.length, 10, shortfallStatements.map(({ text }) => text).join("\n"));
    assertTenantBound(shortfallStatements, TENANT);
    assert.deepEqual(shortfallLogs, [
      { event: "memory_search_fallback", level: "debug", tenant: TENANT, namespace: NAMESPACE },
    ]);

    assert.equal(recovered[0]?.id, `item-${PROBED_ITEM}`);
    assert.equal(recovered.length, 5);
    assert.equal(recovered.fallback, true);
  });

  test("the exact fallback scan reads at most fallbackScanMaxRows rows", needsPostgres, async (t) => {
    const database = await openVectorDatabase(t);
    const seeded = await migrated(database.pool, LARGE_DIMENSIONS);
    await seed(seeded, 0, HNSW_ITEMS);
    const cutShort = new PostgresMemory(
      intercepted(database.raw, (query) => async (text, values) => {
        const result = await query(text, values);
        return text.includes(HNSW_ORDER) ? { ...result, rows: result.rows.slice(0, 1) } : result;
      }),
      { dimensions: LARGE_DIMENSIONS, fallbackScanMaxRows: FALLBACK_SCAN_ROWS },
    );

    const recovered = await cutShort.search(TENANT, NAMESPACE, largeVector(PROBED_ITEM), 5, undefined);

    assert.equal(recovered.fallback, true);
    assert.equal(recovered.length, FALLBACK_SCAN_ROWS);
  });

  test("rejects a fallback scan cap below one row", () => {
    const pool: PostgresPool = {
      query: async () => assert.fail("no statement is sent"),
      connect: async () => assert.fail("no transaction is opened"),
    };

    for (const fallbackScanMaxRows of [0, -1, 1.5, Number.NaN]) {
      assert.throws(() => new PostgresMemory(pool, { dimensions: LARGE_DIMENSIONS, fallbackScanMaxRows }), RangeError);
    }
  });

  test("rejects dimensions outside 1 to 2,000", () => {
    const pool: PostgresPool = {
      query: async () => assert.fail("no statement is sent"),
      connect: async () => assert.fail("no transaction is opened"),
    };

    for (const dimensions of [0, 2_001, 1.5, Number.NaN]) {
      assert.throws(() => new PostgresMemory(pool, { dimensions }), RangeError);
    }
    assert.ok(new PostgresMemory(pool, { dimensions: 2_000 }));
  });
});

describe("Memory", () => {
  const adapter = new ExactMemory();
  const embed = async (texts: readonly string[]): Promise<number[][]> => texts.map(() => [1, 0, 0]);

  test("defaults to the namespace default and a 10 second timeout", () => {
    const memory = new Memory({ name: "notes", adapter, embed });

    assert.deepEqual(
      [memory.name, memory.adapter, memory.embed, memory.namespace, memory.timeoutS],
      ["notes", adapter, embed, "default", 10],
    );
  });

  test("keeps the namespace and timeout it is given", () => {
    const memory = new Memory({ name: "n".repeat(48), adapter, embed, namespace: "user.42_a-b", timeoutS: 2.5 });

    assert.deepEqual([memory.namespace, memory.timeoutS], ["user.42_a-b", 2.5]);
  });

  test("rejects a name, namespace or timeout outside its range", () => {
    for (const options of [
      { name: "" },
      { name: "n".repeat(49) },
      { name: "has space" },
      { name: "dotted.name" },
      { namespace: "" },
      { namespace: "n".repeat(65) },
      { namespace: "a/b" },
      { timeoutS: 0 },
      { timeoutS: Number.NaN },
    ]) {
      const construct = (): Memory => new Memory({ name: "notes", adapter, embed, ...options });

      assert.throws(construct, RangeError, JSON.stringify(options));
    }
  });

  test("rejects an adapter or embedder of the wrong type", () => {
    const untyped: readonly Record<string, unknown>[] = [
      { name: 7 },
      { namespace: 7 },
      { embed: "text" },
      { adapter: {} },
      { adapter: undefined },
    ];

    for (const options of untyped) {
      const construct = (): unknown => Reflect.construct(Memory, [{ name: "notes", adapter, embed, ...options }]);

      assert.throws(construct, TypeError, JSON.stringify(options));
    }
  });
});
