import { after, before, describe, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync, StatementSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";

import pg from "pg";

import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore, type PostgresPool } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { SqliteJournal } from "../src/stores/sqlite-journal.ts";
import { isReplyEnvelope, isRequestEnvelope, type Reply, type Request } from "../src/stores/sqlite-protocol.ts";
import {
  MAX_RUN_PAGE,
  runPage,
  runQuery,
  runSummary,
  type Parent,
  type RunCatalog,
  type RunState,
  type Store,
} from "../src/stores/store.ts";
import { createTestDatabase, needsPostgres, type TestDatabase } from "./pg.ts";
import { POSTGRES_CLOCK_MS } from "./run-times.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const JOURNAL_VERSION = 0;
const ENTRY = '{"step":1}';
const ROOT = undefined;
const PARENT_EFFECT = 0;
const PAGE = 100;
const PAGED_ROOTS = 250;
const CREATION_GAP_MS = 5;
const STAMPED_MS = 1_700_000_000_000;
const MIGRATE_COMMAND = "hawser-agents-migrate --sqlite journal.db";
const SQLITE_PRIMARY_KEY_INDEX = "sqlite_autoindex_hawser_agents_runs_1";
const POSTGRES_PRIMARY_KEY_INDEX = "hawser_agents_runs_pkey";
const ROOTS_INDEX = "hawser_agents_runs_roots";
const OPEN_INDEX = "hawser_agents_runs_open";
const ANALYZED_TENANTS = 300;

type Catalog = Store & RunCatalog;

type Clock = () => Promise<number>;

type StampCreatedAt = (tenant: string, runId: string, createdAtMs: number) => Promise<void>;

type Shape = readonly [state: RunState, rootOnly: boolean];

type ShapeIndexes = readonly [primaryKey: string, roots: string, open: string];

const hostClock: Clock = async () => Date.now();

function childOf(runId: string): Parent {
  return { runId, effect: PARENT_EFFECT };
}

async function createRun(
  store: Store,
  tenant: string,
  runId: string,
  closes: boolean,
  parent: Parent | undefined = ROOT,
): Promise<void> {
  await store.create(tenant, runId, [ENTRY], JOURNAL_VERSION, closes, parent);
}

async function listedIds(store: Catalog, tenant: string, state: RunState, rootOnly: boolean): Promise<string[]> {
  const rows = await store.listRuns(tenant, runQuery(state, rootOnly, undefined, MAX_RUN_PAGE));
  return rows.map(({ runId }) => runId);
}

function paddedRunId(position: number): string {
  return `run-${String(position).padStart(3, "0")}`;
}

function shapeIndexes([primaryKey, roots, open]: ShapeIndexes): readonly (readonly [Shape, string])[] {
  return [
    [["all", true], roots],
    [["all", false], primaryKey],
    [["open", true], open],
    [["open", false], open],
    [["closed", true], roots],
    [["closed", false], primaryKey],
  ];
}

function runCatalogContract(catalog: () => Catalog, clock: Clock, stampCreatedAt?: StampCreatedAt): void {
  test("list filters by state and root only", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createRun(store, tenant, "open-root", false);
    await createRun(store, tenant, "closed-child", true, childOf("open-root"));
    await createRun(store, tenant, "closed-root", true);
    await createRun(store, tenant, "open-child", false, childOf("closed-root"));
    await createRun(store, tenant, "closed-orphan", true, childOf("missing-parent"));

    const listed = {
      allAny: await listedIds(store, tenant, "all", false),
      allRoots: await listedIds(store, tenant, "all", true),
      openAny: await listedIds(store, tenant, "open", false),
      openRoots: await listedIds(store, tenant, "open", true),
      closedAny: await listedIds(store, tenant, "closed", false),
      closedRoots: await listedIds(store, tenant, "closed", true),
    };

    assert.deepEqual(listed, {
      allAny: ["closed-child", "closed-orphan", "closed-root", "open-child", "open-root"],
      allRoots: ["closed-root", "open-root"],
      openAny: ["open-child", "open-root"],
      openRoots: ["open-root"],
      closedAny: ["closed-child", "closed-orphan", "closed-root"],
      closedRoots: ["closed-root"],
    });
  });

  test("list pages by run id", async () => {
    const store = catalog();
    const tenant = randomUUID();
    const runIds = Array.from({ length: PAGED_ROOTS }, (_, position) => paddedRunId(position));
    for (const runId of runIds.toReversed()) {
      await createRun(store, tenant, runId, true);
    }

    const pages = [];
    let after: string | undefined;
    do {
      const page = runPage(await store.listRuns(tenant, runQuery("all", true, after, PAGE)), PAGE);
      pages.push(page);
      after = page.nextAfter;
    } while (after !== undefined);

    assert.deepEqual(
      pages.map(({ runs }) => runs.length),
      [100, 100, 50],
    );
    assert.deepEqual(
      pages.flatMap(({ runs }) => runs.map(({ runId }) => runId)),
      runIds,
    );
  });

  test("list after the last id is empty", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createRun(store, tenant, "first-run", true);
    await createRun(store, tenant, "last-run", true);

    assert.deepEqual(await store.listRuns(tenant, runQuery("all", false, "last-run", PAGE)), []);
  });

  test("summaries carry times and parent", async () => {
    const store = catalog();
    const tenant = randomUUID();
    const earliestMs = await clock();
    await createRun(store, tenant, "root-run", false);
    await createRun(store, tenant, "child-run", false, childOf("root-run"));
    const latestMs = await clock();

    const [child, root] = await store.listRuns(tenant, runQuery("all", false, undefined, PAGE));
    assert.equal(root?.runId, "root-run");
    assert.equal(child?.parentRunId, "root-run");
    assert.ok(root !== undefined && !root.closed && !("closedAt" in root) && !("parentRunId" in root));
    assert.ok(root.createdAt instanceof Date);
    assert.ok(
      root.createdAt.getTime() >= earliestMs && root.createdAt.getTime() <= latestMs,
      `createdAt ${root.createdAt.getTime()} outside ${earliestMs}..${latestMs}`,
    );

    await store.append(tenant, "root-run", 1, 1, [ENTRY], false);
    const [appended] = await store.listRuns(tenant, runQuery("all", true, undefined, PAGE));
    assert.deepEqual(appended, root);

    await store.append(tenant, "root-run", 1, 2, [ENTRY], true);
    const [closed] = await store.listRuns(tenant, runQuery("all", true, undefined, PAGE));
    assert.ok(closed?.closed === true && closed.closedAt instanceof Date);
    assert.deepEqual(closed.createdAt, root.createdAt);
    assert.ok(closed.closedAt.getTime() >= closed.createdAt.getTime());
  });

  test("list stays in its tenant", async () => {
    const store = catalog();
    const [tenant, otherTenant] = [randomUUID(), randomUUID()];
    await createRun(store, tenant, "own-run", false);
    await createRun(store, otherTenant, "other-run", false);

    assert.deepEqual(await listedIds(store, tenant, "all", false), ["own-run"]);
  });

  test("tree is root first then creation order", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createRun(store, tenant, "run-z", false);
    await createRun(store, tenant, "run-y", false, childOf("run-z"));
    await delay(CREATION_GAP_MS);
    await createRun(store, tenant, "run-x", false, childOf("run-z"));
    await delay(CREATION_GAP_MS);
    await createRun(store, tenant, "run-w", false, childOf("run-y"));

    assert.deepEqual(await store.runTree(tenant, "run-z"), ["run-z", "run-y", "run-x", "run-w"]);

    if (stampCreatedAt !== undefined) {
      for (const runId of ["run-z", "run-y", "run-x", "run-w"]) {
        await stampCreatedAt(tenant, runId, STAMPED_MS);
      }
      assert.deepEqual(await store.runTree(tenant, "run-z"), ["run-z", "run-w", "run-x", "run-y"]);
    }
  });

  test("tree of an unknown run is undefined, an orphan starts its subtree", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createRun(store, tenant, "orphan-run", false, childOf("missing-parent"));
    await createRun(store, tenant, "orphan-child", false, childOf("orphan-run"));

    assert.equal(await store.runTree(tenant, "missing-parent"), undefined);
    assert.deepEqual(await store.runTree(tenant, "orphan-run"), ["orphan-run", "orphan-child"]);
  });

  test("tree stays in its tenant", async () => {
    const store = catalog();
    const [tenant, otherTenant] = [randomUUID(), randomUUID()];
    for (const owner of [tenant, otherTenant]) {
      await createRun(store, owner, "shared-root", false);
      await createRun(store, owner, "shared-child", false, childOf("shared-root"));
    }
    await createRun(store, otherTenant, "other-grandchild", false, childOf("shared-child"));

    assert.deepEqual(await store.runTree(tenant, "shared-root"), ["shared-root", "shared-child"]);
    assert.equal(await store.runTree(tenant, "other-grandchild"), undefined);
  });
}

test("runQuery rejects bad options", () => {
  const rejected: readonly (readonly [string, () => unknown])[] = [
    ["state", () => runQuery("x", false, undefined, PAGE)],
    ["limit", () => runQuery("all", false, undefined, 0)],
    ["limit", () => runQuery("all", false, undefined, MAX_RUN_PAGE + 1)],
    ["limit", () => runQuery("all", false, undefined, 1.5)],
    ["after", () => runQuery("all", false, "", PAGE)],
  ];
  for (const [option, call] of rejected) {
    assert.throws(call, (error: unknown) => error instanceof RangeError && error.message.startsWith(`${option} `));
  }
  assert.deepEqual(runQuery("open", true, "run-1", 1), { state: "open", rootOnly: true, after: "run-1", limit: 1 });
  assert.equal(runQuery("closed", false, undefined, MAX_RUN_PAGE).limit, MAX_RUN_PAGE);
});

test("runPage trims the probe row", () => {
  const rows = ["run-a", "run-b", "run-c"].map((runId) => runSummary(runId, true, undefined, 1, 1));

  assert.deepEqual(runPage(rows, 2), { runs: rows.slice(0, 2), nextAfter: "run-b" });
  assert.deepEqual(runPage(rows, 3), { runs: rows, nextAfter: undefined });
  assert.deepEqual(runPage([], 3), { runs: [], nextAfter: undefined });
});

test("runSummary is exact", () => {
  const createdAtMs = 1_734_567_890_123;
  const closedAtMs = createdAtMs + 1;

  assert.deepEqual(runSummary("run-open", false, undefined, createdAtMs, undefined), {
    runId: "run-open",
    closed: false,
    createdAt: new Date("2024-12-19T00:24:50.123Z"),
  });
  assert.deepEqual(runSummary("run-closed", true, "run-parent", createdAtMs, closedAtMs), {
    runId: "run-closed",
    closed: true,
    parentRunId: "run-parent",
    createdAt: new Date("2024-12-19T00:24:50.123Z"),
    closedAt: new Date("2024-12-19T00:24:50.124Z"),
  });
});

test("worker round trip of list and tree", () => {
  const requests: readonly Request[] = [
    { op: "listRuns", tenant: "tenant", query: runQuery("all", false, undefined, PAGE) },
    { op: "runTree", tenant: "tenant", runId: "run" },
  ];
  const replies: readonly Reply[] = [
    { kind: "listed", runs: [runSummary("run", false, undefined, 1, undefined)] },
    { kind: "tree", runIds: undefined },
  ];

  for (const request of requests) {
    assert.ok(isRequestEnvelope({ id: 1, request }), request.op);
  }
  for (const reply of replies) {
    assert.ok(isReplyEnvelope({ id: 1, reply }), reply.kind);
  }
  assert.ok(!isRequestEnvelope({ id: 1, request: { op: "deleteEverything" } }));
  assert.ok(!isReplyEnvelope({ id: 1, reply: { kind: "everything" } }));
});

describe("memory", () => {
  const store = new InMemoryStore();

  runCatalogContract(() => store, hostClock);
});

describe("sqlite", () => {
  let directory: string;
  let store: SqliteStore;
  let inspector: DatabaseSync;

  before(async () => {
    directory = mkdtempSync(join(tmpdir(), "hawser-agents-run-catalog-"));
    const file = join(directory, "journal.db");
    store = new SqliteStore(file);
    await store.createSchema();
    inspector = new DatabaseSync(file);
  });

  after(async () => {
    inspector.close();
    await store.close();
    rmSync(directory, { recursive: true });
  });

  runCatalogContract(() => store, hostClock, async (tenant, runId, createdAtMs) => {
    inspector
      .prepare("UPDATE hawser_agents_runs SET created_at = ? WHERE tenant = ? AND run_id = ?")
      .run(createdAtMs, tenant, runId);
  });
});

describe("sqlite statements", () => {
  function openJournal(t: TestContext): { journal: SqliteJournal; file: string } {
    const file = join(temporaryDirectory(t), "journal.db");
    const journal = new SqliteJournal({ path: file, tenantRunCap: undefined, migrateCommand: MIGRATE_COMMAND });
    t.after(() => journal.perform({ op: "close" }));
    return { journal, file };
  }

  function seed(journal: SqliteJournal, tenant: string): void {
    const runs: readonly (readonly [string, boolean, Parent | undefined])[] = [
      ["open-root", false, ROOT],
      ["closed-root", true, ROOT],
      ["closed-child", true, childOf("open-root")],
    ];
    for (const [runId, closes, parent] of runs) {
      journal.perform({
        op: "create",
        tenant,
        runId,
        entries: [ENTRY],
        journalVersion: JOURNAL_VERSION,
        closes,
        parent,
      });
    }
  }

  function list(journal: SqliteJournal, tenant: string, [state, rootOnly]: Shape): Reply {
    return journal.perform({ op: "listRuns", tenant, query: runQuery(state, rootOnly, undefined, PAGE) });
  }

  test("list takes one statement", (t) => {
    const { journal } = openJournal(t);
    const tenant = randomUUID();
    seed(journal, tenant);
    list(journal, tenant, ["all", false]);
    const spies = [
      t.mock.method(StatementSync.prototype, "all"),
      t.mock.method(StatementSync.prototype, "get"),
      t.mock.method(StatementSync.prototype, "run"),
      t.mock.method(DatabaseSync.prototype, "exec"),
    ];

    for (const [shape] of shapeIndexes([SQLITE_PRIMARY_KEY_INDEX, ROOTS_INDEX, OPEN_INDEX])) {
      const before = spies.reduce((total, spy) => total + spy.mock.callCount(), 0);
      list(journal, tenant, shape);
      const statements = spies.reduce((total, spy) => total + spy.mock.callCount(), 0) - before;
      assert.equal(statements, 1, `${shape.join(" ")} ran ${statements} statements`);
    }
  });

  test("list plans use the index", (t) => {
    const { journal, file } = openJournal(t);
    const tenant = randomUUID();
    seed(journal, tenant);
    const inspector = new DatabaseSync(file);
    t.after(() => inspector.close());

    for (const [shape, index] of shapeIndexes([SQLITE_PRIMARY_KEY_INDEX, ROOTS_INDEX, OPEN_INDEX])) {
      const queries = t.mock.method(StatementSync.prototype, "all");
      list(journal, tenant, shape);
      const [call] = queries.mock.calls;
      queries.mock.restore();
      assert.ok(call !== undefined && call.this instanceof StatementSync);
      const plan = inspector
        .prepare(`EXPLAIN QUERY PLAN ${call.this.sourceSQL}`)
        .all(...call.arguments)
        .map(({ detail }) => String(detail))
        .join("\n");
      const indexRangeOnly = new RegExp(`^SEARCH hawser_agents_runs USING INDEX ${index} \\(tenant=\\? AND run_id>\\?\\)$`);
      assert.match(plan, indexRangeOnly, `${shape.join(" ")}: ${plan}`);
    }
  });

  test("tree plan reads run rows by key", (t) => {
    const { journal, file } = openJournal(t);
    const tenant = randomUUID();
    for (let position = 0; position < ANALYZED_TENANTS; position += 1) {
      seed(journal, randomUUID());
    }
    seed(journal, tenant);
    const inspector = new DatabaseSync(file);
    t.after(() => inspector.close());
    inspector.exec("ANALYZE");

    const queries = t.mock.method(StatementSync.prototype, "all");
    journal.perform({ op: "runTree", tenant, runId: "open-root" });
    const [call] = queries.mock.calls;
    queries.mock.restore();
    assert.ok(call !== undefined && call.this instanceof StatementSync);
    const steps = inspector
      .prepare(`EXPLAIN QUERY PLAN ${call.this.sourceSQL}`)
      .all(...call.arguments)
      .map(({ detail }) => String(detail));
    const runReads = steps.filter((step) => step.includes("hawser_agents_runs"));

    assert.ok(runReads.length > 0, steps.join("\n"));
    assert.ok(runReads.every((step) => step.startsWith("SEARCH ")), steps.join("\n"));
    assert.ok(!steps.some((step) => step.includes("AUTOMATIC")), steps.join("\n"));
  });
});

describe("postgres", needsPostgres, () => {
  type RecordedQuery = { readonly text: string; readonly values: unknown[] | undefined };

  let database: TestDatabase;
  let pool: pg.Pool;
  let store: PostgresStore;
  const recorded: RecordedQuery[] = [];

  function recordingPool(target: pg.Pool): PostgresPool {
    return {
      query: (text, values) => {
        recorded.push({ text, values });
        return target.query(text, values);
      },
      connect: () => target.connect(),
    };
  }

  async function listOnce(tenant: string, [state, rootOnly]: Shape): Promise<readonly RecordedQuery[]> {
    const start = recorded.length;
    await store.listRuns(tenant, runQuery(state, rootOnly, undefined, PAGE));
    return recorded.slice(start);
  }

  before(async () => {
    database = await createTestDatabase();
    pool = new pg.Pool({ connectionString: database.connectionString });
    store = new PostgresStore(recordingPool(pool));
    await store.createSchema();
  });

  after(async () => {
    await pool.end();
    await database.drop();
  });

  runCatalogContract(
    () => store,
    async () => Number((await pool.query(POSTGRES_CLOCK_MS)).rows[0].now_ms),
    async (tenant, runId, createdAtMs) => {
      await pool.query(
        "UPDATE hawser_agents_runs SET created_at = timestamptz 'epoch' + $3::bigint * interval '1 millisecond' WHERE tenant = $1 AND run_id = $2",
        [tenant, runId, createdAtMs],
      );
    },
  );

  test("list takes one statement", async () => {
    const tenant = randomUUID();
    await createRun(store, tenant, "open-root", false);
    await listOnce(tenant, ["all", false]);

    for (const [shape] of shapeIndexes([POSTGRES_PRIMARY_KEY_INDEX, ROOTS_INDEX, OPEN_INDEX])) {
      const queries = await listOnce(tenant, shape);
      assert.equal(queries.length, 1, `${shape.join(" ")} ran ${queries.length} statements`);
    }
  });

  test("list plans use the index", async () => {
    const tenant = randomUUID();
    await createRun(store, tenant, "open-root", false);
    await createRun(store, tenant, "closed-root", true);
    await createRun(store, tenant, "closed-child", true, childOf("open-root"));

    for (const [shape, index] of shapeIndexes([POSTGRES_PRIMARY_KEY_INDEX, ROOTS_INDEX, OPEN_INDEX])) {
      const [query] = await listOnce(tenant, shape);
      assert.ok(query !== undefined);
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        await client.query("SET LOCAL enable_seqscan = off");
        await client.query("SET LOCAL enable_sort = off");
        const explained = await client.query(`EXPLAIN ${query.text}`, query.values);
        const plan = explained.rows.map((row) => String(row["QUERY PLAN"])).join("\n");
        const indexScan = new RegExp(`Index Scan using ${index} on hawser_agents_runs`);
        assert.match(plan, indexScan, `${shape.join(" ")}: ${plan}`);
        assert.doesNotMatch(plan, /Seq Scan|Sort/, `${shape.join(" ")}: ${plan}`);
      } finally {
        await client.query("ROLLBACK");
        client.release();
      }
    }
  });
});
