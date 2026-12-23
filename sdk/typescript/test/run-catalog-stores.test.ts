import { after, before, describe, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { copyFileSync, mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync, StatementSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { RunNotDeletable } from "../src/errors.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import {
  BEGIN_READ_COMMITTED,
  FORCE_DURABLE_COMMIT,
  PostgresStore,
  type PostgresPool,
} from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { SqliteJournal } from "../src/stores/sqlite-journal.ts";
import { isReplyEnvelope, isRequestEnvelope, type Reply, type Request } from "../src/stores/sqlite-protocol.ts";
import {
  DEFAULT_PURGE_BATCH,
  MAX_PURGE_BATCH,
  MAX_RUN_PAGE,
  checkedPurgeBatch,
  isRunCatalog,
  purgeCutoffMs,
  runPage,
  runQuery,
  runSummary,
  type Parent,
  type PurgeCursor,
  type RunCatalog,
  type RunState,
  type Store,
} from "../src/stores/store.ts";
import { sqliteStore } from "./durable-stores.ts";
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
const CLOSED_ROOTS_INDEX = "hawser_agents_runs_closed_roots";
const ANALYZED_TENANTS = 300;
const TREE_MEMBERS = ["root", "child", "grandchild"];
const FAR_FUTURE_MS = 60_000;
const ONE_TREE_PER_BATCH = 1;
const DELETE_STATEMENT_BUDGET = 4;
const PURGE_STATEMENT_BUDGET = 3;
const SQLITE_CHECKPOINT_PRAGMAS = [
  "PRAGMA busy_timeout = 1000",
  "PRAGMA wal_checkpoint(TRUNCATE)",
  "PRAGMA busy_timeout = 5000",
];
const BOUNDED_SQLITE_SCANS: ReadonlySet<string> = new Set([
  "SCAN CONSTANT ROW",
  "SCAN start_runs",
  "SCAN t",
  "SCAN run_tree",
  "SCAN candidates",
  "SCAN eligible",
]);
const TREE_STATEMENTS = 11;
const BLOCKED_DELETE_BUDGET_MS = 3000;
const CONCURRENT_TREES = 50;
const CONCURRENT_BATCH = 10;
const CONTESTED_TREE = 25;
const LOCK_WAIT_POLL_MS = 5;
const LOCK_WAIT_DEADLINE_MS = 3000;
const SKIP_LOCKED_WAIT_MS = 2000;
const BLOCKED = "blocked";
const V1_SQLITE_STORE = fileURLToPath(new URL("../../../conformance/stores/v1/sqlite.db", import.meta.url));
const V1_MARKED_ROOT = "v1-marked";
const V1_KEPT_ROOT = "v1-kept";
const V1_KEPT_ENTRY_COUNT = 4;
const COUNT_LOCK_WAITS =
  "SELECT count(*) AS waiting FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'";

type Catalog = Store & RunCatalog;

type Clock = () => Promise<number>;

type StampRunTime = (tenant: string, runId: string, stampedMs: number) => Promise<void>;

type DurableRows = {
  readonly stampCreatedAt: StampRunTime;
  readonly stampClosedAt: StampRunTime;
  entryRows(tenant: string): Promise<number>;
  openRuns(tenant: string): Promise<number>;
};

type StoredTenant = {
  readonly runIds: readonly string[];
  readonly entryRows: number | undefined;
  readonly openRuns: number | undefined;
};

type PurgeOutcome = {
  readonly deleted: number;
  readonly cursors: readonly (PurgeCursor | undefined)[];
};

type Shape = readonly [state: RunState, rootOnly: boolean];

type ShapeIndexes = readonly [primaryKey: string, roots: string, open: string];

type PlanNode = Readonly<Record<string, unknown>>;

const TRANSACTION_CONTROL: ReadonlySet<string> = new Set([BEGIN_READ_COMMITTED, FORCE_DURABLE_COMMIT, "COMMIT"]);

const hostClock: Clock = async () => Date.now();

function planNodes(node: PlanNode): PlanNode[] {
  const children: readonly PlanNode[] = Array.isArray(node["Plans"]) ? node["Plans"] : [];
  return [node, ...children.flatMap(planNodes)];
}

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

function treeIds(name: string): string[] {
  return TREE_MEMBERS.map((member) => `${name}-${member}`);
}

async function createTree(store: Store, tenant: string, name: string, grandchildCloses = true): Promise<void> {
  const [root, child, grandchild] = treeIds(name);
  await createRun(store, tenant, root, true);
  await createRun(store, tenant, child, true, childOf(root));
  await createRun(store, tenant, grandchild, grandchildCloses, childOf(child));
}

async function storedTenant(store: Catalog, tenant: string, durable: DurableRows | undefined): Promise<StoredTenant> {
  return {
    runIds: await listedIds(store, tenant, "all", false),
    entryRows: await durable?.entryRows(tenant),
    openRuns: await durable?.openRuns(tenant),
  };
}

async function purgeUntilDone(
  store: RunCatalog,
  tenant: string,
  closedBeforeMs: number,
  batchSize: number,
): Promise<PurgeOutcome> {
  const cursors: (PurgeCursor | undefined)[] = [];
  let deleted = 0;
  let after: PurgeCursor | undefined;
  do {
    const batch = await store.purgeClosed(tenant, closedBeforeMs, after, batchSize);
    deleted += batch.deleted;
    after = batch.nextAfter;
    cursors.push(after);
  } while (after !== undefined);
  return { deleted, cursors };
}

function refusal(runId: string, reason: RunNotDeletable["reason"], message: string): (error: unknown) => boolean {
  return (error) =>
    error instanceof RunNotDeletable &&
    error.name === "RunNotDeletable" &&
    error.runId === runId &&
    error.reason === reason &&
    error.message === message;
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

function runCatalogContract(catalog: () => Catalog, clock: Clock, durable?: DurableRows): void {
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

    if (durable !== undefined) {
      for (const runId of ["run-z", "run-y", "run-x", "run-w"]) {
        await durable.stampCreatedAt(tenant, runId, STAMPED_MS);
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

  test("delete removes runs and entries of the tree only", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createTree(store, tenant, "gone");
    await createTree(store, tenant, "kept");
    await createRun(store, tenant, "open-root", false);

    assert.equal(await store.deleteTree(tenant, "gone-root"), true);

    assert.deepEqual(await storedTenant(store, tenant, durable), {
      runIds: ["kept-child", "kept-grandchild", "kept-root", "open-root"],
      entryRows: durable && 4,
      openRuns: durable && 1,
    });
    assert.equal(await store.load(tenant, "gone-grandchild"), undefined);
    assert.equal(await store.runTree(tenant, "gone-root"), undefined);
  });

  test("delete of an unknown or foreign run is false", async () => {
    const store = catalog();
    const [tenant, otherTenant] = [randomUUID(), randomUUID()];
    await createTree(store, otherTenant, "foreign");
    const stored = await storedTenant(store, otherTenant, durable);

    assert.equal(await store.deleteTree(tenant, "unknown-root"), false);
    assert.equal(await store.deleteTree(tenant, "foreign-root"), false);

    assert.deepEqual(await storedTenant(store, otherTenant, durable), stored);
  });

  test("delete of a child id is refused", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createTree(store, tenant, "whole");
    const stored = await storedTenant(store, tenant, durable);

    await assert.rejects(
      store.deleteTree(tenant, "whole-child"),
      refusal("whole-child", "child_run", "run whole-child is a child run: delete the tree from its root run"),
    );

    assert.deepEqual(await storedTenant(store, tenant, durable), stored);
  });

  test("delete of a tree with an open member is refused until it closes", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createTree(store, tenant, "busy", false);
    await delay(CREATION_GAP_MS);
    await createRun(store, tenant, "busy-another", false, childOf("busy-root"));
    const stored = await storedTenant(store, tenant, durable);

    await assert.rejects(
      store.deleteTree(tenant, "busy-root"),
      refusal(
        "busy-grandchild",
        "open_run",
        "run busy-grandchild is open: close it with closeRun, then delete the tree",
      ),
    );
    assert.deepEqual(await storedTenant(store, tenant, durable), stored);
    assert.equal(stored.openRuns, durable && 2);

    await store.append(tenant, "busy-grandchild", 1, 1, [ENTRY], true);
    await assert.rejects(
      store.deleteTree(tenant, "busy-root"),
      refusal("busy-another", "open_run", "run busy-another is open: close it with closeRun, then delete the tree"),
    );

    await store.append(tenant, "busy-another", 1, 1, [ENTRY], true);
    assert.equal(await store.deleteTree(tenant, "busy-root"), true);

    assert.deepEqual(await storedTenant(store, tenant, durable), {
      runIds: [],
      entryRows: durable && 0,
      openRuns: durable && 0,
    });
  });

  test("delete of an orphan tree", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createRun(store, tenant, "orphan-run", true, childOf("missing-parent"));
    await createRun(store, tenant, "orphan-child", true, childOf("orphan-run"));
    await createTree(store, tenant, "kept");

    assert.equal(await store.deleteTree(tenant, "orphan-run"), true);

    assert.deepEqual(await listedIds(store, tenant, "all", false), treeIds("kept").toSorted());
    assert.equal(await store.deleteTree(tenant, "orphan-run"), false);

    await createRun(store, tenant, "orphan-run", true);
    await createRun(store, tenant, "missing-parent", true);
    assert.deepEqual(await store.runTree(tenant, "missing-parent"), ["missing-parent"]);
  });

  test("same ids in two tenants stay apart", async () => {
    const store = catalog();
    const [tenant, otherTenant] = [randomUUID(), randomUUID()];
    for (const owner of [tenant, otherTenant]) {
      await createTree(store, owner, "shared");
      await createTree(store, owner, "purged");
    }
    const stored = await storedTenant(store, otherTenant, durable);
    const closedBeforeMs = (await clock()) + FAR_FUTURE_MS;

    assert.equal(await store.deleteTree(tenant, "shared-root"), true);
    assert.deepEqual(await storedTenant(store, otherTenant, durable), stored);

    assert.deepEqual(await store.purgeClosed(tenant, closedBeforeMs, undefined, PAGE), {
      deleted: 1,
      nextAfter: undefined,
    });
    assert.deepEqual(await listedIds(store, tenant, "all", false), []);
    assert.deepEqual(await storedTenant(store, otherTenant, durable), stored);
  });

  test("purge deletes only trees closed before the cutoff", async () => {
    const store = catalog();
    const tenant = randomUUID();
    await createTree(store, tenant, "old");
    await createRun(store, tenant, "busy-root", true);
    await createRun(store, tenant, "busy-child", false, childOf("busy-root"));
    await createRun(store, tenant, "edge-root", true);
    await createRun(store, tenant, "orphan-root", true, childOf("missing-parent"));
    await delay(CREATION_GAP_MS);
    await createRun(store, tenant, "edge-child", true, childOf("edge-root"));
    const summaries = await store.listRuns(tenant, runQuery("all", false, undefined, PAGE));
    const edgeClosedAtMs = summaries.find(({ runId }) => runId === "edge-child")?.closedAt?.getTime();
    assert.ok(edgeClosedAtMs !== undefined);

    assert.deepEqual(await store.purgeClosed(tenant, edgeClosedAtMs, undefined, PAGE), {
      deleted: 1,
      nextAfter: undefined,
    });
    assert.deepEqual(await storedTenant(store, tenant, durable), {
      runIds: ["busy-child", "busy-root", "edge-child", "edge-root", "orphan-root"],
      entryRows: durable && 5,
      openRuns: durable && 1,
    });

    assert.equal((await store.purgeClosed(tenant, edgeClosedAtMs + 1, undefined, PAGE)).deleted, 1);
    assert.deepEqual(await listedIds(store, tenant, "all", false), ["busy-child", "busy-root", "orphan-root"]);
  });

  test("purge cursor ends with same-ms skipped roots", { skip: durable === undefined }, async () => {
    assert.ok(durable !== undefined);
    const store = catalog();
    const tenant = randomUUID();
    for (const root of ["root-a", "root-b", "root-c"]) {
      await createRun(store, tenant, root, true);
      await durable.stampClosedAt(tenant, root, STAMPED_MS);
    }
    await createRun(store, tenant, "open-child-a", false, childOf("root-a"));
    await createRun(store, tenant, "open-child-c", false, childOf("root-c"));

    const purged = await purgeUntilDone(store, tenant, STAMPED_MS + 1, ONE_TREE_PER_BATCH);

    assert.deepEqual(purged, {
      deleted: 1,
      cursors: [
        { closedAtMs: STAMPED_MS, runId: "root-a" },
        { closedAtMs: STAMPED_MS, runId: "root-b" },
        { closedAtMs: STAMPED_MS, runId: "root-c" },
        undefined,
      ],
    });
    assert.deepEqual(await listedIds(store, tenant, "all", true), ["root-a", "root-c"]);
  });
}

test("purge arguments", () => {
  const rejected: readonly (readonly [string, () => unknown])[] = [
    ["closedBefore", () => purgeCutoffMs(new Date(Number.NaN))],
    ["closedBefore", () => Reflect.apply(purgeCutoffMs, undefined, ["2026-01-01"])],
    ["batchSize", () => checkedPurgeBatch(0)],
    ["batchSize", () => checkedPurgeBatch(MAX_PURGE_BATCH + 1)],
    ["batchSize", () => checkedPurgeBatch(1.5)],
  ];
  for (const [option, call] of rejected) {
    assert.throws(call, (error: unknown) => error instanceof RangeError && error.message.startsWith(`${option} `));
  }
  assert.equal(purgeCutoffMs(new Date(STAMPED_MS)), STAMPED_MS);
  assert.equal(checkedPurgeBatch(1), 1);
  assert.equal(checkedPurgeBatch(MAX_PURGE_BATCH), MAX_PURGE_BATCH);
  assert.equal(DEFAULT_PURGE_BATCH, 50);
});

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

test("a store that cannot delete or purge is not a run catalog", () => {
  const catalog = new InMemoryStore();
  const listingOnly: Store = Object.create(catalog, {
    deleteTree: { value: undefined },
    purgeClosed: { value: undefined },
  });

  assert.ok(isRunCatalog(catalog));
  assert.ok(!isRunCatalog(listingOnly));
});

test("worker round trip of list, tree, delete and purge", () => {
  const requests: readonly Request[] = [
    { op: "listRuns", tenant: "tenant", query: runQuery("all", false, undefined, PAGE) },
    { op: "runTree", tenant: "tenant", runId: "run" },
    { op: "deleteTree", tenant: "tenant", runId: "run" },
    { op: "purgeClosed", tenant: "tenant", closedBeforeMs: STAMPED_MS, after: undefined, limit: PAGE },
  ];
  const replies: readonly Reply[] = [
    { kind: "listed", runs: [runSummary("run", false, undefined, 1, undefined)] },
    { kind: "tree", runIds: undefined },
    { kind: "deleted", found: true },
    { kind: "purged", batch: { deleted: 1, nextAfter: { closedAtMs: STAMPED_MS, runId: "run" } } },
    { kind: "failed", failure: { kind: "notDeletable", runId: "run", reason: "open_run" } },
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

  function stamp(column: "created_at" | "closed_at"): StampRunTime {
    return async (tenant, runId, stampedMs) => {
      inspector
        .prepare(`UPDATE hawser_agents_runs SET ${column} = ? WHERE tenant = ? AND run_id = ?`)
        .run(stampedMs, tenant, runId);
    };
  }

  runCatalogContract(() => store, hostClock, {
    stampCreatedAt: stamp("created_at"),
    stampClosedAt: stamp("closed_at"),
    entryRows: async (tenant) =>
      Number(
        inspector.prepare("SELECT count(*) AS stored FROM hawser_agents_entries WHERE tenant = ?").get(tenant)?.[
          "stored"
        ],
      ),
    openRuns: async (tenant) =>
      Number(
        inspector
          .prepare("SELECT coalesce(sum(open_runs), 0) AS open_runs FROM hawser_agents_tenants WHERE tenant = ?")
          .get(tenant)?.["open_runs"],
      ),
  });
});

describe("sqlite erase", () => {
  const SELECT_ENTRIES = "SELECT count(*) FROM hawser_agents_entries";

  function markedEntry(): { marker: string; entry: string } {
    const marker = `erase-marker-${randomUUID()}`;
    return { marker, entry: JSON.stringify({ note: marker }) };
  }

  function holds(texts: readonly string[], marker: string): boolean {
    return texts.some((text) => text.includes(marker));
  }

  test("sqlite delete leaves no marker on disk", async (t) => {
    const { store, file, storedTexts } = sqliteStore(t);
    t.after(() => store.close());
    const tenant = randomUUID();
    const { marker, entry } = markedEntry();
    await store.create(tenant, "marked-root", [entry], JOURNAL_VERSION, true, ROOT);
    await store.create(tenant, "marked-child", [entry], JOURNAL_VERSION, true, childOf("marked-root"));
    assert.ok(holds(await storedTexts(), marker));

    assert.equal(await store.deleteTree(tenant, "marked-root"), true);

    assert.ok(!holds(await storedTexts(), marker));
    assert.equal(statSync(`${file}-wal`).size, 0);
  });

  test("purge leaves no marker on disk", async (t) => {
    const { store, file, storedTexts } = sqliteStore(t);
    t.after(() => store.close());
    const tenant = randomUUID();
    const { marker, entry } = markedEntry();
    await store.create(tenant, "marked-root", [entry], JOURNAL_VERSION, true, ROOT);
    assert.ok(holds(await storedTexts(), marker));

    assert.equal((await store.purgeClosed(tenant, Date.now() + FAR_FUTURE_MS, undefined, PAGE)).deleted, 1);

    assert.ok(!holds(await storedTexts(), marker));
    assert.equal(statSync(`${file}-wal`).size, 0);
  });

  function writeV1StoreWithFreedMarkerCopy(file: string, tenant: string, entry: string): void {
    copyFileSync(V1_SQLITE_STORE, file);
    const writer = new DatabaseSync(file);
    try {
      writer.exec("PRAGMA journal_mode = WAL");
      writer.exec("PRAGMA secure_delete = OFF");
      const insertRun = writer.prepare(
        "INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, journal_version, closed) VALUES (?, ?, ?, 1, ?, 1)",
      );
      const insertEntry = writer.prepare("INSERT INTO hawser_agents_entries VALUES (?, ?, ?, ?)");
      insertRun.run(tenant, V1_MARKED_ROOT, 1, JOURNAL_VERSION);
      insertRun.run(tenant, V1_KEPT_ROOT, V1_KEPT_ENTRY_COUNT, JOURNAL_VERSION);
      for (let seq = 0; seq < V1_KEPT_ENTRY_COUNT; seq += 1) {
        insertEntry.run(tenant, V1_KEPT_ROOT, seq, ENTRY);
      }
      insertEntry.run(tenant, V1_MARKED_ROOT, 0, entry);
      insertEntry.run(tenant, V1_MARKED_ROOT, 1, entry);
      writer
        .prepare("DELETE FROM hawser_agents_entries WHERE tenant = ? AND run_id = ? AND seq = ?")
        .run(tenant, V1_MARKED_ROOT, 1);
    } finally {
      writer.close();
    }
  }

  test("sqlite delete after upgrade leaves no marker written before it", async (t) => {
    const { store, file, storedTexts } = sqliteStore(t);
    t.after(() => store.close());
    const tenant = randomUUID();
    const { marker, entry } = markedEntry();
    writeV1StoreWithFreedMarkerCopy(file, tenant, entry);

    await store.migrate();
    assert.equal(await store.deleteTree(tenant, V1_MARKED_ROOT), true);

    assert.ok(!holds(await storedTexts(), marker));
    assert.equal(statSync(`${file}-wal`).size, 0);
  });

  test("sqlite upgrade empties the wal", async (t) => {
    const { store, file } = sqliteStore(t);
    t.after(() => store.close());
    copyFileSync(V1_SQLITE_STORE, file);

    await store.migrate();

    assert.equal(statSync(`${file}-wal`).size, 0);
  });

  test("blocked checkpoint keeps success", async (t) => {
    const { store, file, storedTexts } = sqliteStore(t);
    t.after(() => store.close());
    const tenant = randomUUID();
    const { marker, entry } = markedEntry();
    await store.create(tenant, "marked-root", [entry], JOURNAL_VERSION, true, ROOT);
    await store.create(tenant, "later-root", [ENTRY], JOURNAL_VERSION, true, ROOT);
    const reader = new DatabaseSync(file);
    t.after(() => reader.close());
    reader.exec("BEGIN");
    reader.prepare(SELECT_ENTRIES).get();

    const beganMs = Date.now();
    assert.equal(await store.deleteTree(tenant, "marked-root"), true);
    const elapsedMs = Date.now() - beganMs;

    assert.ok(elapsedMs < BLOCKED_DELETE_BUDGET_MS, `delete took ${elapsedMs} ms`);
    assert.equal(await store.load(tenant, "marked-root"), undefined);
    assert.ok(holds(await storedTexts(), marker));

    reader.exec("COMMIT");
    assert.equal(await store.deleteTree(tenant, "later-root"), true);

    assert.ok(!holds(await storedTexts(), marker));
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

  function createClosedTree(journal: SqliteJournal, tenant: string, name: string): void {
    const [root, child, grandchild] = treeIds(name);
    const members: readonly (readonly [string, Parent | undefined])[] = [
      [root, ROOT],
      [child, childOf(root)],
      [grandchild, childOf(child)],
    ];
    for (const [runId, parent] of members) {
      journal.perform({
        op: "create",
        tenant,
        runId,
        entries: [ENTRY],
        journalVersion: JOURNAL_VERSION,
        closes: true,
        parent,
      });
    }
  }

  test("delete and purge statement budget", (t) => {
    const { journal } = openJournal(t);
    const tenant = randomUUID();
    createClosedTree(journal, tenant, "deleted");
    createClosedTree(journal, tenant, "purged");
    const statementSpies = [
      t.mock.method(StatementSync.prototype, "all"),
      t.mock.method(StatementSync.prototype, "get"),
      t.mock.method(StatementSync.prototype, "run"),
    ];
    const executed = t.mock.method(DatabaseSync.prototype, "exec");
    const requests: readonly (readonly [Request, Reply, number])[] = [
      [{ op: "deleteTree", tenant, runId: "deleted-root" }, { kind: "deleted", found: true }, DELETE_STATEMENT_BUDGET],
      [
        { op: "purgeClosed", tenant, closedBeforeMs: Date.now() + FAR_FUTURE_MS, after: undefined, limit: PAGE },
        { kind: "purged", batch: { deleted: 1, nextAfter: undefined } },
        PURGE_STATEMENT_BUDGET,
      ],
    ];

    for (const [request, reply, budget] of requests) {
      for (const spy of [...statementSpies, executed]) {
        spy.mock.resetCalls();
      }

      assert.deepEqual(journal.perform(request), reply);

      const statements = statementSpies.reduce((total, spy) => total + spy.mock.callCount(), 0);
      assert.ok(statements <= budget, `${request.op} ran ${statements} statements`);
      assert.deepEqual(
        executed.mock.calls.map((call) => call.arguments[0]),
        ["BEGIN IMMEDIATE", "COMMIT", ...SQLITE_CHECKPOINT_PRAGMAS],
        request.op,
      );
    }
  });

  function boundStatement(call: {
    readonly this: unknown;
    readonly arguments: readonly unknown[];
  }): readonly [text: string, parameters: (string | number)[]] {
    assert.ok(call.this instanceof StatementSync);
    return [
      call.this.sourceSQL,
      call.arguments.filter((parameter) => typeof parameter === "string" || typeof parameter === "number"),
    ];
  }

  test("tree statements read rows by key under table statistics", (t) => {
    const { journal, file } = openJournal(t);
    const tenant = randomUUID();
    createClosedTree(journal, randomUUID(), "only");
    const inspector = new DatabaseSync(file);
    t.after(() => inspector.close());
    inspector.exec("ANALYZE");
    for (let position = 0; position < ANALYZED_TENANTS; position += 1) {
      seed(journal, randomUUID());
    }
    for (const name of ["read", "deleted", "purged-first", "purged-next"]) {
      createClosedTree(journal, tenant, name);
    }
    const closedBeforeMs = Date.now() + FAR_FUTURE_MS;
    const queried = t.mock.method(StatementSync.prototype, "all");
    const fetched = t.mock.method(StatementSync.prototype, "get");
    const written = t.mock.method(StatementSync.prototype, "run");
    journal.perform({ op: "runTree", tenant, runId: "read-root" });
    journal.perform({ op: "deleteTree", tenant, runId: "deleted-root" });
    journal.perform({ op: "purgeClosed", tenant, closedBeforeMs, after: undefined, limit: ONE_TREE_PER_BATCH });
    journal.perform({ op: "purgeClosed", tenant, closedBeforeMs, after: { closedAtMs: 0, runId: "" }, limit: PAGE });
    const statements = [
      ...queried.mock.calls.map(boundStatement),
      ...fetched.mock.calls.map(boundStatement),
      ...written.mock.calls.map(boundStatement),
    ];
    t.mock.restoreAll();
    const unboundedSteps = (): string[] =>
      statements.flatMap(([text, parameters]) =>
        inspector
          .prepare(`EXPLAIN QUERY PLAN ${text}`)
          .all(...parameters)
          .map(({ detail }) => String(detail))
          .filter((step) => (step.startsWith("SCAN ") && !BOUNDED_SQLITE_SCANS.has(step)) || step.includes("AUTOMATIC"))
          .map((step) => `${step} in ${text}`),
      );

    assert.equal(statements.length, TREE_STATEMENTS);
    assert.deepEqual(unboundedSteps(), []);
    inspector.exec("ANALYZE");
    assert.deepEqual(unboundedSteps(), []);
  });

  test("purge candidates use the closed roots index", (t) => {
    const { journal, file } = openJournal(t);
    const tenant = randomUUID();
    createClosedTree(journal, tenant, "first");
    createClosedTree(journal, tenant, "second");
    const inspector = new DatabaseSync(file);
    t.after(() => inspector.close());
    const cursors: readonly (PurgeCursor | undefined)[] = [undefined, { closedAtMs: 0, runId: "" }];

    for (const after of cursors) {
      const queries = t.mock.method(StatementSync.prototype, "all");
      journal.perform({ op: "purgeClosed", tenant, closedBeforeMs: 0, after, limit: PAGE });
      const [call] = queries.mock.calls;
      queries.mock.restore();
      assert.ok(call !== undefined && call.this instanceof StatementSync);
      const steps = inspector.prepare(`EXPLAIN QUERY PLAN ${call.this.sourceSQL}`).all(...call.arguments);
      const candidates = steps.find(({ detail }) => String(detail).includes(CLOSED_ROOTS_INDEX));
      const plan = steps.map(({ detail }) => String(detail)).join("\n");

      assert.ok(candidates !== undefined, plan);
      assert.match(
        String(candidates["detail"]),
        new RegExp(`^SEARCH hawser_agents_runs USING (COVERING )?INDEX ${CLOSED_ROOTS_INDEX} \\(tenant=\\? AND `),
        plan,
      );
      assert.ok(
        !steps.some((step) => step["parent"] === candidates["parent"] && String(step["detail"]).includes("TEMP B-TREE")),
        plan,
      );
      assert.ok(!steps.some(({ detail }) => /^SCAN hawser_agents_(runs|entries)/.test(String(detail))), plan);
    }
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
      connect: async () => {
        const client = await target.connect();
        return {
          query: (text, values) => {
            recorded.push({ text, values });
            return client.query(text, values);
          },
          release: (destroy) => client.release(destroy),
          on: (event, listener) => client.on(event, listener),
          removeListener: (event, listener) => client.removeListener(event, listener),
        };
      },
    };
  }

  async function statementsOf(call: () => Promise<unknown>): Promise<readonly RecordedQuery[]> {
    const start = recorded.length;
    await call();
    return recorded.slice(start).filter(({ text }) => !TRANSACTION_CONTROL.has(text));
  }

  function stamp(column: "created_at" | "closed_at"): StampRunTime {
    return async (tenant, runId, stampedMs) => {
      await pool.query(
        `UPDATE hawser_agents_runs SET ${column} = timestamptz 'epoch' + $3::bigint * interval '1 millisecond' WHERE tenant = $1 AND run_id = $2`,
        [tenant, runId, stampedMs],
      );
    };
  }

  async function storedCount(query: string, tenant: string): Promise<number> {
    return Number((await pool.query(query, [tenant])).rows[0].stored);
  }

  async function databaseClockMs(): Promise<number> {
    return Number((await pool.query(POSTGRES_CLOCK_MS)).rows[0].now_ms);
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

  runCatalogContract(() => store, databaseClockMs, {
    stampCreatedAt: stamp("created_at"),
    stampClosedAt: stamp("closed_at"),
    entryRows: (tenant) => storedCount("SELECT count(*) AS stored FROM hawser_agents_entries WHERE tenant = $1", tenant),
    openRuns: (tenant) =>
      storedCount("SELECT coalesce(sum(open_runs), 0) AS stored FROM hawser_agents_tenants WHERE tenant = $1", tenant),
  });

  test("delete and purge statement budget", async () => {
    const tenant = randomUUID();
    await createTree(store, tenant, "deleted");
    await createTree(store, tenant, "purged");
    const closedBeforeMs = (await databaseClockMs()) + FAR_FUTURE_MS;

    const deleting = await statementsOf(async () => {
      assert.equal(await store.deleteTree(tenant, "deleted-root"), true);
    });
    const purging = await statementsOf(async () => {
      assert.equal((await store.purgeClosed(tenant, closedBeforeMs, undefined, PAGE)).deleted, 1);
    });

    assert.ok(deleting.length <= DELETE_STATEMENT_BUDGET, `delete ran ${deleting.length} statements`);
    assert.ok(purging.length <= PURGE_STATEMENT_BUDGET, `purge ran ${purging.length} statements`);
  });

  async function indexedPlanNodes({ text, values }: RecordedQuery): Promise<PlanNode[]> {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("SET LOCAL enable_seqscan = off");
      await client.query("SET LOCAL enable_sort = off");
      const explained = await client.query(`EXPLAIN (FORMAT JSON) ${text}`, values);
      return planNodes(explained.rows[0]["QUERY PLAN"][0].Plan);
    } finally {
      await client.query("ROLLBACK");
      client.release();
    }
  }

  test("purge candidates use the closed roots index", async () => {
    const tenant = randomUUID();
    await createTree(store, tenant, "first");
    await createTree(store, tenant, "second");
    const cursors: readonly (PurgeCursor | undefined)[] = [undefined, { closedAtMs: 0, runId: "" }];

    for (const after of cursors) {
      const [query] = await statementsOf(() => store.purgeClosed(tenant, 0, after, PAGE));
      assert.ok(query !== undefined);
      const nodes = await indexedPlanNodes(query);
      const candidates = nodes.find((node) => node["Subplan Name"] === "CTE candidates");
      assert.ok(candidates !== undefined, "the plan has no candidates CTE");
      assert.deepEqual(
        planNodes(candidates).map((node) => [node["Node Type"], node["Index Name"]]),
        [
          ["Limit", undefined],
          ["LockRows", undefined],
          ["Index Scan", CLOSED_ROOTS_INDEX],
        ],
      );
      const memberLookup = nodes.find((node) => node["Alias"] === "r");
      assert.deepEqual(
        [memberLookup?.["Parent Relationship"], memberLookup?.["Node Type"], memberLookup?.["Index Name"]],
        ["SubPlan", "Index Scan", POSTGRES_PRIMARY_KEY_INDEX],
      );
    }
  });

  test("concurrent postgres purges delete each tree once", async (t) => {
    const otherPool = new pg.Pool({ connectionString: database.connectionString });
    t.after(() => otherPool.end());
    const otherStore = new PostgresStore(otherPool);
    const tenant = randomUUID();
    for (let position = 0; position < CONCURRENT_TREES; position += 1) {
      const root = paddedRunId(position);
      await createRun(store, tenant, root, true);
      await createRun(store, tenant, `${root}-child`, true, childOf(root));
    }
    const closedBeforeMs = (await databaseClockMs()) + FAR_FUTURE_MS;

    const [first, second, deletedAlone] = await Promise.all([
      purgeUntilDone(store, tenant, closedBeforeMs, CONCURRENT_BATCH),
      purgeUntilDone(otherStore, tenant, closedBeforeMs, CONCURRENT_BATCH),
      otherStore.deleteTree(tenant, paddedRunId(CONTESTED_TREE)),
    ]);

    assert.equal(first.deleted + second.deleted + Number(deletedAlone), CONCURRENT_TREES);
    assert.deepEqual(await listedIds(store, tenant, "all", false), []);
    assert.equal(
      await storedCount("SELECT count(*) AS stored FROM hawser_agents_entries WHERE tenant = $1", tenant),
      0,
    );
  });

  async function untilASessionWaitsOnALock(): Promise<void> {
    const deadline = Date.now() + LOCK_WAIT_DEADLINE_MS;
    while (Number((await pool.query(COUNT_LOCK_WAITS)).rows[0].waiting) === 0) {
      assert.ok(Date.now() < deadline, "no session waited on a row lock");
      await delay(LOCK_WAIT_POLL_MS);
    }
  }

  test("delete of a tree another transaction erases is false", async () => {
    const tenant = randomUUID();
    await createTree(store, tenant, "contested");
    const eraser = await pool.connect();
    try {
      await eraser.query("BEGIN");
      await eraser.query("DELETE FROM hawser_agents_entries WHERE tenant = $1", [tenant]);
      await eraser.query("DELETE FROM hawser_agents_runs WHERE tenant = $1", [tenant]);
      const deleting = store.deleteTree(tenant, "contested-root");
      await untilASessionWaitsOnALock();
      await eraser.query("COMMIT");

      assert.equal(await deleting, false);
    } finally {
      eraser.release(true);
    }
  });

  test("purge skips a root another transaction holds", async () => {
    const tenant = randomUUID();
    await createTree(store, tenant, "held");
    await createTree(store, tenant, "free");
    const closedBeforeMs = (await databaseClockMs()) + FAR_FUTURE_MS;
    const holder = await pool.connect();
    try {
      await holder.query("BEGIN");
      await holder.query("SELECT 1 FROM hawser_agents_runs WHERE tenant = $1 AND run_id = $2 FOR UPDATE", [
        tenant,
        "held-root",
      ]);

      const purged = await Promise.race([
        store.purgeClosed(tenant, closedBeforeMs, undefined, PAGE),
        delay(SKIP_LOCKED_WAIT_MS, BLOCKED, { ref: false }),
      ]);

      assert.deepEqual(purged, { deleted: 1, nextAfter: undefined });
    } finally {
      holder.release(true);
    }
    assert.deepEqual(await listedIds(store, tenant, "all", true), ["held-root"]);
  });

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
