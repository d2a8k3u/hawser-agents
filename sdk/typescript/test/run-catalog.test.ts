import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { Agent, type AgentOptions } from "../src/agent.ts";
import { InvalidTenant, JournalError, RunNotDeletable, RunNotFound, StoreUnavailable } from "../src/errors.ts";
import type { TreeRuns } from "../src/runs.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import type { PurgeBatch, RunState, Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { Workflow, toolStep } from "../src/workflow.ts";
import { openaiAt } from "./agent-helpers.ts";

const TENANT = "a";
const OWNED = { tenant: TENANT };
const ROOT = "root-run";
const CHILD = "child-run";
const OPEN_ROOT = "open-root-run";
const ABSENT = "absent-run";
const ENTRIES = ["{}"];
const JOURNAL_VERSION = 2;
const TRIM_JOURNAL_VERSION = 0;
const UNUSED_PROVIDER_URL = "http://127.0.0.1:9";
const CATALOG_REQUIRED = "listRuns, deleteTree, purgeRuns and treeRunIds need InMemoryStore, SqliteStore or PostgresStore";
const SEEDED_RUNS = 250;
const PAGE_LIMIT = 100;
const PURGE_BATCH = 100;
const LARGEST_PAGE = 1000;
const MOCK_TICK_MS = 100;
const STORE_CALL_TIMEOUT_MS = 5_000;
const FIRST_RETRY_BACKOFF_MS = 500;
const TRIM_GOLDEN = new URL("../../../conformance/providers/golden/trim.jsonl", import.meta.url);
const HISTORY_TRIMMED = "history_trimmed";
const REPLAY_CHANGING_DROPPED = 1;

type PurgeArguments = Parameters<InMemoryStore["purgeClosed"]>;

type Spied ={ readonly store: InMemoryStore; readonly calls: string[] };

function spied(store: InMemoryStore = new InMemoryStore()): Spied {
  const calls: string[] = [];
  const spy = new Proxy(store, {
    get(target, key) {
      const value: unknown = Reflect.get(target, key);
      if (typeof value !== "function") {
        return value;
      }
      return (...args: unknown[]): unknown => {
        calls.push(String(key));
        return Reflect.apply(value, target, args);
      };
    },
  });
  return { store: spy, calls };
}

function journalOnly(store: InMemoryStore = new InMemoryStore()): Store {
  return {
    create: (...args) => store.create(...args),
    load: (...args) => store.load(...args),
    claim: (...args) => store.claim(...args),
    append: (...args) => store.append(...args),
  };
}

const ECHO = tool({ name: "echo", description: "Echo the input", execute: async (input) => input });

function agentOn(store: Store, options: Partial<AgentOptions> = {}): Agent {
  return new Agent({ name: "catalog", model: "gpt-5.5", store, providers: openaiAt(UNUSED_PROVIDER_URL), ...options });
}

function workflowOn(store: Store): Workflow {
  return new Workflow({ name: "flow", steps: [toolStep("echo", ECHO, { input: "/input" })], store });
}

function seededIds(count: number): string[] {
  return Array.from({ length: count }, (_, index) => `run-${String(index).padStart(3, "0")}`);
}

async function seedClosedRoots(store: Store, count: number): Promise<string[]> {
  const ids = seededIds(count);
  for (const runId of ids) {
    await store.create(TENANT, runId, ENTRIES, JOURNAL_VERSION, true, undefined);
  }
  return ids;
}

async function seedTrees(store: Store): Promise<void> {
  await store.create(TENANT, ROOT, ENTRIES, JOURNAL_VERSION, true, undefined);
  await store.create(TENANT, CHILD, ENTRIES, JOURNAL_VERSION, true, { runId: ROOT, effect: 1 });
  await store.create(TENANT, OPEN_ROOT, ENTRIES, JOURNAL_VERSION, false, undefined);
}

async function closedRunCount(store: Store): Promise<number> {
  return (await agentOn(store).listRuns({ ...OWNED, state: "closed", limit: LARGEST_PAGE })).runs.length;
}

async function advance(t: TestContext, ms: number): Promise<void> {
  for (let elapsed = 0; elapsed < ms; elapsed += MOCK_TICK_MS) {
    t.mock.timers.tick(MOCK_TICK_MS);
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function afterEveryClose(): Date {
  return new Date(Date.now() + 1);
}

function unreplayableTrimEntries(): string[] {
  return readFileSync(TRIM_GOLDEN, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => {
      const entry = JSON.parse(line) as { readonly type: string };
      return entry.type === HISTORY_TRIMMED ? JSON.stringify({ ...entry, dropped: REPLAY_CHANGING_DROPPED }) : line;
    });
}

test("tenant is checked before the store", async () => {
  const { store, calls } = spied();
  const agent = agentOn(store);
  const foreign = { tenant: "a b" };

  for (const call of [
    () => agent.listRuns(foreign),
    () => agent.deleteTree(ROOT, foreign),
    () => agent.purgeRuns(afterEveryClose(), foreign),
    () => agent.treeRunIds(ROOT, foreign),
  ]) {
    await assert.rejects(call, InvalidTenant);
  }

  assert.deepEqual(calls, []);
});

test("bad options are rejected before the store", async () => {
  const { store, calls } = spied();
  const agent = agentOn(store);
  const unknownState: string = "x";

  for (const call of [
    () => agent.listRuns({ ...OWNED, state: unknownState as RunState }),
    () => agent.listRuns({ ...OWNED, limit: 0 }),
    () => agent.listRuns({ ...OWNED, limit: LARGEST_PAGE + 1 }),
    () => agent.listRuns({ ...OWNED, limit: 1.5 }),
    () => agent.listRuns({ ...OWNED, after: "" }),
    () => agent.purgeRuns(new Date(Number.NaN), OWNED),
    () => agent.purgeRuns(afterEveryClose(), { ...OWNED, batchSize: 0 }),
    () => agent.purgeRuns(afterEveryClose(), { ...OWNED, batchSize: LARGEST_PAGE + 1 }),
  ]) {
    await assert.rejects(call, RangeError);
  }

  assert.deepEqual(calls, []);
});

test("a store without the catalog is a type error", async () => {
  const agent = agentOn(journalOnly());

  for (const call of [
    () => agent.listRuns(OWNED),
    () => agent.deleteTree(ROOT, OWNED),
    () => agent.purgeRuns(afterEveryClose(), OWNED),
    () => agent.treeRunIds(ROOT, OWNED),
  ]) {
    await assert.rejects(call, { name: "TypeError", message: CATALOG_REQUIRED });
  }
});

test("listRuns pages through the agent", async () => {
  const store = new InMemoryStore();
  const ids = await seedClosedRoots(store, SEEDED_RUNS);

  for (const runs of [agentOn(store), workflowOn(store)] satisfies TreeRuns[]) {
    const pages: string[][] = [];
    let after: string | undefined;
    do {
      const page = await runs.listRuns({ ...OWNED, limit: PAGE_LIMIT, after });
      pages.push(page.runs.map(({ runId }) => runId));
      after = page.nextAfter;
    } while (after !== undefined);

    assert.deepEqual(
      pages.map((page) => page.length),
      [PAGE_LIMIT, PAGE_LIMIT, SEEDED_RUNS - 2 * PAGE_LIMIT],
    );
    assert.deepEqual(pages.flat(), ids);
  }
});

test("deleteTree maps store outcomes", async () => {
  const store = new InMemoryStore();
  await seedTrees(store);
  const agent = agentOn(store);

  await assert.rejects(agent.deleteTree(ABSENT, OWNED), RunNotFound);
  await assert.rejects(agent.deleteTree(CHILD, OWNED), { name: "RunNotDeletable", reason: "child_run", runId: CHILD });
  await assert.rejects(agent.deleteTree(OPEN_ROOT, OWNED), (error: unknown) => {
    assert.ok(error instanceof RunNotDeletable, String(error));
    assert.deepEqual([error.reason, error.runId], ["open_run", OPEN_ROOT]);
    return true;
  });
  await agent.deleteTree(ROOT, OWNED);

  assert.deepEqual([await store.load(TENANT, ROOT), await store.load(TENANT, CHILD)], [undefined, undefined]);
  assert.notEqual(await store.load(TENANT, OPEN_ROOT), undefined);
});

test("deleteTree retry after a lost acknowledgement is done", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  class AckDroppedStore extends InMemoryStore {
    deleteAttempts = 0;

    override async deleteTree(tenant: string, runId: string): Promise<boolean> {
      this.deleteAttempts += 1;
      const deleted = await super.deleteTree(tenant, runId);
      if (this.deleteAttempts === 1) {
        throw new StoreUnavailable("acknowledgement lost after commit");
      }
      return deleted;
    }
  }
  const store = new AckDroppedStore();
  await seedTrees(store);

  const deleting = agentOn(store).deleteTree(ROOT, OWNED);
  await advance(t, FIRST_RETRY_BACKOFF_MS + MOCK_TICK_MS);
  await deleting;

  assert.equal(store.deleteAttempts, 2);
  assert.equal(await store.load(TENANT, ROOT), undefined);
});

test("a finished run whose journal no longer replays is read as a tree and deleted", async () => {
  const store = new InMemoryStore();
  await store.create(TENANT, ROOT, unreplayableTrimEntries(), TRIM_JOURNAL_VERSION, true, undefined);
  const agent = agentOn(store, { name: "assistant", tools: [ECHO] });
  await assert.rejects(agent.get(ROOT, OWNED), JournalError);

  const ids = await agent.treeRunIds(ROOT, OWNED);
  await agent.deleteTree(ROOT, OWNED);

  assert.deepEqual(ids, [ROOT]);
  assert.equal(await store.load(TENANT, ROOT), undefined);
});

test("purgeRuns batches store calls", async () => {
  const { store, calls } = spied();
  await seedClosedRoots(store, SEEDED_RUNS);

  const purged = await agentOn(store).purgeRuns(afterEveryClose(), { ...OWNED, batchSize: PURGE_BATCH });

  assert.equal(purged, SEEDED_RUNS);
  assert.equal(calls.filter((call) => call === "purgeClosed").length, Math.floor(SEEDED_RUNS / PURGE_BATCH) + 1);
  assert.equal(await closedRunCount(store), 0);
});

test("purge stops before the next batch on abort", async () => {
  const stop = new AbortController();
  const reason = new Error("operator stopped the purge");
  class AbortingStore extends InMemoryStore {
    purgeCalls = 0;

    override async purgeClosed(...args: PurgeArguments): Promise<PurgeBatch> {
      this.purgeCalls += 1;
      const batch = await super.purgeClosed(...args);
      stop.abort(reason);
      return batch;
    }
  }
  const store = new AbortingStore();
  await seedClosedRoots(store, SEEDED_RUNS);

  await assert.rejects(
    agentOn(store).purgeRuns(afterEveryClose(), { ...OWNED, batchSize: PURGE_BATCH, signal: stop.signal }),
    (error: unknown) => error === reason,
  );

  assert.equal(store.purgeCalls, 1);
  assert.equal(await closedRunCount(store), SEEDED_RUNS - PURGE_BATCH);
});

test("a failed purge batch keeps finished batches", async () => {
  const failure = new StoreUnavailable("connection reset");
  class FailingSecondBatchStore extends InMemoryStore {
    purgeCalls = 0;

    override async purgeClosed(...args: PurgeArguments): Promise<PurgeBatch> {
      this.purgeCalls += 1;
      if (this.purgeCalls === 2) {
        throw failure;
      }
      return super.purgeClosed(...args);
    }
  }
  const store = new FailingSecondBatchStore();
  await seedClosedRoots(store, SEEDED_RUNS);

  await assert.rejects(
    agentOn(store).purgeRuns(afterEveryClose(), { ...OWNED, batchSize: PURGE_BATCH }),
    (error: unknown) => error === failure,
  );

  assert.equal(store.purgeCalls, 2);
  assert.equal(await closedRunCount(store), SEEDED_RUNS - PURGE_BATCH);
});

test("purge batch timeout is not retried", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  class HungPurgeStore extends InMemoryStore {
    purgeCalls = 0;

    override purgeClosed(): Promise<PurgeBatch> {
      this.purgeCalls += 1;
      return new Promise(() => {});
    }
  }
  const store = new HungPurgeStore();
  await seedClosedRoots(store, 1);
  const outcomes: unknown[] = [];
  agentOn(store)
    .purgeRuns(afterEveryClose(), OWNED)
    .then(
      (purged) => outcomes.push(purged),
      (error: unknown) => outcomes.push(error),
    );

  await advance(t, STORE_CALL_TIMEOUT_MS + FIRST_RETRY_BACKOFF_MS + STORE_CALL_TIMEOUT_MS);

  assert.equal(outcomes.length, 1);
  const [failure] = outcomes;
  assert.ok(failure instanceof StoreUnavailable, String(failure));
  assert.equal(failure.message, "store unavailable during purgeRuns");
  assert.equal(store.purgeCalls, 1);
});
