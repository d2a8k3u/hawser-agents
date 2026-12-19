import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import pg from "pg";

import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import { fake } from "./agent-helpers.ts";
import { Child, executions } from "./child-process.ts";
import { CLAIM_READY_SIGNAL, PARKED_SIGNAL, parkFlags, type ChildOutcome } from "./crash-child.ts";
import type { RecordedRequest } from "./fake-provider.ts";
import { ExactMemory } from "./memory-port.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { temporaryDirectory } from "./temporary-directory.ts";
import {
  ACTOR,
  CHILD_INSTRUCTIONS,
  DONE_TEXT,
  FAN_OUT_CITIES,
  TREE_PROVIDERS,
  actOnTree,
  tenantOf,
  treeOf,
  type TreeAction,
  type TreeScenario,
} from "./tree-crash-child.ts";

const CHILD_ENTRY = fileURLToPath(new URL("./tree-crash-child.ts", import.meta.url));
const PARK_SIGNAL_BUDGET_MS = 30_000;
const RUNS_TABLE_IDS = "SELECT run_id FROM hawser_agents_runs";
const MEMORY_ROWS = "SELECT id FROM hawser_agents_memory";
const WORKFLOW_OUTPUT = JSON.stringify(FAN_OUT_CITIES.map((city) => `18 celsius in ${city}`));
const MATRIX_OUTPUTS: Readonly<Partial<Record<TreeScenario, string>>> = {
  as_tool: DONE_TEXT,
  handoff: DONE_TEXT,
  workflow: WORKFLOW_OUTPUT,
};

type DurableTree = {
  readonly childSpec: string;
  readonly store: Store;
  runIds(): Promise<string[]>;
  query(sql: string): Promise<unknown[]>;
};

type Write = { readonly runId: string; readonly creates: boolean; readonly types: readonly string[] };

type Journals = Readonly<Record<string, readonly string[] | undefined>>;

type Summary = { readonly status: string; readonly output: string | undefined; readonly children: readonly string[] };

type Reference = {
  readonly journals: Journals;
  readonly writes: readonly Write[];
  readonly requests: readonly string[];
  readonly executed: readonly string[];
  readonly summary: Summary;
};

type ApprovalDecided = { readonly type: string; readonly approved?: boolean; readonly actor?: string };

type KillPoint =
  | { readonly kind: "write"; readonly write: number; readonly when: "before" | "after" }
  | { readonly kind: "tool"; readonly execution: number }
  | { readonly kind: "provider"; readonly request: number };

type Deployment = {
  readonly scenario: TreeScenario;
  readonly durable: DurableTree;
  readonly runId: string;
  readonly providerUrl: string;
  readonly executionLog: string;
};

function openSqlite(t: TestContext): DurableTree {
  const path = join(temporaryDirectory(t), "journal.db");
  const store = new SqliteStore(path);
  t.after(() => store.close());
  const query = async (sql: string): Promise<unknown[]> => {
    const inspector = openJournalDatabase(path);
    try {
      return inspector.prepare(sql).all();
    } finally {
      inspector.close();
    }
  };
  return { childSpec: `sqlite:${path}`, store, runIds: () => runIdsOf(query), query };
}

async function openPostgres(t: TestContext, { vector = false } = {}): Promise<DurableTree> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  if (vector) {
    await pool.query("CREATE EXTENSION vector");
  }
  const store = new PostgresStore(pool);
  await store.createSchema();
  const query = async (sql: string): Promise<unknown[]> => (await pool.query(sql)).rows;
  return { childSpec: `postgres:${database.connectionString}`, store, runIds: () => runIdsOf(query), query };
}

async function runIdsOf(query: (sql: string) => Promise<unknown[]>): Promise<string[]> {
  return (await query(RUNS_TABLE_IDS)).map((row) => String((row as { run_id: unknown }).run_id)).sort();
}

const DURABLE_TREES = [
  { name: "sqlite", options: {}, open: async (t: TestContext) => openSqlite(t) },
  { name: "postgres", options: needsPostgres, open: (t: TestContext) => openPostgres(t) },
] as const;

class TreeWriteRecorder extends InMemoryStore {
  readonly writes: Write[] = [];

  override async create(...args: Parameters<Store["create"]>): Promise<number> {
    const [, runId, entries] = args;
    const epoch = await super.create(...args);
    this.writes.push({ runId, creates: true, types: entryTypes(entries) });
    return epoch;
  }

  override async append(...args: Parameters<Store["append"]>): Promise<void> {
    const [, runId, , , entries] = args;
    await super.append(...args);
    this.writes.push({ runId, creates: false, types: entryTypes(entries) });
  }
}

function entryTypes(entries: readonly string[]): string[] {
  return entries.map((entry) => (JSON.parse(entry) as { readonly type: string }).type);
}

function instructionsOf(request: RecordedRequest): string {
  const [first] = (JSON.parse(request.body) as { messages: readonly { role: string; content: unknown }[] }).messages;
  return first.role === "system" ? String(first.content) : "";
}

function summary(result: RunResult | undefined): Summary | undefined {
  return result === undefined
    ? undefined
    : { status: result.status, output: result.output, children: result.children.map((child) => child.status) };
}

async function journalsOf(store: Store, tenant: string, runIds: Iterable<string>): Promise<Journals> {
  const journals: Record<string, readonly string[] | undefined> = {};
  for (const runId of runIds) {
    journals[runId] = (await store.load(tenant, runId))?.entries;
  }
  return journals;
}

async function uninterrupted(
  t: TestContext,
  scenario: TreeScenario,
  runId: string,
  actions: readonly TreeAction[] = ["run"],
): Promise<Reference> {
  const provider = await fake(t, TREE_PROVIDERS[scenario]);
  const store = new TreeWriteRecorder();
  const executionLog = join(temporaryDirectory(t), "executions");
  const tree = treeOf({ scenario, store, providerUrl: provider.url, executionLog, memoryPort: new ExactMemory() });
  let result: RunResult | undefined;
  for (const action of actions) {
    result = await actOnTree(tree, scenario, action, runId);
  }
  const reached = summary(result);
  assert.ok(reached !== undefined);
  return {
    journals: await journalsOf(store, tenantOf(scenario), new Set(store.writes.map((write) => write.runId))),
    writes: store.writes,
    requests: provider.requests.map(instructionsOf),
    executed: executions(executionLog).map((execution) => execution.key),
    summary: reached,
  };
}

function killPoints(reference: Reference): KillPoint[] {
  return [
    ...reference.writes.slice(1).map((_, index) => ({ kind: "write", write: index + 1, when: "before" }) as const),
    ...reference.writes.map((_, write) => ({ kind: "write", write, when: "after" }) as const),
    ...reference.executed.map((_, index) => ({ kind: "tool", execution: index + 1 }) as const),
    ...reference.requests.map((_, index) => ({ kind: "provider", request: index + 1 }) as const),
  ];
}

function slug(point: KillPoint): string {
  switch (point.kind) {
    case "write":
      return `${point.when}-write-${point.write}`;
    case "tool":
      return `tool-${point.execution}`;
    case "provider":
      return `model-request-${point.request}`;
  }
}

function spawnTree(t: TestContext, deployment: Deployment, action: TreeAction, flags: readonly string[] = []): Child {
  return new Child(t, CHILD_ENTRY, [
    "--scenario",
    deployment.scenario,
    "--action",
    action,
    "--store",
    deployment.durable.childSpec,
    "--run-id",
    deployment.runId,
    "--provider-url",
    deployment.providerUrl,
    "--execution-log",
    deployment.executionLog,
    ...flags,
  ]);
}

async function reached(signalled: Promise<boolean>): Promise<boolean> {
  const budget = AbortSignal.timeout(PARK_SIGNAL_BUDGET_MS);
  const timedOut = new Promise<boolean>((resolve) => budget.addEventListener("abort", () => resolve(false)));
  return Promise.race([signalled, timedOut]);
}

async function deploy(
  t: TestContext,
  scenario: TreeScenario,
  durable: DurableTree,
  runId: string,
  holdAt?: number,
): Promise<Deployment & { readonly held: Promise<void> }> {
  const provider = await fake(t, { ...TREE_PROVIDERS[scenario], holdAt });
  const executionLog = join(temporaryDirectory(t), "executions");
  return { scenario, durable, runId, providerUrl: provider.url, executionLog, held: provider.held };
}

function journaledToolKeys(tenant: string, journals: Journals): string[] {
  return Object.entries(journals).flatMap(([runId, entries]) =>
    (entries ?? [])
      .map((entry) => JSON.parse(entry) as { readonly type: string; readonly effect?: number })
      .filter((entry) => entry.type === "tool_returned")
      .map((entry) => `${tenant}/${runId}/${entry.effect}`),
  );
}

function isPrefix(atKill: readonly string[] | undefined, final: readonly string[] | undefined): boolean {
  return atKill === undefined || JSON.stringify(final?.slice(0, atKill.length)) === JSON.stringify(atKill);
}

async function killAndRecover(t: TestContext, scenario: TreeScenario, point: KillPoint): Promise<void> {
  const durable = openSqlite(t);
  const runId = randomUUID();
  const reference = await uninterrupted(t, scenario, runId);
  const deployment = await deploy(t, scenario, durable, runId, point.kind === "provider" ? point.request : undefined);
  const crashing = spawnTree(t, deployment, "run", parkFlags(point));

  assert.ok(
    await reached(point.kind === "provider" ? deployment.held.then(() => true) : crashing.signalled(PARKED_SIGNAL)),
    `the run never reached ${slug(point)}`,
  );
  await crashing.kill();
  const tenant = tenantOf(scenario);
  const atKill = await journalsOf(durable.store, tenant, Object.keys(reference.journals));
  const executedBeforeKill = executions(deployment.executionLog).length;
  const recovered = await spawnTree(t, deployment, "resume").outcome();

  assert.deepEqual(summary(recovered.result), reference.summary, JSON.stringify(recovered));
  assert.deepEqual(await journalsOf(durable.store, tenant, Object.keys(reference.journals)), reference.journals);
  assert.deepEqual(await durable.runIds(), Object.keys(reference.journals).sort());
  for (const [id, entries] of Object.entries(reference.journals)) {
    assert.ok(isPrefix(atKill[id], entries), `journal ${id} at the kill is not a prefix`);
  }
  const executed = executions(deployment.executionLog).map((execution) => execution.key);
  const journaledAtKill = journaledToolKeys(tenant, atKill);
  assert.deepEqual(
    journaledAtKill.map((key) => executed.filter((ran) => ran === key).length),
    journaledAtKill.map(() => 1),
  );
  const rerun = executed.slice(executedBeforeKill);
  assert.equal(new Set(rerun).size, rerun.length);
  assert.deepEqual([...new Set(executed)].sort(), [...reference.executed].sort());
}

for (const [scenario, output] of Object.entries(MATRIX_OUTPUTS) as [TreeScenario, string][]) {
  test(`tree kill matrix resume equals uninterrupted (${scenario})`, async (t) => {
    const reference = await uninterrupted(t, scenario, "enumerate-kill-points");
    assert.equal(reference.summary.output, output);

    for (const point of killPoints(reference)) {
      await t.test(slug(point), (caseContext) => killAndRecover(caseContext, scenario, point));
    }
  });
}

function firstIndex<T>(values: readonly T[], matches: (value: T) => boolean): number {
  const index = values.findIndex(matches);
  assert.notEqual(index, -1, "no value matches");
  return index;
}

function writeSlugs(write: number): string[] {
  return (["before", "after"] as const).map((when) => slug({ kind: "write", write, when }));
}

test("named tree boundaries are kill points", async (t) => {
  const rootId = "named-root";
  const asTool = await uninterrupted(t, "as_tool", rootId);
  const handoff = await uninterrupted(t, "handoff", rootId);
  const childRequest = firstIndex(asTool.requests, (instructions) => instructions === CHILD_INSTRUCTIONS) + 1;
  const childTool = firstIndex(asTool.executed, (key) => !key.startsWith(`${DEFAULT_TENANT}/${rootId}/`)) + 1;
  const childCreate = firstIndex(asTool.writes, (write) => write.creates && write.runId !== rootId);
  const childAppend = firstIndex(asTool.writes, (write) => !write.creates && write.runId !== rootId);
  const childCreated = firstIndex(handoff.writes, (write) => write.types.includes("child_created"));
  const named: Record<string, [Reference, string[]]> = {
    "child model call": [asTool, [slug({ kind: "provider", request: childRequest })]],
    "child tool dispatch": [asTool, [slug({ kind: "tool", execution: childTool })]],
    "child create": [asTool, writeSlugs(childCreate)],
    "child append": [asTool, writeSlugs(childAppend)],
    "handoff child_created": [handoff, writeSlugs(childCreated)],
  };

  const missing = Object.fromEntries(
    Object.entries(named).map(([boundary, [reference, slugs]]) => {
      const points = new Set(killPoints(reference).map(slug));
      return [boundary, slugs.filter((point) => !points.has(point))];
    }),
  );

  assert.deepEqual(missing, Object.fromEntries(Object.keys(named).map((boundary) => [boundary, []])));
});

test("memory write killed before its result is journaled keeps one row (postgres)", needsPostgres, async (t) => {
  const durable = await openPostgres(t, { vector: true });
  const runId = randomUUID();
  const reference = await uninterrupted(t, "memory", runId);
  const deployment = await deploy(t, "memory", durable, runId);
  const crashing = spawnTree(t, deployment, "run", ["--park-memory-write"]);
  assert.ok(await reached(crashing.signalled(PARKED_SIGNAL)));
  await crashing.kill();
  const tenant = tenantOf("memory");
  const atKill = (await journalsOf(durable.store, tenant, [runId]))[runId];
  const rowsAtKill = await durable.query(MEMORY_ROWS);

  const recovered = await spawnTree(t, deployment, "resume").outcome();

  const final = await journalsOf(durable.store, tenant, [runId]);
  const written = (final[runId] ?? [])
    .map((entry) => JSON.parse(entry) as { readonly type: string; readonly output?: { readonly ids?: string[] } })
    .filter((entry) => entry.type === "tool_returned")
    .flatMap((entry) => entry.output?.ids ?? []);
  assert.equal(written.length, 1);
  assert.equal(entryTypes(atKill ?? []).at(-1), "tool_called");
  assert.deepEqual(rowsAtKill, [{ id: written[0] }]);
  assert.deepEqual(summary(recovered.result), reference.summary);
  assert.deepEqual(final, reference.journals);
  assert.deepEqual(await durable.query(MEMORY_ROWS), [{ id: written[0] }]);
});

test("child approval killed while suspended is approved from a new process", async (t) => {
  const durable = openSqlite(t);
  const runId = randomUUID();
  const suspension = await uninterrupted(t, "child_approval", runId);
  const reference = await uninterrupted(t, "child_approval", runId, ["run", "approve"]);
  const deployment = await deploy(t, "child_approval", durable, runId);
  const lastSuspensionWrite = { kind: "write", write: suspension.writes.length - 1, when: "after" } as const;
  const crashing = spawnTree(t, deployment, "run", parkFlags(lastSuspensionWrite));
  assert.ok(await reached(crashing.signalled(PARKED_SIGNAL)));
  await crashing.kill();
  const atKill = await journalsOf(durable.store, DEFAULT_TENANT, Object.keys(suspension.journals));

  const approval = await spawnTree(t, deployment, "approve").outcome();

  const final = await journalsOf(durable.store, DEFAULT_TENANT, Object.keys(reference.journals));
  const decisions = Object.values(final)
    .flatMap((entries) => entries ?? [])
    .map((entry) => JSON.parse(entry) as ApprovalDecided)
    .filter((entry) => entry.type === "approval_decided")
    .map((entry) => [entry.approved, entry.actor]);
  assert.deepEqual(suspension.summary, { status: "suspended", output: undefined, children: ["suspended"] });
  assert.deepEqual(atKill, suspension.journals);
  assert.deepEqual(summary(approval.result), { status: "completed", output: DONE_TEXT, children: ["completed"] });
  assert.deepEqual(reference.summary, summary(approval.result));
  assert.deepEqual(final, reference.journals);
  assert.deepEqual(decisions, [[true, ACTOR]]);
  assert.deepEqual(
    executions(deployment.executionLog).map((execution) => execution.key),
    reference.executed,
  );
});

for (const fixture of DURABLE_TREES) {
  test(`two workers resuming one tree create each child once (${fixture.name})`, fixture.options, async (t) => {
    const durable = await fixture.open(t);
    const runId = randomUUID();
    const reference = await uninterrupted(t, "as_tool", runId);
    const childCreate = firstIndex(reference.writes, (write) => write.creates && write.runId !== runId);
    const deployment = await deploy(t, "as_tool", durable, runId);
    const crashing = spawnTree(t, deployment, "run", parkFlags({ kind: "write", write: childCreate, when: "before" }));
    assert.ok(await reached(crashing.signalled(PARKED_SIGNAL)));
    await crashing.kill();
    const atKillIds = await durable.runIds();
    const workers = [1, 2].map(() => spawnTree(t, deployment, "resume", ["--gate-claim"]));
    const gated = await Promise.all(workers.map((worker) => reached(worker.signalled(CLAIM_READY_SIGNAL))));
    assert.deepEqual(gated, [true, true]);

    for (const worker of workers) {
      worker.release();
    }
    const outcomes: ChildOutcome[] = await Promise.all(workers.map((worker) => worker.outcome()));

    const winners = outcomes.filter((outcome) => outcome.result !== undefined).map(({ result }) => summary(result));
    const losers = outcomes.filter((outcome) => outcome.error === "RunConflict");
    const final = await journalsOf(durable.store, DEFAULT_TENANT, Object.keys(reference.journals));
    assert.deepEqual(atKillIds, [runId]);
    assert.deepEqual([winners, losers.length], [[reference.summary], 1], JSON.stringify(outcomes));
    assert.deepEqual(await durable.runIds(), Object.keys(reference.journals).sort());
    assert.deepEqual(final, reference.journals);
    assert.deepEqual(
      executions(deployment.executionLog)
        .map((execution) => execution.key)
        .sort(),
      [...reference.executed].sort(),
    );
  });
}
