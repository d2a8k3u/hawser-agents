import { test, type TestContext, type TestOptions } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import { RunConflict, StoreUnavailable } from "../src/errors.ts";
import type { RunResult } from "../src/result.ts";
import { StoreCalls } from "../src/store-calls.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { FirstAppendAckDroppedStore } from "./ack-dropped-store.ts";
import { entryTypes, fake, journal, openaiAt, openaiToolContents } from "./agent-helpers.ts";
import { Child, executions } from "./child-process.ts";
import {
  CLAIM_READY_SIGNAL,
  LOCKED_SIGNAL,
  PARKED_SIGNAL,
  SCENARIO_INPUT,
  SCENARIO_PROVIDERS,
  parkFlags,
  scenarioAgent,
  type ChildAction,
  type ChildOutcome,
  type ScenarioName,
} from "./crash-child.ts";
import { SCRIPT_USAGE, type FakeProvider, type Script } from "./fake-provider.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const CHILD_ENTRY = fileURLToPath(new URL("./crash-child.ts", import.meta.url));
const PG_TEST_SCRIPT = fileURLToPath(new URL("../../../scripts/pg-test.sh", import.meta.url));
const OUTAGE_CONTAINER = "hawser-agents-pg-outage-ts";
const OUTAGE_PORT = "31434";
const EXTERNAL_COMMAND_BUDGET_MS = 60_000;
const OUTAGE_UNAVAILABLE_BUDGET_MS = 30_000;
const execFileBounded = promisify(execFile);
const ONE_TOOL: Script = { steps: [[{ name: "record", arguments: {} }]], final: "done", usage: SCRIPT_USAGE };
const STORE_CALL_ATTEMPTS = 3;
const STORE_UNAVAILABLE_BUDGET_MS = 16_500;
const MOCK_TICK_MS = 100;
const CLAIMED_ONCE_EPOCH = 2;

type DurableStore = { readonly childSpec: string; readonly store: Store };

type DurableFixture = {
  readonly name: string;
  readonly options: TestOptions;
  open(t: TestContext): Promise<DurableStore>;
};

type StoreFixture = { readonly name: string; readonly options: TestOptions; open(t: TestContext): Promise<Store> };

async function openSqlite(t: TestContext): Promise<DurableStore & { readonly path: string }> {
  const path = join(temporaryDirectory(t), "journal.db");
  const store = new SqliteStore(path);
  t.after(() => store.close());
  return { childSpec: `sqlite:${path}`, path, store };
}

async function openPostgres(t: TestContext): Promise<DurableStore> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  const store = new PostgresStore(pool);
  await store.createSchema();
  return { childSpec: `postgres:${database.connectionString}`, store };
}

const DURABLE_STORES: readonly DurableFixture[] = [
  { name: "sqlite", options: {}, open: openSqlite },
  { name: "postgres", options: needsPostgres, open: openPostgres },
];

const STORES: readonly StoreFixture[] = [
  { name: "memory", options: {}, open: async () => new InMemoryStore() },
  ...DURABLE_STORES.map(({ name, options, open }) => ({
    name,
    options,
    open: async (t: TestContext) => (await open(t)).store,
  })),
];

type Recording = { readonly agent: Agent; readonly executions: string[]; readonly requests: () => number };

async function recordingAgent(t: TestContext, store: Store): Promise<Recording> {
  const server = await fake(t, { script: ONE_TOOL });
  const executions: string[] = [];
  const record = tool({
    name: "record",
    description: "Record",
    execute: async (_args, ctx) => {
      executions.push(ctx.idempotencyKey);
      return "ok";
    },
  });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [record], store, providers: openaiAt(server.url) });
  return { agent, executions, requests: () => server.requests.length };
}

for (const fixture of STORES) {
  test(`ambiguous append fenced by claim (${fixture.name})`, fixture.options, async (t) => {
    const claimed = await fixture.open(t);
    const claimedBetweenAttempts = new FirstAppendAckDroppedStore(claimed, async (runId, epoch, length) => {
      await claimed.claim(DEFAULT_TENANT, runId, epoch, length);
    });
    const fenced = await recordingAgent(t, claimedBetweenAttempts);

    await assert.rejects(fenced.agent.run("record", { runId: "fenced-run" }), RunConflict);

    assert.deepEqual(fenced.executions, []);
    assert.equal(fenced.requests(), 1);
    assert.deepEqual(await entryTypes(claimed, "fenced-run"), [
      "run_started",
      "model_called",
      "model_responded",
      "tool_called",
    ]);
    assert.equal((await claimed.load(DEFAULT_TENANT, "fenced-run"))?.epoch, CLAIMED_ONCE_EPOCH);

    const unclaimed = await fixture.open(t);
    const retried = await recordingAgent(t, new FirstAppendAckDroppedStore(unclaimed, async () => {}));

    const completed = await retried.agent.run("record", { runId: "retried-run" });

    assert.equal(completed.status, "completed");
    assert.deepEqual(retried.executions, [`${DEFAULT_TENANT}/retried-run/3`]);
    assert.deepEqual(await entryTypes(unclaimed, "retried-run"), [
      "run_started",
      "model_called",
      "model_responded",
      "tool_called",
      "tool_returned",
      "model_called",
      "model_responded",
      "run_completed",
    ]);
  });
}

test("create committed with its acknowledgement lost ends as StoreUnavailable and resumes", async (t) => {
  class CreateAckDroppedStore extends InMemoryStore {
    #dropped = false;

    override async create(...args: Parameters<Store["create"]>): Promise<number> {
      const epoch = await super.create(...args);
      if (this.#dropped) {
        return epoch;
      }
      this.#dropped = true;
      throw new StoreUnavailable("acknowledgement lost after commit");
    }
  }
  for (const options of [{}, { tenantRunCap: 1 }]) {
    const label = JSON.stringify(options);
    const store = new CreateAckDroppedStore(options);
    const { agent, executions, requests } = await recordingAgent(t, store);

    await assert.rejects(agent.run("record", { runId: "orphan-run" }), (error: unknown) => {
      assert.ok(error instanceof StoreUnavailable, `${label}: ${String(error)}`);
      assert.match(error.message, /orphan-run/);
      return true;
    });
    assert.deepEqual([executions, requests()], [[], 0], label);

    const resumed = await agent.resume("orphan-run");

    assert.equal(resumed.status, "completed", label);
    assert.deepEqual(executions, [`${DEFAULT_TENANT}/orphan-run/3`], label);
    await assert.rejects(agent.run("record", { runId: "orphan-run" }), RunConflict, label);
  }
});

async function advance(t: TestContext, ms: number): Promise<void> {
  for (let elapsed = 0; elapsed < ms; elapsed += MOCK_TICK_MS) {
    t.mock.timers.tick(Math.min(MOCK_TICK_MS, ms - elapsed));
    await new Promise((resolve) => setImmediate(resolve));
  }
}

test("hung store call ends as StoreUnavailable after three timed attempts", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  class HungStore extends InMemoryStore {
    loadAttempts = 0;

    override load(): Promise<never> {
      this.loadAttempts += 1;
      return new Promise<never>(() => {});
    }
  }
  const store = new HungStore();
  const outcomes: unknown[] = [];
  new StoreCalls(store).load(DEFAULT_TENANT, "hung-run").then(
    (journal) => outcomes.push(journal),
    (error: unknown) => outcomes.push(error),
  );

  const settled = (): number => outcomes.length;

  await advance(t, STORE_UNAVAILABLE_BUDGET_MS - 1);
  assert.equal(settled(), 0);
  await advance(t, 1);

  assert.equal(settled(), 1);
  assert.ok(outcomes[0] instanceof StoreUnavailable, String(outcomes[0]));
  assert.equal(store.loadAttempts, STORE_CALL_ATTEMPTS);
});

test("append failure dispatches nothing", async (t) => {
  class AppendRefusedStore extends InMemoryStore {
    appendAttempts = 0;

    override async append(): Promise<void> {
      this.appendAttempts += 1;
      throw new StoreUnavailable("append refused");
    }
  }
  const store = new AppendRefusedStore();
  const { agent, executions, requests } = await recordingAgent(t, store);

  await assert.rejects(agent.run("record", { runId: "refused-run" }), StoreUnavailable);

  assert.equal(store.appendAttempts, STORE_CALL_ATTEMPTS);
  assert.deepEqual(executions, []);
  assert.equal(requests(), 1);
  assert.deepEqual(await entryTypes(store, "refused-run"), ["run_started", "model_called"]);
});

type KillPoint =
  | {
      readonly kind: "write";
      readonly action: number;
      readonly write: number;
      readonly when: "before" | "after";
      readonly committed: number;
    }
  | { readonly kind: "tool"; readonly action: number; readonly execution: number }
  | { readonly kind: "provider"; readonly request: number };

type Uninterrupted = { readonly entries: readonly string[]; readonly points: readonly KillPoint[] };

type CrashRun = {
  readonly durable: DurableStore;
  readonly scenario: ScenarioName;
  readonly runId: string;
  readonly provider: FakeProvider;
  readonly executionLog: string;
  readonly atMostOnce?: boolean;
};

const FLOWS: Readonly<Record<ScenarioName, readonly ChildAction[]>> = {
  two_tools: ["run"],
  parallel_tools: ["run"],
  approval: ["run", "approve"],
  two_tools_approval_rate_limited: ["run", "approve"],
};

class WriteCountingStore extends InMemoryStore {
  readonly lengthsAfterWrite: number[] = [];

  override async create(...args: Parameters<Store["create"]>): Promise<number> {
    const [, , entries] = args;
    const epoch = await super.create(...args);
    this.lengthsAfterWrite.push(entries.length);
    return epoch;
  }

  override async append(...args: Parameters<Store["append"]>): Promise<void> {
    const [, , , seq, entries] = args;
    await super.append(...args);
    this.lengthsAfterWrite.push(seq + entries.length);
  }
}

async function storedEntries(store: Store, runId: string): Promise<readonly string[]> {
  return (await store.load(DEFAULT_TENANT, runId))?.entries ?? [];
}

function returnedKeys(runId: string, entries: readonly string[]): string[] {
  return entries
    .map((entry) => JSON.parse(entry) as { readonly type: string; readonly effect?: number })
    .filter((entry) => entry.type === "tool_returned")
    .map((entry) => `${DEFAULT_TENANT}/${runId}/${entry.effect}`);
}

function firstPendingCallId(result: RunResult | undefined): string {
  const callId = result?.pendingApprovals.at(0)?.callId;
  assert.ok(callId !== undefined, "no approval is pending");
  return callId;
}

async function uninterrupted(t: TestContext, scenario: ScenarioName, runId: string): Promise<Uninterrupted> {
  const provider = await fake(t, SCENARIO_PROVIDERS[scenario]);
  const store = new WriteCountingStore();
  const executionLog = join(temporaryDirectory(t), "executions");
  const agent = scenarioAgent({ store, providerUrl: provider.url, executionLog });
  const points: KillPoint[] = [];
  let result: RunResult | undefined;
  for (const [action, kind] of FLOWS[scenario].entries()) {
    const writesBefore = store.lengthsAfterWrite.length;
    const executionsBefore = executions(executionLog).length;
    result =
      kind === "run"
        ? await agent.run(SCENARIO_INPUT, { runId })
        : await agent.approve(runId, firstPendingCallId(result));
    for (let write = writesBefore; write < store.lengthsAfterWrite.length; write += 1) {
      const position = { kind: "write", action, write: write - writesBefore } as const;
      points.push({ ...position, when: "before", committed: store.lengthsAfterWrite[write - 1] ?? 0 });
      points.push({ ...position, when: "after", committed: store.lengthsAfterWrite[write] });
    }
    for (let execution = 1; execution <= executions(executionLog).length - executionsBefore; execution += 1) {
      points.push({ kind: "tool", action, execution });
    }
  }
  for (let request = 1; request <= provider.requests.length; request += 1) {
    points.push({ kind: "provider", request });
  }
  assert.equal(result?.status, "completed");
  return { entries: await storedEntries(store, runId), points };
}

function slug(point: KillPoint): string {
  switch (point.kind) {
    case "write":
      return `action-${point.action}-write-${point.write}-${point.when}`;
    case "tool":
      return `action-${point.action}-tool-${point.execution}`;
    case "provider":
      return `provider-${point.request}`;
  }
}

async function crashRun(
  t: TestContext,
  durable: DurableStore,
  scenario: ScenarioName,
  runId: string,
  holdAt?: number,
): Promise<CrashRun> {
  const provider = await fake(t, { ...SCENARIO_PROVIDERS[scenario], holdAt });
  return { durable, scenario, runId, provider, executionLog: join(temporaryDirectory(t), "executions") };
}

function act(t: TestContext, run: CrashRun, action: ChildAction, flags: readonly string[] = []): Child {
  return new Child(t, CHILD_ENTRY, [
    "--action",
    action,
    "--store",
    run.durable.childSpec,
    "--run-id",
    run.runId,
    "--provider-url",
    run.provider.url,
    "--execution-log",
    run.executionLog,
    ...(run.atMostOnce === true ? ["--at-most-once"] : []),
    ...flags,
  ]);
}

function callIdFlags(action: ChildAction, previous: ChildOutcome | undefined): string[] {
  return action === "approve" || action === "deny" ? ["--call-id", firstPendingCallId(previous?.result)] : [];
}

async function crashAt(t: TestContext, run: CrashRun, point: KillPoint): Promise<void> {
  let previous: ChildOutcome | undefined;
  for (const [index, action] of FLOWS[run.scenario].entries()) {
    const parksHere = point.kind !== "provider" && point.action === index;
    const child = act(t, run, action, [...callIdFlags(action, previous), ...(parksHere ? parkFlags(point) : [])]);
    const reached =
      point.kind === "provider"
        ? await Promise.race([run.provider.held.then(() => true), child.closed.then(() => false)])
        : parksHere && (await child.signalled(PARKED_SIGNAL));
    if (reached) {
      await child.kill();
      return;
    }
    previous = await child.outcome();
  }
  assert.fail(`the flow ended without reaching ${slug(point)}`);
}

async function recover(t: TestContext, run: CrashRun): Promise<ChildOutcome> {
  let outcome = await act(t, run, "resume").outcome();
  if (outcome.error === "RunNotFound") {
    outcome = await act(t, run, "run").outcome();
  }
  while (outcome.result?.status === "suspended" && outcome.result.pendingApprovals.length > 0) {
    outcome = await act(t, run, "approve", callIdFlags("approve", outcome)).outcome();
  }
  return outcome;
}

async function killAndRecover(
  t: TestContext,
  durable: DurableStore,
  scenario: ScenarioName,
  point: KillPoint,
): Promise<void> {
  const heldRequest = point.kind === "provider" ? point.request : undefined;
  const run = await crashRun(t, durable, scenario, `${scenario}-${slug(point)}`, heldRequest);
  const expected = await uninterrupted(t, scenario, run.runId);

  await crashAt(t, run, point);

  const atKill = await storedEntries(durable.store, run.runId);
  const executedBeforeKill = executions(run.executionLog).length;
  assert.deepEqual(atKill, expected.entries.slice(0, atKill.length));
  if (point.kind === "write") {
    assert.equal(atKill.length, point.committed);
  }

  const recovered = await recover(t, run);

  assert.equal(recovered.result?.status, "completed", JSON.stringify(recovered));
  assert.deepEqual(await storedEntries(durable.store, run.runId), expected.entries);
  const rerun = executions(run.executionLog)
    .slice(executedBeforeKill)
    .map((execution) => execution.key);
  const journaledAtKill = returnedKeys(run.runId, atKill);
  assert.deepEqual(
    rerun.filter((key) => journaledAtKill.includes(key)),
    [],
  );
  assert.equal(new Set(rerun).size, rerun.length);
}

for (const fixture of DURABLE_STORES) {
  for (const scenario of ["two_tools", "parallel_tools", "approval"] as const) {
    test(`kill matrix resume equals uninterrupted (${fixture.name}, ${scenario})`, fixture.options, async (t) => {
      const durable = await fixture.open(t);
      const { points } = await uninterrupted(t, scenario, "enumerate-kill-points");

      for (const point of points) {
        await t.test(slug(point), (caseContext) => killAndRecover(caseContext, durable, scenario, point));
      }
    });
  }
}

const DURING_FIRST_TOOL: KillPoint = { kind: "tool", action: 0, execution: 1 };

test("idempotency key stable across resume", async (t) => {
  const durable = await openSqlite(t);
  const run = await crashRun(t, durable, "two_tools", "stable-key-run");
  await crashAt(t, run, DURING_FIRST_TOOL);

  const recovered = await recover(t, run);

  assert.equal(recovered.result?.status, "completed");
  const [killed, resumed] = executions(run.executionLog);
  const firstToolCalled = (await journal(durable.store, run.runId)).find((entry) => entry.type === "tool_called");
  assert.equal(killed.key, `${DEFAULT_TENANT}/${run.runId}/${firstToolCalled?.seq}`);
  assert.equal(resumed.key, killed.key);
  assert.notEqual(resumed.pid, killed.pid);
});

for (const fixture of DURABLE_STORES) {
  test(`two workers one winner (${fixture.name})`, fixture.options, async (t) => {
    const durable = await fixture.open(t);
    const run = await crashRun(t, durable, "two_tools", "contended-run");
    const expected = await uninterrupted(t, "two_tools", run.runId);
    await crashAt(t, run, DURING_FIRST_TOOL);
    const executedBeforeKill = executions(run.executionLog).length;
    const workers = [act(t, run, "resume", ["--gate-claim"]), act(t, run, "resume", ["--gate-claim"])];
    assert.deepEqual(await Promise.all(workers.map((worker) => worker.signalled(CLAIM_READY_SIGNAL))), [true, true]);

    for (const worker of workers) {
      worker.release();
    }
    const outcomes = await Promise.all(workers.map((worker) => worker.outcome()));

    const winners = outcomes.filter((outcome) => outcome.result?.status === "completed");
    const losers = outcomes.filter((outcome) => outcome.error === "RunConflict");
    assert.deepEqual([winners.length, losers.length], [1, 1], JSON.stringify(outcomes));
    const byWorkers = executions(run.executionLog).slice(executedBeforeKill);
    assert.deepEqual(
      byWorkers.filter((execution) => execution.pid === losers[0].pid),
      [],
    );
    const keys = byWorkers.map((execution) => execution.key);
    assert.equal(new Set(keys).size, keys.length);
    assert.deepEqual(await storedEntries(durable.store, run.runId), expected.entries);
  });
}

async function killedInAtMostOnceTool(
  t: TestContext,
  durable: DurableStore,
  scenario: ScenarioName,
  point: KillPoint,
): Promise<{ readonly run: CrashRun; readonly killedKey: string }> {
  const run = { ...(await crashRun(t, durable, scenario, "at-most-once-run")), atMostOnce: true };
  await crashAt(t, run, point);
  const [killed, ...others] = executions(run.executionLog);
  assert.deepEqual(others, []);
  return { run, killedKey: killed.key };
}

function executedKeys(run: CrashRun): string[] {
  return executions(run.executionLog).map((execution) => execution.key);
}

for (const fixture of DURABLE_STORES) {
  test(`at-most-once tool killed while running is never run again (${fixture.name})`, fixture.options, async (t) => {
    const durable = await fixture.open(t);
    const { run, killedKey } = await killedInAtMostOnceTool(t, durable, "two_tools", DURING_FIRST_TOOL);

    const recovered = await recover(t, run);

    assert.equal(recovered.result?.status, "completed", JSON.stringify(recovered));
    const [firstKey, secondKey] = returnedKeys(run.runId, await storedEntries(durable.store, run.runId));
    assert.equal(firstKey, killedKey);
    assert.deepEqual(executedKeys(run), [killedKey, secondKey]);
  });

  test(`two workers resuming an interrupted call run it zero times (${fixture.name})`, fixture.options, async (t) => {
    const durable = await fixture.open(t);
    const { run, killedKey } = await killedInAtMostOnceTool(t, durable, "two_tools", DURING_FIRST_TOOL);
    const workers = [act(t, run, "resume", ["--gate-claim"]), act(t, run, "resume", ["--gate-claim"])];
    assert.deepEqual(await Promise.all(workers.map((worker) => worker.signalled(CLAIM_READY_SIGNAL))), [true, true]);

    for (const worker of workers) {
      worker.release();
    }
    const outcomes = await Promise.all(workers.map((worker) => worker.outcome()));

    const endings = outcomes.map((outcome) => outcome.error ?? outcome.result?.status);
    assert.deepEqual(endings.sort(), ["RunConflict", "completed"], JSON.stringify(outcomes));
    const isKilledCall = (key: string): boolean => key === killedKey;
    assert.equal(executedKeys(run).filter(isKilledCall).length, 1);
    const returned = returnedKeys(run.runId, await storedEntries(durable.store, run.runId));
    assert.equal(returned.filter(isKilledCall).length, 1);
  });
}

test("approved at-most-once tool killed while running is never run again", async (t) => {
  const durable = await openSqlite(t);
  const duringApprovedTool: KillPoint = { kind: "tool", action: 1, execution: 1 };
  const { run, killedKey } = await killedInAtMostOnceTool(t, durable, "approval", duringApprovedTool);

  const recovered = await recover(t, run);

  assert.equal(recovered.result?.status, "completed", JSON.stringify(recovered));
  assert.deepEqual(executedKeys(run), [killedKey]);
});

test("approve and deny from other process", async (t) => {
  const durable = await openSqlite(t);
  const approved = await crashRun(t, durable, "approval", "approved-run");
  const denied = await crashRun(t, durable, "approval", "denied-run");
  const suspendedForApproval = await act(t, approved, "run").outcome();
  const suspendedForDenial = await act(t, denied, "run").outcome();
  assert.deepEqual(
    [suspendedForApproval.result?.status, suspendedForDenial.result?.status],
    ["suspended", "suspended"],
  );

  const approval = await act(t, approved, "approve", callIdFlags("approve", suspendedForApproval)).outcome();
  const denial = await act(t, denied, "deny", [
    ...callIdFlags("deny", suspendedForDenial),
    "--reason",
    "too risky",
  ]).outcome();

  assert.deepEqual([approval.result?.status, denial.result?.status], ["completed", "completed"]);
  assert.notEqual(approval.pid, suspendedForApproval.pid);
  assert.deepEqual(
    executions(approved.executionLog).map((execution) => execution.pid),
    [approval.pid],
  );
  assert.deepEqual(executions(denied.executionLog), []);
  const decisions = await Promise.all(
    [approved, denied].map(async (run) => {
      const decided = (await journal(durable.store, run.runId)).find((entry) => entry.type === "approval_decided");
      return [decided?.approved, decided?.reason];
    }),
  );
  assert.deepEqual(decisions, [
    [true, undefined],
    [false, "too risky"],
  ]);
  assert.deepEqual(openaiToolContents(denied.provider.requests[1]), [
    JSON.stringify({ error: "Tool call denied: too risky" }),
  ]);
});

test("e2e approval kill 429 postgres", needsPostgres, async (t) => {
  const scenario = "two_tools_approval_rate_limited";
  const durable = await openPostgres(t);
  const run = await crashRun(t, durable, scenario, "e2e-run");
  const expected = await uninterrupted(t, scenario, run.runId);
  const afterApprovalAppend = expected.points.find(
    (point) => point.kind === "write" && point.action === 1 && point.write === 0 && point.when === "after",
  );
  assert.ok(afterApprovalAppend !== undefined);
  assert.ok(expected.entries.some((entry) => (JSON.parse(entry) as { type: string }).type === "model_failed"));

  await crashAt(t, run, afterApprovalAppend);
  const atKill = await journal(durable.store, run.runId);
  assert.equal(atKill.at(-2)?.type, "approval_decided");

  const recovered = await recover(t, run);

  assert.equal(recovered.result?.status, "completed");
  assert.deepEqual(await storedEntries(durable.store, run.runId), expected.entries);
  const keys = executions(run.executionLog).map((execution) => execution.key);
  assert.equal(keys.length, 2);
  assert.equal(new Set(keys).size, 2);
});

async function bounded(command: string, args: readonly string[]): Promise<string> {
  const { stdout } = await execFileBounded(command, [...args], {
    timeout: EXTERNAL_COMMAND_BUDGET_MS,
    killSignal: "SIGKILL",
  });
  return stdout.trim();
}

function oneToolAgent(store: Store, providerUrl: string, beforeFirstReturn: () => Promise<void>): Agent {
  let executions = 0;
  const record = tool({
    name: "record",
    description: "Record",
    execute: async () => {
      executions += 1;
      if (executions === 1) {
        await beforeFirstReturn();
      }
      return "ok";
    },
  });
  return new Agent({ name: "assistant", model: "gpt-5.5", tools: [record], store, providers: openaiAt(providerUrl) });
}

function assertWithinOutageBudget(t: TestContext, outage: string, unavailableAfterMs: number): void {
  t.diagnostic(`${outage}: StoreUnavailable after ${Math.round(unavailableAfterMs)} ms`);
  assert.ok(unavailableAfterMs <= OUTAGE_UNAVAILABLE_BUDGET_MS, `${unavailableAfterMs} ms`);
}

test("postgres outage then resume", needsPostgres, async (t) => {
  const dsn = await bounded(PG_TEST_SCRIPT, ["up", OUTAGE_CONTAINER, OUTAGE_PORT]);
  const pool = new pg.Pool({ connectionString: dsn });
  const lostIdleConnections: Error[] = [];
  pool.on("error", (error) => lostIdleConnections.push(error));
  t.after(async () => {
    await pool.end();
    await bounded(PG_TEST_SCRIPT, ["down", OUTAGE_CONTAINER]);
  });
  const store = new PostgresStore(pool);
  await store.createSchema();
  const server = await fake(t, { script: ONE_TOOL });
  let stoppedAt = Number.NaN;
  const agent = oneToolAgent(store, server.url, async () => {
    await bounded("docker", ["stop", OUTAGE_CONTAINER]);
    stoppedAt = performance.now();
  });

  await assert.rejects(agent.run("record", { runId: "outage-run" }), StoreUnavailable);
  assertWithinOutageBudget(t, "postgres outage", performance.now() - stoppedAt);

  await bounded(PG_TEST_SCRIPT, ["up", OUTAGE_CONTAINER, OUTAGE_PORT]);
  const resumed = await agent.resume("outage-run");

  assert.equal(resumed.status, "completed");
  assert.equal((await entryTypes(store, "outage-run")).at(-1), "run_completed");
});

test("sqlite locked then resume", async (t) => {
  const durable = await openSqlite(t);
  const server = await fake(t, { script: ONE_TOOL });
  const holder: Child[] = [];
  let lockedAt = Number.NaN;
  const agent = oneToolAgent(durable.store, server.url, async () => {
    const child = new Child(t, CHILD_ENTRY, ["--action", "hold-lock", "--lock-path", durable.path]);
    holder.push(child);
    await child.signalled(LOCKED_SIGNAL);
    lockedAt = performance.now();
  });

  await assert.rejects(agent.run("record", { runId: "locked-run" }), StoreUnavailable);
  assertWithinOutageBudget(t, "sqlite lock", performance.now() - lockedAt);

  holder[0].release();
  await holder[0].outcome();
  const resumed = await agent.resume("locked-run");

  assert.equal(resumed.status, "completed");
  assert.equal((await entryTypes(durable.store, "locked-run")).at(-1), "run_completed");
});
