import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import {
  CONFORMANCE_DIR,
  CoreError,
  asArray,
  asObject,
  asString,
  driftGoldenPath,
  driveResumed,
  driveTree,
  driveTreeFrom,
  goldenPath,
  governanceGoldenPath,
  loadCompositionScenario,
  loadDriftScenario,
  loadGovernanceScenario,
  loadProvidersScenario,
  loadScenario,
  parseObject,
  providersGoldenPath,
  type Scenario,
} from "../conformance/driver.ts";
import { Agent } from "../src/agent.ts";
import { CoreRejected } from "../src/core.ts";
import { JournalError } from "../src/errors.ts";
import type { Providers } from "../src/providers.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import type { Journal } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { anthropicAt, fake } from "./agent-helpers.ts";
import { SCRIPT_USAGE } from "./fake-provider.ts";

const TAMPER_TABLE = "drift/tamper.json";
const DRIFT_SUITE = "drift";
const COMPOSITION_SUITE = "composition";
const JOURNAL_VERSION_1 = 1;
const FIRST_EPOCH = 1;
const TRIM_SCENARIO = "trim";
const TRIM_OUTPUT = "Done.";
const TRIM_DECISION_SEQ = 9;
const APPROVAL_SCENARIO = "approval";
const APPROVAL_CALL_ID = "call_add";
const APPROVAL_ACTOR = "ops-12";
const APPROVAL_REQUESTED = "approval_requested";
const APPROVAL_OUTPUT = "Both sections echoed. The sum is 5.";

type GoldenSuite = { readonly load: (name: string) => Scenario; readonly golden: (name: string) => URL };

const GOLDEN_SUITES: Readonly<Record<string, GoldenSuite>> = {
  core: { load: loadScenario, golden: goldenPath },
  providers: { load: loadProvidersScenario, golden: providersGoldenPath },
  governance: { load: loadGovernanceScenario, golden: governanceGoldenPath },
  [DRIFT_SUITE]: { load: loadDriftScenario, golden: driftGoldenPath },
};

type TamperRow = {
  readonly golden: string;
  readonly replace: ReadonlyMap<number, string>;
  readonly error: readonly [kind: string, seq: number];
};

type StoredRun = { readonly store: InMemoryStore; readonly stored: Journal };

type DriftRun = { readonly runId: string; readonly tenant: string; readonly golden: readonly string[] };

function goldenLines(golden: URL): string[] {
  return readFileSync(golden, "utf8").split("\n").slice(0, -1);
}

function asTamperRow(value: unknown, at: string): TamperRow {
  const fields = asObject(value, at);
  const replace = Object.entries(asObject(fields.replace, `${at}.replace`)).map(
    ([seq, entry]) => [Number(seq), asString(entry, `${at}.replace.${seq}`)] as const,
  );
  const [kind, seq] = asArray(fields.error, `${at}.error`);
  if (typeof seq !== "number") {
    throw new TypeError(`${at}.error[1] must be a seq`);
  }
  return {
    golden: asString(fields.golden, `${at}.golden`),
    replace: new Map(replace),
    error: [asString(kind, `${at}.error[0]`), seq],
  };
}

function tamperRows(): readonly TamperRow[] {
  const text = readFileSync(new URL(TAMPER_TABLE, CONFORMANCE_DIR), "utf8");
  return asArray(JSON.parse(text), TAMPER_TABLE).map((row, index) => asTamperRow(row, `${TAMPER_TABLE}[${index}]`));
}

const TAMPER_ROWS = tamperRows();

function tampered(journal: readonly string[], row: TamperRow): string[] {
  for (const seq of row.replace.keys()) {
    assert.ok(seq < journal.length, `${row.golden} has no entry at seq ${seq}`);
  }
  return journal.map((entry, seq) => row.replace.get(seq) ?? entry);
}

function goldenParts(row: TamperRow): readonly [suite: string, scenario: string, run: string | undefined] {
  const [suite = "", scenario = "", run] = row.golden.split("/");
  return [suite, scenario, run];
}

async function resumeTampered(row: TamperRow): Promise<unknown> {
  const [suite, name, run] = goldenParts(row);
  if (suite === COMPOSITION_SUITE) {
    assert.ok(run !== undefined, `${row.golden}: a composition row names a run`);
    const scenario = loadCompositionScenario(name);
    const recorded = await driveTree(scenario);
    const journal = recorded.runs.get(run);
    assert.ok(journal !== undefined, `${row.golden}: the recorded tree has no run ${run}`);
    const runs = new Map(recorded.runs).set(run, tampered(journal, row));
    return driveTreeFrom(scenario, { ...recorded, runs }, recorded.appended.length);
  }
  const owner = GOLDEN_SUITES[suite];
  assert.ok(owner !== undefined, `${row.golden}: unknown suite ${suite}`);
  return driveResumed(owner.load(name), tampered(goldenLines(owner.golden(name)), row));
}

function driftRun(name: string): DriftRun {
  const { start } = loadDriftScenario(name);
  return {
    runId: asString(start.run_id, `${name}.start.run_id`),
    tenant: asString(start.tenant, `${name}.start.tenant`),
    golden: goldenLines(driftGoldenPath(name)),
  };
}

async function storeHolding(run: DriftRun, entries: readonly string[], closed: boolean): Promise<StoredRun> {
  const store = new InMemoryStore();
  await store.create(run.tenant, run.runId, entries, JOURNAL_VERSION_1, closed, undefined);
  return {
    store,
    stored: { entries, epoch: FIRST_EPOCH, journalVersion: JOURNAL_VERSION_1, closed, parent: undefined },
  };
}

function driftAgent(store: InMemoryStore, providers?: Providers): Agent {
  return new Agent({
    name: "assistant",
    model: "claude-haiku-4-5",
    instructions: "Answer briefly.",
    tools: [
      tool({ name: "echo", description: "Return the text unchanged", execute: async (args) => args }),
      tool({
        name: "add",
        description: "Add two integers",
        requiresApproval: true,
        execute: async (args) => Number(args.a) + Number(args.b),
      }),
    ],
    store,
    providers,
  });
}

async function answeringAgent(t: TestContext, store: InMemoryStore, final: string): Promise<Agent> {
  const server = await fake(t, { script: { steps: [], final, usage: SCRIPT_USAGE } });
  return driftAgent(store, anthropicAt(server.url));
}

async function storedEntries(store: InMemoryStore, run: DriftRun): Promise<readonly string[]> {
  const journal = await store.load(run.tenant, run.runId);
  assert.ok(journal !== undefined, `run ${run.runId} has no journal`);
  return journal.entries;
}

test("finished drift run reads like its scenario", async () => {
  const run = driftRun(TRIM_SCENARIO);
  const { store, stored } = await storeHolding(run, run.golden, true);
  const agent = driftAgent(store);

  const result = await agent.get(run.runId, { tenant: run.tenant });
  const tree = await agent.treeRunIds(run.runId, { tenant: run.tenant });

  assert.deepEqual([result.status, result.output], ["completed", TRIM_OUTPUT]);
  assert.deepEqual(tree, [run.runId]);
  assert.deepEqual(await store.load(run.tenant, run.runId), stored);
});

test("unfinished drift run resumes from the recorded trim", async (t) => {
  const run = driftRun(TRIM_SCENARIO);
  const prefix = run.golden.slice(0, TRIM_DECISION_SEQ + 1);
  const { store } = await storeHolding(run, prefix, false);
  const agent = await answeringAgent(t, store, TRIM_OUTPUT);

  const resumed = await agent.resume(run.runId, { tenant: run.tenant });
  const read = await agent.get(run.runId, { tenant: run.tenant });

  assert.deepEqual([resumed.status, resumed.output], ["completed", TRIM_OUTPUT]);
  assert.deepEqual((await storedEntries(store, run)).slice(0, prefix.length), prefix);
  assert.deepEqual([read.status, read.output], ["completed", TRIM_OUTPUT]);
});

type SuspendedOperation = {
  readonly operate: (agent: Agent, run: DriftRun) => Promise<readonly unknown[]>;
  readonly expected: (run: DriftRun) => readonly unknown[];
};

const SUSPENDED = (): readonly unknown[] => ["suspended"];
const COMPLETED = (): readonly unknown[] => ["completed"];

const SUSPENDED_OPERATIONS: Readonly<Record<string, SuspendedOperation>> = {
  resume: {
    operate: async (agent, { runId, tenant }) => [(await agent.resume(runId, { tenant })).status],
    expected: SUSPENDED,
  },
  get: {
    operate: async (agent, { runId, tenant }) => [(await agent.get(runId, { tenant })).status],
    expected: SUSPENDED,
  },
  approve: {
    operate: async (agent, { runId, tenant }) => [
      (await agent.approve(runId, APPROVAL_CALL_ID, { tenant, actor: APPROVAL_ACTOR })).status,
    ],
    expected: COMPLETED,
  },
  deny: {
    operate: async (agent, { runId, tenant }) => [
      (await agent.deny(runId, APPROVAL_CALL_ID, { tenant, actor: APPROVAL_ACTOR })).status,
    ],
    expected: COMPLETED,
  },
  closeRun: {
    operate: async (agent, { runId, tenant }) => {
      const closed = await agent.closeRun(runId, { tenant, actor: APPROVAL_ACTOR });
      return [closed.status, closed.reason];
    },
    expected: () => ["stopped", "closed"],
  },
  treeRunIds: {
    operate: async (agent, { runId, tenant }) => agent.treeRunIds(runId, { tenant }),
    expected: ({ runId }) => [runId],
  },
};

for (const [name, { operate, expected }] of Object.entries(SUSPENDED_OPERATIONS)) {
  test(`${name} on a drifted suspended run`, async (t) => {
    const run = driftRun(APPROVAL_SCENARIO);
    const requested = run.golden.findIndex((entry) => parseObject(entry, "golden entry").type === APPROVAL_REQUESTED);
    assert.ok(requested > 0, `${APPROVAL_SCENARIO} golden requests no approval`);
    const prefix = run.golden.slice(0, requested + 1);
    const { store } = await storeHolding(run, prefix, false);
    const agent = await answeringAgent(t, store, APPROVAL_OUTPUT);

    const observed = await operate(agent, run);

    assert.deepEqual(observed, expected(run));
    assert.deepEqual((await storedEntries(store, run)).slice(0, prefix.length), prefix);
  });
}

for (const [index, row] of TAMPER_ROWS.entries()) {
  test(`tamper row ${index} fails with its kind and seq`, async () => {
    const at = `row ${index} ${row.golden}`;

    await assert.rejects(resumeTampered(row), (error: unknown) => {
      assert.ok(error instanceof CoreError, `${at}: ${String(error)}`);
      assert.deepEqual([error.kind, error.seq], row.error, at);
      return true;
    });
  });
}

for (const [index, row] of TAMPER_ROWS.entries()) {
  const [suite, name] = goldenParts(row);
  if (suite !== DRIFT_SUITE) {
    continue;
  }
  test(`drift tamper row ${index} leaves the store unchanged`, async () => {
    const at = `row ${index} ${row.golden}`;
    const run = driftRun(name);
    const { store, stored } = await storeHolding(run, tampered(run.golden, row), false);
    const [kind, seq] = row.error;

    await assert.rejects(driftAgent(store).resume(run.runId, { tenant: run.tenant }), (error: unknown) => {
      assert.ok(error instanceof JournalError, `${at}: ${String(error)}`);
      assert.ok(error.cause instanceof CoreRejected, `${at}: ${String(error.cause)}`);
      assert.equal(error.cause.kind, kind, at);
      assert.ok(error.message.includes(`journal[${seq}]`), `${at}: ${error.message}`);
      return true;
    });

    assert.deepEqual(await store.load(run.tenant, run.runId), stored, at);
  });
}
