import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";

import {
  COMPOSITION_SCENARIO_NAMES,
  CONFORMANCE_DIR,
  DRIFT_SCENARIO_NAMES,
  GOVERNANCE_SCENARIO_NAMES,
  PROVIDER_SCENARIO_NAMES,
  Run,
  SCENARIO_NAMES,
  asObject,
  completedOutput,
  compositionGoldens,
  driveResumed,
  driveScenario,
  driveTree,
  driveTreeFrom,
  driftGoldenPath,
  endReason,
  fixtureTool,
  goldenPath,
  governanceGoldenPath,
  journalText,
  loadCompositionScenario,
  loadDriftScenario,
  loadGovernanceScenario,
  loadProvidersScenario,
  loadScenario,
  parseDriftScenario,
  parseObject,
  parseOutput,
  providersGoldenPath,
  scenarioNames,
  treeGoldens,
  type Drive,
  type Scenario,
  type Tool,
} from "../conformance/driver.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const NON_ASCII_INPUT = "café ✓ 😀";
const CONCURRENT_TOOLS = 3;
const RENDEZVOUS_TIMEOUT_MS = 5_000;
const NO_DIFFERENCE = -1;

function invocationCounts(drive: Drive): Map<string, number> {
  return new Map([...drive.invocations].map(([callId, keys]) => [callId, keys.length]));
}

function firstDifferingLine(actual: readonly string[], expected: readonly string[]): number {
  const differing = actual.findIndex((line, index) => line !== expected[index]);
  if (differing === NO_DIFFERENCE && actual.length !== expected.length) {
    return actual.length;
  }
  return differing;
}

async function assertDrivesToGolden(scenario: Scenario, golden: URL): Promise<void> {
  const expected = readFileSync(golden, "utf8").split("\n");

  const drive = await driveScenario(scenario);

  const actual = journalText(drive).split("\n");
  const line = firstDifferingLine(actual, expected);
  assert.equal(line, NO_DIFFERENCE, `journal differs at line ${line}: ${actual[line]} != ${expected[line]}`);
  assertMeetsExpectation(scenario, drive);
}

function assertMeetsExpectation(scenario: Scenario, drive: Drive): void {
  assert.equal(drive.status, scenario.expect.status);
  assert.equal(endReason(drive), scenario.expect.reason);
  assert.equal(completedOutput(drive), scenario.expect.output);
  assert.deepEqual(invocationCounts(drive), scenario.expect.toolInvocations);
  for (const [callId, keys] of drive.invocations) {
    assert.equal(new Set(keys).size, 1, `${callId} saw more than one key`);
  }
}

function goldenLines(golden: URL): string[] {
  return readFileSync(golden, "utf8").split("\n").slice(0, -1);
}

async function assertEveryPrefixResumesToGolden(scenario: Scenario, golden: URL): Promise<void> {
  const expected = goldenLines(golden);

  for (let prefixLength = 1; prefixLength <= expected.length; prefixLength += 1) {
    const drive = await driveResumed(scenario, expected.slice(0, prefixLength));

    assert.deepEqual(drive.journal, expected, `prefix of ${prefixLength} entries`);
  }
}

test("scenario names refuse a suite without scenarios", (t) => {
  const suiteDir = temporaryDirectory(t);
  mkdirSync(join(suiteDir, "scenarios"));
  writeFileSync(join(suiteDir, "scenarios", "notes.txt"), "not a scenario");

  assert.throws(() => scenarioNames(pathToFileURL(`${suiteDir}/`)), /no scenarios in/);
});

for (const name of SCENARIO_NAMES) {
  test(`scenario ${name} matches golden`, async () => {
    await assertDrivesToGolden(loadScenario(name), goldenPath(name));
  });

  test(`scenario ${name} replays every prefix`, async () => {
    await assertEveryPrefixResumesToGolden(loadScenario(name), goldenPath(name));
  });
}

for (const name of PROVIDER_SCENARIO_NAMES) {
  test(`providers scenario ${name} matches golden`, async () => {
    await assertDrivesToGolden(loadProvidersScenario(name), providersGoldenPath(name));
  });
}

for (const name of GOVERNANCE_SCENARIO_NAMES) {
  test(`governance scenario ${name} matches golden`, async () => {
    await assertDrivesToGolden(loadGovernanceScenario(name), governanceGoldenPath(name));
  });

  test(`governance scenario ${name} replays every prefix`, async () => {
    await assertEveryPrefixResumesToGolden(loadGovernanceScenario(name), governanceGoldenPath(name));
  });
}

for (const name of DRIFT_SCENARIO_NAMES) {
  test(`drift scenario ${name} replays every prefix`, async () => {
    const scenario = loadDriftScenario(name);
    const golden = goldenLines(driftGoldenPath(name));

    for (let prefixLength = 1; prefixLength <= golden.length; prefixLength += 1) {
      const at = `drift/${name}[:${prefixLength}]`;

      const drive = await driveResumed(scenario, golden.slice(0, prefixLength));

      assert.deepEqual(drive.journal.slice(0, prefixLength), golden.slice(0, prefixLength), at);
      assert.equal(drive.status, scenario.expect.status, `${at} status`);
      assert.equal(completedOutput(drive), scenario.expect.output, `${at} output`);
      assert.equal(endReason(drive), scenario.expect.reason, `${at} reason`);
      if (prefixLength === golden.length) {
        assert.deepEqual(drive.journal, golden, at);
      }
    }
  });
}

test("drift scenario refuses a missing or malformed recorded runtime", () => {
  const scenario = parseObject(readFileSync(new URL("drift/scenarios/retry.json", CONFORMANCE_DIR), "utf8"), "retry");
  const withoutRecordedRuntime = { ...scenario };
  delete withoutRecordedRuntime.recorded_runtime;
  const rows = [
    [withoutRecordedRuntime, /retry\.recorded_runtime is required/],
    [{ ...scenario, recorded_runtime: [] }, /retry\.recorded_runtime must be an object/],
  ] as const;

  for (const [root, problem] of rows) {
    assert.throws(() => parseDriftScenario("retry", JSON.stringify(root)), problem);
  }
});

for (const name of COMPOSITION_SCENARIO_NAMES) {
  test(`composition scenario ${name} matches goldens`, async () => {
    const scenario = loadCompositionScenario(name);

    const tree = await driveTree(scenario);

    assert.deepEqual(treeGoldens(tree), compositionGoldens(name));
    assertMeetsExpectation(scenario, tree.outcome);
  });

  test(`composition scenario ${name} replays every prefix`, async () => {
    const scenario = loadCompositionScenario(name);
    const goldens = compositionGoldens(name);
    const recorded = await driveTree(scenario);

    for (let entries = 1; entries <= recorded.appended.length; entries += 1) {
      const resumed = await driveTreeFrom(scenario, recorded, entries);

      assert.deepEqual(treeGoldens(resumed), goldens, `${name}[:${entries}]`);
    }
  });
}

type TextPart = { readonly type: string; readonly text?: string };

function journaledResponseText(journal: readonly string[]): string {
  return journal
    .map((entry) => JSON.parse(entry) as { type: string; response?: { content: TextPart[] } })
    .filter((entry) => entry.type === "model_responded")
    .flatMap((entry) => entry.response?.content ?? [])
    .map((part) => (part.type === "text" ? (part.text ?? "") : ""))
    .join("");
}

function sessionSecrets(scenario: Scenario): string[] {
  const session = JSON.parse(JSON.stringify(scenario.session)) as {
    secrets: Record<string, Record<string, string>>;
  };
  return Object.values(session.secrets).flatMap((group) => Object.values(group));
}

for (const name of GOVERNANCE_SCENARIO_NAMES.filter((scenarioName) => scenarioName.startsWith("stream_"))) {
  test(`stream ${name} deltas join to the journaled output`, async () => {
    const scenario = loadGovernanceScenario(name);
    const [canary] = sessionSecrets(scenario);

    const drive = await driveScenario(scenario);
    const streamed = drive.deltas.join("");

    assert.equal(streamed, journaledResponseText(goldenLines(governanceGoldenPath(name))));
    assert.ok(canary !== undefined && !streamed.includes(canary), `${name} leaks its session secret`);
  });
}

function startInput(runId: string, userInput: string): string {
  return JSON.stringify({
    type: "start",
    run_id: runId,
    agent: {
      name: "assistant",
      model: "test-model",
      instructions: "Answer briefly.",
      tools: [],
    },
    input: userInput,
  });
}

test("parallel tools run concurrently", async () => {
  const everyone = Promise.withResolvers<void>();
  const giveUp = new AbortController();
  let arrived = 0;
  const meetingTool: Tool = async (call) => {
    arrived += 1;
    if (arrived === CONCURRENT_TOOLS) {
      everyone.resolve();
    }
    const timedOut = sleep(RENDEZVOUS_TIMEOUT_MS, undefined, { signal: giveUp.signal }).then(() => {
      throw new Error(`only ${arrived} of ${CONCURRENT_TOOLS} tools were running at once`);
    });
    await Promise.race([everyone.promise, timedOut]);
    return fixtureTool(call);
  };

  let drive: Drive;
  try {
    drive = await driveScenario(loadScenario("parallel_tools"), { tool: meetingTool });
  } finally {
    giveUp.abort();
  }

  assert.equal(arrived, CONCURRENT_TOOLS);
  assert.equal(journalText(drive), readFileSync(goldenPath("parallel_tools"), "utf8"));
});

test("error doc passes through and run stays usable", () => {
  const run = new Run();

  const error = parseObject(run.handle("{"), "error doc");
  const started = parseObject(run.handle(startInput("usable", "hi")), "start doc");

  assert.equal(asObject(error.error, "error").kind, "invalid_json");
  assert.deepEqual(Object.keys(started), ["ok"]);
});

test("non-ASCII round-trips exactly", () => {
  const run = new Run();

  const { entries } = parseOutput(run.handle(startInput("non_ascii", NON_ASCII_INPUT)));
  const runStarted = parseObject(entries[0] ?? "", "run_started");

  assert.equal(runStarted.input, NON_ASCII_INPUT);
});
