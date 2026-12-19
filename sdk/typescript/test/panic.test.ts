import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

import { COMPLETED, CoreError, Run, goldenPath, loadScenario, parseOutput, type NativeRun } from "../conformance/driver.ts";

type NativeModule = { Run: new () => NativeRun };

const PANIC_PROBE_INPUT = "__panic__";
const PANIC_PROBE_MESSAGE = "panic probe input received";
const ANSWER_START_ENTRY_COUNT = 2;

const ProbeRun = (createRequire(import.meta.url)("../native-probe/hawser_agents_native.node") as NativeModule).Run;

const answerStart = JSON.stringify(loadScenario("answer").start);
const answerStartEntries = readFileSync(goldenPath("answer"), "utf8").split("\n").slice(0, ANSWER_START_ENTRY_COUNT);

function assertAnswerStarts(run: NativeRun): void {
  const { entries, output } = parseOutput(run.handle(answerStart));
  assert.deepEqual(entries, answerStartEntries);
  assert.notEqual(output.status, COMPLETED);
  assert.equal(output.effects.length, 1);
}

test("probe panic surfaces as a catchable JS error", () => {
  assert.throws(() => new ProbeRun().handle(PANIC_PROBE_INPUT), {
    name: "Error",
    message: PANIC_PROBE_MESSAGE,
  });
});

test("other runs continue after a panic", () => {
  const preExisting = new ProbeRun();

  assert.throws(() => new ProbeRun().handle(PANIC_PROBE_INPUT), { message: PANIC_PROBE_MESSAGE });

  assertAnswerStarts(new ProbeRun());
  assertAnswerStarts(preExisting);
});

test("release binary has no panic probe", () => {
  assert.throws(
    () => parseOutput(new Run().handle(PANIC_PROBE_INPUT)),
    (error: unknown) => error instanceof CoreError && error.kind === "invalid_json",
  );
});
