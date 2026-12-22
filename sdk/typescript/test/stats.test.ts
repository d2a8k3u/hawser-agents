import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import {
  BUDGET_SCALE_VAR,
  CALL_BUDGET_US,
  CHILD_START_BUDGET_US,
  GOVERNED_START_BUDGET_US,
  HISTORY_REQUEST_BUDGET_MS,
  INVALID_CONFIGURATION,
  STEP_BUDGET_US,
  budgetScale,
  overBudget,
  p99,
  type Metrics,
} from "../stats.ts";

const DEFAULT_SCALE = 1;
const JUST_OVER_MARGIN = 0.001;
const BENCH_SCRIPT = fileURLToPath(new URL("../bench.ts", import.meta.url));
const BENCH_TIMEOUT_MS = 30_000;
const GATED_METRICS = [
  "start_p99_us",
  "history_request_p99_ms",
  "step_p99_us",
  "openai_history_request_p99_ms",
  "anthropic_history_request_p99_ms",
  "governed_start_p99_us",
  "governed_tool_result_p99_us",
  "tree_tool_result_p99_us",
  "child_start_p99_us",
];

function descending(sampleCount: number): bigint[] {
  return Array.from({ length: sampleCount }, (_, index) => BigInt(sampleCount - 1 - index));
}

test("p99 uses ceil index", () => {
  const cases: ReadonlyArray<readonly [number, bigint]> = [
    [100, 98n],
    [150, 148n],
    [1_000, 989n],
    [10_000, 9_899n],
  ];

  for (const [sampleCount, expected] of cases) {
    assert.equal(p99(descending(sampleCount)), expected, `n = ${sampleCount}`);
  }
});

const AT_BUDGET: Metrics = {
  start_p99_us: CALL_BUDGET_US,
  history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS,
  history_request_decode_p99_ms: 1_000,
  step_p99_us: STEP_BUDGET_US,
  openai_history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS,
  anthropic_history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS,
  governed_start_p99_us: GOVERNED_START_BUDGET_US,
  governed_tool_result_p99_us: CALL_BUDGET_US,
  tree_tool_result_p99_us: CALL_BUDGET_US,
  child_start_p99_us: CHILD_START_BUDGET_US,
};

const TWICE_THE_BUDGET: Metrics = {
  start_p99_us: 2 * CALL_BUDGET_US,
  history_request_p99_ms: 2 * HISTORY_REQUEST_BUDGET_MS,
  history_request_decode_p99_ms: 0,
  step_p99_us: 2 * STEP_BUDGET_US,
  openai_history_request_p99_ms: 2 * HISTORY_REQUEST_BUDGET_MS,
  anthropic_history_request_p99_ms: 2 * HISTORY_REQUEST_BUDGET_MS,
  governed_start_p99_us: 2 * GOVERNED_START_BUDGET_US,
  governed_tool_result_p99_us: 2 * CALL_BUDGET_US,
  tree_tool_result_p99_us: 2 * CALL_BUDGET_US,
  child_start_p99_us: 2 * CHILD_START_BUDGET_US,
};

test("overBudget names each exceeded metric", () => {
  const cases: ReadonlyArray<readonly [Metrics, readonly string[]]> = [
    [AT_BUDGET, []],
    [{ ...AT_BUDGET, start_p99_us: CALL_BUDGET_US + JUST_OVER_MARGIN }, ["start_p99_us"]],
    [{ ...AT_BUDGET, history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS + JUST_OVER_MARGIN }, ["history_request_p99_ms"]],
    [{ ...AT_BUDGET, step_p99_us: STEP_BUDGET_US + JUST_OVER_MARGIN }, ["step_p99_us"]],
    [{ ...AT_BUDGET, openai_history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS + JUST_OVER_MARGIN }, ["openai_history_request_p99_ms"]],
    [{ ...AT_BUDGET, anthropic_history_request_p99_ms: HISTORY_REQUEST_BUDGET_MS + JUST_OVER_MARGIN }, ["anthropic_history_request_p99_ms"]],
    [{ ...AT_BUDGET, governed_start_p99_us: GOVERNED_START_BUDGET_US + JUST_OVER_MARGIN }, ["governed_start_p99_us"]],
    [{ ...AT_BUDGET, governed_tool_result_p99_us: CALL_BUDGET_US + JUST_OVER_MARGIN }, ["governed_tool_result_p99_us"]],
    [{ ...AT_BUDGET, tree_tool_result_p99_us: CALL_BUDGET_US + JUST_OVER_MARGIN }, ["tree_tool_result_p99_us"]],
    [{ ...AT_BUDGET, child_start_p99_us: CHILD_START_BUDGET_US + JUST_OVER_MARGIN }, ["child_start_p99_us"]],
    [TWICE_THE_BUDGET, GATED_METRICS],
  ];

  for (const [metrics, expected] of cases) {
    assert.deepEqual(overBudget(metrics, DEFAULT_SCALE), expected);
  }
});

test("budget scale multiplies every budget", () => {
  assert.deepEqual(overBudget(AT_BUDGET, 0.001), GATED_METRICS);
  assert.deepEqual(overBudget(TWICE_THE_BUDGET, 2), []);
});

test("budget scale reads a positive decimal", () => {
  assert.equal(budgetScale(undefined), 1);
  assert.equal(budgetScale("0.5"), 0.5);
});

test("budget scale rejects anything but a positive decimal", () => {
  for (const value of ["abc", "0", "Infinity", "1e-3", ""]) {
    assert.throws(() => budgetScale(value), { name: "RangeError", message: new RegExp(BUDGET_SCALE_VAR) }, value);
  }
});

test("bench exits before measuring on an invalid budget scale", () => {
  const bench = spawnSync(process.execPath, [BENCH_SCRIPT], {
    env: { ...process.env, [BUDGET_SCALE_VAR]: "abc" },
    timeout: BENCH_TIMEOUT_MS,
  });

  assert.equal(bench.status, INVALID_CONFIGURATION);
});
