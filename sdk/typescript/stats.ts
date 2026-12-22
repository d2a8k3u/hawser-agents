import { readFileSync } from "node:fs";

import { CONFORMANCE_DIR } from "./conformance/driver.ts";

const BUDGETS_FIXTURE = "budgets.json";

function parseBudgets(text: string): Readonly<Record<string, number>> {
  const loaded: unknown = JSON.parse(text);
  if (
    typeof loaded !== "object" ||
    loaded === null ||
    Array.isArray(loaded) ||
    !Object.values(loaded).every((budget) => Number.isSafeInteger(budget) && budget > 0)
  ) {
    throw new RangeError(`${BUDGETS_FIXTURE} must map names to positive integers`);
  }
  return loaded as Readonly<Record<string, number>>;
}

const BUDGETS = parseBudgets(readFileSync(new URL(`bench/${BUDGETS_FIXTURE}`, CONFORMANCE_DIR), "utf8"));

function budget(name: string): number {
  const value = BUDGETS[name];
  if (value === undefined) {
    throw new RangeError(`${BUDGETS_FIXTURE} has no ${name}`);
  }
  return value;
}

export const CALL_BUDGET_US = budget("sdk_call_us");
export const HISTORY_REQUEST_BUDGET_MS = budget("history_request_ms");
export const STEP_BUDGET_US = budget("step_us");
export const GOVERNED_START_BUDGET_US = budget("governed_start_us");
export const CHILD_START_BUDGET_US = budget("sdk_child_start_us");
export const BUDGET_SCALE_VAR = "HAWSER_AGENTS_BUDGET_SCALE";
export const INVALID_CONFIGURATION = 2;
export const OVER_BUDGET = 3;

export type Metrics = {
  readonly start_p99_us: number;
  readonly history_request_p99_ms: number;
  readonly history_request_decode_p99_ms: number;
  readonly step_p99_us: number;
  readonly openai_history_request_p99_ms: number;
  readonly anthropic_history_request_p99_ms: number;
  readonly governed_start_p99_us: number;
  readonly governed_tool_result_p99_us: number;
  readonly tree_tool_result_p99_us: number;
  readonly child_start_p99_us: number;
};

const DEFAULT_BUDGET_SCALE = 1;
const DECIMAL = /^(?:[0-9]+\.?[0-9]*|\.[0-9]+)$/;

export function budgetScale(value: string | undefined): number {
  if (value === undefined) {
    return DEFAULT_BUDGET_SCALE;
  }
  const scale = Number(value);
  if (!DECIMAL.test(value) || !Number.isFinite(scale) || scale <= 0) {
    throw new RangeError(`${BUDGET_SCALE_VAR} must be a decimal number above 0, got ${JSON.stringify(value)}`);
  }
  return scale;
}

const P99_PERCENT = 99;
export const PERCENT = 100;

export function p99(samples: readonly bigint[]): bigint {
  const rank = Math.ceil((P99_PERCENT * samples.length) / PERCENT);
  const sample = rank > 0 ? samples.toSorted(ascending).at(rank - 1) : undefined;
  if (sample === undefined) {
    throw new RangeError("p99 needs at least one sample");
  }
  return sample;
}

function ascending(left: bigint, right: bigint): number {
  if (left < right) {
    return -1;
  }
  return left > right ? 1 : 0;
}

export function overBudget(metrics: Metrics, scale: number): string[] {
  const gated = [
    ["start_p99_us", metrics.start_p99_us, CALL_BUDGET_US],
    ["history_request_p99_ms", metrics.history_request_p99_ms, HISTORY_REQUEST_BUDGET_MS],
    ["step_p99_us", metrics.step_p99_us, STEP_BUDGET_US],
    ["openai_history_request_p99_ms", metrics.openai_history_request_p99_ms, HISTORY_REQUEST_BUDGET_MS],
    ["anthropic_history_request_p99_ms", metrics.anthropic_history_request_p99_ms, HISTORY_REQUEST_BUDGET_MS],
    ["governed_start_p99_us", metrics.governed_start_p99_us, GOVERNED_START_BUDGET_US],
    ["governed_tool_result_p99_us", metrics.governed_tool_result_p99_us, CALL_BUDGET_US],
    ["tree_tool_result_p99_us", metrics.tree_tool_result_p99_us, CALL_BUDGET_US],
    ["child_start_p99_us", metrics.child_start_p99_us, CHILD_START_BUDGET_US],
  ] as const;
  return gated.filter(([, value, budget]) => value > budget * scale).map(([name]) => name);
}
