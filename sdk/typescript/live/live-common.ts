import { Agent, SqliteStore, tool, type ModelSettings, type Providers, type RunResult } from "hawser-agents";

import { scratchDirectory } from "./live-guards.ts";

const DEFAULT_TENANT = "default";
const LIVE_TOKEN_BUDGET = 200_000;
const TWO_TOOLS_INSTRUCTIONS = "Use the tools. Call add first, then multiply with its result.";
export const TWO_TOOLS_INPUT = "Compute (2 + 3) * 4.";
const TWO_TOOLS_ANSWER = "20";
const EXPECTED_TOOL_RETURNS = 2;
const INTEGER_PAIR_SCHEMA = {
  type: "object",
  properties: { a: { type: "integer" }, b: { type: "integer" } },
  required: ["a", "b"],
  additionalProperties: false,
};

export type JournalEntry = { readonly type: string };

function integerPair(args: Record<string, unknown>): readonly [number, number] {
  const { a, b } = args;
  if (typeof a !== "number" || typeof b !== "number") {
    throw new TypeError("a and b must be numbers");
  }
  return [a, b];
}

const add = tool({
  name: "add",
  description: "Add two integers.",
  parameters: INTEGER_PAIR_SCHEMA,
  execute: async (args) => {
    const [a, b] = integerPair(args);
    return a + b;
  },
});

const multiply = tool({
  name: "multiply",
  description: "Multiply two integers.",
  parameters: INTEGER_PAIR_SCHEMA,
  execute: async (args) => {
    const [a, b] = integerPair(args);
    return a * b;
  },
});

export function openStore(): SqliteStore {
  const directory = scratchDirectory();
  console.log(`scratch=${directory}`);
  return new SqliteStore(`${directory}/journal.db`);
}

export function liveAgent(
  model: string,
  store: SqliteStore,
  models: Record<string, ModelSettings>,
  providers?: Providers,
): Agent {
  return new Agent({
    name: "Live Agent",
    model,
    instructions: TWO_TOOLS_INSTRUCTIONS,
    tools: [add, multiply],
    store,
    ...(providers === undefined ? {} : { providers }),
    budgets: { tokens: LIVE_TOKEN_BUDGET },
    models,
  });
}

export async function journalEntries(store: SqliteStore, runId: string): Promise<JournalEntry[]> {
  const journal = await store.load(DEFAULT_TENANT, runId);
  if (journal === undefined) {
    throw new Error(`run ${runId} has no journal`);
  }
  return journal.entries.map((entry) => JSON.parse(entry) as JournalEntry);
}

export function report(result: RunResult, entries: readonly JournalEntry[]): void {
  const counts: Record<string, number> = {};
  for (const { type } of entries) {
    counts[type] = (counts[type] ?? 0) + 1;
  }
  console.log(`status=${result.status} reason=${result.reason}`);
  console.log(`output=${result.output}`);
  console.log(`usage input_tokens=${result.usage.inputTokens} output_tokens=${result.usage.outputTokens}`);
  console.log(`run_id=${result.runId}`);
  console.log(`journal=${JSON.stringify(counts)}`);
}

export function completedProblems(
  result: RunResult,
  entries: readonly JournalEntry[],
  expectedAnswer: string,
): string[] {
  const problems: string[] = [];
  if (result.status !== "completed") {
    problems.push(`status ${result.status}`);
  }
  if (result.output === undefined || !result.output.includes(expectedAnswer)) {
    problems.push("output lacks the expected answer");
  }
  if (entries.at(-1)?.type !== "run_completed") {
    problems.push("journal does not end with run_completed");
  }
  return problems;
}

export function twoToolsProblems(result: RunResult, entries: readonly JournalEntry[]): string[] {
  const problems = completedProblems(result, entries, TWO_TOOLS_ANSWER);
  const toolReturns = entries.filter((entry) => entry.type === "tool_returned").length;
  if (toolReturns !== EXPECTED_TOOL_RETURNS) {
    problems.push(`${toolReturns} tool_returned entries`);
  }
  if (result.usage.inputTokens + result.usage.outputTokens === 0) {
    problems.push("no usage recorded");
  }
  return problems;
}

export function finish(problems: readonly string[]): void {
  if (problems.length > 0) {
    console.error(`FAIL ${problems.join("; ")}`);
    process.exitCode = 1;
  }
}
