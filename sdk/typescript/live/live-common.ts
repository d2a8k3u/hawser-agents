import { Agent, SqliteStore, tool, type ModelSettings, type Providers, type RunResult } from "hawser-agents";

import { scratchDirectory } from "./live-guards.ts";

const DEFAULT_TENANT = "default";
const LIVE_TOKEN_BUDGET = 200_000;
const TWO_TOOLS_INSTRUCTIONS =
  "Use the tools. After the last tool result, reply with the answer and call no more tools.";
const TWO_TOOLS_ITEM = "blue lamp";
const TWO_TOOLS_SHELF = "K7";
const TWO_TOOLS_ANSWER = "418";
export const TWO_TOOLS_INPUT =
  `How many units are on the shelf that holds the ${TWO_TOOLS_ITEM}?` +
  " Call find_shelf first, then count_units with its result, each exactly once.";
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

const findShelf = tool({
  name: "find_shelf",
  description: "Return the shelf that holds an item.",
  parameters: {
    type: "object",
    properties: { item: { type: "string" } },
    required: ["item"],
    additionalProperties: false,
  },
  execute: async ({ item }) => {
    if (item !== TWO_TOOLS_ITEM) {
      throw new Error(`unknown item ${item}`);
    }
    return TWO_TOOLS_SHELF;
  },
});

const countUnits = tool({
  name: "count_units",
  description: "Return the number of units on a shelf.",
  parameters: {
    type: "object",
    properties: { shelf: { type: "string" } },
    required: ["shelf"],
    additionalProperties: false,
  },
  execute: async ({ shelf }) => {
    if (shelf !== TWO_TOOLS_SHELF) {
      throw new Error(`unknown shelf ${shelf}`);
    }
    return TWO_TOOLS_ANSWER;
  },
});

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
    tools: [findShelf, countUnits, add, multiply],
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
