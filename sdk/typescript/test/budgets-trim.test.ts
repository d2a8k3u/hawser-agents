import { test } from "node:test";
import assert from "node:assert/strict";

import { Agent, type Budgets } from "../src/agent.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { OVERLOADED_REPLY, type FakeReply } from "./fake-provider.ts";
import { entryTypes, fake, openaiAt, openaiReply } from "./agent-helpers.ts";

const PING = { name: "ping", arguments: {} };
const FINAL = openaiReply({ text: "done", usage: { input: 1, output: 1 } });

type BudgetCase = {
  readonly budgets: Budgets;
  readonly first: FakeReply;
  readonly reason: string;
  readonly executions: number;
};

const BUDGET_CASES: readonly BudgetCase[] = [
  { budgets: { steps: 1 }, first: openaiReply({ calls: [PING] }), reason: "budget_steps", executions: 1 },
  { budgets: { modelCalls: 1 }, first: OVERLOADED_REPLY, reason: "budget_model_calls", executions: 0 },
  {
    budgets: { tokens: 10 },
    first: openaiReply({ calls: [PING], usage: { input: 7, output: 3 } }),
    reason: "budget_tokens",
    executions: 1,
  },
  {
    budgets: { toolCallsPerTool: 1 },
    first: openaiReply({ calls: [PING, PING] }),
    reason: "budget_tool_calls",
    executions: 0,
  },
];

test("budget kinds stop typed", async (t) => {
  for (const { budgets, first, reason, executions } of BUDGET_CASES) {
    const server = await fake(t, { replies: [first, FINAL] });
    let executed = 0;
    const ping = tool({
      name: "ping",
      description: "Ping",
      execute: async () => {
        executed += 1;
        return "pong";
      },
    });
    const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [ping], budgets, providers: openaiAt(server.url) });

    const result = await agent.run("ping");

    assert.deepEqual([result.status, result.reason], ["stopped", reason], reason);
    assert.equal(server.requests.length, 1, reason);
    assert.equal(executed, executions, reason);
  }
});

const CONTEXT_WINDOW_TOKENS = 4_000;
const MAX_OUTPUT_TOKENS = 1_000;
const BYTES_PER_TOKEN = 3;
const PROVIDER_WINDOW_BYTES = (CONTEXT_WINDOW_TOKENS - MAX_OUTPUT_TOKENS) * BYTES_PER_TOKEN;
const FILL_STEPS = 5;
const PERCENT = 100;
const FINAL_NO_USAGE = openaiReply({ text: "done" });
const MODELS = { "gpt-5.5": { contextWindow: CONTEXT_WINDOW_TOKENS, maxOutputTokens: MAX_OUTPUT_TOKENS } };

test("trim at window fill", async (t) => {
  for (const [fillPct, trimmed] of [
    [50, false],
    [90, true],
    [100, true],
    [150, true],
  ] as const) {
    const chunk = "x".repeat(Math.floor((PROVIDER_WINDOW_BYTES * fillPct) / PERCENT / FILL_STEPS));
    const server = await fake(t, {
      replies: [...Array<FakeReply>(FILL_STEPS).fill(openaiReply({ calls: [{ name: "fill", arguments: {} }] })), FINAL_NO_USAGE],
      maxBodyBytes: PROVIDER_WINDOW_BYTES,
    });
    const fill = tool({ name: "fill", description: "Fill", execute: async () => chunk });
    const store = new InMemoryStore();
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      tools: [fill],
      store,
      models: MODELS,
      providers: openaiAt(server.url),
    });

    const result = await agent.run("fill the window");

    const types = await entryTypes(store, result.runId);
    assert.equal(result.status, "completed", `${fillPct} %`);
    assert.equal(types.includes("model_failed"), false, `${fillPct} %`);
    assert.equal(types.includes("history_trimmed"), trimmed, `${fillPct} %`);
  }
});

test("minimal request over window stops context_too_large and frees its run slot", async (t) => {
  const server = await fake(t, { replies: [FINAL_NO_USAGE] });
  const store = new InMemoryStore({ tenantRunCap: 1 });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    store,
    models: MODELS,
    providers: openaiAt(server.url),
  });

  const result = await agent.run("x".repeat(PROVIDER_WINDOW_BYTES));

  assert.deepEqual([result.status, result.reason], ["stopped", "context_too_large"]);
  assert.equal(server.requests.length, 0);
  assert.equal((await store.load(DEFAULT_TENANT, result.runId))?.closed, true);
  assert.equal((await agent.run("fits")).status, "completed");
});
