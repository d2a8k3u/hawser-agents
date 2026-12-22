import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { Agent } from "../src/agent.ts";
import type { JsonObject, ProviderName } from "../src/core.ts";
import { StoreUnavailable } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { tool, type ToolContext } from "../src/tool.ts";
import {
  API_KEY,
  anthropicAt,
  entryTypes,
  fake,
  journal,
  openaiAt,
  openaiToolContents,
  recordingClock,
  requestBody,
} from "./agent-helpers.ts";
import { OVERLOADED_REPLY, fixture } from "./fake-provider.ts";

const ONE_STEP = (name: string, args: JsonObject) => ({
  steps: [[{ name, arguments: args }]],
  final: "done",
  usage: { input_tokens: 5, output_tokens: 2 },
});

function onlyToolError(contents: readonly string[]): string {
  assert.equal(contents.length, 1);
  return (JSON.parse(contents[0]) as { error: string }).error;
}

test("invalid args reach model, tool not called", async (t) => {
  const server = await fake(t, { script: ONE_STEP("count", { n: "a" }) });
  let calls = 0;
  const count = tool({
    name: "count",
    description: "Count",
    parameters: { type: "object", properties: { n: { type: "integer" } }, required: ["n"] },
    execute: async () => {
      calls += 1;
      return 0;
    },
  });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [count], providers: openaiAt(server.url) });

  const result = await agent.run("count");

  assert.equal(result.status, "completed");
  assert.equal(calls, 0);
  assert.match(onlyToolError(openaiToolContents(server.requests[1])), /^Invalid tool arguments: /);
});

test("tool throw becomes error result", async (t) => {
  for (const [thrown, message] of [
    [new Error("lookup failed"), "lookup failed"],
    [42, "42"],
  ] as const) {
    const server = await fake(t, { script: ONE_STEP("lookup", {}) });
    const lookup = tool({
      name: "lookup",
      description: "Lookup",
      execute: async () => {
        throw thrown;
      },
    });
    const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [lookup], providers: openaiAt(server.url) });

    const result = await agent.run("look");

    assert.equal(result.status, "completed");
    assert.equal(onlyToolError(openaiToolContents(server.requests[1])), message);
  }
});

test("tool output is JSON, unserializable or too deep output rejected to model", async (t) => {
  const tooDeep = JSON.parse("[".repeat(65) + "]".repeat(65)) as unknown;
  const circular: Record<string, unknown> = {};
  circular["self"] = circular;
  for (const [output, expected] of [
    [undefined, /^null$/],
    [10n, /^\{"error":"Tool output rejected: Object of type bigint is not JSON serializable"\}$/],
    [tooDeep, /^\{"error":"Tool output rejected: .+"\}$/],
    [{ score: Number.NaN }, /^\{"error":"Tool output rejected: Out of range float values are not JSON compliant"\}$/],
    [{ seen: new Map([["a", 1]]) }, /^\{"error":"Tool output rejected: Object of type Map is not JSON serializable"\}$/],
    [{ at: new Date(0) }, /^\{"error":"Tool output rejected: Object of type Date is not JSON serializable"\}$/],
    [() => 1, /^\{"error":"Tool output rejected: Object of type function is not JSON serializable"\}$/],
    [circular, /^\{"error":"Tool output rejected: Circular reference detected"\}$/],
  ] as const) {
    const server = await fake(t, { script: ONE_STEP("produce", {}) });
    const produce = tool({ name: "produce", description: "Produce", execute: async () => output });
    const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [produce], providers: openaiAt(server.url) });

    const result = await agent.run("produce");

    assert.equal(result.status, "completed");
    const contents = openaiToolContents(server.requests[1]);
    assert.equal(contents.length, 1);
    assert.match(contents[0], expected);
  }
});

test("tool timeout aborts signal and drops late result", async (t) => {
  const server = await fake(t, { script: ONE_STEP("slow", {}) });
  const signals: AbortSignal[] = [];
  const slow = tool({
    name: "slow",
    description: "Slow",
    execute: async (_args, ctx: ToolContext) => {
      signals.push(ctx.signal);
      await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
      return "late";
    },
  });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [slow],
    store,
    providers: openaiAt(server.url),
    toolTimeoutS: 0.05,
  });

  const result = await agent.run("wait");

  assert.equal(result.status, "completed");
  assert.equal(signals.length, 1);
  assert.equal(signals[0].aborted, true);
  assert.equal(onlyToolError(openaiToolContents(server.requests[1])), "Tool timed out");
  assert.equal((await entryTypes(store, result.runId)).filter((type) => type === "tool_returned").length, 1);
});

test("approval tool suspends with pending approvals", async (t) => {
  const server = await fake(t, { script: ONE_STEP("delete_records", { id: 7 }) });
  let executions = 0;
  const deleteRecords = tool({
    name: "delete_records",
    description: "Delete records",
    requiresApproval: true,
    execute: async () => {
      executions += 1;
      return "deleted";
    },
  });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [deleteRecords],
    providers: openaiAt(server.url),
  });

  const result = await agent.run("clean up");

  assert.deepEqual(
    { status: result.status, output: result.output, reason: result.reason, approvals: result.pendingApprovals },
    {
      status: "suspended",
      output: undefined,
      reason: undefined,
      approvals: [{ callId: "call_0_0", tool: "delete_records", arguments: { id: 7 } }],
    },
  );
  assert.equal(executions, 0);
  assert.equal(server.requests.length, 1);
});

test("entries appended before dispatch: tool sees its tool_called entry", async (t) => {
  const server = await fake(t, { script: ONE_STEP("inspect", {}) });
  const store = new InMemoryStore();
  const seenAtDispatch: unknown[] = [];
  const inspect = tool({
    name: "inspect",
    description: "Inspect",
    execute: async (_args, ctx) => {
      const seq = Number(ctx.idempotencyKey.split("/").at(-1));
      const entries = await journal(store, ctx.runId);
      seenAtDispatch.push(entries[seq]?.type);
      return "ok";
    },
  });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [inspect], store, providers: openaiAt(server.url) });

  const result = await agent.run("inspect");

  assert.equal(result.status, "completed");
  assert.deepEqual(seenAtDispatch, ["tool_called"]);
});

test("entries appended before dispatch: failed append dispatches no model call", async (t) => {
  const server = await fake(t, { script: ONE_STEP("noop", {}) });
  class AppendsFailFromSecondStore extends InMemoryStore {
    appends = 0;

    override async append(...args: Parameters<InMemoryStore["append"]>): Promise<void> {
      this.appends += 1;
      if (this.appends >= 2) {
        throw new StoreUnavailable("append refused");
      }
      return super.append(...args);
    }
  }
  class CountingProviders extends Providers {
    calls = 0;

    override call(...args: Parameters<Providers["call"]>): ReturnType<Providers["call"]> {
      this.calls += 1;
      return super.call(...args);
    }
  }
  const providers = new CountingProviders({ openai: { baseUrl: server.url, apiKey: API_KEY } });
  const noop = tool({ name: "noop", description: "Noop", execute: async () => "ok" });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [noop], store: new AppendsFailFromSecondStore(), providers });

  await assert.rejects(agent.run("noop"), StoreUnavailable);

  assert.equal(providers.calls, 1);
});

type M1Provider = Extract<ProviderName, "openai" | "anthropic">;

const TWO_TOOL_TASK: Readonly<
  Record<M1Provider, { readonly model: string; readonly tool: string; readonly replies: readonly string[] }>
> = {
  openai: { model: "gpt-5.5", tool: "get_weather", replies: ["openai-tool-calls.json", "openai-text.json"] },
  anthropic: {
    model: "claude-sonnet-4-5",
    tool: "weather",
    replies: ["anthropic-two-tool-uses.json", "anthropic-text.json"],
  },
};

for (const [provider, task] of Object.entries(TWO_TOOL_TASK) as [M1Provider, (typeof TWO_TOOL_TASK)[M1Provider]][]) {
  test(`two-tool task per provider (${provider})`, async (t) => {
    const server = await fake(t, { replies: task.replies.map((name) => ({ body: fixture(name) })) });
    const cities: unknown[] = [];
    const weather = tool({
      name: task.tool,
      description: "Weather",
      execute: async ({ city }) => {
        cities.push(city);
        return { temperature: 3 };
      },
    });
    const store = new InMemoryStore();
    const providers = provider === "openai" ? openaiAt(server.url) : anthropicAt(server.url);
    const agent = new Agent({ name: "assistant", model: task.model, tools: [weather], store, providers });

    const result = await agent.run("weather in two cities");

    assert.equal(result.status, "completed");
    const types = await entryTypes(store, result.runId);
    assert.equal(types.filter((type) => type === "tool_returned").length, 2);
    assert.equal(types.at(-1), "run_completed");
    assert.equal(cities.length, 2);
  });
}

test("anthropic thinking replayed", async (t) => {
  const server = await fake(t, {
    replies: [{ body: fixture("anthropic-tool-use-thinking.json") }, { body: fixture("anthropic-text.json") }],
  });
  const weather = tool({ name: "weather", description: "Weather", execute: async () => "sunny" });
  const agent = new Agent({
    name: "assistant",
    model: "claude-sonnet-4-5",
    tools: [weather],
    providers: anthropicAt(server.url),
  });

  const result = await agent.run("weather in Prague");

  assert.equal(result.status, "completed");
  const replied = (JSON.parse(fixture("anthropic-tool-use-thinking.json")) as { content: JsonObject[] }).content;
  const messages = requestBody(server.requests[1]).messages as readonly { role: string; content: unknown }[];
  const assistant = messages.find((message) => message.role === "assistant");
  assert.deepEqual(assistant?.content, replied);
});

test("retry-after honoured", async (t) => {
  const server = await fake(t, {
    replies: [
      { status: 429, headers: { "retry-after": "2" }, body: fixture("openai-error-rate-limit.json") },
      { body: fixture("openai-text.json") },
    ],
  });
  const clock = recordingClock();
  const store = new InMemoryStore();
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", store, providers: openaiAt(server.url, clock) });

  const result = await agent.run("hello");

  assert.equal(result.status, "completed");
  assert.deepEqual(clock.sleeps, [2_000]);
  const retried = (await journal(store, result.runId)).filter((entry) => entry.type === "model_called").at(-1);
  assert.equal(retried?.delay_ms, 2_000);
});

test("non-retryable statuses suspend rejected", async (t) => {
  for (const status of [400, 401, 402, 403, 404, 413, 422]) {
    const server = await fake(t, {
      replies: [{ status, body: JSON.stringify({ error: { message: "refused", type: "invalid_request_error" } }) }],
    });
    const agent = new Agent({ name: "assistant", model: "gpt-5.5", providers: openaiAt(server.url) });

    const result = await agent.run("hello");

    assert.deepEqual([result.status, result.reason], ["suspended", "provider_rejected"], `status ${status}`);
    assert.equal(server.requests.length, 1, `status ${status}`);
  }
});

test("fallback then models exhausted", async (t) => {
  const server = await fake(t, { replies: [OVERLOADED_REPLY] });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    fallback: ["gpt-6-luna", "openai:gpt-5.5-2026-11-13"],
    providers: openaiAt(server.url),
  });

  const result = await agent.run("hello");

  assert.deepEqual([result.status, result.reason], ["suspended", "models_exhausted"]);
  const models = server.requests.map((request) => requestBody(request).model);
  assert.deepEqual(models, [
    ...Array<string>(4).fill("gpt-5.5"),
    ...Array<string>(4).fill("gpt-6-luna"),
    ...Array<string>(4).fill("gpt-5.5-2026-11-13"),
  ]);
});

const BILLING_SECRET = "billing-token-7f3a9c";

async function suspendOnBillingError(t: TestContext): Promise<{ result: RunResult; read: RunResult }> {
  const server = await fake(t, {
    replies: [
      {
        status: 402,
        body: JSON.stringify({
          error: { message: `Insufficient balance: ${BILLING_SECRET}\nretry`, code: "insufficient_quota" },
        }),
      },
    ],
  });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    providers: openaiAt(server.url),
    secrets: { billing: BILLING_SECRET },
  });
  const result = await agent.run("hello");
  return { result, read: await agent.get(result.runId) };
}

test("provider error text on suspended result", async (t) => {
  const { result } = await suspendOnBillingError(t);

  assert.deepEqual([result.status, result.reason], ["suspended", "provider_rejected"]);
  assert.deepEqual(result.failure, {
    status: 402,
    code: "insufficient_quota",
    text: "Insufficient balance: [REDACTED:billing] retry",
  });
  assert.equal(Object.isFrozen(result.failure), true);
});

test("get reports failure without text", async (t) => {
  const { read } = await suspendOnBillingError(t);

  assert.deepEqual(read.failure, { status: 402, code: "insufficient_quota", text: undefined });
});

test("completed and approval results have no failure", async (t) => {
  const completedServer = await fake(t, { replies: [{ body: fixture("openai-text.json") }] });
  const approvalServer = await fake(t, { script: ONE_STEP("delete_records", { id: 7 }) });
  const deleteRecords = tool({
    name: "delete_records",
    description: "Delete records",
    requiresApproval: true,
    execute: async () => "deleted",
  });

  const completed = await new Agent({ name: "assistant", model: "gpt-5.5", providers: openaiAt(completedServer.url) }).run(
    "hello",
  );
  const awaiting = await new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [deleteRecords],
    providers: openaiAt(approvalServer.url),
  }).run("clean up");

  for (const result of [completed, awaiting]) {
    assert.equal("failure" in result, true, result.status);
    assert.equal(result.failure, undefined, result.status);
  }
  assert.deepEqual([completed.status, awaiting.status], ["completed", "suspended"]);
});

test("failure without body message has no text", async (t) => {
  const server = await fake(t, { replies: [{ status: 503, body: "{}" }] });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    fallback: ["gpt-6-luna", "openai:gpt-5.5-2026-11-13"],
    providers: openaiAt(server.url),
  });

  const result = await agent.run("hello");

  assert.equal(result.reason, "models_exhausted");
  assert.deepEqual(result.failure, { status: 503, code: undefined, text: undefined });
});

const RETRY_SLEEP_BOUND_MS = 90_000;

test("exhaust one model within the retry sleep bound", async (t) => {
  const server = await fake(t, {
    replies: [{ status: 429, headers: { "retry-after": "30" }, body: fixture("openai-error-rate-limit.json") }],
  });
  const clock = recordingClock();
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", providers: openaiAt(server.url, clock) });

  const result = await agent.run("hello");

  assert.deepEqual([result.status, result.reason], ["suspended", "models_exhausted"]);
  assert.equal(server.requests.length, 4);
  assert.equal(clock.sleeps.length, 3);
  assert.ok(clock.sleeps.reduce((sum, ms) => sum + ms, 0) <= RETRY_SLEEP_BOUND_MS, String(clock.sleeps));
});
