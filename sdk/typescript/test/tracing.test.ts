import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { SpanKind, SpanStatusCode } from "@opentelemetry/api";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";

import { Agent, type AgentOptions } from "../src/agent.ts";
import type { JsonObject, ModelCall } from "../src/core.ts";
import { CoreDefect, RunNotFound } from "../src/errors.ts";
import { McpHttp } from "../src/mcp.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { INVOKE_AGENT, RunTracing } from "../src/tracing.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { OVERLOADED_REPLY, SCRIPT_USAGE, type FakeReply, type RecordedRequest } from "./fake-provider.ts";
import { fake, journal, openaiAt, openaiReply, requestBody } from "./agent-helpers.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";

const PENDING_APPEND_MS = 20;
const FINAL = openaiReply({ text: "done", usage: { input: 1, output: 1 } });
const LOOKUP_STEP = { steps: [[{ name: "lookup", arguments: { city: "Prague" } }]], final: "done", usage: SCRIPT_USAGE };

function named(spans: readonly ReadableSpan[], prefix: string): ReadableSpan[] {
  return spans.filter((span) => span.name.startsWith(prefix));
}

function only(spans: readonly ReadableSpan[], prefix: string): ReadableSpan {
  const matching = named(spans, prefix);
  assert.equal(matching.length, 1, prefix);
  return matching[0];
}

function parentOf(span: ReadableSpan): string | undefined {
  return span.parentSpanContext?.spanId;
}

const lookup = tool({ name: "lookup", description: "Look up a city", execute: async () => ({ temperature: 21 }) });

test("one tool span tree", async (t) => {
  const server = await fake(t, { script: LOOKUP_STEP });
  const capture = spanCapture();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [lookup],
    providers: openaiAt(server.url),
    tracer: capture.tracer,
  });

  const result = await agent.run("weather in Prague");

  const spans = capture.spans();
  assert.equal(spans.length, 4);
  const invoke = only(spans, "invoke_agent ");
  assert.equal(invoke.name, "invoke_agent assistant");
  assert.equal(invoke.kind, SpanKind.INTERNAL);
  assert.equal(parentOf(invoke), undefined);
  assert.deepEqual(invoke.attributes, {
    "gen_ai.operation.name": "invoke_agent",
    "gen_ai.agent.name": "assistant",
    "hawser_agents.run_id": result.runId,
    "hawser_agents.tenant": DEFAULT_TENANT,
  });
  const invokeId = invoke.spanContext().spanId;
  const chats = named(spans, "chat ");
  assert.equal(chats.length, 2);
  for (const chat of chats) {
    assert.equal(chat.name, "chat gpt-5.5");
    assert.equal(chat.kind, SpanKind.CLIENT);
    assert.equal(parentOf(chat), invokeId);
    assert.equal(chat.status.code, SpanStatusCode.UNSET);
    assert.deepEqual(chat.attributes, {
      "gen_ai.operation.name": "chat",
      "gen_ai.provider.name": "openai",
      "gen_ai.request.model": "gpt-5.5",
      "hawser_agents.tenant": DEFAULT_TENANT,
      "gen_ai.usage.input_tokens": SCRIPT_USAGE.input_tokens,
      "gen_ai.usage.output_tokens": SCRIPT_USAGE.output_tokens,
    });
  }
  const toolSpan = only(spans, "execute_tool ");
  assert.equal(toolSpan.name, "execute_tool lookup");
  assert.equal(toolSpan.kind, SpanKind.INTERNAL);
  assert.equal(parentOf(toolSpan), invokeId);
  assert.deepEqual(toolSpan.attributes, {
    "gen_ai.operation.name": "execute_tool",
    "gen_ai.tool.name": "lookup",
    "gen_ai.tool.call.id": "call_0_0",
    "hawser_agents.tenant": DEFAULT_TENANT,
  });
});

test("retry attempts are separate error spans", async (t) => {
  const server = await fake(t, { replies: [OVERLOADED_REPLY, FINAL] });
  const capture = spanCapture();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    providers: openaiAt(server.url),
    tracer: capture.tracer,
  });

  await agent.run("hello");

  const chats = named(capture.spans(), "chat ");
  assert.equal(chats.length, 2);
  const [failed, succeeded] = chats;
  assert.equal(failed.attributes["error.type"], "overloaded");
  assert.equal(failed.status.code, SpanStatusCode.ERROR);
  assert.equal(succeeded.attributes["error.type"], undefined);
  assert.equal(succeeded.status.code, SpanStatusCode.UNSET);
  assert.equal(succeeded.attributes["gen_ai.usage.input_tokens"], 1);
});

test("tool span error types", async (t) => {
  const calls = [
    { name: "broken", arguments: {} },
    { name: "hang", arguments: {} },
    { name: "lookup", arguments: {} },
  ];
  const server = await fake(t, { script: { steps: [calls], final: "done", usage: SCRIPT_USAGE } });
  const capture = spanCapture();
  const broken = tool({
    name: "broken",
    description: "Fails",
    execute: async () => {
      throw new Error("lookup failed");
    },
  });
  const hang = tool({
    name: "hang",
    description: "Never returns",
    execute: (_args, ctx) =>
      new Promise((_resolve, reject) => {
        ctx.signal.addEventListener("abort", () => reject(new Error("aborted")));
      }),
  });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [broken, hang, lookup],
    toolTimeoutS: 0.05,
    providers: openaiAt(server.url),
    tracer: capture.tracer,
  });

  await agent.run("try tools");

  const errors = Object.fromEntries(
    named(capture.spans(), "execute_tool ").map((span) => [
      span.attributes["gen_ai.tool.name"],
      [span.attributes["error.type"], span.status.code],
    ]),
  );
  assert.deepEqual(errors, {
    broken: ["tool_error", SpanStatusCode.ERROR],
    hang: ["timeout", SpanStatusCode.ERROR],
    lookup: [undefined, SpanStatusCode.UNSET],
  });
});

const CONTENT_CANARY = "content-canary-5d1e";

async function canaryRun(t: TestContext, captureContent: boolean | undefined): Promise<ReadableSpan[]> {
  const server = await fake(t, {
    script: {
      steps: [[{ name: "lookup", arguments: { city: CONTENT_CANARY } }]],
      final: `answer ${CONTENT_CANARY}`,
      usage: SCRIPT_USAGE,
    },
  });
  const capture = spanCapture();
  const canaryLookup = tool({
    name: "lookup",
    description: `Look up ${CONTENT_CANARY}`,
    execute: async () => ({ note: CONTENT_CANARY }),
  });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    instructions: `Be brief ${CONTENT_CANARY}`,
    tools: [canaryLookup],
    providers: openaiAt(server.url),
    tracer: capture.tracer,
    captureContent,
  });
  await agent.run(`question ${CONTENT_CANARY}`);
  return capture.spans();
}

test("content absent by default", async (t) => {
  for (const captureContent of [undefined, false]) {
    const spans = await canaryRun(t, captureContent);

    assert.equal(spans.length, 4);
    assert.deepEqual(spans.filter((span) => spanText(span).includes(CONTENT_CANARY)).map((span) => span.name), []);
  }
});

test("non-boolean captureContent is rejected", () => {
  for (const captureContent of ["false", "", 0, 1, null, {}]) {
    assert.throws(
      () =>
        new Agent({
          name: "assistant",
          model: "gpt-5.5",
          captureContent: captureContent as unknown as boolean,
        }),
      { name: "TypeError", message: /captureContent must be a boolean/ },
    );
  }
});

const CANARY_USER_MESSAGE = { role: "user", parts: [{ type: "text", content: `question ${CONTENT_CANARY}` }] };
const CANARY_TOOL_CALL_MESSAGE = {
  role: "assistant",
  parts: [{ type: "tool_call", id: "call_0_0", name: "lookup", arguments: { city: CONTENT_CANARY } }],
};

function chatPair(spans: readonly ReadableSpan[]): readonly [ReadableSpan, ReadableSpan] {
  const chats = named(spans, "chat ");
  assert.equal(chats.length, 2);
  return [chats[0], chats[1]];
}

test("captured messages are structured", async (t) => {
  const [firstChat, lastChat] = chatPair(await canaryRun(t, true));

  assert.deepEqual(firstChat.attributes["gen_ai.input.messages"], [CANARY_USER_MESSAGE]);
  assert.deepEqual(lastChat.attributes["gen_ai.output.messages"], [
    { role: "assistant", parts: [{ type: "text", content: `answer ${CONTENT_CANARY}` }] },
  ]);
});

test("tool call parts round trip", async (t) => {
  const [firstChat, lastChat] = chatPair(await canaryRun(t, true));

  assert.deepEqual(firstChat.attributes["gen_ai.output.messages"], [CANARY_TOOL_CALL_MESSAGE]);
  assert.deepEqual(lastChat.attributes["gen_ai.input.messages"], [
    CANARY_USER_MESSAGE,
    CANARY_TOOL_CALL_MESSAGE,
    {
      role: "tool",
      parts: [{ type: "tool_call_response", id: "call_0_0", response: { note: CONTENT_CANARY } }],
    },
  ]);
});

test("system instructions is text part", async (t) => {
  const invoke = only(await canaryRun(t, true), "invoke_agent ");

  assert.deepEqual(invoke.attributes["gen_ai.system_instructions"], [
    { type: "text", content: `Be brief ${CONTENT_CANARY}` },
  ]);
});

const CITY_PARAMETERS = { type: "object", properties: { city: { type: "string" } }, required: ["city"] };
const MCP_SERVER = "srv";

function offeredDefinitions(request: RecordedRequest): JsonObject[] {
  const declared = requestBody(request).tools as readonly { readonly function: JsonObject }[];
  return declared.map((tool) => ({ type: "function", ...tool.function }));
}

test("tool definitions on chat span", async (t) => {
  const mcp = await FakeMcpHttp.start({ tools: [textTool("search")] });
  t.after(() => mcp.close());
  const mcpTool = `${MCP_SERVER}__search`;
  const server = await fake(t, {
    script: {
      steps: [[{ name: "lookup", arguments: { city: "Prague" } }, { name: mcpTool, arguments: { q: "oslo" } }]],
      final: "done",
      usage: SCRIPT_USAGE,
    },
  });
  const capture = spanCapture();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [
      tool({
        name: "lookup",
        description: "Look up a city",
        parameters: CITY_PARAMETERS,
        execute: async () => ({ temperature: 21 }),
      }),
    ],
    mcp: [McpHttp({ name: MCP_SERVER, url: mcp.url })],
    permissions: { allow: [{ tool: "lookup" }, { tool: `${MCP_SERVER}/*` }] },
    providers: openaiAt(server.url),
    tracer: capture.tracer,
    captureContent: true,
  });
  t.after(() => agent.close());

  await agent.run("Find it.");

  const spans = capture.spans();
  const [firstChat] = chatPair(spans);
  const definitions = firstChat.attributes["gen_ai.tool.definitions"] as readonly JsonObject[];
  assert.deepEqual(definitions, offeredDefinitions(server.requests[0]));
  assert.deepEqual(
    definitions.find((definition) => definition.name === "lookup"),
    { type: "function", name: "lookup", description: "Look up a city", parameters: CITY_PARAMETERS },
  );
  assert.deepEqual(
    definitions.map((definition) => definition.name).filter((name) => String(name).startsWith(`${MCP_SERVER}__`)),
    [mcpTool],
  );
  assert.equal(named(spans, `execute_tool ${mcpTool}`).length, 1);
  assert.equal("gen_ai.tool.definitions" in only(spans, "invoke_agent ").attributes, false);
});

const MALFORMED_SEQ = 4;
const MALFORMED_CALL: ModelCall = {
  type: "model_call",
  seq: MALFORMED_SEQ,
  key: "k",
  request: "{}",
  attempt: 0,
  http: { headers: {}, path: "/v1/chat/completions" },
  model: "gpt-5.5",
  provider: "openai",
};

test("malformed captured core members are a core defect", () => {
  const cases: readonly (readonly [string, (tracing: RunTracing) => void])[] = [
    ["model_call.gen_ai_input", (tracing) => tracing.modelCalled({ ...MALFORMED_CALL, gen_ai_input: "text" })],
    ["model_call.gen_ai_tools", (tracing) => tracing.modelCalled({ ...MALFORMED_CALL, gen_ai_tools: {} })],
    [
      "model_responded.gen_ai_output",
      (tracing) => {
        tracing.modelCalled(MALFORMED_CALL);
        tracing.observe([{ seq: MALFORMED_SEQ + 1, type: "model_responded", effect: MALFORMED_SEQ, gen_ai_output: "text" }]);
      },
    ],
  ];
  for (const [at, misuse] of cases) {
    const tracing = new RunTracing(
      { tracer: spanCapture().tracer, captureContent: true, name: "assistant", operation: INVOKE_AGENT },
      DEFAULT_TENANT,
      "malformed-run",
    );

    assert.throws(() => misuse(tracing), new CoreDefect(`core sent ${at} that is not an array`), at);
  }
});

const TOOL_OUTPUTS: readonly (readonly [string, unknown])[] = [
  ["object with nested null", { orders: [{ id: "o-1", note: null }] }],
  ["string", "two orders"],
  ["null", null],
];

test("tool arguments and result structured", async (t) => {
  for (const [name, output] of TOOL_OUTPUTS) {
    const server = await fake(t, {
      script: { steps: [[{ name: "lookup_orders", arguments: { customer: "c-1" } }]], final: "done", usage: SCRIPT_USAGE },
    });
    const capture = spanCapture();
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      tools: [tool({ name: "lookup_orders", description: "Look up orders", execute: async () => output })],
      providers: openaiAt(server.url),
      tracer: capture.tracer,
      captureContent: true,
    });

    await agent.run("Orders?");

    const { attributes } = only(capture.spans(), "execute_tool lookup_orders");
    assert.deepEqual(attributes["gen_ai.tool.call.arguments"], { customer: "c-1" }, name);
    assert.deepEqual(
      ["gen_ai.tool.call.result" in attributes, attributes["gen_ai.tool.call.result"]],
      [output !== null, output ?? undefined],
      name,
    );
  }
});

const LOG_KEYS = new Set([
  "event",
  "level",
  "tenant",
  "run_id",
  "seq",
  "class",
  "reason",
  "model",
  "attempt",
  "delay_ms",
  "tool",
]);
const MAX_RANDOM_DELAY_MS = 499;

function rejectedWith(message: string): FakeReply {
  return { status: 400, body: JSON.stringify({ error: { message, type: "invalid_request_error", code: null } }) };
}

async function seqOf(store: InMemoryStore, runId: string, type: string): Promise<number> {
  const entries = (await journal(store, runId)).filter((entry) => entry.type === type);
  assert.equal(entries.length, 1, type);
  return Number(entries[0].seq);
}

const PING = { name: "ping", arguments: {} };
const ping = tool({ name: "ping", description: "Ping", execute: async () => "pong" });
const fill = tool({ name: "fill", description: "Fill", execute: async () => "x".repeat(5_000) });

type LogCase = {
  readonly event: string;
  readonly options: Partial<AgentOptions>;
  readonly replies: readonly FakeReply[];
  readonly expected: (runId: string, store: InMemoryStore) => Promise<JsonObject>;
};

const LOG_CASES: readonly LogCase[] = [
  {
    event: "model_retry",
    options: {},
    replies: [OVERLOADED_REPLY, FINAL],
    expected: async (runId) => ({
      event: "model_retry",
      level: "info",
      run_id: runId,
      seq: 3,
      class: "overloaded",
      model: "gpt-5.5",
      attempt: 1,
      delay_ms: MAX_RANDOM_DELAY_MS,
    }),
  },
  {
    event: "model_fallback",
    options: { fallback: ["gpt-6-luna"], retry: { maxRetries: 0 } },
    replies: [OVERLOADED_REPLY, FINAL],
    expected: async (runId) => ({
      event: "model_fallback",
      level: "info",
      run_id: runId,
      seq: 3,
      class: "overloaded",
      model: "gpt-6-luna",
      attempt: 0,
    }),
  },
  {
    event: "history_trimmed",
    options: { tools: [fill], models: { "gpt-5.5": { contextWindow: 4_000, maxOutputTokens: 1_000 } } },
    replies: [
      openaiReply({ calls: [{ name: "fill", arguments: {} }] }),
      openaiReply({ calls: [{ name: "fill", arguments: {} }] }),
      openaiReply({ text: "done" }),
    ],
    expected: async (runId, store) => ({
      event: "history_trimmed",
      level: "info",
      run_id: runId,
      seq: await seqOf(store, runId, "history_trimmed"),
    }),
  },
  {
    event: "run_stopped",
    options: { tools: [ping], budgets: { toolCallsPerTool: 1 } },
    replies: [openaiReply({ calls: [PING, PING] })],
    expected: async (runId, store) => ({
      event: "run_stopped",
      level: "warn",
      run_id: runId,
      seq: await seqOf(store, runId, "run_stopped"),
      reason: "budget_tool_calls",
      tool: "ping",
    }),
  },
  {
    event: "run_suspended",
    options: {},
    replies: [rejectedWith("bad request")],
    expected: async (runId, store) => ({
      event: "run_suspended",
      level: "warn",
      run_id: runId,
      seq: await seqOf(store, runId, "run_suspended"),
      reason: "provider_rejected",
    }),
  },
];

test("one log message per event kind", async (t) => {
  for (const { event, options, replies, expected } of LOG_CASES) {
    const server = await fake(t, { replies });
    const store = new InMemoryStore();
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      store,
      providers: openaiAt(server.url),
      ...options,
    });
    const messages = logCapture(t);

    const result = await agent.run("hello");

    assert.deepEqual(messages, [{ ...(await expected(result.runId, store)), tenant: DEFAULT_TENANT }], event);
  }
  const agent = new Agent({ name: "assistant", model: "gpt-5.5" });
  const messages = logCapture(t);

  await assert.rejects(agent.resume("missing-run"), RunNotFound);

  assert.deepEqual(messages, [
    { event: "sdk_error", level: "debug", run_id: "missing-run", class: "RunNotFound", tenant: DEFAULT_TENANT },
  ]);
});

test("logs carry no payload", async (t) => {
  const server = await fake(t, {
    replies: [
      { status: 503, body: JSON.stringify({ error: { message: CONTENT_CANARY, type: "server_error" } }) },
      openaiReply({ calls: [{ name: "lookup", arguments: { city: CONTENT_CANARY } }] }),
      rejectedWith(CONTENT_CANARY),
    ],
  });
  const canaryLookup = tool({ name: "lookup", description: CONTENT_CANARY, execute: async () => CONTENT_CANARY });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    instructions: CONTENT_CANARY,
    tools: [canaryLookup],
    providers: openaiAt(server.url),
    captureContent: true,
  });
  const messages = logCapture(t);

  const result = await agent.run(CONTENT_CANARY);

  assert.deepEqual(
    messages.map((message) => message.event),
    ["model_retry", "run_suspended"],
  );
  assert.equal(result.reason, "provider_rejected");
  assert.equal(JSON.stringify(messages).includes(CONTENT_CANARY), false);
  assert.deepEqual(messages.flatMap(Object.keys).filter((key) => !LOG_KEYS.has(key)), []);
});

test("resume and approve open invoke_agent spans", async (t) => {
  const server = await fake(t, { script: LOOKUP_STEP });
  const capture = spanCapture();
  const guarded = tool({ ...lookup, requiresApproval: true });
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [guarded],
    providers: openaiAt(server.url),
    tracer: capture.tracer,
  });
  const suspended = await agent.run("weather in Prague");

  await agent.approve(suspended.runId, suspended.pendingApprovals[0].callId);
  await agent.resume(suspended.runId);
  await assert.rejects(agent.resume("missing-run"), RunNotFound);

  const spans = capture.spans();
  const invokes = named(spans, "invoke_agent ");
  assert.deepEqual(
    invokes.map((span) => [span.attributes["hawser_agents.run_id"], span.attributes["error.type"], span.status.code]),
    [
      [suspended.runId, undefined, SpanStatusCode.UNSET],
      [suspended.runId, undefined, SpanStatusCode.UNSET],
      [suspended.runId, undefined, SpanStatusCode.UNSET],
      ["missing-run", "RunNotFound", SpanStatusCode.ERROR],
    ],
  );
  const approveId = invokes[1].spanContext().spanId;
  assert.equal(parentOf(only(spans, "execute_tool ")), approveId);
  assert.deepEqual(
    named(spans, "chat ").map(parentOf),
    [invokes[0].spanContext().spanId, approveId],
  );
});

test("every span and log has tenant", async (t) => {
  const server = await fake(t, {
    replies: [
      OVERLOADED_REPLY,
      openaiReply({ calls: [{ name: "lookup", arguments: { city: "Prague" } }] }),
      FINAL,
      openaiReply({ calls: [{ name: "lookup", arguments: { city: "Brno" } }] }),
    ],
  });
  const capture = spanCapture();
  const messages = logCapture(t);
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [tool({ ...lookup, requiresApproval: true })],
    providers: openaiAt(server.url),
    tracer: capture.tracer,
  });
  const tenant = "acme";
  const approved = await agent.run("weather in Prague", { tenant });
  await agent.approve(approved.runId, approved.pendingApprovals[0].callId, { tenant, actor: "ops" });
  await agent.get(approved.runId, { tenant });
  const abandoned = await agent.run("weather in Brno", { tenant });
  await agent.closeRun(abandoned.runId, { tenant, actor: "ops" });
  await assert.rejects(agent.resume("missing-run", { tenant }), RunNotFound);

  const spans = capture.spans();
  assert.deepEqual(
    new Set(spans.map((span) => span.name.split(" ")[0])),
    new Set(["invoke_agent", "chat", "execute_tool"]),
  );
  assert.deepEqual(
    spans.filter((span) => span.attributes["hawser_agents.tenant"] !== tenant).map((span) => span.name),
    [],
  );
  assert.deepEqual(
    new Set(messages.map((message) => message.event)),
    new Set(["model_retry", "run_stopped", "run_closed", "sdk_error"]),
  );
  assert.deepEqual(
    messages.filter((message) => message.tenant !== tenant),
    [],
  );
  assert.deepEqual(
    messages.filter((message) => message.event === "run_closed"),
    [{ event: "run_closed", level: "info", run_id: abandoned.runId, tenant }],
  );
});

test("span tree", async (t) => {
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "ask_child", arguments: { input: "go" } }] }),
      openaiReply({ text: "child done" }),
      openaiReply({ calls: [{ name: "handoff__target", arguments: {} }] }),
      openaiReply({ text: "target done" }),
    ],
  });
  const capture = spanCapture();
  const wiring = { model: "gpt-5.5", store: new InMemoryStore(), providers: openaiAt(server.url), tracer: capture.tracer };
  const child = new Agent({ name: "child", ...wiring });
  const target = new Agent({ name: "target", ...wiring });
  const root = new Agent({
    name: "root",
    ...wiring,
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    handoffs: [target],
    permissions: { allow: [{ tool: "ask_child" }, { tool: "handoff__target" }] },
  });
  const tenant = "acme";

  const result = await root.run("go", { tenant });

  assert.equal(result.output, "target done");
  const spans = capture.spans();
  const rootSpan = spans.find((span) => span.name === "invoke_agent root");
  assert.ok(rootSpan !== undefined);
  assert.equal(parentOf(rootSpan), undefined);
  for (const [tool, agent] of [
    ["ask_child", "child"],
    ["handoff__target", "target"],
  ] as const) {
    const execution = only(spans, `execute_tool ${tool}`);
    assert.equal(parentOf(execution), rootSpan.spanContext().spanId, tool);
    assert.equal(parentOf(only(spans, `invoke_agent ${agent}`)), execution.spanContext().spanId, agent);
  }
  assert.deepEqual(
    spans.filter((span) => span.attributes["hawser_agents.tenant"] !== tenant).map((span) => span.name),
    [],
  );
});

test("a child call span is named after the tool call that started it", async (t) => {
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "ask_second", arguments: { input: "go" } }] }),
      openaiReply({ text: "child done" }),
      openaiReply({ text: "root done" }),
    ],
  });
  const capture = spanCapture();
  const wiring = { model: "gpt-5.5", store: new InMemoryStore(), providers: openaiAt(server.url), tracer: capture.tracer };
  const child = new Agent({ name: "child", ...wiring });
  const root = new Agent({
    name: "root",
    ...wiring,
    tools: [
      child.asTool({ name: "ask_first", description: "d" }),
      child.asTool({ name: "ask_second", description: "d" }),
    ],
    permissions: { allow: [{ tool: "ask_first" }, { tool: "ask_second" }] },
  });

  await root.run("go");

  const spans = capture.spans();
  assert.deepEqual(
    named(spans, "execute_tool ").map((span) => span.name),
    ["execute_tool ask_second"],
  );
});

test("a child resumed from its journal is named after the tool call that started it", async (t) => {
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "ask_second", arguments: { input: "go" } }] }),
      openaiReply({ text: "child done" }),
      openaiReply({ text: "root done" }),
    ],
  });
  const capture = spanCapture();
  const store = new InMemoryStore();
  const wiring = { model: "gpt-5.5", store, providers: openaiAt(server.url), tracer: capture.tracer };
  const child = new Agent({ name: "child", ...wiring });
  const root = new Agent({
    name: "root",
    ...wiring,
    tools: [
      child.asTool({ name: "ask_first", description: "d" }),
      child.asTool({ name: "ask_second", description: "d" }),
    ],
    permissions: { allow: [{ tool: "ask_first" }, { tool: "ask_second" }] },
  });
  const controller = new AbortController();
  const childStarting = Promise.withResolvers<void>();
  const append = store.append.bind(store);
  store.append = async (tenant, runId, epoch, seq, entries, closes) => {
    if (entries.some((entry) => entry.includes('"type":"child_started"'))) {
      childStarting.resolve();
      await new Promise((resolve) => setTimeout(resolve, PENDING_APPEND_MS));
    }
    return append(tenant, runId, epoch, seq, entries, closes);
  };

  const running = root.run("go", { runId: "resumed-child", signal: controller.signal });
  await childStarting.promise;
  controller.abort();
  await assert.rejects(running);
  const resumed = await root.resume("resumed-child");

  assert.equal(resumed.status, "completed");
  assert.deepEqual(
    [...new Set(named(capture.spans(), "execute_tool ").map((span) => span.name))],
    ["execute_tool ask_second"],
  );
});

test("child content follows its own captureContent", async (t) => {
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "ask_child", arguments: { input: "go" } }] }),
      openaiReply({ text: "child done" }),
      openaiReply({ text: "root done" }),
    ],
  });
  const capture = spanCapture();
  const wiring = { model: "gpt-5.5", store: new InMemoryStore(), providers: openaiAt(server.url), tracer: capture.tracer };
  const child = new Agent({ name: "child", ...wiring, captureContent: false });
  const root = new Agent({
    name: "root",
    ...wiring,
    captureContent: true,
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    permissions: { allow: [{ tool: "ask_child" }] },
  });

  await root.run("go");

  const spans = capture.spans();
  const childId = only(spans, "invoke_agent child").spanContext().spanId;
  const contentOf = (span: ReadableSpan): boolean =>
    Object.keys(span.attributes).some((name) => name.endsWith(".messages") || name === "gen_ai.system_instructions");
  const chats = named(spans, "chat ");
  assert.deepEqual(
    chats.map((chat) => [parentOf(chat) === childId, contentOf(chat)]),
    [
      [false, true],
      [true, false],
      [false, true],
    ],
  );
  assert.equal(contentOf(only(spans, "invoke_agent child")), false);
});

test("global tracer noop without sdk", async (t) => {
  const server = await fake(t, { script: LOOKUP_STEP });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [lookup], providers: openaiAt(server.url) });

  const result = await agent.run("weather in Prague");

  assert.equal(result.status, "completed");
});

test("tracing does not change journal", async (t) => {
  const journals: (readonly string[] | undefined)[] = [];
  for (const options of [{}, { tracer: spanCapture().tracer, captureContent: true }]) {
    const server = await fake(t, { script: LOOKUP_STEP, rateLimitEvery: 2 });
    const store = new InMemoryStore();
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      tools: [lookup],
      store,
      providers: openaiAt(server.url),
      ...options,
    });

    const result = await agent.run("weather in Prague", { runId: "journal-equality" });

    assert.equal(result.status, "completed");
    journals.push((await store.load(DEFAULT_TENANT, result.runId))?.entries);
  }

  assert.ok(journals[0]?.some((entry) => entry.includes('"type":"model_failed"')));
  assert.deepEqual(journals[1], journals[0]);
});
