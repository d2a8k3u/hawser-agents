import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { SpanKind, SpanStatusCode } from "@opentelemetry/api";

import { Agent, type AgentOptions, type Permissions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import { StartError } from "../src/errors.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool, type Tool } from "../src/tool.ts";
import { SCRIPT_USAGE, type FakeProvider } from "./fake-provider.ts";
import { fake, journal, openaiAt, openaiToolContents, requestBody, type Call } from "./agent-helpers.ts";
import { logCapture, spanCapture } from "./telemetry.ts";

const NOT_PERMITTED = JSON.stringify({ error: "Tool call not permitted" });
const ONLY_A_IS_ONE = { properties: { a: { enum: [1] } }, required: ["a"] };
const ONLY_A_IS_TWO = { properties: { a: { enum: [2] } }, required: ["a"] };

type CountedTool = { readonly tool: Tool; readonly received: JsonObject[] };

function counted(name: string, requiresApproval = false): CountedTool {
  const received: JsonObject[] = [];
  return {
    received,
    tool: tool({
      name,
      description: name,
      requiresApproval,
      execute: async (args) => {
        received.push(args);
        return "ok";
      },
    }),
  };
}

async function oneStep(t: TestContext, calls: readonly Call[]): Promise<FakeProvider> {
  return fake(t, { script: { steps: [calls], final: "done", usage: SCRIPT_USAGE } });
}

function agentAt(server: FakeProvider, options: Partial<AgentOptions>): Agent {
  return new Agent({ name: "assistant", model: "gpt-5.5", providers: openaiAt(server.url), ...options });
}

async function entriesOf(store: InMemoryStore, runId: string, type: string): Promise<JsonObject[]> {
  return (await journal(store, runId)).filter((entry) => entry.type === type);
}

function offeredTools(server: FakeProvider, request: number): string[] {
  const tools = (requestBody(server.requests[request]).tools ?? []) as readonly { function: { name: string } }[];
  return tools.map((offered) => offered.function.name);
}

type DenialCase = { readonly name: string; readonly permissions: Permissions; readonly rule: string | undefined };

const DENIALS: readonly DenialCase[] = [
  { name: "exact allow miss", permissions: { allow: [{ tool: "echo" }] }, rule: undefined },
  { name: "deny exact", permissions: { allow: [{ tool: "add" }], deny: [{ tool: "echo" }, { tool: "add" }] }, rule: "deny[1]" },
  {
    name: "deny args match",
    permissions: { allow: [{ tool: "add" }], deny: [{ tool: "add", args: ONLY_A_IS_ONE }] },
    rule: "deny[0]",
  },
  { name: "deny over allow", permissions: { allow: [{ tool: "add" }], deny: [{ tool: "add" }] }, rule: "deny[0]" },
];

test("denied call never runs tool", async (t) => {
  for (const { name, permissions, rule } of DENIALS) {
    const server = await oneStep(t, [{ name: "add", arguments: { a: 1 } }]);
    const add = counted("add");
    const store = new InMemoryStore();
    const capture = spanCapture();
    const messages = logCapture(t);
    const agent = agentAt(server, {
      tools: [add.tool, counted("echo").tool],
      permissions,
      store,
      tracer: capture.tracer,
    });

    const result = await agent.run("add one", { tenant: "acme" });

    assert.equal(add.received.length, 0, name);
    const loaded = await store.load("acme", result.runId);
    const denied = (loaded?.entries ?? []).map((entry) => JSON.parse(entry) as JsonObject);
    const decision = denied.find((entry) => entry.type === "tool_denied");
    assert.equal(decision?.rule, rule, name);
    const spans = capture.spans();
    const invoke = spans.find((span) => span.name.startsWith("invoke_agent "));
    const toolSpans = spans.filter((span) => span.name.startsWith("execute_tool "));
    assert.equal(toolSpans.length, 1, name);
    const [toolSpan] = toolSpans;
    assert.equal(toolSpan.name, "execute_tool add", name);
    assert.equal(toolSpan.kind, SpanKind.INTERNAL, name);
    assert.equal(toolSpan.parentSpanContext?.spanId, invoke?.spanContext().spanId, name);
    assert.equal(toolSpan.status.code, SpanStatusCode.ERROR, name);
    assert.deepEqual(toolSpan.duration, [0, 0], name);
    assert.deepEqual(
      toolSpan.attributes,
      {
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": "add",
        "gen_ai.tool.call.id": decision?.call_id,
        "hawser_agents.tenant": "acme",
        "error.type": "tool_denied",
        ...(rule === undefined ? {} : { "hawser_agents.permission.rule": rule }),
      },
      name,
    );
    assert.deepEqual(
      messages.filter((message) => message.event === "tool_denied"),
      [
        {
          event: "tool_denied",
          level: "warn",
          run_id: result.runId,
          seq: decision?.seq,
          tool: "add",
          ...(rule === undefined ? {} : { rule }),
          tenant: "acme",
        },
      ],
      name,
    );
  }
});

test("denied error reaches model and run completes", async (t) => {
  const server = await oneStep(t, [{ name: "add", arguments: { a: 1 } }]);
  const agent = agentAt(server, { tools: [counted("add").tool], permissions: { deny: [{ tool: "add" }] } });

  const result = await agent.run("add one");

  assert.equal(result.status, "completed");
  assert.equal(result.output, "done");
  assert.deepEqual(openaiToolContents(server.requests[1]), [NOT_PERMITTED]);
});

test("args constraint allows matching call", async (t) => {
  const server = await oneStep(t, [
    { name: "add", arguments: { a: 2 } },
    { name: "add", arguments: { a: 3 } },
  ]);
  const add = counted("add");
  const store = new InMemoryStore();
  const agent = agentAt(server, {
    tools: [add.tool],
    permissions: { allow: [{ tool: "add", args: ONLY_A_IS_TWO }] },
    store,
  });

  const result = await agent.run("add two and three");

  assert.deepEqual(add.received, [{ a: 2 }]);
  assert.equal((await entriesOf(store, result.runId, "tool_denied")).length, 1);
});

test("ungranted requires approval denied without pause", async (t) => {
  const cases = [
    { name: "ungranted", permissions: { allow: [] }, status: "completed", pending: 0 },
    { name: "granted", permissions: { allow: [{ tool: "guarded" }] }, status: "suspended", pending: 1 },
  ];
  for (const { name, permissions, status, pending } of cases) {
    const server = await oneStep(t, [{ name: "guarded", arguments: {} }]);
    const guarded = counted("guarded", true);
    const agent = agentAt(server, { tools: [guarded.tool], permissions });

    const result = await agent.run("clean up");

    assert.equal(result.status, status, name);
    assert.equal(result.pendingApprovals.length, pending, name);
    assert.equal(guarded.received.length, 0, name);
  }
});

test("resume uses journaled grants", async (t) => {
  const server = await oneStep(t, [{ name: "guarded", arguments: {} }]);
  const store = new InMemoryStore();
  const granted = counted("guarded", true);
  const suspended = await agentAt(server, {
    tools: [granted.tool],
    permissions: { allow: [{ tool: "guarded" }] },
    store,
  }).run("clean up");
  const resumer = counted("guarded", true);
  const revoked = agentAt(server, { tools: [resumer.tool], permissions: { allow: [] }, store });

  const result = await revoked.approve(suspended.runId, suspended.pendingApprovals[0].callId);

  assert.equal(result.status, "completed");
  assert.equal(resumer.received.length, 1);
  assert.deepEqual(await entriesOf(store, suspended.runId, "tool_denied"), []);
  const [started] = await entriesOf(store, suspended.runId, "run_started");
  assert.deepEqual((started.agent as JsonObject).permissions, { allow: [{ tool: "guarded" }], deny: [] });
});

test("offered tools only in request", async (t) => {
  const server = await oneStep(t, []);
  const agent = agentAt(server, {
    tools: [counted("add").tool, counted("echo").tool],
    permissions: { allow: [{ tool: "echo" }] },
  });

  await agent.run("hello");

  assert.deepEqual(offeredTools(server, 0), ["echo"]);
});

test("deny target missing is StartError", async (t) => {
  const server = await oneStep(t, []);
  const store = new InMemoryStore();
  const agent = agentAt(server, {
    tools: [counted("add").tool],
    permissions: { deny: [{ tool: "removed" }] },
    store,
  });

  await assert.rejects(agent.run("hello", { runId: "denied-start" }), StartError);

  assert.equal(await store.load(DEFAULT_TENANT, "denied-start"), undefined);
  assert.equal(server.requests.length, 0);
});

test("no permissions keeps unpermissioned behaviour", async (t) => {
  const server = await oneStep(t, [{ name: "add", arguments: { a: 1 } }]);
  const add = counted("add");
  const store = new InMemoryStore();
  const agent = agentAt(server, { tools: [add.tool, counted("echo").tool], store });

  const result = await agent.run("add one");

  assert.deepEqual(add.received, [{ a: 1 }]);
  assert.deepEqual(offeredTools(server, 0), ["add", "echo"]);
  const [started] = await entriesOf(store, result.runId, "run_started");
  assert.equal(Object.hasOwn(started.agent as JsonObject, "permissions"), false);
});
