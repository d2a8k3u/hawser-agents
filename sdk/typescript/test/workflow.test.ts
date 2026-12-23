import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";

import {
  Agent,
  AgentMismatch,
  InMemoryStore,
  InvalidWorkflow,
  McpHttp,
  Memory,
  RunCancelled,
  StartError,
  Workflow,
  agentStep,
  branch,
  forEach,
  parallel,
  tool,
  toolStep,
  whenCase,
  type ToolContext,
} from "../src/index.ts";
import type { AgentOptions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import type { Tool } from "../src/tool.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import type { FakeProvider } from "./fake-provider.ts";
import { entriesOfType, fake, journal, openaiAt, openaiReply, requestBody } from "./agent-helpers.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { ExactMemory } from "./memory-port.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { logCapture, spanCapture } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const DRAFT = "a draft";
const RUN_ID = "wf-run";
const WORKFLOW_STEP = "hawser_agents.workflow.step";
const TENANT_ATTRIBUTE = "hawser_agents.tenant";
const FAN_OUT_ITEMS = 20;
const FAN_OUT_RUNS = 20;
const FAN_OUT_CAP = 3;
const FAILING_ITEM = 2;
const SLOW_ITEM_MS = 200;
const SECRET = "wf-secret-93ab";
const ABORTED_ITEMS = 3;
const SOCKS_PROXY = "socks5://127.0.0.1:9";
const UNSUPPORTED_HTTPS_PROXY = "HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://";
const TOOL_ONLY_WORKFLOW_FILE = [
  "schema_version: 2",
  "workflows:",
  "  flow:",
  "    steps:",
  "      - kind: tool",
  "        id: loud",
  "        tool: shout",
  "        input: /input",
  "",
].join("\n");

async function drafting(t: TestContext, drafts = 1): Promise<FakeProvider> {
  return fake(t, { replies: Array.from({ length: drafts }, () => openaiReply({ text: DRAFT })) });
}

function writer(server: FakeProvider, options: Partial<AgentOptions> = {}): Agent {
  return new Agent({
    name: "writer",
    model: "gpt-5.5",
    instructions: "You write drafts.",
    providers: openaiAt(server.url),
    ...options,
  });
}

function lastUserText(server: FakeProvider, index: number): unknown {
  const messages = requestBody(server.requests[index]).messages as readonly JsonObject[];
  return messages.at(-1)?.content;
}

function parsed(output: string | undefined): unknown {
  assert.ok(output !== undefined, "run has no output");
  return JSON.parse(output);
}

const shout = tool({
  name: "shout",
  description: "Upper-case a text",
  execute: async ({ text }) => String(text).toUpperCase(),
});

const pay = tool({
  name: "pay",
  description: "Pay an amount",
  requiresApproval: true,
  execute: async ({ amount }) => `paid ${String(amount)}`,
});

test("sequence passes outputs", async (t) => {
  const server = await drafting(t);
  const flow = new Workflow({
    name: "flow",
    steps: [
      agentStep("draft", writer(server), { input: "/input/topic", output: "/draft/text" }),
      toolStep("loud", shout, { input: "/draft" }),
    ],
  });

  const result = await flow.run({ topic: "rust" }, { runId: RUN_ID });

  assert.equal(lastUserText(server, 0), "rust");
  assert.equal(result.status, "completed");
  assert.equal(parsed(result.output), DRAFT.toUpperCase());
});

function underSocksProxy(t: TestContext): void {
  clearProxyEnv();
  process.env.HTTPS_PROXY = SOCKS_PROXY;
  t.after(clearProxyEnv);
}

test("tool-only workflow runs under an unsupported env proxy", async (t) => {
  underSocksProxy(t);

  const flow = new Workflow({ name: "flow", steps: [toolStep("loud", shout, { input: "/input" })] });
  const result = await flow.run({ text: "rust" }, { runId: RUN_ID });

  assert.equal(result.status, "completed");
  assert.equal(parsed(result.output), "RUST");
});

const PROVIDER_BUILDING_WORKFLOWS: readonly (readonly [string, (t: TestContext) => Workflow])[] = [
  [
    "agent step",
    () => new Workflow({ name: "flow", steps: [agentStep("draft", new Agent({ name: "writer", model: "gpt-5.5" }))] }),
  ],
  [
    "fromFile",
    (t) => {
      const path = join(temporaryDirectory(t), "agents.yaml");
      writeFileSync(path, TOOL_ONLY_WORKFLOW_FILE);
      return Workflow.fromFile(path, { workflow: "flow", tools: [shout] });
    },
  ],
];

for (const [name, build] of PROVIDER_BUILDING_WORKFLOWS) {
  test(`workflow with ${name} refuses an unsupported env proxy`, (t) => {
    underSocksProxy(t);

    assert.throws(
      () => build(t),
      (error: unknown) => error instanceof StartError && error.message === UNSUPPORTED_HTTPS_PROXY,
    );
  });
}

test("workflow secret masked in the journal", async () => {
  const store = new InMemoryStore();
  const echo = tool({ name: "echo", description: "Echo a text", execute: async ({ text }) => text });
  const flow = new Workflow({
    name: "flow",
    steps: [toolStep("echo", echo, { input: "/input" })],
    store,
    secrets: { token: SECRET },
  });

  await flow.run({ text: SECRET }, { runId: RUN_ID });

  assert.ok((await journal(store, RUN_ID)).every((entry) => !JSON.stringify(entry).includes(SECRET)));
});

for (const { probe, taken, called } of [
  { probe: "go", taken: 0, called: ["first"] },
  { probe: 7, taken: "default", called: ["fallback"] },
]) {
  test(`branch first match (${JSON.stringify(probe)})`, async () => {
    const store = new InMemoryStore();
    const seen: string[] = [];
    const mark = tool({
      name: "mark",
      description: "Mark a step",
      execute: async ({ name }) => {
        seen.push(String(name));
        return name;
      },
    });
    const flow = new Workflow({
      name: "flow",
      steps: [
        branch("route", {
          cases: [
            whenCase({ type: "string" }, [toolStep("first", mark, { input: "/input/first" })], { at: "/input/probe" }),
            whenCase({ enum: ["go"] }, [toolStep("second", mark, { input: "/input/second" })], { at: "/input/probe" }),
          ],
          default: [toolStep("fallback", mark, { input: "/input/fallback" })],
        }),
      ],
      store,
    });

    await flow.run(
      { probe, first: { name: "first" }, second: { name: "second" }, fallback: { name: "fallback" } },
      { runId: RUN_ID },
    );

    assert.deepEqual(seen, called);
    assert.deepEqual(
      entriesOfType(await journal(store, RUN_ID), "branch_taken").map((entry) => entry.case),
      [taken],
    );
  });
}

test("parallel respects maxConcurrency", async () => {
  const inFlight = new Map<string, number>();
  const peaks = new Map<string, number>();
  const work = tool({
    name: "work",
    description: "Work on an item",
    execute: async ({ n }, { runId }: ToolContext) => {
      const running = (inFlight.get(runId) ?? 0) + 1;
      inFlight.set(runId, running);
      peaks.set(runId, Math.max(peaks.get(runId) ?? 0, running));
      await sleep((FAN_OUT_ITEMS - Number(n)) / 2);
      inFlight.set(runId, (inFlight.get(runId) ?? 0) - 1);
      return n;
    },
  });
  const flow = new Workflow({
    name: "flow",
    steps: [forEach("each", "/input/items", toolStep("work", work, { input: "/item" }))],
    maxConcurrency: FAN_OUT_CAP,
  });
  const items = Array.from({ length: FAN_OUT_ITEMS }, (_, n) => ({ n }));

  const results = await Promise.all(
    Array.from({ length: FAN_OUT_RUNS }, (_, index) => flow.run({ items }, { runId: `fan-${index}` })),
  );

  const fanIn = Array.from({ length: FAN_OUT_ITEMS }, (_, n) => n);
  assert.deepEqual(
    results.map((result) => parsed(result.output)),
    Array.from({ length: FAN_OUT_RUNS }, () => fanIn),
  );
  assert.deepEqual([...peaks.values()], Array.from({ length: FAN_OUT_RUNS }, () => FAN_OUT_CAP));
});

function failingWork(events: string[]): Tool {
  return tool({
    name: "work",
    description: "Work on an item",
    execute: async ({ n }) => {
      events.push(`start ${String(n)}`);
      if (n === FAILING_ITEM) {
        events.push("fail");
        throw new Error("item failed");
      }
      await sleep(SLOW_ITEM_MS);
      events.push(`done ${String(n)}`);
      return n;
    },
  });
}

function fanOut(work: Tool, onFailure: "fail_fast" | "collect", store: Store): Workflow {
  return new Workflow({
    name: "flow",
    steps: [forEach("each", "/input/items", toolStep("work", work, { input: "/item" }))],
    maxConcurrency: FAN_OUT_CAP,
    onFailure,
    store,
  });
}

test("failFast stops siblings", async () => {
  const store = new InMemoryStore();
  const events: string[] = [];

  const result = await fanOut(failingWork(events), "fail_fast", store).run(
    { items: Array.from({ length: 6 }, (_, n) => ({ n })) },
    { runId: RUN_ID },
  );

  assert.deepEqual([result.status, result.reason], ["stopped", "step_failed"]);
  assert.deepEqual(events.slice(events.indexOf("fail") + 1), []);
  assert.equal(entriesOfType(await journal(store, RUN_ID), "run_stopped")[0].step, "work");
});

test("collect keeps going", async () => {
  const result = await fanOut(failingWork([]), "collect", new InMemoryStore()).run(
    { items: Array.from({ length: 4 }, (_, n) => ({ n })) },
    { runId: RUN_ID },
  );

  assert.equal(result.status, "completed");
  assert.deepEqual(parsed(result.output), [{ ok: 0 }, { ok: 1 }, { error: { code: "tool_error" } }, { ok: 3 }]);
});

test("invalid definition", async () => {
  const store = new InMemoryStore();
  const flow = new Workflow({ name: "flow", steps: [agentStep("draft", "nobody")], store });

  await assert.rejects(flow.run({}, { runId: RUN_ID }), (error: unknown) => {
    assert.ok(error instanceof InvalidWorkflow);
    assert.equal(error.path, "workflow.steps[0].agent");
    assert.match(error.message, /must name an agents entry/);
    return true;
  });
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
});

test("MCP tool step without grant", async (t) => {
  const server = await FakeMcpHttp.start({ tools: [textTool("search")] });
  t.after(() => server.close());
  const flow = new Workflow({
    name: "flow",
    steps: [parallel("fan", [toolStep("search", "docs__search", { input: "/input" })])],
    onFailure: "collect",
    mcp: [McpHttp({ name: "docs", url: server.url })],
  });
  t.after(() => flow.close());

  const result = await flow.run({ q: "x" }, { runId: RUN_ID });

  assert.deepEqual(parsed(result.output), [{ error: { code: "tool_denied" } }]);
  assert.deepEqual(
    server.records.filter((record) => record.method === "tools/call"),
    [],
  );
});

test("tool step approval", async () => {
  const flow = new Workflow({ name: "flow", steps: [toolStep("pay", pay, { input: "/input" })] });

  const suspended = await flow.run({ amount: 5 }, { runId: RUN_ID });
  const approved = await flow.approve(RUN_ID, "pay");

  assert.equal(suspended.status, "suspended");
  assert.deepEqual(
    suspended.pendingApprovals.map((pending) => pending.callId),
    ["pay"],
  );
  assert.equal(approved.status, "completed");
  assert.equal(parsed(approved.output), "paid 5");
});

test("definition change affects new runs only", async () => {
  const store = new InMemoryStore();
  const noted: string[] = [];
  const note = tool({
    name: "note",
    description: "Note a payment",
    execute: async (_args, { runId }: ToolContext) => {
      noted.push(runId);
      return "noted";
    },
  });
  const first = new Workflow({ name: "flow", steps: [toolStep("pay", pay, { input: "/input" })], store });
  await first.run({ amount: 5 }, { runId: RUN_ID });
  const changed = new Workflow({
    name: "flow",
    steps: [toolStep("pay", pay, { input: "/input" }), toolStep("note", note, { input: "/input" })],
    store,
  });

  const resumed = await changed.approve(RUN_ID, "pay");
  await changed.run({ amount: 7 }, { runId: "new-run" });
  const renewed = await changed.approve("new-run", "pay");

  assert.equal(parsed(resumed.output), "paid 5");
  assert.equal(parsed(renewed.output), "noted");
  assert.deepEqual(noted, ["new-run"]);
});

test("resume refused when the workflow lacks a journaled tool", async () => {
  const store = new InMemoryStore();
  await new Workflow({ name: "flow", steps: [toolStep("pay", pay, { input: "/input" })], store }).run(
    { amount: 5 },
    { runId: RUN_ID },
  );
  const without = new Workflow({ name: "flow", steps: [toolStep("loud", shout, { input: "/input" })], store });

  await assert.rejects(without.approve(RUN_ID, "pay"), AgentMismatch);
});

test("step agent with memory refuses a run without tenant", async (t) => {
  const store = new InMemoryStore();
  const server = await drafting(t);
  const memory = new Memory({ name: "notes", adapter: new ExactMemory(), embed: async (texts) => texts.map(() => [1, 0]) });
  const flow = new Workflow({ name: "flow", steps: [agentStep("draft", writer(server, { memory }))], store });

  await assert.rejects(flow.run("write", { runId: RUN_ID }), (error: unknown) => {
    assert.ok(error instanceof StartError);
    assert.match(error.message, /memory_requires_tenant: agents\.writer\.memory needs a tenant/);
    return true;
  });
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
});

test("two tools under one name refused", () => {
  const twin = tool({ name: "shout", description: "Another shout", execute: async () => "twin" });

  assert.throws(
    () =>
      new Workflow({
        name: "flow",
        steps: [toolStep("a", shout, { input: "/input" }), toolStep("b", twin, { input: "/input" })],
      }),
    (error: unknown) => error instanceof StartError && /tool name 'shout' names two different tools/.test(error.message),
  );
});

test("agent step child linked", async (t) => {
  const store = new InMemoryStore();
  const server = await drafting(t);
  const flow = new Workflow({ name: "flow", steps: [agentStep("draft", writer(server, { store }))], store });

  const result = await flow.run("write", { runId: RUN_ID });

  assert.equal(result.children.length, 1);
  const [child] = result.children;
  assert.deepEqual([child.mode, child.status], ["step", "completed"]);
  assert.deepEqual((await store.load(DEFAULT_TENANT, child.runId))?.parent, { runId: RUN_ID, effect: child.effect });
  assert.deepEqual(await flow.treeRunIds(RUN_ID), [RUN_ID, child.runId]);
  assert.equal(parsed(result.output), DRAFT);
});

function spanNamed(spans: readonly ReadableSpan[], name: string): ReadableSpan {
  const matching = spans.filter((span) => span.name === name);
  assert.equal(matching.length, 1, name);
  return matching[0];
}

test("span + log", async (t) => {
  const server = await drafting(t);
  const capture = spanCapture();
  const logs = logCapture(t);
  const broken = tool({
    name: "broken",
    description: "Always fails",
    execute: async () => {
      throw new Error("broken");
    },
  });
  const flow = new Workflow({
    name: "flow",
    steps: [
      agentStep("draft", writer(server, { tracer: capture.tracer }), { output: "/draft/text" }),
      toolStep("loud", broken, { input: "/draft" }),
    ],
    tracer: capture.tracer,
    captureContent: true,
  });

  const result = await flow.run("write", { runId: RUN_ID, tenant: "acme" });

  const spans = capture.spans();
  const root = spanNamed(spans, "invoke_workflow flow");
  const draftStep = spanNamed(spans, "execute_tool writer");
  const loudStep = spanNamed(spans, "execute_tool broken");
  const child = spanNamed(spans, "invoke_agent writer");
  assert.equal(result.reason, "step_failed");
  assert.equal(root.parentSpanContext?.spanId, undefined);
  assert.deepEqual(
    [draftStep, loudStep].map((span) => span.parentSpanContext?.spanId),
    [root.spanContext().spanId, root.spanContext().spanId],
  );
  assert.equal(child.parentSpanContext?.spanId, draftStep.spanContext().spanId);
  assert.deepEqual(
    [draftStep, loudStep].map((span) => span.attributes[WORKFLOW_STEP]),
    ["draft", "loud"],
  );
  assert.deepEqual(new Set(spans.map((span) => span.attributes[TENANT_ATTRIBUTE])), new Set(["acme"]));
  assert.deepEqual(
    logs.filter((message) => message.event === "step_failed").map(({ level, run_id, tenant, step }) => ({ level, run_id, tenant, step })),
    [{ level: "info", run_id: RUN_ID, tenant: "acme", step: "loud" }],
  );
});

test("abort mid fan-out", async () => {
  const store = new InMemoryStore();
  const controller = new AbortController();
  let blocking = true;
  let started = 0;
  let aborted = 0;
  const work = tool({
    name: "work",
    description: "Work on an item",
    execute: async ({ n }, { signal }: ToolContext) => {
      if (!blocking) {
        return n;
      }
      started += 1;
      if (started === ABORTED_ITEMS) {
        controller.abort();
      }
      await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      aborted += 1;
      return n;
    },
  });
  const flow = new Workflow({
    name: "flow",
    steps: [forEach("each", "/input/items", toolStep("work", work, { input: "/item" }))],
    maxConcurrency: ABORTED_ITEMS,
    store,
  });
  const items = Array.from({ length: ABORTED_ITEMS }, (_, n) => ({ n }));

  await assert.rejects(
    flow.run({ items }, { runId: RUN_ID, signal: controller.signal }),
    (error: unknown) => error instanceof RunCancelled && error.runId === RUN_ID,
  );
  blocking = false;
  const resumed = await flow.resume(RUN_ID);

  assert.equal(aborted, ABORTED_ITEMS);
  assert.equal(resumed.status, "completed");
  assert.deepEqual(parsed(resumed.output), [0, 1, 2]);
});
