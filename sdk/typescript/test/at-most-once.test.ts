import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as nextTurn } from "node:timers/promises";

import {
  Agent,
  CoreDefect,
  InMemoryStore,
  McpHttp,
  Workflow,
  tool,
  toolStep,
  type McpToolSettings,
  type Tool,
} from "../src/index.ts";
import type { AgentOptions } from "../src/agent.ts";
import { CoreRun, type CoreInput, type Doc, type Effect, type JsonObject } from "../src/core.ts";
import { McpServers, type McpOutcome } from "../src/mcp.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import { entriesOfType, fake, journal, openaiAt, openaiToolContents } from "./agent-helpers.ts";
import { FakeMcpHttp, textTool, type Script as McpScript } from "./fake-mcp.ts";
import { SCRIPT_USAGE, type FakeProvider, type Script } from "./fake-provider.ts";
import { until } from "./observing.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { logCapture, spanCapture } from "./telemetry.ts";

clearProxyEnv();

const RUN_ID = "at-most-once-run";
const SERVER = "docs";
const TOOLS_CALL = "tools/call";
const TOOL_INTERRUPTED = "tool_interrupted";
const MCP_RETRIED = "mcp_retried";
const DONE_TEXT = "Done.";
const ACCOUNT = { account: "canary-account-41d8" };
const PAY_CALL_ID = "call_0_0";
const INTERRUPTED = JSON.stringify({
  error:
    "Tool call interrupted: the run stopped before its result was recorded. " +
    "This tool runs at most once, so it was not run again and may or may not have taken effect.",
});
const PAY: Script = { steps: [[{ name: "pay", arguments: ACCOUNT }]], final: DONE_TEXT, usage: SCRIPT_USAGE };
const PAY_AND_NOTE: Script = {
  steps: [
    [
      { name: "pay", arguments: ACCOUNT },
      { name: "note", arguments: ACCOUNT },
    ],
  ],
  final: DONE_TEXT,
  usage: SCRIPT_USAGE,
};
const SEARCH: Script = {
  steps: [[{ name: "docs__search", arguments: { q: "oslo" } }]],
  final: DONE_TEXT,
  usage: SCRIPT_USAGE,
};
const SEARCH_AT_MOST_ONCE = { search: { atMostOnce: true } };
const APPROVED = { requiresApproval: true };
const APPROVED_AT_MOST_ONCE = { requiresApproval: true, atMostOnce: true };
const APPROVED_IDEMPOTENT = { requiresApproval: true, idempotent: true };
const ALLOW_DOCS = { allow: [{ tool: "docs/*" }] };

class WriteRecordingStore extends InMemoryStore {
  readonly writes: string[][] = [];

  override async create(...args: Parameters<Store["create"]>): Promise<number> {
    const epoch = await super.create(...args);
    this.writes.push(typesOf(args[2]));
    return epoch;
  }

  override async append(...args: Parameters<Store["append"]>): Promise<void> {
    await super.append(...args);
    this.writes.push(typesOf(args[4]));
  }
}

function typesOf(entries: readonly string[]): string[] {
  return entries.map((entry) => (JSON.parse(entry) as { readonly type: string }).type);
}

function accountTool(name: string, atMostOnce: boolean, keys: string[] = []): Tool {
  return tool({
    name,
    description: name,
    atMostOnce,
    execute: async (_args, ctx) => {
      keys.push(ctx.idempotencyKey);
      return `${name} done`;
    },
  });
}

function agentWith(provider: FakeProvider, store: Store, options: Partial<AgentOptions>): Agent {
  return new Agent({ name: "assistant", model: "gpt-5.5", store, providers: openaiAt(provider.url), ...options });
}

async function finishedJournal(store: Store): Promise<Journal> {
  const finished = await store.load(DEFAULT_TENANT, RUN_ID);
  assert.ok(finished !== undefined, `run ${RUN_ID} has no journal`);
  return finished;
}

async function seed<S extends Store>(store: S, { entries, journalVersion }: Journal, length: number): Promise<S> {
  await store.create(DEFAULT_TENANT, RUN_ID, entries.slice(0, length), journalVersion, false, undefined);
  return store;
}

async function crashedInTools<S extends Store>(store: S, finished: Journal): Promise<S> {
  return seed(store, finished, typesOf(finished.entries).lastIndexOf("tool_called") + 1);
}

async function agentJournal(t: TestContext, script: Script, tools: readonly Tool[]): Promise<Journal> {
  const store = new InMemoryStore();
  await agentWith(await fake(t, { script }), store, { tools }).run("Pay it.", { runId: RUN_ID });
  return finishedJournal(store);
}

async function fakeMcp(t: TestContext, script: McpScript, port?: number): Promise<FakeMcpHttp> {
  const server = await FakeMcpHttp.start(script, port);
  t.after(() => server.close());
  return server;
}

function toolCallsReceived(server: FakeMcpHttp): number {
  return server.records.filter((record) => record.method === TOOLS_CALL).length;
}

test("crashed call is reported interrupted and never rerun", async (t) => {
  const finished = await agentJournal(t, PAY, [accountTool("pay", true)]);
  const store = await crashedInTools(new InMemoryStore(), finished);
  const provider = await fake(t, { script: PAY });
  const keys: string[] = [];
  const logs = logCapture(t);
  const capture = spanCapture();

  const resumed = await agentWith(provider, store, {
    tools: [accountTool("pay", true, keys)],
    tracer: capture.tracer,
  }).resume(RUN_ID);

  assert.deepEqual(keys, []);
  assert.deepEqual(provider.requests.map(openaiToolContents), [[INTERRUPTED]]);
  assert.deepEqual([resumed.status, resumed.output], ["completed", DONE_TEXT]);
  assert.deepEqual(
    logs.filter((logged) => logged.event === TOOL_INTERRUPTED),
    [{ event: TOOL_INTERRUPTED, level: "warn", run_id: RUN_ID, call_id: PAY_CALL_ID, tool: "pay" }],
  );
  assert.equal(JSON.stringify(logs).includes(ACCOUNT.account), false);
  assert.deepEqual(
    capture.spans().filter((span) => span.name.startsWith("execute_tool")),
    [],
  );
});

test("every journal prefix invokes at most once", async (t) => {
  const finished = await agentJournal(t, PAY, [accountTool("pay", true)]);
  const provider = await fake(t, { script: PAY });
  const invocations: [string, number][] = [];

  for (const [index, lastType] of typesOf(finished.entries).entries()) {
    const keys: string[] = [];
    const store = await seed(new InMemoryStore(), finished, index + 1);

    const resumed = await agentWith(provider, store, { tools: [accountTool("pay", true, keys)] }).resume(RUN_ID);

    assert.equal(resumed.status, "completed", `prefix ending at ${lastType}`);
    invocations.push([lastType, keys.length]);
  }

  assert.deepEqual(invocations, [
    ["run_started", 1],
    ["model_called", 1],
    ["model_responded", 1],
    ["tool_called", 0],
    ["tool_returned", 0],
    ["model_called", 0],
    ["model_responded", 0],
    ["run_completed", 0],
  ]);
});

test("parallel default tool still reruns", async (t) => {
  const crashedKeys: string[] = [];
  const finished = await agentJournal(t, PAY_AND_NOTE, [
    accountTool("pay", true),
    accountTool("note", false, crashedKeys),
  ]);
  const store = await crashedInTools(new InMemoryStore(), finished);
  const provider = await fake(t, { script: PAY_AND_NOTE });
  const paid: string[] = [];
  const noted: string[] = [];

  const resumed = await agentWith(provider, store, {
    tools: [accountTool("pay", true, paid), accountTool("note", false, noted)],
  }).resume(RUN_ID);

  assert.equal(resumed.status, "completed");
  assert.deepEqual(paid, []);
  assert.equal(noted.length, 1);
  assert.deepEqual(noted, crashedKeys);
  assert.deepEqual(provider.requests.map(openaiToolContents), [[INTERRUPTED, "note done"]]);
});

test("live run writes as often as a default run", async (t) => {
  const liveRun = async (atMostOnce: boolean) => {
    const store = new WriteRecordingStore();
    const keys: string[] = [];
    const tools = [accountTool("pay", atMostOnce, keys)];
    await agentWith(await fake(t, { script: PAY }), store, { tools }).run("Pay it.", { runId: RUN_ID });
    return { writes: store.writes, invocations: keys.length };
  };

  const marked = await liveRun(true);

  assert.deepEqual(marked, await liveRun(false));
  assert.equal(marked.invocations, 1);
});

test("resume appends once per interrupted call", async (t) => {
  const tools = [accountTool("pay", true), accountTool("note", true)];
  const finished = await agentJournal(t, PAY_AND_NOTE, tools);
  const store = await crashedInTools(new WriteRecordingStore(), finished);

  await agentWith(await fake(t, { script: PAY_AND_NOTE }), store, { tools }).resume(RUN_ID);

  assert.deepEqual(store.writes.slice(1), [
    ["tool_returned"],
    ["tool_returned", "model_called"],
    ["model_responded", "run_completed"],
  ]);
});

test("interrupted workflow tool step fails the step", async () => {
  const payment = (store: Store, keys: string[]): Workflow =>
    new Workflow({ name: "flow", steps: [toolStep("pay", accountTool("pay", true, keys), { input: "/input" })], store });
  const uncut = new InMemoryStore();
  await payment(uncut, []).run(ACCOUNT, { runId: RUN_ID });
  const store = await crashedInTools(new InMemoryStore(), await finishedJournal(uncut));
  const keys: string[] = [];

  const resumed = await payment(store, keys).resume(RUN_ID);

  assert.deepEqual([resumed.status, resumed.reason], ["stopped", "step_failed"]);
  assert.deepEqual(keys, []);
});

test("mcp at-most-once call is never resent on resume", async (t) => {
  const server = await fakeMcp(t, { tools: [textTool("search")] });
  const provider = await fake(t, { script: SEARCH });
  const searching = (store: Store): Agent => {
    const agent = agentWith(provider, store, {
      mcp: [McpHttp({ name: SERVER, url: server.url, tools: SEARCH_AT_MOST_ONCE })],
      permissions: ALLOW_DOCS,
    });
    t.after(() => agent.close());
    return agent;
  };
  const uncut = new InMemoryStore();
  await searching(uncut).run("Find it.", { runId: RUN_ID });
  const store = await crashedInTools(new InMemoryStore(), await finishedJournal(uncut));
  const callsBeforeResume = toolCallsReceived(server);

  const resumed = await searching(store).resume(RUN_ID);

  assert.equal(callsBeforeResume, 1);
  assert.equal(toolCallsReceived(server), callsBeforeResume);
  assert.deepEqual(openaiToolContents(provider.requests[provider.requests.length - 1]), [INTERRUPTED]);
  assert.deepEqual([resumed.status, resumed.output], ["completed", DONE_TEXT]);
});

function atMostOnceServers(t: TestContext, url: string): McpServers {
  const servers = new McpServers([McpHttp({ name: SERVER, url, tools: SEARCH_AT_MOST_ONCE })]);
  t.after(() => servers.close());
  return servers;
}

function search(servers: McpServers): Promise<McpOutcome> {
  const route = { server: SERVER, tool: "search", headers: { "Mcp-Method": TOOLS_CALL, "Mcp-Name": "search" } };
  return servers.call(route, {}, DEFAULT_TENANT, {}, new AbortController().signal);
}

test("mcp at-most-once call cut after the request is not resent", async (t) => {
  const server = await fakeMcp(t, { tools: [textTool("search")], faults: { search: "drop_once" } });

  const outcome = await search(atMostOnceServers(t, server.url));

  assert.deepEqual(outcome, { kind: "failure", message: "MCP server unavailable" });
  assert.equal(toolCallsReceived(server), 1);
});

test("mcp at-most-once call that was never sent is retried", async (t) => {
  const script: McpScript = { tools: [textTool("search")], sse: true };
  const stopped = await FakeMcpHttp.start(script);
  const { port } = stopped;
  const servers = atMostOnceServers(t, stopped.url);
  await servers.toolDocs({});
  await stopped.close();
  const logs = logCapture(t);

  const calling = search(servers);
  await until(() => logs.some((logged) => logged.event === MCP_RETRIED));
  const restarted = await fakeMcp(t, script, port);
  const outcome = await calling;

  assert.deepEqual(outcome, { kind: "output", value: "{}" });
  assert.equal(toolCallsReceived(restarted), 1);
  assert.deepEqual(
    logs.filter((logged) => logged.event === MCP_RETRIED).map(({ attempt, reason }) => ({ attempt, reason })),
    [{ attempt: 2, reason: "unsent" }],
  );
});

function searchAgent(t: TestContext, provider: FakeProvider, store: Store, url: string, search: McpToolSettings): Agent {
  const agent = agentWith(provider, store, {
    mcp: [McpHttp({ name: SERVER, url, tools: { search } })],
    permissions: ALLOW_DOCS,
  });
  t.after(() => agent.close());
  return agent;
}

async function suspend(agent: Agent, runId: string): Promise<string> {
  const suspended = await agent.run("Find it.", { runId });
  assert.equal(suspended.status, "suspended");
  return suspended.pendingApprovals[0].callId;
}

async function cutAfterChangeToIdempotent(t: TestContext, startedWith: McpToolSettings) {
  const server = await fakeMcp(t, { tools: [textTool("search")], faults: { search: "drop_once" } });
  const provider = await fake(t, { script: SEARCH });
  const store = new InMemoryStore();
  const callId = await suspend(searchAgent(t, provider, store, server.url, startedWith), RUN_ID);

  const approved = await searchAgent(t, provider, store, server.url, APPROVED_IDEMPOTENT).approve(RUN_ID, callId);

  return {
    run: [approved.status, approved.output],
    results: openaiToolContents(provider.requests[provider.requests.length - 1]),
    calls: toolCallsReceived(server),
  };
}

test("changed to idempotent cut after the request is not resent", async (t) => {
  assert.deepEqual(await cutAfterChangeToIdempotent(t, APPROVED_AT_MOST_ONCE), {
    run: ["completed", DONE_TEXT],
    results: [JSON.stringify({ error: "MCP server unavailable" })],
    calls: 1,
  });
});

test("started without at most once resumed idempotent is resent", async (t) => {
  assert.deepEqual(await cutAfterChangeToIdempotent(t, APPROVED), {
    run: ["completed", DONE_TEXT],
    results: [JSON.stringify({ q: "oslo" })],
    calls: 2,
  });
});

test("changed to idempotent never sent is retried", async (t) => {
  const script: McpScript = { tools: [textTool("search")], sse: true };
  const stopped = await FakeMcpHttp.start(script);
  const { port, url } = stopped;
  const provider = await fake(t, { script: SEARCH });
  const store = new InMemoryStore();
  const callId = await suspend(searchAgent(t, provider, store, url, APPROVED_AT_MOST_ONCE), RUN_ID);
  const resuming = searchAgent(t, provider, store, url, APPROVED_IDEMPOTENT);
  await suspend(resuming, "holds-the-listing");
  await stopped.close();
  const logs = logCapture(t);

  const approving = resuming.approve(RUN_ID, callId);
  await until(() => logs.some((logged) => logged.event === MCP_RETRIED));
  const restarted = await fakeMcp(t, script, port);
  const approved = await approving;

  assert.equal(approved.status, "completed");
  assert.equal(toolCallsReceived(restarted), 1);
  assert.deepEqual(
    logs
      .filter((logged) => logged.event === MCP_RETRIED)
      .map(({ method, attempt, reason }) => ({ method, attempt, reason })),
    [{ method: TOOLS_CALL, attempt: 2, reason: "unsent" }],
  );
});

test("atMostOnce is validated", () => {
  const mcpWith = (settings: McpToolSettings) =>
    McpHttp({ name: SERVER, url: "http://127.0.0.1:9/mcp", tools: { search: settings } });

  for (const setting of ["yes", 1]) {
    const atMostOnce = setting as unknown as boolean;
    const notABoolean = new TypeError("atMostOnce must be a boolean");
    assert.throws(() => tool({ name: "pay", description: "Pay", atMostOnce, execute: async () => null }), notABoolean);
    assert.throws(() => mcpWith({ atMostOnce }), notABoolean);
  }
  assert.throws(
    () => mcpWith({ atMostOnce: true, idempotent: true }),
    new TypeError("atMostOnce and idempotent exclude each other"),
  );
});

test("member is written only when set", async (t) => {
  const server = await fakeMcp(t, { tools: [textTool("search"), textTool("fetch")] });
  const provider = await fake(t, { script: { steps: [], final: DONE_TEXT, usage: SCRIPT_USAGE } });
  const store = new InMemoryStore();
  const pay = accountTool("pay", true);
  const note = accountTool("note", false);
  const agent = agentWith(provider, store, {
    tools: [pay, note],
    mcp: [McpHttp({ name: SERVER, url: server.url, tools: SEARCH_AT_MOST_ONCE })],
    permissions: ALLOW_DOCS,
  });
  t.after(() => agent.close());
  const steps = [toolStep("pay", pay, { input: "/input" }), toolStep("note", note, { input: "/input" })];

  await agent.run("Hello.", { runId: RUN_ID });
  await new Workflow({ name: "flow", steps, store }).run(ACCOUNT, { runId: "flow-run" });

  const [agentStarted] = entriesOfType(await journal(store, RUN_ID), "run_started");
  const [flowStarted] = entriesOfType(await journal(store, "flow-run"), "run_started");
  const settings = (docs: unknown): unknown[] =>
    (docs as readonly JsonObject[]).map((doc) => ("at_most_once" in doc ? doc.at_most_once : "absent"));
  assert.deepEqual(settings((agentStarted.agent as JsonObject).tools), [true, "absent", true, "absent"]);
  assert.deepEqual(settings(flowStarted.tools), [true, "absent"]);
});

test("journaled setting decides at resume", async (t) => {
  for (const { journaled, resuming, invocations } of [
    { journaled: false, resuming: true, invocations: 1 },
    { journaled: true, resuming: false, invocations: 0 },
  ]) {
    const finished = await agentJournal(t, PAY, [accountTool("pay", journaled)]);
    const store = await crashedInTools(new InMemoryStore(), finished);
    const keys: string[] = [];
    const provider = await fake(t, { script: PAY });

    const resumed = await agentWith(provider, store, { tools: [accountTool("pay", resuming, keys)] }).resume(RUN_ID);

    assert.equal(resumed.status, "completed");
    assert.equal(keys.length, invocations, `journaled ${journaled}, resuming with ${resuming}`);
  }
});

test("unknown effect type is a CoreDefect and runs no tool", async (t) => {
  const keys: string[] = [];
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on("unhandledRejection", onUnhandled);
  t.after(() => process.off("unhandledRejection", onUnhandled));
  const submit = CoreRun.prototype.submit;
  t.mock.method(CoreRun.prototype, "submit", function (this: CoreRun, input: CoreInput): Doc {
    const doc = submit.call(this, input);
    const effects = doc.effects.map((effect) =>
      effect.type === "tool_call" ? ({ ...effect, type: "tool_future" } as unknown as Effect) : effect,
    );
    return { ...doc, effects };
  });
  const agent = agentWith(await fake(t, { script: PAY }), new InMemoryStore(), {
    tools: [accountTool("pay", false, keys)],
  });

  await assert.rejects(agent.run("Pay it.", { runId: RUN_ID }), (error: unknown) => {
    assert.ok(error instanceof CoreDefect, String(error));
    assert.match(error.message, /tool_future/);
    return true;
  });
  await nextTurn();

  assert.deepEqual(keys, []);
  assert.deepEqual(unhandled, []);
});
