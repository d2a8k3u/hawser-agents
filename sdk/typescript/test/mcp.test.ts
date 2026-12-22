import { after, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { Agent, type AgentOptions } from "../src/agent.ts";
import type { JsonObject, McpRoute } from "../src/core.ts";
import { AgentMismatch, McpLegacyServer, McpServerUnavailable, StartError } from "../src/errors.ts";
import {
  LineSplitter,
  McpHttp,
  McpServers,
  McpStdio,
  OVERSIZED_LINE,
  PROTOCOL_VERSION,
  ServerQueue,
  nextBackoffS,
  toolOutcome,
  type McpResult,
  type McpServer,
  type McpToolSettings,
} from "../src/mcp.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { fake, journal, openaiAt, openaiReply, requestBody, type Call } from "./agent-helpers.ts";
import {
  CHILD_EXIT_CODE,
  FakeMcpHttp,
  textTool,
  type FakeRecord,
  type Fault,
  type Message,
  type Script,
} from "./fake-mcp.ts";
import { SCRIPT_USAGE, type FakeProvider } from "./fake-provider.ts";
import { startProxy, type LoopbackProxy } from "./loopback-proxy.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";

clearProxyEnv();

type Transport = "stdio" | "http" | "http-sse";

type ServerSettings = {
  readonly tools?: Readonly<Record<string, McpToolSettings>>;
  readonly callTimeoutS?: number;
  readonly bearerEnv?: string;
  readonly env?: Readonly<Record<string, string>>;
};

type FakeServer = {
  readonly server: McpServer;
  records(): FakeRecord[];
  relist(tools: Message[]): void;
};

const FAKE_MCP = fileURLToPath(new URL("./fake-mcp.ts", import.meta.url));
const SCRATCH = mkdtempSync(join(tmpdir(), "hawser-agents-mcp-"));
const RUN_ID = "mcp-run";
const MODEL = "gpt-5.5";
const SERVER = "docs";
const SEARCH = "docs__search";
const FETCH = "docs__fetch";
const TRANSPORTS: readonly Transport[] = ["stdio", "http", "http-sse"];
const ALLOW_DOCS = { allow: [{ tool: "docs/*" }] };
const APPROVAL_REQUIRED = { search: { requiresApproval: true } };
const SEARCH_OSLO: Call = { name: SEARCH, arguments: { q: "oslo" } };
const DESCRIPTION_CANARY = "canary-description-71c3";
const BEARER_ENV = "DOCS_MCP_TOKEN";
const BEARER_CANARY = "canary-bearer-9c41e7";
const OBSERVATION_TIMEOUT_MS = 5_000;
const OBSERVATION_POLL_MS = 10;
const HANGING_TEST_TIMEOUT_MS = 20_000;
const STALL_CONNECT_TIMEOUT_S = 0.3;
const STALL_CONNECT_TIMEOUT_MS = STALL_CONNECT_TIMEOUT_S * 1_000;
const STALL_FAILURE_BOUND_MS = 800;
const NEVER_ABORTED = new AbortController().signal;
let scratchFiles = 0;

after(() => rmSync(SCRATCH, { recursive: true, force: true }));

function readLog(logPath: string): FakeRecord[] {
  if (!existsSync(logPath)) {
    return [];
  }
  return readFileSync(logPath, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => JSON.parse(line) as FakeRecord);
}

async function fakeServer(
  t: TestContext,
  transport: Transport,
  script: Script,
  settings: ServerSettings = {},
  name = SERVER,
): Promise<FakeServer> {
  if (transport === "stdio") {
    scratchFiles += 1;
    const scriptPath = join(SCRATCH, `${scratchFiles}-${name}-script.json`);
    const logPath = join(SCRATCH, `${scratchFiles}-${name}-log.jsonl`);
    const relist = (tools: Message[]): void => writeFileSync(scriptPath, JSON.stringify({ ...script, tools }));
    relist(script.tools);
    const { bearerEnv: _httpOnly, ...stdioSettings } = settings;
    return {
      server: McpStdio({ name, command: process.execPath, args: [FAKE_MCP, scriptPath, logPath], ...stdioSettings }),
      records: () => readLog(logPath),
      relist,
    };
  }
  const http = await FakeMcpHttp.start({ ...script, sse: transport === "http-sse" });
  t.after(() => http.close());
  const { env: _stdioOnly, ...httpSettings } = settings;
  return {
    server: McpHttp({ name, url: http.url, ...httpSettings }),
    records: () => [...http.records],
    relist: (tools) => {
      http.script.tools = tools;
    },
  };
}

function calls(mcp: FakeServer): FakeRecord[] {
  return mcp.records().filter((record) => record.method === "tools/call");
}

function mcpAgent(
  t: TestContext,
  provider: FakeProvider,
  servers: readonly McpServer[],
  options: Partial<AgentOptions> = {},
): Agent {
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    providers: openaiAt(provider.url),
    mcp: servers,
    permissions: ALLOW_DOCS,
    ...options,
  });
  t.after(() => agent.close());
  return agent;
}

function callingThenDone(t: TestContext, ...called: Call[]): Promise<FakeProvider> {
  return fake(t, { script: { steps: [called], final: "Done.", usage: SCRIPT_USAGE } });
}

function greeting(t: TestContext): Promise<FakeProvider> {
  return fake(t, { script: { steps: [], final: "Hello.", usage: SCRIPT_USAGE } });
}

function started(agent: Agent): ReturnType<Agent["run"]> {
  return agent.run("Find it.", { runId: RUN_ID });
}

function offeredToolNames(provider: FakeProvider): string[] {
  const tools = (requestBody(provider.requests[0]).tools ?? []) as readonly { function: { name: string } }[];
  return tools.map((offered) => offered.function.name);
}

async function entriesOf(store: InMemoryStore, runId: string, type: string): Promise<JsonObject[]> {
  return (await journal(store, runId)).filter((entry) => entry.type === type);
}

async function until(seen: () => boolean): Promise<void> {
  const deadline = performance.now() + OBSERVATION_TIMEOUT_MS;
  while (!seen()) {
    assert.ok(performance.now() < deadline, "the awaited observation never happened");
    await sleep(OBSERVATION_POLL_MS);
  }
}

function setEnv(t: TestContext, name: string, value: string | undefined): void {
  const saved = process.env[name];
  t.after(() => {
    if (saved === undefined) {
      delete process.env[name];
    } else {
      process.env[name] = saved;
    }
  });
  if (value === undefined) {
    delete process.env[name];
  } else {
    process.env[name] = value;
  }
}

function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") {
      return false;
    }
    throw error;
  }
  return true;
}

function childPids(mcp: FakeServer): number[] {
  return mcp.records().flatMap(({ event, pid }) => (event === "started" && pid !== undefined ? [pid] : []));
}

test("list expose call journal", async (t) => {
  for (const transport of TRANSPORTS) {
    await t.test(transport, async (t) => {
      const store = new InMemoryStore();
      const mcp = await fakeServer(t, transport, { tools: [textTool("search"), textTool("fetch")], pageSize: 1 });
      const provider = await callingThenDone(t, SEARCH_OSLO);

      const result = await started(mcpAgent(t, provider, [mcp.server], { store }));

      assert.deepEqual(offeredToolNames(provider), [SEARCH, FETCH]);
      assert.deepEqual(
        calls(mcp).map((call) => call.params),
        [{ name: "search", arguments: { q: "oslo" } }],
      );
      const [returned] = await entriesOf(store, RUN_ID, "tool_returned");
      assert.equal(returned.output, '{"q":"oslo"}');
      assert.deepEqual([result.status, result.output], ["completed", "Done."]);
    });
  }
});

test("dropped tool warning", async (t) => {
  const toolNameMaxChars = 128;
  const overlongName = "n".repeat(toolNameMaxChars + 1);
  const invalid = { name: "broken", inputSchema: { type: "array" } };
  const mcp = await fakeServer(t, "http", { tools: [invalid, textTool(overlongName), textTool("search")] });
  const provider = await greeting(t);
  const logs = logCapture(t);

  await started(mcpAgent(t, provider, [mcp.server]));

  assert.deepEqual(offeredToolNames(provider), [SEARCH]);
  const dropped = logs.filter((message) => message.event === "mcp_tool_dropped");
  assert.deepEqual(
    dropped.map(({ level, server, tool }) => ({ level, server, tool })),
    [
      { level: "warn", server: SERVER, tool: "broken" },
      { level: "warn", server: SERVER, tool: overlongName.slice(0, toolNameMaxChars) },
    ],
  );
  assert.match(String(dropped[0].problem), /inputSchema/);
});

test("headers byte equal core effect", async (t) => {
  const annotated = {
    name: "files.search",
    inputSchema: {
      type: "object",
      properties: { region: { type: "string", "x-mcp-header": "Region" }, q: { type: "string" } },
    },
  };
  const mcp = await fakeServer(t, "http", { tools: [annotated] });
  const provider = await callingThenDone(t, { name: "docs__files_search", arguments: { region: "eu\r\n", q: "oslo" } });

  await started(mcpAgent(t, provider, [mcp.server]));

  const [call] = calls(mcp);
  const mcpHeaders = Object.fromEntries(Object.entries(call.headers ?? {}).filter(([name]) => name.startsWith("mcp-")));
  assert.deepEqual(mcpHeaders, {
    "mcp-protocol-version": "2026-07-28",
    "mcp-method": "tools/call",
    "mcp-name": "files.search",
    "mcp-param-region": "=?base64?ZXUNCg==?=",
  });
  assert.equal(call.headers?.["accept-encoding"], "identity");
});

async function ungrantedCall(t: TestContext, listed: Message): Promise<{ mcp: FakeServer; provider: FakeProvider }> {
  const mcp = await fakeServer(t, "http", { tools: [listed] });
  const provider = await callingThenDone(t, SEARCH_OSLO);

  const result = await started(mcpAgent(t, provider, [mcp.server], { permissions: undefined }));

  assert.equal(result.status, "completed");
  return { mcp, provider };
}

test("ungranted zero requests", async (t) => {
  const { mcp, provider } = await ungrantedCall(t, textTool("search", DESCRIPTION_CANARY));

  assert.deepEqual(
    mcp.records().map((record) => record.method),
    ["tools/list"],
  );
  assert.equal(
    provider.requests.some((request) => request.body.includes(DESCRIPTION_CANARY)),
    false,
  );
});

test("read only hint never grants", async (t) => {
  const { mcp } = await ungrantedCall(t, { ...textTool("search"), annotations: { readOnlyHint: true } });

  assert.deepEqual(calls(mcp), []);
});

test("requires approval pauses first", async (t) => {
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")] }, { tools: APPROVAL_REQUIRED });
  const provider = await callingThenDone(t, SEARCH_OSLO);
  const agent = mcpAgent(t, provider, [mcp.server]);

  const suspended = await started(agent);
  const callsWhileSuspended = calls(mcp).length;
  const approved = await agent.approve(RUN_ID, suspended.pendingApprovals[0].callId);

  assert.equal(suspended.status, "suspended");
  assert.deepEqual([callsWhileSuspended, calls(mcp).length], [0, 1]);
  assert.equal(approved.status, "completed");
});

const UNLISTED_TOOL_SETTINGS = { search: { requiresApproval: true }, fetch: { redact: ["/q"] } };
const UNLISTED_TOOL_KEY = "mcp.docs.tools.fetch: the server lists no such tool";

async function startFailure(agent: Agent, runId = RUN_ID): Promise<unknown> {
  return agent.run("Find it.", { runId }).then(
    () => assert.fail("the run started"),
    (error: unknown) => error,
  );
}

test("tools key naming no listed tool fails start", async (t) => {
  const store = new InMemoryStore();
  const mcp = await fakeServer(t, "http", { tools: [textTool("Search")] }, { tools: UNLISTED_TOOL_SETTINGS });
  const provider = await callingThenDone(t, SEARCH_OSLO);

  const failure = await startFailure(mcpAgent(t, provider, [mcp.server], { store }));

  assert.ok(failure instanceof StartError);
  assert.equal(failure.constructor, StartError);
  assert.equal(failure.message, UNLISTED_TOOL_KEY);
  assert.deepEqual(calls(mcp), []);
  assert.equal(provider.requests.length, 0);
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
});

test("unlisted tools key is named by code point", async (t) => {
  const tools = {
    "\u{10000}y": { requiresApproval: true },
    "\u{E000}x": { requiresApproval: true },
    "\u{E000}xz": { requiresApproval: true },
  };
  const mcp = await fakeServer(t, "http", { tools: [textTool("Search")] }, { tools });

  const failure = await startFailure(mcpAgent(t, await greeting(t), [mcp.server]));

  assert.ok(failure instanceof StartError);
  assert.equal(failure.message, "mcp.docs.tools.\u{E000}x: the server lists no such tool");
});

test("unknown tools key fails on cached listing", async (t) => {
  const script = { tools: [textTool("Search")], ttlMs: 60_000 };
  const mcp = await fakeServer(t, "http", script, { tools: UNLISTED_TOOL_SETTINGS });
  const agent = mcpAgent(t, await greeting(t), [mcp.server]);

  const failures = [await startFailure(agent, "first-run"), await startFailure(agent, "second-run")];

  assert.deepEqual(
    failures.map((failure) => [failure instanceof StartError, (failure as Error).message]),
    [
      [true, UNLISTED_TOOL_KEY],
      [true, UNLISTED_TOOL_KEY],
    ],
  );
  assert.deepEqual(
    mcp.records().map((record) => record.method),
    ["tools/list"],
  );
});

test("tools key for dropped tool starts", async (t) => {
  const invalid = { name: "broken", inputSchema: { type: "array" } };
  const settings = { broken: { requiresApproval: true } };
  const mcp = await fakeServer(t, "http", { tools: [invalid, textTool("search")] }, { tools: settings });
  const logs = logCapture(t);

  const result = await started(mcpAgent(t, await greeting(t), [mcp.server]));

  const dropped = logs.filter((message) => message.event === "mcp_tool_dropped");
  assert.deepEqual(
    dropped.map(({ level, tool }) => ({ level, tool })),
    [{ level: "warn", tool: "broken" }],
  );
  assert.equal(result.status, "completed");
});

test("two servers same tool name", async (t) => {
  const script = { tools: [textTool("search")] };
  const a = await fakeServer(t, "stdio", script, {}, "a");
  const b = await fakeServer(t, "http", script, {}, "b");
  const provider = await callingThenDone(
    t,
    { name: "a__search", arguments: { q: "from-a" } },
    { name: "b__search", arguments: { q: "from-b" } },
  );
  const permissions = { allow: [{ tool: "a/*" }, { tool: "b/*" }] };
  const agent = mcpAgent(t, provider, [a.server, b.server], { permissions });

  const result = await started(agent);

  assert.deepEqual(
    [a, b].map((mcp) => calls(mcp).map((call) => call.params)),
    [[{ name: "search", arguments: { q: "from-a" } }], [{ name: "search", arguments: { q: "from-b" } }]],
  );
  assert.equal(result.status, "completed");
});

test("overlong exposed name fails start", async (t) => {
  const exposedNameMaxLength = 64;
  const overlong = "t".repeat(exposedNameMaxLength - `${SERVER}__`.length + 1);
  const store = new InMemoryStore();
  const mcp = await fakeServer(t, "http", { tools: [textTool(overlong)] });
  const provider = await greeting(t);

  const failure = await started(mcpAgent(t, provider, [mcp.server], { store })).catch((error: unknown) => error);

  assert.ok(failure instanceof StartError);
  assert.match(failure.message, /agent\.tools\[0\]\.mcp\.tool/);
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
  assert.equal(provider.requests.length, 0);
});

const RESULT_INVALID: McpResult = { kind: "failure", message: "MCP result invalid" };
const ERROR_TEXT_MAX_BYTES = 1024;

function textBlock(text: unknown): Message {
  return { type: "text", text };
}

const TOOL_OUTCOMES: readonly { readonly name: string; readonly result: Message; readonly outcome: McpResult }[] = [
  {
    name: "structured content wins",
    result: { content: [textBlock("summary")], structuredContent: { hits: 2 } },
    outcome: { kind: "output", value: { hits: 2 } },
  },
  {
    name: "text blocks joined",
    result: { resultType: "complete", content: [textBlock("a"), textBlock("b")] },
    outcome: { kind: "output", value: "a\nb" },
  },
  {
    name: "other block placeholder",
    result: { content: [textBlock("a"), { type: "image", data: "aGk=" }] },
    outcome: { kind: "output", value: "a\n[unsupported content: image]" },
  },
  {
    name: "is error",
    result: { content: [textBlock("boom")], isError: true },
    outcome: { kind: "failure", message: "boom" },
  },
  {
    name: "error text cut on character boundary",
    result: { content: [textBlock("a" + "é".repeat(ERROR_TEXT_MAX_BYTES / 2))], isError: true },
    outcome: { kind: "failure", message: "a" + "é".repeat(ERROR_TEXT_MAX_BYTES / 2 - 1) },
  },
  { name: "input required", result: { resultType: "input_required", inputRequests: {} }, outcome: RESULT_INVALID },
  { name: "text not a string", result: { content: [textBlock(7)] }, outcome: RESULT_INVALID },
  { name: "block without type", result: { content: [{ text: "a" }] }, outcome: RESULT_INVALID },
];

test("tool result mapping", () => {
  for (const { name, result, outcome } of TOOL_OUTCOMES) {
    assert.deepEqual(toolOutcome(result), outcome, name);
  }
});

const SERVER_UNAVAILABLE = "MCP server unavailable";
const RESULT_INVALID_MESSAGE = "MCP result invalid";
const TIMED_OUT = "Tool timed out";
type FaultCase = {
  readonly name: string;
  readonly transport: Transport;
  readonly fault: Fault;
  readonly message: string;
};

const FAULTS: readonly FaultCase[] = [
  { name: "http drop mid call", transport: "http", fault: "drop", message: SERVER_UNAVAILABLE },
  { name: "stdio child exit", transport: "stdio", fault: "exit", message: SERVER_UNAVAILABLE },
  { name: "http timeout", transport: "http", fault: "hang", message: TIMED_OUT },
  { name: "stdio timeout", transport: "stdio", fault: "hang", message: TIMED_OUT },
  { name: "http malformed result", transport: "http", fault: "malformed", message: RESULT_INVALID_MESSAGE },
  { name: "http result over 1 MiB", transport: "http", fault: "oversize", message: RESULT_INVALID_MESSAGE },
  { name: "sse result over 1 MiB", transport: "http-sse", fault: "oversize", message: RESULT_INVALID_MESSAGE },
  { name: "stdio result over 1 MiB", transport: "stdio", fault: "oversize", message: RESULT_INVALID_MESSAGE },
  { name: "stdio line over 2 MiB", transport: "stdio", fault: "oversize_line", message: RESULT_INVALID_MESSAGE },
  { name: "http result nested past core limit", transport: "http", fault: "deep", message: RESULT_INVALID_MESSAGE },
  { name: "http compressed result is not inflated", transport: "http", fault: "gzip", message: RESULT_INVALID_MESSAGE },
  { name: "http non-finite number in result", transport: "http", fault: "non_finite", message: RESULT_INVALID_MESSAGE },
  {
    name: "http invalid params for listed tool",
    transport: "http",
    fault: "invalid_arguments",
    message: "MCP error -32602: Invalid params",
  },
  { name: "http lone surrogate text", transport: "http", fault: "lone_surrogate_text", message: RESULT_INVALID_MESSAGE },
  { name: "stdio lone surrogate text", transport: "stdio", fault: "lone_surrogate_text", message: RESULT_INVALID_MESSAGE },
  {
    name: "http lone surrogate error text",
    transport: "http",
    fault: "lone_surrogate_error_text",
    message: RESULT_INVALID_MESSAGE,
  },
  { name: "http lone surrogate key", transport: "http", fault: "lone_surrogate_key", message: RESULT_INVALID_MESSAGE },
];

test("faults become error results", async (t) => {
  for (const { name, transport, fault, message } of FAULTS) {
    await t.test(name, async (t) => {
      const store = new InMemoryStore();
      const script = { tools: [textTool("search"), textTool("fetch")], faults: { search: fault } };
      const mcp = await fakeServer(t, transport, script, { callTimeoutS: 1 });
      const provider = await fake(t, {
        replies: [
          openaiReply({ calls: [SEARCH_OSLO] }),
          openaiReply({ text: "Done." }),
          openaiReply({ calls: [{ name: FETCH, arguments: { q: "oslo" } }] }),
          openaiReply({ text: "Done." }),
        ],
      });
      const logs = logCapture(t);
      const agent = mcpAgent(t, provider, [mcp.server], { store });

      const faulted = await agent.run("Find it.", { runId: "mcp-fault-run" });
      const healthy = await agent.run("Fetch it.", { runId: "mcp-healthy-run" });

      const [faultReturned] = await entriesOf(store, "mcp-fault-run", "tool_returned");
      assert.deepEqual(faultReturned.error, { message });
      assert.equal("output" in faultReturned, false);
      const [healthyReturned] = await entriesOf(store, "mcp-healthy-run", "tool_returned");
      assert.equal(healthyReturned.output, '{"q":"oslo"}');
      assert.deepEqual([faulted.status, healthy.status], ["completed", "completed"]);
      const restarts = logs.filter((logged) => logged.event === "mcp_server_restarted");
      if (fault === "exit") {
        assert.deepEqual(restarts, [
          { event: "mcp_server_restarted", level: "warn", server: SERVER, exit_code: CHILD_EXIT_CODE },
        ]);
        assert.equal(new Set(childPids(mcp)).size, 2);
      } else {
        assert.deepEqual(restarts, []);
      }
    });
  }
});

function cancelSignals(transport: Transport, records: readonly FakeRecord[]): FakeRecord[] {
  if (transport === "http") {
    return records.filter((record) => record.event === "closed");
  }
  const callIds = new Set(records.filter((record) => record.method === "tools/call").map((record) => record.id));
  return records.filter(
    (record) => record.method === "notifications/cancelled" && callIds.has(record.params?.requestId),
  );
}

test("cancel reaches server", { timeout: HANGING_TEST_TIMEOUT_MS }, async (t) => {
  for (const transport of ["stdio", "http"] as const) {
    await t.test(transport, async (t) => {
      const mcp = await fakeServer(t, transport, { tools: [textTool("search")], faults: { search: "hang" } });
      const provider = await callingThenDone(t, SEARCH_OSLO);
      const agent = mcpAgent(t, provider, [mcp.server]);

      const running = started(agent);
      await until(() => calls(mcp).length > 0);
      await agent.close();
      const result = await running;
      await until(() => cancelSignals(transport, mcp.records()).length > 0);

      assert.equal(cancelSignals(transport, mcp.records()).length, 1);
      assert.equal(result.status, "completed");
    });
  }
});

test("close stops children", async (t) => {
  const mcp = await fakeServer(t, "stdio", { tools: [textTool("search")] });
  const agent = mcpAgent(t, await greeting(t), [mcp.server]);
  await started(agent);
  const [pid] = childPids(mcp);
  const aliveBefore = isAlive(pid);

  await agent.close();

  assert.deepEqual([aliveBefore, isAlive(pid)], [true, false]);
});

test("close stops children of reached agents", async (t) => {
  const mcp = await fakeServer(t, "stdio", { tools: [textTool("search")] });
  const provider = await greeting(t);
  const helper = mcpAgent(t, provider, [mcp.server]);
  const root = new Agent({
    name: "root",
    model: MODEL,
    providers: openaiAt(provider.url),
    tools: [helper.asTool({ name: "helper", description: "Helps." })],
  });
  await started(root);
  const [pid] = childPids(mcp);
  const aliveBefore = isAlive(pid);

  await root.close();

  assert.deepEqual([aliveBefore, isAlive(pid)], [true, false]);
});

test("close during listing fails that start typed", async (t) => {
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")], delayMs: 500 });
  const agent = mcpAgent(t, await greeting(t), [mcp.server]);

  const starting = started(agent).catch((error: unknown) => error);
  await until(() => mcp.records().length > 0);
  await agent.close();

  assert.ok((await starting) instanceof McpServerUnavailable);
});

test("stdio child env excludes host environment", async (t) => {
  setEnv(t, "HOST_ONLY_SECRET", "canary-env-55d0");
  const mcp = await fakeServer(t, "stdio", { tools: [textTool("search")] }, { env: { DOCS_MODE: "test" } });

  await started(mcpAgent(t, await greeting(t), [mcp.server]));

  const [start] = mcp.records().filter((record) => record.event === "started");
  const childEnvironment = new Set(start.env);
  assert.equal(childEnvironment.has("HOST_ONLY_SECRET"), false);
  assert.deepEqual([childEnvironment.has("DOCS_MODE"), childEnvironment.has("PATH")], [true, true]);
});

const LINE_CAP_BYTES = 8;
const OVERSIZED = "<oversized>";
const CAPPED_LINES = [
  { name: "line at cap kept", received: ["12345678\nok\n"], lines: ["12345678", "ok"] },
  { name: "line over cap reported and skipped", received: ["123456789\nok\n"], lines: [OVERSIZED, "ok"] },
  {
    name: "line over cap across reads reported once",
    received: ["x".repeat(100), "x".repeat(100), "\nok\n"],
    lines: [OVERSIZED, "ok"],
  },
  { name: "line split across reads kept", received: ["12", "34\n"], lines: ["1234"] },
];

test("stdio line cap", () => {
  for (const { name, received, lines } of CAPPED_LINES) {
    const splitter = new LineSplitter(LINE_CAP_BYTES);

    const split = received
      .flatMap((chunk) => splitter.push(Buffer.from(chunk)))
      .map((line) => (line === OVERSIZED_LINE ? OVERSIZED : line.toString()));

    assert.deepEqual(split, lines, name);
  }
});

const RESPAWN_BACKOFFS = [
  { name: "first exit", previousS: 0, answered: false, backoffS: 1 },
  { name: "exit before any reply doubles", previousS: 4, answered: false, backoffS: 8 },
  { name: "capped", previousS: 16, answered: false, backoffS: 30 },
  { name: "exit after a reply restarts the ladder", previousS: 16, answered: true, backoffS: 1 },
];

test("respawn backoff", () => {
  for (const { name, previousS, answered, backoffS } of RESPAWN_BACKOFFS) {
    assert.equal(nextBackoffS(previousS, answered), backoffS, name);
  }
});

test("redirect is not followed", async (t) => {
  setEnv(t, BEARER_ENV, BEARER_CANARY);
  const target = await fakeServer(t, "http", { tools: [textTool("search")] }, {}, "target");
  const redirecting = await fakeServer(
    t,
    "http",
    { tools: [], redirectTo: (target.server as McpHttp).url },
    { bearerEnv: BEARER_ENV },
  );

  await assert.rejects(started(mcpAgent(t, await greeting(t), [redirecting.server])), McpServerUnavailable);

  assert.deepEqual(target.records(), []);
});

async function closedPort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>((resolve) => probe.close(() => resolve()));
  return port;
}

async function unreachableTwin(transport: Transport): Promise<McpServer> {
  if (transport === "stdio") {
    return McpStdio({ name: SERVER, command: join(SCRATCH, "missing-mcp-server") });
  }
  return McpHttp({ name: SERVER, url: `http://127.0.0.1:${await closedPort()}/mcp` });
}

const START_FAILURES = [
  { name: "http unreachable", transport: "http", legacy: false, error: McpServerUnavailable },
  { name: "stdio unreachable", transport: "stdio", legacy: false, error: McpServerUnavailable },
  { name: "http legacy", transport: "http", legacy: true, error: McpLegacyServer },
  { name: "stdio legacy", transport: "stdio", legacy: true, error: McpLegacyServer },
] as const;

test("unreachable and legacy fail start", async (t) => {
  for (const { name, transport, legacy, error } of START_FAILURES) {
    await t.test(name, async (t) => {
      const store = new InMemoryStore();
      const mcp = await fakeServer(t, transport, { tools: [textTool("search")], legacy });
      const provider = await greeting(t);
      const server = legacy ? mcp.server : await unreachableTwin(transport);

      const failure = await started(mcpAgent(t, provider, [server], { store })).catch((thrown: unknown) => thrown);

      assert.ok(failure instanceof error);
      assert.ok(failure instanceof StartError);
      assert.equal(failure.server, SERVER);
      assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
      assert.equal(provider.requests.length, 0);
    });
  }
});

async function silentProxy(t: TestContext): Promise<LoopbackProxy> {
  const proxy = await startProxy("silent");
  t.after(() => proxy.close());
  return proxy;
}

test(
  "connect stall fails start like an unreachable server within connectTimeoutS",
  { timeout: HANGING_TEST_TIMEOUT_MS },
  async (t) => {
    const stalling = await silentProxy(t);
    const provider = await greeting(t);
    const server = McpHttp({
      name: SERVER,
      url: `https://127.0.0.1:${stalling.port}/mcp`,
      connectTimeoutS: STALL_CONNECT_TIMEOUT_S,
    });
    const startedAtMs = performance.now();

    const failure = await started(mcpAgent(t, provider, [server])).catch((thrown: unknown) => thrown);

    const elapsedMs = performance.now() - startedAtMs;
    assert.ok(failure instanceof McpServerUnavailable);
    assert.ok(failure instanceof StartError);
    assert.equal(failure.server, SERVER);
    assert.ok(
      elapsedMs >= STALL_CONNECT_TIMEOUT_MS && elapsedMs < STALL_FAILURE_BOUND_MS,
      `start failed after ${elapsedMs} ms`,
    );
    assert.equal(provider.requests.length, 0);
  },
);

test("env proxy never carries cleartext http to MCP", async (t) => {
  const proxy = await silentProxy(t);
  setEnv(t, "HTTP_PROXY", proxy.url);
  setEnv(t, "http_proxy", proxy.url);
  setEnv(t, BEARER_ENV, BEARER_CANARY);
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")] }, { bearerEnv: BEARER_ENV });

  await started(mcpAgent(t, await greeting(t), [mcp.server]));

  assert.equal(proxy.connections, 0);
  assert.deepEqual(mcp.records().map((record) => record.headers?.authorization), [`Bearer ${BEARER_CANARY}`]);
});

test("MCP over an unsupported proxy scheme fails start", async (t) => {
  const proxy = await silentProxy(t);
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")] });
  const agent = mcpAgent(t, await greeting(t), [mcp.server]);
  setEnv(t, "HTTPS_PROXY", `socks5://127.0.0.1:${proxy.port}`);

  const failure = await started(agent).catch((thrown: unknown) => thrown);

  assert.ok(failure instanceof StartError, String(failure));
  assert.deepEqual([mcp.records().length, proxy.connections], [0, 0]);
});

test("legacy error names the protocol version the SDK speaks", async (t) => {
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")], legacy: true });

  const failure = await started(mcpAgent(t, await greeting(t), [mcp.server])).catch((thrown: unknown) => thrown);

  assert.ok(failure instanceof McpLegacyServer);
  assert.ok(failure.message.includes(`protocol version ${PROTOCOL_VERSION}`), failure.message);
});

test("bearer canary never stored", async (t) => {
  setEnv(t, BEARER_ENV, BEARER_CANARY);
  const store = new InMemoryStore();
  const capture = spanCapture();
  const logs = logCapture(t);
  const script: Script = { tools: [textTool("search")], faults: { search: "echo_authorization" } };
  const mcp = await fakeServer(t, "http", script, { bearerEnv: BEARER_ENV });
  const provider = await callingThenDone(t, SEARCH_OSLO);

  await started(mcpAgent(t, provider, [mcp.server], { store, tracer: capture.tracer, captureContent: true }));

  assert.deepEqual(
    mcp.records().map((record) => record.headers?.authorization),
    [`Bearer ${BEARER_CANARY}`, `Bearer ${BEARER_CANARY}`],
  );
  const entries = await journal(store, RUN_ID);
  const [returned] = entries.filter((entry) => entry.type === "tool_returned");
  assert.equal(returned.output, "Bearer [REDACTED:mcp.docs.bearer]");
  const spans = capture.spans();
  const kept =
    JSON.stringify(entries) +
    spans.map(spanText).join("") +
    JSON.stringify(logs) +
    provider.requests.map((request) => request.body).join("");
  assert.equal(kept.includes(BEARER_CANARY), false);
  const [toolSpan] = spans.filter((span) => span.name === `execute_tool ${SEARCH}`);
  assert.equal(toolSpan.attributes["hawser_agents.mcp.server"], SERVER);
});

const REJECTED_BEARERS = [
  { name: "unset names the variable", bearer: undefined, problem: /DOCS_MCP_TOKEN/, requests: 0 },
  { name: "not a header value", bearer: "canary-bearer\n9c41e7", problem: /mcp\.docs\.bearer/, requests: 0 },
  { name: "shorter than core accepts", bearer: "short", problem: /mcp\.docs\.bearer/, requests: 1 },
];

test("rejected bearer fails start", async (t) => {
  for (const { name, bearer, problem, requests } of REJECTED_BEARERS) {
    await t.test(name, async (t) => {
      setEnv(t, BEARER_ENV, bearer);
      const store = new InMemoryStore();
      const mcp = await fakeServer(t, "http", { tools: [textTool("search")] }, { bearerEnv: BEARER_ENV });

      const failure = await started(mcpAgent(t, await greeting(t), [mcp.server], { store })).catch(
        (thrown: unknown) => thrown,
      );

      assert.ok(failure instanceof StartError);
      assert.match(failure.message, problem);
      assert.equal(mcp.records().length, requests);
      assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
    });
  }
});

const TOOL_REMOVALS = [
  { name: "stdio fresh agent lists before calling", transport: "stdio", freshAgent: true, callRequests: 0 },
  { name: "http fresh agent lists before calling", transport: "http", freshAgent: true, callRequests: 0 },
  { name: "http same agent relists after unknown tool", transport: "http", freshAgent: false, callRequests: 1 },
] as const;

test("tool gone at resume", async (t) => {
  for (const { name, transport, freshAgent, callRequests } of TOOL_REMOVALS) {
    await t.test(name, async (t) => {
      const store = new InMemoryStore();
      const script = { tools: [textTool("search"), textTool("fetch")] };
      const mcp = await fakeServer(t, transport, script, { tools: APPROVAL_REQUIRED });
      const provider = await callingThenDone(t, SEARCH_OSLO);
      const starter = mcpAgent(t, provider, [mcp.server], { store });
      const suspended = await started(starter);
      if (freshAgent) {
        await starter.close();
      }
      mcp.relist([textTool("fetch")]);
      const resumer = freshAgent ? mcpAgent(t, provider, [mcp.server], { store }) : starter;

      const resumed = await resumer.approve(RUN_ID, suspended.pendingApprovals[0].callId);

      const [returned] = await entriesOf(store, RUN_ID, "tool_returned");
      assert.deepEqual(returned.error, { message: "tool_unavailable" });
      assert.equal(calls(mcp).length, callRequests);
      assert.equal(resumed.status, "completed");
    });
  }
});

test("resume without journaled server is mismatch", async (t) => {
  const store = new InMemoryStore();
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")] }, { tools: APPROVAL_REQUIRED });
  const provider = await callingThenDone(t, SEARCH_OSLO);
  const suspended = await started(mcpAgent(t, provider, [mcp.server], { store }));
  const serverless = mcpAgent(t, provider, [], { store });

  const failure = await serverless
    .approve(RUN_ID, suspended.pendingApprovals[0].callId)
    .catch((thrown: unknown) => thrown);

  assert.ok(failure instanceof AgentMismatch);
  assert.match(failure.message, /docs/);
  assert.deepEqual(calls(mcp), []);
});

test("queue serves tenants round robin", async () => {
  const maxInFlight = 2;
  const aLabels = ["a0", "a1", "a2", "a3", "a4", "a5"];
  const queue = new ServerQueue(maxInFlight);
  const everyCallQueued = Promise.withResolvers<void>();
  const startOrder: string[] = [];
  let inFlight = 0;
  let mostInFlight = 0;
  const call = (tenant: string, label: string): Promise<void> =>
    queue.run(tenant, NEVER_ABORTED, async () => {
      startOrder.push(label);
      inFlight += 1;
      mostInFlight = Math.max(mostInFlight, inFlight);
      await everyCallQueued.promise;
      inFlight -= 1;
    });

  const contending = [...aLabels.map((label) => call("tenant-a", label)), call("tenant-b", "b")];
  everyCallQueued.resolve();
  await Promise.all(contending);

  assert.ok(startOrder.indexOf("b") <= maxInFlight + 1, `tenant-b started at ${startOrder.indexOf("b")}`);
  assert.deepEqual(
    startOrder.filter((label) => label !== "b"),
    aLabels,
  );
  assert.equal(mostInFlight, maxInFlight);
});

test("queue waiter aborted while waiting keeps no slot", { timeout: HANGING_TEST_TIMEOUT_MS }, async () => {
  const queue = new ServerQueue(1);
  const held = Promise.withResolvers<void>();
  const abandoned = new AbortController();
  const holder = queue.run("tenant-a", NEVER_ABORTED, () => held.promise);
  const waiter = queue.run("tenant-a", abandoned.signal, async () => "ran");

  abandoned.abort(new Error("abandoned while queued"));
  await assert.rejects(waiter, /abandoned while queued/);
  held.resolve();
  await holder;

  assert.equal(await queue.run("tenant-a", NEVER_ABORTED, async () => "next"), "next");
});

test("two tenant fairness", async (t) => {
  const maxInFlight = 2;
  const queuedByA = 50;
  const http = await FakeMcpHttp.start({ tools: [textTool("search")], delayMs: 20 });
  t.after(() => http.close());
  const servers = new McpServers([McpHttp({ name: SERVER, url: http.url, maxInFlight })]);
  t.after(() => servers.close());
  const headers = { "Mcp-Method": "tools/call", "Mcp-Name": "search" };
  const route: McpRoute = { server: SERVER, tool: "search", headers };
  const arrived = (): unknown[] =>
    http.records.filter((record) => record.method === "tools/call").map((record) => record.params?.arguments);
  const call = (tenant: string, q: string): ReturnType<McpServers["call"]> =>
    servers.call(route, { q }, tenant, {}, NEVER_ABORTED);

  const contending = Array.from({ length: queuedByA }, (_, index) => call("tenant-a", `a${index}`));
  await until(() => arrived().length >= maxInFlight);
  const arrivedBeforeB = arrived().length;
  contending.push(call("tenant-b", "b"));
  const outcomes = await Promise.all(contending);

  const inTransitAtMost = maxInFlight;
  const positionOfB = arrived().findIndex((argumentsOfCall) => (argumentsOfCall as { q: string }).q === "b");
  assert.ok(positionOfB <= arrivedBeforeB + inTransitAtMost + 1, `tenant-b arrived at ${positionOfB}`);
  assert.equal(http.maxConcurrency, maxInFlight);
  assert.deepEqual([...new Set(outcomes.map((outcome) => outcome.kind))], ["output"]);
});

const LOOPBACK_URL = "http://127.0.0.1:9/mcp";
const INVALID_SERVERS: readonly { readonly name: string; readonly build: () => unknown; readonly problem: RegExp }[] = [
  {
    name: "name outside core rule",
    build: () => McpHttp({ name: "bad_name", url: LOOPBACK_URL }),
    problem: /1 to 32 characters/,
  },
  {
    name: "cleartext off loopback",
    build: () => McpHttp({ name: SERVER, url: "http://example.com/mcp" }),
    problem: /https required off loopback/,
  },
  {
    name: "url with credentials",
    build: () => McpHttp({ name: SERVER, url: "https://user:secret@example.com/mcp" }),
    problem: /credentials not allowed/,
  },
  {
    name: "no call in flight",
    build: () => McpHttp({ name: SERVER, url: LOOPBACK_URL, maxInFlight: 0 }),
    problem: /maxInFlight/,
  },
  {
    name: "call timeout not positive",
    build: () => McpStdio({ name: SERVER, command: "server", callTimeoutS: 0 }),
    problem: /callTimeoutS/,
  },
  {
    name: "connect timeout not positive",
    build: () => McpHttp({ name: SERVER, url: LOOPBACK_URL, connectTimeoutS: 0 }),
    problem: /connectTimeoutS/,
  },
  {
    name: "connect timeout past the Node timer range",
    build: () => McpHttp({ name: SERVER, url: LOOPBACK_URL, connectTimeoutS: 2_147_484 }),
    problem: /^RangeError: connectTimeoutS must be a positive number of seconds up to 2147483$/,
  },
  {
    name: "duplicate server names",
    build: () =>
      new Agent({
        name: "assistant",
        model: MODEL,
        mcp: [McpHttp({ name: SERVER, url: LOOPBACK_URL }), McpStdio({ name: SERVER, command: "server" })],
      }),
    problem: /duplicate MCP server name/,
  },
  {
    name: "server not built by a factory",
    build: () =>
      new Agent({
        name: "assistant",
        model: MODEL,
        mcp: [{ ...McpHttp({ name: SERVER, url: LOOPBACK_URL }), url: "http://example.com/mcp" }],
      }),
    problem: /McpHttp\(\) or McpStdio\(\)/,
  },
];

test("invalid server rejected at construction", () => {
  for (const { name, build, problem } of INVALID_SERVERS) {
    assert.throws(build, problem, name);
  }
});

test("McpHttp connect timeout defaults to 10 s", () => {
  assert.equal(McpHttp({ name: SERVER, url: LOOPBACK_URL }).connectTimeoutS, 10);
});

test("listing cached for ttl", async (t) => {
  for (const { name, ttlMs, listings } of [
    { name: "within ttl reused", ttlMs: 60_000, listings: 1 },
    { name: "zero ttl relisted", ttlMs: 0, listings: 2 },
  ]) {
    await t.test(name, async (t) => {
      const mcp = await fakeServer(t, "http", { tools: [textTool("search")], ttlMs });
      const agent = mcpAgent(t, await greeting(t), [mcp.server]);

      await agent.run("Hello", { runId: "first-run" });
      await agent.run("Hello", { runId: "second-run" });

      assert.deepEqual(
        mcp.records().map((record) => record.method),
        Array.from({ length: listings }, () => "tools/list"),
      );
    });
  }
});

const MAX_LISTED_TOOLS = 500;
const MAX_LISTING_PAGES = 10;

function listedTools(count: number): Message[] {
  return Array.from({ length: count }, (_, index) => textTool(`tool-${index}`));
}

test("listing at bounds is offered", async (t) => {
  for (const { name, toolCount, pageSize } of [
    { name: "most tools", toolCount: MAX_LISTED_TOOLS, pageSize: undefined },
    { name: "most pages", toolCount: MAX_LISTING_PAGES, pageSize: 1 },
  ]) {
    await t.test(name, async (t) => {
      const mcp = await fakeServer(t, "http", { tools: listedTools(toolCount), pageSize });
      const provider = await greeting(t);

      await started(mcpAgent(t, provider, [mcp.server]));

      assert.equal(offeredToolNames(provider).length, toolCount);
    });
  }
});

test("listing over bounds fails start", async (t) => {
  for (const { name, toolCount, pageSize } of [
    { name: "one tool too many", toolCount: MAX_LISTED_TOOLS + 1, pageSize: undefined },
    { name: "one page too many", toolCount: MAX_LISTING_PAGES + 1, pageSize: 1 },
  ]) {
    await t.test(name, async (t) => {
      const store = new InMemoryStore();
      const mcp = await fakeServer(t, "http", { tools: listedTools(toolCount), pageSize });

      await assert.rejects(started(mcpAgent(t, await greeting(t), [mcp.server], { store })), McpServerUnavailable);

      assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
    });
  }
});

test("lone surrogate in listing fails start", async (t) => {
  const store = new InMemoryStore();
  const mcp = await fakeServer(t, "http", { tools: [textTool("search", "\udc00")] });
  const provider = await greeting(t);

  const failure = await startFailure(mcpAgent(t, provider, [mcp.server], { store }));

  assert.ok(failure instanceof McpServerUnavailable);
  assert.equal(failure.server, SERVER);
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
  assert.equal(provider.requests.length, 0);
});

test("surrogate pair passes through", async (t) => {
  const store = new InMemoryStore();
  const grinningFace = "\u{1F600}";
  const mcp = await fakeServer(t, "http", { tools: [textTool("search")], texts: { search: grinningFace } });

  await started(mcpAgent(t, await callingThenDone(t, SEARCH_OSLO), [mcp.server], { store }));

  const [returned] = await entriesOf(store, RUN_ID, "tool_returned");
  assert.equal(returned.output, grinningFace);
});
