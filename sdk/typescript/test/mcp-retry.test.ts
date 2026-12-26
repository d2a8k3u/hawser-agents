import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcessByStdio } from "node:child_process";
import { once } from "node:events";
import { readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import type { Readable, Writable } from "node:stream";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import type { JsonObject, McpRoute } from "../src/core.ts";
import { CoreDefect, McpServerUnavailable } from "../src/errors.ts";
import { ConnectFailed, ConnectionLost, HttpPool } from "../src/http-pool.ts";
import {
  Child,
  Fault,
  HttpTransport,
  McpHttp,
  McpServers,
  McpStdio,
  StdioTransport,
  Unsent,
  retryDelayS,
  retryDelayWithinS,
  type McpOutcome,
  type McpServer,
  type McpToolSettings,
  type RetryReason,
} from "../src/mcp.ts";
import {
  FakeMcpHttp,
  closedPort,
  readLog,
  textTool,
  type FakeRecord,
  type Fault as FakeFault,
  type Message,
  type Script,
} from "./fake-mcp.ts";
import { startProxy, type LoopbackProxy } from "./loopback-proxy.ts";
import { isAlive, until } from "./observing.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { logCapture } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

clearProxyEnv();

type RetryCase = {
  readonly attempt: number;
  readonly reason: RetryReason;
  readonly idempotent: boolean;
  readonly delay_s: number | null;
};

const RETRY_CASES = JSON.parse(
  readFileSync(new URL("../../../conformance/mcp/retry-cases.json", import.meta.url), "utf8"),
) as readonly RetryCase[];
const FAKE_MCP = fileURLToPath(new URL("./fake-mcp.ts", import.meta.url));
const SERVER = "docs";
const TOOLS_CALL = "tools/call";
const SEARCH_CALL = { name: "search", arguments: {} };
const CALL_HEADERS: Readonly<Record<string, string>> = { "mcp-method": TOOLS_CALL };
const SERVER_UNAVAILABLE = "MCP server unavailable";
const CONNECT_TIMEOUT_S = 0.2;
const UNSENT_WITHIN_MS = 1_000;
const ABORTED_CONNECT_TIMEOUT_S = 5;
const ABORT_WHILE_CONNECTING_MS = 50;
const HANGING_TEST_TIMEOUT_MS = 10_000;
const POOL_SOCKETS = 1;
const POOL_CONNECT_TIMEOUT_MS = 1_000;
const TOOLS_LIST = "tools/list";
const SEARCH = "search";
const TENANT = "tenant-a";
const NO_BEARERS = {};
const NEVER_CANCELLED = new AbortController().signal;
const SEARCH_ROUTE: McpRoute = {
  server: SERVER,
  tool: SEARCH,
  headers: { "Mcp-Method": TOOLS_CALL, "Mcp-Name": SEARCH },
};
const UNAVAILABLE: McpOutcome = { kind: "failure", message: SERVER_UNAVAILABLE };
const RESULT_INVALID: McpOutcome = { kind: "failure", message: "MCP result invalid" };
const IDEMPOTENT_SEARCH = { [SEARCH]: { idempotent: true } };
const EVENT_STREAM_REPLIES_CLOSE_THE_CONNECTION = { sse: true };
const MCP_RETRIED = "mcp_retried";
const ARGUMENT_CANARY = "canary-argument-4be1";
const RESTART_AFTER_MS = 300;
const FIRST_BACKOFF_MS = 500;
const SHORT_CALL_TIMEOUT_S = 0.3;
const DEADLINE_INSIDE_SECOND_BACKOFF_S = 0.8;
const LOOPBACK_URL = "http://127.0.0.1:9/mcp";

type ToolSettings = Readonly<Record<string, McpToolSettings>>;

async function fakeHttp(t: TestContext, script: Script): Promise<FakeMcpHttp> {
  const fake = await FakeMcpHttp.start(script);
  t.after(() => fake.close());
  return fake;
}

function stdioFiles(t: TestContext, script: Script): { readonly fakeArgs: readonly string[]; readonly logPath: string } {
  const scratch = temporaryDirectory(t);
  const scriptPath = join(scratch, "script.json");
  const logPath = join(scratch, "log.jsonl");
  writeFileSync(scriptPath, JSON.stringify(script));
  return { fakeArgs: [scriptPath, logPath], logPath };
}

function mcpServers(t: TestContext, server: McpServer): McpServers {
  const servers = new McpServers([server]);
  t.after(() => servers.close());
  return servers;
}

function search(servers: McpServers, args: JsonObject = {}, cancelled = NEVER_CANCELLED): Promise<McpOutcome> {
  return servers.call(SEARCH_ROUTE, args, TENANT, NO_BEARERS, cancelled);
}

function echoed(args: JsonObject): McpOutcome {
  return { kind: "output", value: JSON.stringify(args) };
}

function retries(logs: readonly JsonObject[]): JsonObject[] {
  return logs.filter((logged) => logged.event === MCP_RETRIED);
}

function requests(records: readonly FakeRecord[], method: string): FakeRecord[] {
  return records.filter((record) => record.method === method);
}

type StoppedServer = { readonly servers: McpServers; readonly script: Script; readonly port: number };

async function listedThenStopped(t: TestContext, callTimeoutS?: number): Promise<StoppedServer> {
  const script: Script = { tools: [textTool(SEARCH)], ...EVENT_STREAM_REPLIES_CLOSE_THE_CONNECTION };
  const fake = await fakeHttp(t, script);
  const port = fake.port;
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url, callTimeoutS }));
  await servers.toolDocs(NO_BEARERS);
  await fake.close();
  return { servers, script, port };
}

async function silentProxy(t: TestContext): Promise<LoopbackProxy> {
  const proxy = await startProxy("silent");
  t.after(() => proxy.close());
  return proxy;
}

async function stdioCall(t: TestContext, server: McpStdio): Promise<unknown> {
  const transport = new StdioTransport(server, new AbortController().signal);
  t.after(() => transport.close());
  return await transport.request(TOOLS_CALL, SEARCH_CALL, {}, undefined, new AbortController().signal).then(
    () => assert.fail("the MCP request succeeded"),
    (error: unknown) => error,
  );
}

async function httpCall(
  t: TestContext,
  server: McpHttp,
  headers: Readonly<Record<string, string>> = CALL_HEADERS,
  signal: AbortSignal = new AbortController().signal,
): Promise<unknown> {
  const transport = new HttpTransport(server);
  t.after(() => transport.close());
  return await transport.request(TOOLS_CALL, SEARCH_CALL, headers, undefined, signal).then(
    () => assert.fail("the MCP request succeeded"),
    (error: unknown) => error,
  );
}

test("retry delay matches case table", () => {
  for (const { attempt, reason, idempotent, delay_s } of RETRY_CASES) {
    assert.equal(retryDelayS(attempt, reason, idempotent), delay_s ?? undefined, `${reason} ${attempt} ${idempotent}`);
  }
});

test("http closed port is unsent", async (t) => {
  const failure = await httpCall(t, McpHttp({ name: SERVER, url: `http://127.0.0.1:${await closedPort()}/mcp` }));

  assert.ok(failure instanceof Unsent);
  assert.equal(failure.message, SERVER_UNAVAILABLE);
});

test("http connect timeout is unsent", { timeout: HANGING_TEST_TIMEOUT_MS }, async (t) => {
  const stalling = await silentProxy(t);
  const server = McpHttp({
    name: SERVER,
    url: `https://127.0.0.1:${stalling.port}/mcp`,
    connectTimeoutS: CONNECT_TIMEOUT_S,
  });
  const startedAtMs = performance.now();

  const failure = await httpCall(t, server);

  const elapsedMs = performance.now() - startedAtMs;
  assert.ok(failure instanceof Unsent);
  assert.ok(elapsedMs < UNSENT_WITHIN_MS, `unsent after ${elapsedMs} ms`);
});

test("http header with CR is core defect", async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool("search")] });

  const headers = { ...CALL_HEADERS, "mcp-param-x": "a\rb" };

  const failure = await httpCall(t, McpHttp({ name: SERVER, url: fake.url }), headers);

  assert.ok(failure instanceof CoreDefect);
  assert.equal(failure.message, "MCP request could not be built");
  assert.deepEqual(fake.records, []);
});

test("http drop after request is ambiguous", async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool("search")], faults: { search: "drop" } });

  const failure = await httpCall(t, McpHttp({ name: SERVER, url: fake.url }));

  assert.ok(failure instanceof Fault);
  assert.equal(failure.constructor, Fault);
  assert.deepEqual(
    fake.records.map((record) => record.method),
    [TOOLS_CALL],
  );
});

test("abort before connect is not unsent", { timeout: HANGING_TEST_TIMEOUT_MS }, async (t) => {
  const stalling = await silentProxy(t);
  const server = McpHttp({
    name: SERVER,
    url: `https://127.0.0.1:${stalling.port}/mcp`,
    connectTimeoutS: ABORTED_CONNECT_TIMEOUT_S,
  });
  const stopped = new Error("caller stopped");
  const caller = new AbortController();
  const aborting = setTimeout(() => caller.abort(stopped), ABORT_WHILE_CONNECTING_MS);
  t.after(() => clearTimeout(aborting));

  const failure = await httpCall(t, server, CALL_HEADERS, caller.signal);

  assert.equal(failure, stopped);
});

test("stdio spawn failure is unsent", async (t) => {
  const missing = join(temporaryDirectory(t), "missing-mcp-server");

  const failure = await stdioCall(t, McpStdio({ name: SERVER, command: missing }));

  assert.ok(failure instanceof Unsent);
});

test("stdio child gone before write is unsent", async (t) => {
  const spawned: ChildProcessByStdio<Writable, Readable, null> = spawn(process.execPath, ["-e", ""], {
    stdio: ["pipe", "pipe", "ignore"],
  });
  const child = new Child(spawned);
  t.after(() => child.retired());
  await once(spawned, "exit");
  const write = t.mock.method(spawned.stdin, "write");

  const failure = await child.exchange(1, "{}", new AbortController().signal).then(
    () => assert.fail("the exchange succeeded"),
    (error: unknown) => error,
  );

  assert.ok(child.gone);
  assert.ok(failure instanceof Unsent);
  assert.equal(write.mock.callCount(), 0);
});

test("stdio child exit after read is ambiguous", async (t) => {
  const { fakeArgs, logPath } = stdioFiles(t, { tools: [textTool("search")], faults: { search: "exit" } });

  const failure = await stdioCall(
    t,
    McpStdio({ name: SERVER, command: process.execPath, args: [FAKE_MCP, ...fakeArgs] }),
  );

  assert.ok(failure instanceof Fault);
  assert.equal(failure.constructor, Fault);
  assert.deepEqual(
    readLog(logPath)
      .slice(1)
      .map((entry) => entry.method),
    [TOOLS_CALL],
  );
});

test("reused socket loss is connection lost not connect failed", async (t) => {
  let connections = 0;
  let requests = 0;
  const server = createServer((request, response) => {
    requests += 1;
    if (requests === 1) {
      response.end("ok");
    } else {
      request.socket.destroy();
    }
  });
  server.on("connection", () => {
    connections += 1;
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const pool = new HttpPool(POOL_SOCKETS, {});
  t.after(() => pool.close());
  const url = new URL(`http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`);
  const post = (): Promise<IncomingMessage> =>
    pool.post(url, {
      headers: {},
      body: "{}",
      signal: new AbortController().signal,
      connectTimeoutMs: POOL_CONNECT_TIMEOUT_MS,
    });
  const first = await post();
  first.resume();
  await once(first, "end");
  await new Promise(setImmediate);

  const failure = await post().then(
    () => assert.fail("the reused socket answered"),
    (error: unknown) => error,
  );

  assert.equal(connections, 1);
  assert.ok(failure instanceof ConnectionLost);
  assert.ok(!(failure instanceof ConnectFailed));
});

test("unsent call retried when server returns", async (t) => {
  const { servers, script, port } = await listedThenStopped(t);
  const logs = logCapture(t);
  const returning = sleep(RESTART_AFTER_MS).then(() => FakeMcpHttp.start(script, port));
  t.after(async () => (await returning).close());

  const outcome = await search(servers, { q: ARGUMENT_CANARY });

  const returned = await returning;
  assert.deepEqual(outcome, echoed({ q: ARGUMENT_CANARY }));
  assert.equal(requests(returned.records, TOOLS_CALL).length, 1);
  assert.deepEqual(retries(logs), [
    { event: MCP_RETRIED, level: "warn", server: SERVER, method: TOOLS_CALL, tool: SEARCH, attempt: 2, reason: "unsent" },
  ]);
  assert.equal(JSON.stringify(logs).includes(ARGUMENT_CANARY), false);
});

test("spawn failure retried three times", async (t) => {
  const { fakeArgs, logPath } = stdioFiles(t, { tools: [textTool(SEARCH)] });
  const command = join(temporaryDirectory(t), "mcp-server");
  writeFileSync(command, `#!/bin/sh\nexec "${process.execPath}" "${FAKE_MCP}" "$@"\n`, { mode: 0o755 });
  const servers = mcpServers(t, McpStdio({ name: SERVER, command, args: fakeArgs }));
  await servers.toolDocs(NO_BEARERS);
  const [{ pid }] = readLog(logPath);
  assert.ok(pid !== undefined);
  rmSync(command);
  process.kill(pid, "SIGKILL");
  await until(() => !isAlive(pid));
  const logs = logCapture(t);

  const outcome = await search(servers);

  assert.deepEqual(outcome, UNAVAILABLE);
  assert.deepEqual(
    retries(logs).map(({ attempt, reason }) => ({ attempt, reason })),
    [
      { attempt: 2, reason: "unsent" },
      { attempt: 3, reason: "unsent" },
    ],
  );
});

test("listing retried after dropped page", async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool(SEARCH)], dropFirstListing: true });
  const logs = logCapture(t);

  const docs = await mcpServers(t, McpHttp({ name: SERVER, url: fake.url })).toolDocs(NO_BEARERS);

  assert.equal(docs.length, 1);
  assert.equal(requests(fake.records, TOOLS_LIST).length, 2);
  assert.deepEqual(retries(logs), [
    { event: MCP_RETRIED, level: "warn", server: SERVER, method: TOOLS_LIST, attempt: 2, reason: "unavailable" },
  ]);
});

function searchTool(region: Message): Message {
  return {
    name: SEARCH,
    inputSchema: { type: "object", properties: { region: { type: "string", ...region }, q: { type: "string" } } },
  };
}

const REGION_IN_BODY_ONLY = searchTool({});
const REGION_IN_HEADER = searchTool({ "x-mcp-header": "Region" });
const REGION_ARGUMENTS = { region: "eu", q: "oslo" };

test("header mismatch resends with relisted headers", async (t) => {
  const fake = await fakeHttp(t, { tools: [REGION_IN_BODY_ONLY], faults: { [SEARCH]: "header_mismatch_once" } });
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url }));
  await servers.toolDocs(NO_BEARERS);
  fake.script.tools = [REGION_IN_HEADER];
  const logs = logCapture(t);

  const outcome = await search(servers, REGION_ARGUMENTS);

  assert.deepEqual(outcome, echoed(REGION_ARGUMENTS));
  assert.deepEqual(
    requests(fake.records, TOOLS_CALL).map((sent) => sent.headers?.["mcp-param-region"]),
    [undefined, "eu"],
  );
  assert.deepEqual(
    retries(logs).map(({ attempt, reason }) => ({ attempt, reason })),
    [{ attempt: 2, reason: "header_mismatch" }],
  );
});

test("header mismatch with same headers fails", async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool(SEARCH)], faults: { [SEARCH]: "header_mismatch_once" } });
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url }));
  await servers.toolDocs(NO_BEARERS);

  const outcome = await search(servers);

  assert.deepEqual(outcome, { kind: "failure", message: "MCP error -32020: Header mismatch" });
  assert.equal(requests(fake.records, TOOLS_CALL).length, 1);
});

type CutServer = { readonly server: McpServer; executions(): number };

async function cuttingFirstSend(t: TestContext, transport: "http" | "stdio", tools: ToolSettings): Promise<CutServer> {
  const script: Script = { tools: [textTool(SEARCH)], faults: { [SEARCH]: "drop_once" } };
  if (transport === "stdio") {
    const { fakeArgs, logPath } = stdioFiles(t, script);
    return {
      server: McpStdio({ name: SERVER, command: process.execPath, args: [FAKE_MCP, ...fakeArgs], tools }),
      executions: () => requests(readLog(logPath), TOOLS_CALL).length,
    };
  }
  const fake = await fakeHttp(t, script);
  return {
    server: McpHttp({ name: SERVER, url: fake.url, tools }),
    executions: () => requests(fake.records, TOOLS_CALL).length,
  };
}

const CUT_CALLS = [
  { name: "http opted in", transport: "http", tools: IDEMPOTENT_SEARCH, executions: 2, outcome: echoed({}) },
  { name: "stdio opted in", transport: "stdio", tools: IDEMPOTENT_SEARCH, executions: 2, outcome: echoed({}) },
  { name: "http default", transport: "http", tools: {}, executions: 1, outcome: UNAVAILABLE },
  { name: "stdio default", transport: "stdio", tools: {}, executions: 1, outcome: UNAVAILABLE },
] as const;

test("idempotent tool retried after cut", async (t) => {
  for (const { name, transport, tools, executions, outcome } of CUT_CALLS) {
    await t.test(name, async (t) => {
      const cut = await cuttingFirstSend(t, transport, tools);

      const returned = await search(mcpServers(t, cut.server));

      assert.deepEqual(returned, outcome);
      assert.equal(cut.executions(), executions);
    });
  }
});

test("idempotent hint never retries", async (t) => {
  const hinted = { ...textTool(SEARCH), annotations: { idempotentHint: true } };
  const fake = await fakeHttp(t, { tools: [hinted], faults: { [SEARCH]: "drop_once" } });

  const outcome = await search(mcpServers(t, McpHttp({ name: SERVER, url: fake.url })));

  assert.deepEqual(outcome, UNAVAILABLE);
  assert.equal(requests(fake.records, TOOLS_CALL).length, 1);
});

type FinalCall = {
  readonly name: string;
  readonly fault: FakeFault;
  readonly callTimeoutS?: number;
  readonly outcome: McpOutcome;
};

const FINAL_CALLS: readonly FinalCall[] = [
  {
    name: "rpc error",
    fault: "invalid_arguments",
    outcome: { kind: "failure", message: "MCP error -32602: Invalid params" },
  },
  { name: "tool error", fault: "tool_error", outcome: { kind: "failure", message: "boom" } },
  { name: "invalid result", fault: "malformed", outcome: RESULT_INVALID },
  { name: "compressed result", fault: "gzip", outcome: RESULT_INVALID },
  { name: "oversized result", fault: "oversize", outcome: RESULT_INVALID },
  { name: "call timeout", fault: "hang", callTimeoutS: SHORT_CALL_TIMEOUT_S, outcome: { kind: "timed_out" } },
];
const ONE_TOOL_TOO_MANY = 501;

test("final classes never retried", async (t) => {
  for (const { name, fault, callTimeoutS, outcome } of FINAL_CALLS) {
    await t.test(name, async (t) => {
      const fake = await fakeHttp(t, { tools: [textTool(SEARCH)], faults: { [SEARCH]: fault } });
      const logs = logCapture(t);
      const server = McpHttp({ name: SERVER, url: fake.url, tools: IDEMPOTENT_SEARCH, callTimeoutS });

      const returned = await search(mcpServers(t, server));

      assert.deepEqual(returned, outcome);
      assert.equal(requests(fake.records, TOOLS_CALL).length, 1);
      assert.deepEqual(retries(logs), []);
    });
  }
  await t.test("listing too large", async (t) => {
    const tools = Array.from({ length: ONE_TOOL_TOO_MANY }, (_, index) => textTool(`tool-${index}`));
    const fake = await fakeHttp(t, { tools });
    const logs = logCapture(t);

    const listing = mcpServers(t, McpHttp({ name: SERVER, url: fake.url })).toolDocs(NO_BEARERS);

    await assert.rejects(listing, McpServerUnavailable);
    assert.equal(requests(fake.records, TOOLS_LIST).length, 1);
    assert.deepEqual(retries(logs), []);
  });
});

test("backoff past deadline returns last failure", async (t) => {
  const { servers } = await listedThenStopped(t, DEADLINE_INSIDE_SECOND_BACKOFF_S);
  const logs = logCapture(t);
  const startedAtMs = performance.now();

  const outcome = await search(servers);

  const elapsedMs = performance.now() - startedAtMs;
  assert.deepEqual(outcome, UNAVAILABLE);
  assert.deepEqual(
    retries(logs).map((retried) => retried.attempt),
    [2],
  );
  assert.ok(elapsedMs < DEADLINE_INSIDE_SECOND_BACKOFF_S * 1_000, `failed after ${elapsedMs} ms`);
});

const CONNECT_ABORTS = [
  { name: "cancelled", cancelAfterMs: ABORT_WHILE_CONNECTING_MS, callTimeoutS: undefined, outcome: UNAVAILABLE },
  { name: "deadline", cancelAfterMs: undefined, callTimeoutS: SHORT_CALL_TIMEOUT_S, outcome: { kind: "timed_out" } },
] as const;

test("abort during connect is final", { timeout: HANGING_TEST_TIMEOUT_MS }, async (t) => {
  for (const { name, cancelAfterMs, callTimeoutS, outcome } of CONNECT_ABORTS) {
    await t.test(name, async (t) => {
      const stalling = await silentProxy(t);
      const logs = logCapture(t);
      const server = McpHttp({
        name: SERVER,
        url: `https://127.0.0.1:${stalling.port}/mcp`,
        connectTimeoutS: ABORTED_CONNECT_TIMEOUT_S,
        callTimeoutS,
      });
      const servers = mcpServers(t, server);
      const caller = new AbortController();
      if (cancelAfterMs !== undefined) {
        const cancelling = setTimeout(() => caller.abort(new Error("caller stopped")), cancelAfterMs);
        t.after(() => clearTimeout(cancelling));
      }
      const startedAtMs = performance.now();

      const returned = await search(servers, {}, caller.signal);

      const elapsedMs = performance.now() - startedAtMs;
      await servers.close();
      assert.deepEqual(returned, outcome);
      assert.equal(stalling.connections, 1);
      assert.deepEqual(retries(logs), []);
      assert.ok(elapsedMs < FIRST_BACKOFF_MS, `returned after ${elapsedMs} ms`);
    });
  }
});

test("close during backoff is final", async (t) => {
  const { servers, script, port } = await listedThenStopped(t);
  const logs = logCapture(t);
  const startedAtMs = performance.now();
  const calling = search(servers);
  await until(() => retries(logs).length > 0);
  const returned = await FakeMcpHttp.start(script, port);
  t.after(() => returned.close());

  await servers.close();
  const outcome = await calling;

  const elapsedMs = performance.now() - startedAtMs;
  assert.deepEqual(outcome, UNAVAILABLE);
  assert.ok(elapsedMs < FIRST_BACKOFF_MS, `returned after ${elapsedMs} ms`);
  assert.deepEqual(returned.records, []);
});

test("close during idempotent call is final", { timeout: HANGING_TEST_TIMEOUT_MS }, async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool(SEARCH)], faults: { [SEARCH]: "hang" } });
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url, tools: IDEMPOTENT_SEARCH }));
  const logs = logCapture(t);
  const calling = search(servers);
  await until(() => requests(fake.records, TOOLS_CALL).length > 0);

  await servers.close();
  const outcome = await calling;

  assert.deepEqual(outcome, UNAVAILABLE);
  assert.equal(requests(fake.records, TOOLS_CALL).length, 1);
  assert.deepEqual(retries(logs), []);
});

const HEALTHY_CALL_BOUND_MS = 100;

test("success path costs one request", async (t) => {
  const fake = await fakeHttp(t, { tools: [textTool(SEARCH)] });
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url }));
  await servers.toolDocs(NO_BEARERS);
  const logs = logCapture(t);
  const startedAtMs = performance.now();

  const outcome = await search(servers, { q: "oslo" });

  const elapsedMs = performance.now() - startedAtMs;
  assert.deepEqual(outcome, echoed({ q: "oslo" }));
  assert.equal(requests(fake.records, TOOLS_CALL).length, 1);
  assert.deepEqual(retries(logs), []);
  assert.ok(elapsedMs < HEALTHY_CALL_BOUND_MS, `returned after ${elapsedMs} ms`);
});

test("retries keep in-flight bound", async (t) => {
  const maxInFlight = 16;
  const concurrentCalls = 64;
  const maxSendsPerCall = 3;
  const slotsHeldThroughBackoffMs = (concurrentCalls / maxInFlight) * FIRST_BACKOFF_MS;
  const queries = Array.from({ length: concurrentCalls }, (_, index) => `q${index}`);
  const fake = await fakeHttp(t, { tools: [textTool(SEARCH)], faults: { [SEARCH]: "drop_once" }, delayMs: 20 });
  const servers = mcpServers(t, McpHttp({ name: SERVER, url: fake.url, maxInFlight, tools: IDEMPOTENT_SEARCH }));
  await servers.toolDocs(NO_BEARERS);
  const startedAtMs = performance.now();

  const outcomes = await Promise.all(queries.map((q) => search(servers, { q })));

  const elapsedMs = performance.now() - startedAtMs;
  const sent = requests(fake.records, TOOLS_CALL).map((record) => JSON.stringify(record.params?.arguments));
  const mostSendsPerCall = Math.max(...queries.map((q) => sent.filter((args) => args === JSON.stringify({ q })).length));
  t.diagnostic(
    `${concurrentCalls} calls, first send of each cut: ${Math.round(elapsedMs)} ms, ` +
      `max concurrency ${fake.maxConcurrency}, most sends per call ${mostSendsPerCall}`,
  );
  assert.deepEqual(
    outcomes,
    queries.map((q) => echoed({ q })),
  );
  assert.ok(fake.maxConcurrency <= maxInFlight, `max concurrency ${fake.maxConcurrency}`);
  assert.ok(mostSendsPerCall <= maxSendsPerCall, `most sends per call ${mostSendsPerCall}`);
  assert.ok(elapsedMs < slotsHeldThroughBackoffMs, `took ${elapsedMs} ms`);
});

test("delay at or past remaining budget is final", () => {
  assert.equal(retryDelayWithinS(1, "unsent", true, 0.5), undefined);
  assert.equal(retryDelayWithinS(2, "unsent", true, 0.9), undefined);
  assert.equal(retryDelayWithinS(1, "unsent", true, 0.51), 0.5);
});

test("idempotent must be a boolean", () => {
  const notABoolean = "yes" as unknown as boolean;

  assert.throws(
    () => McpHttp({ name: SERVER, url: LOOPBACK_URL, tools: { t: { idempotent: notABoolean } } }),
    new TypeError("idempotent must be a boolean"),
  );
});
