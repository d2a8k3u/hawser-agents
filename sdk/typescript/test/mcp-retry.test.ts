import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcessByStdio } from "node:child_process";
import { once } from "node:events";
import { readFileSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import type { Readable, Writable } from "node:stream";
import { fileURLToPath } from "node:url";

import { CoreDefect } from "../src/errors.ts";
import { ConnectFailed, ConnectionLost, HttpPool } from "../src/http-pool.ts";
import {
  Child,
  Fault,
  HttpTransport,
  McpHttp,
  McpStdio,
  StdioTransport,
  Unsent,
  retryDelayS,
  type RetryReason,
} from "../src/mcp.ts";
import { FakeMcpHttp, closedPort, textTool, type Script } from "./fake-mcp.ts";
import { startProxy, type LoopbackProxy } from "./loopback-proxy.ts";
import { clearProxyEnv } from "./proxy-env.ts";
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

async function fakeHttp(t: TestContext, script: Script): Promise<FakeMcpHttp> {
  const fake = await FakeMcpHttp.start(script);
  t.after(() => fake.close());
  return fake;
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
  const scratch = temporaryDirectory(t);
  const scriptPath = join(scratch, "script.json");
  const logPath = join(scratch, "log.jsonl");
  writeFileSync(scriptPath, JSON.stringify({ tools: [textTool("search")], faults: { search: "exit" } }));

  const failure = await stdioCall(
    t,
    McpStdio({ name: SERVER, command: process.execPath, args: [FAKE_MCP, scriptPath, logPath] }),
  );

  assert.ok(failure instanceof Fault);
  assert.equal(failure.constructor, Fault);
  const logged = readFileSync(logPath, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => JSON.parse(line) as { readonly method?: string });
  assert.deepEqual(
    logged.slice(1).map((entry) => entry.method),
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
