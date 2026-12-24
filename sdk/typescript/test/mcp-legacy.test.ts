import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import type { JsonObject, McpRoute } from "../src/core.ts";
import { McpLegacyServer, McpServerUnavailable } from "../src/errors.ts";
import {
  Fault,
  HttpTransport,
  McpHttp,
  McpServers,
  McpStdio,
  StdioTransport,
  Unsent,
  isSessionId,
  serverRequestReply,
  type McpOutcome,
  type McpServer,
} from "../src/mcp.ts";
import {
  FakeMcpHttp,
  LEGACY_PROTOCOL_VERSION,
  SESSION_ID,
  readLog,
  textTool,
  type FakeRecord,
  type Script,
} from "./fake-mcp.ts";
import { isAlive, until } from "./observing.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { logCapture } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

clearProxyEnv();

type FakeServer<Server extends McpServer = McpServer> = { readonly server: Server; records(): FakeRecord[] };

type Era = { readonly name: string; readonly transport: "stdio" | "http"; readonly script: Script };

const FAKE_MCP = fileURLToPath(new URL("./fake-mcp.ts", import.meta.url));
const PACKAGE_VERSION = (
  JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")) as { readonly version: string }
).version;
const SERVER = "docs";
const SEARCH = "search";
const TOOLS_LIST = "tools/list";
const TOOLS_CALL = "tools/call";
const DISCOVER = "server/discover";
const INITIALIZE = "initialize";
const INITIALIZED = "notifications/initialized";
const TENANT = "tenant-a";
const NO_BEARERS = {};
const NEVER_CANCELLED = new AbortController().signal;
const SEARCH_ROUTE: McpRoute = {
  server: SERVER,
  tool: SEARCH,
  headers: { "Mcp-Method": TOOLS_CALL, "Mcp-Name": SEARCH },
};
const CANCELLED = "notifications/cancelled";
const OSLO = { q: "oslo" };
const OSLO_ECHOED: McpOutcome = { kind: "output", value: '{"q":"oslo"}' };
const UNAVAILABLE: McpOutcome = { kind: "failure", message: "MCP server unavailable" };
const MODERN_TOOLS: Script = { tools: [textTool(SEARCH)] };
const LEGACY_TOOLS: Script = { ...MODERN_TOOLS, legacyVersion: LEGACY_PROTOCOL_VERSION };
const STATELESS_LEGACY_TOOLS: Script = { ...LEGACY_TOOLS, stateless: true };
const OLDER_VERSION = "2025-06-18";
const REFUSAL = 'MCP server "docs" does not speak protocol version 2026-07-28 or 2025-11-25';
const PROBE_TIMEOUT_TEST_MS = 20_000;
const CONCURRENT_STARTS = 8;
const MAX_REQUEST_ID_CHARS = 256;
const MAX_SESSION_ID_CHARS = 1024;
const SESSION_CANARY = "canary-session-5f0a";

function stdioServer(t: TestContext, script: Script): FakeServer<McpStdio> {
  const scratch = temporaryDirectory(t);
  const scriptPath = join(scratch, "script.json");
  const logPath = join(scratch, "log.jsonl");
  writeFileSync(scriptPath, JSON.stringify(script));
  return {
    server: McpStdio({ name: SERVER, command: process.execPath, args: [FAKE_MCP, scriptPath, logPath] }),
    records: () => readLog(logPath),
  };
}

async function httpServer(t: TestContext, script: Script): Promise<FakeServer<McpHttp>> {
  const fake = await FakeMcpHttp.start(script);
  t.after(() => fake.close());
  return { server: McpHttp({ name: SERVER, url: fake.url }), records: () => [...fake.records] };
}

function mcpServers(t: TestContext, server: McpServer): McpServers {
  const servers = new McpServers([server]);
  t.after(() => servers.close());
  return servers;
}

function search(servers: McpServers, args: JsonObject = OSLO): Promise<McpOutcome> {
  return servers.call(SEARCH_ROUTE, args, TENANT, NO_BEARERS, NEVER_CANCELLED);
}

function methods(records: readonly FakeRecord[]): unknown[] {
  return records.flatMap((record) => (record.method === undefined ? [] : [record.method]));
}

function count(records: readonly FakeRecord[], method: string): number {
  return methods(records).filter((recorded) => recorded === method).length;
}

function mcpHeaders(record: FakeRecord): Record<string, unknown> {
  return Object.fromEntries(Object.entries(record.headers ?? {}).filter(([name]) => name.startsWith("mcp-")));
}

function childPids(records: readonly FakeRecord[]): number[] {
  return records.flatMap(({ event, pid }) => (event === "started" && pid !== undefined ? [pid] : []));
}

async function fakeServer(t: TestContext, { transport, script }: Era): Promise<FakeServer> {
  return transport === "stdio" ? stdioServer(t, script) : await httpServer(t, script);
}

function stdioTransport(t: TestContext, server: McpStdio): StdioTransport {
  const transport = new StdioTransport(server, new AbortController().signal);
  t.after(() => transport.close());
  return transport;
}

function failureOf(pending: Promise<unknown>): Promise<unknown> {
  return pending.then(
    () => assert.fail("the MCP operation succeeded"),
    (error: unknown) => error,
  );
}

test("stdio 2025-11-25 wire steps", async (t) => {
  const mcp = stdioServer(t, LEGACY_TOOLS);
  const servers = mcpServers(t, mcp.server);

  await servers.toolDocs(NO_BEARERS);
  const outcome = await search(servers);

  assert.deepEqual(outcome, OSLO_ECHOED);
  const requests = mcp.records().filter((record) => record.method !== undefined);
  assert.deepEqual(methods(requests), [DISCOVER, INITIALIZE, INITIALIZED, TOOLS_LIST, TOOLS_CALL]);
  assert.deepEqual(requests[1].params, {
    protocolVersion: LEGACY_PROTOCOL_VERSION,
    capabilities: {},
    clientInfo: { name: "hawser-agents", version: PACKAGE_VERSION },
  });
  assert.deepEqual(
    requests.slice(1).map((record) => "meta" in record),
    [false, false, false, false],
  );
});

test("http non-modern 400 falls back", async (t) => {
  for (const body of ["empty", "text", -32000] as const) {
    await t.test(String(body), async (t) => {
      const mcp = await httpServer(t, { ...LEGACY_TOOLS, rejection: { status: 400, body } });
      const servers = mcpServers(t, mcp.server);
      const logs = logCapture(t);

      await servers.toolDocs(NO_BEARERS);

      assert.deepEqual(methods(mcp.records()), [TOOLS_LIST, INITIALIZE, INITIALIZED, TOOLS_LIST]);
      const retried = logs.filter((logged) => logged.event === "mcp_retried");
      assert.deepEqual(
        retried.map(({ method, attempt, reason }) => ({ method, attempt, reason })),
        [{ method: TOOLS_LIST, attempt: 2, reason: "unsent" }],
      );
    });
  }
});

const ERAS: readonly Era[] = [
  { name: "modern-stdio", transport: "stdio", script: MODERN_TOOLS },
  { name: "modern-http", transport: "http", script: MODERN_TOOLS },
  { name: "stdio-2025-11-25", transport: "stdio", script: LEGACY_TOOLS },
  { name: "http-2025-11-25-stateful", transport: "http", script: LEGACY_TOOLS },
  { name: "http-2025-11-25-stateless", transport: "http", script: STATELESS_LEGACY_TOOLS },
];

test("list and call per era", async (t) => {
  for (const era of ERAS) {
    await t.test(era.name, async (t) => {
      const mcp = await fakeServer(t, era);
      const servers = mcpServers(t, mcp.server);

      const docs = await servers.toolDocs(NO_BEARERS);
      const outcome = await search(servers);

      assert.equal(docs.length, 1);
      assert.deepEqual(outcome, OSLO_ECHOED);
    });
  }
});

test("stdio probe without reply falls back", { timeout: PROBE_TIMEOUT_TEST_MS }, async (t) => {
  const mcp = stdioServer(t, { ...LEGACY_TOOLS, ignoreDiscover: true });
  const servers = mcpServers(t, mcp.server);

  const docs = await servers.toolDocs(NO_BEARERS);

  assert.equal(docs.length, 1);
  assert.deepEqual(methods(mcp.records()), [DISCOVER, CANCELLED, INITIALIZE, INITIALIZED, TOOLS_LIST]);
});

test("stdio respawned child is initialized", async (t) => {
  const mcp = stdioServer(t, { ...LEGACY_TOOLS, faults: { [SEARCH]: "drop_once" } });
  const servers = mcpServers(t, mcp.server);
  await servers.toolDocs(NO_BEARERS);

  const outcomes = [await search(servers), await search(servers)];

  assert.deepEqual(outcomes, [UNAVAILABLE, OSLO_ECHOED]);
  const records = mcp.records();
  const respawned = records.slice(records.findLastIndex((record) => record.event === "started") + 1);
  assert.equal(childPids(records).length, 2);
  assert.deepEqual(methods(respawned), [INITIALIZE, INITIALIZED, TOOLS_CALL]);
  assert.equal(count(records, DISCOVER), 1);
});

const FAILED_HANDSHAKES = [
  { name: "error answer", script: { ...LEGACY_TOOLS, initializeFault: "error" }, error: "McpLegacy" },
  { name: OLDER_VERSION, script: { ...LEGACY_TOOLS, legacyVersion: OLDER_VERSION }, error: "McpLegacy" },
  { name: "no reply", script: { ...LEGACY_TOOLS, initializeFault: "hang" }, error: "McpFault" },
] as const;

test("stdio handshake failure kills child", { timeout: PROBE_TIMEOUT_TEST_MS }, async (t) => {
  for (const { name, script, error } of FAILED_HANDSHAKES) {
    await t.test(name, async (t) => {
      const mcp = stdioServer(t, script);
      const transport = stdioTransport(t, mcp.server);

      const failure = await failureOf(transport.negotiate(NEVER_CANCELLED));

      assert.ok(failure instanceof Fault);
      assert.deepEqual([failure.name, failure.message], [error, "MCP server unavailable"]);
      const [pid] = childPids(mcp.records());
      assert.equal(isAlive(pid), false);
    });
  }
});

test("stdio server requests answered", async (t) => {
  const serverRequests = [
    { jsonrpc: "2.0", id: "ping-1", method: "ping" },
    { jsonrpc: "2.0", id: 7, method: "sampling/createMessage", params: { messages: [] } },
    { jsonrpc: "2.0", id: "i".repeat(MAX_REQUEST_ID_CHARS + 1), method: "ping" },
    { jsonrpc: "2.0", id: "ping-last", method: "ping" },
  ];
  const mcp = stdioServer(t, { ...LEGACY_TOOLS, serverRequests });
  const servers = mcpServers(t, mcp.server);

  await servers.toolDocs(NO_BEARERS);

  await until(() => mcp.records().some((record) => record.id === "ping-last"));
  const answered = mcp.records().filter((record) => "result" in record || "error" in record);
  assert.deepEqual(
    answered.map(({ id, result, error }) => [id, result ?? (error as { readonly code: number }).code]),
    [
      ["ping-1", {}],
      [7, -32601],
      ["ping-last", {}],
    ],
  );
});

test("server request reply answers ids up to 256 chars and ignores notifications", () => {
  const longestId = "i".repeat(MAX_REQUEST_ID_CHARS);

  assert.deepEqual(serverRequestReply({ jsonrpc: "2.0", id: longestId, method: "ping" }), {
    jsonrpc: "2.0",
    id: longestId,
    result: {},
  });
  assert.equal(serverRequestReply({ jsonrpc: "2.0", method: "ping" }), undefined);
});

test("http modern 400 stays modern", async (t) => {
  const mcp = await httpServer(t, { ...MODERN_TOOLS, rejection: { status: 400, body: -32022 } });
  const servers = mcpServers(t, mcp.server);

  const failure = await failureOf(servers.toolDocs(NO_BEARERS));

  assert.ok(failure instanceof McpServerUnavailable);
  assert.equal(count(mcp.records(), INITIALIZE), 0);
});

test("http era fixed after first modern answer", async (t) => {
  const mcp = await httpServer(t, { ...MODERN_TOOLS, faults: { [SEARCH]: "bad_request" } });
  const servers = mcpServers(t, mcp.server);
  await servers.toolDocs(NO_BEARERS);

  const outcome = await search(servers);

  assert.deepEqual(outcome, UNAVAILABLE);
  assert.deepEqual(methods(mcp.records()), [TOOLS_LIST, TOOLS_CALL]);
});

test("http legacy request headers", async (t) => {
  const mcp = await httpServer(t, LEGACY_TOOLS);
  const servers = mcpServers(t, mcp.server);
  await servers.toolDocs(NO_BEARERS);

  await search(servers);

  const [, initialize, ...legacy] = mcp.records();
  assert.deepEqual(mcpHeaders(initialize), {});
  assert.deepEqual(
    legacy.map((record) => [record.method, mcpHeaders(record), "meta" in record]),
    [INITIALIZED, TOOLS_LIST, TOOLS_CALL].map((method) => [
      method,
      { "mcp-protocol-version": LEGACY_PROTOCOL_VERSION, "mcp-session-id": SESSION_ID },
      false,
    ]),
  );
});

test("http stateless legacy sends no session", async (t) => {
  const mcp = await httpServer(t, STATELESS_LEGACY_TOOLS);
  const servers = mcpServers(t, mcp.server);
  await servers.toolDocs(NO_BEARERS);

  await search(servers);

  const sent = mcp.records().map((record) => record.headers?.["mcp-session-id"]);
  assert.deepEqual(sent, [undefined, undefined, undefined, undefined, undefined]);
});

const INVALID_SESSION_IDS = [
  "",
  `${SESSION_CANARY} a b`,
  SESSION_CANARY.padEnd(MAX_SESSION_ID_CHARS + 1, "x"),
  `${SESSION_CANARY}\u00e9`,
];

test("invalid session id rejected", async (t) => {
  for (const sessionId of INVALID_SESSION_IDS) {
    await t.test(`${sessionId.length} chars`, async (t) => {
      const mcp = await httpServer(t, { ...LEGACY_TOOLS, sessionId });
      const servers = mcpServers(t, mcp.server);
      const logs = logCapture(t);

      const failure = await failureOf(servers.toolDocs(NO_BEARERS));

      assert.ok(failure instanceof McpServerUnavailable);
      assert.ok(failure.cause instanceof Fault);
      assert.equal(failure.cause.message, "MCP result invalid");
      assert.deepEqual(methods(mcp.records()), [TOOLS_LIST, INITIALIZE]);
      const kept = `${failure.message}${failure.cause.message}${JSON.stringify(logs)}`;
      assert.equal(kept.includes(SESSION_CANARY), false);
    });
  }
});

test("session id accepts 1 to 1024 visible ASCII chars", () => {
  const cases = [
    ["!~", true],
    ["s".repeat(MAX_SESSION_ID_CHARS), true],
    ["a\u0020", false],
    ["a\u007f", false],
  ] as const;

  for (const [sessionId, accepted] of cases) {
    assert.equal(isSessionId(sessionId), accepted, JSON.stringify(sessionId));
  }
});

const OLDER_SERVERS: readonly Era[] = [
  { name: `stdio ${OLDER_VERSION}`, transport: "stdio", script: { ...LEGACY_TOOLS, legacyVersion: OLDER_VERSION } },
  { name: `http ${OLDER_VERSION}`, transport: "http", script: { ...LEGACY_TOOLS, legacyVersion: OLDER_VERSION } },
  { name: "http 404", transport: "http", script: { ...MODERN_TOOLS, rejection: { status: 404, body: "text" } } },
  { name: "http 405", transport: "http", script: { ...MODERN_TOOLS, rejection: { status: 405, body: "text" } } },
];

test("older server refused", async (t) => {
  for (const era of OLDER_SERVERS) {
    await t.test(era.name, async (t) => {
      const mcp = await fakeServer(t, era);
      const servers = mcpServers(t, mcp.server);

      const failure = await failureOf(servers.toolDocs(NO_BEARERS));

      assert.ok(failure instanceof McpLegacyServer);
      assert.equal(failure.message, REFUSAL);
      assert.equal(count(mcp.records(), TOOLS_LIST) + count(mcp.records(), TOOLS_CALL), era.transport === "http" ? 1 : 0);
    });
  }
});

test("era negotiation single flight", async (t) => {
  await t.test("stdio", async (t) => {
    const mcp = stdioServer(t, LEGACY_TOOLS);
    const transport = stdioTransport(t, mcp.server);

    await Promise.all(Array.from({ length: CONCURRENT_STARTS }, () => transport.negotiate(NEVER_CANCELLED)));

    assert.deepEqual([count(mcp.records(), DISCOVER), count(mcp.records(), INITIALIZE)], [1, 1]);
  });
  await t.test("http", async (t) => {
    const mcp = await httpServer(t, LEGACY_TOOLS);
    const transport = new HttpTransport(mcp.server);
    t.after(() => transport.close());

    const failures = await Promise.all(
      Array.from({ length: CONCURRENT_STARTS }, () =>
        failureOf(transport.request(TOOLS_LIST, {}, {}, undefined, NEVER_CANCELLED)),
      ),
    );

    assert.ok(failures.every((failure) => failure instanceof Unsent));
    assert.deepEqual([count(mcp.records(), TOOLS_LIST), count(mcp.records(), INITIALIZE)], [CONCURRENT_STARTS, 1]);
  });
});
