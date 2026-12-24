import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";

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
  type Bearers,
  type McpHttpOptions,
  type McpOutcome,
  type McpServer,
} from "../src/mcp.ts";
import {
  FakeMcpHttp,
  HANG_MS,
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

const REOPENED_SESSION_ID = `${SESSION_ID}-2`;

type ListedSession = { readonly fake: FakeMcpHttp; readonly servers: McpServers };

async function listedSession(
  t: TestContext,
  script: Partial<Script> = {},
  options: Partial<McpHttpOptions> = {},
  bearers: Bearers = NO_BEARERS,
): Promise<ListedSession> {
  const fake = await FakeMcpHttp.start({ ...LEGACY_TOOLS, ...script });
  const servers = new McpServers([McpHttp({ name: SERVER, url: fake.url, ...options })]);
  t.after(() => servers.close());
  t.after(() => fake.close());
  await servers.toolDocs(bearers);
  return { fake, servers };
}

function sessionIds(records: readonly FakeRecord[], method: string): unknown[] {
  return records.filter((record) => record.method === method).map((record) => record.headers?.["mcp-session-id"]);
}

function retries(logs: readonly JsonObject[]): JsonObject[] {
  return logs
    .filter((logged) => logged.event === "mcp_retried")
    .map(({ method, attempt, reason }) => ({ method, attempt, reason }));
}

test("session expiry reopens and resends", async (t) => {
  const { fake, servers } = await listedSession(t);
  const logs = logCapture(t);
  const beforeExpiry = await search(servers);
  fake.expireSessions();

  const afterExpiry = await search(servers);

  assert.deepEqual([beforeExpiry, afterExpiry], [OSLO_ECHOED, OSLO_ECHOED]);
  assert.deepEqual(sessionIds(fake.records, TOOLS_CALL), [SESSION_ID, SESSION_ID, REOPENED_SESSION_ID]);
  assert.equal(count(fake.records, INITIALIZE), 2);
  assert.deepEqual(retries(logs), [{ method: TOOLS_CALL, attempt: 2, reason: "unsent" }]);
});

const REFUSED_SESSION_CALLS = [
  { name: "default", tools: {}, sends: 2, opens: 2 },
  { name: "idempotent", tools: { [SEARCH]: { idempotent: true } }, sends: 3, opens: 3 },
] as const;

test("session expired on every request is unavailable", async (t) => {
  for (const { name, tools, sends, opens } of REFUSED_SESSION_CALLS) {
    await t.test(name, async (t) => {
      const { fake, servers } = await listedSession(t, {}, { tools });
      fake.refuseSessionRequests();

      const outcome = await search(servers);

      assert.deepEqual(outcome, UNAVAILABLE);
      assert.deepEqual([count(fake.records, TOOLS_CALL), count(fake.records, INITIALIZE)], [sends, opens]);
    });
  }
});

test("session expired before any answer is replaced by the next call", async (t) => {
  const { fake, servers } = await listedSession(t);
  fake.refuseSessionRequests();
  const refused = await search(servers);
  fake.acceptSessionRequests();
  fake.expireSessions();

  const recovered = await search(servers);

  assert.deepEqual([refused, recovered], [UNAVAILABLE, OSLO_ECHOED]);
});

const LATE_EXPIRY_NOTICE_MS = 200;

test("concurrent expiry reopens once", async (t) => {
  const { fake, servers } = await listedSession(t, { everySecondRefusalDelayMs: LATE_EXPIRY_NOTICE_MS });
  fake.expireSessions();

  const outcomes = await Promise.all(Array.from({ length: CONCURRENT_STARTS }, () => search(servers)));

  assert.deepEqual(outcomes, Array.from({ length: CONCURRENT_STARTS }, () => OSLO_ECHOED));
  const onExpiredSession = sessionIds(fake.records, TOOLS_CALL).filter((sessionId) => sessionId === SESSION_ID);
  assert.deepEqual([onExpiredSession.length, count(fake.records, INITIALIZE)], [CONCURRENT_STARTS, 2]);
});

const OPENING_BEARER = "opening-bearer-3c1d";
const OPENING_AUTHORIZATION = `Bearer ${OPENING_BEARER}`;
const OPENING_BEARERS: Bearers = { [SERVER]: OPENING_BEARER };
const ROTATED_BEARER = "rotated-bearer-8e4b";
const ROTATED_AUTHORIZATION = `Bearer ${ROTATED_BEARER}`;
const ROTATED_BEARERS: Bearers = { [SERVER]: ROTATED_BEARER };
const OPENING_SESSION = [SESSION_ID, OPENING_AUTHORIZATION];
const ROTATED_SESSION = [REOPENED_SESSION_ID, ROTATED_AUTHORIZATION];
const NOTIFY_TIMEOUT_MS = 2_000;
const BACKGROUND_POST_SLACK_MS = 1_000;
const SESSION_END_FAILED = "mcp_session_end_failed";

function credentials({ headers }: FakeRecord): unknown[] {
  return [headers?.["mcp-session-id"], headers?.authorization];
}

function sessionEnds(records: readonly FakeRecord[]): unknown[][] {
  return records.filter((record) => record.verb === "DELETE").map(credentials);
}

function searchAs(servers: McpServers, bearers: Bearers, cancelled = NEVER_CANCELLED): Promise<McpOutcome> {
  return servers.call(SEARCH_ROUTE, OSLO, TENANT, bearers, cancelled);
}

function warnings(logs: readonly JsonObject[], event: string): JsonObject[] {
  return logs.filter((logged) => logged.event === event);
}

async function closedWithinMs(servers: McpServers): Promise<number> {
  const closingAtMs = performance.now();
  await servers.close();
  return performance.now() - closingAtMs;
}

type SessionEnd = {
  readonly name: string;
  readonly script: Partial<Script>;
  readonly laterBearers: readonly Bearers[];
  readonly ended: readonly unknown[][];
  readonly failures: number;
};

const SESSION_ENDS: readonly SessionEnd[] = [
  { name: "204", script: { sessionEndStatus: 204 }, laterBearers: [], ended: [OPENING_SESSION], failures: 0 },
  { name: "404", script: { sessionEndStatus: 404 }, laterBearers: [], ended: [OPENING_SESSION], failures: 0 },
  { name: "405", script: { sessionEndStatus: 405 }, laterBearers: [], ended: [OPENING_SESSION], failures: 0 },
  { name: "500", script: { sessionEndStatus: 500 }, laterBearers: [], ended: [OPENING_SESSION], failures: 1 },
  {
    name: "hung with two sessions",
    script: { holdMs: { session_end: HANG_MS } },
    laterBearers: [ROTATED_BEARERS],
    ended: [OPENING_SESSION, ROTATED_SESSION],
    failures: 2,
  },
];

test("close deletes session with opening bearer", async (t) => {
  for (const { name, script, laterBearers, ended, failures } of SESSION_ENDS) {
    await t.test(name, async (t) => {
      const { fake, servers } = await listedSession(t, script, {}, OPENING_BEARERS);
      const logs = logCapture(t);
      for (const bearers of laterBearers) {
        await searchAs(servers, bearers);
      }

      const closingTookMs = await closedWithinMs(servers);

      assert.deepEqual(sessionEnds(fake.records).sort(), ended);
      assert.deepEqual(
        warnings(logs, SESSION_END_FAILED),
        Array.from({ length: failures }, () => ({ event: SESSION_END_FAILED, level: "warn", server: SERVER })),
      );
      assert.ok(closingTookMs < NOTIFY_TIMEOUT_MS + BACKGROUND_POST_SLACK_MS, `close took ${closingTookMs} ms`);
    });
  }
});

test("stateless session sends no delete", async (t) => {
  const { fake, servers } = await listedSession(t, { stateless: true });

  await servers.close();

  assert.deepEqual(sessionEnds(fake.records), []);
});

const SHORT_CALL_TIMEOUT_S = 0.3;
const ACKNOWLEDGED_NOTICE_HOLD_MS = 200;
const TIMED_OUT: McpOutcome = { kind: "timed_out" };
const NOTICE_AND_SESSION_END = 2;
const SESSION_END_ONLY = 1;
const ABANDONMENTS = [
  {
    name: "call timeout",
    callTimeoutS: SHORT_CALL_TIMEOUT_S,
    cancels: false,
    outcome: TIMED_OUT,
    noticeHoldMs: ACKNOWLEDGED_NOTICE_HOLD_MS,
    acknowledged: NOTICE_AND_SESSION_END,
  },
  {
    name: "cancelled",
    callTimeoutS: undefined,
    cancels: true,
    outcome: UNAVAILABLE,
    noticeHoldMs: ACKNOWLEDGED_NOTICE_HOLD_MS,
    acknowledged: NOTICE_AND_SESSION_END,
  },
  {
    name: "hung notice",
    callTimeoutS: SHORT_CALL_TIMEOUT_S,
    cancels: false,
    outcome: TIMED_OUT,
    noticeHoldMs: HANG_MS,
    acknowledged: SESSION_END_ONLY,
  },
] as const;

test("abandoned request sends cancel notice", async (t) => {
  for (const { name, callTimeoutS, cancels, outcome, noticeHoldMs, acknowledged } of ABANDONMENTS) {
    await t.test(name, async (t) => {
      const script: Partial<Script> = { faults: { [SEARCH]: "hang" }, holdMs: { cancel_notice: noticeHoldMs } };
      const { fake, servers } = await listedSession(t, script, { callTimeoutS }, OPENING_BEARERS);
      const caller = new AbortController();

      const calling = searchAs(servers, OPENING_BEARERS, caller.signal);
      await until(() => count(fake.records, TOOLS_CALL) === 1);
      if (cancels) {
        caller.abort();
      }
      const abandoned = await calling;
      const closingTookMs = await closedWithinMs(servers);

      assert.deepEqual(abandoned, outcome);
      const [call] = fake.records.filter((record) => record.method === TOOLS_CALL);
      const notices = fake.records.filter((record) => record.method === CANCELLED);
      assert.deepEqual(
        notices.map((notice) => [notice.params, ...credentials(notice)]),
        [[{ requestId: call.id }, SESSION_ID, OPENING_AUTHORIZATION]],
      );
      assert.equal(fake.records.filter((record) => record.event === "acknowledged").length, acknowledged);
      assert.ok(closingTookMs < NOTIFY_TIMEOUT_MS + BACKGROUND_POST_SLACK_MS, `close took ${closingTookMs} ms`);
    });
  }
});

test("rotated bearer opens new session", async (t) => {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);

  const outcome = await searchAs(servers, ROTATED_BEARERS);
  const endedBeforeClose = sessionEnds(fake.records);
  await servers.close();

  assert.deepEqual(outcome, OSLO_ECHOED);
  const authorizations = (sent: readonly FakeRecord[]): unknown[] => sent.map((record) => credentials(record)[1]);
  const initializes = fake.records.filter((record) => record.method === INITIALIZE);
  const inOpeningSession = fake.records.filter((record) => credentials(record)[0] === SESSION_ID);
  assert.deepEqual(authorizations(initializes), [OPENING_AUTHORIZATION, ROTATED_AUTHORIZATION]);
  assert.deepEqual(sessionIds(fake.records, TOOLS_CALL), [REOPENED_SESSION_ID]);
  assert.deepEqual(endedBeforeClose, []);
  assert.deepEqual(sessionEnds(fake.records).sort(), [OPENING_SESSION, ROTATED_SESSION]);
  assert.deepEqual([...new Set(authorizations(inOpeningSession))], [OPENING_AUTHORIZATION]);
});

const RUNS_PER_BEARER = 4;
const CALLS_PER_RUN = 5;
const OVERLAPPING_CALLS = 2 * RUNS_PER_BEARER * CALLS_PER_RUN;

async function runAs(servers: McpServers, bearers: Bearers): Promise<McpOutcome[]> {
  const outcomes: McpOutcome[] = [];
  for (let call = 0; call < CALLS_PER_RUN; call += 1) {
    outcomes.push(await searchAs(servers, bearers));
  }
  return outcomes;
}

function callsIn(records: readonly FakeRecord[], session: readonly unknown[]): number {
  const sent = records.filter((record) => record.method === TOOLS_CALL).map(credentials);
  return sent.filter((pair) => pair[0] === session[0] && pair[1] === session[1]).length;
}

test("overlapping bearers keep their sessions", async (t) => {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);
  const runs = Array.from({ length: RUNS_PER_BEARER }, () => [OPENING_BEARERS, ROTATED_BEARERS]).flat();

  const outcomes = (await Promise.all(runs.map((bearers) => runAs(servers, bearers)))).flat();
  const endedBeforeClose = sessionEnds(fake.records);

  assert.deepEqual(
    outcomes,
    Array.from({ length: OVERLAPPING_CALLS }, () => OSLO_ECHOED),
  );
  assert.equal(count(fake.records, INITIALIZE), 2);
  assert.deepEqual(endedBeforeClose, []);
  assert.deepEqual(
    [callsIn(fake.records, OPENING_SESSION), callsIn(fake.records, ROTATED_SESSION)],
    [OVERLAPPING_CALLS / 2, OVERLAPPING_CALLS / 2],
  );
});

const THIRD_BEARER = "third-bearer-1a7f";
const THIRD_BEARERS: Bearers = { [SERVER]: THIRD_BEARER };
const THIRD_SESSION = [`${SESSION_ID}-3`, `Bearer ${THIRD_BEARER}`];

type EvictedInUse = ListedSession & { readonly held: Promise<McpOutcome>; readonly release: () => void };

async function sessionEvictedInUse(t: TestContext): Promise<EvictedInUse> {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);
  const release = fake.holdNext(TOOLS_CALL);
  const held = searchAs(servers, OPENING_BEARERS);
  await until(() => count(fake.records, TOOLS_CALL) === 1);
  const others = [await searchAs(servers, ROTATED_BEARERS), await searchAs(servers, THIRD_BEARERS)];
  assert.deepEqual(others, [OSLO_ECHOED, OSLO_ECHOED]);
  return { fake, servers, held, release };
}

test("third bearer evicts least recently used session", async (t) => {
  const { fake, held, release } = await sessionEvictedInUse(t);
  const endedWhileInUse = sessionEnds(fake.records);

  release();
  const outcome = await held;
  await until(() => sessionEnds(fake.records).length > 0);

  assert.deepEqual(outcome, OSLO_ECHOED);
  assert.equal(count(fake.records, INITIALIZE), 3);
  assert.deepEqual(endedWhileInUse, []);
  assert.deepEqual(sessionEnds(fake.records), [OPENING_SESSION]);
});

test("close deletes an evicted session still in use", async (t) => {
  const { fake, servers, held, release } = await sessionEvictedInUse(t);

  await servers.close();
  release();
  await held;

  assert.deepEqual(sessionEnds(fake.records).sort(), [OPENING_SESSION, ROTATED_SESSION, THIRD_SESSION]);
});

test("request keeps its session from eviction by a third bearer", async (t) => {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);
  await searchAs(servers, ROTATED_BEARERS);
  await searchAs(servers, OPENING_BEARERS);

  await searchAs(servers, THIRD_BEARERS);
  await until(() => sessionEnds(fake.records).length > 0);

  assert.deepEqual(sessionEnds(fake.records), [ROTATED_SESSION]);
});

test("open for one bearer does not block another", async (t) => {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);
  const answerInitialize = fake.holdNext(INITIALIZE);
  const opening = searchAs(servers, ROTATED_BEARERS);
  await until(() => count(fake.records, INITIALIZE) === 2);

  const duringOpen = await searchAs(servers, OPENING_BEARERS);
  const opensCompletedByThen = count(fake.records, INITIALIZED);
  answerInitialize();

  assert.deepEqual([duringOpen, await opening], [OSLO_ECHOED, OSLO_ECHOED]);
  assert.equal(opensCompletedByThen, 1);
});

test("expired session leaves the other bearer's session open", async (t) => {
  const { fake, servers } = await listedSession(t, {}, {}, OPENING_BEARERS);
  await searchAs(servers, ROTATED_BEARERS);
  fake.expireSession(SESSION_ID);

  const outcomes = [await searchAs(servers, OPENING_BEARERS), await searchAs(servers, ROTATED_BEARERS)];

  assert.deepEqual(outcomes, [OSLO_ECHOED, OSLO_ECHOED]);
  assert.deepEqual(sessionIds(fake.records, TOOLS_CALL), [
    REOPENED_SESSION_ID,
    SESSION_ID,
    THIRD_SESSION[0],
    REOPENED_SESSION_ID,
  ]);
  assert.deepEqual(sessionEnds(fake.records), []);
});

test("stateless session serves every bearer", async (t) => {
  const { fake, servers } = await listedSession(t, { stateless: true }, {}, OPENING_BEARERS);

  const outcome = await searchAs(servers, ROTATED_BEARERS);

  assert.deepEqual(outcome, OSLO_ECHOED);
  const [call] = fake.records.filter((record) => record.method === TOOLS_CALL);
  assert.deepEqual([count(fake.records, INITIALIZE), credentials(call)], [1, [undefined, ROTATED_AUTHORIZATION]]);
});

const PING = { jsonrpc: "2.0", id: "ping-1", method: "ping" };
const REPLY_HOLD_MS = 1_500;
const REPLY_FAILED = "mcp_reply_failed";
const MAX_SERVER_REQUESTS_PER_STREAM = 16;
const RESULT_INVALID: McpOutcome = { kind: "failure", message: "MCP result invalid" };

function replies(records: readonly FakeRecord[]): FakeRecord[] {
  return records.filter((record) => "result" in record || "error" in record);
}

function pings(amount: number): JsonObject[] {
  return Array.from({ length: amount }, (_, index) => ({ ...PING, id: `ping-${index}` }));
}

test("ping on call stream answered by post", async (t) => {
  const script: Partial<Script> = { sse: true, serverRequests: [PING], holdMs: { reply: REPLY_HOLD_MS } };
  const { fake, servers } = await listedSession(t, script, {}, OPENING_BEARERS);

  const outcome = await searchAs(servers, OPENING_BEARERS);
  await until(() => replies(fake.records).length === 1);
  const repliesHeldAfterOutput = fake.held;

  assert.deepEqual(outcome, OSLO_ECHOED);
  assert.equal(repliesHeldAfterOutput, 1);
  assert.deepEqual(
    replies(fake.records).map((reply) => [reply.id, reply.result, ...credentials(reply)]),
    [[PING.id, {}, SESSION_ID, OPENING_AUTHORIZATION]],
  );
});

test("unknown server request gets method not found", async (t) => {
  const serverRequests = [{ jsonrpc: "2.0", id: 7, method: "sampling/createMessage", params: { messages: [] } }];
  const { fake, servers } = await listedSession(t, { sse: true, serverRequests });

  const outcome = await search(servers);
  await servers.close();

  assert.deepEqual(outcome, OSLO_ECHOED);
  assert.deepEqual(
    replies(fake.records).map(({ id, error }) => [id, error]),
    [[7, { code: -32601, message: "Method not found" }]],
  );
});

const SERVER_REQUEST_FLOODS = [
  { name: "16 pings", amount: MAX_SERVER_REQUESTS_PER_STREAM, outcome: OSLO_ECHOED },
  { name: "17 pings", amount: MAX_SERVER_REQUESTS_PER_STREAM + 1, outcome: RESULT_INVALID },
] as const;

test("server request flood is invalid", async (t) => {
  for (const { name, amount, outcome } of SERVER_REQUEST_FLOODS) {
    await t.test(name, async (t) => {
      const { fake, servers } = await listedSession(t, { sse: true, serverRequests: pings(amount) });

      const flooded = await search(servers);
      await servers.close();

      assert.deepEqual(flooded, outcome);
      assert.equal(replies(fake.records).length, MAX_SERVER_REQUESTS_PER_STREAM);
    });
  }
});

test("reply post failure logged call continues", async (t) => {
  const { servers } = await listedSession(t, { sse: true, serverRequests: [PING], replyStatus: 500 });
  const logs = logCapture(t);

  const outcome = await search(servers);
  await servers.close();

  assert.deepEqual(outcome, OSLO_ECHOED);
  assert.deepEqual(warnings(logs, REPLY_FAILED), [{ event: REPLY_FAILED, level: "warn", server: SERVER }]);
});

test("server request id over 256 chars ignored", async (t) => {
  const serverRequests = [{ ...PING, id: "i".repeat(MAX_REQUEST_ID_CHARS + 1) }, PING];
  const { fake, servers } = await listedSession(t, { sse: true, serverRequests });

  const outcome = await search(servers);
  await servers.close();

  assert.deepEqual(outcome, OSLO_ECHOED);
  assert.deepEqual(
    replies(fake.records).map(({ id }) => id),
    [PING.id],
  );
});

const BEARER_CANARY = "canary-bearer-9b6e";

test("session id and bearer never logged", async (t) => {
  const script: Partial<Script> = {
    sessionId: SESSION_CANARY,
    sse: true,
    serverRequests: [PING],
    replyStatus: 500,
    sessionEndStatus: 500,
  };
  const bearers: Bearers = { [SERVER]: BEARER_CANARY };
  const logs = logCapture(t);
  const { fake, servers } = await listedSession(t, script, {}, bearers);

  const answered = await searchAs(servers, bearers);
  fake.expireSessions();
  const reopened = await searchAs(servers, bearers);
  fake.refuseSessionRequests();
  const refused = await searchAs(servers, bearers);
  const listingFailure = await failureOf(servers.toolDocs(bearers));
  fake.acceptSessionRequests();
  const recovered = await searchAs(servers, bearers);
  await servers.close();

  const [firstCall] = fake.records.filter((record) => record.method === TOOLS_CALL);
  const loggedEvents = [...new Set(logs.map((logged) => logged.event))].sort();
  assert.deepEqual(credentials(firstCall), [SESSION_CANARY, `Bearer ${BEARER_CANARY}`]);
  assert.deepEqual([answered, reopened, refused, recovered], [OSLO_ECHOED, OSLO_ECHOED, UNAVAILABLE, OSLO_ECHOED]);
  assert.deepEqual(loggedEvents, [REPLY_FAILED, "mcp_retried", SESSION_END_FAILED]);
  const kept = `${JSON.stringify([logs, answered, reopened, refused, recovered])}${inspect(listingFailure)}`;
  assert.deepEqual([kept.includes(SESSION_CANARY), kept.includes(BEARER_CANARY)], [false, false]);
});
