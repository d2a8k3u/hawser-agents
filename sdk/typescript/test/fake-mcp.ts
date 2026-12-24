import { appendFileSync, existsSync, readFileSync } from "node:fs";
import {
  createServer,
  type IncomingHttpHeaders,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { gzipSync } from "node:zlib";

export type Message = Record<string, unknown>;

export type Fault =
  | "drop"
  | "drop_once"
  | "exit"
  | "hang"
  | "malformed"
  | "oversize"
  | "oversize_line"
  | "deep"
  | "gzip"
  | "non_finite"
  | "invalid_arguments"
  | "header_mismatch_once"
  | "tool_error"
  | "lone_surrogate_text"
  | "lone_surrogate_error_text"
  | "lone_surrogate_key"
  | "echo_authorization"
  | "bad_request";

export type Rejection = { readonly status: number; readonly body: "empty" | "text" | number };

export type ClientPost = "cancel_notice" | "reply" | "session_end";

export type Script = {
  readonly holdMs?: Readonly<Partial<Record<ClientPost, number>>>;
  readonly replyStatus?: number;
  readonly sessionEndStatus?: number;
  readonly everySecondRefusalDelayMs?: number;
  tools: Message[];
  readonly faults?: Readonly<Record<string, Fault>>;
  readonly dropFirstListing?: boolean;
  readonly delayMs?: number;
  readonly legacy?: boolean;
  readonly legacyVersion?: string;
  readonly initializeFault?: "error" | "hang";
  readonly ignoreDiscover?: boolean;
  readonly rejection?: Rejection;
  readonly stateless?: boolean;
  readonly sessionId?: string;
  readonly serverRequests?: readonly Message[];
  readonly ttlMs?: number;
  readonly pageSize?: number;
  readonly sse?: boolean;
  readonly redirectTo?: string;
  readonly texts?: Readonly<Record<string, string>>;
};

export type FakeRecord = {
  readonly id?: unknown;
  readonly method?: unknown;
  readonly params?: Message;
  readonly meta?: unknown;
  readonly result?: unknown;
  readonly error?: unknown;
  readonly headers?: IncomingHttpHeaders;
  readonly verb?: "DELETE";
  readonly event?: "started" | "closed" | "acknowledged";
  readonly pid?: number;
  readonly env?: readonly string[];
};

type Answer = { readonly reply: Message | undefined; readonly fault?: Fault };

const PROTOCOL_VERSION = "2026-07-28";
const META_VERSION = "io.modelcontextprotocol/protocolVersion";
const META_CAPABILITIES = "io.modelcontextprotocol/clientCapabilities";
const TOOLS_CALL = "tools/call";
const TOOLS_LIST = "tools/list";
const DISCOVER = "server/discover";
const INITIALIZE = "initialize";
const INITIALIZED = "notifications/initialized";
const CANCELLED = "notifications/cancelled";
export const LEGACY_PROTOCOL_VERSION = "2025-11-25";
export const SESSION_ID = "fake-session-7d2e";
const SESSION_HEADER = "mcp-session-id";
const SESSION_GONE_STATUS = 404;
const SESSION_ENDED_STATUS = 204;
const CLIENT_POST_ACCEPTED_STATUS = 202;
const LEGACY_REJECTION: Rejection = { status: 400, body: -32000 };
const METHOD_NOT_FOUND = -32601;
const INTERNAL_ERROR = -32603;
const INVALID_PARAMS = -32602;
const HEADER_MISMATCH = -32020;
const UNSUPPORTED_VERSION = -32022;
const OVERSIZED_TEXT_BYTES = 1024 * 1024 + 1;
const OVERSIZED_LINE_TEXT_BYTES = 2 * 1024 * 1024 + 1;
const DEEP_NESTING_LEVELS = 200;
const FINITE_SCORE = '"score":0';
const OVERFLOWING_SCORE = '"score":1e400';
const TEXT_WITH_LONE_SURROGATE = "a\ud800b";
export const HANG_MS = 30_000;
const LOOPBACK_HOST = "127.0.0.1";
const SILENT_FAULTS: ReadonlySet<Fault> = new Set(["drop", "drop_once", "exit", "hang"]);
const FIRST_ARRIVAL_FAULTS: ReadonlySet<Fault> = new Set(["drop_once", "header_mismatch_once"]);
const HTTP_DROPS: ReadonlySet<Fault | undefined> = new Set(["drop", "drop_once"]);
const STDIO_EXITS: ReadonlySet<Fault | undefined> = new Set(["exit", "drop_once"]);
const HEADER_MISMATCH_STATUS = 400;
const TOOL_ERROR_TEXT = "boom";
export const CHILD_EXIT_CODE = 3;

export function textTool(name: string, description = "Find documents"): Message {
  return { name, description, inputSchema: { type: "object", properties: { q: { type: "string" } } } };
}

function resultOf(id: unknown, result: Message): Message {
  return { jsonrpc: "2.0", id, result: { resultType: "complete", ...result } };
}

function errorOf(id: unknown, code: number, message: string): Message {
  return { jsonrpc: "2.0", id, error: { code, message } };
}

function textResult(id: unknown, text: string): Message {
  return resultOf(id, { content: [{ type: "text", text }] });
}

function isMessage(value: unknown): value is Message {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function speaksCurrentProtocol(meta: unknown): boolean {
  return (
    isMessage(meta) &&
    meta[META_VERSION] === PROTOCOL_VERSION &&
    isMessage(meta[META_CAPABILITIES]) &&
    Object.keys(meta[META_CAPABILITIES]).length === 0
  );
}

function page(script: Script, id: unknown, cursor: unknown): Message {
  const first = typeof cursor === "string" ? Number(cursor) : 0;
  const size = script.pageSize ?? script.tools.length;
  const listed: Message = {
    tools: script.tools.slice(first, first + size),
    ttlMs: script.ttlMs ?? 0,
    cacheScope: "public",
  };
  if (first + size < script.tools.length) {
    listed.nextCursor = String(first + size);
  }
  return resultOf(id, listed);
}

function nested(levels: number): unknown {
  return JSON.parse("[".repeat(levels) + "]".repeat(levels)) as unknown;
}

function faultOnArrival(fault: Fault | undefined, isFirstArrival: boolean): Fault | undefined {
  return fault !== undefined && FIRST_ARRIVAL_FAULTS.has(fault) && !isFirstArrival ? undefined : fault;
}

function called(script: Script, id: unknown, params: Message, isFirstArrival: boolean, authorization: string): Answer {
  const name = params.name;
  if (!script.tools.some((tool) => tool.name === name)) {
    return { reply: errorOf(id, INVALID_PARAMS, `Unknown tool: ${String(name)}`) };
  }
  const fault = faultOnArrival(script.faults?.[String(name)], isFirstArrival);
  if (fault !== undefined && SILENT_FAULTS.has(fault)) {
    return { reply: undefined, fault };
  }
  switch (fault) {
    case "malformed":
      return { reply: resultOf(id, { content: 42 }) };
    case "oversize":
      return { reply: textResult(id, "x".repeat(OVERSIZED_TEXT_BYTES)) };
    case "oversize_line":
      return { reply: textResult(id, "x".repeat(OVERSIZED_LINE_TEXT_BYTES)) };
    case "deep":
      return { reply: resultOf(id, { content: [], structuredContent: nested(DEEP_NESTING_LEVELS) }) };
    case "invalid_arguments":
      return { reply: errorOf(id, INVALID_PARAMS, "Invalid params") };
    case "header_mismatch_once":
      return { reply: errorOf(id, HEADER_MISMATCH, "Header mismatch"), fault };
    case "tool_error":
      return { reply: resultOf(id, { content: [{ type: "text", text: TOOL_ERROR_TEXT }], isError: true }) };
    case "lone_surrogate_text":
      return { reply: textResult(id, TEXT_WITH_LONE_SURROGATE) };
    case "lone_surrogate_error_text":
      return { reply: resultOf(id, { content: [{ type: "text", text: TEXT_WITH_LONE_SURROGATE }], isError: true }) };
    case "lone_surrogate_key":
      return { reply: resultOf(id, { structuredContent: { [TEXT_WITH_LONE_SURROGATE]: 1 } }) };
    case "gzip":
      return { reply: textResult(id, "inflated"), fault };
    case "non_finite":
      return { reply: resultOf(id, { content: [], structuredContent: { score: 0 } }), fault };
    case "echo_authorization":
      return { reply: textResult(id, authorization) };
    case "bad_request":
      return { reply: undefined, fault };
    default:
      return { reply: textResult(id, script.texts?.[String(name)] ?? JSON.stringify(params.arguments ?? {})) };
  }
}

function initializeAnswer(script: Script, id: unknown, version: string): Answer {
  if (script.initializeFault === "hang") {
    return { reply: undefined, fault: "hang" };
  }
  if (script.initializeFault === "error") {
    return { reply: errorOf(id, INTERNAL_ERROR, "Initialization failed") };
  }
  const result = { protocolVersion: version, capabilities: { tools: {} }, serverInfo: { name: "fake", version: "1" } };
  return { reply: { jsonrpc: "2.0", id, result } };
}

function lifecycleAnswer(
  script: Script,
  message: Message,
  version: string,
  isFirstArrival: boolean,
  authorization: string,
): Answer {
  const { id, method } = message;
  if (method === DISCOVER) {
    return { reply: script.ignoreDiscover === true ? undefined : errorOf(id, METHOD_NOT_FOUND, "Method not found") };
  }
  if (method === INITIALIZE) {
    return initializeAnswer(script, id, version);
  }
  return toolsAnswer(script, message, isFirstArrival, authorization);
}

function answer(script: Script, message: Message, isFirstArrival: boolean, authorization = ""): Answer {
  if (!("id" in message) || typeof message.method !== "string") {
    return { reply: undefined };
  }
  const { id, method, params } = message;
  if (script.legacy === true) {
    return { reply: errorOf(id, METHOD_NOT_FOUND, "Method not found") };
  }
  if (script.legacyVersion !== undefined) {
    return lifecycleAnswer(script, message, script.legacyVersion, isFirstArrival, authorization);
  }
  if (!isMessage(params) || !speaksCurrentProtocol(params._meta)) {
    return { reply: errorOf(id, UNSUPPORTED_VERSION, "Unsupported protocol version") };
  }
  if (method === DISCOVER) {
    return {
      reply: resultOf(id, {
        supportedVersions: [PROTOCOL_VERSION],
        capabilities: { tools: {} },
        ttlMs: script.ttlMs ?? 0,
        cacheScope: "public",
      }),
    };
  }
  return toolsAnswer(script, message, isFirstArrival, authorization);
}

function toolsAnswer(script: Script, message: Message, isFirstArrival: boolean, authorization: string): Answer {
  const { id, method } = message;
  const params = isMessage(message.params) ? message.params : {};
  switch (method) {
    case TOOLS_LIST:
      if (script.dropFirstListing === true && isFirstArrival) {
        return { reply: undefined, fault: "drop_once" };
      }
      return { reply: page(script, id, params.cursor) };
    case TOOLS_CALL:
      return called(script, id, params, isFirstArrival, authorization);
    default:
      return { reply: errorOf(id, METHOD_NOT_FOUND, "Method not found") };
  }
}

function recorded(message: Message): FakeRecord {
  const { _meta: meta, ...visible } = isMessage(message.params) ? message.params : {};
  return {
    id: message.id,
    method: message.method,
    params: visible,
    ...(meta === undefined ? {} : { meta }),
    ...("result" in message ? { result: message.result } : {}),
    ...("error" in message ? { error: message.error } : {}),
  };
}

function firstArrivals(earlier: readonly FakeRecord[]): (arrived: FakeRecord) => boolean {
  const requestOf = ({ method, params }: FakeRecord): string => JSON.stringify([method, params]);
  const seen = new Set(earlier.map(requestOf));
  return (arrived) => {
    const isFirst = !seen.has(requestOf(arrived));
    seen.add(requestOf(arrived));
    return isFirst;
  };
}

export function readLog(logPath: string): FakeRecord[] {
  if (!existsSync(logPath)) {
    return [];
  }
  return readFileSync(logPath, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => JSON.parse(line) as FakeRecord);
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString("utf8");
}

function send(
  response: ServerResponse,
  status: number,
  contentType: string,
  payload: string,
  headers: Readonly<Record<string, string>> = {},
): void {
  response.writeHead(status, {
    ...headers,
    "content-type": contentType,
    "content-length": Buffer.byteLength(payload),
  });
  response.end(payload);
}

function sendJson(
  response: ServerResponse,
  status: number,
  message: Message,
  headers: Readonly<Record<string, string>> = {},
): void {
  send(response, status, "application/json", JSON.stringify(message), headers);
}

function sendRejection(response: ServerResponse, { status, body }: Rejection): void {
  if (typeof body === "number") {
    sendJson(response, status, errorOf(null, body, "Bad Request"));
  } else {
    send(response, status, "text/plain", body === "text" ? "Bad Request" : "");
  }
}

function sendGzipped(response: ServerResponse, message: Message): void {
  const payload = gzipSync(JSON.stringify(message));
  response.writeHead(200, {
    "content-type": "application/json",
    "content-encoding": "gzip",
    "content-length": payload.byteLength,
  });
  response.end(payload);
}

function clientPostOf(message: Message): ClientPost | undefined {
  if (message.method === CANCELLED) {
    return "cancel_notice";
  }
  return message.method === undefined && ("result" in message || "error" in message) ? "reply" : undefined;
}

function sendEventStream(response: ServerResponse, reply: Message, serverRequests: readonly Message[]): void {
  const progress = { jsonrpc: "2.0", method: "notifications/progress", params: { progress: 1 } };
  const events = Buffer.from(
    serverRequests.map((request) => `event: message\ndata: ${JSON.stringify(request)}\n\n`).join("") +
      `event: message\r\ndata: ${JSON.stringify(progress)}\r\n\r\n` +
      ": keep-alive\r\n\r\n" +
      `event: message\ndata: ${JSON.stringify(reply)}\n\n`,
  );
  const midpoint = Math.floor(events.byteLength / 2);
  response.writeHead(200, { "content-type": "text/event-stream", connection: "close" });
  response.write(events.subarray(0, midpoint));
  response.end(events.subarray(midpoint));
}

async function clientStays(response: ServerResponse, ms: number): Promise<boolean> {
  const waited = new AbortController();
  const left = new Promise<boolean>((resolve) => {
    response.once("close", () => resolve(false));
  });
  try {
    return await Promise.race([sleep(ms, true, { signal: waited.signal }), left]);
  } finally {
    waited.abort();
  }
}

export async function closedPort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve) => probe.listen(0, LOOPBACK_HOST, resolve));
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>((resolve) => probe.close(() => resolve()));
  return port;
}

export class FakeMcpHttp {
  readonly script: Script;
  readonly records: FakeRecord[] = [];
  readonly #server: Server;
  readonly #isFirstArrival = firstArrivals([]);
  readonly #liveSessions = new Set<string>();
  readonly #holds = new Map<unknown, Promise<void>>();
  #openedSessions = 0;
  #refusesRequests = false;
  #refusals = 0;
  #held = 0;
  #inFlight = 0;
  #maxConcurrency = 0;

  private constructor(script: Script) {
    this.script = script;
    this.#server = createServer((request, response) => {
      this.#serve(request, response).catch((error: unknown) => {
        response.destroy(error instanceof Error ? error : new Error(String(error)));
      });
    });
  }

  static async start(script: Script, port = 0): Promise<FakeMcpHttp> {
    const fake = new FakeMcpHttp(script);
    await new Promise<void>((resolve, reject) => {
      fake.#server.once("error", reject);
      fake.#server.listen(port, LOOPBACK_HOST, () => resolve());
    });
    return fake;
  }

  get port(): number {
    return (this.#server.address() as AddressInfo).port;
  }

  get url(): string {
    return `http://${LOOPBACK_HOST}:${this.port}/mcp`;
  }

  get maxConcurrency(): number {
    return this.#maxConcurrency;
  }

  get held(): number {
    return this.#held;
  }

  expireSessions(): void {
    this.#liveSessions.clear();
  }

  expireSession(sessionId: string): void {
    this.#liveSessions.delete(sessionId);
  }

  holdNext(method: string): () => void {
    const { promise, resolve } = Promise.withResolvers<void>();
    this.#holds.set(method, promise);
    return resolve;
  }

  refuseSessionRequests(): void {
    this.#refusesRequests = true;
  }

  acceptSessionRequests(): void {
    this.#refusesRequests = false;
  }

  async close(): Promise<void> {
    if (!this.#server.listening) {
      return;
    }
    this.#server.closeAllConnections();
    await new Promise<void>((resolve, reject) => this.#server.close((error) => (error ? reject(error) : resolve())));
  }

  async #serve(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const headers = request.headers;
    if (request.method === "DELETE") {
      this.records.push({ verb: "DELETE", headers });
      await this.#endSession(response, headers[SESSION_HEADER]);
      return;
    }
    const message = JSON.parse(await readBody(request)) as Message;
    const arrived = recorded(message);
    this.records.push({ ...arrived, headers });
    await this.#unheld(message.method);
    if (this.script.legacy === true) {
      send(response, 404, "text/plain", "Not Found");
      return;
    }
    if (this.script.redirectTo !== undefined) {
      response.writeHead(307, { location: this.script.redirectTo, "content-length": 0 });
      response.end();
      return;
    }
    const rejection =
      this.script.rejection ?? (this.script.legacyVersion === undefined ? undefined : LEGACY_REJECTION);
    if (rejection !== undefined && headers["mcp-protocol-version"] === PROTOCOL_VERSION) {
      sendRejection(response, rejection);
      return;
    }
    if (this.script.legacyVersion === undefined) {
      if (headers["mcp-protocol-version"] !== PROTOCOL_VERSION || headers["mcp-method"] !== message.method) {
        sendJson(response, 400, errorOf(message.id, HEADER_MISMATCH, "Header mismatch"));
        return;
      }
    } else {
      const refusal = this.#sessionRefusal(message, headers, this.script.legacyVersion);
      if (refusal !== undefined) {
        this.#refusals += 1;
        await sleep(this.#refusals % 2 === 0 ? (this.script.everySecondRefusalDelayMs ?? 0) : 0);
        send(response, refusal, "text/plain", "No valid session");
        return;
      }
    }
    const clientPost = clientPostOf(message);
    if (clientPost !== undefined) {
      const replyStatus = this.script.replyStatus ?? CLIENT_POST_ACCEPTED_STATUS;
      await this.#acknowledge(response, clientPost, clientPost === "reply" ? replyStatus : CLIENT_POST_ACCEPTED_STATUS);
      return;
    }
    const answered = answer(this.script, message, this.#isFirstArrival(arrived), headers.authorization ?? "");
    if (message.method === INITIALIZE && answered.reply !== undefined) {
      const stateless = this.script.stateless === true;
      sendJson(response, 200, answered.reply, stateless ? undefined : { [SESSION_HEADER]: this.#openedSession() });
      return;
    }
    if (message.method !== TOOLS_CALL) {
      await this.#reply(response, answered, []);
      return;
    }
    this.#inFlight += 1;
    this.#maxConcurrency = Math.max(this.#maxConcurrency, this.#inFlight);
    try {
      await this.#reply(response, answered, this.script.serverRequests ?? []);
    } finally {
      this.#inFlight -= 1;
    }
  }

  async #unheld(method: unknown): Promise<void> {
    const hold = this.#holds.get(method);
    this.#holds.delete(method);
    await hold;
  }

  #openedSession(): string {
    const first = this.script.sessionId ?? SESSION_ID;
    this.#openedSessions += 1;
    const sessionId = this.#openedSessions === 1 ? first : `${first}-${this.#openedSessions}`;
    this.#liveSessions.add(sessionId);
    return sessionId;
  }

  #sessionRefusal(message: Message, headers: IncomingHttpHeaders, version: string): number | undefined {
    if (message.method === INITIALIZE) {
      return undefined;
    }
    const sessionId = headers[SESSION_HEADER];
    const stateless = this.script.stateless === true;
    if (headers["mcp-protocol-version"] !== version || (typeof sessionId === "string") === stateless) {
      return 400;
    }
    const refused = this.#refusesRequests && "id" in message;
    const gone = typeof sessionId === "string" && (refused || !this.#liveSessions.has(sessionId));
    return gone ? SESSION_GONE_STATUS : undefined;
  }

  async #endSession(response: ServerResponse, sessionId: string | string[] | undefined): Promise<void> {
    const status = this.script.sessionEndStatus ?? SESSION_ENDED_STATUS;
    if (status === SESSION_ENDED_STATUS && typeof sessionId === "string") {
      this.#liveSessions.delete(sessionId);
    }
    await this.#acknowledge(response, "session_end", status);
  }

  async #acknowledge(response: ServerResponse, post: ClientPost, status: number): Promise<void> {
    const holdMs = this.script.holdMs?.[post] ?? 0;
    this.#held += 1;
    try {
      if (holdMs > 0 && !(await clientStays(response, holdMs))) {
        return;
      }
    } finally {
      this.#held -= 1;
    }
    this.records.push({ event: "acknowledged" });
    send(response, status, "application/json", "");
  }

  async #reply(response: ServerResponse, answered: Answer, serverRequests: readonly Message[]): Promise<void> {
    if (answered.fault === "bad_request") {
      send(response, 400, "text/plain", "");
      return;
    }
    if (HTTP_DROPS.has(answered.fault)) {
      response.destroy();
      return;
    }
    const waitedMs = answered.fault === "hang" ? HANG_MS : (this.script.delayMs ?? 0);
    if (waitedMs > 0 && !(await clientStays(response, waitedMs))) {
      this.records.push({ event: "closed" });
      return;
    }
    if (answered.fault === "hang") {
      response.destroy();
    } else if (answered.reply === undefined) {
      send(response, 202, "application/json", "");
    } else if (answered.fault === "header_mismatch_once") {
      sendJson(response, HEADER_MISMATCH_STATUS, answered.reply);
    } else if (answered.fault === "gzip") {
      sendGzipped(response, answered.reply);
    } else if (answered.fault === "non_finite") {
      send(response, 200, "application/json", JSON.stringify(answered.reply).replace(FINITE_SCORE, OVERFLOWING_SCORE));
    } else if (this.script.sse === true) {
      sendEventStream(response, answered.reply, serverRequests);
    } else {
      sendJson(response, 200, answered.reply);
    }
  }
}

async function serveStdio(script: Script, logPath: string): Promise<void> {
  const record = (entry: FakeRecord): void => appendFileSync(logPath, `${JSON.stringify(entry)}\n`);
  const isFirstArrival = firstArrivals(readLog(logPath));
  const serve = async (message: Message, arrived: FakeRecord): Promise<void> => {
    const answered = answer(script, message, isFirstArrival(arrived));
    if (STDIO_EXITS.has(answered.fault)) {
      process.exit(CHILD_EXIT_CODE);
    }
    if (answered.reply === undefined) {
      return;
    }
    await sleep(script.delayMs ?? 0);
    process.stdout.write(`${JSON.stringify(answered.reply)}\n`);
  };
  record({ event: "started", pid: process.pid, env: Object.keys(process.env).sort() });
  for await (const line of createInterface({ input: process.stdin })) {
    const message = JSON.parse(line) as Message;
    const arrived = recorded(message);
    record(arrived);
    if (message.method === INITIALIZED) {
      for (const request of script.serverRequests ?? []) {
        process.stdout.write(`${JSON.stringify(request)}\n`);
      }
    }
    void serve(message, arrived);
  }
}

async function serveHttp(script: Script): Promise<void> {
  const fake = await FakeMcpHttp.start(script);
  process.once("SIGTERM", () => {
    process.stdout.write(`max_concurrency ${fake.maxConcurrency}\n`, () => {
      fake.close().then(
        () => process.exit(0),
        (error: unknown) => {
          console.error(`fake MCP close failed: ${String(error)}`);
          process.exit(1);
        },
      );
    });
  });
  console.log(`listening ${fake.url}`);
}

function readScript(path: string): Script {
  return JSON.parse(readFileSync(path, "utf8")) as Script;
}

if (import.meta.main) {
  const [first, second] = process.argv.slice(2);
  if (first === "http") {
    await serveHttp(readScript(second));
  } else {
    await serveStdio(readScript(first), second);
  }
}
