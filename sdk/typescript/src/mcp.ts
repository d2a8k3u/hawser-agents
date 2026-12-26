import { spawn, type ChildProcessByStdio } from "node:child_process";
import { readFileSync } from "node:fs";
import type { IncomingHttpHeaders, IncomingMessage } from "node:http";
import { constants } from "node:os";
import type { Readable, Writable } from "node:stream";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";

import { untilAborted } from "./cancel.ts";
import { callJson, CoreRejected, type JsonObject, type McpRoute } from "./core.ts";
import { CoreDefect, McpLegacyServer, McpServerUnavailable, StartError } from "./errors.ts";
import { ConnectFailed, ConnectionLost, HttpPool, isSendableHeader, type HttpMethod } from "./http-pool.ts";
import { BodyTooLarge, UNENCODED_REPLY_HEADERS, cappedChunks, isContentEncoded } from "./http-reply.ts";
import { logWarning, type LogMessage } from "./log.ts";
import { baseUrlProblem, bearerAuthorization, requireMaxInFlight, requireTimeoutS } from "./providers.ts";
import { SseFramer, SseTooLarge } from "./stream.ts";

export type McpToolSettings = {
  readonly requiresApproval?: boolean;
  readonly redact?: readonly string[];
  readonly idempotent?: boolean;
  readonly atMostOnce?: boolean;
};

type ToolSettings = Readonly<Record<string, McpToolSettings>>;

export type McpHttpOptions = {
  readonly name: string;
  readonly url: string;
  readonly bearerEnv?: string;
  readonly tools?: ToolSettings;
  readonly callTimeoutS?: number;
  readonly connectTimeoutS?: number;
  readonly maxInFlight?: number;
};

export type McpStdioOptions = {
  readonly name: string;
  readonly command: string;
  readonly args?: readonly string[];
  readonly env?: Readonly<Record<string, string>>;
  readonly tools?: ToolSettings;
  readonly callTimeoutS?: number;
  readonly maxInFlight?: number;
};

export type McpHttp = {
  readonly name: string;
  readonly url: string;
  readonly bearerEnv: string | undefined;
  readonly tools: ToolSettings;
  readonly callTimeoutS: number;
  readonly connectTimeoutS: number;
  readonly maxInFlight: number;
};

export type McpStdio = {
  readonly name: string;
  readonly command: string;
  readonly args: readonly string[];
  readonly env: Readonly<Record<string, string>>;
  readonly tools: ToolSettings;
  readonly callTimeoutS: number;
  readonly maxInFlight: number;
};

export type McpServer = McpHttp | McpStdio;

export type McpResult =
  | { readonly kind: "output"; readonly value: unknown }
  | { readonly kind: "failure"; readonly message: string };

export type McpOutcome = McpResult | { readonly kind: "timed_out" };

export type Bearers = Readonly<Record<string, string>>;

type Environment = Readonly<Record<string, string | undefined>>;

type Reply = { readonly message: JsonObject; readonly size: number };

type RpcError = { readonly code: number; readonly message: string };

type Answer = { readonly result: JsonObject } | { readonly failure: RpcError };

type Dropped = { readonly tool: string | undefined; readonly problem: string };

type Listing = {
  readonly docs: readonly JsonObject[];
  readonly names: ReadonlySet<string>;
  readonly dropped: ReadonlyMap<string, Dropped>;
  readonly expiresAtMs: number;
};

type StdioChild = ChildProcessByStdio<Writable, Readable, null>;

type Limit = { readonly signal: AbortSignal; readonly deadlineAtMs: number };

type Retryable = { readonly kind: typeof RETRYABLE; readonly reason: RetryReason; readonly failure: McpResult };

type Era = "unknown" | "modern" | "legacy";

type EraVerdict = "modern" | "legacy" | typeof FALLBACK | undefined;

type Received = { readonly status: number; readonly reply: Reply | undefined };

type Credentials = { readonly id: string | undefined; readonly bearer: string | undefined };

type Session = Credentials & { answered: boolean; requestsInFlight: number };

type AnswerServerRequest = (reply: JsonObject) => void;

type Transport = {
  request(
    method: string,
    params: JsonObject,
    headers: Readonly<Record<string, string>>,
    bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<Reply>;
  negotiate(stopped: AbortSignal): Promise<void>;
  close(): Promise<void>;
};

export const PROTOCOL_VERSION = "2026-07-28";
const LEGACY_PROTOCOL_VERSION = "2025-11-25";
export const SUPPORTED_VERSIONS = `${PROTOCOL_VERSION} or ${LEGACY_PROTOCOL_VERSION}`;
const CLIENT_NAME = "hawser-agents";
const PACKAGE_MANIFEST = new URL("../package.json", import.meta.url);
const INITIALIZE = "initialize";
const INITIALIZED = "notifications/initialized";
const PING = "ping";
const METHOD_NOT_FOUND = -32601;
const METHOD_NOT_FOUND_TEXT = "Method not found";
const MAX_REQUEST_ID_CHARS = 256;
const MAX_SESSION_ID_CHARS = 1024;
const SESSION_ID_CHARS = /^[\x21-\x7e]+$/;
const SESSION_HEADER = "mcp-session-id";
const PROTOCOL_VERSION_HEADER = "mcp-protocol-version";
const HANDSHAKE_TIMEOUT_MS = 10_000;
const BAD_REQUEST = 400;
const SESSION_GONE_STATUS = 404;
const SESSION_END_UNSUPPORTED_STATUS = 405;
const HARMLESS_SESSION_END_STATUSES: ReadonlySet<number> = new Set([
  SESSION_GONE_STATUS,
  SESSION_END_UNSUPPORTED_STATUS,
]);
const NOTIFY_TIMEOUT_S = 2;
const MAX_SESSIONS_PER_SERVER = 2;
const MAX_SERVER_REQUESTS_PER_STREAM = 16;
const MCP_REPLY_FAILED = "mcp_reply_failed";
const MCP_SESSION_END_FAILED = "mcp_session_end_failed";
const FALLBACK = "fallback";
const REQUEST_META: JsonObject = {
  "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
  "io.modelcontextprotocol/clientCapabilities": {},
};
const TOOLS_LIST = "tools/list";
const TOOLS_CALL = "tools/call";
const DISCOVER = "server/discover";
const CANCELLED = "notifications/cancelled";
const INVALID_PARAMS = -32602;
const HEADER_MISMATCH = -32020;
const MODERN_ERROR_CODES: ReadonlySet<number> = new Set([HEADER_MISMATCH, -32021, -32022]);
const OLDER_SERVER_STATUSES: ReadonlySet<number> = new Set([404, 405]);
const FIRST_SUCCESS_STATUS = 200;
const FIRST_STATUS_PAST_SUCCESS = 300;
const TOOL_UNAVAILABLE = "tool_unavailable";
const METHOD_HEADER = "Mcp-Method";
const ACCEPTED_MEDIA_TYPES = "application/json, text/event-stream";
const EVENT_STREAM = "text/event-stream";
const COMPLETE = "complete";
const TEXT_BLOCK = "text";
const MCP_TOOL_DROPPED = "mcp_tool_dropped";
const MCP_SERVER_RESTARTED = "mcp_server_restarted";
const MCP_RETRIED = "mcp_retried";
const RETRYABLE = "retryable";
const DEFAULT_CALL_TIMEOUT_S = 60;
const DEFAULT_CONNECT_TIMEOUT_S = 10;
const DEFAULT_MAX_IN_FLIGHT = 16;
const RESPAWN_BACKOFF_BASE_S = 1;
const RESPAWN_BACKOFF_CAP_S = 30;
const MAX_LISTING_PAGES = 10;
const MAX_LISTED_TOOLS = 500;
const LISTING_TIMEOUT_MS = 10_000;
const LISTING_BUDGET_MS = LISTING_TIMEOUT_MS * MAX_LISTING_PAGES;
const LISTING_IS_IDEMPOTENT = true;
const LISTING_CONNECTIONS = 1;
const MAX_BODY_BYTES = 2 * 1024 * 1024;
const MAX_LINE_BYTES = 2 * 1024 * 1024;
const OVERSIZED_REPLY: Reply = { message: {}, size: MAX_LINE_BYTES + 1 };
const MAX_RESULT_BYTES = 1024 * 1024;
const MAX_REPLY_NESTING = 64;
const MAX_ERROR_TEXT_BYTES = 1024;
const MAX_LOGGED_TOOL_NAME_CHARS = 128;
const EXIT_GRACE_MS = 2_000;
const EXIT_ESCALATION = ["SIGTERM", "SIGKILL"] as const;
const INHERITED_ENVIRONMENT = ["PATH", "HOME", "LANG"] as const;
const MS_PER_S = 1000;
const LINE_FEED = 0x0a;
const UTF8_CONTINUATION_MASK = 0xc0;
const UTF8_CONTINUATION_BITS = 0x80;
const SERVER_UNAVAILABLE = "MCP server unavailable";
const RESULT_INVALID = "MCP result invalid";
const LISTING_TOO_LARGE = "MCP tool listing too large";
const TOOL_FAILED = "MCP tool reported an error";
const REQUEST_UNBUILDABLE = "MCP request could not be built";
const UNBUILDABLE_REQUEST_CODE_PREFIX = "ERR_INVALID_";
const NO_HEADERS: Readonly<Record<string, string>> = Object.freeze({});
export const MAX_CALL_ATTEMPTS = 3;
export const RETRY_BACKOFF_BASE_S = 0.5;
const RETRY_BACKOFF_FACTOR = 2;
const HEADER_MISMATCH_RETRY_ATTEMPT = 1;
const HEADER_MISMATCH_DELAY_S = 0;
const FACTORY_BUILT = new WeakSet<McpServer>();

export type RetryReason = "unsent" | "unavailable" | "header_mismatch";

export function retryDelayS(attempt: number, reason: RetryReason, idempotent: boolean): number | undefined {
  if (attempt >= MAX_CALL_ATTEMPTS) {
    return undefined;
  }
  if (reason === "header_mismatch") {
    return attempt === HEADER_MISMATCH_RETRY_ATTEMPT ? HEADER_MISMATCH_DELAY_S : undefined;
  }
  if (reason === "unavailable" && !idempotent) {
    return undefined;
  }
  return RETRY_BACKOFF_BASE_S * RETRY_BACKOFF_FACTOR ** (attempt - 1);
}

export function retryDelayWithinS(
  attempt: number,
  reason: RetryReason,
  idempotent: boolean,
  remainingS: number,
): number | undefined {
  const delayS = retryDelayS(attempt, reason, idempotent);
  return delayS !== undefined && delayS < remainingS ? delayS : undefined;
}

export class Fault extends Error {
  static {
    this.prototype.name = "McpFault";
  }
}

class Legacy extends Fault {
  static {
    this.prototype.name = "McpLegacy";
  }

  constructor() {
    super(SERVER_UNAVAILABLE);
  }
}

export class Unsent extends Fault {
  static {
    this.prototype.name = "McpUnsent";
  }

  constructor(options?: ErrorOptions) {
    super(SERVER_UNAVAILABLE, options);
  }
}

class CallTimedOut extends Error {
  static {
    this.prototype.name = "McpCallTimedOut";
  }
}

function retryReason(failure: unknown): RetryReason | undefined {
  if (failure instanceof Legacy || !(failure instanceof Fault) || failure.message !== SERVER_UNAVAILABLE) {
    return undefined;
  }
  return failure instanceof Unsent ? "unsent" : "unavailable";
}

function remainingS({ deadlineAtMs }: Limit): number {
  return (deadlineAtMs - performance.now()) / MS_PER_S;
}

function requireServer(name: string, callTimeoutS: number, maxInFlight: number): void {
  try {
    callJson({ type: "mcp_tools", server: name, tools: [] });
  } catch (error) {
    if (error instanceof CoreRejected) {
      throw new RangeError(`MCP ${error.message}`, { cause: error });
    }
    throw error;
  }
  requireTimeoutS(callTimeoutS, "callTimeoutS");
  requireMaxInFlight(maxInFlight);
}

function frozenToolSettings({
  requiresApproval = false,
  redact = [],
  idempotent = false,
  atMostOnce = false,
}: McpToolSettings): McpToolSettings {
  if (typeof idempotent !== "boolean") {
    throw new TypeError("idempotent must be a boolean");
  }
  if (typeof atMostOnce !== "boolean") {
    throw new TypeError("atMostOnce must be a boolean");
  }
  if (atMostOnce && idempotent) {
    throw new TypeError("atMostOnce and idempotent exclude each other");
  }
  return Object.freeze({ requiresApproval, redact: Object.freeze([...redact]), idempotent, atMostOnce });
}

function frozenSettings(tools: ToolSettings): ToolSettings {
  return Object.freeze(
    Object.fromEntries(Object.entries(tools).map(([tool, settings]) => [tool, frozenToolSettings(settings)])),
  );
}

function factoryBuilt<Server extends McpServer>(server: Server): Server {
  FACTORY_BUILT.add(server);
  return Object.freeze(server);
}

export function McpHttp({
  name,
  url,
  bearerEnv,
  tools = {},
  callTimeoutS = DEFAULT_CALL_TIMEOUT_S,
  connectTimeoutS = DEFAULT_CONNECT_TIMEOUT_S,
  maxInFlight = DEFAULT_MAX_IN_FLIGHT,
}: McpHttpOptions): McpHttp {
  requireServer(name, callTimeoutS, maxInFlight);
  requireTimeoutS(connectTimeoutS, "connectTimeoutS");
  const problem = baseUrlProblem(url);
  if (problem !== undefined) {
    throw new RangeError(`url: ${problem}`);
  }
  return factoryBuilt({
    name,
    url,
    bearerEnv,
    tools: frozenSettings(tools),
    callTimeoutS,
    connectTimeoutS,
    maxInFlight,
  });
}

export function McpStdio({
  name,
  command,
  args = [],
  env = {},
  tools = {},
  callTimeoutS = DEFAULT_CALL_TIMEOUT_S,
  maxInFlight = DEFAULT_MAX_IN_FLIGHT,
}: McpStdioOptions): McpStdio {
  requireServer(name, callTimeoutS, maxInFlight);
  return factoryBuilt({
    name,
    command,
    args: Object.freeze([...args]),
    env: Object.freeze({ ...env }),
    tools: frozenSettings(tools),
    callTimeoutS,
    maxInFlight,
  });
}

function isHttp(server: McpServer): server is McpHttp {
  return "url" in server;
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function containersIn(values: readonly unknown[]): unknown[] {
  return values.filter((value) => typeof value === "object" && value !== null);
}

function isNonFiniteNumber(value: unknown): boolean {
  return typeof value === "number" && !Number.isFinite(value);
}

function isCoreRepresentable(root: unknown, maxNestingLevels: number): boolean {
  let values: readonly unknown[] = [root];
  for (let nesting = 0; values.length > 0; nesting += 1) {
    if (values.some(isNonFiniteNumber)) {
      return false;
    }
    const containers = containersIn(values);
    if (containers.length > 0 && nesting >= maxNestingLevels) {
      return false;
    }
    values = containers.flatMap((container) => Object.values(container as object));
  }
  return true;
}

function requestText(id: number, method: string, params: JsonObject, modern: boolean): string {
  return JSON.stringify({ jsonrpc: "2.0", id, method, params: modern ? { ...params, _meta: REQUEST_META } : params });
}

function cancellationText(id: number): string {
  return JSON.stringify({ jsonrpc: "2.0", method: CANCELLED, params: { requestId: id } });
}

function notificationText(method: string): string {
  return JSON.stringify({ jsonrpc: "2.0", method });
}

let clientVersion: string | undefined;

function packageVersion(): string {
  if (clientVersion === undefined) {
    const manifest = JSON.parse(readFileSync(PACKAGE_MANIFEST, "utf8")) as unknown;
    if (!isObject(manifest) || typeof manifest.version !== "string") {
      throw new CoreDefect("the hawser-agents package.json names no version");
    }
    clientVersion = manifest.version;
  }
  return clientVersion;
}

function initializeText(id: number): string {
  const params = {
    protocolVersion: LEGACY_PROTOCOL_VERSION,
    capabilities: {},
    clientInfo: { name: CLIENT_NAME, version: packageVersion() },
  };
  return requestText(id, INITIALIZE, params, false);
}

function requireLegacyVersion(initialized: Answer): void {
  if ("failure" in initialized || initialized.result.protocolVersion !== LEGACY_PROTOCOL_VERSION) {
    throw new Legacy();
  }
}

function isRequestId(id: unknown): boolean {
  return typeof id === "number" || (typeof id === "string" && id.length <= MAX_REQUEST_ID_CHARS);
}

export function serverRequestReply(message: unknown): JsonObject | undefined {
  if (!isObject(message) || typeof message.method !== "string" || !isRequestId(message.id)) {
    return undefined;
  }
  const { id, method } = message;
  if (method === PING) {
    return { jsonrpc: "2.0", id, result: {} };
  }
  return { jsonrpc: "2.0", id, error: { code: METHOD_NOT_FOUND, message: METHOD_NOT_FOUND_TEXT } };
}

export function isSessionId(text: string): boolean {
  return text.length <= MAX_SESSION_ID_CHARS && SESSION_ID_CHARS.test(text);
}

function sessionIdIn(headers: IncomingHttpHeaders): string | undefined {
  const sessionId = headers[SESSION_HEADER];
  if (sessionId === undefined) {
    return undefined;
  }
  if (typeof sessionId !== "string" || !isSessionId(sessionId)) {
    throw new Fault(RESULT_INVALID);
  }
  return sessionId;
}

function legacyHeaders(sessionId: string | undefined): Readonly<Record<string, string>> {
  const versioned = { [PROTOCOL_VERSION_HEADER]: LEGACY_PROTOCOL_VERSION };
  return sessionId === undefined ? versioned : { ...versioned, [SESSION_HEADER]: sessionId };
}

function requestHeaders(
  routeHeaders: Readonly<Record<string, string>>,
  eraHeaders: Readonly<Record<string, string>>,
  bearer: string | undefined,
): Readonly<Record<string, string>> {
  return {
    ...routeHeaders,
    "content-type": "application/json",
    accept: ACCEPTED_MEDIA_TYPES,
    ...UNENCODED_REPLY_HEADERS,
    ...eraHeaders,
    ...(bearer === undefined ? {} : { authorization: bearerAuthorization(bearer) }),
  };
}

function isSuccess(status: number): boolean {
  return status >= FIRST_SUCCESS_STATUS && status < FIRST_STATUS_PAST_SUCCESS;
}

function endsSession(deleteStatus: number | undefined): boolean {
  return deleteStatus !== undefined && (isSuccess(deleteStatus) || HARMLESS_SESSION_END_STATUSES.has(deleteStatus));
}

function isModernError(message: JsonObject): boolean {
  const error = message.error;
  return isObject(error) && typeof error.code === "number" && MODERN_ERROR_CODES.has(error.code);
}

function eraVerdict({ status, reply }: Received): EraVerdict {
  if (reply !== undefined && (isSuccess(status) || isModernError(reply.message))) {
    return "modern";
  }
  if (status === BAD_REQUEST) {
    return FALLBACK;
  }
  return OLDER_SERVER_STATUSES.has(status) ? "legacy" : undefined;
}

function replyOf({ status, reply }: Received): Reply {
  if (reply === undefined) {
    throw new Fault(isSuccess(status) ? RESULT_INVALID : SERVER_UNAVAILABLE);
  }
  return reply;
}

function parsedJson(payload: Buffer): unknown {
  try {
    return JSON.parse(payload.toString("utf8")) as unknown;
  } catch (error) {
    if (error instanceof SyntaxError) {
      return undefined;
    }
    throw error;
  }
}

function responseIn(payload: Buffer): JsonObject | undefined {
  return responseOf(parsedJson(payload));
}

function responseOf(message: unknown): JsonObject | undefined {
  const isResponse = isObject(message) && ("result" in message || "error" in message);
  return isResponse && isCoreRepresentable(message, MAX_REPLY_NESTING) ? message : undefined;
}

function isWellFormed(message: unknown): boolean {
  const pending: unknown[] = [message];
  while (pending.length > 0) {
    const value = pending.pop();
    if (typeof value === "string") {
      if (!value.isWellFormed()) {
        return false;
      }
    } else if (Array.isArray(value)) {
      for (const item of value as readonly unknown[]) {
        pending.push(item);
      }
    } else if (isObject(value)) {
      for (const [key, item] of Object.entries(value)) {
        if (!key.isWellFormed()) {
          return false;
        }
        pending.push(item);
      }
    }
  }
  return true;
}

function answer(reply: Reply): Answer {
  if (!isWellFormed(reply.message)) {
    throw new Fault(RESULT_INVALID);
  }
  if (!("error" in reply.message)) {
    const result = reply.message.result;
    if (!isObject(result)) {
      throw new Fault(RESULT_INVALID);
    }
    return { result };
  }
  const error = reply.message.error;
  if (!isObject(error) || !Number.isSafeInteger(error.code) || typeof error.message !== "string") {
    throw new Fault(RESULT_INVALID);
  }
  return { failure: { code: error.code as number, message: error.message } };
}

function capped(text: string): string {
  const bytes = Buffer.from(text, "utf8");
  if (bytes.byteLength <= MAX_ERROR_TEXT_BYTES) {
    return text;
  }
  let end = MAX_ERROR_TEXT_BYTES;
  while (end > 0 && (bytes[end] & UTF8_CONTINUATION_MASK) === UTF8_CONTINUATION_BITS) {
    end -= 1;
  }
  return bytes.subarray(0, end).toString("utf8");
}

function contentText(content: unknown): string | undefined {
  if (!Array.isArray(content)) {
    return undefined;
  }
  const parts: string[] = [];
  for (const block of content as readonly unknown[]) {
    const kind = isObject(block) ? block.type : undefined;
    if (typeof kind !== "string") {
      return undefined;
    }
    if (kind !== TEXT_BLOCK) {
      parts.push(`[unsupported content: ${kind}]`);
      continue;
    }
    const text = (block as JsonObject).text;
    if (typeof text !== "string") {
      return undefined;
    }
    parts.push(text);
  }
  return parts.join("\n");
}

export function toolOutcome(result: JsonObject): McpResult {
  const failed = result.isError ?? false;
  if ((result.resultType ?? COMPLETE) !== COMPLETE || typeof failed !== "boolean") {
    return { kind: "failure", message: RESULT_INVALID };
  }
  const structured = result.structuredContent;
  if (structured !== undefined && structured !== null && !failed) {
    return { kind: "output", value: structured };
  }
  const text = contentText(result.content);
  if (text === undefined) {
    return { kind: "failure", message: RESULT_INVALID };
  }
  return failed ? { kind: "failure", message: capped(text) || TOOL_FAILED } : { kind: "output", value: text };
}

function isIdempotent(settings: ToolSettings, tool: string): boolean {
  return Object.hasOwn(settings, tool) && settings[tool].idempotent === true;
}

function toolDoc(spec: JsonObject, settings: ToolSettings): JsonObject {
  const { tool } = spec.mcp as { readonly tool: string };
  const { requiresApproval = false, redact = [], atMostOnce } = Object.hasOwn(settings, tool) ? settings[tool] : {};
  return {
    ...spec,
    requires_approval: requiresApproval,
    ...(redact.length === 0 ? {} : { redact: [...redact] }),
    ...(atMostOnce ? { at_most_once: true } : {}),
  };
}

function recomputedHeaders(
  listing: Listing,
  tool: string,
  args: JsonObject,
): Readonly<Record<string, string>> | undefined {
  const doc = listing.docs.find((listed) => (listed.mcp as { readonly tool: string }).tool === tool);
  if (doc === undefined) {
    return undefined;
  }
  try {
    const { headers } = callJson({ type: "mcp_headers", tool, parameters: doc.parameters, arguments: args });
    return headers as Readonly<Record<string, string>>;
  } catch (error) {
    if (error instanceof CoreRejected) {
      return undefined;
    }
    throw error;
  }
}

type CoreDropped = { readonly tool?: string; readonly problem: string };

function droppedTools(normalized: JsonObject): Map<string, Dropped> {
  const dropped = new Map<string, Dropped>();
  for (const { tool, problem } of normalized.dropped as readonly CoreDropped[]) {
    const logged = { tool: tool?.slice(0, MAX_LOGGED_TOOL_NAME_CHARS), problem };
    dropped.set(JSON.stringify([logged.tool ?? null, problem]), logged);
  }
  return dropped;
}

function listedNames(tools: readonly unknown[]): Set<string> {
  return new Set(tools.flatMap((tool) => (isObject(tool) && typeof tool.name === "string" ? [tool.name] : [])));
}

function pageTools(page: JsonObject): readonly unknown[] {
  if (!Array.isArray(page.tools)) {
    throw new Fault(RESULT_INVALID);
  }
  return page.tools as readonly unknown[];
}

function nextCursor(page: JsonObject): string | undefined {
  const cursor = page.nextCursor ?? undefined;
  if (cursor !== undefined && typeof cursor !== "string") {
    throw new Fault(RESULT_INVALID);
  }
  return cursor;
}

function ttlMs(page: JsonObject): number {
  return typeof page.ttlMs === "number" && page.ttlMs >= 0 ? page.ttlMs : 0;
}

function transportFailure(error: unknown, signal: AbortSignal): unknown {
  return signal.aborted ? signal.reason : new Fault(SERVER_UNAVAILABLE, { cause: error });
}

function isUnbuildableRequest(error: unknown): boolean {
  return (
    error instanceof TypeError &&
    "code" in error &&
    typeof error.code === "string" &&
    error.code.startsWith(UNBUILDABLE_REQUEST_CODE_PREFIX)
  );
}

function postFailure(error: unknown, signal: AbortSignal): unknown {
  if (signal.aborted) {
    return signal.reason;
  }
  if (error instanceof ConnectFailed) {
    return new Unsent({ cause: error });
  }
  if (isUnbuildableRequest(error)) {
    return new CoreDefect(REQUEST_UNBUILDABLE);
  }
  return transportFailure(error, signal);
}

async function within<T>(
  ms: number,
  parent: AbortSignal,
  expiry: Error,
  work: (limit: Limit) => Promise<T>,
): Promise<T> {
  const deadline = new AbortController();
  const deadlineAtMs = performance.now() + ms;
  const timer = setTimeout(() => deadline.abort(expiry), ms);
  try {
    return await work({ signal: AbortSignal.any([parent, deadline.signal]), deadlineAtMs });
  } finally {
    clearTimeout(timer);
  }
}

async function settlesWithin(settling: Promise<unknown>, ms: number): Promise<boolean> {
  const waited = new AbortController();
  try {
    return await Promise.race([settling.then(() => true), sleep(ms, false, { signal: waited.signal })]);
  } finally {
    waited.abort();
  }
}

async function* receivedChunks(response: IncomingMessage, signal: AbortSignal): AsyncGenerator<Buffer> {
  try {
    yield* cappedChunks(response as AsyncIterable<Buffer>, MAX_BODY_BYTES);
  } catch (error) {
    throw error instanceof BodyTooLarge ? new Fault(RESULT_INVALID) : transportFailure(error, signal);
  }
}

async function receivedBody(response: IncomingMessage, signal: AbortSignal): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of receivedChunks(response, signal)) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function* eventStreamData(response: IncomingMessage, signal: AbortSignal): AsyncGenerator<Buffer> {
  const framer = new SseFramer();
  try {
    for await (const chunk of receivedChunks(response, signal)) {
      for (const { data } of framer.feed(chunk)) {
        yield Buffer.from(data);
      }
    }
  } catch (error) {
    throw error instanceof SseTooLarge ? new Fault(RESULT_INVALID) : error;
  }
}

function answersPost(message: JsonObject, id: number): boolean {
  return message.id === id || ((message.id ?? undefined) === undefined && "error" in message);
}

async function streamedReply(
  response: IncomingMessage,
  id: number,
  signal: AbortSignal,
  answerServerRequest: AnswerServerRequest | undefined,
): Promise<Reply> {
  let serverRequests = 0;
  for await (const payload of eventStreamData(response, signal)) {
    const parsed = parsedJson(payload);
    const serverRequestAnswer = serverRequestReply(parsed);
    if (answerServerRequest !== undefined && serverRequestAnswer !== undefined) {
      serverRequests += 1;
      if (serverRequests > MAX_SERVER_REQUESTS_PER_STREAM) {
        throw new Fault(RESULT_INVALID);
      }
      answerServerRequest(serverRequestAnswer);
      continue;
    }
    const message = responseOf(parsed);
    if (message?.id === id) {
      return { message, size: payload.byteLength };
    }
  }
  throw new Fault(SERVER_UNAVAILABLE);
}

async function received(
  response: IncomingMessage,
  id: number,
  signal: AbortSignal,
  answerServerRequest: AnswerServerRequest | undefined,
): Promise<Received> {
  const status = response.statusCode ?? 0;
  const succeeded = isSuccess(status);
  if (succeeded && isContentEncoded(response.headers["content-encoding"])) {
    throw new Fault(RESULT_INVALID);
  }
  const mediaType = (response.headers["content-type"] ?? "").split(";")[0].trim().toLowerCase();
  if (succeeded && mediaType === EVENT_STREAM) {
    return { status, reply: await streamedReply(response, id, signal, answerServerRequest) };
  }
  const body = await receivedBody(response, signal);
  const message = responseIn(body);
  const answers = message !== undefined && answersPost(message, id);
  return { status, reply: answers ? { message, size: body.byteLength } : undefined };
}

const MODERN_HEADERS: Readonly<Record<string, string>> = Object.freeze({
  [PROTOCOL_VERSION_HEADER]: PROTOCOL_VERSION,
});

export class HttpTransport implements Transport {
  readonly #name: string;
  readonly #url: URL;
  readonly #pool: HttpPool;
  readonly #connectTimeoutMs: number;
  readonly #closed = new AbortController();
  readonly #background = new Set<Promise<void>>();
  readonly #openings = new Map<string | undefined, Promise<Session>>();
  readonly #evicted = new Set<Session>();
  #era: Era = "unknown";
  #sessionsByLastRequest: readonly Session[] = [];
  #nextId = 1;

  constructor(server: McpHttp) {
    this.#name = server.name;
    this.#url = new URL(server.url);
    this.#pool = new HttpPool(server.maxInFlight + LISTING_CONNECTIONS, process.env);
    this.#connectTimeoutMs = Math.ceil(server.connectTimeoutS * MS_PER_S);
  }

  async request(
    method: string,
    params: JsonObject,
    headers: Readonly<Record<string, string>>,
    bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<Reply> {
    signal.throwIfAborted();
    if (this.#era === "legacy") {
      return this.#requestedIn(await this.#sessionOf(bearer, signal), bearer, method, params, signal);
    }
    const era = this.#era;
    const id = this.#takenId();
    const response = await this.#posted(requestText(id, method, params, true), headers, MODERN_HEADERS, bearer, signal);
    const answered = await this.#receivedFrom(response, id, signal);
    if (era === "unknown") {
      await this.#decided(eraVerdict(answered), bearer, signal);
    }
    return replyOf(answered);
  }

  async negotiate(): Promise<void> {}

  async close(): Promise<void> {
    this.#closed.abort(new Fault(SERVER_UNAVAILABLE));
    await Promise.allSettled([...this.#openings.values()]);
    const open = [...this.#sessionsByLastRequest, ...this.#evicted];
    try {
      await Promise.all([...this.#background, ...open.map((session) => this.#sessionEnded(session))]);
    } finally {
      this.#pool.close();
    }
  }

  #takenId(): number {
    const id = this.#nextId;
    this.#nextId += 1;
    return id;
  }

  async #receivedFrom(
    response: IncomingMessage,
    id: number,
    signal: AbortSignal,
    answerServerRequest?: AnswerServerRequest,
  ): Promise<Received> {
    try {
      return await received(response, id, signal, answerServerRequest);
    } finally {
      response.destroy();
    }
  }

  async #decided(verdict: EraVerdict, bearer: string | undefined, signal: AbortSignal): Promise<void> {
    if (verdict === "modern" && this.#era === "unknown") {
      this.#era = "modern";
    } else if (verdict === "legacy") {
      throw new Legacy();
    } else if (verdict === FALLBACK) {
      await this.#sessionOf(bearer, signal);
      throw new Unsent();
    }
  }

  async #sessionOf(bearer: string | undefined, signal: AbortSignal): Promise<Session> {
    const held = this.#sessionsByLastRequest.find((session) => session.id === undefined || session.bearer === bearer);
    return held ?? (await this.#opened(bearer, signal));
  }

  async #requestedIn(
    session: Session,
    bearer: string | undefined,
    method: string,
    params: JsonObject,
    signal: AbortSignal,
  ): Promise<Reply> {
    const id = this.#takenId();
    const request = requestText(id, method, params, false);
    const sender: Credentials = { id: session.id, bearer };
    const abandon = (): void => this.#inBackground(() => this.#cancelNotified(id, sender));
    signal.addEventListener("abort", abandon, { once: true });
    this.#requestStarted(session);
    const answered = await this.#answeredIn(sender, id, request, signal).finally(() => {
      signal.removeEventListener("abort", abandon);
      this.#requestEnded(session);
    });
    if (answered.status === SESSION_GONE_STATUS && session.id !== undefined) {
      await this.#reopenedAfter(session, signal);
      throw new Unsent();
    }
    const reply = replyOf(answered);
    session.answered = true;
    return reply;
  }

  async #answeredIn(sender: Credentials, id: number, request: string, signal: AbortSignal): Promise<Received> {
    const response = await this.#posted(request, NO_HEADERS, legacyHeaders(sender.id), sender.bearer, signal);
    return this.#receivedFrom(response, id, signal, (reply) =>
      this.#inBackground(() => this.#serverRequestAnswered(reply, sender)),
    );
  }

  #requestStarted(session: Session): void {
    session.requestsInFlight += 1;
    if (this.#sessionsByLastRequest.includes(session)) {
      this.#sessionsByLastRequest = [...this.#sessionsByLastRequest.filter((held) => held !== session), session];
    }
  }

  #requestEnded(session: Session): void {
    session.requestsInFlight -= 1;
    this.#endedOnceIdle(session);
  }

  async #reopenedAfter(expired: Session, signal: AbortSignal): Promise<void> {
    this.#sessionsByLastRequest = this.#sessionsByLastRequest.filter((held) => held !== expired);
    if (!expired.answered) {
      throw new Fault(SERVER_UNAVAILABLE);
    }
    await this.#sessionOf(expired.bearer, signal);
  }

  #opened(bearer: string | undefined, signal: AbortSignal): Promise<Session> {
    const opening =
      this.#openings.get(bearer) ?? this.#sessionOpened(bearer).finally(() => this.#openings.delete(bearer));
    this.#openings.set(bearer, opening);
    return untilAborted(opening, signal);
  }

  async #sessionOpened(bearer: string | undefined): Promise<Session> {
    const expiry = new Fault(SERVER_UNAVAILABLE);
    const opened = await within(HANDSHAKE_TIMEOUT_MS, this.#closed.signal, expiry, async ({ signal }) => {
      const id = await this.#initialized(bearer, signal);
      await this.#notified(INITIALIZED, legacyHeaders(id), bearer, signal);
      return { id, bearer, answered: false, requestsInFlight: 0 };
    });
    this.#era = "legacy";
    this.#held(opened);
    return opened;
  }

  #held(opened: Session): void {
    const sessions = [...this.#sessionsByLastRequest, opened];
    this.#sessionsByLastRequest = sessions.slice(-MAX_SESSIONS_PER_SERVER);
    for (const session of sessions.slice(0, -MAX_SESSIONS_PER_SERVER)) {
      this.#evicted.add(session);
      this.#endedOnceIdle(session);
    }
  }

  #endedOnceIdle(evicted: Session): void {
    const isIdle = evicted.requestsInFlight === 0 && !this.#closed.signal.aborted;
    if (isIdle && this.#evicted.delete(evicted)) {
      this.#track(this.#sessionEnded(evicted));
    }
  }

  #inBackground(send: () => Promise<void>): void {
    if (!this.#closed.signal.aborted) {
      this.#track(send());
    }
  }

  #track(sending: Promise<void>): void {
    const tracked = sending.finally(() => this.#background.delete(tracked));
    this.#background.add(tracked);
  }

  async #cancelNotified(id: number, sender: Credentials): Promise<void> {
    await this.#delivered("POST", cancellationText(id), sender);
  }

  async #serverRequestAnswered(reply: JsonObject, sender: Credentials): Promise<void> {
    const status = await this.#delivered("POST", JSON.stringify(reply), sender);
    if (status === undefined || !isSuccess(status)) {
      logWarning(MCP_REPLY_FAILED, { server: this.#name });
    }
  }

  async #sessionEnded(session: Session): Promise<void> {
    if (session.id === undefined) {
      return;
    }
    if (!endsSession(await this.#delivered("DELETE", "", session))) {
      logWarning(MCP_SESSION_END_FAILED, { server: this.#name });
    }
  }

  async #delivered(method: HttpMethod, body: string, sender: Credentials): Promise<number | undefined> {
    const limit = AbortSignal.timeout(NOTIFY_TIMEOUT_S * MS_PER_S);
    try {
      const response = await this.#pool.send(method, this.#url, {
        headers: requestHeaders(NO_HEADERS, legacyHeaders(sender.id), sender.bearer),
        body,
        signal: limit,
        connectTimeoutMs: this.#connectTimeoutMs,
      });
      response.destroy();
      return response.statusCode;
    } catch (error) {
      if (limit.aborted || error instanceof ConnectionLost) {
        return undefined;
      }
      throw error;
    }
  }

  async #initialized(bearer: string | undefined, signal: AbortSignal): Promise<string | undefined> {
    const id = this.#takenId();
    const response = await this.#posted(initializeText(id), NO_HEADERS, NO_HEADERS, bearer, signal);
    requireLegacyVersion(answer(replyOf(await this.#receivedFrom(response, id, signal))));
    return sessionIdIn(response.headers);
  }

  async #notified(
    method: string,
    eraHeaders: Readonly<Record<string, string>>,
    bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<void> {
    const response = await this.#posted(notificationText(method), NO_HEADERS, eraHeaders, bearer, signal);
    response.destroy();
    if (!isSuccess(response.statusCode ?? 0)) {
      throw new Fault(SERVER_UNAVAILABLE);
    }
  }

  async #posted(
    body: string,
    routeHeaders: Readonly<Record<string, string>>,
    eraHeaders: Readonly<Record<string, string>>,
    bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<IncomingMessage> {
    try {
      return await this.#pool.post(this.#url, {
        headers: requestHeaders(routeHeaders, eraHeaders, bearer),
        body,
        signal,
        connectTimeoutMs: this.#connectTimeoutMs,
      });
    } catch (error) {
      throw postFailure(error, signal);
    }
  }
}

export const OVERSIZED_LINE: unique symbol = Symbol("oversized line");

export type SplitLine = Buffer | typeof OVERSIZED_LINE;

export class LineSplitter {
  readonly #maxBytes: number;
  #unread: Buffer = Buffer.alloc(0);
  #insideOversizedLine = false;

  constructor(maxBytes: number) {
    this.#maxBytes = maxBytes;
  }

  push(chunk: Buffer): SplitLine[] {
    const lines: SplitLine[] = [];
    this.#unread = Buffer.concat([this.#unread, chunk]);
    for (let end = this.#unread.indexOf(LINE_FEED); end >= 0; end = this.#unread.indexOf(LINE_FEED)) {
      const line = this.#unread.subarray(0, end);
      this.#unread = this.#unread.subarray(end + 1);
      if (this.#insideOversizedLine) {
        this.#insideOversizedLine = false;
      } else if (line.byteLength > this.#maxBytes) {
        lines.push(OVERSIZED_LINE);
      } else {
        lines.push(line);
      }
    }
    if (this.#unread.byteLength > this.#maxBytes) {
      this.#unread = Buffer.alloc(0);
      if (!this.#insideOversizedLine) {
        this.#insideOversizedLine = true;
        lines.push(OVERSIZED_LINE);
      }
    }
    return lines;
  }
}

export function nextBackoffS(previousS: number, answered: boolean): number {
  if (answered || previousS === 0) {
    return RESPAWN_BACKOFF_BASE_S;
  }
  return Math.min(previousS * 2, RESPAWN_BACKOFF_CAP_S);
}

type Exit = { readonly code: number | null; readonly signal: NodeJS.Signals | null };

function exitStatus({ code, signal }: Exit): number {
  if (code !== null) {
    return code;
  }
  if (signal === null) {
    throw new CoreDefect("MCP stdio child exited with neither an exit code nor a signal");
  }
  return -constants.signals[signal];
}

function childEnvironment(server: McpStdio, host: Environment): Record<string, string> {
  const inherited = INHERITED_ENVIRONMENT.flatMap((name) => {
    const value = host[name];
    return value === undefined ? [] : [[name, value] as const];
  });
  return { ...Object.fromEntries(inherited), ...server.env };
}

function spawned(server: McpStdio): Promise<StdioChild> {
  return new Promise((resolve, reject) => {
    const child = spawn(server.command, [...server.args], {
      env: childEnvironment(server, process.env),
      stdio: ["pipe", "pipe", "ignore"],
    });
    child.once("spawn", () => resolve(child));
    child.once("error", (error) => reject(new Unsent({ cause: error })));
  });
}

export class Child {
  gone = false;
  goneAtMs = 0;
  answered = false;
  readonly #spawned: StdioChild;
  readonly #exited: Promise<Exit>;
  readonly #waiting = new Map<number, (reply: Reply | undefined) => void>();

  constructor(child: StdioChild) {
    this.#spawned = child;
    const lines = new LineSplitter(MAX_LINE_BYTES);
    this.#exited = new Promise((resolve) => {
      child.once("exit", (code, signal) => resolve({ code, signal }));
    });
    child.stdout.on("data", (chunk: Buffer) => {
      for (const line of lines.push(chunk)) {
        if (line === OVERSIZED_LINE) {
          this.#answerWaiting(OVERSIZED_REPLY);
        } else {
          this.#deliver(line);
        }
      }
    });
    child.stdout.once("close", () => this.#leave());
    child.once("exit", () => this.#leave());
    child.on("error", () => this.#leave());
    child.stdin.on("error", () => this.#leave());
  }

  exchange(id: number, request: string, signal: AbortSignal): Promise<Reply> {
    return new Promise((resolve, reject) => {
      if (this.gone || signal.aborted) {
        reject(signal.aborted ? signal.reason : new Unsent());
        return;
      }
      const abandon = (): void => {
        this.#waiting.delete(id);
        this.#write(cancellationText(id));
        reject(signal.reason);
      };
      this.#waiting.set(id, (reply) => {
        signal.removeEventListener("abort", abandon);
        if (reply === undefined) {
          reject(new Fault(SERVER_UNAVAILABLE));
        } else {
          resolve(reply);
        }
      });
      signal.addEventListener("abort", abandon, { once: true });
      this.#write(request);
    });
  }

  async retired(): Promise<number> {
    this.#spawned.stdin.end();
    for (const signal of EXIT_ESCALATION) {
      if (await settlesWithin(this.#exited, EXIT_GRACE_MS)) {
        break;
      }
      this.#spawned.kill(signal);
    }
    return exitStatus(await this.#exited);
  }

  notify(notification: string): void {
    this.#write(notification);
  }

  #write(line: string): void {
    if (this.#spawned.stdin.writable) {
      this.#spawned.stdin.write(`${line}\n`);
    }
  }

  #deliver(line: Buffer): void {
    const parsed = parsedJson(line);
    const serverRequestAnswer = serverRequestReply(parsed);
    if (serverRequestAnswer !== undefined) {
      this.#write(JSON.stringify(serverRequestAnswer));
      return;
    }
    const message = responseOf(parsed);
    const deliver = typeof message?.id === "number" ? this.#waiting.get(message.id) : undefined;
    if (message === undefined || deliver === undefined) {
      return;
    }
    this.answered = true;
    this.#waiting.delete(message.id as number);
    deliver({ message, size: line.byteLength });
  }

  #leave(): void {
    if (this.gone) {
      return;
    }
    this.gone = true;
    this.goneAtMs = performance.now();
    this.#answerWaiting(undefined);
  }

  #answerWaiting(reply: Reply | undefined): void {
    const waiting = [...this.#waiting.values()];
    this.#waiting.clear();
    for (const deliver of waiting) {
      deliver(reply);
    }
  }
}

export class StdioTransport implements Transport {
  readonly #server: McpStdio;
  readonly #closed: AbortSignal;
  #child: Child | undefined;
  #reviving: Promise<Child> | undefined;
  #backoffS = 0;
  #respawnAtMs = 0;
  #unreportedExit: number | undefined;
  #era: Era = "unknown";
  #negotiating: Promise<void> | undefined;
  #initializedChild: Child | undefined;
  #nextId = 1;

  constructor(server: McpStdio, closed: AbortSignal) {
    this.#server = server;
    this.#closed = closed;
  }

  async request(
    method: string,
    params: JsonObject,
    _headers: Readonly<Record<string, string>>,
    _bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<Reply> {
    signal.throwIfAborted();
    const child = await this.#liveChild(signal);
    const id = this.#takenId();
    return child.exchange(id, requestText(id, method, params, this.#era !== "legacy"), signal);
  }

  negotiate(stopped: AbortSignal): Promise<void> {
    if (this.#era !== "unknown") {
      return Promise.resolve();
    }
    this.#negotiating ??= this.#negotiated().finally(() => {
      this.#negotiating = undefined;
    });
    return untilAborted(this.#negotiating, stopped);
  }

  async close(): Promise<void> {
    await Promise.allSettled([this.#reviving, this.#negotiating]);
    const child = this.#child;
    this.#child = undefined;
    await child?.retired();
  }

  #takenId(): number {
    const id = this.#nextId;
    this.#nextId += 1;
    return id;
  }

  async #negotiated(): Promise<void> {
    this.#era = await this.#probedEra();
    if (this.#era !== "legacy") {
      return;
    }
    const child = await this.#liveChild(this.#closed);
    if (child !== this.#initializedChild) {
      await this.#initialize(child);
    }
  }

  async #probedEra(): Promise<Era> {
    let reply: Reply;
    try {
      reply = await within(LISTING_TIMEOUT_MS, this.#closed, new Legacy(), ({ signal }) =>
        this.request(DISCOVER, {}, NO_HEADERS, undefined, signal),
      );
    } catch (error) {
      if (error instanceof Legacy) {
        return "legacy";
      }
      throw error;
    }
    const discovered = answer(reply);
    if ("failure" in discovered) {
      if (MODERN_ERROR_CODES.has(discovered.failure.code)) {
        throw new Fault(SERVER_UNAVAILABLE);
      }
      return "legacy";
    }
    const supported = discovered.result.supportedVersions;
    if (!Array.isArray(supported) || !supported.includes(PROTOCOL_VERSION)) {
      throw new Fault(SERVER_UNAVAILABLE);
    }
    return "modern";
  }

  async #initialize(child: Child): Promise<void> {
    const id = this.#takenId();
    const request = initializeText(id);
    try {
      const reply = await within(HANDSHAKE_TIMEOUT_MS, this.#closed, new Fault(SERVER_UNAVAILABLE), ({ signal }) =>
        child.exchange(id, request, signal),
      );
      requireLegacyVersion(answer(reply));
    } catch (error) {
      await this.#bury(child);
      throw error;
    }
    child.notify(notificationText(INITIALIZED));
    this.#initializedChild = child;
  }

  #liveChild(signal: AbortSignal): Promise<Child> {
    if (this.#child !== undefined && !this.#child.gone) {
      return Promise.resolve(this.#child);
    }
    this.#reviving ??= this.#revived().finally(() => {
      this.#reviving = undefined;
    });
    return untilAborted(this.#reviving, signal);
  }

  async #revived(): Promise<Child> {
    if (this.#child !== undefined) {
      await this.#bury(this.#child);
    }
    const remainingMs = this.#respawnAtMs - performance.now();
    if (remainingMs > 0) {
      await sleep(remainingMs, undefined, { signal: this.#closed }).catch((error: unknown) => {
        throw transportFailure(error, this.#closed);
      });
    }
    this.#closed.throwIfAborted();
    const child = new Child(await spawned(this.#server));
    this.#reportRestart();
    if (this.#era === "legacy") {
      await this.#initialize(child);
    }
    this.#child = child;
    return child;
  }

  async #bury(exited: Child): Promise<void> {
    const exitCode = await exited.retired();
    this.#child = undefined;
    this.#backoffS = nextBackoffS(this.#backoffS, exited.answered);
    this.#respawnAtMs = exited.goneAtMs + this.#backoffS * MS_PER_S;
    this.#unreportedExit = exitCode;
  }

  #reportRestart(): void {
    const exitCode = this.#unreportedExit;
    this.#unreportedExit = undefined;
    if (exitCode !== undefined) {
      logWarning(MCP_SERVER_RESTARTED, { server: this.#server.name, exit_code: exitCode });
    }
  }
}

export class ServerQueue {
  readonly #maxInFlight: number;
  readonly #waiting = new Map<string, (() => void)[]>();
  #inFlight = 0;

  constructor(maxInFlight: number) {
    this.#maxInFlight = maxInFlight;
  }

  async run<T>(tenant: string, signal: AbortSignal, work: () => Promise<T>): Promise<T> {
    signal.throwIfAborted();
    await this.#admitted(tenant, signal);
    try {
      return await work();
    } finally {
      this.#release();
    }
  }

  #admitted(tenant: string, signal: AbortSignal): Promise<void> {
    if (this.#inFlight < this.#maxInFlight && this.#waiting.size === 0) {
      this.#inFlight += 1;
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const admit = (): void => {
        signal.removeEventListener("abort", abandon);
        this.#inFlight += 1;
        resolve();
      };
      const abandon = (): void => {
        this.#forget(tenant, admit);
        reject(signal.reason);
      };
      signal.addEventListener("abort", abandon, { once: true });
      const calls = this.#waiting.get(tenant);
      if (calls === undefined) {
        this.#waiting.set(tenant, [admit]);
      } else {
        calls.push(admit);
      }
    });
  }

  #forget(tenant: string, admit: () => void): void {
    const calls = this.#waiting.get(tenant) ?? [];
    const position = calls.indexOf(admit);
    if (position >= 0) {
      calls.splice(position, 1);
    }
    if (calls.length === 0) {
      this.#waiting.delete(tenant);
    }
  }

  #release(): void {
    this.#inFlight -= 1;
    while (this.#waiting.size > 0 && this.#inFlight < this.#maxInFlight) {
      this.#admitNextInRotation();
    }
  }

  #admitNextInRotation(): void {
    for (const [tenant, calls] of this.#waiting) {
      const admit = calls.shift();
      if (admit === undefined) {
        throw new CoreDefect(`MCP call queue holds tenant ${JSON.stringify(tenant)} with no waiting call`);
      }
      this.#waiting.delete(tenant);
      if (calls.length > 0) {
        this.#waiting.set(tenant, calls);
      }
      admit();
      return;
    }
  }
}

function compareCodePoints(left: string, right: string): number {
  const rightChars = right[Symbol.iterator]();
  for (const leftChar of left) {
    const rightChar = rightChars.next();
    if (rightChar.done === true) {
      return 1;
    }
    if (leftChar !== rightChar.value) {
      return compareChars(leftChar, rightChar.value);
    }
  }
  return rightChars.next().done === true ? 0 : -1;
}

function compareChars(left: string, right: string): number {
  const astralAboveBmp = left.length - right.length;
  if (astralAboveBmp !== 0) {
    return astralAboveBmp;
  }
  return left < right ? -1 : 1;
}

class Connection {
  readonly #server: McpServer;
  readonly #closed = new AbortController();
  readonly #transport: Transport;
  readonly #queue: ServerQueue;
  #listing: Listing | undefined;
  #relisting: Promise<Listing> | undefined;

  constructor(server: McpServer) {
    this.#server = server;
    this.#transport = isHttp(server) ? new HttpTransport(server) : new StdioTransport(server, this.#closed.signal);
    this.#queue = new ServerQueue(server.maxInFlight);
  }

  async toolDocs(bearer: string | undefined): Promise<readonly JsonObject[]> {
    const listing = await this.#currentListing(bearer);
    const [unlisted] = Object.keys(this.#server.tools)
      .filter((tool) => !listing.names.has(tool))
      .sort(compareCodePoints);
    if (unlisted !== undefined) {
      throw new StartError(`mcp.${this.#server.name}.tools.${unlisted}: the server lists no such tool`);
    }
    return listing.docs;
  }

  async #currentListing(bearer: string | undefined): Promise<Listing> {
    const held = this.#listing;
    if (held !== undefined && performance.now() < held.expiresAtMs) {
      return held;
    }
    try {
      return await this.#relisted(bearer, this.#closed.signal);
    } catch (error) {
      if (error instanceof Legacy) {
        throw new McpLegacyServer(this.#server.name, SUPPORTED_VERSIONS);
      }
      if (error instanceof Fault) {
        throw new McpServerUnavailable(this.#server.name, { cause: error });
      }
      throw error;
    }
  }

  async call(
    route: McpRoute,
    args: JsonObject,
    tenant: string,
    bearer: string | undefined,
    cancelled: AbortSignal,
  ): Promise<McpOutcome> {
    const stopped = AbortSignal.any([cancelled, this.#closed.signal]);
    try {
      return await within(this.#server.callTimeoutS * MS_PER_S, stopped, new CallTimedOut(), (limit) =>
        this.#called(route, args, tenant, bearer, limit),
      );
    } catch (error) {
      if (error instanceof CallTimedOut) {
        return { kind: "timed_out" };
      }
      if (error instanceof Fault) {
        return { kind: "failure", message: error.message };
      }
      if (cancelled.aborted && error === cancelled.reason) {
        return { kind: "failure", message: SERVER_UNAVAILABLE };
      }
      throw error;
    }
  }

  async close(): Promise<void> {
    this.#closed.abort(new Fault(SERVER_UNAVAILABLE));
    await Promise.allSettled([this.#relisting]);
    await this.#transport.close();
  }

  async #called(
    route: McpRoute,
    args: JsonObject,
    tenant: string,
    bearer: string | undefined,
    limit: Limit,
  ): Promise<McpResult> {
    const heldListsTool = this.#listing?.names.has(route.tool) ?? false;
    if (!heldListsTool && !(await this.#relists(route.tool, bearer, limit.signal))) {
      return { kind: "failure", message: TOOL_UNAVAILABLE };
    }
    const idempotent = route.at_most_once !== true && isIdempotent(this.#server.tools, route.tool);
    let sent = route;
    for (let attempt = 1; ; attempt += 1) {
      const attempted = await this.#attempted(sent, args, tenant, bearer, limit.signal);
      if (attempted.kind !== RETRYABLE) {
        return attempted;
      }
      const { reason, failure } = attempted;
      const delayS = retryDelayWithinS(attempt, reason, idempotent, remainingS(limit));
      if (delayS === undefined) {
        return failure;
      }
      if (reason === "header_mismatch") {
        const listing = await this.#relisted(bearer, limit.signal);
        if (!listing.names.has(route.tool)) {
          return { kind: "failure", message: TOOL_UNAVAILABLE };
        }
        const headers = recomputedHeaders(listing, route.tool, args);
        if (headers === undefined || isDeepStrictEqual(headers, sent.headers)) {
          return failure;
        }
        sent = { ...route, headers };
      }
      const retried = { method: TOOLS_CALL, tool: route.tool, attempt: attempt + 1, reason };
      await this.#backoff(delayS, limit.signal, retried);
    }
  }

  async #attempted(
    route: McpRoute,
    args: JsonObject,
    tenant: string,
    bearer: string | undefined,
    signal: AbortSignal,
  ): Promise<McpResult | Retryable> {
    let reply: Reply;
    try {
      reply = await this.#queue.run(tenant, signal, () =>
        this.#transport.request(TOOLS_CALL, { name: route.tool, arguments: args }, route.headers, bearer, signal),
      );
    } catch (error) {
      signal.throwIfAborted();
      const reason = retryReason(error);
      if (reason === undefined) {
        throw error;
      }
      return { kind: RETRYABLE, reason, failure: { kind: "failure", message: SERVER_UNAVAILABLE } };
    }
    if (reply.size > MAX_RESULT_BYTES) {
      return { kind: "failure", message: RESULT_INVALID };
    }
    const answered = answer(reply);
    if ("result" in answered) {
      return toolOutcome(answered.result);
    }
    const { code, message } = answered.failure;
    if (code === INVALID_PARAMS && !(await this.#relists(route.tool, bearer, signal))) {
      return { kind: "failure", message: TOOL_UNAVAILABLE };
    }
    const failure: McpResult = { kind: "failure", message: capped(`MCP error ${code}: ${message}`) };
    return code === HEADER_MISMATCH ? { kind: RETRYABLE, reason: "header_mismatch", failure } : failure;
  }

  async #backoff(delayS: number, signal: AbortSignal, retried: LogMessage): Promise<void> {
    logWarning(MCP_RETRIED, { server: this.#server.name, ...retried });
    await sleep(delayS * MS_PER_S, undefined, { signal }).catch((error: unknown) => {
      throw transportFailure(error, signal);
    });
  }

  async #relists(tool: string, bearer: string | undefined, signal: AbortSignal): Promise<boolean> {
    return (await this.#relisted(bearer, signal)).names.has(tool);
  }

  #relisted(bearer: string | undefined, signal: AbortSignal): Promise<Listing> {
    this.#relisting ??= this.#heldListing(bearer).finally(() => {
      this.#relisting = undefined;
    });
    return untilAborted(this.#relisting, signal);
  }

  async #heldListing(bearer: string | undefined): Promise<Listing> {
    const listing = await this.#listedWithinBudget(bearer);
    const known = this.#listing?.dropped;
    const newlyDropped = [...listing.dropped].filter(([key]) => known?.has(key) !== true);
    for (const [, { tool, problem }] of newlyDropped.sort(([key], [other]) => (key < other ? -1 : 1))) {
      logWarning(MCP_TOOL_DROPPED, { server: this.#server.name, problem, ...(tool === undefined ? {} : { tool }) });
    }
    this.#listing = listing;
    return listing;
  }

  #listedWithinBudget(bearer: string | undefined): Promise<Listing> {
    const expiry = new Fault(SERVER_UNAVAILABLE);
    return within(LISTING_BUDGET_MS, this.#closed.signal, expiry, async (budget) => {
      for (let attempt = 1; ; attempt += 1) {
        try {
          return await this.#fetchedListing(bearer, budget.signal);
        } catch (error) {
          budget.signal.throwIfAborted();
          const reason = retryReason(error);
          if (reason === undefined) {
            throw error;
          }
          const delayS = retryDelayWithinS(attempt, reason, LISTING_IS_IDEMPOTENT, remainingS(budget));
          if (delayS === undefined) {
            throw error;
          }
          await this.#backoff(delayS, budget.signal, { method: TOOLS_LIST, attempt: attempt + 1, reason });
        }
      }
    });
  }

  async #fetchedListing(bearer: string | undefined, stopped: AbortSignal): Promise<Listing> {
    await this.#transport.negotiate(stopped);
    let tools: readonly unknown[] = [];
    let shortestTtlMs = Infinity;
    let cursor: string | undefined;
    for (let pages = 0; pages < MAX_LISTING_PAGES; pages += 1) {
      const page = await this.#listingPage(cursor, bearer, stopped);
      tools = tools.concat(pageTools(page));
      if (tools.length > MAX_LISTED_TOOLS) {
        throw new Fault(LISTING_TOO_LARGE);
      }
      shortestTtlMs = Math.min(shortestTtlMs, ttlMs(page));
      cursor = nextCursor(page);
      if (cursor === undefined) {
        return this.#listingOf(tools, shortestTtlMs);
      }
    }
    throw new Fault(LISTING_TOO_LARGE);
  }

  #listingOf(tools: readonly unknown[], ttl: number): Listing {
    const normalized = callJson({ type: "mcp_tools", server: this.#server.name, tools });
    return {
      docs: (normalized.tools as readonly JsonObject[]).map((spec) => toolDoc(spec, this.#server.tools)),
      names: listedNames(tools),
      dropped: droppedTools(normalized),
      expiresAtMs: performance.now() + ttl,
    };
  }

  async #listingPage(
    cursor: string | undefined,
    bearer: string | undefined,
    stopped: AbortSignal,
  ): Promise<JsonObject> {
    const params = cursor === undefined ? {} : { cursor };
    const reply = await within(LISTING_TIMEOUT_MS, stopped, new Fault(SERVER_UNAVAILABLE), ({ signal }) =>
      this.#transport.request(TOOLS_LIST, params, { [METHOD_HEADER]: TOOLS_LIST }, bearer, signal),
    );
    const page = answer(reply);
    if ("failure" in page) {
      throw new Fault(SERVER_UNAVAILABLE);
    }
    return page.result;
  }
}

function bearerOf(bearers: Bearers, server: string): string | undefined {
  return Object.hasOwn(bearers, server) ? bearers[server] : undefined;
}

export class McpServers {
  readonly #servers: ReadonlyMap<string, McpServer>;
  readonly #connections = new Map<string, Connection>();

  constructor(servers: readonly McpServer[]) {
    if (!servers.every((server) => FACTORY_BUILT.has(server))) {
      throw new TypeError("mcp servers must be built with McpHttp() or McpStdio()");
    }
    const names = servers.map((server) => server.name);
    const duplicates = [...new Set(names.filter((name, index) => names.indexOf(name) !== index))].sort();
    if (duplicates.length > 0) {
      throw new RangeError(`duplicate MCP server name: ${duplicates.join(", ")}`);
    }
    this.#servers = new Map(servers.map((server) => [server.name, server]));
  }

  get names(): string[] {
    return [...this.#servers.keys()].sort();
  }

  bearers(host: Environment = process.env): Bearers {
    const bearers: Record<string, string> = {};
    for (const server of this.#servers.values()) {
      const variable = isHttp(server) ? server.bearerEnv : undefined;
      if (variable === undefined) {
        continue;
      }
      const source = `mcp.${server.name}.bearer`;
      const bearer = host[variable];
      if (bearer === undefined || bearer === "") {
        throw new StartError(`${source}: set ${variable}`);
      }
      if (!isSendableHeader("authorization", bearerAuthorization(bearer))) {
        throw new StartError(`${source}: not a valid HTTP header value`);
      }
      bearers[server.name] = bearer;
    }
    return bearers;
  }

  async toolDocs(bearers: Bearers): Promise<JsonObject[]> {
    const listings = await Promise.all(
      [...this.#servers.keys()].map((name) => this.#connection(name).toolDocs(bearerOf(bearers, name))),
    );
    return listings.flat();
  }

  async call(
    route: McpRoute,
    args: JsonObject,
    tenant: string,
    bearers: Bearers,
    cancelled: AbortSignal,
  ): Promise<McpOutcome> {
    const bearer = bearerOf(bearers, route.server);
    return this.#connection(route.server).call(route, args, tenant, bearer, cancelled);
  }

  async close(): Promise<void> {
    const connections = [...this.#connections.values()];
    this.#connections.clear();
    await Promise.all(connections.map((connection) => connection.close()));
  }

  #connection(name: string): Connection {
    const held = this.#connections.get(name);
    if (held !== undefined) {
      return held;
    }
    const server = this.#servers.get(name);
    if (server === undefined) {
      throw new CoreDefect(`core dispatched a call to an MCP server this agent lacks: ${JSON.stringify(name)}`);
    }
    const connection = new Connection(server);
    this.#connections.set(name, connection);
    return connection;
  }
}
