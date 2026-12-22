import type { IncomingMessage } from "node:http";
import { isIPv4 } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";

import type { ModelCall, ProviderName } from "./core.ts";
import { Countdown, StreamPauses } from "./deadline.ts";
import { CoreDefect, MissingApiKey, StartError } from "./errors.ts";
import { ConnectionLost, HttpPool, isSendableHeader, responseChunks } from "./http-pool.ts";
import { BodyTooLarge, UNENCODED_REPLY_HEADERS, cappedChunks, isContentEncoded } from "./http-reply.ts";
import { SseFramer, SseTooLarge, streamBatches, type SseEvent } from "./stream.ts";

export type ProviderAuth = "bearer" | "none";

export type ProviderConfig = {
  readonly baseUrl?: string;
  readonly apiKey?: string;
  readonly timeoutS?: number;
  readonly connectTimeoutS?: number;
  readonly auth?: ProviderAuth;
};

export type Clock = {
  nowMs(): number;
  sleep(ms: number, signal?: AbortSignal): Promise<void>;
  randomU32(): number;
};

export const SYSTEM_CLOCK: Clock = Object.freeze({
  nowMs: () => Date.now(),
  sleep: async (ms: number, signal?: AbortSignal) => {
    await sleep(ms, undefined, { signal });
  },
  randomU32: () => crypto.getRandomValues(new Uint32Array(1))[0],
});

export type TransportFailure = "timeout" | "connection" | "too_large";

export type HttpReply = {
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
};

export type StreamEnd = { readonly status: number; readonly headers: Readonly<Record<string, string>> };

export type ModelResult =
  | { readonly http: HttpReply; readonly now_ms: number; readonly random: number }
  | { readonly stream_end: StreamEnd; readonly now_ms: number; readonly random: number }
  | { readonly failure: TransportFailure; readonly random: number };

export type StreamBatchSink = (batch: readonly SseEvent[], pauses: StreamPauses) => Promise<void>;

export type CallOptions = { readonly signal?: AbortSignal; readonly onStream?: StreamBatchSink };

export type ProvidersOptions = {
  readonly openai?: ProviderConfig;
  readonly anthropic?: ProviderConfig;
  readonly gemini?: ProviderConfig;
  readonly local?: ProviderConfig;
  readonly maxInFlight?: number;
  readonly clock?: Clock;
};

type KeyHeaders = Readonly<Record<string, string>>;

type Endpoint = {
  readonly baseUrl: string;
  readonly keyHeaders: KeyHeaders;
  readonly timeoutS: number;
  readonly connectTimeoutS: number;
};

export type RunEndpoints = ReadonlyMap<ProviderName, Endpoint>;

type HostedProvider = Exclude<ProviderName, typeof LOCAL_PROVIDER>;

type ProviderDefaults = {
  readonly baseUrl: string;
  readonly baseUrlEnv: string;
  readonly apiKeyEnv: string;
  readonly keyHeaders: (apiKey: string) => KeyHeaders;
};

const LOCAL_PROVIDER = "local";
const NO_AUTH: ProviderAuth = "none";
const MS_PER_S = 1000;
const MODEL_DEADLINE_REASON = "model call timed out";
const PAUSE_BUDGET_REASON = "stream consumer pause budget spent";

const bearerHeaders = (apiKey: string): KeyHeaders => ({ authorization: bearerAuthorization(apiKey) });

const PROVIDER_DEFAULTS: Readonly<Record<HostedProvider, ProviderDefaults>> = {
  openai: {
    baseUrl: "https://api.openai.com/v1",
    baseUrlEnv: "OPENAI_BASE_URL",
    apiKeyEnv: "OPENAI_API_KEY",
    keyHeaders: bearerHeaders,
  },
  anthropic: {
    baseUrl: "https://api.anthropic.com",
    baseUrlEnv: "ANTHROPIC_BASE_URL",
    apiKeyEnv: "ANTHROPIC_API_KEY",
    keyHeaders: bearerHeaders,
  },
  gemini: {
    baseUrl: "https://generativelanguage.googleapis.com",
    baseUrlEnv: "GEMINI_BASE_URL",
    apiKeyEnv: "GEMINI_API_KEY",
    keyHeaders: (apiKey) => ({ "x-goog-api-key": apiKey }),
  },
};

const PROVIDER_NAMES: readonly ProviderName[] = ["openai", "anthropic", "gemini", LOCAL_PROVIDER];
const DEFAULT_TIMEOUT_S = 180;
const DEFAULT_CONNECT_TIMEOUT_S = 5;
const DEFAULT_MAX_IN_FLIGHT = 64;
const MAX_TIMER_MS = 0xffff_ffff;
const MAX_NODE_TIMER_MS = 2 ** 31 - 1;
const MAX_BODY_BYTES = 16 * 1024 * 1024;
const PASSED_RESPONSE_HEADERS = ["retry-after", "retry-after-ms", "x-should-retry"] as const;
const FIRST_SUCCESS_STATUS = 200;
const FIRST_STATUS_PAST_SUCCESS = 300;
const LOOPBACK_HOSTNAMES = new Set(["localhost", "[::1]"]);
const IPV4_LOOPBACK_PREFIX = "127.";

function requireSecondsUpTo(seconds: number, field: string, maxMs: number): number {
  if (!(seconds > 0 && Math.ceil(seconds * 1000) <= maxMs)) {
    throw new RangeError(`${field} must be a positive number of seconds up to ${Math.floor(maxMs / 1000)}`);
  }
  return seconds;
}

export function requireTimeoutS(timeoutS: number, field: string): number {
  return requireSecondsUpTo(timeoutS, field, MAX_TIMER_MS);
}

export function requireConnectTimeoutS(connectTimeoutS: number, field: string): number {
  return requireSecondsUpTo(connectTimeoutS, field, MAX_NODE_TIMER_MS);
}

export function requireMaxInFlight(maxInFlight: number): number {
  if (!(Number.isSafeInteger(maxInFlight) && maxInFlight > 0)) {
    throw new RangeError("maxInFlight must be a positive integer");
  }
  return maxInFlight;
}

function isLoopback(hostname: string): boolean {
  return LOOPBACK_HOSTNAMES.has(hostname) || (isIPv4(hostname) && hostname.startsWith(IPV4_LOOPBACK_PREFIX));
}

export function baseUrlProblem(baseUrl: string): string | undefined {
  if (!URL.canParse(baseUrl)) {
    return "not a valid URL";
  }
  const { protocol, hostname, username, password } = new URL(baseUrl);
  if (!(protocol === "https:" || (protocol === "http:" && isLoopback(hostname)))) {
    return "https required off loopback";
  }
  if (username !== "" || password !== "") {
    return "credentials not allowed";
  }
  return undefined;
}

function requireSafeBaseUrl(provider: ProviderName, baseUrl: string): string {
  const problem = baseUrlProblem(baseUrl);
  if (problem !== undefined) {
    throw new StartError(`providers.${provider}.base_url: ${problem}`);
  }
  return baseUrl.replace(/\/+$/, "");
}

export function bearerAuthorization(apiKey: string): string {
  return `Bearer ${apiKey}`;
}

function requireHeaderSafeKey(provider: ProviderName, keyHeaders: KeyHeaders): KeyHeaders {
  if (!Object.entries(keyHeaders).every(([name, value]) => isSendableHeader(name, value))) {
    throw new StartError(`providers.${provider}.api_key: not a valid HTTP header value`);
  }
  return keyHeaders;
}

type Environment = Readonly<Record<string, string | undefined>>;

function resolveApiKey(provider: ProviderName, config: ProviderConfig, env: Environment): string | undefined {
  const fromEnv = provider === LOCAL_PROVIDER ? undefined : env[PROVIDER_DEFAULTS[provider].apiKeyEnv];
  return config.apiKey || fromEnv || undefined;
}

function isLoopbackUrl(baseUrl: string): boolean {
  return isLoopback(new URL(baseUrl).hostname);
}

function localKeyHeaders(config: ProviderConfig, baseUrl: string): KeyHeaders {
  if (config.auth === NO_AUTH) {
    return {};
  }
  if (config.apiKey) {
    return requireHeaderSafeKey(LOCAL_PROVIDER, bearerHeaders(config.apiKey));
  }
  if (isLoopbackUrl(baseUrl)) {
    return {};
  }
  throw new MissingApiKey(`set new Providers({ local: { apiKey } }) or auth: "none" for a model server off loopback`);
}

function resolvedLimits(config: ProviderConfig): Pick<Endpoint, "timeoutS" | "connectTimeoutS"> {
  return {
    timeoutS: config.timeoutS ?? DEFAULT_TIMEOUT_S,
    connectTimeoutS: config.connectTimeoutS ?? DEFAULT_CONNECT_TIMEOUT_S,
  };
}

function resolveLocalEndpoint(config: ProviderConfig): Endpoint {
  if (!config.baseUrl) {
    throw new StartError(`providers.${LOCAL_PROVIDER}.base_url: required`);
  }
  const baseUrl = requireSafeBaseUrl(LOCAL_PROVIDER, config.baseUrl);
  return { baseUrl, keyHeaders: localKeyHeaders(config, baseUrl), ...resolvedLimits(config) };
}

function resolveEndpoint(provider: ProviderName, config: ProviderConfig, env: Environment): Endpoint {
  if (provider === LOCAL_PROVIDER) {
    return resolveLocalEndpoint(config);
  }
  if (config.auth === NO_AUTH) {
    throw new StartError(`providers.${provider}.auth: "none" is only for local`);
  }
  const defaults = PROVIDER_DEFAULTS[provider];
  const baseUrl = requireSafeBaseUrl(provider, config.baseUrl ?? (env[defaults.baseUrlEnv] || defaults.baseUrl));
  const apiKey = resolveApiKey(provider, config, env);
  if (apiKey === undefined) {
    throw new MissingApiKey(`set ${defaults.apiKeyEnv} or new Providers({ ${provider}: { apiKey } })`);
  }
  const keyHeaders = requireHeaderSafeKey(provider, defaults.keyHeaders(apiKey));
  return { baseUrl, keyHeaders, ...resolvedLimits(config) };
}

function joinedHeader(response: IncomingMessage, name: string): string | undefined {
  return response.headersDistinct[name]?.join(", ");
}

function passedHeaders(response: IncomingMessage): Record<string, string> {
  const passed: Record<string, string> = {};
  for (const name of PASSED_RESPONSE_HEADERS) {
    const value = joinedHeader(response, name);
    if (value !== undefined) {
      passed[name] = value;
    }
  }
  return passed;
}

async function readCapped(body: AsyncIterable<Buffer>): Promise<string | undefined> {
  const chunks: Buffer[] = [];
  try {
    for await (const chunk of cappedChunks(body, MAX_BODY_BYTES)) {
      chunks.push(chunk);
    }
  } catch (error) {
    if (error instanceof BodyTooLarge) {
      return undefined;
    }
    throw error;
  }
  return Buffer.concat(chunks).toString("utf8");
}

async function readStream(body: AsyncIterable<Buffer>, onStream: StreamBatchSink, pauses: StreamPauses): Promise<void> {
  const framer = new SseFramer();
  try {
    for await (const chunk of cappedChunks(body, MAX_BODY_BYTES)) {
      for (const batch of streamBatches(framer.feed(chunk))) {
        await onStream(batch, pauses);
      }
    }
  } catch (error) {
    throw error instanceof BodyTooLarge ? new SseTooLarge(`streamed reply over ${MAX_BODY_BYTES} bytes`) : error;
  }
}

function isTimeoutOrAbort(error: unknown): boolean {
  return error instanceof DOMException && (error.name === "TimeoutError" || error.name === "AbortError");
}

class FifoSlots {
  #free: number;
  readonly #waiting: (() => void)[] = [];

  constructor(size: number) {
    this.#free = size;
  }

  async acquire(): Promise<void> {
    if (this.#free > 0) {
      this.#free -= 1;
      return;
    }
    await new Promise<void>((resolve) => this.#waiting.push(resolve));
  }

  release(): void {
    const next = this.#waiting.shift();
    if (next === undefined) {
      this.#free += 1;
      return;
    }
    next();
  }
}

export class Providers {
  readonly #configs: Readonly<Record<ProviderName, ProviderConfig>>;
  readonly #slots: FifoSlots;
  readonly #pool: HttpPool;
  readonly #clock: Clock;

  constructor({
    openai = {},
    anthropic = {},
    gemini = {},
    local = {},
    maxInFlight = DEFAULT_MAX_IN_FLIGHT,
    clock = SYSTEM_CLOCK,
  }: ProvidersOptions = {}) {
    for (const [provider, config] of Object.entries({ openai, anthropic, gemini, local })) {
      if (typeof config !== "object" || config === null || Array.isArray(config)) {
        throw new TypeError(`providers.${provider}: must be a ProviderConfig object`);
      }
    }
    const configs = { openai: { ...openai }, anthropic: { ...anthropic }, gemini: { ...gemini }, local: { ...local } };
    for (const [provider, { timeoutS, connectTimeoutS }] of Object.entries(configs)) {
      if (timeoutS !== undefined) {
        requireTimeoutS(timeoutS, `providers.${provider}.timeoutS`);
      }
      if (connectTimeoutS !== undefined) {
        requireConnectTimeoutS(connectTimeoutS, `providers.${provider}.connectTimeoutS`);
      }
    }
    this.#configs = configs;
    this.#slots = new FifoSlots(requireMaxInFlight(maxInFlight));
    this.#pool = new HttpPool(maxInFlight, process.env);
    this.#clock = clock;
  }

  async close(): Promise<void> {
    this.#pool.close();
  }

  resolvedKeys(): Readonly<Record<string, string>> {
    const keys: Record<string, string> = {};
    for (const provider of PROVIDER_NAMES) {
      const apiKey = resolveApiKey(provider, this.#configs[provider], process.env);
      if (apiKey !== undefined) {
        keys[provider] = apiKey;
      }
    }
    return keys;
  }

  check(names: Iterable<ProviderName>): RunEndpoints {
    const endpoints = new Map<ProviderName, Endpoint>();
    for (const provider of names) {
      endpoints.set(provider, resolveEndpoint(provider, this.#configs[provider], process.env));
    }
    return endpoints;
  }

  async call(
    endpoints: RunEndpoints,
    effect: ModelCall,
    timeoutS?: number,
    { signal, onStream }: CallOptions = {},
  ): Promise<ModelResult> {
    const endpoint = endpoints.get(effect.provider);
    if (endpoint === undefined) {
      throw new CoreDefect(`core called provider ${effect.provider} the run did not announce`);
    }
    const streamed = effect.http.stream === true;
    if (streamed && onStream === undefined) {
      throw new CoreDefect("core requested a streamed model call the host did not");
    }
    const totalTimeoutS = requireTimeoutS(timeoutS ?? endpoint.timeoutS, "timeoutS");
    if (effect.delay_ms !== undefined) {
      await this.#clock.sleep(effect.delay_ms, signal);
    }
    await this.#slots.acquire();
    try {
      return await this.#send(endpoint, effect, totalTimeoutS, signal, streamed ? onStream : undefined);
    } finally {
      this.#slots.release();
    }
  }

  async #send(
    endpoint: Endpoint,
    effect: ModelCall,
    timeoutS: number,
    cancel: AbortSignal | undefined,
    onStream: StreamBatchSink | undefined,
  ): Promise<ModelResult> {
    const timeoutMs = Math.ceil(timeoutS * MS_PER_S);
    const deadline = new Countdown(timeoutMs, MODEL_DEADLINE_REASON);
    const pauseBudget = new Countdown(timeoutMs, PAUSE_BUDGET_REASON);
    deadline.start();
    try {
      const response = await this.#pool.post(new URL(endpoint.baseUrl + effect.http.path), {
        headers: { ...effect.http.headers, ...UNENCODED_REPLY_HEADERS, ...endpoint.keyHeaders },
        body: effect.request,
        signal: cancel === undefined ? deadline.signal : AbortSignal.any([deadline.signal, cancel]),
        connectTimeoutMs: Math.ceil(endpoint.connectTimeoutS * MS_PER_S),
      });
      try {
        return await this.#received(response, onStream, new StreamPauses(deadline, pauseBudget));
      } finally {
        response.destroy();
      }
    } catch (error) {
      if (cancel?.aborted) {
        throw error instanceof ConnectionLost ? cancel.reason : error;
      }
      if (error instanceof SseTooLarge) {
        return this.#failure("too_large");
      }
      if (error instanceof ConnectionLost) {
        return this.#failure(deadline.signal.aborted ? "timeout" : "connection");
      }
      if (isTimeoutOrAbort(error)) {
        return this.#failure("timeout");
      }
      throw error;
    } finally {
      deadline.stop();
      pauseBudget.stop();
    }
  }

  async #received(
    response: IncomingMessage,
    onStream: StreamBatchSink | undefined,
    pauses: StreamPauses,
  ): Promise<ModelResult> {
    const status = response.statusCode ?? 0;
    const succeeded = status >= FIRST_SUCCESS_STATUS && status < FIRST_STATUS_PAST_SUCCESS;
    if (succeeded && isContentEncoded(joinedHeader(response, "content-encoding"))) {
      return this.#failure("connection");
    }
    if (onStream !== undefined && succeeded) {
      await readStream(responseChunks(response), onStream, pauses);
      return { stream_end: { status, headers: passedHeaders(response) }, ...this.#stamp() };
    }
    const body = await readCapped(responseChunks(response));
    if (body === undefined) {
      return this.#failure("too_large");
    }
    return { http: { status, headers: passedHeaders(response), body }, ...this.#stamp() };
  }

  #stamp(): { readonly now_ms: number; readonly random: number } {
    return { now_ms: this.#clock.nowMs(), random: this.#clock.randomU32() };
  }

  #failure(failure: TransportFailure): ModelResult {
    return { failure, random: this.#clock.randomU32() };
  }
}
