import { afterEach, beforeEach, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Socket } from "node:net";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { inspect, promisify } from "node:util";
import { gzipSync } from "node:zlib";

import { setTimeout as sleep } from "node:timers/promises";

import { Agent } from "../src/agent.ts";
import type { ModelCall, ProviderName } from "../src/core.ts";
import { CoreDefect, MissingApiKey, StartError } from "../src/errors.ts";
import { HttpPool, type PostRequest } from "../src/http-pool.ts";
import { McpHttp, McpStdio } from "../src/mcp.ts";
import { Memory } from "../src/memory.ts";
import {
  Providers,
  type CallOptions,
  type Clock,
  type HttpReply,
  type ModelResult,
  type ProviderConfig,
  type ProvidersOptions,
  type StreamBatchSink,
  type TransportFailure,
} from "../src/providers.ts";
import { MAX_SSE_EVENT_BYTES } from "../src/stream.ts";
import { FIXED_NOW_MS } from "./agent-helpers.ts";
import {
  startFakeProvider,
  type FakeProvider,
  type FakeReply,
  type Script,
  type SseFixtureEvent,
} from "./fake-provider.ts";
import { startProxy, type LoopbackProxy } from "./loopback-proxy.ts";
import { ExactMemory } from "./memory-port.ts";
import { clearProxyEnv } from "./proxy-env.ts";
import { NODE_TIMER_RESOLUTION_MS } from "./timer-resolution.ts";

clearProxyEnv();

const API_KEY = "sk-canary-7f3a";
const FIXED_RANDOM = 4_242;
const BODY_CAP_BYTES = 16 * 1024 * 1024;
const PROVIDER_ENV_VARS = [
  "OPENAI_BASE_URL",
  "OPENAI_API_KEY",
  "ANTHROPIC_BASE_URL",
  "ANTHROPIC_API_KEY",
  "GEMINI_BASE_URL",
  "GEMINI_API_KEY",
];
type M1Provider = Extract<ProviderName, "openai" | "anthropic">;
const PROVIDERS: readonly M1Provider[] = ["openai", "anthropic"];

const WIRE: Readonly<Record<ProviderName, ModelCall["http"]>> = {
  openai: { headers: { "content-type": "application/json" }, path: "/chat/completions" },
  anthropic: {
    headers: { "anthropic-version": "2026-10-21", "content-type": "application/json" },
    path: "/v1/messages",
  },
  gemini: { headers: { "content-type": "application/json" }, path: "/v1beta/models/m:generateContent" },
  local: { headers: { "content-type": "application/json" }, path: "/chat/completions" },
};

const savedEnv = new Map<string, string | undefined>();

beforeEach(() => {
  for (const name of PROVIDER_ENV_VARS) {
    savedEnv.set(name, process.env[name]);
    delete process.env[name];
  }
});

afterEach(() => {
  for (const [name, value] of savedEnv) {
    if (value === undefined) {
      delete process.env[name];
    } else {
      process.env[name] = value;
    }
  }
});

type RecordingClock = Clock & { readonly sleeps: number[] };

function fakeClock(onSleep: () => void = () => {}): RecordingClock {
  const sleeps: number[] = [];
  return {
    sleeps,
    nowMs: () => FIXED_NOW_MS,
    sleep: async (ms: number) => {
      sleeps.push(ms);
      onSleep();
    },
    randomU32: () => FIXED_RANDOM,
  };
}

function modelCall(provider: ProviderName, request = '{"messages":[],"model":"m"}', delayMs?: number): ModelCall {
  return {
    type: "model_call",
    seq: 1,
    key: "run/1",
    request,
    attempt: 0,
    ...(delayMs === undefined ? {} : { delay_ms: delayMs }),
    http: WIRE[provider],
    model: "m",
    provider,
  };
}

async function fake(t: TestContext, options: Parameters<typeof startFakeProvider>[0]): Promise<FakeProvider> {
  const provider = await startFakeProvider(options);
  t.after(() => provider.close());
  return provider;
}

async function proxy(t: TestContext, mode: Parameters<typeof startProxy>[0]): Promise<LoopbackProxy> {
  const started = await startProxy(mode);
  t.after(() => started.close());
  return started;
}

type CheckedRun = {
  call(effect: ModelCall, timeoutS?: number, options?: CallOptions): Promise<ModelResult>;
  close(): Promise<void>;
};

function checkedProviders(
  provider: ProviderName,
  baseUrl: string,
  options: { maxInFlight?: number; clock?: Clock } = {},
  limits: Pick<ProviderConfig, "connectTimeoutS" | "timeoutS"> = {},
): CheckedRun {
  const providers = new Providers({
    [provider]: { baseUrl, apiKey: API_KEY, ...limits },
    clock: fakeClock(),
    ...options,
  });
  const endpoints = providers.check([provider]);
  return {
    call: (effect, timeoutS, callOptions) => providers.call(endpoints, effect, timeoutS, callOptions),
    close: () => providers.close(),
  };
}

function builtUnderProxyEnv<Built>(env: Readonly<Record<string, string>>, build: () => Built): Built {
  Object.assign(process.env, env);
  try {
    return build();
  } finally {
    clearProxyEnv();
  }
}

function httpOf(result: ModelResult): HttpReply {
  assert.ok("http" in result, `expected an http result, got ${JSON.stringify(result)}`);
  return result.http;
}

const OBSERVATION_TIMEOUT_MS = 2_000;
const OBSERVATION_POLL_MS = 5;

async function until(seen: () => boolean): Promise<void> {
  const deadline = performance.now() + OBSERVATION_TIMEOUT_MS;
  while (!seen()) {
    assert.ok(performance.now() < deadline, "the awaited observation never happened");
    await sleep(OBSERVATION_POLL_MS);
  }
}

const FAILS_WITHIN_MS = 500;

async function timedFailure(run: CheckedRun): Promise<{ readonly result: ModelResult; readonly elapsedMs: number }> {
  const started = performance.now();
  const result = await run.call(modelCall("openai"));
  return { result, elapsedMs: performance.now() - started };
}

function assertFailedAt(
  { result, elapsedMs }: Awaited<ReturnType<typeof timedFailure>>,
  failure: TransportFailure,
  limitMs: number,
  name: string,
): void {
  assert.deepEqual(result, { failure, random: FIXED_RANDOM }, name);
  assert.ok(
    elapsedMs > limitMs - NODE_TIMER_RESOLUTION_MS && elapsedMs < limitMs + FAILS_WITHIN_MS,
    `${name} took ${elapsedMs} ms`,
  );
}

const TLS_CERT_PATH = fileURLToPath(new URL("./fixtures/tls/localhost-cert.pem", import.meta.url));
const TLS_KEY_PATH = fileURLToPath(new URL("./fixtures/tls/localhost-key.pem", import.meta.url));
const TLS_CHILD_PATH = fileURLToPath(new URL("./tls-child.ts", import.meta.url));
const CHILD_START_ENV_VARS = ["NODE_EXTRA_CA_CERTS", "NODE_USE_ENV_PROXY"];
const TLS_CHILD_BUDGET_MS = 15_000;
const execFileSettled = promisify(execFile);

async function tlsChildOutcomes(baseUrl: string, calls: number, env: Readonly<Record<string, string>>): Promise<unknown> {
  const inherited = { ...process.env };
  for (const name of CHILD_START_ENV_VARS) {
    delete inherited[name];
  }
  const { stdout } = await execFileSettled(process.execPath, [TLS_CHILD_PATH, baseUrl, API_KEY, String(calls)], {
    env: { ...inherited, ...env },
    timeout: TLS_CHILD_BUDGET_MS,
    killSignal: "SIGKILL",
  });
  return JSON.parse(stdout.trimEnd().split("\n").at(-1) ?? "");
}

for (const provider of PROVIDERS) {
  test(`bearer header and body sent (${provider})`, async (t) => {
    const server = await fake(t, { replies: [{ body: '{"reply":true}' }] });
    const request = '{"messages":[{"content":"hi","role":"user"}],"model":"m"}';

    const result = await checkedProviders(provider, server.url).call(modelCall(provider, request));

    assert.deepEqual(result, {
      http: { status: 200, headers: {}, body: '{"reply":true}' },
      now_ms: FIXED_NOW_MS,
      random: FIXED_RANDOM,
    });
    assert.equal(server.requests.length, 1);
    const [sent] = server.requests;
    assert.equal(sent.path, WIRE[provider].path);
    assert.equal(sent.body, request);
    assert.equal(sent.headers.authorization, `Bearer ${API_KEY}`);
    for (const [name, value] of Object.entries(WIRE[provider].headers)) {
      assert.equal(sent.headers[name], value);
    }
  });
}

test("env supplies base url and key at check time, explicit config wins", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const providers = new Providers({ anthropic: { apiKey: "cfg-key" }, clock: fakeClock() });
  process.env.OPENAI_BASE_URL = server.url;
  process.env.OPENAI_API_KEY = "env-key";
  process.env.ANTHROPIC_BASE_URL = server.url;
  process.env.ANTHROPIC_API_KEY = "env-key";
  process.env.GEMINI_BASE_URL = server.url;
  process.env.GEMINI_API_KEY = "gemini-env-key";

  const endpoints = providers.check(["openai", "anthropic", "gemini"]);
  await providers.call(endpoints, modelCall("openai"));
  await providers.call(endpoints, modelCall("anthropic"));
  await providers.call(endpoints, modelCall("gemini"));

  assert.deepEqual(
    server.requests.map((request) => [request.headers.authorization, request.headers["x-goog-api-key"]]),
    [
      ["Bearer env-key", undefined],
      ["Bearer cfg-key", undefined],
      [undefined, "gemini-env-key"],
    ],
  );
});

test("base url rule", () => {
  const cases: readonly [ProviderName, string, string | undefined][] = [
    ["openai", "https://api.example.com/v1", undefined],
    ["openai", "http://localhost:8080", undefined],
    ["openai", "http://127.0.0.5", undefined],
    ["openai", "http://[::1]:9000", undefined],
    ["openai", "http://10.0.0.1", "providers.openai.base_url: https required off loopback"],
    ["openai", "http://127.0.0.1.example.com", "providers.openai.base_url: https required off loopback"],
    ["openai", "http://localhost.example.com", "providers.openai.base_url: https required off loopback"],
    ["openai", "ftp://localhost", "providers.openai.base_url: https required off loopback"],
    ["openai", "not a url", "providers.openai.base_url: not a valid URL"],
    ["anthropic", "http://192.168.1.10", "providers.anthropic.base_url: https required off loopback"],
    ["openai", "https://user:url-canary@api.example.com", "providers.openai.base_url: credentials not allowed"],
    ["anthropic", "https://url-canary@api.example.com", "providers.anthropic.base_url: credentials not allowed"],
  ];
  for (const [provider, baseUrl, rejection] of cases) {
    const providers = new Providers({ [provider]: { baseUrl, apiKey: API_KEY } });
    if (rejection === undefined) {
      assert.doesNotThrow(() => providers.check([provider]), baseUrl);
      continue;
    }
    assert.throws(
      () => providers.check([provider]),
      (error: unknown) =>
        error instanceof StartError && error.message === rejection && !error.message.includes(API_KEY),
      baseUrl,
    );
  }
});

test("missing key names env var only", () => {
  const cases: readonly [ProviderName, string | undefined, string][] = [
    ["openai", undefined, "set OPENAI_API_KEY or new Providers({ openai: { apiKey } })"],
    ["openai", "", "set OPENAI_API_KEY or new Providers({ openai: { apiKey } })"],
    ["anthropic", undefined, "set ANTHROPIC_API_KEY or new Providers({ anthropic: { apiKey } })"],
  ];
  for (const [provider, envKey, message] of cases) {
    if (envKey !== undefined) {
      process.env[provider === "openai" ? "OPENAI_API_KEY" : "ANTHROPIC_API_KEY"] = envKey;
    }
    const providers = new Providers({ [provider]: { baseUrl: "https://api.example.com" } });
    assert.throws(
      () => providers.check([provider]),
      (error: unknown) => error instanceof MissingApiKey && error.message === message,
    );
  }
});

test("api key that is no header value rejected at check, key absent from message", () => {
  const cases: readonly [ProviderName, string][] = [
    ["openai", "sk-canary\n7f3a"],
    ["anthropic", "sk-canary-Ā7f3a"],
    ["openai", "sk-canary-7f3a\n"],
  ];
  for (const [provider, apiKey] of cases) {
    const providers = new Providers({ [provider]: { baseUrl: "https://api.example.com", apiKey } });
    assert.throws(
      () => providers.check([provider]),
      (error: unknown) =>
        error instanceof StartError && error.message === `providers.${provider}.api_key: not a valid HTTP header value`,
    );
  }
});

test("call with a provider the run did not check is a core defect", async () => {
  const providers = new Providers({ openai: { baseUrl: "http://127.0.0.1:9", apiKey: API_KEY }, clock: fakeClock() });
  const endpoints = providers.check(["openai"]);

  await assert.rejects(
    providers.call(endpoints, modelCall("anthropic")),
    (error) => error instanceof CoreDefect && error.message === "core called provider anthropic the run did not announce",
  );
});

test("request that cannot be built is a defect, not a connection failure", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const effect = modelCall("openai");
  const broken: ModelCall = { ...effect, http: { ...effect.http, headers: { "x-broken": "a\nb" } } };

  await assert.rejects(checkedProviders("openai", server.url).call(broken), TypeError);
  assert.equal(server.requests.length, 0);
});

test("api key stays out of serialized providers", () => {
  const providers = new Providers({ openai: { baseUrl: "https://api.example.com", apiKey: API_KEY } });
  providers.check(["openai"]);

  assert.ok(!JSON.stringify(providers).includes(API_KEY));
  assert.ok(!inspect(providers, { showHidden: true, depth: null }).includes(API_KEY));
});

test("invalid limits rejected at construction", () => {
  const cases: readonly [string, () => Providers][] = [
    ["maxInFlight 0", () => new Providers({ maxInFlight: 0 })],
    ["maxInFlight 2.5", () => new Providers({ maxInFlight: 2.5 })],
    ["timeoutS 0", () => new Providers({ openai: { timeoutS: 0 } })],
    ["timeoutS NaN", () => new Providers({ anthropic: { timeoutS: Number.NaN } })],
    ["connectTimeoutS 0", () => new Providers({ openai: { connectTimeoutS: 0 } })],
  ];
  for (const [name, construct] of cases) {
    assert.throws(construct, RangeError, name);
  }
});

const NODE_TIMER_LIMIT_S = 2_147_483;
const PAST_NODE_TIMER_LIMIT_S = [NODE_TIMER_LIMIT_S + 1, 3e6];
const DURATION_MODEL = "gpt-5.5";

const DURATION_FIELDS: readonly { readonly field: string; readonly build: (seconds: number) => unknown }[] = [
  { field: "providers.openai.timeoutS", build: (timeoutS) => new Providers({ openai: { timeoutS } }) },
  {
    field: "providers.anthropic.connectTimeoutS",
    build: (connectTimeoutS) => new Providers({ anthropic: { connectTimeoutS } }),
  },
  {
    field: `models.${DURATION_MODEL}.timeoutS`,
    build: (timeoutS) => new Agent({ name: "a", model: DURATION_MODEL, models: { [DURATION_MODEL]: { timeoutS } } }),
  },
  { field: "toolTimeoutS", build: (toolTimeoutS) => new Agent({ name: "a", model: DURATION_MODEL, toolTimeoutS }) },
  { field: "callTimeoutS", build: (callTimeoutS) => McpStdio({ name: "docs", command: "server", callTimeoutS }) },
  {
    field: "connectTimeoutS",
    build: (connectTimeoutS) => McpHttp({ name: "docs", url: "http://127.0.0.1:9/mcp", connectTimeoutS }),
  },
  {
    field: "timeoutS",
    build: (timeoutS) =>
      new Memory({ name: "notes", adapter: new ExactMemory(), embed: async (texts) => texts.map(() => [1]), timeoutS }),
  },
];

function beyondTimerLimit(field: string): (error: unknown) => boolean {
  return (error) =>
    error instanceof RangeError &&
    error.message === `${field} must be a positive number of seconds up to ${NODE_TIMER_LIMIT_S}`;
}

test("every duration field refuses values beyond the node timer limit", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const run = checkedProviders("openai", server.url);

  for (const seconds of PAST_NODE_TIMER_LIMIT_S) {
    for (const { field, build } of DURATION_FIELDS) {
      assert.throws(() => build(seconds), beyondTimerLimit(field), `${field} ${seconds}`);
    }
    await assert.rejects(run.call(modelCall("openai"), seconds), beyondTimerLimit("timeoutS"), `call ${seconds}`);
  }
  assert.equal(server.requests.length, 0);
});

test("every duration field accepts the node timer limit", () => {
  for (const { field, build } of DURATION_FIELDS) {
    assert.doesNotThrow(() => build(NODE_TIMER_LIMIT_S), field);
  }
});

const SLOWER_THAN_EARLY_FIRE_MS = 50;

test("the largest accepted timeout does not fire early", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }], delayMs: SLOWER_THAN_EARLY_FIRE_MS });

  const result = await checkedProviders("openai", server.url).call(modelCall("openai"), NODE_TIMER_LIMIT_S);

  assert.equal(httpOf(result).status, 200);
});

test("providers reject a config that is not an object", () => {
  const cases: readonly [ProviderName, unknown][] = [
    ["local", null],
    ["openai", "sk-test-not-echoed"],
    ["gemini", []],
    ["anthropic", 3],
  ];
  for (const [provider, config] of cases) {
    assert.throws(
      () => new Providers({ [provider]: config } as unknown as ProvidersOptions),
      new TypeError(`providers.${provider}: must be a ProviderConfig object`),
    );
  }
});

test("providers keep defaults for omitted configs", () => {
  assert.doesNotThrow(() => new Providers({ openai: undefined }));
  assert.doesNotThrow(() => new Providers());
});

test("invalid proxy variable is a start error without its value", () => {
  const password = "p#ss";

  const failure = (() => {
    try {
      return new HttpPool(1, { https_proxy: `http://u:${password}@127.0.0.1:1` });
    } catch (thrown) {
      return thrown;
    }
  })();

  assert.ok(failure instanceof StartError, inspect(failure));
  assert.ok(!inspect(failure, { depth: null }).includes(password));
});

test("unsupported proxy scheme error holds no proxy URL", () => {
  const failure = (() => {
    try {
      return new HttpPool(1, { HTTPS_PROXY: "socks5://u:s3cret@127.0.0.1:1" });
    } catch (thrown) {
      return thrown;
    }
  })();

  assert.ok(failure instanceof StartError, inspect(failure));
  const shown = inspect(failure, { depth: null });
  assert.ok(!shown.includes("s3cret") && !shown.includes("u:"), shown);
});

test("redirect not followed", async (t) => {
  const server = await fake(t, { replies: [{ status: 302, headers: { location: "/elsewhere" } }] });

  const result = await checkedProviders("openai", server.url).call(modelCall("openai"));

  assert.equal(httpOf(result).status, 302);
  assert.equal(server.requests.length, 1);
});

test("slow drip cut by total timeout", async (t) => {
  const server = await fake(t, { replies: [{ body: "x".repeat(10), dripMs: 400 }] });
  const started = performance.now();

  const result = await checkedProviders("openai", server.url).call(modelCall("openai"), 1);

  assert.deepEqual(result, { failure: "timeout", random: FIXED_RANDOM });
  assert.ok(performance.now() - started <= 1_500, `took ${performance.now() - started} ms`);
});

test("body over cap is too_large", async (t) => {
  const server = await fake(t, {
    replies: [{ body: "x".repeat(BODY_CAP_BYTES) }, { body: "x".repeat(BODY_CAP_BYTES + 1) }],
  });
  const providers = checkedProviders("openai", server.url);

  const atCap = await providers.call(modelCall("openai"));
  const overCap = await providers.call(modelCall("openai"));

  assert.equal(httpOf(atCap).body.length, BODY_CAP_BYTES);
  assert.deepEqual(overCap, { failure: "too_large", random: FIXED_RANDOM });
});

const STREAM_TIMEOUT_S = 0.5;
const CONSUMER_PAUSE_MS = 400;
const PAUSED_STREAM_EVENTS = 4;
const PAUSED_STREAM_INTERVAL_MS = 50;
const PAUSED_BATCH = 3;
const SSE_CHUNK: SseFixtureEvent = { event: "message", data: '{"choices":[]}' };

function streamedCall(): ModelCall {
  const effect = modelCall("openai");
  return { ...effect, http: { ...effect.http, stream: true } };
}

async function acceptingSink(): Promise<void> {}


test("stream outcomes", async (t) => {
  const cases: readonly (readonly [string, FakeReply, ModelResult])[] = [
    [
      "ended",
      { events: Array<SseFixtureEvent>(4).fill(SSE_CHUNK), eventIntervalMs: 10 },
      { stream_end: { status: 200, headers: {} }, now_ms: FIXED_NOW_MS, random: FIXED_RANDOM },
    ],
    ["event over cap", { events: [{ event: "message", data: "x".repeat(MAX_SSE_EVENT_BYTES) }] }, { failure: "too_large", random: FIXED_RANDOM }],
    [
      "refused",
      { status: 429, body: '{"error":{}}' },
      { http: { status: 429, headers: {}, body: '{"error":{}}' }, now_ms: FIXED_NOW_MS, random: FIXED_RANDOM },
    ],
  ];
  for (const [name, reply, expected] of cases) {
    const server = await fake(t, { replies: [reply] });

    const result = await checkedProviders("openai", server.url).call(streamedCall(), 5, { onStream: acceptingSink });

    assert.deepEqual(result, expected, name);
  }
});

const STACKED_GZIP_OVER_CAP = gzipSync(gzipSync(Buffer.alloc(BODY_CAP_BYTES + 1)));
const STACKED_GZIP: Readonly<Record<string, string>> = { "content-encoding": "gzip, gzip" };

test("content-encoded reply is never inflated", async (t) => {
  const cases: readonly (readonly [string, ModelCall, FakeReply, ModelResult])[] = [
    [
      "200",
      modelCall("openai"),
      { headers: STACKED_GZIP, bodyBytes: STACKED_GZIP_OVER_CAP },
      { failure: "connection", random: FIXED_RANDOM },
    ],
    [
      "200 streamed",
      streamedCall(),
      { headers: STACKED_GZIP, bodyBytes: STACKED_GZIP_OVER_CAP },
      { failure: "connection", random: FIXED_RANDOM },
    ],
    [
      "500 stays raw",
      modelCall("openai"),
      { status: 500, headers: STACKED_GZIP, bodyBytes: STACKED_GZIP_OVER_CAP },
      {
        http: { status: 500, headers: {}, body: new TextDecoder().decode(STACKED_GZIP_OVER_CAP) },
        now_ms: FIXED_NOW_MS,
        random: FIXED_RANDOM,
      },
    ],
    [
      "identity in any case",
      modelCall("openai"),
      { headers: { "content-encoding": "Identity" }, body: "{}" },
      { http: { status: 200, headers: {}, body: "{}" }, now_ms: FIXED_NOW_MS, random: FIXED_RANDOM },
    ],
  ];
  for (const [name, effect, reply, expected] of cases) {
    const server = await fake(t, { replies: [reply] });
    let batches = 0;
    const countingSink: StreamBatchSink = async () => {
      batches += 1;
    };

    const result = await checkedProviders("openai", server.url).call(effect, 5, { onStream: countingSink });

    assert.deepEqual([result, batches], [expected, 0], name);
    assert.equal(server.requests[0].headers["accept-encoding"], "identity", name);
  }
});

test("consumer pause past the remaining provider time is not a timeout", async (t) => {
  const server = await fake(t, {
    replies: [{ events: Array<SseFixtureEvent>(PAUSED_STREAM_EVENTS).fill(SSE_CHUNK), eventIntervalMs: PAUSED_STREAM_INTERVAL_MS }],
  });
  let batches = 0;
  const pausingSink: StreamBatchSink = async (_batch, pauses) => {
    batches += 1;
    if (batches === PAUSED_BATCH) {
      await pauses.wait(sleep(CONSUMER_PAUSE_MS), new AbortController().signal);
    }
  };

  const result = await checkedProviders("openai", server.url).call(streamedCall(), STREAM_TIMEOUT_S, {
    onStream: pausingSink,
  });

  assert.deepEqual(result, { stream_end: { status: 200, headers: {} }, now_ms: FIXED_NOW_MS, random: FIXED_RANDOM });
});

test("streamed call without sink is a core defect", async () => {
  await assert.rejects(
    checkedProviders("openai", "http://127.0.0.1:9").call(streamedCall()),
    (error) => error instanceof CoreDefect && /streamed model call/.test(error.message),
  );
});

test("connection refused is connection", async () => {
  const server = await startFakeProvider({ replies: [{ body: "{}" }] });
  const url = server.url;
  await server.close();

  const result = await checkedProviders("openai", url).call(modelCall("openai"));

  assert.deepEqual(result, { failure: "connection", random: FIXED_RANDOM });
});

test("response headers filtered lowercase", async (t) => {
  const server = await fake(t, {
    replies: [
      {
        body: "{}",
        headers: { "Retry-After": "2", "retry-after-ms": "1500", "X-Should-Retry": "true", "x-request-id": "req-1" },
      },
    ],
  });

  const result = await checkedProviders("anthropic", server.url).call(modelCall("anthropic"));

  assert.deepEqual(httpOf(result).headers, { "retry-after": "2", "retry-after-ms": "1500", "x-should-retry": "true" });
});

test("duplicate retry-after joined", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}", headers: { "retry-after": ["1", "2"] } }] });

  const result = await checkedProviders("openai", server.url).call(modelCall("openai"));

  assert.deepEqual(httpOf(result).headers, { "retry-after": "1, 2" });
});

const SLOW_REPLY_MS = 600;
const SHORT_CONNECT_TIMEOUT_S = 0.2;
const STALL_CONNECT_TIMEOUT_S = 0.3;
const STALL_CONNECT_TIMEOUT_MS = 300;
const LONG_TIMEOUT_S = 30;

test("connect stall over https is a connection failure within connectTimeoutS", async (t) => {
  const silent = await proxy(t, "silent");
  const stalled = checkedProviders(
    "openai",
    `https://127.0.0.1:${silent.port}`,
    {},
    { connectTimeoutS: STALL_CONNECT_TIMEOUT_S, timeoutS: LONG_TIMEOUT_S },
  );

  assertFailedAt(await timedFailure(stalled), "connection", STALL_CONNECT_TIMEOUT_MS, "tls stall");
});

test("reply slower than connectTimeoutS on fresh and reused socket succeeds", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }], delayMs: SLOW_REPLY_MS });
  const providers = checkedProviders("openai", server.url, {}, { connectTimeoutS: SHORT_CONNECT_TIMEOUT_S });

  const fresh = await providers.call(modelCall("openai"));
  const reused = await providers.call(modelCall("openai"));

  assert.deepEqual([httpOf(fresh).status, httpOf(reused).status], [200, 200]);
  assert.equal(server.connections, 1);
});

const SEQUENTIAL_CALLS = 20;

test("sequential calls share one keep-alive connection", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const providers = checkedProviders("openai", server.url);

  for (let call = 0; call < SEQUENTIAL_CALLS; call += 1) {
    await providers.call(modelCall("openai"));
  }

  assert.deepEqual([server.requests.length, server.connections], [SEQUENTIAL_CALLS, 1]);
});

const SOCKET_EVENTS = ["connect", "secureConnect", "error", "close"] as const;
const POOLED_CALLS = 3;

function activeTimers(): number {
  return process.getActiveResourcesInfo().filter((resource) => resource === "Timeout").length;
}

test("settled calls leave no timer and no listener behind", async (t) => {
  const answering = await fake(t, { replies: [{ body: "{}" }] });
  const failing = await fake(t, { replies: [{ status: 500, body: "{}" }] });
  const silent = await proxy(t, "silent");
  const sockets: Socket[] = [];
  const realPost = HttpPool.prototype.post;
  t.mock.method(HttpPool.prototype, "post", async function (this: HttpPool, url: URL, request: PostRequest) {
    const response = await realPost.call(this, url, request);
    sockets.push(response.socket);
    return response;
  });
  const timersBefore = activeTimers();

  const pooled = checkedProviders("openai", answering.url);
  const listenersAfterEachCall: number[][] = [];
  for (let call = 0; call < POOLED_CALLS; call += 1) {
    assert.equal(httpOf(await pooled.call(modelCall("openai"))).status, 200);
    const socket = sockets[call];
    listenersAfterEachCall.push(SOCKET_EVENTS.map((event) => socket.listenerCount(event)));
  }
  const failed = await checkedProviders("openai", failing.url).call(modelCall("openai"));
  const stalled = await checkedProviders(
    "openai",
    `https://127.0.0.1:${silent.port}`,
    {},
    { connectTimeoutS: STALL_CONNECT_TIMEOUT_S },
  ).call(modelCall("openai"));

  assert.deepEqual([httpOf(failed).status, stalled], [500, { failure: "connection", random: FIXED_RANDOM }]);
  assert.equal(activeTimers(), timersBefore);
  assert.equal(new Set(sockets.slice(0, POOLED_CALLS)).size, 1);
  assert.deepEqual(listenersAfterEachCall, Array(POOLED_CALLS).fill(listenersAfterEachCall[0]));
});

test("tls child: direct, proxied, untrusted, cleartext", async (t) => {
  const tls = { key: readFileSync(TLS_KEY_PATH), cert: readFileSync(TLS_CERT_PATH) };
  const origin = await fake(t, { replies: [{ body: "{}" }], delayMs: SLOW_REPLY_MS, tls });
  const originTarget = `127.0.0.1:${origin.port}`;
  const trusted = { NODE_EXTRA_CA_CERTS: TLS_CERT_PATH };

  await t.test("direct", async () => {
    assert.deepEqual(await tlsChildOutcomes(origin.url, 2, trusted), [200, 200]);
    assert.equal(origin.connections, 1);
  });

  await t.test("proxied", async (proxiedCase) => {
    const tunnel = await proxy(proxiedCase, "tunnel");

    const outcomes = await tlsChildOutcomes(origin.url, 1, { ...trusted, HTTPS_PROXY: tunnel.url });

    assert.deepEqual([outcomes, tunnel.connectTargets], [[200], [originTarget]]);
  });

  await t.test("untrusted", async (untrustedCase) => {
    const tunnel = await proxy(untrustedCase, "tunnel");

    const outcomes = await tlsChildOutcomes(origin.url, 1, { HTTPS_PROXY: tunnel.url });

    assert.deepEqual([outcomes, tunnel.connectTargets], [["connection"], [originTarget]]);
  });

  await t.test("cleartext", async (cleartextCase) => {
    const silent = await proxy(cleartextCase, "silent");
    const cleartextOrigin = await fake(cleartextCase, { replies: [{ body: "{}" }] });

    const outcomes = await tlsChildOutcomes(cleartextOrigin.url, 1, {
      NODE_USE_ENV_PROXY: "1",
      HTTP_PROXY: silent.url,
      http_proxy: silent.url,
    });

    assert.deepEqual([outcomes, silent.connections], [[200], 0]);
    assert.equal(cleartextOrigin.requests[0].headers.authorization, `Bearer ${API_KEY}`);
  });
});

test("proxy tunnel stall", async (t) => {
  const stalledOrigin = await proxy(t, "silent");
  const tunnel = await proxy(t, "tunnel");
  const silent = await proxy(t, "silent");
  const cases: readonly (readonly [string, LoopbackProxy, number, number, TransportFailure, number])[] = [
    ["tunnel stalls past the connect limit", tunnel, STALL_CONNECT_TIMEOUT_S, LONG_TIMEOUT_S, "connection", 300],
    ["tunnel stalls past the total deadline", tunnel, LONG_TIMEOUT_S, 0.5, "timeout", 500],
    ["proxy never answers CONNECT", silent, 6, LONG_TIMEOUT_S, "connection", 6_000],
  ];
  for (const [name, through, connectTimeoutS, timeoutS, failure, limitMs] of cases) {
    const providers = builtUnderProxyEnv({ HTTPS_PROXY: through.url }, () =>
      checkedProviders("openai", `https://127.0.0.1:${stalledOrigin.port}`, {}, { connectTimeoutS, timeoutS }),
    );
    const proxiedBefore = through.connections;

    assertFailedAt(await timedFailure(providers), failure, limitMs, name);
    assert.equal(through.connections, proxiedBefore + 1, `${name}: the call did not go through the proxy`);
  }
});

test("proxy variable without a scheme is an http proxy, as in Python", async (t) => {
  const stalledOrigin = await proxy(t, "silent");
  const tunnel = await proxy(t, "tunnel");
  const providers = builtUnderProxyEnv({ HTTPS_PROXY: `127.0.0.1:${tunnel.port}` }, () =>
    checkedProviders("openai", `https://127.0.0.1:${stalledOrigin.port}`, {}, {
      connectTimeoutS: STALL_CONNECT_TIMEOUT_S,
      timeoutS: LONG_TIMEOUT_S,
    }),
  );

  const result = await providers.call(modelCall("openai"));

  assert.deepEqual(
    [result, tunnel.connectTargets],
    [{ failure: "connection", random: FIXED_RANDOM }, [`127.0.0.1:${stalledOrigin.port}`]],
  );
});

test("host in NO_PROXY bypasses HTTPS_PROXY", async (t) => {
  const stalledOrigin = await proxy(t, "silent");
  const tunnel = await proxy(t, "tunnel");
  const providers = builtUnderProxyEnv({ HTTPS_PROXY: tunnel.url, NO_PROXY: "127.0.0.1" }, () =>
    checkedProviders("openai", `https://127.0.0.1:${stalledOrigin.port}`, {}, {
      connectTimeoutS: STALL_CONNECT_TIMEOUT_S,
      timeoutS: LONG_TIMEOUT_S,
    }),
  );

  const result = await providers.call(modelCall("openai"));

  assert.deepEqual(
    [result, tunnel.connections, stalledOrigin.connections],
    [{ failure: "connection", random: FIXED_RANDOM }, 0, 1],
  );
});

type ProxyEnvCase = {
  readonly name: string;
  readonly env: Readonly<Record<string, string>>;
  readonly expect: "proxy" | "direct" | "refused";
};

const PROXY_ENV_CASES = JSON.parse(
  readFileSync(new URL("../../../conformance/proxy/env-cases.json", import.meta.url), "utf8"),
) as readonly ProxyEnvCase[];
const PROXY_TARGET_HOST = "127.0.0.1";
const UNSUPPORTED_PROXY_SCHEME = "HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://";
const ROUTE_BY_CONNECTIONS: ReadonlyMap<string, ProxyEnvCase["expect"]> = new Map([
  ["proxy 1 origin 0", "proxy"],
  ["proxy 0 origin 1", "direct"],
]);

function boundProxyEnv(env: Readonly<Record<string, string>>, proxyPort: number): Record<string, string> {
  return Object.fromEntries(
    Object.entries(env).map(([name, value]) => [
      name,
      value.replaceAll("{proxy}", `${PROXY_TARGET_HOST}:${proxyPort}`).replaceAll("{target}", PROXY_TARGET_HOST),
    ]),
  );
}

function builtOrRefusal(build: () => CheckedRun): CheckedRun | "refused" {
  try {
    return build();
  } catch (thrown) {
    if (thrown instanceof StartError && thrown.message === UNSUPPORTED_PROXY_SCHEME) {
      return "refused";
    }
    throw thrown;
  }
}

async function proxyEnvOutcome(t: TestContext, env: Readonly<Record<string, string>>): Promise<string> {
  const stalledOrigin = await proxy(t, "silent");
  const silent = await proxy(t, "silent");
  const providers = builtOrRefusal(() =>
    builtUnderProxyEnv(boundProxyEnv(env, silent.port), () =>
      checkedProviders("openai", `https://${PROXY_TARGET_HOST}:${stalledOrigin.port}`, {}, {
        connectTimeoutS: STALL_CONNECT_TIMEOUT_S,
        timeoutS: LONG_TIMEOUT_S,
      }),
    ),
  );
  if (providers === "refused") {
    return providers;
  }
  await providers.call(modelCall("openai"));
  await providers.close();
  const connections = `proxy ${silent.connections} origin ${stalledOrigin.connections}`;
  return ROUTE_BY_CONNECTIONS.get(connections) ?? connections;
}

test("proxy env cases match the shared table", async (t) => {
  const outcomes = await Promise.all(
    PROXY_ENV_CASES.map(async ({ name, env }) => [name, await proxyEnvOutcome(t, env)]),
  );

  assert.ok(PROXY_ENV_CASES.length >= 13);
  assert.deepEqual(
    outcomes,
    PROXY_ENV_CASES.map(({ name, expect }) => [name, expect]),
  );
});

test("NO_PROXY CIDR does not match", async (t) => {
  const stalledOrigin = await proxy(t, "silent");
  const silent = await proxy(t, "silent");
  const providers = builtUnderProxyEnv({ HTTPS_PROXY: silent.url, NO_PROXY: "127.0.0.0/8" }, () =>
    checkedProviders("openai", `https://127.0.0.1:${stalledOrigin.port}`, {}, {
      connectTimeoutS: STALL_CONNECT_TIMEOUT_S,
      timeoutS: LONG_TIMEOUT_S,
    }),
  );

  await providers.call(modelCall("openai"));

  assert.deepEqual([silent.connections, stalledOrigin.connections], [1, 0]);
});

test("env proxy never carries cleartext http", async (t) => {
  const silent = await proxy(t, "silent");
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const providers = builtUnderProxyEnv({ HTTP_PROXY: silent.url, http_proxy: silent.url }, () =>
    checkedProviders("openai", server.url),
  );

  const result = await providers.call(modelCall("openai"));

  assert.deepEqual([httpOf(result).status, silent.connections], [200, 0]);
  assert.equal(server.requests[0].headers.authorization, `Bearer ${API_KEY}`);
});

test("close drops pooled sockets", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  const providers = checkedProviders("openai", server.url);
  await providers.call(modelCall("openai"));

  await providers.close();
  await until(() => server.closedConnections === 1);
  const reopened = await providers.call(modelCall("openai"));
  await providers.close();

  assert.deepEqual([httpOf(reopened).status, server.connections], [200, 2]);
});

const IDLE_HINT: Readonly<Record<string, string>> = { "keep-alive": "timeout=2" };
const OUTLIVES_IDLE_HINT_MS = 1_500;
const PAST_IDLE_HINT_MS = 1_300;

test("idle pooled socket expires, active call outlives idle limit", async (t) => {
  const server = await fake(t, {
    replies: [
      { body: "{}", headers: IDLE_HINT },
      { body: "{}", headers: IDLE_HINT, delayMs: OUTLIVES_IDLE_HINT_MS },
      { body: "{}", headers: IDLE_HINT },
    ],
  });
  const providers = checkedProviders("openai", server.url);

  const first = await providers.call(modelCall("openai"));
  const active = await providers.call(modelCall("openai"));
  const connectionsWhileReused = server.connections;
  await sleep(PAST_IDLE_HINT_MS);
  const afterIdle = await providers.call(modelCall("openai"));

  assert.deepEqual([first, active, afterIdle].map((result) => httpOf(result).status), [200, 200, 200]);
  assert.deepEqual([connectionsWhileReused, server.connections], [1, 2]);
});

const SINK_DEFECT = new Error("sink defect");

test("sink failure after the deadline passed is rethrown, not a timeout", async (t) => {
  const server = await fake(t, {
    replies: [{ events: Array<SseFixtureEvent>(PAUSED_STREAM_EVENTS).fill(SSE_CHUNK), eventIntervalMs: 0 }],
  });
  const failingSink: StreamBatchSink = async () => {
    await sleep(STREAM_TIMEOUT_S * 1_000 + 100);
    throw SINK_DEFECT;
  };

  await assert.rejects(
    checkedProviders("openai", server.url).call(streamedCall(), STREAM_TIMEOUT_S, { onStream: failingSink }),
    (error) => error === SINK_DEFECT,
  );
});

test("in-flight cap fifo", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }], delayMs: 100 });
  const providers = checkedProviders("openai", server.url, { maxInFlight: 4 });
  const started: number[] = [];
  const realPost = HttpPool.prototype.post;
  t.mock.method(HttpPool.prototype, "post", function (this: HttpPool, url: URL, request: PostRequest) {
    started.push((JSON.parse(request.body) as { n: number }).n);
    return realPost.call(this, url, request);
  });
  const submitted = Array.from({ length: 20 }, (_, n) => n);

  await Promise.all(submitted.map((n) => providers.call(modelCall("openai", JSON.stringify({ n })))));

  assert.equal(server.maxConcurrency, 4);
  assert.deepEqual(await Promise.all(started), submitted);
});

test("delay slept before slot", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }], delayMs: 200 });
  let firstDone = false;
  const sleptWhileFirstRunning: boolean[] = [];
  const clock = fakeClock(() => sleptWhileFirstRunning.push(!firstDone));
  const providers = checkedProviders("openai", server.url, { maxInFlight: 1, clock });

  const first = providers.call(modelCall("openai")).then((result) => {
    firstDone = true;
    return result;
  });
  const delayed = providers.call(modelCall("openai", '{"messages":[],"model":"m"}', 2_000));
  await Promise.all([first, delayed]);

  assert.deepEqual(clock.sleeps, [2_000]);
  assert.deepEqual(sleptWhileFirstRunning, [true]);
  assert.equal(server.requests.length, 2);
});

const TWO_STEP_SCRIPT: Script = {
  steps: [[{ name: "add", arguments: { a: 1, b: 2 } }], [{ name: "echo", arguments: { text: "hi" } }]],
  final: "done",
  usage: { input_tokens: 7, output_tokens: 3 },
};

function requestAfter(assistantTurns: number): string {
  const messages = [{ role: "user", content: "go" }];
  for (let turn = 0; turn < assistantTurns; turn += 1) {
    messages.push({ role: "assistant", content: "call" }, { role: "user", content: "result" });
  }
  return JSON.stringify({ model: "m", messages });
}

type Step = { readonly tools: readonly [string, unknown][]; readonly text: string | undefined; readonly stop: string };

function openaiStep(body: string): Step {
  const reply = JSON.parse(body) as {
    choices: [
      {
        message: { content: string | null; tool_calls?: { function: { name: string; arguments: string } }[] };
        finish_reason: string;
      },
    ];
    usage: { prompt_tokens: number; completion_tokens: number };
  };
  const [choice] = reply.choices;
  assert.deepEqual([reply.usage.prompt_tokens, reply.usage.completion_tokens], [7, 3]);
  return {
    tools: (choice.message.tool_calls ?? []).map((call) => [call.function.name, JSON.parse(call.function.arguments)]),
    text: choice.message.content ?? undefined,
    stop: choice.finish_reason,
  };
}

function anthropicStep(body: string): Step {
  const reply = JSON.parse(body) as {
    content: ({ type: "text"; text: string } | { type: "tool_use"; name: string; input: unknown })[];
    stop_reason: string;
    usage: { input_tokens: number; output_tokens: number };
  };
  assert.deepEqual(reply.usage, { input_tokens: 7, output_tokens: 3 });
  return {
    tools: reply.content.flatMap((block): [string, unknown][] =>
      block.type === "tool_use" ? [[block.name, block.input]] : [],
    ),
    text: reply.content.find((block) => block.type === "text")?.text,
    stop: reply.stop_reason,
  };
}

const EXPECTED_STEPS: Readonly<Record<M1Provider, readonly Step[]>> = {
  openai: [
    { tools: [["add", { a: 1, b: 2 }]], text: undefined, stop: "tool_calls" },
    { tools: [["echo", { text: "hi" }]], text: undefined, stop: "tool_calls" },
    { tools: [], text: "done", stop: "stop" },
  ],
  anthropic: [
    { tools: [["add", { a: 1, b: 2 }]], text: undefined, stop: "tool_use" },
    { tools: [["echo", { text: "hi" }]], text: undefined, stop: "tool_use" },
    { tools: [], text: "done", stop: "end_turn" },
  ],
};

for (const provider of PROVIDERS) {
  test(`script mode drives a 2-step tool loop (${provider})`, async (t) => {
    const server = await fake(t, { script: TWO_STEP_SCRIPT });
    const providers = checkedProviders(provider, server.url);
    const parse = provider === "openai" ? openaiStep : anthropicStep;

    const steps: Step[] = [];
    for (const turns of [0, 1, 2]) {
      const result = await providers.call(modelCall(provider, requestAfter(turns)));
      steps.push(parse(httpOf(result).body));
    }

    assert.deepEqual(steps, EXPECTED_STEPS[provider]);
  });
}

test("fake provider cli serves a script", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "hawser-agents-fake-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const scriptPath = join(dir, "script.json");
  await writeFile(scriptPath, JSON.stringify(TWO_STEP_SCRIPT));
  const cli = new URL("./fake-provider.ts", import.meta.url).pathname;
  const child = spawn(process.execPath, [cli, "serve", "--port", "0", "--script", scriptPath], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  t.after(() => child.kill());
  const [line] = (await once(child.stdout, "data")) as [Buffer];
  const match = /^listening (\d+)\n$/.exec(line.toString("utf8"));
  assert.ok(match !== null, line.toString("utf8"));

  const providers = checkedProviders("openai", `http://127.0.0.1:${match[1]}`);
  const result = await providers.call(modelCall("openai", requestAfter(2)));

  assert.equal(openaiStep(httpOf(result).body).text, "done");
});
