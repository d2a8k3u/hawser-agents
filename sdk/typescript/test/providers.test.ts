import { afterEach, beforeEach, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { inspect } from "node:util";
import { gzipSync } from "node:zlib";

import { setTimeout as sleep } from "node:timers/promises";

import type { ModelCall, ProviderName } from "../src/core.ts";
import { CoreDefect, MissingApiKey, StartError } from "../src/errors.ts";
import {
  Providers,
  type CallOptions,
  type Clock,
  type HttpReply,
  type ModelResult,
  type StreamBatchSink,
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

type CheckedRun = {
  call(effect: ModelCall, timeoutS?: number, options?: CallOptions): Promise<ModelResult>;
};

function checkedProviders(
  provider: ProviderName,
  baseUrl: string,
  options: { maxInFlight?: number; clock?: Clock } = {},
): CheckedRun {
  const providers = new Providers({ [provider]: { baseUrl, apiKey: API_KEY }, clock: fakeClock(), ...options });
  const endpoints = providers.check([provider]);
  return { call: (effect, timeoutS, callOptions) => providers.call(endpoints, effect, timeoutS, callOptions) };
}

function httpOf(result: ModelResult): HttpReply {
  assert.ok("http" in result, `expected an http result, got ${JSON.stringify(result)}`);
  return result.http;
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
    ["timeoutS over timer range", () => new Providers({ openai: { timeoutS: 5_000_000 } })],
  ];
  for (const [name, construct] of cases) {
    assert.throws(construct, RangeError, name);
  }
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
      "500",
      modelCall("openai"),
      { status: 500, headers: STACKED_GZIP, bodyBytes: STACKED_GZIP_OVER_CAP },
      { failure: "too_large", random: FIXED_RANDOM },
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

test("in-flight cap fifo", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }], delayMs: 100 });
  const providers = checkedProviders("openai", server.url, { maxInFlight: 4 });
  const started: Promise<number>[] = [];
  const realFetch = globalThis.fetch;
  t.mock.method(globalThis, "fetch", (input: Request) => {
    started.push(input.clone().json().then((body: { n: number }) => body.n));
    return realFetch(input);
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
