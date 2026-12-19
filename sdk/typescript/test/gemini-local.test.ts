import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";

import { Agent, type Budgets, type ModelSettings } from "../src/agent.ts";
import { MissingApiKey, StartError } from "../src/errors.ts";
import { Providers, type ProviderConfig } from "../src/providers.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import {
  fake,
  geminiCalls,
  geminiText,
  journal,
  openaiReply,
  recordingClock,
  withoutProviderEnv,
  type ReplyUsage,
} from "./agent-helpers.ts";
import { fixture, governanceFixture, type FakeReply } from "./fake-provider.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";

const RUN_ID = "gemini-local";
const GEMINI_MODEL = "gemini-3.5-flash";
const GEMINI_PATH = `/v1beta/models/${GEMINI_MODEL}:generateContent`;
const GEMINI_KEY_HEADER = "x-goog-api-key";
const KEY_CANARY = "AIza-canary-5e7d21c9";
const LOCAL_MODEL = "local:llama3";
const LOCAL_KEY = "local-key-91c2e0";
const OFF_LOOPBACK_URL = "https://models.example.com/v1";
const LOCAL_WINDOWS: Readonly<Record<string, ModelSettings>> = {
  [LOCAL_MODEL]: { contextWindow: 8_192, maxOutputTokens: 1_024 },
};
const MAX_RETRIES = 3;
const CONTEXT_WINDOW = 20_000;
const MAX_OUTPUT_TOKENS = 1_000;
const TRIM_MARGIN_PCT = 15;
const BYTES_PER_TOKEN = 3;
const TRIM_LIMIT_BYTES = Math.floor(
  (BYTES_PER_TOKEN * (CONTEXT_WINDOW - MAX_OUTPUT_TOKENS) * (100 - TRIM_MARGIN_PCT)) / 100,
);
const TOOL_ROUNDS = 6;
const OVERFILL_PCT = 150;
const SMALL_PAGE_BYTES = 10;
const DEFAULT_USAGE: ReplyUsage = { input: 10, output: 5 };
const UNAVAILABLE: FakeReply = { status: 503, body: "{}" };
const TRIM_WINDOW: ModelSettings = { contextWindow: CONTEXT_WINDOW, maxOutputTokens: MAX_OUTPUT_TOKENS };

type Fetch = { readonly id: string; readonly page: number };

type Usage = ReplyUsage | undefined;

type Dialect = {
  readonly model: string;
  readonly fallback: string;
  readonly text: (text: string, usage: Usage) => FakeReply;
  readonly fetches: (fetches: readonly Fetch[], usage: Usage) => FakeReply;
  readonly rateLimited: FakeReply;
  readonly providers: (baseUrl: string) => Providers;
  readonly windows: Readonly<Record<string, ModelSettings>>;
};

const DIALECTS: Readonly<Record<string, Dialect>> = {
  gemini: {
    model: GEMINI_MODEL,
    fallback: "gemini-4-carbon",
    text: geminiText,
    fetches: (fetches, usage) =>
      geminiCalls(
        fetches.map(({ id, page }) => ({ id, name: "fetch", arguments: { page } })),
        usage,
      ),
    rateLimited: { status: 429, body: governanceFixture("gemini-error-rate-limit.json") },
    providers: (baseUrl) => new Providers({ gemini: { baseUrl, apiKey: KEY_CANARY }, clock: recordingClock() }),
    windows: {},
  },
  local: {
    model: LOCAL_MODEL,
    fallback: "local:qwen3",
    text: (text, usage) => openaiReply({ text, usage }),
    fetches: (fetches, usage) =>
      openaiReply({ calls: fetches.map(({ page }) => ({ name: "fetch", arguments: { page } })), usage }),
    rateLimited: { status: 429, body: fixture("openai-error-rate-limit.json") },
    providers: (baseUrl) => new Providers({ local: { baseUrl }, clock: recordingClock() }),
    windows: { [LOCAL_MODEL]: TRIM_WINDOW, "local:qwen3": TRIM_WINDOW },
  },
};

type Scenario = {
  readonly replies: (dialect: Dialect) => readonly FakeReply[];
  readonly expected: readonly [string, string | undefined];
  readonly budgets?: Budgets;
  readonly trim?: boolean;
};

const ONE_FETCH: readonly Fetch[] = [{ id: "call_1", page: 1 }];
const TWO_FETCHES: readonly Fetch[] = [...ONE_FETCH, { id: "call_2", page: 2 }];

const SCENARIOS: Readonly<Record<string, Scenario>> = {
  two_tool: {
    replies: (d) => [d.fetches(TWO_FETCHES, DEFAULT_USAGE), d.text("Done.", DEFAULT_USAGE)],
    expected: ["completed", "Done."],
  },
  retry_429: { replies: (d) => [d.rateLimited, d.text("Done.", DEFAULT_USAGE)], expected: ["completed", "Done."] },
  fallback: {
    replies: (d) => [...Array<FakeReply>(1 + MAX_RETRIES).fill(UNAVAILABLE), d.text("Done.", DEFAULT_USAGE)],
    expected: ["completed", "Done."],
  },
  exhausted: { replies: () => [UNAVAILABLE], expected: ["suspended", "models_exhausted"] },
  budget_steps: {
    replies: (d) => [d.fetches(ONE_FETCH, DEFAULT_USAGE), d.text("Done.", DEFAULT_USAGE)],
    expected: ["stopped", "budget_steps"],
    budgets: { steps: 1 },
  },
  budget_model_calls: {
    replies: (d) => [UNAVAILABLE, d.text("Done.", DEFAULT_USAGE)],
    expected: ["stopped", "budget_model_calls"],
    budgets: { modelCalls: 1 },
  },
  budget_tokens: {
    replies: (d) => [d.fetches(ONE_FETCH, { input: 25, output: 5 }), d.text("Done.", DEFAULT_USAGE)],
    expected: ["stopped", "budget_tokens"],
    budgets: { tokens: 30 },
  },
  budget_tool_calls: {
    replies: (d) => [d.fetches(TWO_FETCHES, DEFAULT_USAGE), d.text("Done.", DEFAULT_USAGE)],
    expected: ["stopped", "budget_tool_calls"],
    budgets: { toolCallsPerTool: 1 },
  },
  trim: {
    replies: (d) => [
      ...Array.from({ length: TOOL_ROUNDS }, (_, page) => d.fetches([{ id: `call_${page}`, page }], undefined)),
      d.text("Read.", undefined),
    ],
    expected: ["completed", "Read."],
    trim: true,
  },
};

function entriesOfType(entries: readonly Readonly<Record<string, unknown>>[], type: string): Readonly<Record<string, unknown>>[] {
  return entries.filter((entry) => entry.type === type);
}

test("gemini and local pass the providers scenario set", async (t) => {
  for (const [provider, dialect] of Object.entries(DIALECTS)) {
    for (const [name, scenario] of Object.entries(SCENARIOS)) {
      await t.test(`${provider} ${name}`, async (t) => {
        const pageBytes = scenario.trim
          ? Math.floor((TRIM_LIMIT_BYTES * OVERFILL_PCT) / 100 / TOOL_ROUNDS)
          : SMALL_PAGE_BYTES;
        const fetchPage = tool({
          name: "fetch",
          description: "Fetch a page",
          parameters: { type: "object", properties: { page: { type: "integer" } }, required: ["page"] },
          execute: async () => "x".repeat(pageBytes),
        });
        const server = await fake(t, { replies: scenario.replies(dialect) });
        const store = new InMemoryStore();
        const agent = new Agent({
          name: "reader",
          model: dialect.model,
          tools: [fetchPage],
          fallback: [dialect.fallback],
          store,
          providers: dialect.providers(server.url),
          budgets: scenario.budgets,
          models: scenario.trim ? { ...dialect.windows, [dialect.model]: TRIM_WINDOW } : dialect.windows,
          trimMarginPct: TRIM_MARGIN_PCT,
        });

        const result = await agent.run("Read the pages.", { runId: RUN_ID });

        const entries = await journal(store, RUN_ID);
        const detail = result.status === "completed" ? result.output : result.reason;
        assert.deepEqual([result.status, detail], scenario.expected);
        assert.equal(entriesOfType(entries, "history_trimmed").length > 0, scenario.trim === true);
        if (name === "two_tool") {
          assert.equal(entriesOfType(entries, "tool_returned").length, 2);
        }
        if (name === "fallback") {
          assert.equal(entriesOfType(entries, "model_called").at(-1)?.model, dialect.fallback.replace(/^local:/, ""));
        }
      });
    }
  }
});

function localAgent(config: ProviderConfig, store: InMemoryStore): Agent {
  return new Agent({
    name: "assistant",
    model: LOCAL_MODEL,
    store,
    providers: new Providers({ local: config }),
    models: LOCAL_WINDOWS,
  });
}

test("local loopback without key; off-loopback needs key; auth none sends none", async (t) => {
  const server = await fake(t, { replies: [openaiReply({ text: "Hi." })] });
  const configs: readonly ProviderConfig[] = [
    { baseUrl: server.url },
    { baseUrl: server.url, apiKey: LOCAL_KEY, auth: "none" },
  ];

  const results = await Promise.all(configs.map((config) => localAgent(config, new InMemoryStore()).run("Hello?")));

  assert.deepEqual(
    results.map((result) => result.status),
    ["completed", "completed"],
  );
  assert.deepEqual(
    server.requests.map((request) => [request.path, request.headers.authorization]),
    [
      ["/chat/completions", undefined],
      ["/chat/completions", undefined],
    ],
  );
  assert.throws(() => new Providers({ local: { baseUrl: OFF_LOOPBACK_URL } }).check(["local"]), MissingApiKey);
  new Providers({ local: { baseUrl: OFF_LOOPBACK_URL, auth: "none" } }).check(["local"]);
});

test("auth none only for local", () => {
  const config: ProviderConfig = { baseUrl: OFF_LOOPBACK_URL, apiKey: LOCAL_KEY, auth: "none" };
  for (const provider of ["openai", "anthropic", "gemini"] as const) {
    assert.throws(
      () => new Providers({ openai: config, anthropic: config, gemini: config }).check([provider]),
      (error) => error instanceof StartError && error.message.startsWith(`providers.${provider}.auth: `),
    );
  }
});

test("local key sent as bearer", async (t) => {
  const server = await fake(t, { replies: [openaiReply({ text: "Hi." })] });

  await localAgent({ baseUrl: server.url, apiKey: LOCAL_KEY }, new InMemoryStore()).run("Hello?");

  assert.equal(server.requests[0].headers.authorization, `Bearer ${LOCAL_KEY}`);
});

test("local 6 B key is StartError naming providers.local.api_key", async () => {
  const cases: readonly (readonly [ProviderConfig, string])[] = [
    [{ baseUrl: "http://127.0.0.1:9", apiKey: "6bytes" }, "providers.local.api_key: "],
    [{}, "providers.local.base_url: "],
  ];
  for (const [config, source] of cases) {
    const store = new InMemoryStore();

    await assert.rejects(
      localAgent(config, store).run("Hello?", { runId: RUN_ID }),
      (error) => error instanceof StartError && error.message.startsWith(source),
    );

    assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
  }
});

test("gemini key in header never URL", async (t: TestContext) => {
  withoutProviderEnv(t);
  const logs = logCapture(t);
  const { tracer, spans } = spanCapture();
  const server = await fake(t, { replies: [geminiText("Hi.", DEFAULT_USAGE)] });
  const agent = new Agent({
    name: "assistant",
    model: GEMINI_MODEL,
    providers: new Providers({ gemini: { baseUrl: server.url, apiKey: KEY_CANARY } }),
    tracer,
    captureContent: true,
  });

  const result = await agent.run("Hello?", { runId: RUN_ID });

  const [sent] = server.requests;
  assert.deepEqual([result.status, result.output], ["completed", "Hi."]);
  assert.equal(sent.path, GEMINI_PATH);
  assert.deepEqual(
    Object.entries(sent.headers).flatMap(([name, value]) => (String(value).includes(KEY_CANARY) ? [name] : [])),
    [GEMINI_KEY_HEADER],
  );
  assert.equal(sent.headers[GEMINI_KEY_HEADER], KEY_CANARY);
  assert.ok(!spans().some((span) => spanText(span).includes(KEY_CANARY)));
  assert.ok(!JSON.stringify(logs).includes(KEY_CANARY));
});
