import { test } from "node:test";
import assert from "node:assert/strict";
import { inspect } from "node:util";

import pg from "pg";

import { Agent, type AgentOptions } from "../src/agent.ts";
import { MissingApiKey, RunConflict, StartError, StoreUnavailable } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { tool } from "../src/tool.ts";
import { fake, journal, openaiReply, recordingClock, withoutProviderEnv } from "./agent-helpers.ts";
import { postgresStore, sqliteStore } from "./durable-stores.ts";
import { needsPostgres } from "./pg.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";

const KEY_CANARY = "sk-key-canary-9b2c";
const ENV_KEY_CANARY = "sk-env-canary-3d9c71";
const RUN_A_KEY = "sk-run-a-canary-4e1d";
const RUN_B_KEY = "sk-run-b-canary-8c2f";
const CLOSED_PORT_DSN = "postgresql://postgres@127.0.0.1:1/postgres";

const KEY_ECHOED: string = JSON.stringify({
  error: {
    message: `Incorrect API key provided: ${KEY_CANARY}`,
    type: "invalid_request_error",
    param: null,
    code: "invalid_api_key",
  },
});

const lookup = tool({ name: "lookup", description: "Look up a city", execute: async () => ({ temperature: 21 }) });

function keyedProviders(baseUrl: string): Providers {
  return new Providers({ openai: { baseUrl, apiKey: KEY_CANARY }, clock: recordingClock() });
}

function errorTexts(error: unknown): string[] {
  assert.ok(error instanceof Error);
  return [error.message, error.stack ?? "", String(error), inspect(error, { depth: null })];
}

async function thrownBy(call: Promise<unknown>, expected: new (...args: never[]) => Error): Promise<unknown> {
  try {
    await call;
  } catch (error) {
    assert.ok(error instanceof expected, `${expected.name} expected, got ${String(error)}`);
    return error;
  }
  assert.fail(`${expected.name} was not thrown`);
}

test("api key canary absent everywhere", needsPostgres, async (t) => {
  withoutProviderEnv(t);
  const capture = spanCapture();
  const messages = logCapture(t);
  const traced: Partial<AgentOptions> = { tracer: capture.tracer, captureContent: true };
  const sinks: string[] = [];

  for (const { store, rows } of [sqliteStore(t), await postgresStore(t)]) {
    const server = await fake(t, {
      replies: [
        openaiReply({ calls: [{ name: "lookup", arguments: { city: "Prague" } }] }),
        { status: 401, body: KEY_ECHOED },
      ],
    });
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      tools: [lookup],
      store,
      providers: keyedProviders(server.url),
      ...traced,
    });

    const result = await agent.run("weather in Prague");

    assert.deepEqual([result.status, result.reason], ["suspended", "provider_rejected"]);
    assert.equal(server.requests[0].headers.authorization, `Bearer ${KEY_CANARY}`);
    const stored = await rows();
    assert.ok(stored.length > 0);
    sinks.push(JSON.stringify(stored));
  }

  const server = await fake(t, { replies: [openaiReply({ text: "done" })] });
  const closedPool = new pg.Pool({ connectionString: CLOSED_PORT_DSN, connectionTimeoutMillis: 100 });
  t.after(() => closedPool.end());
  const failing: readonly (readonly [Partial<AgentOptions>, new (...args: never[]) => Error])[] = [
    [{ model: "claude-opus-5" }, MissingApiKey],
    [{ providers: keyedProviders("http://10.0.0.1") }, StartError],
    [{ providers: new Providers({ openai: { baseUrl: server.url, apiKey: `${KEY_CANARY}\nx` } }) }, StartError],
    [{ store: new PostgresStore(closedPool) }, StoreUnavailable],
  ];
  for (const [options, expected] of failing) {
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      providers: keyedProviders(server.url),
      ...traced,
      ...options,
    });
    sinks.push(...errorTexts(await thrownBy(agent.run("hi"), expected)));
  }
  const repeated = new Agent({ name: "assistant", model: "gpt-5.5", providers: keyedProviders(server.url), ...traced });
  await repeated.run("hi", { runId: "repeated-run" });
  sinks.push(...errorTexts(await thrownBy(repeated.run("hi", { runId: "repeated-run" }), RunConflict)));

  const spans = capture.spans();
  assert.ok(spans.some((span) => span.attributes["gen_ai.output.messages"] !== undefined));
  assert.deepEqual(
    messages.filter((message) => message.event === "sdk_error").map((message) => message.class),
    ["MissingApiKey", "StartError", "StartError", "StoreUnavailable", "RunConflict"],
  );
  sinks.push(...spans.map(spanText), JSON.stringify(messages));
  assert.deepEqual(
    sinks.filter((sink) => sink.includes(KEY_CANARY)),
    [],
  );
});

test("run keeps the key it started with", async (t) => {
  withoutProviderEnv(t);
  process.env.OPENAI_API_KEY = RUN_A_KEY;
  const holding = Promise.withResolvers<void>();
  const released = Promise.withResolvers<string>();
  const hold = tool({
    name: "hold",
    description: "Wait for release",
    execute: () => {
      holding.resolve();
      return released.promise;
    },
  });
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "hold", arguments: {} }] }),
      openaiReply({ text: "B done." }),
      openaiReply({ text: "A done." }),
    ],
  });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [hold],
    store,
    providers: new Providers({ openai: { baseUrl: server.url }, clock: recordingClock() }),
  });

  const runA = agent.run("A");
  await holding.promise;
  process.env.OPENAI_API_KEY = RUN_B_KEY;
  const runB = await agent.run("B");
  released.resolve("released");
  const { runId, status } = await runA;

  assert.deepEqual([status, runB.status], ["completed", "completed"]);
  assert.deepEqual(
    server.requests.map((request) => request.headers.authorization),
    [`Bearer ${RUN_A_KEY}`, `Bearer ${RUN_B_KEY}`, `Bearer ${RUN_A_KEY}`],
  );
  const stored = JSON.stringify(await journal(store, runId));
  assert.deepEqual(
    [RUN_A_KEY, RUN_B_KEY].filter((key) => stored.includes(key)),
    [],
  );
});

test("every resolved provider key redacted", async (t) => {
  withoutProviderEnv(t);
  process.env.ANTHROPIC_API_KEY = ENV_KEY_CANARY;
  const readConfig = tool({
    name: "read_config",
    description: "Read the config",
    execute: async () => `${KEY_CANARY} ${ENV_KEY_CANARY}`,
  });
  const server = await fake(t, {
    replies: [openaiReply({ calls: [{ name: "read_config", arguments: {} }] }), openaiReply({ text: "Done." })],
  });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [readConfig],
    store,
    providers: keyedProviders(server.url),
  });

  const { runId } = await agent.run("Read the config");

  const [returned] = (await journal(store, runId)).filter((entry) => entry.type === "tool_returned");
  assert.equal(returned.output, "[REDACTED:providers.openai.api_key] [REDACTED:providers.anthropic.api_key]");
});
