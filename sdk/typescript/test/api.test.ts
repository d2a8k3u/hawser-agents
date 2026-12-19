import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";

import {
  Agent,
  InMemoryStore,
  MissingApiKey,
  Providers,
  RunNotFound,
  StartError,
  tool,
  type HawserAgentsError,
} from "../src/index.ts";
import type { AgentOptions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { API_KEY, fake, openaiAt } from "./agent-helpers.ts";
import { logCapture } from "./telemetry.ts";

const PROVIDER_ENV_VARS = ["OPENAI_BASE_URL", "OPENAI_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"];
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

test("quickstart example runs", async (t) => {
  const server = await fake(t, {
    script: {
      steps: [[{ name: "search_database", arguments: { query: "customers" } }]],
      final: "Found 2 customers.",
      usage: { input_tokens: 7, output_tokens: 3 },
    },
  });
  process.env.OPENAI_BASE_URL = server.url;
  process.env.OPENAI_API_KEY = API_KEY;
  const searched: string[] = [];
  const db = {
    search: async (query: unknown) => {
      searched.push(String(query));
      return [{ id: 1 }, { id: 2 }];
    },
  };

  const searchDatabase = tool({
    name: "search_database",
    description: "Search internal database",
    execute: async ({ query }) => db.search(query),
  });

  const agent = new Agent({
    name: "Research Agent",
    model: "gpt-5.5",
    instructions: "Research the requested topic.",
    tools: [searchDatabase],
  });

  const result = await agent.run("Find information about our customers");

  assert.equal(result.status, "completed");
  assert.equal(result.output, "Found 2 customers.");
  assert.equal(result.reason, undefined);
  assert.deepEqual(result.usage, { inputTokens: 14, outputTokens: 6 });
  assert.deepEqual(result.pendingApprovals, []);
  assert.match(result.runId, /^[0-9a-f]{32}$/);
  assert.deepEqual(searched, ["customers"]);
});

const SEARCH = tool({ name: "search", description: "Search", execute: async () => [] });
const UNREACHABLE_PRIVATE_URL = "http://10.0.0.1";

type Rejection = {
  readonly name: string;
  readonly options: Partial<AgentOptions>;
  readonly input?: string;
  readonly error: new (...args: never[]) => HawserAgentsError;
};

const REJECTIONS: readonly Rejection[] = [
  { name: "blank input", options: {}, input: "  \n", error: StartError },
  { name: "unresolvable model", options: { model: "llama-3" }, error: StartError },
  { name: "duplicate tool name", options: { tools: [SEARCH, SEARCH] }, error: StartError },
  { name: "invalid tool name", options: { tools: [tool({ ...SEARCH, name: "bad.name" })] }, error: StartError },
  { name: "model without window", options: { model: "gpt-6" }, error: StartError },
  { name: "responses-only model with tools", options: { model: "gpt-6-astra", tools: [SEARCH] }, error: StartError },
  { name: "missing key", options: { providers: new Providers({ openai: { baseUrl: "http://127.0.0.1:9" } }) }, error: MissingApiKey },
  {
    name: "cleartext base url off loopback",
    options: { providers: new Providers({ openai: { baseUrl: UNREACHABLE_PRIVATE_URL, apiKey: API_KEY } }) },
    error: StartError,
  },
];

const GUARDED = tool({ name: "guarded", description: "Guarded", requiresApproval: true, execute: async () => "ok" });
const TWO_GUARDED_CALLS = {
  steps: [
    [
      { name: "guarded", arguments: { id: 1 } },
      { name: "guarded", arguments: { id: 2 } },
    ],
  ],
  final: "done",
  usage: { input_tokens: 5, output_tokens: 2 },
};
const ACTOR = "ops-reviewer-7";
const INVALID_ACTORS = ["a".repeat(257), "line\nbreak"];

function entriesOfType(entries: readonly string[], type: string): JsonObject[] {
  return entries.map((entry) => JSON.parse(entry) as JsonObject).filter((entry) => entry.type === type);
}

test("actor journaled never logged", async (t) => {
  const server = await fake(t, { script: TWO_GUARDED_CALLS });
  const store = new InMemoryStore();
  const logs = logCapture(t);
  const providers = openaiAt(server.url);
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", tools: [GUARDED], store, providers });
  const suspended = await agent.run("clean up", { tenant: "acme" });
  const before = await store.load("acme", suspended.runId);
  const requests = server.requests.length;

  for (const actor of INVALID_ACTORS) {
    await assert.rejects(agent.approve(suspended.runId, "call_0_0", { tenant: "acme", actor }), RangeError);
    await assert.rejects(agent.deny(suspended.runId, "call_0_0", { tenant: "acme", actor }), RangeError);
    await assert.rejects(agent.closeRun(suspended.runId, { tenant: "acme", actor }), RangeError);
  }
  await assert.rejects(agent.approve(suspended.runId, "call_0_0", { actor: ACTOR }), RunNotFound);
  assert.deepEqual(await store.load("acme", suspended.runId), before);
  assert.equal(server.requests.length, requests);

  await agent.approve(suspended.runId, "call_0_0", { tenant: "acme", actor: ACTOR });
  const closed = await agent.closeRun(suspended.runId, { tenant: "acme", actor: ACTOR });

  assert.deepEqual([closed.status, closed.reason], ["stopped", "closed"]);
  const entries = (await store.load("acme", suspended.runId))?.entries ?? [];
  assert.deepEqual(
    entriesOfType(entries, "approval_decided").map((entry) => entry.actor),
    [ACTOR],
  );
  assert.deepEqual(
    entriesOfType(entries, "close_requested").map((entry) => entry.actor),
    [ACTOR],
  );
  assert.ok(logs.length > 0, "no log records captured");
  assert.ok(!JSON.stringify(logs).includes(ACTOR), "actor reached a log record");
});

test("start rejections write no rows", async (t) => {
  const server = await fake(t, { replies: [{ body: "{}" }] });
  for (const rejection of REJECTIONS) {
    const store = new InMemoryStore();
    const agent = new Agent({
      name: "assistant",
      model: "gpt-5.5",
      store,
      providers: openaiAt(server.url),
      ...rejection.options,
    });

    await assert.rejects(agent.run(rejection.input ?? "hello", { runId: "rejected" }), rejection.error, rejection.name);

    assert.equal(await store.load(DEFAULT_TENANT, "rejected"), undefined, rejection.name);
  }
  assert.equal(server.requests.length, 0);
});
