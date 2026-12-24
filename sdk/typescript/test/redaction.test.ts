import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { inspect } from "node:util";

import type { Attributes } from "@opentelemetry/api";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";

import { Agent, type AgentOptions } from "../src/agent.ts";
import type { JsonObject } from "../src/core.ts";
import { ApprovalNotPending, RunConflict, StartError } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import type { FakeReply, RecordedRequest } from "./fake-provider.ts";
import {
  fake,
  journal,
  openaiAt,
  openaiReply,
  openaiToolContents,
  recordingClock,
  withoutProviderEnv,
} from "./agent-helpers.ts";
import { postgresStore, sqliteStore, type StoreUnderTest } from "./durable-stores.ts";
import { needsPostgres } from "./pg.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";

const MODEL = "gpt-5.5";
const RESPONSES_MODEL = "gpt-6.2-sol";
const REASONING_CIPHER = "enc-cipher-7f2a";
const ENCRYPTED_VALUE = '"[encrypted]"';
const SECRET_NAME = "canary";
const SECRET = 'cnry"qx7z\\kwvt';
const SECRET_FRAGMENTS = ["cnry", "qx7z", "kwvt"];
const PLACEHOLDER = `[REDACTED:${SECRET_NAME}]`;
const SHORT_SECRET = "7-bytes";
const MARKED_VALUE = "000-12-3456";
const RESUMES = 3;
const SLOW_SIBLING_MS = 30_000;
const ESCAPED_MARKER = "ESCAPED_MARKER";
const LONG_SECRET_BYTES = 1229;
const SECRET_EDGE_CHARS = 64;
const LONG_SECRET_PAYLOAD_BYTES = 1024;
const BYTE_VALUES = 256;
const LONG_SECRET = `eyJhbGciOiJIUzI1NiJ9.${Buffer.from(
  Array.from({ length: LONG_SECRET_PAYLOAD_BYTES }, (_, index) => index % BYTE_VALUES),
).toString("base64url")}`.slice(0, LONG_SECRET_BYTES);
const VALID_ENV_KEY = "sk-env-key-for-resume";
const SECRET_VALUE_RULE = "must be a string of 8 to 8192 bytes";
const BAD_REQUEST = 400;
const SCRIPT_USAGE = { input_tokens: 3, output_tokens: 2 };

type Problem = {
  readonly name: string;
  readonly secrets: Readonly<Record<string, string>>;
  readonly envKey: string | undefined;
  readonly resumed: boolean;
  readonly problem: string;
};

const SESSION_PROBLEMS: readonly Problem[] = [
  {
    name: "user secret on start",
    secrets: { k: SHORT_SECRET },
    envKey: undefined,
    resumed: false,
    problem: `secrets.k: ${SECRET_VALUE_RULE}`,
  },
  {
    name: "env key on start",
    secrets: {},
    envKey: SHORT_SECRET,
    resumed: false,
    problem: `providers.openai.api_key: ${SECRET_VALUE_RULE}`,
  },
  {
    name: "env key on resume",
    secrets: {},
    envKey: SHORT_SECRET,
    resumed: true,
    problem: `providers.openai.api_key: ${SECRET_VALUE_RULE}`,
  },
];

function leaks(text: string): boolean {
  return SECRET_FRAGMENTS.some((fragment) => text.includes(fragment));
}

function ofType(entries: readonly JsonObject[], type: string): JsonObject[] {
  return entries.filter((entry) => entry.type === type);
}

async function thrownBy(call: Promise<unknown>, expected: new (...args: never[]) => Error): Promise<Error> {
  try {
    await call;
  } catch (error) {
    assert.ok(error instanceof expected, `${expected.name} expected, got ${String(error)}`);
    return error;
  }
  assert.fail(`${expected.name} was not thrown`);
}

function errorTexts(error: Error): string[] {
  return [error.message, error.stack ?? "", String(error), inspect(error, { depth: null })];
}

test("session errors name source", async (t) => {
  withoutProviderEnv(t);
  for (const { name, secrets, envKey, resumed, problem } of SESSION_PROBLEMS) {
    const server = await fake(t, { replies: [openaiReply({ text: "Hello." })] });
    const store = new InMemoryStore();
    const providers = envKey === undefined ? openaiAt(server.url) : new Providers({ openai: { baseUrl: server.url } });
    const agent = new Agent({ name: "assistant", model: MODEL, store, providers, secrets });
    const runId = `session-problem-${SESSION_PROBLEMS.findIndex((candidate) => candidate.name === name)}`;
    if (resumed) {
      process.env.OPENAI_API_KEY = VALID_ENV_KEY;
      assert.equal((await agent.run("Hi", { runId })).status, "completed", name);
    }
    if (envKey !== undefined) {
      process.env.OPENAI_API_KEY = envKey;
    }
    const storedBefore = await store.load(DEFAULT_TENANT, runId);

    const error = await thrownBy(resumed ? agent.resume(runId) : agent.run("Hi", { runId }), StartError);

    assert.equal(error.message, problem, name);
    assert.deepEqual(
      errorTexts(error).filter((text) => text.includes(SHORT_SECRET)),
      [],
      name,
    );
    assert.deepEqual(await store.load(DEFAULT_TENANT, runId), storedBefore, name);
    assert.equal(storedBefore !== undefined, resumed, name);
    delete process.env.OPENAI_API_KEY;
  }
});

test("marked fields redacted", async (t) => {
  const lookupCustomer = tool({
    name: "lookup_customer",
    description: "Look up a customer",
    redact: ["/ssn", "/cards/*/number"],
    execute: async () => ({ ssn: MARKED_VALUE, cards: [{ number: MARKED_VALUE, brand: "visa" }] }),
  });
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "lookup_customer", arguments: { customer: "c-1" } }] }),
      openaiReply({ text: "Found." }),
    ],
  });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    tools: [lookupCustomer],
    store,
    providers: openaiAt(server.url),
  });

  const result = await agent.run("Look up c-1");

  const redacted = { ssn: "[REDACTED:/ssn]", cards: [{ number: "[REDACTED:/cards/*/number]", brand: "visa" }] };
  const [returned] = ofType(await journal(store, result.runId), "tool_returned");
  assert.equal(result.status, "completed");
  assert.deepEqual(returned.output, redacted);
  assert.deepEqual(openaiToolContents(server.requests[1]).map((content) => JSON.parse(content) as unknown), [redacted]);
  assert.equal(server.requests[1].body.includes(MARKED_VALUE), false);
});

test("mark failure stops run", async (t) => {
  const dispatched: string[] = [];
  const lookupCustomer = tool({
    name: "lookup_customer",
    description: "Look up a customer",
    redact: ["/ssn"],
    execute: async (args) => {
      dispatched.push(String(args.customer));
      return `ssn ${MARKED_VALUE}`;
    },
  });
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "lookup_customer", arguments: { customer: "c-1" } }] }),
      openaiReply({ text: "Next run done." }),
    ],
  });
  const store = new InMemoryStore({ tenantRunCap: 1 });
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    tools: [lookupCustomer],
    store,
    providers: openaiAt(server.url),
  });
  const messages = logCapture(t);

  const first = await agent.run("Look up c-1");
  const stopped = [first];
  for (let resume = 0; resume < RESUMES; resume += 1) {
    stopped.push(await agent.resume(first.runId));
  }
  const nextRun = await agent.run("Next");

  const entries = await journal(store, first.runId);
  const [runStopped] = ofType(entries, "run_stopped");
  assert.deepEqual(
    stopped.map((result) => [result.status, result.reason]),
    Array.from({ length: RESUMES + 1 }, () => ["stopped", "redaction_failed"]),
  );
  assert.deepEqual(
    entries.slice(-2).map((entry) => [entry.type, "output" in entry]),
    [
      ["redaction_failed", false],
      ["run_stopped", false],
    ],
  );
  assert.equal(entries.at(-2)?.pointer, "/ssn");
  assert.equal(JSON.stringify(entries).includes(MARKED_VALUE), false);
  assert.deepEqual(dispatched, ["c-1"]);
  assert.equal(nextRun.status, "completed");
  assert.deepEqual(
    messages.filter((message) => message.event === "redaction_failed"),
    [
      {
        event: "redaction_failed",
        level: "warn",
        run_id: first.runId,
        seq: runStopped.seq,
        tool: "lookup_customer",
        pointer: "/ssn",
        tenant: DEFAULT_TENANT,
      },
    ],
  );
  assert.equal(JSON.stringify(messages).includes(MARKED_VALUE), false);
});

function activeTimers(): number {
  return process.getActiveResourcesInfo().filter((resource) => resource === "Timeout").length;
}

test("mark failure with parallel sibling", async (t) => {
  const started: string[] = [];
  const aborted: string[] = [];
  const lookupCustomer = tool({
    name: "lookup_customer",
    description: "Look up a customer",
    redact: ["/ssn"],
    execute: async () => `ssn ${MARKED_VALUE}`,
  });
  const lookupOrders = tool({
    name: "lookup_orders",
    description: "Look up orders, ignoring cancellation",
    execute: (args, ctx) => {
      started.push(String(args.customer));
      ctx.signal.addEventListener("abort", () => aborted.push(String(args.customer)), { once: true });
      return new Promise<never>(() => undefined);
    },
  });
  const server = await fake(t, {
    replies: [
      openaiReply({
        calls: [
          { name: "lookup_customer", arguments: { customer: "c-1" } },
          { name: "lookup_orders", arguments: { customer: "c-1" } },
        ],
      }),
    ],
  });
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    tools: [lookupCustomer, lookupOrders],
    providers: openaiAt(server.url),
    toolTimeoutS: SLOW_SIBLING_MS / 1000,
  });
  const timersBefore = activeTimers();

  const stopped = await agent.run("Look up c-1");
  const resumed = await agent.resume(stopped.runId);
  await sleep(0);

  assert.deepEqual(
    [stopped, resumed].map((result) => [result.status, result.reason]),
    [
      ["stopped", "redaction_failed"],
      ["stopped", "redaction_failed"],
    ],
  );
  assert.deepEqual(started, ["c-1"]);
  assert.deepEqual(aborted, ["c-1"]);
  assert.equal(activeTimers(), timersBefore);
});

test("capture content redacted", async (t) => {
  const capture = spanCapture();
  const lookupOrders = tool({
    name: "lookup_orders",
    description: `Orders ${SECRET}`,
    execute: async () => `orders of ${SECRET}`,
  });
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "lookup_orders", arguments: { customer: SECRET } }] }),
      openaiReply({ text: `Done ${SECRET}` }),
    ],
  });
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    instructions: `Be brief ${SECRET}`,
    tools: [lookupOrders],
    providers: openaiAt(server.url),
    tracer: capture.tracer,
    captureContent: true,
    secrets: { [SECRET_NAME]: SECRET },
  });

  const result = await agent.run(`Orders? ${SECRET}`);

  const spans = capture.spans();
  const [invoke] = spans.filter((span) => span.name.startsWith("invoke_agent"));
  const chats = spans.filter((span) => span.name.startsWith("chat"));
  const [execution] = spans.filter((span) => span.name.startsWith("execute_tool"));
  const carriers = [
    ["gen_ai.system_instructions", invoke],
    ["gen_ai.tool.definitions", invoke],
    ["gen_ai.input.messages", chats[0]],
    ["gen_ai.output.messages", chats.at(-1)],
    ["gen_ai.tool.call.arguments", execution],
    ["gen_ai.tool.call.result", execution],
  ] as const;
  assert.equal(result.status, "completed");
  assert.deepEqual(
    carriers.map(([attribute, span]) => [attribute, String(span?.attributes[attribute]).includes(PLACEHOLDER)]),
    carriers.map(([attribute]) => [attribute, true]),
  );
  assert.deepEqual(
    spans.filter((span) => leaks(spanText(span))).map((span) => span.name),
    [],
  );
});

function responsesReply(...output: readonly JsonObject[]): FakeReply {
  return {
    body: JSON.stringify({
      id: "resp_capture",
      object: "response",
      status: "completed",
      model: RESPONSES_MODEL,
      output,
      usage: { input_tokens: 10, output_tokens: 5 },
    }),
  };
}

const REASONING_TOOL_TASK: readonly FakeReply[] = [
  responsesReply(
    { id: "rs_capture", type: "reasoning", summary: [], encrypted_content: REASONING_CIPHER },
    {
      id: "fc_capture",
      type: "function_call",
      status: "completed",
      arguments: JSON.stringify({ customer: "c-1" }),
      call_id: "call_orders",
      name: "lookup_orders",
    },
  ),
  responsesReply({
    id: "msg_capture",
    type: "message",
    status: "completed",
    role: "assistant",
    content: [{ type: "output_text", text: "Two.", annotations: [] }],
  }),
];

type TracedRun = {
  readonly spans: readonly ReadableSpan[];
  readonly requestBodies: readonly string[];
  readonly entries: readonly JsonObject[];
};

async function tracedRun(
  t: TestContext,
  model: string,
  replies: readonly FakeReply[],
  captureContent: boolean,
): Promise<TracedRun> {
  const capture = spanCapture();
  const lookupOrders = tool({
    name: "lookup_orders",
    description: "Look up orders",
    execute: async () => "two orders",
  });
  const server = await fake(t, { replies });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model,
    tools: [lookupOrders],
    store,
    providers: openaiAt(server.url),
    tracer: capture.tracer,
    captureContent,
  });

  const result = await agent.run("Orders?");

  assert.equal(result.status, "completed");
  return {
    spans: capture.spans(),
    requestBodies: server.requests.map((request) => request.body),
    entries: await journal(store, result.runId),
  };
}

function chatAttributes(run: TracedRun): Attributes[] {
  return run.spans.filter((span) => span.name.startsWith("chat")).map((span) => span.attributes);
}

test("capture masks reasoning ciphertext", async (t) => {
  const run = await tracedRun(t, RESPONSES_MODEL, REASONING_TOOL_TASK, true);

  const [firstChat, secondChat] = chatAttributes(run);
  assert.deepEqual(
    run.spans.filter((span) => spanText(span).includes(REASONING_CIPHER)).map((span) => span.name),
    [],
  );
  assert.deepEqual(
    [firstChat["gen_ai.output.messages"], secondChat["gen_ai.input.messages"]].map((text) =>
      String(text).includes(ENCRYPTED_VALUE),
    ),
    [true, true],
  );
  assert.ok(run.requestBodies[1].includes(REASONING_CIPHER));
});

test("capture without reasoning unchanged", async (t) => {
  const run = await tracedRun(
    t,
    MODEL,
    [
      openaiReply({ calls: [{ name: "lookup_orders", arguments: { customer: "c-1" } }] }),
      openaiReply({ text: "Two." }),
    ],
    true,
  );

  const replies = ofType(run.entries, "model_responded");
  assert.deepEqual(
    chatAttributes(run).map((chat) => [chat["gen_ai.input.messages"], chat["gen_ai.output.messages"]]),
    run.requestBodies.map((body, index) => [
      body,
      JSON.stringify((replies[index].response as JsonObject).content),
    ]),
  );
});

test("capture off records no reasoning", async (t) => {
  const run = await tracedRun(t, RESPONSES_MODEL, REASONING_TOOL_TASK, false);

  assert.deepEqual(
    chatAttributes(run).map((chat) =>
      ["gen_ai.input.messages", "gen_ai.output.messages"].filter((attribute) => attribute in chat),
    ),
    [[], []],
  );
});

test("long secret redacted", async (t) => {
  const capture = spanCapture();
  const server = await fake(t, { replies: [openaiReply({ text: `Echo ${LONG_SECRET}` })] });
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: MODEL,
    store,
    providers: openaiAt(server.url),
    tracer: capture.tracer,
    captureContent: true,
    secrets: { token: LONG_SECRET },
  });

  const result = await agent.run(`Token ${LONG_SECRET}`);

  const texts = [
    JSON.stringify(await journal(store, result.runId)),
    server.requests[0].body,
    inspect(result),
    ...capture.spans().map(spanText),
  ];
  const fragments = [LONG_SECRET.slice(0, SECRET_EDGE_CHARS), LONG_SECRET.slice(-SECRET_EDGE_CHARS)];
  assert.equal(Buffer.byteLength(LONG_SECRET), LONG_SECRET_BYTES);
  assert.equal(result.output, "Echo [REDACTED:token]");
  assert.deepEqual(
    texts.filter((text) => fragments.some((fragment) => text.includes(fragment))),
    [],
  );
});

test("secrets must be a plain object", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "hawser-agents-secrets-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const agentFile = join(dir, "agent.json");
  writeFileSync(agentFile, JSON.stringify({ schema_version: 1, name: "assistant", model: MODEL }));
  const notPlain: readonly (readonly [string, unknown])[] = [
    ["null", null],
    ["map", new Map([[SECRET_NAME, SECRET]])],
    ["array", [SECRET]],
  ];
  for (const [name, secrets] of notPlain) {
    const unchecked = { secrets } as unknown as Pick<AgentOptions, "secrets">;
    for (const construct of [
      () => new Agent({ name: "assistant", model: MODEL, ...unchecked }),
      () => Agent.fromFile(agentFile, unchecked),
    ]) {
      assert.throws(construct, new TypeError("secrets must be a plain object of name to value"), name);
    }
  }
  const nullPrototype: Record<string, string> = Object.assign(Object.create(null) as Record<string, string>, {
    [SECRET_NAME]: SECRET,
  });
  const server = await fake(t, { replies: [openaiReply({ text: `Echo ${SECRET}` })] });
  const store = new InMemoryStore();
  const agent = new Agent({ name: "assistant", model: MODEL, store, providers: openaiAt(server.url), secrets: nullPrototype });

  const result = await agent.run("Echo");

  assert.equal(result.output, `Echo ${PLACEHOLDER}`);
  assert.equal(leaks(JSON.stringify(await journal(store, result.runId))), false);
});

class ProcessKilled extends Error {}

class KilledAtToolResultStore implements Store {
  readonly #store: Store;

  constructor(store: Store) {
    this.#store = store;
  }

  create(...args: Parameters<Store["create"]>): Promise<number> {
    return this.#store.create(...args);
  }

  load(tenant: string, runId: string): Promise<Journal | undefined> {
    return this.#store.load(tenant, runId);
  }

  claim(tenant: string, runId: string, epoch: number, length: number): Promise<number> {
    return this.#store.claim(tenant, runId, epoch, length);
  }

  async append(
    tenant: string,
    runId: string,
    epoch: number,
    seq: number,
    entries: readonly string[],
    closes: boolean,
  ): Promise<void> {
    if (entries.some((entry) => (JSON.parse(entry) as JsonObject).type === "tool_returned")) {
      throw new ProcessKilled();
    }
    await this.#store.append(tenant, runId, epoch, seq, entries, closes);
  }
}

test("live journal equals resumed", async (t) => {
  const lookupOrders = tool({
    name: "lookup_orders",
    description: "Look up orders",
    execute: async () => `orders of ${SECRET}`,
  });
  const server = await fake(t, {
    script: {
      steps: [[{ name: "lookup_orders", arguments: { customer: "c-1" } }]],
      final: "Two orders.",
      usage: SCRIPT_USAGE,
    },
  });
  const liveStore = new InMemoryStore();
  const killedStore = new InMemoryStore();
  const agent = (store: Store): Agent =>
    new Agent({
      name: "assistant",
      model: MODEL,
      tools: [lookupOrders],
      store,
      providers: openaiAt(server.url, recordingClock()),
      secrets: { [SECRET_NAME]: SECRET },
    });
  const runId = "live-equals-resumed";

  const live = await agent(liveStore).run(`Orders? ${SECRET}`, { runId });
  await thrownBy(agent(new KilledAtToolResultStore(killedStore)).run(`Orders? ${SECRET}`, { runId }), ProcessKilled);
  const resumed = await agent(killedStore).resume(runId);

  const resumedJournal = await journal(killedStore, runId);
  assert.deepEqual([live.status, resumed.status], ["completed", "completed"]);
  assert.deepEqual(resumedJournal, await journal(liveStore, runId));
  assert.equal(ofType(resumedJournal, "tool_returned")[0].output, `orders of ${PLACEHOLDER}`);
});

function unicodeEscaped(text: string): string {
  return [...text].map((char) => `\\u${char.charCodeAt(0).toString(16).padStart(4, "0")}`).join("");
}

function escapedSecretReply(): FakeReply {
  const body = openaiReply({ text: `Done ${ESCAPED_MARKER}` }).body ?? "";
  return { body: body.replace(ESCAPED_MARKER, unicodeEscaped(SECRET)) };
}

const PROVIDER_ERROR_REPLY: FakeReply = {
  status: BAD_REQUEST,
  body: JSON.stringify({ error: { message: `rejected ${SECRET}`, type: "invalid_request_error", code: SECRET } }),
};

type CanaryRun = { readonly results: RunResult[]; readonly errors: Error[]; readonly bodies: string[] };

async function canaryRun(t: TestContext, store: Store, traced: Partial<AgentOptions>): Promise<CanaryRun> {
  const lookupOrders = tool({
    name: "lookup_orders",
    description: "Look up orders",
    execute: async () => `orders of ${SECRET}`,
  });
  const sendReport = tool({
    name: "send_report",
    description: "Send a report",
    requiresApproval: true,
    execute: async () => "sent",
  });
  const working = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "lookup_orders", arguments: { customer: SECRET } }] }),
      openaiReply({ calls: [{ name: "send_report", arguments: { summary: SECRET } }] }),
      escapedSecretReply(),
    ],
  });
  const failing = await fake(t, { replies: [PROVIDER_ERROR_REPLY] });
  const agent = (server: { readonly url: string }): Agent =>
    new Agent({
      name: "assistant",
      model: MODEL,
      instructions: `Be brief ${SECRET}`,
      tools: [lookupOrders, sendReport],
      store,
      providers: openaiAt(server.url, recordingClock()),
      secrets: { [SECRET_NAME]: SECRET },
      ...traced,
    });
  const workingAgent = agent(working);
  const runId = crypto.randomUUID();

  const suspended = await workingAgent.run(`Orders? ${SECRET}`, { runId });
  const [approval] = suspended.pendingApprovals;
  const results = [
    suspended,
    await workingAgent.deny(runId, approval.callId, { reason: `no ${SECRET}` }),
    await agent(failing).run(`Hi ${SECRET}`),
  ];
  const errors = [
    await thrownBy(workingAgent.run(`Again ${SECRET}`, { runId }), RunConflict),
    await thrownBy(workingAgent.deny(runId, approval.callId, { reason: `again ${SECRET}` }), ApprovalNotPending),
  ];
  const requests: RecordedRequest[] = [...working.requests, ...failing.requests];
  return { results, errors, bodies: requests.map((request) => request.body) };
}

test("canary scan zero hits", needsPostgres, async (t) => {
  const backends: StoreUnderTest[] = [sqliteStore(t), await postgresStore(t)];
  for (const backend of backends) {
    const capture = spanCapture();
    const messages = logCapture(t);

    const { results, errors, bodies } = await canaryRun(t, backend.store, {
      tracer: capture.tracer,
      captureContent: true,
    });

    const stored = await backend.storedTexts();
    const sinks: Readonly<Record<string, readonly string[]>> = {
      store: stored,
      spans: capture.spans().map(spanText),
      logs: messages.map((message) => JSON.stringify(message)),
      errors: errors.flatMap(errorTexts),
      results: results.map((result) => inspect(result)),
      providerBodies: bodies,
    };
    assert.deepEqual(
      results.map((result) => [result.status, result.reason]),
      [
        ["suspended", undefined],
        ["completed", undefined],
        ["suspended", "provider_rejected"],
      ],
      backend.kind,
    );
    assert.equal(results[1].output, `Done ${PLACEHOLDER}`, backend.kind);
    assert.ok(
      Object.values(sinks).every((texts) => texts.length > 0),
      backend.kind,
    );
    assert.ok(
      bodies.every((body) => body.includes(PLACEHOLDER)),
      backend.kind,
    );
    assert.ok(
      stored.some((text) => text.includes(PLACEHOLDER) && text.includes("model_failed")),
      backend.kind,
    );
    assert.deepEqual(
      Object.fromEntries(Object.entries(sinks).map(([sink, texts]) => [sink, texts.filter(leaks).length])),
      Object.fromEntries(Object.keys(sinks).map((sink) => [sink, 0])),
      backend.kind,
    );
  }
});
