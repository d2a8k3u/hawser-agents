import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import { Agent } from "../src/agent.ts";
import { RunCancelled } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool, type ToolContext } from "../src/tool.ts";
import { collect, fake, journal, openaiReply } from "./agent-helpers.ts";
import type { FakeProvider, FakeReply, SseFixtureEvent } from "./fake-provider.ts";
import { logCapture } from "./telemetry.ts";

const RUN_ID = "cancel";
const KEY = "sk-cancel-test-key";
const CLOSE_BOUND_MS = 1_000;
const CLOSE_WAIT_MS = 3_000;
const POLL_MS = 10;
const LONG_STREAM_EVENTS = 200;
const EVENT_INTERVAL_MS = 50;
const SLOW_REPLY_DRIP_MS = 50;
const STALLED_MODEL = "gpt-5.5";
const STALLED_MODEL_TIMEOUT_S = 1;
const MS_PER_S = 1_000;
const QUEUE_EVENTS = 64;
const PACED_PIECE = "word ";
const PACED_STREAM_EVENTS = 300;
const PACED_INTERVAL_MS = 1;

function chunk(delta: Readonly<Record<string, string>>, finishReason: string | null): SseFixtureEvent {
  const data = JSON.stringify({
    id: "chatcmpl-cancel",
    object: "chat.completion.chunk",
    choices: [{ index: 0, delta, finish_reason: finishReason }],
  });
  return { event: "message", data };
}

function textEvents(text: string, count: number): SseFixtureEvent[] {
  return Array.from({ length: count }, () => chunk({ content: text }, null));
}

function longTextStream(): FakeReply {
  return { events: textEvents("word ", LONG_STREAM_EVENTS), eventIntervalMs: EVENT_INTERVAL_MS };
}

function pacedTextReply(): FakeReply {
  const events = textEvents(PACED_PIECE, PACED_STREAM_EVENTS);
  events.push(chunk({}, "stop"), { event: "message", data: "[DONE]" });
  return { events, eventIntervalMs: PACED_INTERVAL_MS };
}

function agentAt(baseUrl: string, store: InMemoryStore, tools: Parameters<typeof tool>[0][] = []): Agent {
  return new Agent({
    name: "assistant",
    model: "gpt-5.5",
    store,
    tools: tools.map(tool),
    providers: new Providers({ openai: { baseUrl, apiKey: KEY } }),
  });
}

async function peerClosedAt(server: FakeProvider): Promise<number> {
  const waitedUntil = performance.now() + CLOSE_WAIT_MS;
  while (server.peerClosedAt === undefined && performance.now() < waitedUntil) {
    await sleep(POLL_MS);
  }
  assert.ok(server.peerClosedAt !== undefined, "provider connection still open");
  return server.peerClosedAt;
}

async function resumedStatus(t: TestContext, store: InMemoryStore): Promise<string> {
  const server = await fake(t, { replies: [openaiReply({ text: "Resumed." })] });
  return (await agentAt(server.url, store).resume(RUN_ID)).status;
}

async function lastEntryType(store: InMemoryStore): Promise<unknown> {
  return (await journal(store, RUN_ID)).at(-1)?.type;
}

function isCancelled(error: unknown): boolean {
  return error instanceof RunCancelled && error.runId === RUN_ID;
}

test("abort closes connection within 1 s and resume completes (stream)", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [longTextStream()] });
  const controller = new AbortController();
  let abortedAt = 0;

  const consumed = (async () => {
    for await (const event of agentAt(server.url, store).stream("Hi", { runId: RUN_ID, signal: controller.signal })) {
      if (event.type === "text_delta" && abortedAt === 0) {
        abortedAt = performance.now();
        controller.abort();
      }
    }
  })();

  await assert.rejects(consumed, isCancelled);
  assert.ok((await peerClosedAt(server)) - abortedAt <= CLOSE_BOUND_MS);
  assert.equal(await lastEntryType(store), "model_called");
  assert.equal(await resumedStatus(t, store), "completed");
});

test("abort closes connection within 1 s and resume completes (run)", async (t) => {
  const store = new InMemoryStore();
  const body = openaiReply({ text: "Too slow." }).body ?? "";
  const server = await fake(t, { replies: [{ body, dripMs: SLOW_REPLY_DRIP_MS }] });
  const controller = new AbortController();

  const running = agentAt(server.url, store).run("Hi", { runId: RUN_ID, signal: controller.signal });
  await sleep(4 * SLOW_REPLY_DRIP_MS);
  const abortedAt = performance.now();
  controller.abort();

  await assert.rejects(running, isCancelled);
  assert.ok((await peerClosedAt(server)) - abortedAt <= CLOSE_BOUND_MS);
  assert.equal(await lastEntryType(store), "model_called");
  assert.equal(await resumedStatus(t, store), "completed");
});

test("break out of stream is cancel", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [longTextStream()] });

  for await (const event of agentAt(server.url, store).stream("Hi", { runId: RUN_ID })) {
    if (event.type === "text_delta") {
      break;
    }
  }
  const leftAt = performance.now();

  assert.ok((await peerClosedAt(server)) - leftAt <= CLOSE_BOUND_MS);
  assert.equal(await lastEntryType(store), "model_called");
  assert.equal(await resumedStatus(t, store), "completed");
});

function stallingAgent(providers: Providers, store: InMemoryStore): Agent {
  return new Agent({
    name: "assistant",
    model: STALLED_MODEL,
    store,
    providers,
    models: { [STALLED_MODEL]: { timeoutS: STALLED_MODEL_TIMEOUT_S } },
  });
}

async function streamedJournal(t: TestContext): Promise<unknown[]> {
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [pacedTextReply()] });
  await collect(stallingAgent(new Providers({ openai: { baseUrl: server.url, apiKey: KEY } }), store).stream("Hi", { runId: RUN_ID }));
  return journal(store, RUN_ID);
}

test("consumer stalled past the pause budget frees the slot and still gets the whole reply", async (t) => {
  const logs = logCapture(t);
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [pacedTextReply(), openaiReply({ text: "Other run." })] });
  const providers = new Providers({ openai: { baseUrl: server.url, apiKey: KEY }, maxInFlight: 1 });
  const stream = stallingAgent(providers, store).stream("Hi", { runId: RUN_ID });

  const first = await stream.next();
  assert.ok(first.done !== true);
  const other = await stallingAgent(providers, new InMemoryStore()).run("Hi", {
    runId: "other",
    signal: AbortSignal.timeout(CLOSE_WAIT_MS),
  });
  const events = [first.value, ...(await collect(stream))];

  assert.equal(other.status, "completed");
  const [streamedCall, otherCall] = server.requests;
  const slotHeldMs = otherCall.receivedAt - streamedCall.receivedAt;
  assert.ok(slotHeldMs <= 2 * STALLED_MODEL_TIMEOUT_S * MS_PER_S, `second call started after ${slotHeldMs} ms`);
  const done = events.at(-1);
  assert.ok(done?.type === "done");
  assert.equal(done.result.status, "completed");
  const deltas = events.flatMap((event) => (event.type === "text_delta" ? [event.text] : []));
  assert.ok(deltas.length <= QUEUE_EVENTS + 1, `${deltas.length} text deltas`);
  assert.equal(deltas.join(""), done.result.output);
  assert.equal(done.result.output, PACED_PIECE.repeat(PACED_STREAM_EVENTS));
  assert.deepEqual(await journal(store, RUN_ID), await streamedJournal(t));
  assert.deepEqual(
    logs.filter((log) => log.event === "stream_consumer_stalled"),
    [{ event: "stream_consumer_stalled", level: "warn", run_id: RUN_ID, model: STALLED_MODEL, tenant: DEFAULT_TENANT }],
  );
});

test("abort during a tool aborts its signal, journal keeps the tool call open", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    replies: [openaiReply({ calls: [{ name: "wait", arguments: {} }] }), openaiReply({ text: "Done." })],
  });
  const controller = new AbortController();
  const toolStarted = Promise.withResolvers<AbortSignal>();
  const wait = {
    name: "wait",
    description: "Wait until aborted",
    execute: async (_args: unknown, { signal }: ToolContext) => {
      toolStarted.resolve(signal);
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
      return "aborted";
    },
  };

  const running = agentAt(server.url, store, [wait]).run("Hi", { runId: RUN_ID, signal: controller.signal });
  const toolSignal = await toolStarted.promise;
  controller.abort();

  await assert.rejects(running, isCancelled);
  assert.equal(toolSignal.aborted, true);
  assert.equal(await lastEntryType(store), "tool_called");
});

test("aborted signal cancels every operation before it writes", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, { replies: [openaiReply({ calls: [{ name: "approve_me", arguments: {} }] })] });
  const approveMe = { name: "approve_me", description: "Needs approval", requiresApproval: true, execute: async () => "ok" };
  const agent = agentAt(server.url, store, [approveMe]);
  const suspended = await agent.run("Hi", { runId: RUN_ID });
  const [{ callId }] = suspended.pendingApprovals;
  const written = (await store.load(DEFAULT_TENANT, RUN_ID))?.entries.length;
  const signal = AbortSignal.abort();
  const operations: readonly (readonly [string, () => Promise<unknown>])[] = [
    ["run", () => agent.run("Hi", { runId: "fresh", signal })],
    ["stream", () => collect(agent.stream("Hi", { runId: "fresh", signal }))],
    ["resume", () => agent.resume(RUN_ID, { signal })],
    ["approve", () => agent.approve(RUN_ID, callId, { signal })],
    ["deny", () => agent.deny(RUN_ID, callId, { signal })],
    ["closeRun", () => agent.closeRun(RUN_ID, { signal })],
  ];

  for (const [name, operation] of operations) {
    await assert.rejects(operation(), RunCancelled, name);
  }

  assert.equal((await store.load(DEFAULT_TENANT, RUN_ID))?.entries.length, written);
  assert.equal(await store.load(DEFAULT_TENANT, "fresh"), undefined);
  assert.equal(server.requests.length, 1);
});

test("abort cancels the tree", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "ask_child", arguments: { input: "go" } }] }),
      openaiReply({ calls: [{ name: "wait", arguments: {} }] }),
      openaiReply({ text: "child done" }),
      openaiReply({ text: "root done" }),
    ],
  });
  const toolStarted = Promise.withResolvers<AbortSignal>();
  let calls = 0;
  const wait = {
    name: "wait",
    description: "Wait until aborted on the first call",
    execute: async (_args: unknown, { signal }: ToolContext) => {
      calls += 1;
      if (calls > 1) {
        return "finished";
      }
      toolStarted.resolve(signal);
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
      return "aborted";
    },
  };
  const providers = new Providers({ openai: { baseUrl: server.url, apiKey: KEY } });
  const child = new Agent({ name: "child", model: "gpt-5.5", store, providers, tools: [tool(wait)] });
  const root = new Agent({
    name: "root",
    model: "gpt-5.5",
    store,
    providers,
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    permissions: { allow: [{ tool: "ask_child" }] },
  });
  const controller = new AbortController();
  const childWriting = Promise.withResolvers<void>();
  const childWritten = Promise.withResolvers<void>();
  const append = store.append.bind(store);
  store.append = async (tenant, runId, epoch, seq, entries, closes) => {
    if (entries.some((entry) => entry.includes('"type":"tool_called"'))) {
      childWriting.resolve();
      await childWritten.promise;
    }
    return append(tenant, runId, epoch, seq, entries, closes);
  };

  const running = root.run("Hi", { runId: RUN_ID, signal: controller.signal });
  await childWriting.promise;
  controller.abort();
  setTimeout(() => childWritten.resolve(), POLL_MS);

  await assert.rejects(running, isCancelled);
  assert.equal((await toolStarted.promise).aborted, true);
  const childId = String((await journal(store, RUN_ID)).find((entry) => entry.type === "child_started")?.run_id);
  const atCancel = [await journal(store, RUN_ID), await journal(store, childId)];
  await sleep(POLL_MS);
  assert.deepEqual([await journal(store, RUN_ID), await journal(store, childId)], atCancel);
  assert.equal(atCancel[1].at(-1)?.type, "tool_called");

  const resumed = await root.resume(RUN_ID);

  assert.equal(resumed.status, "completed");
  assert.equal(resumed.output, "root done");
  for (const runId of [RUN_ID, childId]) {
    const entries = await journal(store, runId);
    assert.equal(entries.at(-1)?.type, "run_completed", runId);
    assert.deepEqual(
      entries.map((entry) => entry.seq),
      entries.map((_entry, index) => index),
      runId,
    );
  }
  const childEntries = await journal(store, childId);
  assert.equal(childEntries.filter((entry) => entry.type === "tool_called").length, 1);
  assert.equal(calls, 2);
});
