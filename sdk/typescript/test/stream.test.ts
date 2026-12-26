import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate, setTimeout as sleep } from "node:timers/promises";

import { Agent, STREAM_QUEUE_EVENTS, type ModelSettings } from "../src/agent.ts";
import type { CoreEvent, JsonObject } from "../src/core.ts";
import { Countdown, StreamPauses } from "../src/deadline.ts";
import { StartError } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { DEFAULT_TENANT } from "../src/stores/store.ts";
import { tool, type Tool } from "../src/tool.ts";
import {
  docStreamEvents,
  MAX_SSE_EVENT_BYTES,
  MAX_STREAM_BATCH_EVENTS,
  SseFramer,
  SseTooLarge,
  StreamQueue,
  streamBatches,
  type SseEvent,
  type StreamEvent,
} from "../src/stream.ts";
import { collect, fake, journal, openaiReply, recordingClock } from "./agent-helpers.ts";
import { sseReply, sseTwin, type FakeProvider, type FakeReply, type SseFixtureEvent } from "./fake-provider.ts";
import { spanCapture } from "./telemetry.ts";

const RUN_ID = "stream";
const KEY = "sk-stream-test-key";
const LOCAL_MODEL = "local:llama3";
const STREAM_MODELS: Readonly<Record<string, string>> = {
  openai: "gpt-5.5",
  anthropic: "claude-haiku-4-5",
  gemini: "gemini-3.5-flash",
  local: LOCAL_MODEL,
};
const STREAM_PATHS: Readonly<Record<string, string>> = {
  openai: "/chat/completions",
  anthropic: "/v1/messages",
  gemini: "/v1beta/models/gemini-3.5-flash:streamGenerateContent?alt=sse",
  local: "/chat/completions",
};
const LOCAL_WINDOWS: Readonly<Record<string, ModelSettings>> = {
  [LOCAL_MODEL]: { contextWindow: 8_192, maxOutputTokens: 1_024 },
};
const EVENT_INTERVAL_MS = 10;

function allProviders(baseUrl: string): Providers {
  const keyed = { baseUrl, apiKey: KEY };
  return new Providers({ openai: keyed, anthropic: keyed, gemini: keyed, local: { baseUrl }, clock: recordingClock() });
}

function streamingAgent(
  model: string,
  store: InMemoryStore,
  baseUrl: string,
  { tools = [], secrets = {} }: { readonly tools?: readonly Tool[]; readonly secrets?: Readonly<Record<string, string>> } = {},
): Agent {
  return new Agent({ name: "assistant", model, tools, store, providers: allProviders(baseUrl), models: LOCAL_WINDOWS, secrets });
}

async function consume(agent: Agent, runId = RUN_ID): Promise<StreamEvent[]> {
  return collect(agent.stream("Hello?", { runId }));
}

async function storedEntries(store: InMemoryStore): Promise<readonly string[]> {
  const loaded = await store.load(DEFAULT_TENANT, RUN_ID);
  assert.ok(loaded !== undefined);
  return loaded.entries;
}

function joinedText(events: readonly StreamEvent[]): string {
  return events.map((event) => (event.type === "text_delta" ? event.text : "")).join("");
}

function resultOf(events: readonly StreamEvent[]): RunResult {
  const done = events.at(-1);
  assert.ok(done?.type === "done");
  return done.result;
}

async function entriesOfType(store: InMemoryStore, type: string): Promise<JsonObject[]> {
  return (await journal(store, RUN_ID)).filter((entry) => entry.type === type);
}

function openaiChunk(delta: JsonObject, finishReason: string | null): string {
  return JSON.stringify({
    id: "chatcmpl-test",
    object: "chat.completion.chunk",
    choices: [{ index: 0, delta, finish_reason: finishReason }],
  });
}

function openaiTextStream(pieces: readonly string[], usage = true): SseFixtureEvent[] {
  const events = pieces.map((piece) => ({ event: "message", data: openaiChunk({ content: piece }, null) }));
  events.push({ event: "message", data: openaiChunk({}, "stop") });
  if (usage) {
    const usageChunk = {
      id: "chatcmpl-test",
      object: "chat.completion.chunk",
      choices: [],
      usage: { prompt_tokens: 12, completion_tokens: 7 },
    };
    events.push({ event: "message", data: JSON.stringify(usageChunk) });
  }
  events.push({ event: "message", data: "[DONE]" });
  return events;
}

function streamReply(events: readonly SseFixtureEvent[], cutAfterEvents?: number): FakeReply {
  return { events, eventIntervalMs: EVENT_INTERVAL_MS, cutAfterEvents };
}

function framed(...chunks: readonly (string | Uint8Array)[]): SseEvent[] {
  const framer = new SseFramer();
  return chunks.flatMap((chunk) => framer.feed(typeof chunk === "string" ? Buffer.from(chunk, "latin1") : chunk));
}

test("sse framer frames events", () => {
  const cases: readonly (readonly [string, readonly (string | Uint8Array)[], readonly SseEvent[]])[] = [
    ["lf", ["data: a\n\n"], [{ event: "message", data: "a" }]],
    ["split_event", ["event: x\ndata: 1\n", "data: 2\n\n"], [{ event: "x", data: "1\n2" }]],
    ["crlf_split", ["data: a\r", "\ndata: b\r\n\r\n"], [{ event: "message", data: "a\nb" }]],
    ["cr", ["data: a\rdata: b\r\r"], [{ event: "message", data: "a\nb" }]],
    ["comment_no_space", [": ping\n\ndata:x\n\n"], [{ event: "message", data: "x" }]],
    ["utf8_split", [Uint8Array.of(0x64, 0x61, 0x74, 0x61, 0x3a, 0x20, 0xc3), Uint8Array.of(0xa9, 0x0a, 0x0a)], [{ event: "message", data: "é" }]],
    ["no_data", ["event: ping\n\n", "data:\n\n"], [{ event: "message", data: "" }]],
    ["eof_mid_event", ["data: cut"], []],
  ];
  for (const [name, chunks, events] of cases) {
    assert.deepEqual(framed(...chunks), events, name);
  }
});

test("sse framer rejects an event over the cap", () => {
  const framer = new SseFramer();
  framer.feed(Buffer.from(`data: ${"x".repeat(MAX_SSE_EVENT_BYTES - 6)}\n`));

  assert.throws(() => framer.feed(Buffer.from("data: x\n")), SseTooLarge);
});

test("sse framer rejects a line over the cap before its end", () => {
  assert.throws(() => new SseFramer().feed(Buffer.from("x".repeat(MAX_SSE_EVENT_BYTES + 1))), SseTooLarge);
});

test("stream batches bound count and bytes", () => {
  const small: SseEvent[] = Array.from({ length: MAX_STREAM_BATCH_EVENTS + 1 }, () => ({ event: "message", data: "a" }));
  const half = "x".repeat(MAX_SSE_EVENT_BYTES / 2 + 1);
  const large: SseEvent[] = [
    { event: "message", data: half },
    { event: "message", data: half },
  ];

  assert.deepEqual(
    streamBatches(small).map((batch) => batch.length),
    [MAX_STREAM_BATCH_EVENTS, 1],
  );
  assert.deepEqual(
    streamBatches(large).map((batch) => batch.length),
    [1, 1],
  );
});

test("doc stream events", () => {
  const cases: readonly (readonly [string, readonly CoreEvent[], readonly StreamEvent[]])[] = [
    [
      "retry",
      [
        { type: "model_failed", seq: 3 },
        { type: "model_called", seq: 4, attempt: 1 },
      ],
      [{ type: "restart", reason: "retry" }],
    ],
    [
      "fallback",
      [
        { type: "model_failed", seq: 3 },
        { type: "model_called", seq: 4, attempt: 0 },
      ],
      [{ type: "restart", reason: "fallback" }],
    ],
    [
      "tool_step",
      [
        { type: "model_responded", seq: 3 },
        { type: "tool_called", seq: 4 },
        { type: "tool_called", seq: 5 },
      ],
      [{ type: "step_end" }],
    ],
    [
      "final_reply",
      [
        { type: "model_responded", seq: 3 },
        { type: "run_completed", seq: 4 },
      ],
      [],
    ],
    [
      "rejected_tool_calls",
      [
        { type: "model_responded", seq: 3 },
        { type: "model_called", seq: 4, attempt: 0 },
      ],
      [{ type: "step_end" }],
    ],
    [
      "agent_tool_or_handoff",
      [
        { type: "model_responded", seq: 3 },
        { type: "child_started", seq: 4 },
        { type: "child_started", seq: 5 },
      ],
      [{ type: "step_end" }],
    ],
  ];
  for (const [name, events, expected] of cases) {
    assert.deepEqual(docStreamEvents(undefined, events), expected, name);
  }
  assert.deepEqual(docStreamEvents("Hi", []), [{ type: "text_delta", text: "Hi" }]);
});

test("stream journal equals run", async (t) => {
  for (const [provider, model] of Object.entries(STREAM_MODELS)) {
    await t.test(provider, async (t) => {
      const fixtureName = `${provider}-stream-text`;
      const streamedStore = new InMemoryStore();
      const runStore = new InMemoryStore();
      const streamed = await fake(t, { replies: [sseReply(fixtureName, EVENT_INTERVAL_MS)] });
      const twin = await fake(t, { replies: [sseTwin(fixtureName)] });

      const events = await consume(streamingAgent(model, streamedStore, streamed.url));
      const result = await streamingAgent(model, runStore, twin.url).run("Hello?", { runId: RUN_ID });

      const [request] = streamed.requests;
      assert.equal(request.path, STREAM_PATHS[provider]);
      if (provider !== "gemini") {
        assert.equal((JSON.parse(request.body) as JsonObject).stream, true);
      }
      assert.deepEqual(await storedEntries(streamedStore), await storedEntries(runStore));
      assert.deepEqual(events.at(-1), { type: "done", result });
      assert.equal(result.status, "completed");
      assert.equal(joinedText(events), result.output);
    });
  }
});

test("stream raises StartError to consumer", async () => {
  const store = new InMemoryStore();
  const agent = new Agent({
    name: "assistant",
    model: LOCAL_MODEL,
    store,
    providers: new Providers({ local: {} }),
    models: LOCAL_WINDOWS,
  });

  await assert.rejects(
    consume(agent),
    (error) => error instanceof StartError && error.message.startsWith("providers.local.base_url: "),
  );
  assert.equal(await store.load(DEFAULT_TENANT, RUN_ID), undefined);
});

test("streamed model span marked", async (t) => {
  const { tracer, spans } = spanCapture();
  const server = await fake(t, { replies: [streamReply(openaiTextStream(["Hi."])), openaiReply({ text: "Hi." })] });
  const agent = new Agent({ name: "assistant", model: "gpt-5.5", providers: allProviders(server.url), tracer });

  await consume(agent, "streamed");
  await agent.run("Hello?", { runId: "not-streamed" });

  assert.deepEqual(
    spans()
      .filter((span) => span.name === "chat gpt-5.5")
      .map((span) => span.attributes["hawser_agents.stream"]),
    [true, undefined],
  );
});

const BACKPRESSURE_EVENTS = 900;
const BACKPRESSURE_PIECE = "x".repeat(16_384);
const STALL_MS = 300;
const PRODUCER_BLOCK_TIMEOUT_MS = 10_000;

async function sentOnceProducerBlocks(server: FakeProvider): Promise<number> {
  const deadline = Date.now() + PRODUCER_BLOCK_TIMEOUT_MS;
  let previous = -1;
  while (Date.now() < deadline) {
    await sleep(STALL_MS);
    const sent = server.eventsSent;
    if (sent === previous) {
      return sent;
    }
    previous = sent;
  }
  assert.fail(`the provider kept sending for ${PRODUCER_BLOCK_TIMEOUT_MS} ms while the consumer stalled`);
}

async function stallAfterFirstDelta(agent: Agent, server: FakeProvider): Promise<readonly [number, StreamEvent[]]> {
  const stream = agent.stream("Hello?", { runId: RUN_ID });
  const first = await stream.next();
  assert.ok(first.done !== true);
  const sentWhileStalled = await sentOnceProducerBlocks(server);
  const rest = await collect(stream);
  return [sentWhileStalled, [first.value, ...rest]];
}

test("stream backpressure", async (t) => {
  const pieces = Array<string>(BACKPRESSURE_EVENTS).fill(BACKPRESSURE_PIECE);
  const sseEvents = openaiTextStream(pieces);
  const server = await fake(t, { replies: [{ events: sseEvents }] });
  const agent = streamingAgent("gpt-5.5", new InMemoryStore(), server.url);

  const [sentWhileStalled, events] = await stallAfterFirstDelta(agent, server);

  assert.ok(sentWhileStalled < BACKPRESSURE_EVENTS, `${sentWhileStalled} events sent while the consumer stalled`);
  assert.equal(server.eventsSent, sseEvents.length);
  assert.equal(joinedText(events), pieces.join(""));
  assert.equal(resultOf(events).output, pieces.join(""));
});

const PACED_STEPS = 4;
const PACED_TIMEOUT_S = 0.3;
const PACED_STALL_MS = 400;
const PACED_READ_MS = 8;
const MAX_REPLIES_REQUESTED_AHEAD = 1;
const PACED_PIECES = Array.from({ length: 100 }, (_, index) => `${index};`);
const PACED_CALLS: Readonly<Record<string, readonly [string, string]>> = {
  known_tool: ["get_weather", '{"city":"Oslo"}'],
  unknown_tool: ["no_such_tool", '{"city":"Oslo"}'],
  arguments_not_an_object: ["get_weather", "[1]"],
};

function pacedToolStep(
  step: number,
  toolName: string,
  args: string,
  pieces: readonly string[] = PACED_PIECES,
  eventIntervalMs = 0,
): FakeReply {
  const call = {
    tool_calls: [{ index: 0, id: `call_${step}`, type: "function", function: { name: toolName, arguments: args } }],
  };
  return {
    events: [
      ...pieces.map((piece) => ({ event: "message", data: openaiChunk({ content: piece }, null) })),
      { event: "message", data: openaiChunk(call, null) },
      { event: "message", data: openaiChunk({}, "tool_calls") },
      { event: "message", data: "[DONE]" },
    ],
    eventIntervalMs,
  };
}

const pacedWeather = tool({
  name: "get_weather",
  description: "Weather for a city",
  parameters: { type: "object", properties: { city: { type: "string" } }, required: ["city"] },
  execute: async ({ city }) => `sunny in ${String(city)}`,
});

function pacedAgent(url: string, timeoutS: number): Agent {
  return new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [pacedWeather],
    store: new InMemoryStore(),
    providers: new Providers({
      openai: { baseUrl: url, apiKey: KEY, timeoutS },
      clock: recordingClock(),
    }),
  });
}

function lastStepEnd(events: readonly StreamEvent[]): number {
  return events.findLastIndex((event) => event.type === "step_end");
}

async function readPaced(agent: Agent, server: FakeProvider): Promise<readonly [StreamEvent[], number[]]> {
  const events: StreamEvent[] = [];
  const repliesRequestedAheadAtReplyEnd: number[] = [];
  const stalledSteps = new Set<number>();
  let requestsAtLastText = 0;
  for await (const event of agent.stream("Hello?", { runId: RUN_ID })) {
    events.push(event);
    const step = events.filter((seen) => seen.type === "step_end").length;
    if (event.type === "text_delta") {
      requestsAtLastText = server.requests.length;
    }
    if (event.type === "step_end") {
      repliesRequestedAheadAtReplyEnd.push(requestsAtLastText - step);
    }
    if (!stalledSteps.has(step) && step < PACED_STEPS) {
      stalledSteps.add(step);
      await sleep(PACED_STALL_MS);
    } else {
      await sleep(PACED_READ_MS);
    }
  }
  return [events, repliesRequestedAheadAtReplyEnd];
}

test("stalled reader reads the overflowed reply before the next step is requested", async (t) => {
  for (const [name, [toolName, args]] of Object.entries(PACED_CALLS)) {
    await t.test(name, async (t) => {
      const steps = Array.from({ length: PACED_STEPS }, (_, step) => pacedToolStep(step, toolName, args));
      const server = await fake(t, { replies: [...steps, { events: openaiTextStream(["Done."]) }] });

      const [events, repliesRequestedAhead] = await readPaced(pacedAgent(server.url, PACED_TIMEOUT_S), server);

      assert.equal(repliesRequestedAhead.length, PACED_STEPS);
      assert.ok(
        repliesRequestedAhead.every((ahead) => ahead <= MAX_REPLIES_REQUESTED_AHEAD),
        `replies requested ahead of the reader per step: ${repliesRequestedAhead.join(", ")}`,
      );
      assert.equal(joinedText(events), PACED_PIECES.join("").repeat(PACED_STEPS) + "Done.");
      assert.equal(joinedText(events.slice(lastStepEnd(events))), resultOf(events).output);
      assert.equal(resultOf(events).status, "completed");
    });
  }
});

const BOUNDARY_STEPS = 3;
const BOUNDARY_TIMEOUT_S = 10;
const BOUNDARY_READ_MS = 2;
const BOUNDARY_STEP_READ_MS = 30;
const BOUNDARY_EVENT_INTERVAL_MS = 1;
const LAST_PIECE_MARK = ":last>";
const BOUNDARY_REPLY_PIECES: Readonly<Record<string, number>> = {
  reply_under_queue: 1,
  reply_over_queue: STREAM_QUEUE_EVENTS + 6,
};

function markedPieces(step: number, count: number): string[] {
  return [...Array<string>(count - 1).fill(`<${step}>`), `<${step}${LAST_PIECE_MARK}`];
}

async function readSteadily(agent: Agent, server: FakeProvider): Promise<readonly [StreamEvent[], number[]]> {
  const events: StreamEvent[] = [];
  const repliesRequestedAhead: number[] = [];
  let repliesRead = 0;
  for await (const event of agent.stream("Hello?", { runId: RUN_ID })) {
    events.push(event);
    repliesRequestedAhead.push(server.requests.length - repliesRead);
    if (event.type === "text_delta") {
      repliesRead += event.text.split(LAST_PIECE_MARK).length - 1;
    }
    await sleep(event.type === "step_end" ? BOUNDARY_STEP_READ_MS : BOUNDARY_READ_MS);
  }
  return [events, repliesRequestedAhead];
}

function textPerToolStep(events: readonly StreamEvent[]): string[] {
  const texts = [""];
  for (const event of events.slice(0, lastStepEnd(events))) {
    if (event.type === "step_end") {
      texts.push("");
    } else if (event.type === "text_delta") {
      texts[texts.length - 1] += event.text;
    }
  }
  return texts;
}

test("steady reader is never more than one reply behind the run", async (t) => {
  for (const [callName, [toolName, args]] of Object.entries(PACED_CALLS)) {
    for (const [sizeName, pieces] of Object.entries(BOUNDARY_REPLY_PIECES)) {
      await t.test(`${callName} ${sizeName}`, async (t) => {
        const steps = Array.from({ length: BOUNDARY_STEPS }, (_, step) =>
          pacedToolStep(step, toolName, args, markedPieces(step, pieces), BOUNDARY_EVENT_INTERVAL_MS),
        );
        const server = await fake(t, { replies: [...steps, { events: openaiTextStream(["Done."]) }] });

        const [events, repliesRequestedAhead] = await readSteadily(pacedAgent(server.url, BOUNDARY_TIMEOUT_S), server);

        assert.equal(Math.max(...repliesRequestedAhead), MAX_REPLIES_REQUESTED_AHEAD);
        assert.deepEqual(
          textPerToolStep(events),
          Array.from({ length: BOUNDARY_STEPS }, (_, step) => markedPieces(step, pieces).join("")),
        );
        assert.equal(events.filter((event) => event.type === "step_end").length, BOUNDARY_STEPS);
        assert.equal(joinedText(events.slice(lastStepEnd(events))), resultOf(events).output);
        assert.equal(resultOf(events).status, "completed");
      });
    }
  }
});

test("boundary put waits until every earlier event is taken", async () => {
  const cancel = new AbortController().signal;
  const pauses = new StreamPauses(new Countdown(60_000, "deadline"), new Countdown(60_000, "pause budget"));
  const queue = new StreamQueue(STREAM_QUEUE_EVENTS);
  const unread: StreamEvent = { type: "text_delta", text: "unread" };
  await queue.put(unread, cancel, pauses);
  let stepQueued = false;
  const step = queue.put({ type: "step_end" }, cancel).then(() => {
    stepQueued = true;
  });

  await setImmediate();
  const queuedBeforeRead = stepQueued;
  const taken = [await queue.take()];
  await step;
  taken.push(await queue.take());

  assert.equal(queuedBeforeRead, false);
  assert.deepEqual(taken, [unread, { type: "step_end" }]);
});

test("step boundary waits until every reply event queued past the pause budget is read", async () => {
  const cancel = new AbortController().signal;
  const deadline = new Countdown(60_000, "deadline");
  const pauses = new StreamPauses(deadline, new Countdown(0, "pause budget"));
  await pauses.wait(new Promise(() => {}), cancel);
  deadline.stop();
  const queue = new StreamQueue(2);
  const delta = (text: string): StreamEvent => ({ type: "text_delta", text });
  for (const text of ["a", "b", "c"]) {
    await queue.put(delta(text), cancel, pauses);
  }
  const taken = [await queue.take()];
  await queue.put(delta("d"), cancel, pauses);
  let stepQueued = false;
  const step = queue.put({ type: "step_end" }, cancel).then(() => {
    stepQueued = true;
  });

  taken.push(await queue.take());
  await setImmediate();
  assert.equal(stepQueued, false);
  taken.push(await queue.take());
  await step;
  taken.push(await queue.take());

  assert.deepEqual(taken, [delta("a"), delta("bc"), delta("d"), { type: "step_end" }]);
});

test("stream drop yields Restart and discards partial", async (t) => {
  const store = new InMemoryStore();
  const dropped = openaiTextStream(["Lost-", "partial-", "attempt-", "unsent"]);
  const server = await fake(t, {
    replies: [streamReply(dropped, 3), streamReply(openaiTextStream(["Hello ", "again."]))],
  });

  const events = await consume(streamingAgent("gpt-5.5", store, server.url));

  const restartAt = events.findIndex((event) => event.type === "restart");
  assert.deepEqual(
    events.filter((event) => event.type === "restart"),
    [{ type: "restart", reason: "retry" }],
  );
  assert.ok("Lost-partial-attempt-".startsWith(joinedText(events.slice(0, restartAt))));
  assert.equal(joinedText(events.slice(restartAt)), "Hello again.");
  assert.equal(resultOf(events).output, "Hello again.");
  assert.ok(!(await storedEntries(store)).join("").includes("partial"));
  assert.deepEqual(
    (await entriesOfType(store, "model_failed")).map((entry) => entry.class),
    ["connection"],
  );
});

test("stream tool calls and no usage", async (t) => {
  const store = new InMemoryStore();
  const getWeather = tool({
    name: "get_weather",
    description: "Weather for a city",
    parameters: { type: "object", properties: { city: { type: "string" } }, required: ["city"] },
    execute: async ({ city }) => `sunny in ${String(city)}`,
  });
  const server = await fake(t, {
    replies: [
      sseReply("openai-stream-tool-calls", EVENT_INTERVAL_MS),
      streamReply(openaiTextStream(["Sunny ", "in both."], false)),
    ],
  });

  const events = await consume(streamingAgent("gpt-5.5", store, server.url, { tools: [getWeather] }));

  assert.deepEqual(
    events.filter((event) => event.type !== "text_delta").map((event) => event.type),
    ["step_end", "done"],
  );
  assert.equal(joinedText(events), "Sunny in both.");
  assert.equal(resultOf(events).output, "Sunny in both.");
  const responded = await entriesOfType(store, "model_responded");
  assert.deepEqual(
    responded.map((entry) => ((entry.response as JsonObject).usage as JsonObject).estimated ?? false),
    [false, true],
  );
  assert.equal((await entriesOfType(store, "tool_returned")).length, 2);
});

test("stream canary split redacted", async (t) => {
  const canary = "canary-secret-4b9e7d";
  const server = await fake(t, {
    replies: [streamReply(openaiTextStream(["Key is canary-sec", "ret-4b9e7d, done."]))],
  });

  const events = await consume(
    streamingAgent("gpt-5.5", new InMemoryStore(), server.url, { secrets: { canary } }),
  );

  const deltas = events.flatMap((event) => (event.type === "text_delta" ? [event.text] : []));
  assert.ok(deltas.length >= 2);
  assert.ok(!deltas.some((delta) => delta.includes(canary.slice(0, -1))));
  assert.equal(deltas.join(""), "Key is [REDACTED:canary], done.");
  assert.equal(deltas.join(""), resultOf(events).output);
});

test("child does not stream", async (t) => {
  const askChild = { index: 0, id: "call_ask", type: "function", function: { name: "ask_child", arguments: '{"input":"go"}' } };
  const server = await fake(t, {
    replies: [
      streamReply([
        { event: "message", data: openaiChunk({ role: "assistant", tool_calls: [askChild] }, null) },
        { event: "message", data: openaiChunk({}, "tool_calls") },
        { event: "message", data: "[DONE]" },
      ]),
      openaiReply({ text: "child words" }),
      streamReply(openaiTextStream(["Root ", "words."])),
    ],
  });
  const store = new InMemoryStore();
  const providers = allProviders(server.url);
  const child = new Agent({ name: "child", model: "gpt-5.5", store, providers });
  const root = new Agent({
    name: "root",
    model: "gpt-5.5",
    store,
    providers,
    tools: [child.asTool({ name: "ask_child", description: "d" })],
    permissions: { allow: [{ tool: "ask_child" }] },
  });

  const events = await collect(root.stream("Hello?", { runId: RUN_ID }));

  assert.equal(joinedText(events), "Root words.");
  assert.equal(resultOf(events).children[0].status, "completed");
  assert.deepEqual(
    server.requests.map((request) => (JSON.parse(request.body) as JsonObject).stream === true),
    [true, false, true],
  );
});
