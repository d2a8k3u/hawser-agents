import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import { Agent, STREAM_QUEUE_EVENTS, type AgentOptions } from "../src/agent.ts";
import { CoreRun, type CoreInput, type JsonObject } from "../src/core.ts";
import { Countdown, StreamPauses } from "../src/deadline.ts";
import { CoreDefect } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { docItems, StreamQueue, type ChildEvent, type ChildStreamEvent, type RunEvent } from "../src/stream.ts";
import { tool, type Tool } from "../src/tool.ts";
import { collect, fake, journal, openaiReply, recordingClock, requestBody, type Call } from "./agent-helpers.ts";
import { sseReply, sseTwin, type FakeReply, type RecordedRequest, type SseFixtureEvent } from "./fake-provider.ts";

const RUN_ID = "stream-events";
const KEY = "sk-stream-events-key";
const EVENT_INTERVAL_MS = 10;
const CHAT_MODEL = "gpt-5.5";
const LOCAL_MODEL = "local:llama3";
const RESPONSES_MODEL = "gpt-6.2-sol";
const TOOL_CALL_MODELS: Readonly<Record<string, string>> = {
  openai: CHAT_MODEL,
  local: LOCAL_MODEL,
  anthropic: "claude-haiku-4-5",
  gemini: "gemini-3.5-flash",
  "openai-responses": RESPONSES_MODEL,
};
const OSLO_ARGUMENTS = '{"city":"Oslo"}';
const ROME_ARGUMENTS = '{"city":"Rome"}';
const SLOW_EVENT_INTERVAL_MS = 200;
const CUT_AFTER_FIRST_DELTA = 3;
const STALLED_TIMEOUT_S = 1;
const STALL_PAST_TIMEOUT_MS = 1_500;
const STALLED_PIECES = 300;
const MASKED = /^\[REDACTED:(tool_secret)?\]$/;
const STREAM_TYPES: ReadonlySet<string> = new Set(["text_delta", "step_end", "restart", "done"]);
const SSE_DONE: SseFixtureEvent = { event: "message", data: "[DONE]" };
const ROOT_AGENT = "root";
const CHILD_AGENT = "child";
const GRANDCHILD_AGENT = "grandchild";
const ROOT_ANSWER = "root done";
const CHILD_ANSWER = "child done";
const GRANDCHILD_ANSWER = "grandchild done";
const CUT_AFTER_CHILD_CALL_DELTA = 2;

type StreamedCall = { readonly index: number; readonly callId: string; readonly name: string; readonly arguments: string };

type OpenCall = { readonly index: number; readonly callId: string; readonly name: string; arguments: string };

type AgentSetup = {
  readonly tools?: readonly Tool[];
  readonly store?: InMemoryStore;
  readonly secrets?: Readonly<Record<string, string>>;
  readonly timeoutS?: number;
};

function countedWeather(calls: { count: number } = { count: 0 }): Tool {
  return tool({
    name: "get_weather",
    description: "Weather for a city",
    parameters: { type: "object", properties: { city: { type: "string" } }, required: ["city"] },
    execute: async ({ city }) => {
      calls.count += 1;
      return `sunny in ${String(city)}`;
    },
  });
}

const note = tool({
  name: "note",
  description: "Keep a note",
  parameters: { type: "object", properties: { note: { type: "string" } }, required: ["note"] },
  execute: async () => "noted",
});

function providersAt(baseUrl: string): Providers {
  const keyed = { baseUrl, apiKey: KEY };
  return new Providers({ openai: keyed, anthropic: keyed, gemini: keyed, local: { baseUrl }, clock: recordingClock() });
}

function streamingAgent(
  model: string,
  baseUrl: string,
  { tools = [countedWeather()], store = new InMemoryStore(), secrets = {}, timeoutS }: AgentSetup = {},
): Agent {
  return new Agent({
    name: "assistant",
    model,
    tools,
    store,
    secrets,
    providers: providersAt(baseUrl),
    models: {
      [LOCAL_MODEL]: { contextWindow: 8_192, maxOutputTokens: 1_024 },
      ...(timeoutS === undefined ? {} : { [model]: { timeoutS } }),
    },
  });
}

function streamedCalls(events: readonly RunEvent[]): StreamedCall[] {
  const open = new Map<number, OpenCall>();
  const started: OpenCall[] = [];
  for (const event of events) {
    switch (event.type) {
      case "tool_call_start": {
        assert.ok(!open.has(event.index), `call ${event.index} started while open`);
        const call = { index: event.index, callId: event.callId, name: event.name, arguments: "" };
        open.set(event.index, call);
        started.push(call);
        break;
      }
      case "tool_call_delta": {
        const call = open.get(event.index);
        assert.ok(call !== undefined, `delta for call ${event.index} that is not open`);
        call.arguments += event.arguments;
        break;
      }
      case "tool_call_end":
        assert.ok(open.delete(event.index), `end for call ${event.index} that is not open`);
        break;
      case "text_delta":
        break;
      default:
        assert.deepEqual([...open.keys()], [], `${event.type} while calls are open`);
    }
  }
  assert.deepEqual([...open.keys()], [], "calls open when the stream ended");
  return started.map((call) => ({ ...call }));
}

function eventTypes(events: readonly RunEvent[]): string[] {
  return events.map((event) => event.type);
}

function joinedText(events: readonly RunEvent[]): string {
  return events.map((event) => (event.type === "text_delta" ? event.text : "")).join("");
}

function doneOf(events: readonly RunEvent[]): Extract<RunEvent, { readonly type: "done" }> {
  const done = events.at(-1);
  assert.ok(done?.type === "done");
  return done;
}

function chatChunk(delta: JsonObject, finishReason: string | null): SseFixtureEvent {
  return {
    event: "message",
    data: JSON.stringify({ id: "chatcmpl-events", object: "chat.completion.chunk", choices: [{ index: 0, delta, finish_reason: finishReason }] }),
  };
}

function chatToolCallStream(name: string, argumentPieces: readonly string[]): SseFixtureEvent[] {
  return [
    chatChunk({ role: "assistant", tool_calls: [{ index: 0, id: "call_events", type: "function", function: { name, arguments: "" } }] }, null),
    ...argumentPieces.map((piece) => chatChunk({ tool_calls: [{ index: 0, function: { arguments: piece } }] }, null)),
    chatChunk({}, "tool_calls"),
    SSE_DONE,
  ];
}

function streamReply(events: readonly SseFixtureEvent[], eventIntervalMs = EVENT_INTERVAL_MS): FakeReply {
  return { events, eventIntervalMs };
}

function toolCallReplies(provider: string): FakeReply[] {
  return [sseReply(`${provider}-stream-tool-calls`, EVENT_INTERVAL_MS), sseReply(`${provider}-stream-text`, EVENT_INTERVAL_MS)];
}

async function calledToolIds(store: InMemoryStore): Promise<unknown[]> {
  return (await journal(store, RUN_ID)).filter((entry) => entry.type === "tool_called").map((entry) => entry.call_id);
}

test("streamEvents yields tool call events", async (t) => {
  const server = await fake(t, { replies: toolCallReplies("openai") });

  const events = await collect(streamingAgent(CHAT_MODEL, server.url).streamEvents("Weather?", { runId: RUN_ID }));

  assert.deepEqual(streamedCalls(events), [
    { index: 0, callId: "call_a", name: "get_weather", arguments: OSLO_ARGUMENTS },
    { index: 1, callId: "call_b", name: "get_weather", arguments: ROME_ARGUMENTS },
  ]);
  const stepEnd = events.findIndex((event) => event.type === "step_end");
  assert.equal(events.findLastIndex((event) => event.type.startsWith("tool_call_")), stepEnd - 1);
  assert.deepEqual(new Set(eventTypes(events.slice(stepEnd + 1, -1))), new Set(["text_delta"]));
  assert.equal(joinedText(events.slice(stepEnd)), doneOf(events).result.output);
  assert.equal(doneOf(events).result.status, "completed");
});

test("every start has one end", async (t) => {
  for (const [provider, model] of Object.entries(TOOL_CALL_MODELS)) {
    await t.test(provider, async (t) => {
      const store = new InMemoryStore();
      const server = await fake(t, { replies: toolCallReplies(provider) });

      const events = await collect(streamingAgent(model, server.url, { store }).streamEvents("Weather?", { runId: RUN_ID }));

      const calls = streamedCalls(events);
      assert.deepEqual(
        calls.map((call) => [call.name, JSON.parse(call.arguments)]),
        [
          ["get_weather", { city: "Oslo" }],
          ["get_weather", { city: "Rome" }],
        ],
      );
      assert.deepEqual(
        calls.map((call) => call.callId),
        await calledToolIds(store),
      );
      assert.equal(doneOf(events).result.status, "completed");
    });
  }
});

test("no tool runs before its call end is read", async (t) => {
  const calls = { count: 0 };
  const server = await fake(t, {
    replies: [sseReply("openai-stream-tool-calls", SLOW_EVENT_INTERVAL_MS), sseReply("openai-stream-text")],
  });

  const toolCallsAtEnd: number[] = [];
  const events: RunEvent[] = [];
  for await (const event of streamingAgent(CHAT_MODEL, server.url, { tools: [countedWeather(calls)] }).streamEvents("Weather?", {
    runId: RUN_ID,
  })) {
    events.push(event);
    if (event.type === "tool_call_end") {
      toolCallsAtEnd.push(calls.count);
    }
  }

  assert.deepEqual(toolCallsAtEnd, [0, 0]);
  assert.equal(calls.count, 2);
  assert.equal(doneOf(events).result.status, "completed");
});

test("restart voids the attempt tool events", async (t) => {
  const [toolCalls, text] = toolCallReplies("openai");
  const server = await fake(t, { replies: [{ ...toolCalls, cutAfterEvents: CUT_AFTER_FIRST_DELTA }, toolCalls, text] });

  const events = await collect(streamingAgent(CHAT_MODEL, server.url).streamEvents("Weather?", { runId: RUN_ID }));

  const restart = events.findIndex((event) => event.type === "restart");
  assert.deepEqual(events[restart], { type: "restart", reason: "retry" });
  assert.deepEqual(
    eventTypes(events.slice(0, restart)).filter((type, index, types) => type !== types[index - 1]),
    ["tool_call_start", "tool_call_delta", "tool_call_end"],
  );
  assert.deepEqual(streamedCalls(events.slice(0, restart)), [
    { index: 0, callId: "call_a", name: "get_weather", arguments: '{"city":' },
  ]);
  assert.deepEqual(
    streamedCalls(events.slice(restart + 1)).map((call) => call.arguments),
    [OSLO_ARGUMENTS, ROME_ARGUMENTS],
  );
  assert.equal(doneOf(events).result.status, "completed");
});

const SECRET_FORMS: Readonly<Record<string, readonly [string, string]>> = {
  plain: ["canary-tool-5e0c1a7d", "canary-tool-5e0c1a7d"],
  json_escaped: ['quote"tool-7f3a2c', 'quote\\"tool-7f3a2c'],
  unicode_escaped: ["canary-tool-5e0c1a7d", "canary\\u002dtool-5e0c1a7d"],
  slash_escaped: ["slash/tool-91be4d", "slash\\/tool-91be4d"],
};

test("streamEvents masks secret forms", async (t) => {
  for (const [form, [secret, written]] of Object.entries(SECRET_FORMS)) {
    await t.test(form, async (t) => {
      const store = new InMemoryStore();
      const split = Math.floor(written.length / 2);
      const server = await fake(t, {
        replies: [
          streamReply(chatToolCallStream("note", ['{"note":"', written.slice(0, split), written.slice(split), '"}'])),
          sseReply("openai-stream-text"),
        ],
      });

      const events = await collect(
        streamingAgent(CHAT_MODEL, server.url, { tools: [note], store, secrets: { tool_secret: secret } }).streamEvents("Note it.", {
          runId: RUN_ID,
        }),
      );

      const [call] = streamedCalls(events);
      assert.ok(!call.arguments.includes(written), `${form} written form streamed`);
      assert.match((JSON.parse(call.arguments) as { note: string }).note, MASKED);
      const entries = JSON.stringify(await journal(store, RUN_ID));
      assert.ok(!entries.includes(written) && !entries.includes(JSON.stringify(secret).slice(1, -1)), `${form} journaled`);
      assert.equal(doneOf(events).result.status, "completed");
    });
  }
});

const HALF_ESCAPED_SECRET = 'p"w\\d-77';
const HALF_ESCAPED_PIECES = ['{"note":"p\\"w', '\\d-77"'];
const HALF_ESCAPED_SHOWN_CLEAR = [HALF_ESCAPED_SECRET, 'p\\"w\\d-77'];
const UNPARSABLE_ARGUMENTS_REDACTED = '{"note":"[REDACTED:tool_secret]"';

function stringLeaves(value: unknown): string[] {
  if (typeof value === "string") {
    return [value];
  }
  if (typeof value === "object" && value !== null) {
    return Object.values(value).flatMap(stringLeaves);
  }
  return [];
}

test("streamEvents masks a half-escaped secret in unparsable arguments", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    replies: [streamReply(chatToolCallStream("note", HALF_ESCAPED_PIECES)), sseReply("openai-stream-text")],
  });

  const events = await collect(
    streamingAgent(CHAT_MODEL, server.url, { tools: [note], store, secrets: { tool_secret: HALF_ESCAPED_SECRET } }).streamEvents("Note it.", {
      runId: RUN_ID,
    }),
  );

  const [call] = streamedCalls(events);
  assert.equal(call.arguments, UNPARSABLE_ARGUMENTS_REDACTED);
  const journaled = stringLeaves(await journal(store, RUN_ID));
  assert.ok(journaled.includes(UNPARSABLE_ARGUMENTS_REDACTED), "placeholder journaled");
  assert.deepEqual(
    journaled.filter((leaf) => HALF_ESCAPED_SHOWN_CLEAR.some((clear) => leaf.includes(clear))),
    [],
  );
  assert.equal(doneOf(events).result.status, "completed");
});

test("stream projection unchanged", async (t) => {
  const streamed = await fake(t, { replies: toolCallReplies("openai") });
  const evented = await fake(t, { replies: toolCallReplies("openai") });

  const events = await collect(streamingAgent(CHAT_MODEL, streamed.url).stream("Weather?", { runId: RUN_ID }));
  const runEvents = await collect(streamingAgent(CHAT_MODEL, evented.url).streamEvents("Weather?", { runId: RUN_ID }));

  assert.ok(events.every((event) => STREAM_TYPES.has(event.type)), eventTypes(events).join(", "));
  assert.deepEqual(
    eventTypes(events).filter((type) => type !== "text_delta"),
    ["step_end", "done"],
  );
  assert.equal(joinedText(events), joinedText(runEvents));
  assert.deepEqual(doneOf(events).result, doneOf(runEvents).result);
});

test("one model_stream submit per SSE batch", async (t) => {
  const submitted: CoreInput[] = [];
  const original = CoreRun.prototype.submit;
  t.mock.method(CoreRun.prototype, "submit", function (this: CoreRun, input: CoreInput) {
    submitted.push(input);
    return original.call(this, input);
  });
  const replies = toolCallReplies("openai");
  const server = await fake(t, { replies });

  await collect(streamingAgent(CHAT_MODEL, server.url).streamEvents("Weather?", { runId: RUN_ID }));

  const batches = submitted.filter((input) => input.type === "model_stream").map((input) => input.events);
  assert.ok(batches.every((batch) => Array.isArray(batch) && batch.length > 0));
  assert.deepEqual(
    batches.flat(),
    replies.flatMap((reply) => reply.events ?? []),
  );
});

async function drainedEvents(queue: StreamQueue): Promise<RunEvent[]> {
  const drained = new Error("queue drained");
  queue.fail(drained);
  const taken: RunEvent[] = [];
  for (;;) {
    const outcome = await queue.take().then(
      (event) => ({ event }),
      (error: unknown) => ({ error }),
    );
    if ("error" in outcome) {
      assert.equal(outcome.error, drained);
      return taken;
    }
    taken.push(outcome.event);
  }
}

test("overflow joins tool deltas of one index", async () => {
  const cancel = new AbortController().signal;
  const deadline = new Countdown(60_000, "deadline");
  const pauses = new StreamPauses(deadline, new Countdown(0, "pause budget"));
  await pauses.wait(new Promise(() => {}), cancel);
  deadline.stop();
  const queue = new StreamQueue(1);
  const overflowing: readonly RunEvent[] = [
    { type: "text_delta", text: "a" },
    { type: "tool_call_delta", index: 0, arguments: '{"x"' },
    { type: "tool_call_delta", index: 0, arguments: ":1}" },
    { type: "tool_call_delta", index: 1, arguments: "{}" },
    { type: "text_delta", text: "b" },
    { type: "tool_call_delta", index: 1, arguments: "[]" },
  ];
  for (const event of overflowing) {
    await queue.put(event, cancel, pauses);
  }

  assert.deepEqual(await drainedEvents(queue), [
    { type: "text_delta", text: "a" },
    { type: "tool_call_delta", index: 0, arguments: '{"x":1}' },
    { type: "tool_call_delta", index: 1, arguments: "{}" },
    { type: "text_delta", text: "b" },
    { type: "tool_call_delta", index: 1, arguments: "[]" },
  ]);
});

test("malformed stream item is a CoreDefect", () => {
  const start = { type: "tool_call_start", index: 0, call_id: "call_a", name: "get_weather" };
  const cases: Readonly<Record<string, unknown>> = {
    unknown_type: [{ type: "tool_call_begin", index: 0 }],
    negative_index: [{ ...start, index: -1 }],
    fractional_index: [{ type: "tool_call_delta", index: 1.5, arguments: "{}" }],
    string_index: [{ type: "tool_call_end", index: "0" }],
    missing_name: [{ type: "tool_call_start", index: 0, call_id: "call_a" }],
    missing_text: [{ type: "text_delta" }],
    not_an_object: ["text"],
    not_an_array: { type: "text_delta", text: "hi" },
  };
  for (const [name, stream] of Object.entries(cases)) {
    assert.throws(() => docItems(stream), CoreDefect, name);
  }
  assert.deepEqual(docItems([start, { type: "tool_call_end", index: 0 }]), [
    { type: "tool_call_start", index: 0, callId: "call_a", name: "get_weather" },
    { type: "tool_call_end", index: 0 },
  ]);
});

test("responses stream events equal body", async (t) => {
  const streamedStore = new InMemoryStore();
  const bodyStore = new InMemoryStore();
  const streamed = await fake(t, { replies: toolCallReplies("openai-responses") });
  const body = await fake(t, {
    replies: [sseTwin("openai-responses-stream-tool-calls"), sseTwin("openai-responses-stream-text")],
  });

  const events = await collect(
    streamingAgent(RESPONSES_MODEL, streamed.url, { store: streamedStore }).streamEvents("Weather?", { runId: RUN_ID }),
  );
  const result = await streamingAgent(RESPONSES_MODEL, body.url, { store: bodyStore }).run("Weather?", { runId: RUN_ID });

  assert.deepEqual(await journal(streamedStore, RUN_ID), await journal(bodyStore, RUN_ID));
  assert.deepEqual(
    streamedCalls(events).map(({ callId, name, arguments: args }) => [callId, name, args]),
    [
      ["call_a", "get_weather", OSLO_ARGUMENTS],
      ["call_b", "get_weather", ROME_ARGUMENTS],
    ],
  );
  const stepEnd = events.findIndex((event) => event.type === "step_end");
  assert.equal(joinedText(events.slice(0, stepEnd)), "Checking both.");
  assert.ok(!JSON.stringify(events).includes("enc-rs_s2"));
  assert.deepEqual(doneOf(events).result, result);
});

test("streamEvents bounded with slow reader", async (t) => {
  const pieces = Array<string>(STALLED_PIECES).fill("w");
  const server = await fake(t, {
    replies: [streamReply(chatToolCallStream("note", ['{"note":"', ...pieces, '"}']), 1), sseReply("openai-stream-text")],
  });
  const stream = streamingAgent(CHAT_MODEL, server.url, { tools: [note], timeoutS: STALLED_TIMEOUT_S }).streamEvents("Note it.", {
    runId: RUN_ID,
  });

  const first = await stream.next();
  assert.ok(first.done !== true);
  await sleep(STALL_PAST_TIMEOUT_MS);
  const events = [first.value, ...(await collect(stream))];

  const deltas = events.filter((event) => event.type === "tool_call_delta");
  assert.ok(deltas.length <= STREAM_QUEUE_EVENTS + 1, `${deltas.length} tool call deltas`);
  assert.deepEqual(
    streamedCalls(events).map((call) => call.arguments),
    [JSON.stringify({ note: pieces.join("") })],
  );
  assert.equal(doneOf(events).result.status, "completed");
});

type Turn = (streamed: boolean) => FakeReply;

type ChatRequest = { readonly messages: readonly { readonly role: string; readonly content: unknown }[]; readonly stream?: unknown };

function textTurn(text: string): Turn {
  return (streamed) =>
    streamed
      ? streamReply([chatChunk({ role: "assistant", content: "" }, null), chatChunk({ content: text }, null), chatChunk({}, "stop"), SSE_DONE])
      : openaiReply({ text });
}

function chatCallsStream(calls: readonly Call[]): SseFixtureEvent[] {
  return [
    ...calls.flatMap((call, index) => [
      chatChunk({ tool_calls: [{ index, id: `call_${call.name}_${index}`, type: "function", function: { name: call.name, arguments: "" } }] }, null),
      chatChunk({ tool_calls: [{ index, function: { arguments: JSON.stringify(call.arguments) } }] }, null),
    ]),
    chatChunk({}, "tool_calls"),
    SSE_DONE,
  ];
}

function callsTurn(...calls: readonly Call[]): Turn {
  return (streamed) => (streamed ? streamReply(chatCallsStream(calls)) : openaiReply({ calls }));
}

function cutOnce(turn: Turn, cutAfterEvents: number): Turn {
  let cut = false;
  return (streamed) => {
    const reply = turn(streamed);
    if (cut) {
      return reply;
    }
    cut = true;
    return { ...reply, cutAfterEvents };
  };
}

function agentOf(body: JsonObject): string {
  return String((body as ChatRequest).messages[0].content);
}

function byAgent(turns: Readonly<Record<string, readonly Turn[]>>): (request: unknown) => FakeReply {
  return (request) => {
    const { messages, stream } = request as ChatRequest;
    const agent = agentOf(request as JsonObject);
    const answered = messages.filter((message) => message.role === "assistant").length;
    const turn = turns[agent]?.[answered];
    assert.ok(turn !== undefined, `${agent} has no turn ${answered}`);
    return turn(stream === true);
  };
}

function asking(...inputs: readonly string[]): (agent: string) => Turn {
  return (agent) => callsTurn(...inputs.map((input) => ({ name: `ask_${agent}`, arguments: { input } })));
}

function member(name: string, baseUrl: string, store: InMemoryStore, options: Partial<AgentOptions> = {}): Agent {
  return new Agent({ name, instructions: name, model: CHAT_MODEL, store, providers: providersAt(baseUrl), ...options });
}

function parentOf(
  name: string,
  child: Agent,
  childName: string,
  baseUrl: string,
  store: InMemoryStore,
  options: Partial<AgentOptions> = {},
): Agent {
  const askTool = `ask_${childName}`;
  return member(name, baseUrl, store, {
    tools: [child.asTool({ name: askTool, description: `Ask ${childName}` })],
    permissions: { allow: [{ tool: askTool }] },
    ...options,
  });
}

function childEvents(events: readonly RunEvent[]): ChildEvent[] {
  return events.filter((event) => event.type === "child");
}

function eventsOfRun(events: readonly RunEvent[], runId: string): ChildStreamEvent[] {
  return childEvents(events)
    .filter((event) => event.runId === runId)
    .map((event) => event.event);
}

function runIdsOf(events: readonly RunEvent[]): string[] {
  return [...new Set(childEvents(events).map((event) => event.runId))];
}

function rootEvents(events: readonly RunEvent[]): RunEvent[] {
  return events.filter((event) => event.type !== "child");
}

async function startedChildren(store: InMemoryStore, runId: string): Promise<string[]> {
  return (await journal(store, runId)).filter((entry) => entry.type === "child_started").map((entry) => String(entry.run_id));
}

function bodiesOf(requests: readonly RecordedRequest[], agent: string): JsonObject[] {
  return requests.map(requestBody).filter((body) => agentOf(body) === agent);
}

async function oneChildTree(t: TestContext) {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [asking("go")(CHILD_AGENT), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [textTurn(CHILD_ANSWER)],
    }),
  });
  const root = parentOf(ROOT_AGENT, member(CHILD_AGENT, server.url, store), CHILD_AGENT, server.url, store);
  return { store, server, root };
}

test("children off keeps today's stream", async (t) => {
  const { server, root } = await oneChildTree(t);

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID }));

  assert.deepEqual(childEvents(events), []);
  const childBodies = bodiesOf(server.requests, CHILD_AGENT);
  assert.equal(childBodies.length, 1);
  assert.ok(childBodies.every((body) => !("stream" in body)));
  assert.equal(doneOf(events).result.output, ROOT_ANSWER);
});

test("children on wraps child events", async (t) => {
  const { store, root } = await oneChildTree(t);

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const [childRun] = await startedChildren(store, RUN_ID);
  assert.deepEqual(runIdsOf(events), [childRun]);
  assert.ok(childEvents(events).every((event) => event.path.length === 1 && event.path[0] === CHILD_AGENT));
  assert.equal(joinedText(eventsOfRun(events, childRun)), CHILD_ANSWER);
  assert.equal(joinedText(rootEvents(events)), ROOT_ANSWER);
  assert.deepEqual(streamedCalls(rootEvents(events)).map((call) => call.name), [`ask_${CHILD_AGENT}`]);
  assert.deepEqual(eventTypes(events).filter((type) => type === "done"), ["done"]);
  assert.equal(doneOf(events).result.output, ROOT_ANSWER);
});

test("child events mask a root secret", async (t) => {
  const [secret] = SECRET_FORMS.plain;
  const split = Math.floor(secret.length / 2);
  const leakingNote: Turn = () => streamReply(chatToolCallStream("note", ['{"note":"', secret.slice(0, split), secret.slice(split), '"}']));
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [asking("go")(CHILD_AGENT), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [leakingNote, textTurn(CHILD_ANSWER)],
    }),
  });
  const child = member(CHILD_AGENT, server.url, store, { tools: [note] });
  const root = parentOf(ROOT_AGENT, child, CHILD_AGENT, server.url, store, { secrets: { tool_secret: secret } });

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const [childRun] = await startedChildren(store, RUN_ID);
  const [call] = streamedCalls(eventsOfRun(events, childRun));
  assert.match((JSON.parse(call.arguments) as { note: string }).note, MASKED);
  assert.ok(!JSON.stringify(childEvents(events)).includes(secret));
});

test("grandchild path has two names", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [asking("go")(CHILD_AGENT), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [asking("deeper")(GRANDCHILD_AGENT), textTurn(CHILD_ANSWER)],
      [GRANDCHILD_AGENT]: [textTurn(GRANDCHILD_ANSWER)],
    }),
  });
  const child = parentOf(CHILD_AGENT, member(GRANDCHILD_AGENT, server.url, store), GRANDCHILD_AGENT, server.url, store);
  const root = parentOf(ROOT_AGENT, child, CHILD_AGENT, server.url, store);

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const [childRun] = await startedChildren(store, RUN_ID);
  const [grandchildRun] = await startedChildren(store, childRun);
  const pathOf = new Map(childEvents(events).map((event) => [event.runId, event.path]));
  assert.deepEqual(Object.fromEntries(pathOf), {
    [childRun]: [CHILD_AGENT],
    [grandchildRun]: [CHILD_AGENT, GRANDCHILD_AGENT],
  });
  assert.equal(joinedText(eventsOfRun(events, grandchildRun)), GRANDCHILD_ANSWER);
  assert.equal(joinedText(eventsOfRun(events, childRun)), CHILD_ANSWER);
  assert.equal(doneOf(events).result.output, ROOT_ANSWER);
});

async function twoNotingChildren(t: TestContext, childTurn: Turn) {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [asking("first", "second")(CHILD_AGENT), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [childTurn, textTurn(CHILD_ANSWER)],
    }),
  });
  const child = member(CHILD_AGENT, server.url, store, { tools: [note], models: { [CHAT_MODEL]: { timeoutS: STALLED_TIMEOUT_S } } });
  return { store, root: parentOf(ROOT_AGENT, child, CHILD_AGENT, server.url, store) };
}

const NOTE_CALL: Call = { name: "note", arguments: { note: "kept" } };

test("parallel children told apart by runId", async (t) => {
  const { store, root } = await twoNotingChildren(t, callsTurn(NOTE_CALL));

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const started = await startedChildren(store, RUN_ID);
  assert.equal(started.length, 2);
  assert.deepEqual(new Set(runIdsOf(events)), new Set(started));
  for (const runId of started) {
    assert.deepEqual(
      streamedCalls(eventsOfRun(events, runId)).map(({ index, name, arguments: args }) => [index, name, args]),
      [[0, "note", JSON.stringify(NOTE_CALL.arguments)]],
    );
    assert.equal(joinedText(eventsOfRun(events, runId)), CHILD_ANSWER);
  }
  assert.equal(doneOf(events).result.status, "completed");
});

test("child restart voids only that child", async (t) => {
  const { store, root } = await twoNotingChildren(t, cutOnce(callsTurn(NOTE_CALL), CUT_AFTER_CHILD_CALL_DELTA));

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const restarts = (runEvents: readonly RunEvent[]) => runEvents.filter((event) => event.type === "restart");
  assert.deepEqual(restarts(rootEvents(events)), []);
  const started = await startedChildren(store, RUN_ID);
  const [restarted, untouched] = started.toSorted((a, b) => restarts(eventsOfRun(events, b)).length - restarts(eventsOfRun(events, a)).length);
  assert.deepEqual(restarts(eventsOfRun(events, restarted)), [{ type: "restart", reason: "retry" }]);
  assert.deepEqual(restarts(eventsOfRun(events, untouched)), []);
  const afterRestart = eventsOfRun(events, restarted).slice(eventsOfRun(events, restarted).findIndex((event) => event.type === "restart") + 1);
  assert.deepEqual(streamedCalls(afterRestart).map((call) => call.arguments), [JSON.stringify(NOTE_CALL.arguments)]);
  assert.equal(doneOf(events).result.status, "completed");
});

test("child deltas never merged across runs", async () => {
  const cancel = new AbortController().signal;
  const deadline = new Countdown(60_000, "deadline");
  const pauses = new StreamPauses(deadline, new Countdown(0, "pause budget"));
  await pauses.wait(new Promise(() => {}), cancel);
  deadline.stop();
  const queue = new StreamQueue(1);
  const delta = (text: string): ChildStreamEvent => ({ type: "tool_call_delta", index: 0, arguments: text });
  const ofRun = (runId: string, text: string): ChildEvent => ({ type: "child", path: [CHILD_AGENT], runId, event: delta(text) });
  const overflowing: readonly RunEvent[] = [delta("r1"), ofRun("run-a", "a1"), ofRun("run-b", "b1"), ofRun("run-a", "a2"), delta("r2")];
  for (const event of overflowing) {
    await queue.put(event, cancel, pauses);
  }

  assert.deepEqual(await drainedEvents(queue), [delta("r1r2"), ofRun("run-a", "a1a2"), ofRun("run-b", "b1")]);
});

test("children share the root queue", async (t) => {
  const pieces = Array<string>(STALLED_PIECES).fill("w");
  const streamedNote: Turn = () => streamReply(chatToolCallStream("note", ['{"note":"', ...pieces, '"}']), 1);
  const { store, root } = await twoNotingChildren(t, streamedNote);
  const stream = root.streamEvents("Go.", { runId: RUN_ID, children: true });

  const head: RunEvent[] = [];
  while (head.at(-1)?.type !== "child") {
    const next = await stream.next();
    assert.ok(next.done !== true);
    head.push(next.value);
  }
  await sleep(STALL_PAST_TIMEOUT_MS);
  const events = [...head, ...(await collect(stream))];

  const started = await startedChildren(store, RUN_ID);
  const childDeltas = childEvents(events).filter((event) => event.event.type === "tool_call_delta");
  assert.ok(childDeltas.length <= STREAM_QUEUE_EVENTS + started.length, `${childDeltas.length} child tool call deltas`);
  for (const runId of started) {
    assert.deepEqual(
      streamedCalls(eventsOfRun(events, runId)).map((call) => call.arguments),
      [JSON.stringify({ note: pieces.join("") })],
    );
  }
  assert.equal(doneOf(events).result.status, "completed");
});

test("stream of a tree unchanged", async (t) => {
  const { server, root } = await oneChildTree(t);

  const events = await collect(root.stream("Go.", { runId: RUN_ID }));

  assert.ok(events.every((event) => STREAM_TYPES.has(event.type)), eventTypes(events).join(", "));
  assert.equal(joinedText(events), ROOT_ANSWER);
  assert.ok(bodiesOf(server.requests, CHILD_AGENT).every((body) => !("stream" in body)));
  assert.equal(doneOf(events).result.output, ROOT_ANSWER);
});

const FIRST_STEP_TEXT = "First step. ";
const HANDOFF_TOOL = `handoff__${CHILD_AGENT}`;

function textAndCallsTurn(text: string, ...calls: readonly Call[]): Turn {
  return (streamed) =>
    streamed ? streamReply([chatChunk({ role: "assistant", content: text }, null), ...chatCallsStream(calls)]) : openaiReply({ text, calls });
}

function textsAroundStepEnd(events: readonly RunEvent[]): [string, string] {
  const stepEnds = events.flatMap((event, index) => (event.type === "step_end" ? [index] : []));
  assert.equal(stepEnds.length, 1, eventTypes(events).join(", "));
  const [stepEnd] = stepEnds;
  return [joinedText(events.slice(0, stepEnd)), joinedText(events.slice(stepEnd))];
}

async function steppingRoot(t: TestContext): Promise<Agent> {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [textAndCallsTurn(FIRST_STEP_TEXT, { name: `ask_${CHILD_AGENT}`, arguments: { input: "go" } }), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [textTurn(CHILD_ANSWER)],
    }),
  });
  return parentOf(ROOT_AGENT, member(CHILD_AGENT, server.url, store), CHILD_AGENT, server.url, store);
}

test("agent tool reply ends its step", async (t) => {
  const streamed = await collect((await steppingRoot(t)).stream("Go.", { runId: RUN_ID }));
  const evented = await collect((await steppingRoot(t)).streamEvents("Go.", { runId: RUN_ID }));

  for (const events of [streamed, evented]) {
    assert.deepEqual(textsAroundStepEnd(events), [FIRST_STEP_TEXT, doneOf(events).result.output]);
  }
});

test("child agent tool reply ends its step", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [asking("go")(CHILD_AGENT), textTurn(ROOT_ANSWER)],
      [CHILD_AGENT]: [textAndCallsTurn(FIRST_STEP_TEXT, { name: `ask_${GRANDCHILD_AGENT}`, arguments: { input: "deeper" } }), textTurn(CHILD_ANSWER)],
      [GRANDCHILD_AGENT]: [textTurn(GRANDCHILD_ANSWER)],
    }),
  });
  const child = parentOf(CHILD_AGENT, member(GRANDCHILD_AGENT, server.url, store), GRANDCHILD_AGENT, server.url, store);
  const root = parentOf(ROOT_AGENT, child, CHILD_AGENT, server.url, store);

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  const [childRun] = await startedChildren(store, RUN_ID);
  assert.deepEqual(textsAroundStepEnd(eventsOfRun(events, childRun)), [FIRST_STEP_TEXT, CHILD_ANSWER]);
});

test("handoff reply ends its step before child events", async (t) => {
  const store = new InMemoryStore();
  const server = await fake(t, {
    respond: byAgent({
      [ROOT_AGENT]: [textAndCallsTurn(FIRST_STEP_TEXT, { name: HANDOFF_TOOL, arguments: {} })],
      [CHILD_AGENT]: [textTurn(CHILD_ANSWER)],
    }),
  });
  const root = member(ROOT_AGENT, server.url, store, {
    handoffs: [member(CHILD_AGENT, server.url, store)],
    permissions: { allow: [{ tool: HANDOFF_TOOL }] },
  });

  const events = await collect(root.streamEvents("Go.", { runId: RUN_ID, children: true }));

  assert.deepEqual(textsAroundStepEnd(rootEvents(events)), [FIRST_STEP_TEXT, ""]);
  assert.ok(eventTypes(events).indexOf("step_end") < eventTypes(events).indexOf("child"), eventTypes(events).join(", "));
  assert.equal(doneOf(events).result.status, "completed");
});
