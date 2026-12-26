import { untilAborted } from "./cancel.ts";
import type { StreamPauses } from "./deadline.ts";
import type { CoreEvent, Doc } from "./core.ts";
import { CoreDefect } from "./errors.ts";
import type { RunResult } from "./result.ts";

export const MAX_STREAM_BATCH_EVENTS = 256;
export const MAX_STREAM_BATCH_BYTES = 1024 * 1024;
export const MAX_SSE_EVENT_BYTES = MAX_STREAM_BATCH_BYTES;

export type TextDelta = { readonly type: "text_delta"; readonly text: string };
export type Restart = { readonly type: "restart"; readonly reason: "retry" | "fallback" };
export type StepEnd = { readonly type: "step_end" };
export type Done = { readonly type: "done"; readonly result: RunResult };
export type StreamEvent = TextDelta | Restart | StepEnd | Done;
export type ToolCallStart = {
  readonly type: "tool_call_start";
  readonly index: number;
  readonly callId: string;
  readonly name: string;
};
export type ToolCallDelta = { readonly type: "tool_call_delta"; readonly index: number; readonly arguments: string };
export type ToolCallEnd = { readonly type: "tool_call_end"; readonly index: number };
export type ChildStreamEvent = TextDelta | ToolCallStart | ToolCallDelta | ToolCallEnd | StepEnd | Restart;
export type ChildEvent = {
  readonly type: "child";
  readonly path: readonly string[];
  readonly runId: string;
  readonly event: ChildStreamEvent;
};
export type RunEvent = ChildStreamEvent | Done | ChildEvent;
export type ChildSink = (event: ChildEvent, pauses?: StreamPauses) => Promise<void>;
export type StreamItem = TextDelta | ToolCallStart | ToolCallDelta | ToolCallEnd;

export type SseEvent = { readonly event: string; readonly data: string };

const DEFAULT_SSE_EVENT = "message";
const CR = 0x0d;
const LF = 0x0a;
const COMMENT_PREFIX = ":";
const FIELD_SEPARATOR = ":";
const VALUE_PADDING = " ";
const MODEL_CALLED = "model_called";
const MODEL_FAILED = "model_failed";
const MODEL_RESPONDED = "model_responded";
const STEP_END_EVENTS: ReadonlySet<string> = new Set(["tool_called", "child_started", "approval_requested", "tool_denied", MODEL_CALLED]);
const STEP_END: StepEnd = Object.freeze({ type: "step_end" });

export class SseTooLarge extends Error {
  static {
    this.prototype.name = "SseTooLarge";
  }
}

function restartAttempt(event: CoreEvent): number {
  if (event.attempt === undefined) {
    throw new CoreDefect(`core event ${event.type} at seq ${event.seq} has no attempt`);
  }
  return event.attempt;
}

type ItemFields = Readonly<Record<string, unknown>>;

function itemDefect(position: number, problem: string): CoreDefect {
  return new CoreDefect(`core stream item ${position} ${problem}`);
}

function itemString(fields: ItemFields, field: string, position: number): string {
  const value = fields[field];
  if (typeof value !== "string") {
    throw itemDefect(position, `has no string ${field}`);
  }
  return value;
}

function itemIndex(fields: ItemFields, position: number): number {
  const { index } = fields;
  if (typeof index !== "number" || !Number.isSafeInteger(index) || index < 0) {
    throw itemDefect(position, "has no non-negative integer index");
  }
  return index;
}

function streamItem(item: unknown, position: number): StreamItem {
  if (typeof item !== "object" || item === null || Array.isArray(item)) {
    throw itemDefect(position, "is not an object");
  }
  const fields = item as ItemFields;
  switch (fields.type) {
    case "text_delta":
      return { type: "text_delta", text: itemString(fields, "text", position) };
    case "tool_call_start":
      return {
        type: "tool_call_start",
        index: itemIndex(fields, position),
        callId: itemString(fields, "call_id", position),
        name: itemString(fields, "name", position),
      };
    case "tool_call_delta":
      return {
        type: "tool_call_delta",
        index: itemIndex(fields, position),
        arguments: itemString(fields, "arguments", position),
      };
    case "tool_call_end":
      return { type: "tool_call_end", index: itemIndex(fields, position) };
    default:
      throw itemDefect(position, "has an unknown type");
  }
}

export function docItems(stream: unknown): StreamItem[] {
  if (stream === undefined) {
    return [];
  }
  if (!Array.isArray(stream)) {
    throw new CoreDefect("core doc stream is not an array");
  }
  return stream.map(streamItem);
}

export function docText(stream: unknown): string {
  return docItems(stream)
    .map((item) => (item.type === "text_delta" ? item.text : ""))
    .join("");
}

export function docStreamEvents(delta: string | undefined, events: readonly CoreEvent[]): StreamEvent[] {
  const text: TextDelta[] = delta ? [{ type: "text_delta", text: delta }] : [];
  return [...text, ...boundaryEvents(events)];
}

export function docRunEvents({ stream, events = [] }: Doc): ChildStreamEvent[] {
  return [...docItems(stream), ...boundaryEvents(events)];
}

function boundaryEvents(events: readonly CoreEvent[]): (Restart | StepEnd)[] {
  const streamEvents: (Restart | StepEnd)[] = [];
  let failed = false;
  let responded = false;
  for (const event of events) {
    if (event.type === MODEL_FAILED) {
      failed = true;
    } else if (event.type === MODEL_CALLED && failed) {
      streamEvents.push({ type: "restart", reason: restartAttempt(event) > 0 ? "retry" : "fallback" });
      failed = false;
    } else if (event.type === MODEL_RESPONDED) {
      responded = true;
    } else if (responded && STEP_END_EVENTS.has(event.type)) {
      streamEvents.push(STEP_END);
      responded = false;
    }
  }
  return streamEvents;
}

function lineBreakAt(bytes: Uint8Array, start: number): number {
  for (let index = start; index < bytes.length; index += 1) {
    if (bytes[index] === LF || bytes[index] === CR) {
      return index;
    }
  }
  return -1;
}

export class SseFramer {
  readonly #decoder = new TextDecoder("utf-8", { ignoreBOM: true });
  #pending: Uint8Array[] = [];
  #pendingBytes = 0;
  #afterCr = false;
  #event = "";
  #data: string[] = [];
  #eventBytes = 0;

  feed(chunk: Uint8Array): SseEvent[] {
    const events: SseEvent[] = [];
    let start = 0;
    if (this.#afterCr && chunk.length > 0) {
      this.#afterCr = false;
      if (chunk[0] === LF) {
        start = 1;
      }
    }
    for (;;) {
      const end = lineBreakAt(chunk, start);
      if (end < 0) {
        break;
      }
      const event = this.#line(this.#completeLine(chunk.subarray(start, end)));
      if (event !== undefined) {
        events.push(event);
      }
      start = end + 1;
      if (chunk[end] === CR) {
        if (start === chunk.length) {
          this.#afterCr = true;
        } else if (chunk[start] === LF) {
          start += 1;
        }
      }
    }
    if (start < chunk.length) {
      this.#pending.push(chunk.subarray(start));
      this.#pendingBytes += chunk.length - start;
    }
    if (this.#eventBytes + this.#pendingBytes > MAX_SSE_EVENT_BYTES) {
      throw new SseTooLarge(`SSE event over ${MAX_SSE_EVENT_BYTES} bytes`);
    }
    return events;
  }

  #completeLine(tail: Uint8Array): Uint8Array {
    if (this.#pending.length === 0) {
      return tail;
    }
    const line = Buffer.concat([...this.#pending, tail]);
    this.#pending = [];
    this.#pendingBytes = 0;
    return line;
  }

  #line(line: Uint8Array): SseEvent | undefined {
    if (line.length === 0) {
      return this.#dispatch();
    }
    this.#eventBytes += line.length;
    const text = this.#decoder.decode(line);
    if (text.startsWith(COMMENT_PREFIX)) {
      return undefined;
    }
    const separator = text.indexOf(FIELD_SEPARATOR);
    const field = separator < 0 ? text : text.slice(0, separator);
    let value = separator < 0 ? "" : text.slice(separator + 1);
    if (value.startsWith(VALUE_PADDING)) {
      value = value.slice(VALUE_PADDING.length);
    }
    if (field === "event") {
      this.#event = value;
    } else if (field === "data") {
      this.#data.push(value);
    }
    return undefined;
  }

  #dispatch(): SseEvent | undefined {
    const event = this.#event || DEFAULT_SSE_EVENT;
    const data = this.#data;
    this.#event = "";
    this.#data = [];
    this.#eventBytes = 0;
    return data.length === 0 ? undefined : { event, data: data.join("\n") };
  }
}

type Failure = { readonly error: unknown };

function sameEmitter(queued: RunEvent, event: RunEvent): boolean {
  return queued.type === "child" ? event.type === "child" && queued.runId === event.runId : event.type !== "child";
}

function joined<E extends RunEvent>(tail: E | Done, event: E): E | undefined {
  if (tail.type === "child" && event.type === "child") {
    const inner = joined(tail.event, event.event);
    return inner === undefined ? undefined : { ...event, event: inner };
  }
  if (tail.type === "text_delta" && event.type === "text_delta") {
    return { ...event, text: tail.text + event.text };
  }
  if (tail.type === "tool_call_delta" && event.type === "tool_call_delta" && tail.index === event.index) {
    return { ...event, arguments: tail.arguments + event.arguments };
  }
  return undefined;
}

export class StreamQueue<E extends RunEvent = RunEvent> {
  readonly #capacity: number;
  readonly #events: (E | Done)[] = [];
  #taken = Promise.withResolvers<void>();
  #arrived = Promise.withResolvers<void>();
  #failure: Failure | undefined;

  constructor(capacity: number) {
    this.#capacity = capacity;
  }

  async put(event: E, signal: AbortSignal, pauses?: StreamPauses): Promise<void> {
    for (;;) {
      signal.throwIfAborted();
      if (this.#failure !== undefined) {
        throw this.#failure.error;
      }
      if (pauses === undefined ? this.#isRead() : this.#hasRoom()) {
        this.#events.push(event);
        break;
      }
      if (pauses === undefined) {
        await untilAborted(this.#taken.promise, signal);
      } else if (pauses.spent) {
        this.#overflow(event);
        break;
      } else {
        await pauses.wait(this.#taken.promise, signal);
      }
    }
    this.#arrived.resolve();
  }

  #isRead(): boolean {
    return this.#events.length === 0;
  }

  #hasRoom(): boolean {
    return this.#events.length < this.#capacity;
  }

  #overflow(event: E): void {
    const last = this.#events.findLastIndex((queued) => sameEmitter(queued, event));
    const merged = last < 0 ? undefined : joined(this.#events[last], event);
    if (merged === undefined) {
      this.#events.push(event);
    } else {
      this.#events[last] = merged;
    }
  }

  finish(done: Done): void {
    this.#events.push(done);
    this.#arrived.resolve();
  }

  fail(error: unknown): void {
    this.#failure ??= { error };
    this.#arrived.resolve();
    this.#taken.resolve();
  }

  async take(): Promise<E | Done> {
    for (;;) {
      const event = this.#events.shift();
      if (event !== undefined) {
        this.#taken.resolve();
        this.#taken = Promise.withResolvers();
        return event;
      }
      if (this.#failure !== undefined) {
        throw this.#failure.error;
      }
      this.#arrived = Promise.withResolvers();
      await this.#arrived.promise;
    }
  }
}

function eventBytes({ event, data }: SseEvent): number {
  return Buffer.byteLength(event) + Buffer.byteLength(data);
}

export function streamBatches(events: readonly SseEvent[]): SseEvent[][] {
  const batches: SseEvent[][] = [];
  let batch: SseEvent[] = [];
  let batchBytes = 0;
  for (const event of events) {
    const size = eventBytes(event);
    if (size > MAX_STREAM_BATCH_BYTES) {
      throw new SseTooLarge(`SSE event over ${MAX_STREAM_BATCH_BYTES} bytes`);
    }
    if (batch.length > 0 && (batch.length === MAX_STREAM_BATCH_EVENTS || batchBytes + size > MAX_STREAM_BATCH_BYTES)) {
      batches.push(batch);
      batch = [];
      batchBytes = 0;
    }
    batch.push(event);
    batchBytes += size;
  }
  if (batch.length > 0) {
    batches.push(batch);
  }
  return batches;
}
