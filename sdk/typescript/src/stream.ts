import { untilAborted } from "./cancel.ts";
import type { StreamPauses } from "./deadline.ts";
import type { CoreEvent } from "./core.ts";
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
const STEP_END_EVENTS: ReadonlySet<string> = new Set(["tool_called", "approval_requested", "tool_denied", MODEL_CALLED]);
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

export function docStreamEvents(delta: string | undefined, events: readonly CoreEvent[]): StreamEvent[] {
  const streamEvents: StreamEvent[] = [];
  if (delta) {
    streamEvents.push({ type: "text_delta", text: delta });
  }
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

export class StreamQueue {
  readonly #capacity: number;
  readonly #events: StreamEvent[] = [];
  #taken = Promise.withResolvers<void>();
  #arrived = Promise.withResolvers<void>();
  #failure: Failure | undefined;

  constructor(capacity: number) {
    this.#capacity = capacity;
  }

  async put(event: StreamEvent, signal: AbortSignal, pauses?: StreamPauses): Promise<void> {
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

  #overflow(event: StreamEvent): void {
    const last = this.#events.length - 1;
    const tail = this.#events[last];
    if (event.type === "text_delta" && tail.type === "text_delta") {
      this.#events[last] = { type: "text_delta", text: tail.text + event.text };
      return;
    }
    this.#events.push(event);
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

  async take(): Promise<StreamEvent> {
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
