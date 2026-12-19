import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { appendFileSync } from "node:fs";
import type { TestContext } from "node:test";

import type { Tracer } from "@opentelemetry/api";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
  type ReadableSpan,
  type SpanProcessor,
} from "@opentelemetry/sdk-trace-base";

import type { JsonObject } from "../src/core.ts";

const LOG_CHANNEL = "hawser-agents.log";

export type SpanCapture = { readonly tracer: Tracer; spans(): ReadableSpan[] };

export function spanCapture(): SpanCapture {
  const exporter = new InMemorySpanExporter();
  const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  return { tracer: provider.getTracer("hawser-agents-test"), spans: () => exporter.getFinishedSpans() };
}

export function spanText(span: ReadableSpan): string {
  return JSON.stringify([span.name, span.attributes, span.events, span.status]);
}

export function fileSpanProcessor(path: string): SpanProcessor {
  return {
    onStart: () => undefined,
    onEnd: (span: ReadableSpan) => appendFileSync(path, `${spanText(span)}\n`),
    forceFlush: async () => undefined,
    shutdown: async () => undefined,
  };
}

export function canaryHits(canary: string, sinks: Readonly<Record<string, readonly string[]>>): Record<string, number> {
  return Object.fromEntries(
    Object.entries(sinks).map(([sink, texts]) => [sink, texts.filter((text) => text.includes(canary)).length]),
  );
}

export function logCapture(t: TestContext): JsonObject[] {
  const messages: JsonObject[] = [];
  const listener = (message: unknown): void => {
    messages.push(message as JsonObject);
  };
  subscribe(LOG_CHANNEL, listener);
  t.after(() => unsubscribe(LOG_CHANNEL, listener));
  return messages;
}
