import type { TestContext } from "node:test";

import type { JsonObject } from "../src/core.ts";
import { Providers, type Clock } from "../src/providers.ts";
import { DEFAULT_TENANT, type Store } from "../src/stores/store.ts";
import { startFakeProvider, type FakeOptions, type FakeProvider, type FakeReply, type RecordedRequest } from "./fake-provider.ts";

export const API_KEY = "sk-agent-test-key";
export const FIXED_NOW_MS = 1_765_362_000_000;
const MAX_RANDOM_U32 = 0xffff_ffff;
const PROVIDER_ENV_VARS = [
  "OPENAI_BASE_URL",
  "OPENAI_API_KEY",
  "ANTHROPIC_BASE_URL",
  "ANTHROPIC_API_KEY",
  "GEMINI_BASE_URL",
  "GEMINI_API_KEY",
];

export type Call = { readonly name: string; readonly arguments: JsonObject };

export type ReplyUsage = { readonly input: number; readonly output: number };

export type RecordingClock = Clock & { readonly sleeps: number[] };

export async function fake(t: TestContext, options: FakeOptions): Promise<FakeProvider> {
  const provider = await startFakeProvider(options);
  t.after(() => provider.close());
  return provider;
}

export function withoutProviderEnv(t: TestContext): void {
  const saved = PROVIDER_ENV_VARS.map((name) => [name, process.env[name]] as const);
  for (const name of PROVIDER_ENV_VARS) {
    delete process.env[name];
  }
  t.after(() => {
    for (const [name, value] of saved) {
      if (value === undefined) {
        delete process.env[name];
      } else {
        process.env[name] = value;
      }
    }
  });
}

export function recordingClock(): RecordingClock {
  const sleeps: number[] = [];
  return {
    sleeps,
    nowMs: () => FIXED_NOW_MS,
    sleep: async (ms: number) => {
      sleeps.push(ms);
    },
    randomU32: () => MAX_RANDOM_U32,
  };
}

export function openaiAt(baseUrl: string, clock: Clock = recordingClock()): Providers {
  return new Providers({ openai: { baseUrl, apiKey: API_KEY }, clock });
}

export function anthropicAt(baseUrl: string): Providers {
  return new Providers({ anthropic: { baseUrl, apiKey: API_KEY }, clock: recordingClock() });
}

let nextCallId = 0;

export function openaiReply({
  text,
  calls = [],
  usage,
}: {
  readonly text?: string;
  readonly calls?: readonly Call[];
  readonly usage?: ReplyUsage;
}): FakeReply {
  const toolCalls = calls.map((call) => {
    nextCallId += 1;
    return {
      id: `call_test_${nextCallId}`,
      type: "function",
      function: { name: call.name, arguments: JSON.stringify(call.arguments) },
    };
  });
  const message = {
    role: "assistant",
    content: text ?? null,
    refusal: null,
    ...(toolCalls.length === 0 ? {} : { tool_calls: toolCalls }),
  };
  const reportedUsage =
    usage === undefined
      ? {}
      : {
          usage: {
            prompt_tokens: usage.input,
            completion_tokens: usage.output,
            total_tokens: usage.input + usage.output,
          },
        };
  return {
    body: JSON.stringify({
      id: "chatcmpl-agent-test",
      object: "chat.completion",
      created: 0,
      model: "gpt-5.5",
      choices: [
        { index: 0, message, logprobs: null, finish_reason: toolCalls.length === 0 ? "stop" : "tool_calls" },
      ],
      ...reportedUsage,
    }),
  };
}

export type GeminiCall = Call & { readonly id: string };

function geminiReply(parts: readonly JsonObject[], usage: ReplyUsage | undefined): FakeReply {
  const reportedUsage =
    usage === undefined
      ? {}
      : { usageMetadata: { promptTokenCount: usage.input, candidatesTokenCount: usage.output } };
  return {
    body: JSON.stringify({
      candidates: [{ content: { parts, role: "model" }, finishReason: "STOP", index: 0 }],
      ...reportedUsage,
    }),
  };
}

export function geminiText(text: string, usage: ReplyUsage | undefined): FakeReply {
  return geminiReply([{ text }], usage);
}

export function geminiCalls(calls: readonly GeminiCall[], usage: ReplyUsage | undefined): FakeReply {
  return geminiReply(
    calls.map(({ id, name, arguments: args }) => ({ functionCall: { id, name, args } })),
    usage,
  );
}

export async function collect<T>(items: AsyncIterable<T>): Promise<T[]> {
  const collected: T[] = [];
  for await (const item of items) {
    collected.push(item);
  }
  return collected;
}

export function requestBody(request: RecordedRequest): JsonObject {
  return JSON.parse(request.body) as JsonObject;
}

export function openaiToolContents(request: RecordedRequest): string[] {
  const messages = requestBody(request).messages as readonly { role: string; content: string }[];
  return messages.filter((message) => message.role === "tool").map((message) => message.content);
}

export function entriesOfType(entries: readonly JsonObject[], type: string): JsonObject[] {
  return entries.filter((entry) => entry.type === type);
}

export async function journal(store: Store, runId: string): Promise<JsonObject[]> {
  const loaded = await store.load(DEFAULT_TENANT, runId);
  if (loaded === undefined) {
    throw new Error(`run ${runId} has no journal`);
  }
  return loaded.entries.map((entry) => JSON.parse(entry) as JsonObject);
}

export async function entryTypes(store: Store, runId: string): Promise<string[]> {
  return (await journal(store, runId)).map((entry) => String(entry.type));
}
