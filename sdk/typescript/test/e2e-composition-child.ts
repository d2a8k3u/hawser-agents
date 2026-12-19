import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

import type { Tracer } from "@opentelemetry/api";
import { BasicTracerProvider } from "@opentelemetry/sdk-trace-base";
import pg from "pg";

import { Agent } from "../src/agent.ts";
import { Memory, type MemoryPort } from "../src/memory.ts";
import type { Journal, Store } from "../src/stores/store.ts";
import { tool, type Tool, type ToolContext } from "../src/tool.ts";
import { Workflow } from "../src/workflow.ts";
import { deterministicProviders, openStore, park, required } from "./crash-child.ts";
import type { FakeReply } from "./fake-provider.ts";
import { fileSpanProcessor } from "./telemetry.ts";
import { postgresMemory } from "./tree-crash-child.ts";

export const TENANT = "a";
export const SECRET_NAME = "vault";
export const CANARY = "cnry-e2e-composition-4a7c91d0";
export const DESK_INPUT = "File today's weather report.";
export const FANOUT_INPUT = { oslo: "Oslo", bergen: "Bergen", tromso: "Tromso" };
export const MEMORY_QUERY = "weather report";
export const REPORT_CALL_ID = "call_report";
export const MEMORY_VECTOR = [1, 0, 0];

const SYSTEM_FILE = fileURLToPath(new URL("./e2e-composition-system.yaml", import.meta.url));
const MEMORY_NAME = "notes";
const FANOUT = "fanout";
const DESK_INSTRUCTIONS = "You run the desk.";
const CLERK_INSTRUCTIONS = "You file reports.";
const REPORTER_INSTRUCTIONS = "You report the weather in one city.";
const CLERK_CALL_ID = "call_clerk";
const WEATHER_CALL_ID = "call_weather";
const ROOT_SUSPENDED = "child_suspended";
const USAGE = { prompt_tokens: 10, completion_tokens: 5 };

type Message = { readonly role: string; readonly content: unknown; readonly tool_call_id?: string };

export type ScriptedCall = readonly [id: string, name: string, args: Readonly<Record<string, unknown>>];

function messagesOf(request: unknown): readonly Message[] {
  return (request as { readonly messages: readonly Message[] }).messages;
}

export function instructionsOf(request: unknown): string {
  const [first] = messagesOf(request);
  return first?.role === "system" ? String(first.content) : "";
}

export function toolResults(request: unknown): number {
  return messagesOf(request).filter((message) => message.role === "tool").length;
}

export function toolText(request: unknown, callId: string): string {
  const contents = messagesOf(request)
    .filter((message) => message.role === "tool" && message.tool_call_id === callId)
    .map((message) => String(message.content));
  if (contents.length !== 1) {
    throw new Error(`expected one tool result for ${callId}, got ${contents.length}`);
  }
  return contents[0];
}

function userText(request: unknown): string {
  return String(messagesOf(request).filter((message) => message.role === "user").at(-1)?.content);
}

function reply(message: Readonly<Record<string, unknown>>, finishReason: string): FakeReply {
  return {
    body: JSON.stringify({
      choices: [{ index: 0, message: { role: "assistant", ...message }, finish_reason: finishReason }],
      usage: USAGE,
    }),
  };
}

export function textReply(text: string): FakeReply {
  return reply({ content: text }, "stop");
}

export function callsReply(...calls: readonly ScriptedCall[]): FakeReply {
  const toolCalls = calls.map(([id, name, args]) => ({
    id,
    type: "function",
    function: { name, arguments: JSON.stringify(args) },
  }));
  return reply({ content: null, tool_calls: toolCalls }, "tool_calls");
}

function deskTurn(request: unknown): FakeReply {
  const turn = toolResults(request);
  if (turn === 0) {
    return callsReply([CLERK_CALL_ID, "clerk", { input: DESK_INPUT }]);
  }
  const filed = toolText(request, CLERK_CALL_ID);
  if (turn === 1) {
    return callsReply(["call_write", "memory_write", { items: [{ text: filed }] }]);
  }
  if (turn === 2) {
    return callsReply(["call_search", "memory_search", { query: MEMORY_QUERY }]);
  }
  return textReply(`Filed: ${filed}`);
}

function clerkTurn(request: unknown): FakeReply {
  if (toolResults(request) === 0) {
    return callsReply([REPORT_CALL_ID, "send_report", { summary: "sunny" }]);
  }
  return textReply(`Report sent: ${toolText(request, REPORT_CALL_ID)}`);
}

function reporterTurn(request: unknown): FakeReply {
  if (toolResults(request) === 0) {
    return callsReply([WEATHER_CALL_ID, "get_weather", { city: userText(request) }]);
  }
  return textReply(toolText(request, WEATHER_CALL_ID));
}

const TURNS: Readonly<Record<string, (request: unknown) => FakeReply>> = {
  [DESK_INSTRUCTIONS]: deskTurn,
  [CLERK_INSTRUCTIONS]: clerkTurn,
  [REPORTER_INSTRUCTIONS]: reporterTurn,
};

export function deskScript(request: unknown): FakeReply {
  return TURNS[instructionsOf(request)](request);
}

export async function constantEmbed(texts: readonly string[]): Promise<number[][]> {
  return texts.map(() => MEMORY_VECTOR);
}

function recordedTools(executionLog: string): Tool[] {
  const record = (ctx: ToolContext): void => appendFileSync(executionLog, `${process.pid} ${ctx.idempotencyKey}\n`);
  return [
    tool({
      name: "send_report",
      description: "File a report",
      requiresApproval: true,
      execute: async ({ summary }, ctx: ToolContext) => {
        record(ctx);
        return `${String(summary)} report filed with key ${CANARY}`;
      },
    }),
    tool({
      name: "get_weather",
      description: "Weather in a city",
      execute: async ({ city }, ctx: ToolContext) => {
        record(ctx);
        return `18 celsius in ${String(city)}`;
      },
    }),
  ];
}

export type System = { readonly desk: Agent; readonly fanout: Workflow; readonly memory: Memory };

export function loadSystem(
  store: Store,
  providerUrl: string,
  executionLog: string,
  port: MemoryPort,
  tracer?: Tracer,
): System {
  const memory = new Memory({ name: MEMORY_NAME, adapter: port, embed: constantEmbed });
  const options = {
    tools: recordedTools(executionLog),
    memories: [memory],
    store,
    providers: deterministicProviders(providerUrl),
    secrets: { [SECRET_NAME]: CANARY },
    tracer,
    captureContent: true,
  };
  return {
    desk: Agent.fromFile(SYSTEM_FILE, options),
    fanout: Workflow.fromFile(SYSTEM_FILE, { ...options, workflow: FANOUT }),
    memory,
  };
}

class ParkAfterRootSuspension implements Store {
  readonly #inner: Store;
  readonly #rootId: string;

  constructor(inner: Store, rootId: string) {
    this.#inner = inner;
    this.#rootId = rootId;
  }

  create(...args: Parameters<Store["create"]>): Promise<number> {
    return this.#inner.create(...args);
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    return this.#inner.load(...args);
  }

  claim(...args: Parameters<Store["claim"]>): Promise<number> {
    return this.#inner.claim(...args);
  }

  async append(...args: Parameters<Store["append"]>): Promise<void> {
    await this.#inner.append(...args);
    const [, runId, , , entries] = args;
    const types = entries.map((entry) => (JSON.parse(entry) as { readonly type: string }).type);
    if (runId === this.#rootId && types.includes(ROOT_SUSPENDED)) {
      park();
    }
  }
}

async function runUntilKilled(args: readonly string[]): Promise<void> {
  const { values } = parseArgs({
    args: [...args],
    options: {
      dsn: { type: "string" },
      "provider-url": { type: "string" },
      "execution-log": { type: "string" },
      "run-id": { type: "string" },
      spans: { type: "string" },
    },
  });
  const dsn = required(values.dsn, "--dsn");
  const runId = required(values["run-id"], "--run-id");
  const tracing = new BasicTracerProvider({ spanProcessors: [fileSpanProcessor(required(values.spans, "--spans"))] });
  const opened = openStore(`postgres:${dsn}`);
  const memoryPool = new pg.Pool({ connectionString: dsn });
  try {
    const system = loadSystem(
      new ParkAfterRootSuspension(opened.store, runId),
      required(values["provider-url"], "--provider-url"),
      required(values["execution-log"], "--execution-log"),
      await postgresMemory(memoryPool),
      tracing.getTracer("hawser-agents-e2e-composition"),
    );
    await system.desk.run(DESK_INPUT, { runId, tenant: TENANT });
  } finally {
    await opened.close();
    await memoryPool.end();
  }
}

if (import.meta.main) {
  await runUntilKilled(process.argv.slice(2));
}
