import { subscribe } from "node:diagnostics_channel";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

import type { Tracer } from "@opentelemetry/api";
import { BasicTracerProvider } from "@opentelemetry/sdk-trace-base";

import { Agent } from "../src/agent.ts";
import { McpHttp } from "../src/mcp.ts";
import { Providers, type Clock } from "../src/providers.ts";
import type { Done, StreamEvent } from "../src/stream.ts";
import type { Journal, Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { FIXED_NOW_MS } from "./agent-helpers.ts";
import { openStore, park, required } from "./crash-child.ts";
import { fileSpanProcessor } from "./telemetry.ts";

export type EventDoc = Exclude<StreamEvent, Done> | { readonly type: "done"; readonly status: string };

export const CANARY = "cnry-e2e-7f3b9d41";
export const SECRET_NAME = "canary";
export const LOOKUP_TOOL = "lookup";
export const TENANT = "a";
export const USER_INPUT = "Where is order 7?";

const AGENT_FILE = fileURLToPath(new URL("./e2e-agent.yaml", import.meta.url));
const API_KEY = "sk-e2e-provider-key";
const MCP_SERVER = "srv";
const LOG_CHANNEL = "hawser-agents.log";
const APPROVAL_ENTRY = "approval_requested";
const FIXED_RANDOM_U32 = 0;

const notes = tool({ name: "notes", description: "Keep a note", execute: async ({ text }) => text });

const fixedClock: Clock = {
  nowMs: () => FIXED_NOW_MS,
  sleep: async () => undefined,
  randomU32: () => FIXED_RANDOM_U32,
};

export function buildAgent(store: Store, providerUrl: string, mcpUrl: string, tracer?: Tracer): Agent {
  const config = { baseUrl: providerUrl, apiKey: API_KEY };
  return Agent.fromFile(AGENT_FILE, {
    tools: [notes],
    mcp: [McpHttp({ name: MCP_SERVER, url: mcpUrl, tools: { [LOOKUP_TOOL]: { requiresApproval: true } } })],
    store,
    providers: new Providers({ gemini: config, anthropic: config, clock: fixedClock }),
    secrets: { [SECRET_NAME]: CANARY },
    tracer,
    captureContent: true,
  });
}

export function eventDoc(event: StreamEvent): EventDoc {
  return event.type === "done" ? { type: "done", status: event.result.status } : event;
}

class ParkAfterSuspension implements Store {
  readonly #inner: Store;

  constructor(inner: Store) {
    this.#inner = inner;
  }

  async create(...args: Parameters<Store["create"]>): Promise<number> {
    const epoch = await this.#inner.create(...args);
    parkIfSuspended(args[2]);
    return epoch;
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    return this.#inner.load(...args);
  }

  claim(...args: Parameters<Store["claim"]>): Promise<number> {
    return this.#inner.claim(...args);
  }

  async append(...args: Parameters<Store["append"]>): Promise<void> {
    await this.#inner.append(...args);
    parkIfSuspended(args[4]);
  }
}

function parkIfSuspended(entries: readonly string[]): void {
  if (entries.some((entry) => (JSON.parse(entry) as { type: unknown }).type === APPROVAL_ENTRY)) {
    park();
  }
}

async function streamUntilKilled(args: readonly string[]): Promise<void> {
  const { values } = parseArgs({
    args: [...args],
    options: {
      dsn: { type: "string" },
      "provider-url": { type: "string" },
      "mcp-url": { type: "string" },
      "run-id": { type: "string" },
      events: { type: "string" },
      spans: { type: "string" },
      logs: { type: "string" },
    },
  });
  const logs = required(values.logs, "--logs");
  const events = required(values.events, "--events");
  subscribe(LOG_CHANNEL, (message) => appendFileSync(logs, `${JSON.stringify(message)}\n`));
  const tracing = new BasicTracerProvider({ spanProcessors: [fileSpanProcessor(required(values.spans, "--spans"))] });
  const opened = openStore(`postgres:${required(values.dsn, "--dsn")}`);
  const agent = buildAgent(
    new ParkAfterSuspension(opened.store),
    required(values["provider-url"], "--provider-url"),
    required(values["mcp-url"], "--mcp-url"),
    tracing.getTracer("hawser-agents-e2e"),
  );
  const runId = required(values["run-id"], "--run-id");
  try {
    for await (const event of agent.stream(USER_INPUT, { runId, tenant: TENANT })) {
      appendFileSync(events, `${JSON.stringify(eventDoc(event))}\n`);
    }
  } finally {
    await agent.close();
    await opened.close();
  }
}

if (import.meta.main) {
  await streamUntilKilled(process.argv.slice(2));
}
