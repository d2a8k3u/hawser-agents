import { AgentMismatch, JournalError } from "./errors.ts";
import type { Wiring } from "./tree-wiring.ts";

const MODEL_RESPONDED = "model_responded";

type JournaledAgent = {
  readonly name?: unknown;
  readonly tools?: unknown;
  readonly mcp_servers?: unknown;
  readonly memory?: { readonly name?: unknown } | null;
};

type JournaledTool = { readonly name?: unknown; readonly mcp?: unknown } | null;

type JournaledStart = JournaledAgent & { readonly agent?: JournaledAgent; readonly workflow?: unknown };

function journaledStart(runStarted: string): JournaledStart | null {
  try {
    return JSON.parse(runStarted) as JournaledStart | null;
  } catch (error) {
    if (error instanceof SyntaxError) {
      return null;
    }
    throw error;
  }
}

function journaledAgent(runStarted: string): JournaledAgent {
  return journaledStart(runStarted)?.agent ?? {};
}

function journaledNode(runStarted: string): JournaledAgent {
  const entry = journaledStart(runStarted);
  return entry?.workflow === undefined ? (entry?.agent ?? {}) : entry;
}

export function journaledAgentName(runId: string, entries: readonly string[]): string {
  const { name } = journaledAgent(entries[0] ?? "");
  if (typeof name !== "string") {
    throw new JournalError(`journal of run ${runId} names no agent`);
  }
  return name;
}

function declaredCodeToolNames({ tools }: JournaledAgent): readonly string[] {
  if (!Array.isArray(tools)) {
    return [];
  }
  return tools.flatMap((declared: JournaledTool) =>
    typeof declared?.name === "string" && declared.mcp === undefined ? [declared.name] : [],
  );
}

function declaredMcpServers({ mcp_servers: servers }: JournaledAgent): readonly string[] {
  return Array.isArray(servers) ? servers.filter((server): server is string => typeof server === "string") : [];
}

export function requireJournaledWiring(runId: string, entries: readonly string[], setup: Wiring): void {
  const agent = journaledNode(entries[0] ?? "");
  const missingTools = declaredCodeToolNames(agent).filter((name) => !setup.tools.has(name));
  if (missingTools.length > 0) {
    throw new AgentMismatch(`run ${runId} was started with tools this Agent lacks: ${missingTools.join(", ")}`);
  }
  const attached = new Set(setup.mcp.names);
  const missingServers = declaredMcpServers(agent).filter((server) => !attached.has(server));
  if (missingServers.length > 0) {
    throw new AgentMismatch(
      `run ${runId} was started with MCP servers this Agent lacks: ${missingServers.join(", ")}`,
    );
  }
  const memory = agent.memory?.name;
  if (typeof memory === "string" && setup.memory?.name !== memory) {
    throw new AgentMismatch(`run ${runId} was started with memory ${memory}, which this Agent lacks`);
  }
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function journaledRecord(entry: string): Readonly<Record<string, unknown>> | undefined {
  try {
    const parsed: unknown = JSON.parse(entry);
    return isRecord(parsed) ? parsed : undefined;
  } catch (error) {
    if (error instanceof SyntaxError) {
      return undefined;
    }
    throw error;
  }
}

function respondedToolCalls(entry: string): readonly (readonly [string, string])[] {
  const responded = entry.includes(MODEL_RESPONDED) ? journaledRecord(entry) : undefined;
  if (responded?.["type"] !== MODEL_RESPONDED || !isRecord(responded["response"])) {
    return [];
  }
  const content = responded["response"]["content"];
  if (!Array.isArray(content)) {
    return [];
  }
  return content.flatMap((part: unknown) =>
    isRecord(part) && part["type"] === "tool_call" && typeof part["id"] === "string" && typeof part["name"] === "string"
      ? [[part["id"], part["name"]] as const]
      : [],
  );
}

export function calledToolNames(entries: readonly string[]): ReadonlyMap<string, string> {
  return new Map(entries.flatMap(respondedToolCalls));
}
