import { trace, type Tracer } from "@opentelemetry/api";

import {
  loadAgentFile,
  type AgentFile,
  type AgentFileAgent,
  type AgentFileAsTool,
  type AgentFileBudgets,
  type AgentFileMemory,
} from "./agent-file.ts";
import type { ApprovalAuthorizer } from "./approvals.ts";
import type { Doc, JsonObject } from "./core.ts";
import { AgentFileError, CoreDefect } from "./errors.ts";
import { McpServers, type McpServer } from "./mcp.ts";
import { Memory } from "./memory.ts";
import { Providers, requireTimeoutS } from "./providers.ts";
import type { StreamPauses } from "./deadline.ts";
import type { RunResult } from "./result.ts";
import type { DocSink, RunControl } from "./run-loop.ts";
import { startRun } from "./runner.ts";
import { requireAuthorizer, requireOuterAuthorizer, type RunSetup } from "./tree-wiring.ts";
import { ownProviders, TreeRuns, type RunOptions } from "./runs.ts";
import { InMemoryStore } from "./stores/in-memory.ts";
import {
  docRunEvents,
  docStreamEvents,
  docText,
  StreamQueue,
  type Done,
  type RunEvent,
  type StreamEvent,
} from "./stream.ts";
import type { Store } from "./stores/store.ts";
import type { Tool } from "./tool.ts";
import { INVOKE_AGENT } from "./tracing.ts";

export type Budgets = { steps?: number; modelCalls?: number; toolCallsPerTool?: number; tokens?: number };

export type Retry = { maxRetries?: number; baseMs?: number; capMs?: number };

export type ModelSettings = { contextWindow?: number; maxOutputTokens?: number; timeoutS?: number };

export type Rule = { readonly tool: string; readonly args?: JsonObject };

export type Permissions = { readonly allow?: readonly Rule[]; readonly deny?: readonly Rule[] };

export type AgentToolOptions = {
  readonly name?: string;
  readonly description: string;
  readonly parameters?: JsonObject;
};

export class AgentTool {
  readonly agent: Agent;
  readonly name: string;
  readonly description: string;
  readonly parameters: JsonObject;

  constructor(agent: Agent, name: string, description: string, parameters: JsonObject) {
    this.agent = agent;
    this.name = name;
    this.description = description;
    this.parameters = parameters;
    Object.freeze(this);
  }
}

export type AgentOptions = {
  name: string;
  model: string;
  instructions?: string;
  tools?: readonly (Tool | AgentTool)[];
  handoffs?: readonly (Agent | string)[];
  memory?: Memory;
  maxChildren?: number;
  maxHops?: number;
  fallback?: readonly string[];
  store?: Store;
  providers?: Providers;
  budgets?: Budgets;
  retry?: Retry;
  models?: Readonly<Record<string, ModelSettings>>;
  trimMarginPct?: number;
  toolTimeoutS?: number;
  tracer?: Tracer;
  captureContent?: boolean;
  permissions?: Permissions;
  secrets?: Readonly<Record<string, string>>;
  mcp?: readonly McpServer[];
  approvalAuthorizer?: ApprovalAuthorizer;
};

type AgentFileHostOptions = Pick<
  AgentOptions,
  "secrets" | "tracer" | "captureContent" | "toolTimeoutS" | "approvalAuthorizer"
>;

export type AgentFileOptions = Pick<AgentOptions, "mcp" | "store" | "providers"> &
  AgentFileHostOptions & { tools?: readonly Tool[]; memories?: readonly Memory[] };

export type FileWiring = {
  readonly tools: readonly Tool[];
  readonly mcp: readonly McpServer[];
  readonly memories: readonly Memory[];
  readonly store: Store;
  readonly providers: Providers;
  readonly host: AgentFileHostOptions;
};

export type { RunOptions } from "./runs.ts";

type QueuePut<E extends RunEvent> = (event: E, pauses?: StreamPauses) => Promise<void>;

function textStreamEvents(doc: Doc): StreamEvent[] {
  return docStreamEvents(docText(doc.stream), doc.events ?? []);
}

function projected<E extends RunEvent>(project: (doc: Doc) => readonly E[], put: QueuePut<E>): DocSink {
  return async (doc, pauses) => {
    for (const event of project(doc)) {
      await put(event, pauses);
    }
  };
}

const DEFAULT_STEPS = 25;
const DEFAULT_MODEL_CALLS = 50;
const DEFAULT_TOOL_CALLS_PER_TOOL = 20;
const DEFAULT_MAX_RETRIES = 3;
const DEFAULT_RETRY_BASE_MS = 500;
const DEFAULT_RETRY_CAP_MS = 30_000;
const DEFAULT_TRIM_MARGIN_PCT = 15;
export const DEFAULT_TOOL_TIMEOUT_S = 60;
const MS_PER_S = 1000;
export const STREAM_QUEUE_EVENTS = 64;
export const TRACER_NAME = "hawser_agents";
const AS_TOOL_PARAMETERS: JsonObject = Object.freeze({
  type: "object",
  properties: { input: { type: "string" } },
  required: ["input"],
  additionalProperties: false,
});

export function budgetsDoc(budgets: Budgets): JsonObject {
  return {
    model_calls: budgets.modelCalls ?? DEFAULT_MODEL_CALLS,
    steps: budgets.steps ?? DEFAULT_STEPS,
    tool_calls_per_tool: budgets.toolCallsPerTool ?? DEFAULT_TOOL_CALLS_PER_TOOL,
    ...(budgets.tokens === undefined ? {} : { tokens: budgets.tokens }),
  };
}

function runtimeDoc(
  fallback: readonly string[],
  budgets: Budgets,
  retry: Retry,
  models: Readonly<Record<string, ModelSettings>>,
  trimMarginPct: number,
): JsonObject {
  const windowSettings = Object.entries(models).filter(
    ([, settings]) => settings.contextWindow !== undefined || settings.maxOutputTokens !== undefined,
  );
  return {
    budgets: budgetsDoc(budgets),
    fallback: [...fallback],
    models: Object.fromEntries(
      windowSettings.map(([model, settings]) => [
        model,
        {
          ...(settings.contextWindow === undefined ? {} : { context_window: settings.contextWindow }),
          ...(settings.maxOutputTokens === undefined ? {} : { max_output_tokens: settings.maxOutputTokens }),
        },
      ]),
    ),
    retry: {
      base_ms: retry.baseMs ?? DEFAULT_RETRY_BASE_MS,
      cap_ms: retry.capMs ?? DEFAULT_RETRY_CAP_MS,
      max_retries: retry.maxRetries ?? DEFAULT_MAX_RETRIES,
    },
    trim_margin_pct: trimMarginPct,
  };
}

export function toolDoc({ name, description, parameters, requiresApproval, redact, atMostOnce }: Tool): JsonObject {
  return {
    name,
    description,
    parameters,
    requires_approval: requiresApproval,
    ...(redact.length === 0 ? {} : { redact: [...redact] }),
    ...(atMostOnce ? { at_most_once: true } : {}),
  };
}

function isAgentTool(spec: Tool | AgentTool): spec is AgentTool {
  return spec instanceof AgentTool;
}

function isHostTool(spec: Tool | AgentTool): spec is Tool {
  return !isAgentTool(spec);
}

function compositionDoc(
  asTools: readonly AgentTool[],
  asToolAgents: readonly RunSetup[],
  handoffNames: readonly string[],
  memory: Memory | undefined,
): JsonObject {
  const asToolDocs = asTools.map(({ name, description, parameters }, index) => ({
    agent: asToolAgents[index].name,
    name,
    description,
    parameters,
  }));
  return {
    ...(asToolDocs.length === 0 ? {} : { as_tools: asToolDocs }),
    ...(handoffNames.length === 0 ? {} : { handoffs: handoffNames }),
    ...(memory === undefined ? {} : { memory: { name: memory.name, namespace: memory.namespace } }),
  };
}

function ruleDoc({ tool, args }: Rule): JsonObject {
  return args === undefined ? { tool } : { tool, args };
}

export function permissionsDoc({ allow = [], deny = [] }: Permissions): JsonObject {
  return { allow: allow.map(ruleDoc), deny: deny.map(ruleDoc) };
}

function modelTimeouts(models: Readonly<Record<string, ModelSettings>>): ReadonlyMap<string, number> {
  const timeouts = new Map<string, number>();
  for (const [model, settings] of Object.entries(models)) {
    if (settings.timeoutS !== undefined) {
      timeouts.set(model, requireTimeoutS(settings.timeoutS, `models.${model}.timeoutS`));
    }
  }
  return timeouts;
}

export function requireBoolean(value: boolean, field: string): boolean {
  if (typeof value !== "boolean") {
    throw new TypeError(`${field} must be a boolean`);
  }
  return value;
}

function isPlainObject(value: unknown): value is object {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function requirePlainSecrets(secrets: Readonly<Record<string, string>>): Readonly<Record<string, string>> {
  if (!isPlainObject(secrets)) {
    throw new TypeError("secrets must be a plain object of name to value");
  }
  return Object.freeze({ ...secrets });
}

export function toolTimeoutMs(toolTimeoutS: number): number {
  return Math.ceil(requireTimeoutS(toolTimeoutS, "toolTimeoutS") * MS_PER_S);
}

function boundTool(toolsByName: ReadonlyMap<string, Tool>, name: string): Tool {
  const bound = toolsByName.get(name);
  if (bound === undefined) {
    throw new CoreDefect(`core accepted an agent file tool the host did not pass: ${name}`);
  }
  return bound;
}

export function requireAgentReference(target: unknown, at: string): void {
  if (!(target instanceof Agent || typeof target === "string")) {
    throw new TypeError(`${at} must be an Agent or an agent name`);
  }
}

export function newRunId(): string {
  return crypto.randomUUID().replaceAll("-", "");
}

let setupOf!: (agent: Agent) => RunSetup;

export function agentSetup(agent: Agent): RunSetup {
  return setupOf(agent);
}

export class Agent extends TreeRuns {
  static {
    setupOf = (agent) => agent.#setup;
  }

  readonly #setup: RunSetup;

  constructor({
    name,
    model,
    instructions = "",
    tools = [],
    fallback = [],
    store = new InMemoryStore(),
    providers,
    budgets = {},
    retry = {},
    models = {},
    trimMarginPct = DEFAULT_TRIM_MARGIN_PCT,
    toolTimeoutS = DEFAULT_TOOL_TIMEOUT_S,
    tracer = trace.getTracer(TRACER_NAME),
    captureContent = false,
    permissions,
    secrets = {},
    mcp = [],
    handoffs = [],
    memory,
    maxChildren,
    maxHops,
    approvalAuthorizer,
  }: AgentOptions) {
    handoffs.forEach((target, index) => requireAgentReference(target, `handoffs[${index}]`));
    const hostTools = tools.filter(isHostTool);
    const asTools = tools.filter(isAgentTool);
    const asToolAgents = asTools.map((spec) => spec.agent.#setup);
    const handoffAgents = handoffs.filter((target) => typeof target !== "string").map((target) => target.#setup);
    const handoffNames = handoffs.map((target) => (typeof target === "string" ? target : target.#setup.name));
    const agentProviders = providers ?? new Providers();
    const setup: RunSetup = {
      name,
      agent: {
        name,
        model,
        instructions,
        runtime: runtimeDoc(fallback, budgets, retry, models, trimMarginPct),
        tools: hostTools.map(toolDoc),
        ...(permissions === undefined ? {} : { permissions: permissionsDoc(permissions) }),
        ...compositionDoc(asTools, asToolAgents, handoffNames, memory),
        ...(maxChildren === undefined ? {} : { max_children: maxChildren }),
        ...(maxHops === undefined ? {} : { max_hops: maxHops }),
      },
      edges: [...asToolAgents, ...handoffAgents],
      targets: [...asToolAgents.map((target) => target.name), ...handoffNames],
      tools: new Map(hostTools.map((spec) => [spec.name, spec])),
      mcp: new McpServers(mcp),
      memory,
      store,
      providers: agentProviders,
      secrets: requirePlainSecrets(secrets),
      toolTimeoutMs: toolTimeoutMs(toolTimeoutS),
      modelTimeoutsS: modelTimeouts(models),
      tracing: {
        tracer,
        captureContent: requireBoolean(captureContent, "captureContent"),
        name,
        operation: INVOKE_AGENT,
      },
      approvalAuthorizer: requireAuthorizer(approvalAuthorizer),
    };
    requireOuterAuthorizer(name, setup.approvalAuthorizer, setup.edges);
    super(setup);
    this.#setup = setup;
    if (providers === undefined) {
      ownProviders(this, agentProviders);
    }
  }

  static fromFile(path: string, options: AgentFileOptions = {}): Agent {
    const wiring = fileWiring(options);
    const file = loadFile(path, wiring);
    if (file.name === undefined) {
      throw new AgentFileError(path, "file defines no root agent");
    }
    const root = new FileAgents(file, wiring).build(file.name);
    if (options.providers === undefined) {
      ownProviders(root, wiring.providers);
    }
    return root;
  }

  asTool({ name, description, parameters = AS_TOOL_PARAMETERS }: AgentToolOptions): AgentTool {
    return new AgentTool(this, name ?? this.#setup.name, description, parameters);
  }

  async run(input: string, { runId = newRunId(), tenant, memoryNamespace, signal }: RunOptions = {}): Promise<RunResult> {
    return startRun(this.#setup, { tenant, runId, input, memoryNamespace }, { signal });
  }

  stream(input: string, options: RunOptions = {}): AsyncGenerator<StreamEvent, void, undefined> {
    return this.#streamed<StreamEvent>(input, options, (put) => ({ stream: projected(textStreamEvents, put) }));
  }

  streamEvents(
    input: string,
    { children = false, ...options }: RunOptions & { readonly children?: boolean } = {},
  ): AsyncGenerator<RunEvent, void, undefined> {
    return this.#streamed<RunEvent>(input, options, (put) => ({
      stream: projected(docRunEvents, put),
      children: children ? put : undefined,
    }));
  }

  async *#streamed<E extends RunEvent>(
    input: string,
    { runId = newRunId(), tenant, memoryNamespace, signal }: RunOptions,
    sinks: (put: QueuePut<E>) => Pick<RunControl, "stream" | "children">,
  ): AsyncGenerator<E | Done, void, undefined> {
    const stop = new AbortController();
    const cancel = signal === undefined ? stop.signal : AbortSignal.any([signal, stop.signal]);
    const queue = new StreamQueue<E>(STREAM_QUEUE_EVENTS);
    const put: QueuePut<E> = (event, pauses) => queue.put(event, cancel, pauses);
    const produced = startRun(this.#setup, { tenant, runId, input, memoryNamespace }, {
      signal: cancel,
      ...sinks(put),
    }).then(
      (result) => queue.finish({ type: "done", result }),
      (error: unknown) => queue.fail(error),
    );
    try {
      for (;;) {
        const event = await queue.take();
        yield event;
        if (event.type === "done") {
          return;
        }
      }
    } finally {
      stop.abort();
      await produced;
    }
  }
}

export function fileWiring({
  tools = [],
  mcp = [],
  memories = [],
  store = new InMemoryStore(),
  providers = new Providers(),
  ...host
}: AgentFileOptions): FileWiring {
  return { tools, mcp, memories, store, providers, host };
}

export function loadFile(path: string, { tools, mcp, memories }: FileWiring): AgentFile {
  return loadAgentFile(path, {
    tools: tools.map((spec) => spec.name),
    mcpServers: mcp.map((server) => server.name),
    memories: memories.map((memory) => memory.name),
  });
}

export function fileServers(mcp: readonly McpServer[], names: readonly string[] = []): McpServer[] {
  const named = new Set(names);
  return mcp.filter((server) => named.has(server.name));
}

export function fileBudgets(budgets: AgentFileBudgets = {}): Budgets {
  return {
    steps: budgets.steps,
    modelCalls: budgets.model_calls,
    toolCallsPerTool: budgets.tool_calls_per_tool,
    tokens: budgets.tokens,
  };
}

function fileModels(models: AgentFileAgent["models"] = {}): Record<string, ModelSettings> {
  return Object.fromEntries(
    Object.entries(models).map(([model, settings]) => [
      model,
      { contextWindow: settings.context_window, maxOutputTokens: settings.max_output_tokens },
    ]),
  );
}

function fileDefinitions(file: AgentFile): ReadonlyMap<string, AgentFileAgent> {
  const definitions = new Map(Object.entries(file.agents ?? {}));
  if (file.name !== undefined) {
    if (file.model === undefined) {
      throw new CoreDefect("core returned an agent file root agent without a model");
    }
    definitions.set(file.name, { ...file, model: file.model });
  }
  return definitions;
}

export class FileAgents {
  readonly #definitions: ReadonlyMap<string, AgentFileAgent>;
  readonly #wiring: FileWiring;
  readonly #tools: ReadonlyMap<string, Tool>;
  readonly #memories: ReadonlyMap<string, Memory>;
  readonly #built = new Map<string, Agent>();
  readonly #building: string[] = [];

  constructor(file: AgentFile, wiring: FileWiring) {
    this.#definitions = fileDefinitions(file);
    this.#wiring = wiring;
    this.#tools = new Map(wiring.tools.map((spec) => [spec.name, spec]));
    this.#memories = new Map(wiring.memories.map((memory) => [memory.name, memory]));
  }

  build(name: string): Agent {
    const built = this.#built.get(name);
    if (built !== undefined) {
      return built;
    }
    if (this.#building.includes(name)) {
      throw new CoreDefect(`agent file load accepted an as-tool cycle at '${name}'`);
    }
    const definition = this.#definitions.get(name);
    if (definition === undefined) {
      throw new CoreDefect(`core returned an agent file without agent '${name}'`);
    }
    this.#building.push(name);
    const agent = this.#construct(name, definition);
    this.#building.pop();
    this.#built.set(name, agent);
    return agent;
  }

  #construct(name: string, definition: AgentFileAgent): Agent {
    const asTools = (definition.as_tools ?? []).map((entry) => this.#asTool(entry));
    const handoffs = (definition.handoffs ?? []).map((target) => this.#handoff(target));
    const { mcp, store, providers, host } = this.#wiring;
    return new Agent({
      ...host,
      name,
      model: definition.model,
      instructions: definition.instructions,
      tools: [...(definition.tools ?? []).map((tool) => boundTool(this.#tools, tool)), ...asTools],
      fallback: definition.fallback,
      store,
      providers,
      budgets: fileBudgets(definition.budgets),
      retry: {
        maxRetries: definition.retry?.max_retries,
        baseMs: definition.retry?.base_ms,
        capMs: definition.retry?.cap_ms,
      },
      models: fileModels(definition.models),
      trimMarginPct: definition.trim_margin_pct,
      permissions: definition.permissions,
      mcp: fileServers(mcp, definition.mcp_servers),
      handoffs,
      memory: this.#memory(definition.memory),
      maxChildren: definition.max_children,
      maxHops: definition.max_hops,
    });
  }

  #asTool({ agent, name, description, parameters }: AgentFileAsTool): AgentTool {
    return this.build(agent).asTool({ name, description, parameters });
  }

  #handoff(target: string): Agent | string {
    return this.#building.includes(target) ? target : this.build(target);
  }

  #memory(binding: AgentFileMemory | undefined): Memory | undefined {
    if (binding === undefined) {
      return undefined;
    }
    const bound = this.#memories.get(binding.name);
    if (bound === undefined) {
      throw new CoreDefect(`core accepted an agent file memory the host did not pass: ${binding.name}`);
    }
    if (binding.namespace === undefined) {
      return bound;
    }
    const { adapter, embed, timeoutS } = bound;
    return new Memory({ name: bound.name, adapter, embed, namespace: binding.namespace, timeoutS });
  }
}
