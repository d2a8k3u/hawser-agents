import { trace, type Tracer } from "@opentelemetry/api";

import {
  Agent,
  agentSetup,
  budgetsDoc,
  DEFAULT_TOOL_TIMEOUT_S,
  FileAgents,
  fileBudgets,
  fileServers,
  fileWiring,
  loadFile,
  newRunId,
  permissionsDoc,
  requireAgentReference,
  requireBoolean,
  requirePlainSecrets,
  toolDoc,
  toolTimeoutMs,
  TRACER_NAME,
  type AgentFileOptions,
  type Budgets,
  type Permissions,
} from "./agent.ts";
import type { ApprovalAuthorizer } from "./approvals.ts";
import type { JsonObject } from "./core.ts";
import { AgentFileError, CoreDefect, StartError } from "./errors.ts";
import { McpServers, type McpServer } from "./mcp.ts";
import type { RunResult } from "./result.ts";
import { startRun } from "./runner.ts";
import { requireAuthorizer, requireOuterAuthorizer, type WorkflowSetup } from "./tree-wiring.ts";
import { ownProviders, TreeRuns, type RunOptions } from "./runs.ts";
import { InMemoryStore } from "./stores/in-memory.ts";
import type { Store } from "./stores/store.ts";
import type { Tool } from "./tool.ts";
import { INVOKE_WORKFLOW } from "./tracing.ts";

export type OnFailure = "fail_fast" | "collect";

export type Step = { readonly wire: JsonObject; readonly agents: readonly Agent[]; readonly tools: readonly Tool[] };

export type WhenCase = Step;

export type StepOutput = { readonly output?: string };

export type AgentStepOptions = StepOutput & { readonly input?: string };

export type ToolStepOptions = StepOutput & { readonly input: string };

export type WhenCaseOptions = { readonly at?: string };

export type BranchOptions = { readonly cases: readonly WhenCase[]; readonly default?: readonly Step[] };

export type WorkflowOptions = {
  name: string;
  steps: readonly Step[];
  maxConcurrency?: number;
  onFailure?: OnFailure;
  output?: string;
  budgets?: Budgets;
  permissions?: Permissions;
  store?: Store;
  tracer?: Tracer;
  captureContent?: boolean;
  mcp?: readonly McpServer[];
  secrets?: Readonly<Record<string, string>>;
  toolTimeoutS?: number;
  approvalAuthorizer?: ApprovalAuthorizer;
};

export type WorkflowFileOptions = AgentFileOptions & { readonly workflow: string };

type StepName = readonly [kind: string, name: string];

const DEFAULT_MAX_CONCURRENCY = 8;
const WHOLE_INPUT = "/input";
const WHOLE_STATE = "";
const AGENT_STEP = "agent";
const TOOL_STEP = "tool";

function withOutput(wire: JsonObject, output: string | undefined): JsonObject {
  return output === undefined ? wire : { ...wire, output };
}

function wires(parts: readonly Step[]): JsonObject[] {
  return parts.map((part) => part.wire);
}

function composed(wire: JsonObject, parts: readonly Step[]): Step {
  return { wire, agents: parts.flatMap((part) => part.agents), tools: parts.flatMap((part) => part.tools) };
}

function isTool(value: unknown): value is Tool {
  return typeof value === "object" && value !== null && typeof (value as Partial<Tool>).execute === "function";
}

function toolsByName(tools: readonly Tool[]): ReadonlyMap<string, Tool> {
  const byName = new Map<string, Tool>();
  for (const spec of tools) {
    const known = byName.get(spec.name);
    if (known !== undefined && known !== spec) {
      throw new StartError(`tool name '${spec.name}' names two different tools`);
    }
    byName.set(spec.name, spec);
  }
  return byName;
}

export function agentStep(
  id: string,
  agent: Agent | string,
  { input = WHOLE_INPUT, output }: AgentStepOptions = {},
): Step {
  requireAgentReference(agent, "agentStep agent");
  const reference = typeof agent === "string" ? agent : agentSetup(agent).name;
  const wire = withOutput({ kind: AGENT_STEP, id, agent: reference, input }, output);
  return { wire, agents: typeof agent === "string" ? [] : [agent], tools: [] };
}

export function toolStep(id: string, tool: Tool | string, { input, output }: ToolStepOptions): Step {
  if (typeof tool === "string") {
    return { wire: withOutput({ kind: TOOL_STEP, id, tool, input }, output), agents: [], tools: [] };
  }
  if (!isTool(tool)) {
    throw new TypeError("toolStep tool must be a Tool or an exposed MCP tool name");
  }
  return { wire: withOutput({ kind: TOOL_STEP, id, tool: tool.name, input }, output), agents: [], tools: [tool] };
}

export function whenCase(when: JsonObject, steps: readonly Step[], { at = WHOLE_STATE }: WhenCaseOptions = {}): WhenCase {
  return composed({ when, at, steps: wires(steps) }, steps);
}

export function branch(id: string, { cases, default: otherwise = [] }: BranchOptions): Step {
  return composed({ kind: "branch", id, cases: wires(cases), default: wires(otherwise) }, [...cases, ...otherwise]);
}

export function parallel(id: string, steps: readonly Step[], { output }: StepOutput = {}): Step {
  return composed(withOutput({ kind: "parallel", id, steps: wires(steps) }, output), steps);
}

export function forEach(id: string, items: string, step: Step, { output }: StepOutput = {}): Step {
  return composed(withOutput({ kind: "for_each", id, items, step: step.wire }, output), [step]);
}

function stepReference(step: JsonObject, kind: string): string {
  const name = step[kind];
  if (typeof name !== "string") {
    throw new CoreDefect(`core returned a workflow ${kind} step without a name`);
  }
  return name;
}

function nestedSteps(step: JsonObject): readonly JsonObject[] {
  switch (step.kind) {
    case "parallel":
      return step.steps as readonly JsonObject[];
    case "for_each":
      return [step.step as JsonObject];
    case "branch":
      return [
        ...(step.cases as readonly { readonly steps: readonly JsonObject[] }[]).flatMap((each) => each.steps),
        ...((step.default ?? []) as readonly JsonObject[]),
      ];
    default:
      return [];
  }
}

function stepNames(step: JsonObject): StepName[] {
  const { kind } = step;
  const own: StepName[] = kind === AGENT_STEP || kind === TOOL_STEP ? [[kind, stepReference(step, kind)]] : [];
  return [...own, ...nestedSteps(step).flatMap(stepNames)];
}

function fileStep(wire: JsonObject, agents: FileAgents, tools: ReadonlyMap<string, Tool>): Step {
  const named = stepNames(wire);
  return {
    wire,
    agents: named.filter(([kind]) => kind === AGENT_STEP).map(([, name]) => agents.build(name)),
    tools: named.flatMap(([kind, name]) => {
      const bound = tools.get(name);
      return kind === TOOL_STEP && bound !== undefined ? [bound] : [];
    }),
  };
}

export class Workflow extends TreeRuns {
  readonly #setup: WorkflowSetup;

  constructor({
    name,
    steps,
    maxConcurrency = DEFAULT_MAX_CONCURRENCY,
    onFailure = "fail_fast",
    output,
    budgets,
    permissions,
    store = new InMemoryStore(),
    tracer = trace.getTracer(TRACER_NAME),
    captureContent = false,
    mcp = [],
    secrets = {},
    toolTimeoutS = DEFAULT_TOOL_TIMEOUT_S,
    approvalAuthorizer,
  }: WorkflowOptions) {
    const { agents, tools } = composed({}, steps);
    const hostTools = toolsByName(tools);
    const setup: WorkflowSetup = {
      name,
      workflow: {
        name,
        steps: wires(steps),
        max_concurrency: maxConcurrency,
        on_failure: onFailure,
        ...(output === undefined ? {} : { output }),
        ...(budgets === undefined ? {} : { budgets: budgetsDoc(budgets) }),
        ...(permissions === undefined ? {} : { permissions: permissionsDoc(permissions) }),
      },
      toolDocs: [...hostTools.values()].map(toolDoc),
      steps: agents.map(agentSetup),
      tools: hostTools,
      mcp: new McpServers(mcp),
      memory: undefined,
      store,
      secrets: requirePlainSecrets(secrets),
      toolTimeoutMs: toolTimeoutMs(toolTimeoutS),
      modelTimeoutsS: new Map(),
      tracing: {
        tracer,
        captureContent: requireBoolean(captureContent, "captureContent"),
        name,
        operation: INVOKE_WORKFLOW,
      },
      approvalAuthorizer: requireAuthorizer(approvalAuthorizer),
    };
    requireOuterAuthorizer(name, setup.approvalAuthorizer, setup.steps);
    super(setup);
    this.#setup = setup;
  }

  static fromFile(path: string, { workflow, ...options }: WorkflowFileOptions): Workflow {
    const wiring = fileWiring(options);
    const file = loadFile(path, wiring);
    const workflows = file.workflows ?? {};
    if (!Object.hasOwn(workflows, workflow)) {
      throw new AgentFileError(path, `defines no workflow '${workflow}'`);
    }
    const definition = workflows[workflow];
    const agents = new FileAgents(file, wiring);
    const tools = new Map(wiring.tools.map((spec) => [spec.name, spec]));
    const root = new Workflow({
      ...wiring.host,
      name: workflow,
      steps: definition.steps.map((step) => fileStep(step, agents, tools)),
      maxConcurrency: definition.max_concurrency,
      onFailure: definition.on_failure,
      output: definition.output,
      budgets: definition.budgets === undefined ? undefined : fileBudgets(definition.budgets),
      permissions: definition.permissions,
      store: wiring.store,
      mcp: fileServers(wiring.mcp, definition.mcp_servers),
    });
    if (options.providers === undefined) {
      ownProviders(root, wiring.providers);
    }
    return root;
  }

  async run(input: unknown, { runId = newRunId(), tenant, memoryNamespace, signal }: RunOptions = {}): Promise<RunResult> {
    return startRun(this.#setup, { tenant, runId, input, memoryNamespace }, { signal });
  }
}
