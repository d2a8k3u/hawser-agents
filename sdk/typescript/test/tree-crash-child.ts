import { once } from "node:events";
import { appendFileSync } from "node:fs";
import { parseArgs } from "node:util";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import { HawserAgentsError } from "../src/errors.ts";
import { Memory } from "../src/memory.ts";
import type { DeleteOptions, MemoryFilter, MemoryHit, MemoryPort, MemoryRow, WriteOptions } from "../src/memory.ts";
import { PostgresMemory } from "../src/stores/postgres-memory.ts";
import type { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import { tool, type Tool, type ToolContext } from "../src/tool.ts";
import { Workflow, agentStep, branch, forEach, parallel, toolStep, whenCase } from "../src/workflow.ts";
import {
  BoundaryStore,
  deterministicProviders,
  openStore,
  optionalOrdinal,
  park,
  required,
  signal,
  writeBoundary,
  type ChildOutcome,
} from "./crash-child.ts";
import { SCRIPT_USAGE, type FakeOptions, type Script, type ScriptCall } from "./fake-provider.ts";

export type TreeScenario = "as_tool" | "handoff" | "workflow" | "memory" | "child_approval";

export type TreeAction = "run" | "resume" | "approve";

export type TreeSetup = {
  readonly scenario: TreeScenario;
  readonly store: Store;
  readonly providerUrl: string;
  readonly executionLog: string;
  readonly parkAtExecution?: number;
  readonly memoryPort?: MemoryPort;
};

type Tree = Agent | Workflow;

export const GATED_SIGNAL = "gated";
const MODEL = "gpt-5.5";
export const PARENT_INSTRUCTIONS = "You are the parent.";
export const CHILD_INSTRUCTIONS = "You are the child.";
const TARGET_INSTRUCTIONS = "You close the request.";
const REPORTER_INSTRUCTIONS = "You report the time.";
const REMEMBERING_INSTRUCTIONS = "Remember what the user tells you.";
const CHILD_TOOL = "ask_child";
const HANDOFF_TOOL = "handoff__closer";
export const APPROVAL_CALL_ID = "call_0_0";
export const ACTOR = "ops-7";
export const MEMORY_TENANT = "acme";
const MEMORY_NAME = "notes";
const MEMORY_DIMENSIONS = 3;
const MEMORY_VECTOR = [1, 0, 0];
export const DONE_TEXT = "done";
const AGENT_INPUT = "Report the weather and the time in Oslo.";
const OSLO = { city: "Oslo" };
export const FAN_OUT_CITIES = ["Oslo", "Bergen", "Tromso", "Bodo", "Alta"] as const;
const FAN_OUT_CAP = 2;
const WORKFLOW_INPUT = {
  start: OSLO,
  question: "What time is it in Oslo?",
  items: FAN_OUT_CITIES.map((city) => ({ city })),
};

const WEATHER: ScriptCall = { name: "get_weather", arguments: OSLO };
const TIME: ScriptCall = { name: "get_time", arguments: OSLO };
const ASK_CHILD: ScriptCall = { name: CHILD_TOOL, arguments: { input: AGENT_INPUT } };

function script(steps: readonly (readonly ScriptCall[])[], final: string): Script {
  return { steps, final, usage: SCRIPT_USAGE };
}

export const TREE_PROVIDERS: Readonly<Record<TreeScenario, FakeOptions>> = {
  as_tool: {
    scriptsByInstructions: {
      [PARENT_INSTRUCTIONS]: script([[ASK_CHILD]], DONE_TEXT),
      [CHILD_INSTRUCTIONS]: script([[WEATHER], [TIME]], "18 celsius at noon"),
    },
  },
  handoff: {
    scriptsByInstructions: {
      [PARENT_INSTRUCTIONS]: script([[{ name: HANDOFF_TOOL, arguments: {} }]], "never answered"),
      [TARGET_INSTRUCTIONS]: script([[WEATHER]], DONE_TEXT),
    },
  },
  workflow: {
    scriptsByInstructions: { [REPORTER_INSTRUCTIONS]: script([[TIME]], "12:00 in Oslo") },
  },
  memory: {
    scriptsByInstructions: {
      [REMEMBERING_INSTRUCTIONS]: script(
        [[{ name: "memory_write", arguments: { items: [{ text: "Ada likes tea" }] } }]],
        DONE_TEXT,
      ),
    },
  },
  child_approval: {
    scriptsByInstructions: {
      [PARENT_INSTRUCTIONS]: script([[ASK_CHILD]], DONE_TEXT),
      [CHILD_INSTRUCTIONS]: script([[{ name: "send_report", arguments: { summary: "sunny at noon" } }]], "sent"),
    },
  },
};

export function tenantOf(scenario: TreeScenario): string {
  return scenario === "memory" ? MEMORY_TENANT : DEFAULT_TENANT;
}

class ParkingMemoryPort implements MemoryPort {
  readonly #inner: MemoryPort;
  #parkAfterWrite: boolean;

  constructor(inner: MemoryPort, parkAfterWrite: boolean) {
    this.#inner = inner;
    this.#parkAfterWrite = parkAfterWrite;
  }

  async write(tenant: string, namespace: string, items: readonly MemoryRow[], options: WriteOptions): Promise<string[]> {
    const written = await this.#inner.write(tenant, namespace, items, options);
    if (this.#parkAfterWrite) {
      park();
    }
    return written;
  }

  search(
    tenant: string,
    namespace: string,
    vector: readonly number[],
    k: number,
    filter: MemoryFilter | undefined,
  ): Promise<MemoryHit[]> {
    return this.#inner.search(tenant, namespace, vector, k, filter);
  }

  delete(tenant: string, namespace: string, options: DeleteOptions): Promise<number> {
    return this.#inner.delete(tenant, namespace, options);
  }

  migrate(): ReturnType<MemoryPort["migrate"]> {
    return this.#inner.migrate();
  }
}

class GateAfterWrite implements Store {
  readonly #inner: Store;
  readonly #gateAt: number | undefined;
  #writes = 0;

  constructor(inner: Store, gateAt: number | undefined) {
    this.#inner = inner;
    this.#gateAt = gateAt;
  }

  async create(...args: Parameters<Store["create"]>): Promise<number> {
    const epoch = await this.#inner.create(...args);
    await this.#gate();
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
    await this.#gate();
  }

  async #gate(): Promise<void> {
    const write = this.#writes;
    this.#writes += 1;
    if (write === this.#gateAt) {
      signal(GATED_SIGNAL);
      await once(process.stdin, "data");
      process.stdin.pause();
    }
  }
}

type TreeParts = {
  readonly store: Store;
  readonly providers: Providers;
  readonly getWeather: Tool;
  readonly getTime: Tool;
  readonly sendReport: Tool;
  readonly memoryPort: MemoryPort | undefined;
};

function recordedTools(executionLog: string, parkAtExecution: number | undefined): [Tool, Tool, Tool] {
  let executions = 0;
  const recorded = (name: string, requiresApproval: boolean, answer: (city: string) => string) =>
    tool({
      name,
      description: name,
      requiresApproval,
      execute: async (args, ctx: ToolContext) => {
        appendFileSync(executionLog, `${process.pid} ${ctx.idempotencyKey}\n`);
        executions += 1;
        if (executions === parkAtExecution) {
          park();
        }
        return answer(String(args.city));
      },
    });
  return [
    recorded("get_weather", false, (city) => `18 celsius in ${city}`),
    recorded("get_time", false, (city) => `12:00 in ${city}`),
    recorded("send_report", true, () => "sent"),
  ];
}

function parentOf(parts: TreeParts, child: Agent): Agent {
  return new Agent({
    name: "parent",
    model: MODEL,
    instructions: PARENT_INSTRUCTIONS,
    tools: [child.asTool({ name: CHILD_TOOL, description: "Ask the child" })],
    store: parts.store,
    providers: parts.providers,
    permissions: { allow: [{ tool: CHILD_TOOL }] },
  });
}

function asToolTree(parts: TreeParts): Tree {
  const child = new Agent({
    name: "child",
    model: MODEL,
    instructions: CHILD_INSTRUCTIONS,
    tools: [parts.getWeather, parts.getTime],
    providers: parts.providers,
  });
  return parentOf(parts, child);
}

function childApprovalTree(parts: TreeParts): Tree {
  const child = new Agent({
    name: "child",
    model: MODEL,
    instructions: CHILD_INSTRUCTIONS,
    tools: [parts.sendReport],
    providers: parts.providers,
  });
  return parentOf(parts, child);
}

function handoffTree(parts: TreeParts): Tree {
  const closer = new Agent({
    name: "closer",
    model: MODEL,
    instructions: TARGET_INSTRUCTIONS,
    tools: [parts.getWeather],
    providers: parts.providers,
  });
  return new Agent({
    name: "parent",
    model: MODEL,
    instructions: PARENT_INSTRUCTIONS,
    handoffs: [closer],
    store: parts.store,
    providers: parts.providers,
    permissions: { allow: [{ tool: HANDOFF_TOOL }] },
  });
}

function memoryTree(parts: TreeParts): Tree {
  if (parts.memoryPort === undefined) {
    throw new TypeError("the memory scenario needs a memory port");
  }
  return new Agent({
    name: "assistant",
    model: MODEL,
    instructions: REMEMBERING_INSTRUCTIONS,
    store: parts.store,
    providers: parts.providers,
    permissions: { allow: [{ tool: "memory_write" }] },
    memory: new Memory({
      name: MEMORY_NAME,
      adapter: parts.memoryPort,
      embed: async (texts) => texts.map(() => MEMORY_VECTOR),
    }),
  });
}

function workflowTree(parts: TreeParts): Tree {
  const reporter = new Agent({
    name: "reporter",
    model: MODEL,
    instructions: REPORTER_INSTRUCTIONS,
    tools: [parts.getTime],
    providers: parts.providers,
  });
  const start = { input: "/input/start" };
  return new Workflow({
    name: "forecast",
    steps: [
      toolStep("first", parts.getWeather, start),
      agentStep("ask", reporter, { input: "/input/question" }),
      branch("route", {
        cases: [whenCase({ type: "string" }, [toolStep("routed", parts.getTime, start)], { at: "/input/start/city" })],
        default: [toolStep("fallback", parts.getWeather, start)],
      }),
      parallel("fan", [toolStep("fan_weather", parts.getWeather, start), toolStep("fan_time", parts.getTime, start)]),
      forEach("each", "/input/items", toolStep("item", parts.getWeather, { input: "/item" })),
    ],
    maxConcurrency: FAN_OUT_CAP,
    store: parts.store,
  });
}

const TREES: Readonly<Record<TreeScenario, (parts: TreeParts) => Tree>> = {
  as_tool: asToolTree,
  handoff: handoffTree,
  workflow: workflowTree,
  memory: memoryTree,
  child_approval: childApprovalTree,
};

export function treeOf({ scenario, store, providerUrl, executionLog, parkAtExecution, memoryPort }: TreeSetup): Tree {
  const [getWeather, getTime, sendReport] = recordedTools(executionLog, parkAtExecution);
  const providers = deterministicProviders(providerUrl);
  return TREES[scenario]({ store, providers, getWeather, getTime, sendReport, memoryPort });
}

export function actOnTree(tree: Tree, scenario: TreeScenario, action: TreeAction, runId: string): Promise<RunResult> {
  const tenant = tenantOf(scenario);
  switch (action) {
    case "resume":
      return tree.resume(runId, { tenant });
    case "approve":
      return tree.approve(runId, APPROVAL_CALL_ID, { tenant, actor: ACTOR });
    case "run":
      return tree instanceof Workflow
        ? tree.run(WORKFLOW_INPUT, { runId, tenant })
        : tree.run(AGENT_INPUT, { runId, tenant });
  }
}

export async function postgresMemory(pool: pg.Pool): Promise<PostgresMemory> {
  const memory = new PostgresMemory(pool, { dimensions: MEMORY_DIMENSIONS });
  await memory.migrate();
  return memory;
}

function treeScenario(value: string): TreeScenario {
  if (!Object.hasOwn(TREES, value)) {
    throw new TypeError(`unknown scenario ${value}`);
  }
  return value as TreeScenario;
}

function treeAction(value: string): TreeAction {
  if (value !== "run" && value !== "resume" && value !== "approve") {
    throw new TypeError(`unknown action ${value}`);
  }
  return value;
}

async function main(args: readonly string[]): Promise<void> {
  const { values } = parseArgs({
    args: [...args],
    options: {
      scenario: { type: "string" },
      action: { type: "string" },
      store: { type: "string" },
      "run-id": { type: "string" },
      "provider-url": { type: "string" },
      "execution-log": { type: "string" },
      "park-write": { type: "string" },
      "park-when": { type: "string" },
      "park-execution": { type: "string" },
      "park-memory-write": { type: "boolean", default: false },
      "gate-claim": { type: "boolean", default: false },
      "tenant-run-cap": { type: "string" },
      "gate-write": { type: "string" },
    },
  });
  const scenario = treeScenario(required(values.scenario, "--scenario"));
  const storeSpec = required(values.store, "--store");
  const opened = openStore(storeSpec, {
    tenantRunCap: optionalOrdinal(values["tenant-run-cap"], "--tenant-run-cap"),
  });
  const memoryPool =
    scenario === "memory" ? new pg.Pool({ connectionString: storeSpec.slice(storeSpec.indexOf(":") + 1) }) : undefined;
  let outcome: ChildOutcome;
  try {
    const memoryPort =
      memoryPool === undefined
        ? undefined
        : new ParkingMemoryPort(await postgresMemory(memoryPool), values["park-memory-write"]);
    const parkAt = writeBoundary(optionalOrdinal(values["park-write"], "--park-write"), values["park-when"]);
    const tree = treeOf({
      scenario,
      store: new GateAfterWrite(
        new BoundaryStore(opened.store, parkAt, values["gate-claim"]),
        optionalOrdinal(values["gate-write"], "--gate-write"),
      ),
      providerUrl: required(values["provider-url"], "--provider-url"),
      executionLog: required(values["execution-log"], "--execution-log"),
      parkAtExecution: optionalOrdinal(values["park-execution"], "--park-execution"),
      memoryPort,
    });
    const action = treeAction(required(values.action, "--action"));
    const result = await actOnTree(tree, scenario, action, required(values["run-id"], "--run-id"));
    outcome = { pid: process.pid, result };
  } catch (error) {
    if (!(error instanceof HawserAgentsError)) {
      throw error;
    }
    outcome = { pid: process.pid, error: error.name };
  } finally {
    await opened.close();
    await memoryPool?.end();
  }
  signal(JSON.stringify(outcome));
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
