import { once } from "node:events";
import { appendFileSync, writeSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import { HawserAgentsError } from "../src/errors.ts";
import { Providers, type Clock } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import type { Journal, Store, StoreOptions } from "../src/stores/store.ts";
import { tool, type ToolContext } from "../src/tool.ts";
import { API_KEY, FIXED_NOW_MS } from "./agent-helpers.ts";
import { SCRIPT_USAGE, type FakeOptions } from "./fake-provider.ts";

export type ScenarioName = "two_tools" | "parallel_tools" | "approval" | "two_tools_approval_rate_limited";

export type ChildAction = "run" | "resume" | "approve" | "deny";

export type WriteBoundary = { readonly write: number; readonly when: "before" | "after" };

export type ParkPoint =
  | ({ readonly kind: "write" } & WriteBoundary)
  | { readonly kind: "tool"; readonly execution: number }
  | { readonly kind: "provider"; readonly request: number };

export type ChildOutcome ={ readonly pid: number; readonly result?: RunResult; readonly error?: string };

export type ScenarioSetup = {
  readonly store: Store;
  readonly providerUrl: string;
  readonly executionLog: string;
  readonly parkAtExecution?: number;
  readonly atMostOnce?: boolean;
};

export const PARKED_SIGNAL = "parked";
export const CLAIM_READY_SIGNAL = "claim-ready";
export const LOCKED_SIGNAL = "locked";
export const SCENARIO_INPUT = "do the task";

const FIXED_RANDOM_U32 = 0x1000_0000;
const SLOW_TOOL_MS = 20;
const STDOUT_FD = 1;

function call(name: string): { readonly name: string; readonly arguments: Readonly<Record<string, unknown>> } {
  return { name, arguments: {} };
}

export const SCENARIO_PROVIDERS: Readonly<Record<ScenarioName, FakeOptions>> = {
  two_tools: { script: { steps: [[call("first")], [call("second")]], final: "done", usage: SCRIPT_USAGE } },
  parallel_tools: { script: { steps: [[call("first"), call("slow")]], final: "done", usage: SCRIPT_USAGE } },
  approval: { script: { steps: [[call("guarded")]], final: "done", usage: SCRIPT_USAGE } },
  two_tools_approval_rate_limited: {
    script: { steps: [[call("first")], [call("guarded")]], final: "done", usage: SCRIPT_USAGE },
    rateLimitEvery: 3,
  },
};

export function signal(name: string): void {
  writeSync(STDOUT_FD, `${name}\n`);
}

export function park(): never {
  signal(PARKED_SIGNAL);
  Atomics.wait(new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT)), 0, 0);
  throw new Error("a parked process resumed");
}

export function scenarioAgent({
  store,
  providerUrl,
  executionLog,
  parkAtExecution,
  atMostOnce = false,
}: ScenarioSetup): Agent {
  let executions = 0;
  const recorded = (name: string, delayMs: number, requiresApproval: boolean) =>
    tool({
      name,
      description: name,
      requiresApproval,
      atMostOnce,
      execute: async (_args, ctx: ToolContext) => {
        appendFileSync(executionLog, `${process.pid} ${ctx.idempotencyKey}\n`);
        executions += 1;
        if (executions === parkAtExecution) {
          park();
        }
        await sleep(delayMs);
        return `${name} ok`;
      },
    });
  return new Agent({
    name: "assistant",
    model: "gpt-5.5",
    tools: [
      recorded("first", 0, false),
      recorded("second", 0, false),
      recorded("slow", SLOW_TOOL_MS, false),
      recorded("guarded", 0, true),
    ],
    store,
    providers: deterministicProviders(providerUrl),
  });
}

export function deterministicProviders(providerUrl: string): Providers {
  const clock: Clock = {
    nowMs: () => FIXED_NOW_MS,
    sleep: async (ms) => {
      await sleep(ms);
    },
    randomU32: () => FIXED_RANDOM_U32,
  };
  return new Providers({ openai: { baseUrl: providerUrl, apiKey: API_KEY }, clock });
}

export class BoundaryStore implements Store {
  readonly #inner: Store;
  readonly #parkAt: WriteBoundary | undefined;
  #gateClaim: boolean;
  #writes = 0;

  constructor(inner: Store, parkAt: WriteBoundary | undefined, gateClaim: boolean) {
    this.#inner = inner;
    this.#parkAt = parkAt;
    this.#gateClaim = gateClaim;
  }

  create(...args: Parameters<Store["create"]>): Promise<number> {
    return this.#write(() => this.#inner.create(...args));
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    return this.#inner.load(...args);
  }

  async claim(...args: Parameters<Store["claim"]>): Promise<number> {
    if (this.#gateClaim) {
      this.#gateClaim = false;
      signal(CLAIM_READY_SIGNAL);
      await once(process.stdin, "data");
      process.stdin.pause();
    }
    return this.#inner.claim(...args);
  }

  append(...args: Parameters<Store["append"]>): Promise<void> {
    return this.#write(() => this.#inner.append(...args));
  }

  async #write<T>(commit: () => Promise<T>): Promise<T> {
    const write = this.#writes;
    this.#writes += 1;
    if (this.#parkAt?.write === write && this.#parkAt.when === "before") {
      park();
    }
    const committed = await commit();
    if (this.#parkAt?.write === write && this.#parkAt.when === "after") {
      park();
    }
    return committed;
  }
}

type OpenStore = { readonly store: Store; close(): Promise<void> };

export function openStore(spec: string, options: StoreOptions = {}): OpenStore {
  const separator = spec.indexOf(":");
  const kind = spec.slice(0, separator);
  const location = spec.slice(separator + 1);
  if (kind === "sqlite") {
    const store = new SqliteStore(location, options);
    return { store, close: async () => store.close() };
  }
  if (kind === "postgres") {
    const pool = new pg.Pool({ connectionString: location });
    return { store: new PostgresStore(pool, options), close: () => pool.end() };
  }
  throw new TypeError(`unknown store kind ${kind}`);
}

async function holdWriteLock(path: string): Promise<void> {
  const database = new DatabaseSync(path);
  database.exec("BEGIN IMMEDIATE");
  signal(LOCKED_SIGNAL);
  await once(process.stdin, "data");
  process.stdin.pause();
  database.exec("COMMIT");
  database.close();
  signal(JSON.stringify({ pid: process.pid } satisfies ChildOutcome));
}

export function parkFlags(point: ParkPoint): string[] {
  switch (point.kind) {
    case "write":
      return ["--park-write", String(point.write), "--park-when", point.when];
    case "tool":
      return ["--park-execution", String(point.execution)];
    case "provider":
      return [];
  }
}

export function required(value: string | undefined, flag: string): string {
  if (value === undefined) {
    throw new TypeError(`${flag} is required`);
  }
  return value;
}

export function optionalOrdinal(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) {
    return undefined;
  }
  const ordinal = Number(value);
  if (!Number.isSafeInteger(ordinal) || ordinal < 0) {
    throw new RangeError(`${flag} must be a non-negative integer`);
  }
  return ordinal;
}

export function writeBoundary(write: number | undefined, when: string | undefined): WriteBoundary | undefined {
  if (write === undefined) {
    return undefined;
  }
  if (when !== "before" && when !== "after") {
    throw new TypeError("--park-when must be before or after");
  }
  return { write, when };
}

function act(
  agent: Agent,
  action: string,
  runId: string,
  callId: string | undefined,
  reason: string | undefined,
): Promise<RunResult> {
  switch (action) {
    case "run":
      return agent.run(SCENARIO_INPUT, { runId });
    case "resume":
      return agent.resume(runId);
    case "approve":
      return agent.approve(runId, required(callId, "--call-id"));
    case "deny":
      return agent.deny(runId, required(callId, "--call-id"), { reason });
    default:
      throw new TypeError(`unknown action ${action}`);
  }
}

async function main(args: readonly string[]): Promise<void> {
  const { values } = parseArgs({
    args: [...args],
    options: {
      action: { type: "string" },
      store: { type: "string" },
      "run-id": { type: "string" },
      "provider-url": { type: "string" },
      "execution-log": { type: "string" },
      "call-id": { type: "string" },
      reason: { type: "string" },
      "park-write": { type: "string" },
      "park-when": { type: "string" },
      "park-execution": { type: "string" },
      "gate-claim": { type: "boolean", default: false },
      "at-most-once": { type: "boolean", default: false },
      "lock-path": { type: "string" },
    },
  });
  const action = required(values.action, "--action");
  if (action === "hold-lock") {
    await holdWriteLock(required(values["lock-path"], "--lock-path"));
    return;
  }
  const opened = openStore(required(values.store, "--store"));
  const parkAt = writeBoundary(optionalOrdinal(values["park-write"], "--park-write"), values["park-when"]);
  const agent = scenarioAgent({
    store: new BoundaryStore(opened.store, parkAt, values["gate-claim"]),
    providerUrl: required(values["provider-url"], "--provider-url"),
    executionLog: required(values["execution-log"], "--execution-log"),
    parkAtExecution: optionalOrdinal(values["park-execution"], "--park-execution"),
    atMostOnce: values["at-most-once"],
  });
  let outcome: ChildOutcome;
  try {
    const result = await act(agent, action, required(values["run-id"], "--run-id"), values["call-id"], values.reason);
    outcome = { pid: process.pid, result };
  } catch (error) {
    if (!(error instanceof HawserAgentsError)) {
      throw error;
    }
    outcome = { pid: process.pid, error: error.name };
  } finally {
    await opened.close();
  }
  signal(JSON.stringify(outcome));
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
