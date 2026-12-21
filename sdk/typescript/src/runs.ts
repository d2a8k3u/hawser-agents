import type { Providers } from "./providers.ts";
import type { RunResult } from "./result.ts";
import {
  closeRun,
  decideRun,
  deleteTree,
  listRuns,
  purgeRuns,
  readRun,
  resumeRun,
  treeRunIds,
} from "./runner.ts";
import { closeServers, type RunRoot } from "./tree-wiring.ts";
import {
  DEFAULT_PURGE_BATCH,
  DEFAULT_RUN_PAGE,
  DEFAULT_TENANT,
  type RunPage,
  type RunState,
} from "./stores/store.ts";

export type TenantOptions = { readonly tenant?: string };

export type CancelOptions = TenantOptions & { readonly signal?: AbortSignal };

export type ListRunsOptions = TenantOptions & {
  readonly state?: RunState;
  readonly rootOnly?: boolean;
  readonly after?: string;
  readonly limit?: number;
};

export type PurgeOptions = CancelOptions & { readonly batchSize?: number };

export type RunOptions = CancelOptions & { readonly runId?: string; readonly memoryNamespace?: string };

export type DecisionOptions = CancelOptions & { readonly actor?: string };

export type DenyOptions = DecisionOptions & { readonly reason?: string };

export class TreeRuns {
  readonly #root: RunRoot;

  constructor(root: RunRoot) {
    this.#root = root;
  }

  async resume(runId: string, { tenant = DEFAULT_TENANT, signal }: CancelOptions = {}): Promise<RunResult> {
    return resumeRun(this.#root, tenant, runId, signal);
  }

  async approve(
    runId: string,
    callId: string,
    { tenant = DEFAULT_TENANT, actor, signal }: DecisionOptions = {},
  ): Promise<RunResult> {
    return decideRun(this.#root, tenant, runId, { callId, approved: true, actor }, signal);
  }

  async deny(
    runId: string,
    callId: string,
    { reason, tenant = DEFAULT_TENANT, actor, signal }: DenyOptions = {},
  ): Promise<RunResult> {
    return decideRun(this.#root, tenant, runId, { callId, approved: false, reason, actor }, signal);
  }

  async get(runId: string, { tenant = DEFAULT_TENANT }: TenantOptions = {}): Promise<RunResult> {
    return readRun(this.#root, tenant, runId);
  }

  async closeRun(runId: string, { tenant = DEFAULT_TENANT, actor, signal }: DecisionOptions = {}): Promise<RunResult> {
    return closeRun(this.#root, tenant, runId, actor, signal);
  }

  async treeRunIds(runId: string, { tenant = DEFAULT_TENANT }: TenantOptions = {}): Promise<readonly string[]> {
    return treeRunIds(this.#root, tenant, runId);
  }

  async listRuns({
    tenant = DEFAULT_TENANT,
    state = "all",
    rootOnly = true,
    after,
    limit = DEFAULT_RUN_PAGE,
  }: ListRunsOptions = {}): Promise<RunPage> {
    return listRuns(this.#root, tenant, { state, rootOnly, after, limit });
  }

  async deleteTree(runId: string, { tenant = DEFAULT_TENANT }: TenantOptions = {}): Promise<void> {
    return deleteTree(this.#root, tenant, runId);
  }

  async purgeRuns(
    closedBefore: Date,
    { tenant = DEFAULT_TENANT, batchSize = DEFAULT_PURGE_BATCH, signal }: PurgeOptions = {},
  ): Promise<number> {
    return purgeRuns(this.#root, tenant, closedBefore, batchSize, signal);
  }

  async close(): Promise<void> {
    await closeServers(this.#root);
    await OWNED_PROVIDERS.get(this)?.close();
  }
}

const OWNED_PROVIDERS = new WeakMap<TreeRuns, Providers>();

export function ownProviders(runs: TreeRuns, providers: Providers): void {
  OWNED_PROVIDERS.set(runs, providers);
}
