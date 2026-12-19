import { callJson, CoreRejected, INVALID_INPUT, type JsonObject } from "./core.ts";
import { MemoryDimensionMismatch } from "./errors.ts";
import { bounded, portCalled, searchItems, writeItems, type MemoryScope } from "./memory-calls.ts";
import { requireTimeoutS } from "./providers.ts";
import type { MigrateOptions, MigrationReport } from "./stores/schema-version.ts";

const DELETE_MAX_TARGETS = 1_000;
const DEFAULT_NAMESPACE = "default";
const DEFAULT_TIMEOUT_S = 10;
export const DEFAULT_K = 5;
const MEMORY_NAME = /^[A-Za-z0-9_-]{1,48}$/;
const MEMORY_NAMESPACE = /^[A-Za-z0-9._-]{1,64}$/;
const PORT_METHODS = ["write", "search", "delete", "migrate"] as const;

export type MemoryFilter = Readonly<Record<string, string | number | boolean>>;

export type MemoryRow = {
  readonly id: string;
  readonly text: string;
  readonly metadata: JsonObject;
  readonly vector: readonly number[];
};

export type MemoryHit = {
  readonly id: string;
  readonly text: string;
  readonly metadata: JsonObject;
  readonly score: number;
};

export type MemoryHits = MemoryHit[] & { readonly fallback: boolean };

export type WriteOptions = { readonly runId: string | undefined };

export type DeleteOptions = { readonly ids?: readonly string[]; readonly runIds?: readonly string[] };

export type DeleteTargets = { readonly by: "ids" | "runIds"; readonly values: readonly string[] };

export type Embed = (texts: readonly string[], signal?: AbortSignal) => Promise<readonly (readonly number[])[]>;

export interface MemoryPort {
  write(
    tenant: string,
    namespace: string,
    items: readonly MemoryRow[],
    options: WriteOptions,
    signal?: AbortSignal,
  ): Promise<string[]>;
  search(
    tenant: string,
    namespace: string,
    vector: readonly number[],
    k: number,
    filter: MemoryFilter | undefined,
    signal?: AbortSignal,
  ): Promise<MemoryHit[]>;
  delete(tenant: string, namespace: string, options: DeleteOptions, signal?: AbortSignal): Promise<number>;
  migrate(options?: MigrateOptions): Promise<MigrationReport>;
}

export type MemoryOptions = {
  readonly name: string;
  readonly adapter: MemoryPort;
  readonly embed: Embed;
  readonly namespace?: string;
  readonly timeoutS?: number;
};

export type MemoryItem = { readonly id?: string; readonly text: string; readonly metadata?: JsonObject };

export type MemoryScopeOptions = { readonly tenant: string; readonly namespace?: string };

export type MemorySearchOptions = MemoryScopeOptions & { readonly k?: number; readonly filter?: MemoryFilter };

export type MemoryDeleteOptions = MemoryScopeOptions & DeleteOptions;

export function requireUniqueIds(ids: readonly string[]): void {
  if (new Set(ids).size !== ids.length) {
    throw new RangeError("a memory write takes each id once");
  }
}

export function requireVector(namespace: string, vector: readonly number[], dimensions: number): void {
  if (vector.length !== dimensions) {
    throw new MemoryDimensionMismatch(namespace, vector.length, dimensions);
  }
  if (!vector.every(Number.isFinite) || vector.every((component) => component === 0)) {
    throw new RangeError("a memory vector needs finite components and a direction");
  }
}

function boundedTargets(by: DeleteTargets["by"], values: readonly string[]): DeleteTargets {
  if (values.length < 1 || values.length > DELETE_MAX_TARGETS) {
    throw new RangeError(`delete ${by} must hold 1 to ${DELETE_MAX_TARGETS} entries`);
  }
  return { by, values };
}

export function requireDeleteTargets({ ids, runIds }: DeleteOptions): DeleteTargets {
  if (ids !== undefined && runIds === undefined) {
    return boundedTargets("ids", ids);
  }
  if (runIds !== undefined && ids === undefined) {
    return boundedTargets("runIds", runIds);
  }
  throw new RangeError("delete takes exactly one of ids and runIds");
}

function requireMatch(value: string, pattern: RegExp, field: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`${field} must be a string`);
  }
  if (!pattern.test(value)) {
    throw new RangeError(`${field} must match ${pattern.source}`);
  }
  return value;
}

function isMemoryPort(value: unknown): value is MemoryPort {
  return (
    typeof value === "object" &&
    value !== null &&
    PORT_METHODS.every((method) => typeof Reflect.get(value, method) === "function")
  );
}

function requireAccepted(call: JsonObject): void {
  try {
    callJson(call);
  } catch (error) {
    if (error instanceof CoreRejected && error.kind === INVALID_INPUT) {
      throw new RangeError(error.message, { cause: error });
    }
    throw error;
  }
}

function newItemId(): string {
  return crypto.randomUUID().replaceAll("-", "");
}

export class Memory {
  readonly name: string;
  readonly adapter: MemoryPort;
  readonly embed: Embed;
  readonly namespace: string;
  readonly timeoutS: number;

  constructor({ name, adapter, embed, namespace = DEFAULT_NAMESPACE, timeoutS = DEFAULT_TIMEOUT_S }: MemoryOptions) {
    if (!isMemoryPort(adapter)) {
      throw new TypeError(`adapter must implement ${PORT_METHODS.join(", ")}`);
    }
    if (typeof embed !== "function") {
      throw new TypeError("embed must be a function");
    }
    this.name = requireMatch(name, MEMORY_NAME, "name");
    this.namespace = requireMatch(namespace, MEMORY_NAMESPACE, "namespace");
    this.timeoutS = requireTimeoutS(timeoutS, "timeoutS");
    this.adapter = adapter;
    this.embed = embed;
  }

  async write(items: readonly MemoryItem[], { tenant, namespace }: MemoryScopeOptions): Promise<string[]> {
    const scope = this.#scope(tenant, namespace);
    requireAccepted({ type: "memory_items", items });
    const ids = items.map((item) => item.id ?? newItemId());
    return writeItems(this, scope, items, ids, undefined, undefined);
  }

  async search(query: string, { tenant, namespace, k = DEFAULT_K, filter }: MemorySearchOptions): Promise<MemoryHit[]> {
    const scope = this.#scope(tenant, namespace);
    requireAccepted({ type: "memory_query", query, k, ...(filter === undefined ? {} : { filter }) });
    return searchItems(this, scope, query, k, filter, undefined);
  }

  async delete({ tenant, namespace, ids, runIds }: MemoryDeleteOptions): Promise<number> {
    const scope = this.#scope(tenant, namespace);
    const { by, values } = requireDeleteTargets({ ids, runIds });
    const targets = by === "ids" ? { ids: values } : { runIds: values };
    return bounded(this.timeoutS, undefined, (bound) =>
      portCalled(this, () => this.adapter.delete(scope.tenant, scope.namespace, targets, bound)),
    );
  }

  #scope(tenant: string, namespace: string = this.namespace): MemoryScope {
    requireAccepted({ type: "check_tenant", tenant });
    requireAccepted({ type: "check_namespace", namespace });
    return { tenant, namespace };
  }
}
