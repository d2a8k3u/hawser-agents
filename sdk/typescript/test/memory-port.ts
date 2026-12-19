import type { JsonObject } from "../src/core.ts";
import { MemoryIdExists } from "../src/errors.ts";
import {
  requireDeleteTargets,
  requireUniqueIds,
  requireVector,
  type DeleteOptions,
  type MemoryFilter,
  type MemoryHit,
  type MemoryPort,
  type MemoryRow,
  type WriteOptions,
} from "../src/memory.ts";
import { MEMORY_SCHEMA_VERSION } from "../src/stores/memory-schema.ts";
import type { MigrationReport } from "../src/stores/schema-version.ts";

type Stored = {
  readonly text: string;
  readonly metadata: JsonObject;
  readonly vector: readonly number[];
  readonly runId: string | undefined;
};

type Namespace = {
  readonly dimensions: number;
  readonly items: Map<string, Stored>;
};

function dot(left: readonly number[], right: readonly number[]): number {
  return left.reduce((sum, value, index) => sum + value * (right[index] ?? 0), 0);
}

function cosineSimilarity(left: readonly number[], right: readonly number[]): number {
  return dot(left, right) / Math.sqrt(dot(left, left) * dot(right, right));
}

function contains(metadata: JsonObject, filter: MemoryFilter | undefined): boolean {
  return Object.entries(filter ?? {}).every(([key, value]) => metadata[key] === value);
}

export class ExactMemory implements MemoryPort {
  readonly #namespaces = new Map<string, Namespace>();

  async write(
    tenant: string,
    namespace: string,
    items: readonly MemoryRow[],
    { runId }: WriteOptions,
  ): Promise<string[]> {
    const first = items.at(0);
    if (first === undefined) {
      return [];
    }
    requireUniqueIds(items.map((item) => item.id));
    const key = JSON.stringify([tenant, namespace]);
    const held = this.#namespaces.get(key) ?? { dimensions: first.vector.length, items: new Map<string, Stored>() };
    for (const item of items) {
      requireVector(namespace, item.vector, held.dimensions);
    }
    const ownedElsewhere = items
      .filter((item) => runId !== undefined && held.items.has(item.id) && held.items.get(item.id)?.runId !== runId)
      .map((item) => item.id);
    if (ownedElsewhere.length > 0) {
      throw new MemoryIdExists(ownedElsewhere);
    }
    for (const { id, text, metadata, vector } of items) {
      held.items.set(id, { text, metadata, vector, runId });
    }
    this.#namespaces.set(key, held);
    return items.map((item) => item.id);
  }

  async search(
    tenant: string,
    namespace: string,
    vector: readonly number[],
    k: number,
    filter: MemoryFilter | undefined,
  ): Promise<MemoryHit[]> {
    const held = this.#namespaces.get(JSON.stringify([tenant, namespace]));
    if (held === undefined) {
      return [];
    }
    requireVector(namespace, vector, held.dimensions);
    return [...held.items]
      .filter(([, item]) => contains(item.metadata, filter))
      .map(([id, { text, metadata, vector: stored }]) => {
        return { id, text, metadata, score: cosineSimilarity(stored, vector) };
      })
      .sort((left, right) => right.score - left.score || Number(left.id > right.id) - Number(left.id < right.id))
      .slice(0, k);
  }

  async delete(tenant: string, namespace: string, options: DeleteOptions): Promise<number> {
    const targets = requireDeleteTargets(options);
    const held = this.#namespaces.get(JSON.stringify([tenant, namespace]));
    if (held === undefined) {
      return 0;
    }
    const doomed = [...held.items]
      .filter(([id, { runId }]) => {
        const target = targets.by === "ids" ? id : runId;
        return target !== undefined && targets.values.includes(target);
      })
      .map(([id]) => id);
    for (const id of doomed) {
      held.items.delete(id);
    }
    return doomed.length;
  }

  async migrate(): Promise<MigrationReport> {
    return { found: MEMORY_SCHEMA_VERSION, target: MEMORY_SCHEMA_VERSION, steps: [], applied: false };
  }
}
