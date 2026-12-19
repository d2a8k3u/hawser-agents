import type { JsonObject, MemoryRoute } from "./core.ts";
import { CoreDefect, MemoryDimensionMismatch, MemoryExtensionMissing, MemoryIdExists } from "./errors.ts";
import { DEFAULT_K, type Memory, type MemoryFilter, type MemoryHit, type MemoryItem } from "./memory.ts";
import { searchItems, writeItems } from "./memory-calls.ts";

export const MEMORY_UNAVAILABLE = "memory_unavailable";

export type MemoryAnswer = { readonly output: JsonObject; readonly fallback: boolean | undefined };

export type MemoryRequest =
  | { readonly op: "write"; readonly items: readonly MemoryItem[]; readonly ids: readonly string[] }
  | { readonly op: "search"; readonly query: string; readonly k: number; readonly filter: MemoryFilter | undefined };

const FAILURE_CODES: readonly (readonly [abstract new (...args: never[]) => Error, string])[] = [
  [MemoryDimensionMismatch, "memory_dimension_mismatch"],
  [MemoryExtensionMissing, "memory_extension_missing"],
  [MemoryIdExists, "memory_id_exists"],
];

export function memoryRequest(route: MemoryRoute, args: JsonObject): MemoryRequest {
  if (route.op === "search") {
    return {
      op: "search",
      query: args["query"] as string,
      k: (args["k"] as number | undefined) ?? DEFAULT_K,
      filter: args["filter"] as MemoryFilter | undefined,
    };
  }
  const items = args["items"] as readonly MemoryItem[];
  if (route.ids?.length !== items.length) {
    throw new CoreDefect(`core routed a memory write of ${items.length} items with ${route.ids?.length ?? 0} ids`);
  }
  return { op: "write", items, ids: route.ids };
}

function isFallback(hits: readonly MemoryHit[]): boolean {
  return Reflect.get(hits, "fallback") === true;
}

export async function answerMemory(
  memory: Memory,
  tenant: string,
  namespace: string,
  request: MemoryRequest,
  runId: string,
  signal: AbortSignal,
): Promise<MemoryAnswer> {
  const scope = { tenant, namespace };
  if (request.op === "write") {
    const ids = await writeItems(memory, scope, request.items, request.ids, runId, signal);
    return { output: { ids }, fallback: undefined };
  }
  const hits = await searchItems(memory, scope, request.query, request.k, request.filter, signal);
  return {
    output: { hits: hits.map(({ id, text, metadata, score }) => ({ id, text, metadata, score })) },
    fallback: isFallback(hits),
  };
}

export function memoryFailureCode(error: unknown): string {
  return FAILURE_CODES.find(([type]) => error instanceof type)?.[1] ?? MEMORY_UNAVAILABLE;
}
