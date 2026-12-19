import { untilAborted } from "./cancel.ts";
import {
  MemoryDimensionMismatch,
  MemoryExtensionMissing,
  MemoryIdExists,
  MemoryUnavailable,
  StoreSchemaNewer,
  StoreSchemaOutdated,
} from "./errors.ts";
import type { Embed, MemoryFilter, MemoryHit, MemoryItem, MemoryPort } from "./memory.ts";

const MS_PER_S = 1_000;

const PORT_OUTCOMES: readonly (abstract new (...args: never[]) => Error)[] = [
  MemoryDimensionMismatch,
  MemoryExtensionMissing,
  MemoryIdExists,
  MemoryUnavailable,
  StoreSchemaOutdated,
  StoreSchemaNewer,
];

export type MemoryBinding = {
  readonly name: string;
  readonly adapter: MemoryPort;
  readonly embed: Embed;
  readonly timeoutS: number;
};

export type MemoryScope = { readonly tenant: string; readonly namespace: string };

export async function portCalled<T>(memory: MemoryBinding, call: () => Promise<T>): Promise<T> {
  try {
    return await call();
  } catch (error) {
    if (PORT_OUTCOMES.some((outcome) => error instanceof outcome)) {
      throw error;
    }
    throw new MemoryUnavailable(`memory '${memory.name}' adapter failed`, { cause: error });
  }
}

export async function bounded<T>(
  timeoutS: number,
  signal: AbortSignal | undefined,
  work: (bound: AbortSignal) => Promise<T>,
): Promise<T> {
  signal?.throwIfAborted();
  const bound = new AbortController();
  const timer = setTimeout(
    () => bound.abort(new MemoryUnavailable(`memory call exceeded timeoutS ${timeoutS}`)),
    timeoutS * MS_PER_S,
  );
  const abandon = (): void => bound.abort(signal?.reason);
  signal?.addEventListener("abort", abandon, { once: true });
  try {
    return await untilAborted(work(bound.signal), bound.signal);
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", abandon);
  }
}

async function embedded(
  memory: MemoryBinding,
  texts: readonly string[],
  signal: AbortSignal,
): Promise<readonly (readonly number[])[]> {
  let vectors: readonly (readonly number[])[];
  try {
    vectors = await memory.embed(texts, signal);
  } catch (error) {
    throw new MemoryUnavailable(`memory '${memory.name}' embedder failed`, { cause: error });
  }
  if (!Array.isArray(vectors) || vectors.length !== texts.length) {
    throw new MemoryUnavailable(`embed must return one vector per text, ${texts.length} in all`);
  }
  return vectors;
}

export function writeItems(
  memory: MemoryBinding,
  { tenant, namespace }: MemoryScope,
  items: readonly MemoryItem[],
  ids: readonly string[],
  runId: string | undefined,
  signal: AbortSignal | undefined,
): Promise<string[]> {
  return bounded(memory.timeoutS, signal, async (bound) => {
    const vectors = await embedded(
      memory,
      items.map((item) => item.text),
      bound,
    );
    bound.throwIfAborted();
    const rows = items.map((item, index) => ({
      id: ids[index],
      text: item.text,
      metadata: item.metadata ?? {},
      vector: vectors[index],
    }));
    return portCalled(memory, () => memory.adapter.write(tenant, namespace, rows, { runId }, bound));
  });
}

export function searchItems(
  memory: MemoryBinding,
  { tenant, namespace }: MemoryScope,
  query: string,
  k: number,
  filter: MemoryFilter | undefined,
  signal: AbortSignal | undefined,
): Promise<MemoryHit[]> {
  return bounded(memory.timeoutS, signal, async (bound) => {
    const [vector] = await embedded(memory, [query], bound);
    bound.throwIfAborted();
    return portCalled(memory, () => memory.adapter.search(tenant, namespace, vector, k, filter, bound));
  });
}
