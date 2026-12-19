import type { JsonObject } from "../core.ts";
import { MemoryDimensionMismatch, MemoryIdExists } from "../errors.ts";
import { logDebug } from "../log.ts";
import {
  requireDeleteTargets,
  requireUniqueIds,
  requireVector,
  type DeleteOptions,
  type MemoryFilter,
  type MemoryHits,
  type MemoryPort,
  type MemoryRow,
  type WriteOptions,
} from "../memory.ts";
import type { Row } from "./journal-rows.ts";
import {
  migrateMemory,
  requireDimensions,
  requireMemorySchema,
  unavailableWhenTransient,
  type MemoryOperation,
} from "./memory-schema.ts";
import { BEGIN_READ_COMMITTED, inTransaction, type PostgresPool } from "./postgres.ts";
import type { MigrateOptions, MigrationReport } from "./schema-version.ts";

export const EXACT_SCAN_MAX_ITEMS = 5_000;

const BEGIN_READ_ONLY = "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY";
const SELECT_NAMESPACE_DIMENSIONS =
  "SELECT dims FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2";
const FALLBACK_EVENT = "memory_search_fallback";
const FILTERED_HNSW_EF_SEARCH = 100;
const UNFILTERED_HNSW_EF_SEARCH = 400;
const PIN_INDEX_ORDER = "SET LOCAL enable_sort = off";
const PIN_CUSTOM_PLAN = "SET LOCAL plan_cache_mode = force_custom_plan";

const HNSW_MAX_SCAN_TUPLES = 100_000;
export const FALLBACK_SCAN_MAX_ROWS = HNSW_MAX_SCAN_TUPLES;

function hnswScanSettings(efSearch: number): readonly string[] {
  return [
    "SET LOCAL hnsw.iterative_scan = strict_order",
    `SET LOCAL hnsw.ef_search = ${efSearch}`,
    `SET LOCAL hnsw.max_scan_tuples = ${HNSW_MAX_SCAN_TUPLES}`,
    "SET LOCAL hnsw.scan_mem_multiplier = 4",
  ];
}

function requireRowCap(rows: number): number {
  if (!Number.isSafeInteger(rows) || rows < 1) {
    throw new RangeError(`fallbackScanMaxRows must be a whole number of at least 1, got ${rows}`);
  }
  return rows;
}

const FILTERED_HNSW_SCAN_SETTINGS: readonly string[] = [...hnswScanSettings(FILTERED_HNSW_EF_SEARCH), PIN_CUSTOM_PLAN];
const UNFILTERED_HNSW_SCAN_SETTINGS: readonly string[] = [
  ...hnswScanSettings(UNFILTERED_HNSW_EF_SEARCH),
  PIN_INDEX_ORDER,
  PIN_CUSTOM_PLAN,
];

export type PostgresMemoryOptions = { readonly dimensions: number; readonly fallbackScanMaxRows?: number };

type ItemStatements = {
  readonly lockNamespace: string;
  readonly upsertItems: string;
  readonly insertOwnItems: string;
  readonly exact: string;
  readonly exactFiltered: string;
  readonly approximate: string;
  readonly approximateFiltered: string;
};

function deleteItems(column: "id" | "run_id"): string {
  return `
WITH writers_wait AS (
  SELECT 1 FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2 FOR UPDATE
), gone AS (
  DELETE FROM hawser_agents_memory
  WHERE tenant = $1 AND namespace = $2 AND ${column} = ANY($3::text[]) AND EXISTS (SELECT 1 FROM writers_wait)
  RETURNING 1
)
UPDATE hawser_agents_memory_namespaces SET items = items - (SELECT count(*) FROM gone)
WHERE tenant = $1 AND namespace = $2
RETURNING (SELECT count(*) FROM gone) AS deleted`;
}

const DELETE_BY = { ids: deleteItems("id"), runIds: deleteItems("run_id") } as const;

function itemStatements(dimensions: number): ItemStatements {
  const typed = `vector(${dimensions})`;
  const distance = `embedding::${typed} <=> $3::text::${typed}`;
  const writeItems = (ownedByWriter: string): string => `
WITH ins AS (
  INSERT INTO hawser_agents_memory (tenant, namespace, id, text, metadata, dims, embedding, run_id)
  SELECT $1, $2, item.id, item.text, item.metadata::jsonb, ${dimensions}, item.embedding::${typed}, $7::text
  FROM unnest($3::text[], $4::text[], $5::text[], $6::text[]) AS item(id, text, metadata, embedding)
  ON CONFLICT (tenant, namespace, id) DO UPDATE
  SET text = EXCLUDED.text, metadata = EXCLUDED.metadata, embedding = EXCLUDED.embedding, run_id = EXCLUDED.run_id, created_at = now()${ownedByWriter}
  RETURNING id, (xmax = 0) AS new
)
UPDATE hawser_agents_memory_namespaces SET items = items + (SELECT count(*) FILTER (WHERE new) FROM ins)
WHERE tenant = $1 AND namespace = $2
RETURNING (SELECT array_agg(id) FROM ins) AS ids`;
  const exact = (filter: string): string => `
WITH ns AS (
  SELECT dims, items FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2
), c AS MATERIALIZED (
  SELECT id, text, metadata, embedding FROM hawser_agents_memory
  WHERE tenant = $1 AND namespace = $2${filter}
    AND EXISTS (SELECT 1 FROM ns WHERE dims = ${dimensions} AND ($5::integer IS NULL OR items <= $5))
  LIMIT $6::integer
), hits AS (
  SELECT id, text, metadata, 1 - (embedding::${typed} <=> (SELECT $3::text::${typed})) AS score
  FROM c ORDER BY score DESC, id LIMIT $4
)
SELECT ns.dims, ns.items, hits.id, hits.text, hits.metadata, hits.score
FROM ns LEFT JOIN hits ON true
ORDER BY hits.score DESC, hits.id`;
  const approximate = (filter: string): string => `
SELECT id, text, metadata, 1 - (${distance}) AS score
FROM hawser_agents_memory
WHERE tenant = $1 AND namespace = $2 AND dims = ${dimensions}${filter}
ORDER BY ${distance} LIMIT $4`;
  return {
    lockNamespace: `
INSERT INTO hawser_agents_memory_namespaces AS held (tenant, namespace, dims, items) VALUES ($1, $2, ${dimensions}, 0)
ON CONFLICT (tenant, namespace) DO UPDATE SET items = held.items
WHERE held.tenant = $1 AND held.dims = ${dimensions}
RETURNING dims`,
    upsertItems: writeItems(""),
    insertOwnItems: writeItems("\n  WHERE hawser_agents_memory.run_id = EXCLUDED.run_id"),
    exact: exact(""),
    exactFiltered: exact(" AND metadata @> $7::jsonb"),
    approximate: approximate(""),
    approximateFiltered: approximate(" AND metadata @> $5::jsonb"),
  };
}

function vectorText(vector: readonly number[]): string {
  return `[${vector.join(",")}]`;
}

function boundFilter(filter: MemoryFilter | undefined): string[] {
  return filter === undefined || Object.keys(filter).length === 0 ? [] : [JSON.stringify(filter)];
}

function metadataOf(row: Row): JsonObject {
  const metadata = row["metadata"];
  if (typeof metadata !== "object" || metadata === null || Array.isArray(metadata)) {
    throw new TypeError(`memory item ${String(row["id"])} holds metadata that is not an object`);
  }
  return { ...metadata };
}

function searchHits(rows: readonly Row[], fallback: boolean): MemoryHits {
  const hits = rows
    .filter((row) => row["id"] !== null)
    .map((row) => ({
      id: String(row["id"]),
      text: String(row["text"]),
      metadata: metadataOf(row),
      score: Number(row["score"]),
    }));
  return Object.assign(hits, { fallback });
}

export class PostgresMemory implements MemoryPort {
  readonly #pool: PostgresPool;
  readonly #dimensions: number;
  readonly #fallbackScanMaxRows: number;
  readonly #statements: ItemStatements;
  #ready = false;

  constructor(
    pool: PostgresPool,
    { dimensions, fallbackScanMaxRows = FALLBACK_SCAN_MAX_ROWS }: PostgresMemoryOptions,
  ) {
    this.#dimensions = requireDimensions(dimensions);
    this.#fallbackScanMaxRows = requireRowCap(fallbackScanMaxRows);
    this.#statements = itemStatements(dimensions);
    this.#pool = pool;
  }

  migrate(options: MigrateOptions = {}): Promise<MigrationReport> {
    return migrateMemory(this.#pool, [this.#dimensions], options);
  }

  async write(
    tenant: string,
    namespace: string,
    items: readonly MemoryRow[],
    { runId }: WriteOptions,
    signal?: AbortSignal,
  ): Promise<string[]> {
    if (items.length === 0) {
      return [];
    }
    const ids = items.map((item) => item.id);
    requireUniqueIds(ids);
    for (const item of items) {
      requireVector(namespace, item.vector, this.#dimensions);
    }
    const writeItems = runId === undefined ? this.#statements.upsertItems : this.#statements.insertOwnItems;
    return this.#whenReady("write", () =>
      inTransaction(this.#pool, BEGIN_READ_COMMITTED, async (client) => {
        const locked = await client.query(this.#statements.lockNamespace, [tenant, namespace]);
        if (locked.rows.length === 0) {
          const held = await client.query(SELECT_NAMESPACE_DIMENSIONS, [tenant, namespace]);
          throw new MemoryDimensionMismatch(namespace, this.#dimensions, Number(held.rows.at(0)?.["dims"]));
        }
        const written = await client.query(writeItems, [
          tenant,
          namespace,
          ids,
          items.map((item) => item.text),
          items.map((item) => JSON.stringify(item.metadata)),
          items.map((item) => vectorText(item.vector)),
          runId ?? null,
        ]);
        const stored = written.rows.at(0)?.["ids"];
        const storedIds = new Set(Array.isArray(stored) ? stored : []);
        const ownedElsewhere = ids.filter((id) => !storedIds.has(id));
        if (ownedElsewhere.length > 0) {
          throw new MemoryIdExists(ownedElsewhere);
        }
        return ids;
      }, signal),
    );
  }

  async search(
    tenant: string,
    namespace: string,
    vector: readonly number[],
    k: number,
    filter: MemoryFilter | undefined,
    signal?: AbortSignal,
  ): Promise<MemoryHits> {
    requireVector(namespace, vector, this.#dimensions);
    const bound = boundFilter(filter);
    const filtered = bound.length > 0;
    const exact = filtered ? this.#statements.exactFiltered : this.#statements.exact;
    const approximate = filtered ? this.#statements.approximateFiltered : this.#statements.approximate;
    const query = [tenant, namespace, vectorText(vector), k];
    return this.#whenReady("search", async () => {
      const probed = await this.#pool.query(exact, [...query, EXACT_SCAN_MAX_ITEMS, null, ...bound]);
      const held = probed.rows.at(0);
      if (held === undefined) {
        return searchHits([], false);
      }
      if (Number(held["dims"]) !== this.#dimensions) {
        throw new MemoryDimensionMismatch(namespace, this.#dimensions, Number(held["dims"]));
      }
      if (Number(held["items"]) <= EXACT_SCAN_MAX_ITEMS) {
        return searchHits(probed.rows, false);
      }
      return inTransaction(this.#pool, BEGIN_READ_ONLY, async (client) => {
        for (const setting of filtered ? FILTERED_HNSW_SCAN_SETTINGS : UNFILTERED_HNSW_SCAN_SETTINGS) {
          await client.query(setting);
        }
        const nearest = await client.query(approximate, [...query, ...bound]);
        if (nearest.rows.length >= k) {
          return searchHits(nearest.rows, false);
        }
        logDebug(FALLBACK_EVENT, { tenant, namespace });
        const scanned = await client.query(exact, [...query, null, this.#fallbackScanMaxRows, ...bound]);
        return searchHits(scanned.rows, true);
      }, signal);
    });
  }

  async delete(tenant: string, namespace: string, options: DeleteOptions): Promise<number> {
    const targets = requireDeleteTargets(options);
    return this.#whenReady("delete", async () => {
      const deleted = await this.#pool.query(DELETE_BY[targets.by], [tenant, namespace, [...targets.values]]);
      return Number(deleted.rows.at(0)?.["deleted"] ?? 0);
    });
  }

  #whenReady<T>(operation: MemoryOperation, work: () => Promise<T>): Promise<T> {
    return unavailableWhenTransient(operation, async () => {
      await this.#requireReady();
      return work();
    });
  }

  async #requireReady(): Promise<void> {
    if (this.#ready) {
      return;
    }
    await requireMemorySchema(this.#pool, this.#dimensions);
    this.#ready = true;
  }
}
