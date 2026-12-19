import { MemoryExtensionMissing, StoreSchemaNewer, StoreSchemaOutdated, StoreUnavailable } from "../errors.ts";
import {
  BEGIN_READ_COMMITTED,
  inTransaction,
  isTransientDriverFailure,
  type PostgresPool,
  type Queryable,
} from "./postgres.ts";
import type { MigrateOptions, MigrationReport } from "./schema-version.ts";

export const MEMORY_SCHEMA_VERSION = 1;

const EMPTY_SCHEMA_VERSION = 0;
const MIN_DIMENSIONS = 1;
const MAX_DIMENSIONS = 2_000;
const MIN_EXTENSION_MAJOR = 0;
const MIN_EXTENSION_MINOR = 8;
export const MIN_EXTENSION_VERSION = `${MIN_EXTENSION_MAJOR}.${MIN_EXTENSION_MINOR}.0`;
const CREATE_EXTENSION = "CREATE EXTENSION vector";
const UPDATE_EXTENSION = "ALTER EXTENSION vector UPDATE";
const MIGRATE_COMMAND = "hawser-agents-migrate --postgres-env <ENV_VAR_WITH_DSN> --memory-dimensions";
const INDEX_LOCK_TIMEOUT = "2s";

const BOUND_INDEX_LOCK_WAIT = `SET LOCAL lock_timeout = '${INDEX_LOCK_TIMEOUT}'`;
const LOCK_SCHEMA = "SELECT pg_advisory_xact_lock(hashtext('hawser_agents_memory_schema'))";
const SELECT_EXTENSION_VERSION = "SELECT extversion FROM pg_extension WHERE extname = 'vector'";
const SELECT_SCHEMA_STATE =
  "SELECT to_regclass('hawser_agents_memory_schema') IS NOT NULL AS marked, ARRAY(SELECT d FROM unnest($1::integer[]) AS d WHERE to_regclass('hawser_agents_memory_hnsw_' || d) IS NOT NULL) AS indexed";
const SELECT_SCHEMA_VERSION = "SELECT version FROM hawser_agents_memory_schema";
const CREATE_SCHEMA_STATEMENTS: readonly string[] = [
  "CREATE TABLE hawser_agents_memory_schema (id boolean PRIMARY KEY DEFAULT true CHECK (id), version integer NOT NULL)",
  `CREATE TABLE hawser_agents_memory_namespaces (tenant text, namespace text, dims smallint NOT NULL CHECK (dims BETWEEN ${MIN_DIMENSIONS} AND ${MAX_DIMENSIONS}), items integer NOT NULL CHECK (items >= 0), PRIMARY KEY (tenant, namespace))`,
  "CREATE TABLE hawser_agents_memory (tenant text, namespace text, id text, text text NOT NULL, metadata jsonb NOT NULL, dims smallint NOT NULL, embedding vector NOT NULL, run_id text NULL, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (tenant, namespace, id), FOREIGN KEY (tenant, namespace) REFERENCES hawser_agents_memory_namespaces)",
  "CREATE INDEX hawser_agents_memory_run ON hawser_agents_memory (tenant, namespace, run_id) WHERE run_id IS NOT NULL",
  "CREATE INDEX hawser_agents_memory_metadata ON hawser_agents_memory USING gin (metadata jsonb_path_ops)",
  `INSERT INTO hawser_agents_memory_schema (version) VALUES (${MEMORY_SCHEMA_VERSION})`,
];

const CREATE_SCHEMA_STEP: MigrationStep = {
  description: `create memory schema version ${MEMORY_SCHEMA_VERSION}`,
  statements: CREATE_SCHEMA_STATEMENTS,
};

type SchemaState = { readonly version: number; readonly indexed: ReadonlySet<number> };

type MigrationStep = { readonly description: string; readonly statements: readonly string[] };

export type MemoryOperation = "write" | "search" | "delete" | "migrate";

export function isDimensions(dimensions: number): boolean {
  return Number.isSafeInteger(dimensions) && dimensions >= MIN_DIMENSIONS && dimensions <= MAX_DIMENSIONS;
}

export function requireDimensions(dimensions: number): number {
  if (!isDimensions(dimensions)) {
    throw new RangeError(`dimensions must be an integer from ${MIN_DIMENSIONS} to ${MAX_DIMENSIONS}`);
  }
  return dimensions;
}

function hnswIndexName(dimensions: number): string {
  return `hawser_agents_memory_hnsw_${dimensions}`;
}

function createHnswIndexStep(dimensions: number): MigrationStep {
  return {
    description: `create index ${hnswIndexName(dimensions)}`,
    statements: [
      `CREATE INDEX IF NOT EXISTS ${hnswIndexName(dimensions)} ON hawser_agents_memory USING hnsw ((embedding::vector(${dimensions})) vector_cosine_ops) WHERE dims = ${dimensions}`,
    ],
  };
}

function isSupportedExtension(version: string): boolean {
  const [major = 0, minor = 0] = version.split(".").map(Number);
  return major > MIN_EXTENSION_MAJOR || (major === MIN_EXTENSION_MAJOR && minor >= MIN_EXTENSION_MINOR);
}

async function requireExtension(database: Queryable): Promise<void> {
  const installed = (await database.query(SELECT_EXTENSION_VERSION)).rows.at(0);
  if (installed === undefined) {
    throw new MemoryExtensionMissing(CREATE_EXTENSION, MIN_EXTENSION_VERSION);
  }
  if (!isSupportedExtension(String(installed["extversion"]))) {
    throw new MemoryExtensionMissing(UPDATE_EXTENSION, MIN_EXTENSION_VERSION);
  }
}

async function schemaState(database: Queryable, dimensions: readonly number[]): Promise<SchemaState> {
  const state = (await database.query(SELECT_SCHEMA_STATE, [[...dimensions]])).rows.at(0);
  const marker = state?.["marked"] === true ? (await database.query(SELECT_SCHEMA_VERSION)).rows.at(0) : undefined;
  const indexed = state?.["indexed"];
  return {
    version: marker === undefined ? EMPTY_SCHEMA_VERSION : Number(marker["version"]),
    indexed: new Set(Array.isArray(indexed) ? indexed.map(Number) : []),
  };
}

function pendingSteps({ version, indexed }: SchemaState, dimensions: readonly number[]): MigrationStep[] {
  if (version > MEMORY_SCHEMA_VERSION) {
    throw new StoreSchemaNewer(version, MEMORY_SCHEMA_VERSION);
  }
  const createSchema = version === EMPTY_SCHEMA_VERSION ? [CREATE_SCHEMA_STEP] : [];
  return [...createSchema, ...dimensions.filter((each) => !indexed.has(each)).map(createHnswIndexStep)];
}

export async function unavailableWhenTransient<T>(operation: MemoryOperation, work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (error) {
    throw isTransientDriverFailure(error)
      ? new StoreUnavailable(`memory store unavailable during ${operation}`, { cause: error })
      : error;
  }
}

export async function migrateMemory(
  pool: PostgresPool,
  dimensions: readonly number[],
  { dryRun = false }: MigrateOptions = {},
): Promise<MigrationReport> {
  const indexedDimensions = [...new Set(dimensions.map(requireDimensions))];
  return unavailableWhenTransient("migrate", async () => {
    if (dryRun) {
      await requireExtension(pool);
      const state = await schemaState(pool, indexedDimensions);
      return {
        found: state.version,
        target: MEMORY_SCHEMA_VERSION,
        steps: pendingSteps(state, indexedDimensions).map(({ description }) => description),
        applied: false,
      };
    }
    return inTransaction(pool, BEGIN_READ_COMMITTED, async (client) => {
      await client.query(LOCK_SCHEMA);
      await requireExtension(client);
      const state = await schemaState(client, indexedDimensions);
      const steps = pendingSteps(state, indexedDimensions);
      if (steps.length > 0) {
        await client.query(BOUND_INDEX_LOCK_WAIT);
      }
      for (const statement of steps.flatMap((step) => step.statements)) {
        await client.query(statement);
      }
      return {
        found: state.version,
        target: MEMORY_SCHEMA_VERSION,
        steps: steps.map(({ description }) => description),
        applied: steps.length > 0,
      };
    });
  });
}

export async function requireMemorySchema(database: Queryable, dimensions: number): Promise<void> {
  await requireExtension(database);
  const { version, indexed } = await schemaState(database, [dimensions]);
  if (version > MEMORY_SCHEMA_VERSION) {
    throw new StoreSchemaNewer(version, MEMORY_SCHEMA_VERSION);
  }
  if (version < MEMORY_SCHEMA_VERSION || !indexed.has(dimensions)) {
    throw new StoreSchemaOutdated(version, MEMORY_SCHEMA_VERSION, `${MIGRATE_COMMAND} ${dimensions}`);
  }
}
