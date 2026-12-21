import { randomBytes } from "node:crypto";
import type { TestOptions } from "node:test";

import pg from "pg";

const DSN_VARIABLE = "HAWSER_AGENTS_PG_DSN";
const SKIP_VARIABLE = "HAWSER_AGENTS_SKIP_POSTGRES";
const SKIP_ENABLED = "1";
const DATABASE_PREFIX = "hawser_agents_ts_";
const DATABASE_SUFFIX_BYTES = 8;

const skippingPostgres = process.env[SKIP_VARIABLE] === SKIP_ENABLED;

export const needsPostgres: TestOptions = {
  skip: skippingPostgres ? `${SKIP_VARIABLE}=${SKIP_ENABLED}` : false,
};

export const STORE_TABLES = ["hawser_agents_runs", "hawser_agents_entries", "hawser_agents_tenants"];

const CATALOG_QUERIES = {
  columns:
    "SELECT table_name, column_name, ordinal_position, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position",
  indexes: "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY indexname",
  constraints:
    "SELECT conrelid::regclass::text AS table_name, conname, pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE connamespace = 'public'::regnamespace ORDER BY 1, 2",
  extensions: "SELECT extname, extversion FROM pg_extension ORDER BY extname",
};
const SELECT_TABLE_ROWS =
  "SELECT format('SELECT to_jsonb(row)::text AS stored FROM %s AS row ORDER BY 1', format('%I.%I', schemaname, tablename)) AS query, tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename";

type Queryable = {
  query(text: string): Promise<{ readonly rows: readonly Record<string, unknown>[] }>;
};

export type DatabaseSnapshot = {
  readonly catalog: Readonly<Record<string, unknown>>;
  readonly tables: Readonly<Record<string, unknown>>;
};

export async function snapshotDatabase(database: Queryable): Promise<DatabaseSnapshot> {
  const catalog = await Promise.all(
    Object.entries(CATALOG_QUERIES).map(async ([name, query]) => [name, (await database.query(query)).rows] as const),
  );
  const tables = await Promise.all(
    (await database.query(SELECT_TABLE_ROWS)).rows.map(async ({ query, tablename }) => [
      tablename,
      (await database.query(String(query))).rows.map(({ stored }) => stored),
    ]),
  );
  return { catalog: Object.fromEntries(catalog), tables: Object.fromEntries(tables) };
}

export type TestDatabase = {
  readonly connectionString: string;
  drop(): Promise<void>;
};

function adminConnectionString(): string {
  if (skippingPostgres) {
    throw new Error(`a test reached Postgres under ${SKIP_VARIABLE}=${SKIP_ENABLED}; pass needsPostgres to its test()`);
  }
  const dsn = process.env[DSN_VARIABLE];
  if (dsn === undefined || dsn === "") {
    throw new Error(`${DSN_VARIABLE} is not set; start Postgres with scripts/pg-test.sh up and export its DSN`);
  }
  return dsn;
}

async function runAdminStatement(adminDsn: string, statement: string): Promise<void> {
  const client = new pg.Client({ connectionString: adminDsn });
  await client.connect();
  try {
    await client.query(statement);
  } finally {
    await client.end();
  }
}

export async function createTestDatabase(): Promise<TestDatabase> {
  const adminDsn = adminConnectionString();
  const name = `${DATABASE_PREFIX}${randomBytes(DATABASE_SUFFIX_BYTES).toString("hex")}`;
  await runAdminStatement(adminDsn, `CREATE DATABASE ${name}`);

  const databaseUrl = new URL(adminDsn);
  databaseUrl.pathname = `/${name}`;

  return {
    connectionString: databaseUrl.href,
    drop: () => runAdminStatement(adminDsn, `DROP DATABASE ${name}`),
  };
}
