import type { TestContext } from "node:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import pg from "pg";

import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import type { Store, StoreOptions } from "../src/stores/store.ts";
import { createTestDatabase } from "./pg.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const ROW_QUERIES = ["SELECT * FROM hawser_agents_runs", "SELECT * FROM hawser_agents_entries"];
const JOURNAL_FILE = "journal.db";

export type StoreUnderTest = {
  readonly kind: "sqlite" | "postgres";
  readonly store: Store;
  rows(): Promise<unknown[]>;
  storedTexts(): Promise<string[]>;
};

export type SqliteStoreUnderTest = StoreUnderTest & {
  readonly store: SqliteStore;
  readonly file: string;
};

export type PostgresStoreUnderTest = StoreUnderTest & {
  readonly store: PostgresStore;
  readonly pool: pg.Pool;
};

export function sqliteStore(t: TestContext, options: StoreOptions = {}): SqliteStoreUnderTest {
  const directory = temporaryDirectory(t);
  const file = join(directory, JOURNAL_FILE);
  const store = new SqliteStore(file, options);
  return {
    kind: "sqlite",
    store,
    file,
    rows: async () => {
      const inspector = openJournalDatabase(file);
      try {
        return ROW_QUERIES.flatMap((query) => inspector.prepare(query).all());
      } finally {
        inspector.close();
      }
    },
    storedTexts: async () =>
      readdirSync(directory)
        .filter((name) => name.startsWith(JOURNAL_FILE))
        .map((name) => readFileSync(join(directory, name)).toString("latin1")),
  };
}

export async function postgresStore(t: TestContext, options: StoreOptions = {}): Promise<PostgresStoreUnderTest> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  const store = new PostgresStore(pool, options);
  await store.createSchema();
  const rows = async (): Promise<unknown[]> =>
    (await Promise.all(ROW_QUERIES.map((query) => pool.query(query)))).flatMap((result) => result.rows);
  return {
    kind: "postgres",
    store,
    pool,
    rows,
    storedTexts: async () => (await rows()).map((row) => JSON.stringify(row)),
  };
}
