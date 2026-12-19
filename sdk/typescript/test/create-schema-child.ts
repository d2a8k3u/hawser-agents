import { once } from "node:events";

import { SqliteStore } from "../src/stores/sqlite.ts";

export const READY_SIGNAL = "ready";

async function main([path]: readonly string[]): Promise<void> {
  const store = new SqliteStore(path);
  process.stdout.write(`${READY_SIGNAL}\n`);
  await once(process.stdin, "data");
  await store.createSchema();
  store.close();
  process.stdout.write("{}\n");
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
