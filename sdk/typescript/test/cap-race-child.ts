import { randomUUID } from "node:crypto";
import { once } from "node:events";

import { TenantRunCap } from "../src/errors.ts";
import { openStore } from "./crash-child.ts";

export const RACE_TENANT = "race-tenant";
export const READY_SIGNAL = "ready";

export type CapRaceOutcome = {
  readonly accepted: number;
  readonly capped: number;
  readonly failed: readonly string[];
};

const JOURNAL_VERSION = 0;

async function main([spec, tenantRunCap, creates]: readonly string[]): Promise<void> {
  const opened = openStore(spec, { tenantRunCap: Number(tenantRunCap) });
  await opened.store.load(RACE_TENANT, randomUUID());
  process.stdout.write(`${READY_SIGNAL}\n`);
  await once(process.stdin, "data");

  const settled = await Promise.allSettled(
    Array.from({ length: Number(creates) }, () =>
      opened.store.create(RACE_TENANT, randomUUID(), ["start"], JOURNAL_VERSION, false, undefined),
    ),
  );
  await opened.close();

  const rejections = settled.flatMap((outcome) => (outcome.status === "rejected" ? [outcome.reason as unknown] : []));
  const outcome: CapRaceOutcome = {
    accepted: settled.length - rejections.length,
    capped: rejections.filter((reason) => reason instanceof TenantRunCap).length,
    failed: rejections.filter((reason) => !(reason instanceof TenantRunCap)).map(String),
  };
  process.stdout.write(`${JSON.stringify(outcome)}\n`);
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
