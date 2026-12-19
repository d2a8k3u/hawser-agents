import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { driveScenario, goldenPath, journalText, loadScenario, type Approver } from "../conformance/driver.ts";

const CONCURRENT_RUNS = 1_000;
const LATENCY_MS = 5;
const RSS_BUDGET_KIB_PER_RUN = 64;
const BYTES_PER_KIB = 1_024;
const TEST_TIMEOUT_MS = 120_000;

test("1,000 concurrent runs match golden within RSS budget", { timeout: TEST_TIMEOUT_MS }, async (t) => {
  const scenario = loadScenario("approve");
  const golden = readFileSync(goldenPath("approve"), "utf8");
  await driveScenario(scenario, { latencyMs: LATENCY_MS });
  const baselineRss = process.memoryUsage().rss;
  const allWaiting = Promise.withResolvers<"waiting">();
  const release = Promise.withResolvers<void>();
  let waiting = 0;
  const approveAfterRelease: Approver = async (_callId, approval) => {
    waiting += 1;
    if (waiting === CONCURRENT_RUNS) {
      allWaiting.resolve("waiting");
    }
    await release.promise;
    return approval;
  };

  const runs = Promise.all(
    Array.from({ length: CONCURRENT_RUNS }, () =>
      driveScenario(scenario, { approver: approveAfterRelease, latencyMs: LATENCY_MS }),
    ),
  );
  const reached = await Promise.race([allWaiting.promise, runs.then(() => "finished" as const)]);
  assert.equal(reached, "waiting", "runs finished before all of them awaited approval");
  const kibPerRun = (process.memoryUsage().rss - baselineRss) / BYTES_PER_KIB / CONCURRENT_RUNS;
  release.resolve();
  const drives = await runs;
  t.diagnostic(`${kibPerRun.toFixed(2)} KiB per suspended run`);

  assert.ok(kibPerRun <= RSS_BUDGET_KIB_PER_RUN, `${kibPerRun.toFixed(1)} KiB per run`);
  assert.equal(drives.length, CONCURRENT_RUNS);
  assert.ok(drives.every((drive) => journalText(drive) === golden));
});
