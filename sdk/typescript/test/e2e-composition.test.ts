import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { RunNotFound } from "../src/errors.ts";
import type { MemoryHit } from "../src/memory.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import type { Store } from "../src/stores/store.ts";
import { fake } from "./agent-helpers.ts";
import { Child, executions } from "./child-process.ts";
import { PARKED_SIGNAL } from "./crash-child.ts";
import {
  CANARY,
  DESK_INPUT,
  FANOUT_INPUT,
  MEMORY_QUERY,
  REPORT_CALL_ID,
  SECRET_NAME,
  TENANT,
  deskScript,
  loadSystem,
  type System,
} from "./e2e-composition-child.ts";
import { ExactMemory } from "./memory-port.ts";
import { STORE_TABLES, createTestDatabase, needsPostgres } from "./pg.ts";
import { canaryHits, spanCapture, spanText } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";
import { postgresMemory } from "./tree-crash-child.ts";

const CHILD_ENTRY = fileURLToPath(new URL("./e2e-composition-child.ts", import.meta.url));
const PARK_BUDGET_MS = 30_000;
const OTHER_TENANT = "b";
const PLACEHOLDER = `[REDACTED:${SECRET_NAME}]`;
const DESK_OUTPUT = `Filed: Report sent: sunny report filed with key ${PLACEHOLDER}`;
const FANOUT_OUTPUT = JSON.stringify(Object.values(FANOUT_INPUT).map((city) => `18 celsius in ${city}`));

type Journals = Record<string, readonly string[]>;

type Finished = { readonly desk: RunResult; readonly fanout: RunResult; readonly journals: Journals };

function inAnyCompletionOrder(entries: readonly string[]): string[] {
  return entries
    .map((entry) => {
      const { seq: _seq, ...unsequenced } = JSON.parse(entry) as Record<string, unknown>;
      return JSON.stringify(unsequenced);
    })
    .sort();
}

async function treeJournals(system: System, store: Store, rootId: string, fanoutId: string): Promise<Journals> {
  const runIds = [
    ...(await system.desk.treeRunIds(rootId, { tenant: TENANT })),
    ...(await system.fanout.treeRunIds(fanoutId, { tenant: TENANT })),
  ];
  const journals: Journals = {};
  for (const runId of runIds) {
    const journal = await store.load(TENANT, runId);
    assert.ok(journal !== undefined, `run ${runId} has no journal`);
    const parallelStepsFinishInAnyOrder = runId === fanoutId;
    journals[runId] = parallelStepsFinishInAnyOrder ? inAnyCompletionOrder(journal.entries) : journal.entries;
  }
  return journals;
}

async function approveThenFanOut(system: System, store: Store, rootId: string, fanoutId: string): Promise<Finished> {
  const desk = await system.desk.approve(rootId, REPORT_CALL_ID, { tenant: TENANT });
  const fanout = await system.fanout.run(FANOUT_INPUT, { runId: fanoutId, tenant: TENANT });
  return { desk, fanout, journals: await treeJournals(system, store, rootId, fanoutId) };
}

async function uninterrupted(t: TestContext, rootId: string, fanoutId: string, executionLog: string): Promise<Finished> {
  const provider = await fake(t, { respond: deskScript });
  const store = new InMemoryStore();
  const system = loadSystem(store, provider.url, executionLog, new ExactMemory());
  await system.desk.run(DESK_INPUT, { runId: rootId, tenant: TENANT });
  return approveThenFanOut(system, store, rootId, fanoutId);
}

async function vectorDatabase(t: TestContext): Promise<{ readonly dsn: string; readonly pool: pg.Pool }> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  await pool.query("CREATE EXTENSION vector");
  return { dsn: database.connectionString, pool };
}

async function reached(signalled: Promise<boolean>): Promise<boolean> {
  const budget = AbortSignal.timeout(PARK_BUDGET_MS);
  const timedOut = new Promise<boolean>((resolve) => budget.addEventListener("abort", () => resolve(false)));
  return Promise.race([signalled, timedOut]);
}

async function rowTexts(pool: pg.Pool, tables: readonly string[]): Promise<string[]> {
  const results = await Promise.all(tables.map((table) => pool.query(`SELECT * FROM ${table}`)));
  return results.flatMap((result) => result.rows.map((row) => JSON.stringify(row)));
}

test("e2e success 6", needsPostgres, async (t) => {
  const { dsn, pool } = await vectorDatabase(t);
  const store = new PostgresStore(pool);
  await store.createSchema();
  const port = await postgresMemory(pool);
  const directory = temporaryDirectory(t);
  const rootId = randomUUID();
  const fanoutId = randomUUID();
  const referenceLog = join(directory, "reference-executions");
  const reference = await uninterrupted(t, rootId, fanoutId, referenceLog);
  const [child] = reference.desk.children;
  const executionLog = join(directory, "executions");
  const spansPath = join(directory, "spans.jsonl");
  const provider = await fake(t, { respond: deskScript });

  const killed = new Child(t, CHILD_ENTRY, [
    "--dsn",
    dsn,
    "--provider-url",
    provider.url,
    "--execution-log",
    executionLog,
    "--run-id",
    rootId,
    "--spans",
    spansPath,
  ]);
  assert.ok(await reached(killed.signalled(PARKED_SIGNAL)), "the root never committed its child's suspension");
  await killed.kill();
  const executedBeforeApproval = executions(executionLog);

  const spans = spanCapture();
  const system = loadSystem(store, provider.url, executionLog, port, spans.tracer);
  for (const runId of [rootId, child.runId]) {
    await assert.rejects(system.desk.get(runId, { tenant: OTHER_TENANT }), RunNotFound);
    await assert.rejects(system.desk.approve(runId, REPORT_CALL_ID, { tenant: OTHER_TENANT }), RunNotFound);
  }
  const finished = await approveThenFanOut(system, store, rootId, fanoutId);
  const foreignHits: MemoryHit[] = await system.memory.search(MEMORY_QUERY, { tenant: OTHER_TENANT });

  const executed = executions(executionLog).map((execution) => execution.key);
  const sinks = {
    store: await rowTexts(pool, STORE_TABLES),
    memory: await rowTexts(pool, ["hawser_agents_memory"]),
    spans: [...readFileSync(spansPath, "utf8").split("\n").filter((line) => line !== ""), ...spans.spans().map(spanText)],
  };
  assert.deepEqual(executedBeforeApproval, []);
  assert.deepEqual(
    [finished.desk.status, finished.fanout.status, finished.desk.output, finished.fanout.output],
    ["completed", "completed", DESK_OUTPUT, FANOUT_OUTPUT],
  );
  assert.deepEqual(finished.journals, reference.journals);
  assert.equal(new Set(executed).size, executed.length);
  assert.deepEqual(
    [...executed].sort(),
    executions(referenceLog)
      .map((execution) => execution.key)
      .sort(),
  );
  assert.deepEqual([...foreignHits], []);
  assert.ok(Object.values(sinks).every((texts) => texts.length > 0));
  assert.deepEqual(canaryHits(CANARY, sinks), { store: 0, memory: 0, spans: 0 });
  assert.deepEqual(
    [sinks.store, sinks.memory].map((texts) => texts.some((text) => text.includes(PLACEHOLDER))),
    [true, true],
  );
});
