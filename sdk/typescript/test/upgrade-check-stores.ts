import { parseArgs } from "node:util";

import pg from "pg";

import { Agent } from "../src/agent.ts";
import { RunNotFound } from "../src/errors.ts";
import { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import type { Store } from "../src/stores/store.ts";
import { tool } from "../src/tool.ts";
import { SCRIPT_USAGE, startFakeProvider } from "./fake-provider.ts";

const USAGE = "usage: node test/upgrade-check-stores.ts drift (--sqlite PATH | --postgres-env VAR)";
const DRIFT_FIXTURE = "drift";
const DRIFT_TENANT = "acme";
const DRIFT_JOURNAL_VERSION = 1;
const DRIFT_API_KEY = "sk-test-upgrade-check-drift";
const APPROVAL_CALL_ID = "call_add";
const APPROVED_OUTPUT = "The sum is 5.";
const MISMATCH_EXIT_CODE = 1;
const USAGE_EXIT_CODE = 2;

type ExpectedRun = Pick<RunResult, "runId" | "status" | "journalVersion" | "output">;

const FINISHED_RUN: ExpectedRun = {
  runId: "trim",
  status: "completed",
  journalVersion: DRIFT_JOURNAL_VERSION,
  output: "Done.",
};
const OPEN_RUN: ExpectedRun = {
  runId: "approval",
  status: "suspended",
  journalVersion: DRIFT_JOURNAL_VERSION,
  output: undefined,
};
const APPROVED_RUN: ExpectedRun = { ...OPEN_RUN, status: "completed", output: APPROVED_OUTPUT };
const CHECKED_FIELDS = ["status", "journalVersion", "output"] as const;

type Target = { readonly kind: "sqlite"; readonly path: string } | { readonly kind: "postgres"; readonly dsn: string };

type OpenedStore = { readonly store: Store; close(): Promise<void> };

class UsageError extends Error {}

class FixtureMismatch extends Error {}

function targetOf(args: readonly string[]): Target {
  const { positionals, values } = parseArgs({
    args: [...args],
    allowPositionals: true,
    options: { sqlite: { type: "string" }, "postgres-env": { type: "string" } },
  });
  const sqlite = values.sqlite;
  const postgresEnv = values["postgres-env"];
  if (positionals.length !== 1 || positionals[0] !== DRIFT_FIXTURE || (sqlite === undefined) === (postgresEnv === undefined)) {
    throw new UsageError(USAGE);
  }
  if (sqlite !== undefined) {
    return { kind: "sqlite", path: sqlite };
  }
  const dsn = process.env[postgresEnv ?? ""] ?? "";
  if (dsn === "") {
    throw new UsageError(`environment variable ${postgresEnv} is unset or empty`);
  }
  return { kind: "postgres", dsn };
}

function openStore(target: Target): OpenedStore {
  if (target.kind === "sqlite") {
    const store = new SqliteStore(target.path);
    return { store, close: () => store.close() };
  }
  const pool = new pg.Pool({ connectionString: target.dsn });
  return { store: new PostgresStore(pool), close: () => pool.end() };
}

function driftAgent(store: Store, providers: Providers): Agent {
  return new Agent({
    name: "assistant",
    model: "claude-haiku-4-5",
    instructions: "Answer briefly.",
    tools: [
      tool({ name: "echo", description: "Return the text unchanged", execute: async (args) => args }),
      tool({
        name: "add",
        description: "Add two integers",
        requiresApproval: true,
        execute: async (args) => Number(args.a) + Number(args.b),
      }),
    ],
    store,
    providers,
  });
}

async function requireRun(operate: () => Promise<RunResult>, expected: ExpectedRun, step: string): Promise<void> {
  let found: RunResult;
  try {
    found = await operate();
  } catch (error) {
    if (!(error instanceof RunNotFound)) {
      throw error;
    }
    throw new FixtureMismatch(`${DRIFT_FIXTURE} run '${expected.runId}' ${step}: not found in the store`);
  }
  for (const field of CHECKED_FIELDS) {
    if (found[field] !== expected[field]) {
      throw new FixtureMismatch(
        `${DRIFT_FIXTURE} run '${expected.runId}' ${step}: ${field} is ${JSON.stringify(found[field])}, expected ${JSON.stringify(expected[field])}`,
      );
    }
  }
}

async function checkDriftRuns(store: Store): Promise<void> {
  const provider = await startFakeProvider({ script: { steps: [], final: APPROVED_OUTPUT, usage: SCRIPT_USAGE } });
  const providers = new Providers({ anthropic: { baseUrl: provider.url, apiKey: DRIFT_API_KEY } });
  try {
    const agent = driftAgent(store, providers);
    const tenant = { tenant: DRIFT_TENANT };
    await requireRun(() => agent.get(FINISHED_RUN.runId, tenant), FINISHED_RUN, "read");
    await requireRun(() => agent.get(OPEN_RUN.runId, tenant), OPEN_RUN, "read");
    await requireRun(() => agent.approve(OPEN_RUN.runId, APPROVAL_CALL_ID, tenant), APPROVED_RUN, "approved");
  } finally {
    await providers.close();
    await provider.close();
  }
}

async function main(args: readonly string[]): Promise<number> {
  let target: Target;
  try {
    target = targetOf(args);
  } catch (error) {
    if (!(error instanceof UsageError)) {
      throw error;
    }
    console.error(error.message);
    return USAGE_EXIT_CODE;
  }
  const opened = openStore(target);
  try {
    await checkDriftRuns(opened.store);
  } catch (error) {
    if (!(error instanceof FixtureMismatch)) {
      throw error;
    }
    console.error(error.message);
    return MISMATCH_EXIT_CODE;
  } finally {
    await opened.close();
  }
  return 0;
}

if (import.meta.main) {
  process.exitCode = await main(process.argv.slice(2));
}
