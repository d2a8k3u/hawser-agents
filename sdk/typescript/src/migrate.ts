#!/usr/bin/env node
import { parseArgs } from "node:util";

import { HawserAgentsError } from "./errors.ts";
import { isDimensions, migrateMemory } from "./stores/memory-schema.ts";
import { PostgresStore } from "./stores/postgres.ts";
import type { MigrationReport } from "./stores/schema-version.ts";
import { SqliteStore } from "./stores/sqlite.ts";

const ARGUMENT_ERROR_CODE_PREFIX = "ERR_PARSE_ARGS_";
const EXIT_DONE = 0;
const EXIT_FAILED = 1;
const EXIT_DRIVER_MISSING = 2;
const EXIT_MEMORY_DIMENSIONS_MISUSED = 2;
const CONNECT_TIMEOUT_MS = 30_000;
const MODULE_NOT_FOUND = "ERR_MODULE_NOT_FOUND";
const SQLSTATE = /^[0-9A-Z]{5}$/;
const LOCK_NOT_AVAILABLE_SQLSTATE = "55P03";
const LOCK_NOT_AVAILABLE_HINT = ": another session holds a lock: stop the app, then rerun migrate";
const ENVIRONMENT_VARIABLE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const DECIMAL_INTEGER = /^[0-9]+$/;
const PROGRAM = "hawser-agents-migrate";
const STORE_SCHEMA = "schema";
const MEMORY_SCHEMA = "memory schema";
const USAGE =
  "usage: hawser-agents-migrate --sqlite PATH | --postgres-env VAR [--memory-dimensions N]... [--dry-run]";

type Target =
  | { readonly kind: "sqlite"; readonly path: string }
  | { readonly kind: "postgres"; readonly variable: string; readonly memoryDimensions: readonly number[] };

type Invocation = { readonly target: Target; readonly dryRun: boolean };

type UsageError = { readonly usageExit: number };

function isArgumentError(error: unknown): boolean {
  return (
    error instanceof TypeError &&
    "code" in error &&
    typeof error.code === "string" &&
    error.code.startsWith(ARGUMENT_ERROR_CODE_PREFIX)
  );
}

function parsedOptions(argv: readonly string[]) {
  try {
    return parseArgs({
      args: [...argv],
      options: {
        sqlite: { type: "string" },
        "postgres-env": { type: "string" },
        "memory-dimensions": { type: "string", multiple: true, default: [] },
        "dry-run": { type: "boolean", default: false },
      },
      strict: true,
      allowPositionals: false,
    }).values;
  } catch (error) {
    if (isArgumentError(error)) {
      return undefined;
    }
    throw error;
  }
}

function parsedDimensions(values: readonly string[]): readonly number[] | undefined {
  const dimensions = values.map((value) => (DECIMAL_INTEGER.test(value) ? Number(value) : Number.NaN));
  return dimensions.every(isDimensions) ? dimensions : undefined;
}

function parsedInvocation(argv: readonly string[]): Invocation | UsageError {
  const options = parsedOptions(argv);
  if (options === undefined) {
    return { usageExit: EXIT_FAILED };
  }
  const { sqlite: path, "postgres-env": variable, "memory-dimensions": requested, "dry-run": dryRun } = options;
  const memoryDimensions = parsedDimensions(requested);
  if (memoryDimensions === undefined || (path !== undefined && memoryDimensions.length > 0)) {
    return { usageExit: EXIT_MEMORY_DIMENSIONS_MISUSED };
  }
  if (path !== undefined && variable === undefined) {
    return { target: { kind: "sqlite", path }, dryRun };
  }
  if (variable !== undefined && path === undefined && ENVIRONMENT_VARIABLE_NAME.test(variable)) {
    return { target: { kind: "postgres", variable, memoryDimensions }, dryRun };
  }
  return { usageExit: EXIT_FAILED };
}

function sqlstateOf(error: unknown): string | undefined {
  for (let current = error; current instanceof Error; current = current.cause) {
    if ("code" in current && typeof current.code === "string" && SQLSTATE.test(current.code)) {
      return current.code;
    }
  }
  return undefined;
}

function failureLine(error: unknown): string {
  const errorClass = error instanceof Error ? error.constructor.name : typeof error;
  const sqlstate = sqlstateOf(error);
  const code = sqlstate === undefined ? "" : ` (SQLSTATE ${sqlstate})`;
  const ownMessage = error instanceof HawserAgentsError ? `: ${error.message}` : "";
  const lockHint = sqlstate === LOCK_NOT_AVAILABLE_SQLSTATE ? LOCK_NOT_AVAILABLE_HINT : "";
  return `failed: ${errorClass}${code}${ownMessage}${lockHint}`;
}

function outcomeLine({ applied, steps }: MigrationReport): string {
  if (applied) {
    return "migrated";
  }
  return steps.length > 0 ? "dry run, nothing written" : "already current, nothing to do";
}

function reportLines(report: MigrationReport, schema = STORE_SCHEMA): string {
  return [
    `${schema} version found: ${report.found}, target: ${report.target}`,
    ...report.steps.map((step) => `step: ${step}`),
    outcomeLine(report),
  ]
    .map((line) => `${line}\n`)
    .join("");
}

function fail(message: string): number {
  process.stderr.write(`${PROGRAM}: ${message}\n`);
  return EXIT_FAILED;
}

async function migrateSqlite(path: string, dryRun: boolean): Promise<MigrationReport> {
  const store = new SqliteStore(path);
  try {
    return await store.migrate({ dryRun });
  } finally {
    await store.close();
  }
}

async function postgresDriver(): Promise<typeof import("pg").default | undefined> {
  try {
    return (await import("pg")).default;
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === MODULE_NOT_FOUND) {
      return undefined;
    }
    throw error;
  }
}

async function migratePostgres(
  variable: string,
  memoryDimensions: readonly number[],
  dryRun: boolean,
): Promise<number> {
  const connectionString = process.env[variable];
  if (connectionString === undefined || connectionString === "") {
    return fail(`environment variable ${variable} is not set`);
  }
  const driver = await postgresDriver();
  if (driver === undefined) {
    fail("the Postgres driver is missing, install pg");
    return EXIT_DRIVER_MISSING;
  }
  const pool = new driver.Pool({ connectionString, max: 1, connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
  try {
    process.stdout.write(reportLines(await new PostgresStore(pool).migrate({ dryRun })));
    if (memoryDimensions.length > 0) {
      const memoryReport = await migrateMemory(pool, memoryDimensions, { dryRun });
      process.stdout.write(reportLines(memoryReport, MEMORY_SCHEMA));
    }
  } finally {
    await pool.end();
  }
  return EXIT_DONE;
}

async function migrateTarget({ target, dryRun }: Invocation): Promise<number> {
  if (target.kind === "postgres") {
    return migratePostgres(target.variable, target.memoryDimensions, dryRun);
  }
  process.stdout.write(reportLines(await migrateSqlite(target.path, dryRun)));
  return EXIT_DONE;
}

export async function main(argv: readonly string[]): Promise<number> {
  const invocation = parsedInvocation(argv);
  if ("usageExit" in invocation) {
    process.stderr.write(`${USAGE}\n`);
    return invocation.usageExit;
  }
  try {
    return await migrateTarget(invocation);
  } catch (error) {
    return fail(failureLine(error));
  }
}

if (import.meta.main) {
  process.exitCode = await main(process.argv.slice(2));
}
