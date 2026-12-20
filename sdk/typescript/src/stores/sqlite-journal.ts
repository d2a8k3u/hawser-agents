import { existsSync } from "node:fs";
import { DatabaseSync, type StatementSync } from "node:sqlite";

import { JournalError, RunConflict, StoreSchemaNewer, StoreSchemaOutdated, TenantRunCap } from "../errors.ts";
import { runConflict, tenantRunCapReached } from "./failures.ts";
import { journalFromRows, runSummaryFromRow } from "./journal-rows.ts";
import {
  EMPTY_STORE_SCHEMA_VERSION,
  PARENT_LINK_CHECK,
  SCHEMA_VERSION,
  migrationReport,
  migrationStepsFrom,
  requireCurrentSchema,
  runIndexes,
  type MigrationReport,
} from "./schema-version.ts";
import type { AppendRequest, Failure, Reply, Request, WorkerSettings } from "./sqlite-protocol.ts";
import { INITIAL_EPOCH, type Journal, type Parent, type RunQuery, type RunState, type RunSummary } from "./store.ts";

const BUSY_TIMEOUT_MS = 5000;
const SQLITE_BUSY = 5;
const SQLITE_LOCKED = 6;
const PRIMARY_RESULT_CODE_MASK = 0xff;
const OPEN = 0;
const CLOSED = 1;

const WAL_RETRY_INTERVAL_MS = 5;
const SET_BUSY_TIMEOUT = `PRAGMA busy_timeout = ${BUSY_TIMEOUT_MS}`;
const ENTER_WAL_MODE = "PRAGMA journal_mode = WAL";
const SET_SYNCHRONOUS_FULL = "PRAGMA synchronous = FULL";

const ADD_COLUMN_PLACEHOLDER_MS = 0;
const CREATED_AT_COLUMN = `created_at INTEGER NOT NULL DEFAULT ${ADD_COLUMN_PLACEHOLDER_MS}`;
const CLOSED_AT_COLUMN = "closed_at INTEGER NULL";
const CREATE_RUNS = `CREATE TABLE hawser_agents_runs (tenant TEXT NOT NULL, run_id TEXT NOT NULL, next_seq INTEGER NOT NULL, epoch INTEGER NOT NULL, journal_version INTEGER NOT NULL, closed INTEGER NOT NULL DEFAULT ${OPEN}, parent_run_id TEXT NULL, parent_effect INTEGER NULL, ${CREATED_AT_COLUMN}, ${CLOSED_AT_COLUMN}, PRIMARY KEY (tenant, run_id), ${PARENT_LINK_CHECK})`;
const CREATE_RUN_INDEXES = runIndexes(`closed = ${OPEN}`);
const CREATE_ENTRIES =
  "CREATE TABLE hawser_agents_entries (tenant TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, entry TEXT NOT NULL, PRIMARY KEY (tenant, run_id, seq))";
const CREATE_TENANTS =
  "CREATE TABLE hawser_agents_tenants (tenant TEXT NOT NULL PRIMARY KEY, open_runs INTEGER NOT NULL CHECK (open_runs >= 0))";
const MARK_SCHEMA_VERSION = `PRAGMA user_version = ${SCHEMA_VERSION}`;

const CREATE_SCHEMA_STEPS = [CREATE_RUNS, ...CREATE_RUN_INDEXES, CREATE_ENTRIES, CREATE_TENANTS, MARK_SCHEMA_VERSION];

const ADD_RUN_TIME_COLUMNS = [
  `ALTER TABLE hawser_agents_runs ADD COLUMN ${CREATED_AT_COLUMN}`,
  `ALTER TABLE hawser_agents_runs ADD COLUMN ${CLOSED_AT_COLUMN}`,
];
const STAMP_EXISTING_RUNS = `UPDATE hawser_agents_runs SET created_at = ?1, closed_at = CASE WHEN closed = ${CLOSED} THEN ?1 END`;
const INDEX_RUNS_AND_MARK_SCHEMA_VERSION = [...CREATE_RUN_INDEXES, MARK_SCHEMA_VERSION];

const SELECT_USER_VERSION = "PRAGMA user_version";
const TAKE_TENANT_SLOT =
  "INSERT INTO hawser_agents_tenants (tenant, open_runs) VALUES (?1, 1) ON CONFLICT (tenant) DO UPDATE SET open_runs = open_runs + 1 WHERE ?2 IS NULL OR open_runs < ?2 RETURNING open_runs";
const FREE_TENANT_SLOT = "UPDATE hawser_agents_tenants SET open_runs = open_runs - 1 WHERE tenant = ?";
const INSERT_RUN =
  "INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, journal_version, closed, parent_run_id, parent_effect, created_at, closed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING";
const INSERT_ENTRY = "INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry) VALUES (?, ?, ?, ?)";
const OWNED_OPEN_RUN = `tenant = ? AND run_id = ? AND next_seq = ? AND epoch = ? AND closed = ${OPEN}`;
const ADVANCE_RUN = `UPDATE hawser_agents_runs SET next_seq = ? WHERE ${OWNED_OPEN_RUN}`;
const ADVANCE_AND_CLOSE_RUN = `UPDATE hawser_agents_runs SET next_seq = ?, closed = ${CLOSED}, closed_at = ? WHERE ${OWNED_OPEN_RUN}`;
const CLAIM_RUN =
  "UPDATE hawser_agents_runs SET epoch = epoch + 1 WHERE tenant = ? AND run_id = ? AND epoch = ? AND next_seq = ? RETURNING epoch";
const SELECT_RUN =
  "SELECT next_seq, epoch, journal_version, closed, parent_run_id, parent_effect FROM hawser_agents_runs WHERE tenant = ? AND run_id = ?";
const SELECT_ENTRIES = "SELECT seq, entry FROM hawser_agents_entries WHERE tenant = ? AND run_id = ? ORDER BY seq";

const NO_RUN_BEFORE_THE_FIRST = "";
const RUN_SUMMARY_COLUMNS = "run_id, closed, parent_run_id, created_at AS created_at_ms, closed_at AS closed_at_ms";
const RUN_STATE_TERMS: Readonly<Record<RunState, readonly string[]>> = {
  open: [`closed = ${OPEN}`],
  closed: [`closed = ${CLOSED}`],
  all: [],
};
const ROOT_TERMS: readonly string[] = ["parent_run_id IS NULL"];
const RUN_STATE_INDEXES: Readonly<Record<RunState, string>> = {
  open: " INDEXED BY hawser_agents_runs_open",
  closed: "",
  all: "",
};
const CLOSURE =
  "run_tree (tenant, root_run_id, run_id) AS (SELECT tenant, run_id, run_id FROM hawser_agents_runs WHERE tenant = ?1 AND run_id IN (SELECT run_id FROM start_runs) UNION SELECT c.tenant, t.root_run_id, c.run_id FROM run_tree t JOIN hawser_agents_runs c ON c.tenant = t.tenant AND c.parent_run_id = t.run_id AND c.parent_run_id IS NOT NULL)";
const SELECT_TREE = `WITH RECURSIVE start_runs (run_id) AS (SELECT ?2), ${CLOSURE} SELECT r.run_id FROM run_tree t CROSS JOIN hawser_agents_runs r WHERE r.tenant = t.tenant AND r.run_id = t.run_id ORDER BY r.run_id <> t.root_run_id, r.created_at, r.run_id`;

function listRunsText(state: RunState, rootOnly: boolean): string {
  const terms = ["tenant = ?", ...RUN_STATE_TERMS[state], ...(rootOnly ? ROOT_TERMS : []), "run_id > ?"];
  return `SELECT ${RUN_SUMMARY_COLUMNS} FROM hawser_agents_runs${RUN_STATE_INDEXES[state]} WHERE ${terms.join(" AND ")} ORDER BY run_id LIMIT ?`;
}

const SAVEPOINT_APPEND = "SAVEPOINT append_request";
const ROLLBACK_TO_APPEND = "ROLLBACK TO append_request";
const RELEASE_APPEND = "RELEASE append_request";

type Statements = {
  readonly takeTenantSlot: StatementSync;
  readonly freeTenantSlot: StatementSync;
  readonly insertRun: StatementSync;
  readonly insertEntry: StatementSync;
  readonly advanceRun: StatementSync;
  readonly advanceAndCloseRun: StatementSync;
  readonly claimRun: StatementSync;
  readonly selectRun: StatementSync;
  readonly selectEntries: StatementSync;
  readonly listRuns: Readonly<Record<RunState, ListStatements>>;
  readonly selectTree: StatementSync;
};

type ListStatements = {
  readonly anyRuns: StatementSync;
  readonly rootRuns: StatementSync;
};

function enterWalMode(database: DatabaseSync): void {
  const deadline = Date.now() + BUSY_TIMEOUT_MS;
  for (;;) {
    try {
      database.exec(ENTER_WAL_MODE);
      return;
    } catch (error) {
      if (!isBusyOrLocked(error) || Date.now() >= deadline) {
        throw error;
      }
      Atomics.wait(new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT)), 0, 0, WAL_RETRY_INTERVAL_MS);
    }
  }
}

export function openJournalDatabase(path: string): DatabaseSync {
  const database = new DatabaseSync(path);
  try {
    database.exec(SET_BUSY_TIMEOUT);
    enterWalMode(database);
    database.exec(SET_SYNCHRONOUS_FULL);
  } catch (error) {
    database.close();
    throw error;
  }
  return database;
}

function isBusyOrLocked(error: unknown): error is Error {
  if (!(error instanceof Error) || !("errcode" in error) || typeof error.errcode !== "number") {
    return false;
  }
  const primaryResultCode = error.errcode & PRIMARY_RESULT_CODE_MASK;
  return primaryResultCode === SQLITE_BUSY || primaryResultCode === SQLITE_LOCKED;
}

export function failureOf(error: unknown): Failure {
  if (isBusyOrLocked(error)) {
    return { kind: "busy", error };
  }
  if (error instanceof RunConflict) {
    return { kind: "domain", errorClass: "RunConflict", message: error.message };
  }
  if (error instanceof TenantRunCap) {
    return { kind: "domain", errorClass: "TenantRunCap", message: error.message };
  }
  if (error instanceof JournalError) {
    return { kind: "domain", errorClass: "JournalError", message: error.message };
  }
  if (error instanceof StoreSchemaNewer) {
    return { kind: "schemaNewer", found: error.found, expected: error.expected };
  }
  if (error instanceof StoreSchemaOutdated) {
    return { kind: "schemaOutdated", found: error.found, expected: error.expected, command: error.command };
  }
  return { kind: "other", error: error instanceof Error ? error : new Error(String(error)) };
}

function inTransaction<T>(database: DatabaseSync, begin: "BEGIN" | "BEGIN IMMEDIATE", work: () => T): T {
  database.exec(begin);
  try {
    const result = work();
    database.exec("COMMIT");
    return result;
  } catch (error) {
    if (database.isTransaction) {
      database.exec("ROLLBACK");
    }
    throw error;
  }
}

function storedSchemaVersion(database: DatabaseSync): number {
  return Number(database.prepare(SELECT_USER_VERSION).get()?.["user_version"]);
}

function applySteps(database: DatabaseSync, steps: readonly string[]): void {
  for (const step of steps) {
    database.exec(step);
  }
}

function prepareStatements(database: DatabaseSync): Statements {
  return {
    takeTenantSlot: database.prepare(TAKE_TENANT_SLOT),
    freeTenantSlot: database.prepare(FREE_TENANT_SLOT),
    insertRun: database.prepare(INSERT_RUN),
    insertEntry: database.prepare(INSERT_ENTRY),
    advanceRun: database.prepare(ADVANCE_RUN),
    advanceAndCloseRun: database.prepare(ADVANCE_AND_CLOSE_RUN),
    claimRun: database.prepare(CLAIM_RUN),
    selectRun: database.prepare(SELECT_RUN),
    selectEntries: database.prepare(SELECT_ENTRIES),
    listRuns: {
      open: prepareListStatements(database, "open"),
      closed: prepareListStatements(database, "closed"),
      all: prepareListStatements(database, "all"),
    },
    selectTree: database.prepare(SELECT_TREE),
  };
}

function prepareListStatements(database: DatabaseSync, state: RunState): ListStatements {
  return {
    anyRuns: database.prepare(listRunsText(state, false)),
    rootRuns: database.prepare(listRunsText(state, true)),
  };
}

function recordedSchemaVersion(path: string): number {
  if (!existsSync(path)) {
    return EMPTY_STORE_SCHEMA_VERSION;
  }
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    database.exec(SET_BUSY_TIMEOUT);
    return storedSchemaVersion(database);
  } finally {
    database.close();
  }
}

function insertEntries(
  statements: Statements,
  tenant: string,
  runId: string,
  firstSeq: number,
  entries: readonly string[],
): void {
  entries.forEach((entry, offset) => {
    statements.insertEntry.run(tenant, runId, firstSeq + offset, entry);
  });
}

function addRunTimes(database: DatabaseSync, migratedAtMs: number): void {
  applySteps(database, ADD_RUN_TIME_COLUMNS);
  database.prepare(STAMP_EXISTING_RUNS).run(migratedAtMs);
  applySteps(database, INDEX_RUNS_AND_MARK_SCHEMA_VERSION);
}

function migrateSchemaFrom(database: DatabaseSync, found: number): void {
  if (found === EMPTY_STORE_SCHEMA_VERSION) {
    applySteps(database, CREATE_SCHEMA_STEPS);
  } else {
    addRunTimes(database, Date.now());
  }
}

function appendRows(
  statements: Statements,
  { tenant, runId, epoch, seq, entries, closes }: AppendRequest,
  appendedAtMs: number,
): void {
  const nextSeq = seq + entries.length;
  const advanced = closes
    ? statements.advanceAndCloseRun.run(nextSeq, appendedAtMs, tenant, runId, seq, epoch)
    : statements.advanceRun.run(nextSeq, tenant, runId, seq, epoch);
  if (Number(advanced.changes) === 0) {
    throw runConflict("append", runId);
  }
  insertEntries(statements, tenant, runId, seq, entries);
  if (closes) {
    statements.freeTenantSlot.run(tenant);
  }
}

export class SqliteJournal {
  readonly #settings: WorkerSettings;
  #database: DatabaseSync | undefined;
  #statements: Statements | undefined;

  constructor(settings: WorkerSettings) {
    this.#settings = settings;
  }

  perform(request: Request): Reply {
    switch (request.op) {
      case "create":
        return {
          kind: "created",
          epoch: this.#create(
            request.tenant,
            request.runId,
            request.entries,
            request.journalVersion,
            request.closes,
            request.parent,
          ),
        };
      case "load":
        return { kind: "loaded", journal: this.#load(request.tenant, request.runId) };
      case "claim":
        return { kind: "claimed", epoch: this.#claim(request.tenant, request.runId, request.epoch, request.length) };
      case "append":
        return { kind: "appended", failures: this.#appendBatch(request.batch) };
      case "listRuns":
        return { kind: "listed", runs: this.#listRuns(request.tenant, request.query) };
      case "runTree":
        return { kind: "tree", runIds: this.#runTree(request.tenant, request.runId) };
      case "createSchema":
        this.#onCurrentSchema();
        return { kind: "schemaReady" };
      case "migrate":
        return { kind: "migrated", report: this.#migrate(request.dryRun) };
      case "close":
        this.#database?.close();
        this.#database = undefined;
        this.#statements = undefined;
        return { kind: "closed" };
    }
  }

  #create(
    tenant: string,
    runId: string,
    entries: readonly string[],
    journalVersion: number,
    closes: boolean,
    parent: Parent | undefined,
  ): number {
    const statements = this.#onCurrentSchema();
    inTransaction(this.#connected(), "BEGIN IMMEDIATE", () => {
      const createdAtMs = Date.now();
      const inserted = statements.insertRun.run(
        tenant,
        runId,
        entries.length,
        INITIAL_EPOCH,
        journalVersion,
        closes ? CLOSED : OPEN,
        parent?.runId ?? null,
        parent?.effect ?? null,
        createdAtMs,
        closes ? createdAtMs : null,
      );
      if (Number(inserted.changes) === 0) {
        throw runConflict("create", runId);
      }
      if (!closes && statements.takeTenantSlot.get(tenant, this.#settings.tenantRunCap ?? null) === undefined) {
        throw tenantRunCapReached(tenant, runId);
      }
      insertEntries(statements, tenant, runId, 0, entries);
    });
    return INITIAL_EPOCH;
  }

  #load(tenant: string, runId: string): Journal | undefined {
    const statements = this.#onCurrentSchema();
    const snapshot = inTransaction(this.#connected(), "BEGIN", () => ({
      run: statements.selectRun.get(tenant, runId),
      entries: statements.selectEntries.all(tenant, runId),
    }));
    return snapshot.run === undefined ? undefined : journalFromRows(runId, snapshot.run, snapshot.entries);
  }

  #claim(tenant: string, runId: string, epoch: number, length: number): number {
    const claimed = this.#onCurrentSchema().claimRun.get(tenant, runId, epoch, length);
    if (claimed === undefined) {
      throw runConflict("claim", runId);
    }
    return Number(claimed["epoch"]);
  }

  #listRuns(tenant: string, { state, rootOnly, after, limit }: RunQuery): readonly RunSummary[] {
    const statements = this.#onCurrentSchema().listRuns[state];
    const statement = rootOnly ? statements.rootRuns : statements.anyRuns;
    return statement.all(tenant, after ?? NO_RUN_BEFORE_THE_FIRST, limit + 1).map(runSummaryFromRow);
  }

  #runTree(tenant: string, runId: string): readonly string[] | undefined {
    const members = this.#onCurrentSchema().selectTree.all(tenant, runId);
    return members.length === 0 ? undefined : members.map((member) => String(member["run_id"]));
  }

  #appendBatch(batch: readonly AppendRequest[]): readonly (Failure | undefined)[] {
    const statements = this.#onCurrentSchema();
    const database = this.#connected();
    return inTransaction(database, "BEGIN IMMEDIATE", () => {
      const appendedAtMs = Date.now();
      return batch.map((request) => {
        database.exec(SAVEPOINT_APPEND);
        try {
          appendRows(statements, request, appendedAtMs);
        } catch (error) {
          if (isBusyOrLocked(error)) {
            throw error;
          }
          database.exec(ROLLBACK_TO_APPEND);
          database.exec(RELEASE_APPEND);
          return failureOf(error);
        }
        database.exec(RELEASE_APPEND);
        return undefined;
      });
    });
  }

  #migrate(dryRun: boolean): MigrationReport {
    if (dryRun) {
      const found = recordedSchemaVersion(this.#settings.path);
      return migrationReport(found, migrationStepsFrom(found), false);
    }
    const database = this.#connected();
    return inTransaction(database, "BEGIN IMMEDIATE", () => {
      const found = storedSchemaVersion(database);
      const steps = migrationStepsFrom(found);
      if (steps.length > 0) {
        migrateSchemaFrom(database, found);
      }
      return migrationReport(found, steps, steps.length > 0);
    });
  }

  #connected(): DatabaseSync {
    this.#database ??= openJournalDatabase(this.#settings.path);
    return this.#database;
  }

  #onCurrentSchema(): Statements {
    if (this.#statements === undefined) {
      const database = this.#connected();
      inTransaction(database, "BEGIN IMMEDIATE", () => {
        const found = storedSchemaVersion(database);
        if (found === EMPTY_STORE_SCHEMA_VERSION) {
          applySteps(database, CREATE_SCHEMA_STEPS);
        } else {
          requireCurrentSchema(found, this.#settings.migrateCommand);
        }
      });
      this.#statements = prepareStatements(database);
    }
    return this.#statements;
  }
}
