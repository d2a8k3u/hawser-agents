import { RunNotDeletable, StoreMisconfigured, StoreUnavailable } from "../errors.ts";
import { runConflict, storeUnavailable, tenantRunCapReached, type RunOperation } from "./failures.ts";
import { entryCodec, type EntryCodec } from "./journal-cipher.ts";
import {
  isStoredTrue,
  journalFromRows,
  purgeCandidateFromRow,
  runSummaryFromRow,
  type Row,
} from "./journal-rows.ts";
import {
  EMPTY_STORE_SCHEMA_VERSION,
  PARENT_LINK_CHECK,
  SCHEMA_VERSION,
  migrationReport,
  migrationStepsFrom,
  requireCurrentSchema,
  runIndexes,
  type MigrateOptions,
  type MigrationReport,
} from "./schema-version.ts";
import {
  INITIAL_EPOCH,
  purgeBatch,
  requireEntries,
  requireJournalVersion,
  requireWholeParent,
  validTenantRunCap,
  type Journal,
  type Parent,
  type PurgeBatch,
  type PurgeCursor,
  type RunCatalog,
  type RunQuery,
  type RunState,
  type RunSummary,
  type Store,
  type StoreOptions,
} from "./store.ts";

type QueryResult = {
  readonly rows: readonly Row[];
  readonly rowCount: number | null;
};

export type Queryable = {
  query(text: string, values?: unknown[]): Promise<QueryResult>;
};

export type PostgresClient = Queryable & {
  release(destroy?: boolean): void;
  on(event: "error", listener: (error: Error) => void): unknown;
  removeListener(event: "error", listener: (error: Error) => void): unknown;
};

export type PostgresPool = Queryable & {
  connect(): Promise<PostgresClient>;
};

type Snapshot = {
  readonly runs: readonly Row[];
  readonly entries: readonly Row[];
};

const MIGRATE_COMMAND = "hawser-agents-migrate --postgres-env <ENV_VAR_WITH_DSN>";

const NOW_MS = "date_trunc('milliseconds', now())";
const MIGRATE_LOCK_TIMEOUT = "2s";

function msOfTime(time: string): string {
  return `round(extract(epoch from ${time}) * 1000)::bigint`;
}

function timeOfMs(ms: string): string {
  return `timestamptz 'epoch' + ${ms}::bigint * interval '1 millisecond'`;
}

const LOCK_SCHEMA = "SELECT pg_advisory_xact_lock(hashtext('hawser_agents_schema'))";
const BOUND_MIGRATE_LOCK_WAIT = `SET LOCAL lock_timeout = '${MIGRATE_LOCK_TIMEOUT}'`;
const CLOSED_AT_CHECK = "CONSTRAINT hawser_agents_runs_closed_at CHECK (closed = (closed_at IS NOT NULL))";
const CREATE_RUNS = `CREATE TABLE hawser_agents_runs (tenant text NOT NULL, run_id text NOT NULL, next_seq bigint NOT NULL, epoch bigint NOT NULL, journal_version smallint NOT NULL, closed boolean NOT NULL DEFAULT false, parent_run_id text NULL, parent_effect bigint NULL, created_at timestamptz NOT NULL, closed_at timestamptz NULL, PRIMARY KEY (tenant, run_id), ${PARENT_LINK_CHECK}, ${CLOSED_AT_CHECK})`;
const CREATE_RUN_INDEXES = runIndexes("NOT closed");
const CREATE_ENTRIES =
  "CREATE TABLE hawser_agents_entries (seq integer NOT NULL, tenant text NOT NULL, run_id text NOT NULL, entry text NOT NULL, PRIMARY KEY (tenant, run_id, seq))";
const CREATE_TENANTS =
  "CREATE TABLE hawser_agents_tenants (tenant text PRIMARY KEY, open_runs integer NOT NULL CHECK (open_runs >= 0))";
const CREATE_SCHEMA_MARKER =
  "CREATE TABLE hawser_agents_schema (id boolean PRIMARY KEY DEFAULT true CHECK (id), version integer NOT NULL)";
const MARK_SCHEMA_VERSION = `INSERT INTO hawser_agents_schema (version) VALUES (${SCHEMA_VERSION})`;

const CREATE_SCHEMA_STEPS = [
  CREATE_RUNS,
  ...CREATE_RUN_INDEXES,
  CREATE_ENTRIES,
  CREATE_TENANTS,
  CREATE_SCHEMA_MARKER,
  MARK_SCHEMA_VERSION,
];
const ADD_RUN_TIMES_STEPS = [
  `ALTER TABLE hawser_agents_runs ADD COLUMN created_at timestamptz NOT NULL DEFAULT ${NOW_MS}, ADD COLUMN closed_at timestamptz DEFAULT ${NOW_MS}`,
  "ALTER TABLE hawser_agents_runs ALTER COLUMN created_at DROP DEFAULT, ALTER COLUMN closed_at DROP DEFAULT",
  "UPDATE hawser_agents_runs SET closed_at = NULL WHERE NOT closed",
  `ALTER TABLE hawser_agents_runs ADD ${CLOSED_AT_CHECK}`,
  ...CREATE_RUN_INDEXES,
  `UPDATE hawser_agents_schema SET version = ${SCHEMA_VERSION}`,
];
const SELECT_SCHEMA_TABLES = "SELECT to_regclass('hawser_agents_schema') IS NOT NULL AS marked";
const SELECT_SCHEMA_VERSION = "SELECT version FROM hawser_agents_schema";

const NON_DURABLE_SYNCHRONOUS_COMMIT = "off";
const DURABLE_SYNCHRONOUS_COMMIT = "on";
const COMMIT_DURABILITY = `CASE WHEN current_setting('synchronous_commit') = '${NON_DURABLE_SYNCHRONOUS_COMMIT}' THEN set_config('synchronous_commit', '${DURABLE_SYNCHRONOUS_COMMIT}', true) ELSE current_setting('synchronous_commit') END`;
const DURABLE_COMMIT = `(${COMMIT_DURABILITY}) <> '${NON_DURABLE_SYNCHRONOUS_COMMIT}'`;
export const FORCE_DURABLE_COMMIT = `SELECT ${COMMIT_DURABILITY}`;

const CREATE_RUN = `
WITH existing AS (
  SELECT 1 FROM hawser_agents_runs WHERE tenant = $1 AND run_id = $2
), slot AS (
  INSERT INTO hawser_agents_tenants (tenant, open_runs)
  SELECT $1, 1
  WHERE NOT EXISTS (SELECT 1 FROM existing) AND NOT $9::boolean AND ${DURABLE_COMMIT}
  ON CONFLICT (tenant) DO UPDATE SET open_runs = hawser_agents_tenants.open_runs + 1
  WHERE $7::bigint IS NULL OR hawser_agents_tenants.open_runs < $7::bigint
  RETURNING 1
), run AS (
  INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, journal_version, closed, parent_run_id, parent_effect, created_at, closed_at)
  SELECT $1, $2, $3::bigint, $4::bigint, $8::smallint, $9::boolean, $10::text, $11::bigint, ${NOW_MS}, CASE WHEN $9::boolean THEN ${NOW_MS} END
  WHERE NOT EXISTS (SELECT 1 FROM existing) AND ($9::boolean OR EXISTS (SELECT 1 FROM slot)) AND ${DURABLE_COMMIT}
  RETURNING 1
), entries AS (
  INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
  SELECT $1, $2, s, e FROM unnest($5::integer[], $6::text[]) AS t(s, e)
  WHERE EXISTS (SELECT 1 FROM run)
)
SELECT EXISTS (SELECT 1 FROM existing) AS run_exists, EXISTS (SELECT 1 FROM slot) AS slot_taken`;
const APPEND_ENTRIES = `
WITH tenant_lock AS (
  SELECT 1 FROM hawser_agents_tenants WHERE tenant = $1 AND $8 FOR UPDATE
), bump AS (
  UPDATE hawser_agents_runs SET next_seq = $4, closed = $8, closed_at = CASE WHEN $8 THEN ${NOW_MS} ELSE closed_at END
  WHERE tenant = $1 AND run_id = $2 AND next_seq = $3 AND epoch = $5
    AND NOT closed
    AND (NOT $8 OR EXISTS (SELECT 1 FROM tenant_lock))
    AND ${DURABLE_COMMIT}
  RETURNING 1
), slot AS (
  UPDATE hawser_agents_tenants SET open_runs = open_runs - 1
  WHERE tenant = $1 AND $8 AND EXISTS (SELECT 1 FROM bump)
)
INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
SELECT $1, $2, s, e FROM unnest($6::integer[], $7::text[]) AS t(s, e)
WHERE EXISTS (SELECT 1 FROM bump)`;
const CLAIM_RUN = `UPDATE hawser_agents_runs SET epoch=epoch+1 WHERE tenant=$1 AND run_id=$2 AND epoch=$3 AND next_seq=$4 AND ${DURABLE_COMMIT} RETURNING epoch`;
export const BEGIN_READ_COMMITTED = "BEGIN ISOLATION LEVEL READ COMMITTED";
const BEGIN_SNAPSHOT = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
const SELECT_RUN =
  "SELECT next_seq, epoch, journal_version, closed, parent_run_id, parent_effect FROM hawser_agents_runs WHERE tenant=$1 AND run_id=$2";
const SELECT_ENTRIES = "SELECT seq, entry FROM hawser_agents_entries WHERE tenant=$1 AND run_id=$2 ORDER BY seq";
const NO_RUN_BEFORE_THE_FIRST = "";
const RUN_SUMMARY_COLUMNS = `run_id, closed, parent_run_id, ${msOfTime("created_at")} AS created_at_ms, ${msOfTime("closed_at")} AS closed_at_ms`;
const RUN_STATE_TERMS: Readonly<Record<RunState, readonly string[]>> = {
  open: ["NOT closed"],
  closed: ["closed"],
  all: [],
};
const ROOT_TERMS: readonly string[] = ["parent_run_id IS NULL"];
const CLOSURE =
  "run_tree (tenant, root_run_id, run_id) AS (SELECT tenant, run_id, run_id FROM hawser_agents_runs WHERE tenant = $1 AND run_id IN (SELECT run_id FROM start_runs) UNION SELECT c.tenant, t.root_run_id, c.run_id FROM run_tree t JOIN hawser_agents_runs c ON c.tenant = t.tenant AND c.parent_run_id = t.run_id AND c.parent_run_id IS NOT NULL)";
const TREE_OF_ONE_RUN = `WITH RECURSIVE start_runs (run_id) AS (SELECT $2::text), ${CLOSURE}`;
const TREE_MEMBER_ROWS = "run_tree t JOIN hawser_agents_runs r ON r.tenant = t.tenant AND r.run_id = t.run_id";
const SELECT_TREE = `${TREE_OF_ONE_RUN} SELECT r.run_id FROM ${TREE_MEMBER_ROWS} ORDER BY r.run_id <> t.root_run_id, r.created_at, r.run_id`;
const LOCK_RUN =
  "SELECT EXISTS (SELECT 1 FROM hawser_agents_runs p WHERE p.tenant = r.tenant AND p.run_id = r.parent_run_id) AS has_parent_row FROM hawser_agents_runs r WHERE r.tenant = $1 AND r.run_id = $2 FOR UPDATE OF r";
const SELECT_TREE_MEMBERS = `${TREE_OF_ONE_RUN} SELECT r.run_id, r.closed FROM ${TREE_MEMBER_ROWS} ORDER BY r.created_at, r.run_id`;
const DELETE_ENTRIES_OF_RUNS = "DELETE FROM hawser_agents_entries WHERE tenant = $1 AND run_id = ANY($2::text[])";
const DELETE_RUNS = "DELETE FROM hawser_agents_runs WHERE tenant = $1 AND run_id = ANY($2::text[])";

const PURGE_CUTOFF = timeOfMs("$2");
const NO_CURSOR_TERM = "";
const AFTER_CURSOR_TERM = ` AND (closed_at, run_id) > (${timeOfMs("$4")}, $5)`;
const MEMBER_CLOSED_BEFORE_CUTOFF = `SELECT r.closed AND r.closed_at < ${PURGE_CUTOFF} FROM hawser_agents_runs r WHERE r.tenant = t.tenant AND r.run_id = t.run_id`;

function selectPurgeTrees(cursorTerm: string): string {
  return `WITH RECURSIVE candidates AS (SELECT run_id, closed_at FROM hawser_agents_runs WHERE tenant = $1 AND parent_run_id IS NULL AND closed_at IS NOT NULL AND closed_at < ${PURGE_CUTOFF}${cursorTerm} ORDER BY closed_at, run_id LIMIT $3 FOR UPDATE SKIP LOCKED), start_runs (run_id) AS (SELECT run_id FROM candidates), ${CLOSURE}, eligible AS (SELECT t.root_run_id, array_agg(t.run_id) AS member_ids FROM run_tree t GROUP BY t.root_run_id HAVING bool_and(coalesce((${MEMBER_CLOSED_BEFORE_CUTOFF}), false))) SELECT c.run_id, ${msOfTime("c.closed_at")} AS closed_at_ms, e.root_run_id IS NOT NULL AS purgeable, e.member_ids FROM candidates c LEFT JOIN eligible e ON e.root_run_id = c.run_id ORDER BY c.closed_at, c.run_id`;
}

const SELECT_PURGE_TREES_FROM_START = selectPurgeTrees(NO_CURSOR_TERM);
const SELECT_PURGE_TREES_AFTER_CURSOR = selectPurgeTrees(AFTER_CURSOR_TERM);
export const SELECT_SESSION_SETTINGS =
  "SELECT current_setting('default_transaction_isolation') AS default_transaction_isolation";

const STATEMENT_SNAPSHOT_ISOLATIONS: ReadonlySet<unknown> = new Set(["repeatable read", "serializable"]);
const UNIQUE_VIOLATION_SQLSTATE = "23505";
const RUNS_TABLE = "hawser_agents_runs";
const ADMIN_SHUTDOWN_SQLSTATE = "57P01";
const CONNECTION_EXCEPTION_SQLSTATE_CLASS = "08";
const SQLSTATE_LENGTH = 5;
const TRANSIENT_SOCKET_CODES: ReadonlySet<string> = new Set(["ECONNREFUSED", "ECONNRESET"]);
const TRANSIENT_DRIVER_MESSAGES: ReadonlySet<string> = new Set([
  "timeout exceeded when trying to connect",
  "Connection terminated due to connection timeout",
  "Connection terminated unexpectedly",
  "Client has encountered a connection error and is not queryable",
]);

export function isTransientDriverFailure(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }
  if (TRANSIENT_DRIVER_MESSAGES.has(error.message)) {
    return true;
  }
  if (!("code" in error) || typeof error.code !== "string") {
    return false;
  }
  const isConnectionException =
    error.code.length === SQLSTATE_LENGTH && error.code.startsWith(CONNECTION_EXCEPTION_SQLSTATE_CLASS);
  return TRANSIENT_SOCKET_CODES.has(error.code) || error.code === ADMIN_SHUTDOWN_SQLSTATE || isConnectionException;
}

function isExistingRun(error: unknown): boolean {
  return (
    error instanceof Error &&
    "code" in error &&
    error.code === UNIQUE_VIOLATION_SQLSTATE &&
    "table" in error &&
    error.table === RUNS_TABLE
  );
}

function listRunsText(state: RunState, rootOnly: boolean): string {
  const terms = ["tenant = $1", ...RUN_STATE_TERMS[state], ...(rootOnly ? ROOT_TERMS : []), "run_id > $2"];
  return `SELECT ${RUN_SUMMARY_COLUMNS} FROM hawser_agents_runs WHERE ${terms.join(" AND ")} ORDER BY run_id LIMIT $3`;
}

const LIST_RUNS: Readonly<Record<RunState, { readonly anyRuns: string; readonly rootRuns: string }>> = {
  open: { anyRuns: listRunsText("open", false), rootRuns: listRunsText("open", true) },
  closed: { anyRuns: listRunsText("closed", false), rootRuns: listRunsText("closed", true) },
  all: { anyRuns: listRunsText("all", false), rootRuns: listRunsText("all", true) },
};

function seqsFrom(firstSeq: number, count: number): number[] {
  return Array.from({ length: count }, (_, offset) => firstSeq + offset);
}

export async function inTransaction<T>(
  pool: PostgresPool,
  begin: string,
  work: (client: Queryable) => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  const client = await pool.connect();
  let released = false;
  const release = (destroy?: boolean): void => {
    if (!released) {
      released = true;
      client.release(destroy);
    }
  };
  const destroy = (): void => release(true);
  const failThroughQueries = (): void => undefined;
  client.on("error", failThroughQueries);
  signal?.addEventListener("abort", destroy, { once: true });
  let result: T;
  try {
    signal?.throwIfAborted();
    await client.query(begin);
    result = await work(client);
    await client.query("COMMIT");
  } catch (error) {
    const rolledBack = await client.query("ROLLBACK").then(
      () => true,
      () => false,
    );
    release(!rolledBack);
    throw error;
  } finally {
    signal?.removeEventListener("abort", destroy);
    client.removeListener("error", failThroughQueries);
  }
  release();
  return result;
}

export function inDurableTransaction<T>(
  pool: PostgresPool,
  work: (client: Queryable) => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  return inTransaction(
    pool,
    BEGIN_READ_COMMITTED,
    async (client) => {
      await client.query(FORCE_DURABLE_COMMIT);
      return work(client);
    },
    signal,
  );
}

function memberIdsOf(tree: Row): string[] {
  const memberIds = tree["member_ids"];
  if (!Array.isArray(memberIds)) {
    throw new TypeError(`purge tree ${String(tree["run_id"])} came back without its member ids`);
  }
  return memberIds.map(String);
}

async function deleteRuns(client: Queryable, tenant: string, runIds: readonly string[]): Promise<void> {
  await client.query(DELETE_ENTRIES_OF_RUNS, [tenant, runIds]);
  await client.query(DELETE_RUNS, [tenant, runIds]);
}

async function unavailableWhenTransient<T>(
  operation: "createSchema" | "migrate" | "listRuns" | "purgeClosed",
  work: () => Promise<T>,
): Promise<T> {
  try {
    return await work();
  } catch (error) {
    throw isTransientDriverFailure(error)
      ? new StoreUnavailable(`store unavailable during ${operation}`, { cause: error })
      : error;
  }
}

async function applySteps(client: Queryable, steps: readonly string[]): Promise<void> {
  for (const step of steps) {
    await client.query(step);
  }
}

async function storedSchemaVersion(database: Queryable): Promise<number> {
  const tables = (await database.query(SELECT_SCHEMA_TABLES)).rows.at(0);
  if (tables?.["marked"] === true) {
    const marker = (await database.query(SELECT_SCHEMA_VERSION)).rows.at(0);
    if (marker !== undefined) {
      return Number(marker["version"]);
    }
  }
  return EMPTY_STORE_SCHEMA_VERSION;
}

async function lockedSchemaVersion(client: Queryable): Promise<number> {
  await client.query(LOCK_SCHEMA);
  return storedSchemaVersion(client);
}

export class PostgresStore implements Store, RunCatalog {
  readonly #pool: PostgresPool;
  readonly #entries: EntryCodec;
  readonly #tenantRunCap: number | undefined;
  #sessionSettingsVerified = false;
  #currentSchemaVerified = false;

  constructor(pool: PostgresPool, options: StoreOptions = {}) {
    this.#entries = entryCodec(options);
    this.#tenantRunCap = validTenantRunCap(options);
    this.#pool = pool;
  }

  async createSchema(): Promise<void> {
    await unavailableWhenTransient("createSchema", async () => {
      await this.#requireSessionSettings();
      await inDurableTransaction(this.#pool, async (client) => {
        const found = await lockedSchemaVersion(client);
        if (found === EMPTY_STORE_SCHEMA_VERSION) {
          await applySteps(client, CREATE_SCHEMA_STEPS);
        } else {
          requireCurrentSchema(found, MIGRATE_COMMAND);
        }
      });
    });
  }

  async migrate({ dryRun = false }: MigrateOptions = {}): Promise<MigrationReport> {
    return unavailableWhenTransient("migrate", async () => {
      if (dryRun) {
        const found = await storedSchemaVersion(this.#pool);
        return migrationReport(found, migrationStepsFrom(found), false);
      }
      return inDurableTransaction(this.#pool, async (client) => {
        const found = await lockedSchemaVersion(client);
        const steps = migrationStepsFrom(found);
        if (steps.length > 0) {
          await client.query(BOUND_MIGRATE_LOCK_WAIT);
          await applySteps(client, found === EMPTY_STORE_SCHEMA_VERSION ? CREATE_SCHEMA_STEPS : ADD_RUN_TIMES_STEPS);
        }
        return migrationReport(found, steps, steps.length > 0);
      });
    });
  }

  async create(
    tenant: string,
    runId: string,
    entries: readonly string[],
    journalVersion: number,
    closes: boolean,
    parent: Parent | undefined,
  ): Promise<number> {
    requireEntries("create", runId, entries);
    requireJournalVersion(runId, journalVersion);
    requireWholeParent(runId, parent);
    const sealed = this.#entries.sealNewRun(tenant, runId, entries, journalVersion, parent, closes);
    const created = await this.#onRun("create", runId, () =>
      this.#pool
        .query(CREATE_RUN, [
          tenant,
          runId,
          entries.length,
          INITIAL_EPOCH,
          seqsFrom(0, entries.length),
          sealed,
          this.#tenantRunCap ?? null,
          journalVersion,
          closes,
          parent?.runId ?? null,
          parent?.effect ?? null,
        ])
        .catch((error: unknown) => {
          throw isExistingRun(error) ? runConflict("create", runId) : error;
        }),
    );
    const outcome = created.rows.at(0);
    if (outcome?.["run_exists"] === true) {
      throw runConflict("create", runId);
    }
    if (!closes && outcome?.["slot_taken"] !== true) {
      throw tenantRunCapReached(tenant, runId);
    }
    return INITIAL_EPOCH;
  }

  async load(tenant: string, runId: string): Promise<Journal | undefined> {
    const snapshot = await this.#onRun("load", runId, () =>
      inTransaction(
        this.#pool,
        BEGIN_SNAPSHOT,
        async (client): Promise<Snapshot> => ({
          runs: (await client.query(SELECT_RUN, [tenant, runId])).rows,
          entries: (await client.query(SELECT_ENTRIES, [tenant, runId])).rows,
        }),
      ),
    );
    const run = snapshot.runs.at(0);
    return run === undefined
      ? undefined
      : this.#entries.open(tenant, runId, journalFromRows(runId, run, snapshot.entries));
  }

  async claim(tenant: string, runId: string, epoch: number, length: number): Promise<number> {
    const claimed = await this.#onRun("claim", runId, () =>
      this.#pool.query(CLAIM_RUN, [tenant, runId, epoch, length]),
    );
    const run = claimed.rows.at(0);
    if (run === undefined) {
      throw runConflict("claim", runId);
    }
    return Number(run["epoch"]);
  }

  async append(
    tenant: string,
    runId: string,
    epoch: number,
    seq: number,
    entries: readonly string[],
    closes: boolean,
  ): Promise<void> {
    requireEntries("append", runId, entries);
    const sealed = this.#entries.sealAppend(tenant, runId, seq, entries, closes);
    const inserted = await this.#onRun("append", runId, () =>
      this.#pool.query(APPEND_ENTRIES, [
        tenant,
        runId,
        seq,
        seq + entries.length,
        epoch,
        seqsFrom(seq, entries.length),
        sealed,
        closes,
      ]),
    );
    if (inserted.rowCount === 0) {
      throw runConflict("append", runId);
    }
  }

  async listRuns(tenant: string, { state, rootOnly, after, limit }: RunQuery): Promise<readonly RunSummary[]> {
    const statements = LIST_RUNS[state];
    const listed = await unavailableWhenTransient("listRuns", async () => {
      await this.#requireReady();
      return this.#pool.query(rootOnly ? statements.rootRuns : statements.anyRuns, [
        tenant,
        after ?? NO_RUN_BEFORE_THE_FIRST,
        limit + 1,
      ]);
    });
    return listed.rows.map(runSummaryFromRow);
  }

  async runTree(tenant: string, runId: string): Promise<readonly string[] | undefined> {
    const members = await this.#onRun("runTree", runId, () => this.#pool.query(SELECT_TREE, [tenant, runId]));
    return members.rows.length === 0 ? undefined : members.rows.map((member) => String(member["run_id"]));
  }

  async deleteTree(tenant: string, runId: string): Promise<boolean> {
    return this.#onRun("deleteTree", runId, () =>
      inDurableTransaction(this.#pool, async (client) => {
        const run = (await client.query(LOCK_RUN, [tenant, runId])).rows.at(0);
        if (run === undefined) {
          return false;
        }
        if (isStoredTrue(run["has_parent_row"])) {
          throw new RunNotDeletable(runId, "child_run");
        }
        const members = (await client.query(SELECT_TREE_MEMBERS, [tenant, runId])).rows;
        const firstOpenMember = members.find((member) => !isStoredTrue(member["closed"]));
        if (firstOpenMember !== undefined) {
          throw new RunNotDeletable(String(firstOpenMember["run_id"]), "open_run");
        }
        await deleteRuns(
          client,
          tenant,
          members.map((member) => String(member["run_id"])),
        );
        return true;
      }),
    );
  }

  async purgeClosed(
    tenant: string,
    closedBeforeMs: number,
    after: PurgeCursor | undefined,
    limit: number,
  ): Promise<PurgeBatch> {
    const selectTrees = after === undefined ? SELECT_PURGE_TREES_FROM_START : SELECT_PURGE_TREES_AFTER_CURSOR;
    const values = [tenant, closedBeforeMs, limit, ...(after === undefined ? [] : [after.closedAtMs, after.runId])];
    return unavailableWhenTransient("purgeClosed", async () => {
      await this.#requireReady();
      return inDurableTransaction(this.#pool, async (client) => {
        const trees = (await client.query(selectTrees, values)).rows;
        const purgedRunIds = trees.filter((tree) => isStoredTrue(tree["purgeable"])).flatMap(memberIdsOf);
        if (purgedRunIds.length > 0) {
          await deleteRuns(client, tenant, purgedRunIds);
        }
        return purgeBatch(trees.map(purgeCandidateFromRow), limit);
      });
    });
  }

  async #requireReady(): Promise<void> {
    await this.#requireSessionSettings();
    await this.#requireCurrentSchema();
  }

  async #onRun<T>(operation: RunOperation, runId: string, work: () => Promise<T>): Promise<T> {
    try {
      await this.#requireReady();
      return await work();
    } catch (error) {
      throw isTransientDriverFailure(error) ? storeUnavailable(operation, runId, error) : error;
    }
  }

  async #requireSessionSettings(): Promise<void> {
    if (this.#sessionSettingsVerified) {
      return;
    }
    const settings = (await this.#pool.query(SELECT_SESSION_SETTINGS)).rows.at(0);
    const isolation = settings?.["default_transaction_isolation"];
    if (STATEMENT_SNAPSHOT_ISOLATIONS.has(isolation)) {
      throw new StoreMisconfigured(
        `postgres default_transaction_isolation is ${String(isolation)}: store statements need read committed`,
      );
    }
    this.#sessionSettingsVerified = true;
  }

  async #requireCurrentSchema(): Promise<void> {
    if (this.#currentSchemaVerified) {
      return;
    }
    requireCurrentSchema(await storedSchemaVersion(this.#pool), MIGRATE_COMMAND);
    this.#currentSchemaVerified = true;
  }
}
