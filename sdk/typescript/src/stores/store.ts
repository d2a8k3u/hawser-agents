export const INITIAL_EPOCH = 1;
export const DEFAULT_TENANT = "default";
export const DEFAULT_RUN_PAGE = 100;
export const MAX_RUN_PAGE = 1000;

const SMALLEST_TENANT_RUN_CAP = 1;
const LARGEST_JOURNAL_VERSION = 32767;
const SMALLEST_RUN_PAGE = 1;
const RUN_STATES: ReadonlySet<string> = new Set(["open", "closed", "all"]);

export type Parent = {
  readonly runId: string;
  readonly effect: number;
};

export type Journal = {
  readonly entries: readonly string[];
  readonly epoch: number;
  readonly journalVersion: number;
  readonly closed: boolean;
  readonly parent: Parent | undefined;
};

export type StoreOptions = {
  readonly tenantRunCap?: number;
};

export type RunState = "open" | "closed" | "all";

export type RunQuery = {
  readonly state: RunState;
  readonly rootOnly: boolean;
  readonly after: string | undefined;
  readonly limit: number;
};

export type RunSummary = {
  readonly runId: string;
  readonly closed: boolean;
  readonly parentRunId?: string;
  readonly createdAt: Date;
  readonly closedAt?: Date;
};

export type RunPage = {
  readonly runs: readonly RunSummary[];
  readonly nextAfter: string | undefined;
};

export function runSummary(
  runId: string,
  closed: boolean,
  parentRunId: string | undefined,
  createdAtMs: number,
  closedAtMs: number | undefined,
): RunSummary {
  return {
    runId,
    closed,
    ...(parentRunId === undefined ? {} : { parentRunId }),
    createdAt: new Date(createdAtMs),
    ...(closedAtMs === undefined ? {} : { closedAt: new Date(closedAtMs) }),
  };
}

function isRunState(state: string): state is RunState {
  return RUN_STATES.has(state);
}

export function runQuery(state: string, rootOnly: boolean, after: string | undefined, limit: number): RunQuery {
  if (!isRunState(state)) {
    throw new RangeError(`state must be one of ${[...RUN_STATES].join(", ")}, got ${state}`);
  }
  if (!Number.isInteger(limit) || limit < SMALLEST_RUN_PAGE || limit > MAX_RUN_PAGE) {
    throw new RangeError(`limit must be an integer from ${SMALLEST_RUN_PAGE} to ${MAX_RUN_PAGE}, got ${limit}`);
  }
  if (after === "") {
    throw new RangeError("after must be the run id of a listed run, got an empty string");
  }
  return { state, rootOnly, after, limit };
}

export function runPage(rows: readonly RunSummary[], limit: number): RunPage {
  const runs = rows.slice(0, limit);
  return { runs, nextAfter: rows.length > limit ? runs.at(-1)?.runId : undefined };
}

export function requireEntries(operation: "create" | "append", runId: string, entries: readonly string[]): void {
  if (entries.length === 0) {
    throw new RangeError(`${operation} of run ${runId} needs at least one entry`);
  }
}

export function requireJournalVersion(runId: string, journalVersion: number): void {
  if (!Number.isInteger(journalVersion) || journalVersion < 0 || journalVersion > LARGEST_JOURNAL_VERSION) {
    throw new RangeError(
      `create of run ${runId} needs a journal version from 0 to ${LARGEST_JOURNAL_VERSION}, got ${journalVersion}`,
    );
  }
}

export function requireWholeParent(runId: string, parent: Parent | undefined): void {
  if (parent === undefined) {
    return;
  }
  if (parent.runId === "" || !Number.isSafeInteger(parent.effect) || parent.effect < 0) {
    throw new RangeError(
      `create of run ${runId} needs a parent link with a run id and a non-negative safe integer effect, got effect ${parent.effect}`,
    );
  }
}

export function validTenantRunCap({ tenantRunCap }: StoreOptions): number | undefined {
  if (tenantRunCap === undefined) {
    return undefined;
  }
  if (!Number.isSafeInteger(tenantRunCap) || tenantRunCap < SMALLEST_TENANT_RUN_CAP) {
    throw new RangeError(
      `tenantRunCap must be an integer of at least ${SMALLEST_TENANT_RUN_CAP}, got ${String(tenantRunCap)}`,
    );
  }
  return tenantRunCap;
}

export interface Store {
  create(
    tenant: string,
    runId: string,
    entries: readonly string[],
    journalVersion: number,
    closes: boolean,
    parent: Parent | undefined,
  ): Promise<number>;
  load(tenant: string, runId: string): Promise<Journal | undefined>;
  claim(tenant: string, runId: string, epoch: number, length: number): Promise<number>;
  append(
    tenant: string,
    runId: string,
    epoch: number,
    seq: number,
    entries: readonly string[],
    closes: boolean,
  ): Promise<void>;
}

export interface RunCatalog {
  listRuns(tenant: string, query: RunQuery): Promise<readonly RunSummary[]>;
  runTree(tenant: string, runId: string): Promise<readonly string[] | undefined>;
}

export function isRunCatalog(store: Store): store is Store & RunCatalog {
  return (
    "listRuns" in store &&
    typeof store.listRuns === "function" &&
    "runTree" in store &&
    typeof store.runTree === "function"
  );
}
