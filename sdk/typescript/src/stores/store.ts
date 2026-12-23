export const INITIAL_EPOCH = 1;
export const DEFAULT_TENANT = "default";
export const DEFAULT_RUN_PAGE = 100;
export const MAX_RUN_PAGE = 1000;
export const DEFAULT_PURGE_BATCH = 50;
export const MAX_PURGE_BATCH = 1000;

const SMALLEST_TENANT_RUN_CAP = 1;
const LARGEST_JOURNAL_VERSION = 32767;
const FIRST_APPENDED_SEQ = 1;
const SMALLEST_RUN_PAGE = 1;
const SMALLEST_PURGE_BATCH = 1;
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

export type JournalEncryption = {
  readonly keys: readonly Uint8Array[];
  readonly allowPlaintextRows?: boolean;
};

export type StoreOptions = {
  readonly tenantRunCap?: number;
  readonly encryption?: JournalEncryption;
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

export type PurgeCursor = {
  readonly closedAtMs: number;
  readonly runId: string;
};

export type PurgeBatch = {
  readonly deleted: number;
  readonly nextAfter: PurgeCursor | undefined;
};

export type PurgeCandidate = {
  readonly key: PurgeCursor;
  readonly purged: boolean;
};

export function purgeCutoffMs(closedBefore: Date): number {
  if (!(closedBefore instanceof Date) || Number.isNaN(closedBefore.getTime())) {
    throw new RangeError(`closedBefore must be a valid Date, got ${String(closedBefore)}`);
  }
  return closedBefore.getTime();
}

export function checkedPurgeBatch(batchSize: number): number {
  if (!Number.isInteger(batchSize) || batchSize < SMALLEST_PURGE_BATCH || batchSize > MAX_PURGE_BATCH) {
    throw new RangeError(
      `batchSize must be an integer from ${SMALLEST_PURGE_BATCH} to ${MAX_PURGE_BATCH}, got ${batchSize}`,
    );
  }
  return batchSize;
}

export function purgeBatch(candidatesByKey: readonly PurgeCandidate[], limit: number): PurgeBatch {
  return {
    deleted: candidatesByKey.filter(({ purged }) => purged).length,
    nextAfter: candidatesByKey.length < limit ? undefined : candidatesByKey.at(-1)?.key,
  };
}

export function requireEntries(operation: "create" | "append", runId: string, entries: readonly string[]): void {
  if (entries.length === 0) {
    throw new RangeError(`${operation} of run ${runId} needs at least one entry`);
  }
}

export function requireAppendedSeq(runId: string, firstSeq: number): void {
  if (firstSeq < FIRST_APPENDED_SEQ) {
    throw new RangeError(
      `an append to run ${runId} starts at entry ${FIRST_APPENDED_SEQ} or later, got entry ${firstSeq}`,
    );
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
  deleteTree(tenant: string, runId: string): Promise<boolean>;
  purgeClosed(
    tenant: string,
    closedBeforeMs: number,
    after: PurgeCursor | undefined,
    limit: number,
  ): Promise<PurgeBatch>;
}

const RUN_CATALOG_METHODS: readonly (keyof RunCatalog)[] = ["listRuns", "runTree", "deleteTree", "purgeClosed"];

export function isRunCatalog(store: Store): store is Store & RunCatalog {
  return RUN_CATALOG_METHODS.every((method) => typeof Reflect.get(store, method) === "function");
}
