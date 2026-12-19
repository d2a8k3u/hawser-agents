export const INITIAL_EPOCH = 1;
export const DEFAULT_TENANT = "default";

const SMALLEST_TENANT_RUN_CAP = 1;
const LARGEST_JOURNAL_VERSION = 32767;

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
