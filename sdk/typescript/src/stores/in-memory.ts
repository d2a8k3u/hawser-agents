import { runConflict, tenantRunCapReached, type RunOperation } from "./failures.ts";
import { SCHEMA_VERSION, migrationReport, type MigrationReport } from "./schema-version.ts";
import {
  INITIAL_EPOCH,
  requireEntries,
  requireJournalVersion,
  requireWholeParent,
  validTenantRunCap,
  type Journal,
  type Parent,
  type Store,
  type StoreOptions,
} from "./store.ts";

type StoredRun = {
  readonly journal: Journal;
  readonly createdAtMs: number;
  readonly closedAtMs: number | undefined;
};

export class InMemoryStore implements Store {
  readonly #tenantRunCap: number | undefined;
  readonly #runsByTenant = new Map<string, Map<string, StoredRun>>();
  readonly #openRunsByTenant = new Map<string, number>();

  constructor(options: StoreOptions = {}) {
    this.#tenantRunCap = validTenantRunCap(options);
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
    const runs = this.#runsByTenant.get(tenant) ?? new Map<string, StoredRun>();
    if (runs.has(runId)) {
      throw runConflict("create", runId);
    }
    const openRuns = this.#openRuns(tenant);
    if (!closes && this.#tenantRunCap !== undefined && openRuns >= this.#tenantRunCap) {
      throw tenantRunCapReached(tenant, runId);
    }
    const createdAtMs = Date.now();
    runs.set(runId, {
      journal: {
        entries: [...entries],
        epoch: INITIAL_EPOCH,
        journalVersion,
        closed: closes,
        parent: parent === undefined ? undefined : { ...parent },
      },
      createdAtMs,
      closedAtMs: closes ? createdAtMs : undefined,
    });
    this.#runsByTenant.set(tenant, runs);
    if (!closes) {
      this.#openRunsByTenant.set(tenant, openRuns + 1);
    }
    return INITIAL_EPOCH;
  }

  async load(tenant: string, runId: string): Promise<Journal | undefined> {
    return this.#runsByTenant.get(tenant)?.get(runId)?.journal;
  }

  async claim(tenant: string, runId: string, epoch: number, length: number): Promise<number> {
    const run = this.#owned("claim", tenant, runId, epoch, length);
    const claimedEpoch = epoch + 1;
    this.#store(tenant, runId, { ...run, journal: { ...run.journal, epoch: claimedEpoch } });
    return claimedEpoch;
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
    const run = this.#owned("append", tenant, runId, epoch, seq);
    if (run.journal.closed) {
      throw runConflict("append", runId);
    }
    this.#store(tenant, runId, {
      ...run,
      journal: { ...run.journal, entries: [...run.journal.entries, ...entries], closed: closes },
      closedAtMs: closes ? Date.now() : undefined,
    });
    if (closes) {
      this.#openRunsByTenant.set(tenant, this.#openRuns(tenant) - 1);
    }
  }

  async migrate(): Promise<MigrationReport> {
    return migrationReport(SCHEMA_VERSION, [], false);
  }

  #openRuns(tenant: string): number {
    return this.#openRunsByTenant.get(tenant) ?? 0;
  }

  #store(tenant: string, runId: string, run: StoredRun): void {
    this.#runsByTenant.get(tenant)?.set(runId, run);
  }

  #owned(operation: RunOperation, tenant: string, runId: string, epoch: number, nextSeq: number): StoredRun {
    const run = this.#runsByTenant.get(tenant)?.get(runId);
    if (run === undefined || run.journal.epoch !== epoch || run.journal.entries.length !== nextSeq) {
      throw runConflict(operation, runId);
    }
    return run;
  }
}
