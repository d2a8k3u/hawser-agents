import { RunNotDeletable } from "../errors.ts";
import { runConflict, tenantRunCapReached, type RunOperation } from "./failures.ts";
import { SCHEMA_VERSION, migrationReport, type MigrationReport } from "./schema-version.ts";
import {
  INITIAL_EPOCH,
  purgeBatch,
  requireAppendedSeq,
  requireEntries,
  requireJournalVersion,
  requireWholeParent,
  validTenantRunCap,
  runSummary,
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

type StoredRun = {
  readonly journal: Journal;
  readonly createdAtMs: number;
  readonly closedAtMs: number | undefined;
};

type TreeMember = {
  readonly runId: string;
  readonly run: StoredRun;
};

function inState(closed: boolean, state: RunState): boolean {
  return state === "all" || closed === (state === "closed");
}

function byRunId(first: string, second: string): number {
  if (first === second) {
    return 0;
  }
  return first < second ? -1 : 1;
}

function byCreation(first: TreeMember, second: TreeMember): number {
  return first.run.createdAtMs - second.run.createdAtMs || byRunId(first.runId, second.runId);
}

function byPurgeKey(first: PurgeCursor, second: PurgeCursor): number {
  return first.closedAtMs - second.closedAtMs || byRunId(first.runId, second.runId);
}

function closedBefore({ run }: TreeMember, closedBeforeMs: number): boolean {
  return run.closedAtMs !== undefined && run.closedAtMs < closedBeforeMs;
}

function summaryOf(runId: string, { journal, createdAtMs, closedAtMs }: StoredRun): RunSummary {
  return runSummary(runId, journal.closed, journal.parent?.runId, createdAtMs, closedAtMs);
}

export class InMemoryStore implements Store, RunCatalog {
  readonly #tenantRunCap: number | undefined;
  readonly #runsByTenant = new Map<string, Map<string, StoredRun>>();
  readonly #openRunsByTenant = new Map<string, number>();
  readonly #childrenByTenant = new Map<string, Map<string, string[]>>();

  constructor(options: Pick<StoreOptions, "tenantRunCap"> = {}) {
    if (Object.hasOwn(options, "encryption")) {
      throw new TypeError("InMemoryStore takes no encryption: it keeps journals in memory only");
    }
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
    if (parent !== undefined) {
      this.#linkChild(tenant, parent.runId, runId);
    }
    if (!closes) {
      this.#openRunsByTenant.set(tenant, openRuns + 1);
    }
    return INITIAL_EPOCH;
  }

  async listRuns(tenant: string, { state, rootOnly, after, limit }: RunQuery): Promise<readonly RunSummary[]> {
    const runs = [...(this.#runsByTenant.get(tenant) ?? [])];
    return runs
      .filter(
        ([runId, { journal }]) =>
          (after === undefined || runId > after) &&
          inState(journal.closed, state) &&
          (!rootOnly || journal.parent === undefined),
      )
      .sort(([first], [second]) => byRunId(first, second))
      .slice(0, limit + 1)
      .map(([runId, run]) => summaryOf(runId, run));
  }

  async runTree(tenant: string, runId: string): Promise<readonly string[] | undefined> {
    const [root, ...descendants] = this.#tree(tenant, runId);
    if (root === undefined) {
      return undefined;
    }
    return [root, ...descendants.sort(byCreation)].map((member) => member.runId);
  }

  async deleteTree(tenant: string, runId: string): Promise<boolean> {
    const members = this.#tree(tenant, runId);
    const [root] = members;
    if (root === undefined) {
      return false;
    }
    const parentRunId = root.run.journal.parent?.runId;
    if (parentRunId !== undefined && this.#runsByTenant.get(tenant)?.has(parentRunId) === true) {
      throw new RunNotDeletable(runId, "child_run");
    }
    const openMember = members.filter(({ run }) => !run.journal.closed).sort(byCreation).at(0);
    if (openMember !== undefined) {
      throw new RunNotDeletable(openMember.runId, "open_run");
    }
    this.#forget(tenant, members);
    return true;
  }

  async purgeClosed(
    tenant: string,
    closedBeforeMs: number,
    after: PurgeCursor | undefined,
    limit: number,
  ): Promise<PurgeBatch> {
    const candidates = this.#rootsClosedBefore(tenant, closedBeforeMs)
      .filter((key) => after === undefined || byPurgeKey(key, after) > 0)
      .sort(byPurgeKey)
      .slice(0, limit)
      .map((key) => {
        const members = this.#tree(tenant, key.runId);
        return { key, members, purged: members.every((member) => closedBefore(member, closedBeforeMs)) };
      });
    for (const { members, purged } of candidates) {
      if (purged) {
        this.#forget(tenant, members);
      }
    }
    return purgeBatch(candidates, limit);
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
    requireAppendedSeq(runId, seq);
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

  #rootsClosedBefore(tenant: string, closedBeforeMs: number): PurgeCursor[] {
    return [...(this.#runsByTenant.get(tenant) ?? [])].flatMap(([runId, { journal, closedAtMs }]) =>
      journal.parent === undefined && closedAtMs !== undefined && closedAtMs < closedBeforeMs
        ? [{ closedAtMs, runId }]
        : [],
    );
  }

  #tree(tenant: string, runId: string): TreeMember[] {
    const runs = this.#runsByTenant.get(tenant);
    if (runs?.has(runId) !== true) {
      return [];
    }
    const children = this.#childrenByTenant.get(tenant);
    const memberIds = new Set([runId]);
    for (const member of memberIds) {
      for (const child of children?.get(member) ?? []) {
        memberIds.add(child);
      }
    }
    return [...memberIds].flatMap((member): TreeMember[] => {
      const run = runs.get(member);
      return run === undefined ? [] : [{ runId: member, run }];
    });
  }

  #forget(tenant: string, [root, ...descendants]: readonly TreeMember[]): void {
    const runs = this.#runsByTenant.get(tenant);
    const children = this.#childrenByTenant.get(tenant);
    if (root === undefined || runs === undefined) {
      return;
    }
    const parentRunId = root.run.journal.parent?.runId;
    if (children !== undefined && parentRunId !== undefined) {
      children.set(
        parentRunId,
        (children.get(parentRunId) ?? []).filter((sibling) => sibling !== root.runId),
      );
    }
    for (const { runId } of [root, ...descendants]) {
      runs.delete(runId);
      children?.delete(runId);
    }
  }

  #linkChild(tenant: string, parentRunId: string, runId: string): void {
    const children = this.#childrenByTenant.get(tenant) ?? new Map<string, string[]>();
    children.set(parentRunId, [...(children.get(parentRunId) ?? []), runId]);
    this.#childrenByTenant.set(tenant, children);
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
