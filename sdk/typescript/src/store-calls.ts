import { RunConflict, StoreMisconfigured, StoreUnavailable, TenantRunCap } from "./errors.ts";
import { storeUnavailable, type RunOperation } from "./stores/failures.ts";
import {
  isRunCatalog,
  type Journal,
  type Parent,
  type PurgeBatch,
  type PurgeCursor,
  type RunCatalog,
  type RunQuery,
  type RunSummary,
  type Store,
} from "./stores/store.ts";

const STORE_CALL_TIMEOUT_MS = 5_000;
const CATALOG_REQUIRED = "listRuns, deleteTree, purgeRuns and treeRunIds need InMemoryStore, SqliteStore or PostgresStore";
const STORE_RETRY_BACKOFFS_MS = [500, 1_000] as const;

class StoreCallTimedOut extends Error {
  static {
    this.prototype.name = "StoreCallTimedOut";
  }

  constructor() {
    super(`store call exceeded ${STORE_CALL_TIMEOUT_MS} ms`);
  }
}

function backoff(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

async function withinStoreCallTimeout<T>(call: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new StoreCallTimedOut()), STORE_CALL_TIMEOUT_MS);
  });
  try {
    return await Promise.race([call, timedOut]);
  } finally {
    clearTimeout(timer);
  }
}

export class StoreCalls implements Store {
  readonly #store: Store;

  constructor(store: Store) {
    this.#store = store;
  }

  async create(
    tenant: string,
    runId: string,
    entries: readonly string[],
    journalVersion: number,
    closes: boolean,
    parent: Parent | undefined,
  ): Promise<number> {
    return this.#retriedUnlessRefusedByOwnCommit(
      "create",
      runId,
      (error) => error instanceof RunConflict || error instanceof TenantRunCap,
      () => this.#store.create(tenant, runId, entries, journalVersion, closes, parent),
    );
  }

  load(tenant: string, runId: string): Promise<Journal | undefined> {
    return this.#retried("load", runId, () => this.#store.load(tenant, runId));
  }

  claim(tenant: string, runId: string, epoch: number, length: number): Promise<number> {
    return this.#retriedUnlessRefusedByOwnCommit(
      "claim",
      runId,
      (error) => error instanceof RunConflict,
      () => this.#store.claim(tenant, runId, epoch, length),
    );
  }

  append(
    tenant: string,
    runId: string,
    epoch: number,
    seq: number,
    entries: readonly string[],
    closes: boolean,
  ): Promise<void> {
    return this.#retried("append", runId, async (attempt) => {
      try {
        await this.#store.append(tenant, runId, epoch, seq, entries, closes);
      } catch (error) {
        const earlierAttemptMayHaveCommitted = attempt > 0 && error instanceof RunConflict;
        if (!(earlierAttemptMayHaveCommitted && (await this.#holdsBatch(tenant, runId, epoch, seq, entries)))) {
          throw error;
        }
      }
    });
  }

  async listRuns(tenant: string, query: RunQuery): Promise<readonly RunSummary[]> {
    const catalog = this.#catalog();
    return this.#retried("listRuns", undefined, () => catalog.listRuns(tenant, query));
  }

  async runTree(tenant: string, runId: string): Promise<readonly string[] | undefined> {
    const catalog = this.#catalog();
    return this.#retried("runTree", runId, () => catalog.runTree(tenant, runId));
  }

  async deleteTree(tenant: string, runId: string): Promise<boolean> {
    const catalog = this.#catalog();
    return this.#retried("deleteTree", runId, async (attempt) => {
      const deleted = await catalog.deleteTree(tenant, runId);
      const earlierAttemptMayHaveDeleted = attempt > 0;
      return deleted || earlierAttemptMayHaveDeleted;
    });
  }

  async purgeBatch(
    tenant: string,
    closedBeforeMs: number,
    after: PurgeCursor | undefined,
    limit: number,
  ): Promise<PurgeBatch> {
    const catalog = this.#catalog();
    try {
      return await withinStoreCallTimeout(catalog.purgeClosed(tenant, closedBeforeMs, after, limit));
    } catch (error) {
      throw error instanceof StoreCallTimedOut ? storeUnavailable("purgeRuns", undefined, error) : error;
    }
  }

  #catalog(): RunCatalog {
    if (!isRunCatalog(this.#store)) {
      throw new TypeError(CATALOG_REQUIRED);
    }
    return this.#store;
  }

  async #holdsBatch(
    tenant: string,
    runId: string,
    epoch: number,
    seq: number,
    entries: readonly string[],
  ): Promise<boolean> {
    const journal = await this.#store.load(tenant, runId);
    return (
      journal !== undefined &&
      journal.epoch === epoch &&
      entries.every((entry, offset) => journal.entries[seq + offset] === entry)
    );
  }

  async #retriedUnlessRefusedByOwnCommit<T>(
    operation: RunOperation,
    runId: string,
    isRefusal: (error: unknown) => boolean,
    call: () => Promise<T>,
  ): Promise<T> {
    let earlierAttemptMayHaveCommitted = false;
    try {
      return await this.#retried(operation, runId, (attempt) => {
        earlierAttemptMayHaveCommitted = attempt > 0;
        return call();
      });
    } catch (error) {
      if (earlierAttemptMayHaveCommitted && isRefusal(error)) {
        throw storeUnavailable(operation, runId, error);
      }
      throw error;
    }
  }

  async #retried<T>(
    operation: RunOperation,
    runId: string | undefined,
    call: (attempt: number) => Promise<T>,
  ): Promise<T> {
    let failure: unknown;
    for (let attempt = 0; attempt <= STORE_RETRY_BACKOFFS_MS.length; attempt += 1) {
      if (attempt > 0) {
        await backoff(STORE_RETRY_BACKOFFS_MS[attempt - 1]);
      }
      try {
        return await withinStoreCallTimeout(call(attempt));
      } catch (error) {
        const retryable =
          (error instanceof StoreUnavailable && !(error instanceof StoreMisconfigured)) ||
          error instanceof StoreCallTimedOut;
        if (!retryable) {
          throw error;
        }
        failure = error;
      }
    }
    throw failure instanceof StoreUnavailable ? failure : storeUnavailable(operation, runId, failure);
  }
}
