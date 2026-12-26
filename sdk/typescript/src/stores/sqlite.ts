import { extname } from "node:path";
import { setImmediate as nextEventLoopTurn } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import { RunNotDeletable, StoreSchemaNewer, StoreSchemaOutdated, StoreUnavailable } from "../errors.ts";
import { storeUnavailable, type RunOperation } from "./failures.ts";
import { entryCodec, type EntryCodec } from "./journal-cipher.ts";
import type { MigrateOptions, MigrationReport } from "./schema-version.ts";
import {
  DOMAIN_ERRORS,
  isReplyEnvelope,
  type AppendRequest,
  type Failure,
  type Reply,
  type Request,
  type RequestEnvelope,
  type WorkerSettings,
} from "./sqlite-protocol.ts";
import {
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
  type RunSummary,
  type Store,
  type StoreOptions,
} from "./store.ts";

const SHELL_SAFE_ARGUMENT = /^[\w@%+=:,./-]+$/;
const WORKER_FILE = new URL(`./sqlite-worker${extname(fileURLToPath(import.meta.url))}`, import.meta.url);
const MAX_APPENDS_PER_COMMIT = 64;
const MAX_ENTRY_BYTES_PER_COMMIT = 1024 * 1024;

type Context =
  | { readonly operation: RunOperation; readonly runId: string }
  | { readonly operation: "listRuns" | "purgeClosed" | "createSchema" | "migrate" | "close" };

type PendingReply = {
  readonly resolve: (reply: Reply) => void;
  readonly reject: (error: unknown) => void;
};

type PendingAppend = {
  readonly request: AppendRequest;
  readonly entryBytes: number;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
};

function shellQuoted(argument: string): string {
  return SHELL_SAFE_ARGUMENT.test(argument) ? argument : `'${argument.replaceAll("'", `'"'"'`)}'`;
}

function utf8Size(entries: readonly string[]): number {
  return entries.reduce((total, entry) => total + Buffer.byteLength(entry), 0);
}

function commitBatchLength(queue: readonly PendingAppend[]): number {
  let bytes = 0;
  for (const [position, { entryBytes }] of queue.entries()) {
    if (position > 0 && (position === MAX_APPENDS_PER_COMMIT || bytes + entryBytes > MAX_ENTRY_BYTES_PER_COMMIT)) {
      return position;
    }
    bytes += entryBytes;
  }
  return queue.length;
}

function unavailable(context: Context, cause: Error): StoreUnavailable {
  return "runId" in context
    ? storeUnavailable(context.operation, context.runId, cause)
    : new StoreUnavailable(`store unavailable during ${context.operation}`, { cause });
}

function errorFrom(failure: Failure, context: Context): Error {
  switch (failure.kind) {
    case "busy":
      return unavailable(context, failure.error);
    case "domain":
      return new DOMAIN_ERRORS[failure.errorClass](failure.message);
    case "notDeletable":
      return new RunNotDeletable(failure.runId, failure.reason);
    case "schemaNewer":
      return new StoreSchemaNewer(failure.found, failure.expected);
    case "schemaOutdated":
      return new StoreSchemaOutdated(failure.found, failure.expected, failure.command);
    case "other":
      return failure.error;
  }
}

function unexpectedReply(reply: Reply): Error {
  return new Error(`the SQLite worker answered with ${reply.kind}, which its request does not allow`);
}

export class SqliteStore implements Store, RunCatalog {
  readonly #entries: EntryCodec;
  readonly #settings: WorkerSettings;
  readonly #pendingReplies = new Map<number, PendingReply>();
  readonly #pendingAppends: PendingAppend[] = [];
  #worker: Worker | undefined;
  #lastRequestId = 0;
  #committer: Promise<void> | undefined;
  #closed = false;

  constructor(path: string, options: StoreOptions = {}) {
    this.#entries = entryCodec(options);
    this.#settings = {
      path,
      tenantRunCap: validTenantRunCap(options),
      migrateCommand: `hawser-agents-migrate --sqlite ${shellQuoted(path)}`,
    };
  }

  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    await this.#committer;
    const worker = this.#worker;
    if (worker === undefined) {
      return;
    }
    try {
      await this.#request({ op: "close" }, { operation: "close" });
    } finally {
      await worker.terminate();
    }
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
    this.#requireOpen();
    const sealed = this.#entries.sealNewRun(tenant, runId, entries, journalVersion, parent, closes);
    const reply = await this.#request(
      { op: "create", tenant, runId, entries: sealed, journalVersion, closes, parent },
      { operation: "create", runId },
    );
    if (reply.kind !== "created") {
      throw unexpectedReply(reply);
    }
    return reply.epoch;
  }

  async load(tenant: string, runId: string): Promise<Journal | undefined> {
    this.#requireOpen();
    const reply = await this.#request({ op: "load", tenant, runId }, { operation: "load", runId });
    if (reply.kind !== "loaded") {
      throw unexpectedReply(reply);
    }
    return reply.journal === undefined ? undefined : this.#entries.open(tenant, runId, reply.journal);
  }

  async claim(tenant: string, runId: string, epoch: number, length: number): Promise<number> {
    this.#requireOpen();
    const reply = await this.#request({ op: "claim", tenant, runId, epoch, length }, { operation: "claim", runId });
    if (reply.kind !== "claimed") {
      throw unexpectedReply(reply);
    }
    return reply.epoch;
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
    this.#requireOpen();
    const sealed = this.#entries.sealAppend(tenant, runId, seq, entries, closes);
    await new Promise<void>((resolve, reject) => {
      this.#pendingAppends.push({
        request: { tenant, runId, epoch, seq, entries: sealed, closes },
        entryBytes: utf8Size(sealed),
        resolve,
        reject,
      });
      this.#committer ??= this.#commitPendingAppends();
    });
  }

  async listRuns(tenant: string, query: RunQuery): Promise<readonly RunSummary[]> {
    this.#requireOpen();
    const reply = await this.#request({ op: "listRuns", tenant, query }, { operation: "listRuns" });
    if (reply.kind !== "listed") {
      throw unexpectedReply(reply);
    }
    return reply.runs;
  }

  async runTree(tenant: string, runId: string): Promise<readonly string[] | undefined> {
    this.#requireOpen();
    const reply = await this.#request({ op: "runTree", tenant, runId }, { operation: "runTree", runId });
    if (reply.kind !== "tree") {
      throw unexpectedReply(reply);
    }
    return reply.runIds;
  }

  async deleteTree(tenant: string, runId: string): Promise<boolean> {
    this.#requireOpen();
    const reply = await this.#request({ op: "deleteTree", tenant, runId }, { operation: "deleteTree", runId });
    if (reply.kind !== "deleted") {
      throw unexpectedReply(reply);
    }
    return reply.found;
  }

  async purgeClosed(
    tenant: string,
    closedBeforeMs: number,
    after: PurgeCursor | undefined,
    limit: number,
  ): Promise<PurgeBatch> {
    this.#requireOpen();
    const reply = await this.#request(
      { op: "purgeClosed", tenant, closedBeforeMs, after, limit },
      { operation: "purgeClosed" },
    );
    if (reply.kind !== "purged") {
      throw unexpectedReply(reply);
    }
    return reply.batch;
  }

  async createSchema(): Promise<void> {
    this.#requireOpen();
    const reply = await this.#request({ op: "createSchema" }, { operation: "createSchema" });
    if (reply.kind !== "schemaReady") {
      throw unexpectedReply(reply);
    }
  }

  async migrate({ dryRun = false }: MigrateOptions = {}): Promise<MigrationReport> {
    this.#requireOpen();
    const reply = await this.#request({ op: "migrate", dryRun }, { operation: "migrate" });
    if (reply.kind !== "migrated") {
      throw unexpectedReply(reply);
    }
    return reply.report;
  }

  #requireOpen(): void {
    if (this.#closed) {
      throw new Error("SqliteStore is closed");
    }
  }

  async #commitPendingAppends(): Promise<void> {
    try {
      await nextEventLoopTurn();
      while (this.#pendingAppends.length > 0) {
        await this.#commit(this.#pendingAppends.splice(0, commitBatchLength(this.#pendingAppends)));
      }
    } finally {
      this.#committer = undefined;
    }
  }

  async #commit(batch: readonly PendingAppend[]): Promise<void> {
    const outcomes = await this.#appendOutcomes(batch);
    batch.forEach(({ resolve, reject }, position) => {
      const outcome = outcomes[position];
      if (outcome === undefined) {
        resolve();
      } else {
        reject(outcome);
      }
    });
  }

  async #appendOutcomes(batch: readonly PendingAppend[]): Promise<readonly (Error | undefined)[]> {
    let reply: Reply;
    try {
      reply = await this.#send({ op: "append", batch: batch.map(({ request }) => request) });
    } catch (error) {
      const failure = error instanceof Error ? error : new Error(String(error));
      return batch.map(() => failure);
    }
    const contextOf = ({ request }: PendingAppend): Context => ({ operation: "append", runId: request.runId });
    switch (reply.kind) {
      case "appended": {
        const { failures } = reply;
        return batch.map((pending, position) => {
          const failure = failures[position];
          return failure === undefined ? undefined : errorFrom(failure, contextOf(pending));
        });
      }
      case "failed": {
        const { failure } = reply;
        return batch.map((pending) => errorFrom(failure, contextOf(pending)));
      }
      default:
        return batch.map(() => unexpectedReply(reply));
    }
  }

  async #request(request: Request, context: Context): Promise<Reply> {
    const reply = await this.#send(request);
    if (reply.kind === "failed") {
      throw errorFrom(reply.failure, context);
    }
    return reply;
  }

  #send(request: Request): Promise<Reply> {
    const worker = this.#connected();
    const id = ++this.#lastRequestId;
    const envelope: RequestEnvelope = { id, request };
    return new Promise<Reply>((resolve, reject) => {
      if (this.#pendingReplies.size === 0) {
        worker.ref();
      }
      this.#pendingReplies.set(id, { resolve, reject });
      worker.postMessage(envelope);
    });
  }

  #connected(): Worker {
    if (this.#worker !== undefined) {
      return this.#worker;
    }
    const worker = new Worker(WORKER_FILE, { workerData: this.#settings });
    worker.unref();
    worker.on("message", (message: unknown) => this.#deliver(worker, message));
    worker.on("error", (error) => this.#lose(worker, error));
    worker.on("exit", (exitCode) => this.#lose(worker, new Error(`the SQLite worker exited with code ${exitCode}`)));
    this.#worker = worker;
    return worker;
  }

  #deliver(worker: Worker, message: unknown): void {
    if (!isReplyEnvelope(message)) {
      throw new TypeError("the SQLite worker sent a message that is not a reply");
    }
    const pending = this.#pendingReplies.get(message.id);
    this.#pendingReplies.delete(message.id);
    if (this.#pendingReplies.size === 0) {
      worker.unref();
    }
    pending?.resolve(message.reply);
  }

  #lose(worker: Worker, cause: Error): void {
    if (this.#worker !== worker) {
      return;
    }
    this.#worker = undefined;
    const pending = [...this.#pendingReplies.values()];
    this.#pendingReplies.clear();
    for (const { reject } of pending) {
      reject(new StoreUnavailable("the SQLite worker of the store stopped", { cause }));
    }
  }
}
