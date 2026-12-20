import { JournalError, RunConflict, TenantRunCap, type RunNotDeletable } from "../errors.ts";
import type { MigrationReport } from "./schema-version.ts";
import type { Journal, Parent, PurgeBatch, PurgeCursor, RunQuery, RunSummary } from "./store.ts";

export const DOMAIN_ERRORS = { RunConflict, TenantRunCap, JournalError };

export type DomainErrorClass = keyof typeof DOMAIN_ERRORS;

export type AppendRequest = {
  readonly tenant: string;
  readonly runId: string;
  readonly epoch: number;
  readonly seq: number;
  readonly entries: readonly string[];
  readonly closes: boolean;
};

export type WorkerSettings = {
  readonly path: string;
  readonly tenantRunCap: number | undefined;
  readonly migrateCommand: string;
};

export type Request =
  | {
      readonly op: "create";
      readonly tenant: string;
      readonly runId: string;
      readonly entries: readonly string[];
      readonly journalVersion: number;
      readonly closes: boolean;
      readonly parent: Parent | undefined;
    }
  | { readonly op: "load"; readonly tenant: string; readonly runId: string }
  | {
      readonly op: "claim";
      readonly tenant: string;
      readonly runId: string;
      readonly epoch: number;
      readonly length: number;
    }
  | { readonly op: "append"; readonly batch: readonly AppendRequest[] }
  | { readonly op: "listRuns"; readonly tenant: string; readonly query: RunQuery }
  | { readonly op: "runTree"; readonly tenant: string; readonly runId: string }
  | { readonly op: "deleteTree"; readonly tenant: string; readonly runId: string }
  | {
      readonly op: "purgeClosed";
      readonly tenant: string;
      readonly closedBeforeMs: number;
      readonly after: PurgeCursor | undefined;
      readonly limit: number;
    }
  | { readonly op: "createSchema" }
  | { readonly op: "migrate"; readonly dryRun: boolean }
  | { readonly op: "close" };

export type Failure =
  | { readonly kind: "busy"; readonly error: Error }
  | { readonly kind: "domain"; readonly errorClass: DomainErrorClass; readonly message: string }
  | { readonly kind: "notDeletable"; readonly runId: string; readonly reason: RunNotDeletable["reason"] }
  | { readonly kind: "schemaNewer"; readonly found: number; readonly expected: number }
  | {
      readonly kind: "schemaOutdated";
      readonly found: number;
      readonly expected: number;
      readonly command: string;
    }
  | { readonly kind: "other"; readonly error: Error };

export type Reply =
  | { readonly kind: "created"; readonly epoch: number }
  | { readonly kind: "loaded"; readonly journal: Journal | undefined }
  | { readonly kind: "claimed"; readonly epoch: number }
  | { readonly kind: "appended"; readonly failures: readonly (Failure | undefined)[] }
  | { readonly kind: "listed"; readonly runs: readonly RunSummary[] }
  | { readonly kind: "tree"; readonly runIds: readonly string[] | undefined }
  | { readonly kind: "deleted"; readonly found: boolean }
  | { readonly kind: "purged"; readonly batch: PurgeBatch }
  | { readonly kind: "schemaReady" }
  | { readonly kind: "migrated"; readonly report: MigrationReport }
  | { readonly kind: "closed" }
  | { readonly kind: "failed"; readonly failure: Failure };

export type RequestEnvelope = { readonly id: number; readonly request: Request };
export type ReplyEnvelope = { readonly id: number; readonly reply: Reply };

const REPLY_KINDS: ReadonlySet<string> = new Set([
  "created",
  "loaded",
  "claimed",
  "appended",
  "listed",
  "tree",
  "deleted",
  "purged",
  "schemaReady",
  "migrated",
  "closed",
  "failed",
]);

const REQUEST_OPS: ReadonlySet<string> = new Set([
  "create",
  "load",
  "claim",
  "append",
  "listRuns",
  "runTree",
  "deleteTree",
  "purgeClosed",
  "createSchema",
  "migrate",
  "close",
]);

function isTagged(value: unknown, tag: string, tags: ReadonlySet<string>): boolean {
  return typeof value === "object" && value !== null && tag in value && tags.has(String(Reflect.get(value, tag)));
}

function isEnvelope(value: unknown, body: string): value is { readonly id: number } {
  return typeof value === "object" && value !== null && "id" in value && typeof value.id === "number" && body in value;
}

export function isReplyEnvelope(value: unknown): value is ReplyEnvelope {
  return isEnvelope(value, "reply") && isTagged(Reflect.get(value, "reply"), "kind", REPLY_KINDS);
}

export function isWorkerSettings(value: unknown): value is WorkerSettings {
  return (
    typeof value === "object" &&
    value !== null &&
    "path" in value &&
    typeof value.path === "string" &&
    "migrateCommand" in value &&
    typeof value.migrateCommand === "string" &&
    "tenantRunCap" in value &&
    (value.tenantRunCap === undefined || typeof value.tenantRunCap === "number")
  );
}

export function isRequestEnvelope(value: unknown): value is RequestEnvelope {
  return isEnvelope(value, "request") && isTagged(Reflect.get(value, "request"), "op", REQUEST_OPS);
}
