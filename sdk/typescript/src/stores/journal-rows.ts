import { JournalError } from "../errors.ts";
import { runSummary, type Journal, type Parent, type PurgeCandidate, type RunSummary } from "./store.ts";

export type Row = Readonly<Record<string, unknown>>;

const SQLITE_TRUE = 1;

export function journalFromRows(runId: string, run: Row, entriesBySeq: readonly Row[]): Journal {
  const nextSeq = Number(run["next_seq"]);
  if (entriesBySeq.length !== nextSeq) {
    throw new JournalError(`run ${runId} has ${entriesBySeq.length} stored entries but next_seq ${nextSeq}`);
  }

  const entries = entriesBySeq.map((row, position) => {
    const entry = row["entry"];
    if (Number(row["seq"]) !== position) {
      throw new JournalError(`run ${runId} has a sequence gap at position ${position}`);
    }
    if (typeof entry !== "string") {
      throw new JournalError(`run ${runId} has a non-text entry at position ${position}`);
    }
    return entry;
  });

  return {
    entries,
    epoch: Number(run["epoch"]),
    journalVersion: Number(run["journal_version"]),
    closed: isClosed(run),
    parent: parentFromRow(runId, run),
  };
}

export function runSummaryFromRow(run: Row): RunSummary {
  const parentRunId = run["parent_run_id"];
  const closedAtMs = run["closed_at_ms"];
  return runSummary(
    String(run["run_id"]),
    isClosed(run),
    parentRunId === null ? undefined : String(parentRunId),
    Number(run["created_at_ms"]),
    closedAtMs === null ? undefined : Number(closedAtMs),
  );
}

export function purgeCandidateFromRow(root: Row): PurgeCandidate {
  return {
    key: { closedAtMs: Number(root["closed_at_ms"]), runId: String(root["run_id"]) },
    purged: isStoredTrue(root["purgeable"]),
  };
}

export function isStoredTrue(stored: unknown): boolean {
  return stored === true || stored === SQLITE_TRUE;
}

function isClosed(run: Row): boolean {
  return isStoredTrue(run["closed"]);
}

function parentFromRow(runId: string, run: Row): Parent | undefined {
  const parentRunId = run["parent_run_id"];
  const parentEffect = run["parent_effect"];
  if (parentRunId === null && parentEffect === null) {
    return undefined;
  }
  if (typeof parentRunId !== "string" || parentEffect === null) {
    throw new JournalError(`run ${runId} has a half parent link`);
  }
  return { runId: parentRunId, effect: Number(parentEffect) };
}
