import type { ChildMode, CoreChild, JsonObject } from "./core.ts";

export type Usage = { readonly inputTokens: number; readonly outputTokens: number };

export type PendingApproval = { readonly callId: string; readonly tool: string; readonly arguments: JsonObject };

export type ChildApproval = { readonly runId: string; readonly callId: string };

export type ChildRun = {
  readonly runId: string;
  readonly effect: number;
  readonly agent: string;
  readonly mode: ChildMode;
  readonly status: CoreChild["status"];
  readonly approvals: readonly ChildApproval[];
};

export type ProviderFailure = {
  readonly status: number | undefined;
  readonly code: string | undefined;
  readonly text: string | undefined;
};

export type RunResult = {
  readonly runId: string;
  readonly status: "completed" | "suspended" | "stopped" | "running";
  readonly output: string | undefined;
  readonly reason: string | undefined;
  readonly usage: Usage;
  readonly pendingApprovals: readonly PendingApproval[];
  readonly journalVersion: number;
  readonly children: readonly ChildRun[];
  readonly handedOffTo: readonly string[];
  readonly failure: ProviderFailure | undefined;
};
