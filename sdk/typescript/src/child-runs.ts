import type { Context } from "@opentelemetry/api";

import type { ChildRunCall, CoreRun, Doc, JsonObject } from "./core.ts";
import { CoreDefect } from "./errors.ts";
import type { RunEndpoints } from "./providers.ts";
import type { Settled } from "./run-result.ts";
import type { Journal, Parent } from "./stores/store.ts";
import type { WiredNode } from "./tree-wiring.ts";

export const CHILD_CONFLICT = "child_conflict";

type ChildNode = { readonly runId: string; readonly node: WiredNode };

export type PreparedChild =
  | { readonly kind: "refused"; readonly code: string }
  | (ChildNode & {
      readonly kind: "started";
      readonly core: CoreRun;
      readonly doc: Doc;
      readonly endpoints: RunEndpoints;
      readonly epoch: number;
    })
  | (ChildNode & { readonly kind: "loaded"; readonly journal: Journal });

export type ReadyChild = Exclude<PreparedChild, { readonly kind: "refused" }>;

export type HandoffTarget = { readonly child: ReadyChild; readonly context: Context };

export interface ChildRuns {
  prepare(parentRunId: string, effect: ChildRunCall): Promise<PreparedChild>;
  drive(child: ReadyChild, signal: AbortSignal | undefined, parent?: Context): Promise<Settled>;
  close(runId: string, journal: Journal, signal: AbortSignal): Promise<Settled>;
}

export function startedAgentName(start: JsonObject, runId: string): string {
  const name = (start.agent as JsonObject | undefined)?.name;
  if (typeof name !== "string") {
    throw new CoreDefect(`core built child run ${runId} without an agent name`);
  }
  return name;
}

export function isLinkedTo({ parent }: Journal, link: Parent): boolean {
  return parent !== undefined && parent.runId === link.runId && parent.effect === link.effect;
}
