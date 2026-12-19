import type { JsonObject } from "./core.ts";

export type ToolContext = {
  readonly runId: string;
  readonly idempotencyKey: string;
  readonly signal: AbortSignal;
};

export type ToolSpec = {
  readonly name: string;
  readonly description: string;
  readonly parameters?: JsonObject;
  readonly requiresApproval?: boolean;
  readonly redact?: readonly string[];
  execute(args: JsonObject, ctx: ToolContext): Promise<unknown>;
};

export type Tool = {
  readonly name: string;
  readonly description: string;
  readonly parameters: JsonObject;
  readonly requiresApproval: boolean;
  readonly redact: readonly string[];
  execute(args: JsonObject, ctx: ToolContext): Promise<unknown>;
};

export type ToolOutcome = { readonly output: unknown } | { readonly error: { readonly message: string } };

const ANY_OBJECT_SCHEMA: JsonObject = Object.freeze({ type: "object" });

export function tool(spec: ToolSpec): Tool {
  return Object.freeze({
    name: spec.name,
    description: spec.description,
    parameters: spec.parameters ?? ANY_OBJECT_SCHEMA,
    requiresApproval: spec.requiresApproval ?? false,
    redact: Object.freeze([...(spec.redact ?? [])]),
    execute: spec.execute,
  });
}
