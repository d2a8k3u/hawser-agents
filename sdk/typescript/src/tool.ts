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
  readonly atMostOnce?: boolean;
  execute(args: JsonObject, ctx: ToolContext): Promise<unknown>;
};

export type Tool = {
  readonly name: string;
  readonly description: string;
  readonly parameters: JsonObject;
  readonly requiresApproval: boolean;
  readonly redact: readonly string[];
  readonly atMostOnce: boolean;
  execute(args: JsonObject, ctx: ToolContext): Promise<unknown>;
};

export type ToolOutcome = { readonly output: unknown } | { readonly error: { readonly message: string } };

type JsonTypeName = "object" | "array" | "string" | "integer" | "number" | "boolean" | "null";

export type JsonSchema = {
  readonly type?: JsonTypeName | readonly JsonTypeName[];
  readonly properties?: { readonly [name: string]: JsonSchema };
  readonly required?: readonly string[];
  readonly items?: JsonSchema;
  readonly enum?: readonly unknown[];
  readonly additionalProperties?: boolean | JsonSchema;
  readonly description?: string;
  readonly title?: string;
  readonly default?: unknown;
};

type ObjectSchema = JsonSchema & { readonly type: "object" };

type TypeOf<N> = N extends "string"
  ? string
  : N extends "number" | "integer"
    ? number
    : N extends "boolean"
      ? boolean
      : N extends "null"
        ? null
        : unknown;

type Flatten<T> = { [K in keyof T]: T[K] };

type PropertiesOf<S extends JsonSchema> =
  S["properties"] extends infer P extends { readonly [name: string]: JsonSchema } ? P : {};

type RequiredOf<S extends JsonSchema> = S["required"] extends readonly (infer R extends string)[] ? R : never;

type ObjectOf<S extends JsonSchema> = Flatten<
  { -readonly [K in keyof PropertiesOf<S> & RequiredOf<S>]: ArgsOf<PropertiesOf<S>[K]> } & {
    -readonly [K in Exclude<keyof PropertiesOf<S>, RequiredOf<S>>]?: ArgsOf<PropertiesOf<S>[K]>;
  }
> &
  (S["additionalProperties"] extends false ? {} : { readonly [name: string]: unknown });

export type ArgsOf<S> = S extends { readonly enum: readonly (infer E)[] }
  ? E
  : S extends { readonly type: infer T }
    ? T extends readonly (infer N)[]
      ? ArgsOf<Omit<S, "type"> & { readonly type: N }>
      : T extends "object"
        ? S extends JsonSchema
          ? ObjectOf<S>
          : never
        : T extends "array"
          ? S extends { readonly items: infer I }
            ? ArgsOf<I>[]
            : unknown[]
          : TypeOf<T>
    : unknown;

export type TypedToolSpec<P extends ObjectSchema> = {
  readonly name: string;
  readonly description: string;
  readonly parameters: P;
  readonly requiresApproval?: boolean;
  readonly redact?: readonly string[];
  readonly atMostOnce?: boolean;
  execute(args: ArgsOf<P>, ctx: ToolContext): Promise<unknown>;
};

const ANY_OBJECT_SCHEMA: JsonObject = Object.freeze({ type: "object" });

export function tool<const P extends ObjectSchema>(spec: TypedToolSpec<P>): Tool;
export function tool(spec: ToolSpec): Tool;
export function tool(spec: ToolSpec): Tool {
  const { atMostOnce = false } = spec;
  if (typeof atMostOnce !== "boolean") {
    throw new TypeError("atMostOnce must be a boolean");
  }
  return Object.freeze({
    name: spec.name,
    description: spec.description,
    parameters: spec.parameters ?? ANY_OBJECT_SCHEMA,
    requiresApproval: spec.requiresApproval ?? false,
    redact: Object.freeze([...(spec.redact ?? [])]),
    atMostOnce,
    execute: spec.execute,
  });
}
