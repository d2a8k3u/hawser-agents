import type { JsonObject } from "./core.ts";
import type { Tool, ToolContext, ToolOutcome } from "./tool.ts";

export const TOOL_TIMED_OUT_MESSAGE = "Tool timed out";
export const TOOL_TIMED_OUT: ToolOutcome = { error: { message: TOOL_TIMED_OUT_MESSAGE } };

const OUTPUT_REJECTED_PREFIX = "Tool output rejected: ";
const NON_FINITE_NUMBER = "Out of range float values are not JSON compliant";
const CIRCULAR_REFERENCE = "Circular reference detected";
const CIRCULAR_STRUCTURE_PREFIX = "Converting circular structure to JSON";

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function rejectedOutput(message: string): ToolOutcome {
  return { error: { message: OUTPUT_REJECTED_PREFIX + message } };
}

function isPlainJsonObject(value: object): boolean {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function notJsonSerializable(typeName: string): string {
  return `Object of type ${typeName} is not JSON serializable`;
}

function strictJsonReplacer(this: unknown, key: string, value: unknown): unknown {
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new TypeError(NON_FINITE_NUMBER);
  }
  if (typeof value === "bigint") {
    throw new TypeError(notJsonSerializable(typeof value));
  }
  const original = (this as Record<string, unknown>)[key];
  if (typeof original === "object" && original !== null && !Array.isArray(original) && !isPlainJsonObject(original)) {
    throw new TypeError(notJsonSerializable(original.constructor.name));
  }
  return value;
}

function stringifyFailure(error: unknown): string {
  return error instanceof TypeError && error.message.startsWith(CIRCULAR_STRUCTURE_PREFIX)
    ? CIRCULAR_REFERENCE
    : errorMessage(error);
}

function jsonOutcome(value: unknown): ToolOutcome {
  let text: string | undefined;
  try {
    text = JSON.stringify(value === undefined ? null : value, strictJsonReplacer);
  } catch (error) {
    return rejectedOutput(stringifyFailure(error));
  }
  if (text === undefined) {
    return rejectedOutput(notJsonSerializable(typeof value));
  }
  return { output: JSON.parse(text) as unknown };
}

export async function invokeTool(tool: Tool, args: JsonObject, ctx: ToolContext): Promise<ToolOutcome> {
  try {
    return jsonOutcome(await tool.execute(args, ctx));
  } catch (error) {
    return { error: { message: errorMessage(error) } };
  }
}
