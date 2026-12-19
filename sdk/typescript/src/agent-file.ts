import { closeSync, openSync, readSync } from "node:fs";
import { extname } from "node:path";

import { AGENT_CYCLE, callJson, CoreRejected, INVALID_INPUT, INVALID_WORKFLOW, type JsonObject } from "./core.ts";
import { AgentFileError, CoreDefect } from "./errors.ts";

export type AgentFileRule = { readonly tool: string; readonly args?: Readonly<Record<string, unknown>> };

export type AgentFilePermissions = { readonly allow: readonly AgentFileRule[]; readonly deny: readonly AgentFileRule[] };

export type AgentFileBudgets = {
  readonly steps?: number;
  readonly model_calls?: number;
  readonly tool_calls_per_tool?: number;
  readonly tokens?: number;
};

export type AgentFileAsTool = {
  readonly agent: string;
  readonly name?: string;
  readonly description: string;
  readonly parameters?: JsonObject;
};

export type AgentFileMemory = { readonly name: string; readonly namespace?: string };

export type AgentFileAgent = {
  readonly model: string;
  readonly instructions?: string;
  readonly fallback?: readonly string[];
  readonly tools?: readonly string[];
  readonly permissions?: AgentFilePermissions;
  readonly budgets?: AgentFileBudgets;
  readonly retry?: { readonly max_retries?: number; readonly base_ms?: number; readonly cap_ms?: number };
  readonly trim_margin_pct?: number;
  readonly models?: Readonly<
    Record<string, { readonly context_window?: number; readonly max_output_tokens?: number }>
  >;
  readonly mcp_servers?: readonly string[];
  readonly as_tools?: readonly AgentFileAsTool[];
  readonly handoffs?: readonly string[];
  readonly memory?: AgentFileMemory;
  readonly max_children?: number;
  readonly max_hops?: number;
};

export type AgentFileWorkflow = {
  readonly steps: readonly JsonObject[];
  readonly max_concurrency?: number;
  readonly on_failure?: "fail_fast" | "collect";
  readonly output?: string;
  readonly budgets?: AgentFileBudgets;
  readonly permissions?: AgentFilePermissions;
  readonly mcp_servers?: readonly string[];
};

export type AgentFile = Partial<AgentFileAgent> & {
  readonly name?: string;
  readonly agents?: Readonly<Record<string, AgentFileAgent>>;
  readonly workflows?: Readonly<Record<string, AgentFileWorkflow>>;
};

export type AgentFileHost = {
  readonly tools: readonly string[];
  readonly mcpServers: readonly string[];
  readonly memories: readonly string[];
};

const FILE_MAX_BYTES = 1024 * 1024;
const FORMAT_BY_SUFFIX: ReadonlyMap<string, string> = new Map([
  [".json", "json"],
  [".yaml", "yaml"],
  [".yml", "yaml"],
]);
const FILE_REJECTIONS: ReadonlySet<string> = new Set([INVALID_INPUT, AGENT_CYCLE, INVALID_WORKFLOW]);

export function loadAgentFile(path: string, { tools, mcpServers, memories }: AgentFileHost): AgentFile {
  const format = FORMAT_BY_SUFFIX.get(extname(path));
  if (format === undefined) {
    throw new AgentFileError(path, "must end in .json, .yaml or .yml");
  }
  const text = readText(path);
  try {
    const loaded = callJson({ type: "load_agent_file", format, text, tools, mcp_servers: mcpServers, memories });
    return loaded.agent_file as AgentFile;
  } catch (error) {
    if (!(error instanceof CoreRejected)) {
      throw error;
    }
    throw FILE_REJECTIONS.has(error.kind)
      ? new AgentFileError(path, error.message, { cause: error })
      : new CoreDefect(`core rejected an agent file load: ${error.kind}: ${error.message}`, { cause: error });
  }
}

function readText(path: string): string {
  const content = readReadable(path);
  if (content.length > FILE_MAX_BYTES) {
    throw new AgentFileError(path, "larger than 1 MiB");
  }
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(content);
  } catch (error) {
    throw new AgentFileError(path, "must be UTF-8 text", { cause: error });
  }
}

function readReadable(path: string): Buffer {
  try {
    return readBounded(path);
  } catch (error) {
    if (isSystemError(error)) {
      throw new AgentFileError(path, "cannot be read", { cause: error });
    }
    throw error;
  }
}

function isSystemError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error && typeof error.code === "string";
}

function readBounded(path: string): Buffer {
  const buffer = Buffer.alloc(FILE_MAX_BYTES + 1);
  const file = openSync(path, "r");
  try {
    let length = 0;
    while (length < buffer.length) {
      const read = readSync(file, buffer, length, buffer.length - length, null);
      if (read === 0) {
        break;
      }
      length += read;
    }
    return buffer.subarray(0, length);
  } finally {
    closeSync(file);
  }
}
