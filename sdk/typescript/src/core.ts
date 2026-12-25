import { createRequire } from "node:module";

import { HawserAgentsError, CoreDefect } from "./errors.ts";

export type JsonObject = Readonly<Record<string, unknown>>;

export type ProviderName = "openai" | "anthropic" | "gemini" | "local";

export type ModelCall = {
  readonly type: "model_call";
  readonly seq: number;
  readonly key: string;
  readonly request: string;
  readonly attempt: number;
  readonly delay_ms?: number;
  readonly gen_ai_input?: unknown;
  readonly gen_ai_tools?: unknown;
  readonly http: { readonly headers: Readonly<Record<string, string>>; readonly path: string; readonly stream?: boolean };
  readonly model: string;
  readonly provider: ProviderName;
};

export type McpRoute = {
  readonly server: string;
  readonly tool: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly at_most_once?: boolean;
};

export type MemoryRoute = {
  readonly name: string;
  readonly namespace: string;
  readonly op: "write" | "search";
  readonly ids?: readonly string[];
};

export type ToolCall = {
  readonly type: "tool_call" | "approval_request" | "tool_interrupted";
  readonly seq: number;
  readonly key: string;
  readonly call_id: string;
  readonly tool: string;
  readonly arguments: JsonObject;
  readonly mcp?: McpRoute;
  readonly memory?: MemoryRoute;
};

export type ChildMode = "tool" | "handoff" | "step";

type ChildRunEffect = {
  readonly type: "child_run";
  readonly seq: number;
  readonly key: string;
  readonly run_id: string;
  readonly start: JsonObject;
};

export type CalledChildRun = ChildRunEffect & { readonly mode: "tool" | "handoff"; readonly call_id: string };

export type StepChildRun = ChildRunEffect & { readonly mode: "step"; readonly step: string };

export type ChildRunCall = CalledChildRun | StepChildRun;

export type CloseChild = { readonly type: "close_child"; readonly seq: number; readonly run_id: string };

export type Effect = ModelCall | ToolCall | ChildRunCall | CloseChild;

export type Usage = { readonly input_tokens: number; readonly output_tokens: number; readonly estimated?: boolean };

export type CoreApproval = { readonly run_id: string; readonly call_id: string };

export type CoreChild = {
  readonly run_id: string;
  readonly effect: number;
  readonly agent: string;
  readonly mode: ChildMode;
  readonly status: "running" | "suspended" | "completed" | "stopped" | "refused";
  readonly approvals: readonly CoreApproval[];
};

export type CoreSpent = {
  readonly model_calls: number;
  readonly steps: number;
  readonly tokens: number;
  readonly tools: Readonly<Record<string, number>>;
};

export type CoreResult = {
  readonly output?: string;
  readonly reason?: string;
  readonly usage: Usage;
  readonly children?: readonly CoreChild[];
  readonly handed_off_to?: readonly string[];
  readonly spent?: CoreSpent;
  readonly failure?: { readonly status?: number; readonly code?: string; readonly text?: string };
};

export type CoreEvent = {
  readonly seq: number;
  readonly type: string;
  readonly attempt?: number;
  readonly call_id?: string;
  readonly class?: string;
  readonly content?: unknown;
  readonly output?: unknown;
  readonly delay_ms?: number;
  readonly effect?: number;
  readonly error?: boolean;
  readonly gen_ai_output?: unknown;
  readonly model?: string;
  readonly pointer?: string;
  readonly reason?: string;
  readonly rule?: string;
  readonly status?: string;
  readonly step?: string;
  readonly tool?: string;
  readonly usage?: Usage;
};

export type Doc = {
  readonly entries: readonly string[];
  readonly effects: readonly Effect[];
  readonly status: "running" | "suspended" | "completed" | "stopped";
  readonly events?: readonly CoreEvent[];
  readonly providers?: readonly ProviderName[];
  readonly result?: CoreResult;
  readonly stream?: unknown;
};

export type Session = {
  readonly secrets: JsonObject;
  readonly stream: boolean;
  readonly capture_content: boolean;
};

export type StartNode =
  | { readonly agent: JsonObject }
  | {
      readonly workflow: JsonObject;
      readonly tools: readonly JsonObject[];
      readonly mcp_servers?: readonly string[];
    };

export type StartDoc = StartNode & {
  readonly v?: number;
  readonly run_id: string;
  readonly tenant?: string;
  readonly agents?: Readonly<Record<string, JsonObject>>;
  readonly memory_namespace?: string;
  readonly input: unknown;
  readonly session?: Session;
};

export type CoreInput = {
  readonly type:
    | "model_result"
    | "model_stream"
    | "tool_result"
    | "tool_interrupted"
    | "approval"
    | "continue"
    | "close"
    | "child_result"
    | "child_created";
} & JsonObject;

type NativeRun = { handle(input: string): string };

export type NativeRunClass = new () => NativeRun;

type NativeCall = (input: Buffer) => string;

const NATIVE = createRequire(import.meta.url)("../native/binding.cjs") as {
  Run: NativeRunClass;
  callJson: NativeCall;
};

export const INVALID_INPUT = "invalid_input";
export const AGENT_CYCLE = "agent_cycle";
export const INVALID_WORKFLOW = "invalid_workflow";
export const JOURNAL_V1 = 1;
export const JOURNAL_V2 = 2;

export class CoreRejected extends HawserAgentsError {
  static {
    this.prototype.name = "CoreRejected";
  }

  readonly kind: string;
  readonly seq: number | undefined;

  constructor(kind: string, message: string, seq: number | undefined) {
    super(message);
    this.kind = kind;
    this.seq = seq;
  }
}

type WireError = { readonly kind: string; readonly message: string; readonly seq?: number };

type Wire<T> = { readonly ok: T } | { readonly error: WireError };

const CORE_PANICKED = "core panicked";

function answered<T>(output: string): T {
  const answer = JSON.parse(output) as Wire<T>;
  if ("error" in answer) {
    throw new CoreRejected(answer.error.kind, answer.error.message, answer.error.seq);
  }
  return answer.ok;
}

export function callJson(input: JsonObject, nativeCall: NativeCall = NATIVE.callJson): JsonObject {
  let output: string;
  try {
    output = nativeCall(Buffer.from(JSON.stringify(input), "utf8"));
  } catch (panic) {
    throw new CoreDefect(CORE_PANICKED, { cause: panic });
  }
  return answered<JsonObject>(output);
}

export class CoreRun {
  #native: NativeRun | undefined;

  constructor(nativeRun: NativeRunClass = NATIVE.Run) {
    try {
      this.#native = new nativeRun();
    } catch (panic) {
      throw new CoreDefect(CORE_PANICKED, { cause: panic });
    }
  }

  start(start: StartDoc): Doc {
    return this.#handle({ type: "start", ...start });
  }

  startChild(start: JsonObject, session: Session): Doc {
    return this.#handle({ ...start, session });
  }

  replay(journal: readonly string[]): Doc {
    return this.#handle({ type: "resume", journal });
  }

  resume(journal: readonly string[], session: Session): Doc {
    return this.#handle({ type: "resume", v: JOURNAL_V1, journal, session });
  }

  submit(input: CoreInput): Doc {
    return this.#handle(input);
  }

  #handle(input: JsonObject): Doc {
    const text = JSON.stringify(input);
    const native = this.#native;
    if (native === undefined) {
      throw new CoreDefect(CORE_PANICKED);
    }
    let output: string;
    try {
      output = native.handle(text);
    } catch (panic) {
      this.#native = undefined;
      throw new CoreDefect(CORE_PANICKED, { cause: panic });
    }
    return answered<Doc>(output);
  }
}
