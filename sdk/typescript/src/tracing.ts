import {
  SpanKind,
  SpanStatusCode,
  context,
  trace,
  type Attributes,
  type Context,
  type Span,
  type TimeInput,
  type Tracer,
} from "@opentelemetry/api";

import type { ChildRunCall, CoreEvent, ModelCall, ToolCall, Usage } from "./core.ts";
import { CoreDefect } from "./errors.ts";
import { DEBUG, LOG_CHANNEL, WARN, type LogMessage } from "./log.ts";

export const INVOKE_AGENT = "invoke_agent";
export const INVOKE_WORKFLOW = "invoke_workflow";

export type Operation = typeof INVOKE_AGENT | typeof INVOKE_WORKFLOW;

export type TracingSetup = {
  readonly tracer: Tracer;
  readonly captureContent: boolean;
  readonly name: string;
  readonly operation: Operation;
};

const NAME_ATTRIBUTES: Readonly<Record<Operation, string>> = {
  [INVOKE_AGENT]: "gen_ai.agent.name",
  [INVOKE_WORKFLOW]: "hawser_agents.workflow.name",
};

type ToolSpan = { readonly span: Span; timedOut: boolean };

type JournaledAgent = { readonly instructions: string; readonly tools: readonly unknown[] };

const TOOL_ERROR = "tool_error";
const TOOL_TIMEOUT = "timeout";
const TOOL_DENIED = "tool_denied";
const RULE_ATTRIBUTE = "hawser_agents.permission.rule";
const INFO = "info";
const TENANT_ATTRIBUTE = "hawser_agents.tenant";
const REDACTION_FAILED = "redaction_failed";
const MCP_SERVER_ATTRIBUTE = "hawser_agents.mcp.server";
const MEMORY_NAMESPACE_ATTRIBUTE = "hawser_agents.memory.namespace";
const MEMORY_FALLBACK_ATTRIBUTE = "hawser_agents.memory.fallback";
const STREAM_ATTRIBUTE = "hawser_agents.stream";
const CHILD_COMPLETED = "completed";
const HANDOFF_LIMIT = "handoff_limit";
const STEP_FAILED = "step_failed";
const CALL_ID_ATTRIBUTE = "gen_ai.tool.call.id";
const WORKFLOW_STEP_ATTRIBUTE = "hawser_agents.workflow.step";
const ENCRYPTED_CONTENT = "encrypted_content";
const ENCRYPTED_CONTENT_MEMBER = `"${ENCRYPTED_CONTENT}"`;
const ENCRYPTED_PLACEHOLDER = "[encrypted]";

function recordUsage(span: Span, usage: Usage | undefined): void {
  if (usage !== undefined) {
    span.setAttributes({
      "gen_ai.usage.input_tokens": usage.input_tokens,
      "gen_ai.usage.output_tokens": usage.output_tokens,
    });
  }
}

function taken<T>(open: Map<number, T>, effect: number | undefined): T | undefined {
  if (effect === undefined) {
    return undefined;
  }
  const found = open.get(effect);
  open.delete(effect);
  return found;
}

function errorClass(error: unknown): string {
  return error instanceof Error ? error.name : typeof error;
}

function markError(span: Span, errorType: string): void {
  span.setAttribute("error.type", errorType);
  span.setStatus({ code: SpanStatusCode.ERROR });
}

function journaledAgent(runStarted: string): JournaledAgent {
  const agent = (JSON.parse(runStarted) as { readonly agent?: Partial<Record<keyof JournaledAgent, unknown>> }).agent;
  const instructions = agent?.instructions;
  const tools = agent?.tools ?? [];
  if (typeof instructions !== "string" || !Array.isArray(tools)) {
    throw new CoreDefect("core journaled a run_started entry without agent instructions and tools");
  }
  return { instructions, tools };
}

function maskedCiphertext(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(maskedCiphertext);
  }
  if (typeof value !== "object" || value === null) {
    return value;
  }
  return Object.fromEntries(
    Object.entries(value).map(([key, member]) => [
      key,
      key === ENCRYPTED_CONTENT && typeof member === "string" ? ENCRYPTED_PLACEHOLDER : maskedCiphertext(member),
    ]),
  );
}

function withoutReasoningCiphertext(text: string): string {
  if (!text.includes(ENCRYPTED_CONTENT_MEMBER)) {
    return text;
  }
  return JSON.stringify(maskedCiphertext(JSON.parse(text)));
}

function captureToolResult(span: Span, event: CoreEvent): void {
  if ("output" in event) {
    span.setAttribute("gen_ai.tool.call.result", JSON.stringify(event.output));
  }
}

function logMessage(fields: Readonly<Record<string, string | number | undefined>>): LogMessage {
  return Object.fromEntries(Object.entries(fields).filter(([, value]) => value !== undefined)) as LogMessage;
}

function modelCallMessage(runId: string, event: CoreEvent, failedClass: string | undefined): LogMessage | undefined {
  const attempt = event.attempt ?? 0;
  if (attempt === 0 && failedClass === undefined) {
    return undefined;
  }
  return logMessage({
    event: attempt > 0 ? "model_retry" : "model_fallback",
    level: INFO,
    run_id: runId,
    seq: event.seq,
    class: failedClass,
    model: event.model,
    attempt,
    delay_ms: event.delay_ms,
  });
}

function runEndMessage(runId: string, event: CoreEvent): LogMessage {
  return logMessage({
    event: event.type,
    level: WARN,
    run_id: runId,
    seq: event.seq,
    reason: event.reason,
    tool: event.tool,
  });
}

function redactionFailureMessage(
  runId: string,
  event: CoreEvent,
  failedPointer: string | undefined,
): LogMessage | undefined {
  if (event.reason !== REDACTION_FAILED) {
    return undefined;
  }
  if (failedPointer === undefined) {
    throw new CoreDefect(`run_stopped event ${event.seq} of run ${runId} follows no redaction_failed event`);
  }
  return logMessage({
    event: REDACTION_FAILED,
    level: WARN,
    run_id: runId,
    seq: event.seq,
    tool: event.tool,
    pointer: failedPointer,
  });
}

function handoffLimitMessage(runId: string, event: CoreEvent): LogMessage | undefined {
  if (event.reason !== HANDOFF_LIMIT) {
    return undefined;
  }
  return { event: HANDOFF_LIMIT, level: INFO, run_id: runId, seq: event.seq };
}

function stepFailedMessage(runId: string, event: CoreEvent): LogMessage | undefined {
  if (event.reason !== STEP_FAILED) {
    return undefined;
  }
  if (event.step === undefined) {
    throw new CoreDefect(`run_stopped event ${event.seq} of run ${runId} names no failed step`);
  }
  return { event: STEP_FAILED, level: INFO, run_id: runId, seq: event.seq, step: event.step };
}

function childIdentity(effect: ChildRunCall): Attributes {
  return effect.mode === "step" ? { [WORKFLOW_STEP_ATTRIBUTE]: effect.step } : { [CALL_ID_ATTRIBUTE]: effect.call_id };
}

export class RunTracing {
  readonly #tracer: Tracer;
  readonly #captureContent: boolean;
  readonly #span: Span;
  readonly #children: Context;
  readonly #models = new Map<number, Span>();
  readonly #tools = new Map<number, ToolSpan>();
  readonly #runId: string;
  readonly #tenant: string;
  readonly #tracesWorkflow: boolean;
  #failedClass: string | undefined;
  #failedPointer: string | undefined;

  constructor(setup: TracingSetup, tenant: string, runId: string, parent: Context = context.active()) {
    this.#runId = runId;
    this.#tenant = tenant;
    this.#tracer = setup.tracer;
    this.#captureContent = setup.captureContent;
    this.#tracesWorkflow = setup.operation === INVOKE_WORKFLOW;
    this.#span = setup.tracer.startSpan(
      `${setup.operation} ${setup.name}`,
      {
        kind: SpanKind.INTERNAL,
        attributes: {
          "gen_ai.operation.name": setup.operation,
          [NAME_ATTRIBUTES[setup.operation]]: setup.name,
          "hawser_agents.run_id": runId,
          [TENANT_ATTRIBUTE]: tenant,
        },
      },
      parent,
    );
    this.#children = trace.setSpan(parent, this.#span);
  }

  runStarted(entry: string): void {
    if (this.#tracesWorkflow || !this.#captures(this.#span)) {
      return;
    }
    const { instructions, tools } = journaledAgent(entry);
    this.#span.setAttributes({
      "gen_ai.system_instructions": instructions,
      "gen_ai.tool.definitions": JSON.stringify(tools),
    });
  }

  modelCalled(effect: ModelCall): void {
    const span = this.#tracer.startSpan(
      `chat ${effect.model}`,
      {
        kind: SpanKind.CLIENT,
        attributes: {
          "gen_ai.operation.name": "chat",
          "gen_ai.provider.name": effect.provider,
          "gen_ai.request.model": effect.model,
          [TENANT_ATTRIBUTE]: this.#tenant,
        },
      },
      this.#children,
    );
    if (this.#captures(span)) {
      span.setAttribute("gen_ai.input.messages", withoutReasoningCiphertext(effect.request));
    }
    if (effect.http.stream === true) {
      span.setAttribute(STREAM_ATTRIBUTE, true);
    }
    this.#models.set(effect.seq, span);
  }

  toolCalled(effect: ToolCall): void {
    const span = this.#startTool(effect.tool, this.#callIdentity(effect.call_id));
    if (effect.mcp !== undefined) {
      span.setAttribute(MCP_SERVER_ATTRIBUTE, effect.mcp.server);
    }
    if (effect.memory !== undefined) {
      span.setAttribute(MEMORY_NAMESPACE_ATTRIBUTE, effect.memory.namespace);
    }
    if (this.#captures(span)) {
      span.setAttribute("gen_ai.tool.call.arguments", JSON.stringify(effect.arguments));
    }
    this.#tools.set(effect.seq, { span, timedOut: false });
  }

  childCalled(effect: ChildRunCall, tool: string): Context {
    const span = this.#startTool(tool, childIdentity(effect));
    this.#tools.set(effect.seq, { span, timedOut: false });
    return trace.setSpan(this.#children, span);
  }

  memoryAnswered(effect: number, fallback: boolean | undefined): void {
    const tool = this.#tools.get(effect);
    if (tool !== undefined && fallback !== undefined) {
      tool.span.setAttribute(MEMORY_FALLBACK_ATTRIBUTE, fallback);
    }
  }

  memoryUnavailable(namespace: string, cause: unknown): void {
    this.#log({ event: "memory_unavailable", level: WARN, run_id: this.#runId, namespace, class: errorClass(cause) });
  }

  toolTimedOut(effect: number): void {
    const tool = this.#tools.get(effect);
    if (tool !== undefined) {
      tool.timedOut = true;
    }
  }

  observe(events: readonly CoreEvent[] | undefined): void {
    for (const event of events ?? []) {
      switch (event.type) {
        case "model_responded":
          this.#endModel(event, undefined);
          break;
        case "model_failed":
          this.#endModel(event, event.class);
          this.#failedClass = event.class;
          break;
        case "model_called":
          this.#log(modelCallMessage(this.#runId, event, this.#failedClass));
          this.#failedClass = undefined;
          break;
        case "tool_returned":
          this.#endTool(event);
          break;
        case "child_returned":
          this.#endChild(event, event.status !== CHILD_COMPLETED);
          break;
        case "child_suspended":
          this.#endChild(event, false);
          break;
        case TOOL_DENIED:
          this.#denied(event);
          break;
        case "history_trimmed":
          this.#log(logMessage({ event: event.type, level: INFO, run_id: this.#runId, seq: event.seq }));
          break;
        case REDACTION_FAILED:
          this.#failedPointer = event.pointer;
          break;
        case "run_stopped":
          this.#log(runEndMessage(this.#runId, event));
          this.#log(redactionFailureMessage(this.#runId, event, this.#failedPointer));
          this.#log(handoffLimitMessage(this.#runId, event));
          this.#log(stepFailedMessage(this.#runId, event));
          break;
        case "run_suspended":
          this.#log(runEndMessage(this.#runId, event));
          break;
      }
    }
  }

  closed(): void {
    this.#log({ event: "run_closed", level: INFO, run_id: this.#runId });
  }

  childConflict(childRunId: string): void {
    this.#log({ event: "child_conflict", level: WARN, run_id: this.#runId, child_run_id: childRunId });
  }

  streamConsumerStalled(model: string): void {
    this.#log({ event: "stream_consumer_stalled", level: WARN, run_id: this.#runId, model });
  }

  failed(error: unknown): void {
    const errorType = errorClass(error);
    markError(this.#span, errorType);
    this.#log({ event: "sdk_error", level: DEBUG, run_id: this.#runId, class: errorType });
  }

  end(): void {
    for (const span of this.#models.values()) {
      span.end();
    }
    for (const { span } of this.#tools.values()) {
      span.end();
    }
    this.#models.clear();
    this.#tools.clear();
    this.#span.end();
  }

  #log(logged: LogMessage | undefined): void {
    if (logged !== undefined) {
      LOG_CHANNEL.publish({ ...logged, tenant: this.#tenant });
    }
  }

  #captures(span: Span): boolean {
    return this.#captureContent && span.isRecording();
  }

  #callIdentity(callId: string): Attributes {
    return this.#tracesWorkflow
      ? { [CALL_ID_ATTRIBUTE]: callId, [WORKFLOW_STEP_ATTRIBUTE]: callId }
      : { [CALL_ID_ATTRIBUTE]: callId };
  }

  #startTool(tool: string, identity: Attributes, startTime?: TimeInput): Span {
    return this.#tracer.startSpan(
      `execute_tool ${tool}`,
      {
        kind: SpanKind.INTERNAL,
        attributes: {
          "gen_ai.operation.name": "execute_tool",
          "gen_ai.tool.name": tool,
          ...identity,
          [TENANT_ATTRIBUTE]: this.#tenant,
        },
        startTime,
      },
      this.#children,
    );
  }

  #denied(event: CoreEvent): void {
    const { tool, call_id: callId, rule } = event;
    if (tool === undefined || callId === undefined) {
      throw new CoreDefect(`tool_denied event ${event.seq} of run ${this.#runId} lacks tool or call_id`);
    }
    const deniedAt = new Date();
    const span = this.#startTool(tool, this.#callIdentity(callId), deniedAt);
    if (rule !== undefined) {
      span.setAttribute(RULE_ATTRIBUTE, rule);
    }
    markError(span, TOOL_DENIED);
    span.end(deniedAt);
    this.#log(logMessage({ event: TOOL_DENIED, level: WARN, run_id: this.#runId, seq: event.seq, tool, rule }));
  }

  #endModel(event: CoreEvent, failureClass: string | undefined): void {
    const span = taken(this.#models, event.effect);
    if (span === undefined) {
      return;
    }
    recordUsage(span, event.usage);
    if (failureClass !== undefined) {
      markError(span, failureClass);
    } else if (this.#captures(span) && "content" in event) {
      span.setAttribute("gen_ai.output.messages", withoutReasoningCiphertext(JSON.stringify(event.content)));
    }
    span.end();
  }

  #endChild(event: CoreEvent, failed: boolean): void {
    const tool = taken(this.#tools, event.effect);
    if (tool === undefined) {
      return;
    }
    if (failed) {
      markError(tool.span, TOOL_ERROR);
    }
    tool.span.end();
  }

  #endTool(event: CoreEvent): void {
    const tool = taken(this.#tools, event.effect);
    if (tool === undefined) {
      return;
    }
    if (this.#captures(tool.span)) {
      captureToolResult(tool.span, event);
    }
    if (event.error === true) {
      markError(tool.span, tool.timedOut ? TOOL_TIMEOUT : TOOL_ERROR);
    }
    tool.span.end();
  }
}
