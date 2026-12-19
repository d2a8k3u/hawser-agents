import { UNCHANGED, type Completion } from "./completion.ts";
import type { McpRoute, MemoryRoute, ToolCall } from "./core.ts";
import { CoreDefect } from "./errors.ts";
import type { Bearers } from "./mcp.ts";
import { answerMemory, MEMORY_UNAVAILABLE, memoryFailureCode, memoryRequest } from "./memory-effect.ts";
import type { ToolContext, ToolOutcome } from "./tool.ts";
import { invokeTool, TOOL_TIMED_OUT, TOOL_TIMED_OUT_MESSAGE } from "./tool-output.ts";
import type { RunTracing } from "./tracing.ts";
import type { Wiring } from "./tree-wiring.ts";

export class ToolEffects {
  readonly #setup: Wiring;
  readonly #bearers: Bearers;
  readonly #tracing: RunTracing;
  readonly #tenant: string;
  readonly #runId: string;
  readonly #aborts = new Set<AbortController>();

  constructor(setup: Wiring, bearers: Bearers, tracing: RunTracing, tenant: string, runId: string) {
    this.#setup = setup;
    this.#bearers = bearers;
    this.#tracing = tracing;
    this.#tenant = tenant;
    this.#runId = runId;
  }

  abort(): void {
    for (const controller of this.#aborts) {
      controller.abort();
    }
  }

  async run(effect: ToolCall): Promise<Completion> {
    if (effect.mcp !== undefined) {
      return this.#callMcpTool(effect, effect.mcp);
    }
    if (effect.memory !== undefined) {
      return this.#callMemory(effect, effect.memory);
    }
    return this.#callCodeTool(effect);
  }

  async #callMcpTool(effect: ToolCall, route: McpRoute): Promise<Completion> {
    this.#tracing.toolCalled(effect);
    const controller = new AbortController();
    this.#aborts.add(controller);
    try {
      const outcome = await this.#setup.mcp.call(route, effect.arguments, this.#tenant, this.#bearers, controller.signal);
      switch (outcome.kind) {
        case "output":
          return { kind: "tool", effect: effect.seq, outcome: { output: outcome.value } };
        case "failure":
          return { kind: "tool", effect: effect.seq, outcome: { error: { message: outcome.message } } };
        case "timed_out":
          this.#tracing.toolTimedOut(effect.seq);
          return { kind: "tool", effect: effect.seq, outcome: TOOL_TIMED_OUT };
      }
    } finally {
      this.#aborts.delete(controller);
    }
  }

  async #callMemory(effect: ToolCall, route: MemoryRoute): Promise<Completion> {
    const memory = this.#setup.memory;
    if (memory?.name !== route.name) {
      throw new CoreDefect(`core routed ${effect.tool} to memory ${route.name}, which agent ${this.#setup.name} lacks`);
    }
    const request = memoryRequest(route, effect.arguments);
    this.#tracing.toolCalled(effect);
    const controller = new AbortController();
    this.#aborts.add(controller);
    try {
      const answer = await answerMemory(memory, this.#tenant, route.namespace, request, this.#runId, controller.signal);
      this.#tracing.memoryAnswered(effect.seq, answer.fallback);
      return { kind: "tool", effect: effect.seq, outcome: { output: answer.output } };
    } catch (error) {
      if (controller.signal.aborted) {
        return UNCHANGED;
      }
      const code = memoryFailureCode(error);
      if (code === MEMORY_UNAVAILABLE) {
        this.#tracing.memoryUnavailable(route.namespace, error instanceof Error ? (error.cause ?? error) : error);
      }
      return { kind: "tool", effect: effect.seq, outcome: { error: { message: code } } };
    } finally {
      this.#aborts.delete(controller);
    }
  }

  async #callCodeTool(effect: ToolCall): Promise<Completion> {
    const tool = this.#setup.tools.get(effect.tool);
    if (tool === undefined) {
      throw new CoreDefect(`core dispatched unknown tool ${effect.tool} in run ${this.#runId}`);
    }
    this.#tracing.toolCalled(effect);
    const controller = new AbortController();
    this.#aborts.add(controller);
    const ctx: ToolContext = { runId: this.#runId, idempotencyKey: effect.key, signal: controller.signal };
    let timer: NodeJS.Timeout | undefined;
    const timedOut = new Promise<ToolOutcome>((resolve) => {
      timer = setTimeout(() => {
        resolve(TOOL_TIMED_OUT);
        controller.abort(new DOMException(TOOL_TIMED_OUT_MESSAGE, "TimeoutError"));
      }, this.#setup.toolTimeoutMs);
    });
    controller.signal.addEventListener("abort", () => clearTimeout(timer), { once: true });
    try {
      const outcome = await Promise.race([invokeTool(tool, effect.arguments, ctx), timedOut]);
      if (outcome === TOOL_TIMED_OUT) {
        this.#tracing.toolTimedOut(effect.seq);
      }
      return { kind: "tool", effect: effect.seq, outcome };
    } finally {
      clearTimeout(timer);
      this.#aborts.delete(controller);
    }
  }
}
