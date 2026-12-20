import { readFileSync } from "node:fs";
import {
  createServer,
  type IncomingHttpHeaders,
  type IncomingMessage,
  type RequestListener,
  type Server,
  type ServerResponse,
} from "node:http";
import { createServer as createTlsServer, type Server as TlsServer } from "node:https";
import type { AddressInfo } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

export type SseFixtureEvent = { readonly event: string; readonly data: string };

export type FakeReply = {
  readonly status?: number;
  readonly headers?: Readonly<Record<string, string | string[]>>;
  readonly delayMs?: number;
  readonly body?: string;
  readonly bodyBytes?: Uint8Array;
  readonly dripMs?: number;
  readonly events?: readonly SseFixtureEvent[];
  readonly cutAfterEvents?: number;
  readonly eventIntervalMs?: number;
};

export type ScriptCall = { readonly name: string; readonly arguments: Readonly<Record<string, unknown>> };

export type Script = {
  readonly steps: readonly (readonly ScriptCall[])[];
  readonly final: string;
  readonly usage: { readonly input_tokens: number; readonly output_tokens: number };
};

export const SCRIPT_USAGE: Script["usage"] = { input_tokens: 5, output_tokens: 2 };

export const OVERLOADED_REPLY: FakeReply = {
  status: 503,
  body: JSON.stringify({ error: { message: "overloaded", type: "server_error" } }),
};

export type FakeOptions = {
  readonly replies?: readonly FakeReply[];
  readonly script?: Script;
  readonly scriptsByInstructions?: Readonly<Record<string, Script>>;
  readonly respond?: (request: unknown) => FakeReply;
  readonly delayMs?: number;
  readonly rateLimitEvery?: number;
  readonly maxBodyBytes?: number;
  readonly holdAt?: number;
  readonly streamPieces?: number;
  readonly tls?: { readonly key: Buffer; readonly cert: Buffer };
};

export type RecordedRequest = {
  readonly path: string;
  readonly headers: IncomingHttpHeaders;
  readonly body: string;
  readonly receivedAt: number;
};

type Format = "openai" | "anthropic";

const OPENAI_PATH_SUFFIX = "/chat/completions";
const ANTHROPIC_PATH_SUFFIX = "/v1/messages";
const LOOPBACK_HOST = "127.0.0.1";
const PROVIDER_FIXTURES = new URL("../../../conformance/providers/provider/", import.meta.url);
const GOVERNANCE_PROVIDER_FIXTURES = new URL("../../../conformance/governance/provider/", import.meta.url);
const DEFAULT_SSE_EVENT = "message";
const SENT_AT_US = "{sent_at_us}";
const US_PER_MS = 1_000;

export function fixture(name: string): string {
  return readFileSync(new URL(name, PROVIDER_FIXTURES), "utf8");
}

export function governanceFixture(name: string): string {
  return readFileSync(new URL(name, GOVERNANCE_PROVIDER_FIXTURES), "utf8");
}

type SseFixture = { readonly events: readonly SseFixtureEvent[]; readonly twin: unknown };

function sseFixture(name: string): SseFixture {
  return JSON.parse(governanceFixture(`${name}.sse.json`)) as SseFixture;
}

export function sseReply(name: string, eventIntervalMs = 0): FakeReply {
  return { events: sseFixture(name).events, eventIntervalMs };
}

export function sseTwin(name: string): FakeReply {
  return { body: JSON.stringify(sseFixture(name).twin) };
}

export function sseFrame({ event, data }: SseFixtureEvent): Buffer {
  const lines = event === DEFAULT_SSE_EVENT ? [] : [`event: ${event}`];
  lines.push(...data.split("\n").map((line) => `data: ${line}`));
  return Buffer.from(`${lines.join("\n")}\n\n`);
}

const RATE_LIMITED: Readonly<Record<Format, FakeReply>> = {
  openai: { status: 429, body: fixture("openai-error-rate-limit.json") },
  anthropic: { status: 429, body: fixture("anthropic-error-rate-limit.json") },
};

const CONTEXT_EXCEEDED: Readonly<Record<Format, FakeReply>> = {
  openai: { status: 400, body: fixture("openai-error-context-code.json") },
  anthropic: { status: 400, body: fixture("anthropic-error-prompt-too-long.json") },
};

export class FakeProvider {
  readonly #server: Server | TlsServer;
  readonly #options: FakeOptions;
  readonly #requests: RecordedRequest[] = [];
  readonly #held = Promise.withResolvers<void>();
  #inFlight = 0;
  #maxConcurrency = 0;
  #connections = 0;
  #closedConnections = 0;
  #eventsSent = 0;
  #peerClosedAt: number | undefined;
  readonly #cutting = new WeakSet<ServerResponse>();

  private constructor(options: FakeOptions) {
    this.#options = options;
    const listener: RequestListener = (request, response) => {
      this.#serve(request, response).catch((error: unknown) => {
        if (!response.headersSent) {
          response.writeHead(500, { "content-type": "text/plain" });
        }
        response.end(`fake provider failed: ${String(error)}`);
      });
    };
    this.#server = options.tls === undefined ? createServer(listener) : createTlsServer(options.tls, listener);
    this.#server.on("connection", (socket) => {
      this.#connections += 1;
      socket.once("close", () => {
        this.#closedConnections += 1;
      });
    });
  }

  static async start(options: FakeOptions, port = 0): Promise<FakeProvider> {
    const { replies, script, scriptsByInstructions, respond } = options;
    if ([replies, script, scriptsByInstructions, respond].every((source) => source === undefined)) {
      throw new TypeError("fake provider needs replies, a script or a respond function");
    }
    if (options.replies !== undefined && options.replies.length === 0) {
      throw new RangeError("fake provider replies must not be empty");
    }
    const provider = new FakeProvider(options);
    await new Promise<void>((resolve, reject) => {
      provider.#server.once("error", reject);
      provider.#server.listen(port, LOOPBACK_HOST, () => resolve());
    });
    return provider;
  }

  get port(): number {
    return (this.#server.address() as AddressInfo).port;
  }

  get url(): string {
    return `${this.#options.tls === undefined ? "http" : "https"}://${LOOPBACK_HOST}:${this.port}`;
  }

  get requests(): readonly RecordedRequest[] {
    return this.#requests;
  }

  get maxConcurrency(): number {
    return this.#maxConcurrency;
  }

  get connections(): number {
    return this.#connections;
  }

  get closedConnections(): number {
    return this.#closedConnections;
  }

  get held(): Promise<void> {
    return this.#held.promise;
  }

  get eventsSent(): number {
    return this.#eventsSent;
  }

  get peerClosedAt(): number | undefined {
    return this.#peerClosedAt;
  }

  async close(): Promise<void> {
    this.#server.closeAllConnections();
    await new Promise<void>((resolve, reject) => this.#server.close((error) => (error ? reject(error) : resolve())));
  }

  async #serve(request: IncomingMessage, response: ServerResponse): Promise<void> {
    this.#inFlight += 1;
    this.#maxConcurrency = Math.max(this.#maxConcurrency, this.#inFlight);
    const receivedAt = performance.now();
    try {
      const body = await readBody(request);
      const path = request.url ?? "";
      this.#requests.push({ path, headers: request.headers, body, receivedAt });
      const ordinal = this.#requests.length;
      response.on("close", () => {
        if (!(this.#cutting.has(response) || response.writableFinished) && this.#peerClosedAt === undefined) {
          this.#peerClosedAt = performance.now();
        }
      });
      if (ordinal === this.#options.holdAt) {
        this.#held.resolve();
        return;
      }
      await sleep(this.#options.delayMs ?? 0);
      const reply = this.#replyFor(path, body, ordinal);
      if (reply.delayMs !== undefined) {
        await sleep(reply.delayMs);
      }
      if (reply.events === undefined) {
        await send(response, reply);
      } else {
        await this.#sendEvents(response, reply, reply.events);
      }
    } finally {
      this.#inFlight -= 1;
    }
  }

  async #sendEvents(response: ServerResponse, reply: FakeReply, events: readonly SseFixtureEvent[]): Promise<void> {
    response.writeHead(reply.status ?? 200, { "content-type": "text/event-stream", ...reply.headers });
    response.flushHeaders();
    for (const [index, event] of events.entries()) {
      if (index === reply.cutAfterEvents) {
        this.#cutting.add(response);
        response.socket?.end();
        return;
      }
      await sleep(reply.eventIntervalMs ?? 0);
      if (response.destroyed) {
        return;
      }
      const flushed = response.write(sseFrame(stamped(event)));
      this.#eventsSent += 1;
      if (!flushed) {
        await drainedOrClosed(response);
      }
    }
    response.end();
  }

  #replyFor(path: string, body: string, ordinal: number): FakeReply {
    const { maxBodyBytes, rateLimitEvery, replies } = this.#options;
    const format = formatOf(path);
    if (format !== undefined && maxBodyBytes !== undefined && Buffer.byteLength(body) > maxBodyBytes) {
      return CONTEXT_EXCEEDED[format];
    }
    if (format !== undefined && rateLimitEvery !== undefined && ordinal % rateLimitEvery === 0) {
      return RATE_LIMITED[format];
    }
    if (replies !== undefined) {
      return replies[(ordinal - 1) % replies.length];
    }
    const request: unknown = format === undefined ? undefined : JSON.parse(body);
    if (format !== undefined && this.#options.respond !== undefined) {
      return this.#options.respond(request);
    }
    const script = format === undefined ? undefined : this.#scriptFor(format, request);
    if (format === undefined || script === undefined) {
      return { status: 404, body: JSON.stringify({ error: `no provider at ${path}` }) };
    }
    if (format === "openai" && this.#options.streamPieces !== undefined && isStreamed(request)) {
      return stampedFinalStream(String((request as { model?: unknown }).model), script, this.#options.streamPieces);
    }
    return { status: 200, body: JSON.stringify(scriptReply(format, script, request)) };
  }

  #scriptFor(format: Format, request: unknown): Script | undefined {
    const { script, scriptsByInstructions } = this.#options;
    return scriptsByInstructions === undefined ? script : scriptsByInstructions[instructionsOf(format, request)];
  }
}

function instructionsOf(format: Format, request: unknown): string {
  if (format === "anthropic") {
    return String((request as { system?: unknown }).system ?? "");
  }
  const [first] = (request as { messages: readonly { role?: unknown; content?: unknown }[] }).messages;
  return first?.role === "system" ? String(first.content) : "";
}

function isStreamed(request: unknown): boolean {
  return (request as { stream?: unknown }).stream === true;
}

function stamped(event: SseFixtureEvent): SseFixtureEvent {
  if (!event.data.includes(SENT_AT_US)) {
    return event;
  }
  const sentAtUs = Math.round((performance.timeOrigin + performance.now()) * US_PER_MS);
  return { event: event.event, data: event.data.replace(SENT_AT_US, String(sentAtUs)) };
}

function pieces(text: string, count: number): string[] {
  const size = Math.ceil(text.length / count);
  return Array.from({ length: Math.ceil(text.length / size) }, (_, index) =>
    text.slice(index * size, (index + 1) * size),
  );
}

function stampedFinalStream(model: string, script: Script, pieceCount: number): FakeReply {
  const chunk = (delta: object, finishReason: string | null = null, usage: object | null = null): SseFixtureEvent => ({
    event: DEFAULT_SSE_EVENT,
    data: JSON.stringify({
      id: "chatcmpl-fake-stream",
      object: "chat.completion.chunk",
      created: 0,
      model,
      choices: usage === null ? [{ index: 0, delta, finish_reason: finishReason }] : [],
      usage,
    }),
  });
  const usage = {
    prompt_tokens: script.usage.input_tokens,
    completion_tokens: script.usage.output_tokens,
    total_tokens: script.usage.input_tokens + script.usage.output_tokens,
  };
  return {
    events: [
      chunk({ role: "assistant", content: "", refusal: null }),
      chunk({ content: SENT_AT_US }),
      ...pieces(script.final, pieceCount).map((piece) => chunk({ content: piece })),
      chunk({}, "stop"),
      chunk({}, null, usage),
      { event: DEFAULT_SSE_EVENT, data: "[DONE]" },
    ],
  };
}

export function startFakeProvider(options: FakeOptions): Promise<FakeProvider> {
  return FakeProvider.start(options);
}

function formatOf(path: string): Format | undefined {
  if (path.endsWith(OPENAI_PATH_SUFFIX)) {
    return "openai";
  }
  if (path.endsWith(ANTHROPIC_PATH_SUFFIX)) {
    return "anthropic";
  }
  return undefined;
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString("utf8");
}

function drainedOrClosed(response: ServerResponse): Promise<void> {
  return new Promise((resolve) => {
    const settle = (): void => {
      response.off("drain", settle);
      response.off("close", settle);
      resolve();
    };
    response.on("drain", settle);
    response.on("close", settle);
  });
}

async function send(response: ServerResponse, reply: FakeReply): Promise<void> {
  response.writeHead(reply.status ?? 200, { "content-type": "application/json", ...reply.headers });
  const body = reply.bodyBytes ?? Buffer.from(reply.body ?? "");
  if (reply.dripMs === undefined) {
    response.end(body);
    return;
  }
  response.flushHeaders();
  for (const byte of body) {
    if (response.destroyed) {
      return;
    }
    response.write(Buffer.of(byte));
    await sleep(reply.dripMs);
  }
  response.end();
}

function assistantTurns(request: unknown): number {
  const messages = (request as { messages?: unknown }).messages;
  if (!Array.isArray(messages)) {
    throw new TypeError("request has no messages array");
  }
  return messages.filter((message: { role?: unknown }) => message.role === "assistant").length;
}

function scriptReply(format: Format, script: Script, request: unknown): object {
  const step = assistantTurns(request);
  const model = String((request as { model?: unknown }).model);
  const calls = script.steps[step];
  return format === "openai" ? openaiReply(model, step, calls, script) : anthropicReply(model, step, calls, script);
}

function openaiReply(model: string, step: number, calls: readonly ScriptCall[] | undefined, script: Script): object {
  const message =
    calls === undefined
      ? { role: "assistant", content: script.final, refusal: null }
      : {
          role: "assistant",
          content: null,
          refusal: null,
          tool_calls: calls.map((call, index) => ({
            id: `call_${step}_${index}`,
            type: "function",
            function: { name: call.name, arguments: JSON.stringify(call.arguments) },
          })),
        };
  return {
    id: `chatcmpl-fake-${step}`,
    object: "chat.completion",
    created: 0,
    model,
    choices: [{ index: 0, message, logprobs: null, finish_reason: calls === undefined ? "stop" : "tool_calls" }],
    usage: {
      prompt_tokens: script.usage.input_tokens,
      completion_tokens: script.usage.output_tokens,
      total_tokens: script.usage.input_tokens + script.usage.output_tokens,
    },
  };
}

function anthropicReply(model: string, step: number, calls: readonly ScriptCall[] | undefined, script: Script): object {
  const content =
    calls === undefined
      ? [{ type: "text", text: script.final }]
      : calls.map((call, index) => ({
          type: "tool_use",
          id: `toolu_${step}_${index}`,
          name: call.name,
          input: call.arguments,
        }));
  return {
    id: `msg_fake_${step}`,
    type: "message",
    role: "assistant",
    model,
    content,
    stop_reason: calls === undefined ? "end_turn" : "tool_use",
    stop_sequence: null,
    usage: script.usage,
  };
}

function nonNegativeInteger(text: string | undefined, flag: string): number | undefined {
  if (text === undefined) {
    return undefined;
  }
  const value = Number(text);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${flag} must be a non-negative integer`);
  }
  return value;
}

async function serve(args: readonly string[]): Promise<void> {
  const { positionals, values } = parseArgs({
    args: [...args],
    allowPositionals: true,
    options: {
      port: { type: "string", default: "0" },
      script: { type: "string" },
      "scripts-by-instructions": { type: "string" },
      "delay-ms": { type: "string" },
      "rate-limit-every": { type: "string" },
      "stream-pieces": { type: "string" },
    },
  });
  const scriptFile = values.script;
  const scriptsFile = values["scripts-by-instructions"];
  if (positionals.length !== 1 || positionals[0] !== "serve" || (scriptFile === undefined) === (scriptsFile === undefined)) {
    throw new TypeError(
      "usage: node test/fake-provider.ts serve --port P (--script FILE | --scripts-by-instructions FILE) [--delay-ms D] [--rate-limit-every N] [--stream-pieces N]",
    );
  }
  const rateLimitEvery = nonNegativeInteger(values["rate-limit-every"], "--rate-limit-every");
  if (rateLimitEvery === 0) {
    throw new RangeError("--rate-limit-every must be positive");
  }
  const streamPieces = nonNegativeInteger(values["stream-pieces"], "--stream-pieces");
  if (streamPieces === 0) {
    throw new RangeError("--stream-pieces must be positive");
  }
  const provider = await FakeProvider.start(
    {
      script: scriptFile === undefined ? undefined : (JSON.parse(readFileSync(scriptFile, "utf8")) as Script),
      scriptsByInstructions:
        scriptsFile === undefined
          ? undefined
          : (JSON.parse(readFileSync(scriptsFile, "utf8")) as Readonly<Record<string, Script>>),
      delayMs: nonNegativeInteger(values["delay-ms"], "--delay-ms"),
      rateLimitEvery,
      streamPieces,
    },
    nonNegativeInteger(values.port, "--port"),
  );
  const stop = (): void => {
    provider.close().then(
      () => process.exit(0),
      (error: unknown) => {
        console.error(`fake provider close failed: ${String(error)}`);
        process.exit(1);
      },
    );
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  console.log(`listening ${provider.port}`);
}

if (import.meta.main) {
  await serve(process.argv.slice(2));
}
