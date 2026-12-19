import { readFileSync } from "node:fs";

import {
  CONFORMANCE_DIR,
  Run,
  asArray,
  asObject,
  asString,
  parseObject,
  parseOutput,
  seqOf,
  type NativeRun,
} from "./conformance/driver.ts";
import {
  BUDGET_SCALE_VAR,
  INVALID_CONFIGURATION,
  OVER_BUDGET,
  budgetScale,
  overBudget,
  p99,
  type Metrics,
} from "./stats.ts";

const NS_PER_US = 1_000;
const NS_PER_MS = 1_000_000;

const CALL_WARMUP = 1_000;
const CALL_MEASURED = 10_000;
const HISTORY_REQUEST_WARMUP = 100;
const HISTORY_REQUEST_MEASURED = 1_000;
const STEP_WARMUP = 1_000;
const STEP_MEASURED = 10_000;
const FAN_OUT_TOOL_CALLS = 64;
const HISTORY_REQUEST_MIN_BYTES = 1_048_576;
const PROVIDER_REPLY_NOW_MS = 0;
const PROVIDER_REPLY_RANDOM = 0;
const CHILD_RUN = "child_run";
const MODEL_CALL = "model_call";

type ModelResult = (modelCallSeq: number) => string;

function benchFixture(name: string): string {
  return readFileSync(new URL(`bench/${name}`, CONFORMANCE_DIR), "utf8");
}

function timedHandle(run: NativeRun, input: string): readonly [bigint, string] {
  const began = process.hrtime.bigint();
  const doc = run.handle(input);
  return [process.hrtime.bigint() - began, doc];
}

function benchStart(start: string): bigint[] {
  const samples: bigint[] = [];
  for (let iteration = 0; iteration < CALL_WARMUP + CALL_MEASURED; iteration += 1) {
    const [elapsed, doc] = timedHandle(new Run(), start);
    parseOutput(doc);
    samples.push(elapsed);
  }
  return samples.slice(CALL_WARMUP);
}

function benchNextInput(setup: readonly string[], submitted: string, warmup: number, measured: number): bigint[] {
  const samples: bigint[] = [];
  for (let iteration = 0; iteration < warmup + measured; iteration += 1) {
    const run = new Run();
    for (const earlier of setup) {
      parseOutput(run.handle(earlier));
    }
    const [elapsed, doc] = timedHandle(run, submitted);
    parseOutput(doc);
    samples.push(elapsed);
  }
  return samples.slice(warmup);
}

function benchChildStart(parentStart: string, delegate: string, childResult: string): bigint[] {
  const session: unknown = parseObject(parentStart, "parent start").session;
  const samples: bigint[] = [];
  for (let iteration = 0; iteration < CALL_WARMUP + CALL_MEASURED; iteration += 1) {
    const parent = new Run();
    parseOutput(parent.handle(parentStart));
    const began = process.hrtime.bigint();
    const delegated = parent.handle(delegate);
    const childStart = { ...childRunStart(delegated), session };
    const started = new Run().handle(JSON.stringify(childStart));
    const returned = parent.handle(childResult);
    samples.push(process.hrtime.bigint() - began);
    requireEffect(delegated, CHILD_RUN);
    parseOutput(started);
    requireEffect(returned, MODEL_CALL);
  }
  return samples.slice(CALL_WARMUP);
}

function childRunStart(doc: string): Record<string, unknown> {
  const ok = asObject(parseObject(doc, "doc").ok, "doc.ok");
  const [childRun] = asArray(ok.effects, "doc.ok.effects");
  return asObject(asObject(childRun, "doc.ok.effects[0]").start, "doc.ok.effects[0].start");
}

function requireEffect(doc: string, effectType: string): void {
  const { effects } = parseOutput(doc).output;
  const types = effects.map((effect) => asObject(effect, "effect").type);
  if (types.length !== 1 || types[0] !== effectType) {
    throw new Error(`expected one ${effectType} effect, got ${JSON.stringify(effects)}`);
  }
}

function fanOutModelResult(modelCallSeq: number): string {
  const echoCalls = Array.from({ length: FAN_OUT_TOOL_CALLS }, (_, index) => ({
    type: "tool_call",
    id: `c${index}`,
    name: "echo",
    arguments: { text: "x" },
  }));
  return JSON.stringify({ type: "model_result", effect: modelCallSeq, response: { content: echoCalls } });
}

function providerModelResult(reply: unknown): ModelResult {
  return (modelCallSeq) =>
    JSON.stringify({
      type: "model_result",
      effect: modelCallSeq,
      http: reply,
      now_ms: PROVIDER_REPLY_NOW_MS,
      random: PROVIDER_REPLY_RANDOM,
    });
}

function fanIn(start: string, modelResult: ModelResult, toolOutput: unknown): readonly [NativeRun, string] {
  const run = new Run();
  const modelCall = asObject(parseOutput(run.handle(start)).output.effects.at(0), "started.effects[0]");
  const fannedOut = parseOutput(run.handle(modelResult(seqOf(modelCall, "model_call")))).output;
  const toolResults = fannedOut.effects.map((effect) =>
    JSON.stringify({ type: "tool_result", effect: seqOf(effect, "tool_call"), output: toolOutput }),
  );
  if (toolResults.length !== FAN_OUT_TOOL_CALLS) {
    throw new Error(`history model result fanned out to ${toolResults.length} tool calls, not ${FAN_OUT_TOOL_CALLS}`);
  }
  const lastToolResult = toolResults.pop();
  if (lastToolResult === undefined) {
    throw new Error("history model result produced no tool calls");
  }
  for (const submitted of toolResults) {
    parseOutput(run.handle(submitted));
  }
  return [run, lastToolResult];
}

function decodeRequest(doc: string): string {
  const ok = asObject(parseObject(doc, "doc").ok, "doc.ok");
  const [modelCall] = asArray(ok.effects, "doc.ok.effects");
  return asString(asObject(modelCall, "doc.ok.effects[0]").request, "doc.ok.effects[0].request");
}

function benchHistoryRequest(start: string, modelResult: ModelResult, toolOutput: unknown): readonly [bigint[], bigint[]] {
  const handleSamples: bigint[] = [];
  const decodeSamples: bigint[] = [];
  for (let iteration = 0; iteration < HISTORY_REQUEST_WARMUP + HISTORY_REQUEST_MEASURED; iteration += 1) {
    const [run, lastToolResult] = fanIn(start, modelResult, toolOutput);
    const [handleElapsed, doc] = timedHandle(run, lastToolResult);
    const began = process.hrtime.bigint();
    const request = decodeRequest(doc);
    const decodeElapsed = process.hrtime.bigint() - began;
    if (Buffer.byteLength(request, "utf8") < HISTORY_REQUEST_MIN_BYTES) {
      throw new Error(`history request is below ${HISTORY_REQUEST_MIN_BYTES} bytes`);
    }
    handleSamples.push(handleElapsed);
    decodeSamples.push(decodeElapsed);
  }
  return [handleSamples.slice(HISTORY_REQUEST_WARMUP), decodeSamples.slice(HISTORY_REQUEST_WARMUP)];
}

function providerHistoryRequestP99Ms(fixtureName: string, toolOutput: unknown): number {
  const fixture = parseObject(benchFixture(fixtureName), fixtureName);
  const start = JSON.stringify(asObject(fixture.start, `${fixtureName}.start`));
  const reply = asObject(fixture.reply, `${fixtureName}.reply`);
  const [handle] = benchHistoryRequest(start, providerModelResult(reply), toolOutput);
  return Number(p99(handle)) / NS_PER_MS;
}

function measure(): Metrics {
  const start = benchFixture("start.json");
  const toolOutput: unknown = JSON.parse(benchFixture("history-tool-output.json"));
  const [historyHandle, historyDecode] = benchHistoryRequest(
    benchFixture("history-start.json"),
    fanOutModelResult,
    toolOutput,
  );
  const step = benchNextInput([start], benchFixture("step-model-result.json"), STEP_WARMUP, STEP_MEASURED);
  const governedStart = benchFixture("governed-start.json");
  const governedToolResult = benchNextInput(
    [governedStart, benchFixture("governed-model-result.json")],
    benchFixture("governed-tool-result.json"),
    CALL_WARMUP,
    CALL_MEASURED,
  );
  const treeToolResult = benchNextInput(
    [benchFixture("tree-start.json"), benchFixture("tree-model-result.json")],
    benchFixture("tree-tool-result.json"),
    CALL_WARMUP,
    CALL_MEASURED,
  );
  const childStart = benchChildStart(
    benchFixture("child-parent-start.json"),
    benchFixture("child-delegate.json"),
    benchFixture("child-result.json"),
  );
  return {
    start_p99_us: Number(p99(benchStart(start))) / NS_PER_US,
    history_request_p99_ms: Number(p99(historyHandle)) / NS_PER_MS,
    history_request_decode_p99_ms: Number(p99(historyDecode)) / NS_PER_MS,
    step_p99_us: Number(p99(step)) / NS_PER_US,
    openai_history_request_p99_ms: providerHistoryRequestP99Ms("history-request-openai.json", toolOutput),
    anthropic_history_request_p99_ms: providerHistoryRequestP99Ms("history-request-anthropic.json", toolOutput),
    governed_start_p99_us: Number(p99(benchStart(governedStart))) / NS_PER_US,
    governed_tool_result_p99_us: Number(p99(governedToolResult)) / NS_PER_US,
    tree_tool_result_p99_us: Number(p99(treeToolResult)) / NS_PER_US,
    child_start_p99_us: Number(p99(childStart)) / NS_PER_US,
  };
}

function scaleFromEnvironment(): number | undefined {
  try {
    return budgetScale(process.env[BUDGET_SCALE_VAR]);
  } catch (invalid) {
    if (invalid instanceof RangeError) {
      console.error(invalid.message);
      return undefined;
    }
    throw invalid;
  }
}

const scale = scaleFromEnvironment();
if (scale === undefined) {
  process.exitCode = INVALID_CONFIGURATION;
} else {
  const metrics = measure();
  console.log(JSON.stringify({ host: "ts", ...metrics }));
  const exceeded = overBudget(metrics, scale);
  if (exceeded.length > 0) {
    console.error(`over budget: ${exceeded.join(", ")}`);
    process.exitCode = OVER_BUDGET;
  }
}
