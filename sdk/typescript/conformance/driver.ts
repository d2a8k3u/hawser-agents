import { readdirSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { basename, join, posix } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";

export type NativeRun = { handle(input: string): string };
type NativeModule = { Run: new () => NativeRun; callJson: (input: Buffer) => string };

const native = createRequire(import.meta.url)("../native/binding.cjs") as NativeModule;

export const Run = native.Run;

export const CONFORMANCE_DIR = new URL("../../../conformance/", import.meta.url);
const SCENARIO_FILE_SUFFIX = ".json";

const CORE_DIR = new URL("core/", CONFORMANCE_DIR);

export const SCENARIO_NAMES = scenarioNames(CORE_DIR);

const PROVIDERS_DIR = new URL("providers/", CONFORMANCE_DIR);

export const PROVIDER_SCENARIO_NAMES = scenarioNames(PROVIDERS_DIR);

const PROVIDER_FIXTURES_DIR = fileURLToPath(new URL("provider/", PROVIDERS_DIR));

const GOVERNANCE_DIR = new URL("governance/", CONFORMANCE_DIR);

export const GOVERNANCE_SCENARIO_NAMES = scenarioNames(GOVERNANCE_DIR);

const COMPOSITION_DIR = new URL("composition/", CONFORMANCE_DIR);
const RUN_GOLDEN_SUFFIX = ".jsonl";

export const COMPOSITION_SCENARIO_NAMES = scenarioNames(COMPOSITION_DIR);

const DRIFT_DIR = new URL("drift/", CONFORMANCE_DIR);

export const DRIFT_SCENARIO_NAMES = scenarioNames(DRIFT_DIR);

export function scenarioNames(suiteDir: URL): string[] {
  const scenariosDir = new URL("scenarios/", suiteDir);
  const names = readdirSync(scenariosDir)
    .filter((file) => file.endsWith(SCENARIO_FILE_SUFFIX))
    .map((file) => file.slice(0, -SCENARIO_FILE_SUFFIX.length))
    .sort();
  if (names.length === 0) {
    throw new Error(`no scenarios in ${fileURLToPath(scenariosDir)}`);
  }
  return names;
}

export const COMPLETED = "completed";
const STOPPED = "stopped";
const SUSPENDED = "suspended";
const TERMINAL_STATUSES = [COMPLETED, STOPPED, SUSPENDED];
const ENTRIES_WITH_REASON = ["run_stopped", "run_suspended"];
const CONTINUE = { type: "continue" };
const JOURNAL_VERSION_1 = 1;
const JOURNAL_VERSION_2 = 2;
const U32_MAX = 2 ** 32 - 1;

const SCENARIO_FIELDS = new Set(["approvals", "crash_after_tool", "expect", "model", "result_order", "start"]);
const PROVIDER_SCENARIO_FIELDS = new Set([...SCENARIO_FIELDS, "now_ms", "random"]);
const GOVERNANCE_SCENARIO_FIELDS = new Set([...PROVIDER_SCENARIO_FIELDS, "agent_file", "close", "session", "tool_outputs"]);
const DRIFT_SCENARIO_FIELDS = new Set([...GOVERNANCE_SCENARIO_FIELDS, "recorded_runtime"]);
const COMPOSITION_SCENARIO_FIELDS = new Set([...GOVERNANCE_SCENARIO_FIELDS, "agents_model", "crash_after_entries", "memory"]);
const MEMORY_FIELDS = new Set(["hits"]);
const MEMORY_HIT_FIELDS = new Set(["id", "metadata", "score", "text"]);
const APPROVAL_FIELDS = new Set(["approved", "reason"]);
const GOVERNANCE_APPROVAL_FIELDS = new Set([...APPROVAL_FIELDS, "actor"]);
const CLOSE_FIELDS = new Set(["actor"]);
const TOOL_OUTPUT_FIELDS = new Set(["error", "output"]);
const EXPECT_FIELDS = new Set(["output", "tool_invocations"]);
const STATUS_EXPECT_FIELDS = new Set([...EXPECT_FIELDS, "reason", "status"]);
const HTTP_REPLY_FIELDS = new Set(["http"]);
const FAILURE_REPLY_FIELDS = new Set(["failure"]);
const STREAM_REPLY_FIELDS = new Set(["stream"]);
const HTTP_FIELDS = new Set(["body", "body_file", "headers", "status"]);
const STREAM_FIELDS = new Set(["batches", "headers", "status"]);
const STREAM_EVENT_FIELDS = new Set(["data", "event"]);
const AGENT_FILE_FIELDS = new Set(["format", "path"]);
const WORKFLOW_AGENT_FILE_FIELDS = new Set([...AGENT_FILE_FIELDS, "workflow"]);
const AGENT_FILE_FORMATS = ["json", "yaml"];
const AGENT_FILES_DIR = "agents";
const NOT_FILE_NAMES = new Set(["", ".", ".."]);

const AGENT_KEYS = ["instructions", "mcp_servers", "model", "name", "permissions", "as_tools", "handoffs", "memory"];
const RUNTIME_KEYS = ["budgets", "fallback", "models", "retry", "trim_margin_pct"];
const SYSTEM_KEYS = new Set(["agent", "agents", "mcp_servers", "tools", "workflow"]);
const SDK_DEFAULT_INSTRUCTIONS = "";
const SDK_DEFAULT_MEMORY_NAMESPACE = "default";
const SDK_DEFAULT_AS_TOOL_PARAMETERS = {
  type: "object",
  properties: { input: { type: "string" } },
  required: ["input"],
  additionalProperties: false,
};

const MAX_INPUTS_PER_RUN = 10_000;
const MAX_HANDOFF_HOPS = 8;
const HANDOFF = "handoff";
const CLOSED = "closed";
const APPROVAL_REQUEST = "approval_request";
const SPENT_COUNTERS = ["model_calls", "steps", "tokens"];

export class ShapeError extends Error {}

export class ScenarioError extends Error {}

export class CoreError extends Error {
  readonly kind: string;
  readonly seq: number | undefined;

  constructor(kind: string, message: string, seq: number | undefined) {
    super(`core error ${kind} at seq ${seq}: ${message}`);
    this.kind = kind;
    this.seq = seq;
  }
}

export class ToolFailure extends Error {}

export type JsonObject = Record<string, unknown>;

export type Approval = {
  readonly approved: boolean;
  readonly reason: string | undefined;
  readonly actor: string | undefined;
};

export type Close = { readonly actor: string | undefined };

export type AgentFile = { readonly format: string; readonly text: string; readonly workflow: string | undefined };

export type Expectation = {
  readonly status: string;
  readonly reason: string | undefined;
  readonly output: string | undefined;
  readonly toolInvocations: ReadonlyMap<string, number>;
};

export type ModelEntry = { readonly reply: JsonObject; readonly streamBatches: readonly (readonly unknown[])[] };

type ToolOutcome = { readonly output: unknown } | { readonly error: { readonly message: string } };

export type Scenario = {
  readonly name: string;
  readonly start: JsonObject;
  readonly model: readonly ModelEntry[];
  readonly approvals: ReadonlyMap<string, Approval>;
  readonly resultOrder: readonly string[];
  readonly crashAfterTool: string | undefined;
  readonly session: JsonObject | undefined;
  readonly toolOutputs: ReadonlyMap<string, ToolOutcome>;
  readonly close: Close | undefined;
  readonly agentFile: AgentFile | undefined;
  readonly resumesJournalVersion1: boolean;
  readonly expect: Expectation;
  readonly agentsModel: ReadonlyMap<string, readonly ModelEntry[]>;
  readonly memoryHits: ReadonlyMap<string, readonly unknown[]>;
  readonly crashAfterEntries: ReadonlyMap<string, number>;
};

export type ToolCall = { readonly tool: string; readonly arguments: JsonObject; readonly key: string };

export type Tool = (call: ToolCall) => Promise<unknown>;

export type Approver = (callId: string, approval: Approval) => Promise<Approval>;

export type DriveOptions = {
  readonly tool?: Tool;
  readonly approver?: Approver;
  readonly latencyMs?: number;
};

export type Drive = {
  readonly journal: readonly string[];
  readonly invocations: ReadonlyMap<string, readonly string[]>;
  readonly status: string;
  readonly deltas: readonly string[];
};

export type Output = {
  readonly effects: readonly JsonObject[];
  readonly status: string;
  readonly delta?: string | undefined;
  readonly result?: JsonObject | undefined;
};

type SuiteShape = {
  readonly approvalFields: ReadonlySet<string>;
  readonly resumesJournalVersion1: boolean;
  readonly agentFilesDir: URL;
  readonly agentFileFields: ReadonlySet<string>;
};

const UNVERSIONED_SHAPE: SuiteShape = {
  approvalFields: APPROVAL_FIELDS,
  resumesJournalVersion1: false,
  agentFilesDir: GOVERNANCE_DIR,
  agentFileFields: AGENT_FILE_FIELDS,
};
const GOVERNANCE_SHAPE: SuiteShape = { ...UNVERSIONED_SHAPE, approvalFields: GOVERNANCE_APPROVAL_FIELDS, resumesJournalVersion1: true };
const COMPOSITION_SHAPE: SuiteShape = {
  approvalFields: GOVERNANCE_APPROVAL_FIELDS,
  resumesJournalVersion1: false,
  agentFilesDir: COMPOSITION_DIR,
  agentFileFields: WORKFLOW_AGENT_FILE_FIELDS,
};

export function loadScenario(name: string): Scenario {
  return parseScenario(name, readFileSync(new URL(`scenarios/${name}.json`, CORE_DIR), "utf8"));
}

export function loadProvidersScenario(name: string): Scenario {
  return parseProvidersScenario(name, readFileSync(new URL(`scenarios/${name}.json`, PROVIDERS_DIR), "utf8"));
}

export function loadGovernanceScenario(name: string): Scenario {
  return parseGovernanceScenario(name, readFileSync(new URL(`scenarios/${name}.json`, GOVERNANCE_DIR), "utf8"));
}

export function parseScenario(name: string, text: string): Scenario {
  const root = parseObject(text, name);
  onlyFields(root, SCENARIO_FIELDS, name);
  const model = asArray(required(root, "model", name), `${name}.model`);
  return scenarioFromRoot(
    name,
    root,
    model.map((response) => ({ reply: { response }, streamBatches: [] })),
    asExpectation(required(root, "expect", name), `${name}.expect`),
    UNVERSIONED_SHAPE,
  );
}

export function parseProvidersScenario(name: string, text: string): Scenario {
  const root = parseObject(text, name);
  onlyFields(root, PROVIDER_SCENARIO_FIELDS, name);
  return scenarioFromRoot(
    name,
    root,
    hostModel(root, name, asProviderModelEntry),
    asStatusExpectation(required(root, "expect", name), `${name}.expect`),
    UNVERSIONED_SHAPE,
  );
}

export function parseGovernanceScenario(name: string, text: string): Scenario {
  const root = parseObject(text, name);
  onlyFields(root, GOVERNANCE_SCENARIO_FIELDS, name);
  return governedScenario(name, root);
}

export function parseDriftScenario(name: string, text: string): Scenario {
  const root = parseObject(text, name);
  onlyFields(root, DRIFT_SCENARIO_FIELDS, name);
  asObject(required(root, "recorded_runtime", name), `${name}.recorded_runtime`);
  return governedScenario(name, root);
}

function governedScenario(name: string, root: JsonObject): Scenario {
  journalVersion(root, JOURNAL_VERSION_1, name);
  return scenarioFromRoot(
    name,
    root,
    hostModel(root, name, asStreamingModelEntry),
    asStatusExpectation(required(root, "expect", name), `${name}.expect`),
    GOVERNANCE_SHAPE,
  );
}

export function loadDriftScenario(name: string): Scenario {
  return parseDriftScenario(name, readFileSync(new URL(`scenarios/${name}.json`, DRIFT_DIR), "utf8"));
}

export function loadCompositionScenario(name: string): Scenario {
  return parseCompositionScenario(name, readFileSync(new URL(`scenarios/${name}.json`, COMPOSITION_DIR), "utf8"));
}

export function parseCompositionScenario(name: string, text: string): Scenario {
  const root = parseObject(text, name);
  onlyFields(root, COMPOSITION_SCENARIO_FIELDS, name);
  const start = journalVersion(root, JOURNAL_VERSION_2, name);
  return {
    ...scenarioFromRoot(
      name,
      root,
      hostModel(root, name, asStreamingModelEntry),
      asStatusExpectation(required(root, "expect", name), `${name}.expect`),
      COMPOSITION_SHAPE,
    ),
    agentsModel: asAgentsModel(root, start, name),
    memoryHits: root.memory === undefined ? new Map() : asMemoryHits(root.memory, `${name}.memory`),
    crashAfterEntries: asCrashAfterEntries(root.crash_after_entries ?? {}, `${name}.crash_after_entries`),
  };
}

function journalVersion(root: JsonObject, version: number, name: string): JsonObject {
  const start = asObject(required(root, "start", name), `${name}.start`);
  if (start.v !== version) {
    throw new ShapeError(`${name}.start.v must be ${version}`);
  }
  return start;
}

function rootAgent(start: JsonObject): string | undefined {
  const agent = start.agent;
  return isObject(agent) && typeof agent.name === "string" ? agent.name : undefined;
}

export function scenarioReplies(scenario: Scenario, agent: string): readonly ModelEntry[] {
  if (rootAgent(scenario.start) === agent) {
    return scenario.model;
  }
  return scenario.agentsModel.get(agent) ?? [];
}

function asAgentsModel(root: JsonObject, start: JsonObject, name: string): Map<string, readonly ModelEntry[]> {
  if (root.agents_model === undefined) {
    return new Map();
  }
  const agents = asObject(root.agents_model, `${name}.agents_model`);
  return new Map(
    Object.entries(agents).map(([agent, entries]) => {
      const at = `${name}.agents_model.${agent}`;
      if (agent === rootAgent(start)) {
        throw new ShapeError(`${at}: the root agent's replies belong in model`);
      }
      return [agent, hostEntries(root, entries, name, at, asStreamingModelEntry)];
    }),
  );
}

function memoryKey(tenant: string, namespace: string, query: string): string {
  return JSON.stringify([tenant, namespace, query]);
}

function asMemoryHits(value: unknown, at: string): Map<string, readonly unknown[]> {
  const fields = asObject(value, at);
  onlyFields(fields, MEMORY_FIELDS, at);
  const hits = new Map<string, readonly unknown[]>();
  for (const [tenant, namespaces] of Object.entries(asObject(required(fields, "hits", at), `${at}.hits`))) {
    const tenantAt = `${at}.hits.${tenant}`;
    for (const [namespace, queries] of Object.entries(asObject(namespaces, tenantAt))) {
      const namespaceAt = `${tenantAt}.${namespace}`;
      for (const [query, scripted] of Object.entries(asObject(queries, namespaceAt))) {
        const queryAt = `${namespaceAt}.${query}`;
        hits.set(
          memoryKey(tenant, namespace, query),
          asArray(scripted, queryAt).map((hit, index) => asMemoryHit(hit, `${queryAt}[${index}]`)),
        );
      }
    }
  }
  return hits;
}

function asMemoryHit(value: unknown, at: string): unknown {
  const fields = asObject(value, at);
  onlyFields(fields, MEMORY_HIT_FIELDS, at);
  asString(required(fields, "id", at), `${at}.id`);
  asString(required(fields, "text", at), `${at}.text`);
  asObject(required(fields, "metadata", at), `${at}.metadata`);
  if (typeof required(fields, "score", at) !== "number") {
    throw new ShapeError(`${at}.score must be a number`);
  }
  return value;
}

function asCrashAfterEntries(value: unknown, at: string): Map<string, number> {
  return new Map(
    Object.entries(asObject(value, at)).map(([runId, entries]) => {
      if (typeof entries !== "number" || !Number.isSafeInteger(entries) || entries <= 0) {
        throw new ShapeError(`${at}.${runId} must be a positive count`);
      }
      return [runId, entries];
    }),
  );
}

function scenarioFromRoot(
  name: string,
  root: JsonObject,
  model: readonly ModelEntry[],
  expect: Expectation,
  shape: SuiteShape,
): Scenario {
  const approvals = asObject(root.approvals ?? {}, `${name}.approvals`);
  const resultOrder = asArray(root.result_order ?? [], `${name}.result_order`);
  const toolOutputs = asObject(root.tool_outputs ?? {}, `${name}.tool_outputs`);
  return {
    name,
    start: asObject(required(root, "start", name), `${name}.start`),
    model,
    approvals: new Map(
      Object.entries(approvals).map(([callId, approval]) => [
        callId,
        asApproval(approval, shape.approvalFields, `${name}.approvals.${callId}`),
      ]),
    ),
    resultOrder: resultOrder.map((callId, index) => asString(callId, `${name}.result_order[${index}]`)),
    crashAfterTool:
      root.crash_after_tool === undefined ? undefined : asString(root.crash_after_tool, `${name}.crash_after_tool`),
    session: root.session === undefined ? undefined : asObject(root.session, `${name}.session`),
    toolOutputs: new Map(
      Object.entries(toolOutputs).map(([callId, scripted]) => [
        callId,
        asToolOutcome(scripted, `${name}.tool_outputs.${callId}`),
      ]),
    ),
    close: root.close === undefined ? undefined : asClose(root.close, `${name}.close`),
    agentFile: root.agent_file === undefined ? undefined : asAgentFile(root.agent_file, shape, `${name}.agent_file`),
    resumesJournalVersion1: shape.resumesJournalVersion1,
    expect,
    agentsModel: new Map(),
    memoryHits: new Map(),
    crashAfterEntries: new Map(),
  };
}

export function goldenPath(name: string): URL {
  return new URL(`golden/${name}.jsonl`, CORE_DIR);
}

export function providersGoldenPath(name: string): URL {
  return new URL(`golden/${name}.jsonl`, PROVIDERS_DIR);
}

export function governanceGoldenPath(name: string): URL {
  return new URL(`golden/${name}.jsonl`, GOVERNANCE_DIR);
}

export function driftGoldenPath(name: string): URL {
  return new URL(`golden/${name}.jsonl`, DRIFT_DIR);
}

export function compositionGoldenDir(name: string): URL {
  return new URL(`golden/${name}/`, COMPOSITION_DIR);
}

export function compositionGoldens(name: string): Map<string, string> {
  const dir = compositionGoldenDir(name);
  return new Map(
    readdirSync(dir).map((file) => [
      file.endsWith(RUN_GOLDEN_SUFFIX) ? file.slice(0, -RUN_GOLDEN_SUFFIX.length) : file,
      readFileSync(new URL(file, dir), "utf8"),
    ]),
  );
}


export function journalText(drive: Drive): string {
  return drive.journal.map((entry) => `${entry}\n`).join("");
}

export function completedOutput(drive: Drive): string | undefined {
  return lastEntryField(drive, ["run_completed"], "output");
}

export function endReason(drive: Drive): string | undefined {
  return lastEntryField(drive, ENTRIES_WITH_REASON, "reason");
}

function lastEntryField(drive: Drive, entryTypes: readonly unknown[], field: string): string | undefined {
  const last = drive.journal.at(-1);
  if (last === undefined) {
    return undefined;
  }
  const entry = parseObject(last, "journal[-1]");
  const value = entry[field];
  return entryTypes.includes(entry.type) && typeof value === "string" ? value : undefined;
}

export async function fixtureTool(call: ToolCall): Promise<unknown> {
  switch (call.tool) {
    case "add":
      return add(call.arguments);
    case "echo":
      return echo(call.arguments);
    case "fail":
      throw new ToolFailure(failMessage(call.arguments));
    default:
      throw new ToolFailure(`no fixture tool named ${call.tool}`);
  }
}

export async function approveAsScenario(_callId: string, approval: Approval): Promise<Approval> {
  return approval;
}

export async function driveScenario(scenario: Scenario, options: DriveOptions = {}): Promise<Drive> {
  const driver = new Driver(scenario, options);
  return driver.finish(driver.submit(startInput(scenario)));
}

export async function driveResumed(
  scenario: Scenario,
  journal: readonly string[],
  options: DriveOptions = {},
): Promise<Drive> {
  const driver = new Driver(scenario, options);
  driver.record(journal);
  return driver.finish(driver.resume());
}

function isHalted(output: Output): boolean {
  return output.status === SUSPENDED && output.effects.length === 0;
}

type PendingCall = {
  readonly seq: number;
  readonly callId: string;
  readonly tool: string;
  readonly arguments: JsonObject;
  readonly key: string;
  readonly mcp: boolean;
  readonly memory: JsonObject | undefined;
};

type ToolResult = readonly [PendingCall, ToolOutcome];

class Driver {
  readonly journal: string[] = [];
  readonly invocations = new Map<string, string[]>();
  readonly deltas: string[] = [];
  readonly #scenario: Scenario;
  readonly #tool: Tool;
  readonly #approver: Approver;
  readonly #latencyMs: number;
  readonly #modelCalledSeqs: number[] = [];
  #run: NativeRun = new Run();
  #crashAfterTool: string | undefined;
  #close: Close | undefined;

  constructor(scenario: Scenario, options: DriveOptions) {
    this.#scenario = scenario;
    this.#tool = options.tool ?? fixtureTool;
    this.#approver = options.approver ?? approveAsScenario;
    this.#latencyMs = options.latencyMs ?? 0;
    this.#crashAfterTool = scenario.crashAfterTool;
    this.#close = scenario.close;
  }

  async finish(first: Output): Promise<Drive> {
    let output = first;
    while (output.status !== COMPLETED && output.status !== STOPPED) {
      if (isHalted(output)) {
        const haltedInput = this.#afterHalt();
        if (haltedInput === undefined) {
          break;
        }
        output = this.submit(haltedInput);
      } else if (output.effects.length > 0) {
        output = await this.round(output.effects);
      } else {
        throw new ShapeError(`run is ${output.status} and has no outstanding effect`);
      }
    }
    return { journal: this.journal, invocations: this.invocations, status: output.status, deltas: this.deltas };
  }

  #afterHalt(): JsonObject | undefined {
    if (this.#modelEntriesLeft()) {
      return CONTINUE;
    }
    const close = this.#close;
    this.#close = undefined;
    return close === undefined ? undefined : closeInput(close);
  }

  resume(): Output {
    const input: JsonObject = { type: "resume", journal: this.journal };
    if (this.#scenario.resumesJournalVersion1) {
      input.v = JOURNAL_VERSION_1;
    }
    return this.submit(withSession(input, this.#scenario.session));
  }

  submit(input: unknown): Output {
    const { entries, output } = parseOutput(this.#run.handle(JSON.stringify(input)));
    this.record(entries);
    if (output.delta !== undefined) {
      this.deltas.push(output.delta);
    }
    return output;
  }

  record(entries: readonly string[]): void {
    for (const entry of entries) {
      const parsed = parseObject(entry, "journal entry");
      if (parsed.type === "model_called") {
        this.#modelCalledSeqs.push(seqOf(parsed, "journal entry"));
      }
      this.journal.push(entry);
    }
  }

  async round(effects: readonly JsonObject[]): Promise<Output> {
    const calls = effects.filter((effect) => effect.type === "tool_call").map(asPendingCall);
    const scripted = calls.map((call) => scriptedOutcome(this.#scenario, call));
    recordInvocations(this.invocations, calls);
    const toolResults = await Promise.all(calls.map((call, index) => this.#invoke(call, scripted[index])));
    if (calls.some((call) => call.callId === this.#crashAfterTool)) {
      this.#crashAfterTool = undefined;
      this.#run = new Run();
      return this.resume();
    }
    const results = inResultOrder(this.#scenario.resultOrder, toolResults).values();
    const nextEffects: JsonObject[] = [];
    let status = "";
    for (const effect of effects) {
      const output = this.submit(await this.#answer(effect, results));
      nextEffects.push(...output.effects);
      status = output.status;
    }
    return { effects: nextEffects, status };
  }

  #modelEntriesLeft(): boolean {
    return this.#modelCalledSeqs.length < this.#scenario.model.length;
  }

  async #answer(effect: JsonObject, results: Iterator<ToolResult>): Promise<JsonObject> {
    const effectType = asString(effect.type, "effect.type");
    switch (effectType) {
      case "tool_call": {
        const next = results.next();
        if (next.done === true) {
          throw new ShapeError("tool_call effect has no tool result");
        }
        const [call, outcome] = next.value;
        return { type: "tool_result", effect: call.seq, ...outcome };
      }
      case "model_call":
        return this.#modelResult(effect);
      case "approval_request":
        return this.#approval(effect);
      case "tool_interrupted":
        return { type: "tool_interrupted", effect: seqOf(effect, "tool_interrupted") };
      default:
        throw new ShapeError(`unknown effect type ${effectType}`);
    }
  }

  async #invoke(call: PendingCall, scripted: ToolOutcome | undefined): Promise<ToolResult> {
    await sleep(this.#latencyMs);
    return toolOutcome(this.#tool, call, scripted);
  }

  async #modelResult(effect: JsonObject): Promise<JsonObject> {
    const seq = seqOf(effect, "model_call");
    const index = this.#modelCalledSeqs.filter((called) => called < seq).length;
    const entry = this.#scenario.model[index];
    if (entry === undefined) {
      throw new ScenarioError(`model[${index}] is missing`);
    }
    await sleep(this.#latencyMs);
    for (const events of entry.streamBatches) {
      const streamed = this.submit({ type: "model_stream", effect: seq, events });
      if (streamed.effects.length > 0) {
        throw new ShapeError(`model_stream for effect ${seq} emitted effects`);
      }
    }
    return { type: "model_result", effect: seq, ...entry.reply };
  }

  async #approval(effect: JsonObject): Promise<JsonObject> {
    const seq = seqOf(effect, "approval_request");
    const callId = asString(effect.call_id, "approval_request.call_id");
    const approval = this.#scenario.approvals.get(callId);
    if (approval === undefined) {
      throw new ScenarioError(`approvals.${callId} is missing`);
    }
    return approvalInput(seq, await this.#approver(callId, approval));
  }
}

function approvalInput(seq: number, decision: Approval): JsonObject {
  const submitted: JsonObject = { type: "approval", effect: seq, approved: decision.approved };
  if (decision.reason !== undefined) {
    submitted.reason = decision.reason;
  }
  if (decision.actor !== undefined) {
    submitted.actor = decision.actor;
  }
  return submitted;
}

function recordInvocations(invocations: Map<string, string[]>, calls: readonly PendingCall[]): void {
  for (const call of calls) {
    invocations.set(call.callId, [...(invocations.get(call.callId) ?? []), call.key]);
  }
}

function scriptedOutcome(scenario: Scenario, call: PendingCall): ToolOutcome | undefined {
  const scripted = scenario.toolOutputs.get(call.callId);
  if (scripted === undefined && call.mcp) {
    throw new ScenarioError(`tool_outputs.${call.callId} is missing for MCP tool ${call.tool}`);
  }
  return scripted;
}

async function toolOutcome(tool: Tool, call: PendingCall, scripted: ToolOutcome | undefined): Promise<ToolResult> {
  if (scripted !== undefined) {
    return [call, scripted];
  }
  try {
    return [call, { output: await tool({ tool: call.tool, arguments: call.arguments, key: call.key }) }];
  } catch (failure) {
    if (failure instanceof ToolFailure) {
      return [call, { error: { message: failure.message } }];
    }
    throw failure;
  }
}

function inResultOrder(order: readonly string[], results: readonly ToolResult[]): readonly ToolResult[] {
  const listed = results.filter(([call]) => order.includes(call.callId)).length;
  if (listed === 0) {
    return results;
  }
  if (listed !== results.length) {
    throw new ScenarioError("result_order must list every tool call of a round or none");
  }
  return results.toSorted(([left], [right]) => order.indexOf(left.callId) - order.indexOf(right.callId));
}

export class Replies {
  readonly #given: Map<string, number>;
  readonly #next: Map<string, number>;

  constructor(given = new Map<string, number>(), next = new Map<string, number>()) {
    this.#given = given;
    this.#next = next;
  }

  index(runId: string, ordinal: number, agent: string): number {
    const key = JSON.stringify([runId, ordinal]);
    const given = this.#given.get(key);
    if (given !== undefined) {
      return given;
    }
    const index = this.#next.get(agent) ?? 0;
    this.#given.set(key, index);
    this.#next.set(agent, index + 1);
    return index;
  }

  copy(): Replies {
    return new Replies(new Map(this.#given), new Map(this.#next));
  }
}

export type TreeDrive = {
  readonly outcome: Drive;
  readonly runs: ReadonlyMap<string, readonly string[]>;
  readonly appended: readonly string[];
  readonly replies: Replies;
  readonly peakChildrenInFlight: number;
  readonly crashes: number;
};

export type TreeOptions = { readonly tool?: Tool };

export function treeGoldens(tree: TreeDrive): Map<string, string> {
  return new Map([...tree.runs].map(([runId, journal]) => [runId, journal.map((entry) => `${entry}\n`).join("")]));
}

export async function driveTree(scenario: Scenario, options: TreeOptions = {}): Promise<TreeDrive> {
  const tree = new Tree(scenario, options.tool ?? fixtureTool, new Map(), [], new Replies());
  return tree.drive("start");
}

export async function driveTreeFrom(
  scenario: Scenario,
  recorded: TreeDrive,
  entries: number,
  options: TreeOptions = {},
): Promise<TreeDrive> {
  if (!Number.isSafeInteger(entries) || entries < 0 || entries > recorded.appended.length) {
    throw new ScenarioError(`the recorded drive appended ${recorded.appended.length} entries, not ${entries}`);
  }
  const appended = recorded.appended.slice(0, entries);
  const runs = journalsAfter(recorded.runs, appended);
  const tree = new Tree(scenario, options.tool ?? fixtureTool, runs, appended, recorded.replies.copy());
  return tree.drive("resume");
}

function journalsAfter(
  runs: ReadonlyMap<string, readonly string[]>,
  appended: readonly string[],
): Map<string, string[]> {
  const lengths = new Map<string, number>();
  for (const runId of appended) {
    lengths.set(runId, (lengths.get(runId) ?? 0) + 1);
  }
  return new Map([...lengths].map(([runId, length]) => [runId, journalOf(runs, runId).slice(0, length)]));
}

function journalOf(runs: ReadonlyMap<string, readonly string[]>, runId: string): readonly string[] {
  const journal = runs.get(runId);
  if (journal === undefined) {
    throw new ShapeError(`run ${runId} is not in the store`);
  }
  return journal;
}

type Begin = "start" | "resume";
type Follow = "resume" | "close";

class Crash extends Error {}

type TreeNode = {
  readonly run: NativeRun;
  readonly runId: string;
  readonly agent: string;
  readonly approvals: JsonObject[];
  handoff: Opened | undefined;
};

type Opened = { readonly node: TreeNode; readonly output: Output };

type Outcome = {
  readonly node: TreeNode;
  readonly output: Output;
  readonly chain: readonly string[];
  readonly spent: JsonObject | undefined;
};

type Pending = readonly [holder: string, callId: string];

class Tree {
  readonly #scenario: Scenario;
  readonly #tool: Tool;
  readonly #rootStart: JsonObject;
  readonly #rootId: string;
  readonly #runs: Map<string, string[]>;
  readonly #appended: string[];
  readonly #replies: Replies;
  readonly #inputs = new Map<string, number>();
  readonly #crashPoints: Map<string, number>;
  readonly #decided = new Set<string>();
  readonly #invocations = new Map<string, string[]>();
  #crashes = 0;
  #close: Close | undefined;
  #peakChildrenInFlight = 0;

  constructor(scenario: Scenario, tool: Tool, runs: Map<string, string[]>, appended: string[], replies: Replies) {
    this.#scenario = scenario;
    this.#tool = tool;
    this.#rootStart =
      scenario.agentFile === undefined ? scenario.start : startFromFile(scenario.start, scenario.agentFile);
    this.#rootId = asString(this.#rootStart.run_id, "start.run_id");
    this.#runs = runs;
    this.#appended = appended;
    this.#replies = replies;
    this.#crashPoints = new Map(scenario.crashAfterEntries);
    this.#close = scenario.close;
  }

  async drive(first: Begin): Promise<TreeDrive> {
    let begin = first;
    for (;;) {
      try {
        return this.#finish(await this.#settleTree(begin));
      } catch (stop) {
        if (!(stop instanceof Crash)) {
          throw stop;
        }
        begin = "resume";
      }
    }
  }

  #finish(outcome: Outcome): TreeDrive {
    return {
      outcome: {
        journal: [...journalOf(this.#runs, outcome.node.runId)],
        invocations: this.#invocations,
        status: outcome.output.status,
        deltas: [],
      },
      runs: this.#runs,
      appended: this.#appended,
      replies: this.#replies,
      peakChildrenInFlight: this.#peakChildrenInFlight,
      crashes: this.#crashes,
    };
  }

  async #settleTree(begin: Begin): Promise<Outcome> {
    let outcome =
      begin === "start"
        ? await this.#throughHandoffs(this.#create(this.#rootId, this.#rootStart), "resume")
        : await this.#resumeTree();
    while (outcome.output.status === SUSPENDED) {
      const pending = this.#decidable(outcome.node.runId, outcome.node.approvals, outcome.output.result);
      if (pending !== undefined) {
        outcome = await this.#approveStillRequested(pending);
      } else if (this.#close !== undefined) {
        const close = this.#close;
        this.#close = undefined;
        const output = this.#submit(outcome.node, closeInput(close));
        outcome = await this.#throughHandoffs({ node: outcome.node, output }, "close");
      } else {
        break;
      }
    }
    return outcome;
  }

  async #resumeTree(): Promise<Outcome> {
    const pending = this.#decidableAfterReplay();
    if (pending !== undefined) {
      const outcome = await this.#approve(pending);
      if (outcome !== undefined) {
        return outcome;
      }
    }
    return this.#throughHandoffs(this.#open(this.#rootId), "resume");
  }

  #decidableAfterReplay(): Pending | undefined {
    let opened = this.#open(this.#rootId);
    for (let hop = 0; hop <= MAX_HANDOFF_HOPS; hop += 1) {
      const target = handedOffTo(opened.output.result);
      if (target === undefined) {
        if (opened.output.status !== SUSPENDED) {
          return undefined;
        }
        const requests = opened.output.effects.filter((effect) => effect.type === APPROVAL_REQUEST);
        return this.#decidable(opened.node.runId, requests, opened.output.result);
      }
      opened = this.#openTarget(opened.node.runId, opened.output.result, target, "resume");
    }
    throw new ShapeError(`run ${this.#rootId} hands off beyond ${MAX_HANDOFF_HOPS} hops`);
  }

  #decidable(runId: string, requests: readonly JsonObject[], result: JsonObject | undefined): Pending | undefined {
    const pending: Pending[] = [
      ...requests.map((request): Pending => [runId, asString(request.call_id, "approval_request.call_id")]),
      ...childApprovals(result).map(
        (approval): Pending => [
          asString(approval.run_id, "children[].approvals[].run_id"),
          asString(approval.call_id, "children[].approvals[].call_id"),
        ],
      ),
    ];
    return pending.find(
      ([holder, callId]) =>
        !this.#decided.has(JSON.stringify([holder, callId])) && this.#scenario.approvals.has(callId),
    );
  }

  async #approveStillRequested(pending: Pending): Promise<Outcome> {
    const outcome = await this.#approve(pending);
    if (outcome === undefined) {
      const [holder, callId] = pending;
      throw new ShapeError(`run ${holder} no longer requests the approval of call ${callId}`);
    }
    return outcome;
  }

  async #approve([holder, callId]: Pending): Promise<Outcome | undefined> {
    this.#decided.add(JSON.stringify([holder, callId]));
    const opened = this.#open(holder);
    const position = opened.output.effects.findIndex(
      (effect) => effect.type === APPROVAL_REQUEST && effect.call_id === callId,
    );
    const approval = this.#scenario.approvals.get(callId);
    const request = opened.output.effects[position];
    if (request === undefined || approval === undefined) {
      return undefined;
    }
    const decided = this.#submit(opened.node, approvalInput(seqOf(request, APPROVAL_REQUEST), approval));
    const effects = [...opened.output.effects.toSpliced(position, 1), ...decided.effects];
    const outcome = await this.#throughHandoffs({ node: opened.node, output: { ...decided, effects } }, "resume");
    if (holder === this.#rootId) {
      return outcome;
    }
    return this.#throughHandoffs(this.#open(this.#rootId), "resume");
  }

  async #throughHandoffs(opened: Opened, follow: Follow): Promise<Outcome> {
    let settled = await this.#settle(opened);
    const chain: string[] = [];
    const spent = [spentOf(settled.output.result)];
    for (
      let target = handedOffTo(settled.output.result);
      target !== undefined;
      target = handedOffTo(settled.output.result)
    ) {
      const node = settled.node;
      if (chain.length === MAX_HANDOFF_HOPS) {
        throw new ShapeError(`run ${node.runId} hands off beyond ${MAX_HANDOFF_HOPS} hops`);
      }
      const handed = node.handoff ?? this.#openTarget(node.runId, settled.output.result, target, follow);
      node.handoff = undefined;
      chain.push(target);
      settled = await this.#settle(handed);
      spent.push(spentOf(settled.output.result));
    }
    return { node: settled.node, output: settled.output, chain, spent: summedSpent(spent) };
  }

  #openTarget(source: string, sourceResult: JsonObject | undefined, target: string, follow: Follow): Opened {
    this.#checkLink(target, source, childEffect(sourceResult, target));
    const opened = this.#open(target);
    return follow === "resume" ? opened : this.#closing(opened);
  }

  async #settle(opened: Opened): Promise<Opened> {
    const node = opened.node;
    let output = opened.output;
    for (;;) {
      node.approvals.push(...output.effects.filter((effect) => effect.type === APPROVAL_REQUEST));
      const work = output.effects.filter((effect) => effect.type !== APPROVAL_REQUEST);
      if (work.length === 0) {
        if (!TERMINAL_STATUSES.includes(output.status)) {
          throw new ShapeError(`run ${node.runId} is ${output.status} and has no outstanding effect`);
        }
        return { node, output: { ...output, effects: [] } };
      }
      output = await this.#round(node, work, output.result);
    }
  }

  async #round(node: TreeNode, effects: readonly JsonObject[], result: JsonObject | undefined): Promise<Output> {
    const calls = effects.filter((effect) => effect.type === "tool_call").map(asPendingCall);
    const scripted = calls.map((call) =>
      call.memory === undefined ? scriptedOutcome(this.#scenario, call) : this.#memoryOutcome(call.memory, call),
    );
    recordInvocations(this.#invocations, calls);
    const outcomes = await Promise.all(calls.map((call, index) => toolOutcome(this.#tool, call, scripted[index])));
    const results = inResultOrder(this.#scenario.resultOrder, outcomes).values();
    const closing = closedChildren(effects);
    this.#peakChildrenInFlight = Math.max(this.#peakChildrenInFlight, childrenInFlight(effects, closing));
    const nextEffects: JsonObject[] = [];
    let status = "";
    let nextResult: JsonObject | undefined;
    for (const effect of effects) {
      const submitted = await this.#answer(node, effect, results, closing, result);
      if (submitted === undefined) {
        continue;
      }
      const output = this.#submit(node, submitted);
      for (const runId of closedChildren(output.effects)) {
        closing.add(runId);
      }
      nextEffects.push(...output.effects);
      status = output.status;
      nextResult = output.result;
    }
    return { effects: nextEffects, status, result: nextResult };
  }

  async #answer(
    node: TreeNode,
    effect: JsonObject,
    results: Iterator<ToolResult>,
    closing: ReadonlySet<string>,
    result: JsonObject | undefined,
  ): Promise<JsonObject | undefined> {
    const effectType = asString(effect.type, "effect.type");
    switch (effectType) {
      case "tool_call": {
        const next = results.next();
        if (next.done === true) {
          throw new ShapeError("tool_call effect has no tool result");
        }
        const [call, outcome] = next.value;
        return { type: "tool_result", effect: call.seq, ...outcome };
      }
      case "model_call":
        return this.#modelReply(node, effect);
      case "child_run":
        if (closing.has(asString(effect.run_id, "child_run.run_id"))) {
          return undefined;
        }
        return this.#child(node, effect);
      case "close_child":
        return this.#closeChild(node.runId, effect, result);
      default:
        throw new ShapeError(`unknown effect type ${effectType}`);
    }
  }

  async #child(parent: TreeNode, effect: JsonObject): Promise<JsonObject> {
    const seq = seqOf(effect, "child_run");
    const runId = asString(effect.run_id, "child_run.run_id");
    let opened: Opened;
    if (this.#runs.has(runId)) {
      this.#checkLink(runId, parent.runId, seq);
      opened = this.#open(runId);
    } else {
      opened = this.#create(runId, asObject(effect.start, "child_run.start"));
    }
    if (asString(effect.mode, "child_run.mode") === HANDOFF) {
      parent.handoff = opened;
      return { type: "child_created", effect: seq };
    }
    return childResult(seq, await this.#throughHandoffs(opened, "resume"));
  }

  async #closeChild(parent: string, effect: JsonObject, result: JsonObject | undefined): Promise<JsonObject> {
    const runId = asString(effect.run_id, "close_child.run_id");
    const seq = childEffect(result, runId);
    if (!this.#runs.has(runId)) {
      return neverStartedClosed(seq);
    }
    this.#checkLink(runId, parent, seq);
    const opened = this.#closing(this.#open(runId));
    return childResult(seq, await this.#throughHandoffs(opened, "close"));
  }

  #closing(opened: Opened): Opened {
    if (opened.output.status === COMPLETED || opened.output.status === STOPPED) {
      return opened;
    }
    return { node: opened.node, output: this.#submit(opened.node, closeInput({ actor: undefined })) };
  }

  #create(runId: string, start: JsonObject): Opened {
    const node = treeNode(runId, startedName(start));
    return { node, output: this.#submit(node, withSession(start, this.#scenario.session)) };
  }

  #open(runId: string): Opened {
    const node = treeNode(runId, startedName(this.#started(runId)));
    const resume = { type: "resume", v: JOURNAL_VERSION_2, journal: [...journalOf(this.#runs, runId)] };
    return { node, output: this.#submit(node, withSession(resume, this.#scenario.session)) };
  }

  #started(runId: string): JsonObject {
    const first = this.#runs.get(runId)?.[0];
    if (first === undefined) {
      throw new ShapeError(`run ${runId} is not in the store`);
    }
    return parseObject(first, `run ${runId} first entry`);
  }

  #checkLink(runId: string, parent: string, effect: number): void {
    const lineage = this.#started(runId).lineage;
    if (isObject(lineage) && lineage.parent === parent && lineage.effect === effect) {
      return;
    }
    throw new ShapeError(`run ${runId} is not the child of ${parent} at effect ${effect}`);
  }

  #submit(node: TreeNode, input: JsonObject): Output {
    const inputs = (this.#inputs.get(node.runId) ?? 0) + 1;
    this.#inputs.set(node.runId, inputs);
    if (inputs > MAX_INPUTS_PER_RUN) {
      throw new ScenarioError(`run ${node.runId} needs more than ${MAX_INPUTS_PER_RUN} inputs`);
    }
    const { entries, output } = parseOutput(node.run.handle(JSON.stringify(input)));
    const journal = this.#runs.get(node.runId) ?? [];
    this.#runs.set(node.runId, journal);
    const before = journal.length;
    journal.push(...entries);
    this.#appended.push(...entries.map(() => node.runId));
    const crashAt = this.#crashPoints.get(node.runId);
    if (crashAt !== undefined && before < crashAt && crashAt <= journal.length) {
      this.#crashPoints.delete(node.runId);
      this.#crashes += 1;
      throw new Crash(`run ${node.runId} crashed after ${crashAt} entries`);
    }
    return output;
  }

  #modelReply(node: TreeNode, effect: JsonObject): JsonObject {
    const seq = seqOf(effect, "model_call");
    const ordinal = this.#modelCallsBefore(node.runId, seq);
    const index = this.#replies.index(node.runId, ordinal, node.agent);
    const entry = scenarioReplies(this.#scenario, node.agent)[index];
    if (entry === undefined) {
      throw new ScenarioError(`model reply ${index} of agent ${node.agent} is missing`);
    }
    for (const events of entry.streamBatches) {
      const streamed = this.#submit(node, { type: "model_stream", effect: seq, events });
      if (streamed.effects.length > 0) {
        throw new ShapeError(`model_stream for effect ${seq} emitted effects`);
      }
    }
    return { type: "model_result", effect: seq, ...entry.reply };
  }

  #modelCallsBefore(runId: string, seq: number): number {
    return journalOf(this.#runs, runId)
      .map((line) => parseObject(line, "journal entry"))
      .filter((entry) => entry.type === "model_called" && seqOf(entry, "journal entry") < seq).length;
  }

  #memoryOutcome(memory: JsonObject, call: PendingCall): ToolOutcome {
    const op = asString(memory.op, "tool_call.memory.op");
    switch (op) {
      case "write":
        return { output: { ids: asArray(memory.ids, "tool_call.memory.ids") } };
      case "search": {
        const key = memoryKey(
          asString(this.#scenario.start.tenant, "start.tenant"),
          asString(memory.namespace, "tool_call.memory.namespace"),
          asString(call.arguments.query, "memory_search.query"),
        );
        return { output: { hits: this.#scenario.memoryHits.get(key) ?? [] } };
      }
      default:
        throw new ShapeError(`unknown memory op ${op}`);
    }
  }
}

function treeNode(runId: string, agent: string): TreeNode {
  return { run: new Run(), runId, agent, approvals: [], handoff: undefined };
}

function closedChildren(effects: readonly JsonObject[]): Set<string> {
  return new Set(
    effects
      .filter((effect) => effect.type === "close_child")
      .map((effect) => asString(effect.run_id, "close_child.run_id")),
  );
}

function childrenInFlight(effects: readonly JsonObject[], closing: ReadonlySet<string>): number {
  return effects.filter(
    (effect) => effect.type === "child_run" && !closing.has(asString(effect.run_id, "child_run.run_id")),
  ).length;
}

function startedName(start: JsonObject): string {
  const system = Object.hasOwn(start, "workflow") ? start.workflow : start.agent;
  return asString(asObject(system, "start system").name, "start system name");
}

function handedOffTo(result: JsonObject | undefined): string | undefined {
  if (result === undefined || !Object.hasOwn(result, "handed_off_to")) {
    return undefined;
  }
  const targets = result.handed_off_to;
  if (!Array.isArray(targets) || targets.length !== 1) {
    throw new ShapeError("handed_off_to must hold exactly one run id");
  }
  return asString(targets[0], "handed_off_to[0]");
}

function childrenOf(result: JsonObject | undefined): JsonObject[] {
  if (result === undefined || !Object.hasOwn(result, "children")) {
    return [];
  }
  return asArray(result.children, "result.children").map((child) => asObject(child, "result.children[]"));
}

function childEffect(result: JsonObject | undefined, runId: string): number {
  const child = childrenOf(result).find((candidate) => candidate.run_id === runId);
  if (child === undefined) {
    throw new ShapeError(`result.children does not list run ${runId}`);
  }
  return asCount(child.effect, "result.children[].effect");
}

function childApprovals(result: JsonObject | undefined): JsonObject[] {
  return childrenOf(result).flatMap((child) =>
    asArray(child.approvals, "result.children[].approvals").map((approval) =>
      asObject(approval, "result.children[].approvals[]"),
    ),
  );
}

function spentOf(result: JsonObject | undefined): JsonObject | undefined {
  if (result === undefined || !Object.hasOwn(result, "spent")) {
    return undefined;
  }
  return asObject(result.spent, "result.spent");
}

function childResult(seq: number, outcome: Outcome): JsonObject {
  const { node, output, chain, spent } = outcome;
  if (spent === undefined) {
    throw new ShapeError(`child run ${node.runId} reports no spent budget`);
  }
  const submitted: JsonObject = { type: "child_result", effect: seq, status: output.status, spent };
  const result = output.result ?? {};
  switch (output.status) {
    case COMPLETED:
      submitted.output = asString(result.output, "result.output");
      break;
    case STOPPED:
      submitted.code = asString(result.reason, "result.reason");
      break;
    case SUSPENDED:
      submitted.approvals = [
        ...node.approvals.map((request) => ({
          run_id: node.runId,
          call_id: asString(request.call_id, "approval_request.call_id"),
        })),
        ...childApprovals(output.result),
      ];
      break;
    default:
      throw new ShapeError(`child run ${node.runId} settled as ${output.status}`);
  }
  if (chain.length > 0 && output.status !== SUSPENDED) {
    submitted.handed_off_to = chain;
  }
  return submitted;
}

function neverStartedClosed(seq: number): JsonObject {
  const spent: JsonObject = Object.fromEntries(SPENT_COUNTERS.map((counter) => [counter, 0]));
  spent.tools = {};
  return { type: "child_result", effect: seq, status: STOPPED, code: CLOSED, spent };
}

function summedSpent(spent: readonly (JsonObject | undefined)[]): JsonObject | undefined {
  const present = spent.filter((counters) => counters !== undefined);
  if (present.length === 0) {
    return undefined;
  }
  const summed: JsonObject = Object.fromEntries(
    SPENT_COUNTERS.map((counter) => [
      counter,
      present.reduce((total, counters) => total + asCount(counters[counter], `spent.${counter}`), 0),
    ]),
  );
  const tools = new Map<string, number>();
  for (const counters of present) {
    for (const [tool, calls] of Object.entries(asObject(counters.tools, "spent.tools"))) {
      tools.set(tool, (tools.get(tool) ?? 0) + asCount(calls, `spent.tools.${tool}`));
    }
  }
  summed.tools = Object.fromEntries(tools);
  return summed;
}

function startInput(scenario: Scenario): JsonObject {
  const start = { ...scenario.start };
  if (scenario.agentFile !== undefined) {
    start.agent = agentFromFile(asObject(start.agent, "start.agent"), scenario.agentFile);
  }
  return withSession(start, scenario.session);
}

function withSession(input: JsonObject, session: JsonObject | undefined): JsonObject {
  return session === undefined ? input : { ...input, session };
}

function closeInput(close: Close): JsonObject {
  return close.actor === undefined ? { type: "close" } : { type: "close", actor: close.actor };
}

function asPendingCall(effect: JsonObject): PendingCall {
  return {
    seq: seqOf(effect, "tool_call"),
    callId: asString(effect.call_id, "tool_call.call_id"),
    tool: asString(effect.tool, "tool_call.tool"),
    arguments: asObject(effect.arguments, "tool_call.arguments"),
    key: asString(effect.key, "tool_call.key"),
    mcp: Object.hasOwn(effect, "mcp"),
    memory: Object.hasOwn(effect, "memory") ? asObject(effect.memory, "tool_call.memory") : undefined,
  };
}

function agentFromFile(hostAgent: JsonObject, agentFile: AgentFile): JsonObject {
  const catalog = new Catalog();
  catalog.addTools(hostAgent.tools);
  catalog.addServers(hostAgent);
  return agentDoc(catalog, loadAgentFile(agentFile, catalog));
}

export function startFromFile(codeStart: JsonObject, agentFile: AgentFile): JsonObject {
  const catalog = Catalog.ofSystem(codeStart);
  const loaded = loadAgentFile(agentFile, catalog);
  const start = Object.fromEntries(Object.entries(codeStart).filter(([key]) => !SYSTEM_KEYS.has(key)));
  const system =
    agentFile.workflow === undefined
      ? agentSystem(catalog, loaded)
      : workflowSystem(catalog, loaded, agentFile.workflow);
  return { ...start, ...system };
}

function agentSystem(catalog: Catalog, loaded: JsonObject): JsonObject {
  if (!Object.hasOwn(loaded, "name")) {
    throw new ScenarioError("agent_file defines no root agent");
  }
  const reached = reachable(fileAgents(loaded), edges(loaded));
  return { agent: agentDoc(catalog, loaded), ...systemAgents(catalog, reached) };
}

function workflowSystem(catalog: Catalog, loaded: JsonObject, name: string): JsonObject {
  const workflows = loaded.workflows;
  if (!isObject(workflows) || !Object.hasOwn(workflows, name)) {
    throw new ScenarioError(`agent_file defines no workflow ${name}`);
  }
  const workflow = asObject(workflows[name], `workflows.${name}`);
  const named = new StepNames();
  named.walk(asArray(workflow.steps, "steps"));
  const servers = names(workflow, "mcp_servers");
  const hostTools = catalog.hostToolNames();
  const tools: JsonObject[] = [];
  for (const tool of named.tools) {
    if (hostTools.includes(tool) && !tools.some((known) => known.name === tool)) {
      tools.push(catalog.hostTool(tool));
    }
  }
  tools.push(...catalog.mcpTools(servers));
  const definition: JsonObject = {
    ...Object.fromEntries(Object.entries(workflow).filter(([key]) => key !== "mcp_servers")),
    name,
  };
  const system: JsonObject = { workflow: definition, tools };
  if (servers.length > 0) {
    system.mcp_servers = servers;
  }
  return { ...system, ...systemAgents(catalog, reachable(fileAgents(loaded), named.agents)) };
}

function systemAgents(catalog: Catalog, reached: readonly JsonObject[]): JsonObject {
  if (reached.length === 0) {
    return {};
  }
  return {
    agents: Object.fromEntries(
      reached.map((entry) => [asString(entry.name, "agent_file agent name"), agentDoc(catalog, entry)]),
    ),
  };
}

function loadAgentFile(agentFile: AgentFile, catalog: Catalog): JsonObject {
  const input = {
    type: "load_agent_file",
    format: agentFile.format,
    text: agentFile.text,
    tools: catalog.hostToolNames(),
    mcp_servers: catalog.mcpServers,
    memories: catalog.memories,
  };
  const doc = parseObject(native.callJson(Buffer.from(JSON.stringify(input), "utf8")), "call doc");
  if (Object.hasOwn(doc, "error")) {
    throw asCoreError(doc.error, "call doc.error");
  }
  const ok = asObject(required(doc, "ok", "call doc"), "call doc.ok");
  return asObject(required(ok, "agent_file", "call doc.ok"), "call doc.ok.agent_file");
}

function fileAgents(loaded: JsonObject): Map<string, JsonObject> {
  const agents = new Map<string, JsonObject>();
  if (typeof loaded.name === "string") {
    agents.set(loaded.name, loaded);
  }
  for (const [name, entry] of Object.entries(asObject(loaded.agents ?? {}, "agent_file.agents"))) {
    agents.set(name, { ...asObject(entry, `agent_file.agents.${name}`), name });
  }
  return agents;
}

function edges(entry: JsonObject): string[] {
  const targets = asArray(entry.as_tools ?? [], "as_tools").map((asTool) =>
    asString(asObject(asTool, "as_tools[]").agent, "as_tools[].agent"),
  );
  return [...targets, ...names(entry, "handoffs")];
}

function reachable(agents: ReadonlyMap<string, JsonObject>, start: readonly string[]): JsonObject[] {
  const queue = [...start];
  const seen = new Set<string>();
  const reached: JsonObject[] = [];
  for (let next = queue.shift(); next !== undefined; next = queue.shift()) {
    if (seen.has(next)) {
      continue;
    }
    seen.add(next);
    const entry = agents.get(next);
    if (entry === undefined) {
      throw new ShapeError(`agent_file defines no agent ${next}`);
    }
    queue.push(...edges(entry));
    reached.push(entry);
  }
  return reached;
}

class StepNames {
  readonly tools: string[] = [];
  readonly agents: string[] = [];

  walk(steps: readonly unknown[]): void {
    for (const value of steps) {
      const step = asObject(value, "step");
      const kind = asString(step.kind, "step.kind");
      switch (kind) {
        case "tool":
          this.tools.push(asString(step.tool, "step.tool"));
          break;
        case "agent":
          this.agents.push(asString(step.agent, "step.agent"));
          break;
        case "parallel":
          this.walk(asArray(step.steps, "parallel.steps"));
          break;
        case "for_each":
          this.walk([step.step]);
          break;
        case "branch":
          for (const branchCase of asArray(step.cases, "branch.cases")) {
            this.walk(asArray(asObject(branchCase, "case").steps, "case.steps"));
          }
          if (Object.hasOwn(step, "default")) {
            this.walk(asArray(step.default, "branch.default"));
          }
          break;
        default:
          throw new ShapeError(`unknown step kind ${kind}`);
      }
    }
  }
}

function agentDoc(catalog: Catalog, entry: JsonObject): JsonObject {
  const agent: JsonObject = Object.fromEntries(
    AGENT_KEYS.filter((key) => Object.hasOwn(entry, key)).map((key) => [key, entry[key]]),
  );
  agent.instructions ??= SDK_DEFAULT_INSTRUCTIONS;
  agent.runtime = Object.fromEntries(
    RUNTIME_KEYS.filter((key) => Object.hasOwn(entry, key)).map((key) => [key, entry[key]]),
  );
  agent.tools = catalog.boundTools(entry);
  if (Object.hasOwn(agent, "as_tools")) {
    agent.as_tools = asArray(agent.as_tools, "as_tools").map((asTool) =>
      withAsToolDefaults(asObject(asTool, "as_tools[]")),
    );
  }
  if (Object.hasOwn(agent, "memory")) {
    agent.memory = { namespace: SDK_DEFAULT_MEMORY_NAMESPACE, ...asObject(agent.memory, "memory") };
  }
  return agent;
}

function withAsToolDefaults(asTool: JsonObject): JsonObject {
  const agent = asString(asTool.agent, "as_tools[].agent");
  return { name: agent, parameters: SDK_DEFAULT_AS_TOOL_PARAMETERS, ...asTool };
}

class Catalog {
  readonly tools: JsonObject[] = [];
  readonly mcpServers: string[] = [];
  readonly memories: string[] = [];

  static ofSystem(start: JsonObject): Catalog {
    const catalog = new Catalog();
    const members = [
      ...(Object.hasOwn(start, "agent") ? [start.agent] : []),
      ...Object.values(asObject(start.agents ?? {}, "start.agents")),
    ];
    for (const value of members) {
      const agent = asObject(value, "start agent");
      catalog.addTools(agent.tools);
      catalog.addServers(agent);
      if (Object.hasOwn(agent, "memory")) {
        catalog.addMemory(asString(asObject(agent.memory, "start agent memory").name, "memory.name"));
      }
    }
    if (Object.hasOwn(start, "tools")) {
      catalog.addTools(start.tools);
    }
    catalog.addServers(start);
    return catalog;
  }

  addTools(tools: unknown): void {
    for (const value of asArray(tools, "start tools")) {
      const tool = asObject(value, "start tools[]");
      if (!this.tools.some((known) => sameTool(known, tool))) {
        this.tools.push(tool);
      }
    }
  }

  addServers(owner: JsonObject): void {
    for (const server of names(owner, "mcp_servers")) {
      if (!this.mcpServers.includes(server)) {
        this.mcpServers.push(server);
      }
    }
  }

  addMemory(name: string): void {
    if (!this.memories.includes(name)) {
      this.memories.push(name);
    }
  }

  hostToolNames(): string[] {
    return this.tools
      .filter((tool) => !Object.hasOwn(tool, "mcp"))
      .map((tool) => asString(tool.name, "start tools[].name"));
  }

  hostTool(name: string): JsonObject {
    const tool = this.tools.find((candidate) => !Object.hasOwn(candidate, "mcp") && candidate.name === name);
    if (tool === undefined) {
      throw new ScenarioError(`start tools have no ${name}`);
    }
    return tool;
  }

  mcpTools(servers: readonly string[]): JsonObject[] {
    return this.tools.filter((tool) => {
      const server = mcpServer(tool);
      return server !== undefined && servers.includes(server);
    });
  }

  boundTools(entry: JsonObject): JsonObject[] {
    return [...names(entry, "tools").map((name) => this.hostTool(name)), ...this.mcpTools(names(entry, "mcp_servers"))];
  }
}

function sameTool(known: JsonObject, tool: JsonObject): boolean {
  const knownMcp = Object.hasOwn(known, "mcp");
  const toolMcp = Object.hasOwn(tool, "mcp");
  if (knownMcp && toolMcp) {
    return isDeepStrictEqual(known.mcp, tool.mcp);
  }
  return !knownMcp && !toolMcp && known.name === tool.name;
}

function mcpServer(tool: JsonObject): string | undefined {
  const mcp = tool.mcp;
  if (!isObject(mcp)) {
    return undefined;
  }
  return typeof mcp.server === "string" ? mcp.server : undefined;
}

function names(entry: JsonObject, key: string): readonly string[] {
  return asArray(entry[key] ?? [], key).map((name) => asString(name, `${key}[]`));
}

function add(args: JsonObject): number {
  const { a, b } = args;
  if (typeof a !== "number" || typeof b !== "number" || !Number.isSafeInteger(a) || !Number.isSafeInteger(b)) {
    throw new ToolFailure("add: a and b must be integers");
  }
  return a + b;
}

function echo(args: JsonObject): JsonObject {
  if (typeof args.text !== "string") {
    throw new ToolFailure("echo: text must be a string");
  }
  return { text: args.text };
}

function failMessage(args: JsonObject): string {
  return typeof args.message === "string" ? args.message : "fail: message must be a string";
}

function streamedText(stream: unknown): string {
  return asArray(stream, "doc.ok.stream")
    .map((item, index) => {
      const fields = asObject(item, `doc.ok.stream[${index}]`);
      return fields.type === "text_delta" ? asString(fields.text, `doc.ok.stream[${index}].text`) : "";
    })
    .join("");
}

export function parseOutput(doc: string): { readonly entries: readonly string[]; readonly output: Output } {
  const parsed = parseObject(doc, "doc");
  if ("error" in parsed) {
    throw asCoreError(parsed.error, "doc.error");
  }
  const ok = asObject(required(parsed, "ok", "doc"), "doc.ok");
  const entries = asArray(required(ok, "entries", "doc.ok"), "doc.ok.entries").map((entry) =>
    asString(entry, "doc.ok.entries[]"),
  );
  const effects = asArray(required(ok, "effects", "doc.ok"), "doc.ok.effects").map((effect) =>
    asObject(effect, "doc.ok.effects[]"),
  );
  const delta = ok.stream === undefined ? undefined : streamedText(ok.stream);
  const result = ok.result === undefined || ok.result === null ? undefined : asObject(ok.result, "doc.ok.result");
  return { entries, output: { effects, status: asString(ok.status, "doc.ok.status"), delta, result } };
}

function asCoreError(value: unknown, at: string): CoreError {
  const error = asObject(value, at);
  return new CoreError(
    asString(error.kind, `${at}.kind`),
    asString(error.message, `${at}.message`),
    typeof error.seq === "number" ? error.seq : undefined,
  );
}

function asApproval(value: unknown, known: ReadonlySet<string>, at: string): Approval {
  const fields = asObject(value, at);
  onlyFields(fields, known, at);
  const approved = required(fields, "approved", at);
  if (typeof approved !== "boolean") {
    throw new ShapeError(`${at}.approved must be a boolean`);
  }
  return {
    approved,
    reason: fields.reason === undefined ? undefined : asString(fields.reason, `${at}.reason`),
    actor: fields.actor === undefined ? undefined : asString(fields.actor, `${at}.actor`),
  };
}

function asClose(value: unknown, at: string): Close {
  const fields = asObject(value, at);
  onlyFields(fields, CLOSE_FIELDS, at);
  return { actor: fields.actor === undefined ? undefined : asString(fields.actor, `${at}.actor`) };
}

function asToolOutcome(value: unknown, at: string): ToolOutcome {
  const fields = asObject(value, at);
  onlyFields(fields, TOOL_OUTPUT_FIELDS, at);
  if (Object.hasOwn(fields, "output") === Object.hasOwn(fields, "error")) {
    throw new ShapeError(`${at} needs exactly one of output and error`);
  }
  if (Object.hasOwn(fields, "output")) {
    return { output: fields.output };
  }
  return { error: { message: asString(fields.error, `${at}.error`) } };
}

function asAgentFile(value: unknown, shape: SuiteShape, at: string): AgentFile {
  const fields = asObject(value, at);
  onlyFields(fields, shape.agentFileFields, at);
  const format = asString(required(fields, "format", at), `${at}.format`);
  if (!AGENT_FILE_FORMATS.includes(format)) {
    throw new ShapeError(`${at}.format must be ${AGENT_FILE_FORMATS.join(" or ")}`);
  }
  const path = asString(required(fields, "path", at), `${at}.path`);
  const [directory, file, ...rest] = posix.normalize(path).split(posix.sep);
  if (directory !== AGENT_FILES_DIR || file === undefined || NOT_FILE_NAMES.has(file) || rest.length > 0) {
    throw new ShapeError(`${at}.path must be ${AGENT_FILES_DIR}/{file}`);
  }
  return {
    format,
    text: readFileSync(new URL(`${AGENT_FILES_DIR}/${file}`, shape.agentFilesDir), "utf8"),
    workflow: fields.workflow === undefined ? undefined : asString(fields.workflow, `${at}.workflow`),
  };
}

function asExpectation(value: unknown, at: string): Expectation {
  const fields = asObject(value, at);
  onlyFields(fields, EXPECT_FIELDS, at);
  return {
    status: COMPLETED,
    reason: undefined,
    output: asString(required(fields, "output", at), `${at}.output`),
    toolInvocations: asToolInvocations(fields, at),
  };
}

function asStatusExpectation(value: unknown, at: string): Expectation {
  const fields = asObject(value, at);
  onlyFields(fields, STATUS_EXPECT_FIELDS, at);
  const status = asString(required(fields, "status", at), `${at}.status`);
  if (!TERMINAL_STATUSES.includes(status)) {
    throw new ShapeError(`${at}.status must be one of ${TERMINAL_STATUSES.join(", ")}`);
  }
  if (status !== COMPLETED && Object.hasOwn(fields, "output")) {
    throw new ShapeError(`${at}.output only for completed runs`);
  }
  return {
    status,
    reason: Object.hasOwn(fields, "reason") ? asString(fields.reason, `${at}.reason`) : undefined,
    output: status === COMPLETED ? asString(required(fields, "output", at), `${at}.output`) : undefined,
    toolInvocations: asToolInvocations(fields, at),
  };
}

function asToolInvocations(fields: JsonObject, at: string): ReadonlyMap<string, number> {
  const invocations = asObject(required(fields, "tool_invocations", at), `${at}.tool_invocations`);
  return new Map(
    Object.entries(invocations).map(([callId, count]) => [callId, asCount(count, `${at}.tool_invocations.${callId}`)]),
  );
}

type ModelEntryParser = (entry: unknown, random: number, nowMs: number, at: string) => ModelEntry;

function hostModel(root: JsonObject, name: string, parseEntry: ModelEntryParser): readonly ModelEntry[] {
  return hostEntries(root, required(root, "model", name), name, `${name}.model`, parseEntry);
}

function hostEntries(
  root: JsonObject,
  entries: unknown,
  name: string,
  at: string,
  parseEntry: ModelEntryParser,
): readonly ModelEntry[] {
  const random = asBounded(required(root, "random", name), U32_MAX, `${name}.random`);
  const nowMs = asBounded(required(root, "now_ms", name), Number.MAX_SAFE_INTEGER, `${name}.now_ms`);
  return asArray(entries, at).map((entry, index) => parseEntry(entry, random, nowMs, `${at}[${index}]`));
}

function asProviderModelEntry(entry: unknown, random: number, nowMs: number, at: string): ModelEntry {
  const fields = asObject(entry, at);
  if (Object.hasOwn(fields, "http")) {
    onlyFields(fields, HTTP_REPLY_FIELDS, at);
    return { reply: { http: asHttp(fields.http, `${at}.http`), now_ms: nowMs, random }, streamBatches: [] };
  }
  if (Object.hasOwn(fields, "failure")) {
    onlyFields(fields, FAILURE_REPLY_FIELDS, at);
    return { reply: { failure: asString(fields.failure, `${at}.failure`), random }, streamBatches: [] };
  }
  return { reply: { response: fields }, streamBatches: [] };
}

function asStreamingModelEntry(entry: unknown, random: number, nowMs: number, at: string): ModelEntry {
  const fields = asObject(entry, at);
  if (!Object.hasOwn(fields, "stream")) {
    return asProviderModelEntry(fields, random, nowMs, at);
  }
  onlyFields(fields, STREAM_REPLY_FIELDS, at);
  const streamAt = `${at}.stream`;
  const stream = asObject(fields.stream, streamAt);
  onlyFields(stream, STREAM_FIELDS, streamAt);
  const batches = asArray(required(stream, "batches", streamAt), `${streamAt}.batches`);
  const streamEnd = {
    status: asCount(required(stream, "status", streamAt), `${streamAt}.status`),
    headers: asObject(required(stream, "headers", streamAt), `${streamAt}.headers`),
  };
  return {
    reply: { stream_end: streamEnd, now_ms: nowMs, random },
    streamBatches: batches.map((batch, index) => asStreamBatch(batch, `${streamAt}.batches[${index}]`)),
  };
}

function asStreamBatch(value: unknown, at: string): readonly unknown[] {
  const events = asArray(value, at);
  events.forEach((event, index) => {
    const eventAt = `${at}[${index}]`;
    const fields = asObject(event, eventAt);
    onlyFields(fields, STREAM_EVENT_FIELDS, eventAt);
    for (const key of [...STREAM_EVENT_FIELDS].sort()) {
      asString(required(fields, key, eventAt), `${eventAt}.${key}`);
    }
  });
  return events;
}

function asHttp(value: unknown, at: string): JsonObject {
  const fields = asObject(value, at);
  onlyFields(fields, HTTP_FIELDS, at);
  const status = asCount(required(fields, "status", at), `${at}.status`);
  const headers = asObject(required(fields, "headers", at), `${at}.headers`);
  if (Object.hasOwn(fields, "body") === Object.hasOwn(fields, "body_file")) {
    throw new ShapeError(`${at} needs exactly one of body and body_file`);
  }
  const body = Object.hasOwn(fields, "body")
    ? asString(fields.body, `${at}.body`)
    : providerFixture(asString(fields.body_file, `${at}.body_file`), at);
  return { status, headers, body };
}

function providerFixture(name: string, at: string): string {
  if (NOT_FILE_NAMES.has(name) || basename(name) !== name) {
    throw new ShapeError(`${at}.body_file must be a file name in ${PROVIDER_FIXTURES_DIR}`);
  }
  return readFileSync(join(PROVIDER_FIXTURES_DIR, name), "utf8");
}

export function parseObject(text: string, at: string): JsonObject {
  const value: unknown = JSON.parse(text);
  return asObject(value, at);
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function asObject(value: unknown, at: string): JsonObject {
  if (!isObject(value)) {
    throw new ShapeError(`${at} must be an object`);
  }
  return value;
}

export function asArray(value: unknown, at: string): readonly unknown[] {
  if (!Array.isArray(value)) {
    throw new ShapeError(`${at} must be an array`);
  }
  return value;
}

export function asString(value: unknown, at: string): string {
  if (typeof value !== "string") {
    throw new ShapeError(`${at} must be a string`);
  }
  return value;
}

function asCount(value: unknown, at: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new ShapeError(`${at} must be a count`);
  }
  return value;
}

function asBounded(value: unknown, maximum: number, at: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > maximum) {
    throw new ShapeError(`${at} must be an integer from 0 to ${maximum}`);
  }
  return value;
}

export function seqOf(fields: JsonObject, at: string): number {
  return asCount(fields.seq, `${at}.seq`);
}

function required(fields: JsonObject, key: string, at: string): unknown {
  if (!Object.hasOwn(fields, key)) {
    throw new ShapeError(`${at}.${key} is required`);
  }
  return fields[key];
}

function onlyFields(fields: JsonObject, known: ReadonlySet<string>, at: string): void {
  const unknownField = Object.keys(fields)
    .filter((key) => !known.has(key))
    .sort()
    .at(0);
  if (unknownField !== undefined) {
    throw new ShapeError(`${at}.${unknownField} is not a known field`);
  }
}
