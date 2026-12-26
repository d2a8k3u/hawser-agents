import type { Context } from "@opentelemetry/api";

import { authorizeDecision, decide, requirePendingApproval, withActor, type ApprovalDecision } from "./approvals.ts";
import {
  CHILD_CONFLICT,
  isLinkedTo,
  startedAgentName,
  type ChildRuns,
  type PreparedChild,
  type ReadyChild,
} from "./child-runs.ts";
import {
  CoreRun,
  JOURNAL_V1,
  JOURNAL_V2,
  type ChildRunCall,
  type Doc,
  type JsonObject,
  type ProviderName,
  type StartNode,
} from "./core.ts";
import {
  announcedProviders,
  replayCore,
  requireCallTenant,
  requireTenant,
  resumeCore,
  startChildCore,
  startCore,
  submitDecision,
} from "./core-calls.ts";
import { closesRun, endsWithoutWrite, isCloseChild } from "./doc-state.ts";
import {
  AmbiguousApproval,
  ApprovalNotPending,
  CoreDefect,
  JournalError,
  RunCancelled,
  RunConflict,
  RunNotFound,
  TenantRunCap,
} from "./errors.ts";
import { journaledAgentName, requireJournaledWiring } from "./journal-reading.ts";
import type { Bearers, McpServers } from "./mcp.ts";
import type { RunEndpoints } from "./providers.ts";
import type { RunResult } from "./result.ts";
import { childStream, RunLoop, type Claimed, type RunControl } from "./run-loop.ts";
import {
  handedOff,
  pendingApproval,
  pendingApprovals,
  resultOf,
  runSnapshot,
  settled,
  type Settled,
} from "./run-result.ts";
import { StoreCalls } from "./store-calls.ts";
import {
  checkedPurgeBatch,
  DEFAULT_TENANT,
  purgeCutoffMs,
  runPage,
  runQuery,
  type Journal,
  type PurgeCursor,
  type RunPage,
  type RunQuery,
} from "./stores/store.ts";
import { RunTracing, type TracingSetup } from "./tracing.ts";
import type { SecretGroups, Tree } from "./tree.ts";
import {
  childScope,
  holdsMemory,
  isComposed,
  isWorkflow,
  requireMember,
  rootTree,
  treeScope,
  treeSession,
  type RunRoot,
  type RunSetup,
  type TreeScope,
  type TreeSession,
  type WiredNode,
  type WorkflowSetup,
  type Wiring,
} from "./tree-wiring.ts";

const ROOT_RUN = undefined;
const NO_SECRETS: SecretGroups = { user: {}, providers: {}, mcp: {} };
const TENANT_RUN_CAP = "tenant_run_cap";
const NO_ENDPOINTS: RunEndpoints = new Map();
const MAX_CHILD_DEPTH = 5;
const MAX_HANDOFF_HOPS = 8;
const MAX_ANCESTORS = MAX_CHILD_DEPTH + MAX_HANDOFF_HOPS;

export type RunRequest = {
  readonly tenant: string | undefined;
  readonly runId: string;
  readonly input: unknown;
  readonly memoryNamespace: string | undefined;
};

function loopOf(
  scope: TreeScope,
  node: WiredNode,
  tracing: RunTracing,
  core: CoreRun,
  claimed: Claimed,
  endpoints: RunEndpoints,
  control: RunControl,
): RunLoop {
  return new RunLoop(childRunsOf(scope), scope.store, node, tracing, core, claimed, endpoints, control);
}

function childRunsOf(scope: TreeScope): ChildRuns {
  return {
    prepare: (parentRunId, effect) => prepareChild(scope, parentRunId, effect),
    drive: (child, signal, parent) => driveChild(scope, child, signal, parent),
    close: (runId, journal, signal) => {
      const node = memberOfJournal(scope, runId, journal);
      return traced(node.setup.tracing, scope.tenant, runId, signal, (tracing) =>
        closeNode(scope, node, tracing, runId, journal, undefined, signal),
      );
    },
  };
}

async function traced<T>(
  setup: TracingSetup,
  tenant: string,
  runId: string,
  signal: AbortSignal | undefined,
  call: (tracing: RunTracing) => Promise<T>,
  parent?: Context,
): Promise<T> {
  requireTenant(tenant, runId);
  const tracing = new RunTracing(setup, tenant, runId, parent);
  try {
    signal?.throwIfAborted();
    return await call(tracing);
  } catch (error) {
    const failure = signal?.aborted ? new RunCancelled(runId, { cause: error }) : error;
    tracing.failed(failure);
    throw failure;
  } finally {
    tracing.end();
  }
}

function runNotFound(runId: string): RunNotFound {
  return new RunNotFound(`run ${runId} not found`);
}

async function loadRun(store: StoreCalls, tenant: string, runId: string): Promise<Journal> {
  const journal = await store.load(tenant, runId);
  if (journal === undefined) {
    throw runNotFound(runId);
  }
  return journal;
}

export async function startRun(setup: RunRoot, request: RunRequest, control: RunControl = {}): Promise<RunResult> {
  const tree = rootTree(setup);
  const tenant = request.tenant ?? (holdsMemory(tree) ? undefined : DEFAULT_TENANT);
  if (tenant === undefined) {
    return refuseTenantlessStart(tree, request);
  }
  return traced(setup.tracing, tenant, request.runId, control.signal, async (tracing) =>
    resultOf(await start(tree, tracing, tenant, request, control)),
  );
}

export function resumeRun(
  setup: RunRoot,
  tenant: string,
  runId: string,
  signal: AbortSignal | undefined,
): Promise<RunResult> {
  return traced(setup.tracing, tenant, runId, signal, async (tracing) =>
    resultOf(await resume(setup, tracing, tenant, runId, signal)),
  );
}

export function decideRun(
  setup: RunRoot,
  tenant: string,
  runId: string,
  decision: ApprovalDecision,
  signal: AbortSignal | undefined,
): Promise<RunResult> {
  return traced(setup.tracing, tenant, runId, signal, async (tracing) =>
    resultOf(await decideInTree(setup, tracing, tenant, runId, decision, signal)),
  );
}

export function readRun(setup: RunRoot, tenant: string, runId: string): Promise<RunResult> {
  return traced(setup.tracing, tenant, runId, undefined, (tracing) => read(setup, tracing, tenant, runId));
}

export function closeRun(
  setup: RunRoot,
  tenant: string,
  runId: string,
  actor: string | undefined,
  signal: AbortSignal | undefined,
): Promise<RunResult> {
  return traced(setup.tracing, tenant, runId, signal, (tracing) => close(setup, tracing, tenant, runId, actor, signal));
}

export async function treeRunIds(setup: RunRoot, tenant: string, runId: string): Promise<readonly string[]> {
  requireTenant(tenant, runId);
  const ids = await new StoreCalls(setup.store).runTree(tenant, runId);
  if (ids === undefined) {
    throw runNotFound(runId);
  }
  return Object.freeze([...ids]);
}

export async function listRuns(setup: RunRoot, tenant: string, request: RunQuery): Promise<RunPage> {
  requireCallTenant(tenant, "listRuns");
  const query = runQuery(request.state, request.rootOnly, request.after, request.limit);
  return runPage(await new StoreCalls(setup.store).listRuns(tenant, query), query.limit);
}

export async function deleteTree(setup: RunRoot, tenant: string, runId: string): Promise<void> {
  requireTenant(tenant, runId);
  if (!(await new StoreCalls(setup.store).deleteTree(tenant, runId))) {
    throw runNotFound(runId);
  }
}

export async function purgeRuns(
  setup: RunRoot,
  tenant: string,
  closedBefore: Date,
  batchSize: number,
  signal: AbortSignal | undefined,
): Promise<number> {
  requireCallTenant(tenant, "purgeRuns");
  const closedBeforeMs = purgeCutoffMs(closedBefore);
  const limit = checkedPurgeBatch(batchSize);
  const store = new StoreCalls(setup.store);
  let purged = 0;
  let after: PurgeCursor | undefined;
  do {
    signal?.throwIfAborted();
    const batch = await store.purgeBatch(tenant, closedBeforeMs, after, limit);
    purged += batch.deleted;
    after = batch.nextAfter;
  } while (after !== undefined);
  return purged;
}

type Started = {
  readonly core: CoreRun;
  readonly doc: Doc;
  readonly journalVersion: number;
  readonly sessioned: TreeSession;
};

function withMcpServerNames(agent: JsonObject, mcp: McpServers, mcpTools: readonly JsonObject[] = []): JsonObject {
  if (mcp.names.length === 0) {
    return agent;
  }
  const codeTools = agent.tools as readonly JsonObject[];
  return { ...agent, tools: [...codeTools, ...mcpTools], mcp_servers: mcp.names };
}

async function withMcpTools(agent: JsonObject, mcp: McpServers, bearers: Bearers): Promise<JsonObject> {
  return withMcpServerNames(agent, mcp, mcp.names.length === 0 ? [] : await mcp.toolDocs(bearers));
}

function workflowNode(
  { workflow, toolDocs, mcp }: WorkflowSetup,
  mcpTools: readonly JsonObject[],
): StartNode {
  return {
    workflow,
    tools: [...toolDocs, ...mcpTools],
    ...(mcp.names.length === 0 ? {} : { mcp_servers: mcp.names }),
  };
}

function journalVersionOf(root: RunRoot, members: readonly RunSetup[], memoryNamespace: string | undefined): number {
  const composed = memoryNamespace !== undefined || members.some(isComposed);
  return isWorkflow(root) || composed ? JOURNAL_V2 : JOURNAL_V1;
}

function startedCore(
  tree: Tree<RunSetup, RunRoot>,
  { runId, input, memoryNamespace }: RunRequest,
  tenant: string | undefined,
  listed: ReadonlyMap<string, JsonObject>,
  rootMcpTools: readonly JsonObject[],
  sessioned: TreeSession,
): Started {
  const agentDoc = (name: string): JsonObject => {
    const doc = listed.get(name);
    if (doc === undefined) {
      throw new CoreDefect(`agent tree lists no agent named ${name}`);
    }
    return doc;
  };
  const node = isWorkflow(tree.root) ? workflowNode(tree.root, rootMcpTools) : { agent: agentDoc(tree.root.name) };
  const journalVersion = journalVersionOf(tree.root, [...tree.members.values()], memoryNamespace);
  const core = new CoreRun();
  const doc = startCore(core, {
    v: journalVersion,
    run_id: runId,
    ...(tenant === undefined ? {} : { tenant }),
    ...node,
    ...(tree.reachable.length === 0
      ? {}
      : { agents: Object.fromEntries(tree.reachable.map((name) => [name, agentDoc(name)])) }),
    ...(memoryNamespace === undefined ? {} : { memory_namespace: memoryNamespace }),
    input,
    session: sessioned.session,
  });
  return { core, doc, journalVersion, sessioned };
}

async function startTree(
  tree: Tree<RunSetup, RunRoot>,
  request: RunRequest,
  tenant: string,
  control: RunControl,
): Promise<Started> {
  const sessioned = treeSession(tree, control.stream !== undefined);
  const { wired, root } = sessioned;
  const listed = new Map(
    await Promise.all(
      wired.map(async ({ setup, bearers }) => [setup.name, await withMcpTools(setup.agent, setup.mcp, bearers)] as const),
    ),
  );
  const rootMcpTools = isWorkflow(tree.root) ? await tree.root.mcp.toolDocs(root.bearers) : [];
  control.signal?.throwIfAborted();
  return startedCore(tree, request, tenant, listed, rootMcpTools, sessioned);
}

function refuseTenantlessStart(tree: Tree<RunSetup, RunRoot>, request: RunRequest): never {
  const wired = [...tree.members.values()].map((setup) => ({ setup, bearers: {} }));
  const sessioned: TreeSession = {
    session: { secrets: NO_SECRETS, stream: false, capture_content: tree.root.tracing.captureContent },
    root: { setup: tree.root, bearers: {} },
    wired,
  };
  const listed = new Map(wired.map(({ setup }) => [setup.name, withMcpServerNames(setup.agent, setup.mcp)] as const));
  startedCore(tree, request, undefined, listed, [], sessioned);
  throw new CoreDefect(`core started run ${request.runId} without a tenant`);
}

function nodeEndpoints(setup: RunRoot, names: readonly ProviderName[]): RunEndpoints {
  if (!isWorkflow(setup)) {
    return setup.providers.check(names);
  }
  if (names.length > 0) {
    throw new CoreDefect("core announced providers for a workflow run");
  }
  return NO_ENDPOINTS;
}

async function start(
  tree: Tree<RunSetup, RunRoot>,
  tracing: RunTracing,
  tenant: string,
  request: RunRequest,
  control: RunControl,
): Promise<Settled> {
  const setup = tree.root;
  const { runId } = request;
  const { core, doc, journalVersion, sessioned } = await startTree(tree, request, tenant, control);
  tracing.runStarted(doc.entries[0]);
  const endpoints = nodeEndpoints(setup, announcedProviders(doc));
  const store = new StoreCalls(setup.store);
  const epoch = await store.create(tenant, runId, doc.entries, journalVersion, closesRun(doc), ROOT_RUN);
  tracing.observe(doc.events);
  const claimed = { tenant, runId, journalVersion, epoch, entries: doc.entries };
  const scope = treeScope(tenant, sessioned, store, control.children);
  return loopOf(scope, sessioned.root, tracing, core, claimed, endpoints, control).drive(doc);
}

async function resume(
  setup: RunRoot,
  tracing: RunTracing,
  tenant: string,
  runId: string,
  signal: AbortSignal | undefined,
): Promise<Settled> {
  const store = new StoreCalls(setup.store);
  const journal = await loadRun(store, tenant, runId);
  const sessioned = treeSession(rootTree(setup), false);
  const scope = treeScope(tenant, sessioned, store);
  const node = requestedNode(scope, sessioned.root, runId, journal);
  return resumeNode(scope, node, tracing, runId, journal, undefined, { signal });
}

function requestedNode(scope: TreeScope, root: WiredNode, runId: string, journal: Journal): WiredNode {
  return journal.parent === undefined ? root : memberOfJournal(scope, runId, journal);
}

type Replayed = {
  readonly runId: string;
  readonly journal: Journal;
  readonly node: WiredNode;
  readonly core: CoreRun;
  readonly resumed: Doc;
};

function replayNode(scope: TreeScope, node: WiredNode, runId: string, journal: Journal): Replayed {
  requireJournaledWiring(runId, journal.entries, node.setup);
  const core = new CoreRun();
  return { runId, journal, node, core, resumed: resumeCore(core, runId, journal.entries, scope.session) };
}

function resumeNode(
  scope: TreeScope,
  node: WiredNode,
  tracing: RunTracing,
  runId: string,
  journal: Journal,
  decision: ApprovalDecision | undefined,
  control: RunControl,
): Promise<Settled> {
  return driveReplayed(scope, tracing, replayNode(scope, node, runId, journal), decision, control);
}

async function driveReplayed(
  scope: TreeScope,
  tracing: RunTracing,
  { runId, journal, node, core, resumed }: Replayed,
  decision: ApprovalDecision | undefined,
  control: RunControl,
): Promise<Settled> {
  tracing.runStarted(journal.entries[0]);
  if (decision === undefined && endsWithoutWrite(resumed)) {
    const own = settled(runId, resumed, pendingApprovals(resumed), journal.journalVersion);
    return followHandoff(scope, runId, resumed, own, control.signal);
  }
  const decided = decision === undefined ? undefined : decide(core, runId, resumed, decision);
  const endpoints = nodeEndpoints(node.setup, announcedProviders(resumed));
  control.signal?.throwIfAborted();
  const { tenant, store } = scope;
  const epoch = await store.claim(tenant, runId, journal.epoch, journal.entries.length);
  const claimed = { tenant, runId, journalVersion: journal.journalVersion, epoch, entries: journal.entries };
  return loopOf(scope, node, tracing, core, claimed, endpoints, control).resume(resumed, decided);
}

function handoffTarget(doc: Doc): string | undefined {
  return doc.result?.handed_off_to?.[0];
}

function requireHandoffLink(sourceId: string, source: Doc, targetId: string, target: Journal): void {
  const effect = source.result?.children?.find((child) => child.run_id === targetId)?.effect;
  if (effect === undefined || !isLinkedTo(target, { runId: sourceId, effect })) {
    throw new JournalError(`run ${targetId} is not the handoff target of run ${sourceId}`);
  }
}

async function followHandoff(
  scope: TreeScope,
  sourceId: string,
  doc: Doc,
  source: Settled,
  signal: AbortSignal | undefined,
): Promise<Settled> {
  const targetId = handoffTarget(doc);
  if (targetId === undefined) {
    return source;
  }
  const journal = await loadRun(scope.store, scope.tenant, targetId);
  requireHandoffLink(sourceId, doc, targetId, journal);
  const target: ReadyChild = { kind: "loaded", runId: targetId, node: memberOfJournal(scope, targetId, journal), journal };
  return handedOff(source, targetId, await driveChild(scope, target, signal));
}

function memberOfJournal(scope: TreeScope, runId: string, journal: Journal): WiredNode {
  return requireMember(scope.members, journaledAgentName(runId, journal.entries), runId);
}

async function decideInTree(
  setup: RunRoot,
  tracing: RunTracing,
  tenant: string,
  runId: string,
  decision: ApprovalDecision,
  signal: AbortSignal | undefined,
): Promise<Settled> {
  const store = new StoreCalls(setup.store);
  const journal = await loadRun(store, tenant, runId);
  const sessioned = treeSession(rootTree(setup), false);
  const scope = treeScope(tenant, sessioned, store);
  const requested = replayNode(scope, requestedNode(scope, sessioned.root, runId, journal), runId, journal);
  const holder = await approvalHolder(scope, requested, decision.callId);
  const { callId, approved, actor } = decision;
  const request = pendingApproval(requirePendingApproval(holder.runId, holder.resumed, callId));
  const attempt = { tenant, runId, holderRunId: holder.runId, request, approved, actor };
  await authorizeDecision(setup.approvalAuthorizer, attempt, signal);
  if (holder === requested) {
    const decidedHere = await driveReplayed(scope, tracing, holder, decision, { signal });
    if (journal.parent === undefined) {
      return decidedHere;
    }
  } else {
    await traced(holder.node.setup.tracing, tenant, holder.runId, signal, (holderTracing) =>
      driveReplayed(scope, holderTracing, holder, decision, { signal }),
    );
  }
  const top = await topmostRun(scope, runId, journal);
  if (top === runId) {
    return resume(setup, tracing, tenant, top, signal);
  }
  return traced(setup.tracing, tenant, top, signal, (topTracing) => resume(setup, topTracing, tenant, top, signal));
}

async function approvalHolder(scope: TreeScope, requested: Replayed, callId: string): Promise<Replayed> {
  const { runId, resumed } = requested;
  if (pendingApprovals(resumed).some((approval) => approval.callId === callId)) {
    return requested;
  }
  const targetId = handoffTarget(resumed);
  if (targetId !== undefined) {
    const target = await loadRun(scope.store, scope.tenant, targetId);
    requireHandoffLink(runId, resumed, targetId, target);
    return approvalHolder(scope, replayNode(scope, memberOfJournal(scope, targetId, target), targetId, target), callId);
  }
  const holders = (resumed.result?.children ?? []).flatMap(({ approvals }) =>
    approvals.filter((approval) => approval.call_id === callId).map((approval) => approval.run_id),
  );
  if (holders.length > 1) {
    throw new AmbiguousApproval(callId, holders);
  }
  const notPending = new ApprovalNotPending(`run ${runId} has no pending approval for call ${callId}`);
  if (holders.length === 0) {
    throw notPending;
  }
  const [holderId] = holders;
  const journal = await loadRun(scope.store, scope.tenant, holderId);
  if (!(await descendsFrom(scope, runId, journal))) {
    throw notPending;
  }
  return replayNode(scope, memberOfJournal(scope, holderId, journal), holderId, journal);
}

async function descendsFrom(scope: TreeScope, ancestorId: string, journal: Journal): Promise<boolean> {
  let { parent } = journal;
  for (let walked = 0; parent !== undefined && walked < MAX_ANCESTORS; walked += 1) {
    if (parent.runId === ancestorId) {
      return true;
    }
    parent = (await scope.store.load(scope.tenant, parent.runId))?.parent;
  }
  return false;
}

async function topmostRun(scope: TreeScope, runId: string, journal: Journal): Promise<string> {
  let top = runId;
  let { parent } = journal;
  for (let walked = 0; parent !== undefined; walked += 1) {
    if (walked === MAX_ANCESTORS) {
      throw new JournalError(`run ${runId} has more than ${MAX_ANCESTORS} ancestors`);
    }
    top = parent.runId;
    parent = (await loadRun(scope.store, scope.tenant, top)).parent;
  }
  return top;
}

async function prepareChild(scope: TreeScope, parentRunId: string, effect: ChildRunCall): Promise<PreparedChild> {
  const { run_id: runId, seq, start } = effect;
  const node = requireMember(scope.members, startedAgentName(start, runId), runId);
  const link = { runId: parentRunId, effect: seq };
  const core = new CoreRun();
  const doc = startChildCore(core, runId, start, scope.session);
  const endpoints = nodeEndpoints(node.setup, announcedProviders(doc));
  try {
    const epoch = await scope.store.create(scope.tenant, runId, doc.entries, JOURNAL_V2, closesRun(doc), link);
    return { kind: "started", runId, node, core, doc, endpoints, epoch };
  } catch (error) {
    if (error instanceof TenantRunCap) {
      return { kind: "refused", code: TENANT_RUN_CAP };
    }
    if (!(error instanceof RunConflict)) {
      throw error;
    }
  }
  const journal = await scope.store.load(scope.tenant, runId);
  if (journal === undefined || !isLinkedTo(journal, link)) {
    return { kind: "refused", code: CHILD_CONFLICT };
  }
  return { kind: "loaded", runId, node, journal };
}

function childControl({ children }: TreeScope, runId: string, signal: AbortSignal | undefined): RunControl {
  return children === undefined ? { signal } : { signal, stream: childStream(children, runId) };
}

function driveChild(
  parentScope: TreeScope,
  child: ReadyChild,
  signal: AbortSignal | undefined,
  parent?: Context,
): Promise<Settled> {
  const { runId, node } = child;
  const scope = childScope(parentScope, node.setup.name);
  const control = childControl(scope, runId, signal);
  return traced(
    node.setup.tracing,
    scope.tenant,
    runId,
    signal,
    (tracing) => {
      if (child.kind === "loaded") {
        return resumeNode(scope, node, tracing, runId, child.journal, undefined, control);
      }
      const { core, doc, endpoints, epoch } = child;
      tracing.runStarted(doc.entries[0]);
      tracing.observe(doc.events);
      const claimed = { tenant: scope.tenant, runId, journalVersion: JOURNAL_V2, epoch, entries: doc.entries };
      return loopOf(scope, node, tracing, core, claimed, endpoints, control).drive(doc);
    },
    parent,
  );
}

async function read(setup: RunRoot, tracing: RunTracing, tenant: string, runId: string): Promise<RunResult> {
  const store = new StoreCalls(setup.store);
  let journal = await loadRun(store, tenant, runId);
  const { members } = rootTree(setup);
  const requested: Wiring =
    journal.parent === undefined ? setup : requireMember(members, journaledAgentName(runId, journal.entries), runId);
  requireJournaledWiring(runId, journal.entries, requested);
  let replayed = replayCore(new CoreRun(), runId, journal.entries);
  tracing.runStarted(journal.entries[0]);
  const chain: string[] = [];
  let current = runId;
  for (let targetId = handoffTarget(replayed); targetId !== undefined; targetId = handoffTarget(replayed)) {
    if (chain.length === MAX_HANDOFF_HOPS) {
      throw new JournalError(`run ${runId} hands off more than ${MAX_HANDOFF_HOPS} times`);
    }
    journal = await loadRun(store, tenant, targetId);
    requireHandoffLink(current, replayed, targetId, journal);
    const member = requireMember(members, journaledAgentName(targetId, journal.entries), targetId);
    requireJournaledWiring(targetId, journal.entries, member);
    replayed = replayCore(new CoreRun(), targetId, journal.entries);
    chain.push(targetId);
    current = targetId;
  }
  const snapshot = runSnapshot(current, replayed, pendingApprovals(replayed), journal.journalVersion);
  return chain.length === 0 ? snapshot : Object.freeze({ ...snapshot, handedOffTo: Object.freeze(chain) });
}

async function close(
  setup: RunRoot,
  tracing: RunTracing,
  tenant: string,
  runId: string,
  actor: string | undefined,
  signal: AbortSignal | undefined,
): Promise<RunResult> {
  const store = new StoreCalls(setup.store);
  const journal = await loadRun(store, tenant, runId);
  const sessioned = treeSession(rootTree(setup), false);
  const scope = treeScope(tenant, sessioned, store);
  const node = requestedNode(scope, sessioned.root, runId, journal);
  return resultOf(await closeNode(scope, node, tracing, runId, journal, actor, signal));
}

async function closeNode(
  scope: TreeScope,
  node: WiredNode,
  tracing: RunTracing,
  runId: string,
  journal: Journal,
  actor: string | undefined,
  signal: AbortSignal | undefined,
): Promise<Settled> {
  const { core, resumed } = replayNode(scope, node, runId, journal);
  tracing.runStarted(journal.entries[0]);
  if (closesRun(resumed)) {
    return settled(runId, resumed, [], journal.journalVersion);
  }
  const alreadyClosing = resumed.effects.some(isCloseChild);
  const closed = alreadyClosing ? undefined : submitDecision(core, runId, withActor({ type: "close" }, actor));
  signal?.throwIfAborted();
  const { tenant, store } = scope;
  const epoch = await store.claim(tenant, runId, journal.epoch, journal.entries.length);
  const claimed = { tenant, runId, journalVersion: journal.journalVersion, epoch, entries: journal.entries };
  return loopOf(scope, node, tracing, core, claimed, NO_ENDPOINTS, { signal }).close(resumed, closed);
}
