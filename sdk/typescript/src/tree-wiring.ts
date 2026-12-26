import type { ApprovalAuthorizer } from "./approvals.ts";
import type { JsonObject, Session } from "./core.ts";
import { AgentMismatch } from "./errors.ts";
import type { Bearers, McpServers } from "./mcp.ts";
import type { Memory } from "./memory.ts";
import type { Providers } from "./providers.ts";
import type { StoreCalls } from "./store-calls.ts";
import type { Store } from "./stores/store.ts";
import type { ChildSink } from "./stream.ts";
import type { Tool } from "./tool.ts";
import type { TracingSetup } from "./tracing.ts";
import { agentTree, reached, stepTree, unionSecrets, type SecretGroups, type Tree } from "./tree.ts";

const COMPOSITION_KEYS = ["as_tools", "handoffs", "memory", "max_children", "max_hops"] as const;
const ROOT_PATH: readonly string[] = Object.freeze([]);

export type Wiring = {
  readonly name: string;
  readonly tools: ReadonlyMap<string, Tool>;
  readonly mcp: McpServers;
  readonly memory: Memory | undefined;
  readonly store: Store;
  readonly secrets: Readonly<Record<string, string>>;
  readonly toolTimeoutMs: number;
  readonly modelTimeoutsS: ReadonlyMap<string, number>;
  readonly tracing: TracingSetup;
  readonly approvalAuthorizer: ApprovalAuthorizer | undefined;
};

export type RunSetup = Wiring & {
  readonly agent: JsonObject;
  readonly providers: Providers;
  readonly edges: readonly RunSetup[];
  readonly targets: readonly string[];
};

export type WorkflowSetup = Wiring & {
  readonly workflow: JsonObject;
  readonly toolDocs: readonly JsonObject[];
  readonly steps: readonly RunSetup[];
};

export type RunRoot = RunSetup | WorkflowSetup;

export type WiredNode = { readonly setup: RunRoot; readonly bearers: Bearers };

type WiredAgent = WiredNode & { readonly setup: RunSetup };

export type TreeSession = { readonly session: Session; readonly root: WiredNode; readonly wired: readonly WiredAgent[] };

export type ChildStream = { readonly sink: ChildSink; readonly path: readonly string[] };

export type TreeScope = {
  readonly tenant: string;
  readonly store: StoreCalls;
  readonly session: Session;
  readonly members: ReadonlyMap<string, WiredNode>;
  readonly children: ChildStream | undefined;
};

export function requireAuthorizer(authorizer: ApprovalAuthorizer | undefined): ApprovalAuthorizer | undefined {
  if (authorizer !== undefined && typeof authorizer !== "function") {
    throw new TypeError("approvalAuthorizer must be a function");
  }
  return authorizer;
}

export function requireOuterAuthorizer(
  name: string,
  authorizer: ApprovalAuthorizer | undefined,
  nested: readonly RunSetup[],
): void {
  const authorized = nested.find((setup) => setup.approvalAuthorizer !== undefined);
  if (authorizer === undefined && authorized !== undefined) {
    throw new TypeError(
      `agent '${authorized.name}' has an approvalAuthorizer, so '${name}' needs one: approvals are decided on the outer object`,
    );
  }
}

export function isWorkflow(root: RunRoot): root is WorkflowSetup {
  return "workflow" in root;
}

export function rootTree(root: RunRoot): Tree<RunSetup, RunRoot> {
  return isWorkflow(root) ? stepTree(root, root.steps) : agentTree(root);
}

export async function closeServers(root: RunRoot): Promise<void> {
  const members = isWorkflow(root) ? reached(root.steps) : reached([root]);
  const servers = new Set([root.mcp, ...members.map((member) => member.mcp)]);
  await Promise.all([...servers].map((server) => server.close()));
}

function agentSecrets({ setup, bearers }: WiredAgent): SecretGroups {
  return { user: setup.secrets, providers: setup.providers.resolvedKeys(), mcp: bearers };
}

export function treeSession(tree: Tree<RunSetup, RunRoot>, streamed: boolean): TreeSession {
  const root = { setup: tree.root, bearers: tree.root.mcp.bearers() };
  const wired = [...tree.members.values()].map((setup) =>
    setup === tree.root ? { setup, bearers: root.bearers } : { setup, bearers: setup.mcp.bearers() },
  );
  const agentGroups = wired.map(agentSecrets);
  const groups = isWorkflow(tree.root)
    ? [...agentGroups, { user: tree.root.secrets, providers: {}, mcp: root.bearers }]
    : agentGroups;
  return {
    session: {
      secrets: unionSecrets(groups),
      stream: streamed,
      capture_content: tree.root.tracing.captureContent,
    },
    root,
    wired,
  };
}

export function treeScope(
  tenant: string,
  { session, wired }: TreeSession,
  store: StoreCalls,
  childSink?: ChildSink,
): TreeScope {
  return {
    tenant,
    store,
    session: { ...session, stream: childSink !== undefined },
    members: new Map(wired.map((member) => [member.setup.name, member])),
    children: childSink === undefined ? undefined : { sink: childSink, path: ROOT_PATH },
  };
}

export function childScope(scope: TreeScope, agentName: string): TreeScope {
  const { children } = scope;
  if (children === undefined) {
    return scope;
  }
  return { ...scope, children: { ...children, path: Object.freeze([...children.path, agentName]) } };
}

export function requireMember<T>(members: ReadonlyMap<string, T>, agentName: string, runId: string): T {
  const member = members.get(agentName);
  if (member === undefined) {
    throw new AgentMismatch(`run ${runId} runs agent ${agentName}, which this Agent's tree lacks`);
  }
  return member;
}

export function holdsMemory(tree: Tree<RunSetup, RunRoot>): boolean {
  return [...tree.members.values()].some((setup) => setup.agent.memory !== undefined);
}

export function isComposed(setup: RunSetup): boolean {
  return COMPOSITION_KEYS.some((key) => setup.agent[key] !== undefined);
}
