import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { setImmediate as nextTurn } from "node:timers/promises";

import { TracerProvider } from "@opentelemetry/sdk-trace";

import {
  Agent,
  AmbiguousApproval,
  ApprovalNotPending,
  ApprovalUnauthorized,
  InMemoryStore,
  RunCancelled,
  RunConflict,
  RunNotFound,
  Workflow,
  agentStep,
  tool,
  type AgentOptions,
  type ApprovalAttempt,
  type ApprovalAuthorizer,
  type RunResult,
} from "../src/index.ts";
import { DEFAULT_TENANT, type Journal, type Store } from "../src/stores/store.ts";
import type { FakeProvider, FakeReply } from "./fake-provider.ts";
import { fake, openaiAt, openaiReply } from "./agent-helpers.ts";
import { logCapture } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const ROOT = "root-run";
const MODEL = "gpt-5.5";
const TENANT = "acme";
const ACTOR = "actor-7f3c";
const GUARDED_ARGUMENTS = { id: 7 };
const ASK = openaiReply({ calls: [{ name: "ask_child", arguments: { input: "go" } }] });
const GUARDED = openaiReply({ calls: [{ name: "guarded", arguments: GUARDED_ARGUMENTS }] });
const HANDOFF = openaiReply({ calls: [{ name: "handoff__child", arguments: {} }] });
const DONE = openaiReply({ text: "done" });
const VERBS = ["approve", "deny"] as const;

type Fixture = { readonly store: Store; readonly server: FakeProvider; readonly ran: { count: number } };

type Options = Partial<AgentOptions>;

async function replying(t: TestContext, replies: readonly FakeReply[]): Promise<Fixture> {
  return { store: new InMemoryStore(), server: await fake(t, { replies }), ran: { count: 0 } };
}

function guardedTool(ran: { count: number }) {
  return tool({
    name: "guarded",
    description: "Needs a human",
    requiresApproval: true,
    execute: async () => {
      ran.count += 1;
      return "approved work";
    },
  });
}

function agent({ store, server }: Fixture, name: string, options: Options): Agent {
  return new Agent({ name, model: MODEL, store, providers: openaiAt(server.url), ...options });
}

function guardedAgent(fixture: Fixture, options: Options = {}, name = "child"): Agent {
  return agent(fixture, name, { tools: [guardedTool(fixture.ran)], ...options });
}

function asking(fixture: Fixture, options: Options = {}, childOptions: Options = {}): Agent {
  return agent(fixture, "parent", {
    tools: [guardedAgent(fixture, childOptions).asTool({ name: "ask_child", description: "d" })],
    permissions: { allow: [{ tool: "ask_child" }] },
    ...options,
  });
}

function handingOff(fixture: Fixture, options: Options = {}, childOptions: Options = {}): Agent {
  return agent(fixture, "parent", {
    handoffs: [guardedAgent(fixture, childOptions)],
    permissions: { allow: [{ tool: "handoff__child" }] },
    ...options,
  });
}

function untyped(authorizer: () => unknown): ApprovalAuthorizer {
  return authorizer as ApprovalAuthorizer;
}

async function treeRows(runs: Agent, store: Store): Promise<readonly (Journal | undefined)[]> {
  const runIds = await runs.treeRunIds(ROOT);
  return Promise.all(runIds.map((runId) => store.load(DEFAULT_TENANT, runId)));
}

type Unchanged = () => Promise<void>;

async function watchWrites(t: TestContext, runs: Agent, store: Store): Promise<Unchanged> {
  const before = await treeRows(runs, store);
  const claim = t.mock.method(store, "claim");
  const append = t.mock.method(store, "append");
  return async () => {
    assert.deepEqual(await treeRows(runs, store), before);
    assert.equal(claim.mock.callCount(), 0);
    assert.equal(append.mock.callCount(), 0);
  };
}

function childApproval(suspended: RunResult): { readonly runId: string; readonly callId: string } {
  assert.equal(suspended.status, "suspended");
  return suspended.children[0].approvals[0];
}

function ownCallId(suspended: RunResult): string {
  assert.equal(suspended.status, "suspended");
  return suspended.pendingApprovals[0].callId;
}

test("unauthorized decision writes nothing", async (t) => {
  const fixture = await replying(t, [ASK, GUARDED]);
  let answer: unknown;
  const parent = asking(fixture, { approvalAuthorizer: untyped(async () => answer) });
  const suspended = await parent.run("go", { runId: ROOT });
  const { callId } = childApproval(suspended);
  const unchanged = await watchWrites(t, parent, fixture.store);
  const logs = logCapture(t);

  for (const refusal of [false, "yes", 1, undefined]) {
    for (const verb of VERBS) {
      answer = refusal;
      logs.length = 0;

      await assert.rejects(parent[verb](ROOT, callId, { actor: ACTOR }), (error: unknown) => {
        assert.ok(error instanceof ApprovalUnauthorized, `${verb} after ${String(refusal)}: ${String(error)}`);
        assert.equal(error.name, "ApprovalUnauthorized");
        assert.deepEqual([error.runId, error.callId], [ROOT, callId]);
        assert.equal(error.message, `approval of call '${callId}' in run '${ROOT}' is not authorized`);
        return true;
      });

      assert.deepEqual(
        logs.filter(({ event }) => event === "approval_unauthorized"),
        [{ event: "approval_unauthorized", level: "warn", run_id: ROOT, call_id: callId }],
      );
      assert.ok(!JSON.stringify(logs).includes(ACTOR));
      await unchanged();
      assert.deepEqual(await parent.get(ROOT), suspended);
    }
  }
  assert.equal(fixture.ran.count, 0);
});

test("allowed decision proceeds after a refusal", async (t) => {
  const fixture = await replying(t, [GUARDED, DONE]);
  const answers = [false, true];
  const guarded = guardedAgent(fixture, { approvalAuthorizer: async () => answers.shift() === true });
  const callId = ownCallId(await guarded.run("go", { runId: ROOT }));
  await assert.rejects(guarded.approve(ROOT, callId), ApprovalUnauthorized);

  const approved = await guarded.approve(ROOT, callId);

  assert.equal(approved.status, "completed");
  assert.equal(fixture.ran.count, 1);
});

test("authorizer error propagates unchanged", async (t) => {
  const fixture = await replying(t, [GUARDED]);
  const outage = new Error("directory is down");
  const failures: Readonly<Record<string, () => unknown>> = {
    rejection: () => Promise.reject(outage),
    throw: () => {
      throw outage;
    },
  };
  let fail = failures.rejection;
  const guarded = guardedAgent(fixture, { approvalAuthorizer: untyped(() => fail()) });
  const callId = ownCallId(await guarded.run("go", { runId: ROOT }));
  const unchanged = await watchWrites(t, guarded, fixture.store);
  const logs = logCapture(t);

  for (const [name, failure] of Object.entries(failures)) {
    for (const signal of [undefined, new AbortController().signal]) {
      fail = failure;

      await assert.rejects(guarded.approve(ROOT, callId, { signal }), (error: unknown) => {
        assert.equal(error, outage, `${name}, signal ${signal !== undefined}`);
        return true;
      });

      await unchanged();
    }
  }
  assert.deepEqual(
    logs.filter(({ event }) => event === "approval_unauthorized"),
    [],
  );
  assert.equal(fixture.ran.count, 0);
});

for (const signal of [undefined, new AbortController().signal]) {
  test(`plain true from a synchronous authorizer allows: ${signal === undefined ? "no signal" : "signal"}`, async (t) => {
    const fixture = await replying(t, [GUARDED, DONE]);
    const guarded = guardedAgent(fixture, { approvalAuthorizer: untyped(() => true) });
    const callId = ownCallId(await guarded.run("go", { runId: ROOT }));

    const approved = await guarded.approve(ROOT, callId, { signal });

    assert.equal(approved.status, "completed");
    assert.equal(fixture.ran.count, 1);
  });
}

function openSpanCounter() {
  const open = new Set<string>();
  const provider = new TracerProvider({
    spanProcessors: [
      {
        onStart: (span) => {
          open.add(span.spanContext().spanId);
        },
        onEnd: (span) => {
          open.delete(span.spanContext().spanId);
        },
        forceFlush: async () => undefined,
        shutdown: async () => undefined,
      },
    ],
  });
  return { tracer: provider.getTracer("hawser-agents-test"), open };
}

test("aborted authorizer writes nothing", async (t) => {
  const fixture = await replying(t, [ASK, GUARDED]);
  const { tracer, open } = openSpanCounter();
  const asked = Promise.withResolvers<void>();
  const verdict = Promise.withResolvers<boolean>();
  const approvalAuthorizer: ApprovalAuthorizer = () => {
    asked.resolve();
    return verdict.promise;
  };
  const parent = asking(fixture, { approvalAuthorizer, tracer }, { tracer });
  const { callId } = childApproval(await parent.run("go", { runId: ROOT }));
  const unchanged = await watchWrites(t, parent, fixture.store);
  const unhandled: unknown[] = [];
  const onUnhandled = (error: unknown): void => {
    unhandled.push(error);
  };
  process.on("unhandledRejection", onUnhandled);
  t.after(() => process.off("unhandledRejection", onUnhandled));
  const reason = new Error("caller left");
  const cancelled = (error: unknown): boolean => {
    assert.ok(error instanceof RunCancelled, String(error));
    assert.equal(error.cause, reason);
    return true;
  };
  const caller = new AbortController();

  const waiting = parent.approve(ROOT, callId, { signal: caller.signal });
  await Promise.race([asked.promise, waiting]);
  caller.abort(reason);
  await assert.rejects(waiting, cancelled);
  await assert.rejects(parent.approve(ROOT, callId, { signal: AbortSignal.abort(reason) }), cancelled);
  verdict.reject(new Error("too late"));
  await nextTurn();

  await unchanged();
  assert.equal(open.size, 0);
  assert.deepEqual(unhandled, []);
  assert.equal(fixture.ran.count, 0);
});

type Decision = { readonly requestedRunId: string; readonly holderRunId: string; readonly callId: string };

type AttemptCase = {
  readonly replies: readonly FakeReply[];
  readonly tree: (fixture: Fixture, options: Options) => Agent;
  readonly decision: (suspended: RunResult) => Decision;
};

const ATTEMPTS: Readonly<Record<string, AttemptCase>> = {
  direct: {
    replies: [GUARDED],
    tree: guardedAgent,
    decision: (suspended) => ({ requestedRunId: ROOT, holderRunId: ROOT, callId: ownCallId(suspended) }),
  },
  "child via root id": {
    replies: [ASK, GUARDED],
    tree: asking,
    decision: (suspended) => {
      const { runId, callId } = childApproval(suspended);
      return { requestedRunId: ROOT, holderRunId: runId, callId };
    },
  },
  "child via child id": {
    replies: [ASK, GUARDED],
    tree: asking,
    decision: (suspended) => {
      const { runId, callId } = childApproval(suspended);
      return { requestedRunId: runId, holderRunId: runId, callId };
    },
  },
  "handoff target": {
    replies: [HANDOFF, GUARDED],
    tree: handingOff,
    decision: (suspended) => ({
      requestedRunId: ROOT,
      holderRunId: suspended.handedOffTo[0],
      callId: ownCallId(suspended),
    }),
  },
};

for (const [name, { replies, tree, decision }] of Object.entries(ATTEMPTS)) {
  test(`attempt describes the request: ${name}`, async (t) => {
    const fixture = await replying(t, replies);
    const seen: (readonly [ApprovalAttempt, AbortSignal | undefined])[] = [];
    const approvalAuthorizer: ApprovalAuthorizer = async (attempt, signal) => {
      seen.push([attempt, signal]);
      return false;
    };
    const runs = tree(fixture, { approvalAuthorizer });
    const suspended = await runs.run("go", { runId: ROOT, tenant: TENANT });
    const { requestedRunId, holderRunId, callId } = decision(suspended);
    const { signal } = new AbortController();

    await assert.rejects(
      runs.approve(requestedRunId, callId, { tenant: TENANT, actor: ACTOR, signal }),
      ApprovalUnauthorized,
    );
    await assert.rejects(runs.deny(requestedRunId, callId, { tenant: TENANT, reason: "no" }), ApprovalUnauthorized);

    const described = {
      tenant: TENANT,
      runId: requestedRunId,
      holderRunId,
      request: { callId, tool: "guarded", arguments: GUARDED_ARGUMENTS },
    };
    assert.deepEqual(
      seen.map(([attempt]) => attempt),
      [
        { ...described, approved: true, actor: ACTOR },
        { ...described, approved: false, actor: undefined },
      ],
    );
    assert.equal(seen[0][1], signal);
    assert.equal(seen[1][1], undefined);
  });
}

function sameIdCall(id: string): FakeReply {
  const reply = JSON.parse(GUARDED.body as string);
  reply.choices[0].message.tool_calls[0].id = id;
  return { body: JSON.stringify(reply) };
}

test("not pending and ambiguous calls never reach the authorizer", async (t) => {
  const ask = { name: "ask_child", arguments: { input: "go" } };
  const guardedInBoth = sameIdCall("call_same");
  const fixture = await replying(t, [openaiReply({ calls: [ask, ask] }), guardedInBoth, guardedInBoth]);
  const authorizer = t.mock.fn<ApprovalAuthorizer>(async () => true);
  const parent = asking(fixture, { approvalAuthorizer: authorizer });
  await parent.run("go", { runId: ROOT });

  await assert.rejects(parent.approve("missing-run", "call_same"), RunNotFound);
  await assert.rejects(parent.approve(ROOT, "call_unknown"), ApprovalNotPending);
  await assert.rejects(parent.deny(ROOT, "call_same"), AmbiguousApproval);

  assert.equal(authorizer.mock.callCount(), 0);
});

test("outer authorizer decides for the tree", async (t) => {
  const fixture = await replying(t, [ASK, GUARDED, DONE, DONE]);
  const outer = t.mock.fn<ApprovalAuthorizer>(async () => true);
  const nested = t.mock.fn<ApprovalAuthorizer>(async () => false);
  const parent = asking(fixture, { approvalAuthorizer: outer }, { approvalAuthorizer: nested });
  const { callId } = childApproval(await parent.run("go", { runId: ROOT }));

  const approved = await parent.approve(ROOT, callId);

  assert.equal(approved.status, "completed");
  assert.equal(outer.mock.callCount(), 1);
  assert.equal(nested.mock.callCount(), 0);
});

const REFUSING: ApprovalAuthorizer = async () => false;

test("nested authorizer needs an outer one", async (t) => {
  const fixture = await replying(t, [DONE]);
  const nested = { approvalAuthorizer: REFUSING };
  const compositions: Readonly<Record<string, () => unknown>> = {
    "as tool": () => asking(fixture, {}, nested),
    handoff: () => handingOff(fixture, {}, nested),
    "workflow step": () => new Workflow({ name: "parent", steps: [agentStep("ask", guardedAgent(fixture, nested))] }),
  };

  for (const [name, compose] of Object.entries(compositions)) {
    assert.throws(
      compose,
      {
        name: "TypeError",
        message:
          "agent 'child' has an approvalAuthorizer, so 'parent' needs one: approvals are decided on the outer object",
      },
      name,
    );
  }
});

const SYSTEM_FILE = {
  schema_version: 2,
  name: "desk",
  model: MODEL,
  tools: ["guarded"],
  agents: { clerk: { model: MODEL, instructions: "You file reports.", tools: ["guarded"] } },
  workflows: { flow: { steps: [{ kind: "agent", id: "file", agent: "clerk", input: "/input" }] } },
};

function systemFile(t: TestContext): string {
  const path = join(temporaryDirectory(t), "system.json");
  writeFileSync(path, JSON.stringify(SYSTEM_FILE));
  return path;
}

test("fromFile passes the authorizer", async (t) => {
  const { store, server, ran } = await replying(t, [GUARDED]);
  const path = systemFile(t);
  const options = { tools: [guardedTool(ran)], store, providers: openaiAt(server.url), approvalAuthorizer: REFUSING };
  const fromFile = Agent.fromFile(path, options);
  const flow = Workflow.fromFile(path, { ...options, workflow: "flow" });

  const own = ownCallId(await fromFile.run("go", { runId: "agent-run" }));
  const nested = childApproval(await flow.run("go", { runId: "workflow-run" })).callId;

  await assert.rejects(fromFile.approve("agent-run", own), ApprovalUnauthorized);
  await assert.rejects(flow.approve("workflow-run", nested), ApprovalUnauthorized);
  assert.equal(ran.count, 0);
});

test("approvalAuthorizer must be a function", async (t) => {
  const path = systemFile(t);
  const approvalAuthorizer = 42 as unknown as ApprovalAuthorizer;
  const tools = [guardedTool({ count: 0 })];
  const constructions: Readonly<Record<string, () => unknown>> = {
    Agent: () => new Agent({ name: "desk", model: MODEL, approvalAuthorizer }),
    Workflow: () => new Workflow({ name: "flow", steps: [], approvalAuthorizer }),
    "Agent.fromFile": () => Agent.fromFile(path, { tools, approvalAuthorizer }),
    "Workflow.fromFile": () => Workflow.fromFile(path, { tools, approvalAuthorizer, workflow: "flow" }),
  };

  for (const [name, construct] of Object.entries(constructions)) {
    assert.throws(construct, { name: "TypeError", message: "approvalAuthorizer must be a function" }, name);
  }
});

test("run changed while the authorizer waits conflicts", async (t) => {
  const fixture = await replying(t, [GUARDED, DONE]);
  const sibling = guardedAgent(fixture);
  const approvalAuthorizer: ApprovalAuthorizer = async ({ runId, request }) => {
    await sibling.approve(runId, request.callId);
    return true;
  };
  const guarded = guardedAgent(fixture, { approvalAuthorizer });
  const callId = ownCallId(await guarded.run("go", { runId: ROOT }));

  await assert.rejects(guarded.approve(ROOT, callId), RunConflict);

  assert.equal(fixture.ran.count, 1);
  assert.equal((await guarded.get(ROOT)).status, "completed");
});

async function approvalStoreCalls(t: TestContext, options: Options): Promise<Record<string, number>> {
  const fixture = await replying(t, [ASK, GUARDED, DONE, DONE]);
  const parent = asking(fixture, options);
  const { callId } = childApproval(await parent.run("go", { runId: ROOT }));
  const load = t.mock.method(fixture.store, "load");
  const claim = t.mock.method(fixture.store, "claim");
  const append = t.mock.method(fixture.store, "append");
  assert.equal((await parent.approve(ROOT, callId)).status, "completed");
  return { load: load.mock.callCount(), claim: claim.mock.callCount(), append: append.mock.callCount() };
}

test("authorizer adds no store call", async (t) => {
  const authorized = await approvalStoreCalls(t, { approvalAuthorizer: async () => true });

  assert.deepEqual(authorized, await approvalStoreCalls(t, {}));
  assert.ok(authorized.load > 0 && authorized.claim > 0 && authorized.append > 0);
});
