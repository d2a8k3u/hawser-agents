import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import type { Tracer } from "@opentelemetry/api";
import pg from "pg";

import { Agent, type AgentTool, type Permissions } from "../src/agent.ts";
import { RunNotFound } from "../src/errors.ts";
import { Memory, type MemoryPort } from "../src/memory.ts";
import type { Providers } from "../src/providers.ts";
import type { RunResult } from "../src/result.ts";
import { InMemoryStore } from "../src/stores/in-memory.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { SqliteStore } from "../src/stores/sqlite.ts";
import { openJournalDatabase } from "../src/stores/sqlite-journal.ts";
import type { Journal, Store, StoreOptions } from "../src/stores/store.ts";
import { tool, type Tool } from "../src/tool.ts";
import { Workflow, agentStep, forEach, parallel, toolStep } from "../src/workflow.ts";
import { fake } from "./agent-helpers.ts";
import { Child, executions } from "./child-process.ts";
import { deterministicProviders } from "./crash-child.ts";
import { callsReply, constantEmbed, instructionsOf, textReply, toolResults, toolText } from "./e2e-composition-child.ts";
import type { FakeOptions, FakeReply, RecordedRequest, Script, ScriptCall } from "./fake-provider.ts";
import { ExactMemory } from "./memory-port.ts";
import { createTestDatabase, needsPostgres } from "./pg.ts";
import { canaryHits, logCapture, spanCapture, spanText } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";
import {
  APPROVAL_CALL_ID,
  CHILD_INSTRUCTIONS,
  DONE_TEXT,
  GATED_SIGNAL,
  PARENT_INSTRUCTIONS,
  TREE_PROVIDERS,
  postgresMemory,
  treeOf,
} from "./tree-crash-child.ts";

const TENANT_A = "a";
const TENANT_B = "b";
const ABSENT_RUN = "absent-run";
const MODEL = "gpt-5.5";
const INPUT = "Go";
const ROOT_INSTRUCTIONS = "You are the root.";
const GRANDCHILD_INSTRUCTIONS = "You are the grandchild.";
const DEEP_INSTRUCTIONS = "You are too deep.";
const BLOCKED_INSTRUCTIONS = "You are blocked.";
const CLOSER_INSTRUCTIONS = "You close.";
const WORKER_INSTRUCTIONS = "You work.";
const REPORTER_INSTRUCTIONS = "You report.";
const CHILD_DONE = "child done";
const CAP_OF_TWO = 2;
const CAP_OF_THREE = 3;
const RACING_TREES = 2;
const ROOT_CREATE = 0;
const POLL_INTERVAL_MS = 5;
const PARK_BUDGET_MS = 30_000;
const PROCESS_BUDGET_MS = 60_000;
const SECRET_NAME = "vault";
const CANARY = "cnry-tree-5d81c2e7";
const PLACEHOLDER = `[REDACTED:${SECRET_NAME}]`;
const REVEAL_CALL_ID = "call_reveal";
const TENANT_ATTRIBUTE = "hawser_agents.tenant";
const ERASE_CHUNK = 1_000;
const REMEMBERING_RUNS = 2;
const OTHER_RUN = "other-run";
const MEMORY_NAME = "notes";
const USAGE = { input_tokens: 10, output_tokens: 5 };
const TREE_ENTRY = fileURLToPath(new URL("./tree-crash-child.ts", import.meta.url));
const OPEN_RUN_ROWS = "SELECT count(*) AS n FROM hawser_agents_runs WHERE NOT closed";
const OPEN_RUN_SLOTS = "SELECT coalesce(max(open_runs), 0) AS n FROM hawser_agents_tenants";
const RUN_IDS = "SELECT run_id FROM hawser_agents_runs";
const MEMORY_RUN_IDS = "SELECT id, run_id FROM hawser_agents_memory ORDER BY id";
const STORE_ROWS = ["hawser_agents_runs", "hawser_agents_entries", "hawser_agents_tenants"].map(
  (table) => `SELECT * FROM ${table} ORDER BY 1, 2`,
);

type Tree = Agent | Workflow;

type Durable = {
  readonly spec: string;
  readonly store: Store;
  query(sql: string): Promise<Record<string, unknown>[]>;
};

type DurableOptions = StoreOptions & { readonly vector?: boolean };

function openSqlite(t: TestContext, options: StoreOptions): Durable {
  const path = join(temporaryDirectory(t), "journal.db");
  const store = new SqliteStore(path, options);
  t.after(() => store.close());
  return {
    spec: `sqlite:${path}`,
    store,
    query: async (sql) => {
      const inspector = openJournalDatabase(path);
      try {
        return inspector.prepare(sql).all() as Record<string, unknown>[];
      } finally {
        inspector.close();
      }
    },
  };
}

async function openPostgres(t: TestContext, { vector = false, ...options }: DurableOptions): Promise<Durable & { readonly pool: pg.Pool }> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  if (vector) {
    await pool.query("CREATE EXTENSION vector");
  }
  const store = new PostgresStore(pool, options);
  await store.createSchema();
  return {
    spec: `postgres:${database.connectionString}`,
    store,
    pool,
    query: async (sql) => (await pool.query(sql)).rows as Record<string, unknown>[],
  };
}

const DURABLE = [
  { name: "sqlite", options: {}, open: async (t: TestContext, options: StoreOptions) => openSqlite(t, options) },
  {
    name: "postgres",
    options: needsPostgres,
    open: (t: TestContext, options: StoreOptions) => openPostgres(t, options),
  },
] as const;

async function storedRows(durable: Durable): Promise<unknown[]> {
  return (await Promise.all(STORE_ROWS.map((sql) => durable.query(sql)))).flat();
}

async function storedRunIds(durable: Durable): Promise<string[]> {
  return (await durable.query(RUN_IDS)).map((row) => String(row.run_id)).sort();
}

function script(steps: readonly (readonly ScriptCall[])[], final: string): Script {
  return { steps, final, usage: USAGE };
}

function ask(name: string): ScriptCall {
  return { name, arguments: { input: INPUT } };
}

function namedAgent(
  name: string,
  instructions: string,
  providers: Providers,
  {
    tools = [],
    allow = [],
    ...options
  }: {
    readonly tools?: readonly (Tool | Agent)[];
    readonly allow?: readonly string[];
    readonly store?: Store;
    readonly memory?: Memory;
    readonly handoffs?: readonly Agent[];
    readonly secrets?: Readonly<Record<string, string>>;
    readonly tracer?: Tracer;
    readonly captureContent?: boolean;
  } = {},
): Agent {
  const permissions: Permissions | undefined =
    allow.length === 0 ? undefined : { allow: allow.map((toolName) => ({ tool: toolName })) };
  const wired: (Tool | AgentTool)[] = tools.map((member) =>
    member instanceof Agent ? member.asTool({ description: "Ask this agent" }) : member,
  );
  return new Agent({ name, model: MODEL, instructions, tools: wired, providers, permissions, ...options });
}

function entriesOf(journal: Journal | undefined): Record<string, unknown>[] {
  assert.ok(journal !== undefined);
  return journal.entries.map((entry) => JSON.parse(entry) as Record<string, unknown>);
}

function startedChildren(journal: Journal | undefined): string[] {
  return entriesOf(journal)
    .filter((entry) => entry.type === "child_started")
    .map((entry) => String(entry.run_id));
}

function requestsOf(requests: readonly RecordedRequest[], instructions: string): unknown[] {
  return requests.map((request) => JSON.parse(request.body) as unknown).filter((body) => instructionsOf(body) === instructions);
}

async function rejection(promise: Promise<unknown>): Promise<RunNotFound> {
  try {
    await promise;
  } catch (error) {
    assert.ok(error instanceof RunNotFound, String(error));
    assert.equal(error.constructor, RunNotFound);
    return error;
  }
  assert.fail("the lookup resolved");
}

const LOOKUPS: Readonly<Record<string, (tree: Tree, runId: string, tenant: string) => Promise<RunResult>>> = {
  get: (tree, runId, tenant) => tree.get(runId, { tenant }),
  resume: (tree, runId, tenant) => tree.resume(runId, { tenant }),
  approve: (tree, runId, tenant) => tree.approve(runId, APPROVAL_CALL_ID, { tenant }),
};

for (const durableKind of DURABLE) {
  test(`other tenant sees neither the root nor a child of a tree (${durableKind.name})`, durableKind.options, async (t) => {
    const durable = await durableKind.open(t, {});
    const provider = await fake(t, TREE_PROVIDERS.child_approval);
    const executionLog = join(temporaryDirectory(t), "executions");
    const tree = treeOf({ scenario: "child_approval", store: durable.store, providerUrl: provider.url, executionLog });
    const rootId = randomUUID();
    const suspended = await tree.run(INPUT, { runId: rootId, tenant: TENANT_A });
    const [child] = suspended.children;
    const rows = await storedRows(durable);

    const outcomes: Record<string, boolean> = {};
    for (const [target, runId] of [
      ["root", rootId],
      ["child", child.runId],
    ] as const) {
      for (const [name, lookup] of Object.entries(LOOKUPS)) {
        const foreign = await rejection(lookup(tree, runId, TENANT_B));
        const absent = await rejection(lookup(tree, ABSENT_RUN, TENANT_A));
        outcomes[`${target} ${name}`] = foreign.message.replaceAll(runId, ABSENT_RUN) === absent.message;
      }
    }

    assert.deepEqual(Object.values(outcomes), Array(2 * Object.keys(LOOKUPS).length).fill(true), JSON.stringify(outcomes));
    assert.deepEqual(await storedRows(durable), rows);
    assert.equal((await tree.get(child.runId, { tenant: TENANT_A })).status, "suspended");
    assert.deepEqual(executions(executionLog), []);
  });

  test(`tenant cap counts children and refuses the grandchild (${durableKind.name})`, durableKind.options, async (t) => {
    const durable = await durableKind.open(t, { tenantRunCap: CAP_OF_TWO });
    const provider = await fake(t, {
      scriptsByInstructions: {
        [ROOT_INSTRUCTIONS]: script([[ask("child")]], DONE_TEXT),
        [CHILD_INSTRUCTIONS]: script([[ask("grandchild")]], CHILD_DONE),
        [GRANDCHILD_INSTRUCTIONS]: script([], "grandchild done"),
      },
    });
    const providers = deterministicProviders(provider.url);
    const grandchild = namedAgent("grandchild", GRANDCHILD_INSTRUCTIONS, providers);
    const child = namedAgent("child", CHILD_INSTRUCTIONS, providers, { tools: [grandchild], allow: ["grandchild"] });
    const root = namedAgent("root", ROOT_INSTRUCTIONS, providers, { tools: [child], allow: ["child"], store: durable.store });
    const rootId = randomUUID();

    const result = await root.run(INPUT, { runId: rootId, tenant: TENANT_A });

    const [childRun] = result.children;
    const [grandchildId] = startedChildren(await durable.store.load(TENANT_A, childRun.runId));
    const childRequests = requestsOf(provider.requests, CHILD_INSTRUCTIONS);
    const storedIds = await storedRunIds(durable);
    assert.deepEqual([result.status, result.output, childRun.status], ["completed", DONE_TEXT, "completed"]);
    assert.deepEqual(JSON.parse(toolText(childRequests[1], "call_0_0")), { error: "tenant_run_cap" });
    assert.deepEqual(requestsOf(provider.requests, GRANDCHILD_INSTRUCTIONS), []);
    assert.ok(!storedIds.includes(grandchildId));
    assert.deepEqual(storedIds, [rootId, childRun.runId].sort());
  });

  test(`two processes racing trees never exceed the cap (${durableKind.name})`, durableKind.options, async (t) => {
    const durable = await durableKind.open(t, {});
    const provider = await fake(t, TREE_PROVIDERS.as_tool);
    const directory = temporaryDirectory(t);
    const workers = Array.from(
      { length: RACING_TREES },
      (_, index) =>
        new Child(t, TREE_ENTRY, [
          "--scenario",
          "as_tool",
          "--action",
          "run",
          "--store",
          durable.spec,
          "--run-id",
          randomUUID(),
          "--provider-url",
          provider.url,
          "--execution-log",
          join(directory, `executions-${index}`),
          "--gate-write",
          String(ROOT_CREATE),
          "--tenant-run-cap",
          String(CAP_OF_TWO),
        ]),
    );
    const gated = await Promise.all(workers.map((worker) => withinBudget(worker.signalled(GATED_SIGNAL), PARK_BUDGET_MS)));
    assert.deepEqual(gated, [true, true]);

    const polled = [await openRunCounts(durable)];
    for (const worker of workers) {
      worker.release();
    }
    let finished = false;
    const allClosed = Promise.all(workers.map((worker) => worker.closed)).then(() => {
      finished = true;
    });
    const deadline = Date.now() + PROCESS_BUDGET_MS;
    while (!finished) {
      assert.ok(Date.now() < deadline, "a racing tree never finished");
      polled.push(await openRunCounts(durable));
      await sleep(POLL_INTERVAL_MS);
    }
    await allClosed;
    const outcomes = await Promise.all(workers.map((worker) => worker.outcome()));

    const firstChildCreateFindsBothRootsOpen = ["refused"];
    assert.deepEqual(polled[0], [CAP_OF_TWO, CAP_OF_TWO]);
    assert.equal(Math.max(...polled.flat()), CAP_OF_TWO);
    assert.deepEqual(
      outcomes.map((outcome) => [outcome.result?.status, outcome.result?.output]),
      Array(RACING_TREES).fill(["completed", DONE_TEXT]),
      JSON.stringify(outcomes),
    );
    assert.ok(
      outcomes.some(
        (outcome) =>
          JSON.stringify(outcome.result?.children.map((child) => child.status)) ===
          JSON.stringify(firstChildCreateFindsBothRootsOpen),
      ),
    );
    assert.deepEqual(await openRunCounts(durable), [0, 0]);
  });
}

async function withinBudget(signalled: Promise<boolean>, budgetMs: number): Promise<boolean> {
  const budget = AbortSignal.timeout(budgetMs);
  const timedOut = new Promise<boolean>((resolve) => budget.addEventListener("abort", () => resolve(false)));
  return Promise.race([signalled, timedOut]);
}

async function openRunCounts(durable: Durable): Promise<[number, number]> {
  const [rows] = await durable.query(OPEN_RUN_ROWS);
  const [slots] = await durable.query(OPEN_RUN_SLOTS);
  return [Number(rows.n), Number(slots.n)];
}

const reveal = tool({ name: "reveal", description: "Reveal the vault key", execute: async () => `vault key ${CANARY}` });
const forget = tool({ name: "forget", description: "Forget a text", execute: async ({ text }) => String(text) });

function canaryReply(request: unknown): FakeReply {
  const turn = toolResults(request);
  if (instructionsOf(request) === ROOT_INSTRUCTIONS) {
    return turn === 0
      ? callsReply(["call_child", "child", { input: INPUT }])
      : textReply(`The child said: ${toolText(request, "call_child")}`);
  }
  if (turn === 0) {
    return callsReply([REVEAL_CALL_ID, "reveal", {}]);
  }
  const seen = toolText(request, REVEAL_CALL_ID);
  if (turn === 1) {
    return callsReply(["call_write", "memory_write", { items: [{ text: seen }] }], ["call_forget", "forget", { text: seen }]);
  }
  return textReply(`I saw: ${seen}`);
}

test("session secret from a child tool reaches no sink", needsPostgres, async (t) => {
  const durable = await openPostgres(t, { vector: true });
  const provider = await fake(t, { respond: canaryReply });
  const providers = deterministicProviders(provider.url);
  const spans = spanCapture();
  const logs = logCapture(t);
  const port = await postgresMemory(durable.pool);
  const child = namedAgent("child", CHILD_INSTRUCTIONS, providers, {
    tools: [reveal, forget],
    allow: ["reveal", "memory_write"],
    memory: new Memory({ name: MEMORY_NAME, adapter: port, embed: constantEmbed }),
  });
  const root = namedAgent("root", ROOT_INSTRUCTIONS, providers, {
    tools: [child],
    allow: ["child"],
    store: durable.store,
    secrets: { [SECRET_NAME]: CANARY },
    tracer: spans.tracer,
    captureContent: true,
  });

  const result = await root.run(INPUT, { runId: randomUUID(), tenant: TENANT_A });

  const sinks = {
    journals: (await storedRows(durable)).map((row) => JSON.stringify(row)),
    memory: (await durable.query("SELECT * FROM hawser_agents_memory")).map((row) => JSON.stringify(row)),
    spans: spans.spans().map(spanText),
    logs: logs.map((message) => JSON.stringify(message)),
    providerBodies: provider.requests.map((request) => request.body),
  };
  assert.deepEqual([result.status, result.children[0].status], ["completed", "completed"]);
  assert.equal(result.output, `The child said: I saw: vault key ${PLACEHOLDER}`);
  assert.ok(Object.values(sinks).every((texts) => texts.length > 0), JSON.stringify(sinks));
  assert.deepEqual(canaryHits(CANARY, sinks), { journals: 0, memory: 0, spans: 0, logs: 0, providerBodies: 0 });
  assert.deepEqual(
    [sinks.journals, sinks.memory].map((texts) => texts.some((text) => text.includes(PLACEHOLDER))),
    [true, true],
  );
});

const sendReport = tool({
  name: "send_report",
  description: "Send a report",
  requiresApproval: true,
  execute: async ({ summary }) => `sent: ${String(summary)}`,
});
const getWeather = tool({
  name: "get_weather",
  description: "Weather in a city",
  execute: async ({ city }) => `18 celsius in ${String(city)}`,
});

test("every span of a tree and a workflow carries the tenant", async (t) => {
  const store = new InMemoryStore();
  const spans = spanCapture();
  const provider = await fake(t, {
    scriptsByInstructions: {
      ...TREE_PROVIDERS.child_approval.scriptsByInstructions,
      [REPORTER_INSTRUCTIONS]: script([], "12:00"),
    },
  } satisfies FakeOptions);
  const providers = deterministicProviders(provider.url);
  const child = namedAgent("child", CHILD_INSTRUCTIONS, providers, { tools: [sendReport] });
  const tree = new Agent({
    name: "parent",
    model: MODEL,
    instructions: PARENT_INSTRUCTIONS,
    tools: [child.asTool({ name: "ask_child", description: "Ask the child" })],
    permissions: { allow: [{ tool: "ask_child" }] },
    store,
    providers,
    tracer: spans.tracer,
  });
  const reporter = namedAgent("reporter", REPORTER_INSTRUCTIONS, providers);
  const workflow = new Workflow({
    name: "forecast",
    steps: [
      parallel("fan", [
        agentStep("ask", reporter, { input: "/input/cities/0/city" }),
        toolStep("weather", getWeather, { input: "/input/cities/0" }),
      ]),
      forEach("each", "/input/cities", toolStep("item", getWeather, { input: "/item" })),
    ],
    store,
    tracer: spans.tracer,
  });

  const results = [
    await tree.run(INPUT, { runId: "tree", tenant: TENANT_A }),
    await tree.approve("tree", APPROVAL_CALL_ID, { tenant: TENANT_A }),
    await workflow.run({ cities: [{ city: "Oslo" }, { city: "Bergen" }] }, { runId: "workflow", tenant: TENANT_A }),
  ];

  const finished = spans.spans();
  assert.deepEqual(
    results.map((result) => result.status),
    ["suspended", "completed", "completed"],
  );
  assert.deepEqual(new Set(finished.map((span) => span.name.split(" ")[0])), new Set(["invoke_agent", "invoke_workflow", "chat", "execute_tool"]));
  assert.deepEqual(
    finished.map((span) => span.attributes[TENANT_ATTRIBUTE]),
    finished.map(() => TENANT_A),
  );
});

type ErasableTree = { readonly root: Agent; readonly memory: Memory };

function asking(name: string): FakeReply {
  return callsReply([`call_${name}`, name, { input: INPUT }]);
}

const REMEMBER = callsReply(["call_write", "memory_write", { items: [{ text: "Ada likes tea" }] }]);
const ERASE_REPLIES: Readonly<Record<string, readonly FakeReply[]>> = {
  [ROOT_INSTRUCTIONS]: [asking("child"), asking("blocked"), callsReply(["call_close", "handoff__closer", {}])],
  [CHILD_INSTRUCTIONS]: [asking("grandchild"), textReply(CHILD_DONE)],
  [GRANDCHILD_INSTRUCTIONS]: [REMEMBER, asking("deep"), textReply("remembered")],
  [DEEP_INSTRUCTIONS]: [textReply("too deep")],
  [BLOCKED_INSTRUCTIONS]: [textReply("blocked")],
  [CLOSER_INSTRUCTIONS]: [asking("worker"), textReply(DONE_TEXT)],
  [WORKER_INSTRUCTIONS]: [REMEMBER, textReply("worked")],
};
const ERASE_PROVIDER: FakeOptions = {
  respond: (request) => ERASE_REPLIES[instructionsOf(request)][toolResults(request)],
};

function erasableTree(store: Store, providers: Providers, port: MemoryPort): ErasableTree {
  const memory = new Memory({ name: MEMORY_NAME, adapter: port, embed: constantEmbed });
  const deep = namedAgent("deep", DEEP_INSTRUCTIONS, providers);
  const grandchild = namedAgent("grandchild", GRANDCHILD_INSTRUCTIONS, providers, {
    tools: [deep],
    allow: ["memory_write", "deep"],
    memory,
  });
  const child = namedAgent("child", CHILD_INSTRUCTIONS, providers, { tools: [grandchild], allow: ["grandchild"] });
  const blocked = namedAgent("blocked", BLOCKED_INSTRUCTIONS, providers);
  const worker = namedAgent("worker", WORKER_INSTRUCTIONS, providers, { allow: ["memory_write"], memory });
  const closer = namedAgent("closer", CLOSER_INSTRUCTIONS, providers, { tools: [worker], allow: ["worker"] });
  const root = namedAgent("root", ROOT_INSTRUCTIONS, providers, {
    tools: [child, blocked],
    allow: ["child", "blocked", "handoff__closer"],
    store,
    handoffs: [closer],
  });
  return { root, memory };
}

async function rehearsedBlockedChild(rootId: string, providers: Providers): Promise<[string, Journal]> {
  const scratch = new InMemoryStore({ tenantRunCap: CAP_OF_THREE });
  const tree = erasableTree(scratch, providers, new ExactMemory());
  await tree.root.run(INPUT, { runId: rootId, tenant: TENANT_A });
  const blockedId = startedChildren(await scratch.load(TENANT_A, rootId))[1];
  const journal = await scratch.load(TENANT_A, blockedId);
  assert.ok(journal !== undefined);
  return [blockedId, journal];
}

type EraseState = { ids: readonly string[] };

type EraseStep = (tree: ErasableTree, rootId: string, state: EraseState) => Promise<void>;

const OWNED_BY_A = { tenant: TENANT_A };

const ERASE_STEPS: readonly EraseStep[] = [
  async (tree, rootId) => {
    await tree.root.closeRun(rootId, OWNED_BY_A);
  },
  async (tree, rootId, state) => {
    state.ids = await tree.root.treeRunIds(rootId, OWNED_BY_A);
  },
  async (tree, _rootId, { ids }) => {
    for (let start = 0; start < ids.length; start += ERASE_CHUNK) {
      await tree.memory.delete({ tenant: TENANT_A, runIds: ids.slice(start, start + ERASE_CHUNK) });
    }
  },
  (tree, rootId) => tree.root.deleteTree(rootId, OWNED_BY_A),
];

async function eraseTree(tree: ErasableTree, rootId: string, steps = ERASE_STEPS): Promise<readonly string[]> {
  const state: EraseState = { ids: [] };
  for (const step of steps) {
    await step(tree, rootId, state);
  }
  return state.ids;
}

type MemoryRunRow = readonly [id: string, runId: string | null];

async function memoryRows(durable: Durable): Promise<MemoryRunRow[]> {
  return (await durable.query(MEMORY_RUN_IDS)).map((row) => [String(row.id), row.run_id === null ? null : String(row.run_id)]);
}

function sortedRows(rows: readonly MemoryRunRow[]): MemoryRunRow[] {
  return [...rows].sort((left, right) => JSON.stringify(left).localeCompare(JSON.stringify(right)));
}

test("erase recipe removes the whole tree and keeps every other row", needsPostgres, async (t) => {
  const durable = await openPostgres(t, { vector: true, tenantRunCap: CAP_OF_THREE });
  const provider = await fake(t, ERASE_PROVIDER);
  const providers = deterministicProviders(provider.url);
  const rootId = randomUUID();
  const [blockedId, foreign] = await rehearsedBlockedChild(rootId, providers);
  const port = await postgresMemory(durable.pool);
  const tree = erasableTree(durable.store, providers, port);
  const { namespace } = tree.memory;
  await durable.store.create(TENANT_A, blockedId, foreign.entries, foreign.journalVersion, true, undefined);
  const kept = (id: string) => ({ id, text: `kept ${id}`, metadata: {}, vector: [1, 0, 0] });
  await port.write(TENANT_A, namespace, [kept("foreign")], { runId: blockedId });
  await port.write(TENANT_A, namespace, [kept("other")], { runId: OTHER_RUN });
  const appIds = await tree.memory.write([{ text: "app note" }], { tenant: TENANT_A });

  const result = await tree.root.run(INPUT, { runId: rootId, tenant: TENANT_A });
  const treeNames: string[] = [];
  for (const runId of await tree.root.treeRunIds(rootId, { tenant: TENANT_A })) {
    const [started] = entriesOf(await durable.store.load(TENANT_A, runId));
    treeNames.push(String((started.agent as { readonly name: string }).name));
  }
  const [childId] = startedChildren(await durable.store.load(TENANT_A, rootId));
  const [grandchildId] = startedChildren(await durable.store.load(TENANT_A, childId));
  const [refusedId] = startedChildren(await durable.store.load(TENANT_A, grandchildId));
  const before = await memoryRows(durable);
  const ids = await eraseTree(tree, rootId);
  const after = await memoryRows(durable);

  const keptRows: MemoryRunRow[] = [["foreign", blockedId], ["other", OTHER_RUN], ...appIds.map((id): MemoryRunRow => [id, null])];
  const treeRows = before.filter(([, runId]) => runId !== null && ids.includes(runId));
  assert.deepEqual([result.status, result.output], ["completed", DONE_TEXT]);
  assert.deepEqual(treeNames.toSorted(), ["child", "closer", "grandchild", "root", "worker"]);
  assert.equal(ids[0], rootId);
  assert.deepEqual([ids.includes(blockedId), ids.includes(refusedId)], [false, false]);
  assert.equal(treeRows.length, 2);
  assert.deepEqual(sortedRows(before), sortedRows([...keptRows, ...treeRows]));
  assert.deepEqual(sortedRows(after), sortedRows(keptRows));
  assert.deepEqual(await storedRunIds(durable), [blockedId]);
});

test("erase survives a crash between steps", async (t) => {
  const provider = await fake(t, ERASE_PROVIDER);
  const providers = deterministicProviders(provider.url);

  for (let crashAfter = 1; crashAfter < ERASE_STEPS.length; crashAfter += 1) {
    const tree = erasableTree(new InMemoryStore({ tenantRunCap: CAP_OF_THREE }), providers, new ExactMemory());
    const rootId = randomUUID();
    await tree.root.run(INPUT, { runId: rootId, tenant: TENANT_A });
    const factsBefore = await tree.memory.search(INPUT, OWNED_BY_A);

    await eraseTree(tree, rootId, ERASE_STEPS.slice(0, crashAfter));
    await eraseTree(tree, rootId);

    const facts = await tree.memory.search(INPUT, OWNED_BY_A);
    const rows = await tree.root.listRuns({ ...OWNED_BY_A, rootOnly: false });
    assert.equal(factsBefore.length, REMEMBERING_RUNS, `crash after step ${crashAfter}`);
    assert.deepEqual([facts.length, rows.runs.length], [0, 0], `crash after step ${crashAfter}`);
    await assert.rejects(eraseTree(tree, rootId), RunNotFound);
  }
});
