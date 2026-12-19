import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { RunNotFound } from "../src/errors.ts";
import type { RunResult } from "../src/result.ts";
import { PostgresStore } from "../src/stores/postgres.ts";
import { CHILD_BUDGET_MS } from "./child-process.ts";
import { PARKED_SIGNAL } from "./crash-child.ts";
import {
  buildAgent,
  CANARY,
  eventDoc,
  LOOKUP_TOOL,
  SECRET_NAME,
  TENANT,
  USER_INPUT,
  type EventDoc,
} from "./e2e-child.ts";
import { FakeMcpHttp, textTool } from "./fake-mcp.ts";
import { governanceFixture, startFakeProvider, type FakeProvider, type FakeReply } from "./fake-provider.ts";
import { STORE_TABLES, createTestDatabase, needsPostgres } from "./pg.ts";
import { logCapture, spanCapture, spanText } from "./telemetry.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const CHILD_ENTRY = fileURLToPath(new URL("./e2e-child.ts", import.meta.url));
const RUN_ID = "e2e-order-7";
const OTHER_TENANT = "b";
const ACTOR = "ops-1";
const FALLBACK_MODEL = "claude-haiku-4-5";
const GEMINI_PATH_PREFIX = "/v1beta/models/gemini-3.5-flash:";
const LOOKUP_CALL_ID = "toolu_lookup";
const NOTES_CALL_ID = "toolu_notes";
const LOOKUP_ARGS = { q: "order 7" };
const LOOKUP_RESULT = `order 7 ships with key ${CANARY}`;
const STREAMED_TEXT_PIECES = ["Checking ", "order 7."];
const FINAL_OUTPUT = "Order 7 ships on Monday.";
const PLACEHOLDER = `[REDACTED:${SECRET_NAME}]`;
const RATE_LIMITED: FakeReply = { status: 429, body: governanceFixture("gemini-error-rate-limit.json") };

type Payload = Readonly<Record<string, unknown>>;

type Entry = { readonly type: string } & Payload;

type Reference = { readonly entries: readonly string[]; readonly events: EventDoc[]; readonly result: RunResult };

type OrderDesk = { readonly provider: FakeProvider; readonly mcp: FakeMcpHttp };

type Postgres = { readonly dsn: string; readonly pool: pg.Pool; readonly store: PostgresStore };

function anthropicEvents(payloads: readonly Payload[]): FakeReply {
  return { events: payloads.map((payload) => ({ event: String(payload.type), data: JSON.stringify(payload) })) };
}

function toolUseEvents(index: number, id: string, name: string, args: Payload): Payload[] {
  return [
    { type: "content_block_start", index, content_block: { type: "tool_use", id, name, input: {} } },
    { type: "content_block_delta", index, delta: { type: "input_json_delta", partial_json: JSON.stringify(args) } },
    { type: "content_block_stop", index },
  ];
}

function lookupAndNotesStream(): FakeReply {
  const message = {
    id: "msg_lookup",
    type: "message",
    role: "assistant",
    model: FALLBACK_MODEL,
    content: [],
    stop_reason: null,
    stop_sequence: null,
    usage: { input_tokens: 40, output_tokens: 1 },
  };
  return anthropicEvents([
    { type: "message_start", message },
    { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
    ...STREAMED_TEXT_PIECES.map((text) => ({
      type: "content_block_delta",
      index: 0,
      delta: { type: "text_delta", text },
    })),
    { type: "content_block_stop", index: 0 },
    ...toolUseEvents(1, LOOKUP_CALL_ID, `srv__${LOOKUP_TOOL}`, LOOKUP_ARGS),
    ...toolUseEvents(2, NOTES_CALL_ID, "notes", { text: "order 7" }),
    {
      type: "message_delta",
      delta: { stop_reason: "tool_use", stop_sequence: null },
      usage: { output_tokens: 30 },
    },
    { type: "message_stop" },
  ]);
}

function anthropicFinalText(): FakeReply {
  return {
    body: JSON.stringify({
      id: "msg_final",
      type: "message",
      role: "assistant",
      model: FALLBACK_MODEL,
      content: [{ type: "text", text: FINAL_OUTPUT }],
      stop_reason: "end_turn",
      stop_sequence: null,
      usage: { input_tokens: 60, output_tokens: 8 },
    }),
  };
}

async function orderDesk(t: TestContext): Promise<OrderDesk> {
  const provider = await startFakeProvider({ replies: [RATE_LIMITED, lookupAndNotesStream(), anthropicFinalText()] });
  const mcp = await FakeMcpHttp.start({ tools: [textTool(LOOKUP_TOOL)], texts: { [LOOKUP_TOOL]: LOOKUP_RESULT } });
  t.after(async () => {
    await provider.close();
    await mcp.close();
  });
  return { provider, mcp };
}

async function freshPostgres(t: TestContext): Promise<Postgres> {
  const database = await createTestDatabase();
  const pool = new pg.Pool({ connectionString: database.connectionString });
  t.after(async () => {
    await pool.end();
    await database.drop();
  });
  const store = new PostgresStore(pool);
  await store.createSchema();
  return { dsn: database.connectionString, pool, store };
}

async function storedEntries(store: PostgresStore): Promise<readonly string[]> {
  const journal = await store.load(TENANT, RUN_ID);
  assert.ok(journal !== undefined);
  return journal.entries;
}

async function uninterrupted(t: TestContext): Promise<Reference> {
  const { store } = await freshPostgres(t);
  const { provider, mcp } = await orderDesk(t);
  const agent = buildAgent(store, provider.url, mcp.url);
  try {
    const events: EventDoc[] = [];
    for await (const event of agent.stream(USER_INPUT, { runId: RUN_ID, tenant: TENANT })) {
      events.push(eventDoc(event));
    }
    const result = await agent.approve(RUN_ID, LOOKUP_CALL_ID, { tenant: TENANT, actor: ACTOR });
    return { entries: await storedEntries(store), events, result };
  } finally {
    await agent.close();
  }
}

async function killedAfterSuspension(t: TestContext, args: readonly string[]): Promise<void> {
  const child = spawn(process.execPath, [CHILD_ENTRY, ...args], { timeout: CHILD_BUDGET_MS, killSignal: "SIGKILL" });
  const closed = once(child, "close");
  t.after(async () => {
    child.kill("SIGKILL");
    await closed;
  });
  let stdout = "";
  let stderr = "";
  child.stderr.on("data", (chunk: Buffer) => {
    stderr += chunk.toString("utf8");
  });
  const parked = new Promise<boolean>((resolve) => {
    child.stdout.on("data", (chunk: Buffer) => {
      stdout += chunk.toString("utf8");
      if (stdout.split("\n").includes(PARKED_SIGNAL)) {
        resolve(true);
      }
    });
    child.once("close", () => resolve(false));
  });
  assert.ok(await parked, `the child never committed the approval suspension: ${stderr}`);
  child.kill("SIGKILL");
  await closed;
}

function lines(path: string): string[] {
  return readFileSync(path, "utf8")
    .split("\n")
    .filter((line) => line !== "");
}

function entriesOfType(entries: readonly string[], type: string): Entry[] {
  return entries.map((entry) => JSON.parse(entry) as Entry).filter((entry) => entry.type === type);
}

function repliedTexts(entries: readonly string[]): string[] {
  type Replied = { readonly response: { readonly content: readonly { readonly type: string; readonly text?: string }[] } };
  return entriesOfType(entries, "model_responded").map((entry) =>
    (entry as unknown as Replied).response.content
      .filter((block) => block.type === "text")
      .map((block) => block.text)
      .join(""),
  );
}

function withJoinedTextDeltas(events: readonly EventDoc[]): EventDoc[] {
  return events.reduce<EventDoc[]>((joined, event) => {
    const previous = joined.at(-1);
    if (event.type === "text_delta" && previous?.type === "text_delta") {
      return [...joined.slice(0, -1), { type: "text_delta", text: previous.text + event.text }];
    }
    return [...joined, event];
  }, []);
}

function textAfterLastRestart(events: readonly EventDoc[]): string {
  const start = events.findLastIndex((event) => event.type === "restart") + 1;
  return events
    .slice(start)
    .map((event) => (event.type === "text_delta" ? event.text : ""))
    .join("");
}

async function storedRows(pool: pg.Pool): Promise<string[]> {
  const rows = await Promise.all(
    STORE_TABLES.map((table) => pool.query<{ row: string }>(`SELECT t::text AS row FROM ${table} t`)),
  );
  return rows.flatMap((result) => result.rows.map(({ row }) => row));
}

test("e2e success criterion 8", needsPostgres, async (t) => {
  const reference = await uninterrupted(t);
  const { dsn, pool, store } = await freshPostgres(t);
  const { provider, mcp } = await orderDesk(t);
  const scratch = temporaryDirectory(t);
  const [eventsPath, spansPath, logsPath] = ["events", "spans", "logs"].map((sink) => join(scratch, `${sink}.jsonl`));
  const capture = spanCapture();
  const logs = logCapture(t);

  await killedAfterSuspension(t, [
    "--dsn",
    dsn,
    "--provider-url",
    provider.url,
    "--mcp-url",
    mcp.url,
    "--run-id",
    RUN_ID,
    "--events",
    eventsPath,
    "--spans",
    spansPath,
    "--logs",
    logsPath,
  ]);
  const agent = buildAgent(store, provider.url, mcp.url, capture.tracer);
  let otherTenant: unknown;
  let result: RunResult;
  try {
    otherTenant = await agent
      .approve(RUN_ID, LOOKUP_CALL_ID, { tenant: OTHER_TENANT, actor: ACTOR })
      .then(() => undefined, (error: unknown) => error);
    result = await agent.approve(RUN_ID, LOOKUP_CALL_ID, { tenant: TENANT, actor: ACTOR });
  } finally {
    await agent.close();
  }
  const entries = await storedEntries(store);

  const events = lines(eventsPath).map((line) => JSON.parse(line) as EventDoc);
  const lookupCalls = mcp.records.filter((record) => record.method === "tools/call");
  const geminiRequests = provider.requests.filter((request) => request.path.startsWith(GEMINI_PATH_PREFIX));
  const sinks: Record<string, string[]> = {
    store: await storedRows(pool),
    spans: [...lines(spansPath), ...capture.spans().map(spanText)],
    logs: [...lines(logsPath), ...logs.map((message) => JSON.stringify(message))],
    output: [String(result.output)],
    deltas: events.map((event) => JSON.stringify(event)),
    errors: [String(otherTenant)],
    providerBodies: provider.requests.map((request) => request.body),
  };
  const [rateLimited] = entriesOfType(entries, "model_failed");
  const [returned] = entriesOfType(entries, "tool_returned");
  assert.ok(otherTenant instanceof RunNotFound);
  assert.equal(result.status, "completed");
  assert.deepEqual(entries, reference.entries);
  assert.deepEqual([geminiRequests.length, rateLimited.status], [1, RATE_LIMITED.status]);
  assert.deepEqual(
    entriesOfType(entries, "tool_denied").map((entry) => entry.call_id),
    [NOTES_CALL_ID],
  );
  assert.deepEqual(
    lookupCalls.map((call) => call.params),
    [{ name: LOOKUP_TOOL, arguments: LOOKUP_ARGS }],
  );
  assert.equal(returned.output, LOOKUP_RESULT.replace(CANARY, PLACEHOLDER));
  assert.ok(Object.values(sinks).every((texts) => texts.length > 0));
  const hits = Object.entries(sinks).map(([sink, texts]) => [sink, texts.filter((text) => text.includes(CANARY)).length]);
  assert.deepEqual(Object.fromEntries(hits), Object.fromEntries(Object.keys(sinks).map((sink) => [sink, 0])));
  assert.deepEqual([textAfterLastRestart(events)], repliedTexts(entries).slice(0, 1));
  assert.deepEqual([result.output, reference.result.output], [FINAL_OUTPUT, FINAL_OUTPUT]);
});

test("e2e reference is deterministic", needsPostgres, async (t) => {
  const first = await uninterrupted(t);
  const second = await uninterrupted(t);

  assert.deepEqual(first.entries, second.entries);
  assert.deepEqual(withJoinedTextDeltas(first.events), withJoinedTextDeltas(second.events));
});
