import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { mkdtempSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { loadavg, tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

import type { Tracer } from "@opentelemetry/api";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
  type ReadableSpan,
} from "@opentelemetry/sdk-trace-base";
import pg from "pg";

import { BUDGET_SCALE_VAR, INVALID_CONFIGURATION, OVER_BUDGET, PERCENT, budgetScale, p99 } from "./stats.ts";
import {
  Agent,
  AgentTool,
  InMemoryStore,
  McpHttp,
  PostgresMemory,
  PostgresStore,
  Providers,
  SqliteStore,
  Workflow,
  agentStep,
  forEach,
  parallel,
  tool,
  toolStep,
  type Budgets,
  type MemoryFilter,
  type MemoryRow,
  type Permissions,
  type ToolContext,
} from "./src/index.ts";
import { inTransaction } from "./src/stores/postgres.ts";
import { EXACT_SCAN_MAX_ITEMS } from "./src/stores/postgres-memory.ts";
import type { RunResult } from "./src/result.ts";
import {
  DEFAULT_PURGE_BATCH,
  DEFAULT_TENANT,
  type Journal,
  type RunCatalog,
  type Store,
} from "./src/stores/store.ts";
import type { Tool } from "./src/tool.ts";

export const MEASUREMENTS = [
  "append_latency",
  "append_throughput",
  "rate_limited_load",
  "suspended_rss",
  "resume",
  "entry_overhead",
  "tracing_overhead",
  "append_cost",
  "tenant_load",
  "streams",
  "mcp",
  "memory",
  "recall",
  "tree_load",
  "journal_growth",
  "tree_resume",
  "workflow_scheduling",
  "streams_beside_children",
  "purge",
] as const;
export const PG_DSN_VAR = "HAWSER_AGENTS_PG_DSN";
export const STAGGER_S = 1.5;

type Measurement = (typeof MEASUREMENTS)[number];
type Metrics = Record<string, number>;

const LANG = "ts";
const STEADY_LOAD_MEASUREMENTS: readonly Measurement[] = [
  "append_latency",
  "append_throughput",
  "entry_overhead",
  "append_cost",
];
const METRICS_BY_MEASUREMENT: Readonly<Record<Measurement, readonly string[]>> = {
  append_latency: ["pg_append_p99_ms", "sqlite_append_p99_ms"],
  append_throughput: ["pg_entries_per_s", "sqlite_entries_per_s"],
  rate_limited_load: ["load_runs_completed", "load_runs_suspended", "load_lost_or_duplicate"],
  suspended_rss: ["rss_kib_per_suspended_run"],
  resume: ["resume_1000_p99_ms"],
  entry_overhead: ["pg_bytes_per_entry_overhead", "sqlite_file_bytes"],
  tracing_overhead: ["tracing_step_p99_delta_ms"],
  append_cost: ["pg_append_p99_ms", "sqlite_append_p99_ms", "pg_bytes_per_entry_overhead"],
  tenant_load: ["tenant_runs_completed", "tenant_lost_or_duplicate", "cross_tenant_canary_hits"],
  streams: ["stream_first_delta_overhead_p99_ms", "stream_rss_kib_per_active", "stream_order_defects"],
  mcp: ["mcp_overhead_p99_ms", "mcp_max_in_flight", "mcp_hol_wait_ratio", "mcp_hol_busy_queued_min"],
  memory: [
    "mem_search_100k_p99_ms",
    "mem_write_10_p99_ms",
    "mem_exact_5k_p99_ms",
    "mem_fallback_1m_p99_ms",
    "mem_fallback_rate_1m",
    "mem_search_small_tenant_1m_p99_ms",
  ],
  recall: [
    "recall10_d10k",
    "recall10_d60k",
    "recall10_d100k",
    "recall10_d1m_filtered",
    "recall10_d1m_small_tenant",
    "recall5_d1m_small_tenant",
    "min_k_matching_pct",
  ],
  tree_load: ["complete_pct", "lost_entries", "duplicate_entries", "duplicate_child_effects", "child_effects", "canary_hits"],
  journal_growth: [
    "parent_bytes_per_child_10",
    "parent_bytes_per_child_1000",
    "short_child_entries",
    "long_child_entries",
    "bytes_per_entry_overhead",
  ],
  tree_resume: ["tree_resume_p99_ms", "tree_resume_entries", "tree_rss_kib_per_suspended_run"],
  workflow_scheduling: ["wf_step_p99_ms", "wf_in_flight_peak", "wf_runs_within_cap"],
  streams_beside_children: [
    "child_stream_first_delta_overhead_p99_ms",
    "child_stream_rss_kib_per_active",
    "child_stream_order_defects",
  ],
  purge: ["sqlite_purge_batch_ms", "sqlite_tree_delete_ms", "pg_purge_batch_ms"],
};

const CONCURRENT_RUNS = 1_000;
const APPEND_P99_BUDGET_MS = 20;
const MCP_BUSY_QUEUED_TARGET = 500;
const MEMORY_SEARCH_P99_BUDGET_MS = 50;
const MEMORY_WRITE_P99_BUDGET_MS = 30;
const RECALL_FLOOR = 0.95;
const PARENT_BYTES_PER_CHILD_BUDGET = 1_024;
const WORKFLOW_STEP_P99_BUDGET_MS = 1;
const WORKFLOW_CAP = 8;
const WORKFLOW_RUNS = 100;
const SQLITE_ERASE_BUDGET_MS = 1_000;
const PG_PURGE_BATCH_BUDGET_MS = 2_000;
const CEILINGS: Readonly<Record<string, number>> = {
  pg_append_p99_ms: APPEND_P99_BUDGET_MS,
  sqlite_append_p99_ms: APPEND_P99_BUDGET_MS,
  load_lost_or_duplicate: 0,
  rss_kib_per_suspended_run: 64,
  resume_1000_p99_ms: 100,
  pg_bytes_per_entry_overhead: 512,
  tracing_step_p99_delta_ms: 0.5,
  tenant_lost_or_duplicate: 0,
  cross_tenant_canary_hits: 0,
  stream_first_delta_overhead_p99_ms: 5,
  stream_rss_kib_per_active: 256,
  stream_order_defects: 0,
  mcp_overhead_p99_ms: 5,
  mcp_max_in_flight: 16,
  mcp_hol_wait_ratio: 2,
  mem_search_100k_p99_ms: MEMORY_SEARCH_P99_BUDGET_MS,
  mem_write_10_p99_ms: MEMORY_WRITE_P99_BUDGET_MS,
  mem_exact_5k_p99_ms: MEMORY_SEARCH_P99_BUDGET_MS,
  mem_search_small_tenant_1m_p99_ms: MEMORY_SEARCH_P99_BUDGET_MS,
  lost_entries: 0,
  duplicate_entries: 0,
  duplicate_child_effects: 0,
  canary_hits: 0,
  parent_bytes_per_child_10: PARENT_BYTES_PER_CHILD_BUDGET,
  parent_bytes_per_child_1000: PARENT_BYTES_PER_CHILD_BUDGET,
  bytes_per_entry_overhead: 512,
  tree_resume_p99_ms: 100,
  tree_rss_kib_per_suspended_run: 64,
  wf_step_p99_ms: WORKFLOW_STEP_P99_BUDGET_MS,
  wf_in_flight_peak: WORKFLOW_CAP,
  child_stream_first_delta_overhead_p99_ms: 5,
  child_stream_rss_kib_per_active: 256,
  child_stream_order_defects: 0,
  sqlite_purge_batch_ms: SQLITE_ERASE_BUDGET_MS,
  sqlite_tree_delete_ms: SQLITE_ERASE_BUDGET_MS,
  pg_purge_batch_ms: PG_PURGE_BATCH_BUDGET_MS,
};
const TARGET_ENTRIES_PER_S = 1_900;
const FLOORS: Readonly<Record<string, number>> = {
  pg_entries_per_s: TARGET_ENTRIES_PER_S,
  sqlite_entries_per_s: TARGET_ENTRIES_PER_S,
  load_runs_completed: CONCURRENT_RUNS,
  tenant_runs_completed: CONCURRENT_RUNS,
  mcp_hol_busy_queued_min: MCP_BUSY_QUEUED_TARGET,
  recall10_d10k: RECALL_FLOOR,
  recall10_d60k: RECALL_FLOOR,
  recall10_d100k: RECALL_FLOOR,
  recall10_d1m_filtered: RECALL_FLOOR,
  recall10_d1m_small_tenant: RECALL_FLOOR,
  min_k_matching_pct: PERCENT,
  complete_pct: PERCENT,
  wf_runs_within_cap: WORKFLOW_RUNS,
};

const NS_PER_MS = 1_000_000;
const NS_PER_S = 1_000_000_000;
const STEADY_EDGE_NS = 2n * BigInt(NS_PER_S);
const STAGGER_SEED = 20_261_210;
const FLOAT_MANTISSA_BITS = 53;
const UNUSED_DIGEST_BITS = BigInt(64 - FLOAT_MANTISSA_BITS);
const FLOAT_MANTISSA_RANGE = 2 ** FLOAT_MANTISSA_BITS;
const MS_PER_S = 1_000;
const BYTES_PER_KIB = 1024;

const FAKE_PROVIDER_CLI = fileURLToPath(new URL("test/fake-provider.ts", import.meta.url));
const FAKE_MCP_CLI = fileURLToPath(new URL("test/fake-mcp.ts", import.meta.url));
const LISTENING_PREFIX = "listening ";
const MAX_CONCURRENCY_PREFIX = "max_concurrency ";
const FAKE_PROVIDER_START_TIMEOUT_MS = 10_000;
const CHILD_STOP_TIMEOUT_MS = 10_000;
const MODEL = "gpt-5.5";
const FALLBACK_MODEL = "gpt-6-luna";
const API_KEY = "sk-bench-sdk";
const INSTRUCTIONS = "Call the tool on every step.";
const INPUT = "Run the bench task.";
const FINAL_ANSWER = "done";
const SCRIPT_USAGE = { input_tokens: 10, output_tokens: 5 };
const BUDGET_HEADROOM = 4;
const POOL_SIZE = 32;
const LOAD_STEPS = 10;
const STEP_DELAY_MS = 1_500;
const RATE_LIMIT_EVERY = 10;
const TOOL_OUTPUT_RANDOM_BYTES = 3 * 1024;
const RESUME_STEPS = 334;
const RESUME_MIN_ENTRIES = 1_000;
const RESUMES = 100;
const TRACING_STEPS = 2_000;
const TOOL_CALLED = "tool_called";
const TOOL_RETURNED = "tool_returned";
const CHILD_STARTED = "child_started";
const CHILD_RETURNED = "child_returned";
const EFFECT_PAIRS = [
  [TOOL_CALLED, TOOL_RETURNED, "seq"],
  [CHILD_STARTED, CHILD_RETURNED, "effect"],
] as const;
const INTERVAL_ENDED = 0;
const INTERVAL_BEGAN = 1;
const WORKFLOW_EVERY = 10;
const LEAD_EVERY = 4;
const LEAD_REMAINDER = 1;
const NS_PER_US = 1_000n;
const US_PER_MS = 1_000;
const LOG_CHANNEL = "hawser-agents.log";
const TENANT_ATTRIBUTE = "hawser_agents.tenant";
const MCP_SERVER_ATTRIBUTE = "hawser_agents.mcp.server";

const TENANTS = 50;
const CANARY_RANDOM_BYTES = 8;
const ROWS_QUERY = "SELECT tenant, entry FROM hawser_agents_entries";

const STREAMS = CONCURRENT_RUNS;
const STREAM_WARMUP = 100;
const STREAM_PIECES = 20;
const STREAM_SECRETS = 100;
const STREAM_TEXT = Array.from(
  { length: STREAM_PIECES },
  (_, index) => `Piece ${String(index).padStart(2, "0")} of the streamed bench reply. `,
).join("");
const SENT_AT_STAMP = /^[0-9]+/;

const MCP_SERVER = "bench";
const MCP_TOOL = "lookup";
const MCP_ROUTED_TOOL = `${MCP_SERVER}__${MCP_TOOL}`;
const MCP_OVERHEAD_CALLS = 500;
const MCP_CALL_DELAY_MS = 100;
const MCP_LATENCY_CALLS = 10;
const MCP_BUSY_CALLS = 2_000;
const MCP_PROBE_CALLS = 20;
const MCP_PROBE_START_MS = 3_000;
const BUSY_TENANT = "busy";
const PROBE_TENANT = "probe";

const LEAD_INSTRUCTIONS = "Delegate once to the helper.";
const HELPER_INSTRUCTIONS = "Call the tool on every step for the lead.";
const ROOT_INSTRUCTIONS = "Fetch pages, then ask the middle agent.";
const MID_INSTRUCTIONS = "Fetch pages, then ask the leaf agent.";
const LEAF_INSTRUCTIONS = "Fetch pages, then transfer.";
const HELPER_TOOL = "ask_helper";
const MID_TOOL = "ask_mid";
const LEAF_TOOL = "ask_leaf";
const CHILD_INPUT = "Run the child task.";
const CHILD_STEPS = 3;
const WORKFLOW_FAN_OUT = 8;
const CHILDREN_OF: Readonly<Record<LoadKind, number>> = { lead: 1, workflow: 1, plain: 0 };
const SHORT_CHILD_STEPS = 2;
const LONG_CHILD_STEPS = 334;
const LONG_CHILD_MIN_ENTRIES = 1_000;
const OVERHEAD_RUNS = 1_000;
const TREE_STEPS_PER_RUN = 112;
const TREE_DEPTH = 3;
const RUNS_PER_SUSPENDED_TREE = 2;
const WORKFLOW_CHAIN_STEPS = 50;
const WORKFLOW_FAN_ITEMS = 32;
const WORKFLOW_HOLD_MS = 2;
const STREAM_CHILD_HEAD_START_MS = 500;

const MEMORY_DATABASE_PREFIX = "hawser_agents_bench_mem_";
const MEMORY_DATASETS = {
  d10k: { rows: 10_000, tenants: 50 },
  d60k: { rows: 60_000, tenants: 10 },
  d100k: { rows: 100_000, tenants: 1 },
  d1m: { rows: 1_000_000, tenants: 200 },
} as const;
const MEMORY_NAMESPACE = "bench";
const MEMORY_DIMENSIONS = 768;
const MEMORY_POOL_SIZE = 2;
const SEARCH_K = 5;
const RECALL_K = 10;
const MEMORY_SEARCHES = 1_000;
const MEMORY_QUERIES = 100;
const FALLBACK_SEARCHES = MEMORY_QUERIES;
const WRITE_BATCHES = 200;
const WRITE_BATCH_ITEMS = 10;
const WRITE_NAMESPACE = "bench-write";
const SEARCHED_TENANT = memoryTenant(0);
const EXACT_TENANT = memoryTenant(0);
const FILTERED_TENANT = memoryTenant(5);
const SMALL_TENANT = memoryTenant(5);
const FILTERED_BUCKET: MemoryFilter = { bucket: 7 };
const DATASET_ROWS = "SELECT rows FROM hawser_agents_bench_dataset WHERE name = $1";
const ENABLE_PREWARM = "CREATE EXTENSION IF NOT EXISTS pg_prewarm";
const PREWARM_HNSW_INDEX = `SELECT pg_prewarm('hawser_agents_memory_hnsw_${MEMORY_DIMENSIONS}')`;
const QUERY_VECTORS = "SELECT embedding::text AS embedding FROM hawser_agents_bench_queries ORDER BY query";
const NAMESPACE_ITEMS = "SELECT items FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2";
const NO_INDEX_SCANS = "SET LOCAL enable_indexscan = off";
const BEGIN_READ_ONLY = "BEGIN READ ONLY";
const MEMORY_VECTOR = `vector(${MEMORY_DIMENSIONS})`;
const exactNearest = (metadataFilter: string): string => `
SELECT id, 1 - (embedding::${MEMORY_VECTOR} <=> $3::text::${MEMORY_VECTOR}) AS score
FROM hawser_agents_memory
WHERE tenant = $1 AND namespace = $2 AND dims = ${MEMORY_DIMENSIONS}${metadataFilter}
ORDER BY embedding::${MEMORY_VECTOR} <=> $3::text::${MEMORY_VECTOR}, id
LIMIT $4`;
const EXACT_NEAREST_ALL = exactNearest("");
const EXACT_NEAREST_FILTERED = exactNearest(" AND metadata @> $5::text::jsonb");

const FOUR_KIB_TOOL_OUTPUT = randomBytes(TOOL_OUTPUT_RANDOM_BYTES).toString("base64");
const SIZE_QUERY = `
SELECT pg_total_relation_size('hawser_agents_entries')
       + pg_total_relation_size('hawser_agents_runs') AS relation_bytes,
       count(*) AS entries,
       coalesce(sum(octet_length(entry)), 0) AS entry_bytes
FROM hawser_agents_entries`;

const PURGE_TREES = 2 * DEFAULT_PURGE_BATCH;
const PURGE_TREE_CHILDREN = 9;
const PURGE_TREE_ID_DIGITS = 4;
const PURGE_RUN_ENTRIES = 200;
const PURGE_ENTRY_BYTES = 1024;
const PURGE_ENTRY = "x".repeat(PURGE_ENTRY_BYTES);
const SEED_SQLITE_RUN =
  "INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, journal_version, closed, parent_run_id, parent_effect, created_at, closed_at) VALUES (?, ?, ?, 1, 0, 1, ?, ?, ?, ?)";
const SEED_SQLITE_ENTRIES =
  "WITH RECURSIVE seqs (seq) AS (SELECT 0 UNION ALL SELECT seq + 1 FROM seqs WHERE seq + 1 < ?1) INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry) SELECT r.tenant, r.run_id, s.seq, ?2 FROM hawser_agents_runs r CROSS JOIN seqs s";
const SEED_PG_RUNS = `
INSERT INTO hawser_agents_runs (tenant, run_id, next_seq, epoch, journal_version, closed, parent_run_id, parent_effect, created_at, closed_at)
SELECT $1, seeded.run_id, $2::bigint, 1, 0, true, seeded.parent_run_id, seeded.parent_effect, stamped.closed_at, stamped.closed_at
FROM unnest($3::text[], $4::text[], $5::bigint[]) AS seeded (run_id, parent_run_id, parent_effect),
     (SELECT timestamptz 'epoch' + $6::bigint * interval '1 millisecond' AS closed_at) AS stamped`;
const SEED_PG_ENTRIES = `
INSERT INTO hawser_agents_entries (tenant, run_id, seq, entry)
SELECT r.tenant, r.run_id, s.seq, $2
FROM hawser_agents_runs r CROSS JOIN generate_series(0, $1::integer - 1) AS s (seq)`;

export type AppendSample = {
  readonly runId: string;
  readonly beganNs: bigint;
  readonly elapsedNs: bigint;
  readonly entries: number;
};

export class Window {
  readonly startNs: bigint;
  readonly endNs: bigint;

  constructor(startNs: bigint, endNs: bigint) {
    this.startNs = startNs;
    this.endNs = endNs;
  }

  within(samples: readonly AppendSample[]): AppendSample[] {
    return samples.filter((sample) => this.startNs <= sample.beganNs && sample.beganNs <= this.endNs);
  }
}

export function steadyWindow(loadBeganNs: bigint, loadEndedNs: bigint): Window {
  const window = new Window(loadBeganNs + STEADY_EDGE_NS, loadEndedNs - STEADY_EDGE_NS);
  if (window.endNs <= window.startNs) {
    const seconds = Number(loadEndedNs - loadBeganNs) / NS_PER_S;
    throw new RangeError(`load of ${seconds.toFixed(1)} s is too short for a steady window`);
  }
  return window;
}

function unitInterval(seed: number, index: number): number {
  const digest = createHash("sha256").update(`${seed}:${index}`).digest();
  const mantissa = digest.readBigUInt64BE(0) >> UNUSED_DIGEST_BITS;
  return Number(mantissa) / FLOAT_MANTISSA_RANGE;
}

export function startDelaysS(count: number, seed: number): number[] {
  return Array.from({ length: count }, (_, index) => STAGGER_S * unitInterval(seed, index));
}

export function entriesPerS(window: Window, samples: readonly AppendSample[]): number {
  const entries = window.within(samples).reduce((total, sample) => total + sample.entries, 0);
  return (entries * NS_PER_S) / Number(window.endNs - window.startNs);
}

export function appendIntervalsNs(samples: readonly AppendSample[]): bigint[] {
  const beganByRun = Map.groupBy(samples, (sample) => sample.runId);
  return [...beganByRun.values()].flatMap((runSamples) =>
    runSamples.slice(1).map((later, index) => later.beganNs - runSamples[index].beganNs),
  );
}

type JournalEntry = { readonly seq: number; readonly type: string; readonly effect?: number };

export function journalDefects(entries: readonly string[]): number {
  const { lost, duplicate } = journalFaults(entries);
  return lost + duplicate;
}

export type JournalFaults = { readonly lost: number; readonly duplicate: number };

function counted<T>(values: Iterable<T>): Map<T, number> {
  const counts = new Map<T, number>();
  for (const value of values) {
    counts.set(value, (counts.get(value) ?? 0) + 1);
  }
  return counts;
}

function duplicateCount(counts: ReadonlyMap<unknown, number>): number {
  return [...counts.values()].reduce((total, count) => total + count - 1, 0);
}

export function journalFaults(entries: readonly string[]): JournalFaults {
  const decoded = entries.map((entry) => JSON.parse(entry) as JournalEntry);
  const distinctSeqs = new Set(decoded.map((entry) => entry.seq));
  let lost = Math.max(-1, ...distinctSeqs) + 1 - distinctSeqs.size;
  let duplicate = decoded.length - distinctSeqs.size;
  for (const [openedType, closedType, openedKey] of EFFECT_PAIRS) {
    const opened = counted(decoded.filter((entry) => entry.type === openedType).map((entry) => entry[openedKey]));
    const closed = counted(decoded.filter((entry) => entry.type === closedType).map((entry) => entry.effect));
    lost += [...opened.keys()].filter((effect) => !closed.has(effect)).length;
    duplicate += duplicateCount(opened);
    for (const [effect, count] of closed) {
      duplicate += opened.has(effect) ? count - 1 : count;
    }
  }
  return { lost, duplicate };
}

export function childEntryBytes(entries: readonly string[]): Map<number, number> {
  const bytesByChild = new Map<number, number>();
  for (const entry of entries) {
    const decoded = JSON.parse(entry) as JournalEntry;
    if ((decoded.type === CHILD_STARTED || decoded.type === CHILD_RETURNED) && decoded.effect !== undefined) {
      bytesByChild.set(decoded.effect, (bytesByChild.get(decoded.effect) ?? 0) + Buffer.byteLength(entry));
    }
  }
  return bytesByChild;
}

export type LoadKind = "lead" | "workflow" | "plain";

export function loadKind(index: number): LoadKind {
  if (index % WORKFLOW_EVERY === 0) {
    return "workflow";
  }
  return index % LEAD_EVERY === LEAD_REMAINDER ? "lead" : "plain";
}

export function duplicateEffects(keys: Iterable<string>): number {
  return duplicateCount(counted(keys));
}

export function requireChildEffects(keys: Iterable<string>, expected: number): void {
  const distinct = new Set(keys).size;
  if (distinct !== expected) {
    throw new Error(`child tools ran ${distinct} distinct effects, not ${expected}`);
  }
}

export function peakInFlight(intervals: Iterable<readonly [bigint, bigint]>): number {
  const edges = [...intervals]
    .flatMap(([began, ended]): Array<readonly [bigint, number]> => [
      [began, INTERVAL_BEGAN],
      [ended, INTERVAL_ENDED],
    ])
    .toSorted(([leftAt, leftKind], [rightAt, rightKind]) =>
      leftAt === rightAt ? leftKind - rightKind : leftAt < rightAt ? -1 : 1,
    );
  let inFlight = 0;
  let peak = 0;
  for (const [, kind] of edges) {
    inFlight += kind === INTERVAL_BEGAN ? 1 : -1;
    peak = Math.max(peak, inFlight);
  }
  return peak;
}

export function holWaitRatio(contendedNs: readonly bigint[], callLatencyNs: bigint): number {
  const waitsNs = contendedNs.map((elapsedNs) => elapsedNs - callLatencyNs);
  return Number(p99(waitsNs)) / Number(callLatencyNs);
}

export function busyQueueFloor(
  busyCalls: ReadonlyArray<readonly [bigint, bigint]>,
  probeStartsNs: readonly bigint[],
  callLatencyNs: bigint,
): number {
  return Math.min(
    ...probeStartsNs.map(
      (atNs) =>
        busyCalls.filter(([beganNs, endedNs]) => beganNs <= atNs && atNs < endedNs - callLatencyNs).length,
    ),
  );
}

const REGEXP_SYNTAX = /[.*+?^${}()|[\]\\]/g;

export function crossTenantCanaryHits(
  blobs: Iterable<readonly [string, Buffer]>,
  canaries: ReadonlyMap<string, Buffer>,
): number {
  const ownerOf = new Map([...canaries].map(([tenant, canary]) => [canary.toString("latin1"), tenant]));
  const anyCanary = new RegExp(
    [...ownerOf.keys()].map((canary) => canary.replaceAll(REGEXP_SYNTAX, "\\$&")).join("|"),
    "g",
  );
  let hits = 0;
  for (const [tenant, blob] of blobs) {
    for (const [found] of blob.toString("latin1").matchAll(anyCanary)) {
      hits += ownerOf.get(found) === tenant ? 0 : 1;
    }
  }
  return hits;
}

export function firstDeltaOverheadP99Ms(pairs: ReadonlyArray<readonly [bigint, bigint]>): number {
  const overheadsNs = pairs.map(([sentNs, receivedNs]) => receivedNs - sentNs);
  if (overheadsNs.some((overheadNs) => overheadNs < 0n)) {
    throw new RangeError("a first delta arrived before its chunk was sent; host clocks disagree");
  }
  return Number(p99(overheadsNs)) / NS_PER_MS;
}

export type ScoredId = readonly [id: string, score: number];

export type SearchOutcome = { readonly found: readonly ScoredId[]; readonly exact: readonly ScoredId[] };

export function recallAtK(found: readonly ScoredId[], exact: readonly ScoredId[], k: number): number {
  const expected = exact.slice(0, k);
  if (expected.length === 0) {
    return 1;
  }
  const expectedIds = new Set(expected.map(([id]) => id));
  const [, boundaryScore] = expected[expected.length - 1];
  const hits = new Set(
    found
      .slice(0, k)
      .filter(([id, score]) => expectedIds.has(id) || score === boundaryScore)
      .map(([id]) => id),
  );
  return hits.size / expected.length;
}

export function meanRecall(searches: readonly SearchOutcome[], k: number): number {
  const recalls = searches.map(({ found, exact }) => recallAtK(found, exact, k));
  return recalls.reduce((sum, recall) => sum + recall, 0) / recalls.length;
}

export function minKMatchingPct(searches: readonly SearchOutcome[]): number {
  const filled = searches.filter(({ found, exact }) => found.length >= exact.length).length;
  return (PERCENT * filled) / searches.length;
}

export function overBudget(metrics: Readonly<Metrics>, scale: number): string[] {
  return Object.entries(CEILINGS)
    .filter(([name, ceiling]) => name in metrics && metrics[name] > ceiling * scale)
    .map(([name]) => name);
}

export function shortOfLoadTarget(metrics: Readonly<Metrics>): string[] {
  return Object.entries(FLOORS)
    .filter(([name, floor]) => name in metrics && metrics[name] < floor)
    .map(([name]) => name);
}

function isMeasurement(name: string): name is Measurement {
  return (MEASUREMENTS as readonly string[]).includes(name);
}

export function parseOnly(value: string | undefined): Set<Measurement> {
  if (value === undefined) {
    return new Set(MEASUREMENTS);
  }
  const names = value.split(",");
  const known = names.filter(isMeasurement);
  if (known.length !== names.length) {
    throw new RangeError(
      `--only takes a comma-separated subset of ${MEASUREMENTS.join(",")}, got ${JSON.stringify(value)}`,
    );
  }
  return new Set(known);
}

function requiredDsn(value: string | undefined): string {
  if (value === undefined || value === "") {
    throw new RangeError(`${PG_DSN_VAR} is not set; start Postgres with scripts/pg-test.sh up`);
  }
  return value;
}

function requiredGc(): () => void {
  const gc = (globalThis as { gc?: () => void }).gc;
  if (gc === undefined) {
    throw new RangeError("suspended_rss and streams need node --expose-gc");
  }
  return gc;
}

function selectedMetrics(metrics: Readonly<Metrics>, selected: ReadonlySet<Measurement>): Metrics {
  const names = MEASUREMENTS.filter((measurement) => selected.has(measurement)).flatMap(
    (measurement) => METRICS_BY_MEASUREMENT[measurement],
  );
  return Object.fromEntries(names.map((name) => [name, metrics[name]]));
}

type ScriptCall = { readonly name: string; readonly arguments: Readonly<Record<string, string>> };

function toolCall(toolName: string): ScriptCall {
  return { name: toolName, arguments: {} };
}

function delegateCall(asToolName: string): ScriptCall {
  return { name: asToolName, arguments: { input: CHILD_INPUT } };
}

function callsScript(calls: readonly ScriptCall[]): object {
  return { steps: calls.map((call) => [call]), final: FINAL_ANSWER, usage: SCRIPT_USAGE };
}

function toolScript(toolName: string, steps: number): object {
  return callsScript(Array.from({ length: steps }, () => toolCall(toolName)));
}

function delegatingScript(toolName: string, steps: number, asToolName: string): object {
  return callsScript([...Array.from({ length: steps }, () => toolCall(toolName)), delegateCall(asToolName)]);
}

class ScriptsByInstructions {
  readonly scripts: Readonly<Record<string, object>>;

  constructor(scripts: Readonly<Record<string, object>>) {
    this.scripts = scripts;
  }
}

const fetchPage = tool({ name: "fetch_page", description: "", execute: async () => FOUR_KIB_TOOL_OUTPUT });
const ping = tool({ name: "ping", description: "", execute: async () => "pong" });
const transfer = tool({
  name: "transfer",
  description: "",
  requiresApproval: true,
  execute: async () => "transferred",
});

class TimedStore implements Store {
  readonly #inner: Store;
  readonly samples: AppendSample[] = [];

  constructor(inner: Store) {
    this.#inner = inner;
  }

  create(...args: Parameters<Store["create"]>): Promise<number> {
    return this.#inner.create(...args);
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    return this.#inner.load(...args);
  }

  claim(...args: Parameters<Store["claim"]>): Promise<number> {
    return this.#inner.claim(...args);
  }

  async append(...args: Parameters<Store["append"]>): Promise<void> {
    const [, runId, , , entries] = args;
    const beganNs = process.hrtime.bigint();
    await this.#inner.append(...args);
    const elapsedNs = process.hrtime.bigint() - beganNs;
    this.samples.push({ runId, beganNs, elapsedNs, entries: entries.length });
  }
}

type Bench = {
  readonly serverDsn: string;
  readonly scratch: string;
  readonly loadavg: Record<string, number>;
};

function noteLoadavg(bench: Bench, measurement: string): void {
  bench.loadavg[measurement] = loadavg()[0];
}

function rssKib(): number {
  return process.memoryUsage().rss / BYTES_PER_KIB;
}

function tracerInto(exporter: InMemorySpanExporter): Tracer {
  const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  return provider.getTracer("hawser-agents-bench");
}

function recordingTracer(): Tracer {
  return tracerInto(new InMemorySpanExporter());
}

function tenantsByTrace(spans: readonly ReadableSpan[]): Map<string, string> {
  return new Map(
    spans
      .filter((span) => typeof span.attributes[TENANT_ATTRIBUTE] === "string")
      .map((span) => [span.spanContext().traceId, String(span.attributes[TENANT_ATTRIBUTE])]),
  );
}

function tenantOf(span: ReadableSpan, tenants: ReadonlyMap<string, string>): string {
  return tenants.get(span.spanContext().traceId) ?? "";
}

function hrTimeNs([seconds, nanos]: readonly [number, number]): bigint {
  return BigInt(seconds) * BigInt(NS_PER_S) + BigInt(nanos);
}

function spanIntervalNs(span: ReadableSpan): readonly [bigint, bigint] {
  return [hrTimeNs(span.startTime), hrTimeNs(span.endTime)];
}

function spanBlobs(spans: readonly ReadableSpan[]): Array<readonly [string, Buffer]> {
  const tenants = tenantsByTrace(spans);
  return spans.map((span) => [
    tenantOf(span, tenants),
    Buffer.from(JSON.stringify([span.attributes, ...span.events.map((event) => event.attributes ?? {})])),
  ]);
}

async function withLogCapture<T>(
  use: () => Promise<T>,
): Promise<readonly [T, Array<readonly [string, Buffer]>]> {
  const blobs: Array<readonly [string, Buffer]> = [];
  const listener = (message: unknown): void => {
    const tenant = (message as { tenant?: unknown }).tenant;
    blobs.push([typeof tenant === "string" ? tenant : "", Buffer.from(JSON.stringify(message))]);
  };
  subscribe(LOG_CHANNEL, listener);
  try {
    return [await use(), blobs];
  } finally {
    unsubscribe(LOG_CHANNEL, listener);
  }
}

type AgentExtras = { readonly tracer?: Tracer; readonly fallback?: readonly string[] };

function benchAgent(providers: Providers, store: Store, steps: number, toolUsed: Tool, extras: AgentExtras = {}): Agent {
  const budget = BUDGET_HEADROOM * steps;
  return new Agent({
    name: "bench",
    model: MODEL,
    instructions: INSTRUCTIONS,
    tools: [toolUsed],
    store,
    providers,
    budgets: { steps: budget, modelCalls: budget, toolCallsPerTool: budget },
    ...extras,
  });
}

async function listeningPort(child: ChildProcess): Promise<number> {
  if (child.stdout === null) {
    throw new Error("fake provider stdout is not piped");
  }
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = (await Promise.race([
      once(lines, "line"),
      once(child, "error").then(([error]: unknown[]) => Promise.reject(error)),
      sleep(FAKE_PROVIDER_START_TIMEOUT_MS).then(() =>
        Promise.reject(new Error(`fake provider did not start within ${FAKE_PROVIDER_START_TIMEOUT_MS} ms`)),
      ),
    ])) as string[];
    if (!line.startsWith(LISTENING_PREFIX)) {
      throw new Error(`fake provider did not start, printed ${JSON.stringify(line)}`);
    }
    return Number(line.slice(LISTENING_PREFIX.length));
  } finally {
    lines.close();
  }
}

async function stop(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  const stopped = await Promise.race([exited.then(() => true), sleep(CHILD_STOP_TIMEOUT_MS).then(() => false)]);
  if (!stopped) {
    child.kill("SIGKILL");
    await exited;
  }
}

function writeScript(bench: Bench, script: object): string {
  const scriptPath = join(bench.scratch, `script-${randomUUID()}.json`);
  writeFileSync(scriptPath, JSON.stringify(script));
  return scriptPath;
}

type FakeProviderOptions = {
  readonly delayMs: number;
  readonly rateLimitEvery?: number;
  readonly streamPieces?: number;
};

async function withFakeProvider<T>(
  bench: Bench,
  script: object | ScriptsByInstructions,
  options: FakeProviderOptions,
  use: (providers: Providers) => Promise<T>,
): Promise<T> {
  const [scriptOption, scriptPath] =
    script instanceof ScriptsByInstructions
      ? ["--scripts-by-instructions", writeScript(bench, script.scripts)]
      : ["--script", writeScript(bench, script)];
  const args = [FAKE_PROVIDER_CLI, "serve", "--port", "0", scriptOption, scriptPath, "--delay-ms", String(options.delayMs)];
  if (options.rateLimitEvery !== undefined) {
    args.push("--rate-limit-every", String(options.rateLimitEvery));
  }
  if (options.streamPieces !== undefined) {
    args.push("--stream-pieces", String(options.streamPieces));
  }
  const child = spawn(process.execPath, args, { stdio: ["ignore", "pipe", "inherit"] });
  try {
    const port = await listeningPort(child);
    const providers = new Providers({
      openai: { baseUrl: `http://127.0.0.1:${port}`, apiKey: API_KEY },
      maxInFlight: CONCURRENT_RUNS,
    });
    return await use(providers);
  } finally {
    await stop(child);
  }
}

async function nextLine(lines: AsyncIterator<string>, child: ChildProcess, prefix: string): Promise<string> {
  const waited = new AbortController();
  try {
    const next = await Promise.race([
      lines.next(),
      once(child, "error", { signal: waited.signal }).then(([error]: unknown[]) => Promise.reject(error)),
      sleep(FAKE_PROVIDER_START_TIMEOUT_MS, undefined, { signal: waited.signal }).then(() =>
        Promise.reject(new Error(`fake server printed no ${JSON.stringify(prefix)} line in time`)),
      ),
    ]);
    if (next.done === true || !next.value.startsWith(prefix)) {
      throw new Error(`fake server printed ${JSON.stringify(next.value)}, expected ${JSON.stringify(prefix)}`);
    }
    return next.value.slice(prefix.length);
  } finally {
    waited.abort();
  }
}

async function stoppedMaxConcurrency(child: ChildProcess, lines: AsyncIterator<string>): Promise<number> {
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  const reported = Number(await nextLine(lines, child, MAX_CONCURRENCY_PREFIX));
  await exited;
  return reported;
}

async function withFakeMcp<T>(
  bench: Bench,
  delayMs: number,
  use: (url: string) => Promise<T>,
): Promise<readonly [T, number]> {
  const lookup = { name: MCP_TOOL, description: "Look up a record", inputSchema: { type: "object", properties: {} } };
  const scriptPath = writeScript(bench, { tools: [lookup], delayMs });
  const child = spawn(process.execPath, [FAKE_MCP_CLI, "http", scriptPath], { stdio: ["ignore", "pipe", "inherit"] });
  if (child.stdout === null) {
    throw new Error("fake MCP stdout is not piped");
  }
  const readline = createInterface({ input: child.stdout });
  const lines = readline[Symbol.asyncIterator]();
  try {
    const result = await use(await nextLine(lines, child, LISTENING_PREFIX));
    return [result, await stoppedMaxConcurrency(child, lines)];
  } finally {
    readline.close();
    await stop(child);
  }
}

async function onServer(serverDsn: string, statement: string): Promise<void> {
  const client = new pg.Client({ connectionString: serverDsn });
  await client.connect();
  try {
    await client.query(statement);
  } finally {
    await client.end();
  }
}

function trackConnections(pool: pg.Pool): { readonly allClosed: () => Promise<void> } {
  const open = new Set<pg.PoolClient>();
  pool.on("connect", (client) => open.add(client));
  pool.on("remove", (client) => open.delete(client));
  return {
    allClosed: () =>
      new Promise((resolve) => {
        if (open.size === 0) {
          resolve();
          return;
        }
        pool.on("remove", () => {
          if (open.size === 0) {
            resolve();
          }
        });
      }),
  };
}

async function withPostgresDatabase<T>(bench: Bench, use: (databaseDsn: string) => Promise<T>): Promise<T> {
  const database = `hawser_agents_bench_${LANG}_${randomBytes(16).toString("hex")}`;
  await onServer(bench.serverDsn, `CREATE DATABASE ${database}`);
  try {
    const databaseUrl = new URL(bench.serverDsn);
    databaseUrl.pathname = `/${database}`;
    return await use(databaseUrl.href);
  } finally {
    await onServer(bench.serverDsn, `DROP DATABASE ${database} WITH (FORCE)`);
  }
}

async function withPool<T>(databaseDsn: string, size: number, use: (pool: pg.Pool) => Promise<T>): Promise<T> {
  const pool = new pg.Pool({ connectionString: databaseDsn, max: size });
  const connections = trackConnections(pool);
  try {
    return await use(pool);
  } finally {
    const closed = connections.allClosed();
    await pool.end();
    await closed;
  }
}

async function withPostgresStore<T>(
  bench: Bench,
  use: (store: PostgresStore, pool: pg.Pool) => Promise<T>,
): Promise<T> {
  return withPostgresDatabase(bench, (databaseDsn) =>
    withPool(databaseDsn, POOL_SIZE, async (pool) => {
      const store = new PostgresStore(pool);
      await store.createSchema();
      return use(store, pool);
    }),
  );
}

type Settled = PromiseSettledResult<RunResult>;

type LoadOutcome = { readonly results: Settled[]; readonly beganNs: bigint; readonly endedNs: bigint };

type StartRun = (runId: string) => Promise<RunResult>;

function plainRun(agent: Agent): StartRun {
  return (runId) => agent.run(INPUT, { runId });
}

async function runAfter(start: StartRun, runId: string, delayS: number): Promise<RunResult> {
  await sleep(delayS * MS_PER_S);
  return start(runId);
}

async function driveLoad(start: StartRun, runIds: readonly string[]): Promise<LoadOutcome> {
  const delaysS = startDelaysS(runIds.length, STAGGER_SEED);
  const beganNs = process.hrtime.bigint();
  const results = await Promise.allSettled(runIds.map((runId, index) => runAfter(start, runId, delaysS[index])));
  return { results, beganNs, endedNs: process.hrtime.bigint() };
}

function countStatus(results: readonly Settled[], status: RunResult["status"]): number {
  return results.filter((result) => result.status === "fulfilled" && result.value.status === status).length;
}

function requireAll(results: readonly Settled[], status: RunResult["status"]): void {
  const failures = results.filter((result) => result.status === "rejected");
  if (failures.length > 0) {
    throw new Error(`${failures.length} of ${results.length} runs failed`, { cause: failures[0].reason });
  }
  const reached = countStatus(results, status);
  if (reached !== results.length) {
    throw new Error(`${results.length - reached} of ${results.length} runs are not ${status}`);
  }
}

async function completedRun(run: Promise<RunResult>): Promise<RunResult> {
  const result = await run;
  if (result.status !== "completed") {
    throw new Error(`run ${result.runId} is ${result.status}, not completed`);
  }
  return result;
}

function newRunIds(count: number): string[] {
  return Array.from({ length: count }, () => randomUUID().replaceAll("-", ""));
}

async function steadyLoad(providers: Providers, store: Store): Promise<readonly [number, number]> {
  const timed = new TimedStore(store);
  const agent = benchAgent(providers, timed, LOAD_STEPS, fetchPage);
  const outcome = await driveLoad(plainRun(agent), newRunIds(CONCURRENT_RUNS));
  requireAll(outcome.results, "completed");
  const window = steadyWindow(outcome.beganNs, outcome.endedNs);
  const steady = window.within(timed.samples);
  const appendP99Ms = Number(p99(steady.map((sample) => sample.elapsedNs))) / NS_PER_MS;
  return [appendP99Ms, entriesPerS(window, timed.samples)];
}

async function pgBytesPerEntryOverhead(pool: pg.Pool): Promise<number> {
  const { rows } = await pool.query<{ relation_bytes: string; entries: string; entry_bytes: string }>(SIZE_QUERY);
  const [sizes] = rows;
  return (Number(sizes.relation_bytes) - Number(sizes.entry_bytes)) / Number(sizes.entries);
}

function checkpointedFileBytes(path: string): number {
  const database = new DatabaseSync(path);
  try {
    database.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  } finally {
    database.close();
  }
  return statSync(path).size;
}

async function measureSteadyLoad(bench: Bench): Promise<Metrics> {
  const loadScript = toolScript(fetchPage.name, LOAD_STEPS);
  return withFakeProvider(bench, loadScript, { delayMs: STEP_DELAY_MS }, async (providers) => {
    const [pgP99Ms, pgRate, pgOverhead] = await withPostgresStore(bench, async (store, pool) => {
      noteLoadavg(bench, "pg_load");
      const [appendP99Ms, rate] = await steadyLoad(providers, store);
      return [appendP99Ms, rate, await pgBytesPerEntryOverhead(pool)] as const;
    });
    const sqlitePath = join(bench.scratch, "bench.sqlite3");
    const sqliteStore = new SqliteStore(sqlitePath);
    let sqliteResult: readonly [number, number];
    try {
      noteLoadavg(bench, "sqlite_load");
      sqliteResult = await steadyLoad(providers, sqliteStore);
    } finally {
      sqliteStore.close();
    }
    const [sqliteP99Ms, sqliteRate] = sqliteResult;
    return {
      pg_append_p99_ms: pgP99Ms,
      pg_entries_per_s: pgRate,
      sqlite_append_p99_ms: sqliteP99Ms,
      sqlite_entries_per_s: sqliteRate,
      pg_bytes_per_entry_overhead: pgOverhead,
      sqlite_file_bytes: checkpointedFileBytes(sqlitePath),
    };
  });
}

async function journalDefectsOf(store: Store, runId: string, tenant = DEFAULT_TENANT): Promise<number> {
  const journal = await store.load(tenant, runId);
  return journal === undefined ? 1 : journalDefects(journal.entries);
}

async function measureRateLimitedLoad(bench: Bench): Promise<Metrics> {
  const loadScript = toolScript(fetchPage.name, LOAD_STEPS);
  const options = { delayMs: STEP_DELAY_MS, rateLimitEvery: RATE_LIMIT_EVERY };
  return withFakeProvider(bench, loadScript, options, (providers) =>
    withPostgresStore(bench, async (store) => {
      noteLoadavg(bench, "rate_limited_load");
      const runIds = newRunIds(CONCURRENT_RUNS);
      const agent = benchAgent(providers, store, LOAD_STEPS, fetchPage, { fallback: [FALLBACK_MODEL] });
      const outcome = await driveLoad(plainRun(agent), runIds);
      const defects = await Promise.all(runIds.map((runId) => journalDefectsOf(store, runId)));
      return {
        load_runs_completed: countStatus(outcome.results, "completed"),
        load_runs_suspended: countStatus(outcome.results, "suspended"),
        load_lost_or_duplicate: defects.reduce((total, count) => total + count, 0),
      };
    }),
  );
}

async function suspendRuns(agent: Agent): Promise<void> {
  const results = await Promise.allSettled(Array.from({ length: CONCURRENT_RUNS }, () => agent.run(INPUT)));
  requireAll(results, "suspended");
}

async function measureSuspendedRss(bench: Bench): Promise<Metrics> {
  const collectGarbage = requiredGc();
  return withFakeProvider(bench, toolScript(transfer.name, 1), { delayMs: 0 }, async (providers) => {
    noteLoadavg(bench, "suspended_runs");
    await suspendRuns(benchAgent(providers, new InMemoryStore(), 1, transfer));
    const agent = benchAgent(providers, new InMemoryStore(), 1, transfer);
    collectGarbage();
    const baselineKib = rssKib();
    await suspendRuns(agent);
    collectGarbage();
    return { rss_kib_per_suspended_run: (rssKib() - baselineKib) / CONCURRENT_RUNS };
  });
}

async function measureResume(bench: Bench): Promise<Metrics> {
  return withFakeProvider(bench, toolScript(fetchPage.name, RESUME_STEPS), { delayMs: 0 }, (providers) =>
    withPostgresStore(bench, async (store) => {
      const agent = benchAgent(providers, store, RESUME_STEPS, fetchPage);
      const stored = await completedRun(agent.run(INPUT));
      const journal = await store.load(DEFAULT_TENANT, stored.runId);
      const storedEntries = journal?.entries.length ?? 0;
      if (storedEntries < RESUME_MIN_ENTRIES) {
        throw new Error(`stored run has ${storedEntries} entries, needs ${RESUME_MIN_ENTRIES}`);
      }
      noteLoadavg(bench, "resume");
      const samples: bigint[] = [];
      for (let resume = 0; resume < RESUMES; resume += 1) {
        const beganNs = process.hrtime.bigint();
        await completedRun(agent.resume(stored.runId));
        samples.push(process.hrtime.bigint() - beganNs);
      }
      return { resume_1000_p99_ms: Number(p99(samples)) / NS_PER_MS };
    }),
  );
}

async function stepP99Ns(providers: Providers, tracer?: Tracer): Promise<bigint> {
  const timed = new TimedStore(new InMemoryStore());
  const extras = tracer === undefined ? {} : { tracer };
  await completedRun(benchAgent(providers, timed, TRACING_STEPS, ping, extras).run(INPUT));
  return p99(appendIntervalsNs(timed.samples));
}

async function measureTracingOverhead(bench: Bench): Promise<Metrics> {
  return withFakeProvider(bench, toolScript(ping.name, TRACING_STEPS), { delayMs: 0 }, async (providers) => {
    await stepP99Ns(providers, recordingTracer());
    noteLoadavg(bench, "tracing_off");
    const untracedNs = await stepP99Ns(providers);
    noteLoadavg(bench, "tracing_on");
    const tracedNs = await stepP99Ns(providers, recordingTracer());
    return { tracing_step_p99_delta_ms: Number(tracedNs - untracedNs) / NS_PER_MS };
  });
}

function tenantCanaries(): Map<string, string> {
  return new Map(
    Array.from({ length: TENANTS }, (_, index) => [
      `tenant-${String(index).padStart(2, "0")}`,
      `canary-${randomBytes(CANARY_RANDOM_BYTES).toString("hex")}`,
    ]),
  );
}

function requireOwnCanaries(
  blobs: ReadonlyArray<readonly [string, Buffer]>,
  canaries: ReadonlyMap<string, Buffer>,
  source: string,
): void {
  const carrying = blobs.filter(([tenant, blob]) => {
    const canary = canaries.get(tenant);
    return canary !== undefined && blob.includes(canary);
  }).length;
  if (carrying < CONCURRENT_RUNS) {
    throw new Error(`only ${carrying} ${source} carry their own tenant's canary, the scan needs ${CONCURRENT_RUNS}`);
  }
}

async function measureTenantLoad(bench: Bench): Promise<Metrics> {
  const canaries = tenantCanaries();
  const tenants = [...canaries.keys()];
  const runIds = newRunIds(CONCURRENT_RUNS);
  const tenantByRun = new Map(runIds.map((runId, index) => [runId, tenants[index % TENANTS]]));
  const exporter = new InMemorySpanExporter();
  const options = { delayMs: STEP_DELAY_MS, rateLimitEvery: RATE_LIMIT_EVERY };
  const [outcome, defects, rows, logBlobs] = await withFakeProvider(
    bench,
    toolScript(ping.name, LOAD_STEPS),
    options,
    (providers) =>
      withPostgresStore(bench, async (store, pool) => {
        const budget = BUDGET_HEADROOM * LOAD_STEPS;
        const agent = new Agent({
          name: "bench",
          model: MODEL,
          instructions: INSTRUCTIONS,
          tools: [ping],
          fallback: [FALLBACK_MODEL],
          store,
          providers,
          budgets: { steps: budget, modelCalls: budget, toolCallsPerTool: budget },
          tracer: tracerInto(exporter),
          captureContent: true,
        });
        const start: StartRun = (runId) => {
          const tenant = tenantByRun.get(runId) ?? DEFAULT_TENANT;
          return agent.run(`${INPUT} ${canaries.get(tenant)}`, { runId, tenant });
        };
        noteLoadavg(bench, "tenant_load");
        const [loaded, logged] = await withLogCapture(() => driveLoad(start, runIds));
        const journalDefectCounts = await Promise.all(
          [...tenantByRun].map(([runId, tenant]) => journalDefectsOf(store, runId, tenant)),
        );
        const { rows: stored } = await pool.query<{ tenant: string; entry: string }>(ROWS_QUERY);
        return [loaded, journalDefectCounts, stored, logged] as const;
      }),
  );
  const canaryBytes = new Map([...canaries].map(([tenant, canary]) => [tenant, Buffer.from(canary)]));
  const rowBlobs = rows.map((row) => [row.tenant, Buffer.from(row.entry)] as const);
  const tracedBlobs = spanBlobs(exporter.getFinishedSpans());
  requireOwnCanaries(rowBlobs, canaryBytes, "store rows");
  requireOwnCanaries(tracedBlobs, canaryBytes, "spans");
  return {
    tenant_runs_completed: countStatus(outcome.results, "completed"),
    tenant_lost_or_duplicate: defects.reduce((total, count) => total + count, 0),
    cross_tenant_canary_hits: crossTenantCanaryHits([...rowBlobs, ...tracedBlobs, ...logBlobs], canaryBytes),
  };
}

function streamSecrets(): Record<string, string> {
  return Object.fromEntries(
    Array.from({ length: STREAM_SECRETS }, (_, index) => [
      `bench_secret_${String(index).padStart(3, "0")}`,
      `bench-secret-${randomBytes(16).toString("hex")}`,
    ]),
  );
}

type StreamOutcome = { readonly chunkSentNs: bigint; readonly firstDeltaNs: bigint; readonly textAfterStamp: string };

class Arrivals {
  #left: number;
  readonly allArrived = Promise.withResolvers<void>();
  readonly released = Promise.withResolvers<void>();

  constructor(expected: number) {
    this.#left = expected;
  }

  arrive(): void {
    this.#left -= 1;
    if (this.#left === 0) {
      this.allArrived.resolve();
    }
  }

  abandon(): void {
    this.allArrived.resolve();
    this.released.resolve();
  }
}

function epochNs(): bigint {
  return BigInt(Math.round((performance.timeOrigin + performance.now()) * US_PER_MS)) * NS_PER_US;
}

function stampedOutcome(firstDeltaNs: bigint, texts: readonly string[]): StreamOutcome {
  const joined = texts.join("");
  const stamp = SENT_AT_STAMP.exec(joined);
  if (stamp === null) {
    throw new Error(`stream text starts without a sent-at stamp: ${JSON.stringify(joined.slice(0, 40))}`);
  }
  return {
    chunkSentNs: BigInt(stamp[0]) * NS_PER_US,
    firstDeltaNs,
    textAfterStamp: joined.slice(stamp[0].length),
  };
}

async function consumedStream(agent: Agent, arrivals: Arrivals): Promise<StreamOutcome> {
  let firstDeltaNs: bigint | undefined;
  const texts: string[] = [];
  for await (const event of agent.stream(INPUT)) {
    if (event.type === "text_delta") {
      if (firstDeltaNs === undefined) {
        firstDeltaNs = epochNs();
        arrivals.arrive();
        await arrivals.released.promise;
      }
      texts.push(event.text);
    } else if (event.type === "done" && event.result.status !== "completed") {
      throw new Error(`streamed run ${event.result.runId} is ${event.result.status}, not completed`);
    }
  }
  if (firstDeltaNs === undefined) {
    throw new Error("stream ended without a text delta");
  }
  return stampedOutcome(firstDeltaNs, texts);
}

async function consumeStream(agent: Agent, arrivals: Arrivals, delayS: number): Promise<StreamOutcome> {
  try {
    await sleep(delayS * MS_PER_S);
    return await consumedStream(agent, arrivals);
  } catch (error) {
    arrivals.abandon();
    throw error;
  }
}

type ConsumeStream = (arrivals: Arrivals, delayS: number) => Promise<StreamOutcome>;

function streamedBy(agent: Agent): ConsumeStream {
  return (arrivals, delayS) => consumeStream(agent, arrivals, delayS);
}

async function streamBatch(consume: ConsumeStream, count: number): Promise<readonly [StreamOutcome[], number]> {
  const collectGarbage = requiredGc();
  const arrivals = new Arrivals(count);
  collectGarbage();
  const baselineKib = rssKib();
  const consumers = Promise.allSettled(startDelaysS(count, STAGGER_SEED).map((delayS) => consume(arrivals, delayS)));
  await arrivals.allArrived.promise;
  collectGarbage();
  const growthKib = rssKib() - baselineKib;
  arrivals.released.resolve();
  const settled = await consumers;
  const failure = settled.find((result) => result.status === "rejected");
  if (failure !== undefined) {
    throw new Error(`${settled.filter((result) => result.status === "rejected").length} streams failed`, {
      cause: failure.reason,
    });
  }
  return [settled.map((result) => (result as PromiseFulfilledResult<StreamOutcome>).value), growthKib];
}

function streamAgent(providers: Providers): Agent {
  return new Agent({ name: "bench", model: MODEL, instructions: INSTRUCTIONS, providers, secrets: streamSecrets() });
}

function streamMetrics(outcomes: readonly StreamOutcome[], growthKib: number): Metrics {
  return {
    stream_first_delta_overhead_p99_ms: firstDeltaOverheadP99Ms(
      outcomes.map((outcome) => [outcome.chunkSentNs, outcome.firstDeltaNs] as const),
    ),
    stream_rss_kib_per_active: growthKib / outcomes.length,
    stream_order_defects: outcomes.filter((outcome) => outcome.textAfterStamp !== STREAM_TEXT).length,
  };
}

async function measureStreams(bench: Bench): Promise<Metrics> {
  const script = { steps: [], final: STREAM_TEXT, usage: SCRIPT_USAGE };
  return withFakeProvider(bench, script, { delayMs: 0, streamPieces: STREAM_PIECES }, async (providers) => {
    const agent = streamAgent(providers);
    await streamBatch(streamedBy(agent), STREAM_WARMUP);
    noteLoadavg(bench, "streams");
    const [outcomes, growthKib] = await streamBatch(streamedBy(agent), STREAMS);
    return streamMetrics(outcomes, growthKib);
  });
}

function mcpAgent(providers: Providers, url: string, tracer: Tracer, calls: number): Agent {
  const budget = BUDGET_HEADROOM * calls;
  return new Agent({
    name: "bench",
    model: MODEL,
    instructions: INSTRUCTIONS,
    providers,
    budgets: { steps: budget, modelCalls: budget, toolCallsPerTool: budget },
    tracer,
    permissions: { allow: [{ tool: `${MCP_SERVER}/*` }] },
    mcp: [McpHttp({ name: MCP_SERVER, url })],
  });
}

function mcpCallSpans(exporter: InMemorySpanExporter, expected: number): ReadableSpan[] {
  const spans = exporter
    .getFinishedSpans()
    .filter((span) => span.attributes[MCP_SERVER_ATTRIBUTE] === MCP_SERVER);
  if (spans.length !== expected) {
    throw new Error(`${spans.length} MCP calls traced, expected ${expected}`);
  }
  return spans;
}

function elapsedNs(spans: readonly ReadableSpan[]): bigint[] {
  return spans.map((span) => {
    const [beganNs, endedNs] = spanIntervalNs(span);
    return endedNs - beganNs;
  });
}

function medianNs(samples: readonly bigint[]): bigint {
  const sorted = samples.toSorted((left, right) => (left < right ? -1 : left > right ? 1 : 0));
  const middle = sorted.at(Math.floor(sorted.length / 2));
  if (middle === undefined) {
    throw new RangeError("median needs at least one sample");
  }
  return middle;
}

async function mcpCallOverheadP99Ms(bench: Bench, url: string): Promise<number> {
  const exporter = new InMemorySpanExporter();
  await withFakeProvider(bench, toolScript(MCP_ROUTED_TOOL, MCP_OVERHEAD_CALLS), { delayMs: 0 }, async (providers) => {
    const agent = mcpAgent(providers, url, tracerInto(exporter), MCP_OVERHEAD_CALLS);
    try {
      noteLoadavg(bench, "mcp_overhead");
      await completedRun(agent.run(INPUT));
    } finally {
      await agent.close();
    }
  });
  return Number(p99(elapsedNs(mcpCallSpans(exporter, MCP_OVERHEAD_CALLS)))) / NS_PER_MS;
}

async function probeCalls(agent: Agent, count: number): Promise<void> {
  for (let call = 0; call < count; call += 1) {
    await completedRun(agent.run(INPUT, { tenant: PROBE_TENANT }));
  }
}

async function mcpHeadOfLine(bench: Bench, url: string): Promise<Metrics> {
  const exporter = new InMemorySpanExporter();
  const latencyNs = await withFakeProvider(bench, toolScript(MCP_ROUTED_TOOL, 1), { delayMs: 0 }, async (providers) => {
    const agent = mcpAgent(providers, url, tracerInto(exporter), 1);
    try {
      await probeCalls(agent, MCP_LATENCY_CALLS);
      const uncontendedNs = medianNs(elapsedNs(mcpCallSpans(exporter, MCP_LATENCY_CALLS)));
      exporter.reset();
      noteLoadavg(bench, "mcp_hol");
      const busy = Promise.allSettled(
        Array.from({ length: MCP_BUSY_CALLS }, () => agent.run(INPUT, { tenant: BUSY_TENANT })),
      );
      await sleep(MCP_PROBE_START_MS);
      await probeCalls(agent, MCP_PROBE_CALLS);
      requireAll(await busy, "completed");
      return uncontendedNs;
    } finally {
      await agent.close();
    }
  });
  const spans = mcpCallSpans(exporter, MCP_BUSY_CALLS + MCP_PROBE_CALLS);
  const tenants = tenantsByTrace(exporter.getFinishedSpans());
  const busyCalls = spans.filter((span) => tenantOf(span, tenants) === BUSY_TENANT).map(spanIntervalNs);
  const probes = spans.filter((span) => tenantOf(span, tenants) === PROBE_TENANT);
  return {
    mcp_hol_wait_ratio: holWaitRatio(elapsedNs(probes), latencyNs),
    mcp_hol_busy_queued_min: busyQueueFloor(
      busyCalls,
      probes.map((span) => spanIntervalNs(span)[0]),
      latencyNs,
    ),
  };
}

async function measureMcp(bench: Bench): Promise<Metrics> {
  const [overheadP99Ms, fastMaxConcurrency] = await withFakeMcp(bench, 0, (url) => mcpCallOverheadP99Ms(bench, url));
  const [headOfLine, slowMaxConcurrency] = await withFakeMcp(bench, MCP_CALL_DELAY_MS, (url) =>
    mcpHeadOfLine(bench, url),
  );
  return {
    mcp_overhead_p99_ms: overheadP99Ms,
    mcp_max_in_flight: Math.max(fastMaxConcurrency, slowMaxConcurrency),
    ...headOfLine,
  };
}

type MemoryDatasetName = keyof typeof MEMORY_DATASETS;

type QueryVector = { readonly text: string; readonly values: readonly number[] };

type MemoryDataset = {
  readonly memory: PostgresMemory;
  readonly pool: pg.Pool;
  readonly queries: readonly QueryVector[];
};

type TimedSearches = { readonly elapsedNs: bigint[]; readonly fallbacks: number };

function memoryTenant(number: number): string {
  return `t${number}`;
}

function memoryDatabaseDsn(serverDsn: string, name: MemoryDatasetName): string {
  const databaseUrl = new URL(serverDsn);
  databaseUrl.pathname = `/${MEMORY_DATABASE_PREFIX}${name}`;
  return databaseUrl.href;
}

async function withMemoryDataset<T>(
  bench: Bench,
  name: MemoryDatasetName,
  use: (dataset: MemoryDataset) => Promise<T>,
): Promise<T> {
  return withPool(memoryDatabaseDsn(bench.serverDsn, name), MEMORY_POOL_SIZE, async (pool) => {
    const loaded = await pool.query<{ rows: string }>(DATASET_ROWS, [name]);
    if (Number(loaded.rows.at(0)?.rows) !== MEMORY_DATASETS[name].rows) {
      throw new Error(`dataset ${name} is not loaded; run bench_memory_data.py --dataset ${name}`);
    }
    await pool.query(ENABLE_PREWARM);
    await pool.query(PREWARM_HNSW_INDEX);
    const { rows } = await pool.query<{ embedding: string }>(QUERY_VECTORS);
    const queries = rows.map(({ embedding }) => ({ text: embedding, values: JSON.parse(embedding) as number[] }));
    return use({ memory: new PostgresMemory(pool, { dimensions: MEMORY_DIMENSIONS }), pool, queries });
  });
}

async function requireItems(
  dataset: MemoryDataset,
  tenant: string,
  holds: (items: number) => boolean,
  path: string,
): Promise<void> {
  const { rows } = await dataset.pool.query<{ items: number }>(NAMESPACE_ITEMS, [tenant, MEMORY_NAMESPACE]);
  const items = rows.at(0)?.items;
  if (items === undefined || !holds(items)) {
    throw new Error(
      `namespace of tenant ${tenant} holds ${items} items, not the ${path} path around EXACT_SCAN_MAX_ITEMS ${EXACT_SCAN_MAX_ITEMS}`,
    );
  }
}

function onHnswPath(items: number): boolean {
  return items > EXACT_SCAN_MAX_ITEMS;
}

function atExactThreshold(items: number): boolean {
  return items === EXACT_SCAN_MAX_ITEMS;
}

function justOverExactThreshold(items: number): boolean {
  return items === EXACT_SCAN_MAX_ITEMS + 1;
}

async function timedSearches(
  dataset: MemoryDataset,
  tenant: string,
  count: number,
  k: number,
  filter: MemoryFilter | undefined,
): Promise<TimedSearches> {
  const elapsedNs: bigint[] = [];
  let fallbacks = 0;
  for (let index = 0; index < count; index += 1) {
    const query = dataset.queries[index % dataset.queries.length];
    const beganNs = process.hrtime.bigint();
    const hits = await dataset.memory.search(tenant, MEMORY_NAMESPACE, query.values, k, filter);
    elapsedNs.push(process.hrtime.bigint() - beganNs);
    fallbacks += hits.fallback ? 1 : 0;
  }
  return { elapsedNs, fallbacks };
}

async function warmedSearches(
  dataset: MemoryDataset,
  tenant: string,
  count: number,
  k: number,
  filter?: MemoryFilter,
): Promise<TimedSearches> {
  await timedSearches(dataset, tenant, dataset.queries.length, k, filter);
  return timedSearches(dataset, tenant, count, k, filter);
}

function writeBatch(runId: string, batch: number, queries: readonly QueryVector[]): MemoryRow[] {
  return Array.from({ length: WRITE_BATCH_ITEMS }, (_, item) => ({
    id: `${runId}-${batch}-${item}`,
    text: "bench write",
    metadata: { bucket: item },
    vector: queries[(batch * WRITE_BATCH_ITEMS + item) % queries.length].values,
  }));
}

async function writeP99Ms(dataset: MemoryDataset): Promise<number> {
  const runId = `bench-${randomUUID()}`;
  const elapsedNs: bigint[] = [];
  try {
    for (let batch = 0; batch < WRITE_BATCHES; batch += 1) {
      const rows = writeBatch(runId, batch, dataset.queries);
      const beganNs = process.hrtime.bigint();
      await dataset.memory.write(SEARCHED_TENANT, WRITE_NAMESPACE, rows, { runId });
      elapsedNs.push(process.hrtime.bigint() - beganNs);
    }
  } finally {
    await dataset.memory.delete(SEARCHED_TENANT, WRITE_NAMESPACE, { runIds: [runId] });
  }
  return p99Ms(elapsedNs);
}

function p99Ms(elapsedNs: readonly bigint[]): number {
  return Number(p99(elapsedNs)) / NS_PER_MS;
}

async function measureMemory(bench: Bench): Promise<Metrics> {
  const [searched, writeMs] = await withMemoryDataset(bench, "d100k", async (d100k) => {
    await requireItems(d100k, SEARCHED_TENANT, onHnswPath, "HNSW");
    noteLoadavg(bench, "mem_search_100k");
    const searches = await warmedSearches(d100k, SEARCHED_TENANT, MEMORY_SEARCHES, SEARCH_K);
    noteLoadavg(bench, "mem_write_10");
    return [searches, await writeP99Ms(d100k)] as const;
  });
  const [exact, filtered, small] = await withMemoryDataset(bench, "d1m", async (d1m) => {
    await requireItems(d1m, EXACT_TENANT, atExactThreshold, "exact");
    await requireItems(d1m, FILTERED_TENANT, onHnswPath, "HNSW");
    noteLoadavg(bench, "mem_exact_5k");
    const exactSearches = await warmedSearches(d1m, EXACT_TENANT, MEMORY_SEARCHES, SEARCH_K);
    noteLoadavg(bench, "mem_fallback_1m");
    const filteredSearches = await warmedSearches(d1m, FILTERED_TENANT, FALLBACK_SEARCHES, RECALL_K, FILTERED_BUCKET);
    await requireItems(d1m, SMALL_TENANT, justOverExactThreshold, "HNSW");
    noteLoadavg(bench, "mem_search_small_tenant_1m");
    const smallSearches = await warmedSearches(d1m, SMALL_TENANT, MEMORY_SEARCHES, SEARCH_K);
    return [exactSearches, filteredSearches, smallSearches] as const;
  });
  return {
    mem_search_100k_p99_ms: p99Ms(searched.elapsedNs),
    mem_write_10_p99_ms: writeMs,
    mem_exact_5k_p99_ms: p99Ms(exact.elapsedNs),
    mem_fallback_1m_p99_ms: p99Ms(filtered.elapsedNs),
    mem_fallback_rate_1m: filtered.fallbacks / FALLBACK_SEARCHES,
    mem_search_small_tenant_1m_p99_ms: p99Ms(small.elapsedNs),
  };
}

async function exactNearestOf(
  dataset: MemoryDataset,
  tenant: string,
  query: QueryVector,
  k: number,
  filter: MemoryFilter | undefined,
): Promise<ScoredId[]> {
  const statement = filter === undefined ? EXACT_NEAREST_ALL : EXACT_NEAREST_FILTERED;
  const contained = filter === undefined ? [] : [JSON.stringify(filter)];
  return inTransaction(dataset.pool, BEGIN_READ_ONLY, async (client) => {
    await client.query(NO_INDEX_SCANS);
    const { rows } = await client.query(statement, [tenant, MEMORY_NAMESPACE, query.text, k, ...contained]);
    return rows.map((row) => [String(row["id"]), Number(row["score"])] as const);
  });
}

async function recallSearches(
  dataset: MemoryDataset,
  tenantOfQuery: (index: number) => string,
  filter?: MemoryFilter,
  k: number = RECALL_K,
): Promise<SearchOutcome[]> {
  const searches: SearchOutcome[] = [];
  for (const [index, query] of dataset.queries.entries()) {
    const tenant = tenantOfQuery(index);
    const hits = await dataset.memory.search(tenant, MEMORY_NAMESPACE, query.values, k, filter);
    const found = hits.map(({ id, score }) => [id, score] as const);
    searches.push({ found, exact: await exactNearestOf(dataset, tenant, query, k, filter) });
  }
  return searches;
}

async function measureRecall(bench: Bench): Promise<Metrics> {
  const exactPath = await withMemoryDataset(bench, "d10k", (d10k) =>
    recallSearches(d10k, (index) => memoryTenant(index % MEMORY_DATASETS.d10k.tenants)),
  );
  const hnswPath = await withMemoryDataset(bench, "d60k", async (d60k) => {
    await requireItems(d60k, SEARCHED_TENANT, onHnswPath, "HNSW");
    return recallSearches(d60k, () => SEARCHED_TENANT);
  });
  const oneNamespace = await withMemoryDataset(bench, "d100k", async (d100k) => {
    await requireItems(d100k, SEARCHED_TENANT, onHnswPath, "HNSW");
    return recallSearches(d100k, () => SEARCHED_TENANT);
  });
  const [filtered, small, smallTop] = await withMemoryDataset(bench, "d1m", async (d1m) => {
    await requireItems(d1m, FILTERED_TENANT, onHnswPath, "HNSW");
    const filteredSearches = await recallSearches(d1m, () => FILTERED_TENANT, FILTERED_BUCKET);
    await requireItems(d1m, SMALL_TENANT, justOverExactThreshold, "HNSW");
    const smallSearches = await recallSearches(d1m, () => SMALL_TENANT);
    return [filteredSearches, smallSearches, await recallSearches(d1m, () => SMALL_TENANT, undefined, SEARCH_K)] as const;
  });
  return {
    recall10_d10k: meanRecall(exactPath, RECALL_K),
    recall10_d60k: meanRecall(hnswPath, RECALL_K),
    recall10_d100k: meanRecall(oneNamespace, RECALL_K),
    recall10_d1m_filtered: meanRecall(filtered, RECALL_K),
    recall10_d1m_small_tenant: meanRecall(small, RECALL_K),
    recall5_d1m_small_tenant: meanRecall(smallTop, SEARCH_K),
    min_k_matching_pct: minKMatchingPct([
      ...exactPath,
      ...hnswPath,
      ...oneNamespace,
      ...filtered,
      ...small,
      ...smallTop,
    ]),
  };
}

function allowing(tools: readonly (Tool | AgentTool)[]): Permissions {
  return { allow: tools.map((each) => ({ tool: each.name })) };
}

function delegatingTo(agent: Agent, asToolName: string): AgentTool {
  return agent.asTool({ name: asToolName, description: `Hand one task over through ${asToolName}` });
}

function composedAgent(
  name: string,
  instructions: string,
  tools: readonly (Tool | AgentTool)[],
  providers: Providers,
  store: Store,
  steps: number,
  tracer?: Tracer,
): Agent {
  const delegates = tools.some((each) => each instanceof AgentTool);
  return new Agent({
    name,
    model: MODEL,
    instructions,
    tools,
    fallback: [FALLBACK_MODEL],
    store,
    providers,
    budgets: budgetsAbove(steps),
    ...(tracer === undefined ? {} : { tracer, captureContent: true }),
    ...(delegates ? { permissions: allowing(tools) } : {}),
  });
}

function budgetsAbove(steps: number): Budgets {
  const budget = BUDGET_HEADROOM * steps;
  return { steps: budget, modelCalls: budget, toolCallsPerTool: budget };
}

function effectRecorder(keys: string[]): Tool {
  return tool({
    name: "record_effect",
    description: "",
    execute: async (_args, context: ToolContext) => {
      keys.push(context.idempotencyKey);
      return "recorded";
    },
  });
}

function tickRecorder(enteredNs: bigint[]): Tool {
  return tool({
    name: "tick",
    description: "",
    execute: async () => {
      enteredNs.push(process.hrtime.bigint());
      return "tick";
    },
  });
}

function holdRecorder(held: Array<readonly [bigint, bigint]>): Tool {
  return tool({
    name: "hold",
    description: "",
    execute: async () => {
      const beganNs = process.hrtime.bigint();
      await sleep(WORKFLOW_HOLD_MS);
      held.push([beganNs, process.hrtime.bigint()]);
      return "held";
    },
  });
}

function treeComplete(result: Settled, children: number): boolean {
  return (
    result.status === "fulfilled" &&
    result.value.status === "completed" &&
    result.value.children.length === children &&
    result.value.children.every((child) => child.status === "completed")
  );
}

function totalFaults(faults: readonly JournalFaults[]): JournalFaults {
  return {
    lost: faults.reduce((total, each) => total + each.lost, 0),
    duplicate: faults.reduce((total, each) => total + each.duplicate, 0),
  };
}

async function journalFaultsOf(store: Store, runId: string, tenant: string): Promise<JournalFaults> {
  const journal = await store.load(tenant, runId);
  return journal === undefined ? { lost: 1, duplicate: 0 } : journalFaults(journal.entries);
}

async function treeFaults(store: Store, runId: string, tenant: string, result: Settled): Promise<JournalFaults> {
  const children = result.status === "fulfilled" ? result.value.children : [];
  const runIds = [runId, ...children.map((child) => child.runId)];
  const faults: JournalFaults[] = [];
  for (const each of runIds) {
    faults.push(await journalFaultsOf(store, each, tenant));
  }
  return totalFaults(faults);
}

async function measureTreeLoad(bench: Bench): Promise<Metrics> {
  const canaries = tenantCanaries();
  const tenants = [...canaries.keys()];
  const runIds = newRunIds(CONCURRENT_RUNS);
  const tenantByRun = new Map(runIds.map((runId, index) => [runId, tenants[index % TENANTS]]));
  const kindByRun = new Map(runIds.map((runId, index) => [runId, loadKind(index)]));
  const effectKeys: string[] = [];
  const recordEffect = effectRecorder(effectKeys);
  const scripts = new ScriptsByInstructions({
    [INSTRUCTIONS]: toolScript(ping.name, LOAD_STEPS),
    [LEAD_INSTRUCTIONS]: delegatingScript(ping.name, LOAD_STEPS - 1, HELPER_TOOL),
    [HELPER_INSTRUCTIONS]: toolScript(recordEffect.name, CHILD_STEPS),
  });
  const exporter = new InMemorySpanExporter();
  const tracer = tracerInto(exporter);
  const options = { delayMs: STEP_DELAY_MS, rateLimitEvery: RATE_LIMIT_EVERY };
  const [outcome, faults, rows, logBlobs] = await withFakeProvider(bench, scripts, options, (providers) =>
    withPostgresStore(bench, async (store, pool) => {
      const helper = composedAgent("helper", HELPER_INSTRUCTIONS, [recordEffect], providers, store, CHILD_STEPS, tracer);
      const lead = composedAgent(
        "lead",
        LEAD_INSTRUCTIONS,
        [ping, delegatingTo(helper, HELPER_TOOL)],
        providers,
        store,
        LOAD_STEPS + CHILD_STEPS,
        tracer,
      );
      const plain = composedAgent("bench", INSTRUCTIONS, [ping], providers, store, LOAD_STEPS, tracer);
      const fanOut = Array.from({ length: WORKFLOW_FAN_OUT }, (_, index) =>
        toolStep(`t${index}`, ping, { input: "/input/args" }),
      );
      const workflow = new Workflow({
        name: "fan",
        steps: [parallel("fan", fanOut), agentStep("summarize", helper, { input: "/input/text" })],
        maxConcurrency: WORKFLOW_FAN_OUT,
        budgets: budgetsAbove(WORKFLOW_FAN_OUT),
        store,
        tracer,
        captureContent: true,
      });
      const start: StartRun = (runId) => {
        const tenant = tenantByRun.get(runId) ?? DEFAULT_TENANT;
        const text = `${INPUT} ${canaries.get(tenant)}`;
        const kind = kindByRun.get(runId);
        if (kind === "workflow") {
          return workflow.run({ text, args: {} }, { runId, tenant });
        }
        return (kind === "lead" ? lead : plain).run(text, { runId, tenant });
      };
      noteLoadavg(bench, "tree_load");
      const [loaded, logged] = await withLogCapture(() => driveLoad(start, runIds));
      const loadedFaults = await Promise.all(
        runIds.map((runId, index) =>
          treeFaults(store, runId, tenantByRun.get(runId) ?? DEFAULT_TENANT, loaded.results[index]),
        ),
      );
      const { rows: stored } = await pool.query<{ tenant: string; entry: string }>(ROWS_QUERY);
      return [loaded, loadedFaults, stored, logged] as const;
    }),
  );
  const canaryBytes = new Map([...canaries].map(([tenant, canary]) => [tenant, Buffer.from(canary)]));
  const rowBlobs = rows.map((row) => [row.tenant, Buffer.from(row.entry)] as const);
  const tracedBlobs = spanBlobs(exporter.getFinishedSpans());
  requireOwnCanaries(rowBlobs, canaryBytes, "store rows");
  requireOwnCanaries(tracedBlobs, canaryBytes, "spans");
  requireChildEffects(
    effectKeys,
    CHILD_STEPS * [...kindByRun.values()].reduce((children, kind) => children + CHILDREN_OF[kind], 0),
  );
  const complete = runIds.filter((runId, index) =>
    treeComplete(outcome.results[index], CHILDREN_OF[kindByRun.get(runId) ?? "plain"]),
  ).length;
  const total = totalFaults(faults);
  return {
    complete_pct: (PERCENT * complete) / CONCURRENT_RUNS,
    lost_entries: total.lost,
    duplicate_entries: total.duplicate,
    duplicate_child_effects: duplicateEffects(effectKeys),
    child_effects: effectKeys.length,
    canary_hits: crossTenantCanaryHits([...rowBlobs, ...tracedBlobs, ...logBlobs], canaryBytes),
  };
}

function shortChildScripts(childTool: string, childSteps: number): ScriptsByInstructions {
  return new ScriptsByInstructions({
    [LEAD_INSTRUCTIONS]: delegatingScript(ping.name, 0, HELPER_TOOL),
    [HELPER_INSTRUCTIONS]: toolScript(childTool, childSteps),
  });
}

function delegatingLead(providers: Providers, store: Store, childTool: Tool, childSteps: number): Agent {
  const helper = composedAgent("helper", HELPER_INSTRUCTIONS, [childTool], providers, store, childSteps);
  return composedAgent(
    "lead",
    LEAD_INSTRUCTIONS,
    [delegatingTo(helper, HELPER_TOOL)],
    providers,
    store,
    childSteps + 1,
  );
}

function onlyChild(result: RunResult): string {
  const [child] = result.children;
  if (result.children.length !== 1 || child === undefined) {
    throw new Error(`lead run started ${result.children.length} children, not 1`);
  }
  return child.runId;
}

async function parentBytesPerChild(bench: Bench, childSteps: number): Promise<readonly [number, number]> {
  return withFakeProvider(bench, shortChildScripts(ping.name, childSteps), { delayMs: 0 }, async (providers) => {
    const store = new InMemoryStore();
    const result = await completedRun(delegatingLead(providers, store, ping, childSteps).run(INPUT));
    const parent = await store.load(DEFAULT_TENANT, result.runId);
    const child = await store.load(DEFAULT_TENANT, onlyChild(result));
    if (parent === undefined || child === undefined) {
      throw new Error("the lead or its child left no journal");
    }
    return [Math.max(...childEntryBytes(parent.entries).values()), child.entries.length] as const;
  });
}

async function composedBytesPerEntryOverhead(bench: Bench): Promise<number> {
  const scripts = shortChildScripts(ping.name, SHORT_CHILD_STEPS);
  return withFakeProvider(bench, scripts, { delayMs: 0 }, (providers) =>
    withPostgresStore(bench, async (store, pool) => {
      const lead = delegatingLead(providers, store, ping, SHORT_CHILD_STEPS);
      requireAll(await Promise.allSettled(Array.from({ length: OVERHEAD_RUNS }, () => lead.run(INPUT))), "completed");
      return pgBytesPerEntryOverhead(pool);
    }),
  );
}

async function measureJournalGrowth(bench: Bench): Promise<Metrics> {
  noteLoadavg(bench, "journal_growth");
  const [shortBytes, shortEntries] = await parentBytesPerChild(bench, SHORT_CHILD_STEPS);
  const [longBytes, longEntries] = await parentBytesPerChild(bench, LONG_CHILD_STEPS);
  if (longEntries < LONG_CHILD_MIN_ENTRIES) {
    throw new Error(`long child has ${longEntries} entries, needs ${LONG_CHILD_MIN_ENTRIES}`);
  }
  noteLoadavg(bench, "composed_overhead");
  return {
    parent_bytes_per_child_10: shortBytes,
    parent_bytes_per_child_1000: longBytes,
    short_child_entries: shortEntries,
    long_child_entries: longEntries,
    bytes_per_entry_overhead: await composedBytesPerEntryOverhead(bench),
  };
}

function fetchingScript(asToolOrFinal: ScriptCall): object {
  return callsScript([...Array.from({ length: TREE_STEPS_PER_RUN }, () => toolCall(fetchPage.name)), asToolOrFinal]);
}

async function treeEntries(root: Agent, runId: string, store: Store): Promise<number> {
  const runIds = await root.treeRunIds(runId);
  if (runIds.length !== TREE_DEPTH) {
    throw new Error(`tree holds ${runIds.length} runs, not ${TREE_DEPTH}`);
  }
  let entries = 0;
  for (const each of runIds) {
    entries += (await store.load(DEFAULT_TENANT, each))?.entries.length ?? 0;
  }
  return entries;
}

async function suspendedRun(run: Promise<RunResult>): Promise<RunResult> {
  const result = await run;
  if (result.status !== "suspended") {
    throw new Error(`run ${result.runId} is ${result.status}, not suspended`);
  }
  return result;
}

async function treeResumeP99Ms(bench: Bench): Promise<readonly [number, number]> {
  const scripts = new ScriptsByInstructions({
    [ROOT_INSTRUCTIONS]: fetchingScript(delegateCall(MID_TOOL)),
    [MID_INSTRUCTIONS]: fetchingScript(delegateCall(LEAF_TOOL)),
    [LEAF_INSTRUCTIONS]: fetchingScript(toolCall(transfer.name)),
  });
  const nodeSteps = TREE_STEPS_PER_RUN + 1;
  return withFakeProvider(bench, scripts, { delayMs: 0 }, (providers) =>
    withPostgresStore(bench, async (store) => {
      const leaf = composedAgent("leaf", LEAF_INSTRUCTIONS, [fetchPage, transfer], providers, store, nodeSteps);
      const mid = composedAgent(
        "mid",
        MID_INSTRUCTIONS,
        [fetchPage, delegatingTo(leaf, LEAF_TOOL)],
        providers,
        store,
        2 * nodeSteps,
      );
      const root = composedAgent(
        "root",
        ROOT_INSTRUCTIONS,
        [fetchPage, delegatingTo(mid, MID_TOOL)],
        providers,
        store,
        TREE_DEPTH * nodeSteps,
      );
      const stored = await suspendedRun(root.run(INPUT));
      const entries = await treeEntries(root, stored.runId, store);
      if (entries < RESUME_MIN_ENTRIES) {
        throw new Error(`stored tree has ${entries} entries, needs ${RESUME_MIN_ENTRIES}`);
      }
      noteLoadavg(bench, "tree_resume");
      const samples: bigint[] = [];
      for (let resume = 0; resume < RESUMES; resume += 1) {
        const beganNs = process.hrtime.bigint();
        await suspendedRun(root.resume(stored.runId));
        samples.push(process.hrtime.bigint() - beganNs);
      }
      return [Number(p99(samples)) / NS_PER_MS, entries] as const;
    }),
  );
}

async function suspendTrees(lead: Agent): Promise<void> {
  const results = await Promise.allSettled(Array.from({ length: CONCURRENT_RUNS }, () => lead.run(INPUT)));
  requireAll(results, "suspended");
  for (const result of results) {
    if (result.status === "fulfilled") {
      onlyChild(result.value);
    }
  }
}

async function suspendedTreeRssKibPerRun(bench: Bench): Promise<number> {
  const collectGarbage = requiredGc();
  return withFakeProvider(bench, shortChildScripts(transfer.name, 1), { delayMs: 0 }, async (providers) => {
    noteLoadavg(bench, "suspended_trees");
    await suspendTrees(delegatingLead(providers, new InMemoryStore(), transfer, 1));
    const lead = delegatingLead(providers, new InMemoryStore(), transfer, 1);
    collectGarbage();
    const baselineKib = rssKib();
    await suspendTrees(lead);
    collectGarbage();
    return (rssKib() - baselineKib) / (CONCURRENT_RUNS * RUNS_PER_SUSPENDED_TREE);
  });
}

async function measureTreeResume(bench: Bench): Promise<Metrics> {
  const [resumeMs, entries] = await treeResumeP99Ms(bench);
  return {
    tree_resume_p99_ms: resumeMs,
    tree_resume_entries: entries,
    tree_rss_kib_per_suspended_run: await suspendedTreeRssKibPerRun(bench),
  };
}

async function workflowStepIntervalsNs(): Promise<bigint[]> {
  const enteredNs: bigint[] = [];
  const tick = tickRecorder(enteredNs);
  const chain = new Workflow({
    name: "chain",
    steps: Array.from({ length: WORKFLOW_CHAIN_STEPS }, (_, index) =>
      toolStep(`s${String(index).padStart(2, "0")}`, tick, { input: "/input" }),
    ),
    budgets: budgetsAbove(WORKFLOW_CHAIN_STEPS),
  });
  const intervalsNs: bigint[] = [];
  await completedRun(chain.run({}));
  for (let run = 0; run < WORKFLOW_RUNS; run += 1) {
    enteredNs.length = 0;
    await completedRun(chain.run({}));
    intervalsNs.push(...enteredNs.slice(1).map((enteredAt, index) => enteredAt - enteredNs[index]));
  }
  return intervalsNs;
}

async function workflowInFlightPeaks(): Promise<number[]> {
  const held: Array<readonly [bigint, bigint]> = [];
  const fan = new Workflow({
    name: "fan",
    steps: [forEach("each", "/input/items", toolStep("hold", holdRecorder(held), { input: "/item" }))],
    maxConcurrency: WORKFLOW_CAP,
    budgets: budgetsAbove(WORKFLOW_FAN_ITEMS),
  });
  const items = { items: Array.from({ length: WORKFLOW_FAN_ITEMS }, () => ({})) };
  const peaks: number[] = [];
  for (let run = 0; run < WORKFLOW_RUNS; run += 1) {
    held.length = 0;
    await completedRun(fan.run(items));
    peaks.push(peakInFlight(held));
  }
  if (Math.max(...peaks) < WORKFLOW_CAP) {
    throw new Error(`fan-out peaked at ${Math.max(...peaks)} in flight, never at the cap ${WORKFLOW_CAP}`);
  }
  return peaks;
}

async function measureWorkflowScheduling(bench: Bench): Promise<Metrics> {
  noteLoadavg(bench, "workflow_step");
  const intervalsNs = await workflowStepIntervalsNs();
  noteLoadavg(bench, "workflow_cap");
  const peaks = await workflowInFlightPeaks();
  return {
    wf_step_p99_ms: Number(p99(intervalsNs)) / NS_PER_MS,
    wf_in_flight_peak: Math.max(...peaks),
    wf_runs_within_cap: peaks.filter((peak) => peak <= WORKFLOW_CAP).length,
  };
}

function besideRunningChild(agent: Agent, parent: Workflow): ConsumeStream {
  return async (arrivals, delayS) => {
    let parentRun: Promise<Settled[]>;
    try {
      await sleep(delayS * MS_PER_S);
      parentRun = Promise.allSettled([parent.run(CHILD_INPUT)]);
      await sleep(STREAM_CHILD_HEAD_START_MS);
    } catch (error) {
      arrivals.abandon();
      throw error;
    }
    const outcome = await consumeStream(agent, arrivals, 0);
    const settled = await parentRun;
    requireAll(settled, "completed");
    for (const result of settled) {
      if (result.status === "fulfilled") {
        onlyChild(result.value);
      }
    }
    return outcome;
  };
}

async function measureStreamsBesideChildren(bench: Bench): Promise<Metrics> {
  const script = { steps: [], final: STREAM_TEXT, usage: SCRIPT_USAGE };
  const childScript = new ScriptsByInstructions({ [HELPER_INSTRUCTIONS]: callsScript([]) });
  return withFakeProvider(bench, script, { delayMs: 0, streamPieces: STREAM_PIECES }, (streamProviders) =>
    withFakeProvider(bench, childScript, { delayMs: STEP_DELAY_MS }, async (childProviders) => {
      const agent = streamAgent(streamProviders);
      const helper = composedAgent("helper", HELPER_INSTRUCTIONS, [], childProviders, new InMemoryStore(), 1);
      const parent = new Workflow({ name: "beside", steps: [agentStep("child", helper, { input: "/input" })] });
      await streamBatch(besideRunningChild(agent, parent), STREAM_WARMUP);
      noteLoadavg(bench, "streams_beside_children");
      const [outcomes, growthKib] = await streamBatch(besideRunningChild(agent, parent), STREAMS);
      return Object.fromEntries(
        Object.entries(streamMetrics(outcomes, growthKib)).map(([name, value]) => [`child_${name}`, value]),
      );
    }),
  );
}

type SeededRun = {
  readonly runId: string;
  readonly parentRunId: string | null;
  readonly parentEffect: number | null;
};

function purgeTreeRoot(tree: number): string {
  return `tree-${String(tree).padStart(PURGE_TREE_ID_DIGITS, "0")}`;
}

function purgeTreeRuns(tree: number): SeededRun[] {
  const root = purgeTreeRoot(tree);
  return [
    { runId: root, parentRunId: null, parentEffect: null },
    ...Array.from({ length: PURGE_TREE_CHILDREN }, (_, child) => ({
      runId: `${root}-child-${child}`,
      parentRunId: root,
      parentEffect: child,
    })),
  ];
}

function seedSqlitePurgeTrees(path: string, runs: readonly SeededRun[], closedAtMs: number): void {
  const database = new DatabaseSync(path);
  try {
    database.exec("BEGIN");
    const insertRun = database.prepare(SEED_SQLITE_RUN);
    for (const { runId, parentRunId, parentEffect } of runs) {
      insertRun.run(DEFAULT_TENANT, runId, PURGE_RUN_ENTRIES, parentRunId, parentEffect, closedAtMs, closedAtMs);
    }
    database.prepare(SEED_SQLITE_ENTRIES).run(PURGE_RUN_ENTRIES, PURGE_ENTRY);
    database.exec("COMMIT");
    database.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  } finally {
    database.close();
  }
}

async function seedPostgresPurgeTrees(pool: pg.Pool, runs: readonly SeededRun[], closedAtMs: number): Promise<void> {
  await pool.query(SEED_PG_RUNS, [
    DEFAULT_TENANT,
    PURGE_RUN_ENTRIES,
    runs.map(({ runId }) => runId),
    runs.map(({ parentRunId }) => parentRunId),
    runs.map(({ parentEffect }) => parentEffect),
    closedAtMs,
  ]);
  await pool.query(SEED_PG_ENTRIES, [PURGE_RUN_ENTRIES, PURGE_ENTRY]);
}

async function timedMs<T>(work: () => Promise<T>): Promise<readonly [T, number]> {
  const beganNs = process.hrtime.bigint();
  const result = await work();
  return [result, Number(process.hrtime.bigint() - beganNs) / NS_PER_MS];
}

async function purgeBatchMs(store: RunCatalog, closedBeforeMs: number): Promise<number> {
  const [batch, elapsedMs] = await timedMs(() =>
    store.purgeClosed(DEFAULT_TENANT, closedBeforeMs, undefined, DEFAULT_PURGE_BATCH),
  );
  if (batch.deleted !== DEFAULT_PURGE_BATCH) {
    throw new Error(`purge batch deleted ${batch.deleted} trees, not ${DEFAULT_PURGE_BATCH}`);
  }
  return elapsedMs;
}

async function treeDeleteMs(store: RunCatalog, rootRunId: string): Promise<number> {
  const [found, elapsedMs] = await timedMs(() => store.deleteTree(DEFAULT_TENANT, rootRunId));
  if (!found) {
    throw new Error(`tree ${rootRunId} was not in the store`);
  }
  return elapsedMs;
}

async function sqliteEraseMs(
  bench: Bench,
  runs: readonly SeededRun[],
  closedAtMs: number,
): Promise<readonly [number, number]> {
  const path = join(bench.scratch, "purge.sqlite3");
  const store = new SqliteStore(path);
  try {
    await store.createSchema();
    seedSqlitePurgeTrees(path, runs, closedAtMs);
    noteLoadavg(bench, "sqlite_purge");
    const batchMs = await purgeBatchMs(store, closedAtMs + 1);
    return [batchMs, await treeDeleteMs(store, purgeTreeRoot(PURGE_TREES - 1))];
  } finally {
    await store.close();
  }
}

async function measurePurge(bench: Bench): Promise<Metrics> {
  const runs = Array.from({ length: PURGE_TREES }, (_, tree) => purgeTreeRuns(tree)).flat();
  const closedAtMs = Date.now();
  const [sqliteBatchMs, sqliteDeleteMs] = await sqliteEraseMs(bench, runs, closedAtMs);
  const pgBatchMs = await withPostgresStore(bench, async (store, pool) => {
    await seedPostgresPurgeTrees(pool, runs, closedAtMs);
    noteLoadavg(bench, "pg_purge");
    return purgeBatchMs(store, closedAtMs + 1);
  });
  return {
    sqlite_purge_batch_ms: sqliteBatchMs,
    sqlite_tree_delete_ms: sqliteDeleteMs,
    pg_purge_batch_ms: pgBatchMs,
  };
}

type MeasureOne = (bench: Bench) => Promise<Metrics>;

const MEASURED_BY: ReadonlyArray<readonly [readonly Measurement[], MeasureOne]> = [
  [["streams"], measureStreams],
  [["streams_beside_children"], measureStreamsBesideChildren],
  [STEADY_LOAD_MEASUREMENTS, measureSteadyLoad],
  [["rate_limited_load"], measureRateLimitedLoad],
  [["suspended_rss"], measureSuspendedRss],
  [["resume"], measureResume],
  [["tracing_overhead"], measureTracingOverhead],
  [["tenant_load"], measureTenantLoad],
  [["mcp"], measureMcp],
  [["memory"], measureMemory],
  [["recall"], measureRecall],
  [["tree_load"], measureTreeLoad],
  [["journal_growth"], measureJournalGrowth],
  [["tree_resume"], measureTreeResume],
  [["workflow_scheduling"], measureWorkflowScheduling],
  [["purge"], measurePurge],
];

async function measure(bench: Bench, selected: ReadonlySet<Measurement>): Promise<Metrics> {
  const metrics: Metrics = {};
  for (const [measurements, measureOne] of MEASURED_BY) {
    if (measurements.some((measurement) => selected.has(measurement))) {
      Object.assign(metrics, await measureOne(bench));
    }
  }
  return selectedMetrics(metrics, selected);
}

type Configuration = { readonly selected: Set<Measurement>; readonly scale: number; readonly serverDsn: string };

function configuration(argv: readonly string[]): Configuration {
  const { values } = parseArgs({ args: [...argv], options: { only: { type: "string" } } });
  const selected = parseOnly(values.only);
  const scale = budgetScale(process.env[BUDGET_SCALE_VAR]);
  const serverDsn = requiredDsn(process.env[PG_DSN_VAR]);
  if (selected.has("suspended_rss") || selected.has("streams")) {
    requiredGc();
  }
  return { selected, scale, serverDsn };
}

function configurationOrExit(argv: readonly string[]): Configuration | undefined {
  try {
    return configuration(argv);
  } catch (invalid) {
    if (invalid instanceof RangeError || (invalid instanceof TypeError && "code" in invalid)) {
      console.error(invalid.message);
      return undefined;
    }
    throw invalid;
  }
}

async function main(argv: readonly string[]): Promise<number> {
  const config = configurationOrExit(argv);
  if (config === undefined) {
    return INVALID_CONFIGURATION;
  }
  const scratch = mkdtempSync(join(tmpdir(), "hawser-agents-bench-"));
  const bench: Bench = { serverDsn: config.serverDsn, scratch, loadavg: {} };
  let metrics: Metrics;
  try {
    metrics = await measure(bench, config.selected);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
  console.log(JSON.stringify({ lang: LANG, ...metrics, loadavg: bench.loadavg }));
  const exceeded = overBudget(metrics, config.scale);
  const missed = shortOfLoadTarget(metrics);
  if (exceeded.length > 0) {
    console.error(`over budget: ${exceeded.join(", ")}`);
  }
  if (missed.length > 0) {
    console.error(`load target not reached: ${missed.join(", ")}`);
  }
  return exceeded.length > 0 || missed.length > 0 ? OVER_BUDGET : 0;
}

if (import.meta.main) {
  process.exitCode = await main(process.argv.slice(2));
}
