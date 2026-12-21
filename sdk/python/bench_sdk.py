import argparse
import asyncio
import base64
import gc
import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Literal

import asyncpg
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import Tracer

from bench import (
    BUDGET_SCALE_VAR,
    INVALID_CONFIGURATION,
    OVER_BUDGET,
    PERCENT,
    budget_scale,
    p99,
)
from bench_memory_data import (
    DATASETS,
    DIMENSIONS,
    NAMESPACE,
    QUERIES,
    database_dsn,
    tenant_name,
)
from hawser_agents import (
    Agent,
    AgentTool,
    Budgets,
    Done,
    InMemoryStore,
    McpHttp,
    MemoryFilter,
    MemoryRow,
    Permissions,
    PostgresMemory,
    PostgresStore,
    ProviderConfig,
    Providers,
    Rule,
    RunResult,
    SQLiteStore,
    TextDelta,
    ToolContext,
    Workflow,
    agent_step,
    for_each,
    parallel,
    tool,
    tool_step,
)
from hawser_agents.core import JOURNAL_V2
from hawser_agents.memory import EXACT_SCAN_MAX_ITEMS
from hawser_agents.stores.contract import (
    DEFAULT_PURGE_BATCH,
    DEFAULT_TENANT,
    Journal,
    Parent,
    RunCatalog,
    Store,
    purge_cutoff_ms,
)
from hawser_agents.tools import Tool
from hawser_agents.tracing import MCP_SERVER_ATTRIBUTE, TENANT_ATTRIBUTE
from postgres_database import temporary_database

LoadKind = Literal["lead", "workflow", "plain"]
LANG = "python"
PG_DSN_VAR = "HAWSER_AGENTS_PG_DSN"
MEASUREMENTS = (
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
)
STEADY_LOAD_MEASUREMENTS = frozenset(
    {"append_latency", "append_throughput", "entry_overhead", "append_cost"}
)
METRICS_BY_MEASUREMENT: Mapping[str, tuple[str, ...]] = {
    "append_latency": ("pg_append_p99_ms", "sqlite_append_p99_ms"),
    "append_throughput": ("pg_entries_per_s", "sqlite_entries_per_s"),
    "rate_limited_load": (
        "load_runs_completed",
        "load_runs_suspended",
        "load_lost_or_duplicate",
    ),
    "suspended_rss": ("rss_kib_per_suspended_run",),
    "resume": ("resume_1000_p99_ms",),
    "entry_overhead": ("pg_bytes_per_entry_overhead", "sqlite_file_bytes"),
    "tracing_overhead": ("tracing_step_p99_delta_ms",),
    "append_cost": (
        "pg_append_p99_ms",
        "sqlite_append_p99_ms",
        "pg_bytes_per_entry_overhead",
    ),
    "tenant_load": (
        "tenant_runs_completed",
        "tenant_lost_or_duplicate",
        "cross_tenant_canary_hits",
    ),
    "streams": (
        "stream_first_delta_overhead_p99_ms",
        "stream_rss_kib_per_active",
        "stream_order_defects",
        "stream_cpu_ms_per_stream",
    ),
    "mcp": (
        "mcp_overhead_p99_ms",
        "mcp_max_in_flight",
        "mcp_hol_wait_ratio",
        "mcp_hol_busy_queued_min",
    ),
    "memory": (
        "mem_search_100k_p99_ms",
        "mem_write_10_p99_ms",
        "mem_exact_5k_p99_ms",
        "mem_fallback_1m_p99_ms",
        "mem_fallback_rate_1m",
        "mem_search_small_tenant_1m_p99_ms",
    ),
    "recall": (
        "recall10_d10k",
        "recall10_d60k",
        "recall10_d100k",
        "recall10_d1m_filtered",
        "recall10_d1m_small_tenant",
        "recall5_d1m_small_tenant",
        "min_k_matching_pct",
    ),
    "tree_load": (
        "complete_pct",
        "lost_entries",
        "duplicate_entries",
        "duplicate_child_effects",
        "child_effects",
        "canary_hits",
    ),
    "journal_growth": (
        "parent_bytes_per_child_10",
        "parent_bytes_per_child_1000",
        "short_child_entries",
        "long_child_entries",
        "bytes_per_entry_overhead",
    ),
    "tree_resume": (
        "tree_resume_p99_ms",
        "tree_resume_entries",
        "tree_rss_kib_per_suspended_run",
    ),
    "workflow_scheduling": (
        "wf_step_p99_ms",
        "wf_in_flight_peak",
        "wf_runs_within_cap",
    ),
    "streams_beside_children": (
        "child_stream_first_delta_overhead_p99_ms",
        "child_stream_rss_kib_per_active",
        "child_stream_order_defects",
        "child_stream_cpu_ms_per_stream",
    ),
    "purge": (
        "sqlite_purge_batch_ms",
        "sqlite_tree_delete_ms",
        "pg_purge_batch_ms",
    ),
}

CONCURRENT_RUNS = 1_000
LOAD_GC_YOUNG_THRESHOLD = 5_000
LOAD_GC_MIDDLE_THRESHOLD = 1_000
LOAD_GC_OLD_THRESHOLD = 1_000
LOAD_GC_THRESHOLDS: tuple[int, int, int] = (
    LOAD_GC_YOUNG_THRESHOLD,
    LOAD_GC_MIDDLE_THRESHOLD,
    LOAD_GC_OLD_THRESHOLD,
)
APPEND_P99_BUDGET_MS = 20.0
MCP_BUSY_QUEUED_TARGET = 500
MEMORY_SEARCH_P99_BUDGET_MS = 50.0
MEMORY_WRITE_P99_BUDGET_MS = 30.0
RECALL_FLOOR = 0.95
PARENT_BYTES_PER_CHILD_BUDGET = 1_024.0
WORKFLOW_STEP_P99_BUDGET_MS = 1.0
WORKFLOW_CAP = 8
WORKFLOW_RUNS = 100
CEILINGS: Mapping[str, float] = {
    "pg_append_p99_ms": APPEND_P99_BUDGET_MS,
    "sqlite_append_p99_ms": APPEND_P99_BUDGET_MS,
    "load_lost_or_duplicate": 0.0,
    "rss_kib_per_suspended_run": 64.0,
    "resume_1000_p99_ms": 100.0,
    "pg_bytes_per_entry_overhead": 512.0,
    "tracing_step_p99_delta_ms": 0.5,
    "tenant_lost_or_duplicate": 0.0,
    "cross_tenant_canary_hits": 0.0,
    "stream_first_delta_overhead_p99_ms": 5.0,
    "stream_rss_kib_per_active": 256.0,
    "stream_order_defects": 0.0,
    "mcp_overhead_p99_ms": 5.0,
    "mcp_max_in_flight": 16.0,
    "mcp_hol_wait_ratio": 2.0,
    "mem_search_100k_p99_ms": MEMORY_SEARCH_P99_BUDGET_MS,
    "mem_write_10_p99_ms": MEMORY_WRITE_P99_BUDGET_MS,
    "mem_exact_5k_p99_ms": MEMORY_SEARCH_P99_BUDGET_MS,
    "mem_search_small_tenant_1m_p99_ms": MEMORY_SEARCH_P99_BUDGET_MS,
    "lost_entries": 0.0,
    "duplicate_entries": 0.0,
    "duplicate_child_effects": 0.0,
    "canary_hits": 0.0,
    "parent_bytes_per_child_10": PARENT_BYTES_PER_CHILD_BUDGET,
    "parent_bytes_per_child_1000": PARENT_BYTES_PER_CHILD_BUDGET,
    "bytes_per_entry_overhead": 512.0,
    "tree_resume_p99_ms": 100.0,
    "tree_rss_kib_per_suspended_run": 64.0,
    "wf_step_p99_ms": WORKFLOW_STEP_P99_BUDGET_MS,
    "wf_in_flight_peak": float(WORKFLOW_CAP),
    "child_stream_first_delta_overhead_p99_ms": 5.0,
    "child_stream_rss_kib_per_active": 256.0,
    "child_stream_order_defects": 0.0,
    "sqlite_purge_batch_ms": 1_000.0,
    "sqlite_tree_delete_ms": 1_000.0,
    "pg_purge_batch_ms": 2_000.0,
}
TARGET_ENTRIES_PER_S = 1_900.0
FLOORS: Mapping[str, float] = {
    "pg_entries_per_s": TARGET_ENTRIES_PER_S,
    "sqlite_entries_per_s": TARGET_ENTRIES_PER_S,
    "load_runs_completed": float(CONCURRENT_RUNS),
    "tenant_runs_completed": float(CONCURRENT_RUNS),
    "mcp_hol_busy_queued_min": float(MCP_BUSY_QUEUED_TARGET),
    "recall10_d10k": RECALL_FLOOR,
    "recall10_d60k": RECALL_FLOOR,
    "recall10_d100k": RECALL_FLOOR,
    "recall10_d1m_filtered": RECALL_FLOOR,
    "recall10_d1m_small_tenant": RECALL_FLOOR,
    "min_k_matching_pct": float(PERCENT),
    "complete_pct": float(PERCENT),
    "wf_runs_within_cap": float(WORKFLOW_RUNS),
}

NS_PER_MS = 1_000_000
NS_PER_S = 1_000_000_000
MS_PER_S = 1_000
STEADY_EDGE_NS = 2 * NS_PER_S
STAGGER_S = 1.5
STAGGER_SEED = 20_261_210
FLOAT_MANTISSA_BITS = 53
UNUSED_DIGEST_BITS = 64 - FLOAT_MANTISSA_BITS
FLOAT_MANTISSA_RANGE = 1 << FLOAT_MANTISSA_BITS

REPO_ROOT = Path(__file__).resolve().parents[2]
FAKE_PROVIDER_CLI = REPO_ROOT / "sdk" / "typescript" / "test" / "fake-provider.ts"
FAKE_MCP_CLI = REPO_ROOT / "sdk" / "typescript" / "test" / "fake-mcp.ts"
LISTENING_PREFIX = "listening "
MAX_CONCURRENCY_PREFIX = "max_concurrency "
FAKE_PROVIDER_START_TIMEOUT_S = 10
CHILD_STOP_TIMEOUT_S = 10
PS_TIMEOUT_S = 10
MEASURE_TIMEOUT_S = 540
MODEL = "gpt-5.5"
FALLBACK_MODEL = "gpt-6-luna"
API_KEY = "sk-bench-sdk"
INSTRUCTIONS = "Call the tool on every step."
INPUT = "Run the bench task."
FINAL_ANSWER = "done"
SCRIPT_USAGE = {"input_tokens": 10, "output_tokens": 5}
BUDGET_HEADROOM = 4
POOL_SIZE = 32
LOAD_STEPS = 10
STEP_DELAY_MS = 1_500
RATE_LIMIT_EVERY = 10
TOOL_OUTPUT_RANDOM_BYTES = 3 * 1024
RESUME_STEPS = 334
RESUME_MIN_ENTRIES = 1_000
RESUMES = 100
TRACING_STEPS = 2_000
PURGE_TREES = 2 * DEFAULT_PURGE_BATCH
PURGE_CHILDREN_PER_TREE = 9
PURGE_ENTRIES_PER_RUN = 200
PURGE_ENTRY_BYTES = 1_024
PURGE_ENTRY_FRAME = '{{"pad":"{}"}}'
PURGE_ENTRY = PURGE_ENTRY_FRAME.format(
    "x" * (PURGE_ENTRY_BYTES - len(PURGE_ENTRY_FRAME.format("")))
)
PURGE_CUTOFF_AHEAD = timedelta(days=1)
COMPLETED = "completed"
SUSPENDED = "suspended"
TOOL_CALLED = "tool_called"
TOOL_RETURNED = "tool_returned"
CHILD_STARTED = "child_started"
CHILD_RETURNED = "child_returned"
EFFECT_PAIRS = (
    (TOOL_CALLED, TOOL_RETURNED, "seq"),
    (CHILD_STARTED, CHILD_RETURNED, "effect"),
)
INTERVAL_ENDED = 0
INTERVAL_BEGAN = 1
WORKFLOW_EVERY = 10
LEAD_EVERY = 4
LEAD_REMAINDER = 1
NS_PER_US = 1_000

TENANTS = 50
CANARY_RANDOM_BYTES = 8
ROWS_QUERY = "SELECT tenant, entry FROM hawser_agents_entries"

STREAMS = CONCURRENT_RUNS
STREAM_WARMUP = 100
STREAM_PIECES = 20
STREAM_SECRETS = 100
STREAM_TEXT = "".join(
    f"Piece {index:02d} of the streamed bench reply. " for index in range(STREAM_PIECES)
)
SENT_AT_STAMP = re.compile(r"[0-9]+")

MCP_SERVER = "bench"
MCP_TOOL = "lookup"
MCP_ROUTED_TOOL = f"{MCP_SERVER}__{MCP_TOOL}"
MCP_OVERHEAD_CALLS = 500
MCP_CALL_DELAY_MS = 100
MCP_LATENCY_CALLS = 10
MCP_BUSY_CALLS = 2_000
MCP_PROBE_CALLS = 20
MCP_PROBE_START_S = 3.0
BUSY_TENANT = "busy"
PROBE_TENANT = "probe"

LEAD_INSTRUCTIONS = "Delegate once to the helper."
HELPER_INSTRUCTIONS = "Call the tool on every step for the lead."
ROOT_INSTRUCTIONS = "Fetch pages, then ask the middle agent."
MID_INSTRUCTIONS = "Fetch pages, then ask the leaf agent."
LEAF_INSTRUCTIONS = "Fetch pages, then transfer."
HELPER_TOOL = "ask_helper"
MID_TOOL = "ask_mid"
LEAF_TOOL = "ask_leaf"
CHILD_INPUT = "Run the child task."
CHILD_STEPS = 3
WORKFLOW_FAN_OUT = 8
CHILDREN_OF: Mapping[LoadKind, int] = {"lead": 1, "workflow": 1, "plain": 0}
SHORT_CHILD_STEPS = 2
LONG_CHILD_STEPS = 334
LONG_CHILD_MIN_ENTRIES = 1_000
OVERHEAD_RUNS = 1_000
TREE_STEPS_PER_RUN = 112
TREE_DEPTH = 3
RUNS_PER_SUSPENDED_TREE = 2
WORKFLOW_CHAIN_STEPS = 50
WORKFLOW_FAN_ITEMS = 32
WORKFLOW_HOLD_S = 0.002
STREAM_CHILD_HEAD_START_S = 0.5

MEMORY_POOL_SIZE = 2
SEARCH_K = 5
RECALL_K = 10
MEMORY_SEARCHES = 1_000
FALLBACK_SEARCHES = QUERIES
WRITE_BATCHES = 200
WRITE_BATCH_ITEMS = 10
WRITE_NAMESPACE = "bench-write"
SEARCHED_TENANT = tenant_name(0)
EXACT_TENANT = tenant_name(0)
FILTERED_TENANT = tenant_name(5)
SMALL_TENANT = tenant_name(5)
FILTERED_BUCKET: MemoryFilter = {"bucket": 7}
DATASET_ROWS = "SELECT rows FROM hawser_agents_bench_dataset WHERE name = $1"
ENABLE_PREWARM = "CREATE EXTENSION IF NOT EXISTS pg_prewarm"
PREWARM_HNSW_INDEX = f"SELECT pg_prewarm('hawser_agents_memory_hnsw_{DIMENSIONS}')"
QUERY_VECTORS = """
SELECT embedding::text AS embedding FROM hawser_agents_bench_queries ORDER BY query
"""
NAMESPACE_ITEMS = """
SELECT items FROM hawser_agents_memory_namespaces WHERE tenant = $1 AND namespace = $2
"""
NO_INDEX_SCANS = "SET LOCAL enable_indexscan = off"
EXACT_NEAREST = f"""
SELECT id, 1 - (embedding::vector({DIMENSIONS}) <=> $3::text::vector({DIMENSIONS}))
    AS score
FROM hawser_agents_memory
WHERE tenant = $1 AND namespace = $2 AND dims = {DIMENSIONS}{{metadata_filter}}
ORDER BY embedding::vector({DIMENSIONS}) <=> $3::text::vector({DIMENSIONS}), id
LIMIT $4
"""
EXACT_NEAREST_ALL = EXACT_NEAREST.format(metadata_filter="")
EXACT_NEAREST_FILTERED = EXACT_NEAREST.format(
    metadata_filter=" AND metadata @> $5::text::jsonb"
)

FOUR_KIB_TOOL_OUTPUT = base64.b64encode(os.urandom(TOOL_OUTPUT_RANDOM_BYTES)).decode()
SIZE_QUERY = """
SELECT pg_total_relation_size('hawser_agents_entries')
       + pg_total_relation_size('hawser_agents_runs') AS relation_bytes,
       count(*) AS entries,
       coalesce(sum(octet_length(entry)), 0) AS entry_bytes
FROM hawser_agents_entries
"""


@dataclass(frozen=True)
class AppendSample:
    run_id: str
    began_ns: int
    elapsed_ns: int
    entries: int


@dataclass(frozen=True)
class Window:
    start_ns: int
    end_ns: int

    def within(self, samples: Sequence[AppendSample]) -> list[AppendSample]:
        return [
            sample
            for sample in samples
            if self.start_ns <= sample.began_ns <= self.end_ns
        ]


def steady_window(load_began_ns: int, load_ended_ns: int) -> Window:
    window = Window(load_began_ns + STEADY_EDGE_NS, load_ended_ns - STEADY_EDGE_NS)
    if window.end_ns <= window.start_ns:
        raise ValueError(
            f"load of {(load_ended_ns - load_began_ns) / NS_PER_S:.1f} s"
            " is too short for a steady window"
        )
    return window


def _unit_interval(seed: int, index: int) -> float:
    digest = hashlib.sha256(f"{seed}:{index}".encode()).digest()
    mantissa = int.from_bytes(digest[:8], "big") >> UNUSED_DIGEST_BITS
    return mantissa / FLOAT_MANTISSA_RANGE


def start_delays_s(count: int, seed: int) -> list[float]:
    return [STAGGER_S * _unit_interval(seed, index) for index in range(count)]


def entries_per_s(window: Window, samples: Sequence[AppendSample]) -> float:
    entries = sum(sample.entries for sample in window.within(samples))
    return entries * NS_PER_S / (window.end_ns - window.start_ns)


def append_intervals_ns(samples: Sequence[AppendSample]) -> list[int]:
    began_by_run: defaultdict[str, list[int]] = defaultdict(list)
    for sample in samples:
        began_by_run[sample.run_id].append(sample.began_ns)
    return [
        later - earlier
        for began in began_by_run.values()
        for earlier, later in pairwise(began)
    ]


@dataclass(frozen=True)
class JournalFaults:
    lost: int
    duplicate: int


def journal_faults(entries: Sequence[str]) -> JournalFaults:
    decoded = [json.loads(entry) for entry in entries]
    seqs = [entry["seq"] for entry in decoded]
    distinct_seqs = set(seqs)
    lost = max(seqs, default=-1) + 1 - len(distinct_seqs)
    duplicate = len(seqs) - len(distinct_seqs)
    for opened_type, closed_type, opened_key in EFFECT_PAIRS:
        opened = Counter(
            entry[opened_key] for entry in decoded if entry["type"] == opened_type
        )
        closed = Counter(
            entry["effect"] for entry in decoded if entry["type"] == closed_type
        )
        lost += sum(closed[effect] == 0 for effect in opened)
        duplicate += duplicate_count(opened) + sum(
            count if effect not in opened else count - 1
            for effect, count in closed.items()
        )
    return JournalFaults(lost=lost, duplicate=duplicate)


def journal_defects(entries: Sequence[str]) -> int:
    faults = journal_faults(entries)
    return faults.lost + faults.duplicate


def child_entry_bytes(entries: Sequence[str]) -> dict[int, int]:
    bytes_by_child: Counter[int] = Counter()
    for entry in entries:
        decoded = json.loads(entry)
        if decoded["type"] in (CHILD_STARTED, CHILD_RETURNED):
            bytes_by_child[decoded["effect"]] += len(entry.encode())
    return dict(bytes_by_child)


def load_kind(index: int) -> LoadKind:
    if index % WORKFLOW_EVERY == 0:
        return "workflow"
    if index % LEAD_EVERY == LEAD_REMAINDER:
        return "lead"
    return "plain"


def duplicate_count(counts: Counter[object]) -> int:
    return sum(count - 1 for count in counts.values())


def duplicate_effects(keys: Iterable[str]) -> int:
    return duplicate_count(Counter(keys))


def require_child_effects(keys: Iterable[str], expected: int) -> None:
    distinct = len(set(keys))
    if distinct != expected:
        raise RuntimeError(
            f"child tools ran {distinct} distinct effects, not {expected}"
        )


def peak_in_flight(intervals: Iterable[tuple[int, int]]) -> int:
    edges = sorted(
        edge
        for began, ended in intervals
        for edge in ((began, INTERVAL_BEGAN), (ended, INTERVAL_ENDED))
    )
    in_flight = peak = 0
    for _, kind in edges:
        in_flight += 1 if kind == INTERVAL_BEGAN else -1
        peak = max(peak, in_flight)
    return peak


def hol_wait_ratio(contended_ns: Sequence[int], call_latency_ns: int) -> float:
    waits_ns = [elapsed_ns - call_latency_ns for elapsed_ns in contended_ns]
    return p99(waits_ns) / call_latency_ns


def busy_queue_floor(
    busy_calls: Sequence[tuple[int, int]],
    probe_starts_ns: Sequence[int],
    call_latency_ns: int,
) -> int:
    return min(
        sum(
            began_ns <= at_ns < ended_ns - call_latency_ns
            for began_ns, ended_ns in busy_calls
        )
        for at_ns in probe_starts_ns
    )


def cross_tenant_canary_hits(
    blobs: Iterable[tuple[str, bytes]], canaries: Mapping[str, bytes]
) -> int:
    owner_of = {canary: tenant for tenant, canary in canaries.items()}
    any_canary = re.compile(b"|".join(re.escape(canary) for canary in owner_of))
    return sum(
        owner_of[found.group()] != tenant
        for tenant, blob in blobs
        for found in any_canary.finditer(blob)
    )


def first_delta_overhead_p99_ms(pairs: Sequence[tuple[int, int]]) -> float:
    overheads_ns = [received_ns - sent_ns for sent_ns, received_ns in pairs]
    if any(overhead_ns < 0 for overhead_ns in overheads_ns):
        raise ValueError(
            "a first delta arrived before its chunk was sent; host clocks disagree"
        )
    return p99(overheads_ns) / NS_PER_MS


ScoredId = tuple[str, float]


@dataclass(frozen=True)
class SearchOutcome:
    found: tuple[ScoredId, ...]
    exact: tuple[ScoredId, ...]


def recall_at_k(found: Sequence[ScoredId], exact: Sequence[ScoredId], k: int) -> float:
    expected = exact[:k]
    if not expected:
        return 1.0
    expected_ids = {each for each, _ in expected}
    _, boundary_score = expected[-1]
    hits = {
        each
        for each, score in found[:k]
        if each in expected_ids or score == boundary_score
    }
    return len(hits) / len(expected)


def mean_recall(searches: Sequence[SearchOutcome], k: int) -> float:
    return statistics.fmean(
        recall_at_k(search.found, search.exact, k) for search in searches
    )


def min_k_matching_pct(searches: Sequence[SearchOutcome]) -> float:
    filled = sum(len(search.found) >= len(search.exact) for search in searches)
    return PERCENT * filled / len(searches)


def over_budget(metrics: Mapping[str, float], scale: float) -> list[str]:
    return [
        name
        for name, ceiling in CEILINGS.items()
        if name in metrics and metrics[name] > ceiling * scale
    ]


def short_of_load_target(metrics: Mapping[str, float]) -> list[str]:
    return [
        name
        for name, floor in FLOORS.items()
        if name in metrics and metrics[name] < floor
    ]


def parse_only(value: str | None) -> frozenset[str]:
    if value is None:
        return frozenset(MEASUREMENTS)
    names = value.split(",")
    unknown = [name for name in names if name not in MEASUREMENTS]
    if unknown:
        raise ValueError(
            f"--only takes a comma-separated subset of {','.join(MEASUREMENTS)},"
            f" got {value!r}"
        )
    return frozenset(names)


def required_dsn(value: str | None) -> str:
    if not value:
        raise ValueError(
            f"{PG_DSN_VAR} is not set; start Postgres with scripts/pg-test.sh up"
        )
    return value


def selected_metrics(
    metrics: Mapping[str, float], selected: frozenset[str]
) -> dict[str, float]:
    return {
        name: metrics[name]
        for measurement in MEASUREMENTS
        if measurement in selected
        for name in METRICS_BY_MEASUREMENT[measurement]
    }


ScriptCall = Mapping[str, object]


def tool_call(tool_name: str) -> ScriptCall:
    return {"name": tool_name, "arguments": {}}


def delegate_call(as_tool_name: str) -> ScriptCall:
    return {"name": as_tool_name, "arguments": {"input": CHILD_INPUT}}


def calls_script(calls: Sequence[ScriptCall]) -> dict[str, object]:
    return {
        "steps": [[call] for call in calls],
        "final": FINAL_ANSWER,
        "usage": SCRIPT_USAGE,
    }


def tool_script(tool_name: str, steps: int) -> dict[str, object]:
    return calls_script([tool_call(tool_name)] * steps)


def delegating_script(
    tool_name: str, steps: int, as_tool_name: str
) -> dict[str, object]:
    return calls_script([*[tool_call(tool_name)] * steps, delegate_call(as_tool_name)])


@dataclass(frozen=True)
class ScriptsByInstructions:
    scripts: Mapping[str, Mapping[str, object]]


def budgets_above(steps: int) -> Budgets:
    return Budgets(
        steps=BUDGET_HEADROOM * steps,
        model_calls=BUDGET_HEADROOM * steps,
        tool_calls_per_tool=BUDGET_HEADROOM * steps,
    )


@tool
async def fetch_page() -> str:
    return FOUR_KIB_TOOL_OUTPUT


@tool
async def ping() -> str:
    return "pong"


@tool(requires_approval=True)
async def transfer() -> str:
    return "transferred"


class TimedStore:
    def __init__(self, inner: Store) -> None:
        self._inner = inner
        self.samples: list[AppendSample] = []

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        return await self._inner.create(
            tenant, run_id, entries, journal_version, closes, parent
        )

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        return await self._inner.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        return await self._inner.claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        began_ns = time.perf_counter_ns()
        await self._inner.append(tenant, run_id, epoch, seq, entries, closes)
        elapsed_ns = time.perf_counter_ns() - began_ns
        self.samples.append(AppendSample(run_id, began_ns, elapsed_ns, len(entries)))


@dataclass(frozen=True)
class LoadOutcome:
    results: list[RunResult | BaseException]
    began_ns: int
    ended_ns: int


@dataclass
class Bench:
    server_dsn: str
    scratch: Path
    loadavg: dict[str, float] = field(default_factory=dict)

    def note_loadavg(self, measurement: str) -> None:
        self.loadavg[measurement] = os.getloadavg()[0]


def rss_kib() -> int:
    ps = subprocess.run(
        ["ps", "-o", "rss=", "-p", str(os.getpid())],
        capture_output=True,
        text=True,
        check=True,
        timeout=PS_TIMEOUT_S,
    )
    return int(ps.stdout.strip())


def tracer_into(exporter: InMemorySpanExporter) -> Tracer:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer("hawser_agents.bench")


def recording_tracer() -> Tracer:
    return tracer_into(InMemorySpanExporter())


def tenants_by_trace(spans: Sequence[ReadableSpan]) -> dict[int, str]:
    return {
        span.context.trace_id: str(span.attributes[TENANT_ATTRIBUTE])
        for span in spans
        if span.context is not None
        and span.attributes is not None
        and TENANT_ATTRIBUTE in span.attributes
    }


def tenant_of(span: ReadableSpan, tenants: Mapping[int, str]) -> str:
    if span.context is None:
        return ""
    return tenants.get(span.context.trace_id, "")


def span_interval_ns(span: ReadableSpan) -> tuple[int, int]:
    if span.start_time is None or span.end_time is None:
        raise RuntimeError(f"span {span.name!r} has not ended")
    return span.start_time, span.end_time


def span_blobs(spans: Sequence[ReadableSpan]) -> list[tuple[str, bytes]]:
    tenants = tenants_by_trace(spans)
    return [
        (
            tenant_of(span, tenants),
            json.dumps(
                [
                    dict(span.attributes or {}),
                    *(dict(event.attributes or {}) for event in span.events),
                ],
                default=str,
            ).encode(),
        )
        for span in spans
    ]


class LogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.blobs: list[tuple[str, bytes]] = []

    def emit(self, record: logging.LogRecord) -> None:
        tenant = str(getattr(record, "tenant", ""))
        self.blobs.append((tenant, json.dumps(vars(record), default=str).encode()))


@contextmanager
def captured_logs() -> Iterator[LogCapture]:
    logger = logging.getLogger("hawser_agents")
    capture = LogCapture()
    level = logger.level
    logger.setLevel(logging.DEBUG)
    logger.addHandler(capture)
    try:
        yield capture
    finally:
        logger.removeHandler(capture)
        logger.setLevel(level)


def bench_agent(
    providers: Providers,
    store: Store,
    steps: int,
    tool_used: Tool,
    tracer: Tracer | None = None,
    fallback: Sequence[str] = (),
) -> Agent:
    return Agent(
        "bench",
        MODEL,
        INSTRUCTIONS,
        [tool_used],
        fallback=fallback,
        store=store,
        providers=providers,
        budgets=budgets_above(steps),
        tracer=tracer,
    )


def write_script(bench: Bench, script: Mapping[str, object]) -> Path:
    script_path = bench.scratch / f"script-{uuid.uuid4().hex}.json"
    script_path.write_text(json.dumps(script), encoding="utf-8")
    return script_path


async def _prefixed_line(process: asyncio.subprocess.Process, prefix: str) -> str:
    if process.stdout is None:
        raise RuntimeError("fake server stdout is not piped")
    line = (await process.stdout.readline()).decode().strip()
    if not line.startswith(prefix):
        raise RuntimeError(f"fake server printed {line!r}, expected {prefix!r}")
    return line.removeprefix(prefix)


async def _listening_line(process: asyncio.subprocess.Process) -> str:
    return await _prefixed_line(process, LISTENING_PREFIX)


async def _stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    process.terminate()
    try:
        await asyncio.wait_for(process.wait(), CHILD_STOP_TIMEOUT_S)
    except TimeoutError:
        process.kill()
        await process.wait()


@asynccontextmanager
async def fake_provider(
    bench: Bench,
    script: Mapping[str, object] | ScriptsByInstructions,
    *,
    delay_ms: int,
    rate_limit_every: int | None = None,
    stream_pieces: int | None = None,
) -> AsyncIterator[Providers]:
    if isinstance(script, ScriptsByInstructions):
        script_option = "--scripts-by-instructions"
        script_path = write_script(bench, script.scripts)
    else:
        script_option = "--script"
        script_path = write_script(bench, script)
    arguments = [
        str(FAKE_PROVIDER_CLI),
        "serve",
        "--port",
        "0",
        script_option,
        str(script_path),
        "--delay-ms",
        str(delay_ms),
    ]
    if rate_limit_every is not None:
        arguments += ["--rate-limit-every", str(rate_limit_every)]
    if stream_pieces is not None:
        arguments += ["--stream-pieces", str(stream_pieces)]
    process = await asyncio.create_subprocess_exec(
        "node", *arguments, stdout=asyncio.subprocess.PIPE
    )
    try:
        port = int(
            await asyncio.wait_for(
                _listening_line(process), FAKE_PROVIDER_START_TIMEOUT_S
            )
        )
        config = ProviderConfig(base_url=f"http://127.0.0.1:{port}", api_key=API_KEY)
        providers = Providers(openai=config, max_in_flight=CONCURRENT_RUNS)
        try:
            yield providers
        finally:
            await providers.aclose()
    finally:
        await _stop(process)


@dataclass
class FakeMcpServer:
    url: str
    max_concurrency: int = 0


async def _stopped_max_concurrency(process: asyncio.subprocess.Process) -> int:
    process.terminate()
    reported = await asyncio.wait_for(
        _prefixed_line(process, MAX_CONCURRENCY_PREFIX), CHILD_STOP_TIMEOUT_S
    )
    await asyncio.wait_for(process.wait(), CHILD_STOP_TIMEOUT_S)
    return int(reported)


@asynccontextmanager
async def fake_mcp(bench: Bench, *, delay_ms: int) -> AsyncIterator[FakeMcpServer]:
    lookup = {
        "name": MCP_TOOL,
        "description": "Look up a record",
        "inputSchema": {"type": "object", "properties": {}},
    }
    script_path = write_script(bench, {"tools": [lookup], "delayMs": delay_ms})
    process = await asyncio.create_subprocess_exec(
        "node",
        str(FAKE_MCP_CLI),
        "http",
        str(script_path),
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        url = await asyncio.wait_for(
            _listening_line(process), FAKE_PROVIDER_START_TIMEOUT_S
        )
        server = FakeMcpServer(url)
        yield server
        server.max_concurrency = await _stopped_max_concurrency(process)
    finally:
        await _stop(process)


@asynccontextmanager
async def postgres_store(
    bench: Bench,
) -> AsyncIterator[tuple[PostgresStore, asyncpg.Pool]]:
    async with temporary_database(
        bench.server_dsn, f"hawser_agents_bench_{LANG}"
    ) as dsn:
        pool = await asyncpg.create_pool(dsn, min_size=POOL_SIZE, max_size=POOL_SIZE)
        try:
            store = PostgresStore(pool)
            await store.create_schema()
            yield store, pool
        finally:
            await pool.close()


StartRun = Callable[[str], Awaitable[RunResult]]


def plain_run(agent: Agent) -> StartRun:
    return lambda run_id: agent.run(INPUT, run_id=run_id)


async def _run_after(start: StartRun, run_id: str, delay_s: float) -> RunResult:
    await asyncio.sleep(delay_s)
    return await start(run_id)


async def drive_load(start: StartRun, run_ids: Sequence[str]) -> LoadOutcome:
    delays_s = start_delays_s(len(run_ids), STAGGER_SEED)
    began_ns = time.perf_counter_ns()
    results = await asyncio.gather(
        *(
            _run_after(start, run_id, delay_s)
            for run_id, delay_s in zip(run_ids, delays_s, strict=True)
        ),
        return_exceptions=True,
    )
    return LoadOutcome(list(results), began_ns, time.perf_counter_ns())


def count_status(results: Sequence[RunResult | BaseException], status: str) -> int:
    return sum(
        isinstance(result, RunResult) and result.status == status for result in results
    )


def require_all(results: Sequence[RunResult | BaseException], status: str) -> None:
    failures = [result for result in results if isinstance(result, BaseException)]
    if failures:
        raise RuntimeError(
            f"{len(failures)} of {len(results)} runs failed"
        ) from failures[0]
    reached = count_status(results, status)
    if reached != len(results):
        raise RuntimeError(
            f"{len(results) - reached} of {len(results)} runs are not {status}"
        )


def new_run_ids(count: int) -> list[str]:
    return [uuid.uuid4().hex for _ in range(count)]


@contextmanager
def load_gc() -> Iterator[None]:
    saved = gc.get_threshold()
    gc.collect()
    gc.freeze()
    gc.set_threshold(*LOAD_GC_THRESHOLDS)
    try:
        yield
    finally:
        gc.set_threshold(*saved)
        gc.unfreeze()


async def steady_load(providers: Providers, store: Store) -> tuple[float, float]:
    timed = TimedStore(store)
    agent = bench_agent(providers, timed, LOAD_STEPS, fetch_page)
    with load_gc():
        outcome = await drive_load(plain_run(agent), new_run_ids(CONCURRENT_RUNS))
    require_all(outcome.results, COMPLETED)
    window = steady_window(outcome.began_ns, outcome.ended_ns)
    steady = window.within(timed.samples)
    append_p99_ms = p99([sample.elapsed_ns for sample in steady]) / NS_PER_MS
    return append_p99_ms, entries_per_s(window, timed.samples)


async def pg_bytes_per_entry_overhead(pool: asyncpg.Pool) -> float:
    async with pool.acquire() as connection:
        sizes = await connection.fetchrow(SIZE_QUERY)
    relation_bytes, entries, entry_bytes = sizes
    return float((relation_bytes - entry_bytes) / entries)


def checkpointed_file_bytes(path: Path) -> int:
    connection = sqlite3.connect(path)
    try:
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        connection.close()
    return path.stat().st_size


async def measure_steady_load(bench: Bench) -> dict[str, float]:
    load_script = tool_script(fetch_page.name, LOAD_STEPS)
    async with fake_provider(bench, load_script, delay_ms=STEP_DELAY_MS) as providers:
        async with postgres_store(bench) as (store, pool):
            bench.note_loadavg("pg_load")
            pg_p99_ms, pg_rate = await steady_load(providers, store)
            pg_overhead = await pg_bytes_per_entry_overhead(pool)
        sqlite_path = bench.scratch / "bench.sqlite3"
        sqlite_store = SQLiteStore(sqlite_path)
        try:
            bench.note_loadavg("sqlite_load")
            sqlite_p99_ms, sqlite_rate = await steady_load(providers, sqlite_store)
        finally:
            await sqlite_store.close()
    return {
        "pg_append_p99_ms": pg_p99_ms,
        "pg_entries_per_s": pg_rate,
        "sqlite_append_p99_ms": sqlite_p99_ms,
        "sqlite_entries_per_s": sqlite_rate,
        "pg_bytes_per_entry_overhead": pg_overhead,
        "sqlite_file_bytes": float(checkpointed_file_bytes(sqlite_path)),
    }


async def journal_defects_of(
    store: Store, run_id: str, tenant: str = DEFAULT_TENANT
) -> int:
    journal = await store.load(tenant, run_id)
    if journal is None:
        return 1
    return journal_defects(journal.entries)


async def measure_rate_limited_load(bench: Bench) -> dict[str, float]:
    load_script = tool_script(fetch_page.name, LOAD_STEPS)
    async with (
        fake_provider(
            bench,
            load_script,
            delay_ms=STEP_DELAY_MS,
            rate_limit_every=RATE_LIMIT_EVERY,
        ) as providers,
        postgres_store(bench) as (store, _),
    ):
        bench.note_loadavg("rate_limited_load")
        run_ids = new_run_ids(CONCURRENT_RUNS)
        agent = bench_agent(
            providers, store, LOAD_STEPS, fetch_page, fallback=(FALLBACK_MODEL,)
        )
        outcome = await drive_load(plain_run(agent), run_ids)
        defects = await asyncio.gather(
            *(journal_defects_of(store, run_id) for run_id in run_ids)
        )
    return {
        "load_runs_completed": float(count_status(outcome.results, COMPLETED)),
        "load_runs_suspended": float(count_status(outcome.results, SUSPENDED)),
        "load_lost_or_duplicate": float(sum(defects)),
    }


async def suspend_runs(agent: Agent) -> list[RunResult | BaseException]:
    results = await asyncio.gather(
        *(agent.run(INPUT) for _ in range(CONCURRENT_RUNS)), return_exceptions=True
    )
    require_all(results, SUSPENDED)
    return results


async def measure_suspended_rss(bench: Bench) -> dict[str, float]:
    approval_script = tool_script(transfer.name, 1)
    async with fake_provider(bench, approval_script, delay_ms=0) as providers:
        bench.note_loadavg("suspended_runs")
        await suspend_runs(bench_agent(providers, InMemoryStore(), 1, transfer))
        agent = bench_agent(providers, InMemoryStore(), 1, transfer)
        gc.collect()
        baseline_kib = rss_kib()
        await suspend_runs(agent)
        gc.collect()
        growth_kib = rss_kib() - baseline_kib
    return {"rss_kib_per_suspended_run": growth_kib / CONCURRENT_RUNS}


async def measure_resume(bench: Bench) -> dict[str, float]:
    long_script = tool_script(fetch_page.name, RESUME_STEPS)
    async with (
        fake_provider(bench, long_script, delay_ms=0) as providers,
        postgres_store(bench) as (store, _),
    ):
        agent = bench_agent(providers, store, RESUME_STEPS, fetch_page)
        stored = await agent.run(INPUT)
        require_all([stored], COMPLETED)
        journal = await store.load(DEFAULT_TENANT, stored.run_id)
        stored_entries = 0 if journal is None else len(journal.entries)
        if stored_entries < RESUME_MIN_ENTRIES:
            raise RuntimeError(
                f"stored run has {stored_entries} entries, needs {RESUME_MIN_ENTRIES}"
            )
        bench.note_loadavg("resume")
        samples = []
        for _ in range(RESUMES):
            began_ns = time.perf_counter_ns()
            resumed = await agent.resume(stored.run_id)
            samples.append(time.perf_counter_ns() - began_ns)
            require_all([resumed], COMPLETED)
    return {"resume_1000_p99_ms": p99(samples) / NS_PER_MS}


async def step_p99_ns(providers: Providers, tracer: Tracer | None) -> int:
    timed = TimedStore(InMemoryStore())
    agent = bench_agent(providers, timed, TRACING_STEPS, ping, tracer)
    require_all([await agent.run(INPUT)], COMPLETED)
    return p99(append_intervals_ns(timed.samples))


async def measure_tracing_overhead(bench: Bench) -> dict[str, float]:
    long_script = tool_script(ping.name, TRACING_STEPS)
    async with fake_provider(bench, long_script, delay_ms=0) as providers:
        await step_p99_ns(providers, recording_tracer())
        bench.note_loadavg("tracing_off")
        untraced_ns = await step_p99_ns(providers, None)
        bench.note_loadavg("tracing_on")
        traced_ns = await step_p99_ns(providers, recording_tracer())
    return {"tracing_step_p99_delta_ms": (traced_ns - untraced_ns) / NS_PER_MS}


def tenant_canaries() -> dict[str, str]:
    return {
        f"tenant-{index:02d}": f"canary-{secrets.token_hex(CANARY_RANDOM_BYTES)}"
        for index in range(TENANTS)
    }


def require_own_canaries(
    blobs: Sequence[tuple[str, bytes]], canaries: Mapping[str, bytes], source: str
) -> None:
    carrying = sum(
        tenant in canaries and canaries[tenant] in blob for tenant, blob in blobs
    )
    if carrying < CONCURRENT_RUNS:
        raise RuntimeError(
            f"only {carrying} {source} carry their own tenant's canary,"
            f" the scan needs at least {CONCURRENT_RUNS}"
        )


def tenant_run(agent: Agent, tenant: str, canary: str) -> StartRun:
    return lambda run_id: agent.run(f"{INPUT} {canary}", run_id=run_id, tenant=tenant)


async def measure_tenant_load(bench: Bench) -> dict[str, float]:
    canaries = tenant_canaries()
    tenants = list(canaries)
    run_ids = new_run_ids(CONCURRENT_RUNS)
    tenant_by_run = {
        run_id: tenants[index % TENANTS] for index, run_id in enumerate(run_ids)
    }
    exporter = InMemorySpanExporter()
    load_script = tool_script(ping.name, LOAD_STEPS)
    async with (
        fake_provider(
            bench,
            load_script,
            delay_ms=STEP_DELAY_MS,
            rate_limit_every=RATE_LIMIT_EVERY,
        ) as providers,
        postgres_store(bench) as (store, pool),
    ):
        agent = Agent(
            "bench",
            MODEL,
            INSTRUCTIONS,
            [ping],
            fallback=(FALLBACK_MODEL,),
            store=store,
            providers=providers,
            budgets=budgets_above(LOAD_STEPS),
            tracer=tracer_into(exporter),
            capture_content=True,
        )
        starts = {
            tenant: tenant_run(agent, tenant, canary)
            for tenant, canary in canaries.items()
        }
        with captured_logs() as logs:
            bench.note_loadavg("tenant_load")
            outcome = await drive_load(
                lambda run_id: starts[tenant_by_run[run_id]](run_id), run_ids
            )
        defects = await asyncio.gather(
            *(
                journal_defects_of(store, run_id, tenant)
                for run_id, tenant in tenant_by_run.items()
            )
        )
        rows = await pool.fetch(ROWS_QUERY)
    canary_bytes = {tenant: canary.encode() for tenant, canary in canaries.items()}
    row_blobs = [(str(row["tenant"]), str(row["entry"]).encode()) for row in rows]
    traced_blobs = span_blobs(exporter.get_finished_spans())
    require_own_canaries(row_blobs, canary_bytes, "store rows")
    require_own_canaries(traced_blobs, canary_bytes, "spans")
    blobs = [*row_blobs, *traced_blobs, *logs.blobs]
    return {
        "tenant_runs_completed": float(count_status(outcome.results, COMPLETED)),
        "tenant_lost_or_duplicate": float(sum(defects)),
        "cross_tenant_canary_hits": float(
            cross_tenant_canary_hits(blobs, canary_bytes)
        ),
    }


def stream_secrets() -> dict[str, str]:
    return {
        f"bench_secret_{index:03d}": f"bench-secret-{secrets.token_hex(16)}"
        for index in range(STREAM_SECRETS)
    }


@dataclass(frozen=True)
class StreamOutcome:
    chunk_sent_ns: int
    first_delta_ns: int
    text_after_stamp: str


class Arrivals:
    def __init__(self, expected: int) -> None:
        self._left = expected
        self.all_arrived = asyncio.Event()
        self.released = asyncio.Event()

    def arrive(self) -> None:
        self._left -= 1
        if self._left == 0:
            self.all_arrived.set()

    def abandon(self) -> None:
        self.all_arrived.set()
        self.released.set()


def stamped_outcome(first_delta_ns: int, texts: Sequence[str]) -> StreamOutcome:
    joined = "".join(texts)
    stamp = SENT_AT_STAMP.match(joined)
    if stamp is None:
        raise RuntimeError(
            f"stream text starts without a sent-at stamp: {joined[:40]!r}"
        )
    return StreamOutcome(
        int(stamp.group()) * NS_PER_US, first_delta_ns, joined[stamp.end() :]
    )


async def consume_stream(
    agent: Agent, arrivals: Arrivals, delay_s: float
) -> StreamOutcome:
    try:
        await asyncio.sleep(delay_s)
        return await _consumed_stream(agent, arrivals)
    except Exception:
        arrivals.abandon()
        raise


async def _consumed_stream(agent: Agent, arrivals: Arrivals) -> StreamOutcome:
    first_delta_ns: int | None = None
    texts: list[str] = []
    async for event in agent.stream(INPUT):
        if isinstance(event, TextDelta):
            if first_delta_ns is None:
                first_delta_ns = time.time_ns()
                arrivals.arrive()
                await arrivals.released.wait()
            texts.append(event.text)
        elif isinstance(event, Done):
            require_all([event.result], COMPLETED)
    if first_delta_ns is None:
        raise RuntimeError("stream ended without a text delta")
    return stamped_outcome(first_delta_ns, texts)


ConsumeStream = Callable[[Arrivals, float], Awaitable[StreamOutcome]]


def streamed_by(agent: Agent) -> ConsumeStream:
    return lambda arrivals, delay_s: consume_stream(agent, arrivals, delay_s)


async def stream_batch(
    consume: ConsumeStream, count: int
) -> tuple[list[StreamOutcome], int]:
    arrivals = Arrivals(count)
    gc.collect()
    baseline_kib = rss_kib()
    consumers = asyncio.gather(
        *(consume(arrivals, delay_s) for delay_s in start_delays_s(count, STAGGER_SEED))
    )
    await arrivals.all_arrived.wait()
    gc.collect()
    growth_kib = rss_kib() - baseline_kib
    arrivals.released.set()
    return await consumers, growth_kib


def stream_agent(providers: Providers) -> Agent:
    return Agent(
        "bench",
        MODEL,
        INSTRUCTIONS,
        providers=providers,
        secrets=stream_secrets(),
    )


async def measure_streams(bench: Bench) -> dict[str, float]:
    script = {"steps": [], "final": STREAM_TEXT, "usage": SCRIPT_USAGE}
    async with fake_provider(
        bench, script, delay_ms=0, stream_pieces=STREAM_PIECES
    ) as providers:
        agent = stream_agent(providers)
        await stream_batch(streamed_by(agent), STREAM_WARMUP)
        bench.note_loadavg("streams")
        cpu_began_s = time.process_time()
        outcomes, growth_kib = await stream_batch(streamed_by(agent), STREAMS)
        cpu_s = time.process_time() - cpu_began_s
    return stream_metrics(outcomes, growth_kib, cpu_s)


def stream_metrics(
    outcomes: Sequence[StreamOutcome], growth_kib: int, cpu_s: float
) -> dict[str, float]:
    pairs = [(outcome.chunk_sent_ns, outcome.first_delta_ns) for outcome in outcomes]
    return {
        "stream_first_delta_overhead_p99_ms": first_delta_overhead_p99_ms(pairs),
        "stream_rss_kib_per_active": growth_kib / len(outcomes),
        "stream_order_defects": float(
            sum(outcome.text_after_stamp != STREAM_TEXT for outcome in outcomes)
        ),
        "stream_cpu_ms_per_stream": cpu_s * MS_PER_S / len(outcomes),
    }


def mcp_agent(providers: Providers, url: str, tracer: Tracer, calls: int) -> Agent:
    return Agent(
        "bench",
        MODEL,
        INSTRUCTIONS,
        providers=providers,
        budgets=budgets_above(calls),
        tracer=tracer,
        permissions=Permissions(allow=(Rule(f"{MCP_SERVER}/*"),)),
        mcp=[McpHttp(MCP_SERVER, url)],
    )


def mcp_call_spans(exporter: InMemorySpanExporter, expected: int) -> list[ReadableSpan]:
    spans = [
        span
        for span in exporter.get_finished_spans()
        if span.attributes is not None
        and span.attributes.get(MCP_SERVER_ATTRIBUTE) == MCP_SERVER
    ]
    if len(spans) != expected:
        raise RuntimeError(f"{len(spans)} MCP calls traced, expected {expected}")
    return spans


def elapsed_ns(spans: Sequence[ReadableSpan]) -> list[int]:
    return [ended - began for began, ended in map(span_interval_ns, spans)]


async def mcp_call_overhead_p99_ms(bench: Bench, server: FakeMcpServer) -> float:
    script = tool_script(MCP_ROUTED_TOOL, MCP_OVERHEAD_CALLS)
    exporter = InMemorySpanExporter()
    async with fake_provider(bench, script, delay_ms=0) as providers:
        agent = mcp_agent(
            providers, server.url, tracer_into(exporter), MCP_OVERHEAD_CALLS
        )
        try:
            bench.note_loadavg("mcp_overhead")
            require_all([await agent.run(INPUT)], COMPLETED)
        finally:
            await agent.aclose()
    return p99(elapsed_ns(mcp_call_spans(exporter, MCP_OVERHEAD_CALLS))) / NS_PER_MS


async def probe_calls(agent: Agent, count: int) -> None:
    for _ in range(count):
        require_all([await agent.run(INPUT, tenant=PROBE_TENANT)], COMPLETED)


async def mcp_head_of_line(bench: Bench, server: FakeMcpServer) -> dict[str, float]:
    exporter = InMemorySpanExporter()
    async with fake_provider(
        bench, tool_script(MCP_ROUTED_TOOL, 1), delay_ms=0
    ) as providers:
        agent = mcp_agent(providers, server.url, tracer_into(exporter), 1)
        try:
            await probe_calls(agent, MCP_LATENCY_CALLS)
            uncontended = mcp_call_spans(exporter, MCP_LATENCY_CALLS)
            latency_ns = int(statistics.median(elapsed_ns(uncontended)))
            exporter.clear()
            bench.note_loadavg("mcp_hol")
            busy = asyncio.gather(
                *(agent.run(INPUT, tenant=BUSY_TENANT) for _ in range(MCP_BUSY_CALLS)),
                return_exceptions=True,
            )
            await asyncio.sleep(MCP_PROBE_START_S)
            await probe_calls(agent, MCP_PROBE_CALLS)
            require_all(await busy, COMPLETED)
        finally:
            await agent.aclose()
    spans = mcp_call_spans(exporter, MCP_BUSY_CALLS + MCP_PROBE_CALLS)
    tenants = tenants_by_trace(exporter.get_finished_spans())
    busy_calls = [
        span_interval_ns(span)
        for span in spans
        if tenant_of(span, tenants) == BUSY_TENANT
    ]
    probes = [span for span in spans if tenant_of(span, tenants) == PROBE_TENANT]
    probe_starts_ns = [span_interval_ns(span)[0] for span in probes]
    return {
        "mcp_hol_wait_ratio": hol_wait_ratio(elapsed_ns(probes), latency_ns),
        "mcp_hol_busy_queued_min": float(
            busy_queue_floor(busy_calls, probe_starts_ns, latency_ns)
        ),
    }


async def measure_mcp(bench: Bench) -> dict[str, float]:
    async with fake_mcp(bench, delay_ms=0) as fast:
        overhead_p99_ms = await mcp_call_overhead_p99_ms(bench, fast)
    async with fake_mcp(bench, delay_ms=MCP_CALL_DELAY_MS) as slow:
        head_of_line = await mcp_head_of_line(bench, slow)
    return {
        "mcp_overhead_p99_ms": overhead_p99_ms,
        "mcp_max_in_flight": float(max(fast.max_concurrency, slow.max_concurrency)),
        **head_of_line,
    }


@dataclass(frozen=True)
class QueryVector:
    text: str
    values: list[float]


@dataclass(frozen=True)
class MemoryDataset:
    memory: PostgresMemory
    pool: asyncpg.Pool
    queries: list[QueryVector]


@dataclass(frozen=True)
class TimedSearches:
    elapsed_ns: list[int]
    fallbacks: int


@asynccontextmanager
async def memory_dataset(bench: Bench, name: str) -> AsyncIterator[MemoryDataset]:
    pool = await asyncpg.create_pool(
        database_dsn(bench.server_dsn, name),
        min_size=MEMORY_POOL_SIZE,
        max_size=MEMORY_POOL_SIZE,
    )
    try:
        if await pool.fetchval(DATASET_ROWS, name) != DATASETS[name].rows:
            raise RuntimeError(
                f"dataset {name} is not loaded; run bench_memory_data.py --dataset {name}"
            )
        await pool.execute(ENABLE_PREWARM)
        await pool.execute(PREWARM_HNSW_INDEX)
        queries = [
            QueryVector(row["embedding"], json.loads(row["embedding"]))
            for row in await pool.fetch(QUERY_VECTORS)
        ]
        yield MemoryDataset(PostgresMemory(pool, dimensions=DIMENSIONS), pool, queries)
    finally:
        await pool.close()


async def require_items(
    dataset: MemoryDataset, tenant: str, holds: Callable[[int], bool], path: str
) -> None:
    items = await dataset.pool.fetchval(NAMESPACE_ITEMS, tenant, NAMESPACE)
    if items is None or not holds(items):
        raise RuntimeError(
            f"namespace of tenant {tenant} holds {items} items, not the {path} path"
            f" around EXACT_SCAN_MAX_ITEMS {EXACT_SCAN_MAX_ITEMS}"
        )


def on_hnsw_path(items: int) -> bool:
    return items > EXACT_SCAN_MAX_ITEMS


def at_exact_threshold(items: int) -> bool:
    return items == EXACT_SCAN_MAX_ITEMS


def just_over_exact_threshold(items: int) -> bool:
    return items == EXACT_SCAN_MAX_ITEMS + 1


async def timed_searches(
    dataset: MemoryDataset,
    tenant: str,
    count: int,
    k: int,
    filter: MemoryFilter | None,
) -> TimedSearches:
    elapsed_ns: list[int] = []
    fallbacks = 0
    for index in range(count):
        query = dataset.queries[index % len(dataset.queries)]
        began_ns = time.perf_counter_ns()
        hits = await dataset.memory.search(tenant, NAMESPACE, query.values, k, filter)
        elapsed_ns.append(time.perf_counter_ns() - began_ns)
        fallbacks += hits.fallback
    return TimedSearches(elapsed_ns, fallbacks)


async def warmed_searches(
    dataset: MemoryDataset,
    tenant: str,
    count: int,
    k: int,
    filter: MemoryFilter | None = None,
) -> TimedSearches:
    await timed_searches(dataset, tenant, len(dataset.queries), k, filter)
    return await timed_searches(dataset, tenant, count, k, filter)


def write_batch(
    run_id: str, batch: int, queries: Sequence[QueryVector]
) -> list[MemoryRow]:
    return [
        MemoryRow(
            f"{run_id}-{batch}-{item}",
            "bench write",
            {"bucket": item},
            queries[(batch * WRITE_BATCH_ITEMS + item) % len(queries)].values,
        )
        for item in range(WRITE_BATCH_ITEMS)
    ]


async def write_p99_ms(dataset: MemoryDataset) -> float:
    run_id = f"bench-{uuid.uuid4().hex}"
    elapsed_ns: list[int] = []
    try:
        for batch in range(WRITE_BATCHES):
            rows = write_batch(run_id, batch, dataset.queries)
            began_ns = time.perf_counter_ns()
            await dataset.memory.write(
                SEARCHED_TENANT, WRITE_NAMESPACE, rows, run_id=run_id
            )
            elapsed_ns.append(time.perf_counter_ns() - began_ns)
    finally:
        await dataset.memory.delete(
            SEARCHED_TENANT, WRITE_NAMESPACE, ids=None, run_ids=[run_id]
        )
    return p99(elapsed_ns) / NS_PER_MS


async def measure_memory(bench: Bench) -> dict[str, float]:
    async with memory_dataset(bench, "d100k") as d100k:
        await require_items(d100k, SEARCHED_TENANT, on_hnsw_path, "HNSW")
        bench.note_loadavg("mem_search_100k")
        searched = await warmed_searches(
            d100k, SEARCHED_TENANT, MEMORY_SEARCHES, SEARCH_K
        )
        bench.note_loadavg("mem_write_10")
        write_ms = await write_p99_ms(d100k)
    async with memory_dataset(bench, "d1m") as d1m:
        await require_items(d1m, EXACT_TENANT, at_exact_threshold, "exact")
        await require_items(d1m, FILTERED_TENANT, on_hnsw_path, "HNSW")
        bench.note_loadavg("mem_exact_5k")
        exact = await warmed_searches(d1m, EXACT_TENANT, MEMORY_SEARCHES, SEARCH_K)
        bench.note_loadavg("mem_fallback_1m")
        filtered = await warmed_searches(
            d1m, FILTERED_TENANT, FALLBACK_SEARCHES, RECALL_K, FILTERED_BUCKET
        )
        await require_items(d1m, SMALL_TENANT, just_over_exact_threshold, "HNSW")
        bench.note_loadavg("mem_search_small_tenant_1m")
        small = await warmed_searches(d1m, SMALL_TENANT, MEMORY_SEARCHES, SEARCH_K)
    return {
        "mem_search_100k_p99_ms": p99(searched.elapsed_ns) / NS_PER_MS,
        "mem_write_10_p99_ms": write_ms,
        "mem_exact_5k_p99_ms": p99(exact.elapsed_ns) / NS_PER_MS,
        "mem_fallback_1m_p99_ms": p99(filtered.elapsed_ns) / NS_PER_MS,
        "mem_fallback_rate_1m": filtered.fallbacks / FALLBACK_SEARCHES,
        "mem_search_small_tenant_1m_p99_ms": p99(small.elapsed_ns) / NS_PER_MS,
    }


async def exact_nearest(
    dataset: MemoryDataset,
    tenant: str,
    query: QueryVector,
    k: int,
    filter: MemoryFilter | None,
) -> tuple[ScoredId, ...]:
    contained = (json.dumps(filter),) if filter else ()
    statement = EXACT_NEAREST_FILTERED if filter else EXACT_NEAREST_ALL
    async with (
        dataset.pool.acquire() as connection,
        connection.transaction(readonly=True),
    ):
        await connection.execute(NO_INDEX_SCANS)
        rows = await connection.fetch(
            statement, tenant, NAMESPACE, query.text, k, *contained
        )
    return tuple((row["id"], row["score"]) for row in rows)


async def recall_searches(
    dataset: MemoryDataset,
    tenant_of_query: Callable[[int], str],
    filter: MemoryFilter | None = None,
    k: int = RECALL_K,
) -> list[SearchOutcome]:
    searches: list[SearchOutcome] = []
    for index, query in enumerate(dataset.queries):
        tenant = tenant_of_query(index)
        hits = await dataset.memory.search(tenant, NAMESPACE, query.values, k, filter)
        found = tuple((hit.id, hit.score) for hit in hits)
        exact = await exact_nearest(dataset, tenant, query, k, filter)
        searches.append(SearchOutcome(found, exact))
    return searches


async def measure_recall(bench: Bench) -> dict[str, float]:
    d10k_tenants = DATASETS["d10k"].tenants
    async with memory_dataset(bench, "d10k") as d10k:
        exact_path = await recall_searches(
            d10k, lambda index: tenant_name(index % d10k_tenants)
        )
    async with memory_dataset(bench, "d60k") as d60k:
        await require_items(d60k, SEARCHED_TENANT, on_hnsw_path, "HNSW")
        hnsw_path = await recall_searches(d60k, lambda _: SEARCHED_TENANT)
    async with memory_dataset(bench, "d100k") as d100k:
        await require_items(d100k, SEARCHED_TENANT, on_hnsw_path, "HNSW")
        one_namespace = await recall_searches(d100k, lambda _: SEARCHED_TENANT)
    async with memory_dataset(bench, "d1m") as d1m:
        await require_items(d1m, FILTERED_TENANT, on_hnsw_path, "HNSW")
        filtered = await recall_searches(
            d1m, lambda _: FILTERED_TENANT, FILTERED_BUCKET
        )
        await require_items(d1m, SMALL_TENANT, just_over_exact_threshold, "HNSW")
        small = await recall_searches(d1m, lambda _: SMALL_TENANT)
        small_top = await recall_searches(d1m, lambda _: SMALL_TENANT, k=SEARCH_K)
    return {
        "recall10_d10k": mean_recall(exact_path, RECALL_K),
        "recall10_d60k": mean_recall(hnsw_path, RECALL_K),
        "recall10_d100k": mean_recall(one_namespace, RECALL_K),
        "recall10_d1m_filtered": mean_recall(filtered, RECALL_K),
        "recall10_d1m_small_tenant": mean_recall(small, RECALL_K),
        "recall5_d1m_small_tenant": mean_recall(small_top, SEARCH_K),
        "min_k_matching_pct": min_k_matching_pct(
            [*exact_path, *hnsw_path, *one_namespace, *filtered, *small, *small_top]
        ),
    }


def allowing(tools: Sequence[Tool | AgentTool]) -> Permissions:
    return Permissions(allow=tuple(Rule(each.name) for each in tools))


def delegating_to(agent: Agent, as_tool_name: str) -> AgentTool:
    return agent.as_tool(
        name=as_tool_name, description=f"Hand one task over through {as_tool_name}"
    )


def composed_agent(
    name: str,
    instructions: str,
    tools: Sequence[Tool | AgentTool],
    providers: Providers,
    store: Store,
    steps: int,
    tracer: Tracer | None = None,
) -> Agent:
    delegates = any(isinstance(each, AgentTool) for each in tools)
    return Agent(
        name,
        MODEL,
        instructions,
        tools,
        fallback=(FALLBACK_MODEL,),
        store=store,
        providers=providers,
        budgets=budgets_above(steps),
        tracer=tracer,
        capture_content=tracer is not None,
        permissions=allowing(tools) if delegates else None,
    )


def effect_recorder(keys: list[str]) -> Tool:
    @tool
    async def record_effect(context: ToolContext) -> str:
        keys.append(context.idempotency_key)
        return "recorded"

    return record_effect


def tick_recorder(entered_ns: list[int]) -> Tool:
    @tool
    async def tick() -> str:
        entered_ns.append(time.perf_counter_ns())
        return "tick"

    return tick


def hold_recorder(held: list[tuple[int, int]]) -> Tool:
    @tool
    async def hold() -> str:
        began_ns = time.perf_counter_ns()
        await asyncio.sleep(WORKFLOW_HOLD_S)
        held.append((began_ns, time.perf_counter_ns()))
        return "held"

    return hold


def tree_complete(result: RunResult | BaseException, children: int) -> bool:
    return (
        isinstance(result, RunResult)
        and result.status == COMPLETED
        and len(result.children) == children
        and all(child.status == COMPLETED for child in result.children)
    )


def total_faults(faults: Iterable[JournalFaults]) -> JournalFaults:
    listed = list(faults)
    return JournalFaults(
        lost=sum(each.lost for each in listed),
        duplicate=sum(each.duplicate for each in listed),
    )


async def journal_faults_of(store: Store, run_id: str, tenant: str) -> JournalFaults:
    journal = await store.load(tenant, run_id)
    if journal is None:
        return JournalFaults(lost=1, duplicate=0)
    return journal_faults(journal.entries)


async def tree_faults(
    store: Store, run_id: str, tenant: str, result: RunResult | BaseException
) -> JournalFaults:
    children = result.children if isinstance(result, RunResult) else ()
    run_ids = [run_id, *(child.run_id for child in children)]
    return total_faults(
        [await journal_faults_of(store, each, tenant) for each in run_ids]
    )


async def measure_tree_load(bench: Bench) -> dict[str, float]:
    canaries = tenant_canaries()
    tenants = list(canaries)
    run_ids = new_run_ids(CONCURRENT_RUNS)
    tenant_by_run = {
        run_id: tenants[index % TENANTS] for index, run_id in enumerate(run_ids)
    }
    kind_by_run = {run_id: load_kind(index) for index, run_id in enumerate(run_ids)}
    effect_keys: list[str] = []
    record_effect = effect_recorder(effect_keys)
    scripts = ScriptsByInstructions(
        {
            INSTRUCTIONS: tool_script(ping.name, LOAD_STEPS),
            LEAD_INSTRUCTIONS: delegating_script(
                ping.name, LOAD_STEPS - 1, HELPER_TOOL
            ),
            HELPER_INSTRUCTIONS: tool_script(record_effect.name, CHILD_STEPS),
        }
    )
    exporter = InMemorySpanExporter()
    tracer = tracer_into(exporter)
    async with (
        fake_provider(
            bench,
            scripts,
            delay_ms=STEP_DELAY_MS,
            rate_limit_every=RATE_LIMIT_EVERY,
        ) as providers,
        postgres_store(bench) as (store, pool),
    ):
        helper = composed_agent(
            "helper",
            HELPER_INSTRUCTIONS,
            [record_effect],
            providers,
            store,
            CHILD_STEPS,
            tracer,
        )
        lead_tools: list[Tool | AgentTool] = [ping, delegating_to(helper, HELPER_TOOL)]
        lead = composed_agent(
            "lead",
            LEAD_INSTRUCTIONS,
            lead_tools,
            providers,
            store,
            LOAD_STEPS + CHILD_STEPS,
            tracer,
        )
        plain = composed_agent(
            "bench", INSTRUCTIONS, [ping], providers, store, LOAD_STEPS, tracer
        )
        fan_out = [
            tool_step(f"t{index}", ping, input="/input/args")
            for index in range(WORKFLOW_FAN_OUT)
        ]
        workflow = Workflow(
            "fan",
            [
                parallel("fan", fan_out),
                agent_step("summarize", helper, input="/input/text"),
            ],
            max_concurrency=WORKFLOW_FAN_OUT,
            budgets=budgets_above(WORKFLOW_FAN_OUT),
            store=store,
            tracer=tracer,
            capture_content=True,
        )

        def start(run_id: str) -> Awaitable[RunResult]:
            tenant = tenant_by_run[run_id]
            text = f"{INPUT} {canaries[tenant]}"
            kind = kind_by_run[run_id]
            if kind == "workflow":
                workflow_input = {"text": text, "args": {}}
                return workflow.run(workflow_input, run_id=run_id, tenant=tenant)
            agent = lead if kind == "lead" else plain
            return agent.run(text, run_id=run_id, tenant=tenant)

        with captured_logs() as logs:
            bench.note_loadavg("tree_load")
            outcome = await drive_load(start, run_ids)
        faults = await asyncio.gather(
            *(
                tree_faults(store, run_id, tenant_by_run[run_id], result)
                for run_id, result in zip(run_ids, outcome.results, strict=True)
            )
        )
        rows = await pool.fetch(ROWS_QUERY)
    canary_bytes = {tenant: canary.encode() for tenant, canary in canaries.items()}
    row_blobs = [(str(row["tenant"]), str(row["entry"]).encode()) for row in rows]
    traced_blobs = span_blobs(exporter.get_finished_spans())
    require_own_canaries(row_blobs, canary_bytes, "store rows")
    require_own_canaries(traced_blobs, canary_bytes, "spans")
    require_child_effects(
        effect_keys,
        CHILD_STEPS * sum(CHILDREN_OF[kind] for kind in kind_by_run.values()),
    )
    complete = sum(
        tree_complete(result, CHILDREN_OF[kind_by_run[run_id]])
        for run_id, result in zip(run_ids, outcome.results, strict=True)
    )
    total = total_faults(faults)
    return {
        "complete_pct": PERCENT * complete / CONCURRENT_RUNS,
        "lost_entries": float(total.lost),
        "duplicate_entries": float(total.duplicate),
        "duplicate_child_effects": float(duplicate_effects(effect_keys)),
        "child_effects": float(len(effect_keys)),
        "canary_hits": float(
            cross_tenant_canary_hits(
                [*row_blobs, *traced_blobs, *logs.blobs], canary_bytes
            )
        ),
    }


def short_child_scripts(child_tool: str, child_steps: int) -> ScriptsByInstructions:
    return ScriptsByInstructions(
        {
            LEAD_INSTRUCTIONS: delegating_script(ping.name, 0, HELPER_TOOL),
            HELPER_INSTRUCTIONS: tool_script(child_tool, child_steps),
        }
    )


def delegating_lead(
    providers: Providers, store: Store, child_tool: Tool, child_steps: int
) -> Agent:
    helper = composed_agent(
        "helper", HELPER_INSTRUCTIONS, [child_tool], providers, store, child_steps
    )
    return composed_agent(
        "lead",
        LEAD_INSTRUCTIONS,
        [delegating_to(helper, HELPER_TOOL)],
        providers,
        store,
        child_steps + 1,
    )


def only_child(result: RunResult) -> str:
    if len(result.children) != 1:
        raise RuntimeError(f"lead run started {len(result.children)} children, not 1")
    return result.children[0].run_id


async def parent_bytes_per_child(bench: Bench, child_steps: int) -> tuple[int, int]:
    scripts = short_child_scripts(ping.name, child_steps)
    async with fake_provider(bench, scripts, delay_ms=0) as providers:
        store = InMemoryStore()
        result = await delegating_lead(providers, store, ping, child_steps).run(INPUT)
        require_all([result], COMPLETED)
        parent = await store.load(DEFAULT_TENANT, result.run_id)
        child = await store.load(DEFAULT_TENANT, only_child(result))
    if parent is None or child is None:
        raise RuntimeError("the lead or its child left no journal")
    return max(child_entry_bytes(parent.entries).values()), len(child.entries)


async def composed_bytes_per_entry_overhead(bench: Bench) -> float:
    scripts = short_child_scripts(ping.name, SHORT_CHILD_STEPS)
    async with (
        fake_provider(bench, scripts, delay_ms=0) as providers,
        postgres_store(bench) as (store, pool),
    ):
        lead = delegating_lead(providers, store, ping, SHORT_CHILD_STEPS)
        results = await asyncio.gather(
            *(lead.run(INPUT) for _ in range(OVERHEAD_RUNS)), return_exceptions=True
        )
        require_all(results, COMPLETED)
        return await pg_bytes_per_entry_overhead(pool)


async def measure_journal_growth(bench: Bench) -> dict[str, float]:
    bench.note_loadavg("journal_growth")
    short_bytes, short_entries = await parent_bytes_per_child(bench, SHORT_CHILD_STEPS)
    long_bytes, long_entries = await parent_bytes_per_child(bench, LONG_CHILD_STEPS)
    if long_entries < LONG_CHILD_MIN_ENTRIES:
        raise RuntimeError(
            f"long child has {long_entries} entries, needs {LONG_CHILD_MIN_ENTRIES}"
        )
    bench.note_loadavg("composed_overhead")
    return {
        "parent_bytes_per_child_10": float(short_bytes),
        "parent_bytes_per_child_1000": float(long_bytes),
        "short_child_entries": float(short_entries),
        "long_child_entries": float(long_entries),
        "bytes_per_entry_overhead": await composed_bytes_per_entry_overhead(bench),
    }


def fetching_script(as_tool_or_final: ScriptCall) -> dict[str, object]:
    fetches = [tool_call(fetch_page.name)] * TREE_STEPS_PER_RUN
    return calls_script([*fetches, as_tool_or_final])


async def tree_entries(root: Agent, run_id: str, store: Store) -> int:
    run_ids = await root.tree_run_ids(run_id, tenant=DEFAULT_TENANT)
    if len(run_ids) != TREE_DEPTH:
        raise RuntimeError(f"tree holds {len(run_ids)} runs, not {TREE_DEPTH}")
    journals = [await store.load(DEFAULT_TENANT, each) for each in run_ids]
    return sum(len(journal.entries) for journal in journals if journal is not None)


async def tree_resume_p99_ms(bench: Bench) -> tuple[float, int]:
    scripts = ScriptsByInstructions(
        {
            ROOT_INSTRUCTIONS: fetching_script(delegate_call(MID_TOOL)),
            MID_INSTRUCTIONS: fetching_script(delegate_call(LEAF_TOOL)),
            LEAF_INSTRUCTIONS: fetching_script(tool_call(transfer.name)),
        }
    )
    node_steps = TREE_STEPS_PER_RUN + 1
    async with (
        fake_provider(bench, scripts, delay_ms=0) as providers,
        postgres_store(bench) as (store, _),
    ):
        leaf = composed_agent(
            "leaf",
            LEAF_INSTRUCTIONS,
            [fetch_page, transfer],
            providers,
            store,
            node_steps,
        )
        mid = composed_agent(
            "mid",
            MID_INSTRUCTIONS,
            [fetch_page, delegating_to(leaf, LEAF_TOOL)],
            providers,
            store,
            2 * node_steps,
        )
        root = composed_agent(
            "root",
            ROOT_INSTRUCTIONS,
            [fetch_page, delegating_to(mid, MID_TOOL)],
            providers,
            store,
            TREE_DEPTH * node_steps,
        )
        stored = await root.run(INPUT)
        require_all([stored], SUSPENDED)
        entries = await tree_entries(root, stored.run_id, store)
        if entries < RESUME_MIN_ENTRIES:
            raise RuntimeError(
                f"stored tree has {entries} entries, needs {RESUME_MIN_ENTRIES}"
            )
        bench.note_loadavg("tree_resume")
        samples = []
        for _ in range(RESUMES):
            began_ns = time.perf_counter_ns()
            resumed = await root.resume(stored.run_id)
            samples.append(time.perf_counter_ns() - began_ns)
            require_all([resumed], SUSPENDED)
    return p99(samples) / NS_PER_MS, entries


async def suspend_trees(lead: Agent) -> None:
    results = await asyncio.gather(
        *(lead.run(INPUT) for _ in range(CONCURRENT_RUNS)), return_exceptions=True
    )
    require_all(results, SUSPENDED)
    for result in results:
        if isinstance(result, RunResult):
            only_child(result)


async def suspended_tree_rss_kib_per_run(bench: Bench) -> float:
    scripts = short_child_scripts(transfer.name, 1)
    async with fake_provider(bench, scripts, delay_ms=0) as providers:
        bench.note_loadavg("suspended_trees")
        warmed = delegating_lead(providers, InMemoryStore(), transfer, 1)
        await suspend_trees(warmed)
        lead = delegating_lead(providers, InMemoryStore(), transfer, 1)
        gc.collect()
        baseline_kib = rss_kib()
        await suspend_trees(lead)
        gc.collect()
        growth_kib = rss_kib() - baseline_kib
    return growth_kib / (CONCURRENT_RUNS * RUNS_PER_SUSPENDED_TREE)


async def measure_tree_resume(bench: Bench) -> dict[str, float]:
    resume_ms, entries = await tree_resume_p99_ms(bench)
    return {
        "tree_resume_p99_ms": resume_ms,
        "tree_resume_entries": float(entries),
        "tree_rss_kib_per_suspended_run": await suspended_tree_rss_kib_per_run(bench),
    }


async def workflow_step_intervals_ns() -> list[int]:
    entered_ns: list[int] = []
    tick = tick_recorder(entered_ns)
    chain = Workflow(
        "chain",
        [
            tool_step(f"s{index:02d}", tick, input="/input")
            for index in range(WORKFLOW_CHAIN_STEPS)
        ],
        budgets=budgets_above(WORKFLOW_CHAIN_STEPS),
    )
    intervals_ns: list[int] = []
    require_all([await chain.run({})], COMPLETED)
    for _ in range(WORKFLOW_RUNS):
        entered_ns.clear()
        require_all([await chain.run({})], COMPLETED)
        intervals_ns.extend(later - earlier for earlier, later in pairwise(entered_ns))
    return intervals_ns


async def workflow_in_flight_peaks() -> list[int]:
    held: list[tuple[int, int]] = []
    fan = Workflow(
        "fan",
        [
            for_each(
                "each",
                "/input/items",
                tool_step("hold", hold_recorder(held), input="/item"),
            )
        ],
        max_concurrency=WORKFLOW_CAP,
        budgets=budgets_above(WORKFLOW_FAN_ITEMS),
    )
    items: dict[str, list[dict[str, object]]] = {"items": [{}] * WORKFLOW_FAN_ITEMS}
    peaks = []
    for _ in range(WORKFLOW_RUNS):
        held.clear()
        require_all([await fan.run(items)], COMPLETED)
        peaks.append(peak_in_flight(held))
    if max(peaks) < WORKFLOW_CAP:
        raise RuntimeError(
            f"fan-out peaked at {max(peaks)} in flight, never at the cap {WORKFLOW_CAP}"
        )
    return peaks


async def measure_workflow_scheduling(bench: Bench) -> dict[str, float]:
    bench.note_loadavg("workflow_step")
    intervals_ns = await workflow_step_intervals_ns()
    bench.note_loadavg("workflow_cap")
    peaks = await workflow_in_flight_peaks()
    return {
        "wf_step_p99_ms": p99(intervals_ns) / NS_PER_MS,
        "wf_in_flight_peak": float(max(peaks)),
        "wf_runs_within_cap": float(sum(peak <= WORKFLOW_CAP for peak in peaks)),
    }


def beside_running_child(agent: Agent, parent: Workflow) -> ConsumeStream:
    async def consume(arrivals: Arrivals, delay_s: float) -> StreamOutcome:
        try:
            await asyncio.sleep(delay_s)
            parent_run = asyncio.create_task(parent.run(CHILD_INPUT))
            await asyncio.sleep(STREAM_CHILD_HEAD_START_S)
        except BaseException:
            arrivals.abandon()
            raise
        outcome = await consume_stream(agent, arrivals, 0.0)
        parent_result = await parent_run
        require_all([parent_result], COMPLETED)
        only_child(parent_result)
        return outcome

    return consume


async def measure_streams_beside_children(bench: Bench) -> dict[str, float]:
    script = {"steps": [], "final": STREAM_TEXT, "usage": SCRIPT_USAGE}
    child_script = ScriptsByInstructions({HELPER_INSTRUCTIONS: calls_script([])})
    async with (
        fake_provider(
            bench, script, delay_ms=0, stream_pieces=STREAM_PIECES
        ) as stream_providers,
        fake_provider(bench, child_script, delay_ms=STEP_DELAY_MS) as child_providers,
    ):
        agent = stream_agent(stream_providers)
        helper = composed_agent(
            "helper", HELPER_INSTRUCTIONS, [], child_providers, InMemoryStore(), 1
        )
        parent = Workflow("beside", [agent_step("child", helper, input="/input")])
        await stream_batch(beside_running_child(agent, parent), STREAM_WARMUP)
        bench.note_loadavg("streams_beside_children")
        cpu_began_s = time.process_time()
        outcomes, growth_kib = await stream_batch(
            beside_running_child(agent, parent), STREAMS
        )
        cpu_s = time.process_time() - cpu_began_s
    measured = stream_metrics(outcomes, growth_kib, cpu_s)
    return {f"child_{name}": value for name, value in measured.items()}


async def fill_closed_trees(store: Store) -> list[str]:
    entries = (PURGE_ENTRY,) * PURGE_ENTRIES_PER_RUN
    root_ids = [f"root-{tree:03d}" for tree in range(PURGE_TREES)]
    for root_id in root_ids:
        await store.create(
            DEFAULT_TENANT, root_id, entries, JOURNAL_V2, closes=True, parent=None
        )
        for effect in range(PURGE_CHILDREN_PER_TREE):
            await store.create(
                DEFAULT_TENANT,
                f"{root_id}-child-{effect}",
                entries,
                JOURNAL_V2,
                closes=True,
                parent=Parent(root_id, effect),
            )
    return root_ids


async def purge_batch_ms(catalog: RunCatalog, cutoff_ms: int) -> float:
    began_ns = time.perf_counter_ns()
    batch = await catalog.purge_closed(
        DEFAULT_TENANT, cutoff_ms, None, DEFAULT_PURGE_BATCH
    )
    elapsed_ns = time.perf_counter_ns() - began_ns
    if batch.deleted != DEFAULT_PURGE_BATCH:
        raise RuntimeError(
            f"purge batch deleted {batch.deleted} of {DEFAULT_PURGE_BATCH} trees"
        )
    return elapsed_ns / NS_PER_MS


async def tree_delete_ms(catalog: RunCatalog, root_id: str) -> float:
    began_ns = time.perf_counter_ns()
    deleted = await catalog.delete_tree(DEFAULT_TENANT, root_id)
    elapsed_ns = time.perf_counter_ns() - began_ns
    if not deleted:
        raise RuntimeError(f"tree {root_id!r} was gone before its timed delete")
    return elapsed_ns / NS_PER_MS


async def measure_purge(bench: Bench) -> dict[str, float]:
    cutoff_ms = purge_cutoff_ms(datetime.now(UTC) + PURGE_CUTOFF_AHEAD)
    sqlite_store = SQLiteStore(bench.scratch / "purge.sqlite3")
    try:
        root_ids = await fill_closed_trees(sqlite_store)
        bench.note_loadavg("sqlite_purge")
        sqlite_batch_ms = await purge_batch_ms(sqlite_store, cutoff_ms)
        sqlite_delete_ms = await tree_delete_ms(sqlite_store, root_ids[-1])
    finally:
        await sqlite_store.close()
    async with postgres_store(bench) as (pg_store, _):
        await fill_closed_trees(pg_store)
        bench.note_loadavg("pg_purge")
        pg_batch_ms = await purge_batch_ms(pg_store, cutoff_ms)
    return {
        "sqlite_purge_batch_ms": sqlite_batch_ms,
        "sqlite_tree_delete_ms": sqlite_delete_ms,
        "pg_purge_batch_ms": pg_batch_ms,
    }


MeasureOne = Callable[[Bench], Awaitable[dict[str, float]]]
MEASURED_BY: tuple[tuple[frozenset[str], MeasureOne], ...] = (
    (frozenset({"streams"}), measure_streams),
    (frozenset({"streams_beside_children"}), measure_streams_beside_children),
    (STEADY_LOAD_MEASUREMENTS, measure_steady_load),
    (frozenset({"rate_limited_load"}), measure_rate_limited_load),
    (frozenset({"suspended_rss"}), measure_suspended_rss),
    (frozenset({"resume"}), measure_resume),
    (frozenset({"tracing_overhead"}), measure_tracing_overhead),
    (frozenset({"tenant_load"}), measure_tenant_load),
    (frozenset({"mcp"}), measure_mcp),
    (frozenset({"memory"}), measure_memory),
    (frozenset({"recall"}), measure_recall),
    (frozenset({"tree_load"}), measure_tree_load),
    (frozenset({"journal_growth"}), measure_journal_growth),
    (frozenset({"tree_resume"}), measure_tree_resume),
    (frozenset({"workflow_scheduling"}), measure_workflow_scheduling),
    (frozenset({"purge"}), measure_purge),
)


async def measure(bench: Bench, selected: frozenset[str]) -> dict[str, float]:
    metrics: dict[str, float] = {}
    for measurements, measure_one in MEASURED_BY:
        if selected & measurements:
            async with asyncio.timeout(MEASURE_TIMEOUT_S):
                metrics.update(await measure_one(bench))
    return selected_metrics(metrics, selected)


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="bench_sdk.py", exit_on_error=False)
    parser.add_argument("--only")
    try:
        selected = parse_only(parser.parse_args(argv).only)
        scale = budget_scale(os.environ.get(BUDGET_SCALE_VAR))
        server_dsn = required_dsn(os.environ.get(PG_DSN_VAR))
    except (argparse.ArgumentError, ValueError) as invalid:
        print(invalid, file=sys.stderr)
        return INVALID_CONFIGURATION
    with tempfile.TemporaryDirectory(prefix="hawser-agents-bench-") as scratch:
        bench = Bench(server_dsn, Path(scratch))
        metrics = asyncio.run(measure(bench, selected))
    print(json.dumps({"lang": LANG, **metrics, "loadavg": bench.loadavg}))
    exceeded = over_budget(metrics, scale)
    missed = short_of_load_target(metrics)
    if exceeded:
        print(f"over budget: {', '.join(exceeded)}", file=sys.stderr)
    if missed:
        print(f"load target not reached: {', '.join(missed)}", file=sys.stderr)
    return OVER_BUDGET if exceeded or missed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
