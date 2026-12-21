import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import {
  MEASUREMENTS,
  PG_DSN_VAR,
  STAGGER_S,
  appendIntervalsNs,
  busyQueueFloor,
  childEntryBytes,
  crossTenantCanaryHits,
  duplicateEffects,
  entriesPerS,
  firstDeltaOverheadP99Ms,
  holWaitRatio,
  journalDefects,
  journalFaults,
  loadKind,
  meanRecall,
  minKMatchingPct,
  overBudget,
  parseOnly,
  peakInFlight,
  recallAtK,
  requireChildEffects,
  shortOfLoadTarget,
  startDelaysS,
  steadyWindow,
  type AppendSample,
  type JournalFaults,
  type ScoredId,
  type SearchOutcome,
} from "../bench-sdk.ts";
import { BUDGET_SCALE_VAR, INVALID_CONFIGURATION } from "../stats.ts";

const SECOND_NS = 1_000_000_000n;
const LOAD_BEGAN_NS = 10n * SECOND_NS;
const LOAD_ENDED_NS = 20n * SECOND_NS;
const BENCH_SCRIPT = fileURLToPath(new URL("../bench-sdk.ts", import.meta.url));
const BENCH_TIMEOUT_MS = 30_000;

function sample(beganNs: bigint, entries = 1, runId = "run"): AppendSample {
  return { runId, beganNs, elapsedNs: 0n, entries };
}

test("steady window excludes two seconds at each edge", () => {
  const window = steadyWindow(LOAD_BEGAN_NS, LOAD_ENDED_NS);
  const samples = [
    sample(12n * SECOND_NS - 1n),
    sample(12n * SECOND_NS),
    sample(18n * SECOND_NS),
    sample(18n * SECOND_NS + 1n),
  ];

  assert.deepEqual(window.within(samples), [sample(12n * SECOND_NS), sample(18n * SECOND_NS)]);
});

test("start delays spread runs over the whole stagger", () => {
  const delays = startDelaysS(1_000, 1);

  assert.ok(Math.min(...delays) >= 0);
  assert.ok(Math.max(...delays) < STAGGER_S);
  assert.ok(Math.max(...delays) - Math.min(...delays) > 0.9 * STAGGER_S);
});

test("start delays are a fixed function of the seed", () => {
  assert.deepEqual(startDelaysS(3, 7), [1.4413921096273075, 1.263446233134509, 0.8294366114443472]);
});

test("steady window rejects a load too short to have one", () => {
  assert.throws(() => steadyWindow(LOAD_BEGAN_NS, LOAD_BEGAN_NS + 4n * SECOND_NS), {
    name: "RangeError",
    message: /steady window/,
  });
});

test("rate counts entries appended inside the window per second", () => {
  const window = steadyWindow(LOAD_BEGAN_NS, LOAD_ENDED_NS);
  const samples = [sample(11n * SECOND_NS, 1_000), sample(13n * SECOND_NS, 3), sample(17n * SECOND_NS, 5)];

  assert.equal(entriesPerS(window, samples), 8 / 6);
});

test("append intervals pair consecutive appends of the same run", () => {
  const samples = [
    sample(100n, 1, "a"),
    sample(150n, 1, "b"),
    sample(130n, 1, "a"),
    sample(400n, 1, "b"),
    sample(190n, 1, "a"),
  ];

  assert.deepEqual(
    appendIntervalsNs(samples).toSorted((left, right) => Number(left - right)),
    [30n, 60n, 250n],
  );
});

function entry(seq: number, type = "model_called", effect?: number): string {
  return JSON.stringify({ seq, type, ...(effect === undefined ? {} : { effect }) });
}

test("journal defects count gaps, duplicates and unpaired tool calls", () => {
  const cases: ReadonlyArray<readonly [readonly string[], number]> = [
    [[entry(0, "run_started"), entry(1, "tool_called"), entry(2, "tool_returned", 1)], 0],
    [[entry(0, "run_started"), entry(2)], 1],
    [[entry(0, "run_started"), entry(1), entry(1)], 1],
    [[entry(0, "run_started"), entry(1, "tool_called")], 1],
    [
      [entry(0, "run_started"), entry(1, "tool_called"), entry(2, "tool_returned", 1), entry(3, "tool_returned", 1)],
      1,
    ],
    [[entry(0, "run_started"), entry(1, "tool_returned", 7)], 1],
  ];

  for (const [entries, defects] of cases) {
    assert.equal(journalDefects(entries), defects, entries.join(" "));
  }
});

const STARTED = "child_started";
const RETURNED = "child_returned";

function childEntry(seq: number, type: string, effect: number, pad = ""): string {
  return JSON.stringify({ seq, type, effect, pad });
}

test("journal faults split lost from duplicate entries and child pairs", () => {
  const cases: ReadonlyArray<readonly [string, readonly string[], JournalFaults]> = [
    [
      "paired",
      [entry(0, "run_started"), childEntry(1, STARTED, 1), childEntry(2, RETURNED, 1)],
      { lost: 0, duplicate: 0 },
    ],
    ["gap-and-repeat", [entry(0, "run_started"), entry(2), entry(2)], { lost: 1, duplicate: 1 }],
    ["unreturned", [entry(0, "run_started"), childEntry(1, STARTED, 1)], { lost: 1, duplicate: 0 }],
    [
      "returned-twice",
      [entry(0, "run_started"), childEntry(1, STARTED, 1), childEntry(2, RETURNED, 1), childEntry(3, RETURNED, 1)],
      { lost: 0, duplicate: 1 },
    ],
    [
      "started-twice",
      [entry(0, "run_started"), childEntry(1, STARTED, 1), childEntry(2, STARTED, 1), childEntry(3, RETURNED, 1)],
      { lost: 0, duplicate: 1 },
    ],
    ["orphan", [entry(0, "run_started"), entry(1, "tool_returned", 7)], { lost: 0, duplicate: 1 }],
  ];

  for (const [name, entries, faults] of cases) {
    assert.deepEqual(journalFaults(entries), faults, name);
  }
});

test("child entry bytes sum each child_started and child_returned pair", () => {
  const started = childEntry(1, STARTED, 1);
  const returned = childEntry(4, RETURNED, 1, "é");
  const otherStarted = childEntry(5, STARTED, 5);
  const entries = [entry(0, "run_started"), started, entry(2), entry(3), returned, otherStarted];

  assert.deepEqual(
    childEntryBytes(entries),
    new Map([
      [1, started.length + returned.length + 1],
      [5, otherStarted.length],
    ]),
  );
});

test("tree load mix is a quarter with a child and a tenth workflows", () => {
  const mix = new Map<string, number>();
  for (let index = 0; index < 1_000; index += 1) {
    const kind = loadKind(index);
    mix.set(kind, (mix.get(kind) ?? 0) + 1);
  }

  assert.deepEqual(
    mix,
    new Map([
      ["workflow", 100],
      ["lead", 250],
      ["plain", 650],
    ]),
  );
});

test("duplicate effects count every repeat of an effect key", () => {
  assert.equal(duplicateEffects(["a", "b", "a", "c", "a", "b"]), 3);
  assert.equal(duplicateEffects(["a", "b"]), 0);
});

test("child effects accept every planned effect even when one repeats", () => {
  requireChildEffects(["a", "b", "a"], 2);
});

test("child effects reject a distinct count off the plan", () => {
  const cases: ReadonlyArray<readonly [string, readonly string[], number]> = [
    ["child-tool-skipped", ["a"], 1],
    ["rerun-under-fresh-key", ["a", "b", "c"], 3],
  ];

  for (const [name, keys, distinct] of cases) {
    assert.throws(() => requireChildEffects(keys, 2), new Error(`child tools ran ${distinct} distinct effects, not 2`), name);
  }
});

test("peak in flight counts the most overlapping intervals", () => {
  const cases: ReadonlyArray<readonly [string, ReadonlyArray<readonly [bigint, bigint]>, number]> = [
    ["none", [], 0],
    [
      "overlap",
      [
        [0n, 10n],
        [5n, 15n],
        [12n, 20n],
      ],
      2,
    ],
    [
      "end-before-start",
      [
        [0n, 10n],
        [10n, 20n],
      ],
      1,
    ],
    [
      "nested",
      [
        [0n, 30n],
        [1n, 2n],
        [3n, 4n],
        [5n, 6n],
        [1n, 29n],
      ],
      3,
    ],
  ];

  for (const [name, intervals, peak] of cases) {
    assert.equal(peakInFlight(intervals), peak, name);
  }
});

const AT_BUDGET: Readonly<Record<string, number>> = {
  pg_append_p99_ms: 20,
  sqlite_append_p99_ms: 20,
  load_lost_or_duplicate: 0,
  rss_kib_per_suspended_run: 64,
  resume_1000_p99_ms: 100,
  pg_bytes_per_entry_overhead: 512,
  tracing_step_p99_delta_ms: 0.5,
};

test("overBudget names each exceeded metric", () => {
  const cases: ReadonlyArray<readonly [Readonly<Record<string, number>>, readonly string[]]> = [
    [{}, []],
    [{ pg_append_p99_ms: 20.001 }, ["pg_append_p99_ms"]],
    [{ sqlite_append_p99_ms: 20.001 }, ["sqlite_append_p99_ms"]],
    [{ load_lost_or_duplicate: 1 }, ["load_lost_or_duplicate"]],
    [{ rss_kib_per_suspended_run: 64.001 }, ["rss_kib_per_suspended_run"]],
    [{ resume_1000_p99_ms: 100.001 }, ["resume_1000_p99_ms"]],
    [{ pg_bytes_per_entry_overhead: 512.001 }, ["pg_bytes_per_entry_overhead"]],
    [{ tracing_step_p99_delta_ms: 0.501 }, ["tracing_step_p99_delta_ms"]],
  ];

  for (const [changed, exceeded] of cases) {
    assert.deepEqual(overBudget({ ...AT_BUDGET, ...changed }, 1), exceeded);
  }
});

test("overBudget scales every budget and skips unmeasured metrics", () => {
  assert.deepEqual(overBudget({ tracing_step_p99_delta_ms: 0.0004, resume_1000_p99_ms: 0.2 }, 0.001), [
    "resume_1000_p99_ms",
  ]);
});

test("shortOfLoadTarget names each missed floor", () => {
  const cases: ReadonlyArray<readonly [Readonly<Record<string, number>>, readonly string[]]> = [
    [{ pg_entries_per_s: 1_900, sqlite_entries_per_s: 1_900, load_runs_completed: 1_000 }, []],
    [{ pg_entries_per_s: 1_899.9 }, ["pg_entries_per_s"]],
    [{ sqlite_entries_per_s: 1_899.9 }, ["sqlite_entries_per_s"]],
    [{ load_runs_completed: 999 }, ["load_runs_completed"]],
  ];

  for (const [measured, missed] of cases) {
    assert.deepEqual(shortOfLoadTarget(measured), missed);
  }
});

test("parseOnly accepts a subset and defaults to all", () => {
  assert.deepEqual(parseOnly(undefined), new Set(MEASUREMENTS));
  assert.deepEqual(parseOnly("tracing_overhead,append_latency"), new Set(["tracing_overhead", "append_latency"]));
});

test("tenant and mcp measurement names parse", () => {
  assert.deepEqual(parseOnly("tenant_load,mcp"), new Set(["tenant_load", "mcp"]));
});

test("tree measurement names parse", () => {
  const names = ["tree_load", "journal_growth", "tree_resume", "workflow_scheduling", "streams_beside_children"];

  assert.deepEqual(parseOnly(names.join(",")), new Set(names));
});

test("purge measurement parses and is held to its ceilings", () => {
  const atCeilings = { sqlite_purge_batch_ms: 1_000, sqlite_tree_delete_ms: 1_000, pg_purge_batch_ms: 2_000 };

  assert.deepEqual(parseOnly("purge"), new Set(["purge"]));
  assert.deepEqual(overBudget(atCeilings, 1), []);
  assert.deepEqual(
    overBudget({ sqlite_purge_batch_ms: 1_000.001, sqlite_tree_delete_ms: 1_000.001, pg_purge_batch_ms: 2_000.001 }, 1),
    ["sqlite_purge_batch_ms", "sqlite_tree_delete_ms", "pg_purge_batch_ms"],
  );
});

const MS_NS = 1_000_000n;

test("hol wait ratio", () => {
  const callNs = 100n * MS_NS;
  const contendedNs = [...Array<bigint>(98).fill(10n), 150n, 230n].map((waitMs) => callNs + waitMs * MS_NS);

  assert.equal(holWaitRatio([50n * MS_NS, ...contendedNs], callNs), 1.5);
});

test("busy queue floor counts calls dispatched but not yet served", () => {
  const callNs = 100n;
  const busyCalls = [
    [0n, 1_000n],
    [0n, 350n],
    [0n, 300n],
    [250n, 1_000n],
  ] as const;

  assert.equal(busyQueueFloor(busyCalls, [100n], callNs), 3);
  assert.equal(busyQueueFloor(busyCalls, [250n], callNs), 2);
  assert.equal(busyQueueFloor(busyCalls, [100n, 249n], callNs), 2);
});

test("canary scan counts", () => {
  const canaries = new Map([
    ["a", Buffer.from("canary-a-1f")],
    ["b", Buffer.from("canary-b-2e")],
  ]);
  const blobs: ReadonlyArray<readonly [string, Buffer]> = [
    ["a", Buffer.from("input canary-a-1f and canary-a-1f")],
    ["a", Buffer.from("leak canary-b-2e here, canary-b-2e again")],
    ["b", Buffer.from("canary-b-2e only")],
    ["b", Buffer.from("log with canary-a-1f")],
    ["c", Buffer.from("nothing")],
  ];

  assert.equal(crossTenantCanaryHits(blobs, canaries), 3);
});

test("stream first delta overhead", () => {
  const pairs = Array.from({ length: 100 }, (_, index) => {
    const sentNs = 1_000n * MS_NS;
    return [sentNs, sentNs + BigInt(index + 1) * MS_NS] as const;
  });

  assert.equal(firstDeltaOverheadP99Ms(pairs), 99);
  assert.throws(() => firstDeltaOverheadP99Ms([[2n * MS_NS, MS_NS]]), { name: "RangeError", message: /before/ });
});

const EXACT_TOP_3: readonly ScoredId[] = [
  ["a", 0.9],
  ["b", 0.8],
  ["c", 0.7],
];

test("recall@k counts exact top-k, ties and shortfall", () => {
  const cases: ReadonlyArray<readonly [string, readonly ScoredId[], readonly ScoredId[], number]> = [
    ["all", EXACT_TOP_3, EXACT_TOP_3, 1],
    ["one-miss", [["a", 0.9], ["b", 0.8], ["x", 0.6]], EXACT_TOP_3, 2 / 3],
    ["tie", [["a", 0.9], ["b", 0.8], ["tied", 0.7]], EXACT_TOP_3, 1],
    ["duplicate", [["a", 0.9], ["a", 0.9], ["b", 0.8]], EXACT_TOP_3, 2 / 3],
    ["shortfall", [["a", 0.9]], EXACT_TOP_3, 1 / 3],
    ["over-k", [["a", 0.9], ["b", 0.8], ["x", 0.75], ["c", 0.7]], EXACT_TOP_3, 2 / 3],
    ["none-match", [], [], 1],
  ];

  for (const [name, found, exact, recall] of cases) {
    assert.equal(recallAtK(found, exact, 3), recall, name);
  }
});

test("min-k-matching pct counts searches short of min(k, matching)", () => {
  const searches: readonly SearchOutcome[] = [
    { found: EXACT_TOP_3, exact: EXACT_TOP_3 },
    { found: EXACT_TOP_3.slice(0, 2), exact: EXACT_TOP_3.slice(0, 2) },
    { found: EXACT_TOP_3.slice(0, 2), exact: EXACT_TOP_3 },
    { found: [], exact: EXACT_TOP_3.slice(0, 1) },
  ];

  assert.equal(minKMatchingPct(searches), 50);
  assert.equal(meanRecall(searches, 3), (1 + 1 + 2 / 3 + 0) / 4);
});

test("parseOnly rejects unknown measurements", () => {
  for (const value of ["", "unknown", "append_latency,,append_throughput"]) {
    assert.throws(() => parseOnly(value), { name: "RangeError", message: /--only/ }, value);
  }
});

test("bench exits before measuring on invalid configuration", () => {
  const unreachableDsn = "postgresql://127.0.0.1:1/x";
  const cases: ReadonlyArray<readonly [Readonly<Record<string, string>>, readonly string[]]> = [
    [{}, []],
    [{ [PG_DSN_VAR]: unreachableDsn, [BUDGET_SCALE_VAR]: "-1" }, []],
    [{ [PG_DSN_VAR]: unreachableDsn }, ["--only", "unknown"]],
  ];

  for (const [variables, argv] of cases) {
    const { [PG_DSN_VAR]: _dsn, [BUDGET_SCALE_VAR]: _scale, ...inherited } = process.env;
    const bench = spawnSync(process.execPath, [BENCH_SCRIPT, ...argv], {
      env: { ...inherited, ...variables },
      timeout: BENCH_TIMEOUT_MS,
    });

    assert.equal(bench.status, INVALID_CONFIGURATION, JSON.stringify([variables, argv]));
  }
});
