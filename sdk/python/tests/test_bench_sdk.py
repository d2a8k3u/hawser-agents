import gc
import json
from collections import Counter
from collections.abc import Iterator

import pytest

from bench import BUDGET_SCALE_VAR, INVALID_CONFIGURATION
from bench_sdk import (
    LOAD_GC_THRESHOLDS,
    MEASUREMENTS,
    METRICS_BY_MEASUREMENT,
    PG_DSN_VAR,
    STAGGER_S,
    AppendSample,
    JournalFaults,
    SearchOutcome,
    append_intervals_ns,
    busy_queue_floor,
    child_entry_bytes,
    cross_tenant_canary_hits,
    duplicate_effects,
    entries_per_s,
    first_delta_overhead_p99_ms,
    hol_wait_ratio,
    journal_defects,
    journal_faults,
    load_gc,
    load_kind,
    main,
    mean_recall,
    min_k_matching_pct,
    over_budget,
    parse_only,
    peak_in_flight,
    recall_at_k,
    require_child_effects,
    selected_metrics,
    short_of_load_target,
    start_delays_s,
    steady_window,
)

SECOND_NS = 1_000_000_000
MS_NS = 1_000_000
LOAD_BEGAN_NS = 10 * SECOND_NS
LOAD_ENDED_NS = 20 * SECOND_NS
CPYTHON_DEFAULT_GC_THRESHOLDS = (700, 10, 10)


@pytest.fixture
def default_gc() -> Iterator[None]:
    original = gc.get_threshold()
    gc.set_threshold(*CPYTHON_DEFAULT_GC_THRESHOLDS)
    try:
        yield
    finally:
        gc.unfreeze()
        gc.set_threshold(*original)


@pytest.mark.usefixtures("default_gc")
def test_load_gc_freezes_tracked_objects_and_raises_thresholds_during_the_load() -> (
    None
):
    with load_gc():
        assert gc.get_threshold() == LOAD_GC_THRESHOLDS
        assert gc.get_freeze_count() > 0


@pytest.mark.usefixtures("default_gc")
def test_load_gc_restores_thresholds_and_unfreezes_after_the_load() -> None:
    with load_gc():
        pass

    assert gc.get_threshold() == CPYTHON_DEFAULT_GC_THRESHOLDS
    assert gc.get_freeze_count() == 0


@pytest.mark.usefixtures("default_gc")
def test_load_gc_restores_thresholds_when_the_load_raises() -> None:
    with pytest.raises(RuntimeError, match="load failed"), load_gc():
        raise RuntimeError("load failed")

    assert gc.get_threshold() == CPYTHON_DEFAULT_GC_THRESHOLDS
    assert gc.get_freeze_count() == 0


def sample(began_ns: int, entries: int = 1, run_id: str = "run") -> AppendSample:
    return AppendSample(run_id=run_id, began_ns=began_ns, elapsed_ns=0, entries=entries)


def test_steady_window_excludes_two_seconds_at_each_edge() -> None:
    window = steady_window(LOAD_BEGAN_NS, LOAD_ENDED_NS)
    samples = [
        sample(12 * SECOND_NS - 1),
        sample(12 * SECOND_NS),
        sample(18 * SECOND_NS),
        sample(18 * SECOND_NS + 1),
    ]

    assert window.within(samples) == [sample(12 * SECOND_NS), sample(18 * SECOND_NS)]


def test_start_delays_spread_runs_over_the_whole_stagger() -> None:
    delays = start_delays_s(1_000, seed=1)

    assert min(delays) >= 0
    assert max(delays) < STAGGER_S
    assert max(delays) - min(delays) > 0.9 * STAGGER_S


def test_start_delays_are_a_fixed_function_of_the_seed() -> None:
    assert start_delays_s(3, seed=7) == [
        1.4413921096273075,
        1.263446233134509,
        0.8294366114443472,
    ]


def test_steady_window_rejects_a_load_too_short_to_have_one() -> None:
    with pytest.raises(ValueError, match="steady window"):
        steady_window(LOAD_BEGAN_NS, LOAD_BEGAN_NS + 4 * SECOND_NS)


def test_rate_counts_entries_appended_inside_the_window_per_second() -> None:
    window = steady_window(LOAD_BEGAN_NS, LOAD_ENDED_NS)
    samples = [
        sample(11 * SECOND_NS, entries=1_000),
        sample(13 * SECOND_NS, entries=3),
        sample(17 * SECOND_NS, entries=5),
    ]

    assert entries_per_s(window, samples) == 8 / 6


def test_append_intervals_pair_consecutive_appends_of_the_same_run() -> None:
    samples = [
        sample(100, run_id="a"),
        sample(150, run_id="b"),
        sample(130, run_id="a"),
        sample(400, run_id="b"),
        sample(190, run_id="a"),
    ]

    assert sorted(append_intervals_ns(samples)) == [30, 60, 250]


def entry(seq: int, type: str = "model_called", effect: int | None = None) -> str:
    fields: dict[str, object] = {"seq": seq, "type": type}
    if effect is not None:
        fields["effect"] = effect
    return json.dumps(fields)


@pytest.mark.parametrize(
    ("entries", "defects"),
    [
        (
            [
                entry(0, "run_started"),
                entry(1, "tool_called"),
                entry(2, "tool_returned", effect=1),
            ],
            0,
        ),
        ([entry(0, "run_started"), entry(2)], 1),
        ([entry(0, "run_started"), entry(1), entry(1)], 1),
        ([entry(0, "run_started"), entry(1, "tool_called")], 1),
        (
            [
                entry(0, "run_started"),
                entry(1, "tool_called"),
                entry(2, "tool_returned", effect=1),
                entry(3, "tool_returned", effect=1),
            ],
            1,
        ),
        ([entry(0, "run_started"), entry(1, "tool_returned", effect=7)], 1),
    ],
)
def test_journal_defects_count_gaps_duplicates_and_unpaired_tool_calls(
    entries: list[str], defects: int
) -> None:
    assert journal_defects(entries) == defects


def child_entry(seq: int, type: str, effect: int, pad: str = "") -> str:
    fields = {"seq": seq, "type": type, "effect": effect, "pad": pad}
    return json.dumps(fields, ensure_ascii=False)


STARTED = "child_started"
RETURNED = "child_returned"


@pytest.mark.parametrize(
    ("entries", "faults"),
    [
        (
            [
                entry(0, "run_started"),
                child_entry(1, STARTED, 1),
                child_entry(2, RETURNED, 1),
            ],
            JournalFaults(lost=0, duplicate=0),
        ),
        (
            [entry(0, "run_started"), entry(2), entry(2)],
            JournalFaults(lost=1, duplicate=1),
        ),
        (
            [entry(0, "run_started"), child_entry(1, STARTED, 1)],
            JournalFaults(lost=1, duplicate=0),
        ),
        (
            [
                entry(0, "run_started"),
                child_entry(1, STARTED, 1),
                child_entry(2, RETURNED, 1),
                child_entry(3, RETURNED, 1),
            ],
            JournalFaults(lost=0, duplicate=1),
        ),
        (
            [
                entry(0, "run_started"),
                child_entry(1, STARTED, 1),
                child_entry(2, STARTED, 1),
                child_entry(3, RETURNED, 1),
            ],
            JournalFaults(lost=0, duplicate=1),
        ),
        (
            [entry(0, "run_started"), entry(1, "tool_returned", effect=7)],
            JournalFaults(lost=0, duplicate=1),
        ),
    ],
    ids=[
        "paired",
        "gap-and-repeat",
        "unreturned",
        "returned-twice",
        "started-twice",
        "orphan",
    ],
)
def test_journal_faults_split_lost_from_duplicate_entries_and_child_pairs(
    entries: list[str], faults: JournalFaults
) -> None:
    assert journal_faults(entries) == faults


def test_child_entry_bytes_sum_each_child_started_and_returned_pair() -> None:
    started = child_entry(1, STARTED, 1)
    returned = child_entry(4, RETURNED, 1, pad="é")
    other_started = child_entry(5, STARTED, 5)
    entries = [
        entry(0, "run_started"),
        started,
        entry(2),
        entry(3),
        returned,
        other_started,
    ]

    assert child_entry_bytes(entries) == {
        1: len(started) + len(returned) + 1,
        5: len(other_started),
    }


def test_tree_load_mix_is_a_quarter_with_a_child_and_a_tenth_workflows() -> None:
    mix = Counter(load_kind(index) for index in range(1_000))

    assert mix == {"lead": 250, "workflow": 100, "plain": 650}


def test_duplicate_effects_count_every_repeat_of_an_effect_key() -> None:
    assert duplicate_effects(["a", "b", "a", "c", "a", "b"]) == 3
    assert duplicate_effects(["a", "b"]) == 0


def test_child_effects_accept_every_planned_effect_even_when_one_repeats() -> None:
    require_child_effects(["a", "b", "a"], 2)


@pytest.mark.parametrize(
    ("keys", "distinct"),
    [(["a"], 1), (["a", "b", "c"], 3)],
    ids=["child-tool-skipped", "rerun-under-fresh-key"],
)
def test_child_effects_reject_a_distinct_count_off_the_plan(
    keys: list[str], distinct: int
) -> None:
    with pytest.raises(
        RuntimeError, match=f"child tools ran {distinct} distinct effects, not 2"
    ):
        require_child_effects(keys, 2)


@pytest.mark.parametrize(
    ("intervals", "peak"),
    [
        ([], 0),
        ([(0, 10), (5, 15), (12, 20)], 2),
        ([(0, 10), (10, 20)], 1),
        ([(0, 30), (1, 2), (3, 4), (5, 6), (1, 29)], 3),
    ],
    ids=["none", "overlap", "end-before-start", "nested"],
)
def test_peak_in_flight_counts_the_most_overlapping_intervals(
    intervals: list[tuple[int, int]], peak: int
) -> None:
    assert peak_in_flight(intervals) == peak


AT_BUDGET = {
    "pg_append_p99_ms": 20.0,
    "sqlite_append_p99_ms": 20.0,
    "load_lost_or_duplicate": 0.0,
    "rss_kib_per_suspended_run": 64.0,
    "resume_1000_p99_ms": 100.0,
    "pg_bytes_per_entry_overhead": 512.0,
    "tracing_step_p99_delta_ms": 0.5,
}


@pytest.mark.parametrize(
    ("changed", "exceeded"),
    [
        ({}, []),
        ({"pg_append_p99_ms": 20.001}, ["pg_append_p99_ms"]),
        ({"sqlite_append_p99_ms": 20.001}, ["sqlite_append_p99_ms"]),
        ({"load_lost_or_duplicate": 1.0}, ["load_lost_or_duplicate"]),
        ({"rss_kib_per_suspended_run": 64.001}, ["rss_kib_per_suspended_run"]),
        ({"resume_1000_p99_ms": 100.001}, ["resume_1000_p99_ms"]),
        ({"pg_bytes_per_entry_overhead": 512.001}, ["pg_bytes_per_entry_overhead"]),
        ({"tracing_step_p99_delta_ms": 0.501}, ["tracing_step_p99_delta_ms"]),
    ],
)
def test_over_budget_names_each_exceeded_metric(
    changed: dict[str, float], exceeded: list[str]
) -> None:
    assert over_budget({**AT_BUDGET, **changed}, 1.0) == exceeded


def test_over_budget_scales_every_budget_and_skips_unmeasured_metrics() -> None:
    measured = {"tracing_step_p99_delta_ms": 0.0004, "resume_1000_p99_ms": 0.2}

    assert over_budget(measured, 0.001) == ["resume_1000_p99_ms"]


def test_streams_report_cpu_per_stream_ungated() -> None:
    cpu_metric = "stream_cpu_ms_per_stream"
    measured = {name: 0.0 for name in METRICS_BY_MEASUREMENT["streams"]}
    measured[cpu_metric] = 1e9

    assert cpu_metric in selected_metrics(measured, frozenset({"streams"}))
    assert over_budget({cpu_metric: 1e9}, 1.0) == []


@pytest.mark.parametrize(
    ("measured", "missed"),
    [
        (
            {
                "pg_entries_per_s": 1_900.0,
                "sqlite_entries_per_s": 1_900.0,
                "load_runs_completed": 1_000.0,
            },
            [],
        ),
        ({"pg_entries_per_s": 1_899.9}, ["pg_entries_per_s"]),
        ({"sqlite_entries_per_s": 1_899.9}, ["sqlite_entries_per_s"]),
        ({"load_runs_completed": 999.0}, ["load_runs_completed"]),
    ],
)
def test_short_of_load_target_names_each_missed_floor(
    measured: dict[str, float], missed: list[str]
) -> None:
    assert short_of_load_target(measured) == missed


def test_parse_only_accepts_a_subset_and_defaults_to_all() -> None:
    assert parse_only(None) == frozenset(MEASUREMENTS)
    assert parse_only("tracing_overhead,append_latency") == frozenset(
        {"append_latency", "tracing_overhead"}
    )


def test_tenant_and_mcp_measurement_names_parse() -> None:
    assert parse_only("tenant_load,mcp") == frozenset({"tenant_load", "mcp"})


def test_tree_measurement_names_parse() -> None:
    names = "tree_load,journal_growth,tree_resume,workflow_scheduling"
    names += ",streams_beside_children"

    assert parse_only(names) == frozenset(names.split(","))


def test_purge_measurement_parses_and_gates_each_of_its_metrics() -> None:
    at_budget = {
        "sqlite_purge_batch_ms": 1_000.0,
        "sqlite_tree_delete_ms": 1_000.0,
        "pg_purge_batch_ms": 2_000.0,
    }
    just_over = {name: budget + 0.001 for name, budget in at_budget.items()}

    assert parse_only("purge") == frozenset({"purge"})
    assert selected_metrics(at_budget, frozenset({"purge"})) == at_budget
    assert over_budget(at_budget, 1.0) == []
    assert sorted(over_budget(just_over, 1.0)) == sorted(at_budget)


def test_hol_wait_ratio() -> None:
    call_ms = 100 * MS_NS
    contended_ns = [call_ms + wait * MS_NS for wait in [*([10] * 98), 150, 230]]

    assert hol_wait_ratio([50 * MS_NS, *contended_ns], call_ms) == 1.5


def test_busy_queue_floor_counts_calls_dispatched_but_not_yet_served() -> None:
    call_ns = 100
    busy_calls = [(0, 1_000), (0, 350), (0, 300), (250, 1_000)]

    assert busy_queue_floor(busy_calls, [100], call_ns) == 3
    assert busy_queue_floor(busy_calls, [250], call_ns) == 2
    assert busy_queue_floor(busy_calls, [100, 249], call_ns) == 2


def test_canary_scan_counts() -> None:
    canaries = {"a": b"canary-a-1f", "b": b"canary-b-2e"}
    blobs = [
        ("a", b"input canary-a-1f and canary-a-1f"),
        ("a", b"leak canary-b-2e here, canary-b-2e again"),
        ("b", b"canary-b-2e only"),
        ("b", b"log with canary-a-1f"),
        ("c", b"nothing"),
    ]

    assert cross_tenant_canary_hits(blobs, canaries) == 3


def test_stream_first_delta_overhead() -> None:
    pairs = [(1_000 * MS_NS, (1_000 + delay) * MS_NS) for delay in range(1, 101)]

    assert first_delta_overhead_p99_ms(pairs) == 99.0
    with pytest.raises(ValueError, match="before"):
        first_delta_overhead_p99_ms([(2 * MS_NS, MS_NS)])


EXACT_TOP_3 = (("a", 0.9), ("b", 0.8), ("c", 0.7))


@pytest.mark.parametrize(
    ("found", "exact", "recall"),
    [
        (EXACT_TOP_3, EXACT_TOP_3, 1.0),
        ((("a", 0.9), ("b", 0.8), ("x", 0.6)), EXACT_TOP_3, 2 / 3),
        ((("a", 0.9), ("b", 0.8), ("tied", 0.7)), EXACT_TOP_3, 1.0),
        ((("a", 0.9), ("a", 0.9), ("b", 0.8)), EXACT_TOP_3, 2 / 3),
        ((("a", 0.9),), EXACT_TOP_3, 1 / 3),
        ((("a", 0.9), ("b", 0.8), ("x", 0.75), ("c", 0.7)), EXACT_TOP_3, 2 / 3),
        ((), (), 1.0),
    ],
    ids=["all", "one-miss", "tie", "duplicate", "shortfall", "over-k", "none-match"],
)
def test_recall_at_k_counts_exact_top_k_ties_and_shortfall(
    found: tuple[tuple[str, float], ...],
    exact: tuple[tuple[str, float], ...],
    recall: float,
) -> None:
    assert recall_at_k(found, exact, k=3) == pytest.approx(recall)


def test_min_k_matching_pct_counts_searches_short_of_min_k_matching() -> None:
    searches = [
        SearchOutcome(found=EXACT_TOP_3, exact=EXACT_TOP_3),
        SearchOutcome(found=EXACT_TOP_3[:2], exact=EXACT_TOP_3[:2]),
        SearchOutcome(found=EXACT_TOP_3[:2], exact=EXACT_TOP_3),
        SearchOutcome(found=(), exact=EXACT_TOP_3[:1]),
    ]

    assert min_k_matching_pct(searches) == 50.0
    assert mean_recall(searches, k=3) == pytest.approx((1 + 1 + 2 / 3 + 0) / 4)


@pytest.mark.parametrize("value", ["", "unknown", "append_latency,,append_throughput"])
def test_parse_only_rejects_unknown_measurements(value: str) -> None:
    with pytest.raises(ValueError, match="--only"):
        parse_only(value)


@pytest.mark.parametrize(
    ("variables", "argv"),
    [
        ({}, []),
        ({PG_DSN_VAR: "postgresql://127.0.0.1:1/x", BUDGET_SCALE_VAR: "-1"}, []),
        ({PG_DSN_VAR: "postgresql://127.0.0.1:1/x"}, ["--only", "unknown"]),
    ],
)
def test_invalid_configuration_exits_before_measuring(
    monkeypatch: pytest.MonkeyPatch, variables: dict[str, str], argv: list[str]
) -> None:
    monkeypatch.delenv(PG_DSN_VAR, raising=False)
    monkeypatch.delenv(BUDGET_SCALE_VAR, raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)

    assert main(argv) == INVALID_CONFIGURATION
