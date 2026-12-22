from dataclasses import replace

import pytest

from bench import (
    BUDGET_SCALE_VAR,
    CALL_BUDGET_US,
    CHILD_START_BUDGET_US,
    GOVERNED_START_BUDGET_US,
    HISTORY_REQUEST_BUDGET_MS,
    INVALID_CONFIGURATION,
    STEP_BUDGET_US,
    Metrics,
    budget_scale,
    main,
    over_budget,
    p99,
)

DEFAULT_SCALE = 1.0
JUST_OVER_MARGIN = 0.001
GATED_METRICS = [
    "start_p99_us",
    "history_request_p99_ms",
    "step_p99_us",
    "openai_history_request_p99_ms",
    "anthropic_history_request_p99_ms",
    "governed_start_p99_us",
    "governed_tool_result_p99_us",
    "tree_tool_result_p99_us",
    "child_start_p99_us",
]


@pytest.mark.parametrize(
    ("sample_count", "expected"),
    [(100, 98), (150, 148), (1_000, 989), (10_000, 9_899)],
)
def test_p99_uses_ceil_index(sample_count: int, expected: int) -> None:
    descending = list(range(sample_count - 1, -1, -1))

    assert p99(descending) == expected


AT_BUDGET = Metrics(
    start_p99_us=CALL_BUDGET_US,
    history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS,
    history_request_decode_p99_ms=1_000.0,
    step_p99_us=STEP_BUDGET_US,
    openai_history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS,
    anthropic_history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS,
    governed_start_p99_us=GOVERNED_START_BUDGET_US,
    governed_tool_result_p99_us=CALL_BUDGET_US,
    tree_tool_result_p99_us=CALL_BUDGET_US,
    child_start_p99_us=CHILD_START_BUDGET_US,
)
TWICE_THE_BUDGET = Metrics(
    start_p99_us=2 * CALL_BUDGET_US,
    history_request_p99_ms=2 * HISTORY_REQUEST_BUDGET_MS,
    history_request_decode_p99_ms=0.0,
    step_p99_us=2 * STEP_BUDGET_US,
    openai_history_request_p99_ms=2 * HISTORY_REQUEST_BUDGET_MS,
    anthropic_history_request_p99_ms=2 * HISTORY_REQUEST_BUDGET_MS,
    governed_start_p99_us=2 * GOVERNED_START_BUDGET_US,
    governed_tool_result_p99_us=2 * CALL_BUDGET_US,
    tree_tool_result_p99_us=2 * CALL_BUDGET_US,
    child_start_p99_us=2 * CHILD_START_BUDGET_US,
)


@pytest.mark.parametrize(
    ("metrics", "expected"),
    [
        (AT_BUDGET, []),
        (
            replace(AT_BUDGET, start_p99_us=CALL_BUDGET_US + JUST_OVER_MARGIN),
            ["start_p99_us"],
        ),
        (
            replace(
                AT_BUDGET,
                history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS + JUST_OVER_MARGIN,
            ),
            ["history_request_p99_ms"],
        ),
        (
            replace(AT_BUDGET, step_p99_us=STEP_BUDGET_US + JUST_OVER_MARGIN),
            ["step_p99_us"],
        ),
        (
            replace(
                AT_BUDGET,
                openai_history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS
                + JUST_OVER_MARGIN,
            ),
            ["openai_history_request_p99_ms"],
        ),
        (
            replace(
                AT_BUDGET,
                anthropic_history_request_p99_ms=HISTORY_REQUEST_BUDGET_MS
                + JUST_OVER_MARGIN,
            ),
            ["anthropic_history_request_p99_ms"],
        ),
        (
            replace(
                AT_BUDGET,
                governed_start_p99_us=GOVERNED_START_BUDGET_US + JUST_OVER_MARGIN,
            ),
            ["governed_start_p99_us"],
        ),
        (
            replace(
                AT_BUDGET, governed_tool_result_p99_us=CALL_BUDGET_US + JUST_OVER_MARGIN
            ),
            ["governed_tool_result_p99_us"],
        ),
        (
            replace(
                AT_BUDGET, tree_tool_result_p99_us=CALL_BUDGET_US + JUST_OVER_MARGIN
            ),
            ["tree_tool_result_p99_us"],
        ),
        (
            replace(
                AT_BUDGET, child_start_p99_us=CHILD_START_BUDGET_US + JUST_OVER_MARGIN
            ),
            ["child_start_p99_us"],
        ),
        (TWICE_THE_BUDGET, GATED_METRICS),
    ],
)
def test_over_budget_names_each_exceeded_metric(
    metrics: Metrics, expected: list[str]
) -> None:
    assert over_budget(metrics, DEFAULT_SCALE) == expected


@pytest.mark.parametrize(
    ("metrics", "scale", "expected"),
    [(AT_BUDGET, 0.001, GATED_METRICS), (TWICE_THE_BUDGET, 2.0, [])],
)
def test_budget_scale_multiplies_every_budget(
    metrics: Metrics, scale: float, expected: list[str]
) -> None:
    assert over_budget(metrics, scale) == expected


@pytest.mark.parametrize(("value", "expected"), [(None, 1.0), ("0.5", 0.5)])
def test_budget_scale_reads_a_positive_decimal(
    value: str | None, expected: float
) -> None:
    assert budget_scale(value) == expected


@pytest.mark.parametrize("value", ["abc", "0", "inf", "1e-3", ""])
def test_budget_scale_rejects_anything_but_a_positive_decimal(value: str) -> None:
    with pytest.raises(ValueError, match=BUDGET_SCALE_VAR):
        budget_scale(value)


def test_invalid_budget_scale_exits_before_measuring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(BUDGET_SCALE_VAR, "abc")

    assert main() == INVALID_CONFIGURATION
