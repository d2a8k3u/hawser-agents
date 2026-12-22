import json
import math
import os
import re
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from functools import partial

from conformance.driver import CONFORMANCE_DIR, parse_output, seq_of
from hawser_agents._native import Run

BUDGETS_FIXTURE = "budgets.json"
DEFAULT_BUDGET_SCALE = 1.0
BUDGET_SCALE_VAR = "HAWSER_AGENTS_BUDGET_SCALE"
DECIMAL = re.compile(r"[0-9]+\.?[0-9]*|\.[0-9]+")
INVALID_CONFIGURATION = 2
OVER_BUDGET = 3
P99_PERCENT = 99
PERCENT = 100
NS_PER_US = 1_000
NS_PER_MS = 1_000_000

CALL_WARMUP = 1_000
CALL_MEASURED = 10_000
HISTORY_REQUEST_WARMUP = 100
HISTORY_REQUEST_MEASURED = 1_000
STEP_WARMUP = 1_000
STEP_MEASURED = 10_000
FAN_OUT_TOOL_CALLS = 64
HISTORY_REQUEST_MIN_BYTES = 1_048_576
PROVIDER_REPLY_NOW_MS = 0
PROVIDER_REPLY_RANDOM = 0
CHILD_RUN = "child_run"
MODEL_CALL = "model_call"

ModelResult = Callable[[int], str]


def bench_fixture(name: str) -> str:
    return (CONFORMANCE_DIR / "bench" / name).read_text(encoding="utf-8")


def parse_budgets(text: str) -> dict[str, float]:
    loaded: object = json.loads(text)
    if not isinstance(loaded, dict) or not all(
        type(budget) is int and budget > 0 for budget in loaded.values()
    ):
        raise ValueError(f"{BUDGETS_FIXTURE} must map names to positive integers")
    return {str(name): float(budget) for name, budget in loaded.items()}


BUDGETS = parse_budgets(bench_fixture(BUDGETS_FIXTURE))
CALL_BUDGET_US = BUDGETS["sdk_call_us"]
HISTORY_REQUEST_BUDGET_MS = BUDGETS["history_request_ms"]
STEP_BUDGET_US = BUDGETS["step_us"]
GOVERNED_START_BUDGET_US = BUDGETS["governed_start_us"]
CHILD_START_BUDGET_US = BUDGETS["sdk_child_start_us"]


@dataclass(frozen=True)
class Metrics:
    start_p99_us: float
    history_request_p99_ms: float
    history_request_decode_p99_ms: float
    step_p99_us: float
    openai_history_request_p99_ms: float
    anthropic_history_request_p99_ms: float
    governed_start_p99_us: float
    governed_tool_result_p99_us: float
    tree_tool_result_p99_us: float
    child_start_p99_us: float


def budget_scale(value: str | None) -> float:
    if value is None:
        return DEFAULT_BUDGET_SCALE
    if DECIMAL.fullmatch(value) is None or not 0 < float(value) < math.inf:
        raise ValueError(
            f"{BUDGET_SCALE_VAR} must be a decimal number above 0, got {value!r}"
        )
    return float(value)


def p99(samples: Sequence[int]) -> int:
    if not samples:
        raise ValueError("p99 needs at least one sample")
    rank = -(-P99_PERCENT * len(samples) // PERCENT)
    return sorted(samples)[rank - 1]


def over_budget(metrics: Metrics, scale: float) -> list[str]:
    gated = (
        ("start_p99_us", metrics.start_p99_us, CALL_BUDGET_US),
        (
            "history_request_p99_ms",
            metrics.history_request_p99_ms,
            HISTORY_REQUEST_BUDGET_MS,
        ),
        ("step_p99_us", metrics.step_p99_us, STEP_BUDGET_US),
        (
            "openai_history_request_p99_ms",
            metrics.openai_history_request_p99_ms,
            HISTORY_REQUEST_BUDGET_MS,
        ),
        (
            "anthropic_history_request_p99_ms",
            metrics.anthropic_history_request_p99_ms,
            HISTORY_REQUEST_BUDGET_MS,
        ),
        (
            "governed_start_p99_us",
            metrics.governed_start_p99_us,
            GOVERNED_START_BUDGET_US,
        ),
        (
            "governed_tool_result_p99_us",
            metrics.governed_tool_result_p99_us,
            CALL_BUDGET_US,
        ),
        (
            "tree_tool_result_p99_us",
            metrics.tree_tool_result_p99_us,
            CALL_BUDGET_US,
        ),
        ("child_start_p99_us", metrics.child_start_p99_us, CHILD_START_BUDGET_US),
    )
    return [name for name, value, budget in gated if value > budget * scale]


def timed_handle(run: Run, submitted: str) -> tuple[int, str]:
    began = time.perf_counter_ns()
    doc = run.handle(submitted)
    return time.perf_counter_ns() - began, doc


def bench_start(start: str) -> list[int]:
    samples = []
    for _ in range(CALL_WARMUP + CALL_MEASURED):
        elapsed, doc = timed_handle(Run(), start)
        parse_output(doc)
        samples.append(elapsed)
    return samples[CALL_WARMUP:]


def bench_next_input(
    setup: Sequence[str], submitted: str, warmup: int, measured: int
) -> list[int]:
    samples = []
    for _ in range(warmup + measured):
        run = Run()
        for earlier in setup:
            parse_output(run.handle(earlier))
        elapsed, doc = timed_handle(run, submitted)
        parse_output(doc)
        samples.append(elapsed)
    return samples[warmup:]


def bench_child_start(parent_start: str, delegate: str, child_result: str) -> list[int]:
    session = json.loads(parent_start)["session"]
    samples = []
    for _ in range(CALL_WARMUP + CALL_MEASURED):
        parent = Run()
        parse_output(parent.handle(parent_start))
        began = time.perf_counter_ns()
        delegated = parent.handle(delegate)
        child_start = json.loads(delegated)["ok"]["effects"][0]["start"]
        child_start["session"] = session
        started = Run().handle(json.dumps(child_start))
        returned = parent.handle(child_result)
        samples.append(time.perf_counter_ns() - began)
        require_effect(delegated, CHILD_RUN)
        parse_output(started)
        require_effect(returned, MODEL_CALL)
    return samples[CALL_WARMUP:]


def require_effect(doc: str, effect_type: str) -> None:
    _, output = parse_output(doc)
    if [effect.get("type") for effect in output.effects] != [effect_type]:
        raise RuntimeError(f"expected one {effect_type} effect, got {output.effects}")


def fan_out_model_result(model_call_seq: int) -> str:
    echo_calls = [
        {
            "type": "tool_call",
            "id": f"c{index}",
            "name": "echo",
            "arguments": {"text": "x"},
        }
        for index in range(FAN_OUT_TOOL_CALLS)
    ]
    return json.dumps(
        {
            "type": "model_result",
            "effect": model_call_seq,
            "response": {"content": echo_calls},
        }
    )


def provider_model_result(reply: object, model_call_seq: int) -> str:
    return json.dumps(
        {
            "type": "model_result",
            "effect": model_call_seq,
            "http": reply,
            "now_ms": PROVIDER_REPLY_NOW_MS,
            "random": PROVIDER_REPLY_RANDOM,
        }
    )


def fan_in(
    start: str, model_result: ModelResult, tool_output: object
) -> tuple[Run, str]:
    run = Run()
    _, started = parse_output(run.handle(start))
    model_call_seq = seq_of(started.effects[0], "model_call")
    _, fanned_out = parse_output(run.handle(model_result(model_call_seq)))
    tool_results = [
        json.dumps(
            {
                "type": "tool_result",
                "effect": seq_of(effect, "tool_call"),
                "output": tool_output,
            }
        )
        for effect in fanned_out.effects
    ]
    if len(tool_results) != FAN_OUT_TOOL_CALLS:
        raise RuntimeError(
            f"history model result fanned out to {len(tool_results)} tool calls,"
            f" not {FAN_OUT_TOOL_CALLS}"
        )
    for submitted in tool_results[:-1]:
        parse_output(run.handle(submitted))
    return run, tool_results[-1]


def bench_history_request(
    start: str, model_result: ModelResult, tool_output: object
) -> tuple[list[int], list[int]]:
    handle_samples = []
    decode_samples = []
    for _ in range(HISTORY_REQUEST_WARMUP + HISTORY_REQUEST_MEASURED):
        run, last_tool_result = fan_in(start, model_result, tool_output)
        handle_elapsed, doc = timed_handle(run, last_tool_result)
        began = time.perf_counter_ns()
        request = json.loads(doc)["ok"]["effects"][0]["request"]
        decode_elapsed = time.perf_counter_ns() - began
        if len(request.encode("utf-8")) < HISTORY_REQUEST_MIN_BYTES:
            raise RuntimeError(
                f"history request is below {HISTORY_REQUEST_MIN_BYTES} bytes"
            )
        handle_samples.append(handle_elapsed)
        decode_samples.append(decode_elapsed)
    return (
        handle_samples[HISTORY_REQUEST_WARMUP:],
        decode_samples[HISTORY_REQUEST_WARMUP:],
    )


def provider_history_request_p99_ms(fixture_name: str, tool_output: object) -> float:
    fixture = json.loads(bench_fixture(fixture_name))
    model_result = partial(provider_model_result, fixture["reply"])
    handle, _ = bench_history_request(
        json.dumps(fixture["start"]), model_result, tool_output
    )
    return p99(handle) / NS_PER_MS


def measure() -> Metrics:
    start = bench_fixture("start.json")
    tool_output: object = json.loads(bench_fixture("history-tool-output.json"))
    history_handle, history_decode = bench_history_request(
        bench_fixture("history-start.json"), fan_out_model_result, tool_output
    )
    step = bench_next_input(
        [start], bench_fixture("step-model-result.json"), STEP_WARMUP, STEP_MEASURED
    )
    governed_start = bench_fixture("governed-start.json")
    governed_tool_result = bench_next_input(
        [governed_start, bench_fixture("governed-model-result.json")],
        bench_fixture("governed-tool-result.json"),
        CALL_WARMUP,
        CALL_MEASURED,
    )
    tree_tool_result = bench_next_input(
        [bench_fixture("tree-start.json"), bench_fixture("tree-model-result.json")],
        bench_fixture("tree-tool-result.json"),
        CALL_WARMUP,
        CALL_MEASURED,
    )
    child_start = bench_child_start(
        bench_fixture("child-parent-start.json"),
        bench_fixture("child-delegate.json"),
        bench_fixture("child-result.json"),
    )
    return Metrics(
        start_p99_us=p99(bench_start(start)) / NS_PER_US,
        history_request_p99_ms=p99(history_handle) / NS_PER_MS,
        history_request_decode_p99_ms=p99(history_decode) / NS_PER_MS,
        step_p99_us=p99(step) / NS_PER_US,
        openai_history_request_p99_ms=provider_history_request_p99_ms(
            "history-request-openai.json", tool_output
        ),
        anthropic_history_request_p99_ms=provider_history_request_p99_ms(
            "history-request-anthropic.json", tool_output
        ),
        governed_start_p99_us=p99(bench_start(governed_start)) / NS_PER_US,
        governed_tool_result_p99_us=p99(governed_tool_result) / NS_PER_US,
        tree_tool_result_p99_us=p99(tree_tool_result) / NS_PER_US,
        child_start_p99_us=p99(child_start) / NS_PER_US,
    )


def main() -> int:
    try:
        scale = budget_scale(os.environ.get(BUDGET_SCALE_VAR))
    except ValueError as invalid:
        print(invalid, file=sys.stderr)
        return INVALID_CONFIGURATION
    metrics = measure()
    print(json.dumps({"host": "python", **asdict(metrics)}))
    exceeded = over_budget(metrics, scale)
    if exceeded:
        print(f"over budget: {', '.join(exceeded)}", file=sys.stderr)
        return OVER_BUDGET
    return 0


if __name__ == "__main__":
    sys.exit(main())
