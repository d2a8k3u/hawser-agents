import asyncio
import stat
from pathlib import Path

import pytest
from live_common import (
    SCRATCH_PARENT_VAR,
    TWO_TOOLS_ANSWER,
    TWO_TOOLS_INPUT,
    TWO_TOOLS_INSTRUCTIONS,
    TWO_TOOLS_SHELF,
    run_live,
    scratch_directory,
    stream_problems,
    trim_problems,
    two_tools_problems,
)
from live_key_canary import KEY_VARIABLES
from live_key_canary import main as scan_for_keys

from hawser_agents import RunResult, Usage

HANG_S = 2.0
SHORT_TIMEOUT_S = 0.05
USED_TOKENS = Usage(10, 5)
UNUSED_TOKENS = Usage(0, 0)
ANSWER_ENTRIES: list[dict[str, object]] = [
    {"type": "tool_returned"},
    {"type": "tool_returned"},
    {"type": "run_completed"},
]


def completed_result(output: str, usage: Usage = USED_TOKENS) -> RunResult:
    return RunResult(
        run_id="run",
        status="completed",
        output=output,
        reason=None,
        usage=usage,
        pending_approvals=(),
        journal_version=1,
        children=(),
        handed_off_to=(),
    )


class HangingRunner:
    async def run(self, input: str) -> RunResult:
        await asyncio.sleep(HANG_S)
        raise AssertionError("run was not cancelled")


class TimeoutRaisingRunner:
    async def run(self, input: str) -> RunResult:
        raise TimeoutError("inner")


def test_scratch_directories_are_private_and_unpredictable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(SCRATCH_PARENT_VAR, str(tmp_path))

    first = scratch_directory()
    second = scratch_directory()

    assert first != second
    assert first.parent == tmp_path
    assert stat.S_IMODE(first.stat().st_mode) == 0o700
    assert stat.S_IMODE(second.stat().st_mode) == 0o700


def test_run_that_outlasts_the_timeout_ends_the_script_with_a_failure() -> None:
    with pytest.raises(SystemExit, match="FAIL run exceeded 0.05 s"):
        asyncio.run(run_live(HangingRunner(), "go", SHORT_TIMEOUT_S))


def test_timeout_error_raised_by_the_run_itself_is_not_reported_as_the_run_limit() -> (
    None
):
    with pytest.raises(TimeoutError, match="inner"):
        asyncio.run(run_live(TimeoutRaisingRunner(), "go", SHORT_TIMEOUT_S))


def test_two_tools_prompt_states_no_tool_output() -> None:
    prompt = f"{TWO_TOOLS_INSTRUCTIONS} {TWO_TOOLS_INPUT}"

    assert TWO_TOOLS_SHELF not in prompt
    assert TWO_TOOLS_ANSWER not in prompt


def test_run_that_returns_no_usage_is_a_problem() -> None:
    result = completed_result(f"The answer is {TWO_TOOLS_ANSWER}", UNUSED_TOKENS)

    assert two_tools_problems(result, ANSWER_ENTRIES) == ["no usage recorded"]


def test_run_that_skips_a_tool_is_a_problem() -> None:
    result = completed_result(f"The answer is {TWO_TOOLS_ANSWER}")
    entries: list[dict[str, object]] = [
        {"type": "tool_returned"},
        {"type": "run_completed"},
    ]

    assert two_tools_problems(result, entries) == ["1 tool_returned entries"]


def test_streamed_text_that_differs_from_the_output_is_a_problem() -> None:
    result = completed_result(f"The answer is {TWO_TOOLS_ANSWER}")

    assert stream_problems("The answer is", result) == [
        "streamed text differs from the run output"
    ]
    assert stream_problems(f"The answer is {TWO_TOOLS_ANSWER}", result) == []


def test_trim_without_a_tool_step_after_it_is_a_problem() -> None:
    entries: list[dict[str, object]] = [
        {"type": "tool_returned"},
        {"type": "history_trimmed"},
        {"type": "model_called"},
        {"type": "run_completed"},
    ]

    assert trim_problems(entries) == ["no tool step after history_trimmed"]


def test_trim_followed_by_a_rejected_call_is_a_problem() -> None:
    entries: list[dict[str, object]] = [
        {"type": "history_trimmed"},
        {"type": "model_failed", "class": "rejected"},
        {"type": "tool_returned"},
    ]

    assert trim_problems(entries) == ["1 model_failed entries of class rejected"]


def test_run_without_a_trim_is_a_problem() -> None:
    assert trim_problems([{"type": "tool_returned"}]) == ["no history_trimmed entry"]


def test_scan_reports_a_gemini_key_found_in_a_captured_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    gemini_key = "gemini-canary-7d41"
    for name in KEY_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", gemini_key)
    leaking = tmp_path / "stdout.txt"
    leaking.write_text(f"called with {gemini_key}")

    assert scan_for_keys([str(leaking)]) == 1
    assert capsys.readouterr().out == f"FAIL key found in {leaking}\n"
