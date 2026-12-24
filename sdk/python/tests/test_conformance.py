import asyncio
import json
from pathlib import Path

import pytest

from conformance.driver import (
    COMPOSITION_SCENARIO_NAMES,
    DRIFT_DIR,
    DRIFT_SCENARIO_NAMES,
    GOVERNANCE_SCENARIO_NAMES,
    PROVIDER_SCENARIO_NAMES,
    SCENARIO_NAMES,
    Drive,
    Scenario,
    ShapeError,
    ToolCall,
    composition_goldens,
    drift_golden_path,
    drive_resumed,
    drive_scenario,
    drive_tree,
    drive_tree_from,
    fixture_tool,
    golden_path,
    governance_golden_path,
    providers_golden_path,
    scenario_names,
)
from hawser_agents._native import Run

NON_ASCII_INPUT = "café ✓ 😀"
CONCURRENT_TOOLS = 3
RENDEZVOUS_TIMEOUT_S = 5
STREAM_SCENARIO_NAMES = tuple(
    name for name in GOVERNANCE_SCENARIO_NAMES if name.startswith("stream_")
)


def invocation_counts(drive: Drive) -> dict[str, int]:
    return {call_id: len(keys) for call_id, keys in drive.invocations.items()}


def assert_drives_to_golden(scenario: Scenario, golden: Path) -> None:
    expected = golden.read_bytes()

    drive = asyncio.run(drive_scenario(scenario))

    assert drive.journal == expected.decode("utf-8").splitlines()
    assert drive.golden().encode() == expected
    assert_meets_expectation(scenario, drive)


def assert_meets_expectation(scenario: Scenario, drive: Drive) -> None:
    assert drive.status == scenario.expect.status
    assert drive.reason() == scenario.expect.reason
    assert drive.output() == scenario.expect.output
    assert invocation_counts(drive) == scenario.expect.tool_invocations
    assert all(len(set(keys)) == 1 for keys in drive.invocations.values())


def assert_every_prefix_resumes_to_golden(scenario: Scenario, golden: Path) -> None:
    expected = golden.read_text(encoding="utf-8").splitlines()

    for prefix_len in range(1, len(expected) + 1):
        drive = asyncio.run(drive_resumed(scenario, expected[:prefix_len]))

        assert drive.journal == expected, f"{golden.stem}[:{prefix_len}]"


def test_scenario_names_refuse_a_suite_without_scenarios(tmp_path: Path) -> None:
    (tmp_path / "scenarios").mkdir()
    (tmp_path / "scenarios" / "notes.txt").write_text("not a scenario")

    with pytest.raises(FileNotFoundError, match="no scenarios in"):
        scenario_names(tmp_path)


@pytest.mark.parametrize("name", SCENARIO_NAMES)
def test_scenario_matches_golden(name: str) -> None:
    assert_drives_to_golden(Scenario.load(name), golden_path(name))


@pytest.mark.parametrize("name", SCENARIO_NAMES)
def test_scenario_replay_every_prefix(name: str) -> None:
    assert_every_prefix_resumes_to_golden(Scenario.load(name), golden_path(name))


@pytest.mark.parametrize("name", PROVIDER_SCENARIO_NAMES)
def test_providers_scenario_matches_golden(name: str) -> None:
    assert_drives_to_golden(Scenario.load_providers(name), providers_golden_path(name))


@pytest.mark.parametrize("name", GOVERNANCE_SCENARIO_NAMES)
def test_governance_scenarios_match_goldens(name: str) -> None:
    assert_drives_to_golden(
        Scenario.load_governance(name), governance_golden_path(name)
    )


@pytest.mark.parametrize("name", GOVERNANCE_SCENARIO_NAMES)
def test_governance_replay_every_prefix(name: str) -> None:
    assert_every_prefix_resumes_to_golden(
        Scenario.load_governance(name), governance_golden_path(name)
    )


@pytest.mark.parametrize("name", DRIFT_SCENARIO_NAMES)
def test_drift_replay_every_prefix(name: str) -> None:
    scenario = Scenario.load_drift(name)
    golden = drift_golden_path(name).read_text(encoding="utf-8").splitlines()

    for prefix_len in range(1, len(golden) + 1):
        at = f"drift/{name}[:{prefix_len}]"
        drive = asyncio.run(drive_resumed(scenario, golden[:prefix_len]))

        assert drive.journal[:prefix_len] == golden[:prefix_len], at
        assert drive.status == scenario.expect.status, at
        assert drive.output() == scenario.expect.output, at
        assert drive.reason() == scenario.expect.reason, at
        if prefix_len == len(golden):
            assert drive.journal == golden, at


RETRY_DRIFT_SCENARIO = json.loads(
    (DRIFT_DIR / "scenarios" / "retry.json").read_text(encoding="utf-8")
)


@pytest.mark.parametrize(
    ("root", "problem"),
    [
        (
            {k: v for k, v in RETRY_DRIFT_SCENARIO.items() if k != "recorded_runtime"},
            r"retry\.recorded_runtime is required",
        ),
        (
            {**RETRY_DRIFT_SCENARIO, "recorded_runtime": []},
            r"retry\.recorded_runtime must be an object",
        ),
    ],
)
def test_drift_scenario_refuses_a_missing_or_malformed_recorded_runtime(
    root: dict[str, object], problem: str
) -> None:
    with pytest.raises(ShapeError, match=problem):
        Scenario.parse_drift("retry", json.dumps(root))


@pytest.mark.parametrize("name", COMPOSITION_SCENARIO_NAMES)
def test_composition_scenarios_match_goldens(name: str) -> None:
    scenario = Scenario.load_composition(name)

    tree = asyncio.run(drive_tree(scenario))

    assert tree.goldens() == composition_goldens(name)
    assert_meets_expectation(scenario, tree.outcome)


@pytest.mark.parametrize("name", COMPOSITION_SCENARIO_NAMES)
def test_composition_replay_every_prefix(name: str) -> None:
    scenario = Scenario.load_composition(name)
    goldens = composition_goldens(name)
    recorded = asyncio.run(drive_tree(scenario))

    for entries in range(1, len(recorded.appended) + 1):
        resumed = asyncio.run(drive_tree_from(scenario, recorded, entries))

        assert resumed.goldens() == goldens, f"{name}[:{entries}]"


def journaled_response_text(journal: list[str]) -> str:
    entries = [json.loads(entry) for entry in journal]
    return "".join(
        part["text"]
        for entry in entries
        if entry["type"] == "model_responded"
        for part in entry["response"]["content"]
        if part["type"] == "text"
    )


def session_secrets(scenario: Scenario) -> list[str]:
    session = json.dumps(scenario.session)
    groups: dict[str, dict[str, str]] = json.loads(session)["secrets"]
    return [secret for group in groups.values() for secret in group.values()]


@pytest.mark.parametrize("name", STREAM_SCENARIO_NAMES)
def test_stream_deltas_join_to_output(name: str) -> None:
    scenario = Scenario.load_governance(name)
    golden = governance_golden_path(name).read_text(encoding="utf-8").splitlines()
    [canary] = session_secrets(scenario)

    drive = asyncio.run(drive_scenario(scenario))
    streamed = "".join(drive.deltas)

    assert streamed == journaled_response_text(golden)
    assert canary not in streamed


def start_input(run_id: str, user_input: str) -> str:
    start = {
        "type": "start",
        "run_id": run_id,
        "agent": {
            "name": "assistant",
            "model": "test-model",
            "instructions": "Answer briefly.",
            "tools": [],
        },
        "input": user_input,
    }
    return json.dumps(start, ensure_ascii=False)


def test_parallel_tools_run_concurrently() -> None:
    async def drive_with_meeting_tools() -> Drive:
        everyone = asyncio.Barrier(CONCURRENT_TOOLS)

        async def meeting_tool(call: ToolCall) -> object:
            async with asyncio.timeout(RENDEZVOUS_TIMEOUT_S):
                await everyone.wait()
            return await fixture_tool(call)

        return await drive_scenario(Scenario.load("parallel_tools"), tool=meeting_tool)

    drive = asyncio.run(drive_with_meeting_tools())

    assert drive.golden().encode() == golden_path("parallel_tools").read_bytes()


def test_error_doc_passes_through_and_run_stays_usable() -> None:
    run = Run()

    error = json.loads(run.handle("{"))
    started = json.loads(run.handle(start_input("usable", "hi")))

    assert error["error"]["kind"] == "invalid_json"
    assert list(started) == ["ok"]


def test_non_ascii_round_trips_exactly() -> None:
    run = Run()

    doc = json.loads(run.handle(start_input("non_ascii", NON_ASCII_INPUT)))
    run_started = json.loads(doc["ok"]["entries"][0])

    assert run_started["input"] == NON_ASCII_INPUT
