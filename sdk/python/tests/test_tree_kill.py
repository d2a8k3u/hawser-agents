import asyncio
import json
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

import pytest
from crash_child import (
    Child,
    Park,
    StoreLocation,
    await_parked,
    executed_keys,
    kill,
    open_store,
    release,
    spawned_children,
)
from fake_provider import FakeProvider, instructions_of
from memory_port import ExactMemoryPort
from store_harness import query_postgres, query_sqlite
from test_durability import HeldRequest, report
from tree_crash_child import (
    ACTOR,
    CHILD_INSTRUCTIONS,
    DONE_TEXT,
    FAN_OUT_CITIES,
    MEMORY_TENANT,
    Scenario,
    TreeAction,
    TreeCommand,
    act_on_tree,
    build_tree,
    tenant_of,
    tree_script,
)

from hawser_agents import InMemoryStore
from hawser_agents.stores import Journal, Parent
from hawser_agents.stores.contract import DEFAULT_TENANT

Spawn = Callable[[TreeCommand], Child]
Report = dict[str, object]
Journals = dict[str, tuple[str, ...]]
Item = TypeVar("Item")

CHILD_SCRIPT = Path(__file__).with_name("tree_crash_child.py")
PARK_SIGNAL_TIMEOUT_S = 30
WORKFLOW_OUTPUT = json.dumps(
    [f"18 celsius in {city}" for city in FAN_OUT_CITIES],
    separators=(",", ":"),
)
LOST_THE_RUN: Report = {"error": "RunConflict"}
RUNS_TABLE_IDS = "SELECT run_id FROM hawser_agents_runs"
MEMORY_ROWS = "SELECT id FROM hawser_agents_memory"


@dataclass(frozen=True)
class Write:
    run_id: str
    creates: bool
    types: tuple[str, ...]


@dataclass(frozen=True)
class MatrixScenario:
    name: Scenario
    writes: int
    tools_run: int
    model_requests: int
    output: str


@dataclass(frozen=True)
class KillPoint:
    label: str
    park: Park | None
    held_request: int | None = None


@dataclass(frozen=True)
class Reference:
    journals: Journals
    writes: tuple[Write, ...]
    requests: tuple[str, ...]
    executed: tuple[str, ...]
    outcome: Report


@dataclass(frozen=True)
class Recovery:
    reference: Reference
    at_kill: dict[str, tuple[str, ...] | None]
    final: dict[str, tuple[str, ...] | None]
    outcome: Report
    executed: list[str]
    run_ids: list[str]


@dataclass(frozen=True)
class Deployment:
    scenario: Scenario
    store: StoreLocation
    provider_url: str
    executions: Path
    run_id: str
    at_most_once: bool = False

    def command(
        self,
        action: TreeAction,
        *,
        park: Park | None = None,
        park_after_memory_write: bool = False,
    ) -> TreeCommand:
        return TreeCommand(
            scenario=self.scenario,
            store=self.store,
            provider_url=self.provider_url,
            executions=str(self.executions),
            run_id=self.run_id,
            action=action,
            park=park,
            park_after_memory_write=park_after_memory_write,
            at_most_once=self.at_most_once,
        )


AS_TOOL = MatrixScenario("as_tool", 10, 2, 5, DONE_TEXT)
HANDOFF = MatrixScenario("handoff", 7, 1, 3, DONE_TEXT)
WORKFLOW = MatrixScenario("workflow", 15, 10, 2, WORKFLOW_OUTPUT)
MATRIX_SCENARIOS = {
    scenario.name: scenario for scenario in (AS_TOOL, HANDOFF, WORKFLOW)
}


def kill_points(scenario: MatrixScenario) -> list[KillPoint]:
    return [
        *(
            KillPoint(f"before_write_{write}", Park("before_write", write))
            for write in range(1, scenario.writes)
        ),
        *(
            KillPoint(f"after_write_{write}", Park("after_write", write))
            for write in range(scenario.writes)
        ),
        *(
            KillPoint(f"tool_{index}", Park("tool", index))
            for index in range(scenario.tools_run)
        ),
        *(
            KillPoint(f"model_request_{index}", None, index)
            for index in range(scenario.model_requests)
        ),
    ]


KILL_CASES = [
    pytest.param(scenario, point, id=f"{scenario.name}-{point.label}")
    for scenario in MATRIX_SCENARIOS.values()
    for point in kill_points(scenario)
]


class TreeWriteRecorder(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.writes: list[Write] = []

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        epoch = await super().create(
            tenant, run_id, entries, journal_version, closes, parent
        )
        self.writes.append(Write(run_id, True, entry_types(entries)))
        return epoch

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        await super().append(tenant, run_id, epoch, seq, entries, closes)
        self.writes.append(Write(run_id, False, entry_types(entries)))


def entry_types(entries: Sequence[str]) -> tuple[str, ...]:
    return tuple(json.loads(entry)["type"] for entry in entries)


def uninterrupted(
    scenario: Scenario,
    run_id: str,
    executions: Path,
    actions: Sequence[TreeAction] = ("run",),
) -> Reference:
    store = TreeWriteRecorder()
    tenant = tenant_of(scenario)

    async def run_to_the_end(provider_url: str) -> tuple[Report, Journals]:
        tree = build_tree(
            scenario, store, provider_url, executions, None, ExactMemoryPort()
        )
        for action in actions:
            result = await act_on_tree(tree, scenario, action, run_id)
        journals: Journals = {}
        for written in store.writes:
            journal = await store.load(tenant, written.run_id)
            assert journal is not None
            journals[written.run_id] = journal.entries
        outcome: Report = {
            "status": result.status,
            "output": result.output,
            "children": [child.status for child in result.children],
        }
        return outcome, journals

    with FakeProvider((), reply_to=tree_script(scenario)) as fake:
        outcome, journals = asyncio.run(run_to_the_end(fake.url))
        requests = tuple(instructions_of(request) for request in fake.requests)
    return Reference(
        journals=journals,
        writes=tuple(store.writes),
        requests=requests,
        executed=tuple(executed_keys(executions)),
        outcome=outcome,
    )


def stored_journals(
    location: StoreLocation, tenant: str, run_ids: Sequence[str]
) -> dict[str, tuple[str, ...] | None]:
    async def load() -> dict[str, tuple[str, ...] | None]:
        async with open_store(location) as store:
            loaded: dict[str, Journal | None] = {
                run_id: await store.load(tenant, run_id) for run_id in run_ids
            }
        return {
            run_id: None if journal is None else journal.entries
            for run_id, journal in loaded.items()
        }

    return asyncio.run(load())


def stored_run_ids(location: StoreLocation) -> list[str]:
    query = query_sqlite if location.kind == "sqlite" else query_postgres
    return sorted(
        str(run_id)
        for (run_id,) in asyncio.run(query(location.address, RUNS_TABLE_IDS))
    )


def journaled_tool_keys(
    tenant: str, journals: dict[str, tuple[str, ...] | None]
) -> list[str]:
    return [
        f"{tenant}/{run_id}/{entry['effect']}"
        for run_id, entries in journals.items()
        for entry in (json.loads(line) for line in entries or ())
        if entry["type"] == "tool_returned"
    ]


def crash_and_recover(
    scenario: MatrixScenario,
    point: KillPoint,
    store: StoreLocation,
    scratch: Path,
    spawn: Spawn,
) -> Recovery:
    run_id = uuid.uuid4().hex
    reference = uninterrupted(scenario.name, run_id, scratch / "reference-executions")
    provider_hold = HeldRequest(tree_script(scenario.name), point.held_request)
    with FakeProvider((), reply_to=provider_hold) as fake:
        deployment = Deployment(
            scenario.name, store, fake.url, scratch / "executions", run_id
        )
        crashing = spawn(deployment.command("run", park=point.park))
        if point.park is None:
            assert provider_hold.held.wait(PARK_SIGNAL_TIMEOUT_S)
        else:
            await_parked(crashing)
        kill(crashing)
        provider_hold.released.set()
        tenant = tenant_of(scenario.name)
        at_kill = stored_journals(store, tenant, list(reference.journals))
        outcome = report(spawn(deployment.command("resume")))
    return Recovery(
        reference=reference,
        at_kill=at_kill,
        final=stored_journals(store, tenant, list(reference.journals)),
        outcome=outcome,
        executed=executed_keys(deployment.executions),
        run_ids=stored_run_ids(store),
    )


@pytest.fixture
def sqlite_store(tmp_path: Path) -> StoreLocation:
    return StoreLocation("sqlite", str(tmp_path / "journal.sqlite3"))


@pytest.fixture
def isolated_postgres_store(isolated_postgres_dsn: str) -> StoreLocation:
    return StoreLocation("postgres", isolated_postgres_dsn)


@pytest.fixture(
    params=[
        pytest.param("sqlite_store", id="sqlite"),
        pytest.param(
            "isolated_postgres_store", id="postgres", marks=pytest.mark.postgres
        ),
    ]
)
def durable_store(request: pytest.FixtureRequest) -> StoreLocation:
    location: StoreLocation = request.getfixturevalue(request.param)
    return location


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    with spawned_children(CHILD_SCRIPT) as spawn_child:
        yield spawn_child


@pytest.mark.parametrize(
    "scenario", MATRIX_SCENARIOS.values(), ids=MATRIX_SCENARIOS.keys()
)
def test_tree_kill_matrix_covers_every_store_write_tool_and_model_call(
    scenario: MatrixScenario, tmp_path: Path
) -> None:
    reference = uninterrupted(scenario.name, uuid.uuid4().hex, tmp_path / "executions")

    assert (
        len(reference.writes),
        len(reference.executed),
        len(reference.requests),
        reference.outcome["output"],
    ) == (scenario.writes, scenario.tools_run, scenario.model_requests, scenario.output)


def is_prefix(at_kill: tuple[str, ...] | None, final: tuple[str, ...]) -> bool:
    return at_kill is None or final[: len(at_kill)] == at_kill


@pytest.mark.parametrize(("scenario", "point"), KILL_CASES)
def test_tree_kill_matrix_resume_equals_uninterrupted(
    scenario: MatrixScenario,
    point: KillPoint,
    sqlite_store: StoreLocation,
    tmp_path: Path,
    spawn: Spawn,
) -> None:
    recovery = crash_and_recover(scenario, point, sqlite_store, tmp_path, spawn)

    reference = recovery.reference
    journaled_at_kill = journaled_tool_keys(DEFAULT_TENANT, recovery.at_kill)
    assert recovery.outcome == reference.outcome
    assert recovery.final == reference.journals
    assert recovery.run_ids == sorted(reference.journals)
    assert all(
        is_prefix(recovery.at_kill[run_id], entries)
        for run_id, entries in reference.journals.items()
    )
    assert [recovery.executed.count(key) for key in journaled_at_kill] == [1] * len(
        journaled_at_kill
    )
    assert sorted(set(recovery.executed)) == sorted(reference.executed)


def first_index(values: Sequence[Item], matches: Callable[[Item], bool]) -> int:
    return next(index for index, value in enumerate(values) if matches(value))


def write_kill_labels(write: int) -> list[str]:
    return [f"before_write_{write}", f"after_write_{write}"]


def child_boundary_labels(reference: Reference, root_id: str) -> dict[str, list[str]]:
    child_tool = first_index(
        reference.executed,
        lambda key: not key.startswith(f"{DEFAULT_TENANT}/{root_id}/"),
    )
    child_request = first_index(
        reference.requests, lambda instructions: instructions == CHILD_INSTRUCTIONS
    )
    child_create = first_index(
        reference.writes, lambda write: write.creates and write.run_id != root_id
    )
    child_append = first_index(
        reference.writes, lambda write: not write.creates and write.run_id != root_id
    )
    return {
        "child model call": [f"model_request_{child_request}"],
        "child tool dispatch": [f"tool_{child_tool}"],
        "child create": write_kill_labels(child_create),
        "child append": write_kill_labels(child_append),
    }


def child_created_labels(reference: Reference) -> list[str]:
    return write_kill_labels(
        first_index(reference.writes, lambda write: "child_created" in write.types)
    )


def test_named_tree_boundaries_are_kill_points(tmp_path: Path) -> None:
    root_id = uuid.uuid4().hex
    as_tool = uninterrupted("as_tool", root_id, tmp_path / "as-tool-executions")
    handoff = uninterrupted("handoff", root_id, tmp_path / "handoff-executions")

    named = {
        **{
            boundary: (AS_TOOL, labels)
            for boundary, labels in child_boundary_labels(as_tool, root_id).items()
        },
        "handoff child_created": (HANDOFF, child_created_labels(handoff)),
    }
    missing = {
        boundary: sorted(set(labels) - {point.label for point in kill_points(scenario)})
        for boundary, (scenario, labels) in named.items()
    }
    assert missing == {boundary: [] for boundary in named}


def memory_rows(dsn: str) -> list[str]:
    return [
        str(item_id) for (item_id,) in asyncio.run(query_postgres(dsn, MEMORY_ROWS))
    ]


def written_memory_ids(entries: tuple[str, ...] | None) -> list[object]:
    returned = [
        json.loads(entry)
        for entry in entries or ()
        if json.loads(entry)["type"] == "tool_returned"
    ]
    return [item_id for entry in returned for item_id in entry["output"]["ids"]]


def test_memory_write_killed_before_its_result_is_journaled_keeps_one_row(
    vector_database_dsn: str, tmp_path: Path, spawn: Spawn
) -> None:
    store = StoreLocation("postgres", vector_database_dsn)
    run_id = uuid.uuid4().hex
    reference = uninterrupted("memory", run_id, tmp_path / "reference-executions")

    with FakeProvider((), reply_to=tree_script("memory")) as fake:
        deployment = Deployment(
            "memory", store, fake.url, tmp_path / "executions", run_id
        )
        crashing = spawn(deployment.command("run", park_after_memory_write=True))
        await_parked(crashing)
        kill(crashing)
        at_kill = stored_journals(store, MEMORY_TENANT, [run_id])[run_id]
        rows_at_kill = memory_rows(vector_database_dsn)
        outcome = report(spawn(deployment.command("resume")))

    final = stored_journals(store, MEMORY_TENANT, [run_id])
    written = written_memory_ids(final[run_id])
    assert at_kill is not None
    assert entry_types(at_kill)[-1] == "tool_called"
    assert rows_at_kill == written
    assert outcome == reference.outcome
    assert final == reference.journals
    assert memory_rows(vector_database_dsn) == written
    assert len(written) == 1


def test_child_approval_killed_while_suspended_is_approved_from_a_new_process(
    sqlite_store: StoreLocation, tmp_path: Path, spawn: Spawn
) -> None:
    run_id = uuid.uuid4().hex
    suspension = uninterrupted("child_approval", run_id, tmp_path / "suspended")
    reference = uninterrupted(
        "child_approval", run_id, tmp_path / "approved", ("run", "approve")
    )

    with FakeProvider((), reply_to=tree_script("child_approval")) as fake:
        deployment = Deployment(
            "child_approval", sqlite_store, fake.url, tmp_path / "executions", run_id
        )
        last_suspension_write = Park("after_write", len(suspension.writes) - 1)
        crashing = spawn(deployment.command("run", park=last_suspension_write))
        await_parked(crashing)
        kill(crashing)
        at_kill = stored_journals(
            sqlite_store, DEFAULT_TENANT, list(suspension.journals)
        )
        approval = report(spawn(deployment.command("approve")))

    final = stored_journals(sqlite_store, DEFAULT_TENANT, list(reference.journals))
    decisions = [
        json.loads(entry)
        for entries in final.values()
        for entry in entries or ()
        if json.loads(entry)["type"] == "approval_decided"
    ]
    assert suspension.outcome == {
        "status": "suspended",
        "output": None,
        "children": ["suspended"],
    }
    assert at_kill == suspension.journals
    assert (
        approval
        == reference.outcome
        == {
            "status": "completed",
            "output": DONE_TEXT,
            "children": ["completed"],
        }
    )
    assert final == reference.journals
    assert [(decided["approved"], decided["actor"]) for decided in decisions] == [
        (True, ACTOR)
    ]
    assert executed_keys(deployment.executions) == list(reference.executed)


def test_two_workers_resuming_one_tree_create_each_child_once(
    durable_store: StoreLocation, tmp_path: Path, spawn: Spawn
) -> None:
    run_id = uuid.uuid4().hex
    reference = uninterrupted("as_tool", run_id, tmp_path / "reference-executions")
    child_create = first_index(
        reference.writes,
        lambda write: write.creates and write.run_id != run_id,
    )

    with FakeProvider((), reply_to=tree_script("as_tool")) as fake:
        deployment = Deployment(
            "as_tool", durable_store, fake.url, tmp_path / "executions", run_id
        )
        crashing = spawn(
            deployment.command("run", park=Park("before_write", child_create))
        )
        await_parked(crashing)
        kill(crashing)
        at_kill_ids = stored_run_ids(durable_store)
        workers = [
            spawn(deployment.command("resume", park=Park("before_claim")))
            for _ in range(2)
        ]
        for worker in workers:
            await_parked(worker)
        for worker in workers:
            release(worker)
        outcomes = [report(worker) for worker in workers]

    final = stored_journals(durable_store, DEFAULT_TENANT, list(reference.journals))
    assert at_kill_ids == [run_id]
    assert sorted(outcomes, key=len) == [LOST_THE_RUN, reference.outcome]
    assert stored_run_ids(durable_store) == sorted(reference.journals)
    assert final == reference.journals
    assert sorted(executed_keys(deployment.executions)) == sorted(reference.executed)


def killed_while_its_first_tool_runs(
    deployment: Deployment, action: TreeAction, spawn: Spawn
) -> str:
    crashing = spawn(deployment.command(action, park=Park("tool", 0)))
    await_parked(crashing)
    kill(crashing)
    [killed_key] = executed_keys(deployment.executions)
    return killed_key


@pytest.mark.parametrize(
    ("at_most_once", "invocations"),
    [(True, 1), (False, 2)],
    ids=["at_most_once", "default"],
)
def test_at_most_once_tool_killed_while_running_is_never_run_again(
    at_most_once: bool,
    invocations: int,
    durable_store: StoreLocation,
    tmp_path: Path,
    spawn: Spawn,
) -> None:
    with FakeProvider((), reply_to=tree_script("as_tool")) as fake:
        deployment = Deployment(
            "as_tool",
            durable_store,
            fake.url,
            tmp_path / "executions",
            uuid.uuid4().hex,
            at_most_once,
        )
        killed_key = killed_while_its_first_tool_runs(deployment, "run", spawn)
        outcome = report(spawn(deployment.command("resume")))

    assert executed_keys(deployment.executions).count(killed_key) == invocations
    assert outcome == {
        "status": "completed",
        "output": DONE_TEXT,
        "children": ["completed"],
    }


def test_approved_at_most_once_tool_killed_while_running_is_never_run_again(
    sqlite_store: StoreLocation, tmp_path: Path, spawn: Spawn
) -> None:
    with FakeProvider((), reply_to=tree_script("child_approval")) as fake:
        deployment = Deployment(
            "child_approval",
            sqlite_store,
            fake.url,
            tmp_path / "executions",
            uuid.uuid4().hex,
            at_most_once=True,
        )
        suspended = report(spawn(deployment.command("run")))
        killed_key = killed_while_its_first_tool_runs(deployment, "approve", spawn)
        outcome = report(spawn(deployment.command("resume")))

    assert suspended["status"] == "suspended"
    assert executed_keys(deployment.executions) == [killed_key]
    assert outcome == {
        "status": "completed",
        "output": DONE_TEXT,
        "children": ["completed"],
    }


def test_two_workers_resuming_an_interrupted_call_run_it_zero_times(
    durable_store: StoreLocation, tmp_path: Path, spawn: Spawn
) -> None:
    with FakeProvider((), reply_to=tree_script("handoff")) as fake:
        deployment = Deployment(
            "handoff",
            durable_store,
            fake.url,
            tmp_path / "executions",
            uuid.uuid4().hex,
            at_most_once=True,
        )
        killed_key = killed_while_its_first_tool_runs(deployment, "run", spawn)
        workers = [
            spawn(deployment.command("resume", park=Park("before_claim")))
            for _ in range(2)
        ]
        for worker in workers:
            await_parked(worker)
        for worker in workers:
            release(worker)
        [lost, won] = sorted((report(worker) for worker in workers), key=len)

    final = stored_journals(
        durable_store, DEFAULT_TENANT, stored_run_ids(durable_store)
    )
    assert lost == LOST_THE_RUN
    assert (won["status"], won["output"]) == ("completed", DONE_TEXT)
    assert executed_keys(deployment.executions) == [killed_key]
    assert journaled_tool_keys(DEFAULT_TENANT, final) == [killed_key]
