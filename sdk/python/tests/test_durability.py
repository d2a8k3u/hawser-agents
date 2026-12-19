import asyncio
import itertools
import json
import sqlite3
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import pytest
from agent_harness import of_type, request_messages
from crash_child import (
    DENIAL_REASON,
    USER_INPUT,
    Action,
    Child,
    Command,
    Park,
    StoreLocation,
    act,
    await_parked,
    build_agent,
    executed_keys,
    kill,
    open_store,
    recorded_tools,
    release,
    spawned_children,
)
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    ReplyScript,
    openai_text,
    openai_tool_calls,
    rate_limited_reply,
    reply_by_tool_results,
)

from hawser_agents import (
    Agent,
    InMemoryStore,
    PostgresStore,
    RunResult,
    SQLiteStore,
    StoreUnavailable,
    tool,
)
from hawser_agents.stores import Journal, Parent
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tools import Tool

Spawn = Callable[[Command], Child]
Report = dict[str, object]

CHILD_SCRIPT = Path(__file__).with_name("crash_child.py")
PG_TEST_SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "pg-test.sh"
PROCESS_TIMEOUT_S = 60
OUTAGE_CONTAINER = "hawser-agents-pg-outage-py"
OUTAGE_PORT = "55433"
SCHEMA_RETRY_INTERVAL_S = 0.2
OUTAGE_UNAVAILABLE_BOUND_S = 30
SECOND_MODEL_CALL = 1
APPROVAL_CALL_ID = "call_report"
OSLO = {"city": "Oslo"}
WEATHER_CALL = ("call_weather", "get_weather", OSLO)
TIME_CALL = ("call_time", "get_time", OSLO)
REPORT_CALL = (APPROVAL_CALL_ID, "send_report", {"summary": "sunny at noon"})
DONE = openai_text("Done.")
COMPLETED: Report = {"status": "completed", "output": "Done.", "pending": []}
AWAITING_APPROVAL: Report = {
    "status": "suspended",
    "output": None,
    "pending": [APPROVAL_CALL_ID],
}
LOST_THE_RUN: Report = {"error": "RunConflict"}


@dataclass(frozen=True)
class Scenario:
    script: Callable[[], ReplyScript]
    setup: tuple[Action, ...]
    crash: Action
    writes: int
    tools_run: int


@dataclass(frozen=True)
class KillPoint:
    label: str
    park: Park | None
    committed_writes: range


@dataclass(frozen=True)
class Deployment:
    store: StoreLocation
    provider_url: str
    executions: Path
    run_id: str

    def command(
        self, action: Action, *, call_id: str = "", park: Park | None = None
    ) -> Command:
        return Command(
            store=self.store,
            provider_url=self.provider_url,
            executions=str(self.executions),
            run_id=self.run_id,
            action=action,
            call_id=call_id,
            park=park,
        )


@dataclass(frozen=True)
class Uninterrupted:
    entries: tuple[str, ...]
    write_boundaries: tuple[int, ...]


@dataclass(frozen=True)
class Recovery:
    reference: Uninterrupted
    at_kill: Journal
    final: Journal
    outcome: Report
    executed: list[str]


def rate_limited_once(script: ReplyScript) -> ReplyScript:
    calls = itertools.count()

    def reply(request: RecordedRequest) -> Reply:
        if next(calls) == 0:
            return rate_limited_reply(request.path)
        return script(request)

    return reply


def scripted(replies: Mapping[int, Reply]) -> Callable[[], ReplyScript]:
    return lambda: reply_by_tool_results(replies)


TWO_TOOLS = Scenario(
    script=scripted(
        {0: openai_tool_calls(WEATHER_CALL), 1: openai_tool_calls(TIME_CALL), 2: DONE}
    ),
    setup=(),
    crash="run",
    writes=6,
    tools_run=2,
)
APPROVAL = Scenario(
    script=scripted({0: openai_tool_calls(REPORT_CALL), 1: DONE}),
    setup=("run",),
    crash="approve",
    writes=3,
    tools_run=1,
)
SCENARIOS = {
    "two_tools": TWO_TOOLS,
    "parallel_tools": Scenario(
        script=scripted({0: openai_tool_calls(WEATHER_CALL, TIME_CALL), 2: DONE}),
        setup=(),
        crash="run",
        writes=5,
        tools_run=2,
    ),
    "approval": APPROVAL,
}
RATE_LIMITED_APPROVAL_TASK = Scenario(
    script=lambda: rate_limited_once(
        reply_by_tool_results(
            {
                0: openai_tool_calls(WEATHER_CALL),
                1: openai_tool_calls(REPORT_CALL),
                2: DONE,
            }
        )
    ),
    setup=("run",),
    crash="approve",
    writes=3,
    tools_run=1,
)
AFTER_APPROVAL_APPEND = KillPoint(
    "after_approval_append", Park("after_write", 0), range(1, 2)
)


def kill_points(scenario: Scenario) -> list[KillPoint]:
    any_boundary = range(scenario.writes + 1)
    before_writes = [
        KillPoint(
            f"before_write_{write}",
            Park("before_write", write),
            range(write, write + 1),
        )
        for write in range(scenario.writes)
    ]
    resumable_before_writes = (
        before_writes[1:] if scenario.crash == "run" else before_writes
    )
    after_writes = [
        KillPoint(
            f"after_write_{write}",
            Park("after_write", write),
            range(write + 1, write + 2),
        )
        for write in range(scenario.writes)
    ]
    last_tool = Park("tool", scenario.tools_run - 1)
    return [
        *resumable_before_writes,
        *after_writes,
        KillPoint("during_tool", last_tool, any_boundary),
        KillPoint("during_provider", None, any_boundary),
    ]


KILL_CASES = [
    pytest.param(scenario, point, id=f"{name}-{point.label}")
    for name, scenario in SCENARIOS.items()
    for point in kill_points(scenario)
]


class HeldRequest:
    def __init__(self, script: ReplyScript, index: int | None) -> None:
        self._script = script
        self._index = index
        self._requests = itertools.count()
        self.held = threading.Event()
        self.released = threading.Event()

    def __call__(self, request: RecordedRequest) -> Reply:
        if next(self._requests) == self._index:
            self.held.set()
            self.released.wait(PROCESS_TIMEOUT_S)
        return self._script(request)


class WriteRecordingStore:
    def __init__(self) -> None:
        self._store = InMemoryStore()
        self.journal_lengths = [0]

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        epoch = await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )
        self.journal_lengths.append(len(entries))
        return epoch

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        return await self._store.load(tenant, run_id)

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        return await self._store.claim(tenant, run_id, epoch, length)

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        await self._store.append(tenant, run_id, epoch, seq, entries, closes)
        self.journal_lengths.append(seq + len(entries))


def uninterrupted(scenario: Scenario, run_id: str, executions: Path) -> Uninterrupted:
    store = WriteRecordingStore()

    async def run_to_the_end(provider_url: str) -> Uninterrupted:
        agent = build_agent(store, provider_url, recorded_tools(executions))
        for action in scenario.setup:
            await act(agent, action, run_id, APPROVAL_CALL_ID)
        writes_before_crash_action = len(store.journal_lengths) - 1
        await act(agent, scenario.crash, run_id, APPROVAL_CALL_ID)
        journal = await store.load(DEFAULT_TENANT, run_id)
        assert journal is not None
        return Uninterrupted(
            journal.entries, tuple(store.journal_lengths[writes_before_crash_action:])
        )

    with FakeProvider((), reply_to=scenario.script()) as fake:
        return asyncio.run(run_to_the_end(fake.url))


def stored_journal(location: StoreLocation, run_id: str) -> Journal:
    async def load() -> Journal:
        async with open_store(location) as store:
            journal = await store.load(DEFAULT_TENANT, run_id)
        assert journal is not None
        return journal

    return asyncio.run(load())


def returned_tool_keys(journal: Journal, run_id: str) -> list[str]:
    entries = [json.loads(entry) for entry in journal.entries]
    return [
        f"{DEFAULT_TENANT}/{run_id}/{entry['effect']}"
        for entry in of_type(entries, "tool_returned")
    ]


def report(child: Child) -> Report:
    output, _ = child.communicate(timeout=PROCESS_TIMEOUT_S)
    assert child.returncode == 0, output
    reported: Report = json.loads(output.splitlines()[-1])
    return reported


def recover(spawn: Spawn, deployment: Deployment) -> Report:
    outcome = report(spawn(deployment.command("resume")))
    pending = outcome["pending"]
    assert isinstance(pending, list)
    for call_id in pending:
        outcome = report(spawn(deployment.command("approve", call_id=call_id)))
    return outcome


def crash_and_recover(
    scenario: Scenario,
    point: KillPoint,
    store: StoreLocation,
    run_id: str,
    scratch: Path,
    spawn: Spawn,
) -> Recovery:
    reference = uninterrupted(scenario, run_id, scratch / "reference-executions")
    held_request = SECOND_MODEL_CALL if point.park is None else None
    provider_hold = HeldRequest(scenario.script(), held_request)
    with FakeProvider((), reply_to=provider_hold) as fake:
        deployment = Deployment(store, fake.url, scratch / "executions", run_id)
        for action in scenario.setup:
            report(spawn(deployment.command(action)))
        crashing = spawn(
            deployment.command(
                scenario.crash, call_id=APPROVAL_CALL_ID, park=point.park
            )
        )
        if point.park is None:
            assert provider_hold.held.wait(PROCESS_TIMEOUT_S)
        else:
            await_parked(crashing)
        kill(crashing)
        provider_hold.released.set()
        at_kill = stored_journal(store, run_id)
        outcome = recover(spawn, deployment)
    return Recovery(
        reference=reference,
        at_kill=at_kill,
        final=stored_journal(store, run_id),
        outcome=outcome,
        executed=executed_keys(deployment.executions),
    )


def pg_test(*arguments: str) -> str:
    done = subprocess.run(
        [str(PG_TEST_SCRIPT), *arguments],
        check=True,
        capture_output=True,
        text=True,
        timeout=PROCESS_TIMEOUT_S,
    )
    return done.stdout.strip()


def interrupting_tool(
    interrupt_store: Callable[[], object],
) -> tuple[Tool, list[float]]:
    interrupted_at: list[float] = []

    @tool
    def interrupt() -> str:
        if not interrupted_at:
            interrupt_store()
            interrupted_at.append(time.monotonic())
        return "interrupted"

    return interrupt, interrupted_at


INTERRUPTED_TASK = reply_by_tool_results(
    {0: openai_tool_calls(("call_interrupt", "interrupt", {})), 1: DONE}
)


async def unavailable_then_resumed(
    agent: Agent,
    run_id: str,
    interrupted_at: list[float],
    restore: Callable[[], object],
) -> tuple[float, RunResult]:
    with pytest.raises(StoreUnavailable):
        await agent.run(USER_INPUT, run_id=run_id)
    seconds_to_unavailable = time.monotonic() - interrupted_at[0]
    restore()
    return seconds_to_unavailable, await agent.resume(run_id)


async def create_schema_once_reachable(store: PostgresStore) -> None:
    deadline = time.monotonic() + PROCESS_TIMEOUT_S
    while True:
        try:
            await store.create_schema()
            return
        except StoreUnavailable:
            if time.monotonic() > deadline:
                raise
        await asyncio.sleep(SCHEMA_RETRY_INTERVAL_S)


@pytest.fixture
def run_id() -> str:
    return uuid.uuid4().hex


@pytest.fixture
def sqlite_store(tmp_path: Path) -> StoreLocation:
    return StoreLocation("sqlite", str(tmp_path / "journal.sqlite3"))


@pytest.fixture
def postgres_store(postgres_dsn: str) -> StoreLocation:
    return StoreLocation("postgres", postgres_dsn)


@pytest.fixture(
    params=[
        pytest.param("sqlite_store", id="sqlite"),
        pytest.param("postgres_store", id="postgres", marks=pytest.mark.postgres),
    ]
)
def durable_store(request: pytest.FixtureRequest) -> StoreLocation:
    location: StoreLocation = request.getfixturevalue(request.param)
    return location


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    with spawned_children(CHILD_SCRIPT) as spawn_child:
        yield spawn_child


@pytest.fixture
def outage_postgres_dsn() -> Iterator[str]:
    try:
        yield pg_test("up", OUTAGE_CONTAINER, OUTAGE_PORT)
    finally:
        pg_test("down", OUTAGE_CONTAINER)


@pytest.mark.parametrize("scenario", SCENARIOS.values(), ids=SCENARIOS.keys())
def test_kill_matrix_covers_every_store_write(
    scenario: Scenario, run_id: str, tmp_path: Path
) -> None:
    reference = uninterrupted(scenario, run_id, tmp_path / "executions")

    assert len(reference.write_boundaries) == scenario.writes + 1


@pytest.mark.parametrize(("scenario", "point"), KILL_CASES)
def test_kill_matrix_resume_equals_uninterrupted(
    scenario: Scenario,
    point: KillPoint,
    durable_store: StoreLocation,
    run_id: str,
    tmp_path: Path,
    spawn: Spawn,
) -> None:
    recovery = crash_and_recover(
        scenario, point, durable_store, run_id, tmp_path, spawn
    )

    committed_at_kill = len(recovery.at_kill.entries)
    assert recovery.outcome == COMPLETED
    assert recovery.final.entries == recovery.reference.entries
    assert recovery.at_kill.entries == recovery.final.entries[:committed_at_kill]
    assert committed_at_kill in [
        recovery.reference.write_boundaries[writes] for writes in point.committed_writes
    ]
    assert [
        recovery.executed.count(key)
        for key in returned_tool_keys(recovery.at_kill, run_id)
    ] == [1] * len(returned_tool_keys(recovery.at_kill, run_id))


def test_idempotency_key_stable_across_resume(
    sqlite_store: StoreLocation, run_id: str, tmp_path: Path, spawn: Spawn
) -> None:
    during_first_tool = KillPoint(
        "during_first_tool", Park("tool", 0), range(TWO_TOOLS.writes + 1)
    )

    recovery = crash_and_recover(
        TWO_TOOLS, during_first_tool, sqlite_store, run_id, tmp_path, spawn
    )

    assert recovery.outcome == COMPLETED
    first_tool_key = f"{DEFAULT_TENANT}/{run_id}/3"
    assert recovery.executed == [
        first_tool_key,
        first_tool_key,
        f"{DEFAULT_TENANT}/{run_id}/7",
    ]


def test_two_workers_one_winner(
    durable_store: StoreLocation, run_id: str, tmp_path: Path, spawn: Spawn
) -> None:
    with FakeProvider((), reply_to=TWO_TOOLS.script()) as fake:
        deployment = Deployment(
            durable_store, fake.url, tmp_path / "executions", run_id
        )
        crashing = spawn(deployment.command("run", park=Park("after_write", 1)))
        await_parked(crashing)
        kill(crashing)
        workers = [
            spawn(deployment.command("resume", park=Park("before_claim")))
            for _ in range(2)
        ]
        for worker in workers:
            await_parked(worker)
        for worker in workers:
            release(worker)
        outcomes = [report(worker) for worker in workers]
        model_calls = len(fake.requests)

    assert sorted(outcomes, key=len) == [LOST_THE_RUN, COMPLETED]
    assert executed_keys(deployment.executions) == [
        f"{DEFAULT_TENANT}/{run_id}/3",
        f"{DEFAULT_TENANT}/{run_id}/7",
    ]
    assert model_calls == 3


def test_approve_and_deny_from_other_process(
    sqlite_store: StoreLocation, run_id: str, tmp_path: Path, spawn: Spawn
) -> None:
    with FakeProvider((), reply_to=APPROVAL.script()) as fake:
        approved, denied = (
            Deployment(
                sqlite_store, fake.url, tmp_path / decision, f"{run_id}-{decision}"
            )
            for decision in ("approved", "denied")
        )
        suspensions = [report(spawn(run.command("run"))) for run in (approved, denied)]
        approval = report(spawn(approved.command("approve", call_id=APPROVAL_CALL_ID)))
        denial = report(spawn(denied.command("deny", call_id=APPROVAL_CALL_ID)))
        message_after_denial = request_messages(fake, -1)[-1]

    decisions = [
        of_type(
            [
                json.loads(entry)
                for entry in stored_journal(sqlite_store, run.run_id).entries
            ],
            "approval_decided",
        )
        for run in (approved, denied)
    ]
    assert suspensions == [AWAITING_APPROVAL, AWAITING_APPROVAL]
    assert (approval, denial) == (COMPLETED, COMPLETED)
    assert executed_keys(approved.executions) == [
        f"{DEFAULT_TENANT}/{approved.run_id}/5"
    ]
    assert executed_keys(denied.executions) == []
    assert message_after_denial == {
        "role": "tool",
        "tool_call_id": APPROVAL_CALL_ID,
        "content": json.dumps(
            {"error": f"Tool call denied: {DENIAL_REASON}"}, separators=(",", ":")
        ),
    }
    assert [
        [decided.get("approved"), decided.get("reason")] for [decided] in decisions
    ] == [
        [True, None],
        [False, DENIAL_REASON],
    ]


def test_e2e_approval_kill_429_postgres(
    postgres_store: StoreLocation, run_id: str, tmp_path: Path, spawn: Spawn
) -> None:
    recovery = crash_and_recover(
        RATE_LIMITED_APPROVAL_TASK,
        AFTER_APPROVAL_APPEND,
        postgres_store,
        run_id,
        tmp_path,
        spawn,
    )

    final_types = [json.loads(entry)["type"] for entry in recovery.final.entries]
    assert recovery.outcome == COMPLETED
    assert recovery.final.entries == recovery.reference.entries
    assert final_types.count("model_failed") == 1
    assert json.loads(recovery.at_kill.entries[-2])["type"] == "approval_decided"
    assert len(set(recovery.executed)) == len(recovery.executed) == 2


@pytest.mark.postgres
def test_postgres_outage_store_unavailable_then_resume(
    outage_postgres_dsn: str, run_id: str
) -> None:
    def stop_postgres() -> None:
        subprocess.run(
            ["docker", "stop", OUTAGE_CONTAINER],
            check=True,
            capture_output=True,
            timeout=PROCESS_TIMEOUT_S,
        )

    interrupt, interrupted_at = interrupting_tool(stop_postgres)

    async def scenario(provider_url: str) -> tuple[float, RunResult]:
        pool = await asyncpg.create_pool(outage_postgres_dsn, min_size=0, max_size=2)
        try:
            store = PostgresStore(pool)
            await create_schema_once_reachable(store)
            agent = build_agent(store, provider_url, (interrupt,))
            return await unavailable_then_resumed(
                agent,
                run_id,
                interrupted_at,
                lambda: pg_test("up", OUTAGE_CONTAINER, OUTAGE_PORT),
            )
        finally:
            await pool.close()

    with FakeProvider((), reply_to=INTERRUPTED_TASK) as fake:
        seconds_to_unavailable, resumed = asyncio.run(scenario(fake.url))

    print(f"postgres stop: StoreUnavailable after {seconds_to_unavailable:.1f} s")
    assert seconds_to_unavailable <= OUTAGE_UNAVAILABLE_BOUND_S
    assert (resumed.status, resumed.output) == ("completed", "Done.")


def test_sqlite_locked_store_unavailable_then_resume(
    sqlite_store: StoreLocation, run_id: str
) -> None:
    locker = sqlite3.connect(
        sqlite_store.address, isolation_level=None, check_same_thread=False
    )
    interrupt, interrupted_at = interrupting_tool(
        lambda: locker.execute("BEGIN IMMEDIATE")
    )

    async def scenario(provider_url: str) -> tuple[float, RunResult]:
        store = SQLiteStore(sqlite_store.address)
        try:
            agent = build_agent(store, provider_url, (interrupt,))
            return await unavailable_then_resumed(
                agent, run_id, interrupted_at, lambda: locker.execute("ROLLBACK")
            )
        finally:
            await store.close()
            locker.close()

    with FakeProvider((), reply_to=INTERRUPTED_TASK) as fake:
        seconds_to_unavailable, resumed = asyncio.run(scenario(fake.url))

    print(f"sqlite lock: StoreUnavailable after {seconds_to_unavailable:.1f} s")
    assert seconds_to_unavailable <= OUTAGE_UNAVAILABLE_BOUND_S
    assert (resumed.status, resumed.output) == ("completed", "Done.")
