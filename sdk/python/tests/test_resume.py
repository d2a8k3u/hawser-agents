import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import partial
from pathlib import Path

import pytest
from crash_child import (
    MODEL,
    USER_INPUT,
    StoreLocation,
    build_agent,
    executed_keys,
    open_store,
    recorded_tools,
)
from fake_provider import (
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)
from tracing_harness import instant

from hawser_agents import (
    Agent,
    AgentMismatch,
    ApprovalNotPending,
    InMemoryStore,
    JournalError,
    Retry,
    RunConflict,
    RunNotFound,
    RunResult,
    StoreUnavailable,
    TenantRunCap,
    tool,
)
from hawser_agents.run import store_calls
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.stores.contract import DEFAULT_TENANT, INITIAL_EPOCH

OpenStore = Callable[[], AbstractAsyncContextManager[Store]]

FALLBACK_MODEL = "claude-sonnet-4-5"
SERVER_ERROR_STATUS = 500
STORE_ATTEMPTS = 3
SHORTENED_STORE_TIMEOUT_S = 0.05
APPROVAL_CALL_ID = "call_report"
ONE_TOOL_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls(("call_weather", "get_weather", {"city": "Oslo"})),
        1: openai_text("It is 18 celsius in Oslo."),
    }
)
ONE_TOOL_TASK_ENTRY_TYPES = [
    "run_started",
    "model_called",
    "model_responded",
    "tool_called",
    "tool_returned",
    "model_called",
    "model_responded",
    "run_completed",
]
ENTRIES_UNTIL_FIRST_TOOL_CALL = 4
APPROVAL_TASK = reply_by_tool_results(
    {
        0: openai_tool_calls((APPROVAL_CALL_ID, "send_report", {"summary": "sunny"})),
        1: openai_text("The report was handled."),
    }
)


async def stored(store: Store, run_id: str) -> Journal:
    journal = await store.load(DEFAULT_TENANT, run_id)
    assert journal is not None
    return journal


def entry_types(journal: Journal) -> list[str]:
    return [json.loads(entry)["type"] for entry in journal.entries]


@pytest.fixture
def run_id() -> str:
    return uuid.uuid4().hex


@pytest.fixture
def executions(tmp_path: Path) -> Path:
    return tmp_path / "executions"


@asynccontextmanager
async def open_memory_store() -> AsyncIterator[Store]:
    yield InMemoryStore()


@pytest.fixture(
    params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)]
)
def open_journal_store(request: pytest.FixtureRequest, tmp_path: Path) -> OpenStore:
    if request.param == "memory":
        return open_memory_store
    if request.param == "sqlite":
        sqlite_file = str(tmp_path / "journal.sqlite3")
        return partial(open_store, StoreLocation("sqlite", sqlite_file))
    dsn: str = request.getfixturevalue("postgres_dsn")
    return partial(open_store, StoreLocation("postgres", dsn))


class PassThroughStore:
    def __init__(self, store: Store) -> None:
        self._store = store

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        return await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )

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


class LostAcknowledgementStore(PassThroughStore):
    def __init__(self, store: Store, *, rival_claims: bool) -> None:
        super().__init__(store)
        self._rival_claims = rival_claims
        self._acknowledgement_lost = False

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
        if self._acknowledgement_lost:
            return
        self._acknowledgement_lost = True
        if self._rival_claims:
            await self._store.claim(tenant, run_id, epoch, seq + len(entries))
        raise StoreUnavailable("the append acknowledgement was lost")


class LostCreateAcknowledgementStore(PassThroughStore):
    def __init__(self, store: Store) -> None:
        super().__init__(store)
        self._acknowledgement_lost = False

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
        if self._acknowledgement_lost:
            return epoch
        self._acknowledgement_lost = True
        raise StoreUnavailable("the create acknowledgement was lost")


class LostClaimAcknowledgementStore(PassThroughStore):
    def __init__(self, store: Store) -> None:
        super().__init__(store)
        self._acknowledgement_lost = False

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        claimed = await self._store.claim(tenant, run_id, epoch, length)
        if self._acknowledgement_lost:
            return claimed
        self._acknowledgement_lost = True
        raise StoreUnavailable("the claim acknowledgement was lost")


class CapRefusingRetryStore(PassThroughStore):
    def __init__(self, store: Store) -> None:
        super().__init__(store)
        self._created = False

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        if self._created:
            raise TenantRunCap("the tenant is at its run cap")
        await self._store.create(
            tenant, run_id, entries, journal_version, closes, parent
        )
        self._created = True
        raise StoreUnavailable("the create acknowledgement was lost")


async def refuse_append() -> None:
    raise StoreUnavailable("the store is down")


async def hang_append() -> None:
    await asyncio.Event().wait()


class FailingAppendStore(PassThroughStore):
    def __init__(self, store: Store, fail: Callable[[], Awaitable[None]]) -> None:
        super().__init__(store)
        self._fail = fail
        self.append_attempts = 0

    async def append(
        self,
        tenant: str,
        run_id: str,
        epoch: int,
        seq: int,
        entries: Sequence[str],
        closes: bool,
    ) -> None:
        self.append_attempts += 1
        await self._fail()


def test_unknown_run_and_not_pending_approval(run_id: str, executions: Path) -> None:
    store = InMemoryStore()

    async def scenario(provider_url: str) -> None:
        agent = build_agent(store, provider_url, recorded_tools(executions))
        with pytest.raises(RunNotFound):
            await agent.resume(run_id)
        await agent.run(USER_INPUT, run_id=run_id)
        suspended = await stored(store, run_id)
        with pytest.raises(ApprovalNotPending):
            await agent.approve(run_id, "call_never_requested")
        with pytest.raises(ApprovalNotPending):
            await agent.deny(run_id, "call_never_requested")
        still_suspended = await agent.resume(run_id)
        assert [approval.call_id for approval in still_suspended.pending_approvals] == [
            APPROVAL_CALL_ID
        ]
        assert await stored(store, run_id) == suspended

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        asyncio.run(scenario(fake.url))


def test_resume_of_a_finished_run_calls_no_model_and_writes_nothing(
    run_id: str,
) -> None:
    store = InMemoryStore()

    async def scenario(provider_url: str) -> tuple[RunResult, RunResult, Journal]:
        agent = build_agent(store, provider_url, ())
        completed = await agent.run(USER_INPUT, run_id=run_id)
        finished = await stored(store, run_id)
        resumed = await agent.resume(run_id)
        assert await stored(store, run_id) == finished
        return completed, resumed, finished

    with FakeProvider([openai_text("Done.")]) as fake:
        completed, resumed, finished = asyncio.run(scenario(fake.url))
        requests = len(fake.requests)

    assert completed.status == "completed"
    assert finished.closed
    assert resumed == completed
    assert requests == 1


def test_resume_after_exhausted_restarts_chain_head(run_id: str) -> None:
    store = InMemoryStore()
    server_error = Reply(SERVER_ERROR_STATUS)
    replies = [server_error, server_error, openai_text("Recovered.")]

    async def scenario(provider_url: str) -> Journal:
        agent = build_agent(
            store,
            provider_url,
            (),
            sleep=instant,
            fallback=(FALLBACK_MODEL,),
            retry=Retry(max_retries=0),
        )
        exhausted = await agent.run(USER_INPUT, run_id=run_id)
        assert (exhausted.status, exhausted.reason) == (
            "suspended",
            "models_exhausted",
        )
        resumed = await agent.resume(run_id)
        assert (resumed.status, resumed.output) == ("completed", "Recovered.")
        return await stored(store, run_id)

    with FakeProvider(replies) as fake:
        journal = asyncio.run(scenario(fake.url))

    entries = [json.loads(entry) for entry in journal.entries]
    continued = entry_types(journal).index("run_continued")
    head_call = entries[continued + 1]
    assert (head_call["type"], head_call["model"], head_call["attempt"]) == (
        "model_called",
        MODEL,
        0,
    )


def with_altered_last_entry(entries: tuple[str, ...]) -> tuple[str, ...]:
    return (*entries[:-1], entries[-1].replace("send_report", "get_time"))


def cut_inside_last_step(entries: tuple[str, ...]) -> tuple[str, ...]:
    return entries[:-1]


def test_agent_mismatch_and_journal_error(run_id: str, executions: Path) -> None:
    store = InMemoryStore()
    tampered_run_id = f"{run_id}-tampered"
    tools = recorded_tools(executions)
    tools_without_send_report = tools[:2]

    async def scenario(provider_url: str) -> None:
        agent = build_agent(store, provider_url, tools)
        await agent.run(USER_INPUT, run_id=run_id)
        suspended = await stored(store, run_id)
        lacking_agent = build_agent(store, provider_url, tools_without_send_report)
        with pytest.raises(AgentMismatch):
            await lacking_agent.resume(run_id)
        tampered = with_altered_last_entry(suspended.entries)
        await store.create(
            DEFAULT_TENANT,
            tampered_run_id,
            tampered,
            suspended.journal_version,
            closes=False,
            parent=None,
        )
        with pytest.raises(JournalError):
            await agent.resume(tampered_run_id)
        assert await stored(store, run_id) == suspended
        assert await stored(store, tampered_run_id) == Journal(
            tampered,
            INITIAL_EPOCH,
            suspended.journal_version,
            closed=False,
            parent=None,
        )

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        asyncio.run(scenario(fake.url))


def test_every_journal_prefix_resumes_to_the_uninterrupted_journal(
    run_id: str, tmp_path: Path
) -> None:
    async def scenario(provider_url: str) -> None:
        reference_store = InMemoryStore()
        reference = build_agent(
            reference_store, provider_url, recorded_tools(tmp_path / "reference")
        )
        completed = await reference.run(USER_INPUT, run_id=run_id)
        uninterrupted = await stored(reference_store, run_id)
        for length in range(1, len(uninterrupted.entries)):
            executions = tmp_path / f"prefix-{length}"
            store = InMemoryStore()
            await store.create(
                DEFAULT_TENANT,
                run_id,
                uninterrupted.entries[:length],
                uninterrupted.journal_version,
                closes=False,
                parent=None,
            )
            resumed = await build_agent(
                store, provider_url, recorded_tools(executions)
            ).resume(run_id)
            assert resumed == completed, f"prefix {length}"
            assert (await stored(store, run_id)).entries == uninterrupted.entries, (
                f"prefix {length}"
            )
            keys = executed_keys(executions)
            assert len(set(keys)) == len(keys), f"prefix {length} ran a tool twice"
            journaled = {
                f"{DEFAULT_TENANT}/{run_id}/{entry['effect']}"
                for entry in map(json.loads, uninterrupted.entries[:length])
                if entry["type"] == "tool_returned"
            }
            assert journaled.isdisjoint(keys), (
                f"prefix {length} re-ran a journaled tool"
            )

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        asyncio.run(scenario(fake.url))


async def approve_report(agent: Agent, run_id: str) -> RunResult:
    return await agent.approve(run_id, APPROVAL_CALL_ID)


async def close_run(agent: Agent, run_id: str) -> RunResult:
    return await agent.close_run(run_id)


@pytest.mark.parametrize("operation", [approve_report, close_run])
def test_operation_on_a_journal_cut_inside_a_step_completes_the_journal_first(
    operation: Callable[[Agent, str], Awaitable[RunResult]],
    run_id: str,
    tmp_path: Path,
) -> None:
    async def scenario(provider_url: str) -> None:
        reference_store = InMemoryStore()
        reference = build_agent(
            reference_store, provider_url, recorded_tools(tmp_path / "reference")
        )
        await reference.run(USER_INPUT, run_id=run_id)
        suspended = await stored(reference_store, run_id)
        expected = await operation(reference, run_id)
        cut_store = InMemoryStore()
        await cut_store.create(
            DEFAULT_TENANT,
            run_id,
            cut_inside_last_step(suspended.entries),
            suspended.journal_version,
            closes=False,
            parent=None,
        )

        result = await operation(
            build_agent(cut_store, provider_url, recorded_tools(tmp_path / "cut")),
            run_id,
        )

        assert result == expected
        assert (await stored(cut_store, run_id)).entries == (
            await stored(reference_store, run_id)
        ).entries

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        asyncio.run(scenario(fake.url))


def test_approve_runs_tool_call_a_crash_left_outstanding(
    run_id: str, executions: Path
) -> None:
    store = InMemoryStore()
    tools = recorded_tools(executions)
    weather_and_report = reply_by_tool_results(
        {
            0: openai_tool_calls(
                ("call_weather", "get_weather", {"city": "Oslo"}),
                (APPROVAL_CALL_ID, "send_report", {"summary": "sunny"}),
            ),
            2: openai_text("The report was handled."),
        }
    )

    async def scenario(provider_url: str) -> RunResult:
        tool_started = asyncio.Event()
        never_returns: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        @tool
        async def get_weather(city: str) -> str:
            tool_started.set()
            return await never_returns

        crashing_agent = build_agent(store, provider_url, (get_weather, *tools[1:]))
        crashing = asyncio.create_task(crashing_agent.run(USER_INPUT, run_id=run_id))
        await tool_started.wait()
        crashing.cancel()
        await asyncio.gather(crashing, return_exceptions=True)
        return await build_agent(store, provider_url, tools).approve(
            run_id, APPROVAL_CALL_ID
        )

    with FakeProvider((), reply_to=weather_and_report) as fake:
        approved = asyncio.run(scenario(fake.url))

    assert (approved.status, approved.output) == (
        "completed",
        "The report was handled.",
    )
    assert sorted(executed_keys(executions)) == [
        f"{DEFAULT_TENANT}/{run_id}/3",
        f"{DEFAULT_TENANT}/{run_id}/6",
    ]


def test_ambiguous_append_fenced_by_claim(
    open_journal_store: OpenStore, run_id: str, tmp_path: Path
) -> None:
    fenced_run_id = f"{run_id}-fenced"
    fenced_executions = tmp_path / "fenced"
    kept_executions = tmp_path / "kept"

    async def scenario(provider_url: str) -> tuple[Journal, Journal]:
        async with open_journal_store() as store:
            fenced_agent = build_agent(
                LostAcknowledgementStore(store, rival_claims=True),
                provider_url,
                recorded_tools(fenced_executions),
                sleep=instant,
            )
            with pytest.raises(RunConflict):
                await fenced_agent.run(USER_INPUT, run_id=fenced_run_id)
            keeping_agent = build_agent(
                LostAcknowledgementStore(store, rival_claims=False),
                provider_url,
                recorded_tools(kept_executions),
                sleep=instant,
            )
            kept = await keeping_agent.run(USER_INPUT, run_id=run_id)
            assert kept.status == "completed"
            return await stored(store, fenced_run_id), await stored(store, run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        fenced_journal, kept_journal = asyncio.run(scenario(fake.url))

    assert executed_keys(fenced_executions) == []
    assert fenced_journal.epoch == INITIAL_EPOCH + 1
    assert (
        entry_types(fenced_journal)
        == ONE_TOOL_TASK_ENTRY_TYPES[:ENTRIES_UNTIL_FIRST_TOOL_CALL]
    )
    assert entry_types(kept_journal) == ONE_TOOL_TASK_ENTRY_TYPES
    assert executed_keys(kept_executions) == [f"{DEFAULT_TENANT}/{run_id}/3"]


def test_ambiguous_create_is_resumable_not_accepted(
    open_journal_store: OpenStore, run_id: str, executions: Path
) -> None:
    async def scenario(provider_url: str) -> RunResult:
        async with open_journal_store() as store:
            agent = build_agent(
                LostCreateAcknowledgementStore(store),
                provider_url,
                recorded_tools(executions),
                sleep=instant,
            )
            with pytest.raises(StoreUnavailable, match=run_id):
                await agent.run(USER_INPUT, run_id=run_id)
            assert executed_keys(executions) == []
            created = await stored(store, run_id)
            assert created.epoch == INITIAL_EPOCH
            return await agent.resume(run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        resumed = asyncio.run(scenario(fake.url))

    assert resumed.status == "completed"
    assert executed_keys(executions) == [f"{DEFAULT_TENANT}/{run_id}/3"]


def test_run_holds_its_tenant_slot_until_it_settles(
    run_id: str, executions: Path
) -> None:
    store = InMemoryStore(tenant_run_cap=1)
    waiting_run_id = f"{run_id}-waiting"

    async def scenario(provider_url: str) -> RunResult:
        agent = build_agent(store, provider_url, recorded_tools(executions))
        await agent.run(USER_INPUT, run_id=run_id)
        with pytest.raises(TenantRunCap):
            await agent.run(USER_INPUT, run_id=waiting_run_id)
        assert await store.load(DEFAULT_TENANT, waiting_run_id) is None
        await agent.approve(run_id, APPROVAL_CALL_ID)
        assert (await stored(store, run_id)).closed
        return await agent.run(USER_INPUT, run_id=waiting_run_id)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        waiting = asyncio.run(scenario(fake.url))

    assert waiting.status == "suspended"


def test_ambiguous_create_that_took_the_last_slot_is_resumable(
    run_id: str, executions: Path
) -> None:
    store = InMemoryStore(tenant_run_cap=1)

    async def scenario(provider_url: str) -> RunResult:
        agent = build_agent(
            LostCreateAcknowledgementStore(store),
            provider_url,
            recorded_tools(executions),
            sleep=instant,
        )
        with pytest.raises(StoreUnavailable, match=run_id):
            await agent.run(USER_INPUT, run_id=run_id)
        return await agent.resume(run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        resumed = asyncio.run(scenario(fake.url))

    assert resumed.status == "completed"


def test_create_retry_refused_by_cap_after_possible_commit_is_resumable(
    run_id: str, executions: Path
) -> None:
    store = InMemoryStore(tenant_run_cap=1)

    async def scenario(provider_url: str) -> RunResult:
        agent = build_agent(
            CapRefusingRetryStore(store),
            provider_url,
            recorded_tools(executions),
            sleep=instant,
        )
        with pytest.raises(StoreUnavailable, match=run_id):
            await agent.run(USER_INPUT, run_id=run_id)
        return await agent.resume(run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        resumed = asyncio.run(scenario(fake.url))

    assert resumed.status == "completed"


def test_claim_retry_refused_after_possible_commit_can_be_retried(
    run_id: str, executions: Path
) -> None:
    async def scenario(provider_url: str) -> RunResult:
        agent = build_agent(
            LostClaimAcknowledgementStore(InMemoryStore()),
            provider_url,
            recorded_tools(executions),
            sleep=instant,
        )
        await agent.run(USER_INPUT, run_id=run_id)
        with pytest.raises(StoreUnavailable, match=run_id):
            await agent.approve(run_id, APPROVAL_CALL_ID)
        assert executed_keys(executions) == []
        return await agent.approve(run_id, APPROVAL_CALL_ID)

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        approved = asyncio.run(scenario(fake.url))

    assert approved.status == "completed"
    assert len(executed_keys(executions)) == 1


def test_first_attempt_create_conflict_stays_run_conflict(
    open_journal_store: OpenStore, run_id: str, executions: Path
) -> None:
    async def scenario(provider_url: str) -> None:
        async with open_journal_store() as store:
            agent = build_agent(
                store, provider_url, recorded_tools(executions), sleep=instant
            )
            await agent.run(USER_INPUT, run_id=run_id)
            executed_before_twin = executed_keys(executions)
            with pytest.raises(RunConflict):
                await agent.run(USER_INPUT, run_id=run_id)
            assert executed_keys(executions) == executed_before_twin

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        asyncio.run(scenario(fake.url))


@pytest.mark.parametrize("fail", [refuse_append, hang_append])
def test_append_failure_dispatches_nothing(
    fail: Callable[[], Awaitable[None]],
    run_id: str,
    executions: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(store_calls, "STORE_CALL_TIMEOUT_S", SHORTENED_STORE_TIMEOUT_S)
    store = FailingAppendStore(InMemoryStore(), fail)

    async def scenario(provider_url: str) -> None:
        agent = build_agent(
            store, provider_url, recorded_tools(executions), sleep=instant
        )
        with pytest.raises(StoreUnavailable):
            await agent.run(USER_INPUT, run_id=run_id)

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        asyncio.run(scenario(fake.url))

    assert store.append_attempts == STORE_ATTEMPTS
    assert executed_keys(executions) == []
