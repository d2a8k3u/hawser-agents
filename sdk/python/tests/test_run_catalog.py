import asyncio
from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Mapping
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from crash_child import build_agent, deterministic_providers
from fake_provider import FakeProvider
from memory_port import ExactMemoryPort
from test_resume import PassThroughStore
from test_tree_tenancy import (
    TENANT_A,
    ErasableTree,
    erasable_tree,
    erase_script,
    scripted,
)
from tracing_harness import instant
from tree_crash_child import AGENT_INPUT

from conformance.driver import providers_golden_path
from hawser_agents import (
    Agent,
    InMemoryStore,
    InvalidTenant,
    RunNotDeletable,
    RunNotFound,
    RunPage,
    RunState,
    StoreUnavailable,
    Workflow,
    tool,
    tool_step,
)
from hawser_agents.run import store_calls
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.stores.contract import (
    DEFAULT_TENANT,
    PurgeBatch,
    PurgeCursor,
    RunQuery,
    RunSummary,
)

UNREACHABLE_PROVIDER = "http://127.0.0.1:9"
ROOT = "root-run"
CHILD = "child-run"
OPEN_ROOT = "open-root"
ENTRY = '{"type":"note"}'
JOURNAL_VERSION = 2
CHILD_EFFECT = 3
FAR_CUTOFF = datetime(9999, 1, 1, tzinfo=UTC)
NAIVE_CUTOFF = datetime(9999, 1, 1)
PAGED_RUNS = 250
PAGE_LIMIT = 100
PURGE_BATCH = 100
SHORTENED_STORE_TIMEOUT_S = 0.05
GOLDEN_JOURNAL_VERSION = 0
GOLDEN_TRIM_DROP = '"dropped":2,'
REPLAY_CHANGING_TRIM_DROP = '"dropped":1,'
ERASE_STEPS = 3

Call = Coroutine[Any, Any, object]
TreeCall = Callable[[Agent, str], Call]
TENANT_CALLS: Mapping[str, TreeCall] = {
    "list_runs": lambda agent, tenant: agent.list_runs(tenant=tenant),
    "delete_tree": lambda agent, tenant: agent.delete_tree(ROOT, tenant=tenant),
    "purge_runs": lambda agent, tenant: agent.purge_runs(FAR_CUTOFF, tenant=tenant),
    "tree_run_ids": lambda agent, tenant: agent.tree_run_ids(ROOT, tenant=tenant),
}
AgentCall = Callable[[Agent], Call]
BAD_ARGUMENTS: Mapping[str, tuple[AgentCall, str]] = {
    "state": (lambda agent: agent.list_runs(state=cast(RunState, "x")), "state"),
    "closed_before": (lambda agent: agent.purge_runs(NAIVE_CUTOFF), "closed_before"),
    "batch_size": (
        lambda agent: agent.purge_runs(FAR_CUTOFF, batch_size=0),
        "batch_size",
    ),
}


class CountingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.calls: Counter[str] = Counter()

    async def load(self, tenant: str, run_id: str) -> Journal | None:
        self.calls["load"] += 1
        return await super().load(tenant, run_id)

    async def list_runs(self, tenant: str, query: RunQuery) -> tuple[RunSummary, ...]:
        self.calls["list_runs"] += 1
        return await super().list_runs(tenant, query)

    async def run_tree(self, tenant: str, run_id: str) -> tuple[str, ...] | None:
        self.calls["run_tree"] += 1
        return await super().run_tree(tenant, run_id)

    async def delete_tree(self, tenant: str, run_id: str) -> bool:
        self.calls["delete_tree"] += 1
        return await super().delete_tree(tenant, run_id)

    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        self.calls["purge_closed"] += 1
        return await super().purge_closed(tenant, closed_before_ms, after, limit)


class LostDeleteAcknowledgementStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.delete_attempts = 0

    async def delete_tree(self, tenant: str, run_id: str) -> bool:
        self.delete_attempts += 1
        deleted = await super().delete_tree(tenant, run_id)
        if self.delete_attempts == 1:
            raise StoreUnavailable("the delete acknowledgement was lost")
        return deleted


class SecondPurgeBatchFailsStore(CountingStore):
    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        if self.calls["purge_closed"] == 1:
            self.calls["purge_closed"] += 1
            raise StoreUnavailable("the store went down")
        return await super().purge_closed(tenant, closed_before_ms, after, limit)


class HangingPurgeStore(CountingStore):
    async def purge_closed(
        self,
        tenant: str,
        closed_before_ms: int,
        after: PurgeCursor | None,
        limit: int,
    ) -> PurgeBatch:
        self.calls["purge_closed"] += 1
        await asyncio.Event().wait()
        raise AssertionError("a hanging purge batch never returns")


@tool
def echo(text: str) -> str:
    return text


def catalog_agent(store: Store) -> Agent:
    return build_agent(store, UNREACHABLE_PROVIDER, (), sleep=instant)


def catalog_workflow(store: Store) -> Workflow:
    return Workflow("flow", [tool_step("echo", echo, input="/text")], store=store)


async def create_closed(
    store: InMemoryStore, run_id: str, parent: Parent | None = None
) -> None:
    await store.create(
        DEFAULT_TENANT, run_id, [ENTRY], JOURNAL_VERSION, closes=True, parent=parent
    )


async def create_closed_roots(store: InMemoryStore, count: int) -> list[str]:
    run_ids = [f"run-{index:04d}" for index in range(count)]
    for run_id in run_ids:
        await create_closed(store, run_id)
    return run_ids


async def remaining_run_ids(store: InMemoryStore) -> list[str]:
    rows = await store.list_runs(
        DEFAULT_TENANT, RunQuery("all", root_only=False, after=None, limit=1000)
    )
    return [row.run_id for row in rows]


@pytest.mark.parametrize("call", TENANT_CALLS.values(), ids=TENANT_CALLS.keys())
def test_invalid_tenant_rejected_before_store(call: TreeCall) -> None:
    store = CountingStore()

    with pytest.raises(InvalidTenant):
        asyncio.run(call(catalog_agent(store), "a b"))

    assert store.calls == Counter()


@pytest.mark.parametrize(
    ("call", "argument"), BAD_ARGUMENTS.values(), ids=BAD_ARGUMENTS.keys()
)
def test_bad_arguments_rejected_before_store(call: AgentCall, argument: str) -> None:
    store = CountingStore()

    with pytest.raises(ValueError, match=argument):
        asyncio.run(call(catalog_agent(store)))

    assert store.calls == Counter()


@pytest.mark.parametrize("call", TENANT_CALLS.values(), ids=TENANT_CALLS.keys())
def test_store_without_catalog_is_a_type_error(call: TreeCall) -> None:
    store = PassThroughStore(InMemoryStore())

    with pytest.raises(TypeError, match="InMemoryStore, SQLiteStore or PostgresStore"):
        asyncio.run(call(catalog_agent(store), DEFAULT_TENANT))


def test_list_runs_pages_through_agent() -> None:
    store = InMemoryStore()
    created = asyncio.run(create_closed_roots(store, PAGED_RUNS))

    async def every_page(
        list_page: Callable[[str | None], Awaitable[RunPage]],
    ) -> list[list[str]]:
        pages = [await list_page(None)]
        while pages[-1].next_after is not None:
            pages.append(await list_page(pages[-1].next_after))
        return [[summary.run_id for summary in page.runs] for page in pages]

    agent = catalog_agent(store)
    workflow = catalog_workflow(store)
    agent_pages = asyncio.run(
        every_page(lambda after: agent.list_runs(after=after, limit=PAGE_LIMIT))
    )
    workflow_pages = asyncio.run(
        every_page(lambda after: workflow.list_runs(after=after, limit=PAGE_LIMIT))
    )

    assert [len(page) for page in agent_pages] == [100, 100, 50]
    assert [run_id for page in agent_pages for run_id in page] == created
    assert workflow_pages == agent_pages


def test_delete_tree_maps_store_outcomes() -> None:
    store = InMemoryStore()

    async def scenario() -> None:
        await create_closed(store, ROOT)
        await create_closed(store, CHILD, Parent(ROOT, CHILD_EFFECT))
        await store.create(
            DEFAULT_TENANT,
            OPEN_ROOT,
            [ENTRY],
            JOURNAL_VERSION,
            closes=False,
            parent=None,
        )
        agent = catalog_agent(store)

        with pytest.raises(RunNotDeletable) as child_refused:
            await agent.delete_tree(CHILD)
        with pytest.raises(RunNotDeletable) as open_refused:
            await agent.delete_tree(OPEN_ROOT)
        await agent.delete_tree(ROOT)
        with pytest.raises(RunNotFound):
            await agent.delete_tree(ROOT)

        assert (child_refused.value.run_id, child_refused.value.reason) == (
            CHILD,
            "child_run",
        )
        assert (open_refused.value.run_id, open_refused.value.reason) == (
            OPEN_ROOT,
            "open_run",
        )
        assert await remaining_run_ids(store) == [OPEN_ROOT]

    asyncio.run(scenario())


def test_delete_retry_after_lost_ack_is_done() -> None:
    store = LostDeleteAcknowledgementStore()
    asyncio.run(create_closed(store, ROOT))

    asyncio.run(catalog_agent(store).delete_tree(ROOT))

    assert store.delete_attempts == 2
    assert asyncio.run(remaining_run_ids(store)) == []


def non_replaying_finished_journal() -> tuple[str, ...]:
    golden = providers_golden_path("trim").read_text()
    changed = golden.replace(GOLDEN_TRIM_DROP, REPLAY_CHANGING_TRIM_DROP)
    assert changed.count(REPLAY_CHANGING_TRIM_DROP) == 1
    return tuple(changed.splitlines())


def test_non_replaying_finished_run_can_be_read_as_tree_and_deleted() -> None:
    store = InMemoryStore()

    async def scenario() -> tuple[tuple[str, ...], list[str]]:
        await store.create(
            DEFAULT_TENANT,
            ROOT,
            non_replaying_finished_journal(),
            GOLDEN_JOURNAL_VERSION,
            closes=True,
            parent=None,
        )
        await create_closed(store, CHILD, Parent(ROOT, CHILD_EFFECT))
        agent = catalog_agent(store)
        ids = await agent.tree_run_ids(ROOT)
        await agent.delete_tree(ROOT)
        return ids, await remaining_run_ids(store)

    ids, remaining = asyncio.run(scenario())

    assert ids == (ROOT, CHILD)
    assert remaining == []


async def erase_steps(tree: ErasableTree, root_id: str) -> AsyncGenerator[int]:
    await tree.root.close_run(root_id, tenant=TENANT_A)
    ids = await tree.root.tree_run_ids(root_id, tenant=TENANT_A)
    yield 1
    await tree.memory.delete(tenant=TENANT_A, run_ids=list(ids))
    yield 2
    await tree.root.delete_tree(root_id, tenant=TENANT_A)
    yield 3


async def erase(tree: ErasableTree, root_id: str) -> None:
    async for _ in erase_steps(tree, root_id):
        pass


async def erase_until_crash(tree: ErasableTree, root_id: str, crash_after: int) -> None:
    steps = erase_steps(tree, root_id)
    for _ in range(crash_after):
        await anext(steps)
    await steps.aclose()


def rerun_finds_nothing() -> AbstractContextManager[object]:
    return pytest.raises(RunNotFound)


@pytest.mark.parametrize(
    ("crash_after", "rerun_outcome"),
    [(1, nullcontext), (2, nullcontext), (ERASE_STEPS, rerun_finds_nothing)],
)
def test_erase_flow_survives_a_crash_between_steps(
    crash_after: int, rerun_outcome: Callable[[], AbstractContextManager[object]]
) -> None:
    store = InMemoryStore()

    async def scenario(provider_url: str) -> tuple[int, int, list[str]]:
        providers = deterministic_providers(provider_url, asyncio.sleep)
        tree = erasable_tree(store, providers, ExactMemoryPort())
        await tree.root.run(AGENT_INPUT, run_id=ROOT, tenant=TENANT_A)
        facts_before = len(await tree.memory.search("Ada", tenant=TENANT_A))
        await erase_until_crash(tree, ROOT, crash_after)
        with rerun_outcome():
            await erase(tree, ROOT)
        with pytest.raises(RunNotFound):
            await erase(tree, ROOT)
        facts_after = len(await tree.memory.search("Ada", tenant=TENANT_A))
        rows = await store.list_runs(
            TENANT_A, RunQuery("all", root_only=False, after=None, limit=1000)
        )
        return facts_before, facts_after, [row.run_id for row in rows]

    with FakeProvider((), reply_to=scripted(erase_script())) as fake:
        facts_before, facts_after, rows = asyncio.run(scenario(fake.url))

    assert (facts_before, facts_after, rows) == (2, 0, [])


def test_purge_runs_batches_store_calls() -> None:
    store = CountingStore()
    asyncio.run(create_closed_roots(store, PAGED_RUNS))

    purged = asyncio.run(
        catalog_agent(store).purge_runs(FAR_CUTOFF, batch_size=PURGE_BATCH)
    )

    assert (purged, store.calls["purge_closed"]) == (PAGED_RUNS, 3)
    assert asyncio.run(remaining_run_ids(store)) == []


def test_purge_failure_keeps_finished_batches() -> None:
    store = SecondPurgeBatchFailsStore()
    asyncio.run(create_closed_roots(store, PAGED_RUNS))
    agent = catalog_agent(store)

    with pytest.raises(StoreUnavailable):
        asyncio.run(agent.purge_runs(FAR_CUTOFF, batch_size=PURGE_BATCH))
    left_after_failure = len(asyncio.run(remaining_run_ids(store)))
    purged_on_rerun = asyncio.run(agent.purge_runs(FAR_CUTOFF, batch_size=PURGE_BATCH))

    assert left_after_failure == PAGED_RUNS - PURGE_BATCH
    assert purged_on_rerun == PAGED_RUNS - PURGE_BATCH
    assert asyncio.run(remaining_run_ids(store)) == []


def test_purge_batch_timeout_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store_calls, "STORE_CALL_TIMEOUT_S", SHORTENED_STORE_TIMEOUT_S)
    store = HangingPurgeStore()
    asyncio.run(create_closed_roots(store, 1))

    with pytest.raises(StoreUnavailable, match="timed out"):
        asyncio.run(catalog_agent(store).purge_runs(FAR_CUTOFF))

    assert store.calls["purge_closed"] == 1
