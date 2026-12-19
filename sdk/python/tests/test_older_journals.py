import asyncio
from collections.abc import Awaitable, Callable

import pytest

from hawser_agents import Agent, InMemoryStore, JournalIncompatible, RunResult
from hawser_agents.core import CoreRun
from hawser_agents.stores import Journal
from hawser_agents.stores.contract import DEFAULT_TENANT, INITIAL_EPOCH

JOURNAL_VERSION_0 = 0
MODEL = "gpt-5.5"
ANSWER = "done"
CALL_ID = "call_unknown"
Operation = Callable[[Agent, str], Awaitable[RunResult]]


def version_0_journal(*, finished: bool) -> tuple[str, ...]:
    core = CoreRun()
    started = core.start(
        {
            "run_id": "older",
            "agent": {
                "name": "assistant",
                "model": MODEL,
                "instructions": "be brief",
                "tools": [],
                "runtime": {},
            },
            "input": "hi",
        }
    )
    entries = list(started.entries)
    if finished:
        answered = core.submit(
            {
                "type": "model_result",
                "effect": started.effects[0]["seq"],
                "response": {"content": [{"type": "text", "text": ANSWER}]},
            }
        )
        entries.extend(answered.entries)
    return tuple(entries)


async def store_holding(
    run_id: str, *, finished: bool
) -> tuple[InMemoryStore, Journal]:
    store = InMemoryStore()
    entries = version_0_journal(finished=finished)
    await store.create(
        DEFAULT_TENANT,
        run_id,
        entries,
        JOURNAL_VERSION_0,
        closes=finished,
        parent=None,
    )
    return store, Journal(
        entries, INITIAL_EPOCH, JOURNAL_VERSION_0, closed=finished, parent=None
    )


def agent_over(store: InMemoryStore) -> Agent:
    return Agent("assistant", MODEL, "be brief", store=store)


async def resume(agent: Agent, run_id: str) -> RunResult:
    return await agent.resume(run_id)


async def approve(agent: Agent, run_id: str) -> RunResult:
    return await agent.approve(run_id, CALL_ID)


async def deny(agent: Agent, run_id: str) -> RunResult:
    return await agent.deny(run_id, CALL_ID)


async def close_run(agent: Agent, run_id: str) -> RunResult:
    return await agent.close_run(run_id)


async def get(agent: Agent, run_id: str) -> RunResult:
    return await agent.get(run_id)


@pytest.mark.parametrize("operation", [resume, approve, deny, close_run])
def test_in_flight_run_of_an_older_journal_version_cannot_continue(
    operation: Operation, run_id: str
) -> None:
    async def scenario() -> None:
        store, older = await store_holding(run_id, finished=False)
        with pytest.raises(JournalIncompatible):
            await operation(agent_over(store), run_id)
        assert await store.load(DEFAULT_TENANT, run_id) == older
        assert (await get(agent_over(store), run_id)).status == "running"

    asyncio.run(scenario())


@pytest.mark.parametrize("operation", [get, resume, close_run])
def test_finished_run_of_an_older_journal_version_stays_readable(
    operation: Operation, run_id: str
) -> None:
    async def scenario() -> None:
        store, older = await store_holding(run_id, finished=True)
        result = await operation(agent_over(store), run_id)
        assert (result.status, result.output) == ("completed", ANSWER)
        assert await store.load(DEFAULT_TENANT, run_id) == older

    asyncio.run(scenario())
