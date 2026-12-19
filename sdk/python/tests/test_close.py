import asyncio
import json
from pathlib import Path

import pytest
from agent_harness import APPROVAL_CALL_ID, APPROVAL_TASK, ONE_TOOL_TASK
from crash_child import (
    USER_INPUT,
    Command,
    Park,
    await_parked,
    build_agent,
    executed_keys,
    open_store,
    recorded_tools,
    spawned_children,
)
from fake_provider import FakeProvider
from store_harness import JOURNAL_TABLES, DurableBackend

from hawser_agents import Agent, InMemoryStore, RunResult, TenantRunCap
from hawser_agents.stores import Journal, Store
from hawser_agents.stores.contract import DEFAULT_TENANT

CHILD_SCRIPT = Path(__file__).with_name("crash_child.py")
ACTOR = "ops-oncall"


async def stored(store: Store, run_id: str) -> Journal:
    journal = await store.load(DEFAULT_TENANT, run_id)
    assert journal is not None
    return journal


def last_entries(journal: Journal, count: int) -> list[dict[str, object]]:
    return [json.loads(entry) for entry in journal.entries[-count:]]


def kill_inside_first_tool(command: Command) -> None:
    with spawned_children(CHILD_SCRIPT) as spawn:
        await_parked(spawn(command))


def test_close_run_after_kill_frees_slot(
    durable: DurableBackend, run_id: str, tmp_path: Path
) -> None:
    executions = tmp_path / "executions"
    next_run = f"{run_id}-next"

    async def recover(provider_url: str) -> dict[str, RunResult]:
        async with open_store(durable.location, tenant_run_cap=1) as store:
            agent = build_agent(store, provider_url, recorded_tools(executions))
            in_flight = await agent.get(run_id)
            with pytest.raises(TenantRunCap):
                await agent.run(USER_INPUT, run_id=next_run)
            closed = await agent.close_run(run_id, actor=ACTOR)
            assert last_entries(await stored(store, run_id), 2) == [
                {"seq": 4, "type": "close_requested", "v": 1, "actor": ACTOR},
                {"seq": 5, "type": "run_stopped", "v": 1, "reason": "closed"},
            ]
            results = {
                "in_flight": in_flight,
                "closed": closed,
                "next_run": await agent.run(USER_INPUT, run_id=next_run),
                "read": await agent.get(run_id),
                "resumed": await agent.resume(run_id),
            }
            rows_after_close = await durable.rows_in_key_order(JOURNAL_TABLES)
            results["closed_again"] = await agent.close_run(run_id)
            assert await durable.rows_in_key_order(JOURNAL_TABLES) == rows_after_close
            return results

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        kill_inside_first_tool(
            Command(
                store=durable.location,
                provider_url=fake.url,
                executions=str(executions),
                run_id=run_id,
                action="run",
                park=Park("tool"),
            )
        )
        results = asyncio.run(recover(fake.url))

    closed = results["closed"]
    assert results["in_flight"].status == "running"
    assert (closed.status, closed.reason) == ("stopped", "closed")
    assert results["next_run"].status == "completed"
    assert results["read"] == results["resumed"] == results["closed_again"] == closed
    assert executed_keys(executions).count(f"{DEFAULT_TENANT}/{run_id}/3") == 1


def test_close_run_terminal_zero_writes(run_id: str, tmp_path: Path) -> None:
    store = InMemoryStore()

    async def scenario(agent: Agent) -> tuple[RunResult, RunResult]:
        completed = await agent.run(USER_INPUT, run_id=run_id)
        journal = await stored(store, run_id)
        closed = await agent.close_run(run_id, actor=ACTOR)
        assert await stored(store, run_id) == journal
        return completed, closed

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        agent = build_agent(store, fake.url, recorded_tools(tmp_path))
        completed, closed = asyncio.run(scenario(agent))

    assert completed.status == "completed"
    assert closed == completed


def test_get_is_read_only(run_id: str, tmp_path: Path) -> None:
    store = InMemoryStore()

    async def scenario(agent: Agent, fake: FakeProvider) -> RunResult:
        await agent.run(USER_INPUT, run_id=run_id)
        journal = await stored(store, run_id)
        requests = len(fake.requests)
        read = await agent.get(run_id)
        assert await stored(store, run_id) == journal
        assert len(fake.requests) == requests
        return read

    with FakeProvider((), reply_to=APPROVAL_TASK) as fake:
        agent = build_agent(store, fake.url, recorded_tools(tmp_path))
        read = asyncio.run(scenario(agent, fake))

    assert (read.status, read.journal_version) == ("suspended", 1)
    assert [approval.call_id for approval in read.pending_approvals] == [
        APPROVAL_CALL_ID
    ]
