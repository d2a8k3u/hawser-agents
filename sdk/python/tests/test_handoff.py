import asyncio
from collections.abc import Sequence

import pytest
from agent_harness import fake_providers, journal, loaded_journal, of_type
from fake_provider import (
    FakeProvider,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)

from hawser_agents import Agent, InMemoryStore, Permissions, Rule
from hawser_agents.stores import Parent

MODEL = "gpt-5.5"
ROOT_ID = "handoff-root"
HOP_CAP = 8
LOWERED_HOP_CAP = 3


class CreateRecordingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.created: list[tuple[str, Parent | None]] = []

    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        self.created.append((run_id, parent))
        return await super().create(
            tenant, run_id, entries, journal_version, closes, parent
        )


def allow(tool: str) -> Permissions:
    return Permissions(allow=[Rule(tool)])


def handoff_to(agent: str) -> Reply:
    return openai_tool_calls((f"call_to_{agent}", f"handoff__{agent}", {}))


def test_handoff_returns_the_target_result_and_get_follows_the_chain() -> None:
    store = InMemoryStore()
    script = reply_by_instructions(
        {
            "You route.": handoff_to("specialist"),
            "You specialise.": openai_text("Specialist answer."),
        }
    )

    with FakeProvider((), reply_to=script) as fake:
        specialist = Agent(
            "specialist", MODEL, "You specialise.", providers=fake_providers(fake)
        )
        router = Agent(
            "router",
            MODEL,
            "You route.",
            store=store,
            providers=fake_providers(fake),
            handoffs=[specialist],
            permissions=allow("handoff__specialist"),
        )
        result = asyncio.run(router.run("Help me", run_id=ROOT_ID))
        read = asyncio.run(router.get(ROOT_ID))

    [handed_off] = of_type(journal(store, ROOT_ID), "handed_off")
    target = handed_off["to"]
    assert (result.status, result.output) == ("completed", "Specialist answer.")
    assert (result.run_id, result.handed_off_to) == (target, (target,))
    assert loaded_journal(store, target).parent is not None
    assert read == result


@pytest.mark.parametrize(
    ("max_hops", "hop_cap"),
    [(None, HOP_CAP), (LOWERED_HOP_CAP, LOWERED_HOP_CAP)],
    ids=["unset", "lowered"],
)
def test_handoff_loop_stops_at_the_hop_cap(max_hops: int | None, hop_cap: int) -> None:
    store = CreateRecordingStore()
    script = reply_by_instructions(
        {"You are A.": handoff_to("B"), "You are B.": handoff_to("A")}
    )

    with FakeProvider((), reply_to=script) as fake:
        b = Agent(
            "B",
            MODEL,
            "You are B.",
            providers=fake_providers(fake),
            handoffs=["A"],
            permissions=allow("handoff__A"),
            max_hops=max_hops,
        )
        a = Agent(
            "A",
            MODEL,
            "You are A.",
            store=store,
            providers=fake_providers(fake),
            handoffs=[b],
            permissions=allow("handoff__B"),
            max_hops=max_hops,
        )
        result = asyncio.run(a.run("Ping", run_id=ROOT_ID))
        model_calls = len(fake.requests)

    runs = [run_id for run_id, _ in store.created]
    last = journal(store, runs[-1])
    assert (result.status, result.reason) == ("stopped", "handoff_limit")
    assert result.handed_off_to == tuple(runs[1:])
    assert len(result.handed_off_to) == hop_cap
    assert [parent for _, parent in store.created] == [
        None,
        *(
            Parent(
                source, of_type(journal(store, source), "child_started")[0]["effect"]
            )
            for source in runs[:-1]
        ),
    ]
    assert (last[-1]["type"], last[-1]["reason"]) == ("run_stopped", "handoff_limit")
    assert model_calls == hop_cap + 1
    assert [
        len(of_type(journal(store, source), "handed_off")) for source in runs[:-1]
    ] == [1] * hop_cap
