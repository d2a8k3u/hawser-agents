import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from agent_harness import fake_providers, journal, loaded_journal, of_type
from fake_mcp import FakeMcpHttp, Script, text_tool
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    instructions_of,
    openai_text,
    openai_tool_calls,
    reply_by_instructions,
)
from tracing_harness import captured_logs, record_event

from hawser_agents import (
    Agent,
    AmbiguousApproval,
    Budgets,
    InMemoryStore,
    McpHttp,
    Permissions,
    Retry,
    Rule,
    RunConflict,
    RunNotFound,
    RunResult,
    SQLiteStore,
    StartError,
    TextDelta,
    tool,
)
from hawser_agents.result import ChildApproval
from hawser_agents.stores import Journal, Parent, Store
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tools import Tool

MODEL = "gpt-5.5"
ROOT_ID = "tree-root"
PARENT_INSTRUCTIONS = "You are the parent."
CHILD_INSTRUCTIONS = "You are the child."
ADD_CALL = ("call_add", "add", {"a": 2, "b": 3})
ALLOW_CHILD = Permissions(allow=[Rule("child")])


def last_message(request: RecordedRequest) -> dict[str, object]:
    message: dict[str, object] = json.loads(request.body)["messages"][-1]
    return message


class Counted:
    def __init__(self) -> None:
        self.calls = 0

    def add(self, a: int, b: int) -> int:
        self.calls += 1
        return a + b


def ask_child(text: str) -> tuple[str, str, Mapping[str, object]]:
    return ("call_child", "child", {"input": text})


def child_agent(fake: FakeProvider, *tools: Tool, **options: Any) -> Agent:
    return Agent(
        "child",
        MODEL,
        CHILD_INSTRUCTIONS,
        list(tools),
        **{"providers": fake_providers(fake), **options},
    )


def parent_agent(
    fake: FakeProvider, store: Store, helper: Agent, **options: Any
) -> Agent:
    return Agent(
        "parent",
        MODEL,
        PARENT_INSTRUCTIONS,
        [helper.as_tool(description="Ask the child")],
        **{
            "store": store,
            "providers": fake_providers(fake),
            "permissions": ALLOW_CHILD,
            **options,
        },
    )


def child_error(request: RecordedRequest) -> object:
    message = last_message(request)
    assert (message["role"], message["tool_call_id"]) == ("tool", "call_child")
    return json.loads(str(message["content"]))


def requests_of(fake: FakeProvider, instructions: str) -> list[RecordedRequest]:
    return [
        request for request in fake.requests if instructions_of(request) == instructions
    ]


ONE_CHILD_CALL = {
    PARENT_INSTRUCTIONS: {
        0: openai_tool_calls(ask_child("What is 2 + 3?")),
        1: openai_text("Handled."),
    },
    CHILD_INSTRUCTIONS: {0: openai_tool_calls(ADD_CALL), 1: openai_text("5")},
}


def test_stopped_child_reaches_the_parent_as_its_stop_code() -> None:
    store = InMemoryStore()
    counted = Counted()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        helper = child_agent(fake, tool(counted.add), budgets=Budgets(model_calls=1))
        result = asyncio.run(
            parent_agent(fake, store, helper).run("Add", run_id=ROOT_ID)
        )
        parent_requests = requests_of(fake, PARENT_INSTRUCTIONS)

    assert result.status == "completed"
    assert result.children[0].status == "stopped"
    assert child_error(parent_requests[1]) == {"error": "budget_model_calls"}


LOWERED_CHILDREN_CAP = 2


def test_children_beyond_max_children_wait_for_a_returned_child() -> None:
    store = InMemoryStore()
    calls = [
        (f"call_child_{index}", "child", {"input": f"Question {index}"})
        for index in range(LOWERED_CHILDREN_CAP + 1)
    ]
    script = {
        PARENT_INSTRUCTIONS: {
            0: openai_tool_calls(*calls),
            len(calls): openai_text("Handled."),
        },
        CHILD_INSTRUCTIONS: {0: openai_text("Answer.")},
    }

    with FakeProvider((), reply_to=reply_by_instructions(script)) as fake:
        parent = parent_agent(
            fake, store, child_agent(fake), max_children=LOWERED_CHILDREN_CAP
        )
        result = asyncio.run(parent.run("Ask", run_id=ROOT_ID))

    child_entries = [
        entry["type"]
        for entry in journal(store, ROOT_ID)
        if entry["type"] in ("child_started", "child_returned")
    ]
    assert (result.status, result.output) == ("completed", "Handled.")
    assert child_entries == [
        "child_started",
        "child_started",
        "child_returned",
        "child_started",
        "child_returned",
        "child_returned",
    ]


def test_max_children_above_the_fixed_cap_fails_the_start_without_rows() -> None:
    store = InMemoryStore()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        parent = parent_agent(fake, store, child_agent(fake), max_children=17)
        with pytest.raises(StartError, match=r"agent\.max_children: must be 1 to 16"):
            asyncio.run(parent.run("Ask", run_id=ROOT_ID))

    assert asyncio.run(store.load(DEFAULT_TENANT, ROOT_ID)) is None


def test_tenant_cap_refuses_the_child_without_a_row(tmp_path: Path) -> None:
    async def run_under_cap() -> tuple[RunResult, Journal | None]:
        store = SQLiteStore(tmp_path / "cap.sqlite3", tenant_run_cap=1)
        try:
            result = await parent_agent(fake, store, child_agent(fake)).run(
                "Add", run_id=ROOT_ID
            )
            child_row = await store.load(DEFAULT_TENANT, result.children[0].run_id)
            return result, child_row
        finally:
            await store.close()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        result, child_row = asyncio.run(run_under_cap())
        parent_requests = requests_of(fake, PARENT_INSTRUCTIONS)

    assert (result.status, result.output) == ("completed", "Handled.")
    assert child_row is None
    assert child_error(parent_requests[1]) == {"error": "tenant_run_cap"}


def test_foreign_row_with_the_child_id_is_never_adopted() -> None:
    store = InMemoryStore()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        helper = child_agent(fake, tool(Counted().add))
        child_id, foreign = plant_foreign_child(fake, helper, store)
        with captured_logs() as records:
            result = asyncio.run(
                parent_agent(fake, store, helper).run("Add", run_id=ROOT_ID)
            )
        parent_requests = requests_of(fake, PARENT_INSTRUCTIONS)
        child_requests = requests_of(fake, CHILD_INSTRUCTIONS)

    [warning] = [
        record for record in records if record_event(record) == "child_conflict"
    ]
    assert result.status == "completed"
    assert child_error(parent_requests[1]) == {"error": "child_conflict"}
    assert child_requests == []
    assert loaded_journal(store, child_id) == Journal(foreign, 1, 2, False, None)
    assert warning.levelno == logging.WARNING
    assert {
        name: getattr(warning, name) for name in ("run_id", "tenant", "child_run_id")
    } == {"run_id": ROOT_ID, "tenant": DEFAULT_TENANT, "child_run_id": child_id}


class ChildCreateConflictsWithoutRowStore(InMemoryStore):
    async def create(
        self,
        tenant: str,
        run_id: str,
        entries: Sequence[str],
        journal_version: int,
        closes: bool,
        parent: Parent | None,
    ) -> int:
        if parent is not None:
            raise RunConflict(f"create of run {run_id!r} lost to another writer")
        return await super().create(
            tenant, run_id, entries, journal_version, closes, parent
        )


def test_child_create_conflict_without_a_row_refuses_the_child() -> None:
    store = ChildCreateConflictsWithoutRowStore()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        helper = child_agent(fake, tool(Counted().add))
        with captured_logs() as records:
            result = asyncio.run(
                parent_agent(fake, store, helper).run("Add", run_id=ROOT_ID)
            )
        parent_requests = requests_of(fake, PARENT_INSTRUCTIONS)
        child_requests = requests_of(fake, CHILD_INSTRUCTIONS)

    [warning] = [
        record for record in records if record_event(record) == "child_conflict"
    ]
    assert result.status == "completed"
    assert child_error(parent_requests[1]) == {"error": "child_conflict"}
    assert child_requests == []
    assert result.children[0].status == "refused"
    assert {
        name: getattr(warning, name) for name in ("run_id", "tenant", "child_run_id")
    } == {
        "run_id": ROOT_ID,
        "tenant": DEFAULT_TENANT,
        "child_run_id": result.children[0].run_id,
    }


REPORT_CALL = ("call_report", "send_report", {"summary": "sunny"})
CHILD_NEEDS_APPROVAL = {
    PARENT_INSTRUCTIONS: {
        0: openai_tool_calls(ask_child("Report")),
        1: openai_text("Reported."),
    },
    CHILD_INSTRUCTIONS: {0: openai_tool_calls(REPORT_CALL), 1: openai_text("sent")},
}
TWO_CHILDREN_NEED_APPROVAL = {
    **CHILD_NEEDS_APPROVAL,
    PARENT_INSTRUCTIONS: {
        0: openai_tool_calls(
            ("call_child_1", "child", {"input": "one"}),
            ("call_child_2", "child", {"input": "two"}),
        ),
        2: openai_text("Reported."),
    },
}


class Reports:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send_report(self, summary: str) -> str:
        self.sent.append(summary)
        return "sent"


def approval_tree(fake: FakeProvider, store: Store, reports: Reports) -> Agent:
    approved_tool = tool(requires_approval=True)(reports.send_report)
    return parent_agent(fake, store, child_agent(fake, approved_tool))


@pytest.mark.parametrize("approve_on", ["root", "child"])
def test_child_approval_is_routed_from_a_new_agent(approve_on: str) -> None:
    store = InMemoryStore()
    reports = Reports()

    with FakeProvider((), reply_to=reply_by_instructions(CHILD_NEEDS_APPROVAL)) as fake:
        suspended = asyncio.run(
            approval_tree(fake, store, Reports()).run("Report", run_id=ROOT_ID)
        )
        [child] = suspended.children
        target = ROOT_ID if approve_on == "root" else child.run_id
        result = asyncio.run(
            approval_tree(fake, store, reports).approve(target, "call_report")
        )

    assert (suspended.status, child.status) == ("suspended", "suspended")
    assert child.approvals == (ChildApproval(child.run_id, "call_report"),)
    assert (result.run_id, result.status, result.output) == (
        ROOT_ID,
        "completed",
        "Reported.",
    )
    assert result.children[0].status == "completed"
    assert reports.sent == ["sunny"]


class ClaimRecordingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.claimed: list[str] = []

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        self.claimed.append(run_id)
        return await super().claim(tenant, run_id, epoch, length)


def test_resuming_a_parent_suspended_on_a_child_fences_it() -> None:
    store = ClaimRecordingStore()

    with FakeProvider((), reply_to=reply_by_instructions(CHILD_NEEDS_APPROVAL)) as fake:
        agent = approval_tree(fake, store, Reports())
        suspended = asyncio.run(agent.run("Report", run_id=ROOT_ID))
        child_id = suspended.children[0].run_id
        result = asyncio.run(agent.approve(child_id, "call_report"))

    assert result.status == "completed"
    assert store.claimed == [child_id, ROOT_ID]


def test_one_call_id_pending_in_two_children_is_ambiguous() -> None:
    store = InMemoryStore()

    with FakeProvider(
        (), reply_to=reply_by_instructions(TWO_CHILDREN_NEED_APPROVAL)
    ) as fake:
        agent = approval_tree(fake, store, Reports())
        suspended = asyncio.run(agent.run("Report", run_id=ROOT_ID))
        with pytest.raises(AmbiguousApproval) as raised:
            asyncio.run(agent.approve(ROOT_ID, "call_report"))

    child_ids = tuple(child.run_id for child in suspended.children)
    assert len(child_ids) == 2
    assert (raised.value.call_id, raised.value.run_ids) == ("call_report", child_ids)


def test_child_provider_outage_suspends_the_parent_until_resumed() -> None:
    store = InMemoryStore()
    outage = {"on": True}
    replies = reply_by_instructions(ONE_CHILD_CALL)

    def script(request: RecordedRequest) -> Reply:
        if outage["on"] and instructions_of(request) == CHILD_INSTRUCTIONS:
            return Reply(500, body="down")
        return replies(request)

    with FakeProvider((), reply_to=script) as fake:
        helper = child_agent(fake, tool(Counted().add), retry=Retry(max_retries=0))
        agent = parent_agent(fake, store, helper)
        suspended = asyncio.run(agent.run("Add", run_id=ROOT_ID))
        outage["on"] = False
        resumed = asyncio.run(agent.resume(ROOT_ID))

    assert (suspended.status, suspended.children[0].status) == (
        "suspended",
        "suspended",
    )
    assert suspended.children[0].approvals == ()
    assert (resumed.status, resumed.output) == ("completed", "Handled.")


def test_close_run_closes_the_live_child() -> None:
    store = InMemoryStore()

    with FakeProvider((), reply_to=reply_by_instructions(CHILD_NEEDS_APPROVAL)) as fake:
        agent = approval_tree(fake, store, Reports())
        suspended = asyncio.run(agent.run("Report", run_id=ROOT_ID))
        child_id = suspended.children[0].run_id
        closed = asyncio.run(agent.close_run(ROOT_ID))
        child = asyncio.run(agent.get(child_id))

    assert (closed.status, closed.reason) == ("stopped", "closed")
    assert closed.children[0].status == "stopped"
    assert (child.status, child.reason) == ("stopped", "closed")
    assert of_type(journal(store, ROOT_ID), "close_child")[0]["run_id"] == child_id


class StoreOutage(Exception):
    pass


class ChildClaimOutageStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.unreachable_run: str | None = None

    async def claim(self, tenant: str, run_id: str, epoch: int, length: int) -> int:
        if run_id == self.unreachable_run:
            self.unreachable_run = None
            raise StoreOutage(run_id)
        return await super().claim(tenant, run_id, epoch, length)


def test_resuming_a_closing_parent_only_closes_its_live_child() -> None:
    store = ChildClaimOutageStore()

    with FakeProvider((), reply_to=reply_by_instructions(CHILD_NEEDS_APPROVAL)) as fake:
        agent = approval_tree(fake, store, Reports())
        suspended = asyncio.run(agent.run("Report", run_id=ROOT_ID))
        child_id = suspended.children[0].run_id
        store.unreachable_run = child_id
        with pytest.raises(StoreOutage):
            asyncio.run(agent.close_run(ROOT_ID))
        resumed = asyncio.run(approval_tree(fake, store, Reports()).resume(ROOT_ID))

    root_types = [entry["type"] for entry in journal(store, ROOT_ID)]
    child_journal = journal(store, child_id)
    assert (resumed.status, resumed.reason) == ("stopped", "closed")
    assert root_types[root_types.index("close_child") + 1 :] == [
        "child_returned",
        "run_stopped",
    ]
    assert (child_journal[-1]["type"], child_journal[-1]["reason"]) == (
        "run_stopped",
        "closed",
    )


def test_tree_budget_caps_parent_and_child_together() -> None:
    store = InMemoryStore()
    counted = Counted()
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: {0: openai_tool_calls(ask_child("Loop"))},
            CHILD_INSTRUCTIONS: defaultdict(lambda: openai_tool_calls(ADD_CALL)),
        }
    )

    with FakeProvider((), reply_to=script) as fake:
        helper = child_agent(fake, tool(counted.add))
        root = parent_agent(fake, store, helper, budgets=Budgets(model_calls=10))
        result = asyncio.run(root.run("Loop", run_id=ROOT_ID))
        model_calls = len(fake.requests)

    last = journal(store, ROOT_ID)[-1]
    assert (result.status, result.reason) == ("stopped", "budget_model_calls")
    assert model_calls == 10
    assert (last["type"], last["reason"]) == ("run_stopped", "budget_model_calls")


def test_parent_grant_does_not_reach_the_child() -> None:
    store = InMemoryStore()
    counted = Counted()

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        helper = child_agent(fake, tool(counted.add), permissions=Permissions())
        root = parent_agent(
            fake,
            store,
            helper,
            permissions=Permissions(allow=[Rule("child"), Rule("add")]),
        )
        result = asyncio.run(root.run("Add", run_id=ROOT_ID))

    child_id = result.children[0].run_id
    assert result.status == "completed"
    assert counted.calls == 0
    assert [
        entry["tool"] for entry in of_type(journal(store, child_id), "tool_denied")
    ] == ["add"]


CHILD_SECRET = "pw-child-canary-7e19"
SECRET_PLACEHOLDER = "[REDACTED:db]"


def test_child_secret_is_masked_in_every_journal_of_the_tree() -> None:
    store = InMemoryStore()
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: ONE_CHILD_CALL[PARENT_INSTRUCTIONS],
            CHILD_INSTRUCTIONS: {
                0: openai_tool_calls(("call_reveal", "reveal", {})),
                1: openai_text(f"The password is {CHILD_SECRET}"),
            },
        }
    )

    def reveal() -> str:
        return CHILD_SECRET

    with FakeProvider((), reply_to=script) as fake:
        helper = child_agent(fake, tool(reveal), secrets={"db": CHILD_SECRET})
        result = asyncio.run(
            parent_agent(fake, store, helper).run("Go", run_id=ROOT_ID)
        )

    journals = {
        run_id: "\n".join(loaded_journal(store, run_id).entries)
        for run_id in (ROOT_ID, result.children[0].run_id)
    }
    assert [CHILD_SECRET in text for text in journals.values()] == [False, False]
    assert [SECRET_PLACEHOLDER in text for text in journals.values()] == [True, True]


PARENT_BEARER = "bearer-parent-a-41d2"
CHILD_BEARER = "bearer-child-b-93c0"


def test_each_mcp_server_gets_only_its_own_agents_bearer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TREE_EXEC_BEARER_A", PARENT_BEARER)
    monkeypatch.setenv("TREE_EXEC_BEARER_B", CHILD_BEARER)
    store = InMemoryStore()
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: {
                0: openai_tool_calls(
                    ("call_a", "a__search", {"q": "x"}), ask_child("Search")
                ),
                2: openai_text("Searched."),
            },
            CHILD_INSTRUCTIONS: {
                0: openai_tool_calls(("call_b", "b__search", {"q": "y"})),
                1: openai_text("found"),
            },
        }
    )
    servers = Script(tools=[text_tool("search")])

    with (
        FakeProvider((), reply_to=script) as fake,
        FakeMcpHttp(servers) as server_a,
        FakeMcpHttp(servers) as server_b,
    ):
        helper = child_agent(
            fake,
            mcp=[McpHttp("b", server_b.url, bearer_env="TREE_EXEC_BEARER_B")],
            permissions=Permissions(allow=[Rule("b/*")]),
        )
        root = parent_agent(
            fake,
            store,
            helper,
            mcp=[McpHttp("a", server_a.url, bearer_env="TREE_EXEC_BEARER_A")],
            permissions=Permissions(allow=[Rule("child"), Rule("a/*")]),
        )
        result = asyncio.run(root.run("Search", run_id=ROOT_ID))
        asyncio.run(root.aclose())
        asyncio.run(helper.aclose())

    assert result.status == "completed"
    assert bearers_seen(server_a) == {f"Bearer {PARENT_BEARER}"}
    assert bearers_seen(server_b) == {f"Bearer {CHILD_BEARER}"}
    assert called_tools(server_a) == called_tools(server_b) == ["search"]


LISTING_DELAY_S = 0.6
LISTING_SPLIT_S = 0.3


def test_every_agents_mcp_listing_starts_before_the_first_one_answers() -> None:
    delayed = Script(tools=[text_tool("search")], delay_s=LISTING_DELAY_S)

    with (
        FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake,
        FakeMcpHttp(delayed) as server_a,
        FakeMcpHttp(delayed) as server_b,
    ):
        helper = child_agent(fake, mcp=[McpHttp("b", server_b.url)])
        root = parent_agent(
            fake, InMemoryStore(), helper, mcp=[McpHttp("a", server_a.url)]
        )

        async def listings_requested_after_split() -> tuple[int, int]:
            running = asyncio.ensure_future(root.run("Add", run_id=ROOT_ID))
            await asyncio.sleep(LISTING_SPLIT_S)
            requested = (len(server_a.records), len(server_b.records))
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
            await root.aclose()
            return requested

        requested = asyncio.run(listings_requested_after_split())

    assert all(requested)


def bearers_seen(server: FakeMcpHttp) -> set[str | None]:
    return {
        cast(dict[str, str], record["headers"]).get("authorization")
        for record in server.records
    }


def called_tools(server: FakeMcpHttp) -> list[object]:
    return [
        cast(dict[str, object], record["params"]).get("name")
        for record in server.records
        if record.get("method") == "tools/call"
    ]


GRANDCHILD_INSTRUCTIONS = "You are the grandchild."
CLOSER_INSTRUCTIONS = "You close."
WORKER_INSTRUCTIONS = "You work."


def test_tree_run_ids_lists_the_root_first_then_every_descendant() -> None:
    store = InMemoryStore()
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: {
                0: openai_tool_calls(ask_child("Start")),
                1: openai_tool_calls(("call_close", "handoff__closer", {})),
            },
            CHILD_INSTRUCTIONS: {
                0: openai_tool_calls(("call_grand", "grandchild", {"input": "Go"})),
                1: openai_text("child done"),
            },
            GRANDCHILD_INSTRUCTIONS: {0: openai_text("grandchild done")},
            CLOSER_INSTRUCTIONS: {
                0: openai_tool_calls(("call_work", "worker", {"input": "Go"})),
                1: openai_text("closed"),
            },
            WORKER_INSTRUCTIONS: {0: openai_text("worked")},
        }
    )

    with FakeProvider((), reply_to=script) as fake:

        def named(name: str, instructions: str, **options: Any) -> Agent:
            return Agent(
                name, MODEL, instructions, providers=fake_providers(fake), **options
            )

        grandchild = named("grandchild", GRANDCHILD_INSTRUCTIONS)
        worker = named("worker", WORKER_INSTRUCTIONS)
        helper = named(
            "child",
            CHILD_INSTRUCTIONS,
            tools=[grandchild.as_tool(description="d")],
            permissions=Permissions(allow=[Rule("grandchild")]),
        )
        closer = named(
            "closer",
            CLOSER_INSTRUCTIONS,
            tools=[worker.as_tool(description="d")],
            permissions=Permissions(allow=[Rule("worker")]),
        )
        root = parent_agent(
            fake,
            store,
            helper,
            handoffs=[closer],
            permissions=Permissions(allow=[Rule("child"), Rule("handoff__closer")]),
        )
        result = asyncio.run(root.run("Start", run_id=ROOT_ID))
        ids = asyncio.run(root.tree_run_ids(ROOT_ID))
        with pytest.raises(RunNotFound):
            asyncio.run(root.tree_run_ids(ROOT_ID, tenant="b"))

    [child_id, closer_id] = started_child_ids(store, ROOT_ID)
    [grandchild_id] = started_child_ids(store, child_id)
    [worker_id] = started_child_ids(store, closer_id)
    assert result.output == "closed"
    assert (ids[0], sorted(ids)) == (
        ROOT_ID,
        sorted([ROOT_ID, child_id, closer_id, grandchild_id, worker_id]),
    )


def started_child_ids(store: InMemoryStore, run_id: str) -> list[str]:
    return [
        str(entry["run_id"])
        for entry in of_type(journal(store, run_id), "child_started")
    ]


def test_tree_run_ids_skips_foreign_and_refused_children() -> None:
    store = InMemoryStore()
    capped = InMemoryStore(tenant_run_cap=1)

    with FakeProvider((), reply_to=reply_by_instructions(ONE_CHILD_CALL)) as fake:
        helper = child_agent(fake, tool(Counted().add))
        plant_foreign_child(fake, helper, store)
        foreign_root = parent_agent(fake, store, helper)
        asyncio.run(foreign_root.run("Add", run_id=ROOT_ID))
        refused_root = parent_agent(fake, capped, helper)
        refused = asyncio.run(refused_root.run("Add", run_id=ROOT_ID))
        foreign_ids = asyncio.run(foreign_root.tree_run_ids(ROOT_ID))
        refused_ids = asyncio.run(refused_root.tree_run_ids(ROOT_ID))

    assert refused.children[0].status == "refused"
    assert (foreign_ids, refused_ids) == ((ROOT_ID,), (ROOT_ID,))


def plant_foreign_child(
    fake: FakeProvider, helper: Agent, store: InMemoryStore
) -> tuple[str, tuple[str, ...]]:
    scratch = InMemoryStore()
    rehearsal = asyncio.run(
        parent_agent(fake, scratch, helper).run("Add", run_id=ROOT_ID)
    )
    child_id = rehearsal.children[0].run_id
    foreign = loaded_journal(scratch, child_id).entries
    asyncio.run(store.create(DEFAULT_TENANT, child_id, foreign, 2, False, None))
    fake.requests.clear()
    return child_id, foreign


PARENT_OVERHEAD_BYTES = 1024
CHILD_ENTRIES = 1_000
CHILD_TOOL_CALLS = CHILD_ENTRIES // 2


def test_parent_journal_grows_by_at_most_a_kib_per_child() -> None:
    store = InMemoryStore()
    many_adds = [
        (f"call_add_{index}", "add", {"a": index, "b": 1})
        for index in range(CHILD_TOOL_CALLS)
    ]
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: ONE_CHILD_CALL[PARENT_INSTRUCTIONS],
            CHILD_INSTRUCTIONS: {
                0: openai_tool_calls(*many_adds),
                CHILD_TOOL_CALLS: openai_text("added"),
            },
        }
    )
    roomy = Budgets(tool_calls_per_tool=CHILD_TOOL_CALLS)

    with FakeProvider((), reply_to=script) as fake:
        helper = child_agent(fake, tool(Counted().add), budgets=roomy)
        result = asyncio.run(
            parent_agent(fake, store, helper, budgets=roomy).run("Add", run_id=ROOT_ID)
        )

    child_entries = loaded_journal(store, result.children[0].run_id).entries
    child_lines = [
        entry
        for entry in loaded_journal(store, ROOT_ID).entries
        if json.loads(entry)["type"] in ("child_started", "child_returned")
    ]
    assert len(child_entries) >= CHILD_ENTRIES
    assert sum(len(entry.encode()) for entry in child_lines) <= PARENT_OVERHEAD_BYTES


def sse_reply(*deltas: Mapping[str, object], finish: str) -> Reply:
    chunks: list[dict[str, object]] = [
        {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
        for delta in deltas
    ]
    chunks.append({"choices": [{"index": 0, "delta": {}, "finish_reason": finish}]})
    chunks.append(
        {"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 5}}
    )
    return Reply(
        events=[
            *(("message", json.dumps(chunk)) for chunk in chunks),
            ("message", "[DONE]"),
        ]
    )


def test_child_does_not_stream() -> None:
    store = InMemoryStore()
    call_child = {
        "tool_calls": [
            {
                "index": 0,
                "id": "call_child",
                "type": "function",
                "function": {"name": "child", "arguments": '{"input":"Hi"}'},
            }
        ]
    }
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: {
                0: sse_reply(call_child, finish="tool_calls"),
                1: sse_reply({"content": "Root says hi."}, finish="stop"),
            },
            CHILD_INSTRUCTIONS: {0: openai_text("child text")},
        }
    )

    async def deltas(agent: Agent) -> list[str]:
        return [
            event.text
            async for event in agent.stream("Hi", run_id=ROOT_ID)
            if isinstance(event, TextDelta)
        ]

    with FakeProvider((), reply_to=script) as fake:
        root = parent_agent(fake, store, child_agent(fake))
        texts = asyncio.run(deltas(root))
        child_requests = requests_of(fake, CHILD_INSTRUCTIONS)

    assert "".join(texts) == "Root says hi."
    assert [json.loads(request.body).get("stream") for request in child_requests] == [
        None
    ]


def test_as_tool_child_runs_linked_and_feeds_the_parent() -> None:
    store = InMemoryStore()
    counted = Counted()
    script = reply_by_instructions(
        {
            PARENT_INSTRUCTIONS: {
                0: openai_tool_calls(ask_child("What is 2 + 3?")),
                1: openai_text("The child says 5."),
            },
            CHILD_INSTRUCTIONS: {
                0: openai_tool_calls(ADD_CALL),
                1: openai_text("5"),
            },
        }
    )

    with FakeProvider((), reply_to=script) as fake:
        helper = Agent(
            "child",
            MODEL,
            CHILD_INSTRUCTIONS,
            [tool(counted.add)],
            providers=fake_providers(fake),
        )
        root = Agent(
            "parent",
            MODEL,
            PARENT_INSTRUCTIONS,
            [helper.as_tool(description="Ask the child")],
            store=store,
            providers=fake_providers(fake),
            permissions=ALLOW_CHILD,
        )
        result = asyncio.run(root.run("Add 2 and 3", run_id=ROOT_ID))
        parent_requests = [
            request
            for request in fake.requests
            if instructions_of(request) == PARENT_INSTRUCTIONS
        ]

    [started] = of_type(journal(store, ROOT_ID), "child_started")
    [child] = result.children
    assert (result.status, result.output) == ("completed", "The child says 5.")
    assert (child.run_id, child.effect, child.agent, child.mode, child.status) == (
        started["run_id"],
        started["effect"],
        "child",
        "tool",
        "completed",
    )
    assert loaded_journal(store, child.run_id).parent == Parent(ROOT_ID, child.effect)
    assert counted.calls == 1
    assert last_message(parent_requests[1]) == {
        "role": "tool",
        "tool_call_id": "call_child",
        "content": "5",
    }
