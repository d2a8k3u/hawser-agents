import asyncio
import json
import logging
from collections.abc import Callable, Coroutine
from contextlib import aclosing
from pathlib import Path
from typing import Any, cast

import pytest
from agent_harness import ONE_TOOL_TASK, journal, of_type
from crash_child import USER_INPUT, build_agent, executed_keys, recorded_tools
from fake_mcp import (
    DROP_ONCE,
    HANG,
    TOOLS_CALL,
    FakeMcpHttp,
    Script,
    requests_of,
    text_tool,
)
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)
from opentelemetry.trace import Tracer
from test_mcp import CALL_ID, SEARCH_THEN_DONE, SERVER, mcp_agent, until
from test_mcp_retry import (
    ARGUMENTS,
    ECHOED_ARGUMENTS,
    TENANT,
    UNAVAILABLE,
    events_logged,
    on_servers,
    retries_logged,
    retry_logged,
    route_to,
)
from test_tree_kill import TreeWriteRecorder
from tracing_harness import captured_logs, log_text, recording_tracer

from hawser_agents import (
    Agent,
    CoreDefect,
    InMemoryStore,
    McpHttp,
    McpToolSettings,
    RunResult,
    ToolContext,
    Workflow,
    tool,
    tool_step,
)
from hawser_agents.mcp import McpOutcome, McpServers
from hawser_agents.run.effects import tool_call
from hawser_agents.stores.contract import DEFAULT_TENANT
from hawser_agents.tools import Tool

INTERRUPTED = (
    "Tool call interrupted: the run stopped before its result was recorded. "
    "This tool runs at most once, so it was not run again and may or may not "
    "have taken effect."
)
TOOL_INTERRUPTED = "tool_interrupted"
DONE_TEXT = "Done."
ARGUMENT_CANARY = "canary-account-41d8"
PAY_CALL_ID = "call_pay"
NOTE_CALL_ID = "call_note"
PAY_CALL = (PAY_CALL_ID, "pay", {"account": ARGUMENT_CANARY})
NOTE_CALL = (NOTE_CALL_ID, "note", {"account": ARGUMENT_CANARY})
PAY_THEN_DONE = reply_by_tool_results(
    {0: openai_tool_calls(PAY_CALL), 1: openai_text(DONE_TEXT)}
)
PAY_AND_NOTE_THEN_DONE = reply_by_tool_results(
    {0: openai_tool_calls(PAY_CALL, NOTE_CALL), 2: openai_text(DONE_TEXT)}
)
SEARCH_AT_MOST_ONCE = {"search": McpToolSettings(at_most_once=True)}
APPROVED = McpToolSettings(requires_approval=True)
APPROVED_AT_MOST_ONCE = McpToolSettings(requires_approval=True, at_most_once=True)
APPROVED_IDEMPOTENT = McpToolSettings(requires_approval=True, idempotent=True)


def account_tool(
    name: str, keys: list[str], *, at_most_once: bool, hangs: bool = False
) -> Tool:
    @tool(name=name, at_most_once=at_most_once)
    async def act(account: str, context: ToolContext) -> str:
        keys.append(context.idempotency_key)
        if hangs:
            await asyncio.Event().wait()
        return f"{name} done"

    return act


async def crash_once(
    running: Coroutine[Any, Any, RunResult], reached: Callable[[], bool]
) -> None:
    crashing = asyncio.create_task(running)
    await until(reached)
    crashing.cancel()
    await asyncio.gather(crashing, return_exceptions=True)


def tool_results(request: RecordedRequest) -> dict[str, str]:
    messages: list[dict[str, str]] = json.loads(request.body)["messages"]
    return {
        message["tool_call_id"]: message["content"]
        for message in messages
        if message["role"] == "tool"
    }


def crash_and_resume(
    store: InMemoryStore,
    fake: FakeProvider,
    run_id: str,
    crashing: list[Tool],
    resuming: list[Tool],
    reached: Callable[[], bool],
    resuming_tracer: Tracer | None = None,
) -> RunResult:
    async def scenario() -> RunResult:
        await crash_once(
            build_agent(store, fake.url, crashing).run(USER_INPUT, run_id=run_id),
            reached,
        )
        return await build_agent(
            store, fake.url, resuming, tracer=resuming_tracer
        ).resume(run_id)

    return asyncio.run(scenario())


def test_crashed_call_is_reported_interrupted_and_never_rerun(run_id: str) -> None:
    keys: list[str] = []
    tracer, exporter = recording_tracer()

    with (
        FakeProvider((), reply_to=PAY_THEN_DONE) as fake,
        captured_logs() as records,
    ):
        resumed = crash_and_resume(
            InMemoryStore(),
            fake,
            run_id,
            [account_tool("pay", keys, at_most_once=True, hangs=True)],
            [account_tool("pay", keys, at_most_once=True)],
            lambda: len(keys) == 1,
            tracer,
        )

    span_names = [span.name for span in exporter.get_finished_spans()]
    assert span_names
    assert not [name for name in span_names if name.startswith("execute_tool")]
    assert len(keys) == 1
    assert INTERRUPTED in tool_results(fake.requests[-1])[PAY_CALL_ID]
    assert (resumed.status, resumed.output) == ("completed", DONE_TEXT)
    assert events_logged(records, TOOL_INTERRUPTED) == [
        {
            "event": TOOL_INTERRUPTED,
            "run_id": run_id,
            "call_id": PAY_CALL_ID,
            "tool": "pay",
        }
    ]
    assert [
        record.levelno
        for record in records
        if record.__dict__["event"] == TOOL_INTERRUPTED
    ] == [logging.WARNING]
    assert not [record for record in records if ARGUMENT_CANARY in log_text(record)]


def test_every_journal_prefix_invokes_at_most_once(run_id: str, tmp_path: Path) -> None:
    async def scenario(provider_url: str) -> dict[str, list[int]]:
        finished_store = InMemoryStore()
        await build_agent(
            finished_store,
            provider_url,
            recorded_tools(tmp_path / "finished", at_most_once=True),
        ).run(USER_INPUT, run_id=run_id)
        finished = await finished_store.load(DEFAULT_TENANT, run_id)
        assert finished is not None
        invocations: dict[str, list[int]] = {}
        for length in range(1, len(finished.entries) + 1):
            store = InMemoryStore()
            await store.create(
                DEFAULT_TENANT,
                run_id,
                finished.entries[:length],
                finished.journal_version,
                closes=False,
                parent=None,
            )
            executions = tmp_path / f"prefix-{length}"
            resumed = await build_agent(
                store, provider_url, recorded_tools(executions, at_most_once=True)
            ).resume(run_id)
            assert resumed.status == "completed", f"prefix {length}"
            last_type = json.loads(finished.entries[length - 1])["type"]
            invocations.setdefault(last_type, []).append(len(executed_keys(executions)))
        return invocations

    with FakeProvider((), reply_to=ONE_TOOL_TASK) as fake:
        invocations = asyncio.run(scenario(fake.url))

    assert invocations == {
        "run_started": [1],
        "model_called": [1, 0],
        "model_responded": [1, 0],
        "tool_called": [0],
        "tool_returned": [0],
        "run_completed": [0],
    }


def test_parallel_default_tool_still_reruns(run_id: str) -> None:
    paid: list[str] = []
    noted: list[str] = []

    with FakeProvider((), reply_to=PAY_AND_NOTE_THEN_DONE) as fake:
        resumed = crash_and_resume(
            InMemoryStore(),
            fake,
            run_id,
            [
                account_tool("pay", paid, at_most_once=True, hangs=True),
                account_tool("note", noted, at_most_once=False, hangs=True),
            ],
            [
                account_tool("pay", paid, at_most_once=True),
                account_tool("note", noted, at_most_once=False),
            ],
            lambda: len(paid) == len(noted) == 1,
        )

    assert resumed.status == "completed"
    assert len(paid) == 1
    assert len(noted) == 2
    assert len(set(noted)) == 1
    results = tool_results(fake.requests[-1])
    assert INTERRUPTED in results[PAY_CALL_ID]
    assert results[NOTE_CALL_ID] == "note done"


def test_live_run_equals_a_default_run_in_store_writes(run_id: str) -> None:
    def live_run(at_most_once: bool) -> tuple[TreeWriteRecorder, list[str]]:
        store = TreeWriteRecorder()
        keys: list[str] = []
        with FakeProvider((), reply_to=PAY_THEN_DONE) as fake:
            agent = build_agent(
                store, fake.url, [account_tool("pay", keys, at_most_once=at_most_once)]
            )
            asyncio.run(agent.run(USER_INPUT, run_id=run_id))
        return store, keys

    default_store, _ = live_run(at_most_once=False)
    store, keys = live_run(at_most_once=True)

    assert store.writes == default_store.writes
    assert len(keys) == 1


def test_resume_appends_once_per_interrupted_call(run_id: str) -> None:
    store = TreeWriteRecorder()
    keys: list[str] = []

    with FakeProvider((), reply_to=PAY_AND_NOTE_THEN_DONE) as fake:
        crash_and_resume(
            store,
            fake,
            run_id,
            [
                account_tool("pay", keys, at_most_once=True, hangs=True),
                account_tool("note", keys, at_most_once=True, hangs=True),
            ],
            [
                account_tool("pay", keys, at_most_once=True),
                account_tool("note", keys, at_most_once=True),
            ],
            lambda: len(keys) == 2,
        )

    appended = [write.types for write in store.writes]
    interrupted_at = appended.index(("tool_returned",))
    assert appended[interrupted_at:] == [
        ("tool_returned",),
        ("tool_returned", "model_called"),
        ("model_responded", "run_completed"),
    ]
    assert len(keys) == 2


def test_interrupted_workflow_tool_step_fails_the_step(run_id: str) -> None:
    store = InMemoryStore()
    keys: list[str] = []

    def payment_flow(hangs: bool) -> Workflow:
        pay = account_tool("pay", keys, at_most_once=True, hangs=hangs)
        return Workflow("flow", [tool_step("pay", pay, input="/input")], store=store)

    async def scenario() -> RunResult:
        await crash_once(
            payment_flow(hangs=True).run({"account": "a-1"}, run_id=run_id),
            lambda: len(keys) == 1,
        )
        return await payment_flow(hangs=False).resume(run_id)

    resumed = asyncio.run(scenario())

    assert (resumed.status, resumed.reason) == ("stopped", "step_failed")
    assert len(keys) == 1


def test_mcp_at_most_once_call_is_never_resent_on_resume(run_id: str) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")], faults={"search": HANG})

    with (
        FakeMcpHttp(script) as server,
        FakeProvider((), reply_to=SEARCH_THEN_DONE) as provider,
    ):

        def search_calls() -> int:
            return len(requests_of(server.records, TOOLS_CALL))

        async def scenario() -> RunResult:
            docs = McpHttp(SERVER, server.url, tools=SEARCH_AT_MOST_ONCE)
            crashing = mcp_agent(provider, [docs], store)
            await crash_once(
                crashing.run(USER_INPUT, run_id=run_id),
                lambda: search_calls() == 1,
            )
            await crashing.aclose()
            script.faults.clear()
            resuming = mcp_agent(provider, [docs], store)
            try:
                return await resuming.resume(run_id)
            finally:
                await resuming.aclose()

        resumed = asyncio.run(scenario())
        calls = search_calls()

    assert calls == 1
    assert INTERRUPTED in tool_results(provider.requests[-1])["call_search"]
    assert (resumed.status, resumed.output) == ("completed", DONE_TEXT)


def test_mcp_at_most_once_call_cut_after_the_request_is_not_resent() -> None:
    script = Script(tools=[text_tool("search")], faults={"search": DROP_ONCE})

    async def listed_call(servers: McpServers) -> McpOutcome:
        await servers.tool_docs({})
        return await servers.call(route_to("search"), ARGUMENTS, TENANT, {})

    with FakeMcpHttp(script) as server:
        outcome = on_servers(
            McpHttp(SERVER, server.url, tools=SEARCH_AT_MOST_ONCE), listed_call
        )
        calls = requests_of(server.records, TOOLS_CALL)

    assert outcome == UNAVAILABLE
    assert len(calls) == 1


def test_mcp_at_most_once_call_that_was_never_sent_is_retried() -> None:
    script = Script(tools=[text_tool("search")])
    stopped = FakeMcpHttp(script)

    with captured_logs() as records:

        async def call_across_restart(servers: McpServers) -> tuple[McpOutcome, int]:
            with stopped:
                await servers.tool_docs({})
            calling = asyncio.ensure_future(
                servers.call(route_to("search"), ARGUMENTS, TENANT, {})
            )
            await until(lambda: retries_logged(records))
            with FakeMcpHttp(script, port=stopped.port) as restarted:
                outcome = await calling
                return outcome, len(requests_of(restarted.records, TOOLS_CALL))

        outcome, calls = on_servers(
            McpHttp(SERVER, stopped.url, tools=SEARCH_AT_MOST_ONCE),
            call_across_restart,
        )

    assert (outcome, calls) == (ECHOED_ARGUMENTS, 1)
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search")
    ]


def search_agent(
    provider: FakeProvider, url: str, store: InMemoryStore, setting: McpToolSettings
) -> Agent:
    return mcp_agent(provider, [McpHttp(SERVER, url, tools={"search": setting})], store)


async def suspend(agent: Agent, run_id: str) -> None:
    suspended = await agent.run(USER_INPUT, run_id=run_id)
    assert suspended.status == "suspended"


def cut_after_change_to_idempotent(
    started_with: McpToolSettings, run_id: str
) -> tuple[RunResult, str, int]:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")], faults={"search": DROP_ONCE})

    with (
        FakeMcpHttp(script) as server,
        FakeProvider((), reply_to=SEARCH_THEN_DONE) as provider,
    ):

        async def scenario() -> RunResult:
            async with aclosing(
                search_agent(provider, server.url, store, started_with)
            ) as starting:
                await suspend(starting, run_id)
            async with aclosing(
                search_agent(provider, server.url, store, APPROVED_IDEMPOTENT)
            ) as resuming:
                return await resuming.approve(run_id, CALL_ID)

        approved = asyncio.run(scenario())
        calls = len(requests_of(server.records, TOOLS_CALL))

    return approved, tool_results(provider.requests[-1])[CALL_ID], calls


def test_changed_to_idempotent_cut_after_the_request_is_not_resent(
    run_id: str,
) -> None:
    approved, result, calls = cut_after_change_to_idempotent(
        APPROVED_AT_MOST_ONCE, run_id
    )

    assert calls == 1
    assert UNAVAILABLE.message in result
    assert (approved.status, approved.output) == ("completed", DONE_TEXT)


def test_started_without_at_most_once_resumed_idempotent_is_resent(
    run_id: str,
) -> None:
    approved, result, calls = cut_after_change_to_idempotent(APPROVED, run_id)

    assert (calls, result) == (2, ECHOED_ARGUMENTS.value)
    assert (approved.status, approved.output) == ("completed", DONE_TEXT)


def test_changed_to_idempotent_never_sent_is_retried(run_id: str) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")])
    stopped = FakeMcpHttp(script)

    with (
        FakeProvider((), reply_to=SEARCH_THEN_DONE) as provider,
        captured_logs() as records,
    ):

        async def approve_across_restart() -> tuple[RunResult, int]:
            starting = search_agent(provider, stopped.url, store, APPROVED_AT_MOST_ONCE)
            resuming = search_agent(provider, stopped.url, store, APPROVED_IDEMPOTENT)
            async with aclosing(starting), aclosing(resuming):
                with stopped:
                    await suspend(starting, run_id)
                    await suspend(resuming, f"{run_id}-holds-the-listing")
                approving = asyncio.ensure_future(resuming.approve(run_id, CALL_ID))
                await until(lambda: retries_logged(records))
                with FakeMcpHttp(script, port=stopped.port) as restarted:
                    approved = await approving
                    return approved, len(requests_of(restarted.records, TOOLS_CALL))

        approved, calls = asyncio.run(approve_across_restart())

    assert (approved.status, calls) == ("completed", 1)
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search")
    ]


def mcp_effect(**members: object) -> dict[str, object]:
    return {
        "seq": 3,
        "call_id": CALL_ID,
        "tool": "docs__search",
        "arguments": ARGUMENTS,
        "key": "acme/r1/3",
        "mcp": {"server": SERVER, "tool": "search", "headers": {}, **members},
    }


@pytest.mark.parametrize("member", ["yes", 1])
def test_route_member_is_validated(member: object) -> None:
    with pytest.raises(
        CoreDefect, match=r"effect\.mcp\.at_most_once must be a boolean$"
    ):
        tool_call(mcp_effect(at_most_once=member))


def test_route_without_the_member_is_not_at_most_once() -> None:
    route = tool_call(mcp_effect()).mcp

    assert route is not None
    assert route.at_most_once is False


@pytest.mark.parametrize("setting", ["yes", 1])
def test_setting_is_validated(setting: object) -> None:
    not_a_bool = cast(bool, setting)

    with pytest.raises(TypeError, match="^at_most_once must be a bool$"):
        tool(at_most_once=not_a_bool)
    with pytest.raises(TypeError, match="^at_most_once must be a bool$"):
        McpToolSettings(at_most_once=not_a_bool)


def test_mcp_setting_excludes_idempotent() -> None:
    with pytest.raises(
        ValueError, match="^at_most_once and idempotent exclude each other$"
    ):
        McpToolSettings(idempotent=True, at_most_once=True)


def test_member_is_written_only_when_set(run_id: str) -> None:
    store = InMemoryStore()
    pay = account_tool("pay", [], at_most_once=True)
    note = account_tool("note", [], at_most_once=False)
    script = Script(tools=[text_tool("search"), text_tool("fetch")])
    account = {"account": "a-1"}

    async def scenario(provider: FakeProvider, docs: McpHttp) -> None:
        agent = mcp_agent(provider, [docs], store, tools=[pay, note])
        flow = Workflow(
            "flow",
            [
                tool_step("pay", pay, input="/input"),
                tool_step("note", note, input="/input"),
            ],
            store=store,
        )
        try:
            await agent.run(USER_INPUT, run_id=run_id)
            await flow.run(account, run_id=f"{run_id}-flow")
        finally:
            await agent.aclose()

    with (
        FakeMcpHttp(script) as server,
        FakeProvider([openai_text(DONE_TEXT)]) as provider,
    ):
        docs = McpHttp(SERVER, server.url, tools=SEARCH_AT_MOST_ONCE)
        asyncio.run(scenario(provider, docs))

    [agent_started] = of_type(journal(store, run_id), "run_started")
    [flow_started] = of_type(journal(store, f"{run_id}-flow"), "run_started")
    code_and_mcp_docs = agent_started["agent"]["tools"]
    workflow_docs = flow_started["tools"]
    assert [
        [doc.get("at_most_once", "absent") for doc in docs]
        for docs in (code_and_mcp_docs, workflow_docs)
    ] == [[True, "absent", True, "absent"], [True, "absent"]]


@pytest.mark.parametrize(
    ("journaled", "resuming", "invocations"),
    [(False, True, 2), (True, False, 1)],
    ids=["set_after_start", "unset_after_start"],
)
def test_journaled_setting_decides_at_resume(
    journaled: bool, resuming: bool, invocations: int, run_id: str
) -> None:
    keys: list[str] = []

    with FakeProvider((), reply_to=PAY_THEN_DONE) as fake:
        resumed = crash_and_resume(
            InMemoryStore(),
            fake,
            run_id,
            [account_tool("pay", keys, at_most_once=journaled, hangs=True)],
            [account_tool("pay", keys, at_most_once=resuming)],
            lambda: len(keys) == 1,
        )

    assert resumed.status == "completed"
    assert len(keys) == invocations
