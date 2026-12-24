import asyncio
import gc
import json
import logging
import os
import socket
import sys
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, TypeVar, cast

import pytest
from agent_harness import fake_providers, journal, of_type
from fake_mcp import FakeMcpHttp, Message, Record, Script, text_tool
from fake_provider import (
    FakeProvider,
    RecordedRequest,
    Reply,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
    tool_results_in,
)
from loopback_proxy import clear_proxy_env, loopback_proxy
from tracing_harness import captured_logs, log_text, recording_tracer, span_text

from hawser_agents import (
    Agent,
    AgentMismatch,
    InMemoryStore,
    McpHttp,
    McpLegacyServer,
    McpServerUnavailable,
    McpStdio,
    McpToolSettings,
    Permissions,
    Rule,
    RunResult,
    StartError,
)
from hawser_agents.mcp import McpFailure, McpOutput, McpRoute, McpServers
from hawser_agents.mcp.fair_queue import ServerQueue
from hawser_agents.mcp.results import tool_outcome
from hawser_agents.mcp.stdio_transport import (
    OVERSIZED_LINE,
    OversizedLine,
    lines_within,
    next_backoff_s,
)
from hawser_agents.stores.contract import DEFAULT_TENANT

Outcome = TypeVar("Outcome")
FAKE_MCP = Path(__file__).with_name("fake_mcp.py")
RUN_ID = "mcp-run"
MODEL = "gpt-5.5"
SERVER = "docs"
SEARCH = "docs__search"
CALL_ID = "call_search"
TRANSPORTS = ("stdio", "http", "http-sse")
ALLOW_DOCS = Permissions(allow=(Rule("docs/*"),))
DESCRIPTION_CANARY = "canary-description-71c3"
BEARER_ENV = "DOCS_MCP_TOKEN"
BEARER_CANARY = "canary-bearer-9c41e7"
OBSERVATION_TIMEOUT_S = 5
OBSERVATION_POLL_S = 0.01
SEARCH_THEN_DONE = reply_by_tool_results(
    {
        0: openai_tool_calls((CALL_ID, SEARCH, {"q": "oslo"})),
        1: openai_text("Done."),
    }
)


@dataclass(frozen=True)
class Fake:
    server: McpHttp | McpStdio
    records: Callable[[], list[Record]]
    relist: Callable[[list[Message]], None]

    def calls(self) -> list[Record]:
        return [
            record for record in self.records() if record.get("method") == "tools/call"
        ]


def read_log(log_path: Path) -> list[Record]:
    if not log_path.exists():
        return []
    return [json.loads(line) for line in log_path.read_text().splitlines()]


@contextmanager
def fake_server(
    transport: str,
    directory: Path,
    script: Script,
    name: str = SERVER,
    **settings: Any,
) -> Iterator[Fake]:
    if transport == "stdio":
        script_path = directory / f"{name}-script.json"
        log_path = directory / f"{name}-log.jsonl"

        def write_script(tools: list[Message]) -> None:
            script_path.write_text(json.dumps(asdict(replace(script, tools=tools))))

        write_script(script.tools)
        command = (str(FAKE_MCP), str(script_path), str(log_path))
        server = McpStdio(name, sys.executable, command, **settings)
        yield Fake(server, lambda: read_log(log_path), write_script)
        return
    with FakeMcpHttp(replace(script, sse=transport == "http-sse")) as http:

        def replace_tools(tools: list[Message]) -> None:
            http.script.tools = tools

        yield Fake(
            McpHttp(name, http.url, **settings),
            lambda: list(http.records),
            replace_tools,
        )


def mcp_agent(
    provider: FakeProvider,
    servers: Sequence[McpHttp | McpStdio],
    store: InMemoryStore | None = None,
    permissions: Permissions | None = ALLOW_DOCS,
    **options: Any,
) -> Agent:
    return Agent(
        "assistant",
        MODEL,
        store=store if store is not None else InMemoryStore(),
        providers=fake_providers(provider),
        mcp=servers,
        permissions=permissions,
        **options,
    )


def run(agent: Agent, work: Callable[[Agent], Awaitable[Outcome]]) -> Outcome:
    async def scenario() -> Outcome:
        try:
            return await work(agent)
        finally:
            await agent.aclose()

    return asyncio.run(scenario())


def started(agent: Agent) -> Awaitable[RunResult]:
    return agent.run("Find it.", run_id=RUN_ID)


def offered_tool_names(provider: FakeProvider) -> list[str]:
    body = json.loads(provider.requests[0].body)
    return [declared["function"]["name"] for declared in body.get("tools", [])]


@pytest.mark.parametrize("transport", TRANSPORTS)
def test_list_expose_call_journal(transport: str, tmp_path: Path) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search"), text_tool("fetch")], page_size=1)

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        result = run(mcp_agent(provider, [fake.server], store), started)
        calls = fake.calls()

    assert offered_tool_names(provider) == [SEARCH, "docs__fetch"]
    assert [call["params"] for call in calls] == [
        {"name": "search", "arguments": {"q": "oslo"}}
    ]
    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned["output"] == '{"q": "oslo"}'
    assert (result.status, result.output) == ("completed", "Done.")


def test_dropped_tool_warning(tmp_path: Path) -> None:
    invalid: Message = {"name": "broken", "inputSchema": {"type": "array"}}
    tool_name_max_chars = 128
    overlong_name = "n" * (tool_name_max_chars + 1)
    script = Script(tools=[invalid, text_tool(overlong_name), text_tool("search")])

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        captured_logs() as records,
    ):
        run(mcp_agent(provider, [fake.server]), started)

    assert offered_tool_names(provider) == [SEARCH]
    dropped = [r for r in records if r.__dict__["event"] == "mcp_tool_dropped"]
    assert {(r.levelno, r.__dict__["server"]) for r in dropped} == {
        (logging.WARNING, SERVER)
    }
    problems = {r.__dict__["tool"]: r.__dict__["problem"] for r in dropped}
    assert problems.keys() == {"broken", overlong_name[:tool_name_max_chars]}
    assert "inputSchema" in problems["broken"]


def test_headers_byte_equal_core_effect(tmp_path: Path) -> None:
    annotated: Message = {
        "name": "files.search",
        "inputSchema": {
            "type": "object",
            "properties": {
                "region": {"type": "string", "x-mcp-header": "Region"},
                "q": {"type": "string"},
            },
        },
    }
    arguments = {"region": "eu\r\n", "q": "oslo"}
    replies = [
        openai_tool_calls((CALL_ID, "docs__files_search", arguments)),
        openai_text("Done."),
    ]

    with (
        fake_server("http", tmp_path, Script(tools=[annotated])) as fake,
        FakeProvider(replies) as provider,
    ):
        run(mcp_agent(provider, [fake.server]), started)
        [call] = fake.calls()

    headers = call["headers"]
    assert isinstance(headers, dict)
    assert {
        name: value for name, value in headers.items() if name.startswith("mcp-")
    } == {
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": "tools/call",
        "mcp-name": "files.search",
        "mcp-param-region": "=?base64?ZXUNCg==?=",
    }


def ungranted_call(directory: Path, listed: Message) -> tuple[Fake, FakeProvider]:
    with (
        fake_server("http", directory, Script(tools=[listed])) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        result = run(mcp_agent(provider, [fake.server], permissions=None), started)
        records = fake.records()

    assert result.status == "completed"
    return replace(fake, records=lambda: records), provider


def test_ungranted_zero_requests(tmp_path: Path) -> None:
    fake, provider = ungranted_call(tmp_path, text_tool("search", DESCRIPTION_CANARY))

    assert [record["method"] for record in fake.records()] == ["tools/list"]
    assert all(
        DESCRIPTION_CANARY.encode() not in request.body for request in provider.requests
    )


def test_read_only_hint_never_grants(tmp_path: Path) -> None:
    read_only = {**text_tool("search"), "annotations": {"readOnlyHint": True}}

    fake, _ = ungranted_call(tmp_path, read_only)

    assert fake.calls() == []


def test_requires_approval_pauses_first(tmp_path: Path) -> None:
    store = InMemoryStore()
    settings = {"search": McpToolSettings(requires_approval=True)}

    with (
        fake_server(
            "http", tmp_path, Script(tools=[text_tool("search")]), tools=settings
        ) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):

        async def suspend_then_approve(
            agent: Agent,
        ) -> tuple[RunResult, int, RunResult]:
            suspended = await started(agent)
            calls_while_suspended = len(fake.calls())
            return (
                suspended,
                calls_while_suspended,
                await agent.approve(RUN_ID, CALL_ID),
            )

        suspended, calls_while_suspended, approved = run(
            mcp_agent(provider, [fake.server], store), suspend_then_approve
        )
        calls_after_approval = len(fake.calls())

    assert suspended.status == "suspended"
    assert [pending.call_id for pending in suspended.pending_approvals] == [CALL_ID]
    assert (calls_while_suspended, calls_after_approval) == (0, 1)
    assert approved.status == "completed"


UNLISTED_TOOL_SETTINGS = {
    "search": McpToolSettings(requires_approval=True),
    "fetch": McpToolSettings(redact=("/q",)),
}
UNLISTED_TOOL_KEY = "mcp.docs.tools.fetch: the server lists no such tool"


def test_tools_key_naming_no_listed_tool_fails_start(tmp_path: Path) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("Search")])

    with (
        fake_server("http", tmp_path, script, tools=UNLISTED_TOOL_SETTINGS) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        with pytest.raises(StartError) as raised:
            run(mcp_agent(provider, [fake.server], store), started)
        calls = fake.calls()

    assert type(raised.value) is StartError
    assert str(raised.value) == UNLISTED_TOOL_KEY
    assert calls == []
    assert provider.requests == []
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_unlisted_tools_key_is_named_by_code_point(tmp_path: Path) -> None:
    tools = {
        "\U00010000y": McpToolSettings(requires_approval=True),
        "x": McpToolSettings(requires_approval=True),
    }
    script = Script(tools=[text_tool("Search")])

    with (
        fake_server("http", tmp_path, script, tools=tools) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(StartError) as raised,
    ):
        run(mcp_agent(provider, [fake.server]), started)

    assert str(raised.value) == "mcp.docs.tools.x: the server lists no such tool"


def test_unknown_tools_key_fails_on_cached_listing(tmp_path: Path) -> None:
    script = Script(tools=[text_tool("Search")], ttl_ms=60_000)

    async def two_starts(agent: Agent) -> list[str]:
        failures: list[str] = []
        for run_id in ("first-run", "second-run"):
            with pytest.raises(StartError) as raised:
                await agent.run("Find it.", run_id=run_id)
            failures.append(str(raised.value))
        return failures

    with (
        fake_server("http", tmp_path, script, tools=UNLISTED_TOOL_SETTINGS) as fake,
        FakeProvider([openai_text("Hello.")], cycle=True) as provider,
    ):
        failures = run(mcp_agent(provider, [fake.server]), two_starts)
        methods = [record["method"] for record in fake.records()]

    assert failures == [UNLISTED_TOOL_KEY] * 2
    assert methods == ["tools/list"]


def test_tools_key_for_dropped_tool_starts(tmp_path: Path) -> None:
    invalid: Message = {"name": "broken", "inputSchema": {"type": "array"}}
    settings = {"broken": McpToolSettings(requires_approval=True)}
    script = Script(tools=[invalid, text_tool("search")])

    with (
        fake_server("http", tmp_path, script, tools=settings) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        captured_logs() as records,
    ):
        result = run(mcp_agent(provider, [fake.server]), started)

    dropped = [r for r in records if r.__dict__["event"] == "mcp_tool_dropped"]
    assert [(r.levelno, r.__dict__["tool"]) for r in dropped] == [
        (logging.WARNING, "broken")
    ]
    assert result.status == "completed"


def text_block(text: object) -> Message:
    return {"type": "text", "text": text}


RESULT_INVALID = McpFailure("MCP result invalid")
ERROR_TEXT_MAX_BYTES = 1024
TOOL_OUTCOMES: dict[str, tuple[Message, McpOutput | McpFailure]] = {
    "structured_content_wins": (
        {"content": [text_block("summary")], "structuredContent": {"hits": 2}},
        McpOutput({"hits": 2}),
    ),
    "text_blocks_joined": (
        {"resultType": "complete", "content": [text_block("a"), text_block("b")]},
        McpOutput("a\nb"),
    ),
    "other_block_placeholder": (
        {"content": [text_block("a"), {"type": "image", "data": "aGk="}]},
        McpOutput("a\n[unsupported content: image]"),
    ),
    "is_error": (
        {"content": [text_block("boom")], "isError": True},
        McpFailure("boom"),
    ),
    "error_text_cut_on_character_boundary": (
        {
            "content": [text_block("a" + "é" * (ERROR_TEXT_MAX_BYTES // 2))],
            "isError": True,
        },
        McpFailure("a" + "é" * (ERROR_TEXT_MAX_BYTES // 2 - 1)),
    ),
    "input_required": (
        {"resultType": "input_required", "inputRequests": {}},
        RESULT_INVALID,
    ),
    "text_not_a_string": ({"content": [text_block(7)]}, RESULT_INVALID),
    "block_without_type": ({"content": [{"text": "a"}]}, RESULT_INVALID),
}


@pytest.mark.parametrize(
    ("result", "outcome"), TOOL_OUTCOMES.values(), ids=TOOL_OUTCOMES.keys()
)
def test_tool_result_mapping(result: Message, outcome: McpOutput | McpFailure) -> None:
    assert tool_outcome(result) == outcome


FAULT_RUN_ID = "mcp-fault-run"
HEALTHY_RUN_ID = "mcp-healthy-run"
HEALTHY_INPUT = "Fetch it."
SERVER_UNAVAILABLE = "MCP server unavailable"
TIMED_OUT = "Tool timed out"
FAKE_CHILD_EXIT_CODE = 3
FAULTS = {
    "http_drop_mid_call": ("http", "drop", SERVER_UNAVAILABLE),
    "stdio_child_exit": ("stdio", "exit", SERVER_UNAVAILABLE),
    "http_timeout": ("http", "hang", TIMED_OUT),
    "stdio_timeout": ("stdio", "hang", TIMED_OUT),
    "http_malformed_result": ("http", "malformed", "MCP result invalid"),
    "http_non_finite_number": ("http", "non_finite", "MCP result invalid"),
    "http_result_over_1_mib": ("http", "oversize", "MCP result invalid"),
    "sse_result_over_1_mib": ("http-sse", "oversize", "MCP result invalid"),
    "stdio_result_over_1_mib": ("stdio", "oversize", "MCP result invalid"),
    "stdio_line_over_2_mib": ("stdio", "oversize_line", "MCP result invalid"),
    "http_invalid_params_for_listed_tool": (
        "http",
        "invalid_arguments",
        "MCP error -32602: Invalid params",
    ),
    "http_lone_surrogate_text": ("http", "lone_surrogate_text", "MCP result invalid"),
    "stdio_lone_surrogate_text": (
        "stdio",
        "lone_surrogate_text",
        "MCP result invalid",
    ),
    "http_lone_surrogate_error_text": (
        "http",
        "lone_surrogate_error_text",
        "MCP result invalid",
    ),
    "http_lone_surrogate_key": ("http", "lone_surrogate_key", "MCP result invalid"),
}


def faulty_search_then_healthy_fetch(request: RecordedRequest) -> Reply:
    if tool_results_in(request):
        return openai_text("Done.")
    messages = json.loads(request.body)["messages"]
    healthy = any(message.get("content") == HEALTHY_INPUT for message in messages)
    tool_name = "docs__fetch" if healthy else SEARCH
    return openai_tool_calls((CALL_ID, tool_name, {"q": "oslo"}))


@pytest.mark.parametrize(
    ("transport", "fault", "message"), FAULTS.values(), ids=FAULTS.keys()
)
def test_faults_become_error_results(
    transport: str, fault: str, message: str, tmp_path: Path
) -> None:
    store = InMemoryStore()
    script = Script(
        tools=[text_tool("search"), text_tool("fetch")], faults={"search": fault}
    )

    async def fault_then_healthy(agent: Agent) -> tuple[RunResult, RunResult]:
        faulted = await agent.run("Find it.", run_id=FAULT_RUN_ID)
        return faulted, await agent.run(HEALTHY_INPUT, run_id=HEALTHY_RUN_ID)

    with (
        fake_server(transport, tmp_path, script, call_timeout_s=1) as fake,
        FakeProvider([], reply_to=faulty_search_then_healthy_fetch) as provider,
        captured_logs() as records,
    ):
        faulted, healthy = run(
            mcp_agent(provider, [fake.server], store), fault_then_healthy
        )
        starts = [r for r in fake.records() if r.get("event") == "started"]

    [fault_returned] = of_type(journal(store, FAULT_RUN_ID), "tool_returned")
    assert fault_returned["error"] == {"message": message}
    assert "output" not in fault_returned
    [healthy_returned] = of_type(journal(store, HEALTHY_RUN_ID), "tool_returned")
    assert healthy_returned["output"] == '{"q": "oslo"}'
    assert (faulted.status, healthy.status) == ("completed", "completed")
    restarts = [
        (r.levelno, r.__dict__["server"], r.__dict__["exit_code"])
        for r in records
        if r.__dict__["event"] == "mcp_server_restarted"
    ]
    if fault == "exit":
        assert restarts == [(logging.WARNING, SERVER, FAKE_CHILD_EXIT_CODE)]
        assert len({start["pid"] for start in starts}) == 2
    else:
        assert restarts == []


@pytest.mark.parametrize("transport", ["http", "http-sse"])
def test_content_encoded_reply_is_rejected_without_inflating(
    transport: str, tmp_path: Path
) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")], faults={"search": "compressed"})

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        result = run(mcp_agent(provider, [fake.server], store), started)
        offered_codings = {
            cast(dict[str, str], record["headers"]).get("accept-encoding")
            for record in fake.records()
        }

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned.get("error") == {"message": "MCP result invalid"}
    assert "output" not in returned
    assert result.status == "completed"
    assert offered_codings == {"identity"}


async def until(seen: Callable[[], object]) -> None:
    async with asyncio.timeout(OBSERVATION_TIMEOUT_S):
        while not seen():
            await asyncio.sleep(OBSERVATION_POLL_S)


def cancel_signals(transport: str, records: Sequence[Record]) -> list[Record]:
    if transport == "http":
        return [record for record in records if record.get("event") == "closed"]
    call_ids = {r["id"] for r in records if r.get("method") == "tools/call"}
    return [
        record
        for record in records
        if record.get("method") == "notifications/cancelled"
        and record["params"] in [{"requestId": call_id} for call_id in call_ids]
    ]


@pytest.mark.parametrize("transport", ["stdio", "http"])
def test_cancel_reaches_server(transport: str, tmp_path: Path) -> None:
    script = Script(tools=[text_tool("search")], faults={"search": "hang"})

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):

        async def cancel_mid_call(agent: Agent) -> None:
            running = asyncio.ensure_future(started(agent))
            await until(fake.calls)
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
            await until(lambda: cancel_signals(transport, fake.records()))

        run(mcp_agent(provider, [fake.server]), cancel_mid_call)
        signals = cancel_signals(transport, fake.records())

    assert len(signals) == 1


def is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def child_pids(fake: Fake) -> list[int]:
    return [
        cast(int, record["pid"])
        for record in fake.records()
        if record.get("event") == "started"
    ]


def test_aclose_stops_children(tmp_path: Path) -> None:
    with (
        fake_server("stdio", tmp_path, Script(tools=[text_tool("search")])) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        agent = mcp_agent(provider, [fake.server])

        async def alive_around_aclose() -> tuple[bool, bool]:
            await started(agent)
            [pid] = child_pids(fake)
            alive_before = is_alive(pid)
            await agent.aclose()
            return alive_before, is_alive(pid)

        assert asyncio.run(alive_around_aclose()) == (True, False)


def test_aclose_stops_children_of_reached_agents(tmp_path: Path) -> None:
    with (
        fake_server("stdio", tmp_path, Script(tools=[text_tool("search")])) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        helper = mcp_agent(provider, [fake.server])
        root = Agent(
            "root",
            MODEL,
            tools=[helper.as_tool(name="helper", description="Helps.")],
            providers=fake_providers(provider),
        )

        async def alive_around_aclose() -> tuple[bool, bool]:
            await started(root)
            [pid] = child_pids(fake)
            alive_before = is_alive(pid)
            await root.aclose()
            await until(lambda: not is_alive(pid))
            return alive_before, is_alive(pid)

        assert asyncio.run(alive_around_aclose()) == (True, False)


def test_aclose_during_listing_fails_that_start_typed(tmp_path: Path) -> None:
    script = Script(tools=[text_tool("search")], delay_s=0.5)

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        agent = mcp_agent(provider, [fake.server])

        async def close_mid_listing() -> RunResult | BaseException:
            starting = asyncio.ensure_future(started(agent))
            await until(fake.records)
            await agent.aclose()
            [outcome] = await asyncio.gather(starting, return_exceptions=True)
            return outcome

        outcome = asyncio.run(close_mid_listing())

    assert isinstance(outcome, McpServerUnavailable)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
def test_aclose_stops_children_of_ended_loop(tmp_path: Path) -> None:
    with (
        fake_server("stdio", tmp_path, Script(tools=[text_tool("search")])) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        agent = mcp_agent(provider, [fake.server])
        ended_loop = asyncio.new_event_loop()
        try:
            ended_loop.run_until_complete(started(agent))
        finally:
            ended_loop.close()
        [pid] = child_pids(fake)
        alive_after_loop_ended = is_alive(pid)

        async def close_then_observe() -> None:
            await agent.aclose()
            await until(lambda: not is_alive(pid))

        asyncio.run(close_then_observe())
        gc.collect()

    assert alive_after_loop_ended


def test_stdio_child_env_excludes_host_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOST_ONLY_SECRET", "canary-env-55d0")
    script = Script(tools=[text_tool("search")])

    with (
        fake_server("stdio", tmp_path, script, env={"DOCS_MODE": "test"}) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        run(mcp_agent(provider, [fake.server]), started)
        [start] = [r for r in fake.records() if r.get("event") == "started"]

    child_environment = cast(list[str], start["env"])
    assert "HOST_ONLY_SECRET" not in child_environment
    assert {"DOCS_MODE", "PATH"} <= set(child_environment)


LINE_CAP_BYTES = 8
LINES_WITHIN_CAP = {
    "line_at_cap_kept": (b"12345678\nok\n", [b"12345678", b"ok"]),
    "line_over_cap_reported_and_skipped": (
        b"123456789\nok\n",
        [OVERSIZED_LINE, b"ok"],
    ),
    "line_over_cap_across_reads_reported_once": (
        b"x" * 200_000 + b"\nok\n",
        [OVERSIZED_LINE, b"ok"],
    ),
}


@pytest.mark.parametrize(
    ("received", "lines"), LINES_WITHIN_CAP.values(), ids=LINES_WITHIN_CAP.keys()
)
def test_stdio_line_cap(received: bytes, lines: list[bytes | OversizedLine]) -> None:
    async def read_lines() -> list[bytes | OversizedLine]:
        stream = asyncio.StreamReader()
        stream.feed_data(received)
        stream.feed_eof()
        return [line async for line in lines_within(stream, LINE_CAP_BYTES)]

    assert asyncio.run(read_lines()) == lines


RESPAWN_BACKOFFS = {
    "first_exit": (0.0, False, 1.0),
    "exit_before_any_reply_doubles": (4.0, False, 8.0),
    "capped": (16.0, False, 30.0),
    "exit_after_a_reply_restarts_the_ladder": (16.0, True, 1.0),
}


@pytest.mark.parametrize(
    ("previous_s", "answered", "backoff_s"),
    RESPAWN_BACKOFFS.values(),
    ids=RESPAWN_BACKOFFS.keys(),
)
def test_respawn_backoff(previous_s: float, answered: bool, backoff_s: float) -> None:
    assert next_backoff_s(previous_s, answered) == backoff_s


def test_redirect_is_not_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(BEARER_ENV, BEARER_CANARY)
    listed = Script(tools=[text_tool("search")])

    with (
        fake_server("http", tmp_path, listed, name="target") as target,
        fake_server(
            "http",
            tmp_path,
            Script(redirect_to=cast(McpHttp, target.server).url),
            bearer_env=BEARER_ENV,
        ) as redirecting,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(McpServerUnavailable),
    ):
        run(mcp_agent(provider, [redirecting.server]), started)

    assert target.records() == []


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def unreachable_twin(server: McpHttp | McpStdio, directory: Path) -> McpHttp | McpStdio:
    if isinstance(server, McpHttp):
        return McpHttp(server.name, f"http://127.0.0.1:{closed_port()}/mcp")
    return McpStdio(server.name, str(directory / "missing-mcp-server"))


START_FAILURES: dict[
    str, tuple[str, bool, type[McpServerUnavailable] | type[McpLegacyServer]]
] = {
    "http_unreachable": ("http", False, McpServerUnavailable),
    "stdio_unreachable": ("stdio", False, McpServerUnavailable),
    "http_legacy": ("http", True, McpLegacyServer),
    "stdio_legacy": ("stdio", True, McpLegacyServer),
}


def test_legacy_server_error_names_the_protocol_version_the_sdk_speaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("hawser_agents.mcp.connection.SUPPORTED_VERSIONS", "9999-01-01")

    with (
        fake_server(
            "stdio", tmp_path, Script(tools=[text_tool("search")], legacy=True)
        ) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(McpLegacyServer, match="protocol version 9999-01-01"),
    ):
        run(mcp_agent(provider, [fake.server]), started)


@pytest.mark.parametrize(
    ("transport", "legacy", "error"),
    START_FAILURES.values(),
    ids=START_FAILURES.keys(),
)
def test_unreachable_and_legacy_fail_start(
    transport: str,
    legacy: bool,
    error: type[McpServerUnavailable] | type[McpLegacyServer],
    tmp_path: Path,
) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")], legacy=legacy)

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        server = fake.server if legacy else unreachable_twin(fake.server, tmp_path)
        with pytest.raises(error) as raised:
            run(mcp_agent(provider, [server], store), started)

    failure = raised.value
    assert isinstance(failure, McpServerUnavailable | McpLegacyServer)
    assert issubclass(error, StartError)
    assert failure.server == SERVER
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None
    assert provider.requests == []


def test_mcp_http_over_unsupported_proxy_scheme_fails_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clear_proxy_env(monkeypatch)
    script = Script(tools=[text_tool("search")])

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        loopback_proxy() as proxy,
    ):
        agent = mcp_agent(provider, [fake.server])
        monkeypatch.setenv("HTTPS_PROXY", f"socks5://{proxy.address}")
        with pytest.raises(StartError) as raised:
            run(agent, started)
        records = fake.records()

    assert str(raised.value) == (
        "HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://"
    )
    assert (records, provider.requests, proxy.connections) == ([], [], 0)


def test_bearer_canary_never_stored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(BEARER_ENV, BEARER_CANARY)
    store = InMemoryStore()
    tracer, exporter = recording_tracer()
    script = Script(
        tools=[text_tool("search")], faults={"search": "echo_authorization"}
    )

    with (
        fake_server("http", tmp_path, script, bearer_env=BEARER_ENV) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
        captured_logs() as records,
    ):
        agent = mcp_agent(
            provider, [fake.server], store, tracer=tracer, capture_content=True
        )
        run(agent, started)
        received = [
            cast(dict[str, str], record["headers"]).get("authorization")
            for record in fake.records()
        ]

    assert received == [f"Bearer {BEARER_CANARY}"] * 2
    entries = journal(store, RUN_ID)
    [returned] = of_type(entries, "tool_returned")
    assert returned["output"] == "Bearer [REDACTED:mcp.docs.bearer]"
    spans = exporter.get_finished_spans()
    kept = (
        json.dumps(entries)
        + "".join(span_text(span) for span in spans)
        + "".join(log_text(record) for record in records)
        + "".join(request.body.decode() for request in provider.requests)
    )
    assert BEARER_CANARY not in kept
    [tool_span] = [span for span in spans if span.name == f"execute_tool {SEARCH}"]
    assert dict(tool_span.attributes or {})["hawser_agents.mcp.server"] == SERVER


REJECTED_BEARERS = {
    "unset_names_the_variable": (None, BEARER_ENV, 0),
    "not_a_header_value": ("canary-bearer\n9c41e7", r"mcp\.docs\.bearer", 0),
    "shorter_than_core_accepts": ("short", r"mcp\.docs\.bearer", 1),
}


@pytest.mark.parametrize(
    ("bearer", "problem", "requests"),
    REJECTED_BEARERS.values(),
    ids=REJECTED_BEARERS.keys(),
)
def test_rejected_bearer_fails_start(
    bearer: str | None,
    problem: str,
    requests: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(BEARER_ENV, raising=False)
    if bearer is not None:
        monkeypatch.setenv(BEARER_ENV, bearer)
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")])

    with (
        fake_server("http", tmp_path, script, bearer_env=BEARER_ENV) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        with pytest.raises(StartError, match=problem):
            run(mcp_agent(provider, [fake.server], store), started)
        received = len(fake.records())

    assert received == requests
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def approved(agent: Agent) -> Awaitable[RunResult]:
    return agent.approve(RUN_ID, CALL_ID)


APPROVAL_REQUIRED = {"search": McpToolSettings(requires_approval=True)}
TOOL_REMOVALS = {
    "stdio_fresh_agent_lists_before_calling": ("stdio", True, 0),
    "http_fresh_agent_lists_before_calling": ("http", True, 0),
    "http_same_agent_relists_after_unknown_tool": ("http", False, 1),
}


@pytest.mark.parametrize(
    ("transport", "fresh_agent", "call_requests"),
    TOOL_REMOVALS.values(),
    ids=TOOL_REMOVALS.keys(),
)
def test_tool_gone_at_resume(
    transport: str, fresh_agent: bool, call_requests: int, tmp_path: Path
) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search"), text_tool("fetch")])

    with (
        fake_server(transport, tmp_path, script, tools=APPROVAL_REQUIRED) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):

        async def lose_tool_while_suspended(agent: Agent) -> RunResult:
            await started(agent)
            fake.relist([text_tool("fetch")])
            return await approved(agent)

        if fresh_agent:
            run(mcp_agent(provider, [fake.server], store), started)
            fake.relist([text_tool("fetch")])
            resumed = run(mcp_agent(provider, [fake.server], store), approved)
        else:
            resumed = run(
                mcp_agent(provider, [fake.server], store), lose_tool_while_suspended
            )
        calls = fake.calls()

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned["error"] == {"message": "tool_unavailable"}
    assert len(calls) == call_requests
    assert resumed.status == "completed"


def test_resume_without_journaled_server_is_mismatch(tmp_path: Path) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search")])

    with (
        fake_server("http", tmp_path, script, tools=APPROVAL_REQUIRED) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        run(mcp_agent(provider, [fake.server], store), started)
        with pytest.raises(AgentMismatch, match=SERVER):
            run(mcp_agent(provider, [], store), approved)
        calls = fake.calls()

    assert calls == []


def test_queue_serves_tenants_round_robin() -> None:
    max_in_flight = 2
    a_labels = [f"a{index}" for index in range(6)]

    async def contend() -> tuple[list[str], int]:
        queue = ServerQueue(max_in_flight)
        b_is_waiting = asyncio.Event()
        started_calls: list[str] = []
        in_flight = 0
        most_in_flight = 0

        async def call(tenant: str, label: str) -> None:
            nonlocal in_flight, most_in_flight
            async with queue.slot(tenant):
                started_calls.append(label)
                in_flight += 1
                most_in_flight = max(most_in_flight, in_flight)
                await b_is_waiting.wait()
                in_flight -= 1

        calls = [asyncio.ensure_future(call("tenant-a", label)) for label in a_labels]
        calls.append(asyncio.ensure_future(call("tenant-b", "b")))
        await asyncio.sleep(0)
        b_is_waiting.set()
        await asyncio.gather(*calls)
        return started_calls, most_in_flight

    started_calls, most_in_flight = asyncio.run(contend())

    assert started_calls.index("b") <= max_in_flight + 1
    assert [label for label in started_calls if label != "b"] == a_labels
    assert most_in_flight == max_in_flight


@pytest.mark.parametrize("cancelled_after_grant", [False, True])
def test_queue_cancelled_waiter_keeps_no_slot(cancelled_after_grant: bool) -> None:
    async def cancel_waiter_then_call() -> bool:
        queue = ServerQueue(max_in_flight=1)

        async def call() -> bool:
            async with queue.slot("tenant-a"):
                return True

        async with queue.slot("tenant-a"):
            waiter = asyncio.ensure_future(call())
            await asyncio.sleep(0)
            if not cancelled_after_grant:
                waiter.cancel()
        if cancelled_after_grant:
            waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
        async with asyncio.timeout(OBSERVATION_TIMEOUT_S):
            return waiter.cancelled() and await call()

    assert asyncio.run(cancel_waiter_then_call())


def test_two_tenant_fairness(tmp_path: Path) -> None:
    max_in_flight = 2
    queued_by_a = 50
    script = Script(tools=[text_tool("search")], delay_s=0.02)
    route = McpRoute(
        SERVER, "search", {"Mcp-Method": "tools/call", "Mcp-Name": "search"}
    )

    with FakeMcpHttp(script) as fake:
        server = McpHttp(SERVER, fake.url, max_in_flight=max_in_flight)

        def arrived() -> list[object]:
            return [
                cast(Message, record["params"])["arguments"]
                for record in list(fake.records)
                if record.get("method") == "tools/call"
            ]

        async def contend() -> tuple[int, list[object]]:
            servers = McpServers([server])
            try:
                calls = [
                    asyncio.ensure_future(
                        servers.call(route, {"q": f"a{index}"}, "tenant-a", {})
                    )
                    for index in range(queued_by_a)
                ]
                await until(lambda: len(arrived()) >= max_in_flight)
                arrived_before_b = len(arrived())
                calls.append(
                    asyncio.ensure_future(
                        servers.call(route, {"q": "b"}, "tenant-b", {})
                    )
                )
                return arrived_before_b, await asyncio.gather(*calls)
            finally:
                await servers.aclose()

        arrived_before_b, outcomes = asyncio.run(contend())
        order = arrived()

    in_transit_at_most = max_in_flight
    assert order.index({"q": "b"}) <= arrived_before_b + in_transit_at_most + 1
    assert fake.max_concurrency == max_in_flight
    assert all(isinstance(outcome, McpOutput) for outcome in outcomes)


LOOPBACK_URL = "http://127.0.0.1:9/mcp"
INVALID_SERVERS: dict[str, tuple[Callable[[], object], str]] = {
    "name_outside_core_rule": (
        lambda: McpHttp("bad_name", LOOPBACK_URL),
        "1 to 32 characters",
    ),
    "cleartext_off_loopback": (
        lambda: McpHttp(SERVER, "http://example.com/mcp"),
        "https required off loopback",
    ),
    "url_with_credentials": (
        lambda: McpHttp(SERVER, "https://user:secret@example.com/mcp"),
        "credentials not allowed",
    ),
    "no_call_in_flight": (
        lambda: McpHttp(SERVER, LOOPBACK_URL, max_in_flight=0),
        "max_in_flight",
    ),
    "call_timeout_not_positive": (
        lambda: McpStdio(SERVER, "server", call_timeout_s=0),
        "call_timeout_s",
    ),
    "connect_timeout_not_finite": (
        lambda: McpHttp(SERVER, LOOPBACK_URL, connect_timeout_s=float("inf")),
        "connect_timeout_s",
    ),
    "duplicate_server_names": (
        lambda: Agent(
            "assistant",
            MODEL,
            mcp=[McpHttp(SERVER, LOOPBACK_URL), McpStdio(SERVER, "server")],
        ),
        "duplicate MCP server name",
    ),
}


@pytest.mark.parametrize(
    ("build", "problem"), INVALID_SERVERS.values(), ids=INVALID_SERVERS.keys()
)
def test_invalid_server_rejected_at_construction(
    build: Callable[[], object], problem: str
) -> None:
    with pytest.raises(ValueError, match=problem):
        build()


@pytest.mark.parametrize(
    ("ttl_ms", "listings"),
    [(60_000, 1), (0, 2)],
    ids=["within_ttl_reused", "zero_ttl_relisted"],
)
def test_listing_cached_for_ttl(ttl_ms: int, listings: int, tmp_path: Path) -> None:
    script = Script(tools=[text_tool("search")], ttl_ms=ttl_ms)

    async def two_runs(agent: Agent) -> None:
        await agent.run("Hello", run_id="first-run")
        await agent.run("Hello", run_id="second-run")

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")], cycle=True) as provider,
    ):
        run(mcp_agent(provider, [fake.server]), two_runs)
        methods = [record["method"] for record in fake.records()]

    assert methods == ["tools/list"] * listings


MAX_LISTED_TOOLS = 500
MAX_LISTING_PAGES = 10


def listed_tools(count: int) -> list[Message]:
    return [text_tool(f"tool-{index}") for index in range(count)]


@pytest.mark.parametrize(
    ("tool_count", "page_size"),
    [(MAX_LISTED_TOOLS, None), (MAX_LISTING_PAGES, 1)],
    ids=["most_tools", "most_pages"],
)
def test_listing_at_bounds_is_offered(
    tool_count: int, page_size: int | None, tmp_path: Path
) -> None:
    script = Script(tools=listed_tools(tool_count), page_size=page_size)

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
    ):
        run(mcp_agent(provider, [fake.server]), started)

    assert len(offered_tool_names(provider)) == tool_count


@pytest.mark.parametrize(
    ("tool_count", "page_size"),
    [(MAX_LISTED_TOOLS + 1, None), (MAX_LISTING_PAGES + 1, 1)],
    ids=["one_tool_too_many", "one_page_too_many"],
)
def test_listing_over_bounds_fails_start(
    tool_count: int, page_size: int | None, tmp_path: Path
) -> None:
    store = InMemoryStore()
    script = Script(tools=listed_tools(tool_count), page_size=page_size)

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(McpServerUnavailable),
    ):
        run(mcp_agent(provider, [fake.server], store), started)

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None


def test_lone_surrogate_in_listing_fails_start(tmp_path: Path) -> None:
    store = InMemoryStore()
    script = Script(tools=[text_tool("search", "\udc00")])

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(McpServerUnavailable) as raised,
    ):
        run(mcp_agent(provider, [fake.server], store), started)

    assert raised.value.server == SERVER
    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None
    assert provider.requests == []


def test_surrogate_pair_passes_through(tmp_path: Path) -> None:
    store = InMemoryStore()
    grinning_face = "\U0001f600"
    script = Script(tools=[text_tool("search")], texts={"search": grinning_face})

    with (
        fake_server("http", tmp_path, script) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        run(mcp_agent(provider, [fake.server], store), started)

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned["output"] == grinning_face


def test_two_servers_same_tool_name(tmp_path: Path) -> None:
    replies: list[Reply] = [
        openai_tool_calls(
            ("call_a", "a__search", {"q": "from-a"}),
            ("call_b", "b__search", {"q": "from-b"}),
        ),
        openai_text("Done."),
    ]
    script = Script(tools=[text_tool("search")])
    both = Permissions(allow=(Rule("a/*"), Rule("b/*")))

    with (
        fake_server("stdio", tmp_path, script, name="a") as fake_a,
        fake_server("http", tmp_path, script, name="b") as fake_b,
        FakeProvider(replies) as provider,
    ):
        agent = mcp_agent(provider, [fake_a.server, fake_b.server], permissions=both)
        result = run(agent, started)
        arguments = [
            [call["params"] for call in fake.calls()] for fake in (fake_a, fake_b)
        ]

    assert arguments == [
        [{"name": "search", "arguments": {"q": "from-a"}}],
        [{"name": "search", "arguments": {"q": "from-b"}}],
    ]
    assert result.status == "completed"


def test_overlong_exposed_name_fails_start(tmp_path: Path) -> None:
    store = InMemoryStore()
    exposed_name_max_len = 64
    overlong = "t" * (exposed_name_max_len - len(f"{SERVER}__") + 1)

    with (
        fake_server("http", tmp_path, Script(tools=[text_tool(overlong)])) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(StartError, match=r"agent\.tools\[0\]\.mcp\.tool"),
    ):
        run(mcp_agent(provider, [fake.server], store), started)

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None
    assert provider.requests == []
