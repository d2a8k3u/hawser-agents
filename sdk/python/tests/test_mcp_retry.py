import asyncio
import json
import logging
import shlex
import socket
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, TypeVar, cast

import pytest
from fake_mcp import (
    DROP,
    DROP_ONCE,
    EXIT,
    HANG,
    HEADER_MISMATCH_ONCE,
    INVALID_ARGUMENTS,
    NON_FINITE,
    OVERSIZE,
    TOOL_ERROR,
    FakeMcpHttp,
    Message,
    Record,
    Script,
    closed_port,
    requests_of,
    text_tool,
)
from fake_provider import CONFORMANCE
from test_mcp import fake_server, until
from tracing_harness import captured_logs, log_text

from hawser_agents import (
    CoreDefect,
    McpHttp,
    McpLegacyServer,
    McpServerUnavailable,
    McpStdio,
    McpToolSettings,
    StartError,
)
from hawser_agents.core import call_json
from hawser_agents.mcp import (
    McpFailure,
    McpOutcome,
    McpOutput,
    McpRoute,
    McpServers,
    McpTimedOut,
)
from hawser_agents.mcp.http_transport import HttpTransport
from hawser_agents.mcp.jsonrpc import TOOLS_CALL, TOOLS_LIST, Fault, Reply, Unsent
from hawser_agents.mcp.retry import (
    MAX_CALL_ATTEMPTS,
    RetryReason,
    retry_delay_s,
    retry_delay_within_s,
)
from hawser_agents.mcp.stdio_transport import StdioTransport, _Child

RETRY_CASES = json.loads((CONFORMANCE / "mcp" / "retry-cases.json").read_text())
FAKE_MCP = Path(__file__).with_name("fake_mcp.py")
SERVER = "docs"
SEARCH_CALL = {"name": "search", "arguments": {}}
CALL_HEADERS = {"mcp-method": TOOLS_CALL}
CONNECT_TIMEOUT_S = 0.2
UNSENT_WITHIN_S = 1.0
GONE_WITHIN_S = 1.0
CALL_BOUND_S = 5.0
LISTEN_BACKLOG = 1
MAX_PARKED_CONNECTIONS = 8
PARK_PROBE_TIMEOUT_S = 0.2
Outcome = TypeVar("Outcome")
MCP_RETRIED = "mcp_retried"
TENANT = "tenant-a"
ARGUMENTS = {"q": "oslo"}
ECHOED_ARGUMENTS = McpOutput('{"q": "oslo"}')
UNAVAILABLE = McpFailure("MCP server unavailable")
ARGUMENT_CANARY = "canary-argument-5f2c"
SEARCH_TOOL = text_tool("search")
HEADER_ANNOTATED_SEARCH_TOOL: Message = {
    "name": "search",
    "inputSchema": {
        "type": "object",
        "properties": {
            "region": {"type": "string", "x-mcp-header": "Region"},
            "q": {"type": "string"},
        },
    },
}
LOOPBACK_URL = "http://127.0.0.1:9/mcp"
MAX_LISTING_PAGES = 10
PAGE_HANG_S = 5.0
BUDGET_OVERRUN_TOLERANCE_S = 0.1
MID_CONNECT_AFTER_S = 0.1
BACKOFF_OUTLASTING_THE_TEST_S = 30.0
QUICK_BACKOFF_BASE_S = 0.01
STANDARD_LOG_ATTRIBUTES = frozenset(logging.makeLogRecord({}).__dict__) | {"message"}


@pytest.mark.parametrize(
    ("attempt", "reason", "idempotent", "delay_s"),
    [
        (case["attempt"], case["reason"], case["idempotent"], case["delay_s"])
        for case in RETRY_CASES
    ],
)
def test_retry_delay_matches_case_table(
    attempt: int, reason: RetryReason, idempotent: bool, delay_s: float | None
) -> None:
    assert retry_delay_s(attempt, reason, idempotent) == delay_s


def http_call(
    url: str, headers: Mapping[str, str] = CALL_HEADERS, **settings: Any
) -> None:
    async def scenario() -> None:
        transport = HttpTransport(McpHttp(SERVER, url, **settings))
        try:
            async with asyncio.timeout(CALL_BOUND_S):
                await transport.request(TOOLS_CALL, SEARCH_CALL, headers, None)
        finally:
            await transport.aclose()

    asyncio.run(scenario())


def stdio_call(server: McpStdio) -> None:
    async def scenario() -> None:
        transport = StdioTransport(server)
        try:
            await transport.request(TOOLS_CALL, SEARCH_CALL, {}, None)
        finally:
            await transport.aclose()

    asyncio.run(scenario())


def park_until_backlog_full(port: int, parked: ExitStack) -> None:
    for _ in range(MAX_PARKED_CONNECTIONS):
        probe = parked.enter_context(socket.socket())
        probe.settimeout(PARK_PROBE_TIMEOUT_S)
        try:
            probe.connect(("127.0.0.1", port))
        except TimeoutError:
            return
    pytest.fail("the listen backlog never filled")


@contextmanager
def unaccepting_listener(port: int = 0) -> Iterator[int]:
    with socket.socket() as listener, ExitStack() as parked:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        listener.listen(LISTEN_BACKLOG)
        bound_port: int = listener.getsockname()[1]
        park_until_backlog_full(bound_port, parked)
        yield bound_port


def test_http_closed_port_is_unsent() -> None:
    with pytest.raises(Unsent):
        http_call(f"http://127.0.0.1:{closed_port()}/mcp")


def test_http_connect_timeout_is_unsent() -> None:
    with unaccepting_listener() as port:
        started_at = time.monotonic()
        with pytest.raises(Unsent):
            http_call(
                f"http://127.0.0.1:{port}/mcp", connect_timeout_s=CONNECT_TIMEOUT_S
            )
        assert time.monotonic() - started_at < UNSENT_WITHIN_S


def test_http_header_with_cr_is_core_defect() -> None:
    with FakeMcpHttp(Script(tools=[text_tool("search")])) as fake:
        with pytest.raises(CoreDefect, match="^MCP request could not be built$"):
            http_call(fake.url, {**CALL_HEADERS, "Mcp-Param-X": "a\rb"})
        assert fake.records == []


def test_http_drop_after_request_is_ambiguous() -> None:
    script = Script(tools=[text_tool("search")], faults={"search": DROP})
    with FakeMcpHttp(script) as fake:
        with pytest.raises(Fault) as raised:
            http_call(fake.url)
        assert [record["method"] for record in fake.records] == [TOOLS_CALL]
    assert not isinstance(raised.value, Unsent)


def test_stdio_spawn_failure_is_unsent(tmp_path: Path) -> None:
    with pytest.raises(Unsent):
        stdio_call(McpStdio(SERVER, str(tmp_path / "missing-mcp-server")))


class RecordingStdin:
    def __init__(self) -> None:
        self.written: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.written.append(data)

    async def drain(self) -> None:
        return None


def test_stdio_child_gone_before_write_is_unsent() -> None:
    async def scenario() -> list[bytes]:
        process = await asyncio.create_subprocess_exec(sys.executable, "-c", "")
        await process.wait()
        stdin = RecordingStdin()
        stdout, stderr = asyncio.StreamReader(), asyncio.StreamReader()
        stdout.feed_eof()
        stderr.feed_eof()
        child = _Child(process, cast(asyncio.StreamWriter, stdin), stdout, stderr)
        try:
            async with asyncio.timeout(GONE_WITHIN_S):
                while not child.gone:
                    await asyncio.sleep(0)
                with pytest.raises(Unsent):
                    await child.exchange(1, b"{}")
        finally:
            await child.retired()
        return stdin.written

    assert asyncio.run(scenario()) == []


def test_stdio_child_exit_after_read_is_ambiguous(tmp_path: Path) -> None:
    script_path = tmp_path / "script.json"
    log_path = tmp_path / "log.jsonl"
    script = Script(tools=[text_tool("search")], faults={"search": EXIT})
    script_path.write_text(json.dumps(asdict(script)))
    command = (str(FAKE_MCP), str(script_path), str(log_path))
    with pytest.raises(Fault) as raised:
        stdio_call(McpStdio(SERVER, sys.executable, command))
    logged = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert [entry.get("method") for entry in logged[1:]] == [TOOLS_CALL]
    assert not isinstance(raised.value, Unsent)


def test_unsent_message_is_server_unavailable() -> None:
    assert Unsent().message == "MCP server unavailable"


def test_idempotent_must_be_bool() -> None:
    with pytest.raises(TypeError, match="^idempotent must be a bool$"):
        McpToolSettings(idempotent=cast(Any, "yes"))


@pytest.mark.parametrize(
    ("remaining_s", "delay_s"),
    [(0.5 + 0.001, 0.5), (0.5, None)],
    ids=["shorter_than_remaining", "equal_to_remaining"],
)
def test_retry_delay_must_end_before_the_deadline(
    remaining_s: float, delay_s: float | None
) -> None:
    assert retry_delay_within_s(1, "unsent", False, remaining_s) == delay_s


@pytest.fixture
def quick_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "hawser_agents.mcp.retry.RETRY_BACKOFF_BASE_S", QUICK_BACKOFF_BASE_S
    )
    monkeypatch.setattr(
        "hawser_agents.mcp.stdio_transport.RESPAWN_BACKOFF_BASE_S",
        QUICK_BACKOFF_BASE_S,
    )


def route_to(tool: str) -> McpRoute:
    return McpRoute(SERVER, tool, {"Mcp-Method": TOOLS_CALL, "Mcp-Name": tool})


def on_servers(
    server: McpHttp | McpStdio, work: Callable[[McpServers], Awaitable[Outcome]]
) -> Outcome:
    async def scenario() -> Outcome:
        servers = McpServers([server])
        try:
            return await work(servers)
        finally:
            await servers.aclose()

    return asyncio.run(scenario())


def retries_logged(records: Sequence[logging.LogRecord]) -> list[dict[str, object]]:
    return [
        {
            name: value
            for name, value in record.__dict__.items()
            if name not in STANDARD_LOG_ATTRIBUTES
        }
        for record in records
        if record.__dict__["event"] == MCP_RETRIED
    ]


def retry_logged(
    method: str, attempt: int, reason: RetryReason, **tool: str
) -> dict[str, object]:
    return {
        "event": MCP_RETRIED,
        "server": SERVER,
        "method": method,
        "attempt": attempt,
        "reason": reason,
        **tool,
    }


def test_unsent_call_retried_when_server_returns() -> None:
    script = Script(tools=[text_tool("search")])
    stopped = FakeMcpHttp(script)

    with captured_logs() as records:

        async def call_across_restart(
            servers: McpServers,
        ) -> tuple[McpOutcome, list[Record]]:
            with stopped:
                await servers.tool_docs({})
            calling = asyncio.ensure_future(
                servers.call(route_to("search"), {"q": ARGUMENT_CANARY}, TENANT, {})
            )
            await until(lambda: retries_logged(records))
            with FakeMcpHttp(script, port=stopped.port) as restarted:
                return await calling, restarted.records

        outcome, served_after_restart = on_servers(
            McpHttp(SERVER, stopped.url), call_across_restart
        )

    assert outcome == McpOutput(json.dumps({"q": ARGUMENT_CANARY}))
    served = [*stopped.records, *served_after_restart]
    assert len(requests_of(served, TOOLS_CALL)) == 1
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search")
    ]
    assert not [record for record in records if ARGUMENT_CANARY in log_text(record)]


@pytest.mark.usefixtures("quick_backoff")
def test_spawn_failure_retried_three_times(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    launcher = tmp_path / "launch-mcp"
    launcher.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} "$@"\n')
    launcher.chmod(0o755)
    script_path = tmp_path / "script.json"
    script = Script(
        tools=[text_tool("search"), text_tool("crash")], faults={"crash": EXIT}
    )
    script_path.write_text(json.dumps(asdict(script)))
    command = (str(FAKE_MCP), str(script_path), str(tmp_path / "log.jsonl"))
    spawn = asyncio.create_subprocess_exec
    spawned: list[object] = []

    async def counted_spawn(*args: Any, **options: Any) -> asyncio.subprocess.Process:
        spawned.append(args[0])
        return await spawn(*args, **options)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", counted_spawn)

    async def call_after_launcher_removed(
        servers: McpServers,
    ) -> tuple[McpOutcome, int]:
        await servers.tool_docs({})
        await servers.call(route_to("crash"), ARGUMENTS, TENANT, {})
        launcher.unlink()
        spawned_before = len(spawned)
        outcome = await servers.call(route_to("search"), ARGUMENTS, TENANT, {})
        return outcome, len(spawned) - spawned_before

    with captured_logs() as records:
        outcome, spawn_attempts = on_servers(
            McpStdio(SERVER, str(launcher), command), call_after_launcher_removed
        )

    assert outcome == UNAVAILABLE
    assert spawn_attempts == 3
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search"),
        retry_logged(TOOLS_CALL, 3, "unsent", tool="search"),
    ]


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize("transport", ["http", "stdio"])
def test_idempotent_tool_retried_after_cut(transport: str, tmp_path: Path) -> None:
    script = Script(
        tools=[text_tool("search"), text_tool("fetch")],
        faults={"search": DROP_ONCE, "fetch": DROP_ONCE},
    )
    opted_in = {"search": McpToolSettings(idempotent=True)}

    async def call_default_then_opted_in(
        servers: McpServers,
    ) -> tuple[McpOutcome, McpOutcome]:
        await servers.tool_docs({})
        return (
            await servers.call(route_to("fetch"), ARGUMENTS, TENANT, {}),
            await servers.call(route_to("search"), ARGUMENTS, TENANT, {}),
        )

    with fake_server(transport, tmp_path, script, tools=opted_in) as fake:
        default, idempotent = on_servers(fake.server, call_default_then_opted_in)
        executions = Counter(
            cast(Message, call["params"])["name"] for call in fake.calls()
        )

    assert default == UNAVAILABLE
    assert idempotent == ECHOED_ARGUMENTS
    assert executions == {"fetch": 1, "search": 2}


def test_backoff_past_deadline_returns_last_failure() -> None:
    call_timeout_s = 0.8
    stopped = FakeMcpHttp(Script(tools=[text_tool("search")]))

    async def call_after_stop(servers: McpServers) -> tuple[McpOutcome, float]:
        with stopped:
            await servers.tool_docs({})
        started_at = time.monotonic()
        outcome = await servers.call(route_to("search"), ARGUMENTS, TENANT, {})
        return outcome, time.monotonic() - started_at

    with captured_logs() as records:
        outcome, took_s = on_servers(
            McpHttp(SERVER, stopped.url, call_timeout_s=call_timeout_s),
            call_after_stop,
        )

    assert outcome == UNAVAILABLE
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search")
    ]
    assert took_s < call_timeout_s


def listed(servers: McpServers) -> Awaitable[list[Mapping[str, object]]]:
    return servers.tool_docs({})


@pytest.mark.usefixtures("quick_backoff")
def test_listing_retried_after_dropped_page() -> None:
    script = Script(tools=[SEARCH_TOOL], faults={TOOLS_LIST: DROP_ONCE})

    with FakeMcpHttp(script) as fake, captured_logs() as records:
        docs = on_servers(McpHttp(SERVER, fake.url), listed)
        listings = requests_of(fake.records, TOOLS_LIST)

    assert [doc["mcp"] for doc in docs] == [{"server": SERVER, "tool": "search"}]
    assert len(listings) == 2
    assert retries_logged(records) == [retry_logged(TOOLS_LIST, 2, "unavailable")]


def shrink_listing_budget(
    monkeypatch: pytest.MonkeyPatch, page_timeout_s: float
) -> float:
    budget_s = page_timeout_s * MAX_LISTING_PAGES
    monkeypatch.setattr("hawser_agents.mcp.listing.LISTING_TIMEOUT_S", page_timeout_s)
    monkeypatch.setattr("hawser_agents.mcp.connection.LISTING_BUDGET_S", budget_s)
    return budget_s


def test_listing_budget_bounds_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    budget_s = shrink_listing_budget(monkeypatch, page_timeout_s=0.15)
    script = Script(tools=[SEARCH_TOOL], delay_s=PAGE_HANG_S)

    with FakeMcpHttp(script) as fake, captured_logs() as records:
        started_at = time.monotonic()
        with pytest.raises(McpServerUnavailable):
            on_servers(McpHttp(SERVER, fake.url), listed)
        took_s = time.monotonic() - started_at
        listings = requests_of(fake.records, TOOLS_LIST)

    assert len(listings) == 2
    assert retries_logged(records) == [retry_logged(TOOLS_LIST, 2, "unavailable")]
    assert took_s < budget_s


def test_listing_budget_ends_a_slow_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    budget_s = shrink_listing_budget(monkeypatch, page_timeout_s=0.1)
    script = Script(
        tools=[text_tool(f"tool{index}") for index in range(MAX_LISTING_PAGES)],
        page_size=1,
        delay_s=0.06,
        faults={TOOLS_LIST: DROP_ONCE},
    )

    with FakeMcpHttp(script) as fake, captured_logs() as records:
        started_at = time.monotonic()
        with pytest.raises(McpServerUnavailable):
            on_servers(McpHttp(SERVER, fake.url), listed)
        took_s = time.monotonic() - started_at

    assert retries_logged(records) == [retry_logged(TOOLS_LIST, 2, "unavailable")]
    assert took_s < budget_s + BUDGET_OVERRUN_TOLERANCE_S


FINAL_LISTINGS: dict[str, tuple[Script, type[StartError]]] = {
    "too_large": (
        Script(tools=[text_tool(f"tool{index}") for index in range(501)]),
        McpServerUnavailable,
    ),
    "legacy": (Script(tools=[SEARCH_TOOL], legacy=True), McpLegacyServer),
}


@pytest.mark.parametrize(
    ("script", "error"), FINAL_LISTINGS.values(), ids=FINAL_LISTINGS.keys()
)
def test_final_classes_never_retried_at_listing(
    script: Script, error: type[StartError]
) -> None:
    with FakeMcpHttp(script) as fake, captured_logs() as records:
        with pytest.raises(error):
            on_servers(McpHttp(SERVER, fake.url), listed)
        listings = requests_of(fake.records, TOOLS_LIST)

    assert len(listings) == 1
    assert retries_logged(records) == []


def param_headers(call: Record) -> dict[str, str]:
    return {
        name: value
        for name, value in cast(dict[str, str], call["headers"]).items()
        if name.startswith("mcp-param-")
    }


def count_core_calls(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    core_calls: list[object] = []

    def counted_core_call(call: Mapping[str, object]) -> Mapping[str, object]:
        core_calls.append(call["type"])
        return call_json(call)

    monkeypatch.setattr("hawser_agents.mcp.connection.call_json", counted_core_call)
    return core_calls


def test_header_mismatch_resends_with_relisted_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    script = Script(tools=[SEARCH_TOOL], faults={"search": HEADER_MISMATCH_ONCE})
    arguments = {"region": "eu", "q": "oslo"}
    core_calls = count_core_calls(monkeypatch)

    with FakeMcpHttp(script) as fake, captured_logs() as records:

        async def call_after_schema_change(servers: McpServers) -> McpOutcome:
            await servers.tool_docs({})
            fake.script.tools = [HEADER_ANNOTATED_SEARCH_TOOL]
            return await servers.call(route_to("search"), arguments, TENANT, {})

        outcome = on_servers(McpHttp(SERVER, fake.url), call_after_schema_change)
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == McpOutput(json.dumps(arguments, sort_keys=True))
    assert [param_headers(call) for call in calls] == [{}, {"mcp-param-region": "eu"}]
    assert core_calls == ["mcp_headers"]
    assert retries_logged(records) == [
        retry_logged(TOOLS_CALL, 2, "header_mismatch", tool="search")
    ]


async def listed_search_call(servers: McpServers) -> McpOutcome:
    await servers.tool_docs({})
    return await servers.call(route_to("search"), ARGUMENTS, TENANT, {})


def test_header_mismatch_with_same_headers_fails() -> None:
    script = Script(tools=[SEARCH_TOOL], faults={"search": HEADER_MISMATCH_ONCE})

    with FakeMcpHttp(script) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == McpFailure("MCP error -32020: Header mismatch")
    assert len(calls) == 1


def test_idempotent_hint_never_retries() -> None:
    hinted = {**SEARCH_TOOL, "annotations": {"idempotentHint": True}}
    script = Script(tools=[hinted], faults={"search": DROP_ONCE})

    with FakeMcpHttp(script) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == UNAVAILABLE
    assert len(calls) == 1


FINAL_CALL_CLASSES: dict[str, tuple[str, McpOutcome]] = {
    "rpc_error": (INVALID_ARGUMENTS, McpFailure("MCP error -32602: Invalid params")),
    "tool_error": (TOOL_ERROR, McpFailure("boom")),
    "invalid_result": (NON_FINITE, McpFailure("MCP result invalid")),
    "oversized_result": (OVERSIZE, McpFailure("MCP result invalid")),
    "call_timeout": (HANG, McpTimedOut()),
}


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("fault", "final"), FINAL_CALL_CLASSES.values(), ids=FINAL_CALL_CLASSES.keys()
)
def test_final_classes_never_retried(fault: str, final: McpOutcome) -> None:
    script = Script(tools=[SEARCH_TOOL], faults={"search": fault})
    opted_in = {"search": McpToolSettings(idempotent=True)}

    with FakeMcpHttp(script) as fake, captured_logs() as records:
        server = McpHttp(SERVER, fake.url, tools=opted_in, call_timeout_s=0.5)
        outcome = on_servers(server, listed_search_call)
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == final
    assert len(calls) == 1
    assert retries_logged(records) == []


def test_success_path_costs_one_request(monkeypatch: pytest.MonkeyPatch) -> None:
    core_calls = count_core_calls(monkeypatch)
    sleep = asyncio.sleep
    slept: list[float] = []

    async def counted_sleep(delay_s: float) -> None:
        slept.append(delay_s)
        await sleep(delay_s)

    monkeypatch.setattr(asyncio, "sleep", counted_sleep)

    with FakeMcpHttp(Script(tools=[SEARCH_TOOL])) as fake, captured_logs() as records:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == ECHOED_ARGUMENTS
    assert len(calls) == 1
    assert retries_logged(records) == []
    assert core_calls == []
    assert slept == []


def test_retries_keep_in_flight_bound() -> None:
    callers = 64
    max_in_flight = 16
    script = Script(tools=[SEARCH_TOOL], faults={"search": DROP_ONCE}, delay_s=0.02)
    opted_in = {"search": McpToolSettings(idempotent=True)}
    queries = [{"q": f"query-{index}"} for index in range(callers)]

    async def call_concurrently(
        servers: McpServers,
    ) -> tuple[list[McpOutcome], float]:
        await servers.tool_docs({})
        started_at = time.monotonic()
        outcomes = await asyncio.gather(
            *(servers.call(route_to("search"), query, TENANT, {}) for query in queries)
        )
        return outcomes, time.monotonic() - started_at

    with FakeMcpHttp(script) as fake:
        server = McpHttp(SERVER, fake.url, tools=opted_in, max_in_flight=max_in_flight)
        outcomes, took_s = on_servers(server, call_concurrently)
        sent = [
            json.dumps(cast(Message, call["params"])["arguments"])
            for call in requests_of(fake.records, TOOLS_CALL)
        ]

    print(
        f"{callers} calls retried once took {took_s:.2f} s, "
        f"at most {fake.max_concurrency} in flight"
    )
    assert outcomes == [McpOutput(json.dumps(query)) for query in queries]
    assert fake.max_concurrency <= max_in_flight
    assert max(Counter(sent).values()) <= MAX_CALL_ATTEMPTS


def test_backoff_holds_no_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "hawser_agents.mcp.retry.RETRY_BACKOFF_BASE_S", BACKOFF_OUTLASTING_THE_TEST_S
    )
    script = Script(
        tools=[SEARCH_TOOL, text_tool("fetch")], faults={"search": DROP_ONCE}
    )
    opted_in = {"search": McpToolSettings(idempotent=True)}

    with FakeMcpHttp(script) as fake, captured_logs() as records:

        async def call_during_backoff(servers: McpServers) -> McpOutcome:
            await servers.tool_docs({})
            backing_off = asyncio.ensure_future(
                servers.call(route_to("search"), ARGUMENTS, TENANT, {})
            )
            await until(lambda: retries_logged(records))
            try:
                async with asyncio.timeout(CALL_BOUND_S):
                    return await servers.call(route_to("fetch"), ARGUMENTS, TENANT, {})
            finally:
                backing_off.cancel()
                await asyncio.gather(backing_off, return_exceptions=True)

        server = McpHttp(SERVER, fake.url, tools=opted_in, max_in_flight=1)
        outcome = on_servers(server, call_during_backoff)

    assert outcome == ECHOED_ARGUMENTS


def test_abort_during_connect_is_final_when_cancelled() -> None:
    stopped = FakeMcpHttp(Script(tools=[SEARCH_TOOL]))

    async def cancel_mid_connect(servers: McpServers) -> bool:
        with stopped:
            await servers.tool_docs({})
        with unaccepting_listener(stopped.port):
            calling = asyncio.ensure_future(
                servers.call(route_to("search"), ARGUMENTS, TENANT, {})
            )
            await asyncio.sleep(MID_CONNECT_AFTER_S)
            calling.cancel()
            async with asyncio.timeout(CALL_BOUND_S):
                await asyncio.gather(calling, return_exceptions=True)
        return calling.cancelled()

    with captured_logs() as records:
        cancelled = on_servers(McpHttp(SERVER, stopped.url), cancel_mid_connect)

    assert cancelled
    assert retries_logged(records) == []


def test_abort_during_connect_is_final_at_the_deadline() -> None:
    stopped = FakeMcpHttp(Script(tools=[SEARCH_TOOL]))

    async def call_into_stalled_connect(servers: McpServers) -> McpOutcome:
        with stopped:
            await servers.tool_docs({})
        with unaccepting_listener(stopped.port):
            return await servers.call(route_to("search"), ARGUMENTS, TENANT, {})

    with captured_logs() as records:
        outcome = on_servers(
            McpHttp(SERVER, stopped.url, call_timeout_s=0.3),
            call_into_stalled_connect,
        )

    assert outcome == McpTimedOut()
    assert retries_logged(records) == []


def test_close_during_backoff_is_final() -> None:
    script = Script(tools=[text_tool("search")], faults={"search": DROP_ONCE})
    opted_in = {"search": McpToolSettings(idempotent=True)}

    with FakeMcpHttp(script) as fake, captured_logs() as records:

        async def close_mid_backoff(servers: McpServers) -> McpOutcome:
            await servers.tool_docs({})
            calling = asyncio.ensure_future(
                servers.call(route_to("search"), ARGUMENTS, TENANT, {})
            )
            await until(lambda: retries_logged(records))
            await servers.aclose()
            return await calling

        outcome = on_servers(
            McpHttp(SERVER, fake.url, tools=opted_in), close_mid_backoff
        )
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == UNAVAILABLE
    assert len(calls) == 1


class AbortReportedAsUnsent:
    def __init__(self) -> None:
        self.calls = 0

    async def request(
        self,
        method: str,
        params: Mapping[str, object],
        headers: Mapping[str, str],
        bearer: str | None,
    ) -> Reply:
        if method == TOOLS_LIST:
            listed = {"jsonrpc": "2.0", "id": 1, "result": {"tools": [SEARCH_TOOL]}}
            return Reply(listed, len(json.dumps(listed)))
        self.calls += 1
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise Unsent from None
        raise AssertionError("the call was never aborted")

    async def confirm_modern(self) -> None:
        return None

    async def aclose(self) -> None:
        return None

    def abandon(self) -> None:
        return None


def test_cancel_reported_as_unsent_is_final(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = AbortReportedAsUnsent()
    monkeypatch.setattr(
        "hawser_agents.mcp.connection._transport_of", lambda server: transport
    )

    async def cancel_mid_call(servers: McpServers) -> bool:
        calling = asyncio.ensure_future(
            servers.call(route_to("search"), ARGUMENTS, TENANT, {})
        )
        await until(lambda: transport.calls)
        calling.cancel()
        async with asyncio.timeout(CALL_BOUND_S):
            await asyncio.gather(calling, return_exceptions=True)
        return calling.cancelled()

    with captured_logs() as records:
        cancelled = on_servers(McpHttp(SERVER, LOOPBACK_URL), cancel_mid_call)

    assert cancelled
    assert transport.calls == 1
    assert retries_logged(records) == []


def test_deadline_reported_as_unsent_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = AbortReportedAsUnsent()
    monkeypatch.setattr(
        "hawser_agents.mcp.connection._transport_of", lambda server: transport
    )

    with captured_logs() as records:
        outcome = on_servers(
            McpHttp(SERVER, LOOPBACK_URL, call_timeout_s=0.05),
            lambda servers: servers.call(route_to("search"), ARGUMENTS, TENANT, {}),
        )

    assert outcome == McpTimedOut()
    assert transport.calls == 1
    assert retries_logged(records) == []
