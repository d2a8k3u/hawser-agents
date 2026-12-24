import asyncio
from collections.abc import Sequence
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path
from typing import cast

import pytest
from agent_harness import journal, of_type
from fake_mcp import (
    BAD_REQUEST,
    BAD_VERSION,
    CANCELLED,
    DISCOVER,
    EXIT,
    HANG,
    INITIALIZE,
    INITIALIZED,
    LEGACY_VERSION,
    REJECT_EMPTY,
    REJECT_JSONRPC,
    REJECT_TEXT,
    RPC_ERROR,
    SESSION_ID,
    TOOLS_CALL,
    TOOLS_LIST,
    FakeMcpHttp,
    Record,
    Script,
    requests_of,
    text_tool,
)
from fake_provider import FakeProvider, openai_text
from test_mcp import (
    RUN_ID,
    SEARCH_THEN_DONE,
    child_pids,
    fake_server,
    is_alive,
    mcp_agent,
    run,
    started,
)
from test_mcp_retry import (
    ARGUMENTS,
    ECHOED_ARGUMENTS,
    SERVER,
    TENANT,
    listed,
    listed_search_call,
    on_servers,
    retries_logged,
    retry_logged,
    route_to,
)
from tracing_harness import captured_logs, log_text

from hawser_agents import (
    InMemoryStore,
    McpHttp,
    McpLegacyServer,
    McpServerUnavailable,
    McpStdio,
)
from hawser_agents.mcp import McpFailure, McpOutcome, McpRoute, McpServers
from hawser_agents.mcp.jsonrpc import is_session_id
from hawser_agents.mcp.stdio_transport import StdioTransport
from hawser_agents.stores.contract import DEFAULT_TENANT

SEARCH_TOOL = text_tool("search")
MODERN = Script(tools=[SEARCH_TOOL])
LEGACY = replace(MODERN, era=LEGACY_VERSION)
OLDER_VERSION = "2025-06-18"
SHORT_TIMEOUT_S = 0.2
CONCURRENT_STARTS = 8
MAX_REQUEST_ID_CHARS = 256
MAX_SESSION_ID_CHARS = 1024
INITIALIZE_PARAMS = {
    "protocolVersion": LEGACY_VERSION,
    "capabilities": {},
    "clientInfo": {"name": "hawser-agents", "version": version("hawser-agents")},
}
REFUSED = "does not speak protocol version 2026-07-28 or 2025-11-25"
LEAK_CANARY_SESSION_ID = "canary 5e2b"


def requests_in(records: Sequence[Record]) -> list[Record]:
    return [record for record in records if record.get("method")]


def methods_of(records: Sequence[Record]) -> list[object]:
    return [record["method"] for record in requests_in(records)]


def shorten_handshake_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "hawser_agents.mcp.stdio_transport.LISTING_TIMEOUT_S", SHORT_TIMEOUT_S
    )


def test_stdio_2025_11_25_wire_steps(tmp_path: Path) -> None:
    with fake_server("stdio", tmp_path, LEGACY) as fake:
        outcome = on_servers(fake.server, listed_search_call)
        requests = requests_in(fake.records())

    assert [request["method"] for request in requests] == [
        DISCOVER,
        INITIALIZE,
        INITIALIZED,
        TOOLS_LIST,
        TOOLS_CALL,
    ]
    assert requests[1]["params"] == INITIALIZE_PARAMS
    assert [request["meta"] for request in requests[1:]] == [False] * 4
    assert outcome == ECHOED_ARGUMENTS


ERAS: dict[str, tuple[str, Script, list[str]]] = {
    "modern-stdio": ("stdio", MODERN, [DISCOVER, TOOLS_LIST, TOOLS_CALL]),
    "modern-http": ("http", MODERN, [TOOLS_LIST, TOOLS_CALL]),
    "stdio-2025-11-25": (
        "stdio",
        LEGACY,
        [DISCOVER, INITIALIZE, INITIALIZED, TOOLS_LIST, TOOLS_CALL],
    ),
    "http-2025-11-25-stateful": (
        "http",
        LEGACY,
        [TOOLS_LIST, INITIALIZE, INITIALIZED, TOOLS_LIST, TOOLS_CALL],
    ),
    "http-2025-11-25-stateless": (
        "http",
        replace(LEGACY, stateless=True),
        [TOOLS_LIST, INITIALIZE, INITIALIZED, TOOLS_LIST, TOOLS_CALL],
    ),
}


@pytest.mark.parametrize(
    ("transport", "script", "methods"), ERAS.values(), ids=ERAS.keys()
)
def test_list_and_call_per_era(
    transport: str, script: Script, methods: list[str], tmp_path: Path
) -> None:
    store = InMemoryStore()

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([], reply_to=SEARCH_THEN_DONE) as provider,
    ):
        result = run(mcp_agent(provider, [fake.server], store), started)
        sent = methods_of(fake.records())

    [returned] = of_type(journal(store, RUN_ID), "tool_returned")
    assert returned["output"] == '{"q": "oslo"}'
    assert (result.status, result.output) == ("completed", "Done.")
    assert sent == methods


def test_stdio_probe_without_reply_falls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shorten_handshake_timeouts(monkeypatch)
    script = replace(LEGACY, faults={DISCOVER: HANG})

    with fake_server("stdio", tmp_path, script) as fake:
        docs = on_servers(fake.server, listed)
        sent = methods_of(fake.records())

    assert [doc["mcp"] for doc in docs] == [{"server": SERVER, "tool": "search"}]
    assert sent == [DISCOVER, CANCELLED, INITIALIZE, INITIALIZED, TOOLS_LIST]


@pytest.mark.usefixtures("quick_backoff")
def test_stdio_respawned_child_is_initialized(tmp_path: Path) -> None:
    script = replace(
        LEGACY, tools=[SEARCH_TOOL, text_tool("crash")], faults={"crash": EXIT}
    )

    async def crash_then_search(servers: McpServers) -> McpOutcome:
        await servers.tool_docs({})
        await servers.call(route_to("crash"), ARGUMENTS, TENANT, {})
        return await servers.call(route_to("search"), ARGUMENTS, TENANT, {})

    with fake_server("stdio", tmp_path, script) as fake:
        outcome = on_servers(fake.server, crash_then_search)
        records = fake.records()

    starts = [index for index, record in enumerate(records) if "pid" in record]
    assert len(starts) == 2
    assert methods_of(records[starts[1] :]) == [INITIALIZE, INITIALIZED, TOOLS_CALL]
    assert len(requests_of(records, DISCOVER)) == 1
    assert outcome == ECHOED_ARGUMENTS


HANDSHAKE_FAILURES: dict[str, tuple[Script, type[Exception]]] = {
    "error_answer": (replace(LEGACY, faults={INITIALIZE: RPC_ERROR}), McpLegacyServer),
    "older_version": (
        replace(LEGACY, initialize_version=OLDER_VERSION),
        McpLegacyServer,
    ),
    "no_reply": (replace(LEGACY, faults={INITIALIZE: HANG}), McpServerUnavailable),
}


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("script", "error"), HANDSHAKE_FAILURES.values(), ids=HANDSHAKE_FAILURES.keys()
)
def test_stdio_handshake_failure_kills_child(
    script: Script,
    error: type[Exception],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shorten_handshake_timeouts(monkeypatch)

    with fake_server("stdio", tmp_path, script) as fake:

        async def children_alive_after_failed_start(
            servers: McpServers,
        ) -> list[bool]:
            with pytest.raises(error):
                await servers.tool_docs({})
            return [is_alive(pid) for pid in child_pids(fake)]

        alive = on_servers(fake.server, children_alive_after_failed_start)

    assert alive
    assert not any(alive)


def test_stdio_server_requests_answered(tmp_path: Path) -> None:
    longest_id = "p" * MAX_REQUEST_ID_CHARS
    script = replace(
        LEGACY,
        server_requests=[
            {"jsonrpc": "2.0", "id": longest_id, "method": "ping"},
            {"jsonrpc": "2.0", "id": 41, "method": "sampling/createMessage"},
            {"jsonrpc": "2.0", "id": longest_id + "p", "method": "ping"},
        ],
    )

    with fake_server("stdio", tmp_path, script) as fake:
        outcome = on_servers(fake.server, listed_search_call)
        replies = [record["reply"] for record in fake.records() if "reply" in record]

    assert replies == [
        {"jsonrpc": "2.0", "id": longest_id, "result": {}},
        {
            "jsonrpc": "2.0",
            "id": 41,
            "error": {"code": -32601, "message": "Method not found"},
        },
    ]
    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.parametrize("body", [REJECT_EMPTY, REJECT_TEXT, REJECT_JSONRPC])
def test_http_non_modern_400_falls_back(body: str) -> None:
    with FakeMcpHttp(replace(LEGACY, rejection=body)) as fake, captured_logs() as logs:
        docs = on_servers(McpHttp(SERVER, fake.url), listed)
        sent = methods_of(fake.records)

    assert [doc["mcp"] for doc in docs] == [{"server": SERVER, "tool": "search"}]
    assert sent == [TOOLS_LIST, INITIALIZE, INITIALIZED, TOOLS_LIST]
    assert retries_logged(logs) == [retry_logged(TOOLS_LIST, 2, "unsent")]


@pytest.mark.usefixtures("quick_backoff")
def test_http_modern_400_stays_modern() -> None:
    with FakeMcpHttp(replace(MODERN, faults={TOOLS_LIST: BAD_VERSION})) as fake:
        with pytest.raises(McpServerUnavailable):
            on_servers(McpHttp(SERVER, fake.url), listed)
        initializes = requests_of(fake.records, INITIALIZE)

    assert initializes == []


def test_http_era_fixed_after_first_modern_answer() -> None:
    with FakeMcpHttp(replace(MODERN, faults={"search": BAD_REQUEST})) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        initializes = requests_of(fake.records, INITIALIZE)

    assert outcome == McpFailure(
        "MCP error -32000: Bad Request: No valid session ID provided"
    )
    assert initializes == []


def after_initialize(records: Sequence[Record]) -> list[Record]:
    requests = requests_in(records)
    return requests[methods_of(requests).index(INITIALIZE) + 1 :]


def mcp_headers(request: Record) -> dict[str, str]:
    return {
        name: value
        for name, value in cast(dict[str, str], request["headers"]).items()
        if name.startswith("mcp-")
    }


def test_http_legacy_request_headers() -> None:
    route = McpRoute(
        SERVER,
        "search",
        {"Mcp-Method": TOOLS_CALL, "Mcp-Name": "search", "Mcp-Param-Region": "eu"},
    )

    async def listed_then_called(servers: McpServers) -> McpOutcome:
        await servers.tool_docs({})
        return await servers.call(route, ARGUMENTS, TENANT, {})

    with FakeMcpHttp(LEGACY) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_then_called)
        sent = after_initialize(fake.records)

    assert methods_of(sent) == [INITIALIZED, TOOLS_LIST, TOOLS_CALL]
    assert [mcp_headers(request) for request in sent] == [
        {"mcp-protocol-version": LEGACY_VERSION, "mcp-session-id": SESSION_ID}
    ] * 3
    assert [request["meta"] for request in sent] == [False] * 3
    assert outcome == ECHOED_ARGUMENTS


def test_http_stateless_legacy_sends_no_session() -> None:
    with FakeMcpHttp(replace(LEGACY, stateless=True)) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        sent = after_initialize(fake.records)

    assert methods_of(sent) == [INITIALIZED, TOOLS_LIST, TOOLS_CALL]
    assert [mcp_headers(request) for request in sent] == [
        {"mcp-protocol-version": LEGACY_VERSION}
    ] * 3
    assert outcome == ECHOED_ARGUMENTS


INVALID_SESSION_IDS = {
    "empty": "",
    "space": "a b",
    "over_max": "s" * (MAX_SESSION_ID_CHARS + 1),
    "non_ascii": "s\u00e9ance",
}


@pytest.mark.parametrize(
    "session_id", INVALID_SESSION_IDS.values(), ids=INVALID_SESSION_IDS.keys()
)
def test_invalid_session_id_rejected(session_id: str) -> None:
    with FakeMcpHttp(replace(LEGACY, session_id=session_id)) as fake:
        with pytest.raises(McpServerUnavailable):
            on_servers(McpHttp(SERVER, fake.url), listed)
        sent = methods_of(fake.records)

    assert sent == [TOOLS_LIST, INITIALIZE]


def error_texts(error: BaseException | None) -> list[str]:
    texts: list[str] = []
    while error is not None:
        texts.append(repr(error))
        error = error.__cause__ or error.__context__
    return texts


def test_invalid_session_id_never_logged() -> None:
    script = replace(LEGACY, session_id=LEAK_CANARY_SESSION_ID)

    with (
        FakeMcpHttp(script) as fake,
        captured_logs() as logs,
        pytest.raises(McpServerUnavailable) as raised,
    ):
        on_servers(McpHttp(SERVER, fake.url), listed)

    texts = [*error_texts(raised.value), *(log_text(record) for record in logs)]
    assert [text for text in texts if LEAK_CANARY_SESSION_ID in text] == []


SESSION_ID_SHAPES = {
    "longest": ("s" * MAX_SESSION_ID_CHARS, True),
    "visible_ascii_edges": ("!~", True),
    "delete_char": ("a\x7fb", False),
}


@pytest.mark.parametrize(
    ("session_id", "valid"), SESSION_ID_SHAPES.values(), ids=SESSION_ID_SHAPES.keys()
)
def test_session_id_shape(session_id: str, valid: bool) -> None:
    assert is_session_id(session_id) is valid


OLDER_SERVERS: dict[str, tuple[str, Script]] = {
    "stdio": ("stdio", replace(LEGACY, initialize_version=OLDER_VERSION)),
    "http": ("http", replace(LEGACY, initialize_version=OLDER_VERSION)),
    "http_404": ("http", replace(MODERN, legacy=True)),
    "http_405": ("http", replace(MODERN, legacy=True, legacy_status=405)),
}


@pytest.mark.parametrize(
    ("transport", "script"), OLDER_SERVERS.values(), ids=OLDER_SERVERS.keys()
)
def test_older_server_refused(transport: str, script: Script, tmp_path: Path) -> None:
    store = InMemoryStore()

    with (
        fake_server(transport, tmp_path, script) as fake,
        FakeProvider([openai_text("Hello.")]) as provider,
        pytest.raises(McpLegacyServer, match=REFUSED),
    ):
        run(mcp_agent(provider, [fake.server], store), started)

    assert asyncio.run(store.load(DEFAULT_TENANT, RUN_ID)) is None
    assert provider.requests == []


def test_era_negotiation_single_flight(tmp_path: Path) -> None:
    with fake_server("stdio", tmp_path, LEGACY) as fake:

        async def negotiate_concurrently() -> None:
            transport = StdioTransport(cast(McpStdio, fake.server))
            try:
                await asyncio.gather(
                    *(transport.negotiate() for _ in range(CONCURRENT_STARTS))
                )
            finally:
                await transport.aclose()

        asyncio.run(negotiate_concurrently())
        records = fake.records()

    assert len(requests_of(records, DISCOVER)) == 1
    assert len(requests_of(records, INITIALIZE)) == 1
