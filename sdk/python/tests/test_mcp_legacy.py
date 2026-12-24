import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from importlib.metadata import version
from pathlib import Path
from typing import Generic, TypeVar, cast

import pytest
from agent_harness import journal, of_type
from fake_mcp import (
    BAD_REQUEST,
    BAD_VERSION,
    CANCELLED,
    DELETE,
    DISCOVER,
    EXIT,
    EXPIRED,
    HANG,
    HELD,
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
    Message,
    Record,
    Script,
    deletes_of,
    replies_of,
    requests_of,
    text_tool,
)
from fake_provider import (
    FakeProvider,
    openai_text,
    openai_tool_calls,
    reply_by_tool_results,
)
from test_mcp import (
    BEARER_CANARY,
    BEARER_ENV,
    RUN_ID,
    SEARCH_THEN_DONE,
    child_pids,
    fake_server,
    is_alive,
    mcp_agent,
    run,
    started,
    until,
)
from test_mcp_retry import (
    ARGUMENTS,
    ECHOED_ARGUMENTS,
    MCP_RETRIED,
    SERVER,
    TENANT,
    UNAVAILABLE,
    events_logged,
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
    McpToolSettings,
)
from hawser_agents.mcp import (
    McpFailure,
    McpOutcome,
    McpRoute,
    McpServers,
    McpTimedOut,
)
from hawser_agents.mcp.jsonrpc import is_session_id
from hawser_agents.mcp.retry import MAX_CALL_ATTEMPTS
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
REOPENED_SESSION_ID = f"{SESSION_ID}-2"
CANARY_SESSION_ID = "canary-session-5e2b"
OPENING_BEARER = "bearer-opening-4d1a"
ROTATED_BEARER = "bearer-rotated-8e3c"
THIRD_BEARER = "bearer-third-6b7d"
OPENER = {SERVER: OPENING_BEARER}
OPENED_SESSION = (SESSION_ID, f"Bearer {OPENING_BEARER}")
ROTATED_SESSION = (REOPENED_SESSION_ID, f"Bearer {ROTATED_BEARER}")
RUNS_PER_BEARER = 4
CALLS_PER_RUN = 5
UNBLOCKED_WITHIN_S = 1.0
MCP_SESSION_END_FAILED = "mcp_session_end_failed"
MCP_REPLY_FAILED = "mcp_reply_failed"
MAX_SERVER_REQUESTS_PER_STREAM = 16
SHORT_CALL_TIMEOUT_S = 0.3
LONG_CALL_TIMEOUT_S = 60
CALL_CANCELLED = "cancelled"
NOTICE_ANSWER_DELAY_S = 0.1
QUICK_NOTIFY_TIMEOUT_S = 0.3
REPLY_HOLD_S = 1.5
PING: Message = {"jsonrpc": "2.0", "id": "ping-1", "method": "ping"}
Outcome = TypeVar("Outcome")


def events_of(records: Sequence[Record], event: str) -> list[Record]:
    return [record for record in records if record.get("event") == event]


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


def header_of(record: Record, name: str) -> str | None:
    return cast(dict[str, str], record["headers"]).get(name)


def session_of(record: Record) -> str | None:
    return header_of(record, "mcp-session-id")


def search_call(servers: McpServers) -> Awaitable[McpOutcome]:
    return servers.call(route_to("search"), ARGUMENTS, TENANT, {})


@pytest.mark.usefixtures("quick_backoff")
def test_session_expiry_reopens_and_resends() -> None:
    with FakeMcpHttp(LEGACY) as fake, captured_logs() as logs:

        async def call_before_and_after_expiry(servers: McpServers) -> McpOutcome:
            await listed_search_call(servers)
            fake.expire_sessions()
            return await search_call(servers)

        outcome = on_servers(McpHttp(SERVER, fake.url), call_before_and_after_expiry)
        records = fake.records

    assert outcome == ECHOED_ARGUMENTS
    assert len(requests_of(records, INITIALIZE)) == 2
    assert [session_of(call) for call in requests_of(records, TOOLS_CALL)] == [
        SESSION_ID,
        SESSION_ID,
        REOPENED_SESSION_ID,
    ]
    assert [retry for retry in retries_logged(logs) if "tool" in retry] == [
        retry_logged(TOOLS_CALL, 2, "unsent", tool="search")
    ]


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("idempotent", "sends"),
    [(False, 2), (True, MAX_CALL_ATTEMPTS)],
    ids=["default", "idempotent"],
)
def test_session_expired_on_every_request_is_unavailable(
    idempotent: bool, sends: int
) -> None:
    settings = {"search": McpToolSettings(idempotent=idempotent)}

    with FakeMcpHttp(replace(LEGACY, faults={"search": EXPIRED})) as fake:
        outcome = on_servers(
            McpHttp(SERVER, fake.url, tools=settings), listed_search_call
        )
        calls = requests_of(fake.records, TOOLS_CALL)

    assert outcome == UNAVAILABLE
    assert len(calls) == sends


@pytest.mark.usefixtures("quick_backoff")
def test_session_expired_before_any_answer_is_replaced_by_the_next_call() -> None:
    with FakeMcpHttp(replace(LEGACY, faults={"search": EXPIRED})) as fake:

        async def call_before_and_after_recovery(
            servers: McpServers,
        ) -> tuple[McpOutcome, McpOutcome]:
            failed = await listed_search_call(servers)
            fake.script.faults = {}
            fake.expire_sessions()
            return failed, await search_call(servers)

        outcomes = on_servers(McpHttp(SERVER, fake.url), call_before_and_after_recovery)

    assert outcomes == (UNAVAILABLE, ECHOED_ARGUMENTS)


@pytest.mark.usefixtures("quick_backoff")
def test_concurrent_expiry_reopens_once() -> None:
    with FakeMcpHttp(LEGACY) as fake:

        async def call_concurrently_after_expiry(
            servers: McpServers,
        ) -> list[McpOutcome]:
            await servers.tool_docs({})
            fake.expire_sessions()
            return await asyncio.gather(
                *(search_call(servers) for _ in range(CONCURRENT_STARTS))
            )

        outcomes = on_servers(McpHttp(SERVER, fake.url), call_concurrently_after_expiry)
        records = fake.records

    sent_on_expired = [
        call
        for call in requests_of(records, TOOLS_CALL)
        if session_of(call) == SESSION_ID
    ]
    assert len(sent_on_expired) == CONCURRENT_STARTS
    assert len(requests_of(records, INITIALIZE)) == 2
    assert outcomes == [ECHOED_ARGUMENTS] * CONCURRENT_STARTS


@dataclass(frozen=True)
class Closed(Generic[Outcome]):
    outcome: Outcome
    close_s: float
    pending_tasks: int


def closed_after(
    server: McpHttp, work: Callable[[McpServers], Awaitable[Outcome]]
) -> Closed[Outcome]:
    async def scenario() -> Closed[Outcome]:
        servers = McpServers([server])
        try:
            outcome = await work(servers)
        except BaseException:
            await servers.aclose()
            raise
        closing_at = time.monotonic()
        await servers.aclose()
        close_s = time.monotonic() - closing_at
        return Closed(outcome, close_s, len(asyncio.all_tasks()) - 1)

    return asyncio.run(scenario())


def session_and_bearer(record: Record) -> tuple[str | None, str | None]:
    return session_of(record), header_of(record, "authorization")


async def listed_by_opener(servers: McpServers) -> None:
    await servers.tool_docs(OPENER)


def search_call_as(servers: McpServers, bearer: str) -> Awaitable[McpOutcome]:
    return servers.call(route_to("search"), ARGUMENTS, TENANT, {SERVER: bearer})


def opener_search_call(servers: McpServers) -> Awaitable[McpOutcome]:
    return search_call_as(servers, OPENING_BEARER)


SESSION_END_FAILED: list[dict[str, object]] = [
    {"event": MCP_SESSION_END_FAILED, "server": SERVER}
]
SESSION_ENDS: dict[str, tuple[int, list[dict[str, object]]]] = {
    "no_content": (204, []),
    "not_found": (404, []),
    "not_allowed": (405, []),
    "server_error": (500, SESSION_END_FAILED),
}


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("status", "failures"), SESSION_ENDS.values(), ids=SESSION_ENDS.keys()
)
def test_aclose_deletes_session_with_opening_bearer(
    status: int, failures: list[dict[str, object]]
) -> None:
    script = replace(LEGACY, delete_status=status)

    with FakeMcpHttp(script) as fake, captured_logs() as logs:
        closed = closed_after(McpHttp(SERVER, fake.url), listed_by_opener)
        deletes = deletes_of(fake.records)

    assert [session_and_bearer(delete) for delete in deletes] == [
        (SESSION_ID, f"Bearer {OPENING_BEARER}")
    ]
    assert events_logged(logs, MCP_SESSION_END_FAILED) == failures
    assert closed.pending_tasks == 0


@pytest.mark.usefixtures("quick_backoff")
def test_stateless_session_sends_no_delete() -> None:
    with FakeMcpHttp(replace(LEGACY, stateless=True)) as fake:
        on_servers(McpHttp(SERVER, fake.url), listed)
        deletes = deletes_of(fake.records)

    assert deletes == []


async def awaited_call(servers: McpServers, fake: FakeMcpHttp) -> object:
    await servers.tool_docs(OPENER)
    return await opener_search_call(servers)


async def called_by_two_bearers(servers: McpServers, fake: FakeMcpHttp) -> object:
    await servers.tool_docs(OPENER)
    return await search_call_as(servers, ROTATED_BEARER)


@pytest.mark.usefixtures("quick_backoff")
def test_stateless_session_serves_every_bearer() -> None:
    with FakeMcpHttp(replace(LEGACY, stateless=True)) as fake:
        outcome = on_servers(
            McpHttp(SERVER, fake.url),
            lambda servers: called_by_two_bearers(servers, fake),
        )
        opened = requests_of(fake.records, INITIALIZE)

    assert outcome == ECHOED_ARGUMENTS
    assert len(opened) == 1


async def cancelled_call(servers: McpServers, fake: FakeMcpHttp) -> object:
    await servers.tool_docs(OPENER)
    calling = asyncio.ensure_future(opener_search_call(servers))
    await until(lambda: requests_of(fake.records, TOOLS_CALL))
    calling.cancel()
    await asyncio.gather(calling, return_exceptions=True)
    return CALL_CANCELLED if calling.cancelled() else calling.result()


Abandon = Callable[[McpServers, FakeMcpHttp], Awaitable[object]]
ABANDONS: dict[str, tuple[float, Abandon, object]] = {
    "timeout": (SHORT_CALL_TIMEOUT_S, awaited_call, McpTimedOut()),
    "cancelled": (LONG_CALL_TIMEOUT_S, cancelled_call, CALL_CANCELLED),
}


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("call_timeout_s", "abandon", "outcome"), ABANDONS.values(), ids=ABANDONS.keys()
)
def test_abandoned_request_sends_cancel_notice(
    call_timeout_s: float, abandon: Abandon, outcome: object
) -> None:
    script = replace(LEGACY, faults={"search": HANG}, delay_s=NOTICE_ANSWER_DELAY_S)

    with FakeMcpHttp(script) as fake:
        closed = closed_after(
            McpHttp(SERVER, fake.url, call_timeout_s=call_timeout_s),
            lambda servers: abandon(servers, fake),
        )
        records = list(fake.records)

    [call] = requests_of(records, TOOLS_CALL)
    notices = requests_of(records, CANCELLED)
    assert [notice["params"] for notice in notices] == [{"requestId": call["id"]}]
    assert [mcp_headers(notice) for notice in notices] == [
        {"mcp-protocol-version": LEGACY_VERSION, "mcp-session-id": SESSION_ID}
    ]
    assert [header_of(notice, "authorization") for notice in notices] == [
        f"Bearer {OPENING_BEARER}"
    ]
    assert closed.outcome == outcome
    assert closed.pending_tasks == 0


HUNG_POSTS: dict[
    str, tuple[Script, Abandon, set[str | None], list[dict[str, object]]]
] = {
    "session_deletes": (
        replace(LEGACY, faults={DELETE: HANG}),
        called_by_two_bearers,
        {SESSION_ID, REOPENED_SESSION_ID},
        SESSION_END_FAILED * 2,
    ),
    "cancel_notice": (
        replace(LEGACY, faults={"search": HANG, CANCELLED: HANG}),
        awaited_call,
        {SESSION_ID},
        [],
    ),
}


@pytest.mark.usefixtures("quick_backoff")
@pytest.mark.parametrize(
    ("script", "work", "ended", "end_failures"),
    HUNG_POSTS.values(),
    ids=HUNG_POSTS.keys(),
)
def test_hung_background_post_ends_within_notify_timeout(
    script: Script,
    work: Abandon,
    ended: set[str | None],
    end_failures: list[dict[str, object]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "hawser_agents.mcp.http_transport.NOTIFY_TIMEOUT_S", QUICK_NOTIFY_TIMEOUT_S
    )

    with FakeMcpHttp(script) as fake, captured_logs() as logs:
        closed = closed_after(
            McpHttp(SERVER, fake.url, call_timeout_s=SHORT_CALL_TIMEOUT_S),
            lambda servers: work(servers, fake),
        )
        deletes = deletes_of(fake.records)

    assert QUICK_NOTIFY_TIMEOUT_S / 2 < closed.close_s < 2 * QUICK_NOTIFY_TIMEOUT_S
    assert {session_of(delete) for delete in deletes} == ended
    assert events_logged(logs, MCP_SESSION_END_FAILED) == end_failures
    assert closed.pending_tasks == 0


def search_over_stream(script: Script) -> tuple[McpOutcome, list[Record]]:
    with FakeMcpHttp(replace(script, sse=True)) as fake:
        outcome = on_servers(McpHttp(SERVER, fake.url), listed_search_call)
        return outcome, replies_of(fake.records)


@pytest.mark.usefixtures("quick_backoff")
def test_ping_on_call_stream_answered_by_post() -> None:
    script = replace(
        LEGACY, sse=True, server_requests=[PING], reply_hold_s=REPLY_HOLD_S
    )

    with FakeMcpHttp(script) as fake:

        async def call_then_see_answered_replies(
            servers: McpServers,
        ) -> tuple[McpOutcome, list[Record]]:
            outcome = await listed_search_call(servers)
            return outcome, events_of(fake.records, "reply_answered")

        outcome, answered_at_return = on_servers(
            McpHttp(SERVER, fake.url), call_then_see_answered_replies
        )
        replies = replies_of(fake.records)

    assert outcome == ECHOED_ARGUMENTS
    assert answered_at_return == []
    assert [reply["reply"] for reply in replies] == [
        {"jsonrpc": "2.0", "id": PING["id"], "result": {}}
    ]
    assert [mcp_headers(reply) for reply in replies] == [
        {"mcp-protocol-version": LEGACY_VERSION, "mcp-session-id": SESSION_ID}
    ]


@pytest.mark.usefixtures("quick_backoff")
def test_unknown_server_request_gets_method_not_found() -> None:
    sampling: Message = {"jsonrpc": "2.0", "id": 41, "method": "sampling/createMessage"}

    outcome, replies = search_over_stream(replace(LEGACY, server_requests=[sampling]))

    assert [reply["reply"] for reply in replies] == [
        {
            "jsonrpc": "2.0",
            "id": 41,
            "error": {"code": -32601, "message": "Method not found"},
        }
    ]
    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.usefixtures("quick_backoff")
def test_server_request_flood_is_invalid() -> None:
    pings: list[Message] = [
        {"jsonrpc": "2.0", "id": number, "method": "ping"}
        for number in range(MAX_SERVER_REQUESTS_PER_STREAM + 1)
    ]

    outcome, replies = search_over_stream(replace(LEGACY, server_requests=pings))

    assert outcome == McpFailure("MCP result invalid")
    assert len(replies) == MAX_SERVER_REQUESTS_PER_STREAM


@pytest.mark.usefixtures("quick_backoff")
def test_reply_post_failure_logged_call_continues() -> None:
    script = replace(LEGACY, server_requests=[PING], reply_status=500)

    with captured_logs() as logs:
        outcome, replies = search_over_stream(script)

    assert events_logged(logs, MCP_REPLY_FAILED) == [
        {"event": MCP_REPLY_FAILED, "server": SERVER}
    ]
    assert len(replies) == 1
    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.usefixtures("quick_backoff")
def test_server_request_id_over_256_chars_ignored() -> None:
    oversized: Message = {
        "jsonrpc": "2.0",
        "id": "p" * (MAX_REQUEST_ID_CHARS + 1),
        "method": "ping",
    }

    outcome, replies = search_over_stream(replace(LEGACY, server_requests=[oversized]))

    assert replies == []
    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.usefixtures("quick_backoff")
def test_rotated_bearer_opens_new_session(monkeypatch: pytest.MonkeyPatch) -> None:
    async def started_run(servers: McpServers) -> McpOutcome:
        bearers = servers.bearers()
        await servers.tool_docs(bearers)
        return await servers.call(route_to("search"), ARGUMENTS, TENANT, bearers)

    with FakeMcpHttp(LEGACY) as fake:

        async def run_before_and_after_rotation(
            servers: McpServers,
        ) -> tuple[McpOutcome, list[Record]]:
            monkeypatch.setenv(BEARER_ENV, OPENING_BEARER)
            await started_run(servers)
            monkeypatch.setenv(BEARER_ENV, ROTATED_BEARER)
            outcome = await started_run(servers)
            return outcome, deletes_of(fake.records)

        outcome, ended_before_close = on_servers(
            McpHttp(SERVER, fake.url, bearer_env=BEARER_ENV),
            run_before_and_after_rotation,
        )
        records = [record for record in fake.records if "headers" in record]

    opened = [
        header_of(request, "authorization")
        for request in requests_of(records, INITIALIZE)
    ]
    ended = deletes_of(records)
    in_session = [record for record in records if session_of(record) is not None]
    assert opened == [f"Bearer {OPENING_BEARER}", f"Bearer {ROTATED_BEARER}"]
    assert ended_before_close == []
    assert len(ended) == 2
    assert {session_and_bearer(delete) for delete in ended} == {
        OPENED_SESSION,
        ROTATED_SESSION,
    }
    assert {session_and_bearer(record) for record in in_session} == {
        OPENED_SESSION,
        ROTATED_SESSION,
    }
    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.usefixtures("quick_backoff")
def test_overlapping_bearers_keep_their_sessions() -> None:
    async def run_calls(servers: McpServers, bearer: str) -> list[McpOutcome]:
        return [await search_call_as(servers, bearer) for _ in range(CALLS_PER_RUN)]

    with FakeMcpHttp(LEGACY) as fake:

        async def overlapping_runs(
            servers: McpServers,
        ) -> tuple[list[McpOutcome], list[Record]]:
            await servers.tool_docs(OPENER)
            runs = await asyncio.gather(
                *(
                    run_calls(servers, bearer)
                    for bearer in (OPENING_BEARER, ROTATED_BEARER)
                    for _ in range(RUNS_PER_BEARER)
                )
            )
            outcomes = [outcome for run_outcomes in runs for outcome in run_outcomes]
            return outcomes, deletes_of(fake.records)

        outcomes, ended_before_close = on_servers(
            McpHttp(SERVER, fake.url), overlapping_runs
        )
        records = fake.records

    calls = requests_of(records, TOOLS_CALL)
    assert len(requests_of(records, INITIALIZE)) == 2
    assert ended_before_close == []
    assert outcomes == [ECHOED_ARGUMENTS] * (2 * RUNS_PER_BEARER * CALLS_PER_RUN)
    assert len(calls) == len(outcomes)
    assert {session_and_bearer(call) for call in calls} == {
        OPENED_SESSION,
        ROTATED_SESSION,
    }


@pytest.mark.usefixtures("quick_backoff")
def test_third_bearer_evicts_least_recently_used_session() -> None:
    script = replace(
        LEGACY, tools=[SEARCH_TOOL, text_tool("slow")], faults={"slow": HELD}
    )

    with FakeMcpHttp(script) as fake:

        async def call_as_third_bearer_during_held_call(
            servers: McpServers,
        ) -> tuple[McpOutcome, list[Record], list[Record]]:
            await servers.tool_docs(OPENER)
            held = asyncio.ensure_future(
                servers.call(route_to("slow"), ARGUMENTS, TENANT, OPENER)
            )
            await until(lambda: requests_of(fake.records, TOOLS_CALL))
            await search_call_as(servers, ROTATED_BEARER)
            await search_call_as(servers, THIRD_BEARER)
            await search_call_as(servers, ROTATED_BEARER)
            ended_while_held = deletes_of(fake.records)
            fake.release_held()
            outcome = await held
            await until(lambda: deletes_of(fake.records))
            return outcome, ended_while_held, deletes_of(fake.records)

        outcome, ended_while_held, ended_before_close = on_servers(
            McpHttp(SERVER, fake.url), call_as_third_bearer_during_held_call
        )
        opened = requests_of(fake.records, INITIALIZE)

    assert len(opened) == 3
    assert ended_while_held == []
    assert outcome == ECHOED_ARGUMENTS
    assert [session_and_bearer(delete) for delete in ended_before_close] == [
        OPENED_SESSION
    ]


@pytest.mark.usefixtures("quick_backoff")
def test_third_bearer_evicts_session_whose_last_request_started_first() -> None:
    with FakeMcpHttp(LEGACY) as fake:

        async def call_as_third_bearer_after_opener_called_again(
            servers: McpServers,
        ) -> list[Record]:
            await servers.tool_docs(OPENER)
            await search_call_as(servers, ROTATED_BEARER)
            await opener_search_call(servers)
            await search_call_as(servers, THIRD_BEARER)
            await until(lambda: deletes_of(fake.records))
            return deletes_of(fake.records)

        ended_before_close = on_servers(
            McpHttp(SERVER, fake.url), call_as_third_bearer_after_opener_called_again
        )

    assert [session_and_bearer(delete) for delete in ended_before_close] == [
        ROTATED_SESSION
    ]


@pytest.mark.usefixtures("quick_backoff")
def test_late_expiry_of_replaced_session_keeps_the_reopened_one() -> None:
    script = replace(
        LEGACY, tools=[SEARCH_TOOL, text_tool("slow")], faults={"slow": HELD}
    )

    with FakeMcpHttp(script) as fake:

        async def call_after_held_call_expires_late(
            servers: McpServers,
        ) -> McpOutcome:
            await servers.tool_docs(OPENER)
            held = asyncio.ensure_future(
                servers.call(route_to("slow"), ARGUMENTS, TENANT, OPENER)
            )
            await until(lambda: requests_of(fake.records, TOOLS_CALL))
            fake.expire_sessions()
            await opener_search_call(servers)
            fake.release_held()
            await held
            return await opener_search_call(servers)

        outcome = on_servers(
            McpHttp(SERVER, fake.url), call_after_held_call_expires_late
        )
        opened = requests_of(fake.records, INITIALIZE)

    assert outcome == ECHOED_ARGUMENTS
    assert len(opened) == 2


@pytest.mark.usefixtures("quick_backoff")
def test_open_for_one_bearer_does_not_block_another() -> None:
    with FakeMcpHttp(replace(LEGACY)) as fake:

        async def call_during_another_open(servers: McpServers) -> McpOutcome:
            await servers.tool_docs(OPENER)
            fake.script.faults = {INITIALIZE: HANG}
            opening = asyncio.ensure_future(search_call_as(servers, ROTATED_BEARER))
            await until(lambda: len(requests_of(fake.records, INITIALIZE)) == 2)
            try:
                async with asyncio.timeout(UNBLOCKED_WITHIN_S):
                    return await opener_search_call(servers)
            finally:
                opening.cancel()
                await asyncio.gather(opening, return_exceptions=True)

        outcome = on_servers(McpHttp(SERVER, fake.url), call_during_another_open)

    assert outcome == ECHOED_ARGUMENTS


@pytest.mark.usefixtures("quick_backoff")
def test_session_id_and_bearer_never_logged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(BEARER_ENV, BEARER_CANARY)
    store = InMemoryStore()
    script = replace(
        LEGACY,
        session_id=CANARY_SESSION_ID,
        tools=[SEARCH_TOOL, text_tool("gone"), text_tool("slow")],
        faults={"gone": EXPIRED, "slow": HANG},
        server_requests=[PING],
        reply_status=500,
        delete_status=500,
    )
    three_calls_then_done = reply_by_tool_results(
        {
            0: openai_tool_calls(("call_search", "docs__search", {"q": "oslo"})),
            1: openai_tool_calls(("call_gone", "docs__gone", {"q": "oslo"})),
            2: openai_tool_calls(("call_slow", "docs__slow", {"q": "oslo"})),
            3: openai_text("Done."),
        }
    )

    with (
        fake_server(
            "http-sse",
            tmp_path,
            script,
            bearer_env=BEARER_ENV,
            call_timeout_s=SHORT_CALL_TIMEOUT_S,
        ) as fake,
        FakeProvider([], reply_to=three_calls_then_done) as provider,
        captured_logs() as logs,
    ):
        run(mcp_agent(provider, [fake.server], store), started)
        ended = deletes_of(fake.records())

    returned = of_type(journal(store, RUN_ID), "tool_returned")
    assert [entry.get("output", entry.get("error")) for entry in returned] == [
        '{"q": "oslo"}',
        {"message": "MCP server unavailable"},
        {"message": "Tool timed out"},
    ]
    assert {record.__dict__.get("event") for record in logs} >= {
        MCP_RETRIED,
        MCP_REPLY_FAILED,
        MCP_SESSION_END_FAILED,
    }
    assert [session_and_bearer(delete) for delete in ended] == [
        (f"{CANARY_SESSION_ID}-3", f"Bearer {BEARER_CANARY}")
    ]
    kept = json.dumps(journal(store, RUN_ID)) + "".join(
        log_text(record) for record in logs
    )
    canaries = (CANARY_SESSION_ID, BEARER_CANARY)
    assert [canary for canary in canaries if canary in kept] == []
