import asyncio
import json
import socket
import sys
import time
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, cast

import pytest
from fake_mcp import DROP, EXIT, FakeMcpHttp, Script, closed_port, text_tool
from fake_provider import CONFORMANCE

from hawser_agents import CoreDefect, McpHttp, McpStdio
from hawser_agents.mcp.http_transport import HttpTransport
from hawser_agents.mcp.jsonrpc import TOOLS_CALL, Fault, Unsent
from hawser_agents.mcp.retry import RetryReason, retry_delay_s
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
def unaccepting_listener() -> Iterator[int]:
    with socket.socket() as listener, ExitStack() as parked:
        listener.bind(("127.0.0.1", 0))
        listener.listen(LISTEN_BACKLOG)
        port: int = listener.getsockname()[1]
        park_until_backlog_full(port, parked)
        yield port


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
