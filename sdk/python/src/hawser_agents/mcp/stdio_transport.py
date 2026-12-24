import asyncio
import itertools
import logging
import os
import sys
import threading
from collections.abc import AsyncIterator, Mapping
from contextlib import suppress

from hawser_agents.errors import CoreDefect
from hawser_agents.mcp.config import McpStdio
from hawser_agents.mcp.jsonrpc import (
    DISCOVER,
    LISTING_TIMEOUT_S,
    MODERN_ERROR_CODES,
    PROTOCOL_VERSION,
    SERVER_UNAVAILABLE,
    Fault,
    Legacy,
    Reply,
    RpcError,
    Unsent,
    answer,
    cancellation_text,
    request_text,
    response_in,
)
from hawser_agents.tracing import LogFields, LogRecord, log_event

MCP_SERVER_RESTARTED = "mcp_server_restarted"
RESPAWN_BACKOFF_BASE_S = 1.0
RESPAWN_BACKOFF_CAP_S = 30.0
MAX_LINE_BYTES = 2 * 1024 * 1024
READ_CHUNK_BYTES = 64 * 1024
EXIT_GRACE_S = 2
INHERITED_ENVIRONMENT = ("PATH", "HOME", "LANG")
OVERSIZED_REPLY = Reply({}, MAX_LINE_BYTES + 1)
REAPER_THREAD_NAME = "hawser-agents-reaper"


if sys.platform == "linux":

    def _reap(pidfd: int) -> None:
        try:
            with suppress(ChildProcessError):
                os.waitid(os.P_PIDFD, pidfd, os.WEXITED)
        finally:
            os.close(pidfd)

    def _reap_in_background(pid: int) -> None:
        try:
            pidfd = os.pidfd_open(pid)
        except ProcessLookupError:
            return
        threading.Thread(
            target=_reap, args=(pidfd,), name=REAPER_THREAD_NAME, daemon=True
        ).start()

else:

    def _reap_in_background(pid: int) -> None:
        return


class OversizedLine:
    pass


OVERSIZED_LINE = OversizedLine()


async def lines_within(
    stream: asyncio.StreamReader, max_bytes: int
) -> AsyncIterator[bytes | OversizedLine]:
    unread = bytearray()
    inside_oversized_line = False
    while chunk := await stream.read(READ_CHUNK_BYTES):
        unread += chunk
        while (end := unread.find(b"\n")) >= 0:
            line = bytes(unread[:end])
            del unread[: end + 1]
            if inside_oversized_line:
                inside_oversized_line = False
            elif len(line) > max_bytes:
                yield OVERSIZED_LINE
            else:
                yield line
        if len(unread) > max_bytes:
            unread.clear()
            if not inside_oversized_line:
                inside_oversized_line = True
                yield OVERSIZED_LINE


def next_backoff_s(previous_s: float, answered: bool) -> float:
    if answered or not previous_s:
        return RESPAWN_BACKOFF_BASE_S
    return min(previous_s * 2, RESPAWN_BACKOFF_CAP_S)


async def _discard(stream: asyncio.StreamReader) -> None:
    while await stream.read(READ_CHUNK_BYTES):
        pass


async def _exited_within(process: asyncio.subprocess.Process, seconds: float) -> bool:
    try:
        async with asyncio.timeout(seconds):
            await process.wait()
    except TimeoutError:
        return False
    return True


async def _stopped(process: asyncio.subprocess.Process) -> int:
    if process.stdin is not None:
        process.stdin.close()
    for escalate in (process.terminate, process.kill):
        if await _exited_within(process, EXIT_GRACE_S):
            break
        with suppress(ProcessLookupError):
            escalate()
    return await process.wait()


class _Child:
    def __init__(
        self,
        process: asyncio.subprocess.Process,
        stdin: asyncio.StreamWriter,
        stdout: asyncio.StreamReader,
        stderr: asyncio.StreamReader,
    ) -> None:
        self.gone = False
        self.gone_at = 0.0
        self.answered = False
        self._process = process
        self._stdin = stdin
        self._waiting: dict[int, asyncio.Future[Reply | None]] = {}
        self._tasks = (
            asyncio.ensure_future(self._deliver_replies(stdout)),
            asyncio.ensure_future(_discard(stderr)),
        )

    async def exchange(self, request_id: int, request: bytes) -> Reply:
        if self.gone:
            raise Unsent
        reply: asyncio.Future[Reply | None] = asyncio.get_running_loop().create_future()
        self._waiting[request_id] = reply
        try:
            self._stdin.write(request + b"\n")
            await self._stdin.drain()
            delivered = await reply
        except asyncio.CancelledError:
            self._stdin.write(cancellation_text(request_id) + b"\n")
            raise
        except (BrokenPipeError, ConnectionResetError):
            raise Fault(SERVER_UNAVAILABLE) from None
        finally:
            del self._waiting[request_id]
        if delivered is None:
            raise Fault(SERVER_UNAVAILABLE)
        return delivered

    async def retired(self) -> int:
        exit_code = await _stopped(self._process)
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        return exit_code

    def kill(self) -> None:
        _reap_in_background(self._process.pid)
        with suppress(ProcessLookupError):
            self._process.kill()

    async def _deliver_replies(self, stdout: asyncio.StreamReader) -> None:
        loop = asyncio.get_running_loop()
        try:
            async for line in lines_within(stdout, MAX_LINE_BYTES):
                if isinstance(line, OversizedLine):
                    self._answer_waiting(OVERSIZED_REPLY)
                    continue
                message = response_in(line)
                request_id = None if message is None else message.get("id")
                if message is None or not isinstance(request_id, int):
                    continue
                reply = self._waiting.get(request_id)
                if reply is not None and not reply.done():
                    self.answered = True
                    reply.set_result(Reply(message, len(line)))
        finally:
            self.gone = True
            self.gone_at = loop.time()
            self._answer_waiting(None)

    def _answer_waiting(self, delivery: Reply | None) -> None:
        for reply in self._waiting.values():
            if not reply.done():
                reply.set_result(delivery)


class StdioTransport:
    def __init__(self, server: McpStdio) -> None:
        self._server = server
        self._ids = itertools.count(1)
        self._child: _Child | None = None
        self._spawning = asyncio.Lock()
        self._backoff_s = 0.0
        self._respawn_at = 0.0
        self._unreported_exit_code: int | None = None
        self._confirmed_modern = False

    async def request(
        self,
        method: str,
        params: Mapping[str, object],
        headers: Mapping[str, str],
        bearer: str | None,
    ) -> Reply:
        child = await self._live_child()
        request_id = next(self._ids)
        return await child.exchange(
            request_id, request_text(request_id, method, params)
        )

    async def confirm_modern(self) -> None:
        if self._confirmed_modern:
            return
        try:
            async with asyncio.timeout(LISTING_TIMEOUT_S):
                reply = await self.request(DISCOVER, {}, {}, None)
        except TimeoutError:
            raise Legacy from None
        discovered = answer(reply)
        if isinstance(discovered, RpcError):
            if discovered.code in MODERN_ERROR_CODES:
                raise Fault(SERVER_UNAVAILABLE)
            raise Legacy
        supported = discovered.get("supportedVersions")
        if not isinstance(supported, list) or PROTOCOL_VERSION not in supported:
            raise Fault(SERVER_UNAVAILABLE)
        self._confirmed_modern = True

    async def aclose(self) -> None:
        child, self._child = self._child, None
        if child is not None:
            await child.retired()

    def abandon(self) -> None:
        if self._child is not None:
            self._child.kill()

    async def _live_child(self) -> _Child:
        async with self._spawning:
            if self._child is not None and self._child.gone:
                await self._bury(self._child)
            if self._child is None:
                await self._wait_out_backoff()
                self._child = await self._spawned()
                self._report_restart()
            return self._child

    async def _bury(self, exited: _Child) -> None:
        exit_code = await exited.retired()
        self._child = None
        self._backoff_s = next_backoff_s(self._backoff_s, exited.answered)
        self._respawn_at = exited.gone_at + self._backoff_s
        self._unreported_exit_code = exit_code

    async def _wait_out_backoff(self) -> None:
        remaining_s = self._respawn_at - asyncio.get_running_loop().time()
        if remaining_s > 0:
            await asyncio.sleep(remaining_s)

    def _report_restart(self) -> None:
        exit_code, self._unreported_exit_code = self._unreported_exit_code, None
        if exit_code is None:
            return
        fields: LogFields = {"server": self._server.name, "exit_code": exit_code}
        log_event(LogRecord(logging.WARNING, MCP_SERVER_RESTARTED, fields))

    async def _spawned(self) -> _Child:
        inherited = {
            name: os.environ[name]
            for name in INHERITED_ENVIRONMENT
            if name in os.environ
        }
        try:
            process = await asyncio.create_subprocess_exec(
                self._server.command,
                *self._server.args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env={**inherited, **self._server.env},
            )
        except OSError:
            raise Unsent from None
        if process.stdin is None or process.stdout is None or process.stderr is None:
            raise CoreDefect("MCP stdio child started without its pipes")
        return _Child(process, process.stdin, process.stdout, process.stderr)
