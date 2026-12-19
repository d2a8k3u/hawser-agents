import asyncio
import logging
from collections.abc import Mapping

from hawser_agents.errors import McpLegacyServer, McpServerUnavailable, StartError
from hawser_agents.mcp.config import McpHttp, McpServer
from hawser_agents.mcp.fair_queue import ServerQueue
from hawser_agents.mcp.http_transport import HttpTransport
from hawser_agents.mcp.jsonrpc import (
    INVALID_PARAMS,
    PROTOCOL_VERSION,
    RESULT_INVALID,
    SERVER_UNAVAILABLE,
    TOOLS_CALL,
    Fault,
    Legacy,
    RpcError,
    Transport,
    answer,
)
from hawser_agents.mcp.listing import Listing, fetch_listing
from hawser_agents.mcp.results import (
    TOOL_UNAVAILABLE,
    McpFailure,
    McpOutcome,
    McpResult,
    McpRoute,
    McpTimedOut,
    capped,
    tool_outcome,
)
from hawser_agents.mcp.stdio_transport import StdioTransport
from hawser_agents.tracing import LogFields, LogRecord, log_event

MCP_TOOL_DROPPED = "mcp_tool_dropped"
MAX_RESULT_BYTES = 1024 * 1024


def _is_being_cancelled() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def _transport_of(server: McpServer) -> Transport:
    if isinstance(server, McpHttp):
        return HttpTransport(server)
    return StdioTransport(server)


class Connection:
    def __init__(self, server: McpServer) -> None:
        self._server = server
        self._transport = _transport_of(server)
        self._queue = ServerQueue(server.max_in_flight)
        self._listing: Listing | None = None
        self._relisting: asyncio.Future[Listing] | None = None

    async def tool_docs(self, bearer: str | None) -> tuple[Mapping[str, object], ...]:
        listing = await self._current_listing(bearer)
        unlisted = min(self._server.tools.keys() - listing.names, default=None)
        if unlisted is not None:
            raise StartError(
                f"mcp.{self._server.name}.tools.{unlisted}: "
                "the server lists no such tool"
            )
        return listing.docs

    async def call(
        self,
        route: McpRoute,
        arguments: Mapping[str, object],
        tenant: str,
        bearer: str | None,
    ) -> McpOutcome:
        try:
            async with asyncio.timeout(self._server.call_timeout_s):
                return await self._called(route, arguments, tenant, bearer)
        except TimeoutError:
            return McpTimedOut()
        except Fault as fault:
            return McpFailure(fault.message)

    async def aclose(self) -> None:
        relisting = self._relisting
        if relisting is not None:
            relisting.cancel()
            await asyncio.gather(relisting, return_exceptions=True)
        await self._transport.aclose()

    def abandon(self) -> None:
        self._transport.abandon()

    async def _current_listing(self, bearer: str | None) -> Listing:
        held = self._listing
        if held is not None and asyncio.get_running_loop().time() < held.expires_at:
            return held
        try:
            return await self._relisted(bearer)
        except Legacy:
            raise McpLegacyServer(self._server.name, PROTOCOL_VERSION) from None
        except Fault as fault:
            raise McpServerUnavailable(self._server.name) from fault

    async def _called(
        self,
        route: McpRoute,
        arguments: Mapping[str, object],
        tenant: str,
        bearer: str | None,
    ) -> McpResult:
        held = self._listing
        held_lists_tool = held is not None and route.tool in held.names
        if not held_lists_tool and not await self._relists(route.tool, bearer):
            return McpFailure(TOOL_UNAVAILABLE)
        async with self._queue.slot(tenant):
            reply = await self._transport.request(
                TOOLS_CALL,
                {"name": route.tool, "arguments": arguments},
                route.headers,
                bearer,
            )
        if reply.size > MAX_RESULT_BYTES:
            return McpFailure(RESULT_INVALID)
        reply_answer = answer(reply)
        if not isinstance(reply_answer, RpcError):
            return tool_outcome(reply_answer)
        unknown_tool_or_arguments = reply_answer.code == INVALID_PARAMS
        if unknown_tool_or_arguments and not await self._relists(route.tool, bearer):
            return McpFailure(TOOL_UNAVAILABLE)
        return McpFailure(
            capped(f"MCP error {reply_answer.code}: {reply_answer.message}")
        )

    async def _relists(self, tool: str, bearer: str | None) -> bool:
        return tool in (await self._relisted(bearer)).names

    async def _relisted(self, bearer: str | None) -> Listing:
        if self._relisting is None:
            self._relisting = asyncio.ensure_future(
                fetch_listing(self._transport, self._server, bearer)
            )
            self._relisting.add_done_callback(self._hold_listing)
        relisting = self._relisting
        try:
            return await asyncio.shield(relisting)
        except asyncio.CancelledError:
            if relisting.cancelled() and not _is_being_cancelled():
                raise Fault(SERVER_UNAVAILABLE) from None
            raise

    def _hold_listing(self, relisting: asyncio.Future[Listing]) -> None:
        self._relisting = None
        if relisting.cancelled() or relisting.exception() is not None:
            return
        listing = relisting.result()
        known = self._listing.dropped if self._listing is not None else frozenset()
        for tool, problem in sorted(listing.dropped - known, key=str):
            fields: LogFields = {"server": self._server.name, "problem": problem}
            if tool is not None:
                fields["tool"] = tool
            log_event(LogRecord(logging.WARNING, MCP_TOOL_DROPPED, fields))
        self._listing = listing
