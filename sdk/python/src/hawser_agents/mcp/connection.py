import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass

from hawser_agents.core import CoreRejected, call_json, doc_object, doc_string
from hawser_agents.errors import McpLegacyServer, McpServerUnavailable, StartError
from hawser_agents.mcp.config import McpHttp, McpServer
from hawser_agents.mcp.fair_queue import ServerQueue
from hawser_agents.mcp.http_transport import HttpTransport
from hawser_agents.mcp.jsonrpc import (
    HEADER_MISMATCH,
    INVALID_PARAMS,
    RESULT_INVALID,
    SERVER_UNAVAILABLE,
    SUPPORTED_VERSIONS,
    TOOLS_CALL,
    TOOLS_LIST,
    Fault,
    Legacy,
    Reply,
    RpcError,
    Transport,
    Unsent,
    answer,
)
from hawser_agents.mcp.listing import (
    DEFAULT_TOOL_SETTINGS,
    LISTING_BUDGET_S,
    Listing,
    fetch_listing,
)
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
from hawser_agents.mcp.retry import RetryReason, retry_delay_s, retry_delay_within_s
from hawser_agents.mcp.stdio_transport import StdioTransport
from hawser_agents.tracing import LogFields, LogRecord, log_event

MCP_TOOL_DROPPED = "mcp_tool_dropped"
MCP_RETRIED = "mcp_retried"
MAX_RESULT_BYTES = 1024 * 1024


@dataclass(frozen=True)
class _RetryTerms:
    method: str
    tool: str | None
    idempotent: bool
    deadline_at: float


@dataclass(frozen=True)
class _HeaderMismatch:
    failure: McpFailure


def _is_being_cancelled() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def _listed_tool(doc: Mapping[str, object]) -> str:
    route = doc_object(doc.get("mcp"), "mcp_tools.tools[].mcp")
    return doc_string(route.get("tool"), "mcp_tools.tools[].mcp.tool")


def _recomputed_headers(
    listing: Listing, tool: str, arguments: Mapping[str, object]
) -> dict[str, str] | None:
    doc = next((doc for doc in listing.docs if _listed_tool(doc) == tool), None)
    if doc is None:
        return None
    try:
        recomputed = call_json(
            {
                "type": "mcp_headers",
                "tool": tool,
                "parameters": doc.get("parameters"),
                "arguments": arguments,
            }
        )
    except CoreRejected:
        return None
    headers = doc_object(recomputed.get("headers"), "mcp_headers.headers")
    return {
        name: doc_string(value, "mcp_headers.headers[]")
        for name, value in headers.items()
    }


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
        self._closed = False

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
        deadline_at = asyncio.get_running_loop().time() + self._server.call_timeout_s
        try:
            async with asyncio.timeout_at(deadline_at):
                return await self._called(route, arguments, tenant, bearer, deadline_at)
        except TimeoutError:
            return McpTimedOut()
        except Fault as fault:
            return McpFailure(fault.message)

    async def aclose(self) -> None:
        self._closed = True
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
            raise McpLegacyServer(self._server.name, SUPPORTED_VERSIONS) from None
        except Fault as fault:
            raise McpServerUnavailable(self._server.name) from fault

    async def _called(
        self,
        route: McpRoute,
        arguments: Mapping[str, object],
        tenant: str,
        bearer: str | None,
        deadline_at: float,
    ) -> McpResult:
        held = self._listing
        held_lists_tool = held is not None and route.tool in held.names
        if not held_lists_tool and not await self._relists(route.tool, bearer):
            return McpFailure(TOOL_UNAVAILABLE)
        setting = self._server.tools.get(route.tool, DEFAULT_TOOL_SETTINGS)
        terms = _RetryTerms(
            method=TOOLS_CALL,
            tool=route.tool,
            idempotent=setting.idempotent and not route.at_most_once,
            deadline_at=deadline_at,
        )
        headers = route.headers
        attempt = 1
        while True:
            try:
                async with self._queue.slot(tenant):
                    reply = await self._transport.request(
                        TOOLS_CALL,
                        {"name": route.tool, "arguments": arguments},
                        headers,
                        bearer,
                    )
            except Fault as fault:
                if not await self._retries(fault, attempt, terms):
                    raise
            else:
                outcome = await self._outcome(reply, route.tool, bearer)
                if not isinstance(outcome, _HeaderMismatch):
                    return outcome
                resend = await self._headers_to_resend(
                    outcome.failure,
                    route.tool,
                    arguments,
                    headers,
                    bearer,
                    attempt,
                    terms,
                )
                if isinstance(resend, McpFailure):
                    return resend
                headers = resend
            attempt += 1

    async def _outcome(
        self, reply: Reply, tool: str, bearer: str | None
    ) -> McpResult | _HeaderMismatch:
        if reply.size > MAX_RESULT_BYTES:
            return McpFailure(RESULT_INVALID)
        reply_answer = answer(reply)
        if not isinstance(reply_answer, RpcError):
            return tool_outcome(reply_answer)
        unknown_tool_or_arguments = reply_answer.code == INVALID_PARAMS
        if unknown_tool_or_arguments and not await self._relists(tool, bearer):
            return McpFailure(TOOL_UNAVAILABLE)
        failure = McpFailure(
            capped(f"MCP error {reply_answer.code}: {reply_answer.message}")
        )
        if reply_answer.code == HEADER_MISMATCH:
            return _HeaderMismatch(failure)
        return failure

    async def _headers_to_resend(
        self,
        mismatch: McpFailure,
        tool: str,
        arguments: Mapping[str, object],
        sent: Mapping[str, str],
        bearer: str | None,
        attempt: int,
        terms: _RetryTerms,
    ) -> Mapping[str, str] | McpFailure:
        resend_delay_s = retry_delay_s(attempt, "header_mismatch", terms.idempotent)
        if self._closed or resend_delay_s is None:
            return mismatch
        listing = await self._relisted(bearer)
        if tool not in listing.names:
            return McpFailure(TOOL_UNAVAILABLE)
        relisted = _recomputed_headers(listing, tool, arguments)
        if relisted is None or relisted == dict(sent):
            return mismatch
        if not await self._backs_off(attempt, "header_mismatch", terms):
            return mismatch
        return relisted

    async def _retries(self, fault: Fault, attempt: int, terms: _RetryTerms) -> bool:
        reason = self._retry_reason(fault)
        return reason is not None and await self._backs_off(attempt, reason, terms)

    def _retry_reason(self, fault: Fault) -> RetryReason | None:
        if _is_being_cancelled():
            raise asyncio.CancelledError
        if self._closed or isinstance(fault, Legacy):
            return None
        if isinstance(fault, Unsent):
            return "unsent"
        return "unavailable" if fault.message == SERVER_UNAVAILABLE else None

    async def _backs_off(
        self, attempt: int, reason: RetryReason, terms: _RetryTerms
    ) -> bool:
        remaining_s = terms.deadline_at - asyncio.get_running_loop().time()
        delay_s = retry_delay_within_s(attempt, reason, terms.idempotent, remaining_s)
        if delay_s is None:
            return False
        fields: LogFields = {"server": self._server.name, "method": terms.method}
        if terms.tool is not None:
            fields["tool"] = terms.tool
        fields["attempt"] = attempt + 1
        fields["reason"] = reason
        log_event(LogRecord(logging.WARNING, MCP_RETRIED, fields))
        await asyncio.sleep(delay_s)
        return not self._closed

    async def _relists(self, tool: str, bearer: str | None) -> bool:
        return tool in (await self._relisted(bearer)).names

    async def _relisted(self, bearer: str | None) -> Listing:
        if self._relisting is None:
            self._relisting = asyncio.ensure_future(self._listed(bearer))
            self._relisting.add_done_callback(self._hold_listing)
        relisting = self._relisting
        try:
            return await asyncio.shield(relisting)
        except asyncio.CancelledError:
            if relisting.cancelled() and not _is_being_cancelled():
                raise Fault(SERVER_UNAVAILABLE) from None
            raise

    async def _listed(self, bearer: str | None) -> Listing:
        deadline_at = asyncio.get_running_loop().time() + LISTING_BUDGET_S
        terms = _RetryTerms(
            method=TOOLS_LIST, tool=None, idempotent=True, deadline_at=deadline_at
        )
        attempt = 1
        try:
            async with asyncio.timeout_at(deadline_at):
                while True:
                    try:
                        return await fetch_listing(
                            self._transport, self._server, bearer
                        )
                    except Fault as fault:
                        if not await self._retries(fault, attempt, terms):
                            raise
                    attempt += 1
        except TimeoutError:
            raise Fault(SERVER_UNAVAILABLE) from None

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
