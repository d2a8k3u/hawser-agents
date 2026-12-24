import asyncio
import itertools
import logging
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from typing import Literal

import httpx

from hawser_agents.errors import CoreDefect
from hawser_agents.http_reply import (
    UNENCODED_REPLY_HEADERS,
    ResponseTooLarge,
    capped_chunks,
    is_content_encoded,
    read_capped,
)
from hawser_agents.mcp.config import McpHttp
from hawser_agents.mcp.jsonrpc import (
    INITIALIZE,
    INITIALIZED,
    LEGACY_PROTOCOL_VERSION,
    MAX_SERVER_REQUESTS_PER_STREAM,
    MODERN_ERROR_CODES,
    NOTIFY_TIMEOUT_S,
    PROTOCOL_VERSION,
    RESULT_INVALID,
    SERVER_UNAVAILABLE,
    Era,
    Fault,
    Legacy,
    Reply,
    RpcError,
    Unsent,
    answer,
    cancellation_text,
    client_version,
    error_code,
    initialize_params,
    is_response,
    is_session_id,
    message_in,
    message_text,
    notification_text,
    request_text,
    response_in,
    server_request_reply,
)
from hawser_agents.providers import (
    CLEARTEXT_WITHOUT_ENV_PROXY,
    require_supported_env_proxy,
)
from hawser_agents.stream import SseFramer, SseTooLarge
from hawser_agents.tracing import LogRecord, log_event

MCP_REPLY_FAILED = "mcp_reply_failed"
MCP_SESSION_END_FAILED = "mcp_session_end_failed"
BAD_REQUEST = 400
LEGACY_STATUSES = frozenset({404, 405})
SESSION_ALREADY_ENDED_STATUSES = frozenset({404, 405})
ACCEPTED_MEDIA_TYPES = "application/json, text/event-stream"
EVENT_STREAM = "text/event-stream"
VERSION_HEADER = "mcp-protocol-version"
SESSION_HEADER = "mcp-session-id"
ROUTE_HEADER_PREFIX = "mcp-"
POST_HEADERS: Mapping[str, str] = {
    "content-type": "application/json",
    "accept": ACCEPTED_MEDIA_TYPES,
    **UNENCODED_REPLY_HEADERS,
}
LISTING_CONNECTIONS = 1
MAX_BODY_BYTES = 2 * 1024 * 1024
REQUEST_UNBUILDABLE = "MCP request could not be built"
NOTHING_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)
UNBUILDABLE_REQUEST = (httpx.InvalidURL, httpx.LocalProtocolError)

EraVerdict = Literal["keep", "modern", "fall_back", "legacy"]
ServerRequestHandler = Callable[[Mapping[str, object]], None]


@dataclass(eq=False)
class Session:
    id: str | None = field(repr=False)
    bearer: str | None = field(repr=False)
    answered: bool = False

    def serves(self, bearer: str | None) -> bool:
        return self.id is None or self.bearer == bearer


@dataclass(frozen=True)
class Answered:
    status: int
    reply: Reply | None
    session_id: str | None


def era_verdict(era: Era | None, status: int, reply: Reply | None) -> EraVerdict:
    if era is not None:
        return "keep"
    if reply is not None and error_code(reply.message) in MODERN_ERROR_CODES:
        return "modern"
    if status == BAD_REQUEST:
        return "fall_back"
    if status in LEGACY_STATUSES:
        return "legacy"
    if reply is not None and httpx.codes.is_success(status):
        return "modern"
    return "keep"


class HttpTransport:
    def __init__(self, server: McpHttp) -> None:
        self._name = server.name
        self._url = server.url
        self._ids = itertools.count(1)
        self._era: Era | None = None
        self._session: Session | None = None
        self._opening = asyncio.Lock()
        self._background: set[asyncio.Task[None]] = set()
        self._closed = False
        connections = server.max_in_flight + LISTING_CONNECTIONS
        require_supported_env_proxy()
        self._client = httpx.AsyncClient(
            verify=httpx.create_ssl_context(),
            limits=httpx.Limits(
                max_connections=connections, max_keepalive_connections=connections
            ),
            timeout=httpx.Timeout(None, connect=server.connect_timeout_s),
            follow_redirects=False,
            mounts=CLEARTEXT_WITHOUT_ENV_PROXY,
        )

    async def request(
        self,
        method: str,
        params: Mapping[str, object],
        headers: Mapping[str, str],
        bearer: str | None,
    ) -> Reply:
        era = self._era
        if era == "legacy":
            return await self._session_request(method, params, headers, bearer)
        request_id = next(self._ids)
        answered = await self._posted(
            request_text(request_id, method, params, modern=True),
            _modern_headers(headers, bearer),
            request_id,
            _leave_unanswered,
        )
        verdict = era_verdict(era, answered.status, answered.reply)
        if verdict == "fall_back":
            await self._open_session(bearer)
            raise Unsent
        if verdict == "legacy":
            raise Legacy
        if answered.reply is None:
            raise _unanswered(answered.status)
        if verdict == "modern":
            self._era = "modern"
        return answered.reply

    async def negotiate(self) -> None:
        return None

    async def aclose(self) -> None:
        self._closed = True
        session, self._session = self._session, None
        if self._background:
            await asyncio.wait(self._background)
        if session is not None and session.id is not None:
            await self._ended(session)
        await self._client.aclose()

    def abandon(self) -> None:
        return None

    async def _session_request(
        self,
        method: str,
        params: Mapping[str, object],
        headers: Mapping[str, str],
        bearer: str | None,
    ) -> Reply:
        session = await self._session_for(bearer)
        request_id = next(self._ids)
        notice_headers = _legacy_headers(session, {}, bearer)
        try:
            answered = await self._posted(
                request_text(request_id, method, params, modern=False),
                _legacy_headers(session, headers, bearer),
                request_id,
                self._server_request_handler(notice_headers),
            )
        except asyncio.CancelledError:
            self._in_background(
                self._cancel_notified(cancellation_text(request_id), notice_headers)
            )
            raise
        if session.id is not None and answered.status == httpx.codes.NOT_FOUND:
            if self._session is session:
                self._session = None
            raise Unsent if session.answered else Fault(SERVER_UNAVAILABLE)
        if answered.reply is None:
            raise _unanswered(answered.status)
        session.answered = True
        return answered.reply

    async def _open_session(self, bearer: str | None) -> None:
        async with self._opening:
            if self._era is not None:
                return
            self._session = await self._opened_session(bearer)
            self._era = "legacy"

    async def _session_for(self, bearer: str | None) -> Session:
        async with self._opening:
            held = self._session
            if held is not None and held.serves(bearer):
                return held
            opened = await self._opened_session(bearer)
            self._session = opened
            if held is not None:
                self._in_background(self._ended(held))
            return opened

    def _server_request_handler(
        self, reply_headers: Mapping[str, str]
    ) -> ServerRequestHandler:
        replies = itertools.count(1)

        def answer_server_request(message: Mapping[str, object]) -> None:
            reply = server_request_reply(message)
            if reply is None:
                return
            if next(replies) > MAX_SERVER_REQUESTS_PER_STREAM:
                raise Fault(RESULT_INVALID)
            self._in_background(self._replied(message_text(reply), reply_headers))

        return answer_server_request

    def _in_background(self, post: Coroutine[object, object, None]) -> None:
        if self._closed:
            post.close()
            return
        posting = asyncio.ensure_future(post)
        self._background.add(posting)
        posting.add_done_callback(self._background.discard)

    async def _cancel_notified(
        self, content: bytes, headers: Mapping[str, str]
    ) -> None:
        with suppress(Fault):
            await self._notified(content, headers)

    async def _replied(self, content: bytes, headers: Mapping[str, str]) -> None:
        try:
            await self._notified(content, headers)
        except Fault:
            self._warn(MCP_REPLY_FAILED)

    async def _ended(self, session: Session) -> None:
        try:
            status = await self._status_of("DELETE", _end_headers(session), None)
            ended = _is_session_end(status)
        except Fault:
            ended = False
        if not ended:
            self._warn(MCP_SESSION_END_FAILED)

    def _warn(self, event: str) -> None:
        log_event(LogRecord(logging.WARNING, event, {"server": self._name}))

    async def _opened_session(self, bearer: str | None) -> Session:
        request_id = next(self._ids)
        answered = await self._posted(
            request_text(
                request_id,
                INITIALIZE,
                initialize_params(client_version()),
                modern=False,
            ),
            {**POST_HEADERS, **_authorization(bearer)},
            request_id,
            _leave_unanswered,
        )
        if answered.reply is None:
            raise _unanswered(answered.status)
        initialized = answer(answered.reply)
        if isinstance(initialized, RpcError):
            raise Legacy
        if initialized.get("protocolVersion") != LEGACY_PROTOCOL_VERSION:
            raise Legacy
        if answered.session_id is not None and not is_session_id(answered.session_id):
            raise Fault(RESULT_INVALID)
        session = Session(answered.session_id, bearer)
        await self._notified(
            notification_text(INITIALIZED, {}), _legacy_headers(session, {}, bearer)
        )
        return session

    async def _posted(
        self,
        content: bytes,
        headers: Mapping[str, str],
        request_id: int,
        on_server_request: ServerRequestHandler,
    ) -> Answered:
        with _classified_failures():
            request = self._client.build_request(
                "POST", self._url, headers=headers, content=content
            )
            response = await self._client.send(request, stream=True)
            try:
                return Answered(
                    response.status_code,
                    await _reply_of(response, request_id, on_server_request),
                    response.headers.get(SESSION_HEADER),
                )
            finally:
                await response.aclose()

    async def _notified(self, content: bytes, headers: Mapping[str, str]) -> None:
        status = await self._status_of("POST", headers, content)
        if not httpx.codes.is_success(status):
            raise Fault(SERVER_UNAVAILABLE)

    async def _status_of(
        self, verb: str, headers: Mapping[str, str], content: bytes | None
    ) -> int:
        try:
            async with asyncio.timeout(NOTIFY_TIMEOUT_S):
                with _classified_failures():
                    request = self._client.build_request(
                        verb, self._url, headers=headers, content=content
                    )
                    response = await self._client.send(request, stream=True)
                    await response.aclose()
                    return response.status_code
        except TimeoutError:
            raise Fault(SERVER_UNAVAILABLE) from None


@contextmanager
def _classified_failures() -> Iterator[None]:
    try:
        yield
    except NOTHING_SENT:
        raise Unsent from None
    except UNBUILDABLE_REQUEST:
        raise CoreDefect(REQUEST_UNBUILDABLE) from None
    except httpx.HTTPError:
        raise Fault(SERVER_UNAVAILABLE) from None


def _authorization(bearer: str | None) -> Mapping[str, str]:
    return {} if bearer is None else {"authorization": f"Bearer {bearer}"}


def _modern_headers(route: Mapping[str, str], bearer: str | None) -> dict[str, str]:
    return {
        **route,
        **POST_HEADERS,
        VERSION_HEADER: PROTOCOL_VERSION,
        **_authorization(bearer),
    }


def _legacy_headers(
    session: Session, route: Mapping[str, str], bearer: str | None
) -> dict[str, str]:
    kept = {
        name: value
        for name, value in route.items()
        if not name.lower().startswith(ROUTE_HEADER_PREFIX)
    }
    return {
        **kept,
        **POST_HEADERS,
        VERSION_HEADER: LEGACY_PROTOCOL_VERSION,
        **_session_header(session),
        **_authorization(bearer),
    }


def _session_header(session: Session) -> Mapping[str, str]:
    return {} if session.id is None else {SESSION_HEADER: session.id}


def _end_headers(session: Session) -> dict[str, str]:
    return {
        VERSION_HEADER: LEGACY_PROTOCOL_VERSION,
        **_session_header(session),
        **_authorization(session.bearer),
    }


def _is_session_end(status: int) -> bool:
    return httpx.codes.is_success(status) or status in SESSION_ALREADY_ENDED_STATUSES


def _leave_unanswered(message: Mapping[str, object]) -> None:
    return None


def _unanswered(status: int) -> Fault:
    return Fault(
        RESULT_INVALID if httpx.codes.is_success(status) else SERVER_UNAVAILABLE
    )


async def _read_body(response: httpx.Response) -> bytes:
    try:
        return await read_capped(response, MAX_BODY_BYTES)
    except ResponseTooLarge:
        raise Fault(RESULT_INVALID) from None


async def _event_stream_data(response: httpx.Response) -> AsyncIterator[bytes]:
    framer = SseFramer()
    try:
        async for chunk in capped_chunks(response, MAX_BODY_BYTES):
            for event in framer.feed(chunk):
                yield event.data.encode()
    except (ResponseTooLarge, SseTooLarge):
        raise Fault(RESULT_INVALID) from None


def _answers_post(message: Mapping[str, object], request_id: int) -> bool:
    answered = message.get("id")
    return answered == request_id or (answered is None and "error" in message)


async def _reply_of(
    response: httpx.Response, request_id: int, on_server_request: ServerRequestHandler
) -> Reply | None:
    if response.is_success and is_content_encoded(response):
        raise Fault(RESULT_INVALID)
    media_type = response.headers.get("content-type", "").partition(";")[0].strip()
    if response.is_success and media_type.lower() == EVENT_STREAM:
        async for payload in _event_stream_data(response):
            message = message_in(payload)
            if message is None:
                continue
            if not is_response(message):
                on_server_request(message)
            elif message.get("id") == request_id:
                return Reply(message, len(payload))
        raise Fault(SERVER_UNAVAILABLE)
    body = await _read_body(response)
    message = response_in(body)
    if message is not None and _answers_post(message, request_id):
        return Reply(message, len(body))
    return None
