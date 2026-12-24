import itertools
from collections.abc import AsyncIterator, Mapping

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
    PROTOCOL_VERSION,
    RESULT_INVALID,
    SERVER_UNAVAILABLE,
    Fault,
    Legacy,
    Reply,
    Unsent,
    request_text,
    response_in,
)
from hawser_agents.providers import (
    CLEARTEXT_WITHOUT_ENV_PROXY,
    require_supported_env_proxy,
)
from hawser_agents.stream import SseFramer, SseTooLarge

LEGACY_STATUSES = frozenset({400, 404, 405})
ACCEPTED_MEDIA_TYPES = "application/json, text/event-stream"
EVENT_STREAM = "text/event-stream"
LISTING_CONNECTIONS = 1
MAX_BODY_BYTES = 2 * 1024 * 1024
REQUEST_UNBUILDABLE = "MCP request could not be built"
NOTHING_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)
UNBUILDABLE_REQUEST = (httpx.InvalidURL, httpx.LocalProtocolError)


class HttpTransport:
    def __init__(self, server: McpHttp) -> None:
        self._url = server.url
        self._ids = itertools.count(1)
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
        request_id = next(self._ids)
        authorization = {} if bearer is None else {"authorization": f"Bearer {bearer}"}
        try:
            request = self._client.build_request(
                "POST",
                self._url,
                headers={
                    **headers,
                    "content-type": "application/json",
                    "accept": ACCEPTED_MEDIA_TYPES,
                    **UNENCODED_REPLY_HEADERS,
                    "mcp-protocol-version": PROTOCOL_VERSION,
                    **authorization,
                },
                content=request_text(request_id, method, params),
            )
            response = await self._client.send(request, stream=True)
            try:
                return await _http_reply(response, request_id)
            finally:
                await response.aclose()
        except NOTHING_SENT:
            raise Unsent from None
        except UNBUILDABLE_REQUEST:
            raise CoreDefect(REQUEST_UNBUILDABLE) from None
        except httpx.HTTPError:
            raise Fault(SERVER_UNAVAILABLE) from None

    async def confirm_modern(self) -> None:
        return None

    async def aclose(self) -> None:
        await self._client.aclose()

    def abandon(self) -> None:
        return None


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


async def _http_reply(response: httpx.Response, request_id: int) -> Reply:
    if response.is_success and is_content_encoded(response):
        raise Fault(RESULT_INVALID)
    media_type = response.headers.get("content-type", "").partition(";")[0].strip()
    if response.is_success and media_type.lower() == EVENT_STREAM:
        async for payload in _event_stream_data(response):
            message = response_in(payload)
            if message is not None and message.get("id") == request_id:
                return Reply(message, len(payload))
        raise Fault(SERVER_UNAVAILABLE)
    body = await _read_body(response)
    message = response_in(body)
    if message is not None and _answers_post(message, request_id):
        return Reply(message, len(body))
    if response.status_code in LEGACY_STATUSES:
        raise Legacy
    raise Fault(RESULT_INVALID if response.is_success else SERVER_UNAVAILABLE)
