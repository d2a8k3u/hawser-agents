import asyncio
import ipaddress
import math
import os
import random
import time
import urllib.request
import weakref
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import urlsplit

import httpx

from hawser_agents.bounds import at_least_one_in_flight, bounded_seconds
from hawser_agents.errors import CoreDefect, MissingApiKey, StartError
from hawser_agents.http_reply import (
    UNENCODED_REPLY_HEADERS,
    ResponseTooLarge,
    capped_chunks,
    is_content_encoded,
    read_capped,
)
from hawser_agents.stream import (
    ReadPause,
    SseEvent,
    SseFramer,
    SseTooLarge,
    stream_batches,
)

MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_CONNECTIONS_PER_CLIENT = 16
FORWARDED_RESPONSE_HEADERS = ("retry-after", "retry-after-ms", "x-should-retry")
LOOPBACK_HOSTNAME = "localhost"
LOOPBACK_IPV4_NETWORK = ipaddress.IPv4Network("127.0.0.0/8")
LOOPBACK_IPV6_ADDRESS = ipaddress.IPv6Address("::1")
FIRST_VISIBLE_ASCII = "!"
LAST_VISIBLE_ASCII = "~"
CLEARTEXT_WITHOUT_ENV_PROXY: dict[str, httpx.AsyncBaseTransport | None] = {
    "http://": None
}
SUPPORTED_PROXY_SCHEMES = frozenset({"http", "https"})
SCHEMELESS_PROXY_SCHEME = "http"
PROXY_SCHEME_SEPARATOR = "://"
HTTPS_PROXY_VARIABLE_LABELS = {
    "https": "HTTPS_PROXY / https_proxy",
    "all": "ALL_PROXY / all_proxy",
}
MILLISECONDS_PER_SECOND = 1000
NANOSECONDS_PER_MILLISECOND = 1_000_000
RANDOM_BITS = 32

ModelCall = dict[str, object]
StreamBatchSink = Callable[[Sequence[SseEvent], ReadPause], Awaitable[None]]


@dataclass(frozen=True)
class Clock:
    now_ms: Callable[[], int]
    sleep: Callable[[float], Awaitable[None]]
    random_u32: Callable[[], int]


def _wall_clock_ms() -> int:
    return time.time_ns() // NANOSECONDS_PER_MILLISECOND


def _random_u32() -> int:
    return random.getrandbits(RANDOM_BITS)


SYSTEM_CLOCK = Clock(now_ms=_wall_clock_ms, sleep=asyncio.sleep, random_u32=_random_u32)


Auth = Literal["bearer", "none"]
BEARER: Auth = "bearer"
NO_AUTH: Auth = "none"
LOCAL_PROVIDER = "local"
AUTHORIZATION_HEADER = "authorization"
GEMINI_KEY_HEADER = "x-goog-api-key"


@dataclass(frozen=True)
class ProviderConfig:
    base_url: str | None = None
    api_key: str | None = field(default=None, repr=False)
    timeout_s: float = 180
    connect_timeout_s: float = 5
    auth: Auth = BEARER

    def __post_init__(self) -> None:
        bounded_seconds(self.timeout_s, "ProviderConfig.timeout_s")
        bounded_seconds(self.connect_timeout_s, "ProviderConfig.connect_timeout_s")


@dataclass(frozen=True)
class _ProviderEnvironment:
    base_url_variable: str
    api_key_variable: str
    default_base_url: str
    key_header: str = AUTHORIZATION_HEADER


PROVIDER_ENVIRONMENTS = {
    "openai": _ProviderEnvironment(
        "OPENAI_BASE_URL", "OPENAI_API_KEY", "https://api.openai.com/v1"
    ),
    "anthropic": _ProviderEnvironment(
        "ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY", "https://api.anthropic.com"
    ),
    "gemini": _ProviderEnvironment(
        "GEMINI_BASE_URL",
        "GEMINI_API_KEY",
        "https://generativelanguage.googleapis.com",
        GEMINI_KEY_HEADER,
    ),
}
PROVIDER_NAMES = (*PROVIDER_ENVIRONMENTS, LOCAL_PROVIDER)


@dataclass(frozen=True)
class _Endpoint:
    base_url: str
    key_headers: Mapping[str, str] = field(repr=False)


@dataclass(frozen=True)
class _ModelCallEffect:
    provider: str
    path: str
    headers: Mapping[str, str]
    request: str
    delay_ms: int
    stream: bool


@dataclass
class _PooledClient:
    client: httpx.AsyncClient
    in_flight: int = 0


@dataclass(frozen=True)
class _ClientPool:
    members: tuple[_PooledClient, ...]

    def least_loaded(self) -> _PooledClient:
        return min(self.members, key=lambda member: member.in_flight)


@dataclass
class _LoopTransport:
    slots: asyncio.Semaphore
    pools: dict[str, _ClientPool] = field(default_factory=dict)


class _ContentEncodedReply(Exception):
    pass


def is_allowed_base_url(base_url: str) -> bool:
    try:
        parts = urlsplit(base_url)
        host = parts.hostname
    except ValueError:
        return False
    if parts.scheme == "https":
        return True
    return parts.scheme == "http" and host is not None and _is_loopback_host(host)


def _is_loopback_host(host: str) -> bool:
    if host == LOOPBACK_HOSTNAME:
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv4Address):
        return address in LOOPBACK_IPV4_NETWORK
    return address == LOOPBACK_IPV6_ADDRESS


def _is_loopback_url(base_url: str) -> bool:
    host = urlsplit(base_url).hostname
    return host is not None and _is_loopback_host(host)


def has_credentials(base_url: str) -> bool:
    return "@" in urlsplit(base_url).netloc


def is_header_safe_api_key(api_key: str) -> bool:
    return all(FIRST_VISIBLE_ASCII <= char <= LAST_VISIBLE_ASCII for char in api_key)


def _check_header_safe(provider: str, api_key: str) -> None:
    if not is_header_safe_api_key(api_key):
        raise StartError(f"providers.{provider}.api_key: not a valid HTTP header value")


def _checked_base_url(provider: str, base_url: str) -> str:
    if not is_allowed_base_url(base_url):
        raise StartError(f"providers.{provider}.base_url: https required off loopback")
    if has_credentials(base_url):
        raise StartError(f"providers.{provider}.base_url: credentials not allowed")
    return base_url.rstrip("/")


def unsupported_env_proxy(proxies: Mapping[str, str]) -> str | None:
    for key, label in HTTPS_PROXY_VARIABLE_LABELS.items():
        proxy = proxies.get(key)
        if proxy is not None and _proxy_scheme(proxy) not in SUPPORTED_PROXY_SCHEMES:
            return label
    return None


def _proxy_scheme(proxy: str) -> str:
    scheme, separator, _ = proxy.partition(PROXY_SCHEME_SEPARATOR)
    return scheme.lower() if separator else SCHEMELESS_PROXY_SCHEME


def require_supported_env_proxy() -> None:
    label = unsupported_env_proxy(urllib.request.getproxies())
    if label is not None:
        raise StartError(f"{label}: unsupported proxy scheme, use http:// or https://")


def _key_headers(header: str, api_key: str) -> dict[str, str]:
    if header == AUTHORIZATION_HEADER:
        return {header: f"Bearer {api_key}"}
    return {header: api_key}


class Providers:
    def __init__(
        self,
        *,
        openai: ProviderConfig = ProviderConfig(),
        anthropic: ProviderConfig = ProviderConfig(),
        gemini: ProviderConfig = ProviderConfig(),
        local: ProviderConfig = ProviderConfig(),
        max_in_flight: int = 64,
        clock: Clock = SYSTEM_CLOCK,
    ) -> None:
        for name, config in (
            ("openai", openai),
            ("anthropic", anthropic),
            ("gemini", gemini),
            ("local", local),
        ):
            if not isinstance(config, ProviderConfig):
                raise TypeError(
                    f"{name} must be a ProviderConfig, not {type(config).__name__}"
                )
        require_supported_env_proxy()
        self.openai = openai
        self.anthropic = anthropic
        self.gemini = gemini
        self.local = local
        self.max_in_flight = at_least_one_in_flight(max_in_flight)
        self.clock = clock
        self._transports: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, _LoopTransport
        ] = weakref.WeakKeyDictionary()

    def config(self, provider: str) -> ProviderConfig:
        if provider == "openai":
            return self.openai
        if provider == "anthropic":
            return self.anthropic
        if provider == "gemini":
            return self.gemini
        if provider == LOCAL_PROVIDER:
            return self.local
        raise CoreDefect(f"core named an unknown provider {provider!r}")

    def check(self, providers: Iterable[str]) -> None:
        for provider in providers:
            self._endpoint(provider)

    async def call(
        self,
        effect: Mapping[str, object],
        timeout_s: float,
        on_stream: StreamBatchSink | None = None,
    ) -> ModelCall:
        model_call = _model_call_effect(effect)
        if model_call.stream and on_stream is None:
            raise CoreDefect("core requested a streamed model call the host did not")
        endpoint = self._endpoint(model_call.provider)
        if model_call.delay_ms:
            await self.clock.sleep(model_call.delay_ms / MILLISECONDS_PER_SECOND)
        transport = self._transport()
        async with transport.slots:
            return await self._post(
                transport,
                model_call,
                endpoint,
                timeout_s,
                on_stream if model_call.stream else None,
            )

    async def aclose(self) -> None:
        transport = self._transports.pop(asyncio.get_running_loop(), None)
        if transport is None:
            return
        for pool in transport.pools.values():
            for member in pool.members:
                await member.client.aclose()

    def _transport(self) -> _LoopTransport:
        loop = asyncio.get_running_loop()
        transport = self._transports.get(loop)
        if transport is None:
            self._release_ended_loops()
            transport = _LoopTransport(asyncio.Semaphore(self.max_in_flight))
            self._transports[loop] = transport
        return transport

    def _release_ended_loops(self) -> None:
        ended = [loop for loop in self._transports if loop.is_closed()]
        for loop in ended:
            del self._transports[loop]

    def resolved_keys(self) -> dict[str, str]:
        return {
            provider: api_key
            for provider in PROVIDER_NAMES
            if (api_key := self._api_key(provider))
        }

    def _api_key(self, provider: str) -> str | None:
        configured = self.config(provider).api_key
        if configured:
            return configured
        environment = PROVIDER_ENVIRONMENTS.get(provider)
        if environment is None:
            return None
        return os.environ.get(environment.api_key_variable)

    def _endpoint(self, provider: str) -> _Endpoint:
        config = self.config(provider)
        if provider == LOCAL_PROVIDER:
            return self._local_endpoint(config)
        if config.auth == NO_AUTH:
            raise StartError(f"providers.{provider}.auth: 'none' is only for local")
        environment = PROVIDER_ENVIRONMENTS[provider]
        api_key = self._api_key(provider)
        if not api_key:
            raise MissingApiKey(
                f"set {environment.api_key_variable} or "
                f"Providers({provider}=ProviderConfig(api_key=…))"
            )
        _check_header_safe(provider, api_key)
        base_url = _checked_base_url(
            provider,
            config.base_url
            or os.environ.get(environment.base_url_variable)
            or environment.default_base_url,
        )
        return _Endpoint(base_url, _key_headers(environment.key_header, api_key))

    def _local_endpoint(self, config: ProviderConfig) -> _Endpoint:
        if not config.base_url:
            raise StartError(f"providers.{LOCAL_PROVIDER}.base_url: required")
        base_url = _checked_base_url(LOCAL_PROVIDER, config.base_url)
        if config.auth == NO_AUTH:
            return _Endpoint(base_url, {})
        if config.api_key:
            _check_header_safe(LOCAL_PROVIDER, config.api_key)
            return _Endpoint(
                base_url, _key_headers(AUTHORIZATION_HEADER, config.api_key)
            )
        if _is_loopback_url(base_url):
            return _Endpoint(base_url, {})
        raise MissingApiKey(
            f"set Providers({LOCAL_PROVIDER}=ProviderConfig(api_key=…)) "
            "or auth='none' for a model server off loopback"
        )

    async def _post(
        self,
        transport: _LoopTransport,
        model_call: _ModelCallEffect,
        endpoint: _Endpoint,
        timeout_s: float,
        on_stream: StreamBatchSink | None,
    ) -> ModelCall:
        pooled = self._pool(transport, model_call.provider).least_loaded()
        pooled.in_flight += 1
        try:
            return await self._send(
                pooled.client, model_call, endpoint, timeout_s, on_stream
            )
        finally:
            pooled.in_flight -= 1

    async def _send(
        self,
        client: httpx.AsyncClient,
        model_call: _ModelCallEffect,
        endpoint: _Endpoint,
        timeout_s: float,
        on_stream: StreamBatchSink | None,
    ) -> ModelCall:
        request = client.build_request(
            "POST",
            endpoint.base_url + model_call.path,
            headers={
                **model_call.headers,
                **UNENCODED_REPLY_HEADERS,
                **endpoint.key_headers,
            },
            content=model_call.request.encode(),
            timeout=httpx.Timeout(
                timeout_s, connect=self.config(model_call.provider).connect_timeout_s
            ),
        )
        try:
            return await self._exchange(client, request, on_stream, timeout_s)
        except (ResponseTooLarge, SseTooLarge):
            return self._failure("too_large")
        except (TimeoutError, httpx.TimeoutException):
            return self._failure("timeout")
        except (httpx.TransportError, _ContentEncodedReply):
            return self._failure("connection")

    async def _exchange(
        self,
        client: httpx.AsyncClient,
        request: httpx.Request,
        on_stream: StreamBatchSink | None,
        timeout_s: float,
    ) -> ModelCall:
        loop = asyncio.get_running_loop()
        deadline_at = loop.time() + timeout_s
        async with asyncio.timeout_at(deadline_at):
            response = await client.send(request, stream=True)
        try:
            if response.is_success and is_content_encoded(response):
                raise _ContentEncodedReply
            if on_stream is not None and response.is_success:
                await _read_stream(response, on_stream, deadline_at)
                return self._stream_end(response)
            async with asyncio.timeout_at(deadline_at):
                body = await read_capped(response, MAX_RESPONSE_BYTES)
        finally:
            await response.aclose()
        return {
            "http": {
                "status": response.status_code,
                "headers": _forwarded_headers(response.headers),
                "body": body.decode("utf-8", errors="replace"),
            },
            "now_ms": self.clock.now_ms(),
            "random": self.clock.random_u32(),
        }

    def _stream_end(self, response: httpx.Response) -> ModelCall:
        return {
            "stream_end": {
                "status": response.status_code,
                "headers": _forwarded_headers(response.headers),
            },
            "now_ms": self.clock.now_ms(),
            "random": self.clock.random_u32(),
        }

    def _failure(self, kind: str) -> ModelCall:
        return {"failure": kind, "random": self.clock.random_u32()}

    def _pool(self, transport: _LoopTransport, provider: str) -> _ClientPool:
        pool = transport.pools.get(provider)
        if pool is None:
            pool = _new_client_pool(self.max_in_flight)
            transport.pools[provider] = pool
        return pool


def _new_client_pool(max_in_flight: int) -> _ClientPool:
    require_supported_env_proxy()
    client_count = math.ceil(max_in_flight / MAX_CONNECTIONS_PER_CLIENT)
    connections_per_client = math.ceil(max_in_flight / client_count)
    limits = httpx.Limits(
        max_connections=connections_per_client,
        max_keepalive_connections=connections_per_client,
    )
    tls = httpx.create_ssl_context()
    return _ClientPool(
        tuple(
            _PooledClient(
                httpx.AsyncClient(
                    verify=tls,
                    limits=limits,
                    follow_redirects=False,
                    mounts=CLEARTEXT_WITHOUT_ENV_PROXY,
                )
            )
            for _ in range(client_count)
        )
    )


async def _read_stream(
    response: httpx.Response, on_stream: StreamBatchSink, deadline_at: float
) -> None:
    framer = SseFramer()
    async with asyncio.timeout_at(deadline_at) as scope:
        pause = ReadPause(scope)
        async for chunk in capped_chunks(response, MAX_RESPONSE_BYTES):
            for batch in stream_batches(framer.feed(chunk)):
                await on_stream(batch, pause)


def _forwarded_headers(headers: httpx.Headers) -> dict[str, str]:
    forwarded: dict[str, str] = {}
    for name in FORWARDED_RESPONSE_HEADERS:
        values = headers.get_list(name)
        if values:
            forwarded[name] = ", ".join(values)
    return forwarded


def _model_call_effect(effect: Mapping[str, object]) -> _ModelCallEffect:
    http = effect.get("http")
    if not isinstance(http, Mapping):
        raise _malformed_effect("http")
    headers = http.get("headers")
    if not isinstance(headers, Mapping) or not all(
        isinstance(name, str) and isinstance(value, str)
        for name, value in headers.items()
    ):
        raise _malformed_effect("http.headers")
    delay_ms = effect.get("delay_ms", 0)
    if not isinstance(delay_ms, int) or delay_ms < 0:
        raise _malformed_effect("delay_ms")
    stream = http.get("stream", False)
    if not isinstance(stream, bool):
        raise _malformed_effect("http.stream")
    return _ModelCallEffect(
        provider=_effect_string(effect.get("provider"), "provider"),
        path=_effect_string(http.get("path"), "http.path"),
        headers=dict(headers),
        request=_effect_string(effect.get("request"), "request"),
        delay_ms=delay_ms,
        stream=stream,
    )


def _effect_string(value: object, field_name: str) -> str:
    if not isinstance(value, str):
        raise _malformed_effect(field_name)
    return value


def _malformed_effect(field_name: str) -> CoreDefect:
    return CoreDefect(f"core returned a malformed model_call effect: {field_name}")
