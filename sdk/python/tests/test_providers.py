import asyncio
import gc
import gzip
import json
import socket
import time
import weakref
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, TypeVar

import httpx
import pytest
from fake_provider import CONFORMANCE, PROVIDER_FIXTURES, FakeProvider, Reply
from loopback_proxy import (
    LOOPBACK_HOST,
    SilentListener,
    clear_proxy_env,
    loopback_proxy,
)
from tracing_harness import NOW_MS, deterministic_clock

from hawser_agents.errors import CoreDefect, MissingApiKey, StartError
from hawser_agents.providers import (
    MAX_RESPONSE_BYTES,
    Clock,
    ModelCall,
    ProviderConfig,
    Providers,
    StreamBatchSink,
    unsupported_env_proxy,
)
from hawser_agents.stream import MAX_SSE_EVENT_BYTES, ReadPause, SseEvent

KEY = "sk-canary-7f3a"
RANDOM = 7
PATHS = {"openai": "/chat/completions", "anthropic": "/v1/messages"}
Outcome = TypeVar("Outcome")
FIXED_CLOCK = deterministic_clock(asyncio.sleep, RANDOM)
PROXY_ENV_CASES = json.loads((CONFORMANCE / "proxy" / "env-cases.json").read_text())
SILENT_CALL_TIMEOUT_S = 0.3
UNSUPPORTED_HTTPS_PROXY = (
    "HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://"
)
EXPECTED_PROXY_ROUTES = {
    "proxy": (None, 1, 0),
    "direct": (None, 0, 1),
    "refused": (UNSUPPORTED_HTTPS_PROXY, 0, 0),
}


def model_call(
    provider: str = "openai",
    *,
    request: str = "{}",
    delay_ms: int | None = None,
    stream: bool = False,
) -> dict[str, object]:
    http: dict[str, object] = {
        "headers": {"content-type": "application/json"},
        "path": PATHS[provider],
    }
    if stream:
        http["stream"] = True
    effect: dict[str, object] = {
        "type": "model_call",
        "seq": 1,
        "key": "run/1",
        "provider": provider,
        "model": "test-model",
        "attempt": 0,
        "http": http,
        "request": request,
    }
    if delay_ms is not None:
        effect["delay_ms"] = delay_ms
    return effect


def providers_at(
    base_url: str, *, max_in_flight: int = 64, clock: Clock = FIXED_CLOCK
) -> Providers:
    config = ProviderConfig(base_url=base_url, api_key=KEY)
    return Providers(
        openai=config, anthropic=config, max_in_flight=max_in_flight, clock=clock
    )


def run_with(
    providers: Providers, scenario: Callable[[Providers], Awaitable[Outcome]]
) -> Outcome:
    async def scenario_then_close() -> Outcome:
        try:
            return await scenario(providers)
        finally:
            await providers.aclose()

    return asyncio.run(scenario_then_close())


def call_once(
    base_url: str,
    effect: dict[str, object],
    timeout_s: float = 5,
    on_stream: StreamBatchSink | None = None,
) -> ModelCall:
    return run_with(
        providers_at(base_url),
        lambda providers: providers.call(effect, timeout_s, on_stream),
    )


def test_bearer_header_and_body_sent() -> None:
    request = '{"model":"gpt-5.5","messages":[]}'
    with FakeProvider([Reply(body_file="openai-text.json")]) as fake:
        result = call_once(f"{fake.url}/v1/", model_call(request=request))

    sent = fake.requests[0]
    assert sent.path == "/v1/chat/completions"
    assert sent.headers["authorization"] == f"Bearer {KEY}"
    assert sent.headers["content-type"] == "application/json"
    assert sent.body == request.encode()
    assert result == {
        "http": {
            "status": 200,
            "headers": {},
            "body": (PROVIDER_FIXTURES / "openai-text.json").read_text(),
        },
        "now_ms": NOW_MS,
        "random": RANDOM,
    }


def test_config_resolved_from_env_after_construction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ANTHROPIC_BASE_URL", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    providers = Providers(clock=FIXED_CLOCK)
    with FakeProvider([Reply(body="{}")]) as fake:
        monkeypatch.setenv("ANTHROPIC_BASE_URL", fake.url)
        monkeypatch.setenv("ANTHROPIC_API_KEY", KEY)
        providers.check(["anthropic"])
        run_with(providers, lambda ready: ready.call(model_call("anthropic"), 5))

    assert fake.requests[0].path == "/v1/messages"
    assert fake.requests[0].headers["authorization"] == f"Bearer {KEY}"


@pytest.mark.parametrize(
    "base_url",
    [
        "https://api.example.com/v1",
        "HTTPS://api.example.com",
        "http://localhost:8080/v1",
        "http://127.0.0.5",
        "http://[::1]:9000",
    ],
)
def test_base_url_rule_accepts_https_and_loopback_http(base_url: str) -> None:
    providers_at(base_url).check(["openai", "anthropic"])


@pytest.mark.parametrize(
    ("provider", "base_url"),
    [
        ("openai", "http://10.0.0.1"),
        ("anthropic", "http://10.0.0.1"),
        ("gemini", "http://10.0.0.1"),
        ("openai", "http://localhost.example.com"),
        ("openai", "http://127.0.0.1.example.com"),
        ("openai", "http://[::2]"),
        ("openai", "http://[::1"),
        ("openai", "ftp://localhost"),
        ("openai", "api.openai.com/v1"),
    ],
)
def test_base_url_rule_rejects_cleartext_off_loopback(
    provider: str, base_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(f"{provider.upper()}_BASE_URL", base_url)
    config = ProviderConfig(api_key=KEY)

    with pytest.raises(StartError) as raised:
        Providers(openai=config, anthropic=config, gemini=config).check([provider])

    assert (
        str(raised.value)
        == f"providers.{provider}.base_url: https required off loopback"
    )
    assert KEY not in repr(raised.value)
    assert KEY not in repr(config)


def test_local_base_url_rule_rejects_cleartext_off_loopback() -> None:
    keyless = ProviderConfig(base_url="http://10.0.0.1:11434", auth="none")

    with pytest.raises(
        StartError, match=r"^providers\.local\.base_url: https required off loopback$"
    ):
        Providers(local=keyless).check(["local"])


@pytest.mark.parametrize(
    "base_url",
    ["https://user:secret-pw@api.example.com/v1", "http://secret-pw@localhost:8080"],
)
def test_base_url_with_credentials_rejected(base_url: str) -> None:
    with pytest.raises(StartError) as raised:
        providers_at(base_url).check(["openai"])

    assert str(raised.value) == "providers.openai.base_url: credentials not allowed"
    assert "secret-pw" not in repr(raised.value)


@pytest.mark.parametrize(
    "api_key", ["sk-secret\nx", "sk-secret x", "sk-secret\x7f", "sk-secreté"]
)
def test_api_key_outside_visible_ascii_rejected(api_key: str) -> None:
    config = ProviderConfig(base_url="https://api.example.com", api_key=api_key)

    with pytest.raises(StartError) as raised:
        Providers(openai=config).check(["openai"])

    assert (
        str(raised.value) == "providers.openai.api_key: not a valid HTTP header value"
    )
    assert "secret" not in repr(raised.value.args)


def test_api_key_visible_ascii_bounds_accepted() -> None:
    config = ProviderConfig(base_url="https://api.example.com", api_key="!sk~")

    Providers(openai=config).check(["openai"])


@pytest.mark.parametrize("proxy_variable", ["HTTP_PROXY", "ALL_PROXY"])
def test_env_proxy_never_carries_cleartext_http(
    proxy_variable: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for variable in ("http_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(variable, raising=False)
        monkeypatch.delenv(variable.upper(), raising=False)
    with (
        FakeProvider([Reply(body="{}")]) as proxy,
        FakeProvider([Reply(body="{}")]) as fake,
    ):
        monkeypatch.setenv(proxy_variable, proxy.url)
        call_once(fake.url, model_call())

    assert proxy.requests == []
    assert fake.requests[0].headers["authorization"] == f"Bearer {KEY}"


@pytest.mark.parametrize(
    ("proxies", "label"),
    [
        ({"https": "socks5://h:1"}, "HTTPS_PROXY / https_proxy"),
        ({"all": "ftp://h"}, "ALL_PROXY / all_proxy"),
        ({"https": "h:1"}, None),
        ({"https": "HTTPS://h"}, None),
        ({}, None),
        ({"http": "socks5://h"}, None),
    ],
)
def test_unsupported_env_proxy_labels_offending_variable(
    proxies: dict[str, str], label: str | None
) -> None:
    assert unsupported_env_proxy(proxies) == label


def construct_and_call(target: SilentListener) -> str | None:
    try:
        providers = providers_at(f"https://{target.address}")
    except StartError as refused:
        return str(refused)
    run_with(providers, lambda ready: ready.call(model_call(), SILENT_CALL_TIMEOUT_S))
    return None


@pytest.mark.parametrize(
    "case", PROXY_ENV_CASES, ids=[case["name"] for case in PROXY_ENV_CASES]
)
def test_proxy_env_cases_match_the_shared_table(
    case: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    clear_proxy_env(monkeypatch)
    with loopback_proxy() as proxy, loopback_proxy() as target:
        for variable, value in case["env"].items():
            monkeypatch.setenv(
                variable, value.format(proxy=proxy.address, target=LOOPBACK_HOST)
            )
        refusal = construct_and_call(target)

    assert (refusal, proxy.connections, target.connections) == (
        EXPECTED_PROXY_ROUTES[case["expect"]]
    )


def test_all_proxy_is_honoured(monkeypatch: pytest.MonkeyPatch) -> None:
    clear_proxy_env(monkeypatch)
    with loopback_proxy() as proxy, loopback_proxy() as target:
        monkeypatch.setenv("ALL_PROXY", f"http://{proxy.address}")
        refusal = construct_and_call(target)

    assert (refusal, proxy.connections, target.connections) == (None, 1, 0)


def test_unsupported_scheme_set_after_construction_is_refused_on_first_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_proxy_env(monkeypatch)
    with loopback_proxy() as proxy, loopback_proxy() as target:
        providers = providers_at(f"https://{target.address}")
        monkeypatch.setenv("HTTPS_PROXY", f"ftp://{proxy.address}")
        with pytest.raises(StartError) as raised:
            run_with(
                providers,
                lambda ready: ready.call(model_call(), SILENT_CALL_TIMEOUT_S),
            )

    assert str(raised.value) == UNSUPPORTED_HTTPS_PROXY
    assert (proxy.connections, target.connections) == (0, 0)


def test_unsupported_proxy_error_holds_no_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HTTPS_PROXY", f"socks5://u:s3cret@{LOOPBACK_HOST}:9")

    with pytest.raises(StartError) as raised:
        providers_at("https://api.example.com")

    exposed = str(raised.value) + repr(raised.value.args)
    assert "s3cret" not in exposed
    assert "u:" not in exposed


@pytest.mark.parametrize("env_key", [None, ""])
def test_missing_key_names_env_var_only(
    env_key: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if env_key is None:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    else:
        monkeypatch.setenv("OPENAI_API_KEY", env_key)
    monkeypatch.setenv("ANTHROPIC_API_KEY", KEY)
    monkeypatch.delenv("ANTHROPIC_BASE_URL", raising=False)

    with pytest.raises(MissingApiKey) as raised:
        Providers().check(["anthropic", "openai"])

    assert str(raised.value) == (
        "set OPENAI_API_KEY or Providers(openai=ProviderConfig(api_key=…))"
    )
    assert KEY not in repr(raised.value)


@pytest.mark.parametrize(
    ("field", "build"),
    [
        ("timeout_s", lambda seconds: ProviderConfig(timeout_s=seconds)),
        (
            "connect_timeout_s",
            lambda seconds: ProviderConfig(connect_timeout_s=seconds),
        ),
    ],
)
@pytest.mark.parametrize("seconds", [0, -1, float("inf"), float("nan")])
def test_provider_config_rejects_unbounded_timeouts(
    field: str, build: Callable[[float], ProviderConfig], seconds: float
) -> None:
    with pytest.raises(
        ValueError, match=f"^ProviderConfig.{field} must be a positive finite number"
    ):
        build(seconds)


def test_providers_configs_are_keyword_only() -> None:
    construct: Callable[..., Providers] = Providers

    with pytest.raises(TypeError):
        construct(ProviderConfig(base_url="http://127.0.0.1:1"))


@pytest.mark.parametrize(
    ("name", "value", "type_name"),
    [
        ("local", None, "NoneType"),
        ("openai", {}, "dict"),
        ("anthropic", "sk-test-not-echoed", "str"),
        ("gemini", 3, "int"),
    ],
)
def test_providers_reject_non_config(name: str, value: object, type_name: str) -> None:
    construct: Callable[..., Providers] = Providers

    with pytest.raises(TypeError) as raised:
        construct(**{name: value})

    assert str(raised.value) == f"{name} must be a ProviderConfig, not {type_name}"


def test_providers_defaults_still_build() -> None:
    local = ProviderConfig(base_url="http://127.0.0.1:1")

    Providers()
    assert Providers(local=local).local is local


def test_max_in_flight_below_one_rejected() -> None:
    with pytest.raises(ValueError, match="^max_in_flight must be at least 1$"):
        Providers(max_in_flight=0)


def test_malformed_effect_is_core_defect_and_sends_nothing() -> None:
    effect = model_call()
    del effect["http"]
    with (
        FakeProvider([Reply(body="{}")]) as fake,
        pytest.raises(CoreDefect, match="malformed model_call effect: http$"),
    ):
        call_once(fake.url, effect)

    assert fake.requests == []


def test_redirect_not_followed() -> None:
    with FakeProvider([Reply(302, headers=[("Location", "/elsewhere")])]) as fake:
        result = call_once(fake.url, model_call())

    assert result["http"] == {"status": 302, "headers": {}, "body": ""}
    assert len(fake.requests) == 1


def test_slow_drip_cut_by_total_timeout() -> None:
    drip = Reply(body='{"choices":[]}', drip_bytes_per_s=2.5)
    with FakeProvider([drip]) as fake:
        started = time.monotonic()
        result = call_once(fake.url, model_call(), timeout_s=1)
        elapsed = time.monotonic() - started

    assert result == {"failure": "timeout", "random": RANDOM}
    assert elapsed <= 1.5


def test_body_over_cap_is_too_large() -> None:
    at_cap = Reply(body=b"x" * MAX_RESPONSE_BYTES)
    over_cap = Reply(body=b"x" * (MAX_RESPONSE_BYTES + 1))

    async def two_calls(providers: Providers) -> tuple[ModelCall, ModelCall]:
        return (
            await providers.call(model_call(), 30),
            await providers.call(model_call(), 30),
        )

    with FakeProvider([at_cap, over_cap]) as fake:
        accepted, rejected = run_with(providers_at(fake.url), two_calls)

    assert accepted["http"] == {
        "status": 200,
        "headers": {},
        "body": "x" * MAX_RESPONSE_BYTES,
    }
    assert rejected == {"failure": "too_large", "random": RANDOM}


STREAM_STALL_S = 0.2
STREAM_TIMEOUT_S = 0.3


async def stalled_sink(batch: Sequence[SseEvent], pause: ReadPause) -> None:
    async with pause.holding(STREAM_STALL_S):
        await asyncio.sleep(STREAM_STALL_S)


def stream_outcome(reply: Reply, timeout_s: float = 5) -> ModelCall:
    with FakeProvider([reply]) as fake:
        return call_once(
            fake.url, model_call(stream=True), timeout_s, on_stream=stalled_sink
        )


def test_stream_outcomes() -> None:
    chunk = ("message", '{"choices":[]}')
    stalled = Reply(events=[chunk] * 4, event_interval_s=0.05)
    over_cap = Reply(events=[("message", "x" * MAX_SSE_EVENT_BYTES)])
    refused = Reply(429, body='{"error":{}}')

    assert stream_outcome(stalled, STREAM_TIMEOUT_S) == {
        "stream_end": {"status": 200, "headers": {}},
        "now_ms": NOW_MS,
        "random": RANDOM,
    }
    assert stream_outcome(over_cap) == {"failure": "too_large", "random": RANDOM}
    assert stream_outcome(refused) == {
        "http": {"status": 429, "headers": {}, "body": '{"error":{}}'},
        "now_ms": NOW_MS,
        "random": RANDOM,
    }


SLOW_EVENT_INTERVAL_S = 0.05
FIRST_PAUSE_PAST_DEADLINE_S = 0.5
STREAM_ENDED = {
    "stream_end": {"status": 200, "headers": {}},
    "now_ms": NOW_MS,
    "random": RANDOM,
}


def pausing_on_first_batch(pause_s: float) -> StreamBatchSink:
    batches_seen: list[int] = []

    async def sink(batch: Sequence[SseEvent], pause: ReadPause) -> None:
        if not batches_seen:
            async with pause.holding(pause_s):
                await asyncio.sleep(pause_s)
        batches_seen.append(len(batch))

    return sink


@pytest.mark.parametrize(
    ("event_count", "first_pause_s", "expected"),
    [
        (2, FIRST_PAUSE_PAST_DEADLINE_S, STREAM_ENDED),
        (8, 0, {"failure": "timeout", "random": RANDOM}),
    ],
    ids=["pause past the deadline", "provider time past the deadline"],
)
def test_stream_deadline_counts_provider_time_only(
    event_count: int, first_pause_s: float, expected: ModelCall
) -> None:
    chunk = ("message", '{"choices":[]}')
    reply = Reply(events=[chunk] * event_count, event_interval_s=SLOW_EVENT_INTERVAL_S)

    with FakeProvider([reply]) as fake:
        outcome = call_once(
            fake.url,
            model_call(stream=True),
            STREAM_TIMEOUT_S,
            on_stream=pausing_on_first_batch(first_pause_s),
        )

    assert outcome == expected


async def stalled_outside_a_pause(batch: Sequence[SseEvent], pause: ReadPause) -> None:
    await asyncio.sleep(STREAM_STALL_S)


def test_stream_sink_time_outside_a_pause_counts_as_provider_time() -> None:
    chunk = ("message", '{"choices":[]}')
    reply = Reply(events=[chunk] * 4, event_interval_s=SLOW_EVENT_INTERVAL_S)

    with FakeProvider([reply]) as fake:
        outcome = call_once(
            fake.url,
            model_call(stream=True),
            STREAM_TIMEOUT_S,
            on_stream=stalled_outside_a_pause,
        )

    assert outcome == {"failure": "timeout", "random": RANDOM}


async def discard_batch(batch: Sequence[SseEvent], pause: ReadPause) -> None:
    pass


def test_stream_over_total_cap_is_too_large() -> None:
    event_payload = "x" * (MAX_SSE_EVENT_BYTES - 64)
    event_count = MAX_RESPONSE_BYTES // len(event_payload) + 1
    over_total_cap = Reply(events=[("message", event_payload)] * event_count)

    with FakeProvider([over_total_cap]) as fake:
        outcome = call_once(fake.url, model_call(stream=True), on_stream=discard_batch)

    assert outcome == {"failure": "too_large", "random": RANDOM}


STACKED_GZIP_OVER_CAP = gzip.compress(
    gzip.compress(b"data: " + b"x" * MAX_RESPONSE_BYTES, mtime=0), mtime=0
)


@pytest.mark.parametrize(
    ("status", "stream", "forwarded"),
    [
        (200, False, {"failure": "connection", "random": RANDOM}),
        (200, True, {"failure": "connection", "random": RANDOM}),
        (
            500,
            False,
            {
                "http": {
                    "status": 500,
                    "headers": {},
                    "body": STACKED_GZIP_OVER_CAP.decode("utf-8", errors="replace"),
                },
                "now_ms": NOW_MS,
                "random": RANDOM,
            },
        ),
    ],
    ids=["reply", "streamed_reply", "error_reply_raw"],
)
def test_content_encoded_reply_is_never_inflated(
    status: int, stream: bool, forwarded: ModelCall
) -> None:
    encoded = Reply(
        status,
        headers=[("content-encoding", "gzip, gzip")],
        body=STACKED_GZIP_OVER_CAP,
    )

    with FakeProvider([encoded]) as fake:
        outcome = call_once(
            fake.url, model_call(stream=stream), on_stream=discard_batch
        )

    assert fake.requests[0].headers["accept-encoding"] == "identity"
    assert outcome == forwarded


def test_streamed_call_without_sink_is_core_defect() -> None:
    with pytest.raises(CoreDefect, match="streamed model call"):
        call_once("http://127.0.0.1:9", model_call(stream=True))


def test_connection_refused_is_connection() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        closed_port = probe.getsockname()[1]

    result = call_once(f"http://127.0.0.1:{closed_port}", model_call())

    assert result == {"failure": "connection", "random": RANDOM}


def test_one_providers_serves_successive_event_loops() -> None:
    async def contended_burst(providers: Providers) -> list[ModelCall]:
        return await asyncio.gather(
            *(providers.call(model_call(), 5) for _ in range(3))
        )

    with FakeProvider([Reply(body="{}")], delay_s=0.05, cycle=True) as fake:
        providers = providers_at(fake.url, max_in_flight=1)
        first = run_with(providers, contended_burst)
        second = run_with(providers, contended_burst)

    assert [result["http"] for result in first + second] == [
        {"status": 200, "headers": {}, "body": "{}"}
    ] * 6


def test_transport_of_loop_ended_without_aclose_is_released() -> None:
    async def contended_burst_on(
        providers: Providers,
    ) -> weakref.ReferenceType[asyncio.AbstractEventLoop]:
        await asyncio.gather(*(providers.call(model_call(), 5) for _ in range(2)))
        return weakref.ref(asyncio.get_running_loop())

    with FakeProvider([Reply(body="{}")], delay_s=0.05, cycle=True) as fake:
        providers = providers_at(fake.url, max_in_flight=1)
        ended_loop = asyncio.run(contended_burst_on(providers))
        run_with(providers, contended_burst_on)

    gc.collect()
    assert ended_loop() is None


def test_in_flight_cap_fifo_across_providers() -> None:
    cap = 4
    calls = 20

    async def submit_all(providers: Providers) -> ModelCall:
        effects = [
            model_call("openai" if n % 2 else "anthropic", request=json.dumps({"n": n}))
            for n in range(calls)
        ]
        results = await asyncio.gather(*(providers.call(e, 5) for e in effects))
        return results[-1]

    with FakeProvider([Reply(body="{}")], delay_s=0.1, cycle=True) as fake:
        run_with(providers_at(fake.url, max_in_flight=cap), submit_all)

    arrival = [json.loads(request.body)["n"] for request in fake.requests]
    assert fake.max_concurrency == cap
    assert [set(arrival[i : i + cap]) for i in range(0, calls, cap)] == [
        set(range(i, i + cap)) for i in range(0, calls, cap)
    ]


def test_large_cap_spreads_calls_over_clients_of_at_most_16_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cap = 1000
    calls = 2 * 16 + 1
    built_limits: list[httpx.Limits] = []

    class RecordingClient(httpx.AsyncClient):
        def __init__(self, *, limits: httpx.Limits, **options: Any) -> None:
            built_limits.append(limits)
            super().__init__(limits=limits, **options)

    monkeypatch.setattr(httpx, "AsyncClient", RecordingClient)

    async def submit_all(providers: Providers) -> list[ModelCall]:
        return await asyncio.gather(
            *(providers.call(model_call(), 5) for _ in range(calls))
        )

    with FakeProvider([Reply(body="{}")], delay_s=0.2, cycle=True) as fake:
        run_with(providers_at(fake.url, max_in_flight=cap), submit_all)

    assert fake.max_concurrency == calls
    assert max(limits.max_connections or 0 for limits in built_limits) <= 16
    assert all(
        limits.max_keepalive_connections == limits.max_connections
        for limits in built_limits
    )
    assert sum(limits.max_connections or 0 for limits in built_limits) >= cap


def test_delay_slept_before_slot() -> None:
    release = asyncio.Event()
    slept: list[float] = []

    async def held_sleep(seconds: float) -> None:
        slept.append(seconds)
        await release.wait()

    clock = deterministic_clock(held_sleep, RANDOM)

    async def delayed_then_prompt(providers: Providers) -> ModelCall:
        delayed = asyncio.create_task(
            providers.call(model_call(request='"delayed"', delay_ms=2000), 5)
        )
        await asyncio.sleep(0)
        async with asyncio.timeout(2):
            await providers.call(model_call(request='"prompt"'), 5)
        release.set()
        return await delayed

    with FakeProvider([Reply(body="{}")], cycle=True) as fake:
        run_with(
            providers_at(fake.url, max_in_flight=1, clock=clock), delayed_then_prompt
        )

    assert slept == [2.0]
    assert [request.body for request in fake.requests] == [b'"prompt"', b'"delayed"']


def test_response_headers_filtered_lowercase() -> None:
    headers = [
        ("Retry-After", "5"),
        ("Retry-After", "7"),
        ("Retry-After-Ms", "100"),
        ("X-Should-Retry", "true"),
        ("X-Request-Id", "req-1"),
        ("Set-Cookie", "session=1"),
    ]
    with FakeProvider([Reply(429, headers=headers, body="{}")]) as fake:
        result = call_once(fake.url, model_call())

    assert result["http"] == {
        "status": 429,
        "headers": {
            "retry-after": "5, 7",
            "retry-after-ms": "100",
            "x-should-retry": "true",
        },
        "body": "{}",
    }
