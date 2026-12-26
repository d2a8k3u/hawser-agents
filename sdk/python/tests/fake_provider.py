import json
import select
import socket
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import TracebackType
from typing import Any, Self

CONFORMANCE = Path(__file__).resolve().parents[3] / "conformance"
PROVIDER_FIXTURES = CONFORMANCE / "providers" / "provider"
GOVERNANCE_PROVIDER_FIXTURES = CONFORMANCE / "governance" / "provider"
ANTHROPIC_PATH = "/v1/messages"
SHUTDOWN_POLL_INTERVAL_S = 0.01
BAD_REQUEST_STATUS = 400
RATE_LIMITED_STATUS = 429
EXHAUSTED_STATUS = 500
LISTEN_BACKLOG = 128
DEFAULT_SSE_EVENT = "message"
LAST_CHUNK = b"0\r\n\r\n"


class _BurstTolerantHTTPServer(ThreadingHTTPServer):
    request_queue_size = LISTEN_BACKLOG


@dataclass(frozen=True)
class Reply:
    status: int = 200
    headers: Sequence[tuple[str, str]] = ()
    body: bytes | str = b""
    body_file: str | None = None
    drip_bytes_per_s: float | None = None
    events: Sequence[tuple[str, str]] | None = None
    cut_after_events: int | None = None
    event_interval_s: float = 0

    def payload(self) -> bytes:
        if self.body_file is not None:
            return (PROVIDER_FIXTURES / self.body_file).read_bytes()
        return self.body.encode() if isinstance(self.body, str) else self.body


def sse_frame(event: str, data: str) -> bytes:
    lines = [] if event == DEFAULT_SSE_EVENT else [f"event: {event}"]
    lines.extend(f"data: {line}" for line in data.split("\n"))
    return ("\n".join(lines) + "\n\n").encode()


def _governance_fixture(name: str) -> dict[str, Any]:
    fixture: dict[str, Any] = json.loads(
        (GOVERNANCE_PROVIDER_FIXTURES / name).read_text(encoding="utf-8")
    )
    return fixture


def sse_fixture_events(name: str) -> list[tuple[str, str]]:
    events = _governance_fixture(f"{name}.sse.json")["events"]
    return [(event["event"], event["data"]) for event in events]


def sse_fixture(name: str, *, event_interval_s: float = 0) -> Reply:
    return Reply(events=sse_fixture_events(name), event_interval_s=event_interval_s)


def sse_twin(name: str) -> Reply:
    return Reply(body=json.dumps(_governance_fixture(f"{name}.sse.json")["twin"]))


def governance_reply(name: str, status: int = 200) -> Reply:
    return Reply(status, body=(GOVERNANCE_PROVIDER_FIXTURES / name).read_bytes())


def gemini_reply(
    parts: Sequence[Mapping[str, object]], usage: tuple[int, int] | None
) -> Reply:
    body: dict[str, object] = {
        "candidates": [
            {
                "content": {"parts": list(parts), "role": "model"},
                "finishReason": "STOP",
                "index": 0,
            }
        ]
    }
    if usage is not None:
        prompt_tokens, candidates_tokens = usage
        body["usageMetadata"] = {
            "promptTokenCount": prompt_tokens,
            "candidatesTokenCount": candidates_tokens,
        }
    return Reply(body=json.dumps(body))


def gemini_text(text: str, *, usage: tuple[int, int] | None = (10, 5)) -> Reply:
    return gemini_reply([{"text": text}], usage)


def gemini_function_calls(
    *calls: tuple[str, str, Mapping[str, object]],
    usage: tuple[int, int] | None = (10, 5),
) -> Reply:
    parts = [
        {"functionCall": {"id": call_id, "name": name, "args": dict(arguments)}}
        for call_id, name, arguments in calls
    ]
    return gemini_reply(parts, usage)


@dataclass(frozen=True)
class RecordedRequest:
    path: str
    headers: Mapping[str, str]
    body: bytes


ReplyScript = Callable[[RecordedRequest], Reply]


def tool_results_in(request: RecordedRequest) -> int:
    messages: list[dict[str, object]] = json.loads(request.body)["messages"]
    return sum(message["role"] == "tool" for message in messages)


def reply_by_tool_results(replies: Mapping[int, Reply]) -> ReplyScript:
    return lambda request: replies[tool_results_in(request)]


def instructions_of(request: RecordedRequest) -> str:
    messages: list[dict[str, object]] = json.loads(request.body)["messages"]
    first = messages[0]
    return str(first["content"]) if first["role"] == "system" else ""


def reply_by_instructions(
    replies: Mapping[str, Reply | Mapping[int, Reply]],
) -> ReplyScript:
    def reply(request: RecordedRequest) -> Reply:
        scripted = replies[instructions_of(request)]
        if isinstance(scripted, Reply):
            return scripted
        return scripted[tool_results_in(request)]

    return reply


def rate_limited_reply(path: str) -> Reply:
    provider = "anthropic" if path == ANTHROPIC_PATH else "openai"
    return Reply(RATE_LIMITED_STATUS, body_file=f"{provider}-error-rate-limit.json")


def window_exceeded_reply(path: str) -> Reply:
    if path == ANTHROPIC_PATH:
        return Reply(
            BAD_REQUEST_STATUS, body_file="anthropic-error-prompt-too-long.json"
        )
    return Reply(BAD_REQUEST_STATUS, body_file="openai-error-context-code.json")


def openai_reply(
    message: Mapping[str, object],
    finish_reason: str,
    usage: tuple[int, int] | None,
) -> Reply:
    body: dict[str, object] = {
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", **message},
                "finish_reason": finish_reason,
            }
        ]
    }
    if usage is not None:
        prompt_tokens, completion_tokens = usage
        body["usage"] = {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
        }
    return Reply(body=json.dumps(body))


def openai_text(text: str, *, usage: tuple[int, int] | None = (10, 5)) -> Reply:
    return openai_reply({"content": text}, "stop", usage)


def openai_tool_calls(
    *calls: tuple[str, str, Mapping[str, object]],
    usage: tuple[int, int] | None = (10, 5),
) -> Reply:
    tool_calls = [
        {
            "id": call_id,
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)},
        }
        for call_id, name, arguments in calls
    ]
    return openai_reply(
        {"content": None, "tool_calls": tool_calls}, "tool_calls", usage
    )


def openai_stream_chunk(delta: Mapping[str, object], finish_reason: str | None) -> str:
    return json.dumps(
        {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "choices": [
                {"index": 0, "delta": dict(delta), "finish_reason": finish_reason}
            ],
        }
    )


def openai_tool_call_events(
    call_id: str, name: str, fragments: Sequence[str]
) -> list[tuple[str, str]]:
    opening = {
        "tool_calls": [
            {
                "index": 0,
                "id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": ""},
            }
        ]
    }
    pieces = [
        {"tool_calls": [{"index": 0, "function": {"arguments": fragment}}]}
        for fragment in fragments
    ]
    return [
        *(
            ("message", openai_stream_chunk(delta, None))
            for delta in (opening, *pieces)
        ),
        ("message", openai_stream_chunk({}, "tool_calls")),
        ("message", "[DONE]"),
    ]


class FakeProvider:
    def __init__(
        self,
        replies: Sequence[Reply],
        *,
        delay_s: float = 0,
        rate_limit_every: int | None = None,
        cycle: bool = False,
        max_body_bytes: int | None = None,
        reply_to: ReplyScript | None = None,
    ) -> None:
        self._replies = tuple(replies)
        self._reply_to = reply_to
        self._delay_s = delay_s
        self._rate_limit_every = rate_limit_every
        self._cycle = cycle
        self._max_body_bytes = max_body_bytes
        self._lock = threading.Lock()
        self._next_reply = 0
        self._in_flight = 0
        self.requests: list[RecordedRequest] = []
        self.max_concurrency = 0
        self.events_sent = 0
        self.peer_closed_at: float | None = None
        self._server = _BurstTolerantHTTPServer(("127.0.0.1", 0), self._handler_class())
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": SHUTDOWN_POLL_INTERVAL_S},
            daemon=True,
        )

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}"

    def __enter__(self) -> Self:
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()

    def _begin(self, request: RecordedRequest) -> Reply:
        with self._lock:
            self.requests.append(request)
            self._in_flight += 1
            self.max_concurrency = max(self.max_concurrency, self._in_flight)
            limit = self._max_body_bytes
            if limit is not None and len(request.body) > limit:
                return window_exceeded_reply(request.path)
            every = self._rate_limit_every
            if every is not None and len(self.requests) % every == 0:
                return rate_limited_reply(request.path)
            if self._reply_to is None:
                return self._take_reply()
        return self._reply_to(request)

    def _take_reply(self) -> Reply:
        index = self._next_reply
        if index >= len(self._replies):
            if not self._cycle or not self._replies:
                return Reply(EXHAUSTED_STATUS, body="fake provider has no reply left")
            index = 0
        self._next_reply = index + 1
        return self._replies[index]

    def _end(self) -> None:
        with self._lock:
            self._in_flight -= 1

    def _event_sent(self) -> None:
        with self._lock:
            self.events_sent += 1

    def _peer_closed(self) -> None:
        with self._lock:
            if self.peer_closed_at is None:
                self.peer_closed_at = time.monotonic()

    def _handler_class(self) -> type[BaseHTTPRequestHandler]:
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                request = RecordedRequest(
                    path=self.path,
                    headers={
                        name.lower(): value for name, value in self.headers.items()
                    },
                    body=self.rfile.read(length),
                )
                reply = fake._begin(request)
                try:
                    time.sleep(fake._delay_s)
                    if reply.events is None:
                        self._send(reply)
                    else:
                        self._send_events(reply, reply.events)
                except (BrokenPipeError, ConnectionResetError):
                    fake._peer_closed()
                    self.close_connection = True
                finally:
                    fake._end()

            def _send_events(
                self, reply: Reply, events: Sequence[tuple[str, str]]
            ) -> None:
                self.send_response(reply.status)
                for name, value in reply.headers:
                    self.send_header(name, value)
                self.send_header("content-type", "text/event-stream")
                self.send_header("transfer-encoding", "chunked")
                self.end_headers()
                for index, (event, data) in enumerate(events):
                    if index == reply.cut_after_events:
                        self.close_connection = True
                        return
                    if self._peer_gone_within(reply.event_interval_s):
                        fake._peer_closed()
                        self.close_connection = True
                        return
                    frame = sse_frame(event, data)
                    self.wfile.write(b"%x\r\n%s\r\n" % (len(frame), frame))
                    self.wfile.flush()
                    fake._event_sent()
                self.wfile.write(LAST_CHUNK)

            def _peer_gone_within(self, timeout_s: float) -> bool:
                readable, _, _ = select.select([self.connection], [], [], timeout_s)
                if not readable:
                    return False
                try:
                    peeked: bytes = self.connection.recv(1, socket.MSG_PEEK)
                except ConnectionResetError:
                    return True
                return peeked == b""

            def _send(self, reply: Reply) -> None:
                payload = reply.payload()
                self.send_response(reply.status)
                for name, value in reply.headers:
                    self.send_header(name, value)
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                if reply.drip_bytes_per_s is None:
                    self.wfile.write(payload)
                    return
                for offset in range(len(payload)):
                    self.wfile.write(payload[offset : offset + 1])
                    self.wfile.flush()
                    time.sleep(1 / reply.drip_bytes_per_s)

            def log_message(self, format: str, *args: object) -> None:
                return

        return Handler
