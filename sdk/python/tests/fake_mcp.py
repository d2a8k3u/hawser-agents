import gzip
import json
import os
import select
import socket
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import TracebackType
from typing import Self

PROTOCOL_VERSION = "2026-07-28"
LEGACY_VERSION = "2025-11-25"
META_VERSION = "io.modelcontextprotocol/protocolVersion"
META_CAPABILITIES = "io.modelcontextprotocol/clientCapabilities"
TOOLS_CALL = "tools/call"
TOOLS_LIST = "tools/list"
DISCOVER = "server/discover"
INITIALIZE = "initialize"
INITIALIZED = "notifications/initialized"
CANCELLED = "notifications/cancelled"
DELETE = "DELETE"
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
SERVER_ERROR = -32000
HEADER_MISMATCH = -32020
UNSUPPORTED_VERSION = -32022
SESSION_ID = "session-3c9f"
NO_SESSION = "Bad Request: No valid session ID provided"
LEGACY_ONLY_RESULT_KEYS = ("resultType", "ttlMs", "cacheScope")
REJECT_EMPTY = "empty"
REJECT_TEXT = "text"
REJECT_JSONRPC = "jsonrpc"
RPC_ERROR = "rpc_error"
BAD_REQUEST = "bad_request"
BAD_VERSION = "bad_version"
HTTP_REJECTIONS = frozenset({BAD_REQUEST, BAD_VERSION})
OVERSIZED_TEXT_BYTES = 1024 * 1024 + 1
OVERSIZED_LINE_TEXT_BYTES = 2 * 1024 * 1024 + 1
NAN = float("nan")
CHILD_EXIT_CODE = 3
HANG_S = 30.0
CLIENT_POLL_S = 0.01
SHUTDOWN_POLL_INTERVAL_S = 0.01
LISTEN_BACKLOG = 128
DROP = "drop"
DROP_ONCE = "drop_once"
HEADER_MISMATCH_ONCE = "header_mismatch_once"
HEADER_MISMATCHED = "header_mismatched"
TOOL_ERROR = "tool_error"
EXIT = "exit"
HANG = "hang"
HELD = "held"
EXPIRED = "expired"
MALFORMED = "malformed"
NON_FINITE = "non_finite"
OVERSIZE = "oversize"
OVERSIZE_LINE = "oversize_line"
INVALID_ARGUMENTS = "invalid_arguments"
LONE_SURROGATE_TEXT = "lone_surrogate_text"
LONE_SURROGATE_ERROR_TEXT = "lone_surrogate_error_text"
LONE_SURROGATE_KEY = "lone_surrogate_key"
TEXT_WITH_LONE_SURROGATE = "a\ud800b"
ECHO_AUTHORIZATION = "echo_authorization"
COMPRESSED = "compressed"
FIRST_REQUEST_FAULTS = {DROP_ONCE: DROP, HEADER_MISMATCH_ONCE: HEADER_MISMATCHED}
STACKED_GZIP = "gzip, gzip"
EVENT_STREAM = "text/event-stream"

Message = dict[str, object]
Record = dict[str, object]


@dataclass
class Script:
    tools: list[Message] = field(default_factory=list)
    faults: dict[str, str] = field(default_factory=dict)
    delay_s: float = 0.0
    legacy: bool = False
    ttl_ms: int = 0
    page_size: int | None = None
    sse: bool = False
    redirect_to: str = ""
    texts: dict[str, str] = field(default_factory=dict)
    era: str = PROTOCOL_VERSION
    stateless: bool = False
    session_id: str = SESSION_ID
    initialize_version: str = LEGACY_VERSION
    rejection: str = REJECT_JSONRPC
    legacy_status: int = 404
    server_requests: list[Message] = field(default_factory=list)
    delete_status: int = 204
    reply_status: int = 202
    reply_hold_s: float = 0.0


@dataclass(frozen=True)
class Answer:
    reply: Message | None
    fault: str | None = None


def text_tool(name: str, description: str = "Find documents") -> Message:
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {"q": {"type": "string"}},
        },
    }


def result_of(request_id: object, result: Mapping[str, object]) -> Message:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "result": {"resultType": "complete", **result},
    }


def error_of(request_id: object, code: int, message: str) -> Message:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": code, "message": message},
    }


def text_result(request_id: object, text: str) -> Message:
    return result_of(request_id, {"content": [{"type": "text", "text": text}]})


def requests_of(records: Sequence[Record], method: str) -> list[Record]:
    return [record for record in records if record.get("method") == method]


def repeats(earlier: Sequence[Record], request: Record) -> bool:
    return any(
        record.get("method") == request["method"]
        and record.get("params") == request["params"]
        for record in earlier
    )


def fault_now(fault: str | None, first: bool) -> str | None:
    if fault not in FIRST_REQUEST_FAULTS:
        return fault
    return FIRST_REQUEST_FAULTS[fault] if first else None


def answer(
    script: Script, message: Message, authorization: str = "", first: bool = True
) -> Answer:
    method = message.get("method")
    if "id" not in message:
        hangs = script.faults.get(str(method)) == HANG
        return Answer(None, HANG if hangs else None)
    request_id = message["id"]
    params = message.get("params")
    meta = params.get("_meta") if isinstance(params, dict) else None
    if script.legacy:
        return Answer(error_of(request_id, METHOD_NOT_FOUND, "Method not found"))
    if script.era == LEGACY_VERSION:
        return _legacy_answer(script, message, authorization, first)
    if (
        not isinstance(params, dict)
        or not isinstance(meta, dict)
        or meta.get(META_VERSION) != PROTOCOL_VERSION
        or meta.get(META_CAPABILITIES) != {}
    ):
        return Answer(
            error_of(request_id, UNSUPPORTED_VERSION, "Unsupported protocol version")
        )
    if method == DISCOVER:
        return Answer(
            result_of(
                request_id,
                {
                    "supportedVersions": [PROTOCOL_VERSION],
                    "capabilities": {"tools": {}},
                    "ttlMs": script.ttl_ms,
                    "cacheScope": "public",
                },
            )
        )
    return _tools_answer(script, request_id, method, params, authorization, first)


def _tools_answer(
    script: Script,
    request_id: object,
    method: object,
    params: Message,
    authorization: str,
    first: bool,
) -> Answer:
    if method == TOOLS_LIST:
        fault = script.faults.get(TOOLS_LIST)
        if fault in HTTP_REJECTIONS:
            return Answer(_rejection_of(request_id, str(fault)), fault)
        opens_listing = "cursor" not in params
        if opens_listing and fault_now(fault, first) == DROP:
            return Answer(None, DROP)
        return Answer(_page(script, request_id, params.get("cursor")))
    if method == TOOLS_CALL:
        return _call(script, request_id, params, authorization, first)
    return Answer(error_of(request_id, METHOD_NOT_FOUND, "Method not found"))


def _rejection_of(request_id: object, fault: str) -> Message:
    if fault == BAD_VERSION:
        return error_of(request_id, UNSUPPORTED_VERSION, "Unsupported protocol version")
    return error_of(None, SERVER_ERROR, NO_SESSION)


def _legacy_answer(
    script: Script, message: Message, authorization: str, first: bool
) -> Answer:
    request_id = message["id"]
    method = message.get("method")
    params = message.get("params", {})
    fault = script.faults.get(str(method))
    if method in (DISCOVER, INITIALIZE) and fault == HANG:
        return Answer(None, HANG)
    if method == INITIALIZE:
        if fault == RPC_ERROR:
            return Answer(error_of(request_id, INVALID_PARAMS, "Unsupported version"))
        initialized = {
            "protocolVersion": script.initialize_version,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fake-mcp", "version": "1.0.0"},
        }
        return Answer({"jsonrpc": "2.0", "id": request_id, "result": initialized})
    if not isinstance(params, dict):
        return Answer(error_of(request_id, INVALID_PARAMS, "Invalid params"))
    answered = _tools_answer(script, request_id, method, params, authorization, first)
    return Answer(_legacy_shaped(answered.reply), answered.fault)


def _legacy_shaped(reply: Message | None) -> Message | None:
    result = None if reply is None else reply.get("result")
    if reply is None or not isinstance(result, dict):
        return reply
    kept = {
        key: value
        for key, value in result.items()
        if key not in LEGACY_ONLY_RESULT_KEYS
    }
    return {**reply, "result": kept}


def _page(script: Script, request_id: object, cursor: object) -> Message:
    first = int(cursor) if isinstance(cursor, str) else 0
    size = script.page_size if script.page_size is not None else len(script.tools)
    page: Message = {
        "tools": script.tools[first : first + size],
        "ttlMs": script.ttl_ms,
        "cacheScope": "public",
    }
    if first + size < len(script.tools):
        page["nextCursor"] = str(first + size)
    return result_of(request_id, page)


def _call(
    script: Script,
    request_id: object,
    params: Message,
    authorization: str,
    first: bool,
) -> Answer:
    name = params.get("name")
    if not any(tool.get("name") == name for tool in script.tools):
        return Answer(error_of(request_id, INVALID_PARAMS, f"Unknown tool: {name}"))
    fault = fault_now(script.faults.get(str(name)), first)
    if fault in (DROP, EXIT, HANG, EXPIRED):
        return Answer(None, fault)
    if fault in HTTP_REJECTIONS:
        return Answer(_rejection_of(request_id, str(fault)), fault)
    if fault == HEADER_MISMATCHED:
        return Answer(error_of(request_id, HEADER_MISMATCH, "Header mismatch"))
    if fault == TOOL_ERROR:
        failed = {"content": [{"type": "text", "text": "boom"}], "isError": True}
        return Answer(result_of(request_id, failed))
    if fault == MALFORMED:
        return Answer(result_of(request_id, {"content": 42}))
    if fault == NON_FINITE:
        return Answer(result_of(request_id, {"structuredContent": {"score": NAN}}))
    if fault == OVERSIZE:
        return Answer(text_result(request_id, "x" * OVERSIZED_TEXT_BYTES))
    if fault == OVERSIZE_LINE:
        return Answer(text_result(request_id, "x" * OVERSIZED_LINE_TEXT_BYTES))
    if fault == INVALID_ARGUMENTS:
        return Answer(error_of(request_id, INVALID_PARAMS, "Invalid params"))
    if fault == LONE_SURROGATE_TEXT:
        return Answer(text_result(request_id, TEXT_WITH_LONE_SURROGATE))
    if fault == LONE_SURROGATE_ERROR_TEXT:
        failed = {
            "content": [{"type": "text", "text": TEXT_WITH_LONE_SURROGATE}],
            "isError": True,
        }
        return Answer(result_of(request_id, failed))
    if fault == LONE_SURROGATE_KEY:
        structured = {"structuredContent": {TEXT_WITH_LONE_SURROGATE: 1}}
        return Answer(result_of(request_id, structured))
    if fault == ECHO_AUTHORIZATION:
        return Answer(text_result(request_id, authorization))
    if name in script.texts:
        return Answer(text_result(request_id, script.texts[str(name)]))
    arguments = params.get("arguments", {})
    echoed = text_result(request_id, json.dumps(arguments, sort_keys=True))
    return Answer(echoed, fault if fault in (COMPRESSED, HELD) else None)


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def _event_stream(reply: Message, server_requests: Sequence[Message]) -> bytes:
    progress = {
        "jsonrpc": "2.0",
        "method": "notifications/progress",
        "params": {"progress": 1},
    }
    requests = "".join(
        f"event: message\ndata: {json.dumps(server_request)}\n\n"
        for server_request in server_requests
    )
    return (
        requests + f"event: message\r\ndata: {json.dumps(progress)}\r\n\r\n"
        ": keep-alive\r\n\r\n"
        f"event: message\ndata: {json.dumps(reply)}\n\n"
    ).encode()


def _recorded(message: Message) -> Record:
    params = message.get("params")
    visible = (
        {key: value for key, value in params.items() if key != "_meta"}
        if isinstance(params, dict)
        else {}
    )
    return {
        "id": message.get("id"),
        "method": message.get("method"),
        "params": visible,
        "meta": isinstance(params, dict) and "_meta" in params,
    }


def _in_session(script: Script, headers: Mapping[str, str]) -> bool:
    return headers.get("mcp-protocol-version") == LEGACY_VERSION and (
        script.stateless or "mcp-session-id" in headers
    )


def deletes_of(records: Sequence[Record]) -> list[Record]:
    return [record for record in records if record.get("http") == DELETE]


def replies_of(records: Sequence[Record]) -> list[Record]:
    return [record for record in records if "reply" in record]


class _BurstTolerantHTTPServer(ThreadingHTTPServer):
    request_queue_size = LISTEN_BACKLOG
    daemon_threads = True


class FakeMcpHttp:
    def __init__(self, script: Script, port: int = 0) -> None:
        self.script = script
        self.records: list[Record] = []
        self.max_concurrency = 0
        self._in_flight = 0
        self._sessions_opened = 0
        self._live_sessions: set[str] = set()
        self._connections: set[socket.socket] = set()
        self._lock = threading.Lock()
        self._held_released = threading.Event()
        self._server = _BurstTolerantHTTPServer(
            ("127.0.0.1", port), self._handler_class()
        )
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": SHUTDOWN_POLL_INTERVAL_S},
            daemon=True,
        )

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/mcp"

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
        with self._lock:
            connections = list(self._connections)
        for connection in connections:
            with suppress(OSError):
                connection.shutdown(socket.SHUT_RDWR)

    def release_held(self) -> None:
        self._held_released.set()

    def expire_sessions(self) -> None:
        with self._lock:
            self._live_sessions.clear()

    def _open_session(self) -> str:
        with self._lock:
            self._sessions_opened += 1
            reopened = f"{self.script.session_id}-{self._sessions_opened}"
            session_id = (
                self.script.session_id if self._sessions_opened == 1 else reopened
            )
            self._live_sessions.add(session_id)
        return session_id

    def _end_session(self, session_id: str | None) -> None:
        with self._lock:
            self._live_sessions.discard(session_id or "")

    def _is_expired(self, headers: Mapping[str, str]) -> bool:
        session_id = headers.get("mcp-session-id")
        with self._lock:
            return session_id is not None and session_id not in self._live_sessions

    def _record(self, record: Record) -> None:
        with self._lock:
            self.records.append(record)

    def _record_request(self, request: Record) -> bool:
        with self._lock:
            first = not repeats(self.records, request)
            self.records.append(request)
        return first

    def _connected(self, connection: socket.socket) -> None:
        with self._lock:
            self._connections.add(connection)

    def _disconnected(self, connection: socket.socket) -> None:
        with self._lock:
            self._connections.discard(connection)

    def _begin_call(self) -> None:
        with self._lock:
            self._in_flight += 1
            self.max_concurrency = max(self.max_concurrency, self._in_flight)

    def _end_call(self) -> None:
        with self._lock:
            self._in_flight -= 1

    def _handler_class(self) -> type[BaseHTTPRequestHandler]:
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                super().setup()
                fake._connected(self.connection)

            def finish(self) -> None:
                fake._disconnected(self.connection)
                super().finish()

            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                message: Message = json.loads(self.rfile.read(length))
                headers = self._headers()
                if "method" not in message:
                    self._serve_reply(message, headers)
                    return
                first = fake._record_request({**_recorded(message), "headers": headers})
                if fake.script.legacy:
                    self._send(fake.script.legacy_status, "text/plain", b"Not Found")
                    return
                if fake.script.redirect_to:
                    self.send_response(307)
                    self.send_header("location", fake.script.redirect_to)
                    self.send_header("content-length", "0")
                    self.end_headers()
                    return
                if fake.script.era == LEGACY_VERSION:
                    self._serve_legacy(message, headers, first)
                    return
                if headers.get(
                    "mcp-protocol-version"
                ) != PROTOCOL_VERSION or headers.get("mcp-method") != message.get(
                    "method"
                ):
                    mismatch = error_of(
                        message.get("id"), HEADER_MISMATCH, "Header mismatch"
                    )
                    self._send_json(400, mismatch)
                    return
                answered = answer(
                    fake.script, message, headers.get("authorization", ""), first
                )
                self._answer(message, answered)

            def do_DELETE(self) -> None:
                headers = self._headers()
                fake._record({"http": DELETE, "headers": headers})
                if fake.script.faults.get(DELETE) == HANG:
                    self._reply(Answer(None, HANG))
                    return
                fake._end_session(headers.get("mcp-session-id"))
                self._send(fake.script.delete_status, "text/plain", b"")

            def _headers(self) -> dict[str, str]:
                return {name.lower(): value for name, value in self.headers.items()}

            def _serve_reply(
                self, message: Message, headers: Mapping[str, str]
            ) -> None:
                fake._record({"reply": message, "headers": headers})
                time.sleep(fake.script.reply_hold_s)
                fake._record({"event": "reply_answered"})
                self._send(fake.script.reply_status, "text/plain", b"")

            def _serve_legacy(
                self, message: Message, headers: Mapping[str, str], first: bool
            ) -> None:
                if message.get("method") == INITIALIZE:
                    self._send_session(answer(fake.script, message, first=first))
                    return
                if fake._is_expired(headers):
                    self._send(404, "text/plain", b"Not Found")
                    return
                if not _in_session(fake.script, headers):
                    self._send_rejection()
                    return
                answered = answer(
                    fake.script, message, headers.get("authorization", ""), first
                )
                if answered.fault == HELD:
                    fake._held_released.wait(HANG_S)
                    if fake._is_expired(headers):
                        self._send(404, "text/plain", b"Not Found")
                        return
                self._answer(message, answered)

            def _answer(self, message: Message, answered: Answer) -> None:
                if message.get("method") != TOOLS_CALL:
                    self._reply(answered)
                    return
                fake._begin_call()
                try:
                    self._reply(answered, fake.script.server_requests)
                finally:
                    fake._end_call()

            def _send_session(self, answered: Answer) -> None:
                if answered.reply is None:
                    self._reply(answered)
                    return
                payload = json.dumps(answered.reply).encode()
                self.send_response(200)
                self.send_header("content-type", "application/json")
                if not fake.script.stateless:
                    self.send_header("mcp-session-id", fake._open_session())
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def _send_rejection(self) -> None:
                if fake.script.rejection == REJECT_EMPTY:
                    self._send(400, "text/plain", b"")
                elif fake.script.rejection == REJECT_TEXT:
                    self._send(400, "text/plain", NO_SESSION.encode())
                else:
                    self._send_json(400, error_of(None, SERVER_ERROR, NO_SESSION))

            def _reply(
                self, answered: Answer, server_requests: Sequence[Message] = ()
            ) -> None:
                if answered.fault == DROP:
                    self._disconnect()
                    return
                if answered.fault == EXPIRED:
                    self._send(404, "text/plain", b"Not Found")
                    return
                if answered.fault in HTTP_REJECTIONS and answered.reply is not None:
                    self._send_json(400, answered.reply)
                    return
                waited_s = HANG_S if answered.fault == HANG else fake.script.delay_s
                if not self._client_stays(waited_s):
                    fake._record({"event": "closed"})
                    self.close_connection = True
                    return
                if answered.fault == HANG:
                    self._disconnect()
                elif answered.reply is None:
                    self._send(202, "application/json", b"")
                elif answered.fault == COMPRESSED:
                    self._send_stacked_gzip(answered.reply)
                elif fake.script.sse:
                    self._send_sse(answered.reply, server_requests)
                else:
                    self._send_json(200, answered.reply)

            def _client_stays(self, seconds: float) -> bool:
                deadline = time.monotonic() + seconds
                while time.monotonic() < deadline:
                    readable, _, _ = select.select(
                        [self.connection], [], [], CLIENT_POLL_S
                    )
                    if readable and not self.connection.recv(1, socket.MSG_PEEK):
                        return False
                return True

            def _disconnect(self) -> None:
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)

            def _send_json(self, status: int, message: Message) -> None:
                self._send(status, "application/json", json.dumps(message).encode())

            def _send_stacked_gzip(self, reply: Message) -> None:
                content_type, payload = (
                    (EVENT_STREAM, _event_stream(reply, ()))
                    if fake.script.sse
                    else ("application/json", json.dumps(reply).encode())
                )
                self._send(
                    200,
                    content_type,
                    gzip.compress(gzip.compress(payload)),
                    content_encoding=STACKED_GZIP,
                )

            def _send(
                self,
                status: int,
                content_type: str,
                payload: bytes,
                content_encoding: str | None = None,
            ) -> None:
                self.send_response(status)
                self.send_header("content-type", content_type)
                if content_encoding is not None:
                    self.send_header("content-encoding", content_encoding)
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def _send_sse(
                self, reply: Message, server_requests: Sequence[Message]
            ) -> None:
                events = _event_stream(reply, server_requests)
                self.close_connection = True
                self.send_response(200)
                self.send_header("content-type", EVENT_STREAM)
                self.send_header("connection", "close")
                self.end_headers()
                midpoint = len(events) // 2
                self.wfile.write(events[:midpoint])
                self.wfile.flush()
                self.wfile.write(events[midpoint:])

            def log_message(self, format: str, *args: object) -> None:
                return

        return Handler


def _serve_stdio(script: Script, log_path: Path) -> None:
    log_lock = threading.Lock()
    out_lock = threading.Lock()

    def record(entry: Record) -> None:
        with log_lock, log_path.open("a") as log:
            log.write(json.dumps(entry) + "\n")

    def serve(message: Message, first: bool) -> None:
        answered = answer(script, message, first=first)
        if answered.fault in (EXIT, DROP):
            os._exit(CHILD_EXIT_CODE)
        if answered.fault == HANG or answered.reply is None:
            return
        time.sleep(script.delay_s)
        server_requests = (
            script.server_requests if message.get("method") == TOOLS_CALL else []
        )
        with out_lock:
            for server_request in server_requests:
                sys.stdout.write(json.dumps(server_request) + "\n")
            sys.stdout.write(json.dumps(answered.reply) + "\n")
            sys.stdout.flush()

    earlier: list[Record] = (
        [json.loads(line) for line in log_path.read_text().splitlines()]
        if log_path.exists()
        else []
    )
    record({"event": "started", "pid": os.getpid(), "env": sorted(os.environ)})
    for line in sys.stdin:
        message: Message = json.loads(line)
        if "method" not in message:
            record({"reply": message})
            continue
        request = _recorded(message)
        first = not repeats(earlier, request)
        earlier.append(request)
        record(request)
        threading.Thread(target=serve, args=(message, first), daemon=True).start()


def main(arguments: list[str]) -> None:
    script_path, log_path = arguments
    script = Script(**json.loads(Path(script_path).read_text()))
    _serve_stdio(script, Path(log_path))


if __name__ == "__main__":
    main(sys.argv[1:])
