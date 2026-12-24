import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from importlib.metadata import version
from typing import Literal, Protocol

PROTOCOL_VERSION = "2026-07-28"
LEGACY_PROTOCOL_VERSION = "2025-11-25"
SUPPORTED_VERSIONS = f"{PROTOCOL_VERSION} or {LEGACY_PROTOCOL_VERSION}"
REQUEST_META: Mapping[str, object] = {
    "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
    "io.modelcontextprotocol/clientCapabilities": {},
}
CLIENT_NAME = "hawser-agents"
TOOLS_LIST = "tools/list"
TOOLS_CALL = "tools/call"
DISCOVER = "server/discover"
INITIALIZE = "initialize"
INITIALIZED = "notifications/initialized"
PING = "ping"
CANCELLED = "notifications/cancelled"
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
HEADER_MISMATCH = -32020
MODERN_ERROR_CODES = frozenset({HEADER_MISMATCH, -32021, -32022})
LISTING_TIMEOUT_S = 10
NOTIFY_TIMEOUT_S = 2
MAX_SESSION_ID_CHARS = 1024
MAX_SESSIONS_PER_SERVER = 2
MAX_SERVER_REQUESTS_PER_STREAM = 16
MAX_REQUEST_ID_CHARS = 256
SERVER_UNAVAILABLE = "MCP server unavailable"
RESULT_INVALID = "MCP result invalid"
_SURROGATE_CODE_POINT = re.compile("[\ud800-\udfff]")
_SESSION_ID = re.compile(f"[\\x21-\\x7e]{{1,{MAX_SESSION_ID_CHARS}}}")

Era = Literal["modern", "legacy"]


@dataclass(frozen=True)
class Reply:
    message: Mapping[str, object]
    size: int


@dataclass(frozen=True)
class RpcError:
    code: int
    message: str


class Fault(Exception):
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class Legacy(Fault):
    def __init__(self) -> None:
        super().__init__(SERVER_UNAVAILABLE)


class Unsent(Fault):
    def __init__(self) -> None:
        super().__init__(SERVER_UNAVAILABLE)


class Transport(Protocol):
    async def request(
        self,
        method: str,
        params: Mapping[str, object],
        headers: Mapping[str, str],
        bearer: str | None,
    ) -> Reply: ...

    async def negotiate(self) -> None: ...

    async def aclose(self) -> None: ...

    def abandon(self) -> None: ...


def request_text(
    request_id: int, method: str, params: Mapping[str, object], modern: bool
) -> bytes:
    request = {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": {**params, "_meta": REQUEST_META} if modern else params,
    }
    return json.dumps(request, ensure_ascii=False, allow_nan=False).encode()


@cache
def client_version() -> str:
    return version(CLIENT_NAME)


def initialize_params(client: str) -> Mapping[str, object]:
    return {
        "protocolVersion": LEGACY_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {"name": CLIENT_NAME, "version": client},
    }


def server_request_reply(message: Mapping[str, object]) -> Mapping[str, object] | None:
    method, request_id = message.get("method"), message.get("id")
    if not isinstance(method, str) or not _is_request_id(request_id):
        return None
    if method == PING:
        return {"jsonrpc": "2.0", "id": request_id, "result": {}}
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": METHOD_NOT_FOUND, "message": "Method not found"},
    }


def is_session_id(text: str) -> bool:
    return _SESSION_ID.fullmatch(text) is not None


def message_text(message: Mapping[str, object]) -> bytes:
    return json.dumps(message).encode()


def notification_text(method: str, params: Mapping[str, object]) -> bytes:
    return message_text({"jsonrpc": "2.0", "method": method, "params": params})


def cancellation_text(request_id: int) -> bytes:
    return notification_text(CANCELLED, {"requestId": request_id})


def message_in(payload: bytes) -> dict[str, object] | None:
    try:
        message = json.loads(payload, parse_constant=_reject_non_finite)
    except (ValueError, RecursionError):
        return None
    return message if isinstance(message, dict) else None


def is_response(message: Mapping[str, object]) -> bool:
    return "result" in message or "error" in message


def response_in(payload: bytes) -> dict[str, object] | None:
    message = message_in(payload)
    if message is not None and is_response(message):
        return message
    return None


def error_code(message: Mapping[str, object]) -> int | None:
    error = message.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, int) and not isinstance(code, bool) else None


def answer(reply: Reply) -> Mapping[str, object] | RpcError:
    if not _is_well_formed(reply.message):
        raise Fault(RESULT_INVALID)
    if "error" not in reply.message:
        result = reply.message.get("result")
        if not isinstance(result, dict):
            raise Fault(RESULT_INVALID)
        return result
    error = reply.message["error"]
    if not isinstance(error, dict):
        raise Fault(RESULT_INVALID)
    code, message = error.get("code"), error.get("message")
    if not isinstance(code, int) or isinstance(code, bool):
        raise Fault(RESULT_INVALID)
    if not isinstance(message, str):
        raise Fault(RESULT_INVALID)
    return RpcError(code, message)


def _is_request_id(value: object) -> bool:
    if isinstance(value, str):
        return len(value) <= MAX_REQUEST_ID_CHARS
    return isinstance(value, int) and not isinstance(value, bool)


def _reject_non_finite(constant: str) -> object:
    raise ValueError(f"non-finite number {constant} is not JSON")


def _is_well_formed(message: object) -> bool:
    pending = [message]
    while pending:
        value = pending.pop()
        if isinstance(value, str):
            if _SURROGATE_CODE_POINT.search(value) is not None:
                return False
        elif isinstance(value, Mapping):
            pending.extend(value.keys())
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    return True
