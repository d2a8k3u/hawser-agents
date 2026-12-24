import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

PROTOCOL_VERSION = "2026-07-28"
REQUEST_META: Mapping[str, object] = {
    "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
    "io.modelcontextprotocol/clientCapabilities": {},
}
TOOLS_LIST = "tools/list"
TOOLS_CALL = "tools/call"
DISCOVER = "server/discover"
CANCELLED = "notifications/cancelled"
INVALID_PARAMS = -32602
HEADER_MISMATCH = -32020
MODERN_ERROR_CODES = frozenset({HEADER_MISMATCH, -32021, -32022})
LISTING_TIMEOUT_S = 10
SERVER_UNAVAILABLE = "MCP server unavailable"
RESULT_INVALID = "MCP result invalid"
_SURROGATE_CODE_POINT = re.compile("[\ud800-\udfff]")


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

    async def confirm_modern(self) -> None: ...

    async def aclose(self) -> None: ...

    def abandon(self) -> None: ...


def request_text(request_id: int, method: str, params: Mapping[str, object]) -> bytes:
    request = {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": {**params, "_meta": REQUEST_META},
    }
    return json.dumps(request, ensure_ascii=False, allow_nan=False).encode()


def cancellation_text(request_id: int) -> bytes:
    notification = {
        "jsonrpc": "2.0",
        "method": CANCELLED,
        "params": {"requestId": request_id},
    }
    return json.dumps(notification).encode()


def response_in(payload: bytes) -> dict[str, object] | None:
    try:
        message = json.loads(payload, parse_constant=_reject_non_finite)
    except (ValueError, RecursionError):
        return None
    if isinstance(message, dict) and ("result" in message or "error" in message):
        return message
    return None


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
