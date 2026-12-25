from collections.abc import Mapping
from dataclasses import dataclass

from hawser_agents.mcp.jsonrpc import RESULT_INVALID

COMPLETE = "complete"
TEXT_BLOCK = "text"
TOOL_FAILED = "MCP tool reported an error"
TOOL_UNAVAILABLE = "tool_unavailable"
MAX_ERROR_TEXT_BYTES = 1024


@dataclass(frozen=True)
class McpRoute:
    server: str
    tool: str
    headers: Mapping[str, str]
    at_most_once: bool = False


@dataclass(frozen=True)
class McpOutput:
    value: object


@dataclass(frozen=True)
class McpFailure:
    message: str


@dataclass(frozen=True)
class McpTimedOut:
    pass


McpResult = McpOutput | McpFailure
McpOutcome = McpResult | McpTimedOut


def tool_outcome(result: Mapping[str, object]) -> McpResult:
    failed = result.get("isError", False)
    if result.get("resultType", COMPLETE) != COMPLETE or not isinstance(failed, bool):
        return McpFailure(RESULT_INVALID)
    structured = result.get("structuredContent")
    if structured is not None and not failed:
        return McpOutput(structured)
    text = _content_text(result.get("content"))
    if text is None:
        return McpFailure(RESULT_INVALID)
    if failed:
        return McpFailure(capped(text) or TOOL_FAILED)
    return McpOutput(text)


def capped(text: str) -> str:
    return text.encode()[:MAX_ERROR_TEXT_BYTES].decode(errors="ignore")


def _content_text(content: object) -> str | None:
    if not isinstance(content, list):
        return None
    parts: list[str] = []
    for block in content:
        kind = block.get("type") if isinstance(block, dict) else None
        if not isinstance(kind, str):
            return None
        if kind != TEXT_BLOCK:
            parts.append(f"[unsupported content: {kind}]")
            continue
        text = block.get("text")
        if not isinstance(text, str):
            return None
        parts.append(text)
    return "\n".join(parts)
