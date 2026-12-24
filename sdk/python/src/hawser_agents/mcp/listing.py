import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from hawser_agents.core import call_json, doc_array, doc_object, doc_string
from hawser_agents.mcp.config import McpServer, McpToolSettings
from hawser_agents.mcp.jsonrpc import (
    LISTING_TIMEOUT_S,
    RESULT_INVALID,
    SERVER_UNAVAILABLE,
    TOOLS_LIST,
    Fault,
    RpcError,
    Transport,
    answer,
)

METHOD_HEADER = "Mcp-Method"
MAX_LISTING_PAGES = 10
LISTING_BUDGET_S = LISTING_TIMEOUT_S * MAX_LISTING_PAGES
MAX_LISTED_TOOLS = 500
MAX_LOGGED_TOOL_NAME_CHARS = 128
MILLISECONDS_PER_SECOND = 1000
LISTING_TOO_LARGE = "MCP tool listing too large"
DEFAULT_TOOL_SETTINGS = McpToolSettings()


@dataclass(frozen=True)
class Listing:
    docs: tuple[Mapping[str, object], ...]
    names: frozenset[str]
    dropped: frozenset[tuple[str | None, str]]
    expires_at: float


async def fetch_listing(
    transport: Transport, server: McpServer, bearer: str | None
) -> Listing:
    await transport.negotiate()
    tools: list[object] = []
    ttl_s = float("inf")
    cursor: str | None = None
    for _ in range(MAX_LISTING_PAGES):
        page = await _listing_page(transport, cursor, bearer)
        tools += _page_tools(page)
        if len(tools) > MAX_LISTED_TOOLS:
            raise Fault(LISTING_TOO_LARGE)
        ttl_s = min(ttl_s, _ttl_s(page))
        cursor = _next_cursor(page)
        if cursor is None:
            break
    else:
        raise Fault(LISTING_TOO_LARGE)
    normalized = call_json({"type": "mcp_tools", "server": server.name, "tools": tools})
    return Listing(
        docs=tuple(
            _tool_doc(spec, server.tools)
            for spec in doc_array(normalized.get("tools"), "mcp_tools.tools")
        ),
        names=_listed_names(tools),
        dropped=_dropped_tools(normalized),
        expires_at=asyncio.get_running_loop().time() + ttl_s,
    )


async def _listing_page(
    transport: Transport, cursor: str | None, bearer: str | None
) -> Mapping[str, object]:
    params = {} if cursor is None else {"cursor": cursor}
    try:
        async with asyncio.timeout(LISTING_TIMEOUT_S):
            reply = await transport.request(
                TOOLS_LIST, params, {METHOD_HEADER: TOOLS_LIST}, bearer
            )
    except TimeoutError:
        raise Fault(SERVER_UNAVAILABLE) from None
    page = answer(reply)
    if isinstance(page, RpcError):
        raise Fault(SERVER_UNAVAILABLE)
    return page


def _tool_doc(
    spec: object, settings: Mapping[str, McpToolSettings]
) -> Mapping[str, object]:
    listed = doc_object(spec, "mcp_tools.tools[]")
    route = doc_object(listed.get("mcp"), "mcp_tools.tools[].mcp")
    tool = doc_string(route.get("tool"), "mcp_tools.tools[].mcp.tool")
    setting = settings.get(tool, DEFAULT_TOOL_SETTINGS)
    doc: dict[str, object] = {
        **listed,
        "requires_approval": setting.requires_approval,
    }
    if setting.redact:
        doc["redact"] = list(setting.redact)
    if setting.at_most_once:
        doc["at_most_once"] = True
    return doc


def _dropped_tools(
    normalized: Mapping[str, object],
) -> frozenset[tuple[str | None, str]]:
    dropped: set[tuple[str | None, str]] = set()
    for entry in doc_array(normalized.get("dropped"), "mcp_tools.dropped"):
        fields = doc_object(entry, "mcp_tools.dropped[]")
        tool = fields.get("tool")
        problem = doc_string(fields.get("problem"), "mcp_tools.dropped[].problem")
        name = tool[:MAX_LOGGED_TOOL_NAME_CHARS] if isinstance(tool, str) else None
        dropped.add((name, problem))
    return frozenset(dropped)


def _listed_names(tools: Sequence[object]) -> frozenset[str]:
    return frozenset(
        name
        for tool in tools
        if isinstance(tool, dict) and isinstance(name := tool.get("name"), str)
    )


def _page_tools(page: Mapping[str, object]) -> list[object]:
    tools = page.get("tools")
    if not isinstance(tools, list):
        raise Fault(RESULT_INVALID)
    return tools


def _next_cursor(page: Mapping[str, object]) -> str | None:
    cursor = page.get("nextCursor")
    if cursor is not None and not isinstance(cursor, str):
        raise Fault(RESULT_INVALID)
    return cursor


def _ttl_s(page: Mapping[str, object]) -> float:
    ttl_ms = page.get("ttlMs")
    if isinstance(ttl_ms, bool) or not isinstance(ttl_ms, int | float) or ttl_ms < 0:
        return 0
    return ttl_ms / MILLISECONDS_PER_SECOND
