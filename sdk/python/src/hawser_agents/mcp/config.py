from collections.abc import Mapping, Sequence
from dataclasses import KW_ONLY, dataclass, field

from hawser_agents.bounds import at_least_one_in_flight, bounded_seconds
from hawser_agents.core import CoreRejected, call_json
from hawser_agents.providers import has_credentials, is_allowed_base_url

Bearers = Mapping[str, str]


def _check_server(name: str, call_timeout_s: float, max_in_flight: int) -> None:
    try:
        call_json({"type": "mcp_tools", "server": name, "tools": []})
    except CoreRejected as rejected:
        raise ValueError(f"MCP {rejected.message}") from None
    bounded_seconds(call_timeout_s, "call_timeout_s")
    at_least_one_in_flight(max_in_flight)


@dataclass(frozen=True)
class McpToolSettings:
    requires_approval: bool = False
    redact: Sequence[str] = ()
    idempotent: bool = False
    at_most_once: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.idempotent, bool):
            raise TypeError("idempotent must be a bool")
        if not isinstance(self.at_most_once, bool):
            raise TypeError("at_most_once must be a bool")
        if self.at_most_once and self.idempotent:
            raise ValueError("at_most_once and idempotent exclude each other")


@dataclass(frozen=True)
class McpHttp:
    name: str
    url: str
    _: KW_ONLY
    bearer_env: str | None = None
    tools: Mapping[str, McpToolSettings] = field(default_factory=dict)
    connect_timeout_s: float = 10
    call_timeout_s: float = 60
    max_in_flight: int = 16

    def __post_init__(self) -> None:
        _check_server(self.name, self.call_timeout_s, self.max_in_flight)
        bounded_seconds(self.connect_timeout_s, "connect_timeout_s")
        if not is_allowed_base_url(self.url):
            raise ValueError("url: https required off loopback")
        if has_credentials(self.url):
            raise ValueError("url: credentials not allowed")


@dataclass(frozen=True)
class McpStdio:
    name: str
    command: str
    args: Sequence[str] = ()
    _: KW_ONLY
    env: Mapping[str, str] = field(default_factory=dict, repr=False)
    tools: Mapping[str, McpToolSettings] = field(default_factory=dict)
    call_timeout_s: float = 60
    max_in_flight: int = 16

    def __post_init__(self) -> None:
        _check_server(self.name, self.call_timeout_s, self.max_in_flight)


McpServer = McpHttp | McpStdio
