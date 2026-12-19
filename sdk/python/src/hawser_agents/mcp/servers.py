import asyncio
import os
import weakref
from collections import Counter
from collections.abc import Mapping, Sequence

from hawser_agents.errors import CoreDefect, StartError
from hawser_agents.mcp.config import Bearers, McpHttp, McpServer
from hawser_agents.mcp.connection import Connection
from hawser_agents.mcp.results import McpOutcome, McpRoute
from hawser_agents.providers import is_header_safe_api_key


class McpServers:
    def __init__(self, servers: Sequence[McpServer]) -> None:
        uses = Counter(server.name for server in servers)
        duplicates = sorted(name for name, count in uses.items() if count > 1)
        if duplicates:
            raise ValueError(f"duplicate MCP server name: {duplicates}")
        self._servers = {server.name: server for server in servers}
        self._connections: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, dict[str, Connection]
        ] = weakref.WeakKeyDictionary()

    @property
    def names(self) -> list[str]:
        return sorted(self._servers)

    def bearers(self) -> dict[str, str]:
        bearers: dict[str, str] = {}
        for server in self._servers.values():
            variable = server.bearer_env if isinstance(server, McpHttp) else None
            if variable is None:
                continue
            source = f"mcp.{server.name}.bearer"
            bearer = os.environ.get(variable)
            if not bearer:
                raise StartError(f"{source}: set {variable}")
            if not is_header_safe_api_key(bearer):
                raise StartError(f"{source}: not a valid HTTP header value")
            bearers[server.name] = bearer
        return bearers

    async def tool_docs(self, bearers: Bearers) -> list[Mapping[str, object]]:
        listings = await asyncio.gather(
            *(
                self._connection(name).tool_docs(bearers.get(name))
                for name in self._servers
            )
        )
        return [doc for docs in listings for doc in docs]

    async def call(
        self,
        route: McpRoute,
        arguments: Mapping[str, object],
        tenant: str,
        bearers: Bearers,
    ) -> McpOutcome:
        if route.server not in self._servers:
            raise CoreDefect(
                f"core dispatched a call to an MCP server this agent lacks: "
                f"{route.server!r}"
            )
        connection = self._connection(route.server)
        return await connection.call(
            route, arguments, tenant, bearers.get(route.server)
        )

    async def aclose(self) -> None:
        self._abandon_ended_loops()
        connections = self._connections.pop(asyncio.get_running_loop(), {})
        for connection in connections.values():
            await connection.aclose()

    def _connection(self, name: str) -> Connection:
        loop = asyncio.get_running_loop()
        connections = self._connections.get(loop)
        if connections is None:
            self._abandon_ended_loops()
            connections = self._connections.setdefault(loop, {})
        connection = connections.get(name)
        if connection is None:
            connection = Connection(self._servers[name])
            connections[name] = connection
        return connection

    def _abandon_ended_loops(self) -> None:
        ended = [loop for loop in self._connections if loop.is_closed()]
        for loop in ended:
            for connection in self._connections.pop(loop).values():
                connection.abandon()
