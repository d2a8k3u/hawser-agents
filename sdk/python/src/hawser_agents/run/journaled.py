from collections.abc import Mapping

from hawser_agents.core import doc_array, doc_object, doc_string
from hawser_agents.errors import AgentMismatch
from hawser_agents.run.tree import Wiring


def check_wiring_covers(
    run_id: str, journaled: Mapping[str, object], wiring: Wiring
) -> None:
    lacking = set(_code_tool_names(journaled)) - wiring.tools.keys()
    if lacking:
        raise AgentMismatch(
            f"run {run_id!r} journaled tools this agent lacks: {sorted(lacking)}"
        )
    lacking_servers = set(_mcp_servers(journaled)) - set(wiring.mcp.names)
    if lacking_servers:
        raise AgentMismatch(
            f"run {run_id!r} journaled MCP servers this agent lacks: "
            f"{sorted(lacking_servers)}"
        )
    memory_name = _memory_name(journaled)
    bound = wiring.memory
    if memory_name is not None and (bound is None or bound.name != memory_name):
        raise AgentMismatch(
            f"run {run_id!r} journaled memory {memory_name!r}, which this agent lacks"
        )


def _code_tool_names(agent: Mapping[str, object]) -> list[str]:
    tools = [
        doc_object(tool, "run_started.agent.tools[]")
        for tool in doc_array(agent.get("tools", []), "run_started.agent.tools")
    ]
    return [
        doc_string(tool.get("name"), "run_started.agent.tools[].name")
        for tool in tools
        if "mcp" not in tool
    ]


def _memory_name(agent: Mapping[str, object]) -> str | None:
    memory = agent.get("memory")
    if memory is None:
        return None
    return doc_string(
        doc_object(memory, "run_started.agent.memory").get("name"),
        "run_started.agent.memory.name",
    )


def _mcp_servers(agent: Mapping[str, object]) -> list[str]:
    servers = doc_array(agent.get("mcp_servers", []), "run_started.agent.mcp_servers")
    return [doc_string(server, "run_started.agent.mcp_servers[]") for server in servers]
