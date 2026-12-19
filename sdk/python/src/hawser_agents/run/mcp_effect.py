from hawser_agents.mcp import Bearers, McpFailure, McpRoute, McpServers, McpTimedOut
from hawser_agents.run.effects import ToolCall
from hawser_agents.run.inputs import Completion, ToolError, ToolOutput
from hawser_agents.run.tool_effect import TOOL_TIMED_OUT


async def call_mcp_tool(
    call: ToolCall,
    route: McpRoute,
    mcp: McpServers,
    tenant: str,
    bearers: Bearers,
) -> Completion:
    outcome = await mcp.call(route, call.arguments, tenant, bearers)
    if isinstance(outcome, McpTimedOut):
        return ToolError(call.seq, TOOL_TIMED_OUT, timed_out=True)
    if isinstance(outcome, McpFailure):
        return ToolError(call.seq, outcome.message)
    return ToolOutput(call.seq, outcome.value)
