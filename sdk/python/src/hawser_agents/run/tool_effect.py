import asyncio
import concurrent.futures
import contextvars
import inspect
import json
from collections.abc import Awaitable, Mapping
from functools import partial
from typing import cast

from hawser_agents.errors import CoreDefect
from hawser_agents.run.effects import ToolCall
from hawser_agents.run.inputs import (
    Completion,
    ToolError,
    ToolOutput,
    rejection_message,
)
from hawser_agents.tools import Tool, ToolContext
from hawser_agents.tracing import RunTracing

TOOL_TIMED_OUT = "Tool timed out"
TOOL_CANCELLED = "Tool cancelled"
TOOL_CANCEL_GRACE_S = 1


async def call_code_tool(
    call: ToolCall,
    tools: Mapping[str, Tool],
    timeout_s: float,
    pool: concurrent.futures.ThreadPoolExecutor,
    tracing: RunTracing,
    run_id: str,
) -> Completion:
    tool = tools.get(call.tool)
    if tool is None:
        raise CoreDefect(f"core dispatched a tool this agent lacks: {call.tool!r}")
    context = ToolContext(run_id=run_id, idempotency_key=call.key)
    execution = _execute(tool, call.arguments, context, pool, tracing)
    try:
        await asyncio.wait([execution], timeout=timeout_s)
    finally:
        timed_out = not execution.done()
        if timed_out:
            await _cancel_tool(execution, tool.name, tracing)
    if timed_out:
        return ToolError(call.seq, TOOL_TIMED_OUT, timed_out=True)
    if execution.cancelled():
        return ToolError(call.seq, TOOL_CANCELLED)
    failure = execution.exception()
    if failure is not None:
        return ToolError(call.seq, str(failure))
    output = execution.result()
    try:
        json.dumps(output, allow_nan=False)
    except (TypeError, ValueError) as unencodable:
        return ToolError(call.seq, rejection_message(str(unencodable)))
    return ToolOutput(call.seq, output)


def _execute(
    tool: Tool,
    arguments: Mapping[str, object],
    context: ToolContext,
    pool: concurrent.futures.ThreadPoolExecutor,
    tracing: RunTracing,
) -> asyncio.Future[object]:
    if inspect.iscoroutinefunction(tool.fn):
        invocation = tool.invoke(arguments, context)
        return asyncio.ensure_future(cast(Awaitable[object], invocation))
    work = contextvars.copy_context().run
    job = pool.submit(work, tool.invoke, arguments, context)
    execution = asyncio.wrap_future(job)
    execution.add_done_callback(
        partial(_report_abandoned_thread, job, tracing, tool.name)
    )
    return execution


async def _cancel_tool(
    execution: asyncio.Future[object], tool: str, tracing: RunTracing
) -> None:
    execution.cancel()
    _, unfinished = await asyncio.wait([execution], timeout=TOOL_CANCEL_GRACE_S)
    if unfinished:
        tracing.tool_task_running(tool)


def _report_abandoned_thread(
    job: concurrent.futures.Future[object],
    tracing: RunTracing,
    tool: str,
    execution: asyncio.Future[object],
) -> None:
    if execution.cancelled() and job.running():
        tracing.tool_thread_running(tool)
