from hawser_agents.core import doc_count, doc_string
from hawser_agents.errors import CoreDefect
from hawser_agents.memory import (
    DEFAULT_K,
    MEMORY_FAILURES,
    MEMORY_UNAVAILABLE,
    MEMORY_WRITE,
    Memory,
    failure_cause_class,
    hit_doc,
    memory_failure_code,
    memory_filter,
    memory_items,
    searched_with_fallback,
)
from hawser_agents.run.effects import MemoryUse, ToolCall
from hawser_agents.run.inputs import Completion, ToolError, ToolOutput
from hawser_agents.tracing import RunTracing


async def call_memory(
    call: ToolCall,
    use: MemoryUse,
    bound: Memory | None,
    tenant: str,
    run_id: str,
    tracing: RunTracing,
) -> Completion:
    if bound is None or bound.name != use.name:
        raise CoreDefect(f"core dispatched a memory this agent lacks: {use.name!r}")
    try:
        if use.op == MEMORY_WRITE:
            return ToolOutput(
                call.seq, {"ids": await _remember(bound, call, use, tenant, run_id)}
            )
        hits = await bound.recall(
            tenant,
            use.namespace,
            doc_string(call.arguments.get("query"), "memory_search.query"),
            doc_count(call.arguments.get("k", DEFAULT_K), "memory_search.k"),
            memory_filter(call.arguments.get("filter"), "memory_search.filter"),
        )
    except MEMORY_FAILURES as failure:
        code = memory_failure_code(failure)
        if code == MEMORY_UNAVAILABLE:
            tracing.memory_unavailable(use.namespace, failure_cause_class(failure))
        return ToolError(call.seq, code)
    tracing.memory_searched(call.seq, searched_with_fallback(hits))
    return ToolOutput(call.seq, {"hits": [hit_doc(hit) for hit in hits]})


async def _remember(
    memory: Memory, call: ToolCall, use: MemoryUse, tenant: str, run_id: str
) -> list[str]:
    if use.ids is None:
        raise CoreDefect("core dispatched a memory write without item ids")
    items = memory_items(call.arguments.get("items"), "memory_write.items")
    return await memory.remember(tenant, use.namespace, items, use.ids, run_id=run_id)
