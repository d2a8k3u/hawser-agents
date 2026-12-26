import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import NoReturn, cast

from hawser_agents.core import (
    JOURNAL_V1,
    JOURNAL_V2,
    CoreRun,
    Doc,
)
from hawser_agents.errors import CoreDefect
from hawser_agents.mcp import Bearers, McpServers
from hawser_agents.result import RunResult
from hawser_agents.run.inputs import CoreInput
from hawser_agents.run.loop import Node
from hawser_agents.run.nodes import new_loop, through_handoffs
from hawser_agents.run.outcome import settles
from hawser_agents.run.rejections import start_core
from hawser_agents.run.tree import (
    Tree,
    TreeAgent,
    TreeContext,
    TreeSession,
    TreeWorkflow,
    tree_session,
)
from hawser_agents.stream import ChildSink, DocStream
from hawser_agents.tracing import RunTracing

COMPOSITION_KEYS = ("as_tools", "handoffs", "memory", "max_children", "max_hops")


@dataclass(frozen=True)
class StartRequest:
    input: object
    run_id: str
    memory_namespace: str | None


@dataclass(frozen=True)
class _Started:
    journal_version: int
    core: CoreRun
    doc: Doc
    session: TreeSession = field(repr=False)


async def start_run(
    tree: Tree,
    tracing: RunTracing,
    request: StartRequest,
    tenant: str,
    stream: DocStream | None = None,
    child_sink: ChildSink | None = None,
) -> RunResult:
    started = await _started(tree, request, tenant, streamed=stream is not None)
    doc = started.doc
    wiring = tree.root.wiring
    tracing.run_started(doc.entries[0])
    wiring.check_providers(doc.providers)
    store = wiring.store_calls(tenant)
    epoch = await store.create(
        request.run_id,
        doc.entries,
        started.journal_version,
        closes=settles(doc),
        parent=None,
    )
    tracing.observe(doc.events)
    context = TreeContext(tree, started.session, tenant, child_sink)
    loop = new_loop(
        wiring,
        tracing,
        store,
        started.core,
        request.run_id,
        epoch,
        next_seq=len(doc.entries),
        journal_version=started.journal_version,
        bearers=started.session.root_bearers,
        context=context,
        entries=doc.entries,
        stream=stream,
    )
    node = Node(loop, lambda: loop.drive(doc, doc.effects), owns_tracing=False)
    return (await through_handoffs(context, store, node)).result


def refuse_tenantless_start(tree: Tree, request: StartRequest) -> NoReturn:
    listed = {
        name: _with_mcp_tools(member.doc, member.wiring.mcp, [])
        if member.wiring.mcp.names
        else member.doc
        for name, member in tree.members.items()
    }
    session = TreeSession(
        doc={
            "secrets": {"user": {}, "providers": {}, "mcp": {}},
            "stream": False,
            "capture_content": tree.root.wiring.capture_content,
        },
        bearers={},
        root_bearers={},
    )
    _start_core_run(tree, request, None, listed, [], session)
    raise CoreDefect("core started a run without a tenant")


async def _started(
    tree: Tree, request: StartRequest, tenant: str | None, *, streamed: bool
) -> _Started:
    session = tree_session(tree, streamed=streamed)
    listings = await asyncio.gather(
        *(
            _listed_with_mcp_tools(member.doc, member.wiring.mcp, session.bearers[name])
            for name, member in tree.members.items()
        )
    )
    listed = dict(zip(tree.members, listings, strict=True))
    root = tree.root
    root_mcp_tools = (
        await root.wiring.mcp.tool_docs(session.root_bearers)
        if isinstance(root, TreeWorkflow)
        else []
    )
    return _start_core_run(tree, request, tenant, listed, root_mcp_tools, session)


def _start_core_run(
    tree: Tree,
    request: StartRequest,
    tenant: str | None,
    listed: Mapping[str, Mapping[str, object]],
    root_mcp_tools: Sequence[Mapping[str, object]],
    session: TreeSession,
) -> _Started:
    root = tree.root
    if isinstance(root, TreeWorkflow):
        journal_version = JOURNAL_V2
        body = _workflow_body(root, listed, root_mcp_tools)
    else:
        journal_version = _journal_version(tree, request.memory_namespace)
        body = _agent_body(tree, root, listed)
    start: CoreInput = {"v": journal_version, "run_id": request.run_id, **body}
    if tenant is not None:
        start["tenant"] = tenant
    if request.memory_namespace is not None:
        start["memory_namespace"] = request.memory_namespace
    start["input"] = request.input
    start["session"] = session.doc
    core, doc = start_core(start)
    return _Started(journal_version, core, doc, session)


def _agent_body(
    tree: Tree, root: TreeAgent, listed: Mapping[str, Mapping[str, object]]
) -> CoreInput:
    body: CoreInput = {"agent": listed[root.name]}
    if tree.reachable:
        body["agents"] = {name: listed[name] for name in tree.reachable}
    return body


def _workflow_body(
    root: TreeWorkflow,
    listed: Mapping[str, Mapping[str, object]],
    mcp_tools: Sequence[Mapping[str, object]],
) -> CoreInput:
    mcp = root.wiring.mcp
    body: CoreInput = {
        "workflow": root.definition,
        "tools": [*root.tool_docs, *mcp_tools],
    }
    if mcp.names:
        body["mcp_servers"] = mcp.names
    if listed:
        body["agents"] = dict(listed)
    return body


def _journal_version(tree: Tree, memory_namespace: str | None) -> int:
    composed = memory_namespace is not None or any(
        key in member.doc
        for member in tree.members.values()
        for key in COMPOSITION_KEYS
    )
    return JOURNAL_V2 if composed else JOURNAL_V1


async def _listed_with_mcp_tools(
    agent_doc: Mapping[str, object], mcp: McpServers, bearers: Bearers
) -> Mapping[str, object]:
    if not mcp.names:
        return agent_doc
    return _with_mcp_tools(agent_doc, mcp, await mcp.tool_docs(bearers))


def _with_mcp_tools(
    agent_doc: Mapping[str, object],
    mcp: McpServers,
    tool_docs: Sequence[Mapping[str, object]],
) -> Mapping[str, object]:
    code_tools = cast(Sequence[object], agent_doc["tools"])
    return {
        **agent_doc,
        "tools": [*code_tools, *tool_docs],
        "mcp_servers": mcp.names,
    }
