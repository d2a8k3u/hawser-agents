import os
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Literal

from opentelemetry import trace
from opentelemetry.trace import Tracer

from hawser_agents.agent import (
    TOOL_THREAD_NAME_PREFIX,
    Agent,
    Budgets,
    FileAgents,
    FileWiring,
    Permissions,
    agent_reference,
    budgets_doc,
    file_counts,
    file_permissions,
    holds_memory,
    permissions_doc,
    reached_agents,
    require_callable_authorizer,
    require_outer_authorizer,
    start_request,
    tool_doc,
    tree_members,
)
from hawser_agents.bounds import bounded_seconds
from hawser_agents.core import doc_array, doc_count, doc_object, doc_string
from hawser_agents.errors import AgentFileError, CoreDefect, StartError
from hawser_agents.mcp import McpHttp, McpServers, McpStdio
from hawser_agents.memory import Memory
from hawser_agents.providers import SYSTEM_CLOCK, Providers
from hawser_agents.result import RunResult
from hawser_agents.run.inputs import ApprovalAuthorizer
from hawser_agents.run.start import refuse_tenantless_start, start_run
from hawser_agents.run.tree import Tree, TreeWorkflow, Wiring
from hawser_agents.runs import TreeRuns
from hawser_agents.stores import InMemoryStore
from hawser_agents.stores.contract import DEFAULT_TENANT, Store
from hawser_agents.tools import Tool
from hawser_agents.tracing import INVOKE_WORKFLOW, TRACER_NAME, AgentTracing

OnFailure = Literal["fail_fast", "collect"]
DEFAULT_MAX_CONCURRENCY = 8
DEFAULT_ON_FAILURE: OnFailure = "fail_fast"
AGENT_STEP = "agent"
TOOL_STEP = "tool"


@dataclass(frozen=True)
class Step:
    wire: Mapping[str, object]
    agents: tuple[Agent, ...] = ()
    tools: tuple[Tool, ...] = ()


@dataclass(frozen=True)
class Case:
    wire: Mapping[str, object]
    agents: tuple[Agent, ...] = ()
    tools: tuple[Tool, ...] = ()


def agent_step(
    id: str, agent: Agent | str, *, input: str = "/input", output: str | None = None
) -> Step:
    wire = {
        "kind": AGENT_STEP,
        "id": id,
        "agent": agent_reference(agent, "agent_step agent"),
        "input": input,
    }
    referenced = (agent,) if isinstance(agent, Agent) else ()
    return Step(_with_output(wire, output), referenced)


def tool_step(
    id: str, tool: Tool | str, *, input: str, output: str | None = None
) -> Step:
    if isinstance(tool, Tool):
        wire = _tool_wire(id, tool.name, input)
        return Step(_with_output(wire, output), tools=(tool,))
    if isinstance(tool, str):
        return Step(_with_output(_tool_wire(id, tool, input), output))
    raise TypeError("tool_step tool must be a Tool or an exposed MCP tool name")


def _tool_wire(id: str, tool: str, input: str) -> dict[str, object]:
    return {"kind": TOOL_STEP, "id": id, "tool": tool, "input": input}


def case(when: Mapping[str, object], steps: Sequence[Step], *, at: str = "") -> Case:
    wire = {"when": dict(when), "at": at, "steps": _wires(steps)}
    return Case(wire, *_references(steps))


def branch(id: str, cases: Sequence[Case], default: Sequence[Step] = ()) -> Step:
    wire = {
        "kind": "branch",
        "id": id,
        "cases": _wires(cases),
        "default": _wires(default),
    }
    return Step(wire, *_references([*cases, *default]))


def parallel(id: str, steps: Sequence[Step], *, output: str | None = None) -> Step:
    wire = {"kind": "parallel", "id": id, "steps": _wires(steps)}
    return Step(_with_output(wire, output), *_references(steps))


def for_each(id: str, items: str, step: Step, *, output: str | None = None) -> Step:
    wire = {"kind": "for_each", "id": id, "items": items, "step": step.wire}
    return Step(_with_output(wire, output), step.agents, step.tools)


class Workflow(TreeRuns):
    def __init__(
        self,
        name: str,
        steps: Sequence[Step],
        *,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        on_failure: OnFailure = DEFAULT_ON_FAILURE,
        output: str | None = None,
        budgets: Budgets | None = None,
        permissions: Permissions | None = None,
        store: Store | None = None,
        tracer: Tracer | None = None,
        capture_content: bool = False,
        mcp: Sequence[McpHttp | McpStdio] = (),
        secrets: Mapping[str, str] = {},
        tool_timeout_s: float = 60,
        sync_tool_threads: int = 32,
        approval_authorizer: ApprovalAuthorizer | None = None,
    ) -> None:
        if not isinstance(capture_content, bool):
            raise TypeError("capture_content must be a bool")
        if permissions is not None and not isinstance(permissions, Permissions):
            raise TypeError("permissions must be a Permissions or None")
        require_callable_authorizer(approval_authorizer)
        agents, tools = _references(steps)
        require_outer_authorizer(name, approval_authorizer, agents)
        self._owned_providers = ()
        self._agents = reached_agents(agents)
        self._members = tree_members(self._agents)
        host_tools = _tools_by_name(tools)
        definition: dict[str, object] = {
            "name": name,
            "steps": _wires(steps),
            "max_concurrency": max_concurrency,
            "on_failure": on_failure,
        }
        if output is not None:
            definition["output"] = output
        if budgets is not None:
            definition["budgets"] = budgets_doc(budgets)
        if permissions is not None:
            definition["permissions"] = permissions_doc(permissions)
        self._wiring = Wiring(
            store=store if store is not None else InMemoryStore(),
            store_sleep=SYSTEM_CLOCK.sleep,
            mcp=McpServers(mcp),
            tools=host_tools,
            tool_timeout_s=bounded_seconds(tool_timeout_s, "tool_timeout_s"),
            tool_pool=ThreadPoolExecutor(
                max_workers=sync_tool_threads,
                thread_name_prefix=TOOL_THREAD_NAME_PREFIX,
            ),
            model_timeouts_s={},
            capture_content=capture_content,
            secrets=dict(secrets),
            approval_authorizer=approval_authorizer,
        )
        self._root = TreeWorkflow(
            name,
            definition,
            [tool_doc(tool) for tool in host_tools.values()],
            self._wiring,
        )
        self._tracing = AgentTracing(
            tracer=tracer if tracer is not None else trace.get_tracer(TRACER_NAME),
            capture_content=capture_content,
            name=name,
            operation=INVOKE_WORKFLOW,
        )

    @classmethod
    def from_file(
        cls,
        path: str | os.PathLike[str],
        *,
        workflow: str,
        tools: Sequence[Tool] = (),
        mcp: Sequence[McpHttp | McpStdio] = (),
        memories: Sequence[Memory] = (),
        store: Store | None = None,
        providers: Providers | None = None,
        secrets: Mapping[str, str] = {},
        tracer: Tracer | None = None,
        capture_content: bool = False,
        tool_timeout_s: float = 60,
        sync_tool_threads: int = 32,
        approval_authorizer: ApprovalAuthorizer | None = None,
    ) -> "Workflow":
        shared_providers = providers if providers is not None else Providers()
        wiring = FileWiring(
            tools=tools,
            mcp=mcp,
            memories=memories,
            store=store if store is not None else InMemoryStore(),
            providers=shared_providers,
            secrets=secrets,
            tracer=tracer,
            capture_content=capture_content,
            tool_timeout_s=tool_timeout_s,
            sync_tool_threads=sync_tool_threads,
            approval_authorizer=approval_authorizer,
        )
        loaded = wiring.load(path)
        workflows = doc_object(loaded.get("workflows", {}), "agent_file.workflows")
        if workflow not in workflows:
            raise AgentFileError(os.fspath(path), f"defines no workflow {workflow!r}")
        at = f"agent_file.workflows.{workflow}"
        definition = doc_object(workflows[workflow], at)
        agents = FileAgents(loaded, wiring)
        tools_by_name = {tool.name: tool for tool in tools}
        loaded_workflow = cls(
            workflow,
            [
                _file_step(doc_object(step, f"{at}.steps[]"), agents, tools_by_name)
                for step in doc_array(definition.get("steps"), f"{at}.steps")
            ],
            max_concurrency=doc_count(
                definition.get("max_concurrency", DEFAULT_MAX_CONCURRENCY),
                f"{at}.max_concurrency",
            ),
            on_failure=_file_on_failure(
                definition.get("on_failure", DEFAULT_ON_FAILURE)
            ),
            output=None
            if "output" not in definition
            else doc_string(definition["output"], f"{at}.output"),
            budgets=None
            if "budgets" not in definition
            else Budgets(**file_counts(definition["budgets"], "budgets")),
            permissions=file_permissions(definition.get("permissions")),
            store=wiring.store,
            tracer=tracer,
            capture_content=capture_content,
            mcp=wiring.servers(definition),
            secrets=secrets,
            tool_timeout_s=tool_timeout_s,
            sync_tool_threads=sync_tool_threads,
            approval_authorizer=approval_authorizer,
        )
        if providers is None:
            loaded_workflow._owned_providers = (shared_providers,)
        return loaded_workflow

    async def run(
        self,
        input: object,
        *,
        run_id: str | None = None,
        tenant: str | None = None,
        memory_namespace: str | None = None,
    ) -> RunResult:
        request = start_request(input, run_id, memory_namespace)
        tree = self._run_tree()
        if tenant is None and holds_memory(self._agents):
            refuse_tenantless_start(tree, request)
        run_tenant = tenant if tenant is not None else DEFAULT_TENANT
        return await self._traced(
            request.run_id,
            run_tenant,
            lambda tracing: start_run(tree, tracing, request, run_tenant),
        )

    def _run_tree(self) -> Tree:
        return Tree(root=self._root, reachable=self._members)

    def _tree_wirings(self) -> list[Wiring]:
        return [self._wiring, *(agent._wiring for agent in self._agents)]


def _with_output(
    wire: Mapping[str, object], output: str | None
) -> Mapping[str, object]:
    if output is None:
        return wire
    return {**wire, "output": output}


def _wires(parts: Sequence[Step | Case]) -> list[Mapping[str, object]]:
    return [part.wire for part in parts]


def _references(
    parts: Sequence[Step | Case],
) -> tuple[tuple[Agent, ...], tuple[Tool, ...]]:
    return (
        tuple(agent for part in parts for agent in part.agents),
        tuple(tool for part in parts for tool in part.tools),
    )


def _file_on_failure(value: object) -> OnFailure:
    match value:
        case "fail_fast":
            return "fail_fast"
        case "collect":
            return "collect"
        case _:
            raise CoreDefect("core returned an agent file workflow with bad on_failure")


def _file_step(
    wire: Mapping[str, object], agents: FileAgents, tools: Mapping[str, Tool]
) -> Step:
    named = list(_step_names(wire))
    return Step(
        wire,
        agents=tuple(agents.build(name) for kind, name in named if kind == AGENT_STEP),
        tools=tuple(
            tools[name] for kind, name in named if kind == TOOL_STEP and name in tools
        ),
    )


def _step_names(step: Mapping[str, object]) -> Iterator[tuple[str, str]]:
    kind = step.get("kind")
    if kind == AGENT_STEP or kind == TOOL_STEP:
        yield kind, doc_string(step.get(kind), f"workflow step.{kind}")
    for nested in _nested_steps(step):
        yield from _step_names(doc_object(nested, "workflow step"))


def _nested_steps(step: Mapping[str, object]) -> list[object]:
    match step.get("kind"):
        case "parallel":
            return doc_array(step.get("steps"), "parallel.steps")
        case "for_each":
            return [step.get("step")]
        case "branch":
            cases = [
                doc_object(each, "branch.cases[]")
                for each in doc_array(step.get("cases"), "branch.cases")
            ]
            return [
                *(
                    nested
                    for each in cases
                    for nested in doc_array(each.get("steps"), "branch.cases[].steps")
                ),
                *doc_array(step.get("default", []), "branch.default"),
            ]
        case _:
            return []


def _tools_by_name(tools: Sequence[Tool]) -> dict[str, Tool]:
    by_name: dict[str, Tool] = {}
    for tool in tools:
        if by_name.setdefault(tool.name, tool) is not tool:
            raise StartError(f"tool name {tool.name!r} names two different tools")
    return by_name
