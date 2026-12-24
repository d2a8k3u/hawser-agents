import asyncio
import os
import uuid
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Iterable,
    Mapping,
    Sequence,
)
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from opentelemetry import trace
from opentelemetry.trace import Tracer

from hawser_agents.agent_file import load_agent_file
from hawser_agents.bounds import bounded_seconds
from hawser_agents.core import doc_array, doc_count, doc_object, doc_string
from hawser_agents.errors import AgentFileError, CoreDefect, StartError
from hawser_agents.mcp import McpHttp, McpServers, McpStdio
from hawser_agents.memory import Memory
from hawser_agents.providers import Providers
from hawser_agents.result import RunResult
from hawser_agents.run.inputs import ApprovalAuthorizer
from hawser_agents.run.start import StartRequest, refuse_tenantless_start, start_run
from hawser_agents.run.tree import AgentWiring, Tree, TreeAgent, Wiring
from hawser_agents.runs import TreeRuns
from hawser_agents.stores import InMemoryStore
from hawser_agents.stores.contract import DEFAULT_TENANT, Store
from hawser_agents.stream import (
    BufferedEvent,
    ChildSink,
    DocStream,
    Done,
    RunEvent,
    StreamBuffer,
    StreamEvent,
    run_events_of,
)
from hawser_agents.tools import Tool
from hawser_agents.tracing import TRACER_NAME, AgentTracing

TOOL_THREAD_NAME_PREFIX = "hawser-agents-tool"
STREAM_QUEUE_EVENTS = 64
DEFAULT_INSTRUCTIONS = ""
DEFAULT_TRIM_MARGIN_PCT = 15
DEFAULT_AS_TOOL_PARAMETERS: Mapping[str, object] = {
    "type": "object",
    "properties": {"input": {"type": "string"}},
    "required": ["input"],
    "additionalProperties": False,
}


@dataclass(frozen=True)
class Budgets:
    steps: int = 25
    model_calls: int = 50
    tool_calls_per_tool: int = 20
    tokens: int | None = None


@dataclass(frozen=True)
class Retry:
    max_retries: int = 3
    base_ms: int = 500
    cap_ms: int = 30_000


@dataclass(frozen=True)
class ModelSettings:
    context_window: int | None = None
    max_output_tokens: int | None = None
    timeout_s: float | None = None


@dataclass(frozen=True)
class Rule:
    tool: str
    args: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.tool, str):
            raise TypeError("Rule.tool must be a str")
        if self.args is not None and not isinstance(self.args, Mapping):
            raise TypeError("Rule.args must be a mapping or None")


@dataclass(frozen=True)
class Permissions:
    allow: Sequence[Rule] = ()
    deny: Sequence[Rule] = ()

    def __post_init__(self) -> None:
        _check_rules(self.allow, "Permissions.allow")
        _check_rules(self.deny, "Permissions.deny")


def _check_rules(rules: Sequence[Rule], field: str) -> None:
    if not isinstance(rules, Sequence) or not all(
        isinstance(rule, Rule) for rule in rules
    ):
        raise TypeError(f"{field} must be a sequence of Rule")


class Agent(TreeRuns):
    def __init__(
        self,
        name: str,
        model: str,
        instructions: str = DEFAULT_INSTRUCTIONS,
        tools: Sequence["Tool | AgentTool"] = (),
        *,
        fallback: Sequence[str] = (),
        store: Store | None = None,
        providers: Providers | None = None,
        budgets: Budgets = Budgets(),
        retry: Retry = Retry(),
        models: Mapping[str, ModelSettings] = {},
        trim_margin_pct: int = DEFAULT_TRIM_MARGIN_PCT,
        tool_timeout_s: float = 60,
        sync_tool_threads: int = 32,
        tracer: Tracer | None = None,
        capture_content: bool = False,
        permissions: Permissions | None = None,
        secrets: Mapping[str, str] = {},
        mcp: Sequence[McpHttp | McpStdio] = (),
        handoffs: Sequence["Agent | str"] = (),
        memory: Memory | None = None,
        max_children: int | None = None,
        max_hops: int | None = None,
        approval_authorizer: ApprovalAuthorizer | None = None,
    ) -> None:
        if not isinstance(capture_content, bool):
            raise TypeError("capture_content must be a bool")
        if permissions is not None and not isinstance(permissions, Permissions):
            raise TypeError("permissions must be a Permissions or None")
        require_callable_authorizer(approval_authorizer)
        handoff_names = [
            agent_reference(target, f"handoffs[{index}]")
            for index, target in enumerate(handoffs)
        ]
        self._name = name
        settings = dict(models)
        code_tools = [tool for tool in tools if not isinstance(tool, AgentTool)]
        as_tools = [tool for tool in tools if isinstance(tool, AgentTool)]
        self._edges = (
            *(as_tool.agent for as_tool in as_tools),
            *(target for target in handoffs if isinstance(target, Agent)),
        )
        require_outer_authorizer(name, approval_authorizer, self._edges)
        self._name_refs = tuple(
            target for target in handoffs if isinstance(target, str)
        )
        self._agent_doc: dict[str, object] = {
            "name": name,
            "model": model,
            "instructions": instructions,
            "tools": [tool_doc(tool) for tool in code_tools],
            "runtime": _runtime_doc(
                fallback, budgets, retry, settings, trim_margin_pct
            ),
        }
        if permissions is not None:
            self._agent_doc["permissions"] = permissions_doc(permissions)
        if as_tools:
            self._agent_doc["as_tools"] = [_as_tool_doc(tool) for tool in as_tools]
        if handoff_names:
            self._agent_doc["handoffs"] = handoff_names
        if memory is not None:
            self._agent_doc["memory"] = {
                "name": memory.name,
                "namespace": memory.namespace,
            }
        if max_children is not None:
            self._agent_doc["max_children"] = max_children
        if max_hops is not None:
            self._agent_doc["max_hops"] = max_hops
        agent_providers = providers if providers is not None else Providers()
        self._owned_providers = () if providers is not None else (agent_providers,)
        self._wiring: AgentWiring = AgentWiring(
            store=store if store is not None else InMemoryStore(),
            providers=agent_providers,
            store_sleep=agent_providers.clock.sleep,
            mcp=McpServers(mcp),
            tools={tool.name: tool for tool in code_tools},
            tool_timeout_s=bounded_seconds(tool_timeout_s, "tool_timeout_s"),
            tool_pool=ThreadPoolExecutor(
                max_workers=sync_tool_threads,
                thread_name_prefix=TOOL_THREAD_NAME_PREFIX,
            ),
            model_timeouts_s={
                model: bounded_seconds(
                    setting.timeout_s, f"models[{model!r}].timeout_s"
                )
                for model, setting in settings.items()
                if setting.timeout_s is not None
            },
            capture_content=capture_content,
            secrets=dict(secrets),
            memory=memory,
            approval_authorizer=approval_authorizer,
        )
        self._member = TreeAgent(name, self._agent_doc, self._wiring)
        self._tracing = AgentTracing(
            tracer=tracer if tracer is not None else trace.get_tracer(TRACER_NAME),
            capture_content=capture_content,
            name=name,
        )

    @classmethod
    def from_file(
        cls,
        path: str | os.PathLike[str],
        *,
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
    ) -> "Agent":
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
        if "name" not in loaded:
            raise AgentFileError(os.fspath(path), "file defines no root agent")
        root = doc_string(loaded["name"], "agent_file.name")
        agent = FileAgents(loaded, wiring).build(root)
        if providers is None:
            agent._owned_providers = (shared_providers,)
        return agent

    def as_tool(
        self,
        *,
        name: str | None = None,
        description: str,
        parameters: Mapping[str, object] | None = None,
    ) -> "AgentTool":
        return AgentTool(
            agent=self,
            name=name if name is not None else self._name,
            description=description,
            parameters=dict(
                parameters if parameters is not None else DEFAULT_AS_TOOL_PARAMETERS
            ),
        )

    async def run(
        self,
        input: str,
        *,
        run_id: str | None = None,
        tenant: str | None = None,
        memory_namespace: str | None = None,
    ) -> RunResult:
        request = start_request(input, run_id, memory_namespace)
        return await self._start(request, tenant, stream=None)

    def stream(
        self,
        input: str,
        *,
        run_id: str | None = None,
        tenant: str | None = None,
        memory_namespace: str | None = None,
    ) -> AsyncIterator[StreamEvent]:
        return self._produce(
            StreamBuffer(STREAM_QUEUE_EVENTS),
            input,
            run_id=run_id,
            tenant=tenant,
            memory_namespace=memory_namespace,
        )

    def stream_events(
        self,
        input: str,
        *,
        run_id: str | None = None,
        tenant: str | None = None,
        memory_namespace: str | None = None,
        children: bool = False,
    ) -> AsyncIterator[RunEvent]:
        buffer = StreamBuffer(STREAM_QUEUE_EVENTS, project=run_events_of)
        return self._produce(
            buffer,
            input,
            run_id=run_id,
            tenant=tenant,
            memory_namespace=memory_namespace,
            child_sink=ChildSink(buffer) if children else None,
        )

    async def _produce(
        self,
        events: StreamBuffer[BufferedEvent],
        input: str,
        *,
        run_id: str | None,
        tenant: str | None,
        memory_namespace: str | None,
        child_sink: ChildSink | None = None,
    ) -> AsyncGenerator[BufferedEvent, None]:
        request = start_request(input, run_id, memory_namespace)
        producer = asyncio.create_task(
            self._run_into(events, request, tenant, child_sink)
        )
        try:
            while True:
                event = await events.get()
                if event is None:
                    await producer
                    raise CoreDefect("stream run reported a failure it did not raise")
                yield event
                if isinstance(event, Done):
                    return
        finally:
            producer.cancel()
            await asyncio.wait({producer})

    async def _run_into(
        self,
        events: StreamBuffer[BufferedEvent],
        request: StartRequest,
        tenant: str | None,
        child_sink: ChildSink | None,
    ) -> None:
        try:
            result = await self._start(request, tenant, events, child_sink)
        except Exception:
            events.close()
            raise
        await events.put(Done(result))

    async def _start(
        self,
        request: StartRequest,
        tenant: str | None,
        stream: DocStream | None,
        child_sink: ChildSink | None = None,
    ) -> RunResult:
        reached = reached_agents([self])
        if tenant is None and holds_memory(reached):
            refuse_tenantless_start(_tree(self, reached), request)
        run_tenant = tenant if tenant is not None else DEFAULT_TENANT
        return await self._traced(
            request.run_id,
            run_tenant,
            lambda tracing: start_run(
                _tree(self, reached), tracing, request, run_tenant, stream, child_sink
            ),
        )

    def _run_tree(self) -> Tree:
        return _tree(self, reached_agents([self]))

    def _tree_wirings(self) -> list[Wiring]:
        return [agent._wiring for agent in reached_agents([self])]


@dataclass(frozen=True)
class AgentTool:
    agent: Agent
    name: str
    description: str
    parameters: Mapping[str, object]


def start_request(
    input: object, run_id: str | None, memory_namespace: str | None
) -> StartRequest:
    return StartRequest(
        input=input,
        run_id=run_id if run_id is not None else uuid.uuid4().hex,
        memory_namespace=memory_namespace,
    )


def require_callable_authorizer(authorizer: ApprovalAuthorizer | None) -> None:
    if authorizer is not None and not callable(authorizer):
        raise TypeError("approval_authorizer must be callable")


def require_outer_authorizer(
    name: str, authorizer: ApprovalAuthorizer | None, nested: Iterable[Agent]
) -> None:
    if authorizer is not None:
        return
    for agent in nested:
        if agent._wiring.approval_authorizer is not None:
            raise ValueError(
                f"agent {agent._name!r} has an approval_authorizer, "
                f"so {name!r} needs one: approvals are decided on the outer object"
            )


def reached_agents(roots: Sequence[Agent]) -> list[Agent]:
    reached = list(dict.fromkeys(roots))
    seen = {id(agent) for agent in reached}
    for agent in reached:
        for target in agent._edges:
            if id(target) not in seen:
                seen.add(id(target))
                reached.append(target)
    return reached


def holds_memory(agents: Sequence[Agent]) -> bool:
    return any("memory" in agent._agent_doc for agent in agents)


def tree_members(reached: Sequence[Agent]) -> dict[str, TreeAgent]:
    members: dict[str, TreeAgent] = {}
    for agent in reached:
        known = members.setdefault(agent._name, agent._member)
        if known is not agent._member:
            raise StartError(f"agent name {agent._name!r} names two different agents")
    return members


def _tree(root: Agent, reached: Sequence[Agent]) -> Tree:
    members = tree_members(reached)
    targets = {target._name for agent in reached for target in agent._edges} | {
        name for agent in reached for name in agent._name_refs
    }
    return Tree(
        root=root._member,
        reachable={name: member for name, member in members.items() if name in targets},
    )


def agent_reference(target: object, at: str) -> str:
    if isinstance(target, Agent):
        return target._name
    if isinstance(target, str):
        return target
    raise TypeError(f"{at} must be an Agent or an agent name")


def _as_tool_doc(as_tool: AgentTool) -> dict[str, object]:
    return {
        "agent": as_tool.agent._name,
        "name": as_tool.name,
        "description": as_tool.description,
        "parameters": dict(as_tool.parameters),
    }


@dataclass(frozen=True)
class FileWiring:
    tools: Sequence[Tool]
    mcp: Sequence[McpHttp | McpStdio]
    memories: Sequence[Memory]
    store: Store
    providers: Providers
    secrets: Mapping[str, str]
    tracer: Tracer | None
    capture_content: bool
    tool_timeout_s: float
    sync_tool_threads: int
    approval_authorizer: ApprovalAuthorizer | None

    def load(self, path: str | os.PathLike[str]) -> dict[str, object]:
        return load_agent_file(
            path,
            [tool.name for tool in self.tools],
            [server.name for server in self.mcp],
            [memory.name for memory in self.memories],
        )

    def servers(self, definition: Mapping[str, object]) -> list[McpHttp | McpStdio]:
        named = set(_file_names(definition, "mcp_servers"))
        return [server for server in self.mcp if server.name in named]


class FileAgents:
    def __init__(self, loaded: Mapping[str, object], wiring: FileWiring) -> None:
        self._definitions = _file_definitions(loaded)
        self._wiring = wiring
        self._tools = {tool.name: tool for tool in wiring.tools}
        self._memories = {memory.name: memory for memory in wiring.memories}
        self._built: dict[str, Agent] = {}
        self._building: list[str] = []

    def build(self, name: str) -> Agent:
        built = self._built.get(name)
        if built is not None:
            return built
        if name in self._building:
            raise CoreDefect(f"agent file load accepted an as-tool cycle at {name!r}")
        self._building.append(name)
        definition = doc_object(
            self._definitions.get(name), f"agent_file.agents.{name}"
        )
        agent = self._construct(name, definition)
        self._building.pop()
        self._built[name] = agent
        return agent

    def _construct(self, name: str, definition: Mapping[str, object]) -> Agent:
        as_tools = [
            self._as_tool(doc_object(entry, "agent_file.as_tools[]"))
            for entry in doc_array(
                definition.get("as_tools", []), "agent_file.as_tools"
            )
        ]
        handoffs = [
            self._handoff(target) for target in _file_names(definition, "handoffs")
        ]
        wiring = self._wiring
        return Agent(
            name,
            doc_string(definition.get("model"), "agent_file.model"),
            doc_string(
                definition.get("instructions", DEFAULT_INSTRUCTIONS),
                "agent_file.instructions",
            ),
            [
                *(self._tools[tool] for tool in _file_names(definition, "tools")),
                *as_tools,
            ],
            fallback=_file_names(definition, "fallback"),
            store=wiring.store,
            providers=wiring.providers,
            budgets=Budgets(**file_counts(definition.get("budgets", {}), "budgets")),
            retry=Retry(**file_counts(definition.get("retry", {}), "retry")),
            models=_file_models(definition.get("models", {})),
            trim_margin_pct=doc_count(
                definition.get("trim_margin_pct", DEFAULT_TRIM_MARGIN_PCT),
                "agent_file.trim_margin_pct",
            ),
            tool_timeout_s=wiring.tool_timeout_s,
            sync_tool_threads=wiring.sync_tool_threads,
            tracer=wiring.tracer,
            capture_content=wiring.capture_content,
            permissions=file_permissions(definition.get("permissions")),
            secrets=wiring.secrets,
            mcp=wiring.servers(definition),
            handoffs=handoffs,
            memory=self._memory(definition.get("memory")),
            max_children=_file_cap(definition, "max_children"),
            max_hops=_file_cap(definition, "max_hops"),
            approval_authorizer=wiring.approval_authorizer,
        )

    def _as_tool(self, entry: Mapping[str, object]) -> "AgentTool":
        child = self.build(
            doc_string(entry.get("agent"), "agent_file.as_tools[].agent")
        )
        name = entry.get("name")
        parameters = entry.get("parameters")
        return child.as_tool(
            name=None
            if name is None
            else doc_string(name, "agent_file.as_tools[].name"),
            description=doc_string(
                entry.get("description"), "agent_file.as_tools[].description"
            ),
            parameters=None
            if parameters is None
            else doc_object(parameters, "agent_file.as_tools[].parameters"),
        )

    def _handoff(self, target: str) -> "Agent | str":
        if target in self._building:
            return target
        return self.build(target)

    def _memory(self, binding: object) -> Memory | None:
        if binding is None:
            return None
        fields = doc_object(binding, "agent_file.memory")
        bound = self._memories[doc_string(fields.get("name"), "agent_file.memory.name")]
        if "namespace" not in fields:
            return bound
        return Memory(
            bound.name,
            bound.adapter,
            embed=bound.embed,
            namespace=doc_string(fields["namespace"], "agent_file.memory.namespace"),
            timeout_s=bound.timeout_s,
        )


def _file_definitions(loaded: Mapping[str, object]) -> dict[str, object]:
    definitions = dict(doc_object(loaded.get("agents", {}), "agent_file.agents"))
    if "name" in loaded:
        definitions[doc_string(loaded["name"], "agent_file.name")] = loaded
    return definitions


def _file_names(loaded: Mapping[str, object], key: str) -> list[str]:
    names = doc_array(loaded.get(key, []), f"agent_file.{key}")
    return [doc_string(name, f"agent_file.{key}[]") for name in names]


def _file_cap(definition: Mapping[str, object], key: str) -> int | None:
    value = definition.get(key)
    return None if value is None else doc_count(value, f"agent_file.{key}")


def file_counts(section: object, at: str) -> dict[str, int]:
    return {
        key: doc_count(value, f"agent_file.{at}.{key}")
        for key, value in doc_object(section, f"agent_file.{at}").items()
    }


def _file_models(section: object) -> dict[str, ModelSettings]:
    return {
        model: ModelSettings(**file_counts(settings, f"models.{model}"))
        for model, settings in doc_object(section, "agent_file.models").items()
    }


def file_permissions(section: object) -> Permissions | None:
    if section is None:
        return None
    permissions = doc_object(section, "agent_file.permissions")
    return Permissions(
        allow=_file_rules(permissions.get("allow"), "allow"),
        deny=_file_rules(permissions.get("deny"), "deny"),
    )


def _file_rules(rules: object, at: str) -> tuple[Rule, ...]:
    return tuple(
        _file_rule(doc_object(rule, f"agent_file.permissions.{at}[]"))
        for rule in doc_array(rules, f"agent_file.permissions.{at}")
    )


def _file_rule(rule: Mapping[str, object]) -> Rule:
    args = rule.get("args")
    return Rule(
        doc_string(rule.get("tool"), "agent_file.permissions[].tool"),
        None if args is None else doc_object(args, "agent_file.permissions[].args"),
    )


def tool_doc(tool: Tool) -> dict[str, object]:
    doc: dict[str, object] = {
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters,
        "requires_approval": tool.requires_approval,
    }
    if tool.redact:
        doc["redact"] = list(tool.redact)
    if tool.at_most_once:
        doc["at_most_once"] = True
    return doc


def permissions_doc(permissions: Permissions) -> dict[str, object]:
    return {
        "allow": [_rule_doc(rule) for rule in permissions.allow],
        "deny": [_rule_doc(rule) for rule in permissions.deny],
    }


def _rule_doc(rule: Rule) -> dict[str, object]:
    doc: dict[str, object] = {"tool": rule.tool}
    if rule.args is not None:
        doc["args"] = dict(rule.args)
    return doc


def _runtime_doc(
    fallback: Sequence[str],
    budgets: Budgets,
    retry: Retry,
    models: Mapping[str, ModelSettings],
    trim_margin_pct: int,
) -> dict[str, object]:
    return {
        "budgets": budgets_doc(budgets),
        "fallback": list(fallback),
        "models": {
            model: window
            for model, settings in models.items()
            if (window := _window_doc(settings))
        },
        "retry": {
            "base_ms": retry.base_ms,
            "cap_ms": retry.cap_ms,
            "max_retries": retry.max_retries,
        },
        "trim_margin_pct": trim_margin_pct,
    }


def budgets_doc(budgets: Budgets) -> dict[str, object]:
    caps: dict[str, object] = {
        "model_calls": budgets.model_calls,
        "steps": budgets.steps,
        "tool_calls_per_tool": budgets.tool_calls_per_tool,
    }
    if budgets.tokens is not None:
        caps["tokens"] = budgets.tokens
    return caps


def _window_doc(settings: ModelSettings) -> dict[str, object]:
    window: dict[str, object] = {}
    if settings.context_window is not None:
        window["context_window"] = settings.context_window
    if settings.max_output_tokens is not None:
        window["max_output_tokens"] = settings.max_output_tokens
    return window
