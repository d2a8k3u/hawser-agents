import concurrent.futures
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace

from hawser_agents.errors import CoreDefect, StartError
from hawser_agents.mcp import Bearers, McpServers
from hawser_agents.memory import Memory
from hawser_agents.providers import Providers
from hawser_agents.run.inputs import ApprovalAuthorizer, CoreInput
from hawser_agents.run.store_calls import Sleep, StoreCalls
from hawser_agents.stores.contract import Store
from hawser_agents.stream import ChildRunStream, ChildSink
from hawser_agents.tools import Tool

SECRET_CONFLICT = "secret_conflict"


@dataclass(frozen=True)
class Wiring:
    store: Store
    mcp: McpServers
    tools: Mapping[str, Tool]
    tool_timeout_s: float
    tool_pool: concurrent.futures.ThreadPoolExecutor
    model_timeouts_s: Mapping[str, float]
    capture_content: bool
    store_sleep: Sleep
    secrets: Mapping[str, str] = field(repr=False)
    memory: Memory | None = None
    approval_authorizer: ApprovalAuthorizer | None = None

    def store_calls(self, tenant: str) -> StoreCalls:
        return StoreCalls(self.store, self.store_sleep, tenant)

    def check_providers(self, announced: Sequence[str]) -> None:
        if announced:
            raise CoreDefect("core announced providers for a workflow run")

    def model_providers(self) -> Providers:
        raise CoreDefect("core called a model in a workflow run")


@dataclass(frozen=True, kw_only=True)
class AgentWiring(Wiring):
    providers: Providers

    def check_providers(self, announced: Sequence[str]) -> None:
        self.providers.check(announced)

    def model_providers(self) -> Providers:
        return self.providers


@dataclass(frozen=True)
class TreeAgent:
    name: str
    doc: Mapping[str, object]
    wiring: AgentWiring


@dataclass(frozen=True)
class TreeWorkflow:
    name: str
    definition: Mapping[str, object]
    tool_docs: Sequence[Mapping[str, object]]
    wiring: Wiring


@dataclass(frozen=True)
class Tree:
    root: TreeAgent | TreeWorkflow
    reachable: Mapping[str, TreeAgent]

    @property
    def members(self) -> Mapping[str, TreeAgent]:
        if isinstance(self.root, TreeWorkflow):
            return self.reachable
        return {self.root.name: self.root, **self.reachable}


@dataclass(frozen=True)
class TreeSession:
    doc: CoreInput = field(repr=False)
    bearers: Mapping[str, Bearers] = field(repr=False)
    root_bearers: Bearers = field(repr=False)


@dataclass(frozen=True)
class Resumption:
    session: CoreInput = field(repr=False)
    bearers: Bearers = field(repr=False)


@dataclass(frozen=True)
class TreeContext:
    tree: Tree
    session: TreeSession = field(repr=False)
    tenant: str
    child_sink: ChildSink | None = None

    def child_session(self, member: TreeAgent) -> CoreInput:
        return {
            **self.session.doc,
            "stream": self.child_sink is not None,
            "capture_content": member.wiring.capture_content,
        }

    def under(self, member: TreeAgent) -> "TreeContext":
        if self.child_sink is None:
            return self
        return replace(self, child_sink=self.child_sink.under(member.name))

    def run_stream(self, run_id: str) -> ChildRunStream | None:
        if self.child_sink is None:
            return None
        return self.child_sink.run_stream(run_id)

    def child_resumption(self, member: TreeAgent) -> Resumption:
        return Resumption(self.child_session(member), self.session.bearers[member.name])


def tree_session(tree: Tree, *, streamed: bool) -> TreeSession:
    bearers = {
        name: member.wiring.mcp.bearers() for name, member in tree.members.items()
    }
    root = tree.root
    agent_secrets = [
        {
            "user": member.wiring.secrets,
            "providers": member.wiring.providers.resolved_keys(),
            "mcp": bearers[name],
        }
        for name, member in tree.members.items()
    ]
    if isinstance(root, TreeWorkflow):
        root_bearers = root.wiring.mcp.bearers()
        workflow_secrets = {"user": root.wiring.secrets, "mcp": root_bearers}
        secrets = _secret_union([*agent_secrets, workflow_secrets])
    else:
        root_bearers = bearers[root.name]
        secrets = _secret_union(agent_secrets)
    return TreeSession(
        doc={
            "secrets": secrets,
            "stream": streamed,
            "capture_content": root.wiring.capture_content,
        },
        bearers=bearers,
        root_bearers=root_bearers,
    )


def tree_context(tree: Tree, tenant: str) -> TreeContext:
    return TreeContext(tree, tree_session(tree, streamed=False), tenant)


def _secret_union(
    each_agent: Iterable[Mapping[str, Mapping[str, str]]],
) -> dict[str, dict[str, str]]:
    union: dict[str, dict[str, str]] = {}
    for groups in each_agent:
        for group, secrets in groups.items():
            bound = union.setdefault(group, {})
            for name, value in secrets.items():
                if bound.setdefault(name, value) != value:
                    raise StartError(f"{SECRET_CONFLICT}: {group}.{name}")
    return union
