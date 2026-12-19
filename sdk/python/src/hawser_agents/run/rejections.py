from collections.abc import Mapping

from hawser_agents.core import (
    AGENT_CYCLE,
    INVALID_INPUT,
    INVALID_WORKFLOW,
    CoreRejected,
    CoreRun,
    Doc,
    rejected_runner_input,
)
from hawser_agents.errors import (
    AgentCycle,
    HawserAgentsError,
    InvalidWorkflow,
    JournalError,
    JournalIncompatible,
    StartError,
)

JOURNAL_INCOMPATIBLE = "journal_incompatible"
JOURNAL_REJECTIONS = frozenset({"invalid_journal", "non_determinism"})
ACTOR_REJECTION_PREFIX = "actor: "
SESSION_SOURCE_PREFIXES = (
    ("session.secrets.user.", "secrets."),
    ("session.secrets: ", "secrets: "),
)
NAMED_SECRET_SOURCES = (
    ("session.secrets.providers.", "providers.{}.api_key"),
    ("session.secrets.mcp.", "mcp.{}.bearer"),
)


def start_core(start: Mapping[str, object]) -> tuple[CoreRun, Doc]:
    core = CoreRun()
    try:
        return core, core.start(start)
    except CoreRejected as rejected:
        if rejected.kind == AGENT_CYCLE:
            raise AgentCycle(rejected.message) from rejected
        if rejected.kind == INVALID_WORKFLOW:
            path, _, problem = rejected.message.partition(": ")
            raise InvalidWorkflow(path, problem) from rejected
        session_problem = _session_problem(rejected.message)
        raise StartError(session_problem or rejected.message) from rejected


def journal_rejection(rejected: CoreRejected) -> HawserAgentsError:
    if rejected.kind == JOURNAL_INCOMPATIBLE:
        return JournalIncompatible(rejected.message)
    if rejected.kind in JOURNAL_REJECTIONS:
        return JournalError(rejected.message)
    session_problem = _session_problem(rejected.message)
    if rejected.kind == INVALID_INPUT and session_problem is not None:
        return StartError(session_problem)
    return rejected_runner_input(rejected)


def rejects_actor(rejected: CoreRejected) -> bool:
    return rejected.kind == INVALID_INPUT and rejected.message.startswith(
        ACTOR_REJECTION_PREFIX
    )


def _session_problem(message: str) -> str | None:
    for core_prefix, sdk_prefix in SESSION_SOURCE_PREFIXES:
        if message.startswith(core_prefix):
            return sdk_prefix + message.removeprefix(core_prefix)
    for core_prefix, source in NAMED_SECRET_SOURCES:
        if message.startswith(core_prefix):
            name, _, problem = message.removeprefix(core_prefix).partition(": ")
            return f"{source.format(name)}: {problem}"
    return None
