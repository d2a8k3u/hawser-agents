from collections.abc import Mapping
from typing import Literal


class HawserAgentsError(Exception):
    pass


class StartError(HawserAgentsError):
    pass


class AgentCycle(StartError):
    pass


class InvalidWorkflow(StartError):
    def __init__(self, path: str, problem: str) -> None:
        super().__init__(f"{path}: {problem}")
        self.path = path
        self.problem = problem


class McpServerUnavailable(StartError):
    def __init__(self, server: str) -> None:
        super().__init__(f"MCP server {server!r} is unavailable")
        self.server = server


class McpLegacyServer(StartError):
    def __init__(self, server: str, protocol_version: str) -> None:
        super().__init__(
            f"MCP server {server!r} does not speak protocol version {protocol_version}"
        )
        self.server = server


class MissingApiKey(HawserAgentsError):
    pass


class RunConflict(HawserAgentsError):
    pass


class RunNotFound(HawserAgentsError):
    pass


RunNotDeletableReason = Literal["open_run", "child_run"]
RUN_NOT_DELETABLE_MESSAGES: Mapping[RunNotDeletableReason, str] = {
    "open_run": "run {run_id!r} is open: close it with close_run, then delete the tree",
    "child_run": "run {run_id!r} is a child run: delete the tree from its root run",
}


class RunNotDeletable(HawserAgentsError):
    def __init__(self, run_id: str, reason: RunNotDeletableReason) -> None:
        super().__init__(RUN_NOT_DELETABLE_MESSAGES[reason].format(run_id=run_id))
        self.run_id = run_id
        self.reason = reason


class ApprovalNotPending(HawserAgentsError):
    pass


class AmbiguousApproval(HawserAgentsError):
    def __init__(self, call_id: str, run_ids: tuple[str, ...]) -> None:
        super().__init__(
            f"call {call_id!r} is pending in more than one run: {list(run_ids)}"
        )
        self.call_id = call_id
        self.run_ids = run_ids


class ApprovalUnauthorized(HawserAgentsError):
    def __init__(self, run_id: str, call_id: str) -> None:
        super().__init__(
            f"approval of call {call_id!r} in run {run_id!r} is not authorized"
        )
        self.run_id = run_id
        self.call_id = call_id


class AgentMismatch(HawserAgentsError):
    pass


class StoreUnavailable(HawserAgentsError):
    pass


class StoreMisconfigured(StoreUnavailable):
    pass


class TenantRunCap(HawserAgentsError):
    pass


class InvalidTenant(HawserAgentsError):
    pass


class StoreSchemaOutdated(HawserAgentsError):
    def __init__(self, found: int, expected: int, command: str) -> None:
        super().__init__(
            f"store schema is version {found}, this SDK needs version {expected}; "
            f"migrate the store with: {command}"
        )
        self.found = found
        self.expected = expected
        self.command = command


class StoreSchemaNewer(HawserAgentsError):
    def __init__(self, found: int, expected: int) -> None:
        super().__init__(
            f"store schema is version {found}, newer than version {expected} "
            "this SDK supports; upgrade the SDK"
        )
        self.found = found
        self.expected = expected


class MemoryExtensionMissing(HawserAgentsError):
    def __init__(self, command: str, minimum_version: str) -> None:
        super().__init__(
            "memory needs the Postgres vector extension at version "
            f"{minimum_version} or newer; run: {command}"
        )
        self.command = command


class MemoryDimensionMismatch(HawserAgentsError):
    def __init__(self, namespace: str, found: int, expected: int) -> None:
        super().__init__(
            f"memory namespace {namespace!r} takes vectors of {expected} dimensions, "
            f"got {found}"
        )
        self.namespace = namespace
        self.found = found
        self.expected = expected


class MemoryUnavailable(HawserAgentsError):
    pass


class AgentFileError(HawserAgentsError):
    def __init__(self, path: str, problem: str) -> None:
        super().__init__(f"agent file {path}: {problem}")
        self.path = path
        self.problem = problem


class JournalError(HawserAgentsError):
    pass


class JournalIncompatible(JournalError):
    pass


class JournalKeyMissing(JournalError):
    pass


class JournalTampered(JournalError):
    pass


class JournalSealCap(JournalError):
    pass


class CoreDefect(HawserAgentsError):
    pass
