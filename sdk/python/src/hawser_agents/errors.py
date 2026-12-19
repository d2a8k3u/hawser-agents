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


class ApprovalNotPending(HawserAgentsError):
    pass


class AmbiguousApproval(HawserAgentsError):
    def __init__(self, call_id: str, run_ids: tuple[str, ...]) -> None:
        super().__init__(
            f"call {call_id!r} is pending in more than one run: {list(run_ids)}"
        )
        self.call_id = call_id
        self.run_ids = run_ids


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


class CoreDefect(HawserAgentsError):
    pass
