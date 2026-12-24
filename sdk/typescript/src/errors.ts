export class HawserAgentsError extends Error {
  static {
    this.prototype.name = "HawserAgentsError";
  }
}

export class StartError extends HawserAgentsError {
  static {
    this.prototype.name = "StartError";
  }
}

export class AgentCycle extends StartError {
  static {
    this.prototype.name = "AgentCycle";
  }
}

export class InvalidWorkflow extends StartError {
  static {
    this.prototype.name = "InvalidWorkflow";
  }

  readonly path: string;
  readonly problem: string;

  constructor(path: string, problem: string, options?: ErrorOptions) {
    super(`${path}: ${problem}`, options);
    this.path = path;
    this.problem = problem;
  }
}

export class McpServerUnavailable extends StartError {
  static {
    this.prototype.name = "McpServerUnavailable";
  }

  readonly server: string;

  constructor(server: string, options?: ErrorOptions) {
    super(`MCP server ${JSON.stringify(server)} is unavailable`, options);
    this.server = server;
  }
}

export class McpLegacyServer extends StartError {
  static {
    this.prototype.name = "McpLegacyServer";
  }

  readonly server: string;

  constructor(server: string, protocolVersion: string) {
    super(`MCP server ${JSON.stringify(server)} does not speak protocol version ${protocolVersion}`);
    this.server = server;
  }
}

export class MissingApiKey extends HawserAgentsError {
  static {
    this.prototype.name = "MissingApiKey";
  }
}

export class RunConflict extends HawserAgentsError {
  static {
    this.prototype.name = "RunConflict";
  }
}

export class RunNotFound extends HawserAgentsError {
  static {
    this.prototype.name = "RunNotFound";
  }
}

type RunNotDeletableReason = "open_run" | "child_run";

const RUN_NOT_DELETABLE_MESSAGES: Readonly<Record<RunNotDeletableReason, (runId: string) => string>> = {
  open_run: (runId) => `run ${runId} is open: close it with closeRun, then delete the tree`,
  child_run: (runId) => `run ${runId} is a child run: delete the tree from its root run`,
};

export class RunNotDeletable extends HawserAgentsError {
  static {
    this.prototype.name = "RunNotDeletable";
  }

  readonly runId: string;
  readonly reason: RunNotDeletableReason;

  constructor(runId: string, reason: RunNotDeletableReason) {
    super(RUN_NOT_DELETABLE_MESSAGES[reason](runId));
    this.runId = runId;
    this.reason = reason;
  }
}

export class ApprovalNotPending extends HawserAgentsError {
  static {
    this.prototype.name = "ApprovalNotPending";
  }
}

export class ApprovalUnauthorized extends HawserAgentsError {
  static {
    this.prototype.name = "ApprovalUnauthorized";
  }

  readonly runId: string;
  readonly callId: string;

  constructor(runId: string, callId: string) {
    super(`approval of call '${callId}' in run '${runId}' is not authorized`);
    this.runId = runId;
    this.callId = callId;
  }
}

export class AgentMismatch extends HawserAgentsError {
  static {
    this.prototype.name = "AgentMismatch";
  }
}

export class StoreUnavailable extends HawserAgentsError {
  static {
    this.prototype.name = "StoreUnavailable";
  }
}

export class StoreMisconfigured extends StoreUnavailable {
  static {
    this.prototype.name = "StoreMisconfigured";
  }
}

export class TenantRunCap extends HawserAgentsError {
  static {
    this.prototype.name = "TenantRunCap";
  }
}

export class InvalidTenant extends HawserAgentsError {
  static {
    this.prototype.name = "InvalidTenant";
  }
}

export class StoreSchemaOutdated extends HawserAgentsError {
  static {
    this.prototype.name = "StoreSchemaOutdated";
  }

  readonly found: number;
  readonly expected: number;
  readonly command: string;

  constructor(found: number, expected: number, command: string) {
    super(`store schema version ${found} is older than the supported version ${expected}; migrate it with: ${command}`);
    this.found = found;
    this.expected = expected;
    this.command = command;
  }
}

export class StoreSchemaNewer extends HawserAgentsError {
  static {
    this.prototype.name = "StoreSchemaNewer";
  }

  readonly found: number;
  readonly expected: number;

  constructor(found: number, expected: number) {
    super(`store schema is version ${found}, newer than version ${expected} this SDK supports; upgrade the SDK`);
    this.found = found;
    this.expected = expected;
  }
}

export class MemoryExtensionMissing extends HawserAgentsError {
  static {
    this.prototype.name = "MemoryExtensionMissing";
  }

  readonly command: string;

  constructor(command: string, minimumVersion: string) {
    super(`memory needs the pgvector extension at version ${minimumVersion} or newer; a database owner runs: ${command}`);
    this.command = command;
  }
}

export class MemoryDimensionMismatch extends HawserAgentsError {
  static {
    this.prototype.name = "MemoryDimensionMismatch";
  }

  readonly namespace: string;
  readonly found: number;
  readonly expected: number;

  constructor(namespace: string, found: number, expected: number) {
    super(`memory namespace ${JSON.stringify(namespace)} takes ${expected}-dimension vectors, found ${found} dimensions`);
    this.namespace = namespace;
    this.found = found;
    this.expected = expected;
  }
}

export class MemoryIdExists extends HawserAgentsError {
  static {
    this.prototype.name = "MemoryIdExists";
  }

  readonly ids: readonly string[];

  constructor(ids: readonly string[]) {
    super(`memory ids are held by another run or by the app: ${ids.join(", ")}`);
    this.ids = ids;
  }
}

export class MemoryUnavailable extends HawserAgentsError {
  static {
    this.prototype.name = "MemoryUnavailable";
  }
}

export class AgentFileError extends HawserAgentsError {
  static {
    this.prototype.name = "AgentFileError";
  }

  readonly path: string;
  readonly problem: string;

  constructor(path: string, problem: string, options?: ErrorOptions) {
    super(`agent file ${path}: ${problem}`, options);
    this.path = path;
    this.problem = problem;
  }
}

export class JournalError extends HawserAgentsError {
  static {
    this.prototype.name = "JournalError";
  }
}

export class JournalIncompatible extends JournalError {
  static {
    this.prototype.name = "JournalIncompatible";
  }
}

export class JournalKeyMissing extends JournalError {
  static {
    this.prototype.name = "JournalKeyMissing";
  }
}

export class JournalTampered extends JournalError {
  static {
    this.prototype.name = "JournalTampered";
  }
}

export class JournalSealCap extends JournalError {
  static {
    this.prototype.name = "JournalSealCap";
  }
}

export class AmbiguousApproval extends HawserAgentsError {
  static {
    this.prototype.name = "AmbiguousApproval";
  }

  readonly callId: string;
  readonly runIds: readonly string[];

  constructor(callId: string, runIds: readonly string[]) {
    super(`call ${callId} is pending in more than one run: ${runIds.join(", ")}`);
    this.callId = callId;
    this.runIds = Object.freeze([...runIds]);
  }
}

export class RunCancelled extends HawserAgentsError {
  static {
    this.prototype.name = "RunCancelled";
  }

  readonly runId: string;

  constructor(runId: string, options?: ErrorOptions) {
    super(`run ${runId} was cancelled`, options);
    this.runId = runId;
  }
}

export class CoreDefect extends HawserAgentsError {
  static {
    this.prototype.name = "CoreDefect";
  }
}
