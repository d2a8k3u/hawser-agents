import {
  AGENT_CYCLE,
  callJson,
  CoreRejected,
  INVALID_INPUT,
  INVALID_WORKFLOW,
  type CoreInput,
  type CoreRun,
  type Doc,
  type JsonObject,
  type ProviderName,
  type Session,
  type StartDoc,
} from "./core.ts";
import {
  AgentCycle,
  CoreDefect,
  InvalidTenant,
  InvalidWorkflow,
  JournalError,
  JournalIncompatible,
  StartError,
} from "./errors.ts";

const JOURNAL_REJECTIONS: ReadonlySet<string> = new Set(["invalid_journal", "non_determinism"]);
const JOURNAL_INCOMPATIBLE = "journal_incompatible";
const ACTOR_PROBLEM = "actor: ";
const SESSION_SOURCE_PREFIXES = [
  ["session.secrets.user.", "secrets."],
  ["session.secrets: ", "secrets: "],
] as const;
const NAMED_SECRET_SOURCES: readonly (readonly [string, (name: string) => string])[] = [
  ["session.secrets.providers.", (provider) => `providers.${provider}.api_key`],
  ["session.secrets.mcp.", (server) => `mcp.${server}.bearer`],
];
const PROBLEM_SEPARATOR = ": ";

function sessionProblem(message: string): string | undefined {
  for (const [corePrefix, sdkPrefix] of SESSION_SOURCE_PREFIXES) {
    if (message.startsWith(corePrefix)) {
      return sdkPrefix + message.slice(corePrefix.length);
    }
  }
  for (const [corePrefix, source] of NAMED_SECRET_SOURCES) {
    const located = message.startsWith(corePrefix) ? message.slice(corePrefix.length) : "";
    const separator = located.indexOf(PROBLEM_SEPARATOR);
    if (separator >= 0) {
      return source(located.slice(0, separator)) + located.slice(separator);
    }
  }
  return undefined;
}

function sessionFailure(error: unknown): StartError | undefined {
  if (!(error instanceof CoreRejected && error.kind === INVALID_INPUT)) {
    return undefined;
  }
  const problem = sessionProblem(error.message);
  return problem === undefined ? undefined : new StartError(problem, { cause: error });
}

function invalidWorkflow(error: CoreRejected): InvalidWorkflow {
  const separator = error.message.indexOf(PROBLEM_SEPARATOR);
  if (separator < 0) {
    throw new CoreDefect(`core rejected a workflow without a key path: ${error.message}`, { cause: error });
  }
  const problem = error.message.slice(separator + PROBLEM_SEPARATOR.length);
  return new InvalidWorkflow(error.message.slice(0, separator), problem, { cause: error });
}

export function startCore(core: CoreRun, start: StartDoc): Doc {
  try {
    return core.start(start);
  } catch (error) {
    if (!(error instanceof CoreRejected)) {
      throw error;
    }
    if (error.kind === AGENT_CYCLE) {
      throw new AgentCycle(error.message, { cause: error });
    }
    if (error.kind === INVALID_WORKFLOW) {
      throw invalidWorkflow(error);
    }
    throw new StartError(sessionProblem(error.message) ?? error.message, { cause: error });
  }
}

export function announcedProviders(doc: Doc): readonly ProviderName[] {
  if (doc.providers === undefined) {
    throw new CoreDefect("core start announced no providers");
  }
  return doc.providers;
}

function replayFailure(runId: string, error: unknown): unknown {
  if (!(error instanceof CoreRejected)) {
    return error;
  }
  const message = `journal of run ${runId} rejected: ${error.kind}: ${error.message}`;
  if (error.kind === JOURNAL_INCOMPATIBLE) {
    return new JournalIncompatible(message, { cause: error });
  }
  if (JOURNAL_REJECTIONS.has(error.kind)) {
    return new JournalError(message, { cause: error });
  }
  return runnerInputDefect(runId, error);
}

function inputDefect(subject: string, error: CoreRejected): CoreDefect {
  return new CoreDefect(`core rejected runner input for ${subject}: ${error.kind}: ${error.message}`, {
    cause: error,
  });
}

function runSubject(runId: string): string {
  return `run ${runId}`;
}

export function runnerInputDefect(runId: string, error: CoreRejected): CoreDefect {
  return inputDefect(runSubject(runId), error);
}

export function submitDecision(core: CoreRun, runId: string, input: CoreInput): Doc {
  try {
    return core.submit(input);
  } catch (error) {
    if (error instanceof CoreRejected && error.kind === INVALID_INPUT && error.message.startsWith(ACTOR_PROBLEM)) {
      throw new RangeError(error.message, { cause: error });
    }
    throw error instanceof CoreRejected ? runnerInputDefect(runId, error) : error;
  }
}

export function resumeCore(core: CoreRun, runId: string, entries: readonly string[], session: Session): Doc {
  try {
    return core.resume(entries, session);
  } catch (error) {
    throw sessionFailure(error) ?? replayFailure(runId, error);
  }
}

export function replayCore(core: CoreRun, runId: string, entries: readonly string[]): Doc {
  try {
    return core.replay(entries);
  } catch (error) {
    throw replayFailure(runId, error);
  }
}

export function startChildCore(core: CoreRun, runId: string, start: JsonObject, session: Session): Doc {
  try {
    return core.startChild(start, session);
  } catch (error) {
    throw error instanceof CoreRejected ? runnerInputDefect(runId, error) : error;
  }
}

function checkTenant(tenant: string, subject: string): void {
  try {
    callJson({ type: "check_tenant", tenant });
  } catch (error) {
    if (!(error instanceof CoreRejected)) {
      throw error;
    }
    throw error.kind === INVALID_INPUT
      ? new InvalidTenant(error.message, { cause: error })
      : inputDefect(subject, error);
  }
}

export function requireTenant(tenant: string, runId: string): void {
  checkTenant(tenant, runSubject(runId));
}

export function requireCallTenant(tenant: string, call: string): void {
  checkTenant(tenant, call);
}
