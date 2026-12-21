import { StoreSchemaNewer, StoreSchemaOutdated } from "../errors.ts";

export const SCHEMA_VERSION = 2;
export const EMPTY_STORE_SCHEMA_VERSION = 0;
export const SCHEMA_VERSION_WITHOUT_RUN_TIMES = 1;
const CREATE_SCHEMA_STEP = `create schema version ${SCHEMA_VERSION}`;
const ADD_RUN_TIMES_STEP = `upgrade schema version ${SCHEMA_VERSION_WITHOUT_RUN_TIMES} to ${SCHEMA_VERSION}: add run times and run indexes`;
const PARENT_LINK_CHECK_NAME = "hawser_agents_runs_parent";
export const PARENT_LINK_CHECK = `CONSTRAINT ${PARENT_LINK_CHECK_NAME} CHECK ((parent_run_id IS NULL) = (parent_effect IS NULL))`;

export function runIndexes(openRunPredicate: string): readonly string[] {
  return [
    `CREATE INDEX hawser_agents_runs_open ON hawser_agents_runs (tenant, run_id) WHERE ${openRunPredicate}`,
    "CREATE INDEX hawser_agents_runs_children ON hawser_agents_runs (tenant, parent_run_id) WHERE parent_run_id IS NOT NULL",
    "CREATE INDEX hawser_agents_runs_roots ON hawser_agents_runs (tenant, run_id) WHERE parent_run_id IS NULL",
    "CREATE INDEX hawser_agents_runs_closed_roots ON hawser_agents_runs (tenant, closed_at, run_id) WHERE parent_run_id IS NULL AND closed_at IS NOT NULL",
  ];
}

export type MigrationReport = {
  readonly found: number;
  readonly target: number;
  readonly steps: readonly string[];
  readonly applied: boolean;
};

export type MigrateOptions = {
  readonly dryRun?: boolean;
};

export function requireCurrentSchema(found: number, migrateCommand: string): void {
  if (found > SCHEMA_VERSION) {
    throw new StoreSchemaNewer(found, SCHEMA_VERSION);
  }
  if (found < SCHEMA_VERSION) {
    throw new StoreSchemaOutdated(found, SCHEMA_VERSION, migrateCommand);
  }
}

export function migrationStepsFrom(found: number): readonly string[] {
  if (found > SCHEMA_VERSION) {
    throw new StoreSchemaNewer(found, SCHEMA_VERSION);
  }
  if (found === EMPTY_STORE_SCHEMA_VERSION) {
    return [CREATE_SCHEMA_STEP];
  }
  if (found === SCHEMA_VERSION_WITHOUT_RUN_TIMES) {
    return [ADD_RUN_TIMES_STEP];
  }
  if (found === SCHEMA_VERSION) {
    return [];
  }
  throw new RangeError(`store schema version ${found} is not a version hawser-agents ever wrote`);
}

export function migrationReport(found: number, steps: readonly string[], applied: boolean): MigrationReport {
  return { found, target: SCHEMA_VERSION, steps, applied };
}
