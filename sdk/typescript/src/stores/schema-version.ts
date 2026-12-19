import { StoreSchemaNewer, StoreSchemaOutdated } from "../errors.ts";

export const SCHEMA_VERSION = 1;
export const EMPTY_STORE_SCHEMA_VERSION = 0;
const CREATE_SCHEMA_STEP = `create schema version ${SCHEMA_VERSION}`;
const PARENT_LINK_CHECK_NAME = "hawser_agents_runs_parent";
export const PARENT_LINK_CHECK = `CONSTRAINT ${PARENT_LINK_CHECK_NAME} CHECK ((parent_run_id IS NULL) = (parent_effect IS NULL))`;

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
  if (found === SCHEMA_VERSION) {
    return [];
  }
  throw new RangeError(`store schema version ${found} is not a version hawser-agents ever wrote`);
}

export function migrationReport(found: number, steps: readonly string[], applied: boolean): MigrationReport {
  return { found, target: SCHEMA_VERSION, steps, applied };
}
