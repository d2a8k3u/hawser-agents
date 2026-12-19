const SQLITE_CONSTRAINT_CHECK = 275;

export const PARENT_CHECK = "hawser_agents_runs_parent";

export const HALF_PARENT_LINK_UPDATES: readonly string[] = ["parent_run_id = NULL", "parent_effect = NULL"];

export const SQLITE_PARENT_CHECK_VIOLATION = {
  code: "ERR_SQLITE_ERROR",
  errcode: SQLITE_CONSTRAINT_CHECK,
  message: new RegExp(`CHECK constraint failed: ${PARENT_CHECK}`),
};
