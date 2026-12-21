export type RunTimes = {
  readonly closed: boolean;
  readonly createdAtMs: number;
  readonly closedAtMs: number | null;
};

export const CLOSED_AT_CHECK = "hawser_agents_runs_closed_at";
export const CLOSED_AT_BREACHES: readonly string[] = ["closed = true", "closed_at = now()"];

export const SQLITE_RUN_TIMES =
  "SELECT closed, created_at AS created_at_ms, closed_at AS closed_at_ms FROM hawser_agents_runs";
export const POSTGRES_RUN_TIMES =
  "SELECT closed, extract(epoch FROM created_at) * 1000 AS created_at_ms, extract(epoch FROM closed_at) * 1000 AS closed_at_ms FROM hawser_agents_runs";
export const POSTGRES_CLOCK_MS = "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000) AS now_ms";

export function runTimesOf(row: Readonly<Record<string, unknown>>): RunTimes {
  const closedAtMs = row["closed_at_ms"];
  return {
    closed: Boolean(row["closed"]),
    createdAtMs: Number(row["created_at_ms"]),
    closedAtMs: closedAtMs === null ? null : Number(closedAtMs),
  };
}
