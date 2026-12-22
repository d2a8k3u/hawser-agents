import { channel } from "node:diagnostics_channel";

export type LogMessage = Readonly<Record<string, string | number>>;

export const WARN = "warn";
export const DEBUG = "debug";
export const LOG_CHANNEL = channel("hawser-agents.log");

export function logWarning(event: string, fields: LogMessage): void {
  LOG_CHANNEL.publish({ event, level: WARN, ...fields });
}

export function logDebug(event: string, fields: LogMessage): void {
  LOG_CHANNEL.publish({ event, level: DEBUG, ...fields });
}
