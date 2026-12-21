export function durationOf(milliseconds: number) {
  if (milliseconds < 1000) return `${milliseconds}ms`;
  if (milliseconds < 60_000) return `${(milliseconds / 1000).toFixed(1)}s`;
  const seconds = Math.floor(milliseconds / 1000);
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
  return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m`;
}

export function secondOf(date: Date | undefined) {
  return date ? `${date.toISOString().slice(0, 19)}Z` : "";
}

export function onOneLine(reason: string) {
  const line = reason.replaceAll(/\s+/g, " ");
  return line.length > REASON_LENGTH ? `${line.slice(0, REASON_LENGTH - 1)}…` : line;
}

const REASON_LENGTH = 80;
