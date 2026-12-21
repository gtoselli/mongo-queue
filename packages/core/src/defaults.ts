export const DEFAULT_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

export const DEFAULT_WORK_OPTIONS = {
  pollingIntervalMs: 1000,
  maxAttempts: 3,
  retryDelayMs: 1000,
  backoffMultiplier: 2,
  maxDurationMs: 60_000,
  rescueAfterMs: 300_000,
  rescuerIntervalMs: 10_000,
  batchSize: 1,
  concurrency: 1,
};
