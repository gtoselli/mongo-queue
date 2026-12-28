import type { ClientSession, Collection } from "mongodb";

export type JobParams = {
  name: string;
  payload: unknown;
  startAfter?: Date;
  idempotencyKey?: string;
  retentionMs?: number;
};

export type EnqueueOptions = {
  session: ClientSession;
  groupId?: string;
};

export type Job = {
  id: string;
  name: string;
  payload: unknown;
};

export type JobState = Job & {
  status: "pending" | "running" | "completed" | "failed";
  attempts: number;
  latestFailureReason?: string;
  enqueuedAt?: Date;
  finishedAt?: Date;
};

export type JobStatus = JobState["status"];

export type JobHandler = (job: Job, context: JobHandlerContext) => Promise<void> | void;

export type BatchJobHandler = (jobs: Job[], context: JobHandlerContext) => BatchJobResult | Promise<BatchJobResult>;

export type BatchJobResult = void | { failed: { id: string; reason: string }[] };

export type JobHandlerContext = {
  signal: AbortSignal;
  markAsCompleted: (session: ClientSession) => Promise<void>;
};

export type WorkOptions = {
  pollingIntervalMs?: number;
  maxAttempts?: number;
  retryDelayMs?: number;
  backoffMultiplier?: number;
  maxDurationMs?: number;
  rescueAfterMs?: number;
  rescuerIntervalMs?: number;
  batchSize?: number;
  concurrency?: number;
  onJobFailed?: (job: Job, reason: string) => Promise<void> | void;
};

export type Jobs = Collection<JobDocument>;

export type JobDocument = {
  queueName: string;
  groupId?: string;
  name: string;
  payload: unknown;
  status: "pending" | "running" | "completed" | "failed";
  attempts: number;
  enqueuedAt?: Date;
  startAfter: Date;
  runningAt?: Date;
  finishedAt?: Date;
  claimToken?: string;
  latestFailureReason?: string;
  failures?: { attempt: number; startedAt?: Date; failedAt: Date; reason: string }[];
  manualRetries?: Date[];
  idempotencyKey?: string;
  retentionMs?: number;
  deleteAfter?: Date;
  traceContext?: Record<string, string>;
};
