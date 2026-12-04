export const SILENT_LOGGER: Logger = { debug: () => {}, info: () => {}, warn: () => {}, error: () => {} };

export type Logger = {
  [Level in keyof LogEvents]: <Message extends keyof LogEvents[Level]>(message: Message, context: LogEvents[Level][Message]) => void;
};

export type LogEvents = {
  debug: {
    "jobs.enqueued": { queueName: string; enqueued: number; duplicates: number; jobIds: string[] };
    "job.claimed": JobLogContext;
    "job.completed": JobLogContext;
  };
  info: {
    "migration.applied": { schemaName: string; version: number };
    "worker.started": { queueName: string };
    "worker.stopped": { queueName: string };
  };
  warn: {
    "job.attempt_failed": JobLogContext & { reason: string };
    "jobs.rescued": { queueName: string; rescued: number };
  };
  error: {
    "job.failed": JobLogContext & { reason: string };
    "on_job_failed.threw": JobLogContext & { reason: string };
  };
};

export type JobLogContext = { queueName: string; jobId: string; name: string; attempt: number };
