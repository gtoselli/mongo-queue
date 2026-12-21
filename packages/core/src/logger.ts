export const SILENT_LOGGER: Logger = { debug: () => {}, info: () => {}, warn: () => {}, error: () => {} };

export type Logger<Events extends Record<keyof LogEvents, object> = LogEvents> = {
  [Level in keyof LogEvents]: (...entry: LogEntryOf<Events[Level]>) => void;
};

export type LogEvents = {
  debug: {
    "jobs.enqueued": { queueName: string; enqueued: number; duplicates: number; jobIds: string[] };
    "job.claimed": JobLogContext;
    "job.completed": JobLogContext;
    "jobs.claimed": { queueName: string; claimed: number; jobIds: string[] };
    "jobs.completed": { queueName: string; completed: number; jobIds: string[] };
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
    "worker.errored": { queueName: string; reason: string };
  };
};

export type JobLogContext = { queueName: string; jobId: string; name: string; attempt: number };

type LogEntryOf<Events> = { [Message in keyof Events]: [message: Message, context: Events[Message]] }[keyof Events];
