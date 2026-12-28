import { type ClientSession, type Db, ObjectId, type WithId } from "mongodb";
import type { BatchJobHandler, EnqueueOptions, JobDocument, JobHandler, JobParams, JobState, JobStatus, WorkOptions } from "./types.ts";
import { DEFAULT_RETENTION_MS } from "./defaults.ts";
import { tracedEnqueue } from "./telemetry.ts";
import { type Logger, SILENT_LOGGER } from "./logger.ts";
import { applyMigrations, MIGRATIONS } from "./migrations.ts";
import { createWorker } from "./worker.ts";

export function MongoQueue({ db, logger = SILENT_LOGGER }: { db: Db; logger?: Logger }) {
  const jobs = db.collection<JobDocument>("jobs");

  return {
    async initialize() {
      await applyMigrations(
        db,
        "schema",
        MIGRATIONS.map((migrate) => () => migrate(jobs)),
        logger,
      );
    },

    async enqueue(queueName: string, params: JobParams | JobParams[], { session, groupId }: EnqueueOptions) {
      const list = Array.isArray(params) ? params : [params];
      return tracedEnqueue(queueName, list.length, async (traceContext) => {
        const enqueuedAt = new Date();
        const { insertedIds, upsertedIds } = await jobs.bulkWrite(
          list.map(({ name, payload, startAfter = enqueuedAt, idempotencyKey, retentionMs = DEFAULT_RETENTION_MS }) => {
            if (!(retentionMs >= 0)) throw new Error(`Job ${name} has a retentionMs of ${retentionMs}: it cannot be negative`);
            const job = {
              payload,
              status: "pending" as const,
              attempts: 0,
              enqueuedAt,
              startAfter,
              retentionMs,
              ...(groupId !== undefined && { groupId }),
              ...(traceContext && { traceContext }),
            };
            if (idempotencyKey === undefined) return { insertOne: { document: { queueName, name, ...job } } };
            return { updateOne: { filter: { queueName, name, idempotencyKey }, update: { $setOnInsert: job }, upsert: true } };
          }),
          { session },
        );
        const jobIds = list.flatMap((_, index) => (insertedIds[index] ?? upsertedIds[index])?.toHexString() ?? []);
        const result = { enqueued: jobIds.length, duplicates: list.length - jobIds.length, jobIds };
        logger.debug("jobs.enqueued", { queueName, ...result });
        return result;
      });
    },

    async getJobs(ids: string[]): Promise<JobState[]> {
      const found = await jobs.find({ _id: { $in: ids.map((id) => new ObjectId(id)) } }).toArray();
      return found.map((job) => stateOf(job));
    },

    async *getFailedJobs(queueName: string): AsyncGenerator<JobState> {
      for await (const job of jobs.find({ queueName, status: "failed" })) yield stateOf(job);
    },

    async countGroupJobs(groupId: string): Promise<Record<JobStatus, number>> {
      const counts = await jobs
        .aggregate<{ _id: JobStatus; count: number }>([{ $match: { groupId } }, { $group: { _id: "$status", count: { $sum: 1 } } }])
        .toArray();
      return { pending: 0, running: 0, completed: 0, failed: 0, ...Object.fromEntries(counts.map(({ _id, count }) => [_id, count])) };
    },

    async *getGroupJobs(groupId: string, { status }: { status?: JobStatus } = {}): AsyncGenerator<JobState> {
      for await (const job of jobs.find({ groupId, ...(status && { status }) })) yield stateOf(job);
    },

    async retryJob(id: string, { session }: { session?: ClientSession } = {}) {
      const { modifiedCount } = await jobs.updateOne({ _id: new ObjectId(id), status: "failed" }, retried(), {
        ...(session && { session }),
      });
      return { retried: modifiedCount === 1 };
    },

    async retryFailedJobs(queueName: string) {
      const { modifiedCount } = await jobs.updateMany({ queueName, status: "failed" }, retried());
      return { retried: modifiedCount };
    },

    work(queueName: string, handler: JobHandler, options: WorkOptions = {}) {
      return createWorker(jobs, queueName, { job: handler }, options, logger);
    },

    workBatch(queueName: string, handler: BatchJobHandler, options: Omit<WorkOptions, "concurrency"> = {}) {
      return createWorker(jobs, queueName, { batch: handler }, options, logger);
    },
  };
}

function retried() {
  const now = new Date();
  return { $set: { status: "pending" as const, startAfter: now }, $unset: { finishedAt: true as const }, $push: { manualRetries: now } };
}

function stateOf(job: WithId<JobDocument>) {
  const state: JobState = { id: job._id.toHexString(), name: job.name, payload: job.payload, status: job.status, attempts: job.attempts };
  if (job.latestFailureReason !== undefined) state.latestFailureReason = job.latestFailureReason;
  if (job.enqueuedAt !== undefined) state.enqueuedAt = job.enqueuedAt;
  if (job.finishedAt !== undefined) state.finishedAt = job.finishedAt;
  return state;
}
