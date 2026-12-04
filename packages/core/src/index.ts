import { setTimeout as sleep } from "node:timers/promises";
import { type ClientSession, type Collection, type Db, MongoServerError, ObjectId, type WithId } from "mongodb";

export function MongoQueue({ db }: { db: Db }) {
  const jobs = db.collection<JobDocument>("jobs");

  return {
    async initialize() {
      await applyMigrations(
        db,
        "schema",
        MIGRATIONS.map((migrate) => () => migrate(jobs)),
      );
    },

    async enqueue(queueName: string, params: JobParams | JobParams[], { session }: EnqueueOptions) {
      const list = Array.isArray(params) ? params : [params];
      const { insertedIds, upsertedIds } = await jobs.bulkWrite(
        list.map(({ name, payload, startAfter = new Date(), idempotencyKey, retentionMs = DEFAULT_RETENTION_MS }) => {
          if (!(retentionMs >= 0)) throw new Error(`Job ${name} has a retentionMs of ${retentionMs}: it cannot be negative`);
          const job = { payload, status: "pending" as const, attempts: 0, startAfter, retentionMs };
          if (idempotencyKey === undefined) return { insertOne: { document: { queueName, name, ...job } } };
          return { updateOne: { filter: { queueName, name, idempotencyKey }, update: { $setOnInsert: job }, upsert: true } };
        }),
        { session },
      );
      const jobIds = list.flatMap((_, index) => (insertedIds[index] ?? upsertedIds[index])?.toHexString() ?? []);
      return { enqueued: jobIds.length, duplicates: list.length - jobIds.length, jobIds };
    },

    async getJobs(ids: string[]): Promise<JobState[]> {
      const found = await jobs.find({ _id: { $in: ids.map((id) => new ObjectId(id)) } }).toArray();
      return found.map((job) => stateOf(job));
    },

    async *getFailedJobs(queueName: string): AsyncGenerator<JobState> {
      for await (const job of jobs.find({ queueName, status: "failed" })) yield stateOf(job);
    },

    work(queueName: string, handler: JobHandler, options: WorkOptions = {}) {
      const settings = { ...DEFAULT_WORK_OPTIONS, ...options };
      const stopping = new AbortController();
      let loop: Promise<void> | undefined;

      let nextRescueAt = 0;

      async function run() {
        while (!stopping.signal.aborted) {
          if (Date.now() >= nextRescueAt) {
            await rescueStuckJobs(jobs, queueName, settings);
            nextRescueAt = Date.now() + settings.rescuerIntervalMs;
          }
          const job = await claimJob(jobs, queueName);
          if (job) await runJob(jobs, job, handler, settings);
          else await sleep(settings.pollingIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
        }
      }

      return {
        start() {
          loop ??= run();
        },
        async stop() {
          stopping.abort();
          await loop;
        },
      };
    },
  };
}

export async function applyMigrations(db: Db, schemaName: string, migrations: (() => Promise<void>)[]) {
  const metadata = db.collection<{ _id: string; version: number }>("queue_metadata");
  const schema = await metadata.findOne({ _id: schemaName });
  for (const migrate of migrations.slice(schema?.version ?? 0)) await migrate();
  await metadata.updateOne({ _id: schemaName }, { $max: { version: migrations.length } }, { upsert: true });
}

const MIGRATIONS = [createJobIndexes, createIdempotencyKeyIndex, orderPendingJobsIndex, createFailedJobsIndex, expireCompletedJobs];

export const SCHEMA_VERSION = MIGRATIONS.length;

const DEFAULT_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

const DEFAULT_WORK_OPTIONS = {
  pollingIntervalMs: 1000,
  maxAttempts: 3,
  retryDelayMs: 1000,
  backoffMultiplier: 2,
  maxDurationMs: 60_000,
  rescueAfterMs: 300_000,
  rescuerIntervalMs: 10_000,
};

async function createJobIndexes(jobs: Jobs) {
  await jobs.createIndex({ queueName: 1, startAfter: 1 }, { name: "pending_jobs", partialFilterExpression: { status: "pending" } }, {});
  await jobs.createIndex({ queueName: 1, runningAt: 1 }, { name: "running_jobs", partialFilterExpression: { status: "running" } }, {});
}

async function createIdempotencyKeyIndex(jobs: Jobs) {
  await jobs.createIndex(
    { queueName: 1, name: 1, idempotencyKey: 1 },
    { name: "idempotency_keys", unique: true, partialFilterExpression: { idempotencyKey: { $exists: true } } },
    {},
  );
}

async function orderPendingJobsIndex(jobs: Jobs) {
  await jobs.createIndex(
    { queueName: 1, startAfter: 1, _id: 1 },
    { name: "pending_jobs_in_order", partialFilterExpression: { status: "pending" } },
    {},
  );
  await jobs.dropIndex("pending_jobs").catch((error: unknown) => {
    if (!(error instanceof MongoServerError) || error.codeName !== "IndexNotFound") throw error;
  });
}

async function createFailedJobsIndex(jobs: Jobs) {
  await jobs.createIndex({ queueName: 1 }, { name: "failed_jobs", partialFilterExpression: { status: "failed" } }, {});
}

async function expireCompletedJobs(jobs: Jobs) {
  await jobs.createIndex(
    { deleteAfter: 1 },
    { name: "expired_jobs", expireAfterSeconds: 0, partialFilterExpression: { status: "completed" } },
    {},
  );
  await jobs.updateMany(
    { status: "completed", deleteAfter: { $exists: false } },
    { $set: { deleteAfter: new Date(Date.now() + DEFAULT_RETENTION_MS) } },
  );
}

function stateOf(job: WithId<JobDocument>) {
  const state: JobState = { id: job._id.toHexString(), name: job.name, payload: job.payload, status: job.status, attempts: job.attempts };
  if (job.latestFailureReason !== undefined) state.latestFailureReason = job.latestFailureReason;
  return state;
}

async function rescueStuckJobs(jobs: Jobs, queueName: string, { maxAttempts, rescueAfterMs }: WorkSettings) {
  await jobs.updateMany({ queueName, status: "running", runningAt: { $lte: new Date(Date.now() - rescueAfterMs) } }, [
    {
      $set: {
        status: { $cond: [{ $gte: ["$attempts", maxAttempts] }, "failed", "pending"] },
        latestFailureReason: `Job was still running after rescueAfterMs of ${rescueAfterMs}`,
      },
    },
  ]);
}

function claimJob(jobs: Jobs, queueName: string) {
  const now = new Date();
  return jobs.findOneAndUpdate(
    { queueName, status: "pending", startAfter: { $lte: now } },
    { $set: { status: "running", runningAt: now }, $inc: { attempts: 1 } },
    { sort: { startAfter: 1, _id: 1 }, returnDocument: "after" },
  );
}

async function runJob(
  jobs: Jobs,
  job: WithId<JobDocument>,
  handler: JobHandler,
  { maxAttempts, retryDelayMs, backoffMultiplier, maxDurationMs, onJobFailed }: WorkSettings,
) {
  const thisAttempt = { _id: job._id, status: "running" as const, attempts: job.attempts };
  const retentionMs = job.retentionMs ?? DEFAULT_RETENTION_MS;
  const completed = () => ({
    $set: { status: "completed" as const, ...(Number.isFinite(retentionMs) && { deleteAfter: new Date(Date.now() + retentionMs) }) },
  });
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(new Error(`Job exceeded maxDurationMs of ${maxDurationMs}`)), maxDurationMs);
  const context: JobHandlerContext = {
    signal: timeout.signal,
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.updateOne(thisAttempt, completed(), { session });
      if (matchedCount === 0) throw new Error("Job is no longer running this attempt");
    },
  };

  const publicJob = { id: job._id.toHexString(), name: job.name, payload: job.payload };

  try {
    await Promise.race([handler(publicJob, context), rejectOnAbort(timeout.signal)]);
    await jobs.updateOne(thisAttempt, completed());
  } catch (error) {
    const latestFailureReason = error instanceof Error ? error.message : String(error);
    const retry = job.attempts < maxAttempts;
    const { matchedCount } = await jobs.updateOne(thisAttempt, {
      $set: {
        status: retry ? "pending" : "failed",
        startAfter: new Date(Date.now() + retryDelayMs * backoffMultiplier ** (job.attempts - 1)),
        latestFailureReason,
      },
    });
    if (!retry && matchedCount === 1) await (async () => onJobFailed?.(publicJob, latestFailureReason))().catch(() => {});
  } finally {
    clearTimeout(timer);
  }
}

function rejectOnAbort(signal: AbortSignal) {
  return new Promise<never>((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

export type JobParams = {
  name: string;
  payload: unknown;
  startAfter?: Date;
  idempotencyKey?: string;
  retentionMs?: number;
};

export type EnqueueOptions = {
  session: ClientSession;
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
};

export type JobHandler = (job: Job, context: JobHandlerContext) => Promise<void> | void;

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
  onJobFailed?: (job: Job, reason: string) => Promise<void> | void;
};

type WorkSettings = typeof DEFAULT_WORK_OPTIONS & Pick<WorkOptions, "onJobFailed">;

type Jobs = Collection<JobDocument>;

type JobDocument = {
  queueName: string;
  name: string;
  payload: unknown;
  status: "pending" | "running" | "completed" | "failed";
  attempts: number;
  startAfter: Date;
  runningAt?: Date;
  latestFailureReason?: string;
  idempotencyKey?: string;
  retentionMs?: number;
  deleteAfter?: Date;
};
