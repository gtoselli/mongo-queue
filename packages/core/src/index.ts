import { setTimeout as sleep } from "node:timers/promises";
import type { ClientSession, Collection, Db, WithId } from "mongodb";

export function MongoQueue({ db }: { db: Db }) {
  const jobs = db.collection<JobDocument>("jobs");

  return {
    async enqueue(queueName: string, params: JobParams | JobParams[], { session }: EnqueueOptions) {
      const list = Array.isArray(params) ? params : [params];
      await jobs.insertMany(
        list.map(({ name, payload }) => ({ queueName, name, payload, status: "pending" as const, attempts: 0, startAfter: new Date() })),
        { session },
      );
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

const DEFAULT_WORK_OPTIONS: Required<WorkOptions> = {
  pollingIntervalMs: 1000,
  maxAttempts: 3,
  retryDelayMs: 1000,
  maxDurationMs: 60_000,
  rescuerIntervalMs: 10_000,
};

async function rescueStuckJobs(jobs: Jobs, queueName: string, { maxAttempts, maxDurationMs }: Required<WorkOptions>) {
  await jobs.updateMany({ queueName, status: "running", runningAt: { $lte: new Date(Date.now() - maxDurationMs) } }, [
    {
      $set: {
        status: { $cond: [{ $gte: ["$attempts", maxAttempts] }, "failed", "pending"] },
        latestFailureReason: `Job exceeded maxDurationMs of ${maxDurationMs}`,
      },
    },
  ]);
}

function claimJob(jobs: Jobs, queueName: string) {
  const now = new Date();
  return jobs.findOneAndUpdate(
    { queueName, status: "pending", startAfter: { $lte: now } },
    { $set: { status: "running", runningAt: now }, $inc: { attempts: 1 } },
    { returnDocument: "after" },
  );
}

async function runJob(jobs: Jobs, job: WithId<JobDocument>, handler: JobHandler, { maxAttempts, retryDelayMs }: Required<WorkOptions>) {
  const thisAttempt = { _id: job._id, status: "running" as const, attempts: job.attempts };
  const context: JobHandlerContext = {
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.updateOne(thisAttempt, { $set: { status: "completed" } }, { session });
      if (matchedCount === 0) throw new Error("Job is no longer running this attempt");
    },
  };

  try {
    await handler({ id: job._id.toHexString(), name: job.name, payload: job.payload }, context);
    await jobs.updateOne(thisAttempt, { $set: { status: "completed" } });
  } catch (error) {
    const canRetry = job.attempts < maxAttempts;
    await jobs.updateOne(thisAttempt, {
      $set: {
        status: canRetry ? "pending" : "failed",
        startAfter: new Date(Date.now() + retryDelayMs),
        latestFailureReason: error instanceof Error ? error.message : String(error),
      },
    });
  }
}

export type JobParams = {
  name: string;
  payload: unknown;
};

export type EnqueueOptions = {
  session: ClientSession;
};

export type Job = {
  id: string;
  name: string;
  payload: unknown;
};

export type JobHandler = (job: Job, context: JobHandlerContext) => Promise<void> | void;

export type JobHandlerContext = {
  markAsCompleted: (session: ClientSession) => Promise<void>;
};

export type WorkOptions = {
  pollingIntervalMs?: number;
  maxAttempts?: number;
  retryDelayMs?: number;
  maxDurationMs?: number;
  rescuerIntervalMs?: number;
};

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
};
