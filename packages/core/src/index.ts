import { setTimeout as sleep } from "node:timers/promises";
import type { ClientSession, Db } from "mongodb";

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

    work(queueName: string, handler: JobHandler, { pollingIntervalMs = 1000, maxAttempts = 3, retryDelayMs = 1000 }: WorkOptions = {}) {
      const stopping = new AbortController();
      let loop: Promise<void> | undefined;

      async function run() {
        while (!stopping.signal.aborted) {
          const job = await jobs.findOneAndUpdate(
            { queueName, status: "pending", startAfter: { $lte: new Date() } },
            { $set: { status: "running" }, $inc: { attempts: 1 } },
            { returnDocument: "after" },
          );
          if (!job) {
            await sleep(pollingIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
            continue;
          }
          const running = { _id: job._id, status: "running" as const };
          try {
            await handler(
              { id: job._id.toHexString(), name: job.name, payload: job.payload },
              {
                async markAsCompleted(session) {
                  await jobs.updateOne(running, { $set: { status: "completed" } }, { session });
                },
              },
            );
            await jobs.updateOne(running, { $set: { status: "completed" } });
          } catch (error) {
            const latestFailureReason = error instanceof Error ? error.message : String(error);
            const retry = job.attempts < maxAttempts;
            await jobs.updateOne(running, {
              $set: { status: retry ? "pending" : "failed", startAfter: new Date(Date.now() + retryDelayMs), latestFailureReason },
            });
          }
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
};

type JobDocument = {
  queueName: string;
  name: string;
  payload: unknown;
  status: "pending" | "running" | "completed" | "failed";
  attempts: number;
  startAfter: Date;
  latestFailureReason?: string;
};
