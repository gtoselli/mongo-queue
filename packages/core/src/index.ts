import { setTimeout as sleep } from "node:timers/promises";
import type { ClientSession, Db } from "mongodb";

export function MongoQueue({ db }: { db: Db }) {
  const jobs = db.collection<JobDocument>("jobs");

  return {
    async enqueue(queueName: string, params: JobParams | JobParams[], { session }: EnqueueOptions) {
      const list = Array.isArray(params) ? params : [params];
      await jobs.insertMany(
        list.map(({ name, payload }) => ({ queueName, name, payload, status: "pending" as const })),
        { session },
      );
    },

    work(queueName: string, handler: JobHandler, { pollingIntervalMs = 1000 }: WorkOptions = {}) {
      const stopping = new AbortController();
      let loop: Promise<void> | undefined;

      async function run() {
        while (!stopping.signal.aborted) {
          const job = await jobs.findOneAndUpdate({ queueName, status: "pending" }, { $set: { status: "running" } });
          if (!job) {
            await sleep(pollingIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
            continue;
          }
          await handler({ id: job._id.toHexString(), name: job.name, payload: job.payload });
          await jobs.updateOne({ _id: job._id }, { $set: { status: "completed" } });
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

export type JobHandler = (job: Job) => Promise<void> | void;

export type WorkOptions = {
  pollingIntervalMs?: number;
};

type JobDocument = {
  queueName: string;
  name: string;
  payload: unknown;
  status: "pending" | "running" | "completed";
};
