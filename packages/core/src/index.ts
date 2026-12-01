import type { ClientSession, Db } from "mongodb";

export function MongoQueue({ db }: { db: Db }) {
  const jobs = db.collection("jobs");

  return {
    async enqueue(queueName: string, params: JobParams | JobParams[], { session }: EnqueueOptions) {
      const list = Array.isArray(params) ? params : [params];
      await jobs.insertMany(
        list.map(({ name, payload }) => ({ queueName, name, payload, status: "pending" })),
        { session },
      );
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
