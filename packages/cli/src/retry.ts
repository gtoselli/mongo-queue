import { MongoQueue } from "@mongo-queue/core";
import { ObjectId } from "mongodb";
import { type ConnectedContext, inDatabaseOf } from "./mongo.ts";

export function retryJobs(context: ConnectedContext, id: string | undefined, { queue, yes = false }: RetryOptions) {
  if (id) return retryJob(context, id);
  if (queue) return retryFailedJobs(context, queue, yes);
  throw new Error("Usage: mongo-queue jobs retry <id>, or mongo-queue jobs retry --queue <queue> --yes");
}

function retryJob(context: ConnectedContext, id: string) {
  if (!ObjectId.isValid(id) || id.length !== 24) throw new Error(`${id} is not the id of a job`);

  return inDatabaseOf(context, async (db) => {
    const job = await db.collection<Job>("jobs").findOne({ _id: new ObjectId(id) });
    if (!job) throw new Error(`There is no job with id ${id} in context ${context.name}`);
    refuseWorkflow(job.queueName);
    const { retried } = job.status === "failed" ? await MongoQueue({ db }).retryJob(id) : { retried: false };
    if (!retried) throw new Error(`Job ${id} is ${job.status}: only a failed job can be retried`);
    return `Job ${id} will run again`;
  });
}

function retryFailedJobs(context: ConnectedContext, queue: string, yes: boolean) {
  refuseWorkflow(queue);

  return inDatabaseOf(context, async (db) => {
    const failed = await db.collection<Job>("jobs").countDocuments({ queueName: queue, status: "failed" });
    if (failed === 0) return `No failed jobs in queue ${queue}`;
    if (!yes) return `This would retry ${failedJobs(failed)} of queue ${queue} in context ${context.name}: add --yes to do it`;
    const { retried } = await MongoQueue({ db }).retryFailedJobs(queue);
    return `${failedJobs(retried)} of queue ${queue} will run again`;
  });
}

function refuseWorkflow(queue: string) {
  if (queue.startsWith("workflow:")) throw new Error(`Queue ${queue} belongs to a workflow: its jobs cannot be retried on their own`);
}

function failedJobs(count: number) {
  return count === 1 ? "1 failed job" : `${count} failed jobs`;
}

type RetryOptions = { queue?: string | undefined; yes?: boolean | undefined };

type Job = { queueName: string; status: string };
