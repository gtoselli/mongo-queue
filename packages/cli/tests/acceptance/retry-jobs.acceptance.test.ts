import type { Db, MongoClient } from "mongodb";
import { MongoQueue } from "@mongo-queue/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("retry the failed jobs", () => {
  let client: MongoClient;
  let db: Db;
  let configPath: string;
  let queue: ReturnType<typeof MongoQueue>;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    configPath = randomConfigPath();
    db = client.db(randomDbName());
    await runCli(configPath, "context", "add", "acme-prod", "--uri", MONGO_URI, "--db", db.databaseName);
    queue = MongoQueue({ db });
    await queue.initialize();
  });

  it("retries a failed job, which a worker then runs again", async () => {
    const [jobId = ""] = await failedJobs("emails", 1);

    const retried = await runCli(configPath, "jobs", "retry", jobId);

    expect(retried).toEqual({ exitCode: 0, stderr: "", stdout: `Job ${jobId} will run again\n` });
    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10 });
    worker.start();
    await expect.poll(() => statusesOf("emails"), { interval: 10 }).toEqual(["completed"]);
    await worker.stop();
  });

  it("refuses to retry a job that is not failed, that does not exist, or when it is not told which", async () => {
    const [jobId = ""] = await enqueueJobs("emails", 1);

    expect(await runCli(configPath, "jobs", "retry", jobId)).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: `Job ${jobId} is pending: only a failed job can be retried\n`,
    });
    expect((await runCli(configPath, "jobs", "retry", "6b2900cb5c5cfb62a5e20c89")).stderr).toBe(
      "There is no job with id 6b2900cb5c5cfb62a5e20c89 in context acme-prod\n",
    );
    expect((await runCli(configPath, "jobs", "retry", "42")).stderr).toBe("42 is not the id of a job\n");
    expect((await runCli(configPath, "jobs", "retry")).stderr).toBe(
      "Usage: mongo-queue jobs retry <id>, or mongo-queue jobs retry --queue <queue> --yes\n",
    );
  });

  it("only says how many failed jobs of a queue it would retry, until it is told --yes", async () => {
    await failedJobs("emails", 2);

    const asked = await runCli(configPath, "jobs", "retry", "--queue", "emails");

    expect(asked).toEqual({
      exitCode: 0,
      stderr: "",
      stdout: "This would retry 2 failed jobs of queue emails in context acme-prod: add --yes to do it\n",
    });
    expect(await statusesOf("emails")).toEqual(["failed", "failed"]);
  });

  it("retries all the failed jobs of a queue with --yes, and only those", async () => {
    await failedJobs("emails", 2);
    await enqueueJobs("emails", 1);
    await failedJobs("invoices", 1);

    const retried = await runCli(configPath, "jobs", "retry", "--queue", "emails", "--yes");

    expect(retried).toEqual({ exitCode: 0, stderr: "", stdout: "2 failed jobs of queue emails will run again\n" });
    expect(await statusesOf("emails")).toEqual(["pending", "pending", "pending"]);
    expect(await statusesOf("invoices")).toEqual(["failed"]);
    expect(await db.collection("jobs").countDocuments({ finishedAt: { $exists: true } })).toBe(1);
  });

  it("says so when the queue has no failed jobs", async () => {
    await enqueueJobs("emails", 1);

    const { stdout } = await runCli(configPath, "jobs", "retry", "--queue", "emails", "--yes");

    expect(stdout).toBe("No failed jobs in queue emails\n");
  });

  it("refuses to retry the jobs of a workflow, which would not bring the workflow back", async () => {
    const [jobId = ""] = await failedJobs("workflow:shipOrder:1", 1);
    const refusal = "Queue workflow:shipOrder:1 belongs to a workflow: its jobs cannot be retried on their own\n";

    expect(await runCli(configPath, "jobs", "retry", jobId)).toEqual({ exitCode: 1, stdout: "", stderr: refusal });
    expect((await runCli(configPath, "jobs", "retry", "--queue", "workflow:shipOrder:1", "--yes")).stderr).toBe(refusal);
    expect(await statusesOf("workflow:shipOrder:1")).toEqual(["failed"]);
  });

  async function enqueueJobs(queueName: string, count: number) {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue(
        queueName,
        Array.from({ length: count }, () => ({ name: "sendOrderConfirmation", payload: {} })),
        { session },
      ),
    );
    return jobIds;
  }

  async function failedJobs(queueName: string, count: number) {
    const jobIds = await enqueueJobs(queueName, count);
    const worker = queue.work(
      queueName,
      () => {
        throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, maxAttempts: 1 },
    );
    worker.start();
    await expect.poll(() => statusesOf(queueName), { interval: 10 }).toEqual(jobIds.map(() => "failed"));
    await worker.stop();
    return jobIds;
  }

  async function statusesOf(queueName: string) {
    const jobs = await db.collection("jobs").find({ queueName }).sort({ _id: 1 }).toArray();
    return jobs.map((job): unknown => job["status"]);
  }
});
