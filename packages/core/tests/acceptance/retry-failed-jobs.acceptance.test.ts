import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("retry the failed jobs", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];
  let providerIsDown: boolean;
  let calls: number;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    db = client.db(randomDbName());
    queue = MongoQueue({ db });
    await queue.initialize();
    workers = [];
    providerIsDown = true;
    calls = 0;
  });

  afterEach(async () => {
    await stopWorkers();
  });

  it("runs a failed job once more when it is retried", async () => {
    const [jobId] = await enqueueJobs("emails", 1);
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    providerIsDown = false;

    const result = await queue.retryJob(jobId);

    expect(result).toEqual({ retried: true });
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("completed");
    expect(await stateOf(jobId)).toMatchObject({ attempts: 3, finishedAt: expect.any(Date) });
    expect(calls).toBe(3);
  });

  it("gives a retried job one attempt only: when it fails again, it is failed again", async () => {
    const [jobId] = await enqueueJobs("emails", 1);
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");

    await queue.retryJob(jobId);

    await expect.poll(() => stateOf(jobId), { interval: 10 }).toMatchObject({ status: "failed", attempts: 3 });
    expect(calls).toBe(3);
  });

  it("makes a retried job pending, no longer finished, and keeps why it failed", async () => {
    const [jobId] = await enqueueJobs("emails", 1);
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    await stopWorkers();

    await queue.retryJob(jobId);

    const state = await stateOf(jobId);
    expect(state).toMatchObject({ status: "pending", attempts: 2, latestFailureReason: "Provider is down" });
    expect(state).not.toHaveProperty("finishedAt");
    expect((await db.collection("jobs").findOne())?.["failures"]).toHaveLength(2);
  });

  it("records each time a job is retried by hand", async () => {
    const [jobId] = await enqueueJobs("emails", 1);
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    const before = Date.now();

    await queue.retryJob(jobId);
    await expect.poll(() => stateOf(jobId), { interval: 10 }).toMatchObject({ status: "failed", attempts: 3 });
    await queue.retryFailedJobs("emails");

    const manualRetries = (await db.collection<{ manualRetries?: Date[] }>("jobs").findOne())?.manualRetries;
    expect(manualRetries).toEqual([expect.any(Date), expect.any(Date)]);
    expect(manualRetries?.[0]?.getTime()).toBeGreaterThanOrEqual(before);
  });

  it("does not retry a job that is not failed, or that does not exist", async () => {
    const [jobId] = await enqueueJobs("emails", 1);
    providerIsDown = false;
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("completed");

    expect(await queue.retryJob(jobId)).toEqual({ retried: false });
    expect(await queue.retryJob("6b2900cb5c5cfb62a5e20c89")).toEqual({ retried: false });
    expect(await statusOf(jobId)).toBe("completed");
  });

  it("retries a job inside a transaction, and not at all when the transaction aborts", async () => {
    const [jobId = ""] = await enqueueJobs("emails", 1);
    work("emails");
    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    await stopWorkers();

    const aborted = inTransaction(client, async (session) => {
      await queue.retryJob(jobId, { session });
      throw new Error("The order was not saved");
    });
    await expect(aborted).rejects.toThrow("The order was not saved");
    expect(await statusOf(jobId)).toBe("failed");

    const result = await inTransaction(client, (session) => queue.retryJob(jobId, { session }));

    expect(result).toEqual({ retried: true });
    expect(await statusOf(jobId)).toBe("pending");
  });

  it("retries all the failed jobs of a queue, and only those", async () => {
    const emails = await enqueueJobs("emails", 3);
    const [invoice] = await enqueueJobs("invoices", 1);
    work("emails");
    work("invoices");
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "failed" }), { interval: 10 }).toBe(4);
    await stopWorkers();
    await db.collection("jobs").updateOne({ queueName: "emails" }, { $set: { status: "completed" } }, { sort: { _id: 1 } });

    const result = await queue.retryFailedJobs("emails");

    expect(result).toEqual({ retried: 2 });
    expect(await Promise.all([...emails, invoice].map((jobId) => statusOf(jobId)))).toEqual(["completed", "pending", "pending", "failed"]);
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

  function work(queueName: string) {
    const worker = queue.work(
      queueName,
      () => {
        calls++;
        if (providerIsDown) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, maxAttempts: 2, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();
  }

  async function stopWorkers() {
    await Promise.all(workers.splice(0).map((worker) => worker.stop()));
  }

  async function stateOf(jobId: string | undefined) {
    return (await queue.getJobs([jobId ?? ""]))[0];
  }

  async function statusOf(jobId: string | undefined) {
    return (await stateOf(jobId))?.status;
  }
});
