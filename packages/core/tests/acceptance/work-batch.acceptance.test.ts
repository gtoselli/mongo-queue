import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type Job, MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("handle the jobs of a queue a batch at a time", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];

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
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("passes the jobs to the handler in batches of batchSize, in order, and completes them all", async () => {
    await enqueueOrders(25);
    const batches: unknown[][] = [];
    const worker = queue.workBatch("emails", (jobs) => void batches.push(jobs.map((job) => job.payload)), {
      pollingIntervalMs: 10,
      batchSize: 10,
    });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(25);
    expect(batches.map((batch) => batch.length)).toEqual([10, 10, 5]);
    expect(batches.flat()).toEqual(Array.from({ length: 25 }, (_, orderNumber) => ({ orderNumber })));
    expect(await db.collection("jobs").distinct("attempts")).toEqual([1]);
  });

  it("retries every job of a batch when the handler throws", async () => {
    await enqueueOrders(3);
    let calls = 0;
    const worker = queue.workBatch(
      "emails",
      () => {
        calls++;
        if (calls === 1) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, batchSize: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(3);
    expect(await jobsByOrder()).toEqual(
      Array.from({ length: 3 }, () => ({ status: "completed", attempts: 2, latestFailureReason: "Provider is down" })),
    );
  });

  it("retries only the jobs the handler returns as failed and completes the others", async () => {
    await enqueueOrders(3);
    const batches: Job[][] = [];
    const worker = queue.workBatch(
      "emails",
      (jobs) => {
        batches.push(jobs);
        const rejected = batches.length === 1 ? jobs[1] : undefined;
        return { failed: rejected ? [{ id: rejected.id, reason: "Address rejected" }] : [] };
      },
      { pollingIntervalMs: 10, batchSize: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(3);
    expect(await jobsByOrder()).toEqual([
      { status: "completed", attempts: 1 },
      { status: "completed", attempts: 2, latestFailureReason: "Address rejected" },
      { status: "completed", attempts: 1 },
    ]);
    expect(batches.map((batch) => batch.map((job) => job.payload))).toEqual([
      [{ orderNumber: 0 }, { orderNumber: 1 }, { orderNumber: 2 }],
      [{ orderNumber: 1 }],
    ]);
  });

  it("marks a job returned as failed on its last attempt as failed and calls onJobFailed for it", async () => {
    await enqueueOrders(2);
    const failed: unknown[] = [];
    const worker = queue.workBatch(
      "emails",
      (jobs) => ({ failed: jobs.slice(0, 1).map((job) => ({ id: job.id, reason: "Address rejected" })) }),
      {
        pollingIntervalMs: 10,
        batchSize: 10,
        maxAttempts: 1,
        onJobFailed: (job, reason) => void failed.push({ payload: job.payload, reason }),
      },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    expect(await jobsByOrder()).toEqual([
      { status: "failed", attempts: 1, latestFailureReason: "Address rejected" },
      { status: "completed", attempts: 1 },
    ]);
    expect(failed).toEqual([{ payload: { orderNumber: 0 }, reason: "Address rejected" }]);
  });

  it("fails every job of a batch that takes longer than maxDurationMs", async () => {
    await enqueueOrders(2);
    const stuck = Promise.withResolvers<void>();
    const worker = queue.workBatch("emails", () => stuck.promise, {
      pollingIntervalMs: 10,
      batchSize: 10,
      maxDurationMs: 50,
      maxAttempts: 1,
    });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "failed" }), { interval: 10 }).toBe(2);
    stuck.resolve();
    expect(await jobsByOrder()).toEqual(
      Array.from({ length: 2 }, () => ({ status: "failed", attempts: 1, latestFailureReason: "Batch exceeded maxDurationMs of 50" })),
    );
  });

  it("completes the whole batch in the transaction of the handler when it calls markAsCompleted", async () => {
    await enqueueOrders(3);
    let calls = 0;
    const worker = queue.workBatch(
      "emails",
      async (jobs, { markAsCompleted }) => {
        calls++;
        await inTransaction(client, async (session) => {
          await db.collection("sentEmails").insertMany(
            jobs.map((job) => ({ jobId: job.id })),
            { session },
          );
          await markAsCompleted(session);
          if (calls === 1) throw new Error("Transaction aborted");
        }).catch(() => {});
        if (calls === 1) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, batchSize: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(3);
    expect(await db.collection("sentEmails").countDocuments()).toBe(3);
    expect(await db.collection("jobs").distinct("attempts")).toEqual([2]);
  });

  function enqueueOrders(count: number) {
    return inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        Array.from({ length: count }, (_, orderNumber) => ({ name: "sendOrderConfirmation", payload: { orderNumber } })),
        { session },
      ),
    );
  }

  function jobsByOrder() {
    return db
      .collection("jobs")
      .find({}, { projection: { _id: 0, status: 1, attempts: 1, latestFailureReason: 1 } })
      .sort({ "payload.orderNumber": 1 })
      .toArray();
  }
});
