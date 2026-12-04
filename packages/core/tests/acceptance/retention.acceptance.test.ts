import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("delete completed jobs after their retention", () => {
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

  beforeEach(() => {
    db = client.db(randomDbName());
    queue = MongoQueue({ db });
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  const DAY_MS = 24 * 60 * 60 * 1000;

  it("deletes a completed job once its retention has passed", async () => {
    await queue.initialize();
    await enqueue({ retentionMs: 0 });
    const handled = Promise.withResolvers<void>();
    work(() => handled.resolve());

    await handled.promise;
    await expect.poll(() => db.collection("jobs").countDocuments(), { interval: 100, timeout: 20_000 }).toBe(0);
  }, 30_000);

  it("keeps a completed job for 30 days unless it was enqueued with another retention", async () => {
    await queue.initialize();
    await enqueue();
    work();
    await expect.poll(async () => (await job())?.status, { interval: 10 }).toBe("completed");
    expect(daysFromNow((await job())?.deleteAfter)).toBeCloseTo(30, 1);

    await db.collection("jobs").deleteMany();
    await enqueue({ retentionMs: 7 * DAY_MS });
    await expect.poll(async () => (await job())?.status, { interval: 10 }).toBe("completed");
    expect(daysFromNow((await job())?.deleteAfter)).toBeCloseTo(7, 1);
  });

  it("applies the retention to a job completed inside the handler's transaction", async () => {
    await queue.initialize();
    await enqueue({ retentionMs: 7 * DAY_MS });
    work(async (_job, { markAsCompleted }) => {
      await inTransaction(client, (session) => markAsCompleted(session));
    });

    await expect.poll(async () => (await job())?.status, { interval: 10 }).toBe("completed");
    expect(daysFromNow((await job())?.deleteAfter)).toBeCloseTo(7, 1);
  });

  it("never deletes a failed job, nor a completed one enqueued to be kept forever", async () => {
    await queue.initialize();
    await enqueue({ retentionMs: 0 });
    let smtpDown = true;
    work(() => {
      if (smtpDown) throw new Error("smtp down");
    });
    await expect.poll(async () => (await job())?.status, { interval: 10 }).toBe("failed");
    expect(await job()).not.toHaveProperty("deleteAfter");

    await db.collection("jobs").deleteMany();
    smtpDown = false;
    await enqueue({ retentionMs: Infinity });
    await expect.poll(async () => (await job())?.status, { interval: 10 }).toBe("completed");
    expect(await job()).not.toHaveProperty("deleteAfter");
  });

  it("frees the idempotency key of a job when the job is deleted", async () => {
    await queue.initialize();
    await enqueue({ idempotencyKey: "order-42", retentionMs: 0 });
    work();
    await expect.poll(() => db.collection("jobs").countDocuments(), { interval: 100, timeout: 20_000 }).toBe(0);
    await Promise.all(workers.map((worker) => worker.stop()));

    expect(await enqueue({ idempotencyKey: "order-42" })).toEqual(expect.objectContaining({ enqueued: 1, duplicates: 0 }));
  }, 30_000);

  it("gives the default retention to the jobs completed before retention existed", async () => {
    await db.collection<{ _id: string; version: number }>("queue_metadata").insertOne({ _id: "schema", version: 4 });
    await db.collection("jobs").insertMany([
      { queueName: "emails", name: "old", payload: {}, status: "completed", attempts: 1, startAfter: new Date() },
      { queueName: "emails", name: "old", payload: {}, status: "failed", attempts: 3, startAfter: new Date() },
    ]);

    await queue.initialize();

    const jobs = await db.collection<{ status: string; deleteAfter?: Date }>("jobs").find().toArray();
    expect(daysFromNow(jobs.find(({ status }) => status === "completed")?.deleteAfter)).toBeCloseTo(30, 1);
    expect(jobs.find(({ status }) => status === "failed")).not.toHaveProperty("deleteAfter");
  });

  it("refuses to enqueue a job with a negative retention", async () => {
    await expect(enqueue({ retentionMs: -1 })).rejects.toThrow(/retentionMs of -1/);
    await expect(enqueue({ retentionMs: Number.NaN })).rejects.toThrow(/retentionMs of NaN/);
  });

  function work(handler: Parameters<typeof queue.work>[1] = () => {}, maxAttempts = 1) {
    const worker = queue.work("emails", handler, { pollingIntervalMs: 10, maxAttempts, retryDelayMs: 10 });
    workers.push(worker);
    worker.start();
  }

  function enqueue(params: { idempotencyKey?: string; retentionMs?: number } = {}) {
    return inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 }, ...params }, { session }),
    );
  }

  function job() {
    return db.collection<{ status: string; deleteAfter?: Date }>("jobs").findOne();
  }

  function daysFromNow(deleteAfter: Date | undefined) {
    return ((deleteAfter?.getTime() ?? Number.NaN) - Date.now()) / DAY_MS;
  }
});
