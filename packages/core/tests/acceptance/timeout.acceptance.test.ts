import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("time out a job that runs for too long", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];
  let stuck: PromiseWithResolvers<void>;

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
    stuck = Promise.withResolvers<void>();
  });

  afterEach(async () => {
    stuck.resolve();
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("aborts the handler's signal after maxDurationMs and retries the job as a failed attempt", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    let abortedOnFirstCall = false;
    const succeeded = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      async (_job, { signal }) => {
        calls++;
        if (calls > 1) return succeeded.resolve();
        await new Promise((resolve) => signal.addEventListener("abort", resolve));
        abortedOnFirstCall = signal.aborted;
        throw new Error("request aborted");
      },
      { pollingIntervalMs: 10, maxDurationMs: 50, maxAttempts: 3, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await succeeded.promise;
    await worker.stop();
    expect(abortedOnFirstCall).toBe(true);
    expect(await db.collection("jobs").find().toArray()).toEqual([
      expect.objectContaining({ status: "completed", attempts: 2, latestFailureReason: expect.stringContaining("maxDurationMs") }),
    ]);
  });

  it("marks the job as failed when it times out on its last attempt", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });

    const worker = queue.work("emails", () => stuck.promise, { pollingIntervalMs: 10, maxDurationMs: 50, maxAttempts: 1 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("jobs").findOne())?.["status"], { interval: 10 }).toBe("failed");
    expect(await db.collection("jobs").find().toArray()).toEqual([
      expect.objectContaining({ attempts: 1, latestFailureReason: expect.stringContaining("maxDurationMs") }),
    ]);
  });

  it("keeps processing other jobs while a timed out handler that ignores the signal is still running", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        [
          { name: "sendInvoice", payload: { orderNumber: 1 } },
          { name: "sendOrderConfirmation", payload: { orderNumber: 1 } },
        ],
        { session },
      );
    });
    const confirmationSent = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      async (job) => {
        if (job.name === "sendInvoice") await stuck.promise;
        else confirmationSent.resolve();
      },
      { pollingIntervalMs: 10, maxDurationMs: 50, maxAttempts: 1 },
    );
    workers.push(worker);
    worker.start();

    await confirmationSent.promise;
    await expect
      .poll(async () => (await db.collection("jobs").findOne({ name: "sendInvoice" }))?.["status"], { interval: 10 })
      .toBe("failed");
    await expect
      .poll(async () => (await db.collection("jobs").findOne({ name: "sendOrderConfirmation" }))?.["status"], { interval: 10 })
      .toBe("completed");
  });

  it("ignores the result of a handler that finishes after it has timed out", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    const lateHandlerFinished = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      async () => {
        await stuck.promise;
        lateHandlerFinished.resolve();
      },
      { pollingIntervalMs: 10, maxDurationMs: 50, maxAttempts: 1 },
    );
    workers.push(worker);
    worker.start();
    await expect.poll(async () => (await db.collection("jobs").findOne())?.["status"], { interval: 10 }).toBe("failed");

    stuck.resolve();
    await lateHandlerFinished.promise;
    await worker.stop();
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "failed" })]);
  });
});
