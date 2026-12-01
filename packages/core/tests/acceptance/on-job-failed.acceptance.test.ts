import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("notify that a job has failed", () => {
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

  it("calls onJobFailed once the job is failed, with the job and the reason, and never for intermediate failures", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    let attempts = 0;
    const failures: unknown[] = [];
    const notified = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      () => {
        attempts++;
        throw new Error(`smtp down ${attempts}`);
      },
      {
        pollingIntervalMs: 10,
        maxAttempts: 3,
        retryDelayMs: 10,
        onJobFailed: async (job, reason) => {
          const status = (await db.collection("jobs").findOne())?.["status"];
          failures.push({ name: job.name, payload: job.payload, reason, status });
          notified.resolve();
        },
      },
    );
    workers.push(worker);
    worker.start();

    await notified.promise;
    await worker.stop();
    expect(failures).toEqual([{ name: "sendOrderConfirmation", payload: { orderNumber: 42 }, reason: "smtp down 3", status: "failed" }]);
  });

  it("calls onJobFailed when the job times out on its last attempt", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    const reasons: string[] = [];
    const notified = Promise.withResolvers<void>();

    const worker = queue.work("emails", () => stuck.promise, {
      pollingIntervalMs: 10,
      maxDurationMs: 50,
      maxAttempts: 1,
      onJobFailed: (_job, reason) => {
        reasons.push(reason);
        notified.resolve();
      },
    });
    workers.push(worker);
    worker.start();

    await notified.promise;
    expect(reasons).toEqual([expect.stringContaining("maxDurationMs")]);
  });

  it("keeps the job failed and keeps working when onJobFailed throws", async () => {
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
    const invoiceFailureNotified = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      (job) => {
        if (job.name === "sendInvoice") throw new Error("invoice service down");
        confirmationSent.resolve();
      },
      {
        pollingIntervalMs: 10,
        maxAttempts: 1,
        onJobFailed: () => {
          invoiceFailureNotified.resolve();
          throw new Error("alerting service down");
        },
      },
    );
    workers.push(worker);
    worker.start();

    await Promise.all([confirmationSent.promise, invoiceFailureNotified.promise]);
    await worker.stop();
    expect(await db.collection("jobs").find().toArray()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ name: "sendInvoice", status: "failed", latestFailureReason: "invoice service down" }),
        expect.objectContaining({ name: "sendOrderConfirmation", status: "completed" }),
      ]),
    );
  });
});
