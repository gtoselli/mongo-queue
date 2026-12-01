import { randomUUID } from "node:crypto";
import { type ClientSession, type Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";

const MONGO_URI = process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true";

describe("retry failing jobs", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    client = await MongoClient.connect(MONGO_URI, { serverSelectionTimeoutMS: 2000 });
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

  it("runs the handler again after a failure and completes the job when it succeeds", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const succeeded = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      () => {
        calls++;
        if (calls === 1) throw new Error("smtp down");
        succeeded.resolve();
      },
      { pollingIntervalMs: 10, maxAttempts: 3, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await succeeded.promise;
    await worker.stop();
    expect(calls).toBe(2);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed", attempts: 2 })]);
  });

  it("marks the job as failed with the latest failure reason once the attempts are exhausted", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const lastAttempt = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      () => {
        calls++;
        if (calls === 3) lastAttempt.resolve();
        throw new Error(`smtp down ${calls}`);
      },
      { pollingIntervalMs: 10, maxAttempts: 3, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await lastAttempt.promise;
    await worker.stop();
    expect(calls).toBe(3);
    expect(await db.collection("jobs").find().toArray()).toEqual([
      expect.objectContaining({ status: "failed", attempts: 3, latestFailureReason: "smtp down 3" }),
    ]);
  });

  it("keeps processing other jobs after one has failed", async () => {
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
    const invoiceFailed = Promise.withResolvers<void>();
    const confirmationSent = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      (job) => {
        if (job.name === "sendInvoice") {
          invoiceFailed.resolve();
          throw new Error("invoice service down");
        }
        confirmationSent.resolve();
      },
      { pollingIntervalMs: 10, maxAttempts: 1 },
    );
    workers.push(worker);
    worker.start();

    await Promise.all([invoiceFailed.promise, confirmationSent.promise]);
    await worker.stop();
    expect(await db.collection("jobs").find().toArray()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ name: "sendInvoice", status: "failed" }),
        expect.objectContaining({ name: "sendOrderConfirmation", status: "completed" }),
      ]),
    );
  });
});

function randomDbName() {
  return `test_${randomUUID().slice(0, 8)}`;
}

function inTransaction<T>(client: MongoClient, fn: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => fn(session)));
}
