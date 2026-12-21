import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("look up the failed jobs of a queue", () => {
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

  it("returns only the jobs of that queue that ran out of attempts", async () => {
    const emails = await inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        [
          { name: "sendOrderConfirmation", payload: { orderNumber: 1 } },
          { name: "sendInvoice", payload: { orderNumber: 1 } },
        ],
        { session },
      ),
    );
    await inTransaction(client, (session) => queue.enqueue("payments", { name: "chargeCard", payload: {} }, { session }));
    for (const queueName of ["emails", "payments"]) {
      const worker = queue.work(
        queueName,
        (job) => {
          if (job.name !== "sendOrderConfirmation") throw new Error("Provider is down");
        },
        { pollingIntervalMs: 10, maxAttempts: 1 },
      );
      workers.push(worker);
      worker.start();
    }

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "failed" }), { interval: 10 }).toBe(2);
    const failedJobs = [];
    for await (const job of queue.getFailedJobs("emails")) failedJobs.push(job);
    expect(failedJobs).toEqual([
      {
        id: emails.jobIds[1],
        name: "sendInvoice",
        payload: { orderNumber: 1 },
        status: "failed",
        attempts: 1,
        latestFailureReason: "Provider is down",
        enqueuedAt: expect.any(Date),
        finishedAt: expect.any(Date),
      },
    ]);
  });
});
