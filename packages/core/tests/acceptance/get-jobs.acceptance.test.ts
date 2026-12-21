import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("look up enqueued jobs", () => {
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

  it("returns the ids of the jobs it enqueued, which can be used to read them back", async () => {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        [
          { name: "sendOrderConfirmation", payload: { orderNumber: 1 } },
          { name: "sendInvoice", payload: { orderNumber: 1 } },
        ],
        { session },
      ),
    );

    expect(await queue.getJobs(jobIds)).toEqual([
      {
        id: jobIds[0],
        name: "sendOrderConfirmation",
        payload: { orderNumber: 1 },
        status: "pending",
        attempts: 0,
        enqueuedAt: expect.any(Date),
      },
      { id: jobIds[1], name: "sendInvoice", payload: { orderNumber: 1 }, status: "pending", attempts: 0, enqueuedAt: expect.any(Date) },
    ]);
  });

  it("does not return an id for a job skipped as a duplicate", async () => {
    const first = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session }),
    );
    const second = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session }),
    );

    expect(first.jobIds).toHaveLength(1);
    expect(second.jobIds).toEqual([]);
  });

  it("reports the status, the attempts and the latest failure reason of a job that has failed", async () => {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }),
    );
    const worker = queue.work(
      "emails",
      () => {
        throw new Error("smtp down");
      },
      { pollingIntervalMs: 10, maxAttempts: 2, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await queue.getJobs(jobIds))[0]?.status, { interval: 10 }).toBe("failed");
    expect(await queue.getJobs(jobIds)).toEqual([
      expect.objectContaining({ status: "failed", attempts: 2, latestFailureReason: "smtp down" }),
    ]);
  });

  it("returns nothing for ids that do not exist", async () => {
    expect(await queue.getJobs(["000000000000000000000000"])).toEqual([]);
  });
});
