import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("enqueue a job with an idempotency key", () => {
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

  it("ignores a second enqueue with the same job name and key, without aborting the caller's transaction", async () => {
    const first = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { attempt: 1 }, idempotencyKey: "order-42" }, { session }),
    );

    const second = await inTransaction(client, async (session) => {
      await db.collection("orders").insertOne({ number: 42 }, { session });
      return queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { attempt: 2 }, idempotencyKey: "order-42" }, { session });
    });

    expect(first).toEqual(expect.objectContaining({ enqueued: 1, duplicates: 0 }));
    expect(second).toEqual(expect.objectContaining({ enqueued: 0, duplicates: 1 }));
    expect(await db.collection("orders").countDocuments()).toBe(1);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ payload: { attempt: 1 } })]);
  });

  it("keeps the key taken after the job has been completed", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session });
    });
    const handled = Promise.withResolvers<void>();
    const worker = queue.work("emails", () => handled.resolve(), { pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();
    await handled.promise;
    await worker.stop();

    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session });
    });

    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed" })]);
  });

  it("enqueues a single job when many transactions use the same key at once", async () => {
    const results = await Promise.all(
      Array.from({ length: 10 }, (_, i) =>
        inTransaction(client, async (session) => {
          await db.collection("orders").insertOne({ number: i }, { session });
          return queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session });
        }),
      ),
    );

    expect(results.filter((result) => result.enqueued === 1)).toHaveLength(1);
    expect(results.filter((result) => result.duplicates === 1)).toHaveLength(9);
    expect(await db.collection("orders").countDocuments()).toBe(10);
    expect(await db.collection("jobs").countDocuments()).toBe(1);
  });

  it("treats the same key as a different job under another job name or queue", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session });
      await queue.enqueue("emails", { name: "sendInvoice", payload: {}, idempotencyKey: "order-42" }, { session });
      await queue.enqueue("sms", { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" }, { session });
    });

    expect(await db.collection("jobs").countDocuments()).toBe(3);
  });

  it("does not deduplicate jobs enqueued without a key", async () => {
    const result = await inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        [
          { name: "sendOrderConfirmation", payload: {} },
          { name: "sendOrderConfirmation", payload: {} },
        ],
        { session },
      ),
    );

    expect(result).toEqual(expect.objectContaining({ enqueued: 2, duplicates: 0 }));
    expect(await db.collection("jobs").countDocuments()).toBe(2);
  });
});
