import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("complete a job inside the handler's transaction", () => {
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

  it("completes the job only when the handler's transaction commits", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let statusBeforeCommit: unknown;
    const handled = Promise.withResolvers<void>();

    const worker = queue.work(
      "shipping",
      async (_job, { markAsCompleted }) => {
        await inTransaction(client, async (session) => {
          await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
          await markAsCompleted(session);
          statusBeforeCommit = (await db.collection("jobs").findOne())?.["status"];
        });
        handled.resolve();
      },
      { pollingIntervalMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await handled.promise;
    await worker.stop();
    expect(statusBeforeCommit).toBe("running");
    expect(await db.collection("shipments").countDocuments()).toBe(1);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed" })]);
  });

  it("applies the handler's writes exactly once when a first attempt aborts its transaction", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const handled = Promise.withResolvers<void>();

    const worker = queue.work(
      "shipping",
      async (_job, { markAsCompleted }) => {
        calls++;
        await inTransaction(client, async (session) => {
          await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
          await markAsCompleted(session);
          if (calls === 1) throw new Error("carrier unavailable");
        });
        handled.resolve();
      },
      { pollingIntervalMs: 10, maxAttempts: 3, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await handled.promise;
    await worker.stop();
    expect(calls).toBe(2);
    expect(await db.collection("shipments").countDocuments()).toBe(1);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed", attempts: 2 })]);
  });

  it("keeps the job completed when the handler fails after its transaction has committed", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const committed = Promise.withResolvers<void>();

    const worker = queue.work(
      "shipping",
      async (_job, { markAsCompleted }) => {
        calls++;
        await inTransaction(client, async (session) => {
          await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
          await markAsCompleted(session);
        });
        committed.resolve();
        throw new Error("metrics service down");
      },
      { pollingIntervalMs: 10, maxAttempts: 3, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await committed.promise;
    await worker.stop();
    expect(calls).toBe(1);
    expect(await db.collection("shipments").countDocuments()).toBe(1);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed", attempts: 1 })]);
  });
});
