import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { type ClientSession, type Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";

const MONGO_URI = process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true";

describe("work on enqueued jobs", () => {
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

  it("delivers an enqueued job to the handler and marks it as completed", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    const handled = Promise.withResolvers<unknown>();

    const worker = queue.work("emails", (job) => handled.resolve(job), { pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    expect(await handled.promise).toEqual(expect.objectContaining({ name: "sendOrderConfirmation", payload: { orderNumber: 42 } }));
    await worker.stop();
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed" })]);
  });

  it("never delivers a job enqueued in an aborted transaction", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 1 } }, { session });
      throw new Error("order rejected");
    }).catch(() => {});
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 2 } }, { session });
    });
    const payloads: unknown[] = [];
    const handled = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      (job) => {
        payloads.push(job.payload);
        handled.resolve();
      },
      { pollingIntervalMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await handled.promise;
    await worker.stop();
    expect(payloads).toEqual([{ orderNumber: 2 }]);
  });

  it("delivers each job to only one of the workers on the same queue", async () => {
    const jobCount = 20;
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        Array.from({ length: jobCount }, (_, i) => ({ name: "sendOrderConfirmation", payload: { orderNumber: i } })),
        { session },
      );
    });
    const payloads: unknown[] = [];
    const allHandled = Promise.withResolvers<void>();

    for (let i = 0; i < 2; i++) {
      const worker = queue.work(
        "emails",
        async (job) => {
          await sleep(5);
          payloads.push(job.payload);
          if (payloads.length === jobCount) allHandled.resolve();
        },
        { pollingIntervalMs: 10 },
      );
      workers.push(worker);
      worker.start();
    }

    await allHandled.promise;
    await Promise.all(workers.map((worker) => worker.stop()));
    expect(payloads).toHaveLength(jobCount);
    expect(payloads).toEqual(expect.arrayContaining(Array.from({ length: jobCount }, (_, i) => ({ orderNumber: i }))));
    expect(await db.collection("jobs").countDocuments({ status: "completed" })).toBe(jobCount);
  });
});

function randomDbName() {
  return `test_${randomUUID().slice(0, 8)}`;
}

function inTransaction<T>(client: MongoClient, fn: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => fn(session)));
}
