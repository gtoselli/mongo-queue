import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type Logger, MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("claim and complete jobs in batches", () => {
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

  it("passes the jobs to the handler one at a time, in order, and completes them all", async () => {
    await enqueueOrders(25);
    const handled: unknown[] = [];
    const worker = queue.work("emails", (job) => void handled.push(job.payload), { pollingIntervalMs: 10, batchSize: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(25);
    expect(handled).toEqual(Array.from({ length: 25 }, (_, orderNumber) => ({ orderNumber })));
    expect(await db.collection("jobs").distinct("attempts")).toEqual([1]);
  });

  it("retries only the job that failed, not the rest of its batch", async () => {
    await enqueueOrders(5);
    const calls: unknown[] = [];
    const worker = queue.work(
      "emails",
      (job) => {
        calls.push(job.payload);
        if (calls.length === 3) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, retryDelayMs: 10, batchSize: 5 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(5);
    expect(await attemptsByOrder()).toEqual([1, 1, 2, 1, 1]);
    expect(calls).toHaveLength(6);
  });

  it("gives back the jobs of a batch it did not start when it is stopped", async () => {
    await enqueueOrders(5);
    const firstJobStarted = Promise.withResolvers<void>();
    const firstJobCanFinish = Promise.withResolvers<void>();
    const worker = queue.work(
      "emails",
      async () => {
        firstJobStarted.resolve();
        await firstJobCanFinish.promise;
      },
      { pollingIntervalMs: 10, batchSize: 5 },
    );
    worker.start();
    await firstJobStarted.promise;

    const stopped = worker.stop();
    firstJobCanFinish.resolve();
    await stopped;

    expect(
      await db
        .collection("jobs")
        .find({}, { projection: { _id: 0, status: 1, attempts: 1 } })
        .sort({ _id: 1 })
        .toArray(),
    ).toEqual([{ status: "completed", attempts: 1 }, ...Array.from({ length: 4 }, () => ({ status: "pending", attempts: 0 }))]);
  });

  it("never runs a job twice when several workers claim batches from the same queue", async () => {
    await enqueueOrders(300);
    const calls = new Map<string, number>();
    for (let index = 0; index < 4; index++) {
      const worker = queue.work("emails", (job) => void calls.set(job.id, (calls.get(job.id) ?? 0) + 1), {
        pollingIntervalMs: 10,
        batchSize: 20,
      });
      workers.push(worker);
      worker.start();
    }

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(300);
    expect(calls.size).toBe(300);
    expect(new Set(calls.values())).toEqual(new Set([1]));
  });

  it("logs a job as completed only once its completion is saved", async () => {
    const statusesWhenLogged: Promise<unknown>[] = [];
    const logger: Logger = {
      debug: (message, context) => {
        if (message !== "job.completed") return;
        statusesWhenLogged.push(db.collection("jobs").countDocuments({ status: "completed", name: context.name }));
      },
      info: () => {},
      warn: () => {},
      error: () => {},
    };
    const logged = MongoQueue({ db, logger });
    await enqueueOrders(5);
    const worker = logged.work("emails", () => {}, { pollingIntervalMs: 10, batchSize: 5 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => statusesWhenLogged.length, { interval: 10 }).toBe(5);
    expect(await Promise.all(statusesWhenLogged)).toEqual([5, 5, 5, 5, 5]);
  });

  it("refuses a batchSize that is not a whole number of at least 1", () => {
    expect(() => queue.work("emails", () => {}, { batchSize: 0 })).toThrow("batchSize is 0: it must be a whole number, 1 or more");
    expect(() => queue.work("emails", () => {}, { batchSize: 2.5 })).toThrow("batchSize is 2.5: it must be a whole number, 1 or more");
  });

  it("leaves a job that waits in a batch alone for as long as the whole batch can take", async () => {
    await enqueueOrders(2);
    await waitingInABatchSince(6 * 60_000);
    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10, rescuerIntervalMs: 10, batchSize: 10, maxDurationMs: 60_000 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    expect(await db.collection("jobs").countDocuments({ status: "running", "payload.orderNumber": 0 })).toBe(1);

    await waitingInABatchSince(11 * 60_000);

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(2);
  });

  it("refuses a rescueAfterMs shorter than the time a whole batch can take", () => {
    const options = { batchSize: 10, maxDurationMs: 60_000, rescueAfterMs: 300_000 };

    expect(() => queue.work("emails", () => {}, options)).toThrow(
      "rescueAfterMs is 300000: it must be at least 600000, the time a batch can take with batchSize 10, concurrency 1 and maxDurationMs 60000",
    );
    expect(() => queue.work("emails", () => {}, { ...options, concurrency: 2 })).not.toThrow();
    expect(() => queue.workBatch("emails", () => {}, options)).not.toThrow();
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

  async function waitingInABatchSince(milliseconds: number) {
    await db
      .collection("jobs")
      .updateOne(
        { "payload.orderNumber": 0 },
        { $set: { status: "running", attempts: 1, runningAt: new Date(Date.now() - milliseconds) } },
      );
  }

  async function attemptsByOrder() {
    const jobs = await db.collection("jobs").find().sort({ "payload.orderNumber": 1 }).toArray();
    return jobs.map((job): unknown => job["attempts"]);
  }
});
