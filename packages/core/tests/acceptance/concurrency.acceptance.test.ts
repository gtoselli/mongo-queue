import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("run several jobs of a batch at the same time", () => {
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

  it("runs as many jobs as concurrency at the same time, and no more", async () => {
    await enqueueOrders(6);
    const threeRunning = Promise.withResolvers<void>();
    let running = 0;
    let mostRunning = 0;
    const worker = queue.work(
      "emails",
      async () => {
        running++;
        mostRunning = Math.max(mostRunning, running);
        if (running === 3) threeRunning.resolve();
        await threeRunning.promise;
        running--;
      },
      { pollingIntervalMs: 10, batchSize: 6, concurrency: 3 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(6);
    expect(mostRunning).toBe(3);
  });

  it("retries only the job that failed, while the others of its batch complete", async () => {
    await enqueueOrders(5);
    let failures = 0;
    const worker = queue.work(
      "emails",
      (job) => {
        if (JSON.stringify(job.payload) === JSON.stringify({ orderNumber: 2 }) && failures++ === 0) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, retryDelayMs: 10, batchSize: 5, concurrency: 5 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(5);
    expect(await statusAndAttemptsByOrder()).toEqual([
      { status: "completed", attempts: 1 },
      { status: "completed", attempts: 1 },
      { status: "completed", attempts: 2 },
      { status: "completed", attempts: 1 },
      { status: "completed", attempts: 1 },
    ]);
  });

  it("lets the running jobs finish and gives back the ones it did not start when it is stopped", async () => {
    await enqueueOrders(6);
    const twoStarted = Promise.withResolvers<void>();
    const jobsCanFinish = Promise.withResolvers<void>();
    let started = 0;
    const worker = queue.work(
      "emails",
      async () => {
        if (++started === 2) twoStarted.resolve();
        await jobsCanFinish.promise;
      },
      { pollingIntervalMs: 10, batchSize: 6, concurrency: 2 },
    );
    worker.start();
    await twoStarted.promise;

    const stopped = worker.stop();
    jobsCanFinish.resolve();
    await stopped;

    expect(await statusAndAttemptsByOrder()).toEqual([
      { status: "completed", attempts: 1 },
      { status: "completed", attempts: 1 },
      ...Array.from({ length: 4 }, () => ({ status: "pending", attempts: 0 })),
    ]);
  });

  it("refuses a concurrency that is not a whole number of at least 1", () => {
    expect(() => queue.work("emails", () => {}, { concurrency: 0 })).toThrow("concurrency is 0: it must be a whole number, 1 or more");
    expect(() => queue.work("emails", () => {}, { concurrency: 1.5 })).toThrow("concurrency is 1.5: it must be a whole number, 1 or more");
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

  function statusAndAttemptsByOrder() {
    return db
      .collection("jobs")
      .find({}, { projection: { _id: 0, status: 1, attempts: 1 } })
      .sort({ "payload.orderNumber": 1 })
      .toArray();
  }
});
