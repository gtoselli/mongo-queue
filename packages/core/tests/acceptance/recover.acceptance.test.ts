import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type JobHandler, MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("recover jobs stuck in running", () => {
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

  it("runs a job again when it has been running for longer than rescueAfterMs", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const firstAttemptStarted = Promise.withResolvers<void>();
    const recovered = Promise.withResolvers<void>();
    const handler: JobHandler = async () => {
      calls++;
      if (calls === 1) {
        firstAttemptStarted.resolve();
        await stuck.promise;
        return;
      }
      recovered.resolve();
    };

    const firstWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 50 });
    workers.push(firstWorker);
    firstWorker.start();
    await firstAttemptStarted.promise;
    const secondWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 50 });
    workers.push(secondWorker);
    secondWorker.start();

    await recovered.promise;
    await expect.poll(async () => (await db.collection("jobs").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(calls).toBe(2);
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ attempts: 2 })]);
  });

  it("marks a stuck job as failed instead of running it again once the attempts are exhausted", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    const firstAttemptStarted = Promise.withResolvers<void>();
    const handler: JobHandler = async () => {
      calls++;
      firstAttemptStarted.resolve();
      await stuck.promise;
    };

    const firstWorker = queue.work("shipping", handler, {
      pollingIntervalMs: 10,
      rescuerIntervalMs: 10,
      rescueAfterMs: 50,
      maxAttempts: 1,
    });
    workers.push(firstWorker);
    firstWorker.start();
    await firstAttemptStarted.promise;
    const secondWorker = queue.work("shipping", handler, {
      pollingIntervalMs: 10,
      rescuerIntervalMs: 10,
      rescueAfterMs: 50,
      maxAttempts: 1,
    });
    workers.push(secondWorker);
    secondWorker.start();

    await expect.poll(async () => (await db.collection("jobs").findOne())?.["status"], { interval: 10 }).toBe("failed");
    expect(calls).toBe(1);
  });

  it("leaves a running job alone while it is within rescueAfterMs", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let shipOrderCalls = 0;
    const shipOrderStarted = Promise.withResolvers<void>();
    const otherJobHandled = Promise.withResolvers<void>();
    const handler: JobHandler = async (job) => {
      if (job.name === "shipOrder") {
        shipOrderCalls++;
        shipOrderStarted.resolve();
        await stuck.promise;
        return;
      }
      otherJobHandled.resolve();
    };

    const firstWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 60_000 });
    workers.push(firstWorker);
    firstWorker.start();
    await shipOrderStarted.promise;
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "printLabel", payload: { orderNumber: 42 } }, { session });
    });
    const secondWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 60_000 });
    workers.push(secondWorker);
    secondWorker.start();

    await otherJobHandled.promise;
    expect(shipOrderCalls).toBe(1);
    expect(await db.collection("jobs").findOne({ name: "shipOrder" })).toEqual(expect.objectContaining({ status: "running", attempts: 1 }));
  });

  it("rejects markAsCompleted from an attempt that has been superseded by a recovery", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("shipping", { name: "shipOrder", payload: { orderNumber: 42 } }, { session });
    });
    let calls = 0;
    let supersededAttemptError: unknown;
    const firstAttemptStarted = Promise.withResolvers<void>();
    const recoveryStarted = Promise.withResolvers<void>();
    const firstAttemptFinished = Promise.withResolvers<void>();
    const handler: JobHandler = async (_job, { markAsCompleted }) => {
      calls++;
      const attempt = calls;
      if (attempt === 1) {
        firstAttemptStarted.resolve();
        await stuck.promise;
      } else {
        recoveryStarted.resolve();
        await firstAttemptFinished.promise;
      }
      try {
        await inTransaction(client, async (session) => {
          await db.collection("shipments").insertOne({ attempt }, { session });
          await markAsCompleted(session);
        });
      } catch (error) {
        supersededAttemptError = error;
      } finally {
        firstAttemptFinished.resolve();
      }
    };

    const firstWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 60_000 });
    workers.push(firstWorker);
    firstWorker.start();
    await firstAttemptStarted.promise;
    const secondWorker = queue.work("shipping", handler, { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 50 });
    workers.push(secondWorker);
    secondWorker.start();
    await recoveryStarted.promise;
    stuck.resolve();

    await expect.poll(async () => (await db.collection("jobs").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(supersededAttemptError).toBeInstanceOf(Error);
    expect(await db.collection("shipments").find().toArray()).toEqual([expect.objectContaining({ attempt: 2 })]);
  });
});
