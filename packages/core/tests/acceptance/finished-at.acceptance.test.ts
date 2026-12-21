import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("record when a job finishes", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];
  let enqueuedAt: Date;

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
    enqueuedAt = new Date();
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("records when a job is completed", async () => {
    const jobId = await enqueueJob();
    work(() => {});

    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("completed");
    await expectFinishedSinceEnqueued(jobId);
  });

  it("records when a job is completed in the transaction of its handler", async () => {
    const jobId = await enqueueJob();
    work((_job, { markAsCompleted }) => inTransaction(client, (session) => markAsCompleted(session)));

    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("completed");
    await expectFinishedSinceEnqueued(jobId);
  });

  it("records when a job fails for good, not when an attempt fails", async () => {
    const jobId = await enqueueJob();
    const secondAttempt = Promise.withResolvers<void>();
    let attempts = 0;
    work(async () => {
      attempts++;
      if (attempts === 2) await secondAttempt.promise;
      throw new Error("Provider is down");
    });

    await expect.poll(() => attempts, { interval: 10 }).toBe(2);
    expect(await finishedAtOf(jobId)).toBeUndefined();
    const startAfterOfLastAttempt = (await db.collection("jobs").findOne())?.["startAfter"];

    secondAttempt.resolve();

    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    await expectFinishedSinceEnqueued(jobId);
    expect((await db.collection("jobs").findOne())?.["startAfter"]).toEqual(startAfterOfLastAttempt);
  });

  it("records when a job left running by a dead worker is given up", async () => {
    const jobId = await enqueueJob();
    await db.collection("jobs").updateOne({}, { $set: { status: "running", attempts: 2, runningAt: new Date(Date.now() - 60_000) } });
    work(() => {}, { rescueAfterMs: 50 });

    await expect.poll(() => statusOf(jobId), { interval: 10 }).toBe("failed");
    await expectFinishedSinceEnqueued(jobId);
  });

  it("does not record it for a job left running by a dead worker that is run again", async () => {
    const jobId = await enqueueJob();
    await db.collection("jobs").updateOne({}, { $set: { status: "running", attempts: 1, runningAt: new Date(Date.now() - 60_000) } });
    const running = Promise.withResolvers<void>();
    const stuck = Promise.withResolvers<void>();
    work(
      async () => {
        running.resolve();
        await stuck.promise;
      },
      { rescueAfterMs: 50 },
    );

    await running.promise;
    expect(await finishedAtOf(jobId)).toBeUndefined();
    stuck.resolve();
  });

  async function enqueueJob() {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }),
    );
    return jobIds[0] ?? "";
  }

  function work(handler: Parameters<typeof queue.work>[1], options: Parameters<typeof queue.work>[2] = {}) {
    const worker = queue.work("emails", handler, { pollingIntervalMs: 10, maxAttempts: 2, retryDelayMs: 10, ...options });
    workers.push(worker);
    worker.start();
  }

  async function expectFinishedSinceEnqueued(jobId: string) {
    const finishedAt = (await finishedAtOf(jobId))?.getTime();
    expect(finishedAt).toBeGreaterThanOrEqual(enqueuedAt.getTime());
    expect(finishedAt).toBeLessThanOrEqual(Date.now());
  }

  async function statusOf(jobId: string) {
    return (await queue.getJobs([jobId]))[0]?.status;
  }

  async function finishedAtOf(jobId: string) {
    return (await queue.getJobs([jobId]))[0]?.finishedAt;
  }
});
