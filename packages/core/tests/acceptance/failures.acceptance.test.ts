import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("keep the history of the failed attempts of a job", () => {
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
    await inTransaction(client, (session) => queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("records when each failed attempt started and failed, and why, and nothing for the attempt that completes", async () => {
    const reasons = ["Provider is down", "Provider is slow"];
    const worker = queue.work(
      "emails",
      () => {
        const reason = reasons.shift();
        if (reason) throw new Error(reason);
      },
      { pollingIntervalMs: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    const failures = await failuresOfTheJob();
    expect(failures).toEqual([
      { attempt: 1, startedAt: expect.any(Date), failedAt: expect.any(Date), reason: "Provider is down" },
      { attempt: 2, startedAt: expect.any(Date), failedAt: expect.any(Date), reason: "Provider is slow" },
    ]);
    const times = failures.flatMap((failure) => [failure.startedAt.getTime(), failure.failedAt.getTime()]);
    expect(times).toEqual(times.toSorted((a, b) => a - b));
  });

  it("records the attempt that fails for good", async () => {
    const worker = queue.work(
      "emails",
      () => {
        throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, maxAttempts: 1 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "failed" }), { interval: 10 }).toBe(1);
    expect(await failuresOfTheJob()).toEqual([
      { attempt: 1, startedAt: expect.any(Date), failedAt: expect.any(Date), reason: "Provider is down" },
    ]);
  });

  it("records the attempt of a job left running by a dead worker, after the failures it already had", async () => {
    const runningAt = new Date(Date.now() - 60_000);
    const earlier = {
      attempt: 1,
      startedAt: new Date(Date.now() - 120_000),
      failedAt: new Date(Date.now() - 119_000),
      reason: "Provider is down",
    };
    await db.collection("jobs").updateOne({}, { $set: { status: "running", attempts: 2, runningAt, failures: [earlier] } });
    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10, rescueAfterMs: 50 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    expect(await failuresOfTheJob()).toEqual([
      earlier,
      { attempt: 2, startedAt: runningAt, failedAt: expect.any(Date), reason: "Job was still running after rescueAfterMs of 50" },
    ]);
  });

  async function failuresOfTheJob() {
    const job = await db
      .collection<{ failures?: { attempt: number; startedAt: Date; failedAt: Date; reason: string }[] }>("jobs")
      .findOne();
    return job?.failures ?? [];
  }
});
