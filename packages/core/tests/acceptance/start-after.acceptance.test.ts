import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("enqueue a job to start after a given time", () => {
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

  it("delivers the job only once its startAfter time has passed", async () => {
    const startAfter = new Date(Date.now() + 150);
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        [
          { name: "sendReminder", payload: { orderNumber: 42 }, startAfter },
          { name: "sendOrderConfirmation", payload: { orderNumber: 42 } },
        ],
        { session },
      );
    });
    const handledAt = new Map<string, number>();
    const bothHandled = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      (job) => {
        handledAt.set(job.name, Date.now());
        if (handledAt.size === 2) bothHandled.resolve();
      },
      { pollingIntervalMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await bothHandled.promise;
    expect([...handledAt.keys()]).toEqual(["sendOrderConfirmation", "sendReminder"]);
    expect(handledAt.get("sendReminder")).toBeGreaterThanOrEqual(startAfter.getTime());
  });

  it("delivers right away a job whose startAfter time is already in the past", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        { name: "sendReminder", payload: { orderNumber: 42 }, startAfter: new Date(Date.now() - 60_000) },
        { session },
      );
    });
    const handled = Promise.withResolvers<void>();

    const worker = queue.work("emails", () => handled.resolve(), { pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await handled.promise;
    await worker.stop();
    expect(await db.collection("jobs").find().toArray()).toEqual([expect.objectContaining({ status: "completed" })]);
  });
});
