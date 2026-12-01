import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("deliver jobs in order", () => {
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

  it.each([
    { schema: "with the indexes created by initialize", initialize: true },
    { schema: "without indexes", initialize: false },
  ])("delivers jobs enqueued together in the order they were given, $schema", async ({ initialize }) => {
    if (initialize) await queue.initialize();
    const jobCount = 30;
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        Array.from({ length: jobCount }, (_, i) => ({ name: "sendOrderConfirmation", payload: { orderNumber: i } })),
        { session },
      );
    });
    const delivered: unknown[] = [];
    const allDelivered = Promise.withResolvers<void>();

    const worker = queue.work("emails", (job) => {
      delivered.push(job.payload);
      if (delivered.length === jobCount) allDelivered.resolve();
    });
    workers.push(worker);
    worker.start();

    await allDelivered.promise;
    expect(delivered).toEqual(Array.from({ length: jobCount }, (_, i) => ({ orderNumber: i })));
  });

  it.each([
    { schema: "with the indexes created by initialize", initialize: true },
    { schema: "without indexes", initialize: false },
  ])("delivers first the job that has been due for longer, $schema", async ({ initialize }) => {
    if (initialize) await queue.initialize();
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "dueOneSecondAgo", payload: {}, startAfter: new Date(Date.now() - 1000) }, { session });
      await queue.enqueue("emails", { name: "dueThreeSecondsAgo", payload: {}, startAfter: new Date(Date.now() - 3000) }, { session });
      await queue.enqueue("emails", { name: "dueTwoSecondsAgo", payload: {}, startAfter: new Date(Date.now() - 2000) }, { session });
    });
    const delivered: string[] = [];
    const allDelivered = Promise.withResolvers<void>();

    const worker = queue.work("emails", (job) => {
      delivered.push(job.name);
      if (delivered.length === 3) allDelivered.resolve();
    });
    workers.push(worker);
    worker.start();

    await allDelivered.promise;
    expect(delivered).toEqual(["dueThreeSecondsAgo", "dueTwoSecondsAgo", "dueOneSecondAgo"]);
  });
});
