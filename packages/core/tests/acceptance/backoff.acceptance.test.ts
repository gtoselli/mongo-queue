import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("back off between the attempts of a failing job", () => {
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
    { behaviour: "doubles the delay after each failed attempt by default", options: {}, expected: [40, 80] },
    {
      behaviour: "multiplies the delay by backoffMultiplier after each failed attempt",
      options: { backoffMultiplier: 3 },
      expected: [40, 120],
    },
    { behaviour: "keeps a fixed delay when backoffMultiplier is 1", options: { backoffMultiplier: 1 }, expected: [40, 40] },
  ])("$behaviour", async ({ options, expected }) => {
    await inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });
    const delays: number[] = [];
    let previousFailureAt = 0;
    const lastAttempt = Promise.withResolvers<void>();

    const worker = queue.work(
      "emails",
      async () => {
        const job = await db.collection<{ startAfter: Date }>("jobs").findOne();
        if (previousFailureAt > 0 && job) delays.push(job.startAfter.getTime() - previousFailureAt);
        if (delays.length === 2) lastAttempt.resolve();
        previousFailureAt = Date.now();
        throw new Error("smtp down");
      },
      { pollingIntervalMs: 10, retryDelayMs: 40, maxAttempts: 3, ...options },
    );
    workers.push(worker);
    worker.start();

    await lastAttempt.promise;
    await worker.stop();
    expect(delays).toEqual(expected.map((delay) => expect.closeTo(delay, -1.3)));
  });
});
