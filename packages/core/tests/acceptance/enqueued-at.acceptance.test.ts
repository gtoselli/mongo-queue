import type { Db, MongoClient } from "mongodb";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("record when a job is enqueued", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;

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
  });

  it("records when a job is enqueued, whenever it is meant to start", async () => {
    const before = Date.now();

    const jobId = await enqueueJob({ startAfter: new Date("2030-01-01T00:00:00Z") });

    const enqueuedAt = (await enqueuedAtOf(jobId))?.getTime();
    expect(enqueuedAt).toBeGreaterThanOrEqual(before);
    expect(enqueuedAt).toBeLessThanOrEqual(Date.now());
  });

  it("keeps the time of the first enqueue when a job with the same idempotency key is enqueued again", async () => {
    const jobId = await enqueueJob({ idempotencyKey: "order-42" });
    const enqueuedAt = await enqueuedAtOf(jobId);
    expect(enqueuedAt).toBeInstanceOf(Date);

    await new Promise((resolve) => setTimeout(resolve, 5));
    await enqueueJob({ idempotencyKey: "order-42" });

    expect(await enqueuedAtOf(jobId)).toEqual(enqueuedAt);
  });

  async function enqueueJob(params: { startAfter?: Date; idempotencyKey?: string }) {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {}, ...params }, { session }),
    );
    return jobIds[0] ?? "";
  }

  async function enqueuedAtOf(jobId: string) {
    return (await queue.getJobs([jobId]))[0]?.enqueuedAt;
  }
});
