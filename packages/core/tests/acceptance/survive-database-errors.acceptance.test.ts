import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type Logger, MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("keep working when the database refuses an operation", () => {
  let client: MongoClient;
  let db: Db;
  let errors: { message: string; context: object }[];
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    errors = [];
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("logs the error and runs the job once the database accepts the operation again", async () => {
    const queue = MongoQueue({ db, logger: errorRecordingLogger() });
    await queue.initialize();
    await inTransaction(client, (session) => queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
    await refuseRunningJobs(true);

    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect
      .poll(() => errors[0], { interval: 10 })
      .toEqual({
        message: "worker.errored",
        context: { queueName: "emails", reason: expect.stringContaining("Document failed validation") },
      });
    expect(await db.collection("jobs").countDocuments({ status: "pending" })).toBe(1);

    await refuseRunningJobs(false);

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
  });

  function errorRecordingLogger(): Logger {
    return {
      debug: () => {},
      info: () => {},
      warn: () => {},
      error: (message, context) => void errors.push({ message, context }),
    };
  }

  async function refuseRunningJobs(refuse: boolean) {
    await db.command({ collMod: "jobs", validator: refuse ? { status: { $ne: "running" } } : {} });
  }
});
