import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type Logger, MongoQueue, SCHEMA_VERSION } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("log what the queue does", () => {
  let client: MongoClient;
  let db: Db;
  let logs: { level: string; message: string; context: object }[];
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
    logs = [];
    queue = MongoQueue({ db, logger: recordingLogger() });
    await queue.initialize();
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("logs each migration it applies, and none when the schema is up to date", async () => {
    expect(logs).toEqual(
      Array.from({ length: SCHEMA_VERSION }, (_, index) => ({
        level: "info",
        message: "migration.applied",
        context: { schemaName: "schema", version: index + 1 },
      })),
    );

    logs.length = 0;
    await queue.initialize();

    expect(logs).toEqual([]);
  });

  it("logs the life of a job that completes", async () => {
    logs.length = 0;
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }),
    );
    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    await worker.stop();

    const job = { queueName: "emails", jobId: jobIds[0], name: "sendOrderConfirmation", attempt: 1 };
    expect(logs).toEqual([
      { level: "debug", message: "jobs.enqueued", context: { queueName: "emails", enqueued: 1, duplicates: 0, jobIds } },
      { level: "info", message: "worker.started", context: { queueName: "emails" } },
      { level: "debug", message: "job.claimed", context: job },
      { level: "debug", message: "job.completed", context: job },
      { level: "info", message: "worker.stopped", context: { queueName: "emails" } },
    ]);
  });

  it("logs a failed attempt as a warning and the last one as an error", async () => {
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }),
    );
    const worker = queue.work(
      "emails",
      () => {
        throw new Error("Provider is down");
      },
      {
        pollingIntervalMs: 10,
        maxAttempts: 2,
        retryDelayMs: 10,
        onJobFailed: () => {
          throw new Error("Alerting is down");
        },
      },
    );
    workers.push(worker);
    worker.start();
    await expect.poll(() => logs.map((log) => log.message), { interval: 10 }).toContain("on_job_failed.threw");

    const job = { queueName: "emails", jobId: jobIds[0], name: "sendOrderConfirmation" };
    expect(logs.filter((log) => log.level === "warn" || log.level === "error")).toEqual([
      { level: "warn", message: "job.attempt_failed", context: { ...job, attempt: 1, reason: "Provider is down" } },
      { level: "error", message: "job.failed", context: { ...job, attempt: 2, reason: "Provider is down" } },
      { level: "error", message: "on_job_failed.threw", context: { ...job, attempt: 2, reason: "Alerting is down" } },
    ]);
  });

  it("logs how many stuck jobs it rescued", async () => {
    await inTransaction(client, (session) => queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
    await db.collection("jobs").updateOne({}, { $set: { status: "running", attempts: 1, runningAt: new Date(Date.now() - 60_000) } });
    const worker = queue.work("emails", () => {}, { pollingIntervalMs: 10, rescueAfterMs: 50 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);
    expect(logs).toContainEqual({ level: "warn", message: "jobs.rescued", context: { queueName: "emails", rescued: 1 } });
  });

  it("logs a batch once when it is claimed and once when it is completed, and each failed job on its own", async () => {
    logs.length = 0;
    const { jobIds } = await inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        ["first", "second", "third"].map((order) => ({ name: "sendOrderConfirmation", payload: { order } })),
        { session },
      ),
    );
    const [first, second, third] = jobIds;
    const worker = queue.workBatch("emails", () => ({ failed: [{ id: second ?? "", reason: "Address rejected" }] }), {
      pollingIntervalMs: 10,
      batchSize: 10,
      maxAttempts: 1,
    });
    workers.push(worker);
    worker.start();
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(2);
    await worker.stop();

    expect(logs.slice(2, -1)).toEqual([
      { level: "debug", message: "jobs.claimed", context: { queueName: "emails", claimed: 3, jobIds } },
      {
        level: "error",
        message: "job.failed",
        context: { queueName: "emails", jobId: second, name: "sendOrderConfirmation", attempt: 1, reason: "Address rejected" },
      },
      { level: "debug", message: "jobs.completed", context: { queueName: "emails", completed: 2, jobIds: [first, third] } },
    ]);
  });

  function recordingLogger(): Logger {
    return {
      debug: (message, context) => logs.push({ level: "debug", message, context }),
      info: (message, context) => logs.push({ level: "info", message, context }),
      warn: (message, context) => logs.push({ level: "warn", message, context }),
      error: (message, context) => logs.push({ level: "error", message, context }),
    };
  }
});
