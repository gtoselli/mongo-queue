import { isDeepStrictEqual } from "node:util";
import type { MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { type JobState, type JobStatus, MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("follow a group of jobs", () => {
  let client: MongoClient;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];
  let rejected: number[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    queue = MongoQueue({ db: client.db(randomDbName()) });
    await queue.initialize();
    workers = [];
    rejected = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("counts the jobs of a group by status, leaving out the other groups and the jobs without one", async () => {
    await enqueue("emails", [1, 2, 3], "import-7");
    await enqueue("emails", [4], "import-8");
    await enqueue("emails", [5]);

    expect(await queue.countGroupJobs("import-7")).toEqual({ pending: 3, running: 0, completed: 0, failed: 0 });
  });

  it("counts a job as running while its handler runs", async () => {
    await enqueue("emails", [1, 2], "import-7");
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const worker = queue.work(
      "emails",
      async () => {
        started.resolve();
        await release.promise;
      },
      { pollingIntervalMs: 10 },
    );
    workers.push(worker);
    worker.start();
    await started.promise;

    const counts = await queue.countGroupJobs("import-7");
    release.resolve();

    expect(counts).toEqual({ pending: 1, running: 1, completed: 0, failed: 0 });
  });

  it("runs the other jobs of a group when one fails, and tells which one failed and why", async () => {
    rejected = [2];
    await enqueue("emails", [1, 2, 3], "import-7");
    await enqueue("emails", [2], "import-8");

    work("emails");

    await expect
      .poll(() => queue.countGroupJobs("import-7"), { interval: 10 })
      .toEqual({ pending: 0, running: 0, completed: 2, failed: 1 });
    expect(await jobsOf("import-7", "failed")).toEqual([
      expect.objectContaining({ payload: { orderNumber: 2 }, status: "failed", latestFailureReason: "Address rejected" }),
    ]);
  });

  it("returns all the jobs of a group when no status is asked for", async () => {
    rejected = [2];
    await enqueue("emails", [1, 2], "import-7");
    await enqueue("emails", [3], "import-8");
    work("emails");
    await expect.poll(() => queue.countGroupJobs("import-7"), { interval: 10 }).toMatchObject({ completed: 1, failed: 1 });

    const jobs = await jobsOf("import-7");

    expect(jobs).toHaveLength(2);
    expect(jobs).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ payload: { orderNumber: 1 }, status: "completed" }),
        expect.objectContaining({ payload: { orderNumber: 2 }, status: "failed" }),
      ]),
    );
  });

  it("counts a failed job as pending again once it is retried", async () => {
    rejected = [1];
    const { jobIds } = await enqueue("emails", [1], "import-7");
    const worker = work("emails");
    await expect.poll(() => queue.countGroupJobs("import-7"), { interval: 10 }).toMatchObject({ failed: 1 });
    await worker.stop();

    await queue.retryJob(jobIds[0] ?? "");

    expect(await queue.countGroupJobs("import-7")).toEqual({ pending: 1, running: 0, completed: 0, failed: 0 });
  });

  it("holds jobs of different queues, enqueued at different times", async () => {
    await enqueue("emails", [1], "import-7");
    await enqueue("invoices", [1, 2], "import-7");

    expect(await queue.countGroupJobs("import-7")).toMatchObject({ pending: 3 });
  });

  it("leaves a job skipped as a duplicate in the group it was first enqueued with", async () => {
    const job = { name: "sendOrderConfirmation", payload: {}, idempotencyKey: "order-42" };
    await inTransaction(client, (session) => queue.enqueue("emails", job, { session, groupId: "import-7" }));
    await inTransaction(client, (session) => queue.enqueue("emails", job, { session, groupId: "import-8" }));

    expect(await queue.countGroupJobs("import-7")).toMatchObject({ pending: 1 });
    expect(await queue.countGroupJobs("import-8")).toMatchObject({ pending: 0 });
  });

  it("has no jobs when the transaction that enqueued them aborts", async () => {
    const aborted = inTransaction(client, async (session) => {
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session, groupId: "import-7" });
      throw new Error("The import was not saved");
    });
    await expect(aborted).rejects.toThrow("The import was not saved");

    expect(await queue.countGroupJobs("import-7")).toEqual({ pending: 0, running: 0, completed: 0, failed: 0 });
    expect(await jobsOf("import-7")).toEqual([]);
  });

  function enqueue(queueName: string, orderNumbers: number[], groupId?: string) {
    const jobs = orderNumbers.map((orderNumber) => ({ name: "sendOrderConfirmation", payload: { orderNumber } }));
    return inTransaction(client, (session) => queue.enqueue(queueName, jobs, { session, ...(groupId && { groupId }) }));
  }

  function work(queueName: string) {
    const worker = queue.work(
      queueName,
      (job) => {
        if (rejected.some((orderNumber) => isDeepStrictEqual(job.payload, { orderNumber }))) throw new Error("Address rejected");
      },
      { pollingIntervalMs: 10, maxAttempts: 1 },
    );
    workers.push(worker);
    worker.start();
    return worker;
  }

  async function jobsOf(groupId: string, status?: JobStatus) {
    const jobs: JobState[] = [];
    for await (const job of queue.getGroupJobs(groupId, status && { status })) jobs.push(job);
    return jobs;
  }
});
