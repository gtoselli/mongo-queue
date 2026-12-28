import { type Db, type MongoClient, ObjectId } from "mongodb";
import { MongoQueue } from "@mongo-queue/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("look at the jobs of a queue", () => {
  let client: MongoClient;
  let db: Db;
  let configPath: string;
  let jobIds: string[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    configPath = randomConfigPath();
    db = client.db(randomDbName());
    await runCli(configPath, "context", "add", "acme-prod", "--uri", MONGO_URI, "--db", db.databaseName);
    const queue = MongoQueue({ db });
    await queue.initialize();
    const enqueued = await inTransaction(client, (session) =>
      queue.enqueue(
        "emails",
        [1, 2, 3].map((orderNumber) => ({
          name: "sendOrderConfirmation",
          payload: { orderNumber },
          startAfter: new Date("2026-03-01T09:00:00Z"),
        })),
        { session },
      ),
    );
    jobIds = enqueued.jobIds;
  });

  it("lists the failed jobs of a queue, the newest first, with the reason of the failure", async () => {
    await failed(0, "Provider is down");
    await failed(2, "Address rejected");

    const list = await runCli(configPath, "jobs", "list", "--queue", "emails");

    expect(list).toEqual({
      exitCode: 0,
      stderr: "",
      stdout: [
        "ID                        NAME                   ATTEMPTS  FINISHED AT           REASON",
        `${jobIds[2]}  sendOrderConfirmation         3  2026-03-01T09:05:02Z  Address rejected`,
        `${jobIds[0]}  sendOrderConfirmation         3  2026-03-01T09:05:02Z  Provider is down`,
        "",
      ].join("\n"),
    });
  });

  it("lists the jobs in another status with --status, and only as many as --limit", async () => {
    await failed(0, "Provider is down");

    const pending = await runCli(configPath, "jobs", "list", "--queue", "emails", "--status", "pending", "--limit", "1");

    expect(pending.stdout).toBe(
      [
        "ID                        NAME                   ATTEMPTS  START AFTER           REASON",
        `${jobIds[2]}  sendOrderConfirmation         0  2026-03-01T09:00:00Z`,
        "",
      ].join("\n"),
    );
  });

  it("cuts a long reason so that each job stays on one line", async () => {
    await failed(0, `The provider answered 503\n${"x".repeat(200)}`);

    const { stdout } = await runCli(configPath, "jobs", "list", "--queue", "emails");

    expect(stdout.split("\n")[1]).toMatch(/ {2}The provider answered 503 x{53}…$/);
  });

  it("says so when the queue has no jobs in that status", async () => {
    const { stdout } = await runCli(configPath, "jobs", "list", "--queue", "emails");

    expect(stdout).toBe("No failed jobs in queue emails\n");
  });

  it("shows a job with its payload and its life as a log: each attempt, how long it waited and ran, and why it failed", async () => {
    const id = await insertJob({
      status: "completed",
      attempts: 3,
      idempotencyKey: "order-42",
      enqueuedAt: at("09:00:00.400"),
      startAfter: at("09:00:03.500"),
      runningAt: at("09:01:10.100"),
      finishedAt: at("09:01:10.800"),
      failures: [
        { attempt: 1, startedAt: at("09:00:00.412"), failedAt: at("09:00:02.412"), reason: "Provider is down" },
        { attempt: 2, startedAt: at("09:00:03.500"), failedAt: at("09:00:05.100"), reason: "Provider is slow" },
      ],
    });

    const shown = await runCli(configPath, "jobs", "show", id);

    expect(shown.stdout).toBe(
      [
        `ID:               ${id}`,
        "Queue:            emails",
        "Name:             sendOrderConfirmation",
        "Status:           completed",
        "Attempts:         3",
        "Idempotency key:  order-42",
        "",
        "Payload:",
        "{",
        '  "orderNumber": 42',
        "}",
        "",
        "Lifecycle:",
        "2026-03-01T09:00:00.400Z  enqueued",
        "2026-03-01T09:00:00.412Z  attempt 1 started    waited 12ms",
        "2026-03-01T09:00:02.412Z  attempt 1 failed     ran 2.0s      Provider is down",
        "2026-03-01T09:00:03.500Z  attempt 2 started    waited 1.1s",
        "2026-03-01T09:00:05.100Z  attempt 2 failed     ran 1.6s      Provider is slow",
        "2026-03-01T09:01:10.100Z  attempt 3 started    waited 1m 5s",
        "2026-03-01T09:01:10.800Z  attempt 3 completed  ran 700ms",
        "",
        "Finished 1m 10s after it was enqueued",
        "",
      ].join("\n"),
    );
  });

  it("shows the attempt in progress of a running job, and when the next one is due for a job waiting to be retried, taking the time of the enqueue from the id of a job that has none", async () => {
    const running = await insertJob({ status: "running", attempts: 1, startAfter: at("09:00:00.000"), runningAt: at("09:00:00.412") });
    expect(lifecycleOf((await runCli(configPath, "jobs", "show", running)).stdout)).toEqual([
      "2026-03-01T09:00:00Z      enqueued",
      "2026-03-01T09:00:00.412Z  attempt 1 started  waited 412ms",
    ]);
    const waiting = await insertJob({
      status: "pending",
      attempts: 1,
      startAfter: at("09:00:03.412"),
      runningAt: at("09:00:00.412"),
      failures: [{ attempt: 1, startedAt: at("09:00:00.412"), failedAt: at("09:00:02.412"), reason: "Provider is down" }],
    });

    expect(lifecycleOf((await runCli(configPath, "jobs", "show", waiting)).stdout)).toEqual([
      "2026-03-01T09:00:00Z      enqueued",
      "2026-03-01T09:00:00.412Z  attempt 1 started  waited 412ms",
      "2026-03-01T09:00:02.412Z  attempt 1 failed   ran 2.0s      Provider is down",
      "2026-03-01T09:00:03.412Z  attempt 2 due",
    ]);
  });

  it("shows when a job was retried by hand, and counts from there how long the next attempt waited", async () => {
    const failures = [{ attempt: 1, startedAt: at("09:00:00.412"), failedAt: at("09:00:02.412"), reason: "Provider is down" }];
    const retried = await insertJob({
      status: "completed",
      attempts: 2,
      enqueuedAt: at("09:00:00.400"),
      startAfter: at("11:10:02.412"),
      runningAt: at("11:10:02.424"),
      finishedAt: at("11:10:03.124"),
      failures,
      manualRetries: [at("11:10:02.412")],
    });
    expect(lifecycleOf((await runCli(configPath, "jobs", "show", retried)).stdout)).toEqual([
      "2026-03-01T09:00:00.400Z  enqueued",
      "2026-03-01T09:00:00.412Z  attempt 1 started    waited 12ms",
      "2026-03-01T09:00:02.412Z  attempt 1 failed     ran 2.0s      Provider is down",
      "2026-03-01T11:10:02.412Z  retried by hand      after 2h 10m",
      "2026-03-01T11:10:02.424Z  attempt 2 started    waited 12ms",
      "2026-03-01T11:10:03.124Z  attempt 2 completed  ran 700ms",
    ]);
    const waiting = await insertJob({
      status: "pending",
      attempts: 1,
      enqueuedAt: at("09:00:00.400"),
      startAfter: at("11:10:02.412"),
      runningAt: at("09:00:00.412"),
      failures,
      manualRetries: [at("11:10:02.412")],
    });

    expect(lifecycleOf((await runCli(configPath, "jobs", "show", waiting)).stdout).slice(3)).toEqual([
      "2026-03-01T11:10:02.412Z  retried by hand    after 2h 10m",
      "2026-03-01T11:10:02.412Z  attempt 2 due",
    ]);
  });

  it("shows the life of a job that a real worker retried and then gave up on", async () => {
    const queue = MongoQueue({ db });
    const worker = queue.work(
      "emails",
      () => {
        throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, maxAttempts: 2, retryDelayMs: 10 },
    );
    worker.start();
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "failed" }), { interval: 10 }).toBe(3);
    await worker.stop();

    const { stdout } = await runCli(configPath, "jobs", "show", jobIds[0] ?? "");

    const time = String.raw`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z`;
    const lines = lifecycleOf(stdout);
    expect(lines).toHaveLength(5);
    expect(lines[0]).toMatch(new RegExp(`^${time}  enqueued$`));
    expect(lines[1]).toMatch(new RegExp(`^${time}  attempt 1 started  waited .+$`));
    expect(lines[2]).toMatch(new RegExp(`^${time}  attempt 1 failed   ran \\S+ +Provider is down$`));
    expect(lines[3]).toMatch(new RegExp(`^${time}  attempt 2 started  waited .+$`));
    expect(lines[4]).toMatch(new RegExp(`^${time}  attempt 2 failed   ran \\S+ +Provider is down$`));
    expect(stdout).toMatch(/\nFinished \S+( \S+)? after it was enqueued\n$/);
  });

  it("refuses a list without a queue, a status or a limit it does not know, and a job that does not exist", async () => {
    expect((await runCli(configPath, "jobs", "list")).stderr).toBe(
      "Usage: mongo-queue jobs list --queue <queue> [--status pending|running|completed|failed] [--limit <number>], or mongo-queue jobs list --group <group> [--status pending|running|completed|failed] [--limit <number>]\n",
    );
    expect((await runCli(configPath, "jobs", "list", "--queue", "emails", "--status", "broken")).stderr).toBe(
      "There is no status named broken: use pending, running, completed or failed\n",
    );
    expect((await runCli(configPath, "jobs", "list", "--queue", "emails", "--limit", "many")).stderr).toBe(
      "The limit is many: it must be a whole number, 1 or more\n",
    );
    expect((await runCli(configPath, "jobs", "show", "42")).stderr).toBe("42 is not the id of a job\n");
    expect(await runCli(configPath, "jobs", "show", "6b2900cb5c5cfb62a5e20c89")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There is no job with id 6b2900cb5c5cfb62a5e20c89 in context acme-prod\n",
    });
  });

  async function failed(index: number, reason: string) {
    await db
      .collection("jobs")
      .updateOne(
        { "payload.orderNumber": index + 1 },
        { $set: { status: "failed", attempts: 3, finishedAt: new Date("2026-03-01T09:05:02Z"), latestFailureReason: reason } },
      );
  }

  async function insertJob(fields: Record<string, unknown>) {
    const _id = ObjectId.createFromTime(at("09:00:00.000").getTime() / 1000);
    await db.collection("jobs").deleteOne({ _id });
    await db
      .collection("jobs")
      .insertOne({ _id, queueName: "emails", name: "sendOrderConfirmation", payload: { orderNumber: 42 }, ...fields });
    return _id.toHexString();
  }
});

function at(time: string) {
  return new Date(`2026-03-01T${time}Z`);
}

function lifecycleOf(stdout: string) {
  const lines = stdout.split("\n");
  return lines.slice(lines.indexOf("Lifecycle:") + 1).filter((line) => /^\d{4}-/.test(line));
}
