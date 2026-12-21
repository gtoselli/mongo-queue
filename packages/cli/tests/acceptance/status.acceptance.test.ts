import type { MongoClient } from "mongodb";
import { MongoQueue, SCHEMA_VERSION } from "@mongo-queue/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("show the status of the queues of a context", () => {
  let client: MongoClient;
  let configPath: string;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    configPath = randomConfigPath();
  });

  it("shows the schema version and how many jobs each queue has in each status", async () => {
    const dbName = await addContextWithJobs("acme-prod", { emails: 3, invoices: 1 });
    await client
      .db(dbName)
      .collection("jobs")
      .updateOne({ queueName: "emails" }, { $set: { status: "failed" } });

    const status = await runCli(configPath, "status");

    expect(status).toEqual({
      exitCode: 0,
      stderr: "",
      stdout: [
        `Context: acme-prod (database ${dbName})`,
        `Schema version: ${SCHEMA_VERSION}`,
        "",
        "QUEUE     PENDING  RUNNING  COMPLETED  FAILED",
        "emails          2        0          0       1",
        "invoices        1        0          0       0",
        "",
      ].join("\n"),
    });
  });

  it("shows the status of another context with --context, without changing the current one", async () => {
    await addContextWithJobs("acme-prod", { emails: 1 });
    const globexDbName = await addContextWithJobs("globex-prod", { shipping: 2 });

    const status = await runCli(configPath, "status", "--context", "globex-prod");

    expect(status.stdout).toBe(
      [
        `Context: globex-prod (database ${globexDbName})`,
        `Schema version: ${SCHEMA_VERSION}`,
        "",
        "QUEUE     PENDING  RUNNING  COMPLETED  FAILED",
        "shipping        2        0          0       0",
        "",
      ].join("\n"),
    );
    expect((await runCli(configPath, "status")).stdout).toContain("Context: acme-prod");
  });

  it("says so when the database has no schema and no jobs", async () => {
    const dbName = randomDbName();
    await runCli(configPath, "context", "add", "acme-prod", "--uri", MONGO_URI, "--db", dbName);

    const status = await runCli(configPath, "status");

    expect(status.stdout).toBe(
      [`Context: acme-prod (database ${dbName})`, "Schema version: none, the queue was never initialized here", "", "No jobs", ""].join(
        "\n",
      ),
    );
  });

  it("refuses to work without a current context, or with a context that does not exist", async () => {
    expect(await runCli(configPath, "status")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "No context selected. Add one with: mongo-queue context add <name> --uri <uri> --db <database>\n",
    });
    expect(await runCli(configPath, "status", "--context", "globex-prod")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There is no context named globex-prod\n",
    });
  });

  async function addContextWithJobs(name: string, jobCountByQueue: Record<string, number>) {
    const dbName = randomDbName();
    const queue = MongoQueue({ db: client.db(dbName) });
    await queue.initialize();
    await inTransaction(client, async (session) => {
      for (const [queueName, jobCount] of Object.entries(jobCountByQueue)) {
        const jobs = Array.from({ length: jobCount }, () => ({ name: "doSomething", payload: {} }));
        await queue.enqueue(queueName, jobs, { session });
      }
    });
    await runCli(configPath, "context", "add", name, "--uri", MONGO_URI, "--db", dbName);
    return dbName;
  }
});
