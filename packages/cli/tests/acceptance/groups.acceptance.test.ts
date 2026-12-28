import { type Db, type MongoClient, ObjectId } from "mongodb";
import { MongoQueue } from "@mongo-queue/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("look at a group of jobs", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let configPath: string;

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
    queue = MongoQueue({ db });
    await queue.initialize();
  });

  it("shows how many jobs of the group are in each status, and how to see the failed ones", async () => {
    const [failedId = ""] = await enqueue("emails", 3, "import-7");
    await enqueue("emails", 1, "import-8");
    await fail(failedId);

    const shown = await runCli(configPath, "groups", "show", "import-7");

    expect(shown).toEqual({
      exitCode: 0,
      stderr: "",
      stdout: [
        "Group: import-7",
        "",
        "PENDING  RUNNING  COMPLETED  FAILED",
        "      2        0          0       1",
        "",
        "See the failed jobs with: mongo-queue jobs list --group import-7",
        "",
      ].join("\n"),
    });
  });

  it("does not mention the failed jobs when there are none", async () => {
    await enqueue("emails", 1, "import-7");

    const { stdout } = await runCli(configPath, "groups", "show", "import-7");

    expect(stdout).not.toContain("failed jobs");
  });

  it("lists the jobs of a group in all its queues, or only in one with --queue", async () => {
    const [email = ""] = await enqueue("emails", 1, "import-7");
    const [invoice = ""] = await enqueue("invoices", 1, "import-7");
    const [other = ""] = await enqueue("emails", 1, "import-8");
    for (const id of [email, invoice, other]) await fail(id);

    const inGroup = await runCli(configPath, "jobs", "list", "--group", "import-7");
    const inQueue = await runCli(configPath, "jobs", "list", "--group", "import-7", "--queue", "invoices");

    expect(idsIn(inGroup.stdout)).toEqual([invoice, email]);
    expect(idsIn(inQueue.stdout)).toEqual([invoice]);
  });

  it("says so when the group has no jobs in that status", async () => {
    await enqueue("emails", 1, "import-7");

    expect((await runCli(configPath, "jobs", "list", "--group", "import-7")).stdout).toBe("No failed jobs in group import-7\n");
    expect((await runCli(configPath, "jobs", "list", "--group", "import-7", "--queue", "emails")).stdout).toBe(
      "No failed jobs in queue emails and group import-7\n",
    );
  });

  it("shows the group of a job", async () => {
    const [id = ""] = await enqueue("emails", 1, "import-7");

    const { stdout } = await runCli(configPath, "jobs", "show", id);

    expect(stdout).toMatch(/^Group: +import-7$/m);
  });

  it("refuses to show a group without its id, or one that has no jobs", async () => {
    expect((await runCli(configPath, "groups", "show")).stderr).toBe("Usage: mongo-queue groups show <group>\n");
    expect(await runCli(configPath, "groups", "show", "import-9")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There are no jobs in group import-9 in context acme-prod\n",
    });
  });

  async function enqueue(queueName: string, count: number, groupId: string) {
    const jobs = Array.from({ length: count }, () => ({ name: "sendOrderConfirmation", payload: {} }));
    const { jobIds } = await inTransaction(client, (session) => queue.enqueue(queueName, jobs, { session, groupId }));
    return jobIds;
  }

  async function fail(id: string) {
    await db.collection("jobs").updateOne({ _id: new ObjectId(id) }, { $set: { status: "failed", attempts: 3, finishedAt: new Date() } });
  }
});

function idsIn(stdout: string) {
  return stdout.match(/^[0-9a-f]{24}/gm);
}
