import { type Db, type MongoClient, ObjectId } from "mongodb";
import { MongoWorkflows } from "@mongo-queue/workflows";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("retry a failed workflow", () => {
  let client: MongoClient;
  let db: Db;
  let configPath: string;
  let workflows: ReturnType<typeof MongoWorkflows>;
  let worker: { start: () => void; stop: () => Promise<void> };
  let providerIsDown: boolean;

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
    providerIsDown = true;
    workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: () => {} },
            {
              name: "createShipment",
              run: () => {
                if (providerIsDown) throw new Error("Provider is down");
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();
    worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1 });
    worker.start();
  });

  afterEach(async () => {
    await worker.stop();
  });

  it("retries a failed workflow, which a worker then goes on with", async () => {
    const id = await started("failed");
    providerIsDown = false;

    const retried = await runCli(configPath, "workflows", "retry", id);

    expect(retried).toEqual({ exitCode: 0, stderr: "", stdout: `Workflow ${id} is running again\n` });
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("completed");
  });

  it("shows when a workflow was retried by hand", async () => {
    const id = await started("failed");
    const time = String.raw`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z`;

    await runCli(configPath, "workflows", "retry", id);
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("failed");
    const once = await runCli(configPath, "workflows", "show", id);
    await runCli(configPath, "workflows", "retry", id);
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("failed");
    const twice = await runCli(configPath, "workflows", "show", id);

    expect(once.stdout).toMatch(new RegExp(`\nRetried:  ${time}\n`));
    expect(twice.stdout).toMatch(new RegExp(`\nRetried:  2 times, the last at ${time}\n`));
  });

  it("refuses to retry a workflow that is not failed, that does not exist, or when it is not told which", async () => {
    providerIsDown = false;
    const id = await started("completed");

    expect(await runCli(configPath, "workflows", "retry", id)).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: `Workflow ${id} is completed: only a failed workflow can be retried\n`,
    });
    expect((await runCli(configPath, "workflows", "retry", "6b2900cb5c5cfb62a5e20c89")).stderr).toBe(
      "There is no workflow with id 6b2900cb5c5cfb62a5e20c89 in context acme-prod\n",
    );
    expect((await runCli(configPath, "workflows", "retry", "42")).stderr).toBe("42 is not the id of a workflow\n");
    expect((await runCli(configPath, "workflows", "retry")).stderr).toBe("Usage: mongo-queue workflows retry <id>\n");
  });

  async function started(status: string) {
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const _id = (await db.collection("workflows").findOne({}, { sort: { _id: -1 } }))?._id ?? new ObjectId();
    await expect.poll(() => statusOf(_id.toHexString()), { interval: 10 }).toBe(status);
    return _id.toHexString();
  }

  async function statusOf(id: string) {
    return (await db.collection("workflows").findOne({ _id: new ObjectId(id) }))?.["status"] as unknown;
  }
});
