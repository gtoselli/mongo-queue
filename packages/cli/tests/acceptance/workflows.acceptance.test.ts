import { type Db, type MongoClient, ObjectId } from "mongodb";
import { MongoWorkflows } from "@mongo-queue/workflows";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectMongo, inTransaction, MONGO_URI, randomConfigPath, randomDbName, runCli } from "./utils.ts";

describe("look at the workflows", () => {
  let client: MongoClient;
  let db: Db;
  let configPath: string;
  let workflows: ReturnType<typeof MongoWorkflows>;
  let worker: { start: () => void; stop: () => Promise<void> };
  let providerIsDown: boolean;
  let cardCharged: PromiseWithResolvers<void>;
  let transferReceived: PromiseWithResolvers<void>;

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
    cardCharged = Promise.withResolvers();
    cardCharged.resolve();
    transferReceived = Promise.withResolvers();
    workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", dependsOn: [], run: () => ({ reservationId: "r-1" }) },
            { name: "chargeCard", dependsOn: [], run: () => cardCharged.promise },
            {
              name: "createShipment",
              dependsOn: ["reserveStock", "chargeCard"],
              run: () => {
                if (providerIsDown) throw new Error("Provider is down");
              },
            },
            { name: "notifyCustomer", run: () => {} },
          ],
        },
        { name: "refundOrder", version: 2, steps: [{ name: "refundCard", run: () => {} }] },
        {
          name: "collectPayment",
          version: 1,
          finishWithinMs: 50,
          steps: [{ name: "waitForTransfer", run: () => transferReceived.promise }],
        },
      ],
    });
    await workflows.initialize();
    worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1, reconcileIntervalMs: 10 });
    worker.start();
  });

  afterEach(async () => {
    cardCharged.resolve();
    transferReceived.resolve();
    await worker.stop();
  });

  it("lists the failed workflows, the newest first, with the step that failed and why", async () => {
    const first = await started("shipOrder", "failed");
    const second = await started("shipOrder", "failed");
    await started("refundOrder", "completed");

    const list = await runCli(configPath, "workflows", "list");

    expect(list).toEqual({
      exitCode: 0,
      stderr: "",
      stdout: [
        "ID                        NAME       VERSION  STARTED AT            FAILED STEP     REASON",
        `${second}  shipOrder        1  ${await startOf(second)}  createShipment  Provider is down`,
        `${first}  shipOrder        1  ${await startOf(first)}  createShipment  Provider is down`,
        "",
      ].join("\n"),
    });
  });

  it("lists the workflows in another status with --status, only those with --name, and only as many as --limit", async () => {
    await started("shipOrder", "failed");
    providerIsDown = false;
    await started("shipOrder", "completed");
    const refund = await started("refundOrder", "completed");
    await started("refundOrder", "completed");

    const completed = await runCli(configPath, "workflows", "list", "--status", "completed", "--limit", "2");
    const refunds = await runCli(configPath, "workflows", "list", "--status", "completed", "--name", "refundOrder");

    expect(completed.stdout.split("\n")).toHaveLength(4);
    expect(completed.stdout.split("\n")[0]).toBe("ID                        NAME         VERSION  STARTED AT");
    expect(refunds.stdout.split("\n")).toHaveLength(4);
    expect(refunds.stdout.split("\n")[2]).toBe(`${refund}  refundOrder        2  ${await startOf(refund)}`);
  });

  it("says so when there are no workflows in that status", async () => {
    await started("refundOrder", "completed");

    expect((await runCli(configPath, "workflows", "list")).stdout).toBe("No failed workflows\n");
    expect((await runCli(configPath, "workflows", "list", "--name", "shipOrder", "--status", "running")).stdout).toBe(
      "No running workflows named shipOrder\n",
    );
  });

  it("shows a failed workflow with its input, what each step did, after which steps it runs and the id of its job, and how to see the attempts of the failed one", async () => {
    const id = await started("shipOrder", "failed");
    await db
      .collection("workflows")
      .updateOne({ _id: new ObjectId(id) }, { $set: { startedAt: at("09:00:00.400"), finishedAt: at("09:00:04.000") } });
    const jobs = {
      reserveStock: await ranAt("reserveStock", "09:00:00.412", "09:00:01.612"),
      chargeCard: await ranAt("chargeCard", "09:00:00.500", "09:00:01.200"),
      createShipment: await ranAt("createShipment", "09:00:02.000", "09:00:04.000"),
    };

    const shown = await runCli(configPath, "workflows", "show", id);

    expect(shown.stdout).toBe(
      [
        `ID:       ${id}`,
        "Name:     shipOrder",
        "Version:  1",
        "Status:   failed",
        "Started:  2026-03-01T09:00:00.400Z",
        "",
        "Input:",
        "{",
        '  "orderNumber": 42',
        "}",
        "",
        "Steps:",
        "STEP            STATUS       RAN    ATTEMPTS  AFTER                     JOB ID",
        `reserveStock    completed    1.2s          1                            ${jobs.reserveStock}`,
        `chargeCard      completed    700ms         1                            ${jobs.chargeCard}`,
        `createShipment  failed       2.0s          1  chargeCard, reserveStock  ${jobs.createShipment}`,
        "notifyCustomer  not started                   createShipment",
        "",
        "Failed at createShipment: Provider is down",
        `See its attempts with: mongo-queue jobs show ${jobs.createShipment}`,
        "",
        "Finished 3.6s after it started",
        "",
        "Results:",
        "{",
        '  "reserveStock": {',
        '    "reservationId": "r-1"',
        "  }",
        "}",
        "",
      ].join("\n"),
    );
  });

  it("shows where a running workflow is: the steps running and the ones waiting for them", async () => {
    cardCharged = Promise.withResolvers();
    const id = await started("shipOrder", "running");
    await expect.poll(() => db.collection("jobs").countDocuments({ status: { $in: ["running", "completed"] } }), { interval: 10 }).toBe(2);
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "completed" }), { interval: 10 }).toBe(1);

    const { stdout } = await runCli(configPath, "workflows", "show", id);

    expect(stdout).toMatch(/\nreserveStock +completed +\S+ +1 +[0-9a-f]{24}\n/);
    expect(stdout).toMatch(/\nchargeCard +running +1 +[0-9a-f]{24}\n/);
    expect(stdout).toMatch(/\ncreateShipment {2}waiting +chargeCard, reserveStock\n/);
    expect(stdout).toMatch(/\nnotifyCustomer {2}waiting +createShipment\n/);
    expect(stdout).not.toContain("Failed at");
    expect(stdout).not.toContain("Finished");
  });

  it("shows the steps of a completed workflow also when their jobs are gone", async () => {
    const id = await started("refundOrder", "completed");
    await db.collection("jobs").deleteMany({});

    const { stdout } = await runCli(configPath, "workflows", "show", id);

    expect(stdout).toContain(["Steps:", "STEP        STATUS     RAN  ATTEMPTS  AFTER  JOB ID", "refundCard  completed", ""].join("\n"));
    expect(stdout).not.toContain("Results:");
  });

  it("shows a workflow that failed because it did not finish in time, with its deadline and no failed step", async () => {
    const id = await started("collectPayment", "failed");
    const deadline = (await db.collection<{ deadline: Date }>("workflows").findOne({ _id: new ObjectId(id) }))?.deadline.toISOString();

    const list = await runCli(configPath, "workflows", "list");
    const shown = await runCli(configPath, "workflows", "show", id);

    expect(list.stdout.split("\n")[1]).toBe(
      `${id}  collectPayment        1  ${await startOf(id)}               Did not finish in time: its deadline was ${deadline}`,
    );
    expect(shown.stdout).toContain(`\nDeadline:  ${deadline}\n`);
    expect(shown.stdout).toContain(`\n\nFailed: Did not finish in time: its deadline was ${deadline}\n\nFinished `);
    expect(shown.stdout).not.toContain("See its attempts");
  });

  it("reads the failed workflows and the steps of a workflow from indexes", async () => {
    const id = await started("shipOrder", "failed");

    await runCli(configPath, "workflows", "list");
    await runCli(configPath, "workflows", "show", id);

    expect(await usesOf("workflows", "failed_workflows")).toBe(1);
    expect(await usesOf("jobs", "workflow_steps")).toBe(1);
  });

  it("refuses a status it does not know, and a workflow that does not exist", async () => {
    expect((await runCli(configPath, "workflows", "list", "--status", "pending")).stderr).toBe(
      "There is no status named pending: use running, completed or failed\n",
    );
    expect((await runCli(configPath, "workflows", "show")).stderr).toBe("Usage: mongo-queue workflows show <id>\n");
    expect((await runCli(configPath, "workflows", "show", "42")).stderr).toBe("42 is not the id of a workflow\n");
    expect(await runCli(configPath, "workflows", "show", "6b2900cb5c5cfb62a5e20c89")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There is no workflow with id 6b2900cb5c5cfb62a5e20c89 in context acme-prod\n",
    });
  });

  async function started(name: string, status: string) {
    await inTransaction(client, (session) => workflows.start(name, { orderNumber: 42 }, { session }));
    const _id = (await db.collection("workflows").findOne({}, { sort: { _id: -1 } }))?._id ?? new ObjectId();
    await expect.poll(async () => (await db.collection("workflows").findOne({ _id }))?.["status"], { interval: 10 }).toBe(status);
    return _id.toHexString();
  }

  async function startOf(id: string) {
    const workflow = await db.collection<{ startedAt: Date }>("workflows").findOne({ _id: new ObjectId(id) });
    return `${workflow?.startedAt.toISOString().slice(0, 19)}Z`;
  }

  async function usesOf(collection: string, indexName: string) {
    const stats = await db
      .collection(collection)
      .aggregate<{ name: string; accesses: { ops: number } }>([{ $indexStats: {} }])
      .toArray();
    return stats.find((index) => index.name === indexName)?.accesses.ops;
  }

  async function ranAt(step: string, runningAt: string, finishedAt: string) {
    const job = await db
      .collection("jobs")
      .findOneAndUpdate({ name: step }, { $set: { runningAt: at(runningAt), finishedAt: at(finishedAt) } });
    return job?._id.toHexString() ?? "";
  }
});

function at(time: string) {
  return new Date(`2026-03-01T${time}Z`);
}
