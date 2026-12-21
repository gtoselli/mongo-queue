import { type Db, type MongoClient, ObjectId } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("retry a failed workflow", () => {
  let client: MongoClient;
  let db: Db;
  let workflows: ReturnType<typeof MongoWorkflows>;
  let workers: { stop: () => Promise<void> }[];
  let cardIsDeclined: boolean;
  let stockReserved: PromiseWithResolvers<void>;
  let calls: string[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    db = client.db(randomDbName());
    workers = [];
    cardIsDeclined = true;
    stockReserved = Promise.withResolvers();
    stockReserved.resolve();
    calls = [];
    workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "reserveStock",
              dependsOn: [],
              run: async () => {
                calls.push("reserveStock");
                await stockReserved.promise;
                return { reservationId: "r-1" };
              },
            },
            {
              name: "chargeCard",
              dependsOn: [],
              run: () => {
                calls.push("chargeCard");
                if (cardIsDeclined) throw new Error("Card declined");
              },
            },
            { name: "packOrder", dependsOn: ["reserveStock"], run: () => void calls.push("packOrder") },
            { name: "createShipment", dependsOn: ["packOrder", "chargeCard"], run: () => void calls.push("createShipment") },
          ],
        },
      ],
    });
    await workflows.initialize();
  });

  afterEach(async () => {
    stockReserved.resolve();
    await stopWorkers();
  });

  it("resumes a failed workflow from the step that failed, without running again the steps already completed", async () => {
    const id = await failedWorkflow();
    cardIsDeclined = false;

    const result = await workflows.retry(id);

    expect(result).toEqual({ retried: true });
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("completed");
    expect(calls.toSorted()).toEqual(["chargeCard", "chargeCard", "createShipment", "packOrder", "reserveStock"]);
    expect(await workflow(id)).toMatchObject({ results: { reserveStock: { reservationId: "r-1" } }, finishedAt: expect.any(Date) });
  });

  it("makes a retried workflow running, no longer finished, and forgets why it failed", async () => {
    const id = await failedWorkflow();
    await stopWorkers();

    await workflows.retry(id);

    const retried = await workflow(id);
    expect(retried).toMatchObject({ status: "running", completedSteps: ["reserveStock", "packOrder"] });
    expect(retried).not.toHaveProperty("failedStep");
    expect(retried).not.toHaveProperty("failureReason");
    expect(retried).not.toHaveProperty("finishedAt");
    expect(await db.collection("jobs").findOne({ name: "chargeCard" })).toMatchObject({ status: "pending", attempts: 1 });
  });

  it("gives the failed step one attempt only: when it fails again, the workflow is failed again", async () => {
    const id = await failedWorkflow();

    await workflows.retry(id);

    await expect.poll(() => workflow(id), { interval: 10 }).toMatchObject({ status: "failed", failedStep: "chargeCard" });
    expect(calls.filter((step) => step === "chargeCard")).toHaveLength(2);
  });

  it("starts the steps that were left behind because a step they waited for finished after the workflow had failed", async () => {
    stockReserved = Promise.withResolvers();
    const id = await started();
    work();
    work();
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("failed");
    stockReserved.resolve();
    await expect.poll(async () => (await workflow(id))?.completedSteps, { interval: 10 }).toEqual(["reserveStock"]);
    expect(await db.collection("jobs").distinct("name")).toEqual(["chargeCard", "reserveStock"]);
    cardIsDeclined = false;

    await workflows.retry(id);

    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("completed");
    expect(calls.toSorted()).toEqual(["chargeCard", "chargeCard", "createShipment", "packOrder", "reserveStock"]);
  });

  it("records each time a workflow is retried by hand", async () => {
    const id = await failedWorkflow();
    const before = Date.now();

    await workflows.retry(id);
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("failed");
    await workflows.retry(id);

    const manualRetries = (await workflow(id))?.manualRetries;
    expect(manualRetries).toEqual([expect.any(Date), expect.any(Date)]);
    expect(manualRetries?.[0]?.getTime()).toBeGreaterThanOrEqual(before);
  });

  it("does not retry a workflow that is not failed, or that does not exist", async () => {
    cardIsDeclined = false;
    const id = await started();
    work();
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("completed");

    expect(await workflows.retry(id)).toEqual({ retried: false });
    expect(await workflows.retry("6b2900cb5c5cfb62a5e20c89")).toEqual({ retried: false });
    expect(await statusOf(id)).toBe("completed");
  });

  it("retries a workflow also from a process that does not know its definition", async () => {
    const id = await failedWorkflow();
    cardIsDeclined = false;

    const result = await MongoWorkflows({ db, workflows: [] }).retry(id);

    expect(result).toEqual({ retried: true });
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("completed");
  });

  async function started() {
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const _id = (await db.collection("workflows").findOne({}, { sort: { _id: -1 } }))?._id ?? new ObjectId();
    return _id.toHexString();
  }

  async function failedWorkflow() {
    const id = await started();
    work();
    await expect.poll(() => statusOf(id), { interval: 10 }).toBe("failed");
    await expect.poll(async () => (await workflow(id))?.completedSteps, { interval: 10 }).toEqual(["reserveStock", "packOrder"]);
    return id;
  }

  function work() {
    const worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1 });
    workers.push(worker);
    worker.start();
  }

  async function stopWorkers() {
    await Promise.all(workers.splice(0).map((worker) => worker.stop()));
  }

  function workflow(id: string) {
    return db.collection<Workflow>("workflows").findOne({ _id: new ObjectId(id) });
  }

  async function statusOf(id: string) {
    return (await workflow(id))?.status;
  }
});

type Workflow = { status: string; completedSteps?: string[]; manualRetries?: Date[] };
