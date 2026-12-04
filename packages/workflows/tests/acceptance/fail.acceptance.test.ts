import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("fail a workflow when a step runs out of attempts", () => {
  let client: MongoClient;
  let db: Db;
  let workers: { stop: () => Promise<void> }[];
  let stuck: PromiseWithResolvers<void>;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    workers = [];
    stuck = Promise.withResolvers<void>();
  });

  afterEach(async () => {
    stuck.resolve();
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("marks the workflow as failed with the step and the reason, keeping earlier steps and skipping later ones", async () => {
    const calls = { reserveStock: 0, createShipment: 0, notifyCustomer: 0 };
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "reserveStock",
              run: async (_input, { complete }) => {
                calls.reserveStock++;
                await inTransaction(client, async (session) => {
                  await db.collection("reservations").insertOne({ orderNumber: 42 }, { session });
                  await complete(session);
                });
              },
            },
            {
              name: "createShipment",
              run: () => {
                calls.createShipment++;
                throw new Error("carrier unavailable");
              },
            },
            {
              name: "notifyCustomer",
              run: () => {
                calls.notifyCustomer++;
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 2, retryDelayMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("failed");
    expect(await db.collection("workflows").find().toArray()).toEqual([
      expect.objectContaining({ failedStep: "createShipment", failureReason: "carrier unavailable" }),
    ]);
    expect(calls).toEqual({ reserveStock: 1, createShipment: 2, notifyCustomer: 0 });
    expect(await db.collection("reservations").countDocuments()).toBe(1);
  });

  it("lets a step that is running finish when another one fails, without starting the steps that depend on it", async () => {
    const started: string[] = [];
    const charging = Promise.withResolvers<void>();
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "chargeCard",
              dependsOn: [],
              run: async () => {
                started.push("chargeCard");
                charging.resolve();
                await stuck.promise;
                return { chargeId: "c-1" };
              },
            },
            {
              name: "reserveStock",
              dependsOn: [],
              run: async () => {
                started.push("reserveStock");
                await charging.promise;
                throw new Error("out of stock");
              },
            },
            { name: "sendReceipt", dependsOn: ["chargeCard"], run: () => void started.push("sendReceipt") },
            { name: "createShipment", dependsOn: ["reserveStock"], run: () => void started.push("createShipment") },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    for (let count = 0; count < 2; count++) {
      const worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1 });
      workers.push(worker);
      worker.start();
    }
    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("failed");
    stuck.resolve();

    await expect
      .poll(async () => (await db.collection("jobs").findOne({ name: "chargeCard" }))?.["status"], { interval: 10 })
      .toBe("completed");
    expect(await db.collection("workflows").find().toArray()).toEqual([
      expect.objectContaining({
        status: "failed",
        failedStep: "reserveStock",
        completedSteps: ["chargeCard"],
        results: { chargeCard: { chargeId: "c-1" } },
      }),
    ]);
    expect(await db.collection("jobs").distinct("name")).toEqual(["chargeCard", "reserveStock"]);
    expect(started.toSorted()).toEqual(["chargeCard", "reserveStock"]);
  });

  it("marks the workflow as failed when a step gets stuck and has no attempts left", async () => {
    const stepStarted = Promise.withResolvers<void>();
    const definition = {
      name: "shipOrder",
      version: 1,
      steps: [
        {
          name: "createShipment",
          run: async () => {
            stepStarted.resolve();
            await stuck.promise;
          },
        },
      ],
    };
    const stuckContainer = MongoWorkflows({ db, workflows: [definition] });
    const healthyContainer = MongoWorkflows({ db, workflows: [definition] });
    await stuckContainer.initialize();
    const options = { pollingIntervalMs: 10, rescuerIntervalMs: 10, rescueAfterMs: 50, reconcileIntervalMs: 10, maxAttempts: 1 };

    await inTransaction(client, (session) => stuckContainer.start("shipOrder", { orderNumber: 42 }, { session }));
    const stuckWorker = stuckContainer.work(options);
    workers.push(stuckWorker);
    stuckWorker.start();
    await stepStarted.promise;
    const healthyWorker = healthyContainer.work(options);
    workers.push(healthyWorker);
    healthyWorker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("failed");
    expect(await db.collection("workflows").find().toArray()).toEqual([
      expect.objectContaining({ failedStep: "createShipment", failureReason: expect.stringContaining("rescueAfterMs") }),
    ]);
  });
});
