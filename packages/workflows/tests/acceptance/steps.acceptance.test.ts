import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("run a step outside of the workflow's own transaction", () => {
  let client: MongoClient;
  let db: Db;
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("gives the step a signal that is aborted when the step runs for longer than maxDurationMs", async () => {
    let abortedWhileRunning = false;
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "createShipment",
              run: async (_input, { signal }) => {
                await new Promise((resolve) => signal.addEventListener("abort", resolve));
                abortedWhileRunning = signal.aborted;
                throw new Error("request aborted");
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10, maxDurationMs: 50, maxAttempts: 1 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("failed");
    expect(abortedWhileRunning).toBe(true);
    expect(await db.collection("workflows").find().toArray()).toEqual([
      expect.objectContaining({ failedStep: "createShipment", failureReason: expect.stringContaining("maxDurationMs") }),
    ]);
  });

  it("advances the workflow when a step fails after the transaction it completed with has committed", async () => {
    const calls = { createShipment: 0, notifyCustomer: 0 };
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "createShipment",
              run: async (_input, { complete }) => {
                calls.createShipment++;
                await inTransaction(client, async (session) => {
                  await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
                  await complete(session);
                });
                throw new Error("metrics service down");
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
    const worker = workflows.work({ pollingIntervalMs: 10, retryDelayMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(calls).toEqual({ createShipment: 1, notifyCustomer: 1 });
    expect(await db.collection("shipments").countDocuments()).toBe(1);
  });

  it("retries a step whose transaction did not commit, even when the step hides the error", async () => {
    let calls = 0;
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "createShipment",
              run: async (_input, { complete }) => {
                calls++;
                await inTransaction(client, async (session) => {
                  await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
                  await complete(session);
                  if (calls === 1) throw new Error("carrier unavailable");
                }).catch(() => {});
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10, retryDelayMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(calls).toBe(2);
    expect(await db.collection("shipments").countDocuments()).toBe(1);
  });
});
