import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("run a workflow step by step", () => {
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

  it("runs the steps in order with the workflow input and completes the workflow", async () => {
    const executed: unknown[] = [];
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: (input) => void executed.push(["reserveStock", input]) },
            { name: "createShipment", run: (input) => void executed.push(["createShipment", input]) },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, async (session) => {
      await db.collection("orders").insertOne({ number: 42 }, { session });
      await workflows.start("shipOrder", { orderNumber: 42 }, { session });
    });
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(executed).toEqual([
      ["reserveStock", { orderNumber: 42 }],
      ["createShipment", { orderNumber: 42 }],
    ]);
    expect(await db.collection("workflows").find().toArray()).toEqual([expect.objectContaining({ name: "shipOrder", version: 1 })]);
  });

  it("does not start the workflow when the caller's transaction aborts", async () => {
    const workflows = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => {} }] }],
    });
    await workflows.initialize();

    await expect(
      inTransaction(client, async (session) => {
        await workflows.start("shipOrder", { orderNumber: 42 }, { session });
        throw new Error("order rejected");
      }),
    ).rejects.toThrow("order rejected");

    expect(await db.collection("workflows").countDocuments()).toBe(0);
    expect(await db.collection("jobs").countDocuments()).toBe(0);
  });

  it("retries a failing step without running the previous steps again, applying exactly once the writes a step completes with", async () => {
    const calls = { reserveStock: 0, createShipment: 0 };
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
              run: async (_input, { complete }) => {
                calls.createShipment++;
                await inTransaction(client, async (session) => {
                  await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
                  await complete(session);
                  if (calls.createShipment === 1) throw new Error("carrier unavailable");
                });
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
    expect(calls).toEqual({ reserveStock: 1, createShipment: 2 });
    expect(await db.collection("reservations").countDocuments()).toBe(1);
    expect(await db.collection("shipments").countDocuments()).toBe(1);
  });

  it("starts a single workflow when started twice with the same idempotency key", async () => {
    let calls = 0;
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "reserveStock",
              run: () => {
                calls++;
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session, idempotencyKey: "order-42" }));
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session, idempotencyKey: "order-42" }));
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(await db.collection("workflows").countDocuments()).toBe(1);
    expect(calls).toBe(1);
  });

  it("finishes a workflow on the version it started with, even when a newer version is registered", async () => {
    const executed: string[] = [];
    const oldContainer = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => {} }] }],
    });
    const newContainer = MongoWorkflows({
      db,
      workflows: [
        { name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => void executed.push("v1:reserveStock") }] },
        {
          name: "shipOrder",
          version: 2,
          steps: [
            { name: "checkFraud", run: () => void executed.push("v2:checkFraud") },
            { name: "reserveStock", run: () => void executed.push("v2:reserveStock") },
          ],
        },
      ],
    });
    await oldContainer.initialize();
    await newContainer.initialize();

    await inTransaction(client, (session) => oldContainer.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = newContainer.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(executed).toEqual(["v1:reserveStock"]);
    expect(await db.collection("workflows").find().toArray()).toEqual([expect.objectContaining({ version: 1 })]);
  });

  it("never runs steps of a version the container does not know, and leaves them for a container that does", async () => {
    const executed: string[] = [];
    const oldContainer = MongoWorkflows({
      db,
      workflows: [
        { name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => void executed.push("old:v1:reserveStock") }] },
      ],
    });
    const newContainer = MongoWorkflows({
      db,
      workflows: [
        { name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => void executed.push("new:v1:reserveStock") }] },
        { name: "shipOrder", version: 2, steps: [{ name: "checkFraud", run: () => void executed.push("new:v2:checkFraud") }] },
      ],
    });
    await oldContainer.initialize();
    await newContainer.initialize();
    await inTransaction(client, (session) => newContainer.start("shipOrder", { orderNumber: 2 }, { session }));
    await inTransaction(client, (session) => oldContainer.start("shipOrder", { orderNumber: 1 }, { session }));

    const oldWorker = oldContainer.work({ pollingIntervalMs: 10 });
    workers.push(oldWorker);
    oldWorker.start();
    await expect
      .poll(async () => (await db.collection("workflows").findOne({ version: 1 }))?.["status"], { interval: 10 })
      .toBe("completed");

    expect(executed).toEqual(["old:v1:reserveStock"]);
    expect(await db.collection("workflows").findOne({ version: 2 })).toEqual(expect.objectContaining({ status: "running" }));
    expect(await db.collection("jobs").countDocuments({ status: "failed" })).toBe(0);

    const newWorker = newContainer.work({ pollingIntervalMs: 10 });
    workers.push(newWorker);
    newWorker.start();
    await expect
      .poll(async () => (await db.collection("workflows").findOne({ version: 2 }))?.["status"], { interval: 10 })
      .toBe("completed");
    expect(executed).toEqual(["old:v1:reserveStock", "new:v2:checkFraud"]);
  });

  it("refuses to initialize a container that registers an existing version with different steps", async () => {
    const firstContainer = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => {} }] }],
    });
    const changedContainer = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "checkFraud", run: () => {} },
            { name: "reserveStock", run: () => {} },
          ],
        },
      ],
    });
    await firstContainer.initialize();

    await expect(changedContainer.initialize()).rejects.toThrow(/shipOrder.*version 1/);
  });
});
