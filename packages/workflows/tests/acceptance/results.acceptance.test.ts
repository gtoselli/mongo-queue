import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("pass the result of each step on to the following ones", () => {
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

  it("gives each step the results of the steps before it, by step name, and keeps them on the workflow", async () => {
    const received: unknown[] = [];
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "reserveStock",
              run: (_input, { results }) => {
                received.push(results);
                return { reservationId: "r-1" };
              },
            },
            {
              name: "createShipment",
              run: (_input, { results }) => {
                received.push(results);
                return { trackingCode: "t-9" };
              },
            },
            {
              name: "notifyCustomer",
              run: (_input, { results }) => {
                received.push(results);
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(received).toEqual([
      {},
      { reserveStock: { reservationId: "r-1" } },
      { reserveStock: { reservationId: "r-1" }, createShipment: { trackingCode: "t-9" } },
    ]);
    expect(await db.collection("workflows").find().toArray()).toEqual([
      expect.objectContaining({ results: { reserveStock: { reservationId: "r-1" }, createShipment: { trackingCode: "t-9" } } }),
    ]);
  });

  it("stores the result a step passes to complete together with the step's own transaction", async () => {
    let received: unknown;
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
                await inTransaction(client, async (session) => {
                  await db.collection("shipments").insertOne({ orderNumber: 42 }, { session });
                  await complete(session, { trackingCode: "t-9" });
                });
              },
            },
            {
              name: "notifyCustomer",
              run: (_input, { results }) => {
                received = results;
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(received).toEqual({ createShipment: { trackingCode: "t-9" } });
  });

  it("keeps only the result of the attempt that succeeded when a step is retried", async () => {
    let attempts = 0;
    let received: unknown;
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: () => ({ reservationId: "r-1" }) },
            {
              name: "createShipment",
              run: () => {
                attempts++;
                if (attempts === 1) throw new Error("carrier unavailable");
                return { trackingCode: `t-${attempts}` };
              },
            },
            {
              name: "notifyCustomer",
              run: (_input, { results }) => {
                received = results;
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
    expect(received).toEqual({ reserveStock: { reservationId: "r-1" }, createShipment: { trackingCode: "t-2" } });
  });

  it("refuses to initialize a workflow with a step name that cannot be used to store its result", async () => {
    const workflows = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserve.stock", run: () => {} }] }],
    });

    await expect(workflows.initialize()).rejects.toThrow(/reserve\.stock/);
  });
});
