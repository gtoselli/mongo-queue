import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("record when a workflow starts and finishes", () => {
  let client: MongoClient;
  let db: Db;
  let workflows: ReturnType<typeof MongoWorkflows>;
  let worker: { start: () => void; stop: () => Promise<void> };
  let carrierIsDown: boolean;
  let stockReserved: PromiseWithResolvers<void>;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    db = client.db(randomDbName());
    carrierIsDown = false;
    stockReserved = Promise.withResolvers();
    stockReserved.resolve();
    workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: () => stockReserved.promise },
            {
              name: "createShipment",
              run: () => {
                if (carrierIsDown) throw new Error("Carrier is down");
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();
    worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1 });
  });

  afterEach(async () => {
    stockReserved.resolve();
    await worker.stop();
  });

  it("records when a workflow is started", async () => {
    const before = Date.now();

    await start();

    const startedAt = (await workflow())?.startedAt?.getTime();
    expect(startedAt).toBeGreaterThanOrEqual(before);
    expect(startedAt).toBeLessThanOrEqual(Date.now());
  });

  it("keeps the time of the first start when a workflow with the same idempotency key is started again", async () => {
    await start("order-42");
    const startedAt = (await workflow())?.startedAt;
    expect(startedAt).toBeInstanceOf(Date);

    await new Promise((resolve) => setTimeout(resolve, 5));
    await start("order-42");

    expect((await workflow())?.startedAt).toEqual(startedAt);
  });

  it("records when a workflow is completed, and nothing while it is running", async () => {
    stockReserved = Promise.withResolvers();
    await start();
    worker.start();
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "running" }), { interval: 10 }).toBe(1);
    expect(await workflow()).not.toHaveProperty("finishedAt");
    const before = Date.now();

    stockReserved.resolve();

    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("completed");
    const finishedAt = (await workflow())?.finishedAt?.getTime();
    expect(finishedAt).toBeGreaterThanOrEqual(before);
    expect(finishedAt).toBeLessThanOrEqual(Date.now());
  });

  it("records when a workflow fails", async () => {
    carrierIsDown = true;
    const before = Date.now();
    await start();
    worker.start();

    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");

    const finishedAt = (await workflow())?.finishedAt?.getTime();
    expect(finishedAt).toBeGreaterThanOrEqual(before);
    expect(finishedAt).toBeLessThanOrEqual(Date.now());
  });

  async function start(idempotencyKey?: string) {
    await inTransaction(client, (session) =>
      workflows.start("shipOrder", { orderNumber: 42 }, { session, ...(idempotencyKey && { idempotencyKey }) }),
    );
  }

  function workflow() {
    return db.collection<{ status: string; startedAt?: Date; finishedAt?: Date }>("workflows").findOne();
  }
});
