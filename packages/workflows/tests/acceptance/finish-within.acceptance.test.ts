import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("fail a workflow that does not finish in time", () => {
  let client: MongoClient;
  let db: Db;
  let workers: { stop: () => Promise<void> }[];
  let stockReserved: PromiseWithResolvers<void>;
  let calls: string[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    workers = [];
    stockReserved = Promise.withResolvers();
    calls = [];
  });

  afterEach(async () => {
    stockReserved.resolve();
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("fails a workflow still running when its time has passed, and says why", async () => {
    const before = Date.now();
    const workflows = await started({ finishWithinMs: 50 });

    work(workflows);

    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");
    const failed = await workflow();
    expect(failed?.deadline?.getTime()).toBeGreaterThanOrEqual(before + 50);
    expect(failed).toMatchObject({
      failureReason: `Did not finish in time: its deadline was ${failed?.deadline?.toISOString()}`,
      finishedAt: expect.any(Date),
    });
    expect(failed).not.toHaveProperty("failedStep");
  });

  it("lets the step that is running finish, without starting the steps after it", async () => {
    const workflows = await started({ finishWithinMs: 50 });
    work(workflows);
    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");

    stockReserved.resolve();

    await expect.poll(async () => (await workflow())?.completedSteps, { interval: 10 }).toEqual(["reserveStock"]);
    expect(await workflow()).toMatchObject({ status: "failed" });
    expect(calls).toEqual(["reserveStock"]);
    expect(await db.collection("jobs").distinct("name")).toEqual(["reserveStock"]);
  });

  it("leaves alone a workflow that finishes in time, and one that has no time to finish within", async () => {
    stockReserved.resolve();
    const inTime = await started({ finishWithinMs: 60_000 });
    work(inTime);
    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("completed");
    expect(await workflow()).toMatchObject({ deadline: expect.any(Date) });

    await db.collection("workflows").deleteMany({});
    stockReserved = Promise.withResolvers();
    await started({});
    await expect.poll(() => db.collection("jobs").countDocuments({ status: "running" }), { interval: 10 }).toBe(1);

    const withoutTime = await workflow();
    expect(withoutTime).toMatchObject({ status: "running" });
    expect(withoutTime).not.toHaveProperty("deadline");
  });

  it("gives a retried workflow its whole time again", async () => {
    const workflows = await started({ finishWithinMs: 100 });
    work(workflows);
    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");
    const firstDeadline = (await workflow())?.deadline?.getTime() ?? 0;
    const before = Date.now();

    await workflows.retry((await workflow())?._id.toHexString() ?? "");

    expect((await workflow())?.deadline?.getTime()).toBeGreaterThanOrEqual(before + 100);
    expect(before).toBeGreaterThanOrEqual(firstDeadline);
    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");
  });

  it("completes a retried workflow whose steps all finished after its time had passed", async () => {
    const workflows = await started({ finishWithinMs: 50, steps: 1 });
    work(workflows);
    await expect.poll(async () => (await workflow())?.status, { interval: 10 }).toBe("failed");
    stockReserved.resolve();
    await expect.poll(async () => (await workflow())?.completedSteps, { interval: 10 }).toEqual(["reserveStock"]);
    expect(await workflow()).toMatchObject({ status: "failed" });

    await workflows.retry((await workflow())?._id.toHexString() ?? "");

    const completed = await workflow();
    expect(completed).toMatchObject({ status: "completed", finishedAt: expect.any(Date) });
    expect(completed).not.toHaveProperty("failureReason");
  });

  it("refuses a workflow with a time to finish within that is not more than zero", async () => {
    const workflows = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, finishWithinMs: 0, steps: [{ name: "reserveStock", run: () => {} }] }],
    });

    await expect(workflows.initialize()).rejects.toThrow("Workflow shipOrder version 1 has a finishWithinMs of 0: it must be more than 0");
  });

  async function started({ finishWithinMs, steps = 2 }: { finishWithinMs?: number; steps?: number }) {
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          ...(finishWithinMs !== undefined && { finishWithinMs }),
          steps: [
            {
              name: "reserveStock",
              run: async () => {
                calls.push("reserveStock");
                await stockReserved.promise;
              },
            },
            { name: "createShipment", run: () => void calls.push("createShipment") },
          ].slice(0, steps),
        },
      ],
    });
    await workflows.initialize();
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    return workflows;
  }

  function work(workflows: ReturnType<typeof MongoWorkflows>) {
    const worker = workflows.work({ pollingIntervalMs: 10, reconcileIntervalMs: 10 });
    workers.push(worker);
    worker.start();
  }

  function workflow() {
    return db.collection<Workflow>("workflows").findOne();
  }
});

type Workflow = { status: string; deadline?: Date; completedSteps?: string[] };
