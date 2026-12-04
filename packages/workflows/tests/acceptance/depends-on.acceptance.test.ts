import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("run a step once the steps it depends on are completed", () => {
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
    stuck = Promise.withResolvers();
  });

  afterEach(async () => {
    stuck.resolve();
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("runs together the steps that do not depend on each other, then the step that depends on them", async () => {
    const reserving = Promise.withResolvers<void>();
    const charging = Promise.withResolvers<void>();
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
              dependsOn: [],
              run: async () => {
                reserving.resolve();
                await charging.promise;
                return { reservationId: "r-1" };
              },
            },
            {
              name: "chargeCard",
              dependsOn: [],
              run: async () => {
                charging.resolve();
                await reserving.promise;
                return { chargeId: "c-7" };
              },
            },
            {
              name: "createShipment",
              dependsOn: ["reserveStock", "chargeCard"],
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
    for (let count = 0; count < 2; count++) {
      const worker = workflows.work({ pollingIntervalMs: 10 });
      workers.push(worker);
      worker.start();
    }

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(received).toEqual([{ reserveStock: { reservationId: "r-1" }, chargeCard: { chargeId: "c-7" } }]);
  });

  it("does not run a step while one of the steps it depends on is still running", async () => {
    const started: string[] = [];
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", dependsOn: [], run: () => ({ reservationId: "r-1" }) },
            { name: "chargeCard", dependsOn: [], run: () => stuck.promise },
            {
              name: "createShipment",
              dependsOn: ["reserveStock", "chargeCard"],
              run: () => {
                started.push("createShipment");
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    for (let count = 0; count < 2; count++) {
      const worker = workflows.work({ pollingIntervalMs: 10 });
      workers.push(worker);
      worker.start();
    }

    await expect
      .poll(async () => (await db.collection("workflows").findOne())?.["results"], { interval: 10 })
      .toEqual({ reserveStock: { reservationId: "r-1" } });
    expect(started).toEqual([]);

    stuck.resolve();

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(started).toEqual(["createShipment"]);
  });

  it("runs a step without dependsOn after the step before it", async () => {
    const started: string[] = [];
    const workflows = MongoWorkflows({
      db,
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: () => void started.push("reserveStock") },
            { name: "chargeCard", run: () => void started.push("chargeCard") },
            { name: "createShipment", run: () => void started.push("createShipment") },
          ],
        },
      ],
    });
    await workflows.initialize();

    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    for (let count = 0; count < 2; count++) {
      const worker = workflows.work({ pollingIntervalMs: 10 });
      workers.push(worker);
      worker.start();
    }

    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    expect(started).toEqual(["reserveStock", "chargeCard", "createShipment"]);
  });

  it("refuses to initialize a workflow with a step that depends on a step it does not have", async () => {
    const workflows = shipOrder([{ name: "reserveStock" }, { name: "createShipment", dependsOn: ["chargeCard"] }]);

    await expect(workflows.initialize()).rejects.toThrow(/createShipment depending on chargeCard/);
  });

  it("refuses to initialize a workflow with steps that depend on each other, as they could never run", async () => {
    const workflows = shipOrder([
      { name: "reserveStock", dependsOn: [] },
      { name: "chargeCard", dependsOn: ["createShipment"] },
      { name: "createShipment", dependsOn: ["chargeCard"] },
      { name: "notifyCustomer", dependsOn: ["notifyCustomer"] },
    ]);

    await expect(workflows.initialize()).rejects.toThrow(/can never run.*chargeCard, createShipment, notifyCustomer/);
  });

  it("refuses to initialize a workflow with two steps of the same name, or with no steps", async () => {
    await expect(shipOrder([{ name: "reserveStock" }, { name: "reserveStock" }]).initialize()).rejects.toThrow(
      /more than one step named reserveStock/,
    );
    await expect(shipOrder([]).initialize()).rejects.toThrow(/has no steps/);
  });

  it("refuses to initialize a container that registers an existing version with different dependencies", async () => {
    const steps = [{ name: "reserveStock" }, { name: "chargeCard" }, { name: "createShipment" }];
    await shipOrder(steps).initialize();

    const changed = shipOrder([{ name: "reserveStock" }, { name: "chargeCard", dependsOn: [] }, { name: "createShipment" }]);

    await expect(changed.initialize()).rejects.toThrow(/shipOrder.*version 1.*different dependencies/);
  });

  it("accepts the same dependencies written in another way or order", async () => {
    await shipOrder([
      { name: "reserveStock" },
      { name: "chargeCard", dependsOn: [] },
      { name: "createShipment", dependsOn: ["reserveStock", "chargeCard"] },
    ]).initialize();

    const same = shipOrder([
      { name: "reserveStock", dependsOn: [] },
      { name: "chargeCard", dependsOn: [] },
      { name: "createShipment", dependsOn: ["chargeCard", "reserveStock", "chargeCard"] },
    ]);

    await expect(same.initialize()).resolves.toBeUndefined();
  });

  it("takes a version registered before dependencies were recorded as running its steps one after the other", async () => {
    await db
      .collection<{ _id: string; steps: string[] }>("workflow_definitions")
      .insertOne({ _id: "shipOrder@1", steps: ["reserveStock", "chargeCard"] });

    await expect(shipOrder([{ name: "reserveStock" }, { name: "chargeCard" }]).initialize()).resolves.toBeUndefined();
    await expect(shipOrder([{ name: "reserveStock" }, { name: "chargeCard", dependsOn: [] }]).initialize()).rejects.toThrow(
      /different dependencies/,
    );
  });

  function shipOrder(steps: { name: string; dependsOn?: string[] }[]) {
    return MongoWorkflows({ db, workflows: [{ name: "shipOrder", version: 1, steps: steps.map((step) => ({ ...step, run: () => {} })) }] });
  }
});
