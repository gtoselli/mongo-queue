import type { Db, MongoClient } from "mongodb";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows, SCHEMA_VERSION } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("initialize the workflows schema", () => {
  let client: MongoClient;
  let db: Db;

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
  });

  it("brings the schema to the current version when many instances initialize at once", async () => {
    const containers = Array.from({ length: 10 }, () => MongoWorkflows({ db, workflows: [] }));

    await Promise.all(containers.map((container) => container.initialize()));

    expect(await db.collection<{ _id: string }>("queue_metadata").findOne({ _id: "workflows-schema" })).toEqual(
      expect.objectContaining({ version: SCHEMA_VERSION }),
    );
  });

  it("leaves a schema created by a newer version untouched", async () => {
    await db
      .collection<{ _id: string; version: number }>("queue_metadata")
      .insertOne({ _id: "workflows-schema", version: SCHEMA_VERSION + 1 });

    await MongoWorkflows({ db, workflows: [] }).initialize();

    expect(await db.collection<{ _id: string }>("queue_metadata").findOne({ _id: "workflows-schema" })).toEqual(
      expect.objectContaining({ version: SCHEMA_VERSION + 1 }),
    );
    expect(await secondaryIndexes()).toEqual([]);
  });

  it("serves the workflows' queries from indexes", async () => {
    const workflows = MongoWorkflows({
      db,
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => {} }] }],
    });
    await workflows.initialize();
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session, idempotencyKey: "order-42" }));

    const worker = workflows.work({ pollingIntervalMs: 10, reconcileIntervalMs: 10 });
    worker.start();
    await expect.poll(async () => (await db.collection("workflows").findOne())?.["status"], { interval: 10 }).toBe("completed");
    await worker.stop();

    const indexes = await secondaryIndexes();
    expect(indexes).not.toEqual([]);
    expect(indexes.filter((index) => index.uses === 0)).toEqual([{ name: "failed_workflows", uses: 0 }]);
    expect(indexes.map((index) => index.name)).toContain("deadlines");
  });

  it("creates the indexes that the command line reads the failed workflows and the steps of a workflow from", async () => {
    await MongoWorkflows({ db, workflows: [] }).initialize();

    expect(await db.collection("workflows").indexes()).toContainEqual(
      expect.objectContaining({ name: "failed_workflows", key: { status: 1, _id: 1 }, partialFilterExpression: { status: "failed" } }),
    );
    expect(await db.collection("jobs").indexes()).toContainEqual(
      expect.objectContaining({
        name: "workflow_steps",
        key: { "payload.workflowId": 1 },
        partialFilterExpression: { "payload.workflowId": { $exists: true } },
      }),
    );
  });

  async function secondaryIndexes() {
    const stats = await db
      .collection("workflows")
      .aggregate<{ name: string; accesses: { ops: number } }>([{ $indexStats: {} }])
      .toArray()
      .catch(() => []);
    return stats.filter((index) => index.name !== "_id_").map((index) => ({ name: index.name, uses: index.accesses.ops }));
  }
});
