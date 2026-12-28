import type { Db, MongoClient } from "mongodb";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue, SCHEMA_VERSION } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("initialize the database schema", () => {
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
    const instances = Array.from({ length: 10 }, () => MongoQueue({ db }));

    await Promise.all(instances.map((instance) => instance.initialize()));

    expect(await db.collection("queue_metadata").find().toArray()).toEqual([expect.objectContaining({ version: SCHEMA_VERSION })]);
  });

  it("leaves a schema created by a newer version untouched", async () => {
    await db.collection<{ _id: string; version: number }>("queue_metadata").insertOne({ _id: "schema", version: SCHEMA_VERSION + 1 });

    await MongoQueue({ db }).initialize();

    expect(await db.collection("queue_metadata").find().toArray()).toEqual([expect.objectContaining({ version: SCHEMA_VERSION + 1 })]);
    expect(await secondaryIndexes()).toEqual([]);
  });

  it("serves the queries of the worker, of the failed jobs lookup and of the groups from indexes", async () => {
    const queue = MongoQueue({ db });
    await queue.initialize();
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        { name: "sendOrderConfirmation", payload: { orderNumber: 42 }, idempotencyKey: "order-42" },
        { session, groupId: "import-7" },
      );
    });
    const handled = Promise.withResolvers<void>();

    const worker = queue.work("emails", () => handled.resolve(), { pollingIntervalMs: 10 });
    worker.start();
    await handled.promise;
    await worker.stop();
    await queue.getFailedJobs("emails").next();
    await queue.countGroupJobs("import-7");

    const indexes = await secondaryIndexes();
    expect(indexes).not.toEqual([]);
    expect(indexes.filter((index) => index.uses === 0)).toEqual([]);
  });

  async function secondaryIndexes() {
    const stats = await db
      .collection("jobs")
      .aggregate<{ name: string; accesses: { ops: number } }>([{ $indexStats: {} }])
      .toArray()
      .catch(() => []);
    return stats.filter((index) => index.name !== "_id_").map((index) => ({ name: index.name, uses: index.accesses.ops }));
  }
});
