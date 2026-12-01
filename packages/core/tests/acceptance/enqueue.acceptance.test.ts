import { randomUUID } from "node:crypto";
import { type ClientSession, type Db, MongoClient } from "mongodb";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";

const MONGO_URI = process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true";

describe("enqueue inside a caller-owned transaction", () => {
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;

  beforeAll(async () => {
    client = await MongoClient.connect(MONGO_URI, { serverSelectionTimeoutMS: 2000 });
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    queue = MongoQueue({ db });
  });

  it("persists a job together with the application data when the transaction commits", async () => {
    await inTransaction(client, async (session) => {
      await db.collection("orders").insertOne({ number: 42 }, { session });
      await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
    });

    expect(await db.collection("orders").countDocuments()).toBe(1);
    expect(await db.collection("jobs").find().toArray()).toEqual([
      expect.objectContaining({
        queueName: "emails",
        name: "sendOrderConfirmation",
        payload: { orderNumber: 42 },
        status: "pending",
      }),
    ]);
  });

  it("persists several jobs enqueued in one call", async () => {
    await inTransaction(client, async (session) => {
      await queue.enqueue(
        "emails",
        [
          { name: "sendOrderConfirmation", payload: { orderNumber: 1 } },
          { name: "sendInvoice", payload: { orderNumber: 1 } },
        ],
        { session },
      );
    });

    const jobs = await db.collection("jobs").find().toArray();
    expect(jobs).toHaveLength(2);
    expect(jobs).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ queueName: "emails", name: "sendOrderConfirmation", status: "pending" }),
        expect.objectContaining({ queueName: "emails", name: "sendInvoice", status: "pending" }),
      ]),
    );
  });

  it("persists neither the job nor the application data when the transaction aborts", async () => {
    await expect(
      inTransaction(client, async (session) => {
        await db.collection("orders").insertOne({ number: 42 }, { session });
        await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
        throw new Error("order rejected");
      }),
    ).rejects.toThrow("order rejected");

    expect(await db.collection("orders").countDocuments()).toBe(0);
    expect(await db.collection("jobs").countDocuments()).toBe(0);
  });
});

function randomDbName() {
  return `test_${randomUUID().slice(0, 8)}`;
}

function inTransaction<T>(client: MongoClient, fn: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => fn(session)));
}
