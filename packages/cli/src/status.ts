import { MongoClient } from "mongodb";
import { table } from "./table.ts";

export async function statusOf(context: { name: string; uri: string; db: string }) {
  const client = new MongoClient(context.uri, { serverSelectionTimeoutMS: 5000 });
  try {
    const db = client.db(context.db);
    const schema = await db.collection<{ _id: string; version: number }>("queue_metadata").findOne({ _id: "schema" });
    const counts = await db
      .collection("jobs")
      .aggregate<{ _id: { queueName: string; status: string }; jobs: number }>([
        { $group: { _id: { queueName: "$queueName", status: "$status" }, jobs: { $sum: 1 } } },
      ])
      .toArray();

    const queueNames = [...new Set(counts.map((count) => count._id.queueName))].toSorted();
    const rows = queueNames.map((queueName) => {
      const jobsByStatus = STATUSES.map(
        (status) => counts.find(({ _id }) => _id.queueName === queueName && _id.status === status)?.jobs ?? 0,
      );
      return [queueName, jobsByStatus].flat();
    });
    return [
      `Context: ${context.name} (database ${context.db})`,
      `Schema version: ${schema?.version ?? "none, the queue was never initialized here"}`,
      "",
      rows.length === 0 ? "No jobs" : table(["QUEUE", ...STATUSES.map((status) => status.toUpperCase())], rows),
    ].join("\n");
  } finally {
    await client.close();
  }
}

const STATUSES = ["pending", "running", "completed", "failed"];
