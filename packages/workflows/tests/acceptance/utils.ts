import { randomUUID } from "node:crypto";
import { type ClientSession, MongoClient } from "mongodb";

export function connectMongo() {
  return MongoClient.connect(process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true", {
    serverSelectionTimeoutMS: 2000,
  });
}

export const TEST_DB_PREFIX = "test_workflows_";

export function randomDbName() {
  return `${TEST_DB_PREFIX}${randomUUID().slice(0, 8)}`;
}

export function inTransaction<T>(client: MongoClient, fn: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => fn(session)));
}
