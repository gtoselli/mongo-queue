import { type Db, MongoServerError } from "mongodb";
import type { Jobs } from "./types.ts";
import { DEFAULT_RETENTION_MS } from "./defaults.ts";
import { type Logger, SILENT_LOGGER } from "./logger.ts";

export async function applyMigrations(db: Db, schemaName: string, migrations: (() => Promise<void>)[], logger: Logger = SILENT_LOGGER) {
  const metadata = db.collection<{ _id: string; version: number }>("queue_metadata");
  const schema = await metadata.findOne({ _id: schemaName });
  for (const [index, migrate] of migrations.entries()) {
    if (index < (schema?.version ?? 0)) continue;
    await migrate();
    logger.info("migration.applied", { schemaName, version: index + 1 });
  }
  await metadata.updateOne({ _id: schemaName }, { $max: { version: migrations.length } }, { upsert: true });
}

export const MIGRATIONS = [
  createJobIndexes,
  createIdempotencyKeyIndex,
  orderPendingJobsIndex,
  createFailedJobsIndex,
  expireCompletedJobs,
  createGroupJobsIndex,
];

export const SCHEMA_VERSION = MIGRATIONS.length;

async function createJobIndexes(jobs: Jobs) {
  await jobs.createIndex({ queueName: 1, startAfter: 1 }, { name: "pending_jobs", partialFilterExpression: { status: "pending" } }, {});
  await jobs.createIndex({ queueName: 1, runningAt: 1 }, { name: "running_jobs", partialFilterExpression: { status: "running" } }, {});
}

async function createIdempotencyKeyIndex(jobs: Jobs) {
  await jobs.createIndex(
    { queueName: 1, name: 1, idempotencyKey: 1 },
    { name: "idempotency_keys", unique: true, partialFilterExpression: { idempotencyKey: { $exists: true } } },
    {},
  );
}

async function orderPendingJobsIndex(jobs: Jobs) {
  await jobs.createIndex(
    { queueName: 1, startAfter: 1, _id: 1 },
    { name: "pending_jobs_in_order", partialFilterExpression: { status: "pending" } },
    {},
  );
  await jobs.dropIndex("pending_jobs").catch((error: unknown) => {
    if (!(error instanceof MongoServerError) || error.codeName !== "IndexNotFound") throw error;
  });
}

async function createFailedJobsIndex(jobs: Jobs) {
  await jobs.createIndex({ queueName: 1 }, { name: "failed_jobs", partialFilterExpression: { status: "failed" } }, {});
}

async function expireCompletedJobs(jobs: Jobs) {
  await jobs.createIndex(
    { deleteAfter: 1 },
    { name: "expired_jobs", expireAfterSeconds: 0, partialFilterExpression: { status: "completed" } },
    {},
  );
  await jobs.updateMany(
    { status: "completed", deleteAfter: { $exists: false } },
    { $set: { deleteAfter: new Date(Date.now() + DEFAULT_RETENTION_MS) } },
  );
}

async function createGroupJobsIndex(jobs: Jobs) {
  await jobs.createIndex({ groupId: 1, status: 1 }, { name: "group_jobs", partialFilterExpression: { groupId: { $exists: true } } }, {});
}
