import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ClientSession, MongoClient } from "mongodb";

export function connectMongo() {
  return MongoClient.connect(MONGO_URI, { serverSelectionTimeoutMS: 2000 });
}

export function randomDbName() {
  return `${TEST_DB_PREFIX}${randomUUID().slice(0, 8)}`;
}

export function randomConfigPath() {
  return join(tmpdir(), `mongo-queue-cli-${randomUUID()}`, "config.json");
}

export function inTransaction<T>(client: MongoClient, fn: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => fn(session)));
}

export function runCli(configPath: string, ...args: string[]) {
  return new Promise<{ exitCode: number; stdout: string; stderr: string }>((resolve) => {
    execFile(
      process.execPath,
      ["--conditions=@mongo-queue/source", join(import.meta.dirname, "../../src/main.ts"), ...args],
      { env: { ...process.env, MONGO_QUEUE_CONFIG: configPath } },
      (error, stdout, stderr) => resolve({ exitCode: error ? Number(error.code) : 0, stdout, stderr }),
    );
  });
}

export const MONGO_URI = process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true";

export const TEST_DB_PREFIX = "test_cli_";
