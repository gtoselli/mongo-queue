import type { Db, MongoClient } from "mongodb";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows, type WorkflowLogger } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("log what the workflows do", () => {
  let client: MongoClient;
  let db: Db;
  let logs: { level: string; message: string; context: object }[];
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    db = client.db(randomDbName());
    logs = [];
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("logs the start of a workflow, each completed step and its completion", async () => {
    const workflows = MongoWorkflows({
      db,
      logger: recordingLogger(),
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            { name: "reserveStock", run: () => {} },
            { name: "createShipment", run: () => {} },
          ],
        },
      ],
    });
    await workflows.initialize();
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => logs.map((log) => log.message), { interval: 10 }).toContain("workflow.completed");
    const workflow = { workflowId: (await db.collection("workflows").findOne())?._id.toHexString(), name: "shipOrder", version: 1 };
    expect(workflowLogs()).toEqual([
      { level: "debug", message: "workflow.started", context: workflow },
      { level: "debug", message: "step.completed", context: { ...workflow, step: "reserveStock", jobId: expect.any(String) } },
      { level: "debug", message: "step.completed", context: { ...workflow, step: "createShipment", jobId: expect.any(String) } },
      { level: "info", message: "workflow.completed", context: workflow },
    ]);
    expect(logs).toContainEqual(expect.objectContaining({ message: "job.completed" }));
    expect(logs).toContainEqual({ level: "info", message: "migration.applied", context: { schemaName: "workflows-schema", version: 1 } });
  });

  it("logs a workflow that fails as an error, with the step and the reason", async () => {
    const workflows = MongoWorkflows({
      db,
      logger: recordingLogger(),
      workflows: [
        {
          name: "shipOrder",
          version: 1,
          steps: [
            {
              name: "reserveStock",
              run: () => {
                throw new Error("Out of stock");
              },
            },
          ],
        },
      ],
    });
    await workflows.initialize();
    await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
    const worker = workflows.work({ pollingIntervalMs: 10, maxAttempts: 1 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => logs.map((log) => log.message), { interval: 10 }).toContain("workflow.failed");
    const workflow = { workflowId: (await db.collection("workflows").findOne())?._id.toHexString(), name: "shipOrder", version: 1 };
    expect(workflowLogs()).toEqual([
      { level: "debug", message: "workflow.started", context: workflow },
      { level: "error", message: "workflow.failed", context: { ...workflow, failedStep: "reserveStock", reason: "Out of stock" } },
    ]);
  });

  function workflowLogs() {
    return logs.filter((log) => log.message.startsWith("workflow.") || log.message.startsWith("step."));
  }

  function recordingLogger(): WorkflowLogger {
    return {
      debug: (message, context) => logs.push({ level: "debug", message, context }),
      info: (message, context) => logs.push({ level: "info", message, context }),
      warn: (message, context) => logs.push({ level: "warn", message, context }),
      error: (message, context) => logs.push({ level: "error", message, context }),
    };
  }
});
