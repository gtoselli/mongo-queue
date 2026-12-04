import type { Db, MongoClient } from "mongodb";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, NodeTracerProvider, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-node";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoWorkflows } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("trace workflows with OpenTelemetry", () => {
  const exporter = new InMemorySpanExporter();
  let client: MongoClient;
  let db: Db;
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    new NodeTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }).register();
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(() => {
    exporter.reset();
    db = client.db(randomDbName());
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("keeps every step of a workflow in the trace of the code that started it", async () => {
    const workflows = MongoWorkflows({
      db,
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
    const placeOrder = await trace.getTracer("test").startActiveSpan("placeOrder", async (span) => {
      await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
      span.end();
      return span;
    });
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => steps().length, { interval: 10 }).toBe(2);
    const workflowId = (await db.collection("workflows").findOne())?._id.toHexString();
    expect(steps().map((span) => span.spanContext().traceId)).toEqual([placeOrder.spanContext().traceId, placeOrder.spanContext().traceId]);
    expect(steps().map((span) => span.attributes)).toEqual(
      ["reserveStock", "createShipment"].map((step) =>
        expect.objectContaining({
          "mongo_queue.job.name": step,
          "mongo_queue.workflow.id": workflowId,
          "mongo_queue.workflow.name": "shipOrder",
          "mongo_queue.workflow.version": 1,
        }),
      ),
    );
  });

  it("logs the events of a workflow while the span they belong to is the active one", async () => {
    const logs: { message: string; spanId: string | undefined }[] = [];
    const record = (message: string, _context: object) => logs.push({ message, spanId: trace.getActiveSpan()?.spanContext().spanId });
    const workflows = MongoWorkflows({
      db,
      logger: { debug: record, info: record, warn: record, error: record },
      workflows: [{ name: "shipOrder", version: 1, steps: [{ name: "reserveStock", run: () => {} }] }],
    });
    await workflows.initialize();
    const placeOrder = await trace.getTracer("test").startActiveSpan("placeOrder", async (span) => {
      await inTransaction(client, (session) => workflows.start("shipOrder", { orderNumber: 42 }, { session }));
      span.end();
      return span;
    });
    const worker = workflows.work({ pollingIntervalMs: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => steps().length, { interval: 10 }).toBe(1);
    const step = steps()[0]?.spanContext().spanId;
    expect(logs.filter((log) => log.message.startsWith("workflow.") || log.message.startsWith("step."))).toEqual([
      { message: "workflow.started", spanId: placeOrder.spanContext().spanId },
      { message: "step.completed", spanId: step },
      { message: "workflow.completed", spanId: step },
    ]);
  });

  function steps() {
    return exporter.getFinishedSpans().filter((span) => span.name === "process workflow:shipOrder:1");
  }
});
