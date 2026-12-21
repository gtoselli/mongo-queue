import type { Db, MongoClient } from "mongodb";
import { SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { InMemorySpanExporter, NodeTracerProvider, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-node";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MongoQueue } from "../../src/index.ts";
import { connectMongo, inTransaction, randomDbName } from "./utils.ts";

describe("trace jobs with OpenTelemetry", () => {
  const exporter = new InMemorySpanExporter();
  let client: MongoClient;
  let db: Db;
  let queue: ReturnType<typeof MongoQueue>;
  let workers: { stop: () => Promise<void> }[];

  beforeAll(async () => {
    new NodeTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }).register();
    client = await connectMongo();
  });

  afterAll(async () => {
    await client.close();
  });

  beforeEach(async () => {
    exporter.reset();
    db = client.db(randomDbName());
    queue = MongoQueue({ db });
    await queue.initialize();
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((worker) => worker.stop()));
  });

  it("runs the handler in a span that continues the trace of the code that enqueued the job", async () => {
    const { jobIds } = await trace.getTracer("test").startActiveSpan("placeOrder", async (span) => {
      const enqueued = await inTransaction(client, (session) =>
        queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }),
      );
      span.end();
      return enqueued;
    });
    const worker = queue.work(
      "emails",
      () => {
        trace.getTracer("test").startSpan("callEmailProvider").end();
      },
      { pollingIntervalMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => spanNames(), { interval: 10 }).toContain("process emails");
    const [send, callEmailProvider, process] = ["send emails", "callEmailProvider", "process emails"].map((name) => spanNamed(name));
    expect(new Set(exporter.getFinishedSpans().map((span) => span.spanContext().traceId)).size).toBe(1);
    expect(send?.parentSpanContext?.spanId).toBe(spanNamed("placeOrder")?.spanContext().spanId);
    expect(process?.parentSpanContext?.spanId).toBe(send?.spanContext().spanId);
    expect(callEmailProvider?.parentSpanContext?.spanId).toBe(process?.spanContext().spanId);
    expect(send).toEqual(
      expect.objectContaining({
        kind: SpanKind.PRODUCER,
        attributes: { "messaging.system": "mongo-queue", "messaging.destination.name": "emails", "messaging.operation.type": "send" },
      }),
    );
    expect(process).toEqual(
      expect.objectContaining({
        kind: SpanKind.CONSUMER,
        attributes: {
          "messaging.system": "mongo-queue",
          "messaging.destination.name": "emails",
          "messaging.operation.type": "process",
          "messaging.message.id": jobIds[0],
          "mongo_queue.job.name": "sendOrderConfirmation",
          "mongo_queue.job.attempt": 1,
        },
      }),
    );
  });

  it("marks the span of a failed attempt as an error and traces the retry in the same trace", async () => {
    await inTransaction(client, (session) => queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
    let calls = 0;
    const worker = queue.work(
      "emails",
      () => {
        calls++;
        if (calls === 1) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => spanNames().filter((name) => name === "process emails").length, { interval: 10 }).toBe(2);
    const attempts = exporter.getFinishedSpans().filter((span) => span.name === "process emails");
    expect(attempts.map((span) => span.attributes["mongo_queue.job.attempt"])).toEqual([1, 2]);
    expect(attempts.map((span) => span.status)).toEqual([
      { code: SpanStatusCode.ERROR, message: "Provider is down" },
      { code: SpanStatusCode.UNSET },
    ]);
    expect(attempts[0]?.events).toEqual([expect.objectContaining({ name: "exception" })]);
    expect(new Set(attempts.map((span) => span.parentSpanContext?.spanId))).toEqual(
      new Set([spanNamed("send emails")?.spanContext().spanId]),
    );
  });

  it("logs the events of a job while its span is the active one", async () => {
    const logs: { message: string; spanId: string | undefined }[] = [];
    const record = (message: string, _context: object) => logs.push({ message, spanId: trace.getActiveSpan()?.spanContext().spanId });
    const logged = MongoQueue({ db, logger: { debug: record, info: record, warn: record, error: record } });
    await inTransaction(client, (session) => logged.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
    let calls = 0;
    const worker = logged.work(
      "emails",
      () => {
        calls++;
        if (calls === 1) throw new Error("Provider is down");
      },
      { pollingIntervalMs: 10, retryDelayMs: 10 },
    );
    workers.push(worker);
    worker.start();

    await expect.poll(() => logs.map((log) => log.message), { interval: 10 }).toContain("job.completed");
    await expect.poll(() => spanNames().filter((name) => name === "process emails").length, { interval: 10 }).toBe(2);
    const [firstAttempt, secondAttempt] = exporter.getFinishedSpans().filter((span) => span.name === "process emails");
    expect(logs.filter((log) => log.message.startsWith("job"))).toEqual([
      { message: "jobs.enqueued", spanId: spanNamed("send emails")?.spanContext().spanId },
      { message: "job.claimed", spanId: firstAttempt?.spanContext().spanId },
      { message: "job.attempt_failed", spanId: firstAttempt?.spanContext().spanId },
      { message: "job.claimed", spanId: secondAttempt?.spanContext().spanId },
      { message: "job.completed", spanId: secondAttempt?.spanContext().spanId },
    ]);
  });

  it("traces a batch as one span linked to the traces of its jobs", async () => {
    const enqueuers = [];
    for (const name of ["placeFirstOrder", "placeSecondOrder"]) {
      enqueuers.push(
        await trace.getTracer("test").startActiveSpan(name, { root: true }, async (span) => {
          await inTransaction(client, (session) => queue.enqueue("emails", { name: "sendOrderConfirmation", payload: {} }, { session }));
          span.end();
          return span;
        }),
      );
    }
    const worker = queue.workBatch("emails", () => {}, { pollingIntervalMs: 10, batchSize: 10 });
    workers.push(worker);
    worker.start();

    await expect.poll(() => spanNames(), { interval: 10 }).toContain("process emails");
    const batch = spanNamed("process emails");
    expect(batch?.attributes).toEqual({
      "messaging.system": "mongo-queue",
      "messaging.destination.name": "emails",
      "messaging.operation.type": "process",
      "messaging.batch.message_count": 2,
    });
    expect(batch?.links.map((link) => link.context.traceId)).toEqual(enqueuers.map((span) => span.spanContext().traceId));
  });

  function spanNames() {
    return exporter.getFinishedSpans().map((span) => span.name);
  }

  function spanNamed(name: string) {
    return exporter.getFinishedSpans().find((span) => span.name === name);
  }
});
