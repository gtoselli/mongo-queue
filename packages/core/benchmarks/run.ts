import { randomUUID } from "node:crypto";
import { createHistogram } from "node:perf_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { type Db, MongoClient } from "mongodb";
import { MongoQueue } from "../src/index.ts";

const client = await MongoClient.connect(process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true");

console.log("Throughput: 5000 jobs already in the queue, handler does nothing");
console.table(await throughputByWorkers([1, 2, 4, 8, 16], 5000));

console.log("Pickup latency: one job at a time on an idle queue, from the commit of the enqueue to the start of the handler");
console.table(await pickupLatencyByPollingInterval([1000, 100, 10], 30));

await client.close();

async function throughputByWorkers(workerCounts: number[], jobCount: number) {
  const rows = [];
  for (const workerCount of workerCounts) {
    rows.push(
      await inFreshDb(async (db) => {
        const queue = MongoQueue({ db });
        await queue.initialize();
        for (let enqueued = 0; enqueued < jobCount; enqueued += 1000) {
          const batch = Array.from({ length: Math.min(1000, jobCount - enqueued) }, () => ({ name: "noop", payload: {} }));
          await client.withSession((session) => session.withTransaction(() => queue.enqueue("bench", batch, { session })));
        }
        let handled = 0;
        const allHandled = Promise.withResolvers<void>();
        const workers = Array.from({ length: workerCount }, () =>
          queue.work(
            "bench",
            () => {
              handled++;
              if (handled === jobCount) allHandled.resolve();
            },
            { pollingIntervalMs: 10 },
          ),
        );

        const startedAt = performance.now();
        for (const worker of workers) worker.start();
        await allHandled.promise;
        await Promise.all(workers.map((worker) => worker.stop()));
        const seconds = (performance.now() - startedAt) / 1000;

        return {
          workers: workerCount,
          "jobs/s": Math.round(jobCount / seconds),
          "handler calls": handled,
          completed: await db.collection("jobs").countDocuments({ status: "completed" }),
        };
      }),
    );
  }
  return rows;
}

async function pickupLatencyByPollingInterval(pollingIntervals: number[], jobCount: number) {
  const rows = [];
  for (const pollingIntervalMs of pollingIntervals) {
    rows.push(
      await inFreshDb(async (db) => {
        const queue = MongoQueue({ db });
        await queue.initialize();
        const microseconds = createHistogram();
        let enqueuedAt = 0;
        let handled = Promise.withResolvers<void>();
        const worker = queue.work(
          "bench",
          () => {
            microseconds.record(Math.max(1, Math.round((performance.now() - enqueuedAt) * 1000)));
            handled.resolve();
          },
          { pollingIntervalMs },
        );
        worker.start();

        for (let job = 0; job < jobCount; job++) {
          await sleep(Math.random() * pollingIntervalMs);
          handled = Promise.withResolvers<void>();
          await client.withSession((session) =>
            session.withTransaction(() => queue.enqueue("bench", { name: "noop", payload: {} }, { session })),
          );
          enqueuedAt = performance.now();
          await handled.promise;
        }
        await worker.stop();

        return {
          pollingIntervalMs,
          "p50 ms": Math.round(microseconds.percentile(50) / 1000),
          "p95 ms": Math.round(microseconds.percentile(95) / 1000),
          "max ms": Math.round(microseconds.max / 1000),
        };
      }),
    );
  }
  return rows;
}

async function inFreshDb<T>(run: (db: Db) => Promise<T>) {
  const db = client.db(`bench_core_${randomUUID().slice(0, 8)}`);
  try {
    return await run(db);
  } finally {
    await db.dropDatabase();
  }
}
