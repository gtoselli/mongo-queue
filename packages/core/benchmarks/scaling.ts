import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { setTimeout as sleep } from "node:timers/promises";
import { MongoClient } from "mongodb";
import { MongoQueue } from "../src/index.ts";

const URI = process.env["MONGO_URI"] ?? "mongodb://localhost:27117/?directConnection=true";
const JOBS = 20000;
const BATCH_SIZE = Number(process.env["BATCH_SIZE"] ?? 1);

if (process.argv[2] === "child") {
  const client = await MongoClient.connect(URI);
  const queue = MongoQueue({ db: client.db(process.argv[3]) });
  const workers = Array.from({ length: Number(process.argv[4]) }, () =>
    queue.work("bench", () => {}, { pollingIntervalMs: 10, batchSize: BATCH_SIZE }),
  );
  process.on("message", async (message) => {
    if (message === "go") for (const worker of workers) worker.start();
    if (message === "stop") {
      await Promise.all(workers.map((worker) => worker.stop()));
      await client.close();
      process.exit(0);
    }
  });
  process.send?.("ready");
} else {
  const rows = [];
  for (const [processes, workersEach] of [
    [1, 1],
    [1, 4],
    [1, 8],
    [1, 16],
    [1, 32],
    [4, 8],
  ] as const) {
    rows.push(await run(processes, workersEach));
  }
  console.table(rows);
}

async function run(processes: number, workersEach: number) {
  const durations: Record<string, { count: number; total: number }> = {};
  const client = await MongoClient.connect(URI, { monitorCommands: true });
  client.on("commandSucceeded", (event) => {
    const entry = (durations[event.commandName] ??= { count: 0, total: 0 });
    entry.count++;
    entry.total += event.duration;
  });
  const dbName = `bench_core_${randomUUID().slice(0, 8)}`;
  const db = client.db(dbName);
  const queue = MongoQueue({ db });
  await queue.initialize();
  for (let enqueued = 0; enqueued < JOBS; enqueued += 1000) {
    const batch = Array.from({ length: 1000 }, () => ({ name: "noop", payload: {} }));
    await client.withSession((session) => session.withTransaction(() => queue.enqueue("bench", batch, { session })));
  }
  const conflicts = async () => {
    const status = await db.admin().serverStatus();
    const value: unknown = status["metrics"]?.operation?.writeConflicts;
    return typeof value === "number" ? value : 0;
  };
  const conflictsBefore = await conflicts();
  for (const key of Object.keys(durations)) delete durations[key];

  let seconds: number;
  let elu = "-";
  let claimMs = "-";
  let completeMs = "-";
  if (processes === 1) {
    let handled = 0;
    const done = Promise.withResolvers<void>();
    const workers = Array.from({ length: workersEach }, () =>
      queue.work(
        "bench",
        () => {
          if (++handled === JOBS) done.resolve();
        },
        { pollingIntervalMs: 10, batchSize: BATCH_SIZE },
      ),
    );
    const eluBefore = performance.eventLoopUtilization();
    const startedAt = performance.now();
    for (const worker of workers) worker.start();
    await done.promise;
    seconds = (performance.now() - startedAt) / 1000;
    elu = performance.eventLoopUtilization(eluBefore).utilization.toFixed(2);
    await Promise.all(workers.map((worker) => worker.stop()));
    claimMs = ((durations["findAndModify"]?.total ?? 0) / (durations["findAndModify"]?.count ?? 1)).toFixed(2);
    completeMs = ((durations["update"]?.total ?? 0) / (durations["update"]?.count ?? 1)).toFixed(2);
  } else {
    const children = Array.from({ length: processes }, () => fork(import.meta.filename, ["child", dbName, String(workersEach)]));
    await Promise.all(children.map((child) => new Promise((resolve) => child.once("message", resolve))));
    const startedAt = performance.now();
    for (const child of children) child.send("go");
    while ((await db.collection("jobs").countDocuments({ status: "completed" })) < JOBS) await sleep(20);
    seconds = (performance.now() - startedAt) / 1000;
    for (const child of children) child.send("stop");
    await Promise.all(children.map((child) => new Promise((resolve) => child.once("exit", resolve))));
  }
  const row = {
    processes,
    "workers each": workersEach,
    "jobs/s": Math.round(JOBS / seconds),
    "event loop": elu,
    "claim ms": claimMs,
    "complete ms": completeMs,
    "write conflicts": (await conflicts()) - conflictsBefore,
  };
  await db.dropDatabase();
  await client.close();
  return row;
}
