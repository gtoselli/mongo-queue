# @mongo-queue/core

The job queue of [mongo-queue](../../README.md): you enqueue a job in the same transaction that writes your data, and a worker runs it.

It needs Node.js 24 or later, and MongoDB running as a replica set. The package is not published to npm yet, and the API can still change.

## Set up

```ts
import { MongoQueue } from "@mongo-queue/core";

const queue = MongoQueue({ db });
await queue.initialize();
```

`initialize` creates the `jobs` collection with its indexes, and brings an older one up to date. Call it every time your application starts: it does nothing when there is nothing to do.

## Enqueue a job

A job has a name and a payload, and goes into a queue. It is always enqueued inside a transaction:

```ts
await client.withSession((session) =>
  session.withTransaction(async () => {
    await db.collection("orders").insertOne({ orderNumber: 42 }, { session });
    await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
  }),
);
```

If the transaction aborts, the job never existed, and no worker sees it before the commit.

`enqueue` also takes a list of jobs, and answers with what it did:

```ts
const { enqueued, duplicates, jobIds } = await queue.enqueue("emails", [first, second], { session });
```

A job can also have:

| Option           | What it does                                                                                             |
| ---------------- | -------------------------------------------------------------------------------------------------------- |
| `startAfter`     | The job is not run before this date. Without it, the job is due at once.                                 |
| `idempotencyKey` | A second job with the same queue, name and key is not enqueued: it is counted in `duplicates`.           |
| `retentionMs`    | How long the job is kept once it is completed: 30 days unless you set it, `Infinity` to keep it forever. |

## Run the jobs

A worker takes the jobs of one queue and passes them to a handler, the one that has been due for the longest first:

```ts
const worker = queue.work("emails", async (job, { signal }) => {
  await sendEmail(job.payload, { signal });
});
worker.start();

// when your application shuts down
await worker.stop();
```

- The handler returns: the job is `completed`.
- The handler throws, or takes longer than `maxDurationMs`: the attempt failed. The job is tried again after a delay, until it has no attempts left: then it is `failed`.

When an attempt takes too long, `signal` is aborted: pass it to what the handler calls, so that the work really stops. A handler can run more than once, after a failure or a crash, so it must cope with that.

`stop` waits for the handlers that are running.

The options of a worker, as the third argument of `work`:

| Option              | Default    | What it is                                                                                   |
| ------------------- | ---------- | -------------------------------------------------------------------------------------------- |
| `pollingIntervalMs` | 1 second   | How long the worker waits before it looks again, when it found no job.                       |
| `maxAttempts`       | 3          | How many times a job is tried before it is `failed`.                                         |
| `retryDelayMs`      | 1 second   | How long a job waits after its first failed attempt.                                         |
| `backoffMultiplier` | 2          | How much longer it waits after each further failure: 1 second, then 2, then 4.               |
| `maxDurationMs`     | 1 minute   | How long an attempt can take.                                                                |
| `rescueAfterMs`     | 5 minutes  | After how long a job still `running` is taken as left behind by a worker that died.          |
| `rescuerIntervalMs` | 10 seconds | How often the worker looks for such jobs.                                                    |
| `batchSize`         | 1          | How many jobs the worker takes in one go.                                                    |
| `concurrency`       | 1          | How many handlers of a batch run at the same time.                                           |
| `onJobFailed`       |            | A function called with the job and the reason when a job is `failed`, with no attempts left. |

## Complete a job in your transaction

A handler that writes to the same database can complete its job in the same transaction as its writes. They are then committed together or not at all, so the writes happen exactly once:

```ts
queue.work("shipping", async (job, { markAsCompleted }) => {
  await client.withSession((session) =>
    session.withTransaction(async () => {
      await db.collection("shipments").insertOne({ order: job.payload }, { session });
      await markAsCompleted(session);
    }),
  );
});
```

## Batches and concurrency

By default a worker handles one job at a time. Two options change that:

```ts
queue.work("emails", (job) => sendEmail(job.payload), { batchSize: 100, concurrency: 10 });
```

- `batchSize` is how many jobs the worker takes in one go. Fewer trips to the database, so more jobs per second.
- `concurrency` is how many handlers of a batch run at the same time. With 1, the jobs of a batch run in order; with more, they do not.

Every job of a batch is `running` from the moment it is taken, also while it waits for its turn. So `rescueAfterMs` is raised to the time a whole batch can take: `batchSize` divided by `concurrency`, times `maxDurationMs`. With `batchSize: 100` and nothing else, that is 100 minutes before the jobs of a worker that died are picked up again: lower `maxDurationMs` or raise `concurrency` to shorten it. A `rescueAfterMs` you set yourself is refused if it is shorter than that.

To do even more in parallel, start more workers. [ARCHITECTURE](../../ARCHITECTURE.md#batches) tells what happens to a batch when a process dies or stops.

## Handle a batch in one call

Some APIs take many items in one call. `workBatch` passes the whole batch to the handler, in order, instead of one job at a time:

```ts
queue.workBatch(
  "emails",
  async (jobs, { signal }) => {
    const response = await fetch("https://api.example.com/emails/batch", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(jobs.map((job) => ({ id: job.id, email: job.payload }))),
      signal,
    });
    if (!response.ok) throw new Error(`The email API answered ${response.status}`);
    const { rejected } = await response.json();
    return { failed: rejected };
  },
  { batchSize: 100 },
);
```

- The handler returns nothing: every job of the batch is `completed`.
- It returns the jobs that failed, as `{ id, reason }`: those fail and the others are `completed`. Here the API answers with the emails it rejected.
- It throws, or takes longer than `maxDurationMs`: every job of the batch fails.

A job that fails is retried or marked `failed` like any other job, with its own count of attempts. `batchSize` is 1 unless you set it, and there is no `concurrency`: a batch is one call.

## Look at the jobs and retry the failed ones

```ts
const [job] = await queue.getJobs([jobId]);
// { id, name, payload, status, attempts, enqueuedAt, finishedAt, latestFailureReason }

for await (const failed of queue.getFailedJobs("emails")) console.log(failed.id, failed.latestFailureReason);

await queue.retryJob(jobId); // { retried: true }
await queue.retryFailedJobs("emails"); // { retried: 12 }
```

A `failed` job is kept until someone retries it. A retried job gets one more attempt: if that fails, the job is `failed` again. A job that is not `failed` is left as it is. `retryJob` also takes a session, to retry a job inside your transaction.

The [command line](../cli/README.md) does the same from a terminal.

## Follow a group of jobs

Jobs enqueued with the same `groupId` can be followed together, for example to show how far a bulk operation has got:

```ts
await queue.enqueue("orders", jobs, { session, groupId: "import-7" });

await queue.countGroupJobs("import-7");
// { pending: 0, running: 0, completed: 78, failed: 2 }

for await (const job of queue.getGroupJobs("import-7", { status: "failed" })) console.log(job.payload, job.latestFailureReason);
```

You choose the id. Without a `status`, `getGroupJobs` returns all the jobs of the group, in no particular order.

A group is only a label on its jobs, and has no status of its own:

- It has nothing left to do when no job is `pending` or `running`. Enqueue all its jobs in one transaction, or it can look finished before the last ones arrive.
- A job that fails does not stop the others. Once retried, it is counted as `pending` again.
- Its jobs can be in different queues.
- A job skipped as a duplicate stays in the group it was first enqueued with, if any.
- Completed jobs are no longer counted once they are deleted, after their retention.
- A group nobody has enqueued jobs for has all the counts at 0.

## Logs and traces

`MongoQueue` logs nothing unless you give it a logger: an object with `debug`, `info`, `warn` and `error`, each called with the name of an event and its details.

```ts
const queue = MongoQueue({
  db,
  logger: {
    debug: (event, details) => console.debug(event, details),
    info: (event, details) => console.info(event, details),
    warn: (event, details) => console.warn(event, details),
    error: (event, details) => console.error(event, details),
  },
});
```

A failed attempt is a warning (`job.attempt_failed`), a job with no attempts left is an error (`job.failed`). The type `LogEvents` lists all the events.

With OpenTelemetry set up in your application, the handler runs in a span that continues the trace of the code that enqueued the job.

## How it works

See [ARCHITECTURE](../../ARCHITECTURE.md) for the life of a job, and what a job remembers.
