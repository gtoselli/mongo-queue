# Architecture

Two packages, one on top of the other:

- **core** is a job queue: you enqueue a job, a worker runs it.
- **workflows** runs a list of steps in the right order. Each step is a job of the queue.

Everything is stored in MongoDB. There is no other moving part.

A third package, **cli**, is a command line to look at the jobs and retry the failed ones. It reads and writes the same collections, so it only needs access to MongoDB.

```mermaid
flowchart LR
  app[Your application] -->|start| workflows
  app -->|enqueue| core
  workflows -->|one job per step| core
  core --> jobs[(jobs)]
  workflows --> instances[(workflows)]
  workflows --> definitions[(workflow_definitions)]
```

## Entities

| Entity              | Where it lives                    | What it is                                                                |
| ------------------- | --------------------------------- | ------------------------------------------------------------------------- |
| Job                 | `jobs` collection                 | Something to do once: a queue name, a name, a payload and a status.       |
| Queue               | the `queueName` of a job          | A name that groups jobs. It is not stored anywhere else.                  |
| Worker              | your process                      | A loop that takes the jobs of one queue and passes them to a handler.     |
| Workflow definition | your code                         | A name, a version and a list of steps. Each step has a `run` function.    |
| Registered version  | `workflow_definitions` collection | The step names and dependencies of a version, so that they cannot change. |
| Workflow            | `workflows` collection            | One run of a definition: its input, its status and the results so far.    |

The `queue_metadata` collection only remembers which migrations were applied.

## The life of a job

```mermaid
stateDiagram-v2
  [*] --> pending: enqueue
  pending --> running: a worker claims it
  running --> completed: the handler returns
  running --> pending: the handler fails, attempts left
  running --> failed: the handler fails, no attempts left
  failed --> pending: retried by hand
  completed --> [*]: deleted after its retention
```

1. **Enqueue.** The job is written as `pending` inside your transaction: if your transaction aborts, the job never existed. With an `idempotencyKey`, a second enqueue of the same job is ignored.
2. **Claim.** A worker takes the pending job that has been due for the longest, marks it `running` and counts one more attempt. Two workers never get the same job.
3. **Run.** The handler receives the job. If it takes longer than `maxDurationMs`, the attempt counts as failed.
4. **Outcome.**
   - It returns: the job is `completed`.
   - It throws and there are attempts left: the job goes back to `pending`, to start after a delay that doubles at every failure.
   - It throws on the last attempt: the job is `failed` and `onJobFailed` is called.
5. **Clean up.** A completed job is deleted by MongoDB once its retention (30 days by default) has passed. A failed job is kept.

If a worker dies in the middle of a job, the job stays `running`. Every worker also looks for jobs that have been running for longer than `rescueAfterMs` and puts them back to `pending`, or to `failed` if they have no attempts left.

### What a job remembers

A job keeps the times of its life, so that it can be read afterwards as a log:

| Field                 | When it is written                                                                     |
| --------------------- | -------------------------------------------------------------------------------------- |
| `enqueuedAt`          | When the job is enqueued.                                                              |
| `runningAt`           | At every claim: when the latest attempt started.                                       |
| `failures`            | At every failed attempt, one more entry: the attempt, when it started and failed, why. |
| `latestFailureReason` | At every failed attempt: why the latest one failed.                                    |
| `finishedAt`          | When the job is `completed`, or `failed` for good. Not when an attempt fails.          |
| `manualRetries`       | At every retry by hand, one more time.                                                 |

`getJobs` and `getFailedJobs` return `enqueuedAt`, `finishedAt` and `latestFailureReason`. The history of the failures and of the retries is in the document, and `mongo-queue jobs show` prints it:

```
Lifecycle:
2026-03-01T09:00:00.400Z  enqueued
2026-03-01T09:00:00.412Z  attempt 1 started    waited 12ms
2026-03-01T09:00:02.412Z  attempt 1 failed     ran 2.0s      Provider is down
2026-03-01T11:10:02.412Z  retried by hand      after 2h 10m
2026-03-01T11:10:02.424Z  attempt 2 started    waited 12ms
2026-03-01T11:10:03.124Z  attempt 2 completed  ran 700ms
```

Only the failed attempts are kept as a list: the attempt that completes is told by `runningAt` and `finishedAt`.

### Retrying a failed job

A `failed` job stays there until someone retries it:

```ts
await queue.retryJob(jobId); // { retried: true }
await queue.retryFailedJobs("emails"); // { retried: 12 }
```

The job goes back to `pending`, due now, and is no longer finished. It keeps its count of attempts and its failures, so it gets one more attempt: if that fails, the job is `failed` again. A job that is not `failed` is left as it is.

The steps of a workflow are jobs too, but retrying one does not bring its workflow back: the command line refuses the queues of the workflows.

### Batches and concurrency

By default a worker handles one job at a time. Two options change that:

```ts
queue.work("emails", (job) => sendEmail(job.payload), { batchSize: 100, concurrency: 10 });
```

- `batchSize` is how many jobs the worker claims in one go. Fewer trips to the database, so more jobs per second.
- `concurrency` is how many handlers of a batch run at the same time. With 1, the jobs of a batch run in order; with more, they do not.

The worker claims a batch, runs it, saves all the completed jobs in a single write, then claims the next batch. This has three consequences:

- Every job of a batch is `running` from the claim, also while it waits for its turn. So that a waiting job is not given to another worker, `rescueAfterMs` is raised to the time a whole batch can take: `batchSize` divided by `concurrency`, times `maxDurationMs`. With `batchSize: 100` and nothing else, that is 100 minutes before the jobs of a dead worker are picked up again: lower `maxDurationMs` or raise `concurrency` to shorten it. A `rescueAfterMs` you set yourself is refused if it is shorter than that.
- If the process dies, the jobs of the batch that already ran but were not saved yet run again. A handler must cope with running twice, as it already must after any crash.
- When a worker stops, the handlers already running finish, and the jobs not started yet go back to `pending` without using an attempt.

To do even more in parallel, start more workers.

### Handling a batch in one call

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

## The life of a workflow

A definition lists the steps. A step runs after the step before it, unless it says what it depends on:

```mermaid
flowchart LR
  reserveStock --> createShipment
  chargeCard --> createShipment
  createShipment --> notifyCustomer
```

Here `reserveStock` and `chargeCard` depend on nothing and run together, `createShipment` waits for both, and `notifyCustomer` comes last.

```mermaid
sequenceDiagram
  participant App as Your application
  participant W as workflows
  participant Q as jobs
  participant Worker
  App->>W: start("shipOrder", input)
  W->>Q: enqueue reserveStock, chargeCard
  Worker->>Q: claim reserveStock
  Worker->>W: reserveStock done, save its result
  Note over W,Q: createShipment still waits for chargeCard
  Worker->>Q: claim chargeCard
  Worker->>W: chargeCard done, save its result
  W->>Q: enqueue createShipment
  Worker->>Q: claim createShipment
  W->>Q: enqueue notifyCustomer
  Worker->>Q: claim notifyCustomer
  Worker->>W: all steps done, workflow completed
```

1. **Start.** Inside your transaction, a workflow is written as `running` and the steps that depend on nothing are enqueued. The newest version of the definition is used.
2. **Run a step.** The worker reads the workflow and calls `run` with the input and the results of the steps completed so far.
3. **Complete a step.** In a single transaction: the step is added to the completed ones, its result is saved, the steps that were only waiting for it are enqueued, and its job is marked `completed`. When every step is completed, the workflow is `completed`.
4. **Fail.** A step is retried like any job. When its job is `failed`, the workflow becomes `failed` with the step and the reason. The steps already running finish, but no new step starts.

```mermaid
stateDiagram-v2
  [*] --> running: start
  running --> completed: every step is completed
  running --> failed: a step has no attempts left
```

A step can also save its own data and complete itself in the same transaction, by calling `complete(session, result)`: its data and the progress of the workflow are then committed together, or not at all.

### Looking at a workflow

The command line reads the workflows from the same collections:

```sh
mongo-queue workflows list
mongo-queue workflows list --status running --name shipOrder
mongo-queue workflows show 6b2900cb5c5cfb62a5e20c89
```

`workflows list` shows the failed workflows unless told otherwise, with the step that failed and why. `workflows show` prints one line for each step, with what it did and after which steps it runs:

```
Steps:
STEP            STATUS       RAN    ATTEMPTS  AFTER                     JOB ID
reserveStock    completed    1.2s          1                            6b2900cb5c5cfb62a5e20c8a
chargeCard      completed    700ms         1                            6b2900cb5c5cfb62a5e20c8b
createShipment  failed       2.0s          3  chargeCard, reserveStock  6b2900cb5c5cfb62a5e20c8c
notifyCustomer  not started                   createShipment

Failed at createShipment: Provider is down
See its attempts with: mongo-queue jobs show 6b2900cb5c5cfb62a5e20c8c
```

A step with nothing under `AFTER` starts at once. The last line is there only for a failed workflow: each step is a job, and `jobs show` prints the attempts of that job one by one.

Two indexes exist only for these commands: one on the failed workflows, and one on the `workflowId` in the payload of the jobs, to find the jobs of the steps of a workflow.

## Versions

Each version of a definition has its own queue (`workflow:shipOrder:1`). A workflow keeps the version it started with, so workflows in flight are not affected when a new version is deployed, as long as a process that knows the old version is still working.
