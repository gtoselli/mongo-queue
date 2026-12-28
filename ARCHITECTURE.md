# Architecture

Two packages, one on top of the other:

- **core** is a [job queue](packages/core/README.md): you enqueue a job, a worker runs it.
- **workflows** runs a [list of steps](packages/workflows/README.md) in the right order. Each step is a job of the queue.

Everything is stored in MongoDB. There is no other moving part.

A third package, **cli**, is a [command line](packages/cli/README.md) to look at the jobs and the workflows, and to retry the failed jobs. It reads and writes the same collections, so it only needs access to MongoDB.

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
| Group               | the `groupId` of a job            | A label on jobs to follow together. It is not stored anywhere else.       |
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

A `failed` job stays there until someone retries it, with `retryJob`, with `retryFailedJobs` or from the command line. The job goes back to `pending`, due now, and is no longer finished. It keeps its count of attempts and its failures, so it gets one more attempt: if that fails, the job is `failed` again. A job that is not `failed` is left as it is.

The steps of a workflow are jobs too, but retrying one does not bring its workflow back: the command line refuses the queues of the workflows, and retries the workflow instead.

### Batches

A worker can take many jobs in one go and run several handlers at once, or pass a whole batch to one handler: the [README of core](packages/core/README.md#batches-and-concurrency) tells how.

The worker claims a batch, runs it, saves all the completed jobs in a single write, then claims the next batch. This has three consequences:

- Every job of a batch is `running` from the claim, also while it waits for its turn. So that a waiting job is not given to another worker, `rescueAfterMs` is raised to the time a whole batch can take.
- If the process dies, the jobs of the batch that already ran but were not saved yet run again. A handler must cope with running twice, as it already must after any crash.
- When a worker stops, the handlers already running finish, and the jobs not started yet go back to `pending` without using an attempt.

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
  running --> failed: its time to finish has passed
  failed --> running: retried by hand
```

A workflow remembers when it was started (`startedAt`) and when it was completed or failed (`finishedAt`).

A definition can give its workflows a time to finish within. The workflow then keeps its `deadline`, and the workers, once a minute, fail the workflows still `running` after it: an index on the deadlines of the running workflows finds them. No step is the failed one.

### Retrying a failed workflow

A `failed` workflow stays there until someone retries it, with `retry` or from the command line. In a single transaction:

- the workflow goes back to `running`, no longer finished, and forgets the step that failed and why;
- the failed jobs of its steps are retried, so each gets one more attempt;
- the steps that were left behind are enqueued. A step is left behind when the last step it waited for finished after the workflow had failed: nothing new starts in a failed workflow, so that step was never enqueued.

A workflow with a time to finish within gets a new deadline, counted from the retry. If all its steps had finished after the first deadline, it is `completed` at once.

The times of the retries are kept in `manualRetries`, as for a job. The steps and their dependencies are read from `workflow_definitions`, so a process that does not know the definition, like the command line, can retry a workflow.

A step can also save its own data and complete itself in the same transaction, by calling `complete(session, result)`: its data and the progress of the workflow are then committed together, or not at all.

The command line shows the failed workflows and the steps of one workflow. Two indexes exist only for that: one on the failed workflows, and one on the `workflowId` in the payload of the jobs, to find the jobs of the steps of a workflow.

## Versions

Each version of a definition has its own queue (`workflow:shipOrder:1`). A workflow keeps the version it started with, so workflows in flight are not affected when a new version is deployed, as long as a process that knows the old version is still working.
