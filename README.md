# mongo-queue

![Pixel art of a mountain valley at sunrise, with a river running through a pine forest](docs/banner.jpeg)

A transactional job queue and workflow engine backed by MongoDB.

```ts
import { MongoQueue } from "@mongo-queue/core";

const queue = MongoQueue({ db });
await queue.initialize();

await client.withSession((session) =>
  session.withTransaction(async () => {
    await db.collection("orders").insertOne({ orderNumber: 42 }, { session });
    await queue.enqueue("emails", { name: "sendOrderConfirmation", payload: { orderNumber: 42 } }, { session });
  }),
);

queue.work("emails", async (job) => sendEmail(job.payload)).start();
```

## Why

mongo-queue keeps the jobs in the same database as your data, and you enqueue a job in the same transaction that writes your data. The two can never disagree: if the transaction commits, the job will run; if it aborts, the job never existed; and no worker sees the job before the commit.

So there is no order saved without its confirmation email, and no email sent for an order that was rolled back.

This is the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html), with the queue itself as the outbox: there is no outbox collection to write to and no relay to move messages into a broker. There is nothing else to run, only the MongoDB you already have.

## Why not RabbitMQ, SQS or Kafka

A broker is a second system next to your database, and a write cannot be committed to both at once. If you save the order and then publish the message, a crash in between loses the message; the other way round, you publish a message for an order that was never saved. The usual fix is an outbox table and a relay that moves its rows to the broker, which is a queue in your database anyway.

A broker is also one more thing to run, secure, monitor and pay for. With mongo-queue a job is a document: you can query it, see why it failed and back it up with everything else.

Use a broker when you need what a database queue is not good at:

- very high throughput: mongo-queue polls the database, and every job is a document to update;
- many independent consumers of the same message, or replaying past messages, which is what Kafka is for;
- messages between services that do not share a database.

## Workflows

A workflow is a list of steps, each one a job. A step runs after the step before it, unless it says what it depends on: steps that do not depend on each other run together.

```ts
import { MongoWorkflows } from "@mongo-queue/workflows";

const workflows = MongoWorkflows({
  db,
  workflows: [
    {
      name: "shipOrder",
      version: 1,
      steps: [
        { name: "reserveStock", run: (order) => reserveStock(order) },
        { name: "chargeCard", dependsOn: [], run: (order) => chargeCard(order) },
        {
          name: "createShipment",
          dependsOn: ["reserveStock", "chargeCard"],
          run: (order, { results }) => createShipment(order, results),
        },
        { name: "notifyCustomer", run: (order, { results }) => notifyCustomer(order, results) },
      ],
    },
  ],
});
await workflows.initialize();

await client.withSession((session) => session.withTransaction(() => workflows.start("shipOrder", { orderNumber: 42 }, { session })));

workflows.work().start();
```

What a step returns is saved and passed to the following steps. A step that fails is retried; when it runs out of attempts the workflow is marked as failed, with the step and the reason.

## Command line

A command line to look after the queues from your terminal. It needs nothing deployed: only access to MongoDB.

Save each server and database once, under a name, then pick the one to work on:

```sh
mongo-queue context add acme-prod --uri "mongodb+srv://…" --db acme
mongo-queue context add globex-prod --uri "mongodb+srv://…" --db globex
mongo-queue context use acme-prod

mongo-queue status
mongo-queue status --context globex-prod
```

`status` shows how many jobs each queue has, by status:

```
Context: acme-prod (database acme)
Schema version: 5

QUEUE     PENDING  RUNNING  COMPLETED  FAILED
emails          5        0        120       1
invoices        1        0         48       0
```

`jobs list` shows the jobs of a queue in one status: the failed ones unless you pass `--status`, the newest first, 20 unless you pass `--limit`.

```sh
mongo-queue jobs list --queue emails
```

```
ID                        NAME                   ATTEMPTS  FINISHED AT           REASON
6b2900cb5c5cfb62a5e20c89  sendOrderConfirmation         3  2026-03-01T09:05:02Z  Address rejected
```

`jobs show` prints one job with its payload and its life as a log: when it was enqueued, each attempt with how long it waited and ran, and why it failed.

```sh
mongo-queue jobs show 6b2900cb5c5cfb62a5e20c89
```

```
ID:        6b2900cb5c5cfb62a5e20c89
Queue:     emails
Name:      sendOrderConfirmation
Status:    completed
Attempts:  2

Payload:
{
  "orderNumber": 42
}

Lifecycle:
2026-03-01T09:00:00.400Z  enqueued
2026-03-01T09:00:00.412Z  attempt 1 started    waited 12ms
2026-03-01T09:00:02.412Z  attempt 1 failed     ran 2.0s     Provider is down
2026-03-01T09:00:03.500Z  attempt 2 started    waited 1.1s
2026-03-01T09:00:04.200Z  attempt 2 completed  ran 700ms

Finished 3.8s after it was enqueued
```

`jobs retry` makes a failed job run again, or all the failed jobs of a queue. A retried job gets one more attempt: if it fails, it is failed again.

```sh
mongo-queue jobs retry 6b2900cb5c5cfb62a5e20c89
mongo-queue jobs retry --queue emails
mongo-queue jobs retry --queue emails --yes
```

For a queue, it first says how many jobs it would retry, and in which context: it retries them only with `--yes`.

`workflows list` shows the workflows in one status, the failed ones unless you pass `--status`, and only those of one definition with `--name`. `workflows show` prints one workflow with its input, its steps drawn level by level, and what each step did:

```sh
mongo-queue workflows list
mongo-queue workflows show 6b2900cb5c5cfb62a5e20c89
```

```
Flow:
  1  ✔ reserveStock   ✔ chargeCard
  2  ✖ createShipment
  3  · notifyCustomer

  ✔ completed   ● running   ○ pending   ✖ failed   · not started

Steps:
STEP            STATUS       ATTEMPTS  STARTED AT                RAN    AFTER                     JOB
reserveStock    completed           1  2026-03-01T09:00:00.412Z  1.2s                             6b2900cb5c5cfb62a5e20c8a
chargeCard      completed           1  2026-03-01T09:00:00.500Z  700ms                            6b2900cb5c5cfb62a5e20c8b
createShipment  failed              3  2026-03-01T09:00:02.000Z  2.0s   chargeCard, reserveStock  6b2900cb5c5cfb62a5e20c8c
notifyCustomer  not started                                             createShipment

Failed at createShipment: Provider is down
```

The steps on the same level do not wait for each other. Each step is a job: pass its id to `jobs show` to see its attempts one by one.

All the commands, as `mongo-queue` prints them when called without one:

```
Usage: mongo-queue <command>

  context add <name> --uri <uri> --db <database>   Save a MongoDB server and database under a name
  context list                                     List the saved contexts
  context use <name>                               Make a context the current one
  context remove <name>                            Forget a context
  status                                           Show the jobs of each queue, by status
  jobs list --queue <queue> [--status <status>]    List the jobs of a queue, the failed ones unless told otherwise
  jobs show <id>                                   Show everything about one job, with its payload
  jobs retry <id>                                  Make a failed job run again
  jobs retry --queue <queue> --yes                 Make all the failed jobs of a queue run again
  workflows list [--status <status>]               List the workflows, the failed ones unless told otherwise
  workflows show <id>                              Show one workflow, with its input and what each step did

  status, jobs and workflows work on the current context, or on the one given with --context <name>
```

The contexts are kept in `~/.config/mongo-queue/config.json`, readable only by you: like `~/.kube/config`, it holds the connection strings as they are, passwords included.

Until the packages are published, run it from this repository with `pnpm cli` in place of `mongo-queue`.

## Features

- Jobs and workflows are created inside your transaction.
- Retries with exponential backoff, and a time limit for each attempt.
- Jobs left running by a worker that died are picked up again.
- A worker can take jobs in batches and run several at once.
- A handler can receive a whole batch, for APIs that take many items in one call.
- Idempotency keys: enqueue or start twice, run once.
- Jobs can be scheduled to start later, and are delivered in order.
- A handler can complete its job in the same transaction as its own writes, so they happen exactly once.
- Completed jobs are deleted after a retention, 30 days by default.
- Workflow steps can run in parallel and depend on each other.
- Workflow definitions are versioned: workflows in flight keep the version they started with.

## Requirements

- Node.js 24 or later.
- MongoDB running as a replica set, which transactions need.

The packages are not published to npm yet, and the API can still change.

## How it works

See [ARCHITECTURE.md](ARCHITECTURE.md) for the entities and the life of a job and of a workflow.

## Development

Start MongoDB, then run the tests:

```sh
docker compose -f docker-compose.test.yml up -d --wait
pnpm test
```
