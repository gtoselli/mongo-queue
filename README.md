# mongo-queue

[![Pixel art of a mountain valley at sunrise, with a river running through a pine forest](docs/banner.jpeg)](https://mongo-queue-demo.gtoselli.workers.dev)

A transactional job queue and workflow engine backed by MongoDB.

**[⛵ Live demo](https://mongo-queue-demo.gtoselli.workers.dev)** · [Use cases](docs/use-cases.md) · [Core](packages/core/README.md) · [Workflows](packages/workflows/README.md) · [CLI](packages/cli/README.md)

[![CI](https://github.com/gtoselli/mongo-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/gtoselli/mongo-queue/actions/workflows/ci.yml)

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

How to enqueue, run and retry jobs, with all the options, is in the [README of core](packages/core/README.md).

## Why

mongo-queue keeps the jobs in the same database as your data, and you enqueue a job in the same transaction that writes your data. The two can never disagree: if the transaction commits, the job will run; if it aborts, the job never existed; and no worker sees the job before the commit.

So there is no order saved without its confirmation email, and no email sent for an order that was rolled back.

This is the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html), with the queue itself as the outbox: there is no outbox collection to write to and no relay to move messages into a broker. There is nothing else to run, only the MongoDB you already have.

See the [use cases](docs/use-cases.md) for real problems it solves, with the code: a webhook that arrives twice, a reminder for next week, a bulk action with its progress, an order fulfilled in several steps. You can also [play some of them live](https://mongo-queue-demo.gtoselli.workers.dev).

## Why not RabbitMQ, SQS or Kafka

A broker is a second system next to your database, and a write cannot be committed to both at once. If you save the order and then publish the message, a crash in between loses the message; the other way round, you publish a message for an order that was never saved. The usual fix is an outbox table and a relay that moves its rows to the broker, which is a queue in your database anyway.

A broker is also one more thing to run, secure, monitor and pay for. With mongo-queue a job is a document: you can query it, see why each attempt failed, retry it by hand and back it up with everything else.

A broker also only moves messages: to run several steps in order you still have to keep track of where each run is, in your database.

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

How to order the steps, pass results between them and change a workflow that is already running is in the [README of workflows](packages/workflows/README.md).

## Command line

A command line to look after the queues and the workflows from your terminal. It needs nothing deployed: only access to MongoDB.

```sh
mongo-queue context add acme-prod --uri "mongodb+srv://…" --db acme

mongo-queue status
mongo-queue jobs list --queue emails
mongo-queue jobs retry 6b2900cb5c5cfb62a5e20c89
mongo-queue workflows show 6b2900cb5c5cfb62a5e20c89
```

All the commands, with what they print, are in the [README of the command line](packages/cli/README.md).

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
- Jobs can be put in a group, to follow how many are done and which ones failed.
- A failed job is kept with the reason of each attempt, and can be retried.
- Workflow steps can run in parallel and depend on each other.
- Workflow definitions are versioned: workflows in flight keep the version they started with.
- A failed workflow can be retried: it goes on from the step that failed.
- A workflow can have a time to finish within, and fails when it has passed.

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
