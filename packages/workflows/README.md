# @mongo-queue/workflows

The workflows of [mongo-queue](../../README.md): a list of steps that run in the right order, each one a job of the [queue](../core/README.md).

It needs Node.js 24 or later, and MongoDB running as a replica set. The package is not published to npm yet, and the API can still change.

## Define the workflows

A workflow has a name, a version and its steps. You give all your workflows once, with the database:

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
```

`initialize` creates the collections with their indexes, and registers each version with its steps. Call it every time your application starts.

## The order of the steps

A step runs after the step written before it, unless it has a `dependsOn`:

- no `dependsOn`: the step waits for the step before it, and the first step waits for nothing;
- `dependsOn: []`: the step waits for nothing, so it starts with the workflow;
- `dependsOn: ["reserveStock", "chargeCard"]`: the step waits for all the steps named.

Steps that do not wait for each other run together. In the example, `reserveStock` and `chargeCard` start at once, `createShipment` waits for both, and `notifyCustomer` comes last.

`initialize` refuses a workflow with no steps, two steps with the same name, a step that depends on one that is not there, and steps that depend on each other in a circle. The name of a step cannot contain `.` or start with `$`.

## Start a workflow

Like a job, a workflow is started inside a transaction: if the transaction aborts, the workflow never existed.

```ts
await client.withSession((session) =>
  session.withTransaction(async () => {
    await db.collection("orders").insertOne({ orderNumber: 42 }, { session });
    await workflows.start("shipOrder", { orderNumber: 42 }, { session, idempotencyKey: "order-42" });
  }),
);
```

The second argument is the input, which every step receives. With an `idempotencyKey`, a second workflow with the same name and key is not started: `start` answers `{ started: false }`.

## Run the steps

```ts
const worker = workflows.work();
worker.start();

// when your application shuts down
await worker.stop();
```

`work` takes the same options as a [worker of the queue](../core/README.md#run-the-jobs), such as `maxAttempts`, `maxDurationMs` and `concurrency`: they hold for every step of every workflow.

A step receives the input and a context:

```ts
{
  name: "createShipment",
  dependsOn: ["reserveStock", "chargeCard"],
  run: async (order, { results, signal }) => {
    const { reservationId } = results.reserveStock;
    return createShipment(order, reservationId, { signal });
  },
}
```

- What a step returns is saved, and the steps after it find it in `results` under the name of the step.
- `signal` is aborted when the step takes longer than `maxDurationMs`.

A step can run more than once, after a failure or a crash, so it must cope with that.

## Complete a step in your transaction

A step that writes to the same database can complete itself in the same transaction as its writes, with its result. They are then committed together or not at all:

```ts
{
  name: "reserveStock",
  run: async (order, { complete }) => {
    await client.withSession((session) =>
      session.withTransaction(async () => {
        await db.collection("stock").updateOne({ sku: order.sku }, { $inc: { reserved: 1 } }, { session });
        await complete(session, { reservationId: "r-1" });
      }),
    );
  },
}
```

## When a step fails

A step is retried like any job. When it has no attempts left, the workflow is `failed`, with the step and the reason. The steps already running finish, but no new step starts.

A failed workflow stays failed until someone retries it:

```ts
await workflows.retry(workflowId); // { retried: true }
```

The workflow is `running` again and goes on from where it stopped: the step that failed gets one more attempt, and the steps already completed are not run again. If the step fails again, the workflow is `failed` again. A workflow that is not `failed` is left as it is.

The [command line](../cli/README.md#workflows) lists the failed workflows, shows what each step did and retries them.

If the process dies right when a step fails for good, its workflow is still `running`. A worker checks for this every minute, or every `reconcileIntervalMs`, and marks the workflow as `failed`.

## Give a workflow a time to finish within

A workflow can have a time to finish within, counted from its start:

```ts
{ name: "collectPayment", version: 1, finishWithinMs: 2 * 24 * 60 * 60 * 1000, steps: [...] }
```

A workflow still `running` when its time has passed is `failed`, with the reason and no failed step. As for any failed workflow, the steps already running finish and no new step starts.

- The workers check once a minute, or every `reconcileIntervalMs`: a workflow can fail up to that much later than its deadline.
- A workflow keeps the deadline it started with. Changing `finishWithinMs` holds for the workflows started afterwards, and needs no new version.
- A retried workflow gets its whole time again, counted from the retry.

## Change a workflow

The steps of a version cannot change: `initialize` refuses a version that is already registered with other steps, or other dependencies between them. What a step does inside `run` can change freely.

To change the steps, add the workflow again with the next version, and keep the old one for as long as it has workflows running:

```ts
workflows: [
  { name: "shipOrder", version: 1, steps: [...] },
  { name: "shipOrder", version: 2, steps: [...] },
],
```

`start` uses the newest version. A workflow keeps the version it started with.

## Logs and traces

`MongoWorkflows` takes a `logger` like [`MongoQueue`](../core/README.md#logs-and-traces), and logs the events of the jobs too. A workflow that fails is an error (`workflow.failed`). The type `WorkflowLogEvents` lists all the events.

With OpenTelemetry set up in your application, each step runs in a span of the trace that started the workflow.

## How it works

See [ARCHITECTURE](../../ARCHITECTURE.md#the-life-of-a-workflow) for the life of a workflow.
