# Use cases

Problems you may already have, and how to solve them with mongo-queue. Each one stands on its own.

| You want to…                                                | Look at                                                      | It uses               |
| ----------------------------------------------------------- | ------------------------------------------------------------ | --------------------- |
| send an email when an order is saved, and only then         | [Order confirmation](#send-the-confirmation-of-an-order)     | transactions, retries |
| handle a webhook that can arrive twice                      | [Payment webhook](#handle-a-webhook-once)                    | `idempotencyKey`      |
| do something next week, if it still makes sense             | [Payment reminder](#remind-a-customer-later)                 | `startAfter`          |
| run a task every night, with many instances of the app      | [Nightly report](#run-a-nightly-task-once-on-many-instances) | `idempotencyKey`      |
| change 500 records from the UI and show a progress bar      | [Bulk action](#show-the-progress-of-a-bulk-action)           | groups                |
| change a balance without ever doing it twice                | [Credits](#add-credits-exactly-once)                         | `markAsCompleted`     |
| call an API that takes many items at once                   | [Search index](#send-many-items-in-one-call)                 | `workBatch`           |
| run several steps, some together, and resume from a failure | [Order fulfilment](#fulfil-an-order-in-several-steps)        | workflows             |

The examples share this set-up:

```ts
import { MongoQueue } from "@mongo-queue/core";
import { type ClientSession, MongoClient } from "mongodb";

const client = await MongoClient.connect(MONGO_URI);
const db = client.db("shop");
const queue = MongoQueue({ db });
await queue.initialize();

function inTransaction<T>(run: (session: ClientSession) => Promise<T>) {
  return client.withSession((session) => session.withTransaction(() => run(session)));
}
```

`payload` has the type `unknown`: the examples cast it to keep them short, but you may prefer to validate it.

## Send the confirmation of an order

**The problem.** You save the order, then send the email. If the process dies in between, the customer never hears from you. If you send the email first and the save fails, you confirmed an order that does not exist.

**With mongo-queue.** The order and the job are saved together, or not at all:

```ts
async function placeOrder(order: { orderNumber: number; email: string }) {
  await inTransaction(async (session) => {
    await db.collection("orders").insertOne({ ...order }, { session });
    await queue.enqueue("emails", { name: "orderConfirmation", payload: order }, { session });
  });
}

const emailWorker = queue.work("emails", async (job, { signal }) => {
  await sendEmail(job.payload, { idempotencyKey: job.id, signal });
});
emailWorker.start();
```

The request answers as soon as the order is saved: a slow email provider does not slow the customer down. If the provider is down, the job is tried again.

**Keep in mind.** A job can run twice, for example if the process dies after the email is sent but before the job is saved as completed. `job.id` stays the same at every attempt: pass it to the provider as its idempotency key, if it takes one.

## Handle a webhook once

**The problem.** Payment providers send the same event more than once, and expect a quick answer.

**With mongo-queue.** Enqueue the event with its own id as the key, and answer at once:

```ts
async function onPaymentWebhook(event: { id: string; type: string; orderNumber: number }) {
  await inTransaction((session) => queue.enqueue("payments", { name: event.type, payload: event, idempotencyKey: event.id }, { session }));
}
```

The second time the event arrives, nothing is enqueued. The slow work happens in the worker, away from the time limit of the provider.

**Keep in mind.** The key is remembered for as long as the job is kept: 30 days after it is completed, unless you set `retentionMs`.

## Remind a customer later

**The problem.** An invoice not paid within a week needs a reminder. A timer in memory is lost at the first deploy.

**With mongo-queue.** Schedule the reminder when you create the invoice, and check that it is still needed when it runs:

```ts
async function createInvoice(invoice: { invoiceNumber: number; email: string }) {
  await inTransaction(async (session) => {
    await db.collection("invoices").insertOne({ ...invoice, paid: false }, { session });
    const inAWeek = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);
    await queue.enqueue(
      "reminders",
      { name: "invoiceReminder", payload: { invoiceNumber: invoice.invoiceNumber }, startAfter: inAWeek },
      { session },
    );
  });
}

const reminderWorker = queue.work("reminders", async (job) => {
  const { invoiceNumber } = job.payload as { invoiceNumber: number };
  const invoice = await db.collection("invoices").findOne({ invoiceNumber });
  if (!invoice || invoice["paid"]) return;
  await sendEmail({ to: invoice["email"], invoiceNumber }, { idempotencyKey: job.id });
});
reminderWorker.start();
```

There is no need to cancel the reminder when the invoice is paid: it runs, finds nothing to do, and completes.

## Run a nightly task once, on many instances

**The problem.** Your app runs on three instances, and each has the same timer. The report must be sent once, not three times.

**With mongo-queue.** Let every instance enqueue it, with the date as the key. Only the first one succeeds:

```ts
async function onEveryNight(day: string) {
  await inTransaction((session) => queue.enqueue("reports", { name: "dailyReport", payload: { day }, idempotencyKey: day }, { session }));
}
```

**Keep in mind.** mongo-queue does not start things on a schedule: you still need something that calls `onEveryNight`, such as a timer in the app or a cron job.

## Show the progress of a bulk action

**The problem.** Someone selects 500 products and changes their price. It takes too long for one request, and they want to know how it is going, and what went wrong.

**With mongo-queue.** One job for each product, all in the same group:

```ts
async function changePrices(productIds: string[], percentage: number) {
  const groupId = randomUUID();
  const jobs = productIds.map((productId) => ({ name: "changePrice", payload: { productId, percentage } }));
  await inTransaction((session) => queue.enqueue("products", jobs, { session, groupId }));
  return { groupId };
}

// the UI calls this every second or so
async function progressOf(groupId: string) {
  const { pending, running, completed, failed } = await queue.countGroupJobs(groupId);
  return { finished: pending + running === 0, total: pending + running + completed + failed, completed, failed };
}

async function failuresOf(groupId: string) {
  const failures: { payload: unknown; reason: string | undefined }[] = [];
  for await (const job of queue.getGroupJobs(groupId, { status: "failed" })) {
    failures.push({ payload: job.payload, reason: job.latestFailureReason });
  }
  return failures;
}
```

A product that fails does not stop the others: at the end you can say "498 changed, 2 failed", and which two.

**Keep in mind.** `finished` does not mean that everything went well: show `failed` too. And check that whoever asks for a group is allowed to see it.

By default a worker runs one job at a time. For a bulk action, [let it run more](../packages/core/README.md#batches-and-concurrency).

## Add credits exactly once

**The problem.** A job adds 10 credits to a customer. If it runs twice, the customer gets 20.

**With mongo-queue.** When the job only writes to the same MongoDB, complete it in the same transaction as its writes:

```ts
const creditWorker = queue.work("credits", async (job, { markAsCompleted }) => {
  const { customerId, credits } = job.payload as { customerId: string; credits: number };
  await inTransaction(async (session) => {
    await db.collection("customers").updateOne({ customerId }, { $inc: { credits } }, { session });
    await markAsCompleted(session);
  });
});
creditWorker.start();
```

Either the credits are added and the job is completed, or neither happened and the job is tried again.

**Keep in mind.** This holds for what you write in the transaction. An email or a call to another service cannot be rolled back: for those, see [the confirmation of an order](#send-the-confirmation-of-an-order).

## Send many items in one call

**The problem.** Every change to a product must reach your search engine. One call for each change is slow, and hits its rate limit.

**With mongo-queue.** One job for each change, handled up to 100 at a time:

```ts
const searchWorker = queue.workBatch(
  "search-index",
  async (jobs) => {
    const { rejected } = await indexProducts(jobs.map((job) => ({ id: job.id, product: job.payload })));
    return { failed: rejected };
  },
  { batchSize: 100 },
);
searchWorker.start();
```

`rejected` is a list of `{ id, reason }`. Only those jobs are tried again: the others are completed.

## Fulfil an order in several steps

**The problem.** After the payment you reserve the stock, charge the card, create the shipment and tell the customer. If the courier is down, you do not want to charge the card again.

**With mongo-queue.** Write the steps as a workflow:

```ts
import { MongoWorkflows } from "@mongo-queue/workflows";

const workflows = MongoWorkflows({
  db,
  workflows: [
    {
      name: "fulfilOrder",
      version: 1,
      steps: [
        { name: "reserveStock", run: (order) => reserveStock(order) },
        { name: "chargeCard", dependsOn: [], run: (order) => chargeCard(order) },
        {
          name: "createShipment",
          dependsOn: ["reserveStock", "chargeCard"],
          run: (order) => createShipment(order),
        },
        { name: "notifyCustomer", run: (order, { results }) => notifyCustomer(order, results["createShipment"]) },
      ],
    },
  ],
});
await workflows.initialize();
workflows.work().start();

async function fulfil(order: { orderNumber: number }) {
  await inTransaction((session) => workflows.start("fulfilOrder", order, { session, idempotencyKey: String(order.orderNumber) }));
}
```

The stock and the card go together, the shipment waits for both, and the customer gets the tracking code that `createShipment` returned. If the courier stays down for too long, the workflow is marked as failed. Once it is back, retry the workflow: it goes on from the shipment, and the card is not charged again.

```sh
mongo-queue workflows list
mongo-queue workflows retry 6b2900cb5c5cfb62a5e20c89
```

**Keep in mind.** A step can run twice, like any job: give the payment provider an idempotency key, such as the order number. And nothing is undone for you: if the shipment can never be created, giving the money back is up to you.

## When to use something else

- **Many services must react to the same event**, each with its own database: use a broker, such as RabbitMQ or Kafka.
- **Something must happen within milliseconds**: a worker with nothing to do looks for new jobs once a second, unless you lower `pollingIntervalMs`.
- **Someone is waiting for the result** in the same request: just call the function.

The README has more on [when a broker is the better choice](../README.md#why-not-rabbitmq-sqs-or-kafka).
