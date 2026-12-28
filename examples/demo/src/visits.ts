import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { type Job, type JobHandlerContext, type JobParams, MongoQueue } from "@mongo-queue/core";
import type { ClientSession, Db, Document } from "mongodb";

export function createVisits(db: Db) {
  const queue = MongoQueue({ db });
  const jobs = db.collection("jobs");
  const visits = new Map<string, Visit>();
  let publishing: NodeJS.Timeout | undefined;

  function createVisit(send: (event: unknown) => void): Visit {
    const id = randomUUID();
    const queueName = `demo:${id}`;
    let lastNumber = 41;
    let current: Run | undefined;
    let lastSnapshot = "";

    // Every use case starts from a clean page.
    async function startRun(useCase: string, collection: Run["collection"]) {
      current = undefined;
      await jobs.deleteMany({ queueName });
      for (const name of COLLECTIONS) await db.collection(name).deleteMany({ visitId: id });
      const run: Run = { useCase, collection, number: ++lastNumber, jobIds: new Set(), failuresLeft: 0 };
      current = run;
      lastSnapshot = "";
      send({ start: { useCase, collection } });
      return run;
    }

    async function save(run: Run, { record, job, rollBack = false }: { record?: Document; job: JobParams; rollBack?: boolean }) {
      const refused = new Error("The payment was refused");
      try {
        return await db.client.withSession((session) =>
          session.withTransaction(async () => {
            if (record) await db.collection(run.collection).insertOne({ ...record, visitId: id }, { session });
            const result = await enqueue(run, job, session);
            if (record) {
              send({ transaction: { state: "open", record, job: { name: job.name } } });
              // Only so that there is time to see it: real transactions should be short.
              await sleep(1300);
            }
            if (rollBack) throw refused;
            return result;
          }),
        );
      } catch (error) {
        if (error !== refused) throw error;
        return undefined;
      } finally {
        if (record) send({ transaction: { state: rollBack ? "aborted" : "committed" } });
      }
    }

    async function enqueue(run: Run, job: JobParams | JobParams[], session: ClientSession, groupId?: string) {
      const result = await queue.enqueue(queueName, job, { session, ...(groupId && { groupId }) });
      for (const jobId of result.jobIds) run.jobIds.add(jobId);
      return result;
    }

    async function handle(job: Job, { signal, markAsCompleted }: JobHandlerContext) {
      const run = current;
      if (!run?.jobIds.has(job.id)) return;
      const step = (from: Part, to: Part, text: string, tone?: Tone) => {
        if (run === current) send({ step: { from, to, text, tone } });
      };

      if (job.name === "changePrice") {
        await sleep(250, undefined, { signal });
        const product = numberIn(job, "product");
        if (!run.pricesUnlocked && LOCKED_PRODUCTS.has(product)) throw new Error(`Product ${product} is locked`);
        await db.collection("products").updateOne({ visitId: id, product }, { $set: { price: 22 } });
        return;
      }

      step("jobs", "worker", `The worker takes ${job.name}`);
      await sleep(1000, undefined, { signal });

      if (job.name === "addCredits") {
        const customer = numberIn(job, "customer");
        await db.client.withSession((session) =>
          session.withTransaction(async () => {
            await db.collection("customers").updateOne({ visitId: id, customer }, { $inc: { credits: 10 } }, { session });
            await markAsCompleted(session);
          }),
        );
        step("worker", "records", "In one transaction, the customer gets 10 credits and the job is completed", "good");
        return;
      }
      if (job.name === "sendInvoiceReminder") {
        const invoice = await db.collection("invoices").findOne({ visitId: id, invoice: numberIn(job, "invoice") });
        if (!invoice || invoice["paid"]) {
          step("records", "worker", "The invoice is already paid: no email is needed", "good");
          return;
        }
      }
      if (run.failuresLeft > 0) {
        run.failuresLeft--;
        step("worker", "service", "The email provider is down: the job will be tried again later", "bad");
        throw new Error("The email provider is down");
      }
      step("worker", "service", "The email is sent", "good");
    }

    const worker = queue.work(queueName, handle, {
      pollingIntervalMs: 500,
      batchSize: 8,
      concurrency: 8,
    });
    worker.start();

    async function confirmOrder(useCase: string, { rollBack = false, failures = 0 } = {}) {
      const run = await startRun(useCase, "orders");
      run.failuresLeft = failures;
      const order = { order: run.number };
      send({ step: { from: "app", to: "records", text: `The app saves order ${run.number}, inside a transaction` } });
      send({ step: { from: "app", to: "jobs", text: "It enqueues the email, inside the same transaction" } });
      await save(run, { record: order, job: { name: "sendOrderConfirmation", payload: order }, rollBack });
      if (!rollBack) return;
      const savedOrders = await db.collection("orders").countDocuments({ visitId: id });
      const savedJobs = await jobs.countDocuments({ queueName });
      const text = `The payment is refused and the transaction rolls back. MongoDB now has ${savedOrders} orders and ${savedJobs} jobs`;
      send({ step: { from: "app", to: "app", text, tone: "bad" } });
    }

    return {
      id,
      action: undefined,
      isSettled: false,

      confirm: () => confirmOrder("confirm"),
      rollback: () => confirmOrder("rollback", { rollBack: true }),
      outage: () => confirmOrder("outage", { failures: 2 }),

      async webhook() {
        const run = await startRun("webhook", "customers");
        const customer = { customer: run.number };
        await db.collection("customers").insertOne({ ...customer, credits: 0, visitId: id });
        const event = { name: "addCredits", payload: { ...customer, credits: 10 }, idempotencyKey: `evt_${run.number}` };
        for (const time of ["The payment provider says that 10 credits were paid", "The provider says it again, with the same event"]) {
          send({ step: { from: "service", to: "app", text: `${time}: evt_${run.number}` } });
          await sleep(900);
          const result = await save(run, { job: event });
          const isNew = result?.enqueued === 1;
          const text = isNew
            ? "The app enqueues it, with the id of the event as the key"
            : "That key is already there: nothing is enqueued. The credits stay 10, without the key they would be 20";
          send({ step: { from: "app", to: "jobs", text, tone: isNew ? undefined : "good" } });
          await sleep(900);
        }
      },

      async reminder() {
        const run = await startRun("reminder", "invoices");
        const invoice = { invoice: run.number };
        send({ step: { from: "app", to: "records", text: `The app saves invoice ${run.number}` } });
        send({
          step: { from: "app", to: "jobs", text: "In the same transaction, it schedules a reminder: here in 10 seconds, not in a week" },
        });
        const startAfter = new Date(Date.now() + 10_000);
        await save(run, { record: { ...invoice, paid: false }, job: { name: "sendInvoiceReminder", payload: invoice, startAfter } });
      },

      async pay() {
        if (current?.useCase !== "reminder") throw new VisitError(409, "There is no invoice to pay");
        const { modifiedCount } = await db.collection("invoices").updateOne({ visitId: id, paid: false }, { $set: { paid: true } });
        if (modifiedCount === 1) send({ step: { from: "app", to: "records", text: "The customer pays the invoice", tone: "good" } });
      },

      async bulk() {
        const run = await startRun("bulk", "products");
        const products = Array.from({ length: PRODUCTS }, (_, index) => index + 1);
        await db.collection("products").insertMany(products.map((product) => ({ product, price: 20, visitId: id })));
        const prices = products.map((product) => ({ name: "changePrice", payload: { product, price: 22 } }));
        run.groupId = `prices-${run.number}-${id.slice(0, 4)}`;
        await db.client.withSession((session) => session.withTransaction(() => enqueue(run, prices, session, run.groupId)));
        send({ step: { from: "app", to: "jobs", text: `The app enqueues ${PRODUCTS} jobs in one group: ${run.groupId}` } });
        send({ step: { from: "jobs", to: "worker", text: "The worker runs up to 8 of them together" } });
        send({
          step: {
            from: "worker",
            to: "records",
            text: "Each job changes one price. Two products are locked, and fail without stopping the others",
          },
        });
      },

      async retry() {
        if (current?.useCase !== "bulk") throw new VisitError(409, "There is nothing to retry");
        current.pricesUnlocked = true;
        const { retried } = await queue.retryFailedJobs(queueName);
        if (retried > 0)
          send({ step: { from: "app", to: "jobs", text: `The products are unlocked, and ${retried} failed jobs start again` } });
      },

      async publish() {
        const run = current;
        if (!run || this.isSettled) return;
        const [documents, records, counts] = await Promise.all([
          jobs.find({ queueName }).sort({ _id: 1 }).toArray(),
          db
            .collection(run.collection)
            .find({ visitId: id }, { projection: { _id: 0, visitId: 0 } })
            .sort({ _id: 1 })
            .toArray(),
          run.groupId ? queue.countGroupJobs(run.groupId) : undefined,
        ]);
        const snapshot = { jobs: documents, records, counts };
        const text = JSON.stringify(snapshot);
        if (run !== current) return;
        if (text === lastSnapshot) {
          // Nothing can change until the next action: there is no need to keep reading.
          const isActive = documents.some(({ status }) => status === "pending" || status === "running");
          this.isSettled = !this.action && !isActive;
          return;
        }
        lastSnapshot = text;
        send({ snapshot, now: Date.now() });
      },

      async leave() {
        current = undefined;
        await worker.stop();
        await jobs.deleteMany({ queueName });
        for (const name of COLLECTIONS) await db.collection(name).deleteMany({ visitId: id });
      },
    };
  }

  function publishAgain() {
    publishing = setTimeout(async () => {
      await Promise.all([...visits.values()].map((visit) => visit.publish())).catch((error: unknown) => console.error(error));
      if (publishing) publishAgain();
    }, 300);
  }

  async function close(id: string) {
    const visit = visits.get(id);
    // What is still going on could save something after the clean-up.
    await visit?.action?.catch(() => {});
    await visit?.leave();
    visits.delete(id);
  }

  return {
    async initialize() {
      await queue.initialize();
      await jobs.deleteMany({ queueName: /^demo:/ });
      for (const name of COLLECTIONS) {
        await db.collection(name).deleteMany({ visitId: { $exists: true } });
        await db.collection(name).createIndex({ visitId: 1 });
      }
      publishAgain();
    },

    open(send: (event: unknown) => void) {
      if (visits.size >= MAX_VISITS) throw new VisitError(503, "The demo is full: try again in a few minutes");
      const visit = createVisit(send);
      visits.set(visit.id, visit);
      return visit;
    },

    async act(id: string, action: Action) {
      const visit = visits.get(id);
      if (!visit) throw new VisitError(404, "This visit is over: reload the page");
      if (visit.action) throw new VisitError(429, "One thing at a time");
      visit.isSettled = false;
      visit.action = visit[action]();
      try {
        await visit.action;
      } finally {
        visit.action = undefined;
      }
    },

    close,

    async closeAll() {
      clearTimeout(publishing);
      publishing = undefined;
      await Promise.all([...visits.keys()].map((id) => close(id)));
    },
  };
}

export function isAction(name: string): name is Action {
  return ACTIONS.some((action) => action === name);
}

function numberIn({ payload }: Job, field: string) {
  return Number(Object.entries(payload ?? {}).find(([name]) => name === field)?.[1]);
}

export class VisitError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

const ACTIONS = ["confirm", "rollback", "outage", "webhook", "reminder", "pay", "bulk", "retry"] as const;
const COLLECTIONS = ["orders", "customers", "invoices", "products"] as const;
const MAX_VISITS = 20;
const PRODUCTS = 80;
const LOCKED_PRODUCTS = new Set([24, 58]);

export type Action = (typeof ACTIONS)[number];

export type Visit = Record<Action, () => Promise<void>> & {
  id: string;
  action: Promise<void> | undefined;
  isSettled: boolean;
  publish(): Promise<void>;
  leave(): Promise<void>;
};

type Run = {
  useCase: string;
  collection: (typeof COLLECTIONS)[number];
  number: number;
  jobIds: Set<string>;
  failuresLeft: number;
  groupId?: string;
  pricesUnlocked?: boolean;
};

type Part = "app" | "records" | "jobs" | "worker" | "service";
type Tone = "good" | "bad";
