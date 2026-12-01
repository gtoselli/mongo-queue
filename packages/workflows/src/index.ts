import { applyMigrations, type Job, type JobHandlerContext, MongoQueue, type WorkOptions } from "@mongo-workflows/core";
import { setTimeout as sleep } from "node:timers/promises";
import { type ClientSession, type Collection, type Db, ObjectId, type WithId } from "mongodb";

export function MongoWorkflows({ db, workflows: definitions }: { db: Db; workflows: WorkflowDefinition[] }) {
  const queue = MongoQueue({ db });
  const instances = db.collection<WorkflowDocument>("workflows");
  const registry = db.collection<{ _id: string; steps: string[] }>("workflow_definitions");

  return {
    async initialize() {
      await queue.initialize();
      await applyMigrations(
        db,
        "workflows-schema",
        MIGRATIONS.map((migrate) => () => migrate(instances)),
      );
      for (const { name, version, steps } of definitions) {
        const stepNames = steps.map((step) => step.name);
        const registered = await registry.findOneAndUpdate(
          { _id: `${name}@${version}` },
          { $setOnInsert: { steps: stepNames } },
          { upsert: true, returnDocument: "after" },
        );
        if (registered?.steps.join() !== stepNames.join()) {
          throw new Error(`Workflow ${name} version ${version} is already registered with different steps`);
        }
      }
    },

    async start(name: string, input: unknown, { session, idempotencyKey }: StartOptions) {
      const definition = definitions.filter((candidate) => candidate.name === name).toSorted((a, b) => b.version - a.version)[0];
      const firstStep = definition?.steps[0];
      if (!definition || !firstStep) throw new Error(`Workflow ${name} is not registered`);

      const _id = new ObjectId();
      const instance = { version: definition.version, input, status: "running" as const };
      if (idempotencyKey === undefined) {
        await instances.insertOne({ _id, name, ...instance }, { session });
      } else {
        const { upsertedCount } = await instances.updateOne(
          { name, idempotencyKey },
          { $setOnInsert: { _id, ...instance } },
          { upsert: true, session },
        );
        if (upsertedCount === 0) return { started: false };
      }
      await enqueueStep(queue, instances, definition, firstStep, _id, session);
      return { started: true };
    },

    work({ reconcileIntervalMs = 60_000, ...options }: WorkflowWorkOptions = {}) {
      const stopping = new AbortController();
      const workers = definitions.map((definition) =>
        queue.work(queueNameOf(definition), (job, context) => runStep(db, queue, instances, definition, job, context), {
          ...options,
          onJobFailed: (job) => failWorkflowsAmong(queue, instances, [{ currentJobId: job.id }]),
        }),
      );
      let reconciling: Promise<void> | undefined;

      async function reconcile() {
        while (!stopping.signal.aborted) {
          for (const definition of definitions) await failWorkflowsWithFailedStep(queue, instances, definition);
          await sleep(reconcileIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
        }
      }

      return {
        start() {
          for (const worker of workers) worker.start();
          reconciling ??= reconcile();
        },
        async stop() {
          stopping.abort();
          await Promise.all([...workers.map((worker) => worker.stop()), reconciling]);
        },
      };
    },
  };
}

const MIGRATIONS = [createIdempotencyKeyIndex, createRunningWorkflowsIndex];

export const SCHEMA_VERSION = MIGRATIONS.length;

async function createIdempotencyKeyIndex(instances: Instances) {
  await instances.createIndex(
    { name: 1, idempotencyKey: 1 },
    { name: "idempotency_keys", unique: true, partialFilterExpression: { idempotencyKey: { $exists: true } } },
    {},
  );
}

async function createRunningWorkflowsIndex(instances: Instances) {
  await instances.createIndex({ name: 1, version: 1 }, { name: "running_workflows", partialFilterExpression: { status: "running" } }, {});
}

async function enqueueStep(
  queue: Queue,
  instances: Instances,
  definition: WorkflowDefinition,
  step: WorkflowStep,
  _id: ObjectId,
  session: ClientSession,
) {
  const { jobIds } = await queue.enqueue(
    queueNameOf(definition),
    { name: step.name, payload: { workflowId: _id.toHexString() } },
    { session },
  );
  const [currentJobId] = jobIds;
  if (currentJobId === undefined) throw new Error(`Step ${step.name} of workflow ${_id.toHexString()} was not enqueued`);
  await instances.updateOne({ _id }, { $set: { currentJobId } }, { session });
}

async function runStep(
  db: Db,
  queue: Queue,
  instances: Instances,
  definition: WorkflowDefinition,
  job: Job,
  { signal, markAsCompleted }: JobHandlerContext,
) {
  const _id = workflowIdOf(job.payload);
  const stepIndex = definition.steps.findIndex((candidate) => candidate.name === job.name);
  const step = definition.steps[stepIndex];
  const nextStep = definition.steps[stepIndex + 1];
  if (!step) throw new Error(`Workflow ${definition.name} version ${definition.version} has no step ${job.name}`);

  const instance = await instances.findOne({ _id });
  if (!instance) throw new Error(`Workflow ${_id.toHexString()} not found`);

  let completeCalled = false;
  async function complete(session: ClientSession) {
    completeCalled = true;
    if (nextStep) await enqueueStep(queue, instances, definition, nextStep, _id, session);
    else await instances.updateOne({ _id }, { $set: { status: "completed" } }, { session });
    await markAsCompleted(session);
  }

  await step.run(instance.input, { signal, complete });

  if (!completeCalled) return db.client.withSession((session) => session.withTransaction(() => complete(session)));
  const [committed] = await queue.getJobs([job.id]);
  if (committed?.status !== "completed") throw new Error(`Step ${step.name} called complete but its transaction did not commit`);
}

async function failWorkflowsWithFailedStep(queue: Queue, instances: Instances, { name, version }: WorkflowDefinition) {
  let batch: WithId<WorkflowDocument>[] = [];
  for await (const instance of instances.find({ name, version, status: "running" })) {
    batch.push(instance);
    if (batch.length < 500) continue;
    await failWorkflowsAmong(queue, instances, batch);
    batch = [];
  }
  await failWorkflowsAmong(queue, instances, batch);
}

async function failWorkflowsAmong(queue: Queue, instances: Instances, running: Pick<WorkflowDocument, "currentJobId">[]) {
  const jobs = await queue.getJobs(running.flatMap((instance) => instance.currentJobId ?? []));
  const failedJobs = jobs.filter((job) => job.status === "failed");
  if (failedJobs.length === 0) return;

  await instances.bulkWrite(
    failedJobs.map((job) => ({
      updateOne: {
        filter: { currentJobId: job.id, status: "running" as const },
        update: { $set: { status: "failed" as const, failedStep: job.name, failureReason: job.latestFailureReason ?? "" } },
      },
    })),
  );
}

function queueNameOf({ name, version }: WorkflowDefinition) {
  return `workflow:${name}:${version}`;
}

function workflowIdOf(payload: unknown) {
  if (typeof payload === "object" && payload !== null && "workflowId" in payload && typeof payload.workflowId === "string") {
    return new ObjectId(payload.workflowId);
  }
  throw new Error("Job payload has no workflowId");
}

export type WorkflowDefinition = {
  name: string;
  version: number;
  steps: WorkflowStep[];
};

export type WorkflowStep = {
  name: string;
  run: (input: unknown, context: StepContext) => Promise<void> | void;
};

export type StepContext = {
  signal: AbortSignal;
  complete: (session: ClientSession) => Promise<void>;
};

export type WorkflowWorkOptions = Omit<WorkOptions, "onJobFailed"> & {
  reconcileIntervalMs?: number;
};

export type StartOptions = {
  session: ClientSession;
  idempotencyKey?: string;
};

type Queue = ReturnType<typeof MongoQueue>;

type Instances = Collection<WorkflowDocument>;

type WorkflowDocument = {
  name: string;
  version: number;
  input: unknown;
  status: "running" | "completed" | "failed";
  currentJobId?: string;
  idempotencyKey?: string;
  failedStep?: string;
  failureReason?: string;
};
