import { type Job, type JobHandlerContext, MongoQueue, type WorkOptions } from "@mongo-workflows/core";
import { type ClientSession, type Collection, type Db, ObjectId } from "mongodb";

export function MongoWorkflows({ db, workflows: definitions }: { db: Db; workflows: WorkflowDefinition[] }) {
  const queue = MongoQueue({ db });
  const instances = db.collection<WorkflowDocument>("workflows");
  const registry = db.collection<{ _id: string; steps: string[] }>("workflow_definitions");

  return {
    async initialize() {
      await queue.initialize();
      await instances.createIndex(
        { name: 1, idempotencyKey: 1 },
        { name: "idempotency_keys", unique: true, partialFilterExpression: { idempotencyKey: { $exists: true } } },
        {},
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
      await queue.enqueue(queueNameOf(definition), { name: firstStep.name, payload: { workflowId: _id.toHexString() } }, { session });
      return { started: true };
    },

    work(options: WorkOptions = {}) {
      const workers = definitions.map((definition) =>
        queue.work(queueNameOf(definition), (job, context) => runStep(db, queue, instances, definition, job, context), options),
      );

      return {
        start() {
          for (const worker of workers) worker.start();
        },
        async stop() {
          await Promise.all(workers.map((worker) => worker.stop()));
        },
      };
    },
  };
}

async function runStep(
  db: Db,
  queue: ReturnType<typeof MongoQueue>,
  instances: Collection<WorkflowDocument>,
  definition: WorkflowDefinition,
  job: Job,
  { markAsCompleted }: JobHandlerContext,
) {
  const _id = workflowIdOf(job.payload);
  const stepIndex = definition.steps.findIndex((candidate) => candidate.name === job.name);
  const step = definition.steps[stepIndex];
  const nextStep = definition.steps[stepIndex + 1];
  if (!step) throw new Error(`Workflow ${definition.name} version ${definition.version} has no step ${job.name}`);

  await db.client.withSession((session) =>
    session.withTransaction(async () => {
      const instance = await instances.findOne({ _id }, { session });
      if (!instance) throw new Error(`Workflow ${_id.toHexString()} not found`);

      await step.run(instance.input, { session });
      if (nextStep) await queue.enqueue(queueNameOf(definition), { name: nextStep.name, payload: job.payload }, { session });
      else await instances.updateOne({ _id }, { $set: { status: "completed" } }, { session });
      await markAsCompleted(session);
    }),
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
  run: (input: unknown, context: { session: ClientSession }) => Promise<void> | void;
};

export type StartOptions = {
  session: ClientSession;
  idempotencyKey?: string;
};

type WorkflowDocument = {
  name: string;
  version: number;
  input: unknown;
  status: "running" | "completed";
  idempotencyKey?: string;
};
