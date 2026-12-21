import { applyMigrations, type Job, type JobHandlerContext, MongoQueue, type WorkOptions } from "@mongo-queue/core";
import { trace } from "@opentelemetry/api";
import { setTimeout as sleep } from "node:timers/promises";
import { type ClientSession, type Collection, type Db, MongoServerError, ObjectId } from "mongodb";
import { SILENT_LOGGER, type WorkflowLogger } from "./logger.ts";

export type { WorkflowLogContext, WorkflowLogEvents, WorkflowLogger } from "./logger.ts";

export function MongoWorkflows({
  db,
  workflows: definitions,
  logger = SILENT_LOGGER,
}: {
  db: Db;
  workflows: WorkflowDefinition[];
  logger?: WorkflowLogger;
}) {
  const queue = MongoQueue({ db, logger });
  const instances = db.collection<WorkflowDocument>("workflows");
  const registry = db.collection<RegisteredVersion>("workflow_definitions");

  return {
    async initialize() {
      await queue.initialize();
      await applyMigrations(
        db,
        "workflows-schema",
        MIGRATIONS.map((migrate) => () => migrate(instances, db)),
        logger,
      );
      for (const definition of definitions) {
        const { name, version, steps, finishWithinMs } = definition;
        if (finishWithinMs !== undefined && !(finishWithinMs > 0)) {
          throw new Error(`Workflow ${name} version ${version} has a finishWithinMs of ${finishWithinMs}: it must be more than 0`);
        }
        const stepNames = steps.map((step) => step.name);
        const unusable = stepNames.find((stepName) => stepName.includes(".") || stepName.startsWith("$"));
        if (unusable !== undefined)
          throw new Error(`Workflow ${name} version ${version} has a step named ${unusable}: names cannot contain "." or start with "$"`);
        const dependencies = checkedDependenciesOf(definition);
        const registered = await registry.findOneAndUpdate(
          { _id: `${name}@${version}` },
          { $setOnInsert: { steps: stepNames, dependencies } },
          { upsert: true, returnDocument: "after" },
        );
        if (registered?.steps.join() !== stepNames.join()) {
          throw new Error(`Workflow ${name} version ${version} is already registered with different steps`);
        }
        if (JSON.stringify(registeredDependenciesOf(registered)) !== JSON.stringify(dependencies)) {
          throw new Error(`Workflow ${name} version ${version} is already registered with different dependencies between its steps`);
        }
      }
    },

    async start(name: string, input: unknown, { session, idempotencyKey }: StartOptions) {
      const definition = definitions.filter((candidate) => candidate.name === name).toSorted((a, b) => b.version - a.version)[0];
      if (!definition) throw new Error(`Workflow ${name} is not registered`);

      const _id = new ObjectId();
      const startedAt = new Date();
      const instance = {
        version: definition.version,
        input,
        status: "running" as const,
        startedAt,
        ...timeToFinish(definition.finishWithinMs, startedAt),
      };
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
      const firstSteps = definition.steps.filter((_, index) => dependenciesOf(definition, index).length === 0);
      await enqueueSteps(
        queue,
        definition,
        firstSteps.map((step) => step.name),
        _id,
        session,
      );
      logger.debug("workflow.started", { workflowId: _id.toHexString(), name, version: definition.version });
      return { started: true };
    },

    async retry(id: string) {
      const _id = new ObjectId(id);
      return db.client.withSession((session) =>
        session.withTransaction(async () => {
          const failed = await instances.findOneAndUpdate(
            { _id, status: "failed" },
            {
              $set: { status: "running" },
              $unset: { failedStep: true, failureReason: true, finishedAt: true },
              $push: { manualRetries: new Date() },
            },
            { session },
          );
          if (!failed) return { retried: false };
          if (failed.finishWithinMs !== undefined) {
            await instances.updateOne({ _id }, { $set: timeToFinish(failed.finishWithinMs, new Date()) }, { session });
          }
          const registered = await registry.findOne({ _id: `${failed.name}@${failed.version}` }, { session });
          if (!registered) throw new Error(`Workflow ${failed.name} version ${failed.version} is not registered`);

          const stepJobs = await db
            .collection<{ name: string; status: string }>("jobs")
            .find({ queueName: queueNameOf(failed), "payload.workflowId": id }, { session })
            .toArray();
          for (const job of stepJobs) {
            if (job.status === "failed") await queue.retryJob(job._id.toHexString(), { session });
          }
          const completedSteps = failed.completedSteps ?? [];
          const dependencies = registeredDependenciesOf(registered);
          const leftBehind = registered.steps.filter(
            (step, index) =>
              !completedSteps.includes(step) &&
              !stepJobs.some((job) => job.name === step) &&
              dependencies[index]?.every((dependency) => completedSteps.includes(dependency)),
          );
          await enqueueSteps(queue, failed, leftBehind, _id, session);
          if (completedSteps.length === registered.steps.length) {
            await instances.updateOne({ _id }, { $set: { status: "completed", finishedAt: new Date() } }, { session });
          }
          return { retried: true };
        }),
      );
    },

    work({ reconcileIntervalMs = 60_000, ...options }: WorkflowWorkOptions = {}) {
      const stopping = new AbortController();
      const workers = definitions.map((definition) =>
        queue.work(queueNameOf(definition), (job, context) => runStep(db, queue, instances, definition, job, context, logger), {
          ...options,
          onJobFailed: (job, reason) => failWorkflowOf(instances, { ...job, latestFailureReason: reason }, logger),
        }),
      );
      let reconciling: Promise<void> | undefined;

      async function reconcile() {
        while (!stopping.signal.aborted) {
          for (const definition of definitions) await failWorkflowsWithFailedStep(queue, instances, definition, logger);
          await failWorkflowsOutOfTime(instances, logger);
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

const MIGRATIONS: ((instances: Instances, db: Db) => Promise<void>)[] = [
  createIdempotencyKeyIndex,
  createRunningWorkflowsIndex,
  dropRunningWorkflowsIndex,
  createFailedWorkflowsIndex,
  createWorkflowStepsIndex,
  createDeadlinesIndex,
];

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

async function dropRunningWorkflowsIndex(instances: Instances) {
  await instances.dropIndex("running_workflows").catch((error: unknown) => {
    if (!(error instanceof MongoServerError) || error.codeName !== "IndexNotFound") throw error;
  });
}

async function createFailedWorkflowsIndex(instances: Instances) {
  await instances.createIndex({ status: 1, _id: 1 }, { name: "failed_workflows", partialFilterExpression: { status: "failed" } }, {});
}

async function createWorkflowStepsIndex(_instances: Instances, db: Db) {
  await db
    .collection("jobs")
    .createIndex(
      { "payload.workflowId": 1 },
      { name: "workflow_steps", partialFilterExpression: { "payload.workflowId": { $exists: true } } },
      {},
    );
}

async function createDeadlinesIndex(instances: Instances) {
  await instances.createIndex(
    { deadline: 1 },
    { name: "deadlines", partialFilterExpression: { status: "running", deadline: { $exists: true } } },
    {},
  );
}

async function enqueueSteps(queue: Queue, version: WorkflowVersion, steps: string[], _id: ObjectId, session: ClientSession) {
  if (steps.length === 0) return;
  const { jobIds } = await queue.enqueue(
    queueNameOf(version),
    steps.map((name) => ({ name, payload: { workflowId: _id.toHexString() } })),
    { session },
  );
  if (jobIds.length !== steps.length) throw new Error(`Some steps of workflow ${_id.toHexString()} were not enqueued`);
}

async function runStep(
  db: Db,
  queue: Queue,
  instances: Instances,
  definition: WorkflowDefinition,
  job: Job,
  { signal, markAsCompleted }: JobHandlerContext,
  logger: WorkflowLogger,
) {
  const _id = workflowIdOf(job.payload);
  trace.getActiveSpan()?.setAttributes({
    "mongo_queue.workflow.id": _id.toHexString(),
    "mongo_queue.workflow.name": definition.name,
    "mongo_queue.workflow.version": definition.version,
  });
  const step = definition.steps.find((candidate) => candidate.name === job.name);
  if (!step) throw new Error(`Workflow ${definition.name} version ${definition.version} has no step ${job.name}`);

  const instance = await instances.findOne({ _id });
  if (!instance) throw new Error(`Workflow ${_id.toHexString()} not found`);

  const stepName = step.name;
  let completeCalled = false;
  let workflowCompleted = false;
  async function complete(session: ClientSession, result?: unknown) {
    completeCalled = true;
    const current = await instances.findOneAndUpdate(
      { _id },
      { $addToSet: { completedSteps: stepName }, ...(result !== undefined && { $set: { [`results.${stepName}`]: result } }) },
      { session, returnDocument: "after" },
    );
    const completedSteps = current?.completedSteps ?? [];
    if (current?.status === "running") {
      const unblockedSteps = definition.steps.filter((_, index) => {
        const dependencies = dependenciesOf(definition, index);
        return dependencies.includes(stepName) && dependencies.every((dependency) => completedSteps.includes(dependency));
      });
      await enqueueSteps(
        queue,
        definition,
        unblockedSteps.map((unblocked) => unblocked.name),
        _id,
        session,
      );
      workflowCompleted = completedSteps.length === definition.steps.length;
      if (workflowCompleted) await instances.updateOne({ _id }, { $set: { status: "completed", finishedAt: new Date() } }, { session });
    }
    await markAsCompleted(session);
  }

  const result = await step.run(instance.input, { signal, complete, results: instance.results ?? {} });

  if (completeCalled) {
    const [committed] = await queue.getJobs([job.id]);
    if (committed?.status !== "completed") throw new Error(`Step ${step.name} called complete but its transaction did not commit`);
  } else {
    await db.client.withSession((session) => session.withTransaction(() => complete(session, result)));
  }
  const logContext = { workflowId: _id.toHexString(), name: definition.name, version: definition.version };
  logger.debug("step.completed", { ...logContext, step: stepName, jobId: job.id });
  if (workflowCompleted) logger.info("workflow.completed", logContext);
}

async function failWorkflowsWithFailedStep(queue: Queue, instances: Instances, definition: WorkflowDefinition, logger: WorkflowLogger) {
  let batch: FailedJob[] = [];
  for await (const job of queue.getFailedJobs(queueNameOf(definition))) {
    batch.push(job);
    if (batch.length < 500) continue;
    await failRunningWorkflowsOf(instances, batch, logger);
    batch = [];
  }
  await failRunningWorkflowsOf(instances, batch, logger);
}

async function failRunningWorkflowsOf(instances: Instances, failedJobs: FailedJob[], logger: WorkflowLogger) {
  if (failedJobs.length === 0) return;
  const running = await instances
    .find({ _id: { $in: failedJobs.map((job) => workflowIdOf(job.payload)) }, status: "running" }, { projection: { _id: 1 } })
    .toArray();
  for (const { _id } of running) {
    const job = failedJobs.find((candidate) => workflowIdOf(candidate.payload).equals(_id));
    if (job) await failWorkflowOf(instances, job, logger);
  }
}

async function failWorkflowOf(instances: Instances, job: FailedJob, logger: WorkflowLogger) {
  const reason = job.latestFailureReason ?? "";
  const failed = await instances.findOneAndUpdate(
    { _id: workflowIdOf(job.payload), status: "running" },
    { $set: { status: "failed", failedStep: job.name, failureReason: reason, finishedAt: new Date() } },
    { projection: { name: 1, version: 1 } },
  );
  if (!failed) return;
  const { _id, name, version } = failed;
  logger.error("workflow.failed", { workflowId: _id.toHexString(), name, version, failedStep: job.name, reason });
}

async function failWorkflowsOutOfTime(instances: Instances, logger: WorkflowLogger) {
  for (;;) {
    const now = new Date();
    const running = await instances.findOne({ status: "running", deadline: { $lte: now } }, { projection: { deadline: 1 } });
    if (!running) return;
    const reason = `Did not finish in time: its deadline was ${running.deadline?.toISOString()}`;
    const failed = await instances.findOneAndUpdate(
      { _id: running._id, status: "running", deadline: { $lte: now } },
      { $set: { status: "failed", failureReason: reason, finishedAt: now } },
      { projection: { name: 1, version: 1 } },
    );
    if (failed)
      logger.error("workflow.failed", { workflowId: failed._id.toHexString(), name: failed.name, version: failed.version, reason });
  }
}

function timeToFinish(finishWithinMs: number | undefined, from: Date) {
  return finishWithinMs === undefined ? {} : { finishWithinMs, deadline: new Date(from.getTime() + finishWithinMs) };
}

function checkedDependenciesOf(definition: WorkflowDefinition) {
  const { name, version, steps } = definition;
  const stepNames = steps.map((step) => step.name);
  const refuse = (problem: string) => new Error(`Workflow ${name} version ${version} ${problem}`);

  if (steps.length === 0) throw refuse("has no steps");
  const duplicate = stepNames.find((stepName, index) => stepNames.indexOf(stepName) !== index);
  if (duplicate !== undefined) throw refuse(`has more than one step named ${duplicate}`);

  const dependencies = steps.map((_, index) => [...new Set(dependenciesOf(definition, index))].toSorted());
  for (const [index, step] of steps.entries()) {
    const unknown = dependencies[index]?.find((dependency) => !stepNames.includes(dependency));
    if (unknown !== undefined) throw refuse(`has step ${step.name} depending on ${unknown}, which is not one of its steps`);
  }

  const reachable = new Set<string>();
  for (let size = -1; size !== reachable.size;) {
    size = reachable.size;
    for (const [index, step] of steps.entries()) {
      if (dependencies[index]?.every((dependency) => reachable.has(dependency))) reachable.add(step.name);
    }
  }
  const unreachable = stepNames.filter((stepName) => !reachable.has(stepName));
  if (unreachable.length > 0) throw refuse(`has steps that can never run because they depend on each other: ${unreachable.join(", ")}`);

  return dependencies;
}

function dependenciesOf({ steps }: WorkflowDefinition, index: number) {
  const previousStep = steps[index - 1];
  return steps[index]?.dependsOn ?? (previousStep ? [previousStep.name] : []);
}

function registeredDependenciesOf({ steps, dependencies }: RegisteredVersion) {
  return dependencies ?? steps.map((_, index) => steps.slice(Math.max(index - 1, 0), index));
}

function queueNameOf({ name, version }: WorkflowVersion) {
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
  finishWithinMs?: number;
  steps: WorkflowStep[];
};

export type WorkflowStep = {
  name: string;
  dependsOn?: string[];
  run: (input: unknown, context: StepContext) => unknown;
};

export type StepContext = {
  signal: AbortSignal;
  results: Record<string, unknown>;
  complete: (session: ClientSession, result?: unknown) => Promise<void>;
};

export type WorkflowWorkOptions = Omit<WorkOptions, "onJobFailed"> & {
  reconcileIntervalMs?: number;
};

export type StartOptions = {
  session: ClientSession;
  idempotencyKey?: string;
};

type WorkflowVersion = { name: string; version: number };

type RegisteredVersion = { _id: string; steps: string[]; dependencies?: string[][] };

type FailedJob = Job & { latestFailureReason?: string };

type Queue = ReturnType<typeof MongoQueue>;

type Instances = Collection<WorkflowDocument>;

type WorkflowDocument = {
  name: string;
  version: number;
  input: unknown;
  status: "running" | "completed" | "failed";
  startedAt: Date;
  finishedAt?: Date;
  finishWithinMs?: number;
  deadline?: Date;
  manualRetries?: Date[];
  results?: Record<string, unknown>;
  completedSteps?: string[];
  idempotencyKey?: string;
  failedStep?: string;
  failureReason?: string;
};
