import { MongoWorkflows } from "@mongo-queue/workflows";
import { BSON, ObjectId, type WithId } from "mongodb";
import { durationOf, onOneLine, secondOf } from "./format.ts";
import { type ConnectedContext, inDatabaseOf } from "./mongo.ts";
import { inColumns, table } from "./table.ts";

export function listWorkflows(context: ConnectedContext, { name, status = "failed", limit = "20" }: ListOptions) {
  if (!STATUSES.includes(status)) {
    throw new Error(`There is no status named ${status}: use ${STATUSES.slice(0, -1).join(", ")} or ${STATUSES.at(-1)}`);
  }
  if (!/^[1-9]\d*$/.test(limit)) throw new Error(`The limit is ${limit}: it must be a whole number, 1 or more`);

  return inDatabaseOf(context, async (db) => {
    const workflows = await db
      .collection<Workflow>("workflows")
      .find({ status, ...(name && { name }) })
      .sort({ _id: -1 })
      .limit(Number(limit))
      .toArray();
    if (workflows.length === 0) return `No ${status} workflows${name ? ` named ${name}` : ""}`;
    const columns = status === "failed" ? 6 : 4;
    return table(
      ["ID", "NAME", "VERSION", "STARTED AT", "FAILED STEP", "REASON"].slice(0, columns),
      workflows.map((workflow) =>
        [
          workflow._id.toHexString(),
          workflow.name,
          workflow.version,
          secondOf(workflow.startedAt),
          workflow.failedStep ?? "",
          onOneLine(workflow.failureReason ?? ""),
        ].slice(0, columns),
      ),
    );
  });
}

export function showWorkflow(context: ConnectedContext, id: string | undefined) {
  if (!id) throw new Error("Usage: mongo-queue workflows show <id>");
  if (!ObjectId.isValid(id) || id.length !== 24) throw new Error(`${id} is not the id of a workflow`);

  return inDatabaseOf(context, async (db) => {
    const workflow = await db.collection<Workflow>("workflows").findOne({ _id: new ObjectId(id) });
    if (!workflow) throw new Error(`There is no workflow with id ${id} in context ${context.name}`);
    const { name, version, startedAt } = workflow;
    const definition = await db.collection<Definition>("workflow_definitions").findOne({ _id: `${name}@${version}` });
    const jobs = await db
      .collection<StepJob>("jobs")
      .find({ queueName: `workflow:${name}:${version}`, "payload.workflowId": id })
      .toArray();
    const steps = stepsOf(workflow, definition, jobs);
    const failedJob = jobs.find((job) => job.name === workflow.failedStep);
    return [
      inColumns(
        [
          ["ID:", id],
          ["Name:", name],
          ["Version:", String(version)],
          ["Status:", workflow.status],
          ["Started:", startedAt.toISOString()],
          ["Deadline:", workflow.deadline?.toISOString() ?? ""],
          ["Retried:", retriesOf(workflow.manualRetries ?? [])],
          ["Idempotency key:", workflow.idempotencyKey ?? ""],
        ].filter(([, value]) => value !== ""),
      ),
      "",
      "Input:",
      BSON.EJSON.stringify(workflow.input, undefined, 2, { relaxed: true }),
      "",
      "Steps:",
      table(
        ["STEP", "STATUS", "RAN", "ATTEMPTS", "AFTER", "JOB ID"],
        steps.map(({ job, ...step }) => [
          step.name,
          step.status,
          job?.runningAt && job.finishedAt ? durationOf(job.finishedAt.getTime() - job.runningAt.getTime()) : "",
          job?.attempts ?? "",
          step.dependencies.join(", "),
          job?._id.toHexString() ?? "",
        ]),
      ),
      ...(workflow.failedStep ? ["", `Failed at ${workflow.failedStep}: ${onOneLine(workflow.failureReason ?? "")}`] : []),
      ...(workflow.failureReason && !workflow.failedStep ? ["", `Failed: ${onOneLine(workflow.failureReason)}`] : []),
      ...(failedJob ? [`See its attempts with: mongo-queue jobs show ${failedJob._id.toHexString()}`] : []),
      ...(workflow.finishedAt ? ["", `Finished ${durationOf(workflow.finishedAt.getTime() - startedAt.getTime())} after it started`] : []),
      ...(workflow.results ? ["", "Results:", BSON.EJSON.stringify(workflow.results, undefined, 2, { relaxed: true })] : []),
    ].join("\n");
  });
}

export function retryWorkflow(context: ConnectedContext, id: string | undefined) {
  if (!id) throw new Error("Usage: mongo-queue workflows retry <id>");
  if (!ObjectId.isValid(id) || id.length !== 24) throw new Error(`${id} is not the id of a workflow`);

  return inDatabaseOf(context, async (db) => {
    const workflow = await db.collection<Workflow>("workflows").findOne({ _id: new ObjectId(id) });
    if (!workflow) throw new Error(`There is no workflow with id ${id} in context ${context.name}`);
    const { retried } = await MongoWorkflows({ db, workflows: [] }).retry(id);
    if (!retried) throw new Error(`Workflow ${id} is ${workflow.status}: only a failed workflow can be retried`);
    return `Workflow ${id} is running again`;
  });
}

function retriesOf(manualRetries: Date[]) {
  const last = manualRetries.at(-1)?.toISOString() ?? "";
  return manualRetries.length > 1 ? `${manualRetries.length} times, the last at ${last}` : last;
}

function stepsOf(workflow: Workflow, definition: Definition | null, jobs: WithId<StepJob>[]) {
  const names = definition?.steps ?? [];
  const dependenciesOf = (index: number) => definition?.dependencies?.[index] ?? names.slice(Math.max(index - 1, 0), index);
  return names.map((name, index) => {
    const job = jobs.find((candidate) => candidate.name === name);
    const withoutJob = workflow.completedSteps?.includes(name) ? "completed" : workflow.status === "failed" ? "not started" : "waiting";
    return { name, job, status: job?.status ?? withoutJob, dependencies: dependenciesOf(index) };
  });
}

const STATUSES = ["running", "completed", "failed"];

type ListOptions = { name?: string | undefined; status?: string | undefined; limit?: string | undefined };

type Workflow = {
  name: string;
  version: number;
  input: unknown;
  status: string;
  startedAt: Date;
  finishedAt?: Date;
  deadline?: Date;
  manualRetries?: Date[];
  results?: Record<string, unknown>;
  completedSteps?: string[];
  idempotencyKey?: string;
  failedStep?: string;
  failureReason?: string;
};

type Definition = { _id: string; steps: string[]; dependencies?: string[][] };

type StepJob = { name: string; status: string; attempts: number; runningAt?: Date; finishedAt?: Date };
