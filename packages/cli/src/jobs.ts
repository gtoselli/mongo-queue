import { BSON, ObjectId, type WithId } from "mongodb";
import { type ConnectedContext, inDatabaseOf } from "./mongo.ts";
import { inColumns, table } from "./table.ts";

export function listJobs(context: ConnectedContext, { queue, status = "failed", limit = "20" }: ListOptions) {
  if (!queue) throw new Error(`Usage: mongo-queue jobs list --queue <queue> [--status ${STATUSES.join("|")}] [--limit <number>]`);
  if (!STATUSES.includes(status)) {
    throw new Error(`There is no status named ${status}: use ${STATUSES.slice(0, -1).join(", ")} or ${STATUSES.at(-1)}`);
  }
  if (!/^[1-9]\d*$/.test(limit)) throw new Error(`The limit is ${limit}: it must be a whole number, 1 or more`);

  return inDatabaseOf(context, async (db) => {
    const jobs = await db.collection<Job>("jobs").find({ queueName: queue, status }).sort({ _id: -1 }).limit(Number(limit)).toArray();
    if (jobs.length === 0) return `No ${status} jobs in queue ${queue}`;
    const [timeHeader, timeField] = TIME_BY_STATUS[status] ?? ["FINISHED AT", "finishedAt"];
    return table(
      ["ID", "NAME", "ATTEMPTS", timeHeader, "REASON"],
      jobs.map((job) => [
        job._id.toHexString(),
        job.name,
        job.attempts,
        secondOf(job[timeField]),
        onOneLine(job.latestFailureReason ?? ""),
      ]),
    );
  });
}

export function showJob(context: ConnectedContext, id: string | undefined) {
  if (!id) throw new Error("Usage: mongo-queue jobs show <id>");
  if (!ObjectId.isValid(id) || id.length !== 24) throw new Error(`${id} is not the id of a job`);

  return inDatabaseOf(context, async (db) => {
    const job = await db.collection<Job>("jobs").findOne({ _id: new ObjectId(id) });
    if (!job) throw new Error(`There is no job with id ${id} in context ${context.name}`);
    const enqueuedAt = job.enqueuedAt ?? job._id.getTimestamp();
    return [
      inColumns(
        [
          ["ID:", id],
          ["Queue:", job.queueName],
          ["Name:", job.name],
          ["Status:", job.status],
          ["Attempts:", String(job.attempts)],
          ["Idempotency key:", job.idempotencyKey ?? ""],
        ].filter(([, value]) => value !== ""),
      ),
      "",
      "Payload:",
      BSON.EJSON.stringify(job.payload, undefined, 2, { relaxed: true }),
      "",
      "Lifecycle:",
      inColumns([[job.enqueuedAt?.toISOString() ?? secondOf(enqueuedAt), "enqueued"], ...lifecycleOf(job, enqueuedAt)]),
      ...(job.finishedAt ? ["", `Finished ${durationOf(job.finishedAt.getTime() - enqueuedAt.getTime())} after it was enqueued`] : []),
    ].join("\n");
  });
}

function lifecycleOf(job: WithId<Job>, enqueuedAt: Date) {
  const lines: string[][] = [];
  const manualRetries = [...(job.manualRetries ?? [])];
  let previous = enqueuedAt;
  function retriedUntil(time: number) {
    while (manualRetries[0] && manualRetries[0].getTime() <= time) {
      const at = manualRetries.shift() ?? previous;
      lines.push([at.toISOString(), "retried by hand", `after ${durationOf(at.getTime() - previous.getTime())}`]);
      previous = at;
    }
  }
  function started(attempt: number, at: Date | undefined) {
    if (!at) return;
    retriedUntil(at.getTime());
    lines.push([at.toISOString(), `attempt ${attempt} started`, `waited ${durationOf(at.getTime() - previous.getTime())}`]);
    previous = at;
  }
  function ended(attempt: number, outcome: string, at: Date, reason = "") {
    retriedUntil(at.getTime());
    lines.push([
      at.toISOString(),
      `attempt ${attempt} ${outcome}`,
      `ran ${durationOf(at.getTime() - previous.getTime())}`,
      onOneLine(reason),
    ]);
    previous = at;
  }

  const failures = job.failures ?? [];
  for (const failure of failures) {
    started(failure.attempt, failure.startedAt);
    ended(failure.attempt, "failed", failure.failedAt, failure.reason);
  }
  const lastAttemptFailed = failures.at(-1)?.attempt === job.attempts;
  if (job.attempts > 0 && !lastAttemptFailed) {
    started(job.attempts, job.runningAt);
    if (job.status === "completed" && job.finishedAt) ended(job.attempts, "completed", job.finishedAt);
  }
  retriedUntil(Infinity);
  if (job.status === "pending") lines.push([job.startAfter.toISOString(), `attempt ${job.attempts + 1} due`]);
  return lines;
}

function durationOf(milliseconds: number) {
  if (milliseconds < 1000) return `${milliseconds}ms`;
  if (milliseconds < 60_000) return `${(milliseconds / 1000).toFixed(1)}s`;
  const seconds = Math.floor(milliseconds / 1000);
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
  return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m`;
}

function secondOf(date: Date | undefined) {
  return date ? `${date.toISOString().slice(0, 19)}Z` : "";
}

function onOneLine(reason: string) {
  const line = reason.replaceAll(/\s+/g, " ");
  return line.length > REASON_LENGTH ? `${line.slice(0, REASON_LENGTH - 1)}…` : line;
}

const STATUSES = ["pending", "running", "completed", "failed"];

const REASON_LENGTH = 80;

const TIME_BY_STATUS: Record<string, [header: string, field: "runningAt" | "startAfter"]> = {
  pending: ["START AFTER", "startAfter"],
  running: ["RUNNING SINCE", "runningAt"],
};

type ListOptions = { queue?: string | undefined; status?: string | undefined; limit?: string | undefined };

type Job = {
  queueName: string;
  name: string;
  payload: unknown;
  status: string;
  attempts: number;
  enqueuedAt?: Date;
  startAfter: Date;
  runningAt?: Date;
  finishedAt?: Date;
  latestFailureReason?: string;
  failures?: { attempt: number; startedAt?: Date; failedAt: Date; reason: string }[];
  manualRetries?: Date[];
  idempotencyKey?: string;
};
