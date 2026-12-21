import type { WithId } from "mongodb";
import type { JobDocument, JobHandler, JobHandlerContext, Jobs, WorkOptions } from "./types.ts";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { Logger } from "./logger.ts";
import { DEFAULT_RETENTION_MS, DEFAULT_WORK_OPTIONS } from "./defaults.ts";
import { inActiveSpan, tracedAttempt } from "./telemetry.ts";

export function createWorker(jobs: Jobs, queueName: string, handler: JobHandler, options: WorkOptions, logger: Logger) {
  const settings = checked({ ...DEFAULT_WORK_OPTIONS, ...options });
  const stopping = new AbortController();
  let loop: Promise<void> | undefined;

  let nextRescueAt = 0;

  async function run() {
    while (!stopping.signal.aborted) {
      const worked = await runOnce().catch((error: unknown) => {
        logger.error("worker.errored", { queueName, reason: reasonOf(error) });
        return false;
      });
      if (!worked) await sleep(settings.pollingIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
    }
  }

  async function runOnce() {
    if (Date.now() >= nextRescueAt) {
      await rescueStuckJobs(jobs, queueName, settings, logger);
      nextRescueAt = Date.now() + settings.rescuerIntervalMs;
    }
    const claim = await claimJobs(jobs, queueName, settings.batchSize);
    if (claim.found) await runBatch(claim.attempts);
    return claim.found;
  }

  async function runBatch(attempts: Attempt[]) {
    const completions: Completion[] = [];
    let next = 0;
    async function runNextJobs() {
      while (!stopping.signal.aborted) {
        const attempt = attempts[next++];
        if (!attempt) return;
        await runJob(jobs, attempt, handler, settings, logger, completions);
      }
    }
    await Promise.all(Array.from({ length: settings.concurrency }, runNextJobs));
    await releaseJobs(jobs, attempts.slice(next));
    await saveCompletions(jobs, completions);
    for (const { logCompleted } of completions) logCompleted();
  }

  return {
    start() {
      if (loop) return;
      loop = run();
      logger.info("worker.started", { queueName });
    },
    async stop() {
      stopping.abort();
      await loop;
      logger.info("worker.stopped", { queueName });
    },
  };
}

function checked(settings: WorkSettings) {
  for (const option of ["batchSize", "concurrency"] as const) {
    if (!Number.isInteger(settings[option]) || settings[option] < 1) {
      throw new Error(`${option} is ${settings[option]}: it must be a whole number, 1 or more`);
    }
  }
  return settings;
}

async function rescueStuckJobs(jobs: Jobs, queueName: string, { maxAttempts, rescueAfterMs }: WorkSettings, logger: Logger) {
  const { modifiedCount } = await jobs.updateMany(
    { queueName, status: "running", runningAt: { $lte: new Date(Date.now() - rescueAfterMs) } },
    [
      {
        $set: {
          status: { $cond: [{ $gte: ["$attempts", maxAttempts] }, "failed", "pending"] },
          latestFailureReason: `Job was still running after rescueAfterMs of ${rescueAfterMs}`,
        },
      },
    ],
  );
  if (modifiedCount > 0) logger.warn("jobs.rescued", { queueName, rescued: modifiedCount });
}

async function claimJobs(jobs: Jobs, queueName: string, batchSize: number) {
  const now = new Date();
  const due = { status: "pending" as const, startAfter: { $lte: now } };
  if (batchSize === 1) {
    const job = await jobs.findOneAndUpdate(
      { queueName, ...due },
      { $set: { status: "running", runningAt: now }, $inc: { attempts: 1 } },
      { sort: { startAfter: 1, _id: 1 }, returnDocument: "after" },
    );
    return { found: job !== null, attempts: job ? [attemptOf(job)] : [] };
  }

  const candidates = await jobs
    .find({ queueName, ...due }, { projection: { _id: 1 } })
    .sort({ startAfter: 1, _id: 1 })
    .limit(batchSize)
    .toArray();
  if (candidates.length === 0) return { found: false, attempts: [] };

  const ids = candidates.map((candidate) => candidate._id);
  const claimToken = randomUUID();
  const { modifiedCount } = await jobs.updateMany(
    { _id: { $in: ids }, ...due },
    { $set: { status: "running", runningAt: now, claimToken }, $inc: { attempts: 1 } },
  );
  const claimed =
    modifiedCount === 0
      ? []
      : await jobs
          .find({ _id: { $in: ids }, status: "running", claimToken })
          .sort({ startAfter: 1, _id: 1 })
          .toArray();
  return { found: true, attempts: claimed.map((job) => attemptOf(job)) };
}

async function releaseJobs(jobs: Jobs, attempts: Attempt[]) {
  if (attempts.length === 0) return;
  await jobs.bulkWrite(
    attempts.map(({ filter }) => ({ updateOne: { filter, update: { $set: { status: "pending" }, $inc: { attempts: -1 } } } })),
    { ordered: false },
  );
}

function attemptOf(job: WithId<JobDocument>) {
  const retentionMs = job.retentionMs ?? DEFAULT_RETENTION_MS;
  const publicJob = { id: job._id.toHexString(), name: job.name, payload: job.payload };
  return {
    publicJob,
    traceContext: job.traceContext,
    logContext: { queueName: job.queueName, jobId: publicJob.id, name: job.name, attempt: job.attempts },
    filter: { _id: job._id, status: "running" as const, attempts: job.attempts },
    completed: () => ({
      $set: { status: "completed" as const, ...(Number.isFinite(retentionMs) && { deleteAfter: new Date(Date.now() + retentionMs) }) },
    }),
  };
}

async function runJob(
  jobs: Jobs,
  attempt: Attempt,
  handler: JobHandler,
  { maxAttempts, retryDelayMs, backoffMultiplier, maxDurationMs, onJobFailed }: WorkSettings,
  logger: Logger,
  completions: Completion[],
) {
  const { publicJob, logContext, filter, completed } = attempt;
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(new Error(`Job exceeded maxDurationMs of ${maxDurationMs}`)), maxDurationMs);
  const context: JobHandlerContext = {
    signal: timeout.signal,
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.updateOne(filter, completed(), { session });
      if (matchedCount === 0) throw new Error("Job is no longer running this attempt");
    },
  };

  await tracedAttempt({ ...logContext, id: publicJob.id, traceContext: attempt.traceContext }, async (failed) => {
    logger.debug("job.claimed", logContext);

    try {
      await Promise.race([handler(publicJob, context), rejectOnAbort(timeout.signal)]);
      completions.push({ ...attempt, logCompleted: inActiveSpan(() => logger.debug("job.completed", logContext)) });
    } catch (error) {
      failed(error);
      const latestFailureReason = reasonOf(error);
      const retry = logContext.attempt < maxAttempts;
      const { matchedCount } = await jobs.updateOne(filter, {
        $set: {
          status: retry ? "pending" : "failed",
          startAfter: new Date(Date.now() + retryDelayMs * backoffMultiplier ** (logContext.attempt - 1)),
          latestFailureReason,
        },
      });
      if (matchedCount === 0) return;
      if (retry) {
        logger.warn("job.attempt_failed", { ...logContext, reason: latestFailureReason });
        return;
      }
      logger.error("job.failed", { ...logContext, reason: latestFailureReason });
      await (async () => onJobFailed?.(publicJob, latestFailureReason))().catch((onJobFailedError: unknown) => {
        logger.error("on_job_failed.threw", { ...logContext, reason: reasonOf(onJobFailedError) });
      });
    } finally {
      clearTimeout(timer);
    }
  });
}

async function saveCompletions(jobs: Jobs, completions: Completion[]) {
  if (completions.length === 0) return;
  await jobs.bulkWrite(
    completions.map(({ filter, completed }) => ({ updateOne: { filter, update: completed() } })),
    { ordered: false },
  );
}

function rejectOnAbort(signal: AbortSignal) {
  return new Promise<never>((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

function reasonOf(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

type WorkSettings = typeof DEFAULT_WORK_OPTIONS & Pick<WorkOptions, "onJobFailed">;

type Attempt = ReturnType<typeof attemptOf>;

type Completion = Attempt & { logCompleted: () => void };
