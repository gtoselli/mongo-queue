import type { WithId } from "mongodb";
import type { BatchJobHandler, JobDocument, JobHandler, JobHandlerContext, Jobs, WorkOptions } from "./types.ts";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { Logger } from "./logger.ts";
import { DEFAULT_RETENTION_MS, DEFAULT_WORK_OPTIONS } from "./defaults.ts";
import { inActiveSpan, tracedAttempt, tracedBatch } from "./telemetry.ts";

export function createWorker(jobs: Jobs, queueName: string, handler: Handler, options: WorkOptions, logger: Logger) {
  const settings = settingsOf(options, "batch" in handler);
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
    if (claim.attempts.length > 0) await runBatch(claim.attempts);
    return claim.found;
  }

  async function runBatch(attempts: Attempt[]) {
    const done: Done = { completed: [], logsAfterSave: [] };
    if ("batch" in handler) await runJobsTogether(jobs, queueName, attempts, handler.batch, settings, logger, done);
    else await runJobsOneByOne(attempts, handler.job, done);
    await saveCompletions(jobs, done.completed);
    for (const log of done.logsAfterSave) log();
  }

  async function runJobsOneByOne(attempts: Attempt[], jobHandler: JobHandler, done: Done) {
    let next = 0;
    async function runNextJobs() {
      while (!stopping.signal.aborted) {
        const attempt = attempts[next++];
        if (!attempt) return;
        await runJob(jobs, attempt, jobHandler, settings, logger, done);
      }
    }
    await Promise.all(Array.from({ length: settings.concurrency }, runNextJobs));
    await releaseJobs(jobs, attempts.slice(next));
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

function settingsOf(options: WorkOptions, oneCallPerBatch: boolean): WorkSettings {
  const settings = { ...DEFAULT_WORK_OPTIONS, ...options };
  const { batchSize, concurrency, maxDurationMs } = settings;
  for (const [option, value] of Object.entries({ batchSize, concurrency })) {
    if (!Number.isInteger(value) || value < 1) throw new Error(`${option} is ${value}: it must be a whole number, 1 or more`);
  }
  if (batchSize === 1) return settings;

  const batchMaxDurationMs = (oneCallPerBatch ? 1 : Math.ceil(batchSize / concurrency)) * maxDurationMs;
  if (options.rescueAfterMs === undefined) return { ...settings, rescueAfterMs: Math.max(settings.rescueAfterMs, batchMaxDurationMs) };
  if (options.rescueAfterMs < batchMaxDurationMs) {
    throw new Error(
      `rescueAfterMs is ${options.rescueAfterMs}: it must be at least ${batchMaxDurationMs}, the time a batch can take with batchSize ${batchSize}, concurrency ${concurrency} and maxDurationMs ${maxDurationMs}`,
    );
  }
  return settings;
}

async function rescueStuckJobs(jobs: Jobs, queueName: string, { maxAttempts, rescueAfterMs }: WorkSettings, logger: Logger) {
  const now = new Date();
  const reason = `Job was still running after rescueAfterMs of ${rescueAfterMs}`;
  const outOfAttempts = { $gte: ["$attempts", maxAttempts] };
  const { modifiedCount } = await jobs.updateMany(
    { queueName, status: "running", runningAt: { $lte: new Date(now.getTime() - rescueAfterMs) } },
    [
      {
        $set: {
          status: { $cond: [outOfAttempts, "failed", "pending"] },
          finishedAt: { $cond: [outOfAttempts, now, "$$REMOVE"] },
          latestFailureReason: reason,
          failures: {
            $concatArrays: [{ $ifNull: ["$failures", []] }, [{ attempt: "$attempts", startedAt: "$runningAt", failedAt: now, reason }]],
          },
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
    startedAt: job.runningAt,
    logContext: { queueName: job.queueName, jobId: publicJob.id, name: job.name, attempt: job.attempts },
    filter: { _id: job._id, status: "running" as const, attempts: job.attempts },
    completed: () => {
      const finishedAt = new Date();
      const deleteAfter = Number.isFinite(retentionMs) && { deleteAfter: new Date(finishedAt.getTime() + retentionMs) };
      return { $set: { status: "completed" as const, finishedAt, ...deleteAfter } };
    },
  };
}

async function runJob(jobs: Jobs, attempt: Attempt, handler: JobHandler, settings: WorkSettings, logger: Logger, done: Done) {
  const { publicJob, logContext, filter, completed } = attempt;
  const limit = timeLimit("Job", settings.maxDurationMs);
  const context: JobHandlerContext = {
    signal: limit.signal,
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.updateOne(filter, completed(), { session });
      if (matchedCount === 0) throw new Error("Job is no longer running this attempt");
    },
  };

  await tracedAttempt({ ...logContext, id: publicJob.id, traceContext: attempt.traceContext }, async (failed) => {
    logger.debug("job.claimed", logContext);

    try {
      await Promise.race([handler(publicJob, context), limit.expired]);
      done.completed.push(attempt);
      done.logsAfterSave.push(inActiveSpan(() => logger.debug("job.completed", logContext)));
    } catch (error) {
      failed(error);
      await saveFailure(jobs, attempt, reasonOf(error), settings, logger);
    } finally {
      limit.clear();
    }
  });
}

async function runJobsTogether(
  jobs: Jobs,
  queueName: string,
  attempts: Attempt[],
  handler: BatchJobHandler,
  settings: WorkSettings,
  logger: Logger,
  done: Done,
) {
  const limit = timeLimit("Batch", settings.maxDurationMs);
  const context: JobHandlerContext = {
    signal: limit.signal,
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.bulkWrite(
        attempts.map(({ filter, completed }) => ({ updateOne: { filter, update: completed() } })),
        { session, ordered: false },
      );
      if (matchedCount < attempts.length) throw new Error("Some jobs of the batch are no longer running this attempt");
    },
  };

  await tracedBatch(
    queueName,
    attempts.map((attempt) => attempt.traceContext),
    async (failed) => {
      logger.debug("jobs.claimed", { queueName, claimed: attempts.length, jobIds: attempts.map(({ publicJob }) => publicJob.id) });

      const reasons = new Map<string, string>();
      try {
        const result = await Promise.race([
          handler(
            attempts.map((attempt) => attempt.publicJob),
            context,
          ),
          limit.expired,
        ]);
        for (const { id, reason } of result ? result.failed : []) reasons.set(id, reason);
      } catch (error) {
        failed(error);
        for (const { publicJob } of attempts) reasons.set(publicJob.id, reasonOf(error));
      } finally {
        limit.clear();
      }

      const completed = attempts.filter(({ publicJob }) => !reasons.has(publicJob.id));
      for (const attempt of attempts) {
        const reason = reasons.get(attempt.publicJob.id);
        if (reason !== undefined) await saveFailure(jobs, attempt, reason, settings, logger);
      }
      if (completed.length === 0) return;
      done.completed.push(...completed);
      const jobIds = completed.map(({ publicJob }) => publicJob.id);
      done.logsAfterSave.push(inActiveSpan(() => logger.debug("jobs.completed", { queueName, completed: jobIds.length, jobIds })));
    },
  );
}

function timeLimit(subject: "Batch" | "Job", maxDurationMs: number) {
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(new Error(`${subject} exceeded maxDurationMs of ${maxDurationMs}`)), maxDurationMs);
  return { signal: timeout.signal, expired: rejectOnAbort(timeout.signal), clear: () => clearTimeout(timer) };
}

async function saveFailure(
  jobs: Jobs,
  { publicJob, logContext, filter, startedAt }: Attempt,
  reason: string,
  { maxAttempts, retryDelayMs, backoffMultiplier, onJobFailed }: WorkSettings,
  logger: Logger,
) {
  const retry = logContext.attempt < maxAttempts;
  const failedAt = new Date();
  const { matchedCount } = await jobs.updateOne(filter, {
    $set: retry
      ? {
          status: "pending",
          startAfter: new Date(failedAt.getTime() + retryDelayMs * backoffMultiplier ** (logContext.attempt - 1)),
          latestFailureReason: reason,
        }
      : { status: "failed", finishedAt: failedAt, latestFailureReason: reason },
    $push: { failures: { attempt: logContext.attempt, ...(startedAt && { startedAt }), failedAt, reason } },
  });
  if (matchedCount === 0) return;
  if (retry) {
    logger.warn("job.attempt_failed", { ...logContext, reason });
    return;
  }
  logger.error("job.failed", { ...logContext, reason });
  await (async () => onJobFailed?.(publicJob, reason))().catch((onJobFailedError: unknown) => {
    logger.error("on_job_failed.threw", { ...logContext, reason: reasonOf(onJobFailedError) });
  });
}

async function saveCompletions(jobs: Jobs, completions: Attempt[]) {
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

type Done = { completed: Attempt[]; logsAfterSave: (() => void)[] };

type Handler = { batch: BatchJobHandler } | { job: JobHandler };
