import type { WithId } from "mongodb";
import type { JobDocument, JobHandler, JobHandlerContext, Jobs, WorkOptions } from "./types.ts";
import { setTimeout as sleep } from "node:timers/promises";
import type { Logger } from "./logger.ts";
import { DEFAULT_RETENTION_MS, DEFAULT_WORK_OPTIONS } from "./defaults.ts";
import { tracedAttempt } from "./telemetry.ts";

export function createWorker(jobs: Jobs, queueName: string, handler: JobHandler, options: WorkOptions, logger: Logger) {
  const settings = { ...DEFAULT_WORK_OPTIONS, ...options };
  const stopping = new AbortController();
  let loop: Promise<void> | undefined;

  let nextRescueAt = 0;

  async function run() {
    while (!stopping.signal.aborted) {
      if (Date.now() >= nextRescueAt) {
        await rescueStuckJobs(jobs, queueName, settings, logger);
        nextRescueAt = Date.now() + settings.rescuerIntervalMs;
      }
      const job = await claimJob(jobs, queueName);
      if (job) await runJob(jobs, job, handler, settings, logger);
      else await sleep(settings.pollingIntervalMs, undefined, { signal: stopping.signal }).catch(() => {});
    }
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

function claimJob(jobs: Jobs, queueName: string) {
  const now = new Date();
  return jobs.findOneAndUpdate(
    { queueName, status: "pending", startAfter: { $lte: now } },
    { $set: { status: "running", runningAt: now }, $inc: { attempts: 1 } },
    { sort: { startAfter: 1, _id: 1 }, returnDocument: "after" },
  );
}

async function runJob(
  jobs: Jobs,
  job: WithId<JobDocument>,
  handler: JobHandler,
  { maxAttempts, retryDelayMs, backoffMultiplier, maxDurationMs, onJobFailed }: WorkSettings,
  logger: Logger,
) {
  const thisAttempt = { _id: job._id, status: "running" as const, attempts: job.attempts };
  const retentionMs = job.retentionMs ?? DEFAULT_RETENTION_MS;
  const completed = () => ({
    $set: { status: "completed" as const, ...(Number.isFinite(retentionMs) && { deleteAfter: new Date(Date.now() + retentionMs) }) },
  });
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(new Error(`Job exceeded maxDurationMs of ${maxDurationMs}`)), maxDurationMs);
  const context: JobHandlerContext = {
    signal: timeout.signal,
    async markAsCompleted(session) {
      const { matchedCount } = await jobs.updateOne(thisAttempt, completed(), { session });
      if (matchedCount === 0) throw new Error("Job is no longer running this attempt");
    },
  };

  const publicJob = { id: job._id.toHexString(), name: job.name, payload: job.payload };
  const logContext = { queueName: job.queueName, jobId: publicJob.id, name: job.name, attempt: job.attempts };
  await tracedAttempt({ ...logContext, id: publicJob.id, traceContext: job.traceContext }, async (failed) => {
    logger.debug("job.claimed", logContext);

    try {
      await Promise.race([handler(publicJob, context), rejectOnAbort(timeout.signal)]);
      await jobs.updateOne(thisAttempt, completed());
      logger.debug("job.completed", logContext);
    } catch (error) {
      failed(error);
      const latestFailureReason = error instanceof Error ? error.message : String(error);
      const retry = job.attempts < maxAttempts;
      const { matchedCount } = await jobs.updateOne(thisAttempt, {
        $set: {
          status: retry ? "pending" : "failed",
          startAfter: new Date(Date.now() + retryDelayMs * backoffMultiplier ** (job.attempts - 1)),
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
        logger.error("on_job_failed.threw", {
          ...logContext,
          reason: onJobFailedError instanceof Error ? onJobFailedError.message : String(onJobFailedError),
        });
      });
    } finally {
      clearTimeout(timer);
    }
  });
}

function rejectOnAbort(signal: AbortSignal) {
  return new Promise<never>((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

type WorkSettings = typeof DEFAULT_WORK_OPTIONS & Pick<WorkOptions, "onJobFailed">;
