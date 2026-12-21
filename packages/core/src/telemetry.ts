import { type Context, context, propagation, type Span, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";

export function tracedEnqueue<T>(queueName: string, jobCount: number, enqueue: (traceContext: TraceContext | undefined) => Promise<T>) {
  const attributes = { ...attributesOf(queueName, "send"), ...(jobCount > 1 && { "messaging.batch.message_count": jobCount }) };
  return tracer.startActiveSpan(`send ${queueName}`, { kind: SpanKind.PRODUCER, attributes }, (span) => {
    const traceContext: TraceContext = {};
    propagation.inject(context.active(), traceContext);
    return ending(span, () => enqueue(Object.keys(traceContext).length > 0 ? traceContext : undefined));
  });
}

export function tracedAttempt<T>(job: TracedJob, attempt: (failed: (error: unknown) => void) => Promise<T>) {
  const attributes = {
    ...attributesOf(job.queueName, "process"),
    "messaging.message.id": job.id,
    "mongo_queue.job.name": job.name,
    "mongo_queue.job.attempt": job.attempt,
  };
  const parent: Context = propagation.extract(context.active(), job.traceContext ?? {});
  return tracer.startActiveSpan(`process ${job.queueName}`, { kind: SpanKind.CONSUMER, attributes }, parent, (span) =>
    ending(span, () => attempt((error) => fail(span, error))),
  );
}

export function inActiveSpan(run: () => void) {
  const active = context.active();
  return () => context.with(active, run);
}

async function ending<T>(span: Span, run: () => Promise<T>) {
  try {
    return await run();
  } catch (error) {
    fail(span, error);
    throw error;
  } finally {
    span.end();
  }
}

function fail(span: Span, error: unknown) {
  const message = error instanceof Error ? error.message : String(error);
  span.recordException(error instanceof Error ? error : message);
  span.setStatus({ code: SpanStatusCode.ERROR, message });
}

function attributesOf(queueName: string, operation: "process" | "send") {
  return { "messaging.system": "mongo-queue", "messaging.destination.name": queueName, "messaging.operation.type": operation };
}

const tracer = trace.getTracer("@mongo-queue/core");

export type TraceContext = Record<string, string>;

type TracedJob = { queueName: string; id: string; name: string; attempt: number; traceContext?: TraceContext | undefined };
