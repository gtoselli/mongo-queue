import type { LogEvents, Logger } from "@mongo-queue/core";

export const SILENT_LOGGER: WorkflowLogger = { debug: () => {}, info: () => {}, warn: () => {}, error: () => {} };

export type WorkflowLogger = Logger<AllLogEvents>;

export type WorkflowLogEvents = {
  debug: {
    "workflow.started": WorkflowLogContext;
    "step.completed": WorkflowLogContext & { step: string; jobId: string };
  };
  info: {
    "workflow.completed": WorkflowLogContext;
  };
  warn: object;
  error: {
    "workflow.failed": WorkflowLogContext & { failedStep?: string; reason: string };
  };
};

export type WorkflowLogContext = { workflowId: string; name: string; version: number };

type AllLogEvents = { [Level in keyof LogEvents]: LogEvents[Level] & WorkflowLogEvents[Level] };
