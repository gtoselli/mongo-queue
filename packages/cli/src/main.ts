#!/usr/bin/env node
import { parseArgs } from "node:util";
import { addContext, contextNamed, listContexts, removeContext, useContext } from "./contexts.ts";
import { showGroup } from "./groups.ts";
import { listJobs, showJob } from "./jobs.ts";
import { retryJobs } from "./retry.ts";
import { statusOf } from "./status.ts";
import { listWorkflows, retryWorkflow, showWorkflow } from "./workflows.ts";

try {
  console.log(await run(process.argv.slice(2)));
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
}

async function run(args: string[]) {
  const { positionals, values } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      context: { type: "string" },
      db: { type: "string" },
      group: { type: "string" },
      limit: { type: "string" },
      name: { type: "string" },
      queue: { type: "string" },
      status: { type: "string" },
      uri: { type: "string" },
      yes: { type: "boolean" },
    },
  });
  const [command, ...rest] = positionals;

  if (command === "status") return statusOf(await contextNamed(values.context));
  const [action, name] = rest;
  if (command === "jobs" && action === "list") return listJobs(await contextNamed(values.context), values);
  if (command === "jobs" && action === "show") return showJob(await contextNamed(values.context), name);
  if (command === "jobs" && action === "retry") return retryJobs(await contextNamed(values.context), name, values);
  if (command === "groups" && action === "show") return showGroup(await contextNamed(values.context), name);
  if (command === "workflows" && action === "list") return listWorkflows(await contextNamed(values.context), values);
  if (command === "workflows" && action === "show") return showWorkflow(await contextNamed(values.context), name);
  if (command === "workflows" && action === "retry") return retryWorkflow(await contextNamed(values.context), name);
  if (command !== "context") return usage();

  if (action === "list") return listContexts();
  if (action === "add") {
    if (!name || !values.uri || !values.db) throw new Error("Usage: mongo-queue context add <name> --uri <uri> --db <database>");
    return addContext(name, { uri: values.uri, db: values.db });
  }
  if (action === "use" && name) return useContext(name);
  if (action === "remove" && name) return removeContext(name);
  return usage();
}

function usage() {
  return `Usage: mongo-queue <command>

  context add <name> --uri <uri> --db <database>   Save a MongoDB server and database under a name
  context list                                     List the saved contexts
  context use <name>                               Make a context the current one
  context remove <name>                            Forget a context
  status                                           Show the jobs of each queue, by status
  jobs list --queue <queue> [--status <status>]    List the jobs of a queue, the failed ones unless told otherwise
  jobs list --group <group> [--status <status>]    List the jobs of a group, in all its queues unless --queue is given
  jobs show <id>                                   Show everything about one job, with its payload
  jobs retry <id>                                  Make a failed job run again
  jobs retry --queue <queue> --yes                 Make all the failed jobs of a queue run again
  groups show <group>                              Show how many jobs of a group are in each status
  workflows list [--status <status>]               List the workflows, the failed ones unless told otherwise
  workflows show <id>                              Show one workflow, with its input and what each step did
  workflows retry <id>                             Make a failed workflow go on from where it stopped

  status, jobs, groups and workflows work on the current context, or on the one given with --context <name>`;
}
