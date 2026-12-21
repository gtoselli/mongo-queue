#!/usr/bin/env node
import { parseArgs } from "node:util";
import { addContext, contextNamed, listContexts, removeContext, useContext } from "./contexts.ts";
import { statusOf } from "./status.ts";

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
    options: { context: { type: "string" }, db: { type: "string" }, uri: { type: "string" } },
  });
  const [command, ...rest] = positionals;

  if (command === "status") return statusOf(await contextNamed(values.context));
  if (command !== "context") return usage();

  const [action, name] = rest;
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
  status [--context <name>]                        Show the jobs of each queue, by status`;
}
