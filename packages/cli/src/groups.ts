import { MongoQueue } from "@mongo-queue/core";
import { type ConnectedContext, inDatabaseOf } from "./mongo.ts";
import { table } from "./table.ts";

export function showGroup(context: ConnectedContext, group: string | undefined) {
  if (!group) throw new Error("Usage: mongo-queue groups show <group>");

  return inDatabaseOf(context, async (db) => {
    const { pending, running, completed, failed } = await MongoQueue({ db }).countGroupJobs(group);
    if (pending + running + completed + failed === 0) throw new Error(`There are no jobs in group ${group} in context ${context.name}`);
    return [
      `Group: ${group}`,
      "",
      table(["PENDING", "RUNNING", "COMPLETED", "FAILED"], [[pending, running, completed, failed]]),
      ...(failed > 0 ? ["", `See the failed jobs with: mongo-queue jobs list --group ${group}`] : []),
    ].join("\n");
  });
}
