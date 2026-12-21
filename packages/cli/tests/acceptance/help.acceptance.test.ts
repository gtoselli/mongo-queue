import { readFile } from "node:fs/promises";
import { describe, expect, it } from "vitest";
import { randomConfigPath, runCli } from "./utils.ts";

describe("show how to use the command line", () => {
  it("lists the commands when called without one, or with one it does not know", async () => {
    const withoutCommand = await runCli(randomConfigPath());
    const withUnknownCommand = await runCli(randomConfigPath(), "launch");

    expect(withoutCommand.exitCode).toBe(0);
    expect(withoutCommand.stdout).toContain("Usage: mongo-queue <command>");
    expect(withoutCommand.stdout).toContain("context add <name> --uri <uri> --db <database>");
    expect(withoutCommand.stdout).toContain("jobs list --queue <queue> [--status <status>]");
    expect(withoutCommand.stdout).toContain("--context <name>");
    expect(withUnknownCommand.stdout).toBe(withoutCommand.stdout);
  });

  it("is documented in the README with the same list of commands it prints", async () => {
    const readme = await readFile(new URL("../../../../README.md", import.meta.url), "utf8");

    const { stdout } = await runCli(randomConfigPath());

    expect(readme).toContain(`\`\`\`\n${stdout}\`\`\`\n`);
  });

  it("refuses an option it does not know", async () => {
    const { exitCode, stderr } = await runCli(randomConfigPath(), "status", "--tenant", "acme");

    expect(exitCode).toBe(1);
    expect(stderr).toContain("Unknown option '--tenant'");
  });
});
