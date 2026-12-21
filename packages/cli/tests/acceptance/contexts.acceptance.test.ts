import { stat } from "node:fs/promises";
import { beforeEach, describe, expect, it } from "vitest";
import { randomConfigPath, runCli } from "./utils.ts";

describe("keep the servers to work on as named contexts", () => {
  let configPath: string;

  beforeEach(() => {
    configPath = randomConfigPath();
  });

  it("lists the contexts, marks the current one and hides the passwords", async () => {
    await runCli(configPath, "context", "add", "acme-prod", "--uri", "mongodb://admin:s3cret@acme.example.com:27017", "--db", "acme");
    await runCli(configPath, "context", "add", "globex-prod", "--uri", "mongodb://globex.example.com", "--db", "globex");

    const { stdout } = await runCli(configPath, "context", "list");

    expect(stdout).toBe(
      [
        "  NAME         DATABASE  URI",
        "* acme-prod    acme      mongodb://admin:***@acme.example.com:27017",
        "  globex-prod  globex    mongodb://globex.example.com",
        "",
      ].join("\n"),
    );
  });

  it("makes another context the current one with use", async () => {
    await addContext("acme-prod");
    await addContext("globex-prod");

    const used = await runCli(configPath, "context", "use", "globex-prod");

    expect(used.stdout).toBe("Now using context globex-prod\n");
    expect(await currentContext()).toBe("globex-prod");
  });

  it("removes a context, and leaves no current one when it was the current", async () => {
    await addContext("acme-prod");
    await addContext("globex-prod");

    await runCli(configPath, "context", "remove", "acme-prod");

    const { stdout } = await runCli(configPath, "context", "list");
    expect(stdout).toBe(["  NAME         DATABASE  URI", "  globex-prod  acme      mongodb://localhost", ""].join("\n"));
  });

  it("says how to add a context when there are none", async () => {
    const { stdout } = await runCli(configPath, "context", "list");

    expect(stdout).toBe("No contexts yet. Add one with: mongo-queue context add <name> --uri <uri> --db <database>\n");
  });

  it("refuses to add a context twice, to add one without uri or db, and to use or remove one that does not exist", async () => {
    await addContext("acme-prod");

    expect(await runCli(configPath, "context", "add", "acme-prod", "--uri", "mongodb://other", "--db", "acme")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "Context acme-prod already exists\n",
    });
    expect(await runCli(configPath, "context", "add", "globex-prod", "--uri", "mongodb://localhost")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "Usage: mongo-queue context add <name> --uri <uri> --db <database>\n",
    });
    expect(await runCli(configPath, "context", "use", "globex-prod")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There is no context named globex-prod\n",
    });
    expect(await runCli(configPath, "context", "remove", "globex-prod")).toEqual({
      exitCode: 1,
      stdout: "",
      stderr: "There is no context named globex-prod\n",
    });
  });

  it("keeps the config file readable and writable only by its owner", async () => {
    await addContext("acme-prod");

    expect((await stat(configPath)).mode & 0o777).toBe(0o600);
  });

  async function addContext(name: string) {
    await runCli(configPath, "context", "add", name, "--uri", "mongodb://localhost", "--db", "acme");
  }

  async function currentContext() {
    const { stdout } = await runCli(configPath, "context", "list");
    return stdout
      .split("\n")
      .find((line) => line.startsWith("*"))
      ?.split(/\s+/)[1];
  }
});
