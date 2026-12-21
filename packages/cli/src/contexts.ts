import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { table } from "./table.ts";

export async function addContext(name: string, context: Context) {
  const config = await readConfig();
  if (config.contexts[name]) throw new Error(`Context ${name} already exists`);
  config.contexts[name] = context;
  config.currentContext ??= name;
  await writeConfig(config);
  return `Added context ${name}`;
}

export async function listContexts() {
  const { contexts, currentContext } = await readConfig();
  const names = Object.keys(contexts);
  if (names.length === 0) return `No contexts yet. ${HOW_TO_ADD}`;
  return table(
    ["  NAME", "DATABASE", "URI"],
    names.map((name) => [
      `${name === currentContext ? "*" : " "} ${name}`,
      contexts[name]?.db ?? "",
      withoutPassword(contexts[name]?.uri ?? ""),
    ]),
  );
}

export async function useContext(name: string) {
  const config = await readConfig();
  if (!config.contexts[name]) throw new Error(`There is no context named ${name}`);
  await writeConfig({ ...config, currentContext: name });
  return `Now using context ${name}`;
}

export async function removeContext(name: string) {
  const { contexts, currentContext } = await readConfig();
  if (!contexts[name]) throw new Error(`There is no context named ${name}`);
  const { [name]: _removed, ...remaining } = contexts;
  await writeConfig({ contexts: remaining, ...(currentContext !== name && currentContext && { currentContext }) });
  return `Removed context ${name}`;
}

export async function contextNamed(chosenName: string | undefined) {
  const { contexts, currentContext } = await readConfig();
  const name = chosenName ?? currentContext;
  if (!name) throw new Error(`No context selected. ${HOW_TO_ADD}`);
  const context = contexts[name];
  if (!context) throw new Error(`There is no context named ${name}`);
  return { name, ...context };
}

async function readConfig(): Promise<Config> {
  const content = await readFile(configPath(), "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined;
    throw error;
  });
  if (content === undefined) return { contexts: {} };
  const config: Config = JSON.parse(content);
  return config;
}

async function writeConfig(config: Config) {
  const path = configPath();
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, `${JSON.stringify(config, undefined, 2)}\n`, { mode: 0o600 });
  await chmod(path, 0o600);
}

function configPath() {
  return (
    process.env["MONGO_QUEUE_CONFIG"] ?? join(process.env["XDG_CONFIG_HOME"] ?? join(homedir(), ".config"), "mongo-queue", "config.json")
  );
}

function withoutPassword(uri: string) {
  return uri.replace(/\/\/([^:@/]+):[^@/]+@/, "//$1:***@");
}

const HOW_TO_ADD = "Add one with: mongo-queue context add <name> --uri <uri> --db <database>";

type Config = { currentContext?: string; contexts: Record<string, Context> };

type Context = { uri: string; db: string };
