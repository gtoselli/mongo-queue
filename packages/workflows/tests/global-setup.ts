import { connectMongo, TEST_DB_PREFIX } from "./acceptance/utils.ts";

export default async function setup() {
  await dropTestDatabases();
  return dropTestDatabases;
}

async function dropTestDatabases() {
  const client = await connectMongo();
  const { databases } = await client.db().admin().listDatabases({ nameOnly: true });
  for (const { name } of databases) if (name.startsWith(TEST_DB_PREFIX)) await client.db(name).dropDatabase();
  await client.close();
}
