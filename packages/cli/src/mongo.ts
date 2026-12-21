import { type Db, MongoClient } from "mongodb";

export async function inDatabaseOf<T>(context: ConnectedContext, run: (db: Db) => Promise<T>) {
  const client = new MongoClient(context.uri, { serverSelectionTimeoutMS: 5000 });
  try {
    return await run(client.db(context.db));
  } finally {
    await client.close();
  }
}

export type ConnectedContext = { name: string; uri: string; db: string };
