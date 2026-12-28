import { DurableObject } from "cloudflare:workers";
import { MongoClient } from "mongodb";
import { createVisits, isAction, VisitError } from "./visits.ts";

export default {
  // The files in public/ are served before getting here.
  fetch(request, env) {
    const demo = env.DEMO.get(env.DEMO.idFromName("demo"), { locationHint: "weur" });
    return demo.fetch(request);
  },
} satisfies ExportedHandler<Env>;

// One object for all the visitors: it stays alive, with the workers of the queues, as long as someone has the page open.
export class Demo extends DurableObject<Env> {
  private running: ReturnType<typeof start> | undefined;
  private visitors = 0;

  override async fetch(request: Request) {
    const { pathname } = new URL(request.url);
    try {
      if (request.method === "GET" && pathname === "/events") return await this.follow();
      const [, visitId = "", action = ""] = /^\/visits\/([\w-]+)\/(\w+)$/.exec(pathname) ?? [];
      if (request.method !== "POST" || !isAction(action)) throw new VisitError(404, "There is nothing here");
      if (!this.running) throw new VisitError(404, "This visit is over: reload the page");
      const { visits } = await this.running;
      await visits.act(visitId, action);
      return Response.json({});
    } catch (error) {
      if (error instanceof VisitError) return Response.json({ error: error.message }, { status: error.status });
      console.error(error);
      return Response.json({ error: "Something went wrong" }, { status: 500 });
    }
  }

  private async follow() {
    this.visitors++;
    try {
      this.running ??= start(this.env);
      const { visits } = await this.running;
      const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
      const writer = writable.getWriter();
      const write = (text: string) => void writer.write(new TextEncoder().encode(text)).catch(() => {});
      const visit = visits.open((event) => write(`data: ${JSON.stringify(event)}\n\n`));
      const heartbeat = setInterval(() => write(": still here\n\n"), 5000);
      this.ctx.waitUntil(this.untilGone(writer, visit.id).finally(() => clearInterval(heartbeat)));
      write(`data: ${JSON.stringify({ visitId: visit.id, now: Date.now() })}\n\n`);
      return new Response(readable, { headers: { "content-type": "text/event-stream", "cache-control": "no-cache" } });
    } catch (error) {
      await this.leave();
      throw error;
    }
  }

  private async untilGone(writer: WritableStreamDefaultWriter, visitId: string) {
    await writer.closed.catch(() => {});
    const running = await this.running;
    await running?.visits.close(visitId);
    await this.leave();
  }

  // With no visitors there is nothing to keep alive, neither here nor on MongoDB.
  private async leave() {
    this.visitors--;
    if (this.visitors > 0) return;
    const { running } = this;
    this.running = undefined;
    const started = await running?.catch(() => {});
    await started?.visits.closeAll();
    await started?.client.close();
  }
}

async function start(env: Env) {
  const client = new MongoClient(env.MONGO_URI ?? "mongodb://localhost:27117/?directConnection=true");
  try {
    await client.connect();
    const visits = createVisits(client.db("mongo_queue_demo"));
    await visits.initialize();
    return { client, visits };
  } catch (error) {
    await client.close();
    throw error;
  }
}

interface Env {
  DEMO: DurableObjectNamespace<Demo>;
  MONGO_URI?: string;
}
