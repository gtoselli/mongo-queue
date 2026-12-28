# Demo

A page to try [mongo-queue](../../README.md) on. Each button plays one of the [use cases](../../docs/use-cases.md) and shows the parts involved: the app, the collections, the worker and the service it calls. The jobs, the transactions and the retries are real, on a real MongoDB. Only the emails and the calls of the payment provider are made up.

It is a Cloudflare Worker: `public/` is the page, and one Durable Object runs the queues for as long as someone has the page open.

## Run it here

```sh
docker compose -f docker-compose.test.yml up -d --wait
pnpm install
pnpm --filter @mongo-queue/demo start
```

Then open http://localhost:3000. It uses the MongoDB of the tests, on port 27117. For another one, which must be a replica set, write its address in a `.env` file in this folder, as `MONGO_URI=...`: the file is not committed.

The jobs are kept in the `mongo_queue_demo` database, only for the demo: what visitors leave in it is deleted at start.

## Put it online

```sh
cd examples/demo
pnpm wrangler login
pnpm run deploy
pnpm wrangler secret put MONGO_URI
```

Workers have no fixed address, so MongoDB must accept connections from everywhere: use a cluster only for the demo, and a user that can only read and write `mongo_queue_demo`.

Each visitor has a queue and a worker of their own, for as long as the page is open: at most 20 visitors at a time. What a use case leaves is deleted when the next one starts, or a few seconds after the visitor leaves.
