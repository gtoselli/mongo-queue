# mongo-queue

A transactional job queue and workflow engine backed by MongoDB.

## Test

Start MongoDB, then run the tests:

```sh
docker compose -f docker-compose.test.yml up -d --wait
pnpm test
```
