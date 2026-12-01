# mongo-workflows

Job queue and workflows on top of MongoDB.

## Test

Start MongoDB, then run the tests:

```sh
docker compose -f docker-compose.test.yml up -d --wait
pnpm test
```
