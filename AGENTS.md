# AGENTS.md

Job queue (`packages/core`, `MongoQueue`), workflows (`packages/workflows`, `MongoWorkflows`) and a command line (`packages/cli`, `mongo-queue`) on MongoDB.

## How we work

- Propose the design and wait for the go-ahead before writing non-trivial code. Recommend one option; explain abstract points with a concrete example.
- Build only what was agreed.
- Keep it as simple as possible: no frameworks, no new dependencies without asking.
- Say what you tested and what you only read.
- Commit only when asked.

## Commands

```sh
docker compose -f docker-compose.test.yml up -d --wait
pnpm test && pnpm typecheck && pnpm lint:check && pnpm format:fix
```

## Tests

- Acceptance tests only, against the real MongoDB, no mocks. One file per behaviour: `tests/acceptance/<behaviour>.acceptance.test.ts`.
- `describe` and `it` are sentences about observable behaviour, not method names.
- Inside a `describe`: variables and hooks, then every `it`, then the helper functions.
- Wait with `expect.poll` or `Promise.withResolvers`, never sleep. Assert with `expect.objectContaining`.

## Commits

`feat(core): delete completed jobs after their retention`: conventional, package as scope, subject says what the library now does. The body explains behaviour and consequences in prose. One behaviour per commit, on `main`.
