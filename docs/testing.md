# Testing Mnemosyne

Run commands from the project root after [local setup](setup.md). The unit,
simulation and mutation suites use local services or test doubles. The runtime
and mixed-load suites also need local PostgreSQL with pgvector and Lead.

## Everyday checks

```sh
npm run format:check
npm run lint
npm run typecheck
npm test
npm run build:check
```

In the Nix shell, `app-check` runs these together. The build check includes a
Wrangler dry run. Type checking runs Astro's checker, then TypeScript 7 for the
server and browser projects.

After changing Worker bindings, run `npm run cf-typegen`. After changing the
Durable Object SQLite schema, run `npm run do:generate` and commit the SQL,
journal and generated `migrations.ts`. Each actor applies its migrations on
startup. Use `npm run db:migrate` for the separate PostgreSQL migrations.

## PostgreSQL and Worker integration

```sh
npm run test:runtime
npm run test:load
```

`test:runtime` (also `test:postgres`) creates and drops a disposable database.
It uses workerd, PostgreSQL, SQLite Durable Objects, alarms and local R2 with
stubbed AI. Tests cover upload integrity, retrieval and byte offsets, batch
rollback, lost acknowledgements, restart, deletion races and import replay.

`test:load` runs the integration suite and a bounded workload of 24 transcripts,
eight deletions and 240 queries at concurrency eight. It simulates 150 ms
embedding latency and limits embedding concurrency to two to exercise
backpressure. Inspect `LOAD_RESULT` for latency, permit usage, backpressure and
degraded searches. Use the [k6 benchmark](benchmarks.md) for deployed services.

## Deterministic simulations

`npm run test:simulation` runs the fast-check properties included in `npm test`.
The tests control time, IDs, jitter and completion order. They exercise crashes
between writing external data and saving a checkpoint, deletion during indexing
and stale permit releases. Reproduce a failure with the printed seed and path
and select the same property with `-t`.

```sh
FC_RUNS=1000 npm run test:simulation
# Replay a same-millisecond permit release
FC_SEED=711959 FC_PATH='109:4:2:3:9:15:19:25:24:27:27:31:33:33:28:28:33:33:34:18:18:18' \
  npm run test:simulation -- -t 'preserves caps'
```

## Mutation testing

```sh
npm run test:mutation
npm run test:mutation -- --incremental
npm run test:mutation -- --incremental --force
```

[Stryker](../stryker.config.mjs) mutates admission control, persisted state,
processing and deletion. It runs Vitest and fails below an 85% mutation score.
Review `reports/mutation/index.html` or `reports/mutation/mutation.json`.
Use incremental mode while iterating and a fresh run before judging survivors.
The score excludes the SQL adapter, frontend and runtime suite.

## Live smoke test

This sends requests to a real service, consumes provider quota and leaves a
synthetic transcript in the archive. Supply `API_TOKEN` through the environment
or a local `.dev.vars` file and point `SEARCH_URL` at your deployment.

```sh
SEARCH_URL=https://search.example.com npm run test:live
```
