# Mnemosyne

Search conversation transcripts by keyword, meaning, or both. Mnemosyne returns
matching passages, the original transcript, or an answer with citations you can
check against the source.

```mermaid
flowchart TD
    App["Astro UI and Hono API<br/>Cloudflare Worker"]
    App -->|Stream upload| R2["R2 · original transcripts"]
    App -->|Schedule indexing| Job["Durable Object per transcript"]
    R2 -->|Read in chunks| Job
    Job -->|Embed passages| AI["Workers AI"]
    Job -->|Publish text and vectors| DB["PostgreSQL via Hyperdrive<br/>BM25 and pgvector"]
    App <-->|Search passages| DB
    App <-->|Embed queries and generate answers| AI
```

Each file's SHA-256 identifies one resumable indexing job. Identical uploads share that job.
**Hybrid search** combines keyword and semantic rankings by default.
Deleting a transcript removes it from search and keeps the original file in R2.

## Try it

[https://query.bronen.dev/](https://query.bronen.dev/)

## Documentation

- [API examples](docs/api-examples.md) · Upload, search and delete with curl. The app serves Swagger UI at `/docs` and the spec at `/openapi.json`.
- [Setup and deployment](docs/setup.md) · Run locally with Docker or Nix, deploy to Cloudflare, or migrate an existing archive.
- [Architecture](docs/architecture.md) · Follow a transcript from upload to retrieval.
- [Operations](docs/operations.md) · Inspect progress, retry failed batches and monitor capacity.
- [Testing](docs/testing.md) · Run the unit, simulation, integration and mutation suites.
- [Benchmarks](docs/benchmarks.md) · Compare PostgreSQL with D1 + Vectorize and reproduce the k6 workload.
- [Lessons learned](docs/lessons.md) · Why we kept PostgreSQL, what made search faster and when to reconsider Vectorize.
