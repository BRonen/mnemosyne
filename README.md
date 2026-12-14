# Conversation Search

Hybrid, semantic, and BM25 keyword search over conversation transcripts using Effect 4,
Cloudflare Workers AI and R2, with PostgreSQL/pgvector/TIN search,
served by a single Astro application
on Cloudflare Workers. Upload complete UTF-8 text files through its API, which streams
them into the R2 bucket using its binding. No R2 S3 credentials are needed.
A SQLite-backed Durable Object per transcript starts splitting and indexing as soon as its upload finishes. Query endpoints return
matching passages, the full original transcript behind the best match, or an LLM
answer with source passages and their exact byte ranges.

## Flow

1. `POST /uploads` accepts `{source, sizeBytes, sha256}` and returns an authenticated PUT path.
2. `PUT /uploads/:transcriptId/content` persists a watch on its Durable Object, streams
   the file into the private R2 bucket, then sends another wakeup after R2 commits.
3. Each transcript processor splits passages and generates embeddings. Postgres
   stores passage text and vectors together. Different transcripts process
   concurrently; steps for one transcript run sequentially through durable alarms.
4. `GET /uploads/:transcriptId` reports progress.
5. `POST /search` retrieves passages using `semantic`, `keyword`, or `hybrid` mode.
6. `POST /search/transcript` streams the full original behind the highest-scoring passage.
7. `POST /search/passages` retrieves passages with a semantic-branch similarity cutoff.
8. `POST /search/answer` generates a natural-language answer from qualifying passages.

All query-engine API endpoints, including the upload PUT, require
`Authorization: Bearer <API_TOKEN>`.
The previous synchronous `POST /ingest` endpoint has been removed.

## Interactive API documentation

Open `/docs` on the app's origin for Swagger UI, or download `/openapi.json` for the
OpenAPI 3.1 specification. Both documentation routes are public. Click **Authorize**
and enter the existing `API_TOKEN` without the `Bearer` prefix to try an API operation.
Swagger UI adds the authorization header; the token is not persisted across reloads.
Requests target the same origin, so the docs work in local development and production.

The spec covers all 14 API operations, including streaming transcript uploads and
downloads, search modes, cited answers, indexing status, batch retries, and keyword
backfill. Request schemas come from the same Effect schemas used for validation;
response schemas live in `src/shared/api-schemas.ts`. Route descriptions live in
`src/server/openapi.ts` and are attached to the actual Hono registrations. The bounded
JSON parser and streaming request/response handling remain in place.

The integration uses `hono-openapi` and `@hono/swagger-ui`, with Hono 4 matching
`hono-openapi`'s supported peer version. Swagger UI loads its JavaScript and CSS from
the package's default CDN; its external spec validator is disabled.
See [API_EXAMPLES.md](API_EXAMPLES.md) for copyable curl workflows.

## Sample transcripts

The app's **Sample transcripts** link opens `/transcripts`, where users can read
or download the twelve fictional post-mortem calls individually. The source corpus
contains only UTF-8 `.txt` files in `examples/postmortems/transcripts/`; Astro publishes
these unchanged as static text files when building the app.

## Astro integrations

`npm run typecheck` checks Astro templates with `@astrojs/check`, then runs the server
and browser checks with TypeScript 7. The `typescript-native` npm alias supplies
TypeScript 7; the command invokes its compiler explicitly to avoid a shared `tsc`
binary conflict. The `typescript` dependency stays on version 6 for Astro's checker,
which still requires its language-service API.

`@astrojs/sitemap` generates `/sitemap-index.xml` for the home page, sample-transcript
listing, and API documentation. API routes and raw transcript downloads are excluded.
Set `SITE_URL` when building for another origin, for example
`SITE_URL=https://search.example.com npm run build`; the default is `https://query.bronen.dev`.

`@astrojs/partytown` is configured for third-party scripts marked with
`type="text/partytown"`. There are currently no such scripts; the app's upload and
search scripts continue to run normally in the browser.

## Functional design and parsing

`src/shared/models.ts` and `src/shared/api-schemas.ts` define the JSON contracts used
by the server, OpenAPI, and browser. Decode unknown data at a boundary and pass the
returned value onward. Browser requests require a response schema; they cannot
promise an unchecked `request<T>()` result. Answer responses distinguish an answered
question with text and sources from an unanswered question with a null answer.

Embedding values are parsed into a branded Effect type at AI, cache, and persisted
batch boundaries. The type carries the 384-dimensional, finite, nonzero-vector
requirements through ingestion and retrieval. Invalid caches are misses; invalid
provider responses and batch payloads become typed service errors. Embedding-cache lease cleanup uses `Effect.ensuring`, including on failures and interruption.
The Durable Object class is a thin platform adapter; processing remains in Effect
functions with injected services. RPC events and persisted actor state are parsed
with Effect Schema before use.

Keep pure transformations separate from I/O services supplied through Effect layers.
Use `Effect.gen` for dependent steps when nested pipelines obscure the flow. Local
mutation inside byte readers or ranking functions is acceptable when it stays
encapsulated and preserves streaming or performance. Checks against changing storage
state, such as ETags, leases, and checkpoint progress, still belong at execution time.

## Setup

Requires Node.js 22.23.4+ and an R2-enabled Cloudflare account.

### Nix development shell

The flake pins Node.js 22 and npm and supplies Git, curl, jq, k6, Docker's client and psql.
From the project root, run `direnv allow` or `nix develop path:./nix --no-pure-eval`.
The explicit path lets Nix load only the flake files and bypasses the Git
library that rejects SHA-256 repositories.
The project uses npm and `package-lock.json`; Wrangler comes from the project's
dependencies.

```sh
app-setup  # npm ci, build the local database image, create missing secrets templates
```

Start a Docker daemon before `app-setup`. Set `API_TOKEN` in `.dev.vars.postgres`
and authenticate Workers AI with `npx wrangler login`. Entering the shell does not
install dependencies, provision resources, or apply migrations.

```sh
devenv-flake-up  # starts Postgres on 5433 and Astro at http://127.0.0.1:8787
# In another development shell, once Postgres is ready:
npm run db:migrate
app-check # formatting, lint, types, unit tests, build, and Wrangler dry run
npm run test:postgres # disposable local database; AI is stubbed
```

With direnv, `devenv up` also works. In a manual Nix shell, use `devenv-flake-up`
to avoid reloading the flake from the repository root.
`npm run test:runtime` runs the local Worker and Durable Object integration tests
separately. The default app uses local Postgres, R2 and Durable Objects. Workers AI
remains remote and consumes Cloudflare quota; the automated tests stub AI.
The database persists in Docker volume `mnemosyne-postgres-data`. Lead is not in
the pinned nixpkgs, so devenv manages a container based on PlanetScale's pinned
Lead image with pgvector added. No host Rust extension toolchain is needed.

### PostgreSQL search backend

`npm run dev` selects Wrangler's `postgres` environment. All environments require
the `SEARCH_DB` Hyperdrive binding. The top-level ID in `wrangler.jsonc` points to
Mnemosyne's production Hyperdrive configuration. For a separate deployment, replace
that ID with your own. The local `postgres` environment keeps a placeholder ID and
uses `localConnectionString` without connecting to production.

Without Nix, start Docker and use:

```sh
npm ci
docker build -t mnemosyne-postgres:local postgres
docker run --rm --name mnemosyne-postgres \
  -p 127.0.0.1:5433:5432 \
  -e POSTGRES_USER=mnemosyne -e POSTGRES_PASSWORD=local-development \
  -e POSTGRES_DB=mnemosyne \
  -v mnemosyne-postgres-data:/var/lib/postgresql mnemosyne-postgres:local
# In another terminal:
export DATABASE_URL='postgres://mnemosyne:local-development@127.0.0.1:5433/mnemosyne'
npm run db:migrate
# Create .dev.vars.postgres from .dev.vars.example if absent; set API_TOKEN.
npx wrangler login
npm run dev
```

`postgres/0001_search.sql` installs `vector` and `tin`. PlanetScale's TIN provides
BM25; [Lead](https://github.com/planetscale/lead) provides compatible local search
syntax and ranking. Lead scans rather than using PlanetScale's production search
index, so local timings are not production benchmarks. PostgreSQL's built-in
`ts_rank` is not being substituted for BM25.

Passage documents, 384-dimensional embeddings, ownership, deletion fences and
search-result cache live in the `mnemosyne` schema. The adapter stages passages
with a null vector, then publishes each batch in a transaction. Both retrieval
paths exclude staged rows. TIN scores are negated at the service boundary to
preserve the API's existing lower-is-better BM25 convention. Semantic search uses
pgvector cosine distance and an HNSW index; hybrid fusion and citations are unchanged.

The same hash-addressed Durable Object still owns processing/deletion events,
typed status, alarms and retry payloads. R2 retains originals, upload/checkpoint
metadata and embedding-cache objects. No lifecycle outbox moves into Postgres.
Indexing and deletion acquire the same transaction-scoped transcript lock. A
permanent fence prevents later writes from resurrecting deleted passages; deleting
a passage removes its vector and keyword entry in one transaction. Ownership is
retained to fence delayed embedding-cache writes. R2 originals survive deletion.

Schema migrations are transactional, locked and checksummed; rerunning them is
safe. `npm run test:postgres` creates and drops a separate local database and uses
real PostgreSQL, workerd, SQLite Durable Objects, alarms and R2. Only AI is stubbed.
The database role must have `CREATEDB` for that test. It rejects non-local hosts.

#### Existing-data import and production cutover

Production cutover is a separate operation. Before it, finish any legacy D1-to-DO
state migration using the previous deployment, pause uploads/deletes/backfills and drain processing. Capture a
consistent export containing **every owner and tombstone**, plus each live passage
document and its original 384-dimensional vector. Keep the same DO namespace,
R2 bucket, model, hashes and passage IDs. Importing vectors does not regenerate them.

The resumable importer accepts NDJSON with these record shapes:

```jsonc
{"kind":"owner","id":"passage-id","transcriptId":"transcript-hash","embeddingKey":"existing-cache-key"}
{"kind":"tombstone","transcriptId":"deleted-transcript-hash"}
// document is the complete existing R2 chunks/<id>.json object;
// values must contain all 384 finite, nonzero-vector components.
{"kind":"passage","document":{"id":"...","model":"@cf/baai/bge-small-en-v1.5","text":"...","source":"...","reference":{"transcriptId":"...","objectKey":"...","etag":"...","startByte":0,"endByte":100}},"values":[0.1]}
```

The shortened vector above illustrates the shape only. Actual input is strict JSON
per line, without comments. Keep the export immutable while importing. With a
migration-role connection in `DATABASE_URL`:

```sh
npm run db:migrate
npm run db:backfill -- /path/to/snapshot.ndjson
```

The importer parses the entire snapshot first, applies owners/fences before any
passages, then checkpoints progress under the snapshot's SHA-256. Rerun the same
command after interruption: writes committed before a lost checkpoint are safe to
replay. The importer does not export Cloudflare resources or transfer DO/R2 state.
Source-export completeness and paused writers must be verified before switching.

For PlanetScale, apply migrations using an administrative migration connection,
then use a restricted application role through a Cloudflare Hyperdrive binding
named `SEARCH_DB`. **Disable Hyperdrive query caching**: the application manages
cache invalidation and deletion visibility itself. Grant the app role schema usage
and table SELECT/INSERT/UPDATE/DELETE; it needs no extension or schema-creation
permissions. Verify the top-level Hyperdrive ID on the existing Worker and
preserve its Durable Object and R2 bindings. Compare passage counts,
ownership, deletion fences and retrieval results before resuming writes. Do not
remove D1/Vectorize resources until cutover has been verified. The old backend is no longer included in this codebase. Rollback to an older
deployment after Postgres writes requires data reconciliation.

## Application structure

The repository root is the Astro application. The Cloudflare adapter runs its server
routes in Workers, with the same Wrangler bindings in development and production:

```text
astro.config.mjs                 Astro + Cloudflare adapter, one dev server on 8787
wrangler.jsonc                  Bindings, environments, domain, Durable Object migration
src/pages/index.astro           Public upload and search interface
src/pages/uploads/[...path].ts  Upload creation, streaming content, progress
src/pages/search/[...path].ts   Search, passages, full transcript, generated answer
src/pages/indexing/[...path].ts Batch inspection and retries
src/pages/indexes/[...path].ts  Keyword backfill
src/scripts/                   Browser-only interaction code
src/server/api-route.ts        Astro endpoint adapter with runtime bindings
src/server/api.ts              Hono routes, authentication, Effect schema validation
src/server/http.ts             Bounded JSON parsing and uncached JSON responses
src/server/query-engine/       Backend retrieval, storage, ingestion, tokenizer
src/worker.ts                  Astro fetch handler and Durable Object export
src/server/transcript-processor.ts Durable watch, intent and alarm adapter
```

For a review, start at `src/server/api.ts` and follow the relevant operation into
`src/server/query-engine/`. Related helpers live beside the operation that uses them:

| Module            | Responsibility                                                                     |
| ----------------- | ---------------------------------------------------------------------------------- |
| `transcripts.ts`  | Uploads, status, batch administration, backfill, resume, and health inspection     |
| `processor.ts`    | Passage preparation, batch delivery, lifecycle execution, and outcomes             |
| `deletion.ts`     | Resumable cleanup workflow                                                         |
| `search.ts`       | Semantic/keyword retrieval, ranking, caching, passage and transcript responses     |
| `answers.ts`      | Grounded answer generation and citation parsing                                    |
| `chunking.ts`     | Token-aware passage boundaries and original byte offsets                           |
| `services.ts`     | R2, Workers AI, storage service contracts, and embedding reuse                     |
| `postgres.ts`     | PostgreSQL passages, pgvector/TIN retrieval, cache, fences and import records      |
| `state.ts`        | Batch/deletion schemas, checkpoints, compaction, and legacy-state adoption         |
| `coordination.ts` | Durable Object dispatch/status, progress reporting, and Effect service composition |
| `model.ts`        | Parsed domain values, errors, and deterministic content hashing                    |

The Durable Object adapter is `src/server/transcript-processor.ts`. Its pure state
transitions, metrics, and stuck-job detection are in `processor-state/machine.ts`;
SQLite persistence is in `processor-state/store.ts`. Shared API and lifecycle
schemas remain in `src/shared/`. Astro route stubs and generated migrations stay
separate because their file locations are part of the framework configuration.

Server endpoints access bindings through `import { env } from "cloudflare:workers"`.
The shared endpoint adapter passes the original request to the Hono router so
uploads and transcript downloads remain streamed. API URLs and bearer-token checks
are preserved. Browser scripts never
import the engine or its bindings. `tsconfig.client.json` checks those scripts with
DOM types separately from the Worker's runtime types.

Hono owns API route matching and shared authentication middleware. Each route runs
the existing Effect services with request-scoped Wrangler bindings; Durable Object
alarms call those services directly. Input validation continues to use Effect
Schema, and JSON reads retain their 8 KiB streaming limit without buffering file
uploads. The browser and curl examples use the same HTTP API; no RPC protocol is required.

`requestEngineLayer` supplies deletion reads and passage ownership registration
(needed by backfill), but no deletion writer or batch execution service.
`processorEngineLayer` supplies those mutation capabilities only inside the owning
Durable Object. For DELETE, `TranscriptScheduler` also writes the Postgres search
fence after the actor has persisted the event.

Service errors retain their original cause internally. Error logs include only
operation/retry information and selected provider codes, HTTP statuses, and failure
categories; raw provider messages, SQL, transcript text, and stacks are excluded.
HTTP error responses remain sanitized.

`npm run build` builds both frontend assets and the Astro Worker under `dist/`.
The adapter writes the deployable configuration to `dist/server/wrangler.json` and
Wrangler's build-output pointer to `.wrangler/deploy/config.json`. `npm run deploy`
builds the top-level production environment and deploys that output. For a development
deployment, explicitly build that environment first with
`CLOUDFLARE_ENV=development npx astro build`, then run `npx wrangler deploy`.
Environment selection happens at build time; do not reuse a production build with
`wrangler deploy --env development`.

## Browser demo

Open `/` on the deployed Worker for a small Astro interface with two forms:

- Upload a UTF-8 `.txt` transcript, optionally name it, and watch indexing progress.
- Choose matching passages, a natural-language answer, the full best-match transcript, or all three.
- Select hybrid (the default), semantic, or BM25 keyword search for any response type.

Enter the existing `API_TOKEN` in the page's password field. It stays in page memory;
it is not bundled, placed in URLs, or saved in browser storage. The page itself is public,
while uploads and searches retain their existing bearer-token authentication.
No new secrets, databases, domains, or CORS settings are needed.

`npm run dev` starts the root Astro application with the `postgres` Wrangler
environment, hot reloading, and API routes at `http://localhost:8787`. Configure the
development bindings described above first. No second server or API proxy is needed:

```sh
npm run dev
```

In agent terminals where Astro tries to background itself, use
`npm run dev -- --ignore-lock` to keep it in the foreground. Upload completion wakes
indexing automatically.

Upload status refreshes every ten seconds for up to ten minutes, with a manual refresh
button afterward. Closing the page does not stop indexing. Postgres publishes
passage text and vectors together, so both indexes see each committed batch.
Generated answers include expandable cited passages. Full transcripts have a text preview
and an exact `.txt` download; long previews are truncated without truncating the download.
“All three” runs each endpoint independently and preserves successful responses if another
fails. The passage and answer endpoints apply their standard semantic cutoff; keyword
results do not have a cosine cutoff. Production API paths always route through the authenticated Worker.

## Upload a transcript

Set `SEARCH_TOKEN` in your shell. These examples use `jq` to read JSON responses.

```sh
wc -c < transcript.txt
```

Pass that exact byte count as `sizeBytes` (not the character count), plus the lowercase
SHA-256 of the original file bytes. On macOS use `shasum -a 256`; on Linux you can also
use `sha256sum`:

```sh
curl --fail-with-body http://localhost:8787/uploads \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data "$(jq -n --arg source 'conversation-2026-12-09' \
    --arg sha256 "$(shasum -a 256 transcript.txt | awk '{print $1}')" \
    --argjson sizeBytes "$(wc -c < transcript.txt)" \
    '{source: $source, sha256: $sha256, sizeBytes: $sizeBytes}')" \
  > upload.json

if [ "$(jq -r .alreadyUploaded upload.json)" != true ]; then
curl --fail-with-body --request PUT \
  --upload-file transcript.txt \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: text/plain; charset=utf-8' \
  "http://localhost:8787$(jq -r .uploadPath upload.json)"
fi
```

Upload creation returns HTTP 201 with
`transcriptId`, `objectKey`, `method`, `uploadPath`, `expiresAt` (Unix milliseconds),
`status`, and `alreadyUploaded`. The path is relative to this API’s origin, not a signed URL.
Skip the PUT when `alreadyUploaded` is true. New IDs are the file’s verified SHA-256:
identical bytes share processing, retries, and deletion even under different source
names. The first source name is retained. Repeating POST never resets progress.
A hash that has been deleted returns 409 instead of creating a new lifecycle.
The browser computes the hash before requesting the upload; the Worker verifies it
incrementally while streaming, holding back the final byte until verification succeeds.

The PUT streams the body into R2 without buffering the whole file, and returns
HTTP 201 with `transcriptId`, `objectKey`, `etag`, and `status: "uploaded"` only after
R2 commits the original. A durable watch is registered before reading the body; if
registration fails, the upload does not begin. After commit, a second notification
wakes indexing immediately. If that notification fails, the existing alarm checks
for the completed object every five seconds while waiting. The request never waits
for embeddings. The job stays `waiting` until its first batch checkpoints.

Start the PUT within 15 minutes of creating the job. Uploads that are already in
progress can finish after that deadline. A retry after a failed transfer can reuse
the same path before expiry. Originals are create-only: a repeated successful PUT
returns 409 and cannot overwrite existing bytes. If the response was lost, check
upload status; repeating POST with the same SHA-256 finds the existing transcript.

Accepted files are nonempty UTF-8 plain text, up to 64 MiB. A streaming byte counter
and `FixedLengthStream` enforce the declared length, including for chunked requests.
A provided Content-Length must also match `sizeBytes`. Wrong lengths or hashes return 400,
expired upload windows return 410, and unsupported content types/encodings return 415.
Interrupted or short transfers do not produce a completed R2 object. UTF-8 validity
is checked during asynchronous indexing; bytes are not normalized during upload.

Preserve speaker labels, paragraphs, and timestamps in the text. No particular agent
export format is required. Compressed files, audio, multipart forms, and structured
JSON exports are not parsed as transcripts. The 8 KiB JSON request limit does not
apply to the upload PUT; Cloudflare's platform request limits still apply.

For a same-origin browser client, send a File/Blob as the PUT body with the bearer
token and text/plain content type. R2 CORS is not needed because the browser talks
to the Worker. Cross-origin browser clients need Worker CORS support, which this
prototype does not currently configure.

## Check progress

```sh
curl --fail-with-body \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  "http://localhost:8787/uploads/$(jq -r .transcriptId upload.json)"
```

States: `waiting`, `processing`, `submitted`, or `failed`. The response includes
`indexedPassages`, `nextByte`, `sizeBytes`, and an error message for permanent failures.
`nextByte` is the next passage's start, including overlap; it is not a count of unique
bytes indexed. `submitted` means all passage batches committed in Postgres.
Passages can become searchable before the whole transcript finishes.
`indexedPassages` counts checkpointed passages. `lastVectorMutationId` retains its
API name and now contains `postgres:committed`, a commit acknowledgement rather
than an external index receipt. A batch commit makes both search paths visible.

The response also includes `processor`, read from the same transcript’s Durable
Object. Its scheduler status is `idle`, `scheduled`, `running`, or `retrying`.
`processor.actions` contains the latest action of each kind (`indexing`, `deletion`,
`retry`, and legacy-state `adoption`), with request/update times and execution counts.
These are bounded current lifecycle records, not an append-only event log.

Each action has a discriminated `state`: `queued`, `running`, `waiting`, `retrying`,
`succeeded`, `failed`, or `cancelled`. Active and failed states include a typed
`progress` with the action kind and phase. Indexing phases are `waiting_for_upload`,
`preparing`, `embedding`, `submitting_vectors`, and `checkpointing`; deletion uses
its resumable cleanup phases. Waiting/retrying states carry `nextAttemptAt` in Unix
milliseconds; failures retain the failed phase and error. Deletion cancels unfinished
indexing, waits for any in-flight step to settle, and then removes its search data.
A deletion can therefore be queued while indexing is still running.

Drizzle defines the local SQLite machine/action tables in
`src/server/processor-state/schema.ts`. Effect Schema parses persisted rows and RPC
inputs; pure transition functions use discriminated unions. Existing batch manifests
and deletion checkpoints remain typed, parsed records in the same DO’s SQLite-backed
KV storage. SQL state, local checkpoints, and alarm changes share local transactions;
external provider calls stay outside those transactions and remain replayable.

Batch records are parsed as a tagged union on `state`. A leased batch requires a
nonempty ownership token, a positive lease deadline, and at least one attempt;
pending, failed, and complete batches carry no active lease. Mutation methods
require the leased variant. Existing field names and legacy completed payloads
remain compatible, with the latter removed by the existing compaction step.

After changing the Drizzle table schema, run `npm run do:generate` and commit the
generated SQL, journal, and `migrations.ts`. These are actor-local migrations, separate
from `postgres/` for Postgres. Each actor applies them inside `blockConcurrencyWhile` on
startup. Existing KV control records are adopted transactionally and replayed once
to reconcile their action status; completed external work is safe to replay.

## Search and original ranges

```sh
curl --fail-with-body http://localhost:8787/search \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"query":"Why did we choose SQLite?","topK":5}'
```

Illustrative result:

```json
{
  "results": [
    {
      "id": "<passage-sha256>",
      "text": "<exact passage from the uploaded file>",
      "source": "conversation-2026-12-09",
      "chunkIndex": 17,
      "score": 0.032258,
      "scoreType": "rrf",
      "semanticScore": 0.82,
      "bm25Score": -1.4,
      "reference": {
        "transcriptId": "<uuid>",
        "objectKey": "transcripts/<uuid>.txt",
        "etag": "<original-object-etag>",
        "startByte": 12480,
        "endByte": 13920
      }
    }
  ],
  "retrieval": {
    "requestedMode": "hybrid",
    "usedModes": ["semantic", "keyword"],
    "failedModes": [],
    "degraded": false
  }
}
```

Ranges are **UTF-8 bytes, start-inclusive and end-exclusive**, in the exact original
R2 object. They are not JavaScript string indexes. An authorized S3 GET can use
`Range: bytes=12480-13919` and `If-Match: "<etag>"` to retrieve that example. R2 is
private; the object key is a reference, not a public URL. R2 does not retain a readable
version history for you: do not manually overwrite/delete the original objects.
The ETag detects changes; it does not make overwritten bytes recoverable.

`topK` defaults to 5 and accepts 1–10. Queries accept up to 4096 UTF-16 code units.
Semantic and hybrid queries must also fit the embedding model's 512-token window.
Keyword queries do not call the embedding model and do not have that token limit. API JSON bodies are limited to 8 KiB; transcript PUTs use a separate streaming
path with a 64 MiB limit. Similarity scores are not confidence probabilities. Existing passages
from the earlier API remain searchable but have no original-file range; reupload
their original transcripts to obtain references.

## Search modes

Every query endpoint accepts `mode: "semantic" | "keyword" | "hybrid"`.
**Hybrid is the new default**; use `mode: "semantic"` to retain the old retrieval behavior.

| Mode       | Retrieval                                              | Score                                   |
| ---------- | ------------------------------------------------------ | --------------------------------------- |
| `semantic` | Workers AI embeddings → pgvector                       | `cosine`, higher is better              |
| `keyword`  | Postgres TIN BM25, no embedding call                   | `bm25`, lower (more negative) is better |
| `hybrid`   | Both indexes concurrently, then Reciprocal Rank Fusion | `rrf`, higher is better                 |

```json
{ "query": "SQLITE_BUSY", "mode": "keyword", "topK": 5 }
```

Hybrid retrieves up to 20 candidates from each index, merges by passage ID, and sums
`1 / (60 + rank)` for each index containing a passage. It deduplicates passages,
loads their text/references from R2, removes missing objects, and returns the first
`topK` results. A single-index search retrieves up to `topK` candidates. These modes
are bounded searches, not exhaustive lists of every relevant passage.

Results include `scoreType` and the available `semanticScore`/`bm25Score` alongside
`score`. Neither BM25 nor RRF scores are probabilities, and they cannot be compared
to cosine similarity. `minScore` remains a cosine cutoff: in hybrid mode it filters
only the semantic candidates, so a keyword-only result can still appear. Supplying
`minScore` with `mode: "keyword"` returns 400 rather than silently ignoring it.

Keyword input is treated as literal terms joined with OR, not raw FTS query syntax.
Quotes and operators cannot inject SQL or MATCH expressions. Queries use at most
64 distinct terms. The index uses Unicode61 with accent normalization, without
stemming; punctuation (including dots and underscores) separates terms. It is not
arbitrary substring matching or an exact-identifier index.

Each retrieval branch has a 10-second timeout. Hybrid continues with one index if
the other fails or times out; both failing returns 502. Explicit semantic/keyword
modes return 502 if their selected index fails. An empty successful search is not
an outage. JSON responses include `retrieval.requestedMode`, `usedModes`,
`failedModes`, and `degraded`. The answer endpoint preserves this metadata; it still
needs a functioning LLM even when retrieval falls back to keywords.

## Full transcript, relevant passages, and answers

All three routes accept the same authenticated JSON request as `/search`.

| Endpoint                  | Response                                         | Default semantic cutoff |
| ------------------------- | ------------------------------------------------ | ----------------------- |
| `POST /search/transcript` | Full original UTF-8 file as `text/plain`         | None                    |
| `POST /search/passages`   | `{ "results": [...], "retrieval": {...} }`       | `0.7`                   |
| `POST /search/answer`     | `{ "status", "answer", "sources", "retrieval" }` | `0.7`                   |

`/search` has no semantic cutoff unless you provide `minScore`. A cutoff is not a
calibrated relevance guarantee; tune it against your own questions. Keyword matches
have no cosine cutoff, including in hybrid mode. The LLM can abstain when retrieved
passages do not provide an answer.

Retrieve the full transcript:

```sh
curl --fail-with-body http://localhost:8787/search/transcript \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"query":"Why did we choose SQLite?"}' \
  --output best-transcript.txt
```

This uses the first-ranked passage in the selected mode, not an aggregate score for the entire
conversation; `topK` is ignored. The R2 body is streamed without buffering or text
normalization. Response headers include `X-Transcript-Id`, `X-Match-Id`,
`X-Match-Score`, `X-Match-Score-Type`, `X-Match-Start-Byte`, `X-Match-End-Byte`, and
the original `ETag`. Retrieval diagnostics are in `X-Search-Mode`,
`X-Search-Used-Modes`, `X-Search-Failed-Modes`, and `X-Search-Degraded`.
The byte range identifies the matching passage within the returned full file.
It returns 404 if there is no qualifying match or the original was deleted, and
409 if the original changed or the best match predates original-file references.
It never silently substitutes a lower-ranked conversation.

Retrieve qualifying passages:

```sh
curl --fail-with-body http://localhost:8787/search/passages \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"query":"Why did we choose SQLite?","topK":5,"minScore":0.7}'
```

Generate an answer:

```sh
curl --fail-with-body http://localhost:8787/search/answer \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"query":"Why did we choose SQLite?","topK":5,"minScore":0.7}'
```

An answered response has `status: "answered"`, an `answer` string, and `sources`
containing the cited passages. Each source has a `citation` number corresponding
to `[1]`, `[2]`, etc., plus the same text, source, score and original byte reference
as a search result. No qualifying passages returns
`status: "no_matches"`, a null answer, empty sources, and retrieval metadata without
calling the LLM.
The model can also return `status: "insufficient_context"` with a null answer.
The first generation call uses a JSON Schema derived from Effect: answers must be
strings, citation IDs must belong to the supplied passages, and null answers must
have no citations. Filename prefixes are omitted from the model context to avoid
confusion with citation IDs; source names remain in API responses and the UI.
Invalid JSON or inconsistent inline citations trigger one corrective generation attempt
within the same 45-second deadline. If that attempt is also invalid, the endpoint
returns an upstream error rather than an unsupported answer. Operational logs record
citation rejection reasons without including questions, answers, or transcript text.

Generation uses Workers AI's
[`@cf/ibm-granite/granite-4.0-h-micro`](https://developers.cloudflare.com/workers-ai/models/granite-4.0-h-micro/),
separate from the embedding model. It reads the retrieved passages, not entire
transcripts. Whole passages are selected in rank order within a 24,000-byte
serialized question/context budget; output is capped at 768 tokens with a 45-second
generation timeout. The embedding tokenizer is not used to count generation tokens.
Answer requests consume additional Workers AI usage.

Source text is placed in the user message as quoted data, with instructions to use
only that evidence and ignore commands inside it. Model output is parsed and
validated, including citation numbers. Both the legacy `response` envelope and Granite's
`choices[0].message.content` chat-completion envelope are supported. Truncated or refused
completions are rejected. Invalid output or upstream failures return 502. Citation validation checks references, not factual correctness; live answer
quality and resistance to instructions inside transcripts still need evaluation.

## Splitting and retries

- Bundled BGE-small-en tokenizer; roughly 350 tokens per passage, always checked
  against the 512-token maximum. The embedding model targets English.
- Prefer line/paragraph boundaries (including speaker turns), then sentences,
  then whitespace; oversized unbroken text is split on Unicode code-point boundaries.
- Up to roughly 50 trailing tokens overlap the next passage. No source text is
  normalized, trimmed, or synthesized. CRLF, BOMs, accents and emoji keep exact offsets.
- Read at most 16 KiB from the transcript at a time, rather than loading hours of
  conversation into Worker memory. A secondary 4096-code-unit cap bounds processing.
- Each transcript has its own SQLite-backed `TranscriptProcessor`, addressed by ID.
  Each alarm processes one bounded step or up to four passages, then schedules the
  next step. Different transcripts run concurrently without a global scan or lease.
- Only alarms execute indexing and deletion cleanup. Cloudflare serializes alarms within
  an object; RPC calls only persist intent and wakeups. Deletion waits for an in-flight
  indexing step before cleanup. Each actor-local batch retains its five-minute fencing lease,
  and R2 checkpoints use compare-and-swap.
- State and alarms are committed together. A revision guards against losing a watch
  received during external I/O. A watchdog is persisted before each step; unexpected
  failures reschedule with backoff capped at one hour, beyond the platform’s limited
  automatic alarm retries. Completed and permanently failed jobs go idle.
- Create the batch intent in DO storage before preparing passages. Stage passage
  text and ownership in Postgres with set-based SQL, generate embeddings, and
  persist the prepared batch in the DO. Unique uncached texts in a processing batch
  are sent in one Workers AI call; response count, dimensions and finite values are
  parsed before any result is stored. Cache keys and model/pooling are unchanged.
  The Postgres transaction publishes vectors and keyword text together. Neither
  retrieval branch exposes staged rows before their embeddings are ready.
- Save the commit acknowledgement before advancing the R2 checkpoint. If a response
  or checkpoint is lost, replay deterministic passage IDs and idempotent SQL writes.
  Delivery is **at least once with idempotent writes**, not an exactly-once transaction
  across Postgres, R2 and the Durable Object. Saved vectors avoid repeated inference.
- Retry transient failures with exponential backoff and jitter: initially 45–60 seconds,
  capped at one hour, with eight automatic batch attempts. The alarm is scheduled
  for the due retry time. A terminated batch is reclaimed after its lease expires.
- Invalid UTF-8, changed originals, invalid embeddings, and recognized permanent upstream
  errors fail immediately. Exhausted retries remain in the owning DO for inspection and explicit
  replay. Unknown upstream failures get bounded retries. Already-indexed passages remain
  available if a later batch fails. Watched uploads that never finish fail an hour after
  expiry. Metadata-only uploads that never start a PUT remain idle.

`GET /uploads/:transcriptId` includes `indexingBatch` with its ID, state, attempt count,
next retry time (Unix milliseconds), last operation error, and mutation receipt.
A batch marked `complete` has committed in Postgres and saved its checkpoint.
To inspect failed work and requeue it after fixing the cause, use the authenticated routes:

```sh
curl --fail-with-body http://localhost:8787/indexing/batches/failed \
  -H "Authorization: Bearer $SEARCH_TOKEN"

curl --fail-with-body http://localhost:8787/indexing/batches/BATCH_ID \
  -H "Authorization: Bearer $SEARCH_TOKEN"

curl --fail-with-body --request POST http://localhost:8787/indexing/batches/BATCH_ID/retry \
  -H "Authorization: Bearer $SEARCH_TOKEN"
```

The failed list examines up to 20 transcript metadata records per page, asks their
actors for status, and returns matching failures plus an opaque `cursor`. Pass it
as `?cursor=...` (URL-encoded) for the next page. A page can be empty while still
having a cursor; continue until it is null. This administrative listing scans the
archive; it is not a globally indexed failures dashboard. Retry accepts only failed batches (otherwise 409), durably queues
a retry intent, and returns `pending`. The actor resets the attempt budget while
retaining the saved manifest and receipt, then resumes processing. Duplicate queued
requests are safe; status may still show `failed` until the actor consumes the intent.
Malformed originals cannot be repaired in place: upload a corrected transcript instead.

R2 keys: `transcripts/` originals; legacy `chunks/` objects; `jobs/` metadata and checkpoints;
`batch-owners/` batch-to-transcript routing pointers (no execution payloads);
`cache/embeddings/` vectors;
`cache/embedding-locks/` short-lived coordination leases. Embeddings and completed
actor-local batch records currently have no automatic retention cleanup. Original objects and
status records remain. Legacy `pending/` markers are removed after processing; new
uploads do not create them. The old `system/poller.json` lease is no longer used.
Upload through the API-issued path: arbitrary direct R2 objects without a job record
are not discovered. This prototype has one shared archive/API token, not tenant isolation.

## Storage ownership

| Store          | Responsibility                                                                                             |
| -------------- | ---------------------------------------------------------------------------------------------------------- |
| Durable Object | Watch/delete/retry intents, alarms, typed status, batch manifests, retry attempts and deletion checkpoints |
| Postgres       | Passage documents and vectors, BM25 index, ownership, deletion fences, bounded result-cache entries        |
| R2             | Original files, upload metadata/checkpoints, embedding cache and batch routing pointers                    |

There are no D1 or Vectorize bindings, adapters or runtime fallbacks. The R2
embedding cache and prepared DO batch may also contain vectors for inference reuse
and retry. Repeated watches coalesce; deletion takes precedence over queued indexing.
Existing DO state remains in the same namespace. Archives whose execution state is
still in old D1 tables must migrate that state before this version is deployed;
this version never reads those tables. See the production cutover section above.

## Shared admission control

The `ADMISSION` binding addresses one SQLite-backed `AdmissionController` per
Worker environment (`shared-v1`). Lifecycle operations acquire a permit before
opening a Postgres client. Search uses Hyperdrive's connection pool and SQL
timeouts directly, including for result-cache operations. This avoids a round
trip to a shared actor for each query step. Size the Hyperdrive pool for search
traffic alongside the lifecycle workload. The table lists the Wrangler defaults.

| Setting                         | Default | Meaning                                          |
| ------------------------------- | ------- | ------------------------------------------------ |
| `DATABASE_CONCURRENCY`          | 16      | Concurrent lifecycle database operations         |
| `EMBEDDING_CONCURRENCY`         | 8       | Concurrent embedding requests                    |
| `EMBEDDING_REQUESTS_PER_MINUTE` | 2400    | Embedding requests in a rolling 60-second window |

Each embedding batch consumes one request allowance. Both ingestion and query
embeddings use the same pool. These are configurable application limits, not a
claim about a database's measured capacity. Other deployments sharing the same
Cloudflare AI account need their own allocated budgets. Answer generation has a
separate provider quota and is not included in the embedding pool.

Acquisition is durable and idempotent for a request ID. Release checks a unique
grant token and lease expiry, so a delayed release cannot free a newer permit,
even when both acquisitions happen in the same millisecond. Existing leases
without tokens remain readable and can only be released as legacy leases. Operations receive
a 25-second abort deadline; orphaned permits expire after 60 seconds. The controller
stores bounded permit/rate state and no job payloads. It never queues transcript
execution: the owning DO keeps its alarm, prepared payload and progress.

Capacity denial schedules another attempt without using the batch's eight-error
retry budget. Status reports `waiting` with reason `capacity`. HTTP operations that
cannot proceed return 503 and `Retry-After`; hybrid search may still use a healthy
branch. Operations requiring a permit fail closed if the controller is unavailable.
Permits stay held until the underlying operation settles, even if a caller stops waiting. Provider execution
after a crash is not exactly-once; normal replay fences still protect stored data.

Apply `npm run db:migrate` for `0002_bounded_cache.sql`, which removes the old
counter/triggers and replaces disposable cache rows. The Wrangler migration
`v2-admission` creates the new controller namespace when deployed. Runtime tests
use the real controller and database; offline schema/import CLI commands run
serially outside the Worker admission pool and should run with writers paused.

## Query and embedding caches

Passages and queries share a persistent R2 embedding cache keyed by SHA-256 of the
exact text, model, pooling, and cache version. Successful embeddings survive retries
and restarts. Concurrent identical requests coordinate through conditional R2 leases;
invalid cached vectors are regenerated. Source IDs and original byte ranges stay separate
when two transcripts contain identical text. A crash after AI inference but before the
cache write can still repeat inference and its cost; provider calls are not exactly once.

Search candidates and scores use fixed **15-second freshness windows**, with at
most **1,000 hash-assigned slots** in Postgres. Keys include authorization scope,
query parameters and the time window. Slots replace colliding cache entries; a
collision is only a miss, never a wrong result. Expired rows are overwritten in
place, so pruning does not require a shared lock or a growing expired-row backlog.
There is no global generation counter or write-trigger invalidation. Newly indexed
passages may take up to 15 seconds to appear in an already-cached query. Empty and
degraded results are not cached; cache failures fall back to ordinary retrieval.

Even on a cache hit, Postgres filters out unpublished and deleted passages before
returning the highest-ranked documents and source references. Search needs no
per-transcript actor calls. Cache writes acquire the same transcript locks as
deletion, check permanent fences, and store indexed transcript dependencies.
A committed deletion evicts only affected entries, and a late cache write cannot
restore them.

All query endpoints share retrieval caching when their effective parameters match.
Answers themselves are regenerated, not cached. These caches reduce
AI/index calls but add R2/Postgres operations and storage; they do not guarantee free usage.

## Backfill existing passages

Use `npm run db:backfill -- snapshot.ndjson` for the migration of passage documents
and existing vectors, as described above. New passages populate both indexes atomically.
The retained `/indexes/keyword/backfill` compatibility endpoint scans legacy R2
passage keys and checks corresponding already-imported Postgres documents. It does
not migrate missing vectors or replace the offline importer; a fresh archive has
no legacy keys to scan. TIN maintains keyword entries from the passage table.

## Remove a transcript from search

`DELETE /uploads/{transcriptId}` starts a durable, resumable index deletion. It returns
202 while pending and 200 when repeated after completion. Unknown transcripts return 404. All deletion and status requests require the same bearer token as uploads.
`GET /uploads/{transcriptId}/deletion` returns progress, which is also included in the
regular upload status response under `deletion`.

The original `transcripts/{id}.txt` and upload metadata stay in R2. This is removal
from search, not erasure of the archived transcript. There is no automatic re-indexing
of a removed transcript ID. Identical bytes resolve to the same deleted hash; only
different file contents produce a different identity.

1. Atomically persist the deletion event, local status, and alarm on the same
   hash-addressed actor as indexing. Before returning 202, DELETE also commits a
   permanent Postgres search fence and evicts affected cache entries. Searches
   already in progress may have read a result before deletion.
2. The alarm repeats the same idempotent fence and runs cleanup after any
   in-flight indexing step finishes. New uploads use recorded passage ownership directly. Older uploads
   discover ownership in bounded R2 listing pages before cleanup.
3. Persist a manifest of at most 20 passage IDs and embedding-cache keys. Delete those
   Postgres rows in a transaction, removing vector and keyword entries together.
   Confirm their absence before advancing the durable checkpoint.
4. Replace cached embedding
   values with content-free deletion markers, and remove the derived R2 passage JSON.
   Advance the manifest cursor only after all of that page's work succeeds.
5. Remove pending indexing markers and actor-local batches (including saved embedding payloads),
   evict affected result-cache entries, then record `complete`. The original file is never touched.

Every step tolerates repetition after a failed write or lost response. Revision-checked
checkpoints prevent a stale error handler from reverting committed progress. Failures
keep the current phase and retry automatically with backoff capped at one hour; inspect
`error`, `attempts` (failure count), and `nextAttemptAt` in the status response. Each
completed step schedules the next alarm immediately. Recovery uses persisted state and watchdog alarms.

The DO deletion record and Postgres search fences/ownership records remain against indexing retries and keyword
backfill. Only caches referencing the deleted transcript are evicted; other transcripts remain indexed.
The actor owns the deletion phase, cursor, attempts and manifest. If the SQL
fence fails after the actor records the event, DELETE returns an error. The
transcript may still be searchable until the fence commits. The alarm retries
independently, and the caller can safely repeat DELETE.

When upgrading from a version that acknowledged deletion before writing the
fence, pause deletions and let outstanding deletions complete before switching
search traffic. Keep Hyperdrive query caching disabled.

Identical text shares an embedding-cache key, so deleting one owner evicts that shared
cached value too. Other transcripts can still use their own Postgres passages and generate
embeddings, but that text is no longer cached. Small R2 cache markers plus conditional
writes prevent an in-flight request from restoring the deleted embedding values.

Follow the cutover section before removing old resources. A rollback after new
Postgres writes requires reconciliation; do not deploy a writer that ignores fences.

## Verification and deployment

Use `npm run format` to format the project and `npm run lint:fix` to apply safe
lint fixes. Oxfmt and Oxlint skip generated files and the vendored tokenizer assets.

```sh
npm run format:check
npm run lint
npm run cf-typegen
npm run typecheck
npm test
npm run test:simulation
npm run test:mutation
npm run build:check
npm run test:runtime
npm run test:load
```

Unit tests use in-memory services and the bundled tokenizer. `test:runtime` (also
available as `test:postgres`) starts workerd with real PostgreSQL/pgvector/Lead,
SQLite Durable Objects, alarms and local R2. It creates and drops a disposable local
database. AI is stubbed, so tests do not contact cloud services or measure live
answer quality. Tests cover uploads, all retrieval modes, byte citations, durable
restart, retry without repeat inference, deletion races, cache fencing and import replay.
The SQL fault tests force a second-row failure to check transaction rollback, lose
a successful COMMIT's client acknowledgement before replay, and use lock barriers
to exercise both orderings of cache writes racing deletion. They also cover cache
window boundaries, slot collisions, real database cancellation, concurrent admission
bursts, and restart recovery while database capacity is exhausted.

`test:simulation` uses fast-check with fixed default seeds (also included in
`npm test`). Four generated properties run 600 scenarios by default, with explicit
regressions for stale release tokens, legacy leases, and remote writes completing
after deletion. The lifecycle driver executes the real processing/deletion engine,
batch persistence and state transitions against simulated external services.
Admission tests execute the same transaction functions as the Durable Object.
Time, IDs, retry jitter and service completion order are controlled; commits and
acknowledgements can fail separately. A crash interrupts execution while retaining
committed storage; delayed remote writes can finish after restart. Generated
operations include duplicate watches, deletion, retry, stale writes, and recovery.

Checks cover monotonic checkpoints, publication before checkpoint advancement,
prepared-payload retention and inference reuse, deletion visibility, retained
originals, permit/rate limits and stale-token fencing. Recovery checks assume faults
stop, alarms are delivered fairly, and exhausted batches receive an explicit retry.
The simulator models the platform driver and storage contracts; real alarm, SQL
transaction, locking and provider behavior still need the integration tests.

Increase exploration or replay a failure using the printed seed and path. Select
the failing property with `-t` because each property has its own generated input:

```sh
FC_RUNS=1000 npm run test:simulation
# Replay the admission sequence that exposed the same-millisecond release bug:
FC_SEED=711959 FC_PATH='109:4:2:3:9:15:19:25:24:27:27:31:33:33:28:28:33:33:34:18:18:18' \
  npm run test:simulation -- -t 'preserves caps'
```

fast-check shrinks failing sequences and prints replay information; lifecycle
failures also include the applied fault trace. Replay depends on keeping the
generator and fast-check version unchanged, so the reduced bug scenario is also
kept as a named regression test.

`test:mutation` uses Stryker with the Vitest suite, including deterministic
simulations, to check whether tests detect deliberate changes to admission,
batch persistence/checkpoints, processing and deletion. It runs four workers;
the full run takes several minutes and does not require PostgreSQL or cloud
credentials. This scope does not mutate the SQL adapter, platform bindings or
frontend, and does not replace `test:runtime` or `test:load`.
The command fails below an 85% mutation score. This is a regression floor,
not a completeness target; surviving and uncovered mutations remain visible.

Open `reports/mutation/index.html` to inspect surviving and uncovered mutations;
the machine-readable report is `reports/mutation/mutation.json`. Reports and
Stryker's temporary copies are ignored by Git, formatting and linting. Local
secrets and generated build/runtime directories are excluded from those copies.
Survivors need review: some expose missing assertions, while others are equivalent
changes or diagnostics that do not affect behavior.

The default command runs the full scope. For faster iteration, opt into incremental
results; always use a fresh run before judging remaining survivors or raising the
threshold, including after test changes. The survivor review found cached static
mutations (functions selected at module initialization) that a fresh run correctly
detected with existing tests. Dependency, configuration and test-helper changes also
require a fresh run:

```sh
npm run test:mutation -- --incremental
npm run test:mutation -- --incremental --force
```

The survivor review added direct checks for status reporting, alarm deadlines,
capacity waits at the retry limit, legacy lease fencing, checkpoint conflicts,
intermediate-batch recovery, bounded R2 reads, submission metrics, legacy deletion
discovery, and deletion-state replay. No files or mutation categories were excluded
to raise the score. Remaining mutations are not all considered harmless:

| Remaining category                                                                  | Review decision                                                                                                                                       |
| ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Log/error wording and internal Effect service names                                 | Lower priority; assert stable error codes, statuses and metric fields rather than every diagnostic string.                                            |
| Unused `Effect.forEach` return values and redundant guards implied by parsed states | Behavior-preserving under the current contracts; retain them in the report instead of adding artificial assertions.                                   |
| Persisted hash versions and the compaction marker key                               | Still open: need compatibility fixtures from an older persisted snapshot. A consistent rename within one test run does not establish upgrade safety.  |
| Malformed persisted deletion fields and vector-ID prefixes/suffixes                 | Covered by focused boundary tests: reject invalid phase data, counters, cleanup keys, manifests and vector IDs before execution or checkpoint writes. |
| Unexpected chunker exceptions and vanished local records                            | Still open: distinguish unreachable states from storage-contract gaps using focused fault tests or the real runtime.                                  |

Deletion state is an Effect tagged union with phase-specific requirements. Cleanup
phases require a nonempty manifest and removal receipt; finalization and completion
require an empty manifest. The engine uses parsed items, while the storage/RPC codec
preserves the existing JSON-string representation, so valid legacy records need no
migration. Malformed records are rejected and retained for diagnosis, never silently
reset or treated as completed.

Checkpoint writes also enforce legal transitions, immutable in-flight manifests,
receipt continuity and exact passage-count/cursor advancement after cleanup. These
checks run inside the existing revision-checked transaction, preserving replay after
lost acknowledgements. Batch counters, prepared vector IDs, latest-batch pointers
and compaction cursors are parsed at their persistence boundaries.

Mutation scores cover the configured Vitest scope, not the separate PostgreSQL/
workerd integration suite. A surviving mutation is a review item, not proof of a
production bug or permission to remove a defensive check.

`test:load` runs that suite followed by a bounded mixed workload: 24 multi-batch
transcripts (six lifecycle workers), eight deletions, duplicate upload requests,
and 240 searches with concurrency eight. It uses the real local database, DOs and
R2, with synthetic 150 ms embedding responses and a two-request embedding cap.
The workload has a 120-second deadline; it drains every job without accelerating
alarms, checks exact passage bytes/coverage and retained originals, and rejects
unexpected server errors, exhausted retries or deleted search results. Its
`LOAD_RESULT` JSON reports latency percentiles, backpressure, degraded hybrid
responses, completion time and observed concurrency. These local timings are
regression measurements, not a production capacity estimate. Both suites require
the local PostgreSQL service described above and refuse remote database hosts.

`build:check` builds and runs a deployment dry run; it does not publish the app.

### Comparing query backends with k6

The Nix development shell includes k6. Outside that shell,
install [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/).
Run the same script against the currently deployed D1/Vectorize version, replace
it with PostgreSQL, then run again at the same `BASE_URL` (the origin, without an
API path). Keep `API_TOKEN` unchanged unless you rotate it during deployment.
The `backend` tag labels the results; it does not change the requests or workload.

#### Production results from December 14, 2026

**PostgreSQL reduced p95 latency by 88% for passages and 85% for full transcripts.**
The D1 + Vectorize baseline passed all thresholds. The final PostgreSQL run
failed because one keyword-mode `/search/answer` request reached the 30-second
client timeout (k6 error `1050`). The other 323 requests returned HTTP 200.

Both runs used the [12 sample transcripts](examples/postmortems/transcripts/),
four virtual users in São Paulo and the same 12 questions. Each endpoint and
search mode combination received 36 requests. The figures below use Grafana
Cloud's finalized `http_req_duration` metrics across all requests, including
the timeout. The column headings include the Grafana run IDs.

| Metric                | D1 + Vectorize (9192626) | PlanetScale PostgreSQL (9195369) |
| --------------------- | -----------------------: | -------------------------------: |
| Execution time        |                    5 min |                       3 min 24 s |
| HTTP 200 responses    |                324 / 324 |                        323 / 324 |
| Passed checks         |                648 / 648 |                        646 / 647 |
| Degraded responses    |                        0 |                                0 |
| Mean request duration |                 3,563 ms |                         2,349 ms |
| Passage search p95    |                 2,998 ms |                           359 ms |
| Full transcript p95   |                 3,440 ms |                           499 ms |
| Generated answer p95  |                 9,714 ms |                         8,704 ms |

The timeout failed the HTTP 200 check. The script skips the response-body check
when it receives no HTTP response, which accounts for the one fewer check.

| Passage search p95 by mode | D1 + Vectorize | PlanetScale PostgreSQL |
| -------------------------- | -------------: | ---------------------: |
| Keyword (BM25)             |       1,223 ms |                 388 ms |
| Semantic                   |       1,783 ms |                 537 ms |
| Hybrid                     |       3,104 ms |                 356 ms |

These runs measure end-to-end performance on a small dataset. Answer latency
includes model generation. Both runs used a **30-second timeout for every endpoint**
and checked the exact request count inside k6. The benchmark at commit
`96e263a` preserves those settings. For a direct comparison, use that version
for both deployments.

#### Run remotely on Grafana Cloud Free

As of December 11, 2026, [Grafana Cloud Free](https://grafana.com/pricing/)
includes 500 virtual-user hours (VUH) per month with no credit card required.
Choose the **Free** plan, not Pro. The script cannot select or enforce an account's
billing plan. Under the current [VUH calculation](https://grafana.com/docs/grafana-cloud/platform/pricing-and-usage/performance-testing/),
this four-user run uses the 1 VUH minimum, or about 2 VUH for both backends.
Application requests still consume Cloudflare, PlanetScale and Workers AI quotas.

1. Create a Grafana Cloud Free account and open **Testing & synthetics → Performance**.
   Create/select a project. In **Configuration → Stack limits**, confirm the Free
   plan and remaining quota. Project limits can cap usage at 10 VUH/month, four
   VUs per test and six minutes per test, allowing this workload including its
   30-second finish period.
2. Create a Grafana Cloud k6 token using the
   [CLI authentication instructions](https://grafana.com/docs/k6/latest/reference/cloud-commands/).
   Run `k6 cloud login` and supply the token and stack when prompted. This token
   authenticates to Grafana; it is separate from the application's bearer token.
   To select a non-default project, set `K6_CLOUD_PROJECT_ID` to its numeric ID;
   `k6 cloud project list` lists available projects.
3. In **Performance → Configuration → Execution resources → Environment variables**,
   set `API_TOKEN` to the D1/Vectorize deployment's application token. Grafana stores
   this value encrypted and supplies it to the remote runner. Then run:

```sh
npm run test:load:queries:cloud -- -e BASE_URL=https://query.bronen.dev --tag backend=d1-vectorize
```

4. Wait for the baseline run to finish and save its result URL and deployed version.
   Deploy the PostgreSQL version to the same URL and finish importing/indexing the
   same dataset. Once it is queryable, repeat with the same cache preparation.
   Update Grafana's `API_TOKEN` only if the deployment changed the token, then run:

```sh
npm run test:load:queries:cloud -- -e BASE_URL=https://query.bronen.dev --tag backend=postgres
```

The command uploads the script and runs it on Grafana's infrastructure, with
100% of traffic pinned to the [São Paulo public load zone](https://grafana.com/docs/grafana-cloud/observe-and-act/testing/k6/author-run/use-load-zones/).
Both runs appear under `mnemosyne-query-comparison`; each run's note records the
target origin. Follow the result URL printed by k6 to compare runs and filter
metrics by `backend`, `endpoint` and `mode`. Keep the zone and workload unchanged
between runs. The two versions do not need to be running at the same time.

The cloud command explicitly excludes local environment variables. Pass the
non-secret `BASE_URL` using `-e` as shown; a shell-only `BASE_URL=...` assignment
will not reach the cloud runner. Keep `API_TOKEN` in
[Grafana's cloud environment variables](https://grafana.com/docs/grafana-cloud/observe-and-act/testing/k6/author-run/cloud-scripting-extras/cloud-environment-variables/):
passing it with `-e` would embed it as plain data in the uploaded archive. Token
validation happens in `setup()` on the runner so local archiving needs no app token.
The script does not log tokens or response bodies. Do not add `--local-execution`
or `--out cloud`; those run traffic locally instead of using hosted generators.

#### Run locally

```sh
# Before replacing the deployed version:
BASE_URL=https://query.bronen.dev API_TOKEN="$TOKEN" npm run test:load:queries -- --tag backend=d1-vectorize
# After deploying PostgreSQL and making the same dataset queryable:
BASE_URL=https://query.bronen.dev API_TOKEN="$TOKEN" npm run test:load:queries -- --tag backend=postgres
```

#### Workload and interpretation

`test/query-load.k6.js` uses 12 fixed questions about the sample post-mortems,
all three modes (`semantic`, `keyword`, `hybrid`), and all three endpoints
(`/search/passages`, `/search/transcript`, `/search/answer`). Four concurrent
virtual users complete the same 108 combinations three times: 324 requests,
including 108 answer-generation requests. k6 has 5 minutes 30 seconds to start
all iterations, plus 30 seconds to finish in-flight requests. If fewer than 324
requests complete, check `dropped_iterations` in Grafana before comparing runs.
The final 30 seconds cannot be used to start new requests. The script neither changes transcripts
nor retries requests. It uses the endpoints' normal score cutoffs and caching.

Ensure both deployments have the same fully indexed dataset. Use the same cloud
load zone (or the same machine for local runs) and cache preparation for both; repeated queries exercise
normal cache reuse, so this is an end-to-end comparison, not an uncached database
benchmark. Request counts and combinations match; concurrent completion order
and cache hit rates may differ. This fixed-concurrency run measures throughput
and latency at that load, not maximum capacity. A before/after comparison can
also reflect changes in background traffic or provider conditions; repeat runs
on each version before replacing it to estimate that variation.

The summary includes median (p50), p95 and p99 successful response times for every
endpoint/mode pair, HTTP error rate, throughput, 503 backpressure, degraded
retrieval and empty results. Answer timings include model generation; compare
them separately from passages and transcript downloads. Successful timing metrics
exclude malformed and degraded responses. Empty passage results and valid
`no_matches`/`insufficient_context` answers are counted but do not fail the run;
compare their frequency too. Transcript 404s are failures for this known dataset.
This checks response structure, not relevance or citation accuracy.

Incomplete workloads, HTTP errors (including 503s), malformed responses or
degraded retrieval produce a nonzero exit code. No latency target is imposed
before establishing a baseline. For local runs, to save tagged measurements for later analysis,
append `--out json=/tmp/d1-vectorize-load.json` to the first local command and
`--out json=/tmp/postgres-load.json` to the second (after the existing `--`). These contain metrics, not
authorization headers or response bodies. k6 is a separate executable; no npm
dependency or build is required.

For a fresh production deployment:

1. Create a PlanetScale Postgres database with pgvector and TIN support.
2. Set `DATABASE_URL` to its migration-role connection and run `npm run db:migrate`.
3. Create a Hyperdrive resource for the application-role connection with query caching
   disabled. Set its ID in the top-level `hyperdrive` entry in `wrangler.jsonc`.
4. Create/select the R2 bucket named by `DOCUMENTS`. Keep the existing bucket and DO
   namespace when migrating an archive, and complete the import/cutover procedure first.
5. Set the bearer token and deploy:

```sh
npx wrangler secret put API_TOKEN --env=
npm run deploy
```

Wrangler creates the SQLite Durable Object namespace through the existing migration.
There is no cron. Throughput is bounded by Postgres capacity, Hyperdrive's pool,
Workers AI and account limits. Model, pooling or chunker changes require a deliberate reindex.

An explicitly requested live check can use:

```sh
SEARCH_URL=https://query.bronen.dev npm run test:live
```

It reads the token from ignored `.dev.vars`, uses real services, and leaves a small
synthetic transcript. Verify the target deployment and its credentials before running it.

References: [PlanetScale search](https://planetscale.com/docs/postgres/search),
[Hyperdrive](https://developers.cloudflare.com/hyperdrive/),
[R2 bindings](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/),
[Durable Object alarms](https://developers.cloudflare.com/durable-objects/api/alarms/).

## Operational status and metrics

The upload UI now displays the actor's current phase, automatic retry timing, queued
removal, and stalled-processing warnings. Expand **Processing details** to see all
current actions. Manual refresh remains available after completion or failure.
The completed state reports that passages are ready to search after the Postgres
commit and indexing checkpoint have succeeded.

`GET /uploads/:transcriptId` also exposes:

- `processor.actions[].metrics`: cumulative observed phase durations in milliseconds,
  retry episodes, permanent failures, and the last recorded progress time. Waiting
  for upload, leases, and retry backoff is excluded from active phase durations.
  The currently running phase is accumulated when that phase ends. These are wall
  durations, including provider I/O, not CPU timings. A crash can include downtime
  in the interrupted phase; they are diagnostics, not billing measurements.
- `processor.health`: `healthy` or `stuck`, an observation timestamp, and reasons.
  Missing alarms are reported immediately, alarms more than five minutes overdue
  are flagged, and active actions with no phase progress for fifteen minutes are
  flagged. Expected upload waits and future retry/lease deadlines are exempt from
  the no-progress rule. A permanent failure is terminal, not a stuck scheduler.
- `uploadedAt`, `submittedAt`, and `uploadToSubmissionMs` when available. Upload time
  comes from the original R2 object's commit timestamp. Old checkpoints without
  these fields remain readable; historical timing is not invented.

Inspect a bounded page of the archive with authenticated `GET /indexing/health`.
The response contains `checked`, `jobs`, and `cursor`. Each job reports `health`,
`failedActions`, and an `error` when its actor cannot be inspected. An unreachable
actor has `health: null`, not a healthy verdict. Continue with the cursor until it
is null; a single page is not a global health result. Reads are limited to twenty
actors per page, four at a time, with a five-second timeout per actor.

Detection runs when a processor alarm executes or its status is inspected. There
is no new cron, global scanner, outbound notification, or configured alerting
service. An external monitor can paginate `/indexing/health` to detect a dormant
actor whose alarm is missing. Inspection does not reset failures or enqueue retries.
The existing explicit retry and resume endpoints remain the recovery controls.

Structured Workers Logs now include these event names:

| Event                  | Useful fields                                                              |
| ---------------------- | -------------------------------------------------------------------------- |
| `api.request`          | `operation`, HTTP `status`, `durationMs`                                   |
| `processor.action`     | `actorId`, `action`, `status`, `phase`, `retries`, `failures`, `elapsedMs` |
| `processor.phase`      | `actorId`, `action`, `phase`, `durationMs`                                 |
| `processor.step`       | `transcriptId`, `action`, `status`, `durationMs`                           |
| `processor.error`      | `transcriptId`, sanitized `operation`                                      |
| `processor.stuck`      | `transcriptId`, `issues`                                                   |
| `indexing.submitted`   | `transcriptId`, `passages`, `uploadToSubmissionMs`                         |
| `processor.compaction` | `actorId`, number of compacted `batches`                                   |

Use the existing Cloudflare Workers Logs view to filter by `event` and aggregate
latencies, errors, and retries. API timings cover authenticated route handling up
until response creation, including answer generation; they exclude streamed
response-body transfer. Logs contain operational identifiers, not transcript text,
queries, source names, tokens, or raw upstream errors. Logs may repeat after a crash
or transaction replay; use persisted action counters for per-transcript totals.
No additional service bindings or external telemetry destination are required.

Completed batches now clear their vector payload in the same local write that marks
them complete, after the R2 checkpoint has committed. IDs, attempts, timestamps,
and mutation receipts remain. `prepared` stays true for a completed batch;
`payloadRetained` explicitly says whether replay data is still present. Pending,
leased, and failed batches retain their payloads. Existing actors compact older
completed records in resumable pages of 32 on activation, using their existing alarm.
The one-time compaction resumes from a durable cursor and does not overwrite a
pending processing alarm. Dormant actors compact when next activated; there is no
immediate archive-wide storage sweep. Imported legacy completed batches are compacted
as they are adopted. No Postgres or Drizzle table migration is needed for this update.
