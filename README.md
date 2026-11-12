# Conversation Search

Hybrid, semantic, and BM25 keyword search over conversation transcripts using Effect 4,
Cloudflare Workers AI, Vectorize, D1/FTS5, and R2, served by a single Astro application
on Cloudflare Workers. Upload complete UTF-8 text files through its API, which streams
them into the R2 bucket using its binding. No R2 S3 credentials are needed.
A SQLite-backed Durable Object per transcript starts splitting and indexing as soon as its upload finishes. Query endpoints return
matching passages, the full original transcript behind the best match, or an LLM
answer with source passages and their exact byte ranges.

## Flow

1. `POST /uploads` accepts `{source, sizeBytes, sha256}` and returns an authenticated PUT path.
2. `PUT /uploads/:transcriptId/content` persists a watch on its Durable Object, streams
   the file into the private R2 bucket, then sends another wakeup after R2 commits.
3. Each transcript processor splits passages, saves them in R2, indexes their text
   in D1, generates embeddings, and upserts vectors. Different transcripts process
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

The flake pins Node.js 22 and npm and supplies Git, curl, and jq. Enter it with
`nix develop --no-pure-eval`, or run `direnv allow` to use the existing `.envrc`.
The project uses npm and `package-lock.json`; Wrangler comes from the project's
dependencies.

```sh
app-setup  # npm ci; creates .dev.vars.development only if missing
```

Complete the Cloudflare setup below before starting the app. Entering the shell
does not install dependencies, provision resources, or apply migrations.

```sh
devenv up  # starts Astro at http://127.0.0.1:8787
app-check # formatting, lint, types, unit tests, build, and Wrangler dry run
```

You can also start the process with `nix run .#devenv-up --no-pure-eval`.
`npm run test:runtime` runs the local Worker and Durable Object integration tests
separately. The app uses remote development AI, Vectorize, R2, and D1 bindings,
while Durable Object state persists locally. Cloudflare setup and migrations
remain explicit commands.

### Cloudflare setup

With `app-setup` already complete, skip `npm ci` and the secrets-template copy below.
Otherwise, preserve any existing `.dev.vars.development` when copying the template.

```sh
npm ci
npx wrangler login
npx wrangler r2 bucket create conversation-search-dev
npx wrangler vectorize create conversation-search-dev --dimensions=384 --metric=cosine
npx wrangler d1 create conversation-keywords-dev
cp .dev.vars.example .dev.vars.development
```

Set `API_TOKEN` in `.dev.vars.development` to a random application authentication
secret. It is the only application secret required. Wrangler handles your Cloudflare
login; R2, Workers AI, Vectorize, and D1 are accessed through bindings.

Copy the D1 command's returned `database_id` into the `KEYWORDS` entry under
`env.development.d1_databases` in `wrangler.jsonc`. Database IDs are configuration,
not secrets. The production configuration retains the existing deployment's resource IDs.
For newly created resources, also update `bucket_name`, `index_name`, and `database_name`
to match your chosen names. Existing deployments keep their current private resource identifiers.
For a fresh database, apply all migrations before starting development. For an existing
database, follow the guarded cutover below; migration 0005 refuses unadopted work:

```sh
npx wrangler d1 migrations apply KEYWORDS --env development --remote
```

The `DOCUMENTS` bucket binding in `wrangler.jsonc` selects the existing bucket for
each environment. Existing private infrastructure identifiers are retained to preserve data;
resource creation examples below use neutral names for new installations. There is no separate bucket-name variable
or R2 account ID/access-key configuration.

```sh
npm run dev
```

Workers AI, Vectorize, R2, and D1 are remote development bindings. Calls consume real
Cloudflare quotas. Durable Object alarms run automatically in local development
and production; no manual scheduled invocation is needed. Local actor state persists
in Wrangler’s local storage while the transcript and index bindings remain remote.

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
| `services.ts`     | R2, AI/Vectorize, D1 adapters, and embedding reuse                                 |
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
Durable Object. HTTP deletion requests dispatch an event through `TranscriptScheduler`.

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

`npm run dev` starts the root Astro application with the `development` Wrangler
environment, hot reloading, and API routes at `http://localhost:8787`. Configure the
development bindings described above first. No second server or API proxy is needed:

```sh
npm run dev
```

In agent terminals where Astro tries to background itself, use
`npm run dev -- --ignore-lock` to keep it in the foreground. Upload completion wakes
indexing automatically.

Upload status refreshes every ten seconds for up to ten minutes, with a manual refresh
button afterward. Closing the page does not stop indexing. A submitted transcript can
appear in keyword search before Vectorize makes its semantic results visible.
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
bytes indexed. `submitted` means all vectors were accepted by Vectorize, whose
asynchronous indexing may take additional time before they appear in searches.
Passages can become searchable before the whole transcript finishes.
`indexedPassages` is the legacy name for the count submitted, not a count confirmed
visible in Vectorize. New checkpoints also expose `lastVectorMutationId`, the receipt
for the most recently submitted passage. Check `npx wrangler vectorize info <configured-index-name>`
for the index's processed mutation and vector count. Indexing is asynchronous and
can take several minutes; a successful upsert does not mean queries or the dashboard
will immediately show the vector. Confirm visibility by searching for the passage.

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
from `migrations/` for D1. Each actor applies them inside `blockConcurrencyWhile` on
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
| `semantic` | Workers AI embeddings → Vectorize                      | `cosine`, higher is better              |
| `keyword`  | D1 FTS5 with BM25, no embedding call                   | `bm25`, lower (more negative) is better |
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
- Only alarms execute indexing and deletion. Cloudflare serializes alarms within
  an object; RPC calls only persist intent and wakeups. Deletion waits for an in-flight
  indexing step before cleanup. Each actor-local batch retains its five-minute fencing lease,
  and R2 checkpoints use compare-and-swap.
- State and alarms are committed together. A revision guards against losing a watch
  received during external I/O. A watchdog is persisted before each step; unexpected
  failures reschedule with backoff capped at one hour, beyond the platform’s limited
  automatic alarm retries. Completed and permanently failed jobs go idle.
- Create the batch intent in DO storage before preparing passages. Save passage
  text in R2 and upsert D1 before embedding, so keyword search remains available
  during AI outages. Save the completed manifest locally after the external writes
  succeed. Losing that checkpoint repeats idempotent writes. The manifest holds
  vector values and the next checkpoint; retries reuse it. No D1 outbox is used.
- Save Vectorize's mutation receipt before advancing the R2 checkpoint. If checkpointing
  fails, retry it without submitting the vectors again. If Vectorize accepted a request
  but its response or receipt was lost, replay the same deterministic vector IDs.
  Delivery is **at least once with idempotent writes**, not an exactly-once transaction
  across Cloudflare services. Accepted vectors can still take time to become searchable.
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
A batch marked `complete` means its checkpoint was saved, not that Vectorize is visible.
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

R2 keys: `transcripts/` originals; `chunks/` passages; `jobs/` metadata and checkpoints;
`batch-owners/` batch-to-transcript routing pointers (no execution payloads);
`cache/embeddings/` vectors;
`cache/embedding-locks/` short-lived coordination leases. Embeddings and completed
actor-local batch records currently have no automatic retention cleanup. Original objects and
status records remain. Legacy `pending/` markers are removed after processing; new
uploads do not create them. The old `system/poller.json` lease is no longer used.
Upload through the API-issued path: arbitrary direct R2 objects without a job record
are not discovered. This prototype has one shared archive/API token, not tenant isolation.

## Storage ownership

| Store          | Responsibility                                                                                                                         |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| Durable Object | Accepted watch/delete/retry intents, alarms, batch manifests and receipts, retry attempts, deletion checkpoints and terminal tombstone |
| Vectorize      | Searchable passage embeddings                                                                                                          |
| D1             | Keyword text/FTS5, passage ownership, small search tombstones, result-cache entries and invalidation generation                        |
| R2             | Original files, derived passage JSON, upload metadata/checkpoints, embedding cache, batch routing pointers                             |

There is no D1 execution outbox or deletion-status table after migration 0005.
D1 does **not** store the searchable embeddings. The R2 embedding cache also contains
vectors, and a pending actor batch temporarily retains vectors for idempotent replay.
Repeated watches are coalesced; deletion takes precedence over queued indexing/retry
intent. These are durable workflow commands, not an unbounded audit log of HTTP calls.

## Adopt existing jobs and remove D1 execution state

For an existing archive, pause mutation traffic (uploads, deletions, retries and
backfills) and stop/drain old processors before adoption. When coming from cron,
verify the schedule is disabled and allow at least sixteen minutes after the last
possible scheduled invocation. Do not let an old writer run after state is copied.

1. Apply migrations through `0004_actor_state_cutover.sql`. Running the normal
   `wrangler d1 migrations apply` command may then stop at 0005’s guard; this is
   expected when legacy rows remain. Migration 0004 retains those rows and creates
   the small search tombstones used by the new index fences.
2. Deploy the new Worker. New traffic uses hash-addressed actors. Existing UUID
   transcript IDs remain supported by their original actors; legacy files are not
   renamed, rehashed or merged automatically.
3. Call the authenticated resume endpoint, continuing through every metadata page:

   ```sh
   curl --fail-with-body "$BASE_URL/indexing/resume" \
     -H "Authorization: Bearer $SEARCH_TOKEN" \
     -H 'Content-Type: application/json' \
     --data '{}'
   ```

   The response is `{ "scheduled": 20, "cursor": "...", "complete": false }`.
   Send each cursor as `{ "cursor": "..." }` until `complete` is true. This means
   watches were accepted, not that import/indexing finished. Each actor imports at
   most 20 legacy batches per alarm, preserving saved vector values, receipts,
   leases, retry counts and deletion checkpoints before marking rows adopted.
   Repeating a page or restarting during import is safe.

4. Wait until this read-only query returns zero, then apply remaining migrations:

   ```sql
   SELECT (SELECT count(*) FROM indexing_batches WHERE do_migrated = 0)
        + (SELECT count(*) FROM transcript_deletions WHERE do_migrated = 0)
        AS remaining;
   ```

   Migration 0005 checks the same condition and aborts rather than discarding
   unadopted work. It drops `indexing_batches` and `transcript_deletions`, leaving
   keyword/search metadata intact. Resume mutation traffic after the cutover.

Missing R2 job metadata for a legacy D1 row must be recovered before cleanup can
pass its guard. Do not bypass the guard. Failed batches still need their explicit
retry endpoint after adoption. The old R2 poller lease is unused, and rolling back
to an old D1 writer after migration 0005 is unsupported.

## Query and embedding caches

Passages and queries share a persistent R2 embedding cache keyed by SHA-256 of the
exact text, model, pooling, and cache version. Successful embeddings survive retries
and restarts. Concurrent identical requests coordinate through conditional R2 leases;
invalid cached vectors are regenerated. Source IDs and original byte ranges stay separate
when two transcripts contain identical text. A crash after AI inference but before the
cache write can still repeat inference and its cost; provider calls are not exactly once.

Search candidates and scores are cached in D1 for **15 seconds**, with at most **1,000
entries**. Keys include the authorization scope, exact query, mode, topK, minimum score,
embedding configuration, and an index generation counter. Keyword insert/update/delete
triggers change that counter, invalidating older results. Vectorize visibility is
asynchronous, so positive cached results can lag newly visible vectors by the TTL.
Empty results and degraded hybrid results are never cached. Expired entries are pruned
on writes; cache errors/timeouts fall back to normal retrieval.

Cached candidates are rehydrated from R2 on each request, preserving current passages
and source references. All query endpoints share retrieval caching when their effective
parameters match. Answers themselves are regenerated, not cached. These caches reduce
AI/index calls but add R2/D1 operations and storage; they do not guarantee free usage.

## Backfill existing passages

New passages populate both indexes automatically. For passages indexed before D1
was added, apply the migration, then call this authenticated endpoint:

```sh
curl --fail-with-body http://localhost:8787/indexes/keyword/backfill \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{}'
```

It processes at most 20 R2 passage objects and returns `{ "indexed", "cursor", "complete" }`.
If `complete` is false, send `{ "cursor": "<returned cursor>" }` on the next request
until complete. Repeating a page is safe, including after a failure. Backfill keeps
existing IDs, byte references and embeddings; it does not call Workers AI. It cannot
recover missing R2 passage objects. While backfill runs, hybrid searches may use
incomplete keyword coverage; semantic mode remains available independently.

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
   hash-addressed actor as indexing. DELETE waits for that durable commit and returns
   202; it does not wait for cleanup. Search reads the actor’s tombstone and
   filters the marked transcript even if Vectorize or a result cache still returns its
   passage IDs. Requests already in progress may have read a result before deletion.
2. The alarm persists a small D1 search fence and runs cleanup, allowing its current
   indexing step to finish first. New uploads use recorded passage ownership directly. Older uploads
   discover ownership in bounded R2 listing pages before cleanup.
3. Persist a manifest of at most 20 passage IDs and embedding-cache keys. Delete those
   vectors and save the mutation receipt; poll for their absence before advancing.
4. Delete keyword rows (FTS triggers remove search entries), replace cached embedding
   values with content-free deletion markers, and remove the derived R2 passage JSON.
   Advance the manifest cursor only after all of that page's work succeeds.
5. Remove pending indexing markers and actor-local batches (including saved embedding payloads),
   clear the result cache, then record `complete`. The original file is never touched.

Every step tolerates repetition after a failed write or lost response. Revision-checked
checkpoints prevent a stale error handler from reverting committed progress. Failures
keep the current phase and retry automatically with backoff capped at one hour; inspect
`error`, `attempts` (failure count), and `nextAttemptAt` in the status response. Each
completed step schedules the next alarm immediately; Vectorize visibility checks
wait one minute between polls. Recovery uses persisted state and watchdog alarms.

The DO deletion record and D1 search fences/ownership records remain against indexing retries and keyword
backfill. Search-result caches are globally invalidated; other transcripts remain indexed.
Deletion status is read from DO storage; failed actor reads fail closed. The
acknowledgment path does not write to D1. Asynchronous cleanup retries D1 outages.
D1 retains only the search fence, not the deletion phase, cursor, attempts, or manifest.
Identical text shares an embedding-cache key, so deleting one owner evicts that shared
cached value too. Other transcripts can still use their own Vectorize entries and generate
embeddings, but that text is no longer cached. Small R2 cache markers plus conditional
writes prevent an in-flight request from restoring the deleted embedding values.

Follow the cutover section above before dropping legacy state. Do not roll back to a D1
outbox writer after cutover or to a writer that ignores deletion fences.

## Verification and deployment

Use `npm run format` to format the project and `npm run lint:fix` to apply safe
lint fixes. Oxfmt and Oxlint skip generated files and the vendored tokenizer assets.

```sh
npm run format:check
npm run lint
npm run cf-typegen
npm run typecheck
npm test
npm run build:check
npm run test:runtime
```

Unit tests use in-memory services and the bundled tokenizer. The runtime smoke test
uses the built Astro Worker in workerd, real local R2 and D1/FTS5, with AI/Vectorize
stubbed; it makes no cloud calls. It checks the public Astro page, API routing and
method handling, authenticated streaming uploads, short/oversized bodies, create-only writes,
retries, resumable processing, status, original range reads,
full-transcript streaming, changed/deleted originals, all three retrieval modes,
FTS migrations and triggers, outbox batching/replay, embedding reuse, cache expiry,
invalidation, capacity, fail-open behavior, fallback, backfill, thresholds, and answer routing.
A second runtime test uses real SQLite Durable Objects and alarms. It verifies guarded
legacy adoption, operation after dropping both D1 execution-state tables, hash verification,
deduplication, concurrent uploads, duplicate watches during I/O, missed notifications,
isolate restart recovery, explicit retry, and deletion during embedding. Deletion
acknowledgment/status are also exercised with the HTTP Worker’s D1 binding disabled.
LLM responses are stubbed, so this does not test live generation quality.
Cloudflare services are not contacted by the smoke test. `build` compiles the app;
`build:check` also runs a Wrangler deployment dry run. Neither publishes the app.
Generate binding types whenever the Wrangler configuration changes.

For an explicit live smoke test, put the deployed application's `API_TOKEN` in the
ignored `.dev.vars` file, then run:

```sh
SEARCH_URL=https://query.bronen.dev npm run test:live
```

This uses real services and leaves one small synthetic transcript in the archive.
It verifies authentication, asynchronous indexing, all search modes, exact UTF-8 ranges,
full transcript retrieval, and a cited answer. It waits up to ten minutes for Vectorize
visibility separately from indexing completion. It is not part of the local test suite.
Development has `routes: []` so deploying that environment cannot claim the production domain.

```sh
npx wrangler r2 bucket create conversation-search
npx wrangler vectorize create conversation-search --dimensions=384 --metric=cosine
npx wrangler d1 create conversation-keywords
```

Fresh databases can apply migrations 0001–0005 together. Existing installations must
follow the guarded cutover section: 0004 prepares adoption and 0005 drops the old
execution-state tables only after import. Search data and archived originals remain.

Copy the returned `database_id` into the top-level `d1_databases` entry for
`KEYWORDS` in `wrangler.jsonc`. For a fresh database, apply migrations and deploy:

```sh
npx wrangler d1 migrations apply KEYWORDS --env= --remote
npx wrangler secret put API_TOKEN --env=
npm run deploy
```

Use a current-generation Vectorize index and the production R2/D1 bindings.
D1 storage, reads, and writes add usage alongside the existing Cloudflare services.
Wrangler creates the SQLite Durable Object namespace through migration
`v1-transcript-processor`; `TRANSCRIPT_JOBS` is bound in both environments. The cron
trigger list is empty. Scaling occurs across transcripts, but Workers AI, Vectorize,
D1 and account limits still bound throughput. There is no global admission limiter;
measure those limits before running a large burst. Batch size stays small. Tokenization
and Effect processing still use CPU, so measure deployed CPU usage against the Workers
Free limit before increasing the batch size. Free-tier capacity and cost are not
enforced by this app. Model, pooling, or chunker changes need a deliberate reindex;
do not switch those midway through processing an archive.

References: [D1 FTS5 support](https://developers.cloudflare.com/d1/sql-api/sql-statements/),
[SQLite BM25](https://www.sqlite.org/fts5.html#the_bm25_function),
[RRF](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/reciprocal-rank-fusion),
[R2 bindings](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/),
[Durable Object alarms](https://developers.cloudflare.com/durable-objects/api/alarms/),
[BGE model](https://developers.cloudflare.com/workers-ai/models/bge-small-en-v1.5/).

## Operational status and metrics

The upload UI now displays the actor's current phase, automatic retry timing, queued
removal, and stalled-processing warnings. Expand **Processing details** to see all
current actions. Manual refresh remains available after completion or failure.
Submission is still distinct from confirmed semantic visibility; the UI does not
claim that Vectorize queries are ready merely because an upsert was accepted.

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
as they are adopted. No D1 or Drizzle table migration is needed for this update.
