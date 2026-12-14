# Conversation Search API: Upload and Query Examples

Upload conversation transcripts, retrieve relevant passages or complete transcripts,
and generate answers with cited sources.

Interactive documentation is available at `/docs`, and the generated OpenAPI 3.1
specification at `/openapi.json`, on the same origin as the API. Both are public;
use **Authorize** in Swagger UI and enter your token without the `Bearer` prefix
to execute authenticated requests. The token is not persisted across page reloads.

## Prerequisites

- A running Conversation Search API, locally or deployed.
- An API bearer token.
- `curl` and `jq` installed.
- A nonempty UTF-8 plain-text transcript, up to 64 MiB. Preserve speaker labels,
  paragraphs, and timestamps; structured JSON exports and audio are not parsed.

Set the API URL and token in your shell. Use a URL without a trailing slash:

```bash
export BASE_URL="http://localhost:8787" # Or your deployed Worker URL
export SEARCH_TOKEN="your-api-token"
```

All application endpoints require the bearer token. Replace the example question
below with one relevant to your uploaded transcripts.

If shared database or embedding capacity is occupied, a request may return HTTP
503 with `Retry-After` (seconds). Wait that long before retrying. Background indexing
and deletion wait automatically, retaining their checkpoints without spending the
failure retry budget; their action status is `waiting` with reason `capacity`.
Newly indexed content may take up to 15 seconds to appear in a cached search.

## 1. Upload a Transcript

Uploading requires two requests: create an upload, then send the file to the
returned path. Declare the exact byte count and lowercase SHA-256 of the file.
Identical bytes share one ID and lifecycle; the first source name is retained.

```bash
FILE="./transcript.txt"

# Create the upload and save its metadata.
curl --fail-with-body -sS "$BASE_URL/uploads" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data "$(jq -n \
    --arg source "demo-conversation" \
    --arg sha256 "$(shasum -a 256 "$FILE" | awk '{print $1}')" \
    --argjson sizeBytes "$(wc -c < "$FILE")" \
    '{source: $source, sizeBytes: $sizeBytes, sha256: $sha256}')" \
  --output upload.json

# Skip the transfer if these exact bytes are already stored.
if [ "$(jq -r .alreadyUploaded upload.json)" != true ]; then
curl --fail-with-body -sS \
  --request PUT \
  "$BASE_URL$(jq -r '.uploadPath' upload.json)" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: text/plain; charset=utf-8" \
  --upload-file "$FILE"
fi
```

Both requests return HTTP 201 on success. Upload creation returns `transcriptId`,
`uploadPath`, and other metadata. The PUT returns `status: "uploaded"` after storing
the original; indexing happens separately. Start the PUT within 15 minutes of
creating the upload. The Worker verifies the hash while streaming; a mismatch returns
400 without committing an R2 original. A successful upload cannot be overwritten.
A deleted hash returns 409 on upload creation and cannot create a fresh lifecycle.

### Indexing and Progress

Each upload registers a durable watch before streaming to R2. Its processor wakes
when the original is committed, then schedules successive batches automatically.
Different transcripts process concurrently in development and production; no cron
invocation is needed. A durable alarm recovers missed completion notifications.

Check progress with:

```bash
curl --fail-with-body -sS \
  "$BASE_URL/uploads/$(jq -r '.transcriptId' upload.json)" \
  -H "Authorization: Bearer $SEARCH_TOKEN"
```

Possible states are `waiting`, `processing`, `submitted`, and `failed`.
`submitted` means passage text and vectors committed together in Postgres. Confirm availability by searching for the uploaded content.

The same response includes the Durable Object’s scheduler and per-action status.
For example, while generating embeddings:

```json
{
  "processor": {
    "status": "running",
    "nextAttemptAt": 1796900060000,
    "actions": [
      {
        "id": "indexing",
        "kind": "indexing",
        "requestedAt": 1796900000000,
        "updatedAt": 1796900001000,
        "runs": 1,
        "state": {
          "status": "running",
          "startedAt": 1796900000001,
          "progress": { "kind": "indexing", "phase": "embedding" }
        }
      }
    ]
  }
}
```

This is the `processor` portion of the response. Action states are `queued`,
`running`, `waiting`, `retrying`, `succeeded`, `failed`, and `cancelled`. Waiting and
retrying include `nextAttemptAt`; failures retain their phase and error. During a
running step, the scheduler’s `nextAttemptAt` is its crash-recovery watchdog.
The latest indexing/deletion/retry/adoption actions persist across actor restarts.
Poll this same endpoint to follow deletion queued behind in-flight indexing.

## 2. Retrieve a Full Transcript

`POST /search/transcript` returns the complete original transcript containing the
highest-ranked matching passage. Ranking is based on that passage, not an aggregate
score for the whole transcript.

```bash
curl --fail-with-body -sS -i "$BASE_URL/search/transcript" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "Why did we choose SQLite?",
    "mode": "hybrid"
  }'
```

The response body is UTF-8 plain text. The `-i` option also displays response headers,
including the transcript ID, matching passage ID, score, and passage byte range.
To save only the transcript, replace `-i` with `--output best-transcript.txt`.
No qualifying match returns HTTP 404. This endpoint ignores `topK`.

## 3. Retrieve Relevant Passages

`POST /search/passages` returns matching passages with scores and references to exact
byte ranges in the original transcripts.

```bash
curl --fail-with-body -sS "$BASE_URL/search/passages" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "Why did we choose SQLite?",
    "mode": "hybrid",
    "topK": 5,
    "minScore": 0.7
  }'
```

The JSON response contains `results` and `retrieval` diagnostics. Each result includes
passage text, source, score information, and an original-file reference when available.
Reference ranges use UTF-8 bytes, with an inclusive `startByte` and exclusive `endByte`.
No qualifying passages returns an empty `results` array.

## 4. Generate an Answer with Cited Sources

`POST /search/answer` retrieves passages and asks an LLM to answer using that evidence.

```bash
curl --fail-with-body -sS "$BASE_URL/search/answer" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "Why did we choose SQLite?",
    "mode": "hybrid",
    "topK": 5,
    "minScore": 0.7
  }'
```

The JSON response contains `status`, `answer`, `sources`, and `retrieval` diagnostics.
An answered response uses numbered citations such as `[1]`, corresponding to the
returned sources and their original-file references.

| Status                 | Meaning                                                         |
| ---------------------- | --------------------------------------------------------------- |
| `answered`             | An answer was generated with cited sources.                     |
| `no_matches`           | No qualifying passages were found; `answer` is null.            |
| `insufficient_context` | The model could not answer from the passages; `answer` is null. |

Generation uses the retrieved passages, not the full transcripts. Citations identify
supporting passages; they do not guarantee factual correctness.

## Search Modes and Options

All query endpoints support these retrieval modes:

| Mode       | Retrieval method                                     |
| ---------- | ---------------------------------------------------- |
| `semantic` | Embedding similarity search.                         |
| `keyword`  | BM25 keyword search.                                 |
| `hybrid`   | Combined semantic and keyword rankings; the default. |

| Field      | Behavior                                                                                                                                  |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `query`    | Required, nonblank text; maximum 4096 UTF-16 code units. Semantic and hybrid queries must also fit the embedding model's 512-token limit. |
| `mode`     | Optional; defaults to `hybrid`.                                                                                                           |
| `topK`     | Optional integer from 1 to 10; defaults to 5. Ignored by `/search/transcript`.                                                            |
| `minScore` | Optional semantic cosine cutoff from -1 to 1. Defaults to 0.7 for `/search/passages` and `/search/answer`.                                |

In hybrid mode, `minScore` filters only semantic candidates; keyword matches can
still appear. Omit `minScore` in keyword mode, or the API returns HTTP 400. Similarity
scores are not confidence probabilities, and cosine, BM25, and hybrid ranking scores
are not directly comparable.

## Additional General Search Endpoint

`POST /search` also returns passages, with no default semantic cutoff. It accepts the
same request fields as `/search/passages`:

```bash
curl --fail-with-body -sS "$BASE_URL/search" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "Why did we choose SQLite?",
    "mode": "hybrid",
    "topK": 5
  }'
```

## Example: Backup Schedule Transcript

These examples assume a transcript mentioning `demo-backups`. Upload
it using the earlier steps and allow indexing to complete before running the queries.
The facts recorded in the transcript are:

- Backups run daily at **03:00 UTC**.
- Backups are retained for **fourteen days**.
- The verification phrase is **café São Paulo 🌱**.

The identifier in each query is search text, not a transcript-ID filter. Results
depend on the indexed corpus and ranking. The expected content below describes the
provided transcript; it is not a captured live API response.

### Retrieve the Original Transcript by Identifier

Use keyword mode to look up the distinctive identifier without requiring semantic
similarity to it:

```bash
curl --fail-with-body -sS -i "$BASE_URL/search/transcript" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "demo-backups",
    "mode": "keyword"
  }'
```

If this transcript is the best match, the response body contains its complete
original text, including the backup details and verification phrase.

### Retrieve Passages About the Backup Policy

Use hybrid mode to combine the identifier and backup terms with semantic retrieval:

```bash
curl --fail-with-body -sS "$BASE_URL/search/passages" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "For demo-backups, what backup schedule and retention period did we choose?",
    "mode": "hybrid",
    "topK": 5,
    "minScore": 0.7
  }'
```

Look for passages containing “Daily backups at 03:00 UTC” and “fourteen days” in
`results[].text`, together with their original-file byte references. In hybrid
mode, keyword matches can qualify even if semantic similarity is below `minScore`.

### Ask for an Answer with Citations

```bash
curl --fail-with-body -sS "$BASE_URL/search/answer" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "For demo-backups, when do backups run and how long are they retained?",
    "mode": "hybrid",
    "topK": 5,
    "minScore": 0.7
  }'
```

An illustrative answer is: “Backups run daily at 03:00 UTC and are retained for
fourteen days. [1]” Actual wording and citation numbers may vary; inspect `sources`
to see the supporting passages.

To demonstrate retrieval of the accented text and emoji, use the same endpoint
with this request body:

```json
{
  "query": "For demo-backups, what was the verification phrase?",
  "mode": "hybrid",
  "topK": 5
}
```

The expected phrase is `café São Paulo 🌱`.

### Try Semantic Search with a Paraphrased Question

The general `/search` endpoint can demonstrate meaning-based retrieval without
using the identifier or an explicit similarity cutoff:

```bash
curl --fail-with-body -sS "$BASE_URL/search" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "query": "At what time are backup copies created, and how long are they kept?",
    "mode": "semantic",
    "topK": 5
  }'
```

This tests whether the backup passage is retrieved for a paraphrase. It can also
return other transcripts about backups; it does not restrict results to this example.

See [local setup](setup.md) and [how search works](architecture.md#retrieval-and-citations).

## Remove a transcript from search while keeping its original

After this feature is deployed, use the ID returned by the upload request:

```sh
export TRANSCRIPT_ID="<transcript-id>"

curl --fail-with-body --request DELETE \
  "$BASE_URL/uploads/$TRANSCRIPT_ID" \
  --header "Authorization: Bearer $SEARCH_TOKEN"

curl --fail-with-body \
  "$BASE_URL/uploads/$TRANSCRIPT_ID/deletion" \
  --header "Authorization: Bearer $SEARCH_TOKEN"
```

DELETE returns **202** after the Durable Object saves the deletion request and
the Worker commits a PostgreSQL marker that hides the transcript from search.
The same actor handles indexing and cleanup. Repeat the GET until
`status` is `complete`; repeating DELETE is safe and returns **200** after completion.
Both endpoints require bearer authentication. An unknown transcript returns 404;
GET on an existing transcript without a deletion request also returns 404.

The response includes `phase`, `processedPassages`, `attempts` (failure count),
`nextAttemptAt`, and `error`. The Durable Object resumes automatically after a failure; clients do
not need to restart cleanup. Phases are `discovering`, `vectors`, `confirming`,
`keywords`, `cache`, `finalizing`, and `complete`. Phases repeat for each cleanup page.

This removes Postgres passage documents and their vector/BM25 entries, legacy passage JSON, saved
indexing payloads, and cached values. The original R2 `.txt` and upload metadata remain.
Small deletion/ownership and cache markers remain to prevent retries and delayed writes
from restoring the removed data. Search excludes the transcript once deletion is
accepted, even while physical cleanup is in progress. Already-running searches may
have read the transcript earlier. This operation does not erase the archived original.

## Resume existing jobs

After [migrating the archive](setup.md#migrating-an-existing-archive)
and draining old processors, register existing job metadata with the new
processors. This does not re-upload originals.

```bash
curl --fail-with-body -sS "$BASE_URL/indexing/resume" \
  -H "Authorization: Bearer $SEARCH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{}'
```

Each page schedules at most 20 transcripts and returns `scheduled`, `cursor`, and
`complete`. If incomplete, repeat with `--data '{"cursor":"RETURNED_CURSOR"}'`.
Repeating a page is safe. `complete` means all watches were accepted. Lifecycle
state must already be in the Durable Objects. Failed batches need an explicit retry.

## Inspect processing health

```bash
curl --fail-with-body -sS "$BASE_URL/indexing/health" \
  -H "Authorization: Bearer $SEARCH_TOKEN"
```

This inspects up to twenty transcript actors. `jobs[].health.status` is `healthy`
or `stuck`, with reasons such as `missing_alarm`, `alarm_overdue`, or
`action_stalled`. `failedActions` lists terminal failures separately. An unreachable
actor returns `health: null` and an error code. Use `?cursor=...` (URL-encoded) to
continue until the returned cursor is null. This endpoint observes state; it does
not retry jobs. Ordinary upload status also includes per-action metrics and health.
