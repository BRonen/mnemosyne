# How Mnemosyne works

The [Worker](../src/worker.ts) serves the Astro UI and a [Hono API](../src/server/api.ts).
Effect Schema parses requests, stored state and provider responses. The HTTP
handlers and [transcript processor](../src/server/transcript-processor.ts) use
the same [query engine](../src/server/query-engine/). HTTP handlers schedule
durable work. Alarms execute it.

## Upload and indexing

1. The client sends the filename, byte count and SHA-256 digest to `POST /uploads`.
   The digest identifies the file and its Durable Object. Two filenames with the
   same bytes share one indexing and deletion history. The first source name wins.
2. The client sends the original UTF-8 bytes to the returned PUT path. The Worker
   registers a watch **before** streaming the upload into R2. It verifies the size
   and digest, then wakes the processor after R2 commits. A durable alarm covers
   a missed wakeup. A file copied directly into the bucket has no watch.
3. The processor reads up to 16 KiB at a time. It prefers paragraph and speaker
   boundaries, targeting 350 tokens with about 50 tokens of overlap. Each passage
   fits the embedding model's 512-token limit. Offsets refer to the original UTF-8
   bytes, with an inclusive start and exclusive end.
4. The processor stages up to four passages in PostgreSQL, embeds uncached text
   with Workers AI (`@cf/baai/bge-small-en-v1.5`, 384 dimensions), and saves the
   prepared batch locally. A PostgreSQL transaction publishes the vectors and
   keyword entries together. Rows without embeddings stay hidden from searches.
5. The processor records the commit acknowledgement before advancing the R2
   checkpoint. A committed batch is searchable even if a later batch fails.
   `GET /uploads/{transcriptId}` reports `submitted` after the final checkpoint.

Each transcript advances independently. Alarms serialize work within a transcript,
while separate transcripts can progress in parallel. There is no polling cron.

## State and recovery

| Store          | Responsibility                                                                                             |
| -------------- | ---------------------------------------------------------------------------------------------------------- |
| Durable Object | Watch/delete/retry intents, alarms, typed status, batch manifests, retry attempts and deletion checkpoints |
| Postgres       | Passage documents and vectors, BM25 index, ownership, deletion fences, bounded result-cache entries        |
| R2             | Original files, upload metadata/checkpoints, embedding cache and batch routing pointers                    |

Delivery is **at least once**. The processor commits state changes and alarms in
a local transaction. External writes can finish before their acknowledgements
arrive. Deterministic passage IDs, idempotent SQL writes and conditional R2
checkpoints make those steps safe to replay. A saved batch reuses its prepared
vectors. A crash before saving a provider response can still repeat inference.

[Drizzle](../src/server/processor-state/schema.ts) defines the actor's SQLite
tables. The [state machine](../src/server/processor-state/machine.ts) tracks
indexing, deletion, retry and legacy adoption separately. A revision check
prevents a late result from replacing newer state. Completed batches discard
their vector payloads after checkpointing and retain a receipt for inspection.

## Retrieval and citations

All [search endpoints](api-examples.md#search-modes-and-options) share the
same [retrieval logic](../src/server/query-engine/search.ts).

| Mode       | Retrieval                                              | Score                                   |
| ---------- | ------------------------------------------------------ | --------------------------------------- |
| `semantic` | Workers AI embeddings → pgvector                       | `cosine`, higher is better              |
| `keyword`  | Postgres TIN BM25, no embedding call                   | `bm25`, lower (more negative) is better |
| `hybrid`   | Both indexes concurrently, then Reciprocal Rank Fusion | `rrf`, higher is better                 |

Keyword search extracts up to 64 distinct terms and joins them with OR.
Semantic search embeds the query using the same model as the passages.
Hybrid search runs both branches concurrently and takes up to 20 candidates
from each. A passage receives `1 / (60 + rank)` from every list it appears in.
PostgreSQL filters out deleted and unpublished rows before returning the top
passages in rank order. `minScore` applies only to the semantic branch.

Each branch has a 10-second deadline. If one fails, hybrid search can return
the other branch's results with `retrieval.degraded` set to `true`. The response
lists the modes used and failed. If neither branch succeeds, the request fails.

| Endpoint                  | Response                                                            |
| ------------------------- | ------------------------------------------------------------------- |
| `POST /search`            | Ranked passages with no default similarity cutoff                   |
| `POST /search/passages`   | Passages with a default semantic cutoff of 0.7                      |
| `POST /search/transcript` | Original R2 file for the best matching passage                      |
| `POST /search/answer`     | Answer with cited passages, using the same cutoff as passage search |

[Answer generation](../src/server/query-engine/answers.ts) sends whole passages
to `@cf/ibm-granite/granite-4.0-h-micro` in rank order within a 24,000-byte
context budget. The model can
return `insufficient_context`. With no qualifying passages, the API returns
`no_matches` without invoking the model. The Worker checks the generated JSON
and citation IDs, allowing one correction within a shared 45-second deadline.
Citations include the original object's ETag and byte range. Verify important
claims against the source passage.

## Caching and deletion

R2 caches embeddings by text, model, pooling and version. Conditional leases
coordinate concurrent misses. PostgreSQL caches candidate IDs and scores in
1,000 slots with 15-second freshness windows. Newly indexed content can take
that long to appear in a previously cached search. Every cache hit still
checks current passage visibility. Answers are generated on demand.

`DELETE /uploads/{transcriptId}` first saves the intent and alarm on the same
Durable Object that owns indexing. Before acknowledging deletion, the API commits
a permanent PostgreSQL marker and evicts affected search results. Cache writers
and indexing transactions lock the same transcript IDs and check the marker,
so a delayed write cannot restore deleted data.

Cleanup runs asynchronously in pages of up to 20 passages. The processor
removes search rows, cached embeddings, legacy R2 passage files and batch
payloads. Each page has a durable manifest and cursor. The original R2 file,
upload metadata and deletion marker remain. Identical bytes cannot start a
fresh lifecycle after deletion. See [deletion recovery](operations.md#deletion-recovery).
