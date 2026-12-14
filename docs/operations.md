# Operating Mnemosyne

Use the UI's **Processing details** or the authenticated
[status and health endpoints](api-examples.md#inspect-processing-health).
Run the commands below from a shell with `BASE_URL` and `SEARCH_TOKEN` set as
in the [API guide](api-examples.md#prerequisites).

## Inspect a transcript

`GET /uploads/{transcriptId}` reports the overall state.

| State        | What to check                                                                                                       |
| ------------ | ------------------------------------------------------------------------------------------------------------------- |
| `waiting`    | Start the PUT within 15 minutes of creating the upload. A metadata-only upload remains idle.                        |
| `processing` | Check `indexedPassages` and `nextByte`. Overlap means the byte cursor can point inside the previous passage.        |
| `submitted`  | All batches committed. A previously cached query can take 15 seconds to reflect new passages.                       |
| `failed`     | Inspect the error and `indexingBatch` before retrying. Correct invalid source files and upload the corrected bytes. |

The `processor.actions` array holds the latest state for each action kind.
Check `progress`, `metrics` and the retry deadline to distinguish work in
progress from a scheduled wait. `uploadToSubmissionMs` measures the time from
R2 commit through submission. Phase durations include provider I/O and can
include downtime after a crash.

## Detect stalled work

Page through `GET /indexing/health` until `cursor` is null. Each request inspects
up to 20 actors, four at a time. An unavailable actor has `health: null` and an
error. Terminal failures appear in `failedActions`.

A missing alarm, an alarm more than five minutes overdue, or fifteen minutes
without phase progress can mark an action as stuck. Expected upload waits and
future lease or retry deadlines are exempt. Inspection and alarms trigger these
checks. For unattended detection, have an external monitor poll the endpoint.

## Retry a failed batch

Transient errors receive up to eight automatic batch attempts. Backoff starts
at 45–60 seconds and grows to one hour. Capacity waits preserve the attempt
budget. A terminated processor can reclaim a batch when its five-minute lease
expires. Permanent errors, such as invalid UTF-8, fail immediately.

Inspect the failed list, set `BATCH_ID` from the response and retry after
correcting the cause.

```sh
curl --fail-with-body "$BASE_URL/indexing/batches/failed" \
  -H "Authorization: Bearer $SEARCH_TOKEN"

curl --fail-with-body "$BASE_URL/indexing/batches/$BATCH_ID" \
  -H "Authorization: Bearer $SEARCH_TOKEN"

curl --fail-with-body -X POST "$BASE_URL/indexing/batches/$BATCH_ID/retry" \
  -H "Authorization: Bearer $SEARCH_TOKEN"
```

Follow each URL-encoded `cursor`, even on an empty page. Retry accepts failed
batches only and returns `pending` while the processor consumes the intent.
The processor resets the attempt budget and reuses the saved batch. See
[resuming jobs](api-examples.md#resume-existing-jobs) to register existing
metadata after a migration.

## Deletion recovery

Poll `GET /uploads/{transcriptId}/deletion` until `status` is `complete`.
Check `phase`, `processedPassages`, `error`, `attempts` and `nextAttemptAt`.
Failures preserve the current step and retry automatically. Repeating DELETE
is safe. It returns 202 while pending and 200 after completion.

If PostgreSQL fails after the actor saves the intent, DELETE returns an error.
Search can still find the transcript until the deletion marker commits. The
alarm retries this step independently. In-flight queries may have already
read a passage. **The original file stays in R2.**

## Capacity limits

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

Indexing and query embeddings share the embedding pool. Each batch uses one
request allowance. Answer generation uses a separate provider quota.
Adjust the limits in
[wrangler.jsonc](../wrangler.jsonc) to match your database and provider capacity.

Permits expire after 60 seconds and carry a unique token to reject late
releases. Gated operations have a 25-second abort deadline. When capacity is
unavailable, background jobs enter `waiting` with reason `capacity`. If an
HTTP operation returns 503, honor its `Retry-After` delay.

## Workers Logs

Filter by `event` in Workers Logs.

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

API timings end when the response is created and exclude streaming the body.
Logs can repeat after a crash. Use persisted action counters for totals.
