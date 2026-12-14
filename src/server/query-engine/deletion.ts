import { serviceErrorDetails, Document, HttpError, ServiceError } from "./model";
import { PassageOwners, DeletionWriter, DeletionReader, Deletion, deletionSummary } from "./state";
import { reportProgress, TranscriptScheduler } from "./coordination";
import { Effect, Schema } from "effect";
import { ObjectStore, Vectors, embeddingCacheKey } from "./services";
import { decodeJob, jobKey, pendingKey } from "./transcripts";

export const requestDeletion = (id: string) =>
  Effect.gen(function* () {
    const deletions = yield* DeletionReader;
    const existing = yield* deletions.get(id);
    if (existing?.phase === "complete") return deletionSummary(existing);
    const store = yield* ObjectStore;
    if (!(yield* store.head(jobKey(id))))
      return yield* Effect.fail(HttpError({ status: 404, message: "Transcript not found" }));
    // Persist the event and local deletion status synchronously. External
    // cleanup and the search fence are handled asynchronously by the alarm.
    yield* TranscriptScheduler.use((scheduler) =>
      scheduler.watch({ kind: "delete", transcriptId: id }),
    );
    // watch() commits deletion state and its alarm before acknowledging the event.
    const accepted = yield* deletions.get(id);
    if (!accepted) return yield* Effect.fail(ServiceError({ operation: "DO.missingDeletion" }));
    return deletionSummary(accepted);
  });

export const deletionStatus = (id: string) =>
  DeletionReader.use((deletions) => deletions.get(id)).pipe(
    Effect.flatMap((row) =>
      row
        ? Effect.succeed(deletionSummary(row))
        : Effect.fail(HttpError({ status: 404, message: "Deletion not found" })),
    ),
  );

// Only called by this transcript's single Durable Object alarm. Every external
// effect may be repeated after a crash or an ambiguous checkpoint response.
const step = (row: Deletion) =>
  Effect.gen(function* () {
    yield* reportProgress({ kind: "deletion", phase: row.phase });
    const deletions = yield* DeletionWriter;
    const store = yield* ObjectStore;
    const advance = (next: Deletion) =>
      deletions.save(row, {
        ...next,
        last_error: null,
        next_attempt_at: 0,
      });
    const items = row.items;
    const ids = items.map((item) => item.id);
    switch (row.phase) {
      case "discovering": {
        const jobObject = yield* store.read(jobKey(row.transcript_id));
        if (jobObject && (yield* decodeJob(jobObject)).ownershipTracked)
          return yield* advance({ ...row, phase: "vectors", cursor: null });
        // Older uploads predate passage_owners. Scan bounded pages once per
        // deletion, registering ownership before deleting any passage documents.
        const page = yield* store.list("chunks/", row.cursor ?? undefined, 20);
        yield* Effect.forEach(
          page.keys,
          (key) =>
            Effect.gen(function* () {
              const object = yield* store.read(key);
              if (!object) return;
              const doc = yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Document))(
                new TextDecoder().decode(object.bytes),
              ).pipe(
                Effect.mapError((cause) =>
                  ServiceError({ operation: "Deletion.invalidPassage", cause }),
                ),
              );
              if (doc.reference?.transcriptId === row.transcript_id) {
                const cacheKey = yield* embeddingCacheKey(doc.text);
                yield* PassageOwners.use((owners) =>
                  owners.register(doc.id, row.transcript_id, cacheKey),
                );
              }
            }),
          { concurrency: 1, discard: true },
        );
        return yield* advance({
          ...row,
          phase: page.cursor ? "discovering" : "vectors",
          cursor: page.cursor ?? null,
        });
      }
      case "vectors": {
        if (!items.length) {
          const page = yield* deletions.page(row.transcript_id, row.cursor);
          // Persist the exact cleanup manifest BEFORE touching Postgres/R2.
          return yield* advance(
            page.length ? { ...row, items: page } : { ...row, phase: "finalizing", items: [] },
          );
        }
        const mutationId = yield* Vectors.use((vectors) => vectors.remove(ids));
        const next = yield* Schema.decodeUnknownEffect(Deletion.cases.confirming)({
          ...row,
          phase: "confirming",
          mutation_id: mutationId,
        }).pipe(
          Effect.mapError((cause) =>
            ServiceError({ operation: "Deletion.invalidManifest", cause }),
          ),
        );
        return yield* advance(next);
      }
      case "confirming": {
        const remaining = yield* Vectors.use((vectors) => vectors.existing(ids));
        // Confirm the committed removal before advancing the durable checkpoint.
        // Repeating this step after a lost acknowledgement is read-only.
        if (remaining.length)
          return yield* deletions.save(row, {
            ...row,
            last_error: null,
            next_attempt_at: Date.now() + 60_000,
          });
        return yield* advance({ ...row, phase: "keywords" });
      }
      case "keywords":
        yield* deletions.removeKeywords(ids);
        return yield* advance({ ...row, phase: "cache" });
      case "cache":
        yield* Effect.forEach(
          items,
          (item) =>
            Effect.gen(function* () {
              yield* store.write(item.embeddingKey, { deleted: true });
              yield* store.remove(`chunks/${item.id}.json`);
            }),
          { concurrency: 1, discard: true },
        );
        return yield* advance({
          ...row,
          phase: "vectors",
          cursor: items.at(-1)!.id,
          items: [],
          mutation_id: null,
          processed_passages: row.processed_passages + items.length,
        });
      case "finalizing":
        yield* store.remove(pendingKey(row.transcript_id));
        // Includes prepared outbox payloads, which contain cached embedding values.
        yield* deletions.finish(row.transcript_id);
        return yield* advance({ ...row, phase: "complete", next_attempt_at: 0, last_error: null });
      case "complete":
        return;
    }
  });

export const resumeDeletion = (row: Deletion) =>
  step(row).pipe(
    Effect.catchTag("ServiceError", (error) =>
      Effect.logError("Deletion step failed", {
        transcriptId: row.transcript_id,
        ...serviceErrorDetails(error),
      }).pipe(
        Effect.flatMap(() =>
          DeletionWriter.use((deletions) =>
            // CAS prevents a lost checkpoint response from reverting a committed step.
            row.phase === "complete"
              ? Effect.void
              : deletions
                  .save(row, {
                    ...row,
                    attempts: row.attempts + (error.retryAt === undefined ? 1 : 0),
                    last_error: error.operation,
                    next_attempt_at:
                      error.retryAt ??
                      Date.now() + Math.min(3_600_000, 60_000 * 2 ** Math.min(row.attempts, 6)),
                  })
                  .pipe(
                    Effect.catchTag("ServiceError", (checkpointError) =>
                      Effect.logError("Deletion checkpoint will be retried", {
                        transcriptId: row.transcript_id,
                        ...serviceErrorDetails(checkpointError),
                      }),
                    ),
                  ),
          ),
        ),
      ),
    ),
  );
