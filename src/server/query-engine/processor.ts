import {
  serviceErrorDetails,
  EMBEDDING_MODEL,
  EMBEDDING_POOLING,
  InvalidTranscript,
  isInvalidTranscript,
  Job,
  ServiceError,
  type Document,
  hash,
} from "./model";
import {
  DeletionWriter,
  BatchPayload,
  MAX_ATTEMPTS,
  MAX_PASSAGES_PER_BATCH,
  Outbox,
  type LeasedBatch,
  DeletionReader,
} from "./state";
import { Documents, Vectors, ObjectStore, cachedEmbedMany, embeddingCacheKey } from "./services";
import { emitMetric } from "../telemetry";
import { reportProgress } from "./coordination";
import { Effect, Schema } from "effect";
import { nextPassage, WINDOW_BYTES } from "./chunking";
import { decodeJob, jobKey, pendingKey, rawKey } from "./transcripts";
import type { WatchEvent, ActionState, Progress } from "../../shared/processor";
import { resumeDeletion } from "./deletion";

const preparePassage = (input: Omit<Document, "id" | "model">) =>
  Effect.gen(function* () {
    const id = yield* hash([
      EMBEDDING_MODEL,
      EMBEDDING_POOLING,
      "chunker-v1",
      input.reference,
      input.source,
      input.text,
    ]);
    const document: Document = { id, model: EMBEDDING_MODEL, ...input };
    return { document, embeddingKey: yield* embeddingCacheKey(document.text) };
  });

type Store = typeof ObjectStore.Service;

const readPassage = (store: Store, job: Job, etag: string) =>
  store
    .read(rawKey(job.id), {
      offset: job.nextByte,
      length: Math.min(WINDOW_BYTES, job.sizeBytes - job.nextByte),
      etag,
    })
    .pipe(
      Effect.flatMap((window) =>
        window
          ? Effect.succeed(window)
          : Effect.fail(ServiceError({ operation: "R2.missingTranscript" })),
      ),
      Effect.flatMap((window) =>
        Effect.try({
          try: () => nextPassage(window.bytes, job.nextByte, job.sizeBytes),
          catch: (error) =>
            isInvalidTranscript(error)
              ? error
              : InvalidTranscript({ message: "Unable to split transcript" }),
        }),
      ),
    );

const prepareBatch = (
  store: Store,
  batch: LeasedBatch,
  initialJob: Job,
  sourceEtag: string,
  uploadedAt?: number,
) =>
  Effect.gen(function* () {
    let job: Job = {
      ...initialJob,
      etag: sourceEtag,
      uploadedAt: initialJob.uploadedAt ?? uploadedAt,
      status: "processing",
    };
    const passages: Array<Effect.Success<ReturnType<typeof preparePassage>>> = [];
    for (let index = 0; index < MAX_PASSAGES_PER_BATCH && job.nextByte < job.sizeBytes; index++) {
      yield* reportProgress({ kind: "indexing", phase: "preparing" });
      const passage = yield* readPassage(store, job, sourceEtag);
      const hasText = /\S/.test(passage.text);
      if (hasText) {
        passages.push(
          yield* preparePassage({
            text: passage.text,
            source: job.source,
            chunkIndex: job.chunkIndex,
            reference: {
              transcriptId: job.id,
              objectKey: rawKey(job.id),
              etag: sourceEtag,
              startByte: passage.startByte,
              endByte: passage.endByte,
            },
          }),
        );
      }
      job = {
        ...job,
        nextByte: passage.endByte === job.sizeBytes ? job.sizeBytes : passage.nextByte,
        chunkIndex: job.chunkIndex + Number(hasText),
        status: passage.endByte === job.sizeBytes ? "submitted" : "processing",
      };
    }
    yield* Documents.use((documents) => documents.stageMany(passages));
    if (yield* DeletionReader.use((deletions) => deletions.get(job.id)))
      return yield* Effect.fail(
        ServiceError({ operation: "Indexing.transcriptDeleted", retryable: false }),
      );
    yield* reportProgress({ kind: "indexing", phase: "embedding" });
    const values = yield* cachedEmbedMany(passages.map((passage) => passage.document.text));
    const vectors = passages.map((passage, index) => ({
      id: passage.document.id,
      values: values[index]!,
    }));
    const payload: BatchPayload = { checkpoint: job, vectors };
    yield* Outbox.use((outbox) => outbox.prepare(batch, payload));
    return payload;
  });

const executeBatch = (batch: LeasedBatch) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const outbox = yield* Outbox;
    const stored = yield* store.read(jobKey(batch.job_id));
    if (!stored)
      return yield* Effect.fail(ServiceError({ operation: "R2.missingJob", retryable: false }));
    const job = yield* decodeJob(stored);
    // R2 may have committed before the completion acknowledgement was lost.
    if (job.nextByte > batch.start_byte || job.status === "submitted") {
      if (job.status === "submitted") yield* store.remove(pendingKey(job.id));
      return yield* outbox.complete(batch);
    }
    if (job.nextByte !== batch.start_byte || job.status === "failed")
      return yield* Effect.fail(
        ServiceError({ operation: "Batch.checkpointConflict", retryable: false }),
      );
    const original = yield* store.head(rawKey(job.id));
    if (!original) return yield* Effect.fail(ServiceError({ operation: "R2.missingTranscript" }));
    if (original.size !== job.sizeBytes || (job.etag && original.etag !== job.etag))
      return yield* Effect.fail(
        ServiceError({ operation: "Batch.originalChanged", retryable: false }),
      );
    const payload = yield* batch.payload === null
      ? prepareBatch(store, batch, job, original.etag, original.uploadedAt)
      : Schema.decodeUnknownEffect(Schema.fromJsonString(BatchPayload))(batch.payload).pipe(
          Effect.mapError((cause) =>
            ServiceError({ operation: "Batch.invalidPayload", retryable: false, cause }),
          ),
        );
    if (payload.checkpoint.etag !== original.etag || payload.checkpoint.id !== job.id)
      return yield* Effect.fail(
        ServiceError({ operation: "Batch.originalChanged", retryable: false }),
      );
    if (
      payload.checkpoint.sizeBytes !== job.sizeBytes ||
      payload.checkpoint.nextByte <= job.nextByte ||
      payload.checkpoint.nextByte > job.sizeBytes ||
      payload.checkpoint.chunkIndex !== job.chunkIndex + payload.vectors.length
    )
      return yield* Effect.fail(
        ServiceError({ operation: "Batch.invalidPayload", retryable: false }),
      );
    let mutationId = batch.mutation_id || job.lastVectorMutationId;
    if (!batch.mutation_id && payload.vectors.length) {
      yield* reportProgress({ kind: "indexing", phase: "submitting_vectors" });
      mutationId = yield* Vectors.use((vectors) => vectors.upsert(payload.vectors));
      yield* outbox.receipt(batch, mutationId);
    }
    yield* reportProgress({ kind: "indexing", phase: "checkpointing" });
    const etag = yield* store.write(
      jobKey(job.id),
      {
        ...payload.checkpoint,
        lastVectorMutationId: mutationId,
        submittedAt: payload.checkpoint.status === "submitted" ? Date.now() : undefined,
      },
      stored.etag,
    );
    if (!etag) return yield* Effect.fail(ServiceError({ operation: "Batch.checkpointConflict" }));
    if (payload.checkpoint.status === "submitted") {
      emitMetric("indexing.submitted", {
        transcriptId: job.id,
        passages: payload.checkpoint.chunkIndex,
        uploadToSubmissionMs:
          payload.checkpoint.uploadedAt === undefined
            ? undefined
            : Math.max(0, Date.now() - payload.checkpoint.uploadedAt),
      });
      yield* store.remove(pendingKey(job.id));
    }
    yield* outbox.complete(batch);
  });

export const deliverBatch = (id: string) =>
  Outbox.use((outbox) =>
    outbox.claim(id).pipe(
      Effect.flatMap((batch) => {
        if (!batch) return Effect.void;
        const execute =
          batch.attempts > MAX_ATTEMPTS
            ? Effect.fail(ServiceError({ operation: "Batch.attemptsExhausted", retryable: false }))
            : executeBatch(batch);
        return execute.pipe(
          Effect.catchTag("InvalidTranscript", (cause) =>
            Effect.fail(
              ServiceError({ operation: "Batch.invalidTranscript", retryable: false, cause }),
            ),
          ),
          Effect.catchTag("ServiceError", (error) =>
            outbox.fail(batch, error).pipe(
              Effect.tap(() =>
                Effect.logError("Indexing batch failed", {
                  batchId: batch.id,
                  ...serviceErrorDetails(error),
                  attempt: batch.attempts,
                }),
              ),
            ),
          ),
        );
      }),
    ),
  );

export const processTranscript = (id: string) =>
  DeletionReader.use((deletions) => deletions.get(id)).pipe(
    Effect.flatMap((deleted) =>
      deleted
        ? ObjectStore.use((store) => store.remove(pendingKey(id)))
        : processActiveTranscript(id),
    ),
  );

const processActiveTranscript = (id: string) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const stored = yield* store.read(jobKey(id));
    if (!stored) return yield* Effect.fail(ServiceError({ operation: "R2.missingJob" }));
    const job = yield* decodeJob(stored);
    if (job.status === "failed") return yield* store.remove(pendingKey(id));
    const outbox = yield* Outbox;
    const previous = yield* outbox.forJob(id);
    // R2 may have advanced before the DO completion write failed. Reconcile that
    // batch before starting another one or retiring this transcript's alarm.
    if (previous && previous.state !== "complete") return yield* deliverBatch(previous.id);
    if (job.status === "submitted") return yield* store.remove(pendingKey(id));
    const original = yield* store.head(rawKey(id));
    if (!original) {
      if (Date.now() > job.uploadExpiresAt + 60 * 60_000) {
        const etag = yield* store.write(
          jobKey(id),
          {
            ...job,
            status: "failed",
            error: "Upload did not arrive before the upload deadline",
          },
          stored.etag,
        );
        if (etag) yield* store.remove(pendingKey(id));
      }
      return;
    }
    const batch = yield* outbox.create(id, job.nextByte);
    yield* deliverBatch(batch.id);
  });

// Intents are replayable. The actor consumes them durably before starting any
// indexing work, so a failed retry cannot accidentally reset itself forever.
export const applyIntent = (event: Exclude<WatchEvent, { kind: "watch" }>) =>
  Effect.gen(function* () {
    if (event.kind === "delete") {
      yield* DeletionWriter.use((deletions) => deletions.start(event.transcriptId));
      return;
    }
    const outbox = yield* Outbox;
    const batch = yield* outbox.get(event.batchId);
    if (batch && batch.job_id !== event.transcriptId)
      return yield* Effect.fail(
        ServiceError({ operation: "Processor.batchOwner", retryable: false }),
      );
    if (batch?.state === "failed") yield* outbox.retry(batch.id);
  });

const nextIndexingTime = (id: string) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const object = yield* store.read(jobKey(id));
    if (!object) return null;
    const job = yield* decodeJob(object);
    if (job.status === "failed") {
      yield* store.remove(pendingKey(id));
      return null;
    }
    const batch = yield* Outbox.use((outbox) => outbox.forJob(id));
    if (batch?.state === "failed") return null;
    if (batch?.state === "leased") return Math.max(Date.now() + 1, batch.lease_until);
    if (batch?.state === "pending") return Math.max(Date.now() + 1, batch.next_attempt_at);
    if (job.status === "submitted") {
      yield* store.remove(pendingKey(id));
      return null;
    }
    return Date.now() + (job.status === "waiting" ? 5_000 : 1);
  });

// Exactly one alarm per transcript executes this bounded step. No global scan,
// global lease, or HTTP handler performs indexing/deletion work.
export const runTranscriptStep = (id: string) =>
  Effect.gen(function* () {
    const deletions = yield* DeletionReader;
    const deletion = yield* deletions.get(id);
    if (deletion) {
      if (deletion.phase === "complete") return null;
      if (deletion.next_attempt_at > Date.now()) return deletion.next_attempt_at;
      yield* resumeDeletion(deletion);
      const updated = yield* deletions.get(id);
      return updated?.phase === "complete"
        ? null
        : Math.max(Date.now() + 1, updated?.next_attempt_at ?? 0);
    }
    yield* processTranscript(id);
    return yield* nextIndexingTime(id);
  });

export type ActionOutcome = { progress: Progress; state: ActionState };
export const inspectOutcome = (id: string, nextAt: number | null, observed: Progress) =>
  Effect.gen(function* () {
    const deletion = yield* DeletionReader.use((service) => service.get(id));
    const now = Date.now();
    if (deletion) {
      const progress: Progress = { kind: "deletion", phase: deletion.phase };
      const state: ActionState =
        deletion.phase === "complete"
          ? { status: "succeeded", completedAt: now }
          : deletion.last_error === "Admission.capacity"
            ? {
                status: "waiting",
                progress,
                reason: "capacity",
                nextAttemptAt: deletion.next_attempt_at,
              }
            : deletion.last_error
              ? {
                  status: "retrying",
                  progress,
                  error: deletion.last_error,
                  nextAttemptAt: deletion.next_attempt_at,
                }
              : {
                  status: "waiting",
                  progress,
                  reason:
                    deletion.phase === "confirming" && deletion.next_attempt_at > now
                      ? "vector_visibility"
                      : "next_step",
                  nextAttemptAt: nextAt ?? now,
                };
      return { progress, state } satisfies ActionOutcome;
    }
    const batch = yield* Outbox.use((service) => service.forJob(id));
    const object = yield* ObjectStore.use((store) => store.read(jobKey(id)));
    if (!object) return yield* Effect.fail(ServiceError({ operation: "R2.missingJob" }));
    const job = yield* decodeJob(object);
    const progress: Progress =
      observed.kind === "indexing" ? observed : { kind: "indexing", phase: "preparing" };
    const state: ActionState =
      batch?.state === "failed" || job.status === "failed"
        ? {
            status: "failed",
            progress,
            error: batch?.last_error ?? job.error ?? "Indexing.failed",
            failedAt: now,
          }
        : nextAt === null && job.status === "submitted"
          ? { status: "succeeded", completedAt: now }
          : batch?.state === "pending" && batch.last_error === "Admission.capacity"
            ? {
                status: "waiting",
                progress,
                reason: "capacity",
                nextAttemptAt: batch.next_attempt_at,
              }
            : batch?.state === "pending" && batch.last_error
              ? {
                  status: "retrying",
                  progress,
                  error: batch.last_error,
                  nextAttemptAt: batch.next_attempt_at,
                }
              : {
                  status: "waiting",
                  progress,
                  nextAttemptAt: nextAt ?? now,
                  reason:
                    batch?.state === "leased"
                      ? "lease"
                      : progress.phase === "waiting_for_upload"
                        ? "upload"
                        : "next_step",
                };
    return { progress, state } satisfies ActionOutcome;
  });
