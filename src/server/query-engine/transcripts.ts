import { PassageOwners, BatchReader, batchSummary, DeletionReader, deletionSummary } from "./state";
import { createHash } from "node:crypto";
import { Context, Effect, Layer, Schema } from "effect";
import {
  HttpError,
  isHttpError,
  ServiceError,
  Job,
  MAX_TRANSCRIPT_BYTES,
  type UploadInput,
} from "./model";
import {
  ObjectStore,
  type StoredObject,
  Documents,
  KeywordIndex,
  embeddingCacheKey,
} from "./services";
import { TranscriptScheduler, ProcessorStatusReader } from "./coordination";
import type { IndexingHealthResponse } from "../../shared/api-schemas";

export const TranscriptWriter = Context.Service<{
  readonly put: (
    key: string,
    body: ReadableStream<Uint8Array>,
    sizeBytes: number,
    sha256?: string,
  ) => Effect.Effect<string, HttpError | ServiceError>;
}>("conversation-search/TranscriptWriter");

export const transcriptWriterLayer = (bucket: Pick<R2Bucket, "put">) =>
  Layer.succeed(TranscriptWriter, {
    put: (key, body, sizeBytes, sha256) =>
      Effect.tryPromise({
        try: async () => {
          // A fixed-length stream supplies R2 with a known length even for chunked
          // requests, and rejects too many/few bytes without buffering the file.
          const stream = new FixedLengthStream(sizeBytes);
          const controller = new AbortController();
          let bodyFailed = false;
          let received = 0;
          const digest = createHash("sha256");
          let lastByte: Uint8Array | undefined;
          const checked = body.pipeThrough(
            new TransformStream<Uint8Array, Uint8Array>({
              transform: (chunk, output) => {
                received += chunk.byteLength;
                if (received > sizeBytes) {
                  bodyFailed = true;
                  throw HttpError({ status: 400, message: "Body exceeds declared sizeBytes" });
                }
                digest.update(chunk);
                // Withhold one byte until the hash is checked, so even a fixed-
                // length consumer cannot commit unverified bytes to R2.
                if (chunk.byteLength) {
                  if (lastByte) output.enqueue(lastByte);
                  if (chunk.byteLength > 1) output.enqueue(chunk.subarray(0, -1));
                  lastByte = chunk.slice(-1);
                }
              },
              flush: (output) => {
                if (received !== sizeBytes) {
                  bodyFailed = true;
                  throw HttpError({
                    status: 400,
                    message: "Body is shorter than declared sizeBytes",
                  });
                }
                if (sha256 && digest.digest("hex") !== sha256) {
                  bodyFailed = true;
                  throw HttpError({
                    status: 400,
                    message: "File hash does not match declared sha256",
                  });
                }
                if (lastByte) output.enqueue(lastByte);
              },
            }),
          );
          const transfer = checked
            .pipeTo(stream.writable, { signal: controller.signal })
            .catch(() => {
              if (!controller.signal.aborted) bodyFailed = true;
            });
          try {
            const object = await bucket.put(key, stream.readable, {
              httpMetadata: { contentType: "text/plain; charset=utf-8" },
              onlyIf: { etagDoesNotMatch: "*" },
            });
            if (!object)
              throw HttpError({
                status: 409,
                message: "Transcript already uploaded; originals cannot be overwritten",
              });
            await transfer;
            if (bodyFailed)
              throw HttpError({
                status: 400,
                message: "Upload interrupted or body does not match sizeBytes and sha256",
              });
            return object.etag;
          } catch (error) {
            // A rejected/conditional PUT may stop consuming the body. Cancel and
            // await the pipe so it cannot hang or leave a rejected promise behind.
            controller.abort();
            await transfer;
            if (bodyFailed)
              throw HttpError({
                status: 400,
                message: "Upload interrupted or body does not match sizeBytes and sha256",
              });
            throw error;
          }
        },
        catch: (error) =>
          isHttpError(error) ? error : ServiceError({ operation: "R2.upload", cause: error }),
      }),
  });

export const rawKey = (id: string) => `transcripts/${id}.txt`;
export const jobKey = (id: string) => `jobs/${id}.json`;
export const pendingKey = (id: string) => `pending/${id}`;
export const UPLOAD_TTL_SECONDS = 900;

export const decodeJob = (object: StoredObject) =>
  Effect.try({
    try: () => Schema.decodeUnknownSync(Job)(JSON.parse(new TextDecoder().decode(object.bytes))),
    catch: (cause) => ServiceError({ operation: "R2.invalidJob", cause }),
  });

export const createUpload = Effect.fn("createUpload")((input: UploadInput) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const id = input.sha256;
    if (yield* DeletionReader.use((deletions) => deletions.get(id)))
      return yield* Effect.fail(
        HttpError({
          status: 409,
          message: "This file was removed from search; identical uploads share its deletion status",
        }),
      );
    const fresh: Job = {
      id,
      ...input,
      uploadExpiresAt: Date.now() + UPLOAD_TTL_SECONDS * 1000,
      status: "waiting",
      nextByte: 0,
      chunkIndex: 0,
      ownershipTracked: true,
    };
    yield* store.write(jobKey(id), fresh, null);
    const stored = yield* store.read(jobKey(id));
    if (!stored) return yield* Effect.fail(ServiceError({ operation: "R2.missingJob" }));
    let job = yield* decodeJob(stored);
    if (job.sizeBytes !== input.sizeBytes)
      return yield* Effect.fail(
        HttpError({ status: 409, message: "File hash already reserved with a different size" }),
      );
    const original = yield* store.head(rawKey(id));
    if (
      !original &&
      (job.status === "waiting" ||
        job.error === "Upload did not arrive before the upload deadline") &&
      job.uploadExpiresAt <= Date.now()
    ) {
      const renewed: Job = {
        ...job,
        status: "waiting",
        error: undefined,
        uploadExpiresAt: fresh.uploadExpiresAt,
      };
      if (yield* store.write(jobKey(id), renewed, stored.etag)) job = renewed;
    }
    return {
      transcriptId: id,
      objectKey: rawKey(id),
      method: "PUT" as const,
      uploadPath: `/uploads/${id}/content`,
      expiresAt: job.uploadExpiresAt,
      status: job.status,
      alreadyUploaded: original !== null,
    };
  }),
);

export const receiveUpload = (id: string, request: Request) =>
  Effect.gen(function* () {
    if (yield* DeletionReader.use((deletions) => deletions.get(id)))
      return yield* Effect.fail(
        HttpError({ status: 409, message: "Transcript removed from search" }),
      );
    return yield* ObjectStore.use((store) => store.read(jobKey(id)));
  }).pipe(
    Effect.flatMap((object) =>
      object
        ? Effect.succeed(object)
        : Effect.fail(HttpError({ status: 404, message: "Upload not found" })),
    ),
    Effect.flatMap(decodeJob),
    Effect.flatMap((job) => {
      if (job.status !== "waiting")
        return Effect.fail(
          HttpError({ status: 409, message: "Upload is no longer waiting for content" }),
        );
      if (Date.now() >= job.uploadExpiresAt)
        return Effect.fail(
          HttpError({ status: 410, message: "Upload window expired; create another upload" }),
        );
      if (
        !Number.isSafeInteger(job.sizeBytes) ||
        job.sizeBytes < 1 ||
        job.sizeBytes > MAX_TRANSCRIPT_BYTES
      )
        return Effect.fail(
          HttpError({ status: 413, message: "Transcript must be between 1 byte and 64 MiB" }),
        );
      const contentType = request.headers.get("Content-Type")?.split(";")[0]?.trim().toLowerCase();
      if (contentType !== "text/plain")
        return Effect.fail(
          HttpError({ status: 415, message: "Expected text/plain UTF-8 transcript" }),
        );
      const encoding = request.headers.get("Content-Encoding");
      if (encoding && encoding.toLowerCase() !== "identity")
        return Effect.fail(
          HttpError({ status: 415, message: "Compressed uploads are not supported" }),
        );
      const length = request.headers.get("Content-Length");
      if (length !== null && (!/^\d+$/.test(length) || Number(length) !== job.sizeBytes))
        return Effect.fail(
          HttpError({ status: 400, message: "Content-Length does not match declared sizeBytes" }),
        );
      const body = request.body;
      if (!body)
        return Effect.fail(HttpError({ status: 400, message: "Expected transcript body" }));
      // Persist the watch before consuming the upload stream. If R2 commits and
      // this request dies before notification, the actor's alarm still finds it.
      return TranscriptScheduler.use((scheduler) =>
        scheduler.watch({ kind: "watch", transcriptId: id }),
      ).pipe(
        Effect.flatMap(() =>
          TranscriptWriter.use((writer) => writer.put(rawKey(id), body, job.sizeBytes, job.sha256)),
        ),
        Effect.tap(() =>
          TranscriptScheduler.use((scheduler) =>
            scheduler.watch({ kind: "watch", transcriptId: id }),
          ).pipe(
            Effect.catchTag("ServiceError", () =>
              Effect.logWarning("Upload stored; durable watch will resume indexing", {
                transcriptId: id,
              }),
            ),
          ),
        ),
        Effect.map((etag) => ({
          transcriptId: id,
          objectKey: rawKey(id),
          etag,
          status: "uploaded" as const,
        })),
      );
    }),
  );

export const uploadStatus = Effect.fn("uploadStatus")((id: string) =>
  Effect.gen(function* () {
    const object = yield* ObjectStore.use((store) => store.read(jobKey(id)));
    if (!object)
      return yield* Effect.fail(HttpError({ status: 404, message: "Transcript not found" }));
    const job = yield* decodeJob(object);
    const { batch, deletion, processor } = yield* Effect.all(
      {
        batch: BatchReader.use((reader) => reader.forJob(id)),
        deletion: DeletionReader.use((reader) => reader.get(id)),
        processor: ProcessorStatusReader.use((reader) => reader.get(id)),
      },
      { concurrency: 3 },
    );
    return {
      transcriptId: job.id,
      source: job.source,
      status: batch?.state === "failed" ? "failed" : job.status,
      indexingBatch: batch ? batchSummary(batch) : undefined,
      indexedPassages: job.chunkIndex,
      lastVectorMutationId: job.lastVectorMutationId,
      nextByte: job.nextByte,
      sizeBytes: job.sizeBytes,
      uploadedAt: job.uploadedAt,
      submittedAt: job.submittedAt,
      uploadToSubmissionMs:
        job.uploadedAt !== undefined && job.submittedAt !== undefined
          ? Math.max(0, job.submittedAt - job.uploadedAt)
          : undefined,
      error: batch?.state === "failed" ? batch.last_error : job.error,
      deletion: deletion ? deletionSummary(deletion) : undefined,
      processor,
    };
  }),
);

export const getBatch = (id: string) =>
  BatchReader.use((outbox) => outbox.get(id)).pipe(
    Effect.flatMap((batch) =>
      batch
        ? Effect.succeed(batchSummary(batch))
        : Effect.fail(HttpError({ status: 404, message: "Batch not found" })),
    ),
  );
export const failedBatches = (cursor?: string) =>
  BatchReader.use((reader) => reader.failed(cursor)).pipe(
    Effect.map((page) => ({ batches: page.batches.map(batchSummary), cursor: page.cursor })),
  );
export const retryBatch = (id: string) =>
  Effect.gen(function* () {
    const batch = yield* BatchReader.use((outbox) => outbox.get(id));
    if (!batch) return yield* Effect.fail(HttpError({ status: 404, message: "Batch not found" }));
    if (
      batch.state !== "failed" ||
      (yield* DeletionReader.use((deletions) => deletions.get(batch.job_id)))
    )
      return yield* Effect.fail(
        HttpError({
          status: 409,
          message: "Only failed batches on active transcripts can be retried",
        }),
      );
    yield* TranscriptScheduler.use((scheduler) =>
      scheduler.watch({ kind: "retry", transcriptId: batch.job_id, batchId: id }),
    );
    return { id, status: "pending" as const };
  });

export const KeywordBackfillInput = Schema.Struct({
  cursor: Schema.optionalKey(Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(4096))),
});

// Backfill pre-existing R2 passage objects without changing their IDs, originals,
// byte references, or embeddings. Replaying any page is safe.
export const backfillKeywords = (input: typeof KeywordBackfillInput.Type) =>
  ObjectStore.use((store) => store.list("chunks/", input.cursor, 20)).pipe(
    Effect.flatMap((page) =>
      Effect.forEach(
        page.keys,
        (key) => {
          const id = /^chunks\/([a-f0-9]{64})\.json$/.exec(key)?.[1];
          if (!id) return Effect.succeed(0);
          return Documents.use((documents) => documents.get(id)).pipe(
            Effect.flatMap((document) =>
              document
                ? Effect.gen(function* () {
                    if (document.reference) {
                      const deletions = yield* DeletionReader;
                      const owners = yield* PassageOwners;
                      yield* owners.register(
                        id,
                        document.reference.transcriptId,
                        yield* embeddingCacheKey(document.text),
                      );
                      if (yield* deletions.get(document.reference.transcriptId)) return 0;
                    }
                    yield* KeywordIndex.use((keywords) => keywords.upsert(id, document.text));
                    return 1;
                  })
                : Effect.succeed(0),
            ),
          );
        },
        { concurrency: 1 },
      ).pipe(
        Effect.map((counts) => ({
          indexed: counts.reduce((sum, count) => sum + count, 0),
          cursor: page.cursor ?? null,
          complete: page.cursor === undefined,
        })),
      ),
    ),
  );

export const ResumeInput = KeywordBackfillInput;
// Explicit, bounded cutover/recovery. Completed objects immediately go idle;
// failed batches still require the existing retry endpoint.
export const resumeTranscripts = (input: typeof ResumeInput.Type) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const scheduler = yield* TranscriptScheduler;
    const page = yield* store.list("jobs/", input.cursor, 20);
    const ids = page.keys.flatMap(
      (key) => /^jobs\/([a-f0-9-]{36}|[a-f0-9]{64})\.json$/.exec(key)?.[1] ?? [],
    );
    yield* Effect.forEach(ids, (transcriptId) => scheduler.watch({ kind: "watch", transcriptId }), {
      concurrency: 4,
      discard: true,
    });
    return {
      scheduled: ids.length,
      cursor: page.cursor ?? null,
      complete: page.cursor === undefined,
    };
  });

// Explicit bounded inspection: no recurring global poller and no mutations.
// A failure to reach one actor is reported as unknown, never silently healthy.
export const indexingHealth = (cursor?: string) =>
  Effect.gen(function* () {
    const page = yield* ObjectStore.use((store) => store.list("jobs/", cursor, 20));
    const ids = page.keys.flatMap(
      (key) => /^jobs\/([a-f0-9-]{36}|[a-f0-9]{64})\.json$/.exec(key)?.[1] ?? [],
    );
    const jobs = yield* Effect.forEach(
      ids,
      (transcriptId) =>
        ProcessorStatusReader.use((reader) => reader.get(transcriptId)).pipe(
          Effect.timeout("5 seconds"),
          Effect.map((status) => ({
            transcriptId,
            health: status.health ?? null,
            failedActions: status.actions
              .filter((action) => action.state.status === "failed")
              .map((action) => action.kind),
          })),
          Effect.catchTags({
            ServiceError: () =>
              Effect.succeed({
                transcriptId,
                health: null,
                failedActions: [],
                error: "Processor.statusUnavailable",
              }),
            TimeoutError: () =>
              Effect.succeed({
                transcriptId,
                health: null,
                failedActions: [],
                error: "Processor.statusTimeout",
              }),
          }),
        ),
      { concurrency: 4 },
    );
    return {
      checked: ids.length,
      jobs,
      cursor: page.cursor ?? null,
    } satisfies typeof IndexingHealthResponse.Type;
  });
