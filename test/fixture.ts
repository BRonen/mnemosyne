import type { WatchEvent } from "../src/shared/processor";
import { UploadCreatedResponse } from "../src/shared/api-schemas";
import { createHash } from "node:crypto";
import {
  Outbox,
  BatchReader,
  MAX_ATTEMPTS,
  BATCH_LEASE_MS,
  retryDelay,
  Batch,
  DeletionReader,
  DeletionWriter,
  PassageOwners,
  initialDeletion,
  type Deletion,
} from "../src/server/query-engine/state";
import { SearchCache } from "../src/server/query-engine/search";
import {
  hash,
  EmbeddingValues,
  DIMENSIONS,
  type Document,
  HttpError,
  isHttpError,
  ServiceError,
} from "../src/server/query-engine/model";
import { Effect, Layer, Schema } from "effect";
import { expect, vi } from "vitest";
import { createApi } from "../src/server/api";
import { AnswerGenerator } from "../src/server/query-engine/answers";
import {
  Originals,
  ObjectStore,
  Documents,
  Embeddings,
  Vectors,
  KeywordIndex,
  keywordExpression,
} from "../src/server/query-engine/services";
import { runTranscriptStep, applyIntent } from "../src/server/query-engine/processor";
import {
  progressLayer,
  TranscriptScheduler,
  ProcessorStatusReader,
} from "../src/server/query-engine/coordination";
import { TranscriptWriter } from "../src/server/query-engine/transcripts";

export const token = "test-token";
export const embedding = (value = 0.1) =>
  Schema.decodeUnknownSync(EmbeddingValues)(Array(DIMENSIONS).fill(value));
export const fixture = () => {
  const objects = new Map<string, { bytes: Uint8Array; etag: string }>();
  const stored = new Map<string, Document>();
  const indexed = new Map<string, number[]>();
  const keywords = new Map<string, string>();
  const deletions = new Map<string, Deletion>();
  const owners = new Map<string, { transcriptId: string; embeddingKey: string }>();
  let version = 0;
  const putRaw = (key: string, bytes: Uint8Array) => {
    const etag = `version-${++version}`;
    objects.set(key, { bytes, etag });
    return etag;
  };
  const putJson = (key: string, value: unknown) =>
    putRaw(key, new TextEncoder().encode(JSON.stringify(value)));
  const json = (key: string) => JSON.parse(new TextDecoder().decode(objects.get(key)!.bytes));
  const embed = vi.fn<typeof Embeddings.Service.embed>((text) =>
    Effect.succeed(embedding(text.length)),
  );
  const put = vi.fn((document: Document): Effect.Effect<void, ServiceError> =>
    Effect.sync(() => {
      stored.set(document.id, document);
      putJson(`chunks/${document.id}.json`, document);
    }),
  );
  const get = vi.fn((id: string) => Effect.succeed(stored.get(id) ?? null));
  const upsert = vi.fn<typeof Vectors.Service.upsert>((vectors) =>
    Effect.sync(() => {
      for (const { id, values } of vectors) {
        expect(stored.has(id)).toBe(true);
        indexed.set(id, [...values]);
      }
      return "mutation-1";
    }),
  );
  const query = vi.fn<typeof Vectors.Service.query>((_values, topK) =>
    Effect.succeed(
      [...indexed.keys()].slice(0, topK).map((id, index) => ({ id, score: 0.9 - index * 0.1 })),
    ),
  );
  const removeVectors = vi.fn<typeof Vectors.Service.remove>((ids) =>
    Effect.sync(() => {
      ids.forEach((id) => indexed.delete(id));
      return "delete-mutation";
    }),
  );
  const existingVectors = vi.fn<typeof Vectors.Service.existing>((ids) =>
    Effect.sync(() => ids.filter((id) => indexed.has(id))),
  );
  const keywordUpsert = vi.fn<typeof KeywordIndex.Service.upsert>((id, text) =>
    Effect.sync(() => {
      expect(stored.has(id)).toBe(true);
      const owner = owners.get(id);
      if (owner && deletions.has(owner.transcriptId)) return;
      keywords.set(id, text);
    }),
  );
  // Ranking correctness is exercised against actual PostgreSQL/TIN in integration tests.
  const keywordQuery = vi.fn<typeof KeywordIndex.Service.query>((text, limit) =>
    Effect.sync(() => {
      const terms =
        keywordExpression(text)
          .match(/"([^" ]+)"/g)
          ?.map((term) => term.slice(1, -1)) ?? [];
      return [...keywords]
        .filter(([, passage]) => terms.some((term) => passage.toLowerCase().includes(term)))
        .slice(0, limit)
        .map(([id], index) => ({ id, score: -1 / (index + 1) }));
    }),
  );
  const generate = vi.fn<typeof AnswerGenerator.Service.generate>(() =>
    Effect.succeed({ answer: "SQLite avoids another server. [1]", citations: [1] }),
  );
  const openOriginal = vi.fn<typeof Originals.Service.open>((reference) =>
    Effect.suspend(() => {
      const object = objects.get(reference.objectKey);
      if (!object)
        return Effect.fail(
          HttpError({ status: 404, message: "Original transcript no longer exists" }),
        );
      if (object.etag !== reference.etag)
        return Effect.fail(
          HttpError({ status: 409, message: "Original transcript changed since indexing" }),
        );
      return Effect.succeed({
        body: new ReadableStream<Uint8Array>({
          start: (controller) => {
            controller.enqueue(object.bytes);
            controller.close();
          },
        }),
        size: object.bytes.length,
        httpEtag: `"${object.etag}"`,
      });
    }),
  );
  const store: typeof ObjectStore.Service = {
    read: (key, range) =>
      Effect.suspend(() => {
        const object = objects.get(key);
        if (!object) return Effect.succeed(null);
        if (range && object.etag !== range.etag)
          return Effect.fail(ServiceError({ operation: "R2.read" }));
        return Effect.succeed({
          bytes: range
            ? object.bytes.slice(range.offset, range.offset + range.length)
            : object.bytes,
          etag: object.etag,
          size: object.bytes.length,
        });
      }),
    head: (key) =>
      Effect.sync(() => {
        const object = objects.get(key);
        return object ? { etag: object.etag, size: object.bytes.length } : null;
      }),
    write: (key, value, condition) =>
      Effect.sync(() => {
        const old = objects.get(key);
        if (condition === null && old) return null;
        if (typeof condition === "string" && old?.etag !== condition) return null;
        return putJson(key, value);
      }),
    remove: (key) =>
      Effect.sync(() => {
        objects.delete(key);
        if (key.startsWith("chunks/")) stored.delete(key.slice(7, -5));
      }),
    list: (prefix, cursor, limit = 1) =>
      Effect.sync(() => {
        const remaining = [...objects.keys()]
          .filter((key) => key.startsWith(prefix) && (!cursor || key > cursor))
          .sort();
        return {
          keys: remaining.slice(0, limit),
          cursor: remaining.length > limit ? remaining[limit - 1] : undefined,
        };
      }),
  };
  // The test double buffers small fixtures; the real adapter uses FixedLengthStream.
  const writeTranscript = vi.fn<typeof TranscriptWriter.Service.put>(
    (key, body, sizeBytes, sha256) =>
      Effect.tryPromise({
        try: async () => {
          if (objects.has(key))
            throw HttpError({ status: 409, message: "Transcript already uploaded" });
          const bytes = new Uint8Array(await new Response(body).arrayBuffer());
          if (bytes.length !== sizeBytes)
            throw HttpError({ status: 400, message: "Body length does not match sizeBytes" });
          if (objects.has(key))
            throw HttpError({ status: 409, message: "Transcript already uploaded" });
          if (sha256 && createHash("sha256").update(bytes).digest("hex") !== sha256)
            throw HttpError({ status: 400, message: "Hash mismatch" });
          return putRaw(key, bytes);
        },
        catch: (error) => (isHttpError(error) ? error : ServiceError({ operation: "R2.upload" })),
      }),
  );
  const batches = new Map<string, Batch>();
  const batchFor = (id: string) =>
    [...batches.values()]
      .filter((b) => b.job_id === id)
      .sort((a, b) => b.start_byte - a.start_byte)[0] ?? null;
  const update = (batch: Batch, patch: Partial<Batch>) =>
    Effect.sync(() => {
      const current = batches.get(batch.id)!;
      if (current.state !== "leased" || current.lease_token !== batch.lease_token)
        throw new Error("lost lease");
      batches.set(batch.id, Schema.decodeUnknownSync(Batch)({ ...current, ...patch }));
    });
  const outbox: typeof Outbox.Service = {
    create: (jobId, startByte) =>
      hash(["batch-v1", jobId, startByte]).pipe(
        Effect.map((id) => {
          if (!batches.has(id))
            batches.set(id, {
              id,
              job_id: jobId,
              start_byte: startByte,
              state: "pending",
              payload: null,
              attempts: 0,
              next_attempt_at: 0,
              lease_token: null,
              lease_until: 0,
              mutation_id: null,
              last_error: null,
              created_at: Date.now(),
              updated_at: Date.now(),
            });
          return batches.get(id)!;
        }),
      ),
    get: (id) => Effect.sync(() => batches.get(id) ?? null),
    forJob: (id) => Effect.sync(() => batchFor(id)),
    claim: (id) =>
      Effect.sync(() => {
        const b = batches.get(id)!;
        if (deletions.has(b.job_id)) return null;
        if (!(
          (b.state === "pending" && b.next_attempt_at <= Date.now()) ||
          (b.state === "leased" && b.lease_until <= Date.now())
        ))
          return null;
        const claimed: Batch = {
          ...b,
          state: "leased",
          attempts: b.attempts + 1,
          lease_token: crypto.randomUUID(),
          lease_until: Date.now() + BATCH_LEASE_MS,
        };
        batches.set(id, claimed);
        return claimed;
      }),
    prepare: (batch, payload) => update(batch, { payload: JSON.stringify(payload) }),
    receipt: (batch, mutationId) => update(batch, { mutation_id: mutationId }),
    complete: (batch) =>
      update(batch, {
        state: "complete",
        payload: null,
        lease_token: null,
        lease_until: 0,
        last_error: null,
      }),
    fail: (batch, error) =>
      update(batch, {
        state:
          error.retryAt !== undefined
            ? "pending"
            : !error.retryable || batch.attempts >= MAX_ATTEMPTS
              ? "failed"
              : "pending",
        attempts: error.retryAt !== undefined ? Math.max(0, batch.attempts - 1) : batch.attempts,
        last_error: error.operation,
        next_attempt_at: error.retryAt ?? Date.now() + retryDelay(batch.attempts),
        lease_token: null,
        lease_until: 0,
      }),
    retry: (id) =>
      Effect.sync(() => {
        const b = batches.get(id);
        if (!b || b.state !== "failed" || deletions.has(b.job_id)) return false;
        batches.set(id, {
          ...b,
          state: "pending",
          attempts: 0,
          next_attempt_at: 0,
          last_error: null,
        });
        return true;
      }),
  };
  const retryPending = () => {
    for (const [id, b] of batches)
      if (b.state === "pending") batches.set(id, { ...b, next_attempt_at: 0 });
  };
  const deletionService: typeof DeletionReader.Service &
    typeof DeletionWriter.Service &
    typeof PassageOwners.Service = {
    get: (id) => Effect.sync(() => deletions.get(id) ?? null),
    start: (id) =>
      Effect.sync(() => {
        if (!deletions.has(id)) deletions.set(id, initialDeletion(id));
        return deletions.get(id)!;
      }),
    save: (previous, next) =>
      Effect.suspend(() => {
        if (deletions.get(previous.transcript_id)?.revision !== previous.revision)
          return Effect.fail(ServiceError({ operation: "DO.deletionSave" }));
        deletions.set(previous.transcript_id, {
          ...next,
          revision: previous.revision + 1,
          updated_at: Date.now(),
        });
        return Effect.void;
      }),
    register: (id, transcriptId, embeddingKey) =>
      Effect.sync(() => {
        if (!owners.has(id)) owners.set(id, { transcriptId, embeddingKey });
      }),
    page: (id, cursor) =>
      Effect.sync(() =>
        [...owners.entries()]
          .filter(([key, owner]) => owner.transcriptId === id && key > (cursor ?? ""))
          .sort(([a], [b]) => a.localeCompare(b))
          .slice(0, 20)
          .map(([id, owner]) => ({ id, embeddingKey: owner.embeddingKey })),
      ),
    embeddingsBlocked: (keys) =>
      Effect.succeed(
        keys.filter((key) =>
          [...owners.values()].some(
            (owner) => owner.embeddingKey === key && deletions.has(owner.transcriptId),
          ),
        ),
      ),
    embeddingBlocked: (key) =>
      Effect.sync(() =>
        [...owners.values()].some(
          (owner) => owner.embeddingKey === key && deletions.has(owner.transcriptId),
        ),
      ),
    removeKeywords: (ids) =>
      Effect.sync(() => {
        ids.forEach((id) => keywords.delete(id));
      }),
    finish: (id) =>
      Effect.sync(() => {
        for (const [key, batch] of batches) if (batch.job_id === id) batches.delete(key);
      }),
  };
  const watches = new Map<string, WatchEvent>();
  const watch = vi.fn<typeof TranscriptScheduler.Service.watch>((event) =>
    Effect.sync(() => {
      if (event.kind === "delete" && !deletions.has(event.transcriptId))
        deletions.set(event.transcriptId, initialDeletion(event.transcriptId));
      const previous = watches.get(event.transcriptId);
      watches.set(
        event.transcriptId,
        previous?.kind === "delete" || (event.kind === "watch" && previous?.kind === "retry")
          ? previous
          : event,
      );
    }),
  );
  const layer = Layer.mergeAll(
    progressLayer(),
    Layer.succeed(ProcessorStatusReader, {
      get: () => Effect.succeed({ status: "idle", nextAttemptAt: null, actions: [] }),
    }),
    Layer.succeed(TranscriptScheduler, { watch }),
    Layer.succeed(DeletionReader, deletionService),
    Layer.succeed(DeletionWriter, deletionService),
    Layer.succeed(PassageOwners, deletionService),
    Layer.succeed(Outbox, outbox),
    Layer.succeed(BatchReader, {
      ...outbox,
      failed: (cursor = "") =>
        Effect.sync(() =>
          [...batches.values()]
            .filter((batch) => batch.state === "failed" && batch.id > cursor)
            .sort((a, b) => a.id.localeCompare(b.id))
            .slice(0, 21),
        ).pipe(
          Effect.map((rows) => ({
            batches: rows.slice(0, 20),
            cursor: rows.length > 20 ? rows[19]!.id : null,
          })),
        ),
    }),
    Layer.succeed(SearchCache, {
      lookup: () => Effect.succeed({ key: null, value: null }),
      put: () => Effect.void,
    }),
    Layer.succeed(AnswerGenerator, { generate }),
    Layer.succeed(Originals, { open: openOriginal }),
    Layer.succeed(Embeddings, { embed, embedMany: (texts) => Effect.forEach(texts, embed) }),
    Layer.succeed(KeywordIndex, { upsert: keywordUpsert, query: keywordQuery }),
    Layer.succeed(Documents, {
      put,
      get,
      getMany: (ids, limit) =>
        Effect.forEach(ids, get).pipe(
          Effect.map((rows) =>
            rows
              .filter((row) => row !== null)
              .filter((row) => !row.reference || !deletions.has(row.reference.transcriptId))
              .slice(0, limit),
          ),
        ),
      stageMany: (passages) =>
        Effect.forEach(
          passages,
          ({ document, embeddingKey }) =>
            Effect.gen(function* () {
              if (document.reference)
                yield* deletionService.register(
                  document.id,
                  document.reference.transcriptId,
                  embeddingKey,
                );
              yield* put(document);
              yield* keywordUpsert(document.id, document.text);
            }),
          { discard: true },
        ),
    }),
    Layer.succeed(Vectors, { upsert, query, remove: removeVectors, existing: existingVectors }),
    Layer.succeed(ObjectStore, store),
    Layer.succeed(TranscriptWriter, { put: writeTranscript }),
  );
  const api = createApi<{ API_TOKEN?: string }>((program, _env, signal) =>
    Effect.runPromise(program.pipe(Effect.provide(layer)), { signal }),
  );
  const execute = <A, E, R = never>(
    program: Effect.Effect<A, E, Layer.Success<typeof layer>>,
    overrides?: Layer.Layer<R>,
  ) =>
    Effect.runPromise(
      program.pipe(Effect.provide(overrides ? Layer.merge(layer, overrides) : layer)),
    );
  const run = (request: Request, secret: string | undefined = token) =>
    api.fetch(request, { API_TOKEN: secret });
  const request = (path: string, init: RequestInit = {}) => {
    const headers = new Headers({ Authorization: `Bearer ${token}` });
    new Headers(init.headers).forEach((value, key) => headers.set(key, value));
    return run(new Request(`https://example.com${path}`, { ...init, headers }));
  };
  const send = (path: string, body: unknown, auth = `Bearer ${token}`) =>
    request(path, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: auth },
      body: JSON.stringify(body),
    });
  const running = new Set<string>();
  const poll = async () => {
    await Promise.all(
      [...watches].map(async ([id, event]) => {
        if (running.has(id)) return;
        running.add(id);
        try {
          if (event.kind !== "watch") {
            await Effect.runPromise(applyIntent(event).pipe(Effect.provide(layer)));
            if (watches.get(id) === event) watches.set(id, { kind: "watch", transcriptId: id });
          }
          await Effect.runPromise(runTranscriptStep(id).pipe(Effect.provide(layer)));
        } finally {
          running.delete(id);
        }
      }),
    );
  };
  const createUpload = async (bytes: string | Uint8Array, source = "conversation-1") => {
    const response = await send("/uploads", {
      source,
      sizeBytes: typeof bytes === "string" ? Buffer.byteLength(bytes) : bytes.length,
      sha256: createHash("sha256").update(bytes).digest("hex"),
    });
    expect(response.status).toBe(201);
    return Schema.decodeUnknownSync(UploadCreatedResponse)(await response.json());
  };
  const upload = async (text: string, source = "conversation-1") => {
    const bytes = new TextEncoder().encode(text);
    const body = await createUpload(bytes, source);
    if (body.alreadyUploaded)
      return {
        id: body.transcriptId,
        key: body.objectKey,
        bytes,
        etag: objects.get(body.objectKey)!.etag,
      };
    const uploaded = await request(body.uploadPath, {
      method: "PUT",
      headers: {
        "Content-Type": "text/plain; charset=utf-8",
        "Content-Length": String(bytes.length),
      },
      body: bytes,
    });
    expect(uploaded.status).toBe(201);
    const { etag } = (await uploaded.json()) as { etag: string };
    return { id: body.transcriptId, key: body.objectKey, bytes, etag };
  };
  return {
    execute,
    request,
    createUpload,
    watch,
    watches,
    deletions,
    owners,
    deletionService,
    removeVectors,
    existingVectors,
    batches,
    batchFor,
    outbox,
    retryPending,
    objects,
    stored,
    indexed,
    keywords,
    keywordUpsert,
    keywordQuery,
    embed,
    put,
    get,
    upsert,
    query,
    generate,
    openOriginal,
    writeTranscript,
    send,
    run,
    poll,
    upload,
    layer,
    store,
    putRaw,
    putJson,
    json,
  };
};
