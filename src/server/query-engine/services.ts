import { Context, Effect, Layer, Schema, Option } from "effect";
import {
  Document,
  EMBEDDING_MODEL,
  EMBEDDING_POOLING,
  ServiceError,
  EmbeddingValues,
  HttpError,
  type TranscriptReference,
  hash,
} from "./model";
import { deferredAt, type Gate } from "./admission";
import { DeletionReader } from "./state";

export const Embeddings = Context.Service<{
  readonly embedMany: (
    texts: readonly string[],
  ) => Effect.Effect<readonly EmbeddingValues[], ServiceError>;
  readonly embed: (text: string) => Effect.Effect<EmbeddingValues, ServiceError>;
}>("conversation-search/Embeddings");

export const Documents = Context.Service<{
  readonly stageMany: (
    passages: ReadonlyArray<{ document: Document; embeddingKey: string }>,
  ) => Effect.Effect<void, ServiceError>;
  // Hydrate ranked IDs in order, excluding staged and tombstoned rows before limiting.
  readonly getMany: (
    ids: readonly string[],
    limit?: number,
  ) => Effect.Effect<readonly Document[], ServiceError>;
  readonly put: (document: Document) => Effect.Effect<void, ServiceError>;
  readonly get: (id: string) => Effect.Effect<Document | null, ServiceError>;
}>("conversation-search/Documents");

export const Vectors = Context.Service<{
  readonly remove: (ids: readonly string[]) => Effect.Effect<string, ServiceError>;
  readonly existing: (ids: readonly string[]) => Effect.Effect<readonly string[], ServiceError>;
  readonly upsert: (
    vectors: ReadonlyArray<{ readonly id: string; readonly values: EmbeddingValues }>,
  ) => Effect.Effect<string, ServiceError>;
  readonly query: (
    values: EmbeddingValues,
    topK: number,
  ) => Effect.Effect<ReadonlyArray<{ readonly id: string; readonly score: number }>, ServiceError>;
}>("conversation-search/Vectors");

const cloudflareCall = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (error) => {
      const status =
        error && typeof error === "object" && "status" in error ? error.status : undefined;
      return ServiceError({
        operation: deferredAt(error) !== undefined ? "Admission.capacity" : operation,
        retryAt: deferredAt(error),
        cause: error,
        retryable: !(
          typeof status === "number" &&
          status >= 400 &&
          status < 500 &&
          ![408, 409, 425, 429].includes(status)
        ),
      });
    },
  });

type BindingOperations = {
  AI: {
    run: (
      model: typeof EMBEDDING_MODEL,
      input: AiModels[typeof EMBEDDING_MODEL]["inputs"],
      options?: { signal?: AbortSignal },
    ) => Promise<unknown>;
  };
};

export const embeddingLayer = (env: Pick<BindingOperations, "AI">, gate?: Gate) => {
  const embedMany = (texts: readonly string[]) =>
    texts.length === 0
      ? Effect.succeed([])
      : cloudflareCall("AI.embed", () => {
          const run = (signal?: AbortSignal) =>
            env.AI.run(
              EMBEDDING_MODEL,
              { text: [...texts], pooling: EMBEDDING_POOLING },
              { signal },
            );
          return gate ? gate("embedding", run) : run();
        }).pipe(
          Effect.flatMap(
            Schema.decodeUnknownEffect(
              Schema.Struct({
                data: Schema.Array(EmbeddingValues).check(
                  Schema.isMinLength(texts.length),
                  Schema.isMaxLength(texts.length),
                ),
              }),
            ),
          ),
          Effect.mapError((error) =>
            error._tag === "SchemaError"
              ? ServiceError({ operation: "AI.invalidEmbedding", retryable: false, cause: error })
              : error,
          ),
          Effect.map(({ data }) => data),
        );
  return Layer.succeed(Embeddings, {
    embedMany,
    embed: (text) => embedMany([text]).pipe(Effect.map((values) => values[0]!)),
  });
};

export type StoredObject = { bytes: Uint8Array; etag: string; size: number };
export const ObjectStore = Context.Service<{
  readonly read: (
    key: string,
    range?: { offset: number; length: number; etag: string },
  ) => Effect.Effect<StoredObject | null, ServiceError>;
  readonly head: (
    key: string,
  ) => Effect.Effect<{ etag: string; size: number; uploadedAt?: number } | null, ServiceError>;
  // null condition means create-only; a string means compare-and-swap by ETag.
  readonly write: (
    key: string,
    value: unknown,
    condition?: string | null,
  ) => Effect.Effect<string | null, ServiceError>;
  readonly remove: (key: string) => Effect.Effect<void, ServiceError>;
  readonly list: (
    prefix: string,
    cursor?: string,
    limit?: number,
  ) => Effect.Effect<{ keys: string[]; cursor?: string }, ServiceError>;
}>("conversation-search/ObjectStore");

const call = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => ServiceError({ operation, cause }) });

const hasBody = (object: R2Object): object is R2ObjectBody => "body" in object;

export const objectStoreLayer = (bucket: R2Bucket) =>
  Layer.succeed(ObjectStore, {
    read: (key, range) =>
      call("R2.read", async () => {
        const object = range
          ? await bucket.get(key, {
              range: { offset: range.offset, length: range.length },
              onlyIf: { etagMatches: range.etag },
            })
          : await bucket.get(key);
        if (!object) return null;
        if (!hasBody(object)) throw new Error("Object changed during range read");
        if (!range && object.size > 16 * 1024) throw new Error("Metadata object too large");
        return {
          bytes: new Uint8Array(await object.arrayBuffer()),
          etag: object.etag,
          size: object.size,
        };
      }),
    head: (key) =>
      call("R2.head", async () => {
        const object = await bucket.head(key);
        return object
          ? { etag: object.etag, size: object.size, uploadedAt: object.uploaded.getTime() }
          : null;
      }),
    write: (key, value, condition) =>
      call("R2.write", async () => {
        const result = await bucket.put(key, JSON.stringify(value), {
          httpMetadata: { contentType: "application/json" },
          ...(condition === undefined
            ? {}
            : {
                onlyIf: condition === null ? { etagDoesNotMatch: "*" } : { etagMatches: condition },
              }),
        });
        return result?.etag ?? null;
      }),
    remove: (key) => call("R2.delete", () => bucket.delete(key)),
    list: (prefix, cursor, limit = 1) =>
      call("R2.list", async () => {
        const result = await bucket.list({ prefix, cursor, limit });
        return {
          keys: result.objects.map((object) => object.key),
          cursor: result.truncated ? result.cursor : undefined,
        };
      }),
  });

export type Original = {
  readonly body: ReadableStream<Uint8Array>;
  readonly size: number;
  readonly httpEtag: string;
};

export const Originals = Context.Service<{
  readonly open: (
    reference: TranscriptReference,
  ) => Effect.Effect<Original, HttpError | ServiceError>;
}>("conversation-search/Originals");

export const originalsLayer = (bucket: Pick<R2Bucket, "get">) =>
  Layer.succeed(Originals, {
    open: (reference) =>
      Effect.tryPromise({
        try: () => bucket.get(reference.objectKey, { onlyIf: { etagMatches: reference.etag } }),
        catch: (cause) => ServiceError({ operation: "R2.openOriginal", cause }),
      }).pipe(
        Effect.flatMap((object) => {
          if (!object)
            return Effect.fail(
              HttpError({ status: 404, message: "Original transcript no longer exists" }),
            );
          if (!("body" in object))
            return Effect.fail(
              HttpError({ status: 409, message: "Original transcript changed since indexing" }),
            );
          // Pass the R2 stream through without buffering or decoding the transcript.
          return Effect.succeed({
            body: object.body,
            size: object.size,
            httpEtag: object.httpEtag,
          });
        }),
      ),
  });

export type KeywordMatch = { readonly id: string; readonly score: number };
export const KeywordIndex = Context.Service<{
  readonly upsert: (id: string, text: string) => Effect.Effect<void, ServiceError>;
  readonly query: (
    text: string,
    limit: number,
  ) => Effect.Effect<ReadonlyArray<KeywordMatch>, ServiceError>;
}>("conversation-search/KeywordIndex");

// Plain language, not TIN query syntax. Quote literal tokens so punctuation,
// quotes and operators cannot change the search expression or cause syntax errors.
export const keywordExpression = (query: string) =>
  [
    ...new Set(
      query
        .normalize("NFC")
        .toLowerCase()
        .match(/[\p{L}\p{N}\p{M}]+/gu) ?? [],
    ),
  ]
    .slice(0, 64)
    .map((term) => `"${term}"`)
    .join(" OR ");

export const embeddingCacheKey = (text: string) =>
  hash(["embedding-cache-v1", EMBEDDING_MODEL, EMBEDDING_POOLING, text]).pipe(
    Effect.map((id) => `cache/embeddings/${id}.json`),
  );

const EmbeddingLease = Schema.Struct({ expiresAt: Schema.Number.check(Schema.isFinite()) });
const readEmbedding = Schema.decodeUnknownOption(Schema.fromJsonString(EmbeddingValues));
const readLease = Schema.decodeUnknownOption(Schema.fromJsonString(EmbeddingLease));
const cacheTombstone = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ deleted: Schema.Literal(true) })),
);
const text = (object: StoredObject) => new TextDecoder().decode(object.bytes);
const readValues = (object: StoredObject | null) =>
  object ? Option.getOrNull(readEmbedding(text(object))) : null;

// Cache identities and CAS tombstones are unchanged. Acquire missing-key leases
// in a stable order; release all acquired leases before retrying a busy batch.
export const cachedEmbedMany = (inputs: readonly string[]) =>
  Effect.gen(function* () {
    const store = yield* ObjectStore;
    const deletions = yield* DeletionReader;
    const entries = yield* Effect.forEach([...new Set(inputs)], (input) =>
      embeddingCacheKey(input).pipe(Effect.map((key) => ({ input, key }))),
    );
    const ordered = [...entries].sort((a, b) => a.key.localeCompare(b.key));
    const attempt = (): Effect.Effect<
      readonly EmbeddingValues[],
      ServiceError,
      typeof Embeddings.Identifier
    > =>
      Effect.gen(function* () {
        const blocked = new Set(
          yield* deletions.embeddingsBlocked(ordered.map((entry) => entry.key)),
        );
        const values = new Map<string, EmbeddingValues>();
        const leases: Array<{ key: string; etag: string }> = [];
        const work = Effect.gen(function* () {
          const missing: typeof entries = [];
          for (const entry of ordered) {
            const cached = blocked.has(entry.key) ? null : readValues(yield* store.read(entry.key));
            if (cached) {
              values.set(entry.input, cached);
              continue;
            }
            if (!blocked.has(entry.key)) {
              const key = entry.key.replace("cache/embeddings/", "cache/embedding-locks/");
              const previous = yield* store.read(key);
              const lease = previous ? Option.getOrNull(readLease(text(previous))) : null;
              if (lease && lease.expiresAt > Date.now()) return null;
              const etag = yield* store.write(
                key,
                { expiresAt: Date.now() + 120_000, owner: crypto.randomUUID() },
                previous?.etag ?? null,
              );
              if (!etag) return null;
              leases.push({ key, etag });
              const cached = readValues(yield* store.read(entry.key));
              if (cached) {
                values.set(entry.input, cached);
                continue;
              }
            }
            missing.push(entry);
          }
          // Parse all provider outputs before writing any cache entry.
          if (!missing.length) return inputs.map((input) => values.get(input)!);
          const generated = yield* Embeddings.use((embeddings) =>
            embeddings.embedMany(missing.map((entry) => entry.input)),
          );
          const fenced = new Set(
            yield* deletions.embeddingsBlocked(missing.map((entry) => entry.key)),
          );
          for (let i = 0; i < missing.length; i++) {
            const entry = missing[i]!;
            const vector = generated[i]!;
            values.set(entry.input, vector);
            const previous = yield* store.read(entry.key);
            if (
              !blocked.has(entry.key) &&
              !fenced.has(entry.key) &&
              !(previous && Option.isSome(cacheTombstone(text(previous))))
            )
              yield* store.write(entry.key, vector, previous?.etag ?? null);
          }
          return inputs.map((input) => values.get(input)!);
        });
        const result = yield* work.pipe(
          Effect.ensuring(
            Effect.suspend(() =>
              Effect.forEach(
                leases,
                (lease) =>
                  store
                    .write(lease.key, { expiresAt: 0 }, lease.etag)
                    .pipe(Effect.catchTag("ServiceError", () => Effect.void)),
                { discard: true },
              ),
            ),
          ),
        );
        return result ?? (yield* Effect.sleep("100 millis").pipe(Effect.flatMap(attempt)));
      });
    return yield* attempt();
  }).pipe(
    Effect.timeout("30 seconds"),
    Effect.catchTag("TimeoutError", () =>
      Effect.fail(ServiceError({ operation: "AI.embeddingTimeout" })),
    ),
  );
export const cachedEmbed = (input: string) =>
  cachedEmbedMany([input]).pipe(Effect.map((values) => values[0]!));
