import { Context, Effect, Layer, Schema, Option } from "effect";
import {
  Document,
  EMBEDDING_MODEL,
  EMBEDDING_POOLING,
  ServiceError,
  EmbeddingResponse,
  EmbeddingValues,
  HttpError,
  type TranscriptReference,
  hash,
} from "./model";
import { DeletionReader } from "./state";

export const Embeddings = Context.Service<{
  readonly embed: (text: string) => Effect.Effect<EmbeddingValues, ServiceError>;
}>("conversation-search/Embeddings");

export const Documents = Context.Service<{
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
        operation,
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

const key = (id: string) => `chunks/${id}.json`;

type BindingOperations = {
  AI: {
    run: (
      model: typeof EMBEDDING_MODEL,
      input: AiModels[typeof EMBEDDING_MODEL]["inputs"],
    ) => Promise<unknown>;
  };
  DOCUMENTS: Pick<Env["DOCUMENTS"], "put" | "get">;
  VECTORS: Pick<Env["VECTORS"], "upsert" | "query" | "deleteByIds" | "getByIds">;
};

export const cloudflareLayer = (env: BindingOperations) =>
  Layer.mergeAll(
    Layer.succeed(Embeddings, {
      embed: (text) =>
        cloudflareCall("AI.embed", () =>
          env.AI.run(EMBEDDING_MODEL, { text: [text], pooling: EMBEDDING_POOLING }),
        ).pipe(
          Effect.flatMap(Schema.decodeUnknownEffect(EmbeddingResponse)),
          Effect.mapError((error) =>
            error._tag === "SchemaError"
              ? ServiceError({ operation: "AI.invalidEmbedding", retryable: false, cause: error })
              : error,
          ),
          Effect.map(({ data: [values] }) => values),
        ),
    }),
    Layer.succeed(Documents, {
      put: (document) =>
        cloudflareCall("R2.put", async () => {
          await env.DOCUMENTS.put(key(document.id), JSON.stringify(document), {
            httpMetadata: { contentType: "application/json" },
          });
        }),
      get: (id) =>
        cloudflareCall("R2.get", () => env.DOCUMENTS.get(key(id))).pipe(
          Effect.flatMap((object) =>
            !object
              ? Effect.succeed(null)
              : cloudflareCall("R2.read", () => object.json<unknown>()).pipe(
                  Effect.flatMap((json) =>
                    Schema.decodeUnknownEffect(Document)(json).pipe(
                      Effect.mapError((cause) =>
                        ServiceError({ operation: "R2.invalidDocument", cause }),
                      ),
                    ),
                  ),
                  Effect.flatMap((document) =>
                    document.id === id
                      ? Effect.succeed(document)
                      : Effect.fail(ServiceError({ operation: "R2.invalidDocument" })),
                  ),
                ),
          ),
        ),
    }),
    Layer.succeed(Vectors, {
      remove: (ids) =>
        cloudflareCall("Vectorize.delete", () => env.VECTORS.deleteByIds([...ids])).pipe(
          Effect.flatMap((result) =>
            Schema.decodeUnknownEffect(Schema.Struct({ mutationId: Schema.String }))(result),
          ),
          Effect.mapError((error) =>
            error._tag === "SchemaError"
              ? ServiceError({ operation: "Vectorize.invalidMutation", cause: error })
              : error,
          ),
          Effect.map((result) => result.mutationId),
        ),
      existing: (ids) =>
        cloudflareCall("Vectorize.getByIds", () => env.VECTORS.getByIds([...ids])).pipe(
          Effect.flatMap(
            Schema.decodeUnknownEffect(Schema.Array(Schema.Struct({ id: Schema.String }))),
          ),
          Effect.mapError((error) =>
            error._tag === "SchemaError"
              ? ServiceError({ operation: "Vectorize.invalidIds", cause: error })
              : error,
          ),
          Effect.map((vectors) => vectors.map((vector) => vector.id)),
        ),
      upsert: (vectors) =>
        cloudflareCall("Vectorize.upsert", () =>
          env.VECTORS.upsert(vectors.map(({ id, values }) => ({ id, values: [...values] }))),
        ).pipe(
          // Wrangler currently generates the legacy VectorizeIndex binding type.
          // Validate the actual v2 response instead of casting away that mismatch.
          Effect.flatMap((result) =>
            Schema.decodeUnknownEffect(Schema.Struct({ mutationId: Schema.String }))(result).pipe(
              Effect.mapError((cause) =>
                ServiceError({ operation: "Vectorize.invalidMutation", cause }),
              ),
            ),
          ),
          Effect.map((mutation) => mutation.mutationId),
        ),
      query: (values, topK) =>
        cloudflareCall("Vectorize.query", async () => {
          const result = await env.VECTORS.query([...values], {
            topK,
            returnValues: false,
            returnMetadata: "none",
          });
          return result.matches;
        }),
    }),
  );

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

// Plain language, not FTS query syntax. Quote literal tokens so punctuation,
// quotes and operators cannot change the MATCH expression or cause syntax errors.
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

export const UPSERT_KEYWORD = `INSERT INTO keyword_passages (id, text) VALUES (?, ?)
ON CONFLICT(id) DO UPDATE SET text = excluded.text WHERE keyword_passages.text <> excluded.text`;
export const QUERY_KEYWORD = `SELECT p.id, bm25(keyword_passages_fts) AS score
FROM keyword_passages_fts JOIN keyword_passages AS p ON p.rowid = keyword_passages_fts.rowid
WHERE keyword_passages_fts MATCH ? ORDER BY score ASC, p.id ASC LIMIT ?`;

const Matches = Schema.Array(Schema.Struct({ id: Schema.String, score: Schema.Number }));
export const keywordLayer = (db: Pick<D1Database, "prepare">) =>
  Layer.succeed(KeywordIndex, {
    upsert: (id, text) =>
      Effect.tryPromise({
        try: async () => {
          // The unique ID and FTS triggers make a single SQL statement an atomic,
          // idempotent update of both content and its keyword index.
          await db.prepare(UPSERT_KEYWORD).bind(id, text).run();
        },
        catch: (cause) => ServiceError({ operation: "D1.upsertKeyword", cause }),
      }),
    query: (text, limit) =>
      Effect.suspend(() => {
        const expression = keywordExpression(text);
        if (!expression) return Effect.succeed([]);
        return Effect.tryPromise({
          try: () => db.prepare(QUERY_KEYWORD).bind(expression, limit).all(),
          catch: (cause) => ServiceError({ operation: "D1.queryKeyword", cause }),
        }).pipe(
          Effect.flatMap((response) =>
            Schema.decodeUnknownEffect(Matches)(response.results).pipe(
              Effect.mapError((cause) =>
                ServiceError({ operation: "D1.invalidKeywordResults", cause }),
              ),
            ),
          ),
        );
      }),
  });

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

// The cache identity is shared by passage and query embeddings, not their source IDs.
export const cachedEmbed = (input: string) =>
  embeddingCacheKey(input).pipe(
    Effect.flatMap((key) =>
      ObjectStore.use((store) => {
        const lockKey = key.replace("cache/embeddings/", "cache/embedding-locks/");
        const blocked = () => DeletionReader.use((deletions) => deletions.embeddingBlocked(key));
        const lookup = () =>
          blocked().pipe(
            Effect.flatMap((isBlocked) =>
              isBlocked ? Effect.succeed(null) : store.read(key).pipe(Effect.map(readValues)),
            ),
          );
        const attempt = (): Effect.Effect<
          EmbeddingValues,
          ServiceError,
          typeof Embeddings.Identifier | typeof DeletionReader.Identifier
        > =>
          Effect.gen(function* () {
            // Shared text may still be embedded, but never cached after removal.
            if (yield* blocked())
              return yield* Embeddings.use((embeddings) => embeddings.embed(input));
            const cached = yield* lookup();
            if (cached) return cached;
            const lock = yield* store.read(lockKey);
            const lease = lock ? Option.getOrNull(readLease(text(lock))) : null;
            if (lease && lease.expiresAt > Date.now())
              return yield* Effect.sleep("100 millis").pipe(Effect.flatMap(attempt));
            // Malformed/expired leases can be reclaimed using their current ETag.
            const etag = yield* store.write(
              lockKey,
              { expiresAt: Date.now() + 120_000, owner: crypto.randomUUID() },
              lock?.etag ?? null,
            );
            if (!etag) return yield* Effect.sleep("100 millis").pipe(Effect.flatMap(attempt));
            return yield* Effect.gen(function* () {
              const cached = yield* lookup();
              if (cached) return cached;
              const values = yield* Embeddings.use((embeddings) => embeddings.embed(input));
              // Snapshot before the deletion check, then compare-and-swap. A
              // deletion replaces values with a tiny tombstone, changing the
              // ETag so even a delayed/cancelled writer cannot resurrect them.
              const previous = yield* store.read(key);
              const removed = previous && Option.isSome(cacheTombstone(text(previous)));
              if (!removed && !(yield* blocked()))
                yield* store.write(key, values, previous?.etag ?? null);
              return values;
            }).pipe(
              Effect.ensuring(
                store
                  .write(lockKey, { expiresAt: 0 }, etag)
                  .pipe(Effect.catchTag("ServiceError", () => Effect.void)),
              ),
            );
          });
        return attempt().pipe(
          Effect.timeout("30 seconds"),
          Effect.catchTag("TimeoutError", () =>
            Effect.fail(ServiceError({ operation: "AI.embeddingTimeout" })),
          ),
        );
      }),
    ),
  );
