import { Client } from "pg";
import { admissionGate, deferredAt, type Gate } from "./admission";
import { Effect, Layer, Schema } from "effect";
import { Document, EmbeddingValues, TranscriptReference, ServiceError, hash } from "./model";
import { Documents, Vectors, KeywordIndex, keywordExpression } from "./services";
import {
  PassageOwners,
  DeletionReader,
  DeletionWriter,
  DeletionItems,
  type Lifecycle,
  initialDeletion,
} from "./state";
import { SearchCache, Cached, SEARCH_CACHE_TTL_MS, SEARCH_CACHE_CAPACITY } from "./search";

const Match = Schema.Array(
  Schema.Struct({ id: Schema.String, score: Schema.Number.check(Schema.isFinite()) }),
);
const Owners = Schema.Array(
  Schema.Struct({ id: Schema.String, transcript_id: Schema.String, embedding_key: Schema.String }),
);
const Flag = Schema.Struct({ blocked: Schema.Boolean });
const Connection = Schema.Struct({ connectionString: Schema.String.check(Schema.isMinLength(1)) });
type Database = string | { url: string; gate: Gate };
export const postgresConnection = (env: Env): Database => ({
  url: Schema.decodeUnknownSync(Connection)(env.SEARCH_DB).connectionString,
  gate: admissionGate(env.ADMISSION),
});

// A client belongs to one operation, never a module global or a suspended DO.
// Hyperdrive pools the underlying production connections. Bound local operations
// with connection/statement timeouts as well, and always release the socket.
const withPostgres = <A>(database: Database, run: (client: Client) => Promise<A>): Promise<A> => {
  const execute = async (signal?: AbortSignal) => {
    const client = new Client({
      connectionString: typeof database === "string" ? database : database.url,
      connectionTimeoutMillis: 5_000,
      query_timeout: 15_000,
      statement_timeout: 12_000,
    });
    const abort = () => {
      void client.end().catch(() => undefined);
    };
    signal?.addEventListener("abort", abort, { once: true });
    try {
      if (signal?.aborted) throw new Error("Database operation aborted");
      await client.connect();
      return await run(client);
    } finally {
      signal?.removeEventListener("abort", abort);
      await client.end();
    }
  };
  return typeof database === "string" ? execute() : database.gate("database", execute);
};
const transaction = <A>(url: Database, run: (client: Client) => Promise<A>) =>
  withPostgres(url, async (client) => {
    await client.query("BEGIN");
    try {
      const result = await run(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw error;
    }
  });
const call = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      ServiceError({
        operation: deferredAt(cause) !== undefined ? "Admission.capacity" : `Postgres.${operation}`,
        retryAt: deferredAt(cause),
        cause,
        retryable: !(
          cause &&
          typeof cause === "object" &&
          "code" in cause &&
          typeof cause.code === "string" &&
          /^(22|23|28|42)/.test(cause.code)
        ),
      }),
  });
const ownersFor = async (client: Client, ids: readonly string[]) =>
  Schema.decodeUnknownSync(Owners)(
    (
      await client.query(
        "SELECT id, transcript_id, embedding_key FROM mnemosyne.passage_owners WHERE id = ANY($1::text[])",
        [ids],
      )
    ).rows,
  );
const lock = async (client: Client, ids: readonly string[]) => {
  // Separate statements after the lock get a fresh READ COMMITTED snapshot.
  // Shared by indexing, backfill and deletion, including different DO instances.
  for (const id of [...new Set(ids)].sort())
    await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [id]);
};
const blocked = async (client: Client, id: string) =>
  Schema.decodeUnknownSync(Flag)(
    (
      await client.query(
        "SELECT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones WHERE transcript_id = $1) AS blocked",
        [id],
      )
    ).rows[0],
  ).blocked;

export const postgresFence = (url: Database) => (id: string) =>
  transaction(url, async (client) => {
    await lock(client, [id]);
    await client.query(
      "INSERT INTO mnemosyne.search_tombstones VALUES ($1) ON CONFLICT DO NOTHING",
      [id],
    );
    await client.query(
      "DELETE FROM mnemosyne.search_cache WHERE transcript_ids @> ARRAY[$1]::text[]",
      [id],
    );
  });

const Staged = Schema.Array(
  Schema.Struct({
    document: Schema.Struct({ ...Document.fields, reference: TranscriptReference }),
    embeddingKey: Schema.String,
  }),
);
const stageMany = (url: Database, input: Parameters<typeof Documents.Service.stageMany>[0]) =>
  call("stagePassages", () =>
    transaction(url, async (client) => {
      const passages = Schema.decodeUnknownSync(Staged)(input);
      if (!passages.length) return;
      const ids = passages.map((p) => p.document.id);
      if (new Set(ids).size !== ids.length) throw new Error("Duplicate passage IDs");
      await lock(
        client,
        passages.map((p) => p.document.reference.transcriptId),
      );
      const rows = passages.map((p) => ({
        id: p.document.id,
        transcript_id: p.document.reference.transcriptId,
        embedding_key: p.embeddingKey,
        document: p.document,
        text: p.document.text,
      }));
      const encoded = JSON.stringify(rows);
      await client.query(
        `INSERT INTO mnemosyne.passage_owners SELECT id,transcript_id,embedding_key FROM jsonb_to_recordset($1::jsonb) AS r(id text,transcript_id text,embedding_key text) ON CONFLICT DO NOTHING`,
        [encoded],
      );
      const owners = await ownersFor(client, ids);
      if (
        rows.some(
          (row) =>
            !owners.some(
              (owner) =>
                owner.id === row.id &&
                owner.transcript_id === row.transcript_id &&
                owner.embedding_key === row.embedding_key,
            ),
        )
      )
        throw new Error("Passage ownership conflict");
      await client.query(
        `INSERT INTO mnemosyne.passages(id,document,text)
    SELECT id,document,text FROM jsonb_to_recordset($1::jsonb) AS r(id text,transcript_id text,document jsonb,text text)
    WHERE NOT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones d WHERE d.transcript_id=r.transcript_id) ON CONFLICT DO NOTHING`,
        [encoded],
      );
      const conflicts = await client.query(
        `SELECT p.id FROM mnemosyne.passages p JOIN jsonb_to_recordset($1::jsonb) AS r(id text,document jsonb) USING(id) WHERE p.document <> r.document`,
        [encoded],
      );
      if (conflicts.rowCount) throw new Error("Immutable passage conflict");
    }),
  );
const getMany = (url: Database, ids: readonly string[]) =>
  call("getPassages", () =>
    withPostgres(url, async (client) =>
      Schema.decodeUnknownSync(Schema.Array(Schema.Struct({ document: Document })))(
        (
          await client.query(
            `SELECT p.document FROM mnemosyne.passages p JOIN mnemosyne.passage_owners o USING(id)
    WHERE p.id=ANY($1::text[]) AND p.embedding IS NOT NULL AND NOT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones d WHERE d.transcript_id=o.transcript_id)`,
            [ids],
          )
        ).rows,
      ).map((row) => row.document),
    ),
  );

export const postgresLayer = (url: Database, scope: string) =>
  Layer.mergeAll(
    Layer.succeed(PassageOwners, {
      register: (id, transcriptId, embeddingKey) =>
        call("passageOwner", () =>
          transaction(url, async (client) => {
            await lock(client, [transcriptId]);
            await client.query(
              "INSERT INTO mnemosyne.passage_owners VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
              [id, transcriptId, embeddingKey],
            );
            const owner = (await ownersFor(client, [id]))[0];
            if (
              !owner ||
              owner.transcript_id !== transcriptId ||
              owner.embedding_key !== embeddingKey
            )
              throw new Error("Passage ownership conflict");
          }),
        ),
    }),
    Layer.succeed(Documents, {
      stageMany: (passages) => stageMany(url, passages),
      getMany: (ids) => getMany(url, ids),
      put: (document) =>
        call("stagePassage", () =>
          transaction(url, async (client) => {
            const parsed = Schema.decodeUnknownSync(Document)(document);
            if (!parsed.reference)
              throw new Error("Postgres passages require a transcript reference");
            await lock(client, [parsed.reference.transcriptId]);
            if (await blocked(client, parsed.reference.transcriptId)) return;
            const owner = (await ownersFor(client, [parsed.id]))[0];
            if (owner?.transcript_id !== parsed.reference.transcriptId)
              throw new Error("Missing passage owner");
            await client.query(
              `INSERT INTO mnemosyne.passages (id, document, text) VALUES ($1,$2::jsonb,$3)
        ON CONFLICT(id) DO NOTHING`,
              [parsed.id, JSON.stringify(parsed), parsed.text],
            );
            const stored = Schema.decodeUnknownSync(Document)(
              (
                await client.query("SELECT document FROM mnemosyne.passages WHERE id=$1", [
                  parsed.id,
                ])
              ).rows[0]?.document,
            );
            if (JSON.stringify(stored) !== JSON.stringify(parsed))
              throw new Error("Immutable passage conflict");
          }),
        ),
      get: (id) => getMany(url, [id]).pipe(Effect.map((documents) => documents[0] ?? null)),
    }),
    Layer.succeed(KeywordIndex, {
      // The immutable document was staged by Documents.put. Publication happens
      // only when Vectors.upsert commits, so neither branch sees half a passage.
      upsert: (id, text) =>
        call("stageKeyword", () =>
          withPostgres(url, async (client) => {
            const result = await client.query("SELECT text FROM mnemosyne.passages WHERE id=$1", [
              id,
            ]);
            if (result.rows.length && result.rows[0].text !== text)
              throw new Error("Passage text conflict");
          }),
        ),
      query: (text, limit) => {
        const expression = keywordExpression(text);
        if (!expression) return Effect.succeed([]);
        return call("queryKeyword", () =>
          withPostgres(url, async (client) =>
            Schema.decodeUnknownSync(Match)(
              (
                await client.query(
                  `SELECT p.id, -tin.score(p.ctid) AS score
          FROM mnemosyne.passages p WHERE p.embedding IS NOT NULL AND p.text ==> $1
          AND NOT EXISTS (SELECT 1 FROM mnemosyne.passage_owners o JOIN mnemosyne.search_tombstones d USING (transcript_id) WHERE o.id=p.id)
          ORDER BY tin.score(p.ctid) DESC, p.id LIMIT $2`,
                  [expression, limit],
                )
              ).rows,
            ),
          ),
        );
      },
    }),
    Layer.succeed(Vectors, {
      upsert: (vectors) =>
        call("publishPassages", () =>
          transaction(url, async (client) => {
            const owners = await ownersFor(
              client,
              vectors.map((v) => v.id),
            );
            if (owners.length !== vectors.length) throw new Error("Missing passage owners");
            await lock(
              client,
              owners.map((o) => o.transcript_id),
            );
            const encoded = JSON.stringify(
              vectors.map((vector) => ({
                id: vector.id,
                embedding: JSON.stringify(Schema.decodeUnknownSync(EmbeddingValues)(vector.values)),
              })),
            );
            const missing = await client.query(
              `SELECT o.id FROM mnemosyne.passage_owners o
              WHERE o.id=ANY($1::text[]) AND NOT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones d WHERE d.transcript_id=o.transcript_id)
              AND NOT EXISTS(SELECT 1 FROM mnemosyne.passages p WHERE p.id=o.id)`,
              [vectors.map((v) => v.id)],
            );
            if (missing.rowCount) throw new Error("Missing staged passage");
            await client.query(
              `UPDATE mnemosyne.passages p SET embedding=r.embedding::vector
              FROM jsonb_to_recordset($1::jsonb) AS r(id text,embedding text), mnemosyne.passage_owners o
              WHERE p.id=r.id AND o.id=p.id AND p.embedding IS DISTINCT FROM r.embedding::vector
              AND NOT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones d WHERE d.transcript_id=o.transcript_id)`,
              [encoded],
            );
            return "postgres:committed";
          }),
        ),
      query: (values, limit) =>
        call("queryVector", () =>
          withPostgres(url, async (client) =>
            Schema.decodeUnknownSync(Match)(
              (
                await client.query(
                  `SELECT p.id, 1 - (p.embedding <=> $1::vector) AS score
        FROM mnemosyne.passages p WHERE p.embedding IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM mnemosyne.passage_owners o JOIN mnemosyne.search_tombstones d USING (transcript_id) WHERE o.id=p.id)
        ORDER BY p.embedding <=> $1::vector LIMIT $2`,
                  [JSON.stringify(Schema.decodeUnknownSync(EmbeddingValues)(values)), limit],
                )
              ).rows,
            ),
          ),
        ),
      remove: (ids) =>
        call("deletePassages", () =>
          transaction(url, async (client) => {
            const owners = await ownersFor(client, ids);
            await lock(
              client,
              owners.map((o) => o.transcript_id),
            );
            await client.query("DELETE FROM mnemosyne.passages WHERE id=ANY($1::text[])", [ids]);
            return "postgres:deleted";
          }),
        ),
      existing: (ids) =>
        call("existingVectors", () =>
          withPostgres(url, async (client) =>
            Schema.decodeUnknownSync(Schema.Array(Schema.Struct({ id: Schema.String })))(
              (
                await client.query(
                  "SELECT id FROM mnemosyne.passages WHERE id=ANY($1::text[]) AND embedding IS NOT NULL",
                  [ids],
                )
              ).rows,
            ).map((row) => row.id),
          ),
        ),
    }),
    Layer.succeed(SearchCache, {
      lookup: (input) =>
        call("cacheRead", () =>
          withPostgres(url, async (client) => {
            const window = Math.floor(Date.now() / SEARCH_CACHE_TTL_MS);
            const key = `${window}:${await Effect.runPromise(hash(["postgres-search-v2", scope, input]))}`;
            const result = await client.query(
              "SELECT value FROM mnemosyne.search_cache WHERE key=$1 AND expires_at>$2",
              [key, Date.now()],
            );
            const value = result.rows.length
              ? Schema.decodeUnknownSync(Cached)(result.rows[0].value)
              : null;
            return {
              key,
              value:
                value && !value.retrieval.degraded && value.candidates.length
                  ? { candidates: [...value.candidates], retrieval: value.retrieval }
                  : null,
            };
          }),
        ).pipe(
          Effect.timeout("2 seconds"),
          Effect.catchTags({
            ServiceError: () => Effect.succeed({ key: null, value: null }),
            TimeoutError: () => Effect.succeed({ key: null, value: null }),
          }),
        ),
      put: (key, value) =>
        call("cacheWrite", () =>
          transaction(url, async (client) => {
            if (!value.candidates.length || value.retrieval.degraded) return;
            const keyParts = /^(\d+):([a-f0-9]{64})$/.exec(key);
            if (!keyParts) return;
            const expiresAt = (Number(keyParts[1]) + 1) * SEARCH_CACHE_TTL_MS;
            if (expiresAt <= Date.now()) return;
            const owners = await ownersFor(
              client,
              value.candidates.map((candidate) => candidate.id),
            );
            if (owners.length !== value.candidates.length) return;
            const transcriptIds = [...new Set(owners.map((owner) => owner.transcript_id))].sort();
            // Same locks as deletion: a writer cannot restore a cache entry after
            // the fence has removed it. No global row or pruning lock is needed.
            await lock(client, transcriptIds);
            const slot = Number.parseInt(keyParts[2]!.slice(0, 8), 16) % SEARCH_CACHE_CAPACITY;
            await client.query(
              `INSERT INTO mnemosyne.search_cache(key,value,expires_at,slot,transcript_ids)
              SELECT $1,$2::jsonb,$3,$4,$5::text[] WHERE NOT EXISTS(SELECT 1 FROM mnemosyne.search_tombstones WHERE transcript_id=ANY($5::text[]))
              ON CONFLICT(slot) DO UPDATE SET key=excluded.key,value=excluded.value,expires_at=excluded.expires_at,transcript_ids=excluded.transcript_ids
              WHERE mnemosyne.search_cache.expires_at<=excluded.expires_at`,
              [key, JSON.stringify(value), expiresAt, slot, transcriptIds],
            );
          }),
        ).pipe(
          Effect.timeout("2 seconds"),
          Effect.catchTags({ ServiceError: () => Effect.void, TimeoutError: () => Effect.void }),
        ),
    }),
  );

export const postgresDeletionReaderLayer = (
  url: Database,
  get: typeof DeletionReader.Service.get,
) =>
  Layer.succeed(DeletionReader, {
    deletedTranscripts: (ids) =>
      Effect.gen(function* () {
        const local = yield* Effect.forEach(
          ids,
          (id) => get(id).pipe(Effect.map((row) => (row ? id : null))),
          { concurrency: 4 },
        );
        const fenced = yield* call("deletedTranscripts", () =>
          withPostgres(url, async (client) =>
            Schema.decodeUnknownSync(Schema.Array(Schema.Struct({ transcript_id: Schema.String })))(
              (
                await client.query(
                  "SELECT transcript_id FROM mnemosyne.search_tombstones WHERE transcript_id=ANY($1::text[])",
                  [ids],
                )
              ).rows,
            ).map((row) => row.transcript_id),
          ),
        );
        return [...new Set([...local.filter((id) => id !== null), ...fenced])];
      }),
    get: (id) =>
      get(id).pipe(
        Effect.flatMap((row) =>
          row
            ? Effect.succeed(row)
            : call("deletionFence", () =>
                withPostgres(url, async (client) =>
                  (await blocked(client, id))
                    ? {
                        ...initialDeletion(id),
                        phase: "complete" as const,
                        next_attempt_at: 0 as const,
                        last_error: null,
                      }
                    : null,
                ),
              ),
        ),
      ),
    embeddingsBlocked: (keys) =>
      call("embeddingsBlocked", () =>
        withPostgres(url, async (client) =>
          Schema.decodeUnknownSync(Schema.Array(Schema.Struct({ embedding_key: Schema.String })))(
            (
              await client.query(
                `SELECT DISTINCT o.embedding_key FROM mnemosyne.passage_owners o JOIN mnemosyne.search_tombstones d USING(transcript_id) WHERE o.embedding_key=ANY($1::text[])`,
                [keys],
              )
            ).rows,
          ).map((row) => row.embedding_key),
        ),
      ),
    embeddingBlocked: (key) =>
      call("embeddingBlocked", () =>
        withPostgres(
          url,
          async (client) =>
            Schema.decodeUnknownSync(Flag)(
              (
                await client.query(
                  `SELECT EXISTS(SELECT 1 FROM mnemosyne.passage_owners o
      JOIN mnemosyne.search_tombstones d USING (transcript_id) WHERE o.embedding_key=$1) AS blocked`,
                  [key],
                )
              ).rows[0],
            ).blocked,
        ),
      ),
  });
export const postgresDeletionWriterLayer = (url: Database, lifecycle: Lifecycle) =>
  Layer.succeed(DeletionWriter, {
    ...lifecycle,
    page: (id, cursor) =>
      call("deletionPage", () =>
        withPostgres(url, async (client) =>
          Schema.decodeUnknownSync(DeletionItems)(
            (
              await client.query(
                `SELECT id, embedding_key AS "embeddingKey"
      FROM mnemosyne.passage_owners WHERE transcript_id=$1 AND id>$2 ORDER BY id LIMIT 20`,
                [id, cursor ?? ""],
              )
            ).rows,
          ),
        ),
      ),
    // The vector deletion already removed the row and both indexes atomically.
    removeKeywords: () => Effect.void,
    finish: (id) =>
      lifecycle.finish(id).pipe(
        Effect.flatMap(() =>
          call("deletionFinish", () =>
            withPostgres(url, async (client) => {
              await client.query(
                "DELETE FROM mnemosyne.search_cache WHERE transcript_ids @> ARRAY[$1]::text[]",
                [id],
              );
            }),
          ),
        ),
      ),
  });

// Offline, consistent exports use these records. Import all owners and permanent
// fences before any passages; originals and DO lifecycle state never move here.
export const PostgresImportRecord = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("owner"),
    id: Schema.String,
    transcriptId: Schema.String,
    embeddingKey: Schema.String,
  }),
  Schema.Struct({ kind: Schema.Literal("tombstone"), transcriptId: Schema.String }),
  Schema.Struct({
    kind: Schema.Literal("passage"),
    document: Schema.Struct({ ...Document.fields, reference: TranscriptReference }),
    values: EmbeddingValues,
  }),
]).pipe(Schema.toTaggedUnion("kind"));
export const importPostgresRecord = (url: Database, input: unknown) => {
  const record = Schema.decodeUnknownSync(PostgresImportRecord)(input);
  return Effect.gen(function* () {
    switch (record.kind) {
      case "owner":
        yield* PassageOwners.use((owners) =>
          owners.register(record.id, record.transcriptId, record.embeddingKey),
        );
        break;
      case "tombstone":
        yield* call("importFence", () => postgresFence(url)(record.transcriptId));
        break;
      case "passage":
        yield* Documents.use((documents) => documents.put(record.document));
        yield* Vectors.use((vectors) =>
          vectors.upsert([{ id: record.document.id, values: record.values }]),
        );
        break;
    }
  }).pipe(Effect.provide(postgresLayer(url, "offline-import")));
};
