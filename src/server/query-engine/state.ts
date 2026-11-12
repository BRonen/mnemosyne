import { Context, Effect, Schema, Layer } from "effect";
import { Job, ServiceError, EmbeddingValues, hash } from "./model";
import { DeletionPhase } from "../../shared/models";

export const MAX_ATTEMPTS = 8;
export const MAX_PASSAGES_PER_BATCH = 4;
export const BATCH_LEASE_MS = 5 * 60_000;
export const retryDelay = (attempt: number, random = Math.random()) =>
  Math.floor(Math.min(3_600_000, 60_000 * 2 ** (attempt - 1)) * (0.75 + random * 0.25));
export const BatchPayload = Schema.Struct({
  checkpoint: Job,
  vectors: Schema.Array(
    Schema.Struct({
      id: Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/u)),
      values: EmbeddingValues,
    }),
  ).check(Schema.isMaxLength(MAX_PASSAGES_PER_BATCH)),
});
export type BatchPayload = typeof BatchPayload.Type;
const BatchFields = {
  id: Schema.String,
  job_id: Schema.String,
  start_byte: Schema.Number,
  payload: Schema.NullOr(Schema.String),
  attempts: Schema.Number,
  next_attempt_at: Schema.Number,
  mutation_id: Schema.NullOr(Schema.String),
  last_error: Schema.NullOr(Schema.String),
  created_at: Schema.Number,
  updated_at: Schema.Number,
};
const ReleasedLease = { lease_token: Schema.Null, lease_until: Schema.Literal(0) };
// Preserve the stored field names. Completed legacy batches may retain a payload
// until compaction; lease ownership, however, is required only while leased.
export const Batch = Schema.Union([
  Schema.Struct({ ...BatchFields, ...ReleasedLease, state: Schema.Literal("pending") }),
  Schema.Struct({
    ...BatchFields,
    state: Schema.Literal("leased"),
    lease_token: Schema.String.check(Schema.isMinLength(1)),
    lease_until: Schema.Number.check(Schema.isFinite(), Schema.isGreaterThan(0)),
    attempts: Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(1)),
  }),
  Schema.Struct({ ...BatchFields, ...ReleasedLease, state: Schema.Literal("failed") }),
  Schema.Struct({ ...BatchFields, ...ReleasedLease, state: Schema.Literal("complete") }),
]).pipe(Schema.toTaggedUnion("state"));
export type Batch = typeof Batch.Type;
export type LeasedBatch = typeof Batch.cases.leased.Type;
export const batchSummary = (batch: Batch) => ({
  id: batch.id,
  transcriptId: batch.job_id,
  startByte: batch.start_byte,
  status: batch.state,
  prepared: batch.payload !== null || batch.state === "complete",
  payloadRetained: batch.payload !== null,
  attempts: batch.attempts,
  nextAttemptAt: batch.next_attempt_at,
  leaseUntil: batch.lease_until,
  mutationId: batch.mutation_id,
  error: batch.last_error,
});
export const Outbox = Context.Service<{
  create: (jobId: string, startByte: number) => Effect.Effect<Batch, ServiceError>;
  get: (id: string) => Effect.Effect<Batch | null, ServiceError>;
  forJob: (id: string) => Effect.Effect<Batch | null, ServiceError>;
  claim: (id: string) => Effect.Effect<LeasedBatch | null, ServiceError>;
  prepare: (batch: LeasedBatch, payload: BatchPayload) => Effect.Effect<void, ServiceError>;
  receipt: (batch: LeasedBatch, mutationId: string) => Effect.Effect<void, ServiceError>;
  complete: (batch: LeasedBatch) => Effect.Effect<void, ServiceError>;
  fail: (batch: LeasedBatch, error: ServiceError) => Effect.Effect<void, ServiceError>;
  retry: (id: string) => Effect.Effect<boolean, ServiceError>;
}>("conversation-search/Outbox");

const call = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => ServiceError({ operation, cause }) });
export const batchKey = (id: string) => `batch/${id}`;
export const batchOwnerKey = (id: string) => `batch-owners/${id}.json`;
export const readLocalBatch = async (storage: Pick<DurableObjectStorage, "get">, id: string) => {
  const value = await storage.get(batchKey(id));
  return value === undefined ? null : Schema.decodeUnknownSync(Batch)(value);
};
export const readLatestBatch = async (storage: Pick<DurableObjectStorage, "get">) => {
  const id = await storage.get<string>("latest-batch");
  return id ? readLocalBatch(storage, id) : null;
};
export const BatchReader = Context.Service<{
  get: (id: string) => Effect.Effect<Batch | null, ServiceError>;
  forJob: (id: string) => Effect.Effect<Batch | null, ServiceError>;
  failed: (
    cursor?: string,
  ) => Effect.Effect<{ batches: readonly Batch[]; cursor: string | null }, ServiceError>;
}>("conversation-search/BatchReader");

// This service is supplied only inside the owning actor. Manifests and receipts
// are local durable state; external writes always precede their checkpoint.
export const localOutbox = (
  storage: DurableObjectStorage,
  bucket: R2Bucket,
): typeof Outbox.Service => {
  const mutate = (id: string, update: (row: Batch) => Batch) =>
    storage.transaction(async (tx) => {
      const row = await readLocalBatch(tx, id);
      if (!row) throw new Error("Missing indexing batch");
      const next = Schema.decodeUnknownSync(Batch)(update(row));
      await tx.put(batchKey(id), next);
      return next;
    });
  const owned = (batch: LeasedBatch, update: (row: LeasedBatch) => Batch) =>
    call("DO.batchWrite", async () => {
      await mutate(batch.id, (row) => {
        if (row.state !== "leased" || row.lease_token !== batch.lease_token)
          throw new Error("Batch ownership changed");
        return update({ ...row, updated_at: Date.now() });
      });
    });
  return {
    create: (jobId, startByte) =>
      hash(["batch-v1", jobId, startByte]).pipe(
        Effect.flatMap((id) =>
          call("DO.batchCreate", async () => {
            // Routing metadata only, never a manifest or execution checkpoint. Write it
            // first so a committed batch is always addressable by the existing API.
            await bucket.put(batchOwnerKey(id), JSON.stringify({ transcriptId: jobId }));
            return storage.transaction(async (tx) => {
              const previous = await readLocalBatch(tx, id);
              if (previous) return previous;
              const now = Date.now();
              const batch: Batch = {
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
                created_at: now,
                updated_at: now,
              };
              await tx.put({ [batchKey(id)]: batch, "latest-batch": id });
              return batch;
            });
          }),
        ),
      ),
    get: (id) => call("DO.batchRead", () => readLocalBatch(storage, id)),
    forJob: () => call("DO.batchRead", () => readLatestBatch(storage)),
    claim: (id) =>
      call("DO.batchClaim", () =>
        storage.transaction(async (tx) => {
          const row = await readLocalBatch(tx, id);
          if (
            !row ||
            (await tx.get("deletion")) ||
            !(
              (row.state === "pending" && row.next_attempt_at <= Date.now()) ||
              (row.state === "leased" && row.lease_until <= Date.now())
            )
          )
            return null;
          const claimed: LeasedBatch = {
            ...row,
            state: "leased",
            attempts: row.attempts + 1,
            lease_token: crypto.randomUUID(),
            lease_until: Date.now() + BATCH_LEASE_MS,
            updated_at: Date.now(),
          };
          await tx.put(batchKey(id), claimed);
          return claimed;
        }),
      ),
    // Keyword writes have already succeeded in preparePassage. Losing this local
    // checkpoint repeats those deterministic writes instead of losing work.
    prepare: (batch, payload) =>
      owned(batch, (row) => ({ ...row, payload: JSON.stringify(payload) })),
    receipt: (batch, mutationId) => owned(batch, (row) => ({ ...row, mutation_id: mutationId })),
    complete: (batch) =>
      owned(batch, (row) => ({
        ...row,
        state: "complete",
        payload: null,
        lease_token: null,
        lease_until: 0,
        last_error: null,
      })),
    fail: (batch, error) =>
      owned(batch, (row) => ({
        ...row,
        state: !error.retryable || batch.attempts >= MAX_ATTEMPTS ? "failed" : "pending",
        last_error: error.operation,
        next_attempt_at: Date.now() + retryDelay(batch.attempts),
        lease_token: null,
        lease_until: 0,
      })),
    retry: (id) =>
      call("DO.batchRetry", () =>
        storage.transaction(async (tx) => {
          const row = await readLocalBatch(tx, id);
          if (!row || row.state !== "failed" || (await tx.get("deletion"))) return false;
          await tx.put(batchKey(id), {
            ...row,
            state: "pending",
            attempts: 0,
            next_attempt_at: 0,
            last_error: null,
            lease_token: null,
            lease_until: 0,
            updated_at: Date.now(),
          });
          return true;
        }),
      ),
  };
};

// A completed receipt is sufficient: R2 has already committed its checkpoint.
// Never compact pending, leased, or failed batches; they need their replay payload.
export const compactCompletedBatch = (batch: Batch): Batch =>
  batch.state === "complete" ? { ...batch, payload: null } : batch;

const CompactionCursor = Schema.Union([Schema.String, Schema.Literal(true)]);
export const COMPACTION_KEY = "completed-batch-compaction-v1";
export const compactCompletedBatches = (storage: DurableObjectStorage) =>
  storage.transaction(async (tx) => {
    const raw = await tx.get(COMPACTION_KEY);
    const cursor = raw === undefined ? undefined : Schema.decodeUnknownSync(CompactionCursor)(raw);
    if (cursor === true) return { complete: true, compacted: 0 };
    const page = await tx.list({ prefix: "batch/", startAfter: cursor, limit: 32 });
    let compacted = 0;
    for (const [key, value] of page) {
      const batch = Schema.decodeUnknownSync(Batch)(value);
      if (batch.state === "complete" && batch.payload !== null) {
        await tx.put(key, compactCompletedBatch(batch));
        compacted++;
      }
    }
    const complete = page.size < 32;
    await tx.put(COMPACTION_KEY, complete ? true : [...page.keys()].at(-1)!);
    return { complete, compacted };
  });

export const DeletionItem = Schema.Struct({ id: Schema.String, embeddingKey: Schema.String });
export const DeletionItems = Schema.Array(DeletionItem).check(Schema.isMaxLength(20));
export const Deletion = Schema.Struct({
  transcript_id: Schema.String,
  phase: DeletionPhase,
  cursor: Schema.NullOr(Schema.String),
  items: Schema.String,
  mutation_id: Schema.NullOr(Schema.String),
  processed_passages: Schema.Number,
  revision: Schema.Number,
  attempts: Schema.Number,
  next_attempt_at: Schema.Number,
  last_error: Schema.NullOr(Schema.String),
  created_at: Schema.Number,
  updated_at: Schema.Number,
});
export type Deletion = typeof Deletion.Type;
export type DeletionItem = typeof DeletionItem.Type;
export const deletionSummary = (row: Deletion) => ({
  transcriptId: row.transcript_id,
  status: row.phase === "complete" ? ("complete" as const) : ("deleting" as const),
  phase: row.phase,
  originalRetained: true as const,
  processedPassages: row.processed_passages,
  attempts: row.attempts,
  nextAttemptAt: row.next_attempt_at,
  error: row.last_error,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

export const DeletionReader = Context.Service<{
  get: (id: string) => Effect.Effect<Deletion | null, ServiceError>;
  embeddingBlocked: (key: string) => Effect.Effect<boolean, ServiceError>;
}>("conversation-search/DeletionReader");

// Backfill may register ownership, but cannot advance or execute a deletion.
export const PassageOwners = Context.Service<{
  register: (
    id: string,
    transcriptId: string,
    embeddingKey: string,
  ) => Effect.Effect<void, ServiceError>;
}>("conversation-search/PassageOwners");

export const DeletionWriter = Context.Service<{
  start: (id: string) => Effect.Effect<Deletion, ServiceError>;
  save: (previous: Deletion, next: Deletion) => Effect.Effect<void, ServiceError>;
  page: (id: string, cursor: string | null) => Effect.Effect<readonly DeletionItem[], ServiceError>;
  removeKeywords: (ids: readonly string[]) => Effect.Effect<void, ServiceError>;
  finish: (id: string) => Effect.Effect<void, ServiceError>;
}>("conversation-search/DeletionWriter");

export const initialDeletion = (id: string): Deletion => ({
  transcript_id: id,
  phase: "discovering",
  cursor: null,
  items: "[]",
  mutation_id: null,
  processed_passages: 0,
  revision: 0,
  attempts: 0,
  next_attempt_at: 0,
  last_error: null,
  created_at: Date.now(),
  updated_at: Date.now(),
});
export const readLocalDeletion = async (storage: Pick<DurableObjectStorage, "get">) => {
  const raw = await storage.get("deletion");
  return raw === undefined ? null : Schema.decodeUnknownSync(Deletion)(raw);
};
type Lifecycle = Pick<typeof DeletionWriter.Service, "start" | "save" | "finish"> &
  Pick<typeof DeletionReader.Service, "get">;

export const localDeletionState = (storage: DurableObjectStorage, db: D1Database): Lifecycle => ({
  get: () => call("DO.deletionRead", () => readLocalDeletion(storage)),
  start: (id) =>
    call("DO.deletionStart", async () => {
      const row = await storage.transaction(async (tx) => {
        const previous = await readLocalDeletion(tx);
        if (previous) return previous;
        const next = initialDeletion(id);
        await tx.put("deletion", next);
        return next;
      });
      // An index fence, not workflow state. Applied asynchronously before cleanup.
      await db
        .prepare("INSERT OR IGNORE INTO search_tombstones (transcript_id) VALUES (?)")
        .bind(id)
        .run();
      return row;
    }),
  save: (previous, next) =>
    call("DO.deletionSave", () =>
      storage.transaction(async (tx) => {
        const current = await readLocalDeletion(tx);
        if (current?.revision !== previous.revision) throw new Error("Deletion checkpoint changed");
        await tx.put("deletion", {
          ...next,
          revision: previous.revision + 1,
          updated_at: Date.now(),
        });
      }),
    ),
  finish: () =>
    call("DO.deletionFinish", async () => {
      // Local deletes are idempotent. Keep the deletion record permanently.
      for (;;) {
        const page = await storage.list({ prefix: "batch/", limit: 128 });
        if (!page.size) break;
        await storage.delete([...page.keys()]);
      }
      await storage.delete("latest-batch");
    }),
});

export const passageOwnersLayer = (db: Pick<D1Database, "prepare">) =>
  Layer.succeed(PassageOwners, {
    register: (id, transcriptId, embeddingKey) =>
      call("D1.passageOwner", async () => {
        await db
          .prepare(
            "INSERT OR IGNORE INTO passage_owners (id, transcript_id, embedding_key) VALUES (?, ?, ?)",
          )
          .bind(id, transcriptId, embeddingKey)
          .run();
      }),
  });

export const deletionReaderLayer = (
  db: Pick<D1Database, "prepare">,
  get: typeof DeletionReader.Service.get,
) =>
  Layer.succeed(DeletionReader, {
    get,
    embeddingBlocked: (key) =>
      call(
        "D1.embeddingBlocked",
        async () =>
          (await db
            .prepare(
              "SELECT 1 FROM passage_owners p JOIN search_tombstones d ON d.transcript_id = p.transcript_id WHERE p.embedding_key = ? LIMIT 1",
            )
            .bind(key)
            .first()) !== null,
      ),
  });

export const deletionWriterLayer = (
  db: Pick<D1Database, "prepare" | "batch">,
  lifecycle: Lifecycle,
) =>
  Layer.succeed(DeletionWriter, {
    start: lifecycle.start,
    save: lifecycle.save,
    page: (id, cursor) =>
      call("D1.deletionPage", async () => {
        const result = await db
          .prepare(
            "SELECT id, embedding_key AS embeddingKey FROM passage_owners WHERE transcript_id = ? AND id > ? ORDER BY id LIMIT 20",
          )
          .bind(id, cursor ?? "")
          .all();
        return Schema.decodeUnknownSync(DeletionItems)(result.results);
      }),
    removeKeywords: (ids) =>
      call("D1.deletionKeywords", async () => {
        if (ids.length)
          await db.batch(
            ids.map((id) => db.prepare("DELETE FROM keyword_passages WHERE id = ?").bind(id)),
          );
      }),
    finish: (id) =>
      lifecycle.finish(id).pipe(
        Effect.flatMap(() =>
          call("D1.deletionFinish", async () => {
            await db.batch([
              db.prepare("DELETE FROM search_cache"),
              db.prepare("UPDATE search_generation SET version = version + 1 WHERE id = 1"),
            ]);
          }),
        ),
      ),
  });

// Read-only fallback during cutover. Migration 0005 removes these tables only
// after every row has been durably adopted by its actor.
const exists = async (db: D1Database, table: string) =>
  (await db
    .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?")
    .bind(table)
    .first()) !== null;
export const legacyBatch = async (db: D1Database, id: string) => {
  if (!(await exists(db, "indexing_batches"))) return null;
  const row = await db.prepare("SELECT * FROM indexing_batches WHERE id = ?").bind(id).first();
  return row === null ? null : Schema.decodeUnknownSync(Batch)(row);
};
export const legacyLatestBatch = async (db: D1Database, id: string) => {
  if (!(await exists(db, "indexing_batches"))) return null;
  const row = await db
    .prepare("SELECT * FROM indexing_batches WHERE job_id = ? ORDER BY start_byte DESC LIMIT 1")
    .bind(id)
    .first();
  return row === null ? null : Schema.decodeUnknownSync(Batch)(row);
};
export const legacyDeletion = async (db: D1Database, id: string) => {
  if (!(await exists(db, "transcript_deletions"))) return null;
  const row = await db
    .prepare("SELECT * FROM transcript_deletions WHERE transcript_id = ?")
    .bind(id)
    .first();
  return row === null ? null : Schema.decodeUnknownSync(Deletion)(row);
};
export const importLegacyStep = async (
  storage: DurableObjectStorage,
  db: D1Database,
  bucket: R2Bucket,
  id: string,
) => {
  if (await storage.get("imported")) return true;
  // Hash identities were introduced with actor-owned state; they have no D1 history.
  if (id.length === 64) {
    await storage.put("imported", true);
    return true;
  }
  const rows = (await exists(db, "indexing_batches"))
    ? Schema.decodeUnknownSync(Schema.Array(Batch))(
        (
          await db
            .prepare(
              "SELECT * FROM indexing_batches WHERE job_id = ? AND do_migrated = 0 ORDER BY start_byte LIMIT 20",
            )
            .bind(id)
            .all()
        ).results,
      )
    : [];
  for (const batch of rows) {
    await bucket.put(batchOwnerKey(batch.id), JSON.stringify({ transcriptId: id }));
    await storage.transaction(async (tx) => {
      if (!(await tx.get(batchKey(batch.id))))
        await tx.put(batchKey(batch.id), compactCompletedBatch(batch));
      const latest = await readLatestBatch(tx);
      if (!latest || latest.start_byte < batch.start_byte) await tx.put("latest-batch", batch.id);
    });
    await db
      .prepare("UPDATE indexing_batches SET do_migrated = 1 WHERE id = ?")
      .bind(batch.id)
      .run();
  }
  const deletion = await legacyDeletion(db, id);
  if (deletion) {
    await storage.transaction(async (tx) => {
      if (!(await readLocalDeletion(tx))) await tx.put("deletion", deletion);
    });
    await db
      .prepare("UPDATE transcript_deletions SET do_migrated = 1 WHERE transcript_id = ?")
      .bind(id)
      .run();
  }
  if (rows.length === 20) return false;
  await storage.put("imported", true);
  return true;
};
