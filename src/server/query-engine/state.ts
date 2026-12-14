import { Context, Effect, Schema } from "effect";
import { Job, ServiceError, EmbeddingValues, hash } from "./model";
import { DeletionPhase } from "../../shared/models";
import { deferredAt } from "./admission";

// The transactional record capabilities used by lifecycle persistence. Keeping
// this boundary narrow lets alternative storage implementations obey the same
// contract without pretending to implement alarms, SQL or the entire DO API.
export interface ActorRecords {
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T>(key: string, value: T): Promise<void>;
  put(entries: Record<string, unknown>): Promise<void>;
  delete(key: string): Promise<boolean>;
  delete(keys: string[]): Promise<number>;
  list<T = unknown>(options?: {
    prefix?: string;
    startAfter?: string;
    limit?: number;
  }): Promise<Map<string, T>>;
}
export interface ActorStorage extends ActorRecords {
  transaction<T>(run: (tx: ActorRecords) => Promise<T>): Promise<T>;
}

export const MAX_ATTEMPTS = 8;
export const MAX_PASSAGES_PER_BATCH = 4;
export const BATCH_LEASE_MS = 5 * 60_000;
const Counter = Schema.Number.check(
  Schema.isInt(),
  Schema.isBetween({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER }),
);
const NonEmpty = Schema.String.check(Schema.isMinLength(1));
const Digest = Schema.String.check(
  Schema.isMinLength(64),
  Schema.isMaxLength(64),
  Schema.isPattern(/^[a-f0-9]+$/u),
);
export const retryDelay = (attempt: number, random = Math.random()) =>
  Math.floor(Math.min(3_600_000, 60_000 * 2 ** (attempt - 1)) * (0.75 + random * 0.25));
export const BatchPayload = Schema.Struct({
  checkpoint: Job,
  vectors: Schema.Array(
    Schema.Struct({
      id: Digest,
      values: EmbeddingValues,
    }),
  ).check(Schema.isMaxLength(MAX_PASSAGES_PER_BATCH)),
});
export type BatchPayload = typeof BatchPayload.Type;
const BatchFields = {
  id: NonEmpty,
  job_id: NonEmpty,
  start_byte: Counter,
  payload: Schema.NullOr(Schema.String),
  attempts: Counter,
  next_attempt_at: Counter,
  mutation_id: Schema.NullOr(NonEmpty),
  last_error: Schema.NullOr(Schema.String),
  created_at: Counter,
  updated_at: Counter,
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
    lease_until: Counter.check(Schema.isGreaterThan(0)),
    attempts: Counter.check(Schema.isGreaterThanOrEqualTo(1)),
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
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      ServiceError({
        operation: deferredAt(cause) === undefined ? operation : "Admission.capacity",
        retryAt: deferredAt(cause),
        cause,
      }),
  });
export const batchKey = (id: string) => `batch/${id}`;
export const batchOwnerKey = (id: string) => `batch-owners/${id}.json`;
export const readLocalBatch = async (storage: Pick<ActorRecords, "get">, id: string) => {
  const value = await storage.get(batchKey(id));
  return value === undefined ? null : Schema.decodeUnknownSync(Batch)(value);
};
export const readLatestBatch = async (storage: Pick<ActorRecords, "get">) => {
  const id = await storage.get("latest-batch");
  return id === undefined ? null : readLocalBatch(storage, Schema.decodeUnknownSync(NonEmpty)(id));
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
  storage: ActorStorage,
  bucket: { put: (key: string, value: string) => Promise<unknown> },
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
              const batch = Schema.decodeUnknownSync(Batch)({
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
              });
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
          const claimed = Schema.decodeUnknownSync(Batch.cases.leased)({
            ...row,
            state: "leased",
            attempts: row.attempts + 1,
            lease_token: crypto.randomUUID(),
            lease_until: Date.now() + BATCH_LEASE_MS,
            updated_at: Date.now(),
          });
          await tx.put(batchKey(id), claimed);
          return claimed;
        }),
      ),
    // Keyword writes have already succeeded in preparePassage. Losing this local
    // checkpoint repeats those deterministic writes instead of losing work.
    prepare: (batch, payload) =>
      owned(batch, (row) => ({
        ...row,
        payload: JSON.stringify(Schema.decodeUnknownSync(BatchPayload)(payload)),
      })),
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
        state:
          error.retryAt !== undefined
            ? "pending"
            : !error.retryable || batch.attempts >= MAX_ATTEMPTS
              ? "failed"
              : "pending",
        attempts: error.retryAt !== undefined ? Math.max(0, row.attempts - 1) : row.attempts,
        last_error: error.operation,
        next_attempt_at: error.retryAt ?? Date.now() + retryDelay(batch.attempts),
        lease_token: null,
        lease_until: 0,
      })),
    retry: (id) =>
      call("DO.batchRetry", () =>
        storage.transaction(async (tx) => {
          const row = await readLocalBatch(tx, id);
          if (!row || row.state !== "failed" || (await tx.get("deletion"))) return false;
          await tx.put(
            batchKey(id),
            Schema.decodeUnknownSync(Batch)({
              ...row,
              state: "pending",
              attempts: 0,
              next_attempt_at: 0,
              last_error: null,
              lease_token: null,
              lease_until: 0,
              updated_at: Date.now(),
            }),
          );
          return true;
        }),
      ),
  };
};

// A completed receipt is sufficient: R2 has already committed its checkpoint.
// Never compact pending, leased, or failed batches; they need their replay payload.
export const compactCompletedBatch = (batch: Batch): Batch =>
  batch.state === "complete" ? { ...batch, payload: null } : batch;

const CompactionCursor = Schema.Union([
  Schema.String.check(Schema.isPattern(/^batch\/.+$/u)),
  Schema.Literal(true),
]);
export const COMPACTION_KEY = "completed-batch-compaction-v1";
export const compactCompletedBatches = (storage: ActorStorage) =>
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

export const DeletionItem = Schema.Struct({
  id: NonEmpty,
  embeddingKey: Schema.String.check(
    Schema.isMinLength("cache/embeddings/".length + 64 + ".json".length),
    Schema.isMaxLength("cache/embeddings/".length + 64 + ".json".length),
    Schema.isPattern(/^cache\/embeddings\/[a-f0-9]{64}\.json$/u),
  ),
});
const uniqueItems = Schema.makeFilter<ReadonlyArray<typeof DeletionItem.Type>>(
  (items) => new Set(items.map((item) => item.id)).size === items.length,
  { expected: "a cleanup manifest without duplicate passage IDs" },
);
export const DeletionItems = Schema.Array(DeletionItem).check(Schema.isMaxLength(20), uniqueItems);
const ActiveItems = Schema.NonEmptyArray(DeletionItem).check(Schema.isMaxLength(20), uniqueItems);
const DeletionFields = {
  transcript_id: NonEmpty,
  cursor: Schema.NullOr(NonEmpty),
  processed_passages: Counter,
  revision: Counter,
  attempts: Counter,
  next_attempt_at: Counter,
  last_error: Schema.NullOr(Schema.String),
  created_at: Counter,
  updated_at: Counter,
};
const EmptyPage = { items: Schema.Tuple([]), mutation_id: Schema.Null };
const ActivePage = { items: ActiveItems, mutation_id: NonEmpty };
export const Deletion = Schema.Union([
  Schema.Struct({ ...DeletionFields, ...EmptyPage, phase: Schema.Literal("discovering") }),
  Schema.Struct({
    ...DeletionFields,
    phase: Schema.Literal("vectors"),
    items: DeletionItems,
    mutation_id: Schema.Null,
  }),
  Schema.Struct({ ...DeletionFields, ...ActivePage, phase: Schema.Literal("confirming") }),
  Schema.Struct({ ...DeletionFields, ...ActivePage, phase: Schema.Literal("keywords") }),
  Schema.Struct({ ...DeletionFields, ...ActivePage, phase: Schema.Literal("cache") }),
  Schema.Struct({ ...DeletionFields, ...EmptyPage, phase: Schema.Literal("finalizing") }),
  Schema.Struct({
    ...DeletionFields,
    ...EmptyPage,
    phase: Schema.Literal("complete"),
    next_attempt_at: Schema.Literal(0),
    last_error: Schema.Null,
  }),
]).pipe(Schema.toTaggedUnion("phase"));
// Preserve the existing on-disk and RPC encoding while the engine uses parsed data.
export const StoredDeletion = Schema.Struct({
  ...DeletionFields,
  phase: DeletionPhase,
  items: Schema.fromJsonString(DeletionItems),
  mutation_id: Schema.NullOr(NonEmpty),
}).pipe(Schema.decodeTo(Deletion));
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
  deletedTranscripts: (ids: readonly string[]) => Effect.Effect<readonly string[], ServiceError>;
  get: (id: string) => Effect.Effect<Deletion | null, ServiceError>;
  embeddingsBlocked: (keys: readonly string[]) => Effect.Effect<readonly string[], ServiceError>;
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

export const initialDeletion = (id: string): typeof Deletion.cases.discovering.Type =>
  Schema.decodeUnknownSync(Deletion.cases.discovering)({
    transcript_id: id,
    phase: "discovering",
    cursor: null,
    items: [],
    mutation_id: null,
    processed_passages: 0,
    revision: 0,
    attempts: 0,
    next_attempt_at: 0,
    last_error: null,
    created_at: Date.now(),
    updated_at: Date.now(),
  });
export const readLocalDeletion = async (storage: Pick<ActorRecords, "get">) => {
  const raw = await storage.get("deletion");
  return raw === undefined ? null : Schema.decodeUnknownSync(StoredDeletion)(raw);
};
export type Lifecycle = Pick<typeof DeletionWriter.Service, "start" | "save" | "finish"> &
  Pick<typeof DeletionReader.Service, "get">;

const deletionTransitions: Record<Deletion["phase"], readonly Deletion["phase"][]> = {
  discovering: ["discovering", "vectors"],
  vectors: ["vectors", "confirming", "finalizing"],
  confirming: ["confirming", "keywords"],
  keywords: ["keywords", "cache"],
  cache: ["cache", "vectors"],
  finalizing: ["finalizing", "complete"],
  complete: ["complete"],
};
// Parse before commit, then enforce invariants that depend on the previous state.
const deletionCheckpoint = (current: Deletion, input: Deletion): Deletion => {
  const next = Schema.decodeUnknownSync(Deletion)(input);
  const pageFinished = current.phase === "cache" && next.phase === "vectors";
  const discovering = current.phase === "discovering";
  const loadingPage =
    current.phase === "vectors" && next.phase === "vectors" && current.items.length === 0;
  if (
    next.transcript_id !== current.transcript_id ||
    next.created_at !== current.created_at ||
    next.revision !== current.revision ||
    next.attempts < current.attempts ||
    !deletionTransitions[current.phase].includes(next.phase) ||
    next.processed_passages !==
      current.processed_passages + (pageFinished ? current.items.length : 0) ||
    (pageFinished && (next.items.length !== 0 || next.cursor !== current.items.at(-1)!.id)) ||
    (discovering &&
      next.phase === "vectors" &&
      (next.cursor !== null || next.items.length !== 0)) ||
    (!discovering && !pageFinished && next.cursor !== current.cursor) ||
    (!discovering &&
      !pageFinished &&
      !loadingPage &&
      (next.items.length !== current.items.length ||
        next.items.some(
          (item, index) =>
            item.id !== current.items[index]?.id ||
            item.embeddingKey !== current.items[index]?.embeddingKey,
        ))) ||
    (current.phase === next.phase && next.mutation_id !== current.mutation_id) ||
    (current.phase === "confirming" &&
      next.phase === "keywords" &&
      next.mutation_id !== current.mutation_id) ||
    (current.phase === "keywords" &&
      next.phase === "cache" &&
      next.mutation_id !== current.mutation_id)
  )
    throw new Error("Invalid deletion transition");
  return Schema.decodeUnknownSync(Deletion)({
    ...next,
    revision: current.revision + 1,
    updated_at: Date.now(),
  });
};

export const localDeletionState = (
  storage: ActorStorage,
  fence: (id: string) => Promise<void>,
): Lifecycle => ({
  get: () => call("DO.deletionRead", () => readLocalDeletion(storage)),
  start: (id) =>
    call("DO.deletionStart", async () => {
      const row = await storage.transaction(async (tx) => {
        const previous = await readLocalDeletion(tx);
        if (previous) return previous;
        const next = initialDeletion(id);
        await tx.put("deletion", Schema.encodeSync(StoredDeletion)(next));
        return next;
      });
      // An index fence, not workflow state. Applied asynchronously before cleanup.
      await fence(id);
      return row;
    }),
  save: (previous, next) =>
    call("DO.deletionSave", () =>
      storage.transaction(async (tx) => {
        const current = await readLocalDeletion(tx);
        if (current?.revision !== previous.revision) throw new Error("Deletion checkpoint changed");
        if (current.transcript_id !== previous.transcript_id)
          throw new Error("Deletion identity changed");
        await tx.put(
          "deletion",
          Schema.encodeSync(StoredDeletion)(deletionCheckpoint(current, next)),
        );
      }),
    ),
  finish: (id) =>
    call("DO.deletionFinish", async () => {
      const current = await readLocalDeletion(storage);
      if (
        !current ||
        current.transcript_id !== id ||
        (current.phase !== "finalizing" && current.phase !== "complete")
      )
        throw new Error("Deletion is not ready to finalize");
      // Local deletes are idempotent. Keep the deletion record permanently.
      for (;;) {
        const page = await storage.list({ prefix: "batch/", limit: 128 });
        if (!page.size) break;
        await storage.delete([...page.keys()]);
      }
      await storage.delete("latest-batch");
    }),
});
