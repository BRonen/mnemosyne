import { describe, expect, it } from "vitest";
import { Effect, Schema } from "effect";
import {
  queuedAction,
  startAction,
  begin,
  enqueue,
  observeAction,
  processorHealth,
  STALLED_ACTION_MS,
  ALARM_GRACE_MS,
} from "../src/server/processor-state/machine";
import {
  compactCompletedBatch,
  compactCompletedBatches,
  COMPACTION_KEY,
  Batch,
  BatchPayload,
  initialDeletion,
  Deletion,
  batchSummary,
  StoredDeletion,
  readLatestBatch,
} from "../src/server/query-engine/state";
import {
  MemoryStorage,
  testClock,
  expectFailure,
  expectRejectedWrite,
  actorFixture,
} from "./simulation";
import { uploadPresentation } from "../src/scripts/upload-status";
import { UploadStatusResponse } from "../src/shared/api-schemas";
import { Action, type Progress } from "../src/shared/processor";
import { inspectOutcome } from "../src/server/query-engine/processor";
import { jobKey } from "../src/server/query-engine/transcripts";
import { embedding, fixture } from "./fixture";

describe("lifecycle persistence boundaries", () => {
  const item = { id: "legacy-passage", embeddingKey: `cache/embeddings/${"a".repeat(64)}.json` };
  const legacy = {
    transcript_id: "00000000-0000-4000-8000-000000000001",
    phase: "discovering",
    cursor: null,
    items: "[]",
    mutation_id: null,
    processed_passages: 0,
    revision: 3,
    attempts: 1,
    next_attempt_at: 0,
    last_error: null,
    created_at: 100,
    updated_at: 200,
  };
  it.each([
    "discovering",
    "vectors",
    "confirming",
    "keywords",
    "cache",
    "finalizing",
    "complete",
  ] as const)(
    "reads legacy %s records without rewriting them and preserves the wire encoding",
    async (phase) => {
      const active = ["confirming", "keywords", "cache"].includes(phase);
      const raw = {
        ...legacy,
        phase,
        items: JSON.stringify(active ? [item] : []),
        mutation_id: active ? "legacy-vectorize-receipt" : null,
      };
      const { storage, lifecycle } = actorFixture();
      await storage.put("deletion", raw);

      const parsed = (await Effect.runPromise(lifecycle.get(legacy.transcript_id)))!;
      expect(parsed.items).toEqual(active ? [item] : []);
      expect(Schema.encodeSync(StoredDeletion)(parsed)).toEqual(raw);
      expect(await storage.get("deletion")).toEqual(raw);
    },
  );

  it.each([
    { phase: "unknown" },
    { transcript_id: "" },
    { items: "not JSON" },
    { items: "{}" },
    { phase: "vectors", items: "[{}]" },
    {
      phase: "vectors",
      items: JSON.stringify([{ ...item, embeddingKey: "transcripts/original.txt" }]),
    },
    {
      phase: "vectors",
      items: JSON.stringify([{ ...item, embeddingKey: `${item.embeddingKey}\n` }]),
    },
    { phase: "vectors", items: JSON.stringify([item, item]) },
    {
      phase: "vectors",
      items: JSON.stringify(Array.from({ length: 21 }, (_, i) => ({ ...item, id: String(i) }))),
    },
    { phase: "confirming", mutation_id: "receipt" },
    { phase: "cache", items: JSON.stringify([item]) },
    { phase: "complete", items: JSON.stringify([item]) },
    { phase: "complete", last_error: "R2.failed" },
    { phase: "complete", next_attempt_at: 1000 },
    ...[
      "revision",
      "attempts",
      "processed_passages",
      "next_attempt_at",
      "created_at",
      "updated_at",
    ].flatMap((field) =>
      [-1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1].map((value) => ({ [field]: value })),
    ),
  ])("rejects corrupt persisted state without resetting or finalizing it: %j", async (patch) => {
    const raw = { ...legacy, ...patch };
    const { storage, lifecycle, fence } = actorFixture();
    await storage.put("deletion", raw);
    await expectFailure(lifecycle.get(legacy.transcript_id), { operation: "DO.deletionRead" });
    await expectFailure(lifecycle.start(legacy.transcript_id), { operation: "DO.deletionStart" });
    await expectFailure(lifecycle.finish(legacy.transcript_id), { operation: "DO.deletionFinish" });
    expect(fence).not.toHaveBeenCalled();
    expect(await storage.get("deletion")).toEqual(raw);
  });

  it.each([
    { phase: "complete" },
    { phase: "cache", items: [item], mutation_id: "receipt" },
    { transcript_id: "different" },
    { created_at: 999 },
    { revision: 999 },
    { attempts: -1 },
    { attempts: 0.5 },
    { processed_passages: 1 },
    { phase: "vectors", items: [{}] },
    { phase: "vectors", cursor: "skip-a-page" },
  ])("rejects an invalid checkpoint before commit: %j", async (patch) => {
    const { storage, lifecycle } = actorFixture();

    const previous = await Effect.runPromise(lifecycle.start(legacy.transcript_id));
    // Exercise runtime callers as well as compile-time rejection of invalid variants.
    const candidate = { ...previous, ...patch } as Deletion;
    await expectRejectedWrite(storage, lifecycle.save(previous, candidate), {
      operation: "DO.deletionSave",
    });
  });

  it("retains an in-flight manifest until its page is completely removed", async () => {
    const { storage, lifecycle } = actorFixture();

    let current = await Effect.runPromise(lifecycle.start(legacy.transcript_id));
    const save = async (input: unknown) => {
      await Effect.runPromise(lifecycle.save(current, Schema.decodeUnknownSync(Deletion)(input)));
      current = (await Effect.runPromise(lifecycle.get(legacy.transcript_id)))!;
    };
    await save({ ...current, phase: "vectors" });
    await save({ ...current, items: [item] });
    await save({ ...current, phase: "confirming", mutation_id: "receipt" });
    for (const patch of [
      { items: [{ ...item, id: "replacement" }] },
      { cursor: "skipped" },
      { phase: "keywords", mutation_id: "different-receipt" },
      { processed_passages: 1 },
      { phase: "complete", items: [], mutation_id: null },
    ]) {
      await expectRejectedWrite(
        storage,
        lifecycle.save(current, { ...current, ...patch } as Deletion),
        {
          operation: "DO.deletionSave",
        },
      );
    }
    await save({ ...current, phase: "keywords" });
    await save({ ...current, phase: "cache" });
    await save({
      ...current,
      phase: "vectors",
      items: [],
      mutation_id: null,
      cursor: item.id,
      processed_passages: 1,
    });
    await save({ ...current, phase: "finalizing" });
    await Effect.runPromise(lifecycle.finish(legacy.transcript_id));
    await save({ ...current, phase: "complete" });
    storage.restart();
    expect(await Effect.runPromise(lifecycle.get(legacy.transcript_id))).toMatchObject({
      phase: "complete",
      processed_passages: 1,
    });
  });

  it.each([
    { phase: "discovering", patch: { attempts: 0 } },
    { phase: "discovering", patch: { phase: "vectors", items: [item] } },
    { phase: "vectors", patch: { items: [] } },
    { phase: "vectors", patch: { phase: "finalizing", items: [] } },
    { phase: "vectors", patch: { items: [{ ...item, id: "replacement" }] } },
    {
      phase: "vectors",
      patch: { items: [{ ...item, embeddingKey: `cache/embeddings/${"b".repeat(64)}.json` }] },
    },
    { phase: "vectors", patch: { phase: "keywords", mutation_id: "receipt" } },
    { phase: "confirming", patch: { mutation_id: "replacement" } },
    { phase: "confirming", patch: { items: [item, { ...item, id: "extra" }] } },
    { phase: "keywords", patch: { phase: "cache", mutation_id: "replacement" } },
    {
      phase: "cache",
      patch: { phase: "vectors", mutation_id: null, processed_passages: 1, cursor: item.id },
    },
    {
      phase: "cache",
      patch: {
        phase: "vectors",
        items: [],
        mutation_id: null,
        processed_passages: 1,
        cursor: "wrong-cursor",
      },
    },
    {
      phase: "cache",
      patch: {
        phase: "vectors",
        items: [],
        mutation_id: null,
        processed_passages: 0,
        cursor: item.id,
      },
    },
    { phase: "complete", patch: { phase: "vectors" } },
  ])(
    "preserves the checkpoint when cleanup data or ordering is changed: %j",
    async ({ phase, patch }) => {
      const { storage, lifecycle } = actorFixture();
      const hasPage = ["vectors", "confirming", "keywords", "cache"].includes(phase);
      const hasReceipt = ["confirming", "keywords", "cache"].includes(phase);
      const raw = {
        ...legacy,
        phase,
        items: JSON.stringify(hasPage ? [item] : []),
        mutation_id: hasReceipt ? "receipt" : null,
      };
      await storage.put("deletion", raw);

      const previous = (await Effect.runPromise(lifecycle.get(legacy.transcript_id)))!;
      // Both states parse individually; only the transition is invalid.
      const candidate = Schema.decodeUnknownSync(Deletion)({ ...previous, ...patch });
      await expectFailure(lifecycle.save(previous, candidate), { operation: "DO.deletionSave" });
      expect(await storage.get("deletion")).toEqual(raw);
    },
  );

  it("rejects stale and cross-transcript checkpoint writers", async () => {
    const { storage, lifecycle } = actorFixture();

    const previous = await Effect.runPromise(lifecycle.start(legacy.transcript_id));
    await Effect.runPromise(lifecycle.save(previous, previous));
    const current = (await Effect.runPromise(lifecycle.get(legacy.transcript_id)))!;
    for (const stale of [previous, { ...current, transcript_id: "another-transcript" }]) {
      await expectRejectedWrite(storage, lifecycle.save(stale, current), {
        operation: "DO.deletionSave",
      });
    }
  });

  it.each([
    "missing",
    "discovering",
    "vectors",
    "confirming",
    "keywords",
    "cache",
    "finalizing",
    "complete",
  ])("only finalizes the matching transcript after all cleanup phases: %s", async (phase) => {
    const { storage, outbox, lifecycle } = actorFixture();
    await Effect.runPromise(outbox.create(legacy.transcript_id, 0));
    const hasReceipt = ["confirming", "keywords", "cache"].includes(phase);
    if (phase !== "missing")
      await storage.put("deletion", {
        ...legacy,
        phase,
        items: JSON.stringify(hasReceipt ? [item] : []),
        mutation_id: hasReceipt ? "receipt" : null,
      });

    await expectRejectedWrite(storage, lifecycle.finish("another-transcript"), {
      operation: "DO.deletionFinish",
    });
    if (phase === "finalizing" || phase === "complete") {
      await Effect.runPromise(lifecycle.finish(legacy.transcript_id));
      await Effect.runPromise(lifecycle.finish(legacy.transcript_id));
      expect([...storage.values.keys()]).toEqual(["deletion"]);
    } else {
      await expectRejectedWrite(storage, lifecycle.finish(legacy.transcript_id), {
        operation: "DO.deletionFinish",
      });
    }
  });

  it.each([false, 1, {}, "", "jobs/not-a-batch"])(
    "rejects a malformed compaction cursor: %j",
    async (cursor) => {
      const storage = new MemoryStorage();
      await storage.put(COMPACTION_KEY, cursor);
      await expect(compactCompletedBatches(storage)).rejects.toThrow();
      expect(await storage.get(COMPACTION_KEY)).toEqual(cursor);
    },
  );
  it.each([false, 1, {}, ""])("rejects a malformed latest-batch pointer: %j", async (pointer) => {
    const storage = new MemoryStorage();
    await storage.put("latest-batch", pointer);
    await expect(readLatestBatch(storage)).rejects.toThrow();
  });
  it.each([-1, 0.5, Infinity, Number.MAX_SAFE_INTEGER + 1])(
    "does not commit an invalid batch offset: %s",
    async (offset) => {
      const { storage, outbox } = actorFixture();
      await expectFailure(outbox.create("owner", offset), { operation: "DO.batchCreate" });
      expect(storage.values.size).toBe(0);
    },
  );

  it.each([
    "",
    "a".repeat(63),
    "a".repeat(65),
    "A".repeat(64),
    "g".repeat(64),
    `prefix-${"a".repeat(64)}`,
    `${"a".repeat(64)}-suffix`,
    `${"a".repeat(64)}\n`,
  ])("rejects malformed vector IDs before replacing a prepared manifest: %j", async (id) => {
    const { storage, outbox } = actorFixture();
    const batch = await Effect.runPromise(outbox.create("owner", 0));
    const claimed = (await Effect.runPromise(outbox.claim(batch.id)))!;
    const valid = Schema.decodeUnknownSync(BatchPayload)({
      checkpoint: {
        id: "owner",
        source: "call.txt",
        sizeBytes: 10,
        uploadExpiresAt: 1000,
        status: "processing",
        nextByte: 10,
        chunkIndex: 1,
      },
      vectors: [{ id: "a".repeat(64), values: embedding() }],
    });
    await Effect.runPromise(outbox.prepare(claimed, valid));
    const invalid = { ...valid, vectors: [{ ...valid.vectors[0]!, id }] };
    await expectRejectedWrite(storage, outbox.prepare(claimed, invalid), {
      operation: "DO.batchWrite",
    });
  });
});

const progress: Progress = { kind: "indexing", phase: "embedding" };
const id = "a".repeat(64);
const queued = queuedAction(progress, 100);
const running = observeAction(queued, startAction(queued, progress, 200), 200);
const machine = begin(enqueue(null, { kind: "watch", transcriptId: id }, 100), 200);
const job = (actions: readonly Action[]) =>
  Schema.decodeUnknownSync(UploadStatusResponse)({
    processor: { status: "running", nextAttemptAt: 1000, actions },
    transcriptId: id,
    source: "Example",
    status: "processing",
    indexedPassages: 4,
    nextByte: 500,
    sizeBytes: 1000,
  });

describe("observable processor outcomes", () => {
  const now = 10000;
  const progress: Progress = { kind: "indexing", phase: "embedding" };

  it.each([
    {
      name: "completed",
      phase: "complete",
      error: null,
      retryAt: 0,
      nextAt: null,
      expected: { status: "succeeded", completedAt: now },
    },
    {
      name: "capacity",
      phase: "vectors",
      error: "Admission.capacity",
      retryAt: 12000,
      nextAt: 13000,
      expected: { status: "waiting", reason: "capacity", nextAttemptAt: 12000 },
    },
    {
      name: "failed step",
      phase: "cache",
      error: "R2.delete",
      retryAt: 14000,
      nextAt: 15000,
      expected: { status: "retrying", error: "R2.delete", nextAttemptAt: 14000 },
    },
    {
      name: "visibility delay",
      phase: "confirming",
      error: null,
      retryAt: 11000,
      nextAt: 11000,
      expected: { status: "waiting", reason: "vector_visibility", nextAttemptAt: 11000 },
    },
    {
      name: "visibility due",
      phase: "confirming",
      error: null,
      retryAt: now,
      nextAt: now + 1,
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: now + 1 },
    },
    {
      name: "ordinary next step",
      phase: "vectors",
      error: null,
      retryAt: 11000,
      nextAt: 12000,
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: 12000 },
    },
    {
      name: "no scheduled time",
      phase: "cache",
      error: null,
      retryAt: 0,
      nextAt: null,
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: now },
    },
  ] as const)(
    "reports deletion $name ahead of indexing state",
    async ({ phase, error, retryAt, nextAt, expected }) => {
      testClock(now);

      const f = fixture();
      f.deletions.set(
        id,
        Schema.decodeUnknownSync(Deletion)({
          ...initialDeletion(id),
          phase,
          last_error: error,
          next_attempt_at: retryAt,
          ...(["confirming", "keywords", "cache"].includes(phase)
            ? {
                items: [{ id: "passage", embeddingKey: `cache/embeddings/${"a".repeat(64)}.json` }],
                mutation_id: "receipt",
              }
            : {}),
        }),
      );
      const actual = await f.execute(inspectOutcome(id, nextAt, progress));
      const deletionProgress = { kind: "deletion", phase };
      expect(actual).toEqual({
        progress: deletionProgress,
        state: {
          ...(expected.status === "succeeded" ? {} : { progress: deletionProgress }),
          ...expected,
        },
      });
    },
  );

  it.each([
    {
      name: "pending without errors",
      state: "pending",
      error: null,
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: 15000 },
    },
    {
      name: "capacity wait",
      state: "pending",
      error: "Admission.capacity",
      expected: { status: "waiting", reason: "capacity", nextAttemptAt: 12000 },
    },
    {
      name: "retry",
      state: "pending",
      error: "AI.embed",
      expected: { status: "retrying", error: "AI.embed", nextAttemptAt: 12000 },
    },
    {
      name: "lease",
      state: "leased",
      error: "Admission.capacity",
      expected: { status: "waiting", reason: "lease", nextAttemptAt: 15000 },
    },
    {
      name: "failed batch",
      state: "failed",
      error: "AI.embed",
      expected: { status: "failed", error: "AI.embed", failedAt: now },
    },
    {
      name: "failed batch without diagnostics",
      state: "failed",
      error: null,
      expected: { status: "failed", error: "Indexing.failed", failedAt: now },
    },
  ] as const)("reports indexing $name", async ({ state, error, expected }) => {
    testClock(now);

    const f = fixture();
    const uploaded = await f.upload("A transcript with observable progress.");
    const batch = await Effect.runPromise(f.outbox.create(uploaded.id, 0));
    f.batches.set(
      batch.id,
      Schema.decodeUnknownSync(Batch)({
        ...batch,
        state,
        last_error: error,
        next_attempt_at: 12000,
        ...(state === "leased" ? { lease_token: "owner", lease_until: 16000, attempts: 1 } : {}),
      }),
    );
    expect(await f.execute(inspectOutcome(uploaded.id, 15000, progress))).toEqual({
      progress,
      state: { progress, ...expected },
    });
  });

  it.each([
    {
      status: "submitted",
      nextAt: null,
      observed: progress,
      expected: { status: "succeeded", completedAt: now },
    },
    {
      status: "submitted",
      nextAt: 15000,
      observed: progress,
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: 15000 },
    },
    {
      status: "waiting",
      nextAt: null,
      observed: { kind: "indexing", phase: "waiting_for_upload" },
      expected: { status: "waiting", reason: "upload", nextAttemptAt: now },
    },
    {
      status: "failed",
      nextAt: null,
      observed: progress,
      expected: { status: "failed", error: "missing original", failedAt: now },
    },
    {
      status: "processing",
      nextAt: 15000,
      observed: { kind: "retry", phase: "resetting_batch", batchId: id },
      expected: { status: "waiting", reason: "next_step", nextAttemptAt: 15000 },
    },
  ] as const)(
    "reports job $status at $nextAt without a batch",
    async ({ status, nextAt, observed, expected }) => {
      testClock(now);

      const f = fixture();
      const uploaded = await f.upload("A job can exist without a current batch.");
      f.putJson(jobKey(uploaded.id), {
        ...f.json(jobKey(uploaded.id)),
        status,
        error: "missing original",
      });
      const actualProgress =
        observed.kind === "indexing" ? observed : { kind: "indexing", phase: "preparing" };
      expect(await f.execute(inspectOutcome(uploaded.id, nextAt, observed))).toEqual({
        progress: actualProgress,
        state: {
          ...(expected.status === "succeeded" ? {} : { progress: actualProgress }),
          ...expected,
        },
      });
    },
  );

  it("fails explicitly when status cannot read the job", async () => {
    const f = fixture();
    const result = await f.execute(inspectOutcome(id, null, progress).pipe(Effect.flip));
    expect(result).toMatchObject({ operation: "R2.missingJob" });
  });
});

describe("operational state", () => {
  it("counts active phase time, excluding retry waits and duplicate observations", () => {
    const retry = observeAction(
      running,
      {
        ...running,
        updatedAt: 300,
        state: { status: "retrying", progress, error: "AI.embed", nextAttemptAt: 900 },
      },
      300,
    );
    expect(retry.metrics?.phaseDurationsMs.embedding).toBe(100);
    expect(retry.metrics?.retries).toBe(1);
    const duplicate = observeAction(retry, retry, 500);
    expect(duplicate.metrics).toEqual(retry.metrics);
    const resumed = observeAction(retry, startAction(retry, progress, 900), 900);
    const stillWaiting = observeAction(resumed, { ...resumed, state: retry.state }, 900);
    expect(stillWaiting.metrics?.retries).toBe(1);
    const failed = observeAction(
      resumed,
      {
        ...resumed,
        updatedAt: 1000,
        state: { status: "failed", progress, error: "AI.invalidEmbedding", failedAt: 1000 },
      },
      1000,
    );
    expect(failed.metrics?.phaseDurationsMs.embedding).toBe(200);
    expect(failed.metrics?.failures).toBe(1);
    expect(Schema.decodeUnknownSync(Action)(failed)).toEqual(failed);
  });

  it("reports stalled work even when its watchdog is still being rescheduled", () => {
    const now = 200 + STALLED_ACTION_MS + 1;
    expect(processorHealth(machine, [running], now + 1000, now).issues).toEqual([
      { kind: "action_stalled", action: "indexing", since: 200 },
    ]);
    expect(processorHealth(machine, [running], null, 1000).issues[0]?.kind).toBe("missing_alarm");
    expect(processorHealth(machine, [running], 500, 501 + ALARM_GRACE_MS).issues[0]?.kind).toBe(
      "alarm_overdue",
    );
  });

  it("does not flag a scheduled backoff or a legitimate upload wait as stalled", () => {
    const now = STALLED_ACTION_MS * 2;
    const retry: Action = {
      ...running,
      state: { status: "retrying", progress, error: "AI.embed", nextAttemptAt: now + 1000 },
    };
    expect(processorHealth(machine, [retry], now + 1000, now).status).toBe("healthy");
    expect(processorHealth(machine, [retry], now + 1000, now + 1000).status).toBe("healthy");
    const upload: Action = {
      ...running,
      state: {
        status: "waiting",
        progress: { kind: "indexing", phase: "waiting_for_upload" },
        reason: "upload",
        nextAttemptAt: now,
      },
    };
    expect(processorHealth(machine, [upload], now, now).status).toBe("healthy");
    expect(processorHealth(null, [], null, now).status).toBe("healthy");
  });

  it("excludes long capacity waits when detecting stalled work after admission resumes", () => {
    const nextAttemptAt = STALLED_ACTION_MS * 2;
    const waiting = observeAction(
      running,
      {
        ...running,
        state: { status: "waiting", progress, reason: "capacity", nextAttemptAt },
      },
      300,
    );
    expect(waiting.metrics?.retries).toBe(0);
    expect(processorHealth(machine, [waiting], nextAttemptAt, nextAttemptAt).status).toBe(
      "healthy",
    );
    const resumed = observeAction(
      waiting,
      { ...waiting, state: { status: "running", progress, startedAt: nextAttemptAt } },
      nextAttemptAt,
    );
    expect(
      processorHealth(machine, [resumed], nextAttemptAt + 60000, nextAttemptAt + 1).status,
    ).toBe("healthy");
    expect(
      processorHealth(
        machine,
        [resumed],
        nextAttemptAt + STALLED_ACTION_MS + 60000,
        nextAttemptAt + STALLED_ACTION_MS + 1,
      ).status,
    ).toBe("stuck");
  });

  it("preserves replay payloads until the batch is complete", () => {
    const batch: Batch = {
      id,
      job_id: id,
      start_byte: 0,
      state: "complete",
      payload: "saved vectors",
      attempts: 2,
      next_attempt_at: 0,
      lease_token: null,
      lease_until: 0,
      mutation_id: "receipt",
      last_error: null,
      created_at: 100,
      updated_at: 200,
    };
    expect(compactCompletedBatch(batch)).toEqual({ ...batch, payload: null });
    for (const state of ["pending", "leased", "failed"] as const) {
      const pending = Schema.decodeUnknownSync(Batch)({
        ...batch,
        state,
        ...(state === "leased" ? { lease_token: "lease", lease_until: 500 } : {}),
      });
      expect(compactCompletedBatch(pending)).toBe(pending);
    }
  });

  it.each(["none", "before", "after"] as const)(
    "resumes paged payload compaction with a %s-commit failure",
    async (failure) => {
      let armed = false;
      const storage = new MemoryStorage(async (_label, commit) => {
        if (!armed) return commit();
        armed = false;
        if (failure === "before") throw new Error("commit failed");
        await commit();
        throw new Error("commit acknowledgement lost");
      });
      const batches: Batch[] = Array.from({ length: 35 }, (_, index) => ({
        id: String(index).padStart(3, "0"),
        job_id: id,
        start_byte: index * 100,
        state: index === 31 ? "pending" : index === 32 ? "failed" : "complete",
        payload: index === 34 ? null : `replay payload ${index}`,
        attempts: 2,
        next_attempt_at: 0,
        lease_token: null,
        lease_until: 0,
        mutation_id: "receipt",
        last_error: null,
        created_at: 100,
        updated_at: 200,
      }));
      await storage.put(Object.fromEntries(batches.map((batch) => [`batch/${batch.id}`, batch])));
      await storage.put("unrelated", { payload: "keep" });
      armed = failure !== "none";
      if (armed) {
        await expect(compactCompletedBatches(storage)).rejects.toThrow();
        storage.restart();
        expect(await storage.get(COMPACTION_KEY)).toBe(
          failure === "after" ? "batch/031" : undefined,
        );
        expect((await storage.get<Batch>("batch/000"))?.payload).toBe(
          failure === "after" ? null : "replay payload 0",
        );
      }
      if (failure !== "after") {
        expect(await compactCompletedBatches(storage)).toEqual({ complete: false, compacted: 31 });
        expect(await storage.get(COMPACTION_KEY)).toBe("batch/031");
      }
      expect(await compactCompletedBatches(storage)).toEqual({ complete: true, compacted: 1 });
      expect(await storage.get(COMPACTION_KEY)).toBe(true);
      for (const batch of batches) {
        expect(await storage.get(`batch/${batch.id}`)).toEqual({
          ...batch,
          payload: batch.state === "complete" ? null : batch.payload,
        });
      }
      expect(await storage.get("unrelated")).toEqual({ payload: "keep" });
      expect(await compactCompletedBatches(storage)).toEqual({ complete: true, compacted: 0 });
    },
  );

  it("shows retry and removal ahead of stale top-level indexing status", () => {
    const retry = queuedAction({ kind: "retry", phase: "resetting_batch", batchId: id }, 300);
    expect(uploadPresentation({ ...job([retry]), status: "failed" }).terminal).toBe(false);
    const deletion = queuedAction({ kind: "deletion", phase: "discovering" }, 300);
    const value = uploadPresentation({ ...job([running, deletion]), status: "submitted" });
    expect(value.message).toContain("Removal queued");
    expect(value.terminal).toBe(false);
    expect(value.details.join(" ")).toContain("Generating embeddings");
  });

  it("shows committed passages as ready while deletion takes precedence", () => {
    const completed: Action = { ...running, state: { status: "succeeded", completedAt: 500 } };
    expect(uploadPresentation(job([completed])).message).toContain("Ready to search.");
    const removed: Action = {
      ...queuedAction({ kind: "deletion", phase: "complete" }, 300),
      state: { status: "succeeded", completedAt: 600 },
    };
    const value = uploadPresentation(job([completed, removed]));
    expect(value.message).toContain("original transcript has been retained");
    expect(value.terminal).toBe(true);
  });
});

describe("persisted batch variants", () => {
  const row = {
    id,
    job_id: id,
    start_byte: 0,
    payload: null,
    attempts: 1,
    next_attempt_at: 0,
    mutation_id: null,
    last_error: null,
    created_at: 100,
    updated_at: 200,
    state: "leased",
    lease_token: "owner",
    lease_until: 300,
  };
  it.each([
    { lease_token: null },
    { lease_token: "" },
    { lease_until: 0 },
    { lease_until: Number.NaN },
    { attempts: 0 },
    { state: "pending" },
    { state: "complete" },
    { state: "failed" },
  ])("rejects invalid ownership at the storage boundary: %j", (patch) => {
    expect(() => Schema.decodeUnknownSync(Batch)({ ...row, ...patch })).toThrow();
  });
  it("reads existing rows without changing field names or discarding replay payloads", () => {
    expect(Schema.decodeUnknownSync(Batch)(row)).toEqual(row);
    for (const state of ["pending", "failed", "complete"]) {
      const stored = {
        ...row,
        state,
        lease_token: null,
        lease_until: 0,
        payload: "legacy payload",
      };
      expect(Schema.decodeUnknownSync(Batch)(stored)).toEqual(stored);
    }
  });
  it.each([
    { state: "pending", payload: null, prepared: false, payloadRetained: false },
    { state: "pending", payload: "saved vectors", prepared: true, payloadRetained: true },
    { state: "complete", payload: null, prepared: true, payloadRetained: false },
    { state: "complete", payload: "legacy vectors", prepared: true, payloadRetained: true },
  ] as const)(
    "distinguishes prepared status from retained payloads: %j",
    ({ state, payload, prepared, payloadRetained }) => {
      const batch = Schema.decodeUnknownSync(Batch)({
        ...row,
        state,
        payload,
        lease_token: null,
        lease_until: 0,
      });
      expect(batchSummary(batch)).toMatchObject({ status: state, prepared, payloadRetained });
    },
  );
});
