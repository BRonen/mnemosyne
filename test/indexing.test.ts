import { testClock, expectFailure } from "./simulation";
import { Effect, Layer, Schema } from "effect";
import { describe, expect, it, vi } from "vitest";
import { ServiceError } from "../src/server/query-engine/model";
import {
  runTranscriptStep,
  deliverBatch,
  applyIntent,
  processTranscript,
} from "../src/server/query-engine/processor";
import { ObjectStore } from "../src/server/query-engine/services";
import { jobKey, pendingKey } from "../src/server/query-engine/transcripts";
import { fixture } from "./fixture";
import { Outbox, Batch, initialDeletion } from "../src/server/query-engine/state";
import { progressLayer } from "../src/server/query-engine/coordination";
import type { Progress } from "../src/shared/processor";

describe("alarm scheduling and recovery boundaries", () => {
  it.each([
    { state: "pending", due: 9999, expected: 10001 },
    { state: "pending", due: 10000, expected: 10001 },
    { state: "pending", due: 15000, expected: 15000 },
    { state: "leased", due: 9999, expected: 10001 },
    { state: "leased", due: 10000, expected: 10001 },
    { state: "leased", due: 15000, expected: 15000 },
    { state: "failed", due: 15000, expected: null },
  ] as const)("schedules a $state batch due at $due", async ({ state, due, expected }) => {
    testClock(10000);

    const f = fixture();
    const upload = await f.upload("Concurrent recovery must preserve the alarm.");
    const batch = await Effect.runPromise(f.outbox.create(upload.id, 0));
    f.batches.set(
      batch.id,
      Schema.decodeUnknownSync(Batch)({
        ...batch,
        state,
        next_attempt_at: due,
        ...(state === "leased"
          ? { lease_token: "another-owner", lease_until: due, attempts: 1 }
          : {}),
      }),
    );
    const overrides = Layer.succeed(Outbox, { ...f.outbox, claim: () => Effect.succeed(null) });
    expect(await f.execute(runTranscriptStep(upload.id), overrides)).toBe(expected);
    expect(f.embed).not.toHaveBeenCalled();
  });

  it.each(["waiting", "processing", "submitted", "failed"] as const)(
    "schedules or retires a $status job without an original",
    async (status) => {
      testClock(10000);

      const f = fixture();
      const upload = await f.upload("No original is available yet.");
      f.putJson(pendingKey(upload.id), {});
      f.objects.delete(upload.key);
      f.putJson(jobKey(upload.id), { ...f.json(jobKey(upload.id)), status });
      const terminal = status === "submitted" || status === "failed";
      expect(await f.execute(runTranscriptStep(upload.id))).toBe(
        terminal ? null : status === "waiting" ? 15000 : 10001,
      );
      expect(f.objects.has(pendingKey(upload.id))).toBe(!terminal);
      expect(f.embed).not.toHaveBeenCalled();
    },
  );

  it.each([0, 1])(
    "expires an absent upload only after its grace period: +%i ms",
    async (offset) => {
      const f = fixture();
      const upload = await f.upload("An upload deadline must be respected.");
      const job = f.json(jobKey(upload.id));
      f.putJson(pendingKey(upload.id), {});
      f.objects.delete(upload.key);
      testClock(job.uploadExpiresAt + 3600000 + offset);

      await f.execute(runTranscriptStep(upload.id));
      expect(f.json(jobKey(upload.id)).status).toBe(offset === 0 ? "waiting" : "failed");
      expect(f.objects.has(pendingKey(upload.id))).toBe(offset === 0);
    },
  );

  it("refuses a retry belonging to another transcript without resetting it", async () => {
    const f = fixture();
    const batch = await Effect.runPromise(f.outbox.create("owner", 0));
    f.batches.set(batch.id, {
      ...batch,
      state: "failed",
      attempts: 8,
      lease_token: null,
      lease_until: 0,
    });
    const result = await f.execute(
      applyIntent({ kind: "retry", transcriptId: "other", batchId: batch.id }).pipe(Effect.flip),
    );
    expect(result).toMatchObject({ operation: "Processor.batchOwner", retryable: false });
    expect(f.batches.get(batch.id)?.attempts).toBe(8);
    await f.execute(applyIntent({ kind: "retry", transcriptId: "owner", batchId: "missing" }));
  });

  it.each([
    "missing job",
    "failed job",
    "checkpoint behind batch",
    "missing original",
    "exhausted attempts",
  ])("keeps delivery safe with %s", async (scenario) => {
    const f = fixture();
    const upload = await f.upload("Never advance a checkpoint from an invalid delivery.");
    const batch = await Effect.runPromise(
      f.outbox.create(upload.id, scenario === "checkpoint behind batch" ? 1 : 0),
    );
    if (scenario === "missing job") f.objects.delete(jobKey(upload.id));
    if (scenario === "failed job")
      f.putJson(jobKey(upload.id), { ...f.json(jobKey(upload.id)), status: "failed" });
    if (scenario === "missing original") f.objects.delete(upload.key);
    if (scenario === "exhausted attempts") f.batches.set(batch.id, { ...batch, attempts: 8 });
    await f.execute(deliverBatch(batch.id));
    const error =
      scenario === "missing job"
        ? "R2.missingJob"
        : scenario === "missing original"
          ? "R2.missingTranscript"
          : scenario === "exhausted attempts"
            ? "Batch.attemptsExhausted"
            : "Batch.checkpointConflict";
    expect(f.batches.get(batch.id)).toMatchObject({
      state: scenario === "missing original" ? "pending" : "failed",
      last_error: error,
    });
    expect(f.upsert).not.toHaveBeenCalled();
    expect(f.embed).not.toHaveBeenCalled();
  });

  it("removes a deleted transcript's pending marker without starting processing", async () => {
    const f = fixture();
    const upload = await f.upload("Deleted work should not be queued again.");
    f.putJson(pendingKey(upload.id), {});
    await Effect.runPromise(f.deletionService.start(upload.id));
    await f.execute(processTranscript(upload.id));
    expect(f.objects.has(pendingKey(upload.id))).toBe(false);
    expect(f.objects.has(upload.key)).toBe(true);
    expect(f.embed).not.toHaveBeenCalled();
  });
});

describe("per-transcript indexing", () => {
  it("bounds R2 reads and reports progress and submission latency across batches", async () => {
    const time = vi.spyOn(Date, "now").mockReturnValue(10000);
    const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
    try {
      const f = fixture();
      const upload = await f.upload("User: Discuss database deployment details.\n".repeat(800));
      log.mockClear();
      const phases: Progress[] = [];
      const read = vi.fn(f.store.read);
      const overrides = Layer.mergeAll(
        progressLayer((phase) => phases.push(phase)),
        Layer.succeed(ObjectStore, {
          ...f.store,
          read,
          head: (key) =>
            f.store
              .head(key)
              .pipe(Effect.map((head) => (head ? { ...head, uploadedAt: 9000 } : null))),
        }),
      );
      for (let step = 0; step < 30; step++) {
        await f.execute(runTranscriptStep(upload.id), overrides);
        const job = f.json(jobKey(upload.id));
        if (job.status === "submitted") break;
        expect(job.submittedAt).toBeUndefined();
      }
      const job = f.json(jobKey(upload.id));
      expect(job).toMatchObject({ status: "submitted", uploadedAt: 9000, submittedAt: 10000 });
      const ranges = read.mock.calls
        .filter(([key]) => key === upload.key)
        .map(([, range]) => range!);
      expect(ranges.length).toBeGreaterThan(4);
      for (const range of ranges) {
        expect(range.length).toBeLessThanOrEqual(16384);
        expect(range.offset + range.length).toBeLessThanOrEqual(upload.bytes.length);
      }
      expect(phases).toEqual(
        expect.arrayContaining([
          { kind: "indexing", phase: "preparing" },
          { kind: "indexing", phase: "embedding" },
          { kind: "indexing", phase: "submitting_vectors" },
          { kind: "indexing", phase: "checkpointing" },
        ]),
      );
      expect(log).toHaveBeenCalledExactlyOnceWith({
        event: "indexing.submitted",
        transcriptId: upload.id,
        passages: job.chunkIndex,
        uploadToSubmissionMs: 1000,
      });
    } finally {
      time.mockRestore();
      log.mockRestore();
    }
  });

  it("completes whitespace-only input without generating embeddings", async () => {
    const f = fixture();
    const upload = await f.upload(" \n\t ");
    await f.poll();
    expect(f.json(jobKey(upload.id))).toMatchObject({
      status: "submitted",
      chunkIndex: 0,
      nextByte: upload.bytes.length,
    });
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.upsert).not.toHaveBeenCalled();
  });

  it("keeps the receipt and payload when R2 rejects a checkpoint compare-and-swap", async () => {
    const f = fixture();
    const upload = await f.upload("An R2 conflict must keep the accepted receipt replayable.");
    const overrides = Layer.succeed(ObjectStore, {
      ...f.store,
      write: (key, value, condition) =>
        key === jobKey(upload.id) ? Effect.succeed(null) : f.store.write(key, value, condition),
    });
    await f.execute(runTranscriptStep(upload.id), overrides);
    expect(f.batchFor(upload.id)).toMatchObject({
      state: "pending",
      last_error: "Batch.checkpointConflict",
      mutation_id: "mutation-1",
      payload: expect.any(String),
    });
    expect(f.json(jobKey(upload.id)).nextByte).toBe(0);
    f.retryPending();
    await f.poll();
    expect(f.batchFor(upload.id)?.state).toBe("complete");
    expect(f.upsert).toHaveBeenCalledTimes(1);
    expect(f.embed).toHaveBeenCalledTimes(1);
  });

  it("stops before inference when deletion begins during passage staging", async () => {
    const f = fixture();
    const upload = await f.upload("Do not generate embeddings after deletion is observed.");
    f.keywordUpsert.mockImplementationOnce(() =>
      Effect.sync(() => {
        f.deletions.set(upload.id, initialDeletion(upload.id));
      }),
    );
    await f.poll();
    expect(f.batchFor(upload.id)).toMatchObject({
      state: "failed",
      last_error: "Indexing.transcriptDeleted",
    });
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.upsert).not.toHaveBeenCalled();
  });

  it.each(["submitted", "failed"] as const)(
    "does not create another batch for a terminal %s job",
    async (status) => {
      const f = fixture();
      const upload = await f.upload("Terminal jobs must not restart processing.");
      f.putJson(jobKey(upload.id), { ...f.json(jobKey(upload.id)), status });
      f.putJson(pendingKey(upload.id), {});
      await f.execute(processTranscript(upload.id));
      expect(f.batches.size).toBe(0);
      expect(f.objects.has(pendingKey(upload.id))).toBe(false);
      expect(f.embed).not.toHaveBeenCalled();
    },
  );

  it("reports a missing job before processing", async () => {
    const f = fixture();
    await expectFailure(processTranscript("missing").pipe(Effect.provide(f.layer)), {
      operation: "R2.missingJob",
    });
  });

  it("retries if the original disappears between metadata and range reads", async () => {
    const f = fixture();
    const upload = await f.upload("The original can disappear after the metadata read.");
    const overrides = Layer.succeed(ObjectStore, {
      ...f.store,
      read: (key, range) => (key === upload.key ? Effect.succeed(null) : f.store.read(key, range)),
    });
    await f.execute(runTranscriptStep(upload.id), overrides);
    expect(f.batchFor(upload.id)).toMatchObject({
      state: "pending",
      last_error: "R2.missingTranscript",
    });
    expect(f.embed).not.toHaveBeenCalled();
  });
  it.each([1, 800])(
    "reconciles lost DO completion after R2 commits a checkpoint (%i lines)",
    async (lines) => {
      const f = fixture();
      const upload = await f.upload(
        "An acknowledged checkpoint must retain its recovery alarm.\n".repeat(lines),
      );
      const retryAt = await f.execute(
        runTranscriptStep(upload.id),
        Layer.succeed(Outbox, {
          ...f.outbox,
          complete: () => Effect.fail(ServiceError({ operation: "DO.outboxComplete" })),
        }),
      );
      expect(f.json(jobKey(upload.id)).status).toBe(lines === 1 ? "submitted" : "processing");
      expect(f.batchFor(upload.id)?.state).toBe("pending");
      expect(retryAt).toBeGreaterThan(Date.now());
      const embeddings = f.embed.mock.calls.length;
      expect(embeddings).toBeGreaterThan(0);
      f.retryPending();
      await f.poll();
      expect(f.batchFor(upload.id)?.state).toBe("complete");
      expect(f.upsert).toHaveBeenCalledTimes(1);
      expect(f.embed).toHaveBeenCalledTimes(embeddings);
      const before = Date.now();
      const next = await f.execute(runTranscriptStep(upload.id));
      if (lines === 1) expect(next).toBeNull();
      else expect(next).toBeGreaterThan(before);
    },
  );

  it("reports the mutation receipt without claiming accepted vectors are already searchable", async () => {
    const f = fixture();
    const uploaded = await f.upload("User: We selected SQLite.");
    // Cloudflare acknowledges the mutation before the search index reflects it.
    f.upsert.mockImplementationOnce(() => Effect.succeed("pending-mutation"));
    await f.poll();
    expect(f.json(jobKey(uploaded.id))).toMatchObject({
      status: "submitted",
      chunkIndex: 1,
      lastVectorMutationId: "pending-mutation",
    });
    expect(f.indexed.size).toBe(0);
    expect(f.keywords.size).toBe(1);
  });

  it("resumes across bounded ticks and leaves completed jobs alone", async () => {
    const f = fixture();
    const uploaded = await f.upload(
      "User: Discuss the database and deployment details.\n".repeat(800),
    );
    await f.poll();
    expect(f.indexed.size).toBe(4);
    expect(f.json(jobKey(uploaded.id))).toMatchObject({ status: "processing", chunkIndex: 4 });
    for (let i = 0; i < 20 && f.json(jobKey(uploaded.id)).status !== "submitted"; i++)
      await f.poll();
    expect(f.json(jobKey(uploaded.id)).status).toBe("submitted");
    const calls = f.embed.mock.calls.length;
    await f.poll();
    expect(f.embed.mock.calls.length).toBe(calls);
    const docs = [...f.stored.values()];
    expect(docs.map((doc) => doc.chunkIndex)).toEqual(docs.map((_, index) => index));
    for (const doc of docs)
      expect(
        new TextDecoder().decode(
          uploaded.bytes.slice(doc.reference!.startByte, doc.reference!.endByte),
        ),
      ).toBe(doc.text);
  });
  it("retries vector failure without advancing or duplicating a passage", async () => {
    const f = fixture();
    const uploaded = await f.upload("User: We selected SQLite.");
    f.upsert.mockImplementationOnce(() =>
      Effect.fail(ServiceError({ operation: "Postgres.publishPassages" })),
    );
    await f.poll();
    expect(f.json(jobKey(uploaded.id)).nextByte).toBe(0);
    expect(f.stored.size).toBe(1);
    expect(f.indexed.size).toBe(0);
    f.retryPending();
    await f.poll();
    expect(f.stored.size).toBe(1);
    expect(f.indexed.size).toBe(1);
    expect(f.json(jobKey(uploaded.id)).status).toBe("submitted");
  });
  it("keeps jobs pending on AI failure", async () => {
    const f = fixture();
    const uploaded = await f.upload("Database discussion.");
    f.embed.mockImplementationOnce(() => Effect.fail(ServiceError({ operation: "AI.embed" })));
    await f.poll();
    expect(f.watches.has(uploaded.id)).toBe(true);
    expect(f.keywords.size).toBe(1);
    expect(f.upsert).not.toHaveBeenCalled();
    f.retryPending();
    await f.poll();
    expect(f.json(jobKey(uploaded.id)).status).toBe("submitted");
  });
  it("does not submit a vector if saving its passage fails", async () => {
    const f = fixture();
    await f.upload("Database discussion.");
    f.put.mockImplementationOnce(() => Effect.fail(ServiceError({ operation: "R2.put" })));
    await f.poll();
    expect(f.upsert).not.toHaveBeenCalled();
  });
  it("processes a ready upload independently of another missing upload", async () => {
    const f = fixture();
    const waiting = await f.upload("Never arrived.");
    const ready = await f.upload("Ready transcript.");
    f.objects.delete(waiting.key);
    await f.poll();
    expect(f.json(jobKey(ready.id)).status).toBe("submitted");
    expect(f.json(jobKey(waiting.id)).status).toBe("waiting");
  });
  it("marks expired missing uploads and invalid UTF-8 failed", async () => {
    const f = fixture();
    const missing = await f.upload("Never arrived.");
    f.objects.delete(missing.key);
    f.putJson(jobKey(missing.id), { ...f.json(jobKey(missing.id)), uploadExpiresAt: 0 });
    await f.poll();
    expect(f.json(jobKey(missing.id)).status).toBe("failed");
    const invalid = await f.upload("abc");
    f.putRaw(invalid.key, new Uint8Array([0x61, 0xff, 0x62]));
    await f.poll();
    expect(f.batchFor(invalid.id)).toMatchObject({
      state: "failed",
      last_error: "Batch.invalidTranscript",
    });
    expect(f.embed).not.toHaveBeenCalled();
  });
  it("rejects changed originals and size mismatches", async () => {
    const f = fixture();
    const upload = await f.upload("Database discussion. ".repeat(2000));
    await f.poll();
    f.putRaw(upload.key, upload.bytes);
    await f.poll();
    expect(f.batchFor(upload.id)).toMatchObject({
      state: "failed",
      last_error: "Batch.originalChanged",
    });
    const mismatched = fixture();
    const short = await mismatched.upload("Short text");
    mismatched.putRaw(short.key, new TextEncoder().encode("Different length"));
    await mismatched.poll();
    expect(mismatched.batchFor(short.id)?.state).toBe("failed");
  });
  it("reuses the accepted receipt if checkpoint persistence fails", async () => {
    const f = fixture();
    const upload = await f.upload("A short transcript.");
    let failed = false;
    const failingStore = {
      ...f.store,
      write: (key: string, value: unknown, condition?: string | null) => {
        if (key === jobKey(upload.id) && !failed) {
          failed = true;
          return Effect.fail(ServiceError({ operation: "R2.write" }));
        }
        return f.store.write(key, value, condition);
      },
    };
    await f.execute(runTranscriptStep(upload.id), Layer.succeed(ObjectStore, failingStore));
    expect(f.indexed.size).toBe(1);
    expect(f.json(jobKey(upload.id)).nextByte).toBe(0);
    f.retryPending();
    await f.poll();
    expect(f.indexed.size).toBe(1);
    expect(f.json(jobKey(upload.id)).status).toBe("submitted");
    expect(f.upsert).toHaveBeenCalledTimes(1);
  });
});
