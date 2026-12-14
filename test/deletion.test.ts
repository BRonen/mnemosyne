import { Effect, Layer, Schema } from "effect";
import { describe, expect, it, vi } from "vitest";
import {
  DeletionWriter,
  initialDeletion,
  localDeletionState,
  Deletion,
  StoredDeletion,
} from "../src/server/query-engine/state";
import {
  resumeDeletion,
  requestDeletion,
  deletionStatus,
} from "../src/server/query-engine/deletion";
import { MemoryStorage, testClock, expectFailure } from "./simulation";
import { runTranscriptStep } from "../src/server/query-engine/processor";
import { ServiceError } from "../src/server/query-engine/model";
import { ObjectStore, cachedEmbed, embeddingCacheKey } from "../src/server/query-engine/services";
import { SearchCache, search } from "../src/server/query-engine/search";
import { SearchResponse, BackfillResponse } from "../src/shared/api-schemas";
import { fixture } from "./fixture";
import { progressLayer } from "../src/server/query-engine/coordination";

const request = (f: ReturnType<typeof fixture>, id: string, method = "DELETE", suffix = "") =>
  f.request(`/uploads/${id}${suffix}`, { method });
const complete = async (
  f: ReturnType<typeof fixture>,
  id: string,
  poll: () => Promise<unknown> = f.poll,
) => {
  for (let i = 0; i < 100 && f.deletions.get(id)?.phase !== "complete"; i++) {
    const row = f.deletions.get(id)!;
    f.deletions.set(id, { ...row, next_attempt_at: 0 });
    await poll();
  }
  expect(f.deletions.get(id)?.phase).toBe("complete");
};

describe("resumable transcript index deletion", () => {
  it("discovers only the target's legacy passages while tolerating missing and unowned objects", async () => {
    const f = fixture();
    const upload = await f.upload("Legacy ownership must be recovered selectively.");
    await f.poll();
    const doc = [...f.stored.values()][0]!;
    const job = f.json(`jobs/${upload.id}.json`);
    delete job.ownershipTracked;
    f.putJson(`jobs/${upload.id}.json`, job);
    f.putJson("chunks/other.json", {
      ...doc,
      id: "other",
      reference: { ...doc.reference!, transcriptId: "other" },
    });
    const { reference: _, ...unowned } = doc;
    f.putJson("chunks/unowned.json", { ...unowned, id: "unowned" });
    f.owners.clear();
    f.deletions.set(upload.id, initialDeletion(upload.id));
    const overrides = Layer.succeed(ObjectStore, {
      ...f.store,
      list: (prefix, cursor, limit) =>
        f.store
          .list(prefix, cursor, limit)
          .pipe(
            Effect.map((page) => ({ ...page, keys: [...page.keys, "chunks/disappeared.json"] })),
          ),
    });
    await f.execute(runTranscriptStep(upload.id), overrides);
    expect([...f.owners.keys()]).toEqual([doc.id]);
    expect(f.deletions.get(upload.id)?.phase).toBe("vectors");
    expect(f.objects.has("chunks/other.json")).toBe(true);
  });

  it("retries malformed legacy passage data without advancing discovery", async () => {
    const f = fixture();
    const id = "a".repeat(64);
    f.putJson("chunks/broken.json", {});
    f.deletions.set(id, initialDeletion(id));
    await f.execute(runTranscriptStep(id));
    expect(f.deletions.get(id)).toMatchObject({
      phase: "discovering",
      cursor: null,
      last_error: "Deletion.invalidPassage",
      attempts: 1,
    });
    expect(f.removeVectors).not.toHaveBeenCalled();
  });

  it("skips legacy scanning for tracked uploads and retires the finalization alarm immediately", async () => {
    const f = fixture();
    const upload = await f.upload("Tracked uploads do not require a bucket scan.");
    f.deletions.set(upload.id, initialDeletion(upload.id));
    const list = vi.fn(f.store.list);
    const progress = vi.fn();
    const overrides = Layer.mergeAll(
      progressLayer(progress),
      Layer.succeed(ObjectStore, { ...f.store, list }),
    );
    await f.execute(runTranscriptStep(upload.id), overrides);
    expect(f.deletions.get(upload.id)?.phase).toBe("vectors");
    expect(list).not.toHaveBeenCalled();
    f.deletions.set(upload.id, {
      ...f.deletions.get(upload.id)!,
      phase: "finalizing",
      items: [],
      mutation_id: null,
    });
    expect(await f.execute(runTranscriptStep(upload.id), overrides)).toBeNull();
    expect(f.deletions.get(upload.id)?.phase).toBe("complete");
    expect(progress).toHaveBeenCalledWith({ kind: "deletion", phase: "finalizing" });
    expect(f.objects.has(upload.key)).toBe(true);
  });
  it.each([
    { attempts: 0, retryAt: undefined, delay: 60000 },
    { attempts: 2, retryAt: undefined, delay: 240000 },
    { attempts: 6, retryAt: undefined, delay: 3600000 },
    { attempts: 12, retryAt: undefined, delay: 3600000 },
    { attempts: 3, retryAt: 45000, delay: 35000 },
  ])(
    "persists deletion backoff without spending attempts on capacity: %j",
    async ({ attempts, retryAt, delay }) => {
      const clock = testClock(10000);
      const f = fixture();
      const id = "a".repeat(64);
      const row = {
        ...initialDeletion(id),
        phase: "vectors" as const,
        attempts,
        items: [{ id: "passage", embeddingKey: `cache/embeddings/${"a".repeat(64)}.json` }],
      };
      f.deletions.set(id, row);
      f.removeVectors.mockReturnValueOnce(
        Effect.fail(
          ServiceError({
            operation: retryAt === undefined ? "Postgres.remove" : "Admission.capacity",
            retryAt,
          }),
        ),
      );
      const run = () => f.execute(runTranscriptStep(id));
      expect(await run()).toBe(clock.now() + delay);
      expect(f.deletions.get(id)).toMatchObject({
        phase: "vectors",
        items: row.items,
        attempts: attempts + (retryAt === undefined ? 1 : 0),
        next_attempt_at: clock.now() + delay,
      });
      clock.advance(delay - 1);
      expect(await run()).toBe(clock.now() + 1);
      expect(f.removeVectors).toHaveBeenCalledTimes(1);
      clock.advance(1);
      expect(await run()).toBe(clock.now() + 1);
      expect(f.removeVectors).toHaveBeenCalledTimes(2);
      expect(f.deletions.get(id)).toMatchObject({
        phase: "confirming",
        next_attempt_at: 0,
        last_error: null,
      });
    },
  );

  it("waits for removal visibility and retires completed deletion alarms", async () => {
    testClock(10000);

    const f = fixture();
    const id = "a".repeat(64);
    const row = Schema.decodeUnknownSync(Deletion.cases.confirming)({
      ...initialDeletion(id),
      phase: "confirming" as const,
      items: [{ id: "passage", embeddingKey: `cache/embeddings/${"a".repeat(64)}.json` }],
      mutation_id: "receipt",
    });
    f.deletions.set(id, row);
    f.existingVectors.mockReturnValueOnce(Effect.succeed(["passage"]));
    expect(await f.execute(runTranscriptStep(id))).toBe(70000);
    expect(f.deletions.get(id)?.phase).toBe("confirming");
    f.deletions.set(id, {
      ...row,
      phase: "complete",
      items: [],
      mutation_id: null,
      next_attempt_at: 0,
      last_error: null,
    });
    expect(await f.execute(runTranscriptStep(id))).toBeNull();
    expect(f.existingVectors).toHaveBeenCalledTimes(1);
  });

  it("rejects a corrupt cleanup manifest without deleting anything", async () => {
    const storage = new MemoryStorage();
    const id = "a".repeat(64);
    const raw = {
      ...Schema.encodeSync(StoredDeletion)(initialDeletion(id)),
      phase: "vectors",
      items: "{}",
    };
    await storage.put("deletion", raw);
    const lifecycle = localDeletionState(storage, async () => undefined);
    await expectFailure(lifecycle.get(id), {
      operation: "DO.deletionRead",
    });
    expect(await storage.get("deletion")).toEqual(raw);
  });

  it("requires a persisted deletion acknowledgement and reports unknown status", async () => {
    const f = fixture();
    const upload = await f.upload("A deletion acknowledgement must be durable.");
    f.watch.mockReturnValue(Effect.void);
    await expectFailure(requestDeletion(upload.id).pipe(Effect.provide(f.layer)), {
      operation: "DO.missingDeletion",
    });
    await expectFailure(deletionStatus(upload.id).pipe(Effect.provide(f.layer)), { status: 404 });
  });

  it("acknowledges completed deletion without requiring job metadata or another event", async () => {
    const f = fixture();
    const id = "a".repeat(64);
    const row = Deletion.cases.complete.make({
      ...initialDeletion(id),
      phase: "complete",
      next_attempt_at: 0,
      last_error: null,
    });
    f.deletions.set(id, row);
    expect(await f.execute(requestDeletion(id))).toMatchObject({
      status: "complete",
      originalRetained: true,
    });
    await f.execute(resumeDeletion(row));
    expect(f.watch).not.toHaveBeenCalled();
    expect(f.removeVectors).not.toHaveBeenCalled();
  });

  it("replays a lost fence acknowledgement without resetting persisted deletion progress", async () => {
    const storage = new MemoryStorage();
    const fence = vi
      .fn(async () => undefined)
      .mockRejectedValueOnce(new Error("lost fence acknowledgement"));
    const lifecycle = localDeletionState(storage, fence);
    const id = "a".repeat(64);
    expect(await Effect.runPromise(lifecycle.get(id))).toBeNull();
    await expectFailure(lifecycle.start(id), {
      operation: "DO.deletionStart",
    });
    const original = (await Effect.runPromise(lifecycle.get(id)))!;
    await Effect.runPromise(
      lifecycle.save(original, { ...original, phase: "vectors", mutation_id: null }),
    );
    const advanced = (await Effect.runPromise(lifecycle.get(id)))!;
    expect(advanced.revision).toBe(1);
    storage.restart();
    expect(await Effect.runPromise(lifecycle.start(id))).toEqual(advanced);
    expect(fence).toHaveBeenCalledTimes(2);
    await expectFailure(lifecycle.save(original, original), { operation: "DO.deletionSave" });
    expect(await Effect.runPromise(lifecycle.get(id))).toEqual(advanced);
    await Effect.runPromise(
      lifecycle.save(advanced, { ...advanced, phase: "finalizing", items: [], mutation_id: null }),
    );
    const finalizing = await Effect.runPromise(lifecycle.get(id));
    await storage.put("latest-batch", "old");
    await storage.put("batch/old", { payload: "retained vectors" });
    await Effect.runPromise(lifecycle.finish(id));
    await Effect.runPromise(lifecycle.finish(id));
    expect(await storage.get("latest-batch")).toBeUndefined();
    expect(await storage.list({ prefix: "batch/" })).toEqual(new Map());
    expect(await Effect.runPromise(lifecycle.get(id))).toEqual(finalizing);
  });
  it("filters a cached candidate after the deletion marker is committed", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite cached candidate.");
    await f.poll();
    const id = [...f.stored.keys()][0]!;
    await request(f, upload.id);
    const overrides = Layer.succeed(SearchCache, {
      lookup: () =>
        Effect.succeed({
          key: "old",
          value: {
            candidates: [{ id, score: 0.9, scoreType: "cosine" }],
            retrieval: {
              requestedMode: "semantic",
              usedModes: ["semantic"],
              failedModes: [],
              degraded: false,
            },
          },
        }),
      put: () => Effect.void,
    });
    const result = await f.execute(search({ query: "SQLite", mode: "semantic" }), overrides);
    expect(result.results).toEqual([]);
    expect(f.query).not.toHaveBeenCalled();
  });
  it("authenticates, returns 404 for unknown IDs, and persists one operation for repeated DELETEs", async () => {
    const f = fixture();
    const id = "00000000-0000-0000-0000-000000000000";
    expect(
      (await f.run(new Request(`https://example.com/uploads/${id}`, { method: "DELETE" }))).status,
    ).toBe(401);
    expect((await request(f, id)).status).toBe(404);
    expect(f.deletions.size).toBe(0);
    const upload = await f.upload("SQLite discussion.");
    const responses = await Promise.all([request(f, upload.id), request(f, upload.id)]);
    expect(responses.map((r) => r.status)).toEqual([202, 202]);
    expect(await responses[0]!.json()).toEqual(await responses[1]!.json());
    expect(f.deletions.size).toBe(1);
    expect(await (await request(f, upload.id, "GET", "/deletion")).json()).toMatchObject({
      status: "deleting",
      originalRetained: true,
    });
    expect(await (await request(f, upload.id, "GET")).json()).toHaveProperty(
      "deletion.phase",
      "discovering",
    );
    await complete(f, upload.id);
    expect((await request(f, upload.id)).status).toBe(200);
    expect(f.objects.get(upload.key)?.bytes).toEqual(upload.bytes);
    expect(f.embed).not.toHaveBeenCalled();
  });

  it("immediately suppresses every search mode and removes only the target's derived data", async () => {
    const f = fixture();
    const target = await f.upload("SQLite target details.");
    await f.poll();
    const other = await f.upload("SQLite other details.");
    await f.poll();
    const targetIds = [...f.owners]
      .filter(([, o]) => o.transcriptId === target.id)
      .map(([id]) => id);
    const otherIds = [...f.owners].filter(([, o]) => o.transcriptId === other.id).map(([id]) => id);
    await request(f, target.id);
    for (const mode of ["semantic", "keyword", "hybrid"]) {
      const body = Schema.decodeUnknownSync(SearchResponse)(
        await (await f.send("/search", { query: "SQLite", mode, topK: 10 })).json(),
      );
      expect(body.results.map((r: { id: string }) => r.id)).toEqual(otherIds);
    }
    await complete(f, target.id);
    for (const id of targetIds) {
      expect(f.indexed.has(id)).toBe(false);
      expect(f.keywords.has(id)).toBe(false);
      expect(f.objects.has(`chunks/${id}.json`)).toBe(false);
      expect(f.json(f.owners.get(id)!.embeddingKey)).toEqual({ deleted: true });
    }
    expect(f.batchFor(target.id)).toBe(null);
    expect(f.objects.get(target.key)?.bytes).toEqual(target.bytes);
    expect(otherIds.every((id) => f.indexed.has(id) && f.keywords.has(id))).toBe(true);
    const backfill = Schema.decodeUnknownSync(BackfillResponse)(
      await (await f.send("/indexes/keyword/backfill", {})).json(),
    );
    expect(backfill.indexed).toBe(otherIds.length);
  });

  it.each(["vectors", "confirming", "keywords", "cache", "finalizing"] as const)(
    "replays %s if the external operation succeeds but its checkpoint fails",
    async (phase) => {
      const f = fixture();
      const upload = await f.upload("SQLite crash recovery.");
      await f.poll();
      await request(f, upload.id);
      let failed = false;
      const save = f.deletionService.save;
      const overrides = Layer.succeed(DeletionWriter, {
        ...f.deletionService,
        save: (previous, next) => {
          if (
            !failed &&
            previous.phase === phase &&
            next.phase !== phase &&
            next.last_error === null
          ) {
            failed = true;
            return Effect.fail(ServiceError({ operation: "DO.lostCheckpoint" }));
          }
          return save(previous, next);
        },
      });
      await complete(f, upload.id, () => f.execute(runTranscriptStep(upload.id), overrides));
      expect(failed).toBe(true);
      expect(f.indexed.size).toBe(0);
      expect(f.keywords.size).toBe(0);
      expect(f.stored.size).toBe(0);
      expect(f.deletions.get(upload.id)?.processed_passages).toBe(1);
      expect(f.objects.get(upload.key)?.bytes).toEqual(upload.bytes);
    },
  );

  it("does not roll back a checkpoint that committed before its response was lost", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite ambiguous checkpoint.");
    await f.poll();
    await request(f, upload.id);
    let failed = false;
    const overrides = Layer.succeed(DeletionWriter, {
      ...f.deletionService,
      save: (previous, next) =>
        f.deletionService.save(previous, next).pipe(
          Effect.flatMap(() => {
            if (!failed && next.phase === "confirming") {
              failed = true;
              return Effect.fail(ServiceError({ operation: "Postgres.lostResponse" }));
            }
            return Effect.void;
          }),
        ),
    });
    await complete(f, upload.id, () => f.execute(runTranscriptStep(upload.id), overrides));
    expect(f.removeVectors).toHaveBeenCalledTimes(1);
  });

  it("replays an accepted vector deletion with a lost response and waits for eventual visibility", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite vectors.");
    await f.poll();
    const ids = [...f.indexed.keys()];
    f.removeVectors.mockImplementationOnce((ids) =>
      Effect.sync(() => {
        ids.forEach((id) => f.indexed.delete(id));
      }).pipe(
        Effect.flatMap(() => Effect.fail(ServiceError({ operation: "Postgres.lostResponse" }))),
      ),
    );
    f.existingVectors.mockReturnValueOnce(Effect.succeed(ids));
    await request(f, upload.id);
    await complete(f, upload.id);
    expect(f.removeVectors).toHaveBeenCalledTimes(2);
    expect(f.removeVectors.mock.calls[0]).toEqual(f.removeVectors.mock.calls[1]);
    expect(f.existingVectors).toHaveBeenCalledTimes(2);
  });

  it("keeps a failed R2 cleanup resumable after some objects are already gone", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite R2 retry.");
    await f.poll();
    await request(f, upload.id);
    let failed = false;
    const overrides = Layer.succeed(ObjectStore, {
      ...f.store,
      remove: (key) =>
        f.store.remove(key).pipe(
          Effect.flatMap(() => {
            if (!failed && key.startsWith("chunks/")) {
              failed = true;
              return Effect.fail(ServiceError({ operation: "R2.lostResponse" }));
            }
            return Effect.void;
          }),
        ),
    });
    await complete(f, upload.id, () => f.execute(runTranscriptStep(upload.id), overrides));
    expect(failed).toBe(true);
    expect(f.deletions.get(upload.id)?.processed_passages).toBe(1);
  });

  it("discovers legacy and partially prepared passages without using an indexing checkpoint count", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite partial preparation.");
    f.embed.mockReturnValueOnce(Effect.fail(ServiceError({ operation: "AI.outage" })));
    await f.poll();
    expect(f.keywords.size).toBe(1);
    expect(f.indexed.size).toBe(0);
    f.owners.clear(); // Existing production uploads predate the ownership table.
    const job = f.json(`jobs/${upload.id}.json`);
    delete job.ownershipTracked;
    f.putJson(`jobs/${upload.id}.json`, job);
    const batch = f.batchFor(upload.id)!;
    await request(f, upload.id);
    expect((await f.send(`/indexing/batches/${batch.id}/retry`, {})).status).toBe(409);
    await complete(f, upload.id);
    expect(f.keywords.size).toBe(0);
    expect(f.stored.size).toBe(0);
    expect(f.objects.get(upload.key)?.bytes).toEqual(upload.bytes);
  });

  it("waits for an in-flight indexing writer before beginning cleanup", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite concurrent indexing.");
    let release!: () => void;
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    f.upsert.mockImplementationOnce((vectors) =>
      Effect.tryPromise({
        try: async () => {
          entered();
          await gate;
          vectors.forEach((v) => f.indexed.set(v.id, [...v.values]));
          return "late-mutation";
        },
        catch: () => ServiceError({ operation: "Postgres.publishPassages" }),
      }),
    );
    const writer = f.poll();
    await started;
    await request(f, upload.id);
    await f.poll();
    expect(f.deletions.get(upload.id)?.phase).toBe("discovering");
    expect(f.removeVectors).not.toHaveBeenCalled();
    release();
    await writer;
    await complete(f, upload.id);
    expect(f.indexed.size).toBe(0);
  });

  it("cannot resurrect a deleted embedding with a delayed cache write", async () => {
    const f = fixture();
    const text = "Shared SQLite passage.";
    const upload = await f.upload(text);
    await f.poll();
    const key = await Effect.runPromise(embeddingCacheKey(text));
    f.objects.delete(key);
    let release!: () => void;
    let entered!: () => void;
    const enteredPromise = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const overrides = Layer.succeed(ObjectStore, {
      ...f.store,
      write: (k, value, condition) =>
        k === key && Array.isArray(value)
          ? Effect.promise(async () => {
              entered();
              await gate;
            }).pipe(Effect.flatMap(() => f.store.write(k, value, condition)))
          : f.store.write(k, value, condition),
    });
    const writer = f.execute(cachedEmbed(text), overrides);
    await enteredPromise;
    await request(f, upload.id);
    await complete(f, upload.id);
    release();
    await writer;
    expect(f.json(key)).toEqual({ deleted: true });
    const calls = f.embed.mock.calls.length;
    await f.execute(cachedEmbed(text));
    expect(f.embed.mock.calls.length).toBe(calls + 1);
    expect(f.json(key)).toEqual({ deleted: true });
  });

  it("resumes discovery and cleanup across multiple pages without skipping passages", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite paginated cleanup.");
    await f.poll();
    const original = [...f.stored.values()][0]!;
    for (let i = 0; i < 45; i++) {
      const id = i.toString(16).padStart(64, "0");
      await Effect.runPromise(f.put({ ...original, id }));
      f.indexed.set(id, [0.1]);
      f.keywords.set(id, original.text);
    }
    f.owners.clear();
    const job = f.json(`jobs/${upload.id}.json`);
    delete job.ownershipTracked;
    f.putJson(`jobs/${upload.id}.json`, job);
    await request(f, upload.id);
    await complete(f, upload.id);
    expect(f.removeVectors.mock.calls.map(([ids]) => ids.length)).toEqual([20, 20, 6]);
    expect(f.deletions.get(upload.id)?.processed_passages).toBe(46);
    expect(f.stored.size).toBe(0);
    expect(f.keywords.size).toBe(0);
    expect(f.indexed.size).toBe(0);
    expect(f.objects.get(upload.key)?.bytes).toEqual(upload.bytes);
  });
});
