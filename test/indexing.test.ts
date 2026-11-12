import { Effect, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { ServiceError } from "../src/server/query-engine/model";
import { runTranscriptStep } from "../src/server/query-engine/processor";
import { ObjectStore } from "../src/server/query-engine/services";
import { jobKey } from "../src/server/query-engine/transcripts";
import { fixture } from "./fixture";
import { Outbox } from "../src/server/query-engine/state";

describe("per-transcript indexing", () => {
  it("reconciles D1 completion after R2 already committed the final checkpoint", async () => {
    const f = fixture();
    const upload = await f.upload("An acknowledged checkpoint must retain its recovery alarm.");
    const retryAt = await Effect.runPromise(
      runTranscriptStep(upload.id).pipe(
        Effect.provide(
          Layer.merge(
            f.layer,
            Layer.succeed(Outbox, {
              ...f.outbox,
              complete: () => Effect.fail(ServiceError({ operation: "D1.outboxComplete" })),
            }),
          ),
        ),
      ),
    );
    expect(f.json(jobKey(upload.id)).status).toBe("submitted");
    expect(f.batchFor(upload.id)?.state).toBe("pending");
    expect(retryAt).toBeGreaterThan(Date.now());
    f.retryPending();
    await f.poll();
    expect(f.batchFor(upload.id)?.state).toBe("complete");
    expect(f.upsert).toHaveBeenCalledTimes(1);
    expect(f.embed).toHaveBeenCalledTimes(1);
    expect(
      await Effect.runPromise(runTranscriptStep(upload.id).pipe(Effect.provide(f.layer))),
    ).toBeNull();
  });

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
      Effect.fail(ServiceError({ operation: "Vectorize.upsert" })),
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
    await Effect.runPromise(
      runTranscriptStep(upload.id).pipe(
        Effect.provide(Layer.merge(f.layer, Layer.succeed(ObjectStore, failingStore))),
      ),
    );
    expect(f.indexed.size).toBe(1);
    expect(f.json(jobKey(upload.id)).nextByte).toBe(0);
    f.retryPending();
    await f.poll();
    expect(f.indexed.size).toBe(1);
    expect(f.json(jobKey(upload.id)).status).toBe("submitted");
    expect(f.upsert).toHaveBeenCalledTimes(1);
  });
});
