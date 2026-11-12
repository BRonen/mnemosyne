import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { cachedEmbed } from "../src/server/query-engine/services";
import { MAX_ATTEMPTS, retryDelay } from "../src/server/query-engine/state";
import { ServiceError } from "../src/server/query-engine/model";
import { jobKey } from "../src/server/query-engine/transcripts";
import { embedding, fixture, token } from "./fixture";

describe("durable indexing and embedding reuse", () => {
  it.each([null, { expiresAt: "forever" }, { expiresAt: null }])(
    "reclaims an invalid embedding lease: %j",
    async (lease) => {
      const f = fixture();
      await Effect.runPromise(cachedEmbed("lease-test").pipe(Effect.provide(f.layer)));
      const key = [...f.objects.keys()].find((key) => key.startsWith("cache/embeddings/"))!;
      const lockKey = [...f.objects.keys()].find((key) =>
        key.startsWith("cache/embedding-locks/"),
      )!;
      f.objects.delete(key);
      f.putJson(lockKey, lease);
      await Effect.runPromise(cachedEmbed("lease-test").pipe(Effect.provide(f.layer)));
      expect(f.embed).toHaveBeenCalledTimes(2);
      expect(f.json(lockKey)).toEqual({ expiresAt: 0 });
    },
  );

  it("releases the embedding lease after a provider failure", async () => {
    const f = fixture();
    f.embed.mockReturnValueOnce(Effect.fail(ServiceError({ operation: "AI.embed" })));
    const result = await Effect.runPromise(
      cachedEmbed("retry-test").pipe(
        Effect.provide(f.layer),
        Effect.catchTag("ServiceError", (error) => Effect.succeed(error.operation)),
      ),
    );
    expect(result).toBe("AI.embed");
    const lockKey = [...f.objects.keys()].find((key) => key.startsWith("cache/embedding-locks/"))!;
    expect(f.json(lockKey)).toEqual({ expiresAt: 0 });
    await Effect.runPromise(cachedEmbed("retry-test").pipe(Effect.provide(f.layer)));
    expect(f.embed).toHaveBeenCalledTimes(2);
  });
  it("replays the same vector IDs when an accepted submission loses its response", async () => {
    const f = fixture();
    await f.upload("User: We selected SQLite.");
    f.upsert.mockImplementationOnce((vectors) =>
      Effect.sync(() => {
        for (const vector of vectors) f.indexed.set(vector.id, [...vector.values]);
      }).pipe(Effect.flatMap(() => Effect.fail(ServiceError({ operation: "Vectorize.upsert" })))),
    );
    await f.poll();
    expect(f.indexed.size).toBe(1);
    f.retryPending();
    await f.poll();
    expect(f.indexed.size).toBe(1);
    expect(f.upsert.mock.calls[1]).toEqual(f.upsert.mock.calls[0]);
    expect(f.embed).toHaveBeenCalledTimes(1);
  });

  it("fails a corrupted manifest before submitting invalid vectors", async () => {
    const f = fixture();
    const uploaded = await f.upload("User: We selected SQLite.");
    f.upsert.mockReturnValueOnce(Effect.fail(ServiceError({ operation: "Vectorize.upsert" })));
    await f.poll();
    const batch = f.batchFor(uploaded.id)!;
    const payload = JSON.parse(batch.payload!);
    payload.vectors[0].values = [1];
    f.batches.set(batch.id, { ...batch, payload: JSON.stringify(payload), next_attempt_at: 0 });
    await f.poll();
    expect(f.batchFor(uploaded.id)).toMatchObject({
      state: "failed",
      last_error: "Batch.invalidPayload",
    });
    expect(f.upsert).toHaveBeenCalledTimes(1);
  });

  it("submits four passages in one call and replays a prepared batch without generating embeddings", async () => {
    const f = fixture();
    const uploaded = await f.upload(
      "User: Discuss the database and deployment details.\n".repeat(800),
    );
    f.upsert.mockReturnValueOnce(Effect.fail(ServiceError({ operation: "Vectorize.upsert" })));
    await f.poll();
    const batch = f.batchFor(uploaded.id)!;
    expect(batch.state).toBe("pending");
    expect(batch.attempts).toBe(1);
    expect(batch.next_attempt_at).toBeGreaterThan(Date.now());
    expect(JSON.parse(batch.payload!).vectors).toHaveLength(4);
    expect(f.upsert.mock.calls[0]![0]).toHaveLength(4);
    expect(f.json(jobKey(uploaded.id)).nextByte).toBe(0);
    const calls = f.embed.mock.calls.length;
    await f.poll();
    expect(f.upsert).toHaveBeenCalledTimes(1);
    f.retryPending();
    await f.poll();
    expect(f.upsert).toHaveBeenCalledTimes(2);
    expect(f.upsert.mock.calls[1]).toEqual(f.upsert.mock.calls[0]);
    expect(f.embed).toHaveBeenCalledTimes(calls);
    expect(f.batchFor(uploaded.id)!.state).toBe("complete");
    expect(f.json(jobKey(uploaded.id)).chunkIndex).toBe(4);
  });

  it("deduplicates identical files and reuses embeddings across repeated queries", async () => {
    const f = fixture();
    const text = "User: Why SQLite? Agent: It avoids another server.";
    await f.upload(text, "first");
    await f.poll();
    await f.upload(text, "second");
    await f.poll();
    expect(f.indexed.size).toBe(1);
    expect(f.embed).toHaveBeenCalledTimes(1);
    await f.send("/search", { query: "Why SQLite?", mode: "semantic" });
    await f.send("/search", { query: "Why SQLite?", mode: "hybrid" });
    expect(f.embed).toHaveBeenCalledTimes(2);
  });

  it("coalesces concurrent identical embedding requests and regenerates corrupt cached values", async () => {
    const f = fixture();
    f.embed.mockImplementation((text) =>
      Effect.sleep("20 millis").pipe(Effect.as(embedding(text.length))),
    );
    await Effect.runPromise(
      Effect.all([cachedEmbed("same"), cachedEmbed("same")], { concurrency: 2 }).pipe(
        Effect.provide(f.layer),
      ),
    );
    expect(f.embed).toHaveBeenCalledTimes(1);
    const key = [...f.objects.keys()].find((key) => key.startsWith("cache/embeddings/"))!;
    f.putJson(key, [0]);
    await Effect.runPromise(cachedEmbed("same").pipe(Effect.provide(f.layer)));
    expect(f.embed).toHaveBeenCalledTimes(2);
  });

  it("retains completed embeddings when preparation fails partway through", async () => {
    const f = fixture();
    const text = Array.from(
      { length: 300 },
      (_, i) => `User: Discussion item ${i} describes a different decision.\n`,
    ).join("");
    const uploaded = await f.upload(text);
    f.embed
      .mockReturnValueOnce(Effect.succeed(embedding(1)))
      .mockReturnValueOnce(Effect.fail(ServiceError({ operation: "AI.embed" })));
    await f.poll();
    expect(f.batchFor(uploaded.id)!.payload).toBeNull();
    const firstText = f.embed.mock.calls[0]![0];
    f.retryPending();
    await f.poll();
    expect(f.batchFor(uploaded.id)!.state).toBe("complete");
    expect(f.embed.mock.calls.filter(([text]) => text === firstText)).toHaveLength(1);
  });

  it("dead-letters exhausted work, exposes diagnostics, and explicitly retries the saved manifest", async () => {
    const f = fixture();
    const uploaded = await f.upload("User: We selected SQLite.");
    f.upsert.mockReturnValue(Effect.fail(ServiceError({ operation: "Vectorize.upsert" })));
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      f.retryPending();
      await f.poll();
    }
    const batch = f.batchFor(uploaded.id)!;
    expect(batch).toMatchObject({ state: "failed", attempts: MAX_ATTEMPTS });
    await f.poll();
    expect(f.upsert).toHaveBeenCalledTimes(MAX_ATTEMPTS);
    const get = (path: string, auth = token) =>
      f.run(
        new Request(`https://example.com${path}`, { headers: { Authorization: `Bearer ${auth}` } }),
      );
    expect((await get("/indexing/batches/failed", "wrong")).status).toBe(401);
    const listing = await (await get("/indexing/batches/failed")).json();
    expect(listing).toMatchObject({
      batches: [{ id: batch.id, prepared: true, attempts: MAX_ATTEMPTS }],
      cursor: null,
    });
    expect(await (await get(`/uploads/${uploaded.id}`)).json()).toMatchObject({ status: "failed" });
    expect((await get(`/indexing/batches/${"0".repeat(64)}`)).status).toBe(404);
    expect((await get("/indexing/batches/failed?cursor=" + "x".repeat(4097))).status).toBe(400);
    const replay = `/indexing/batches/${batch.id}/retry`;
    expect((await f.send(replay, {})).status).toBe(200);
    expect((await f.send(replay, {})).status).toBe(200); // Duplicate queued intents are idempotent.
    expect(f.batchFor(uploaded.id)!.payload).toBe(batch.payload);
    f.upsert.mockReturnValue(Effect.succeed("replayed"));
    await f.poll();
    expect(f.batchFor(uploaded.id)).toMatchObject({
      state: "complete",
      attempts: 1,
      mutation_id: "replayed",
    });
    expect(f.embed).toHaveBeenCalledTimes(1);
  });

  it("reclaims an expired batch lease and fences its previous owner", async () => {
    const f = fixture();
    const uploaded = await f.upload("User: SQLite.");
    const batch = await Effect.runPromise(f.outbox.create(uploaded.id, 0));
    const claimed = await Effect.runPromise(f.outbox.claim(batch.id));
    expect(await Effect.runPromise(f.outbox.claim(batch.id))).toBeNull();
    f.batches.set(batch.id, { ...claimed!, lease_until: 1 });
    await f.poll();
    expect(f.batchFor(uploaded.id)).toMatchObject({ state: "complete", attempts: 2 });
    expect(retryDelay(1, 0)).toBe(45_000);
    expect(retryDelay(8, 1)).toBe(3_600_000);
  });
});
