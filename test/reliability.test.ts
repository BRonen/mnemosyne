import { Effect } from "effect";
import { describe, expect, it, vi } from "vitest";
import { cachedEmbed, cachedEmbedMany, embeddingLayer } from "../src/server/query-engine/services";
import {
  MAX_ATTEMPTS,
  retryDelay,
  localOutbox,
  type LeasedBatch,
} from "../src/server/query-engine/state";
import { ServiceError } from "../src/server/query-engine/model";
import { jobKey } from "../src/server/query-engine/transcripts";
import { embedding, fixture, token } from "./fixture";
import { MemoryStorage, deterministicRuntime, expectFailure, actorFixture } from "./simulation";

const failedSubmission = async (text: string) => {
  const f = fixture();
  const uploaded = await f.upload(text);
  f.upsert.mockReturnValueOnce(
    Effect.fail(ServiceError({ operation: "Postgres.publishPassages" })),
  );
  await f.poll();
  return { f, uploaded, batch: f.batchFor(uploaded.id)! };
};

describe("persisted batch retries", () => {
  it.each([undefined, 123456])(
    "preserves storage error classification and capacity hints: %s",
    async (retryAt) => {
      const storage = new MemoryStorage();
      const outbox = localOutbox(storage, {
        put: async () => {
          throw Object.assign(new Error("storage unavailable"), { retryAt });
        },
      });
      const error = await Effect.runPromise(outbox.create("transcript", 0).pipe(Effect.flip));
      expect(error).toMatchObject({
        operation: retryAt === undefined ? "DO.batchCreate" : "Admission.capacity",
        retryAt,
      });
      expect(await storage.list()).toEqual(new Map());
    },
  );
  it("reclaims a lease exactly at expiry and rejects its previous owner", async () => {
    const clock = deterministicRuntime();
    try {
      const { outbox } = actorFixture();
      const batch = await Effect.runPromise(outbox.create("transcript", 0));
      const first = (await Effect.runPromise(outbox.claim(batch.id)))!;
      clock.advance(299999);
      expect(await Effect.runPromise(outbox.claim(batch.id))).toBeNull();
      clock.advance(1);
      const next = (await Effect.runPromise(outbox.claim(batch.id)))!;
      expect(next).toMatchObject({
        state: "leased",
        attempts: 2,
        lease_until: clock.now() + 300000,
      });
      expect(next.lease_token).not.toBe(first.lease_token);
      await expectFailure(outbox.complete(first), {
        operation: "DO.batchWrite",
      });
      expect(await Effect.runPromise(outbox.get(batch.id))).toEqual(next);
    } finally {
      clock.restore();
    }
  });
  it.each([
    { attempts: 1, retryable: true, retryAt: undefined, state: "pending", delay: 48750 },
    { attempts: 8, retryable: true, retryAt: undefined, state: "failed", delay: 2925000 },
    { attempts: 1, retryable: false, retryAt: undefined, state: "failed", delay: 48750 },
    { attempts: 4, retryable: true, retryAt: 1_900_000_000_000, state: "pending", delay: 0 },
    { attempts: 8, retryable: true, retryAt: 1_900_000_000_000, state: "pending", delay: 0 },
  ])("retains replay data and records retry policy: %j", async (scenario) => {
    const clock = deterministicRuntime();
    try {
      const { storage, outbox } = actorFixture();
      const created = await Effect.runPromise(outbox.create("transcript", 0));
      const claimed = await Effect.runPromise(outbox.claim(created.id));
      expect(claimed).not.toBeNull();
      const leased: LeasedBatch = {
        ...claimed!,
        attempts: scenario.attempts,
        payload: "prepared vectors",
        mutation_id: "accepted receipt",
      };
      await storage.put(`batch/${created.id}`, leased);
      await Effect.runPromise(
        outbox.fail(
          leased,
          ServiceError({
            operation: "test.failure",
            retryable: scenario.retryable,
            retryAt: scenario.retryAt,
          }),
        ),
      );
      storage.restart();
      const retryAt = scenario.retryAt ?? clock.now() + scenario.delay;
      expect(await Effect.runPromise(outbox.get(created.id))).toEqual({
        ...leased,
        state: scenario.state,
        attempts: scenario.attempts - (scenario.retryAt === undefined ? 0 : 1),
        next_attempt_at: retryAt,
        lease_token: null,
        lease_until: 0,
        last_error: "test.failure",
      });
      if (scenario.state === "failed") {
        expect(await Effect.runPromise(outbox.claim(created.id))).toBeNull();
        expect(await Effect.runPromise(outbox.retry(created.id))).toBe(true);
        expect(await Effect.runPromise(outbox.get(created.id))).toMatchObject({
          state: "pending",
          attempts: 0,
          next_attempt_at: 0,
          last_error: null,
          payload: leased.payload,
          mutation_id: leased.mutation_id,
        });
      } else {
        expect(await Effect.runPromise(outbox.retry(created.id))).toBe(false);
        clock.advance(retryAt - clock.now() - 1);
        expect(await Effect.runPromise(outbox.claim(created.id))).toBeNull();
        clock.advance(1);
      }
      const replay = await Effect.runPromise(outbox.claim(created.id));
      expect(replay).toMatchObject({
        state: "leased",
        payload: leased.payload,
        mutation_id: leased.mutation_id,
        lease_until: clock.now() + 300000,
      });
      expect(replay?.lease_token).not.toBe(leased.lease_token);
      expect(await Effect.runPromise(outbox.claim(created.id))).toBeNull();
    } finally {
      clock.restore();
    }
  });

  it("deduplicates creation and refuses claims and retries once deletion starts", async () => {
    const { storage, outbox, put } = actorFixture();
    const first = await Effect.runPromise(outbox.create("owner", 0));
    const lease = await Effect.runPromise(outbox.claim(first.id));
    expect(await Effect.runPromise(outbox.create("owner", 0))).toEqual(lease);
    expect(put).toHaveBeenCalledWith(
      `batch-owners/${first.id}.json`,
      JSON.stringify({ transcriptId: "owner" }),
    );
    const next = await Effect.runPromise(outbox.create("owner", 100));
    expect(next.id).not.toBe(first.id);
    expect(await Effect.runPromise(outbox.forJob("owner"))).toEqual(next);
    await Effect.runPromise(
      outbox.fail(lease!, ServiceError({ operation: "permanent", retryable: false })),
    );
    await storage.put("deletion", { phase: "discovering" });
    expect(await Effect.runPromise(outbox.retry(first.id))).toBe(false);
    expect(await Effect.runPromise(outbox.claim(next.id))).toBeNull();
    expect(await Effect.runPromise(outbox.retry("missing"))).toBe(false);
    expect(await Effect.runPromise(outbox.claim("missing"))).toBeNull();
  });
});

describe("durable indexing and embedding reuse", () => {
  it.each([null, { expiresAt: "forever" }, { expiresAt: null }])(
    "reclaims an invalid embedding lease: %j",
    async (lease) => {
      const f = fixture();
      await f.execute(cachedEmbed("lease-test"));
      const key = [...f.objects.keys()].find((key) => key.startsWith("cache/embeddings/"))!;
      const lockKey = [...f.objects.keys()].find((key) =>
        key.startsWith("cache/embedding-locks/"),
      )!;
      f.objects.delete(key);
      f.putJson(lockKey, lease);
      await f.execute(cachedEmbed("lease-test"));
      expect(f.embed).toHaveBeenCalledTimes(2);
      expect(f.json(lockKey)).toEqual({ expiresAt: 0 });
    },
  );

  it("releases the embedding lease after a provider failure", async () => {
    const f = fixture();
    f.embed.mockReturnValueOnce(Effect.fail(ServiceError({ operation: "AI.embed" })));
    const result = await f.execute(
      cachedEmbed("retry-test").pipe(
        Effect.catchTag("ServiceError", (error) => Effect.succeed(error.operation)),
      ),
    );
    expect(result).toBe("AI.embed");
    const lockKey = [...f.objects.keys()].find((key) => key.startsWith("cache/embedding-locks/"))!;
    expect(f.json(lockKey)).toEqual({ expiresAt: 0 });
    await f.execute(cachedEmbed("retry-test"));
    expect(f.embed).toHaveBeenCalledTimes(2);
  });
  it("replays the same vector IDs when an accepted submission loses its response", async () => {
    const f = fixture();
    await f.upload("User: We selected SQLite.");
    f.upsert.mockImplementationOnce((vectors) =>
      Effect.sync(() => {
        for (const vector of vectors) f.indexed.set(vector.id, [...vector.values]);
      }).pipe(
        Effect.flatMap(() => Effect.fail(ServiceError({ operation: "Postgres.publishPassages" }))),
      ),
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
    const { f, uploaded, batch } = await failedSubmission("User: We selected SQLite.");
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

  it.each([
    { field: "id", value: "another-transcript", error: "Batch.originalChanged" },
    { field: "etag", value: "changed-original", error: "Batch.originalChanged" },
    { field: "sizeBytes", value: 1, error: "Batch.invalidPayload" },
    { field: "nextByte", value: 0, error: "Batch.invalidPayload" },
    { field: "nextByte", value: 1000000, error: "Batch.invalidPayload" },
    { field: "chunkIndex", value: 9, error: "Batch.invalidPayload" },
  ])(
    "rejects a prepared checkpoint with invalid $field=$value",
    async ({ field, value, error }) => {
      const { f, uploaded, batch } = await failedSubmission(
        "A prepared transcript must not skip bytes or change owners.",
      );
      const payload = JSON.parse(batch.payload!);
      payload.checkpoint[field] = value;
      f.batches.set(batch.id, { ...batch, payload: JSON.stringify(payload), next_attempt_at: 0 });
      await f.poll();
      expect(f.batchFor(uploaded.id)).toMatchObject({ state: "failed", last_error: error });
      expect(f.json(jobKey(uploaded.id)).nextByte).toBe(0);
      expect(f.upsert).toHaveBeenCalledTimes(1);
      expect(f.embed).toHaveBeenCalledTimes(1);
    },
  );

  it("submits four passages in one call and replays a prepared batch without generating embeddings", async () => {
    const { f, uploaded, batch } = await failedSubmission(
      "User: Discuss the database and deployment details.\n".repeat(800),
    );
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
    await f.execute(Effect.all([cachedEmbed("same"), cachedEmbed("same")], { concurrency: 2 }));
    expect(f.embed).toHaveBeenCalledTimes(1);
    const key = [...f.objects.keys()].find((key) => key.startsWith("cache/embeddings/"))!;
    f.putJson(key, [0]);
    await f.execute(cachedEmbed("same"));
    expect(f.embed).toHaveBeenCalledTimes(2);
  });

  it("coalesces overlapping multi-text batches and preserves duplicates and cache hits in input order", async () => {
    const f = fixture();
    const calls: string[][] = [];
    const overrides = embeddingLayer({
      AI: {
        run: async (_model, input) => {
          if (!("text" in input) || !Array.isArray(input.text))
            throw new Error("Expected batched text");
          calls.push(input.text);
          await new Promise((resolve) => setTimeout(resolve, 20));
          return { data: input.text.map((text) => embedding(text.length)) };
        },
      },
    });
    const run = (texts: string[]) => f.execute(cachedEmbedMany(texts), overrides);
    await run(["cached"]);
    const inputs = [
      ["alpha", "beta", "alpha", "cached"],
      ["beta", "alpha", "gamma"],
    ];
    const results = await Promise.all(inputs.map(run));
    expect(results).toEqual(inputs.map((texts) => texts.map((text) => embedding(text.length))));
    for (const text of ["cached", "alpha", "beta", "gamma"])
      expect(calls.flat().filter((value) => value === text)).toHaveLength(1);
    expect(calls.some((texts) => texts.length > 1)).toBe(true);
  });

  it("rejects a malformed multi-vector response without caching its valid prefix", async () => {
    const f = fixture();
    const overrides = embeddingLayer({ AI: { run: async () => ({ data: [embedding(1), [0]] }) } });
    const failure = await f.execute(
      cachedEmbedMany(["first", "second"]).pipe(Effect.flip),
      overrides,
    );
    expect(failure.operation).toBe("AI.invalidEmbedding");
    expect([...f.objects.keys()].filter((key) => key.startsWith("cache/embeddings/"))).toEqual([]);
    for (const key of [...f.objects.keys()].filter((key) =>
      key.startsWith("cache/embedding-locks/"),
    ))
      expect(f.json(key)).toEqual({ expiresAt: 0 });
  });

  it("retains completed embeddings when preparation fails partway through", async () => {
    const f = fixture();
    const text = Array.from(
      { length: 300 },
      (_, i) => `User: Discussion item ${i} describes a different decision.\n`,
    ).join("");
    const uploaded = await f.upload(text);
    const write = f.store.write;
    let writes = 0;
    vi.spyOn(f.store, "write").mockImplementation((key, value, condition) =>
      key.startsWith("cache/embeddings/") && ++writes === 2
        ? Effect.fail(ServiceError({ operation: "R2.cacheWrite" }))
        : write(key, value, condition),
    );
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
    f.upsert.mockReturnValue(Effect.fail(ServiceError({ operation: "Postgres.publishPassages" })));
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      f.retryPending();
      await f.poll();
    }
    const batch = f.batchFor(uploaded.id)!;
    expect(batch).toMatchObject({ state: "failed", attempts: MAX_ATTEMPTS });
    await f.poll();
    expect(f.upsert).toHaveBeenCalledTimes(MAX_ATTEMPTS);
    const get = (path: string, auth = token) =>
      f.request(path, { headers: { Authorization: `Bearer ${auth}` } });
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
