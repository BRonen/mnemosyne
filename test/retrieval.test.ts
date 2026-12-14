import { Effect } from "effect";
import { describe, expect, it, vi } from "vitest";
import { EMBEDDING_MODEL, ServiceError } from "../src/server/query-engine/model";
import { CANDIDATES_PER_INDEX, fuseRankings } from "../src/server/query-engine/search";
import { keywordExpression } from "../src/server/query-engine/services";
import { embedding, fixture } from "./fixture";
import { jobKey } from "../src/server/query-engine/transcripts";

const seed = (f: ReturnType<typeof fixture>) => {
  for (const id of ["a", "b", "c"])
    f.stored.set(id, { id, model: EMBEDDING_MODEL, source: id, text: `SQLite conversation ${id}` });
  f.query.mockReturnValue(
    Effect.succeed([
      { id: "a", score: 0.9 },
      { id: "b", score: 0.8 },
    ]),
  );
  f.keywordQuery.mockReturnValue(
    Effect.succeed([
      { id: "c", score: -4 },
      { id: "b", score: -2 },
    ]),
  );
};

describe("retrieval modes", () => {
  it("defaults to hybrid, fuses ranks, deduplicates and applies topK after merging", async () => {
    const f = fixture();
    seed(f);
    const response = await f.send("/search", { query: "SQLite", topK: 3 });
    const result = await response.json();
    expect(result).toMatchObject({
      results: [
        { id: "b", scoreType: "rrf", semanticScore: 0.8, bm25Score: -2 },
        { id: "a" },
        { id: "c" },
      ],
      retrieval: {
        requestedMode: "hybrid",
        usedModes: ["semantic", "keyword"],
        failedModes: [],
        degraded: false,
      },
    });
    expect(f.query.mock.lastCall?.[1]).toBe(CANDIDATES_PER_INDEX);
    expect(f.keywordQuery).toHaveBeenCalledWith("SQLite", CANDIDATES_PER_INDEX);
    expect(await (await f.send("/search", { query: "SQLite", topK: 1 })).json()).toMatchObject({
      results: [{ id: "b" }],
    });
  });

  it("does not compare BM25 magnitude with cosine scores or count duplicate votes", () => {
    const result = fuseRankings(
      [
        { id: "a", score: 0.9 },
        { id: "a", score: 0.8 },
        { id: "b", score: 0.7 },
      ],
      [
        { id: "b", score: -1000 },
        { id: "c", score: -1 },
        { id: "bad", score: NaN },
      ],
    );
    expect(result.map(({ id }) => id)).toEqual(["b", "a", "c"]);
    expect(result[0]!.score).toBeCloseTo(1 / 61 + 1 / 62);
    expect(result[1]!.score).toBeCloseTo(1 / 61);
  });

  it("keyword mode skips embeddings and returns raw BM25 scores in ascending order", async () => {
    const f = fixture();
    seed(f);
    const response = await f.send("/search/passages", { mode: "keyword", query: "SQLite" });
    expect(await response.json()).toMatchObject({
      results: [
        { id: "c", score: -4, scoreType: "bm25" },
        { id: "b", score: -2 },
      ],
      retrieval: { usedModes: ["keyword"], degraded: false },
    });
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.query).not.toHaveBeenCalled();
  });

  it("semantic mode does not run keyword retrieval", async () => {
    const f = fixture();
    seed(f);
    expect(
      await (await f.send("/search", { mode: "semantic", query: "SQLite" })).json(),
    ).toMatchObject({
      results: [{ id: "a", scoreType: "cosine" }, { id: "b" }],
      retrieval: { usedModes: ["semantic"] },
    });
    expect(f.keywordQuery).not.toHaveBeenCalled();
  });

  it("applies minScore to only the semantic branch of hybrid search", async () => {
    const f = fixture();
    seed(f);
    expect(
      await (
        await f.send("/search/passages", { mode: "hybrid", query: "SQLite", minScore: 0.95 })
      ).json(),
    ).toMatchObject({
      results: [
        { id: "c", scoreType: "rrf" },
        { id: "b", bm25Score: -2 },
      ],
    });
  });

  it.each(["embedding", "vector", "keyword"])(
    "falls back and discloses failure of %s",
    async (failed) => {
      const f = fixture();
      seed(f);
      if (failed === "embedding")
        f.embed.mockReturnValue(Effect.fail(ServiceError({ operation: "AI.embed" })));
      if (failed === "vector")
        f.query.mockReturnValue(Effect.fail(ServiceError({ operation: "Postgres.queryVector" })));
      if (failed === "keyword")
        f.keywordQuery.mockReturnValue(
          Effect.fail(ServiceError({ operation: "Postgres.queryKeyword" })),
        );
      const result = await (await f.send("/search", { query: "SQLite" })).json();
      expect(result).toMatchObject({
        retrieval: {
          requestedMode: "hybrid",
          usedModes: [failed === "keyword" ? "semantic" : "keyword"],
          failedModes: [failed === "keyword" ? "keyword" : "semantic"],
          degraded: true,
        },
      });
      expect(result).toHaveProperty("results.0.scoreType", "rrf");
    },
  );

  it("returns 502 when both indexes fail and does not generate an answer", async () => {
    const f = fixture();
    seed(f);
    f.embed.mockReturnValue(Effect.fail(ServiceError({ operation: "AI.embed" })));
    f.keywordQuery.mockReturnValue(
      Effect.fail(ServiceError({ operation: "Postgres.queryKeyword" })),
    );
    expect((await f.send("/search/answer", { query: "SQLite" })).status).toBe(502);
    expect(f.generate).not.toHaveBeenCalled();
  });

  it("falls back when one index times out", async () => {
    vi.useFakeTimers();
    try {
      const f = fixture();
      seed(f);
      await f.send("/search", { query: "SQLite", mode: "semantic" });
      f.query.mockClear();
      f.keywordQuery.mockReturnValue(Effect.never);
      const response = f.send("/search", { query: "SQLite" });
      // WebCrypto runs outside fake timers; let the cached semantic branch finish first.
      await vi.waitFor(() => expect(f.query).toHaveBeenCalledOnce());
      await vi.advanceTimersByTimeAsync(10_100);
      expect(await (await response).json()).toMatchObject({
        retrieval: { usedModes: ["semantic"], failedModes: ["keyword"], degraded: true },
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not silently change explicit single-index modes on failure", async () => {
    const f = fixture();
    seed(f);
    f.embed.mockReturnValue(Effect.fail(ServiceError({ operation: "AI.embed" })));
    expect((await f.send("/search", { mode: "semantic", query: "SQLite" })).status).toBe(502);
    expect(f.keywordQuery).not.toHaveBeenCalled();
  });

  it("filters missing R2 passages before the final hybrid topK", async () => {
    const f = fixture();
    seed(f);
    f.stored.delete("b");
    expect(await (await f.send("/search", { query: "SQLite", topK: 2 })).json()).toMatchObject({
      results: [{ id: "a" }, { id: "c" }],
    });
  });

  it.each(["semantic", "keyword", "hybrid"] as const)(
    "uses %s mode for full transcripts and answers",
    async (mode) => {
      const f = fixture();
      const upload = await f.upload("SQLite avoids another server.");
      await f.poll();
      f.embed.mockClear();
      const full = await f.send("/search/transcript", { mode, query: "SQLite" });
      expect(full.status).toBe(200);
      expect(full.headers.get("X-Search-Mode")).toBe(mode);
      expect(new Uint8Array(await full.arrayBuffer())).toEqual(upload.bytes);
      expect(
        await (await f.send("/search/answer", { mode, query: "SQLite" })).json(),
      ).toMatchObject({
        status: "answered",
        sources: [{ reference: { transcriptId: upload.id } }],
        retrieval: { requestedMode: mode },
      });
      if (mode === "keyword") expect(f.embed).not.toHaveBeenCalled();
    },
  );

  it("validates mode and rejects cosine cutoffs in keyword mode", async () => {
    const f = fixture();
    for (const body of [
      { mode: "other", query: "SQLite" },
      { mode: null, query: "SQLite" },
      { mode: "keyword", query: "SQLite", minScore: 0.7 },
    ]) {
      expect((await f.send("/search", body)).status).toBe(400);
    }
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.keywordQuery).not.toHaveBeenCalled();
    expect((await f.send("/search", { mode: "keyword", query: "word ".repeat(600) })).status).toBe(
      200,
    );
  });

  it("turns punctuation and FTS operators into safe literal terms", () => {
    expect(keywordExpression('"DROP TABLE" OR (src/index.ts) NEAR(*)')).toBe(
      '"drop" OR "table" OR "or" OR "src" OR "index" OR "ts" OR "near"',
    );
    expect(keywordExpression("!!! 😀")).toBe("");
    expect(keywordExpression("SQLite sqlite CAFÉ")).toBe('"sqlite" OR "café"');
    expect(
      keywordExpression(Array.from({ length: 100 }, (_, i) => `term${i}`).join(" ")).split(" OR "),
    ).toHaveLength(64);
  });

  it("retries a failed Postgres write before advancing a checkpoint", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite avoids another server.");
    f.keywordUpsert.mockImplementationOnce(() =>
      Effect.fail(ServiceError({ operation: "Postgres.stageKeyword" })),
    );
    await f.poll();
    expect(f.json(jobKey(upload.id)).nextByte).toBe(0);
    expect(f.watches.has(upload.id)).toBe(true);
    expect(f.upsert).not.toHaveBeenCalled();
    f.retryPending();
    await f.poll();
    expect(f.keywords.size).toBe(1);
    expect(f.indexed.size).toBe(1);
  });

  it("keeps keyword passages searchable during an embedding outage, then retries without duplicates", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite avoids another server.");
    f.embed.mockReturnValue(Effect.fail(ServiceError({ operation: "AI.embed" })));
    await f.poll();
    expect(f.json(jobKey(upload.id)).nextByte).toBe(0);
    expect(await (await f.send("/search", { query: "SQLite" })).json()).toMatchObject({
      results: [{ text: "SQLite avoids another server." }],
      retrieval: { usedModes: ["keyword"], degraded: true },
    });
    f.embed.mockReturnValue(Effect.succeed(embedding()));
    f.retryPending();
    await f.poll();
    expect(f.keywords.size).toBe(1);
    expect(f.indexed.size).toBe(1);
  });

  it("backfills old R2 passages without recomputing embeddings", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    f.keywords.clear();
    f.embed.mockClear();
    expect(await (await f.send("/indexes/keyword/backfill", {})).json()).toEqual({
      indexed: 1,
      cursor: null,
      complete: true,
    });
    expect(f.keywords.size).toBe(1);
    await f.send("/indexes/keyword/backfill", {});
    expect(f.keywords.size).toBe(1);
    expect(f.embed).not.toHaveBeenCalled();
  });

  it("backfill returns a resumable cursor and safely retries failed pages", async () => {
    const f = fixture();
    for (let i = 0; i < 25; i++)
      Effect.runSync(
        f.put({
          id: i.toString(16).padStart(64, "0"),
          model: EMBEDDING_MODEL,
          source: "old",
          text: `SQLite passage ${i}`,
        }),
      );
    f.keywordUpsert.mockImplementationOnce(() =>
      Effect.fail(ServiceError({ operation: "Postgres.stageKeyword" })),
    );
    expect((await f.send("/indexes/keyword/backfill", {})).status).toBe(502);
    const first = (await (await f.send("/indexes/keyword/backfill", {})).json()) as {
      indexed: number;
      complete: boolean;
      cursor: string;
    };
    expect(first).toMatchObject({ indexed: 20, complete: false, cursor: expect.any(String) });
    expect(
      await (await f.send("/indexes/keyword/backfill", { cursor: first.cursor })).json(),
    ).toEqual({ indexed: 5, complete: true, cursor: null });
    expect(f.keywords.size).toBe(25);
    expect(f.embed).not.toHaveBeenCalled();
    expect((await f.send("/indexes/keyword/backfill", {}, "Bearer wrong")).status).toBe(401);
    expect((await f.send("/indexes/keyword/backfill", { cursor: 5 })).status).toBe(400);
  });
});
