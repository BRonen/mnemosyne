import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { fixture, token } from "./fixture";
import { ServiceError } from "../src/server/query-engine/model";

const routes = ["/search/transcript", "/search/passages", "/search/answer"];

describe("query endpoints", () => {
  it("streams the complete original bytes of the best passage's transcript", async () => {
    const f = fixture();
    const text = "\uFEFFUser: Why SQLite? Café 😀\r\nAgent: It avoids another server.\r\n".repeat(
      400,
    );
    const upload = await f.upload(text);
    await f.poll();
    const response = await f.send("/search/transcript", {
      mode: "semantic",
      query: "Why SQLite?",
      topK: 10,
    });
    expect(response.status).toBe(200);
    expect(new Uint8Array(await response.arrayBuffer())).toEqual(upload.bytes);
    expect(response.headers.get("Content-Type")).toBe("text/plain; charset=utf-8");
    expect(response.headers.get("Content-Length")).toBe(String(upload.bytes.length));
    expect(response.headers.get("X-Transcript-Id")).toBe(upload.id);
    expect(response.headers.get("ETag")).toBe(`"${upload.etag}"`);
    expect(response.headers.get("Cache-Control")).toBe("no-store");
    expect(Number(response.headers.get("X-Match-End-Byte"))).toBeLessThan(upload.bytes.length);
    expect(f.query.mock.lastCall?.[1]).toBe(1);
    expect(f.generate).not.toHaveBeenCalled();
  });

  it("returns the best match even with a low score unless a cutoff is requested", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    const id = [...f.stored.keys()][0]!;
    f.query.mockReturnValue(Effect.succeed([{ id, score: 0.5 }]));
    const response = await f.send("/search/transcript", { mode: "semantic", query: "database" });
    expect(response.status).toBe(200);
    await response.arrayBuffer();
    f.openOriginal.mockClear();
    expect(
      (await f.send("/search/transcript", { mode: "semantic", query: "database", minScore: 0.8 }))
        .status,
    ).toBe(404);
    expect(f.openOriginal).not.toHaveBeenCalled();
  });

  it.each(["missing", "changed", "legacy"])(
    "does not serve a stale or unrelated original: %s",
    async (kind) => {
      const f = fixture();
      const upload = await f.upload("SQLite avoids another server.");
      await f.poll();
      if (kind === "missing") f.objects.delete(upload.key);
      if (kind === "changed")
        f.putRaw(upload.key, new TextEncoder().encode("A different conversation."));
      if (kind === "legacy") {
        const doc = [...f.stored.values()][0]!;
        f.stored.set(doc.id, { ...doc, reference: undefined });
      }
      const response = await f.send("/search/transcript", { mode: "semantic", query: "database" });
      expect(response.status).toBe(kind === "missing" ? 404 : 409);
      expect(await response.text()).not.toContain("A different conversation.");
    },
  );

  it("filters scores inclusively before hydration and keeps ranking", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.upload("Postgres supports separate clients.", "other");
    await f.poll();
    await f.poll();
    const [a, b] = [...f.stored.keys()];
    f.query.mockReturnValue(
      Effect.succeed([
        { id: a!, score: 0.7 },
        { id: b!, score: 0.9 },
        { id: "low", score: 0.69 },
      ]),
    );
    const response = await f.send("/search/passages", { mode: "semantic", query: "database" });
    expect(await response.json()).toMatchObject({
      results: [
        { id: b, score: 0.9 },
        { id: a, score: 0.7 },
      ],
    });
    expect(f.get).not.toHaveBeenCalledWith("low");
    expect(
      await (
        await f.send("/search/passages", { mode: "semantic", query: "database", minScore: 0.95 })
      ).json(),
    ).toMatchObject({ results: [] });
    expect(f.generate).not.toHaveBeenCalled();
  });

  it("generates from qualifying passages and returns citations with exact references", async () => {
    const f = fixture();
    const upload = await f.upload("SQLite avoids another server.");
    await f.poll();
    const response = await f.send("/search/answer", { mode: "semantic", query: "Why SQLite?" });
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      status: "answered",
      answer: "SQLite avoids another server. [1]",
      sources: [
        {
          citation: 1,
          text: "SQLite avoids another server.",
          reference: { transcriptId: upload.id, startByte: 0, endByte: upload.bytes.length },
        },
      ],
    });
    expect(f.generate).toHaveBeenCalledWith("Why SQLite?", [
      expect.objectContaining({ citation: 1, score: 0.9 }),
    ]);
  });

  it("skips generation without qualifying evidence", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    expect(
      await (
        await f.send("/search/answer", { mode: "semantic", query: "database", minScore: 0.95 })
      ).json(),
    ).toMatchObject({
      status: "no_matches",
      answer: null,
      sources: [],
    });
    expect(f.generate).not.toHaveBeenCalled();
  });

  it("handles empty indexes on all three routes", async () => {
    const f = fixture();
    expect(
      (await f.send("/search/transcript", { mode: "semantic", query: "database" })).status,
    ).toBe(404);
    expect(
      await (await f.send("/search/passages", { mode: "semantic", query: "database" })).json(),
    ).toMatchObject({
      results: [],
    });
    expect(
      await (await f.send("/search/answer", { mode: "semantic", query: "database" })).json(),
    ).toMatchObject({
      status: "no_matches",
      answer: null,
      sources: [],
    });
    expect(f.generate).not.toHaveBeenCalled();
  });

  it("lets the model abstain even when similar passages exist", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    f.generate.mockReturnValue(Effect.succeed({ answer: null, citations: [] }));
    expect(
      await (
        await f.send("/search/answer", { mode: "semantic", query: "Who chose SQLite?" })
      ).json(),
    ).toMatchObject({
      status: "insufficient_context",
      answer: null,
      sources: [],
    });
  });

  it.each([
    { answer: "Invented source. [9]", citations: [9] },
    { answer: "No citations.", citations: [] },
    { answer: "Wrong inline citation. [2]", citations: [1] },
    { answer: null, citations: [1] },
  ])("rejects invalid model citations: %j", async (generated) => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    f.generate.mockReturnValue(Effect.succeed(generated));
    expect(
      (await f.send("/search/answer", { mode: "semantic", query: "Why SQLite?" })).status,
    ).toBe(502);
  });

  it("reports generation failures without exposing upstream details", async () => {
    const f = fixture();
    await f.upload("SQLite avoids another server.");
    await f.poll();
    f.generate.mockReturnValue(
      Effect.fail(
        ServiceError({
          operation: "AI.generateAnswer",
          cause: Object.assign(new Error("Bearer secret; private transcript"), {
            status: 503,
            code: 10001,
          }),
        }),
      ),
    );
    const response = await f.send("/search/answer", { mode: "semantic", query: "database" });
    expect(response.status).toBe(502);
    expect(await response.json()).toEqual({ error: "Search service temporarily unavailable" });
  });

  it.each(routes)("requires auth and POST, validates inputs before retrieval: %s", async (path) => {
    const f = fixture();
    expect(
      (await f.send(path, { mode: "semantic", query: "database" }, "Bearer wrong")).status,
    ).toBe(401);
    expect(
      (
        await f.run(
          new Request(`https://example.com${path}`, {
            headers: { Authorization: `Bearer ${token}` },
          }),
        )
      ).status,
    ).toBe(405);
    for (const body of [
      { mode: "semantic", query: "" },
      { mode: "semantic", query: "database", minScore: 1.1 },
      { mode: "semantic", query: "database", minScore: -1.1 },
      { mode: "semantic", query: "database", minScore: "0.7" },
      { mode: "semantic", query: "database", minScore: null },
      { mode: "semantic", query: "word ".repeat(600) },
    ]) {
      expect((await f.send(path, body)).status).toBe(400);
    }
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.generate).not.toHaveBeenCalled();
  });
});
