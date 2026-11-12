import { describe, expect, it } from "vitest";
import { DIMENSIONS } from "../src/server/query-engine/model";
import { fixture, token } from "./fixture";

describe("upload and search API", () => {
  it("creates an upload without embeddings and returns exact references after cron", async () => {
    const f = fixture();
    const text = "User: SQLite avoids a separate database server. Café ☕.";
    const upload = await f.upload(text);
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.indexed.size).toBe(0);
    await f.poll();
    const response = await f.send("/search", {
      mode: "semantic",
      query: "Why an embedded database?",
    });
    expect(response.status).toBe(200);
    expect(response.headers.get("Cache-Control")).toBe("no-store");
    expect(await response.json()).toMatchObject({
      results: [
        {
          id: expect.stringMatching(/^[a-f0-9]{64}$/),
          text,
          source: "conversation-1",
          chunkIndex: 0,
          score: 0.9,
          reference: {
            transcriptId: upload.id,
            objectKey: upload.key,
            etag: upload.etag,
            startByte: 0,
            endByte: upload.bytes.length,
          },
        },
      ],
    });
    expect(f.query).toHaveBeenCalledWith(Array(DIMENSIONS).fill(25), 5);
    const status = await f.run(
      new Request(`https://example.com/uploads/${upload.id}`, {
        headers: { Authorization: `Bearer ${token}` },
      }),
    );
    expect(await status.json()).toMatchObject({ status: "submitted", indexedPassages: 1 });
    expect(f.objects.get(upload.key)?.bytes).toEqual(upload.bytes);
  });
  it("returns an empty result set for an empty index", async () => {
    expect(
      await (await fixture().send("/search", { mode: "semantic", query: "database" })).json(),
    ).toMatchObject({
      results: [],
    });
  });
  it("honors topK and ranking", async () => {
    const f = fixture();
    await f.upload("First database discussion.");
    await f.upload("Second database discussion.", "conversation-2");
    await f.poll();
    await f.poll();
    const response = await f.send("/search", { mode: "semantic", query: "database", topK: 2 });
    expect(await response.json()).toMatchObject({
      results: [...f.stored.values()].map((doc) => ({ text: doc.text, source: doc.source })),
    });
    expect(f.query).toHaveBeenLastCalledWith(Array(DIMENSIONS).fill(8), 2);
  });
  it("omits stale vectors with missing passage objects", async () => {
    const f = fixture();
    await f.upload("Database discussion.");
    await f.poll();
    f.stored.clear();
    expect(
      await (await f.send("/search", { mode: "semantic", query: "database" })).json(),
    ).toMatchObject({ results: [] });
  });
  it.each(["", "Bearer wrong", `Basic ${token}`])(
    "rejects invalid authorization: %s",
    async (authorization) => {
      const f = fixture();
      expect(
        (await f.send("/uploads", { source: "test", sizeBytes: 10 }, authorization)).status,
      ).toBe(401);
      expect(f.objects.size).toBe(0);
      expect(f.embed).not.toHaveBeenCalled();
    },
  );
  it("fails closed without a configured token", async () => {
    expect((await fixture().run(new Request("https://example.com/search"), "")).status).toBe(503);
  });
  it.each([
    ["/uploads", {}],
    ["/uploads", { source: " ", sizeBytes: 1 }],
    ["/uploads", { source: "test", sizeBytes: 0 }],
    ["/uploads", { source: "test", sizeBytes: 67108865 }],
    ["/uploads", { source: "test", sizeBytes: 1.5 }],
    ["/search", { mode: "semantic", query: "" }],
    ["/search", { mode: "semantic", query: "a".repeat(4097) }],
    ["/search", { mode: "semantic", query: "word ".repeat(600) }],
    ["/search", { mode: "semantic", query: "database", topK: 0 }],
    ["/search", { mode: "semantic", query: "database", topK: 11 }],
    ["/search", { mode: "semantic", query: "database", topK: 1.5 }],
    ["/search", { mode: "semantic", query: "database", topK: "5" }],
  ])("validates before using services: %s %j", async (path, body) => {
    const f = fixture();
    expect((await f.send(path, body)).status).toBe(400);
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.objects.size).toBe(0);
  });
  it.each([
    ["{", "application/json", 400],
    ["{}", "text/plain", 415],
    ["a".repeat(8193), "application/json", 413],
  ])("rejects malformed/non-JSON/oversized bodies", async (body, contentType, status) => {
    const f = fixture();
    const response = await f.run(
      new Request("https://example.com/uploads", {
        method: "POST",
        headers: { Authorization: `Bearer ${token}`, "Content-Type": contentType },
        body,
      }),
    );
    expect(response.status).toBe(status);
    expect(f.objects.size).toBe(0);
  });
  it("reports old routes, missing uploads and wrong methods", async () => {
    const f = fixture();
    expect((await f.send("/ingest", {})).status).toBe(404);
    expect(
      (
        await f.run(
          new Request("https://example.com/uploads/00000000-0000-0000-0000-000000000000", {
            headers: { Authorization: `Bearer ${token}` },
          }),
        )
      ).status,
    ).toBe(404);
    const response = await f.run(
      new Request("https://example.com/search", { headers: { Authorization: `Bearer ${token}` } }),
    );
    expect(response.status).toBe(405);
    expect(response.headers.get("Allow")).toBe("POST");
  });
});
