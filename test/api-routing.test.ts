import { describe, expect, it, vi } from "vitest";
import { createApi } from "../src/server/api";
import { fixture, token } from "./fixture";

const transcriptId = "00000000-0000-0000-0000-000000000000";
const batchId = "a".repeat(64);
const routes = [
  ["/uploads", "POST"],
  [`/uploads/${transcriptId}`, "GET, DELETE"],
  [`/uploads/${transcriptId}/deletion`, "GET"],
  [`/uploads/${transcriptId}/content`, "PUT"],
  ["/search", "POST"],
  ["/search/passages", "POST"],
  ["/search/answer", "POST"],
  ["/search/transcript", "POST"],
  ["/indexing/batches/failed", "GET"],
  [`/indexing/batches/${batchId}`, "GET"],
  [`/indexing/batches/${batchId}/retry`, "POST"],
  ["/indexes/keyword/backfill", "POST"],
  ["/indexing/resume", "POST"],
] as const;

describe("Hono API compatibility", () => {
  it.each(routes)("preserves 405 and Allow on %s", async (path, method) => {
    const f = fixture();
    for (const wrongMethod of ["DELETE", "OPTIONS", "HEAD"].filter(
      (candidate) => !method.split(", ").includes(candidate),
    )) {
      const response = await f.run(
        new Request(`https://example.com${path}`, {
          method: wrongMethod,
          headers: { Authorization: `Bearer ${token}` },
        }),
      );
      expect(response.status).toBe(405);
      expect(response.headers.get("Allow")).toBe(method);
      expect(await response.text()).toBe("");
    }
    expect(f.objects.size).toBe(0);
    expect(f.embed).not.toHaveBeenCalled();
    expect(f.writeTranscript).not.toHaveBeenCalled();
  });

  it.each([
    "/search/unknown",
    "/search/",
    "/uploads/not-a-uuid/content",
    "/indexing/batches/not-a-hash",
    `/indexing/batches/${"a".repeat(63)}/retry`,
    "/ingest",
  ])("authenticates before returning 404 for %s", async (path) => {
    const f = fixture();
    expect((await f.send(path, {}, "Bearer wrong")).status).toBe(401);
    const response = await f.send(path, {});
    expect(response.status).toBe(404);
    expect(await response.json()).toEqual({ error: "Not found" });
    expect(response.headers.get("Cache-Control")).toBe("no-store");
    expect(f.objects.size).toBe(0);
  });

  it("does not consume a request body before authentication", async () => {
    const request = new Request("https://example.com/uploads", {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: "Bearer wrong" },
      body: "not valid JSON",
    });
    const response = await fixture().run(request);
    expect(response.status).toBe(401);
    expect(request.bodyUsed).toBe(false);
  });

  it("bounds chunked JSON by bytes even when Content-Length understates the body", async () => {
    const f = fixture();
    const init = {
      method: "POST",
      duplex: "half" as const,
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
        "Content-Length": "1",
      },
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("é".repeat(4096)));
          controller.enqueue(new TextEncoder().encode("é"));
          controller.close();
        },
      }),
    };
    const response = await f.run(new Request("https://example.com/uploads", init));
    expect(response.status).toBe(413);
    expect(await response.json()).toEqual({ error: "Body exceeds 8192 bytes" });
    expect(f.objects.size).toBe(0);
  });

  it("keeps bindings isolated across concurrent requests to one router", async () => {
    const app = createApi<{ API_TOKEN: string; label: string }>(async (_program, env) => {
      await Promise.resolve();
      return Response.json({ label: env.label });
    });
    const request = (secret: string) =>
      new Request("https://example.com/search", {
        method: "POST",
        headers: { Authorization: `Bearer ${secret}` },
      });
    const responses = await Promise.all([
      app.fetch(request("first"), { API_TOKEN: "first", label: "first services" }),
      app.fetch(request("second"), { API_TOKEN: "second", label: "second services" }),
      app.fetch(request("first"), { API_TOKEN: "second", label: "second services" }),
    ]);
    expect(await responses[0]!.json()).toEqual({ label: "first services" });
    expect(await responses[1]!.json()).toEqual({ label: "second services" });
    expect(responses[2]!.status).toBe(401);
  });

  it("sanitizes unexpected runner errors instead of exposing them through Hono", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const app = createApi<{ API_TOKEN: string }>(async () => {
        throw new Error("private transcript and upstream credentials");
      });
      const response = await app.fetch(
        new Request("https://example.com/search", {
          method: "POST",
          headers: { Authorization: `Bearer ${token}` },
        }),
        { API_TOKEN: token },
      );
      expect(response.status).toBe(500);
      expect(response.headers.get("Cache-Control")).toBe("no-store");
      expect(await response.json()).toEqual({ error: "Internal server error" });
      expect(log).toHaveBeenCalledExactlyOnceWith("Unexpected API failure");
    } finally {
      log.mockRestore();
    }
  });
});
