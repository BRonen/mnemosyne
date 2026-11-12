import { describe, expect, it, vi } from "vitest";
import { parseResponse } from "../src/scripts/api";
import {
  UploadCreatedResponse,
  UploadReceivedResponse,
  UploadStatusResponse,
} from "../src/shared/api-schemas";
import {
  queryEngine,
  responseKinds,
  type ResponseKind,
  type SearchMode,
} from "../src/scripts/query";

describe("frontend query routing", () => {
  for (const mode of ["hybrid", "semantic", "keyword"] as const) {
    for (const kind of ["answer", "passages", "transcript"] as const) {
      it(`requests ${kind} with ${mode} retrieval`, async () => {
        const fetcher = vi.fn<typeof fetch>().mockResolvedValue(
          kind === "transcript"
            ? new Response("User: Café 🌱\r\n", {
                headers: {
                  "X-Search-Used-Modes": mode,
                  "X-Match-Start-Byte": "0",
                  "X-Match-End-Byte": "8",
                },
              })
            : Response.json(
                kind === "answer"
                  ? {
                      status: "answered",
                      answer: "An answer. [1]",
                      sources: [
                        {
                          id: "passage-1",
                          score: 0.9,
                          scoreType: "cosine",
                          citation: 1,
                          text: "Evidence",
                          source: "demo",
                        },
                      ],
                      retrieval: {
                        requestedMode: mode,
                        degraded: false,
                        usedModes: mode === "hybrid" ? ["semantic", "keyword"] : [mode],
                        failedModes: [],
                      },
                    }
                  : {
                      results: [],
                      retrieval: {
                        requestedMode: mode,
                        degraded: false,
                        usedModes: mode === "hybrid" ? ["semantic", "keyword"] : [mode],
                        failedModes: [],
                      },
                    },
              ),
        );
        const result = await queryEngine("Why SQLite?", mode, kind, "test-token", fetcher);
        expect(fetcher).toHaveBeenCalledOnce();
        const [path, init] = fetcher.mock.calls[0]!;
        expect(path).toBe(`/search/${kind}`);
        expect(new Headers(init!.headers).get("Authorization")).toBe("Bearer test-token");
        expect(JSON.parse(init!.body as string)).toEqual({
          query: "Why SQLite?",
          mode,
          ...(kind === "transcript" ? {} : { topK: 5 }),
        });
        expect(result.kind).toBe(kind);
        if (result.kind === "transcript") {
          expect(result.data.preview).toBe("User: Café 🌱\r\n");
          expect(result.data.startByte).toBe("0");
          expect(result.data.truncated).toBe(false);
        }
      });
    }
  }

  it("keeps the original download bytes while limiting the transcript preview", async () => {
    const bytes = new TextEncoder().encode("\uFEFFCafé 🌱\r\n".repeat(10000));
    const fetcher = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(bytes, {
        headers: { "X-Search-Degraded": "true", "X-Search-Used-Modes": "keyword" },
      }),
    );
    const result = await queryEngine("Café", "hybrid", "transcript", "test", fetcher);
    expect(result.kind).toBe("transcript");
    if (result.kind !== "transcript") throw new Error("Expected transcript");
    expect(result.data.truncated).toBe(true);
    expect(result.data.preview.length).toBeLessThanOrEqual(65536);
    expect(new Uint8Array(await result.data.blob.arrayBuffer())).toEqual(bytes);
    expect(result.data.retrieval).toEqual({ degraded: true, usedModes: ["keyword"] });
  });

  it("preserves successful responses when answer generation fails in all-three mode", async () => {
    const fetcher = vi.fn<typeof fetch>().mockImplementation(async (url) =>
      String(url).endsWith("answer")
        ? Response.json({ error: "Answer generation unavailable" }, { status: 502 })
        : String(url).endsWith("transcript")
          ? new Response("Original transcript")
          : Response.json({
              results: [],
              retrieval: {
                requestedMode: "keyword",
                degraded: false,
                usedModes: ["keyword"],
                failedModes: [],
              },
            }),
    );
    const results = await Promise.allSettled(
      responseKinds("all").map((kind) => queryEngine("SQLite", "keyword", kind, "test", fetcher)),
    );
    expect(results.map((result) => result.status)).toEqual(["rejected", "fulfilled", "fulfilled"]);
  });

  it.each([401, 404, 409, 502])(
    "handles an HTTP %s response without decoding it as a transcript",
    async (code) => {
      const fetcher = vi
        .fn<typeof fetch>()
        .mockResolvedValue(Response.json({ error: "Request unavailable" }, { status: code }));
      await expect(
        queryEngine(
          "SQLite",
          "hybrid" as SearchMode,
          "transcript" as ResponseKind,
          "test",
          fetcher,
        ),
      ).rejects.toThrow(code === 401 ? "The API token was not accepted." : "Request unavailable");
    },
  );

  it.each([
    [
      "answer",
      {
        status: "answered",
        answer: null,
        sources: [],
        retrieval: {
          requestedMode: "hybrid",
          usedModes: ["keyword"],
          failedModes: ["semantic"],
          degraded: true,
        },
      },
    ],
    ["answer", { status: "answered", answer: 42, sources: [], retrieval: {} }],
    ["passages", { results: [{ text: "secret transcript" }], retrieval: {} }],
    ["passages", null],
  ] as const)("rejects malformed %s JSON before rendering it", async (kind, body) => {
    const fetcher = vi.fn<typeof fetch>().mockResolvedValue(Response.json(body));
    await expect(queryEngine("SQLite", "hybrid", kind, "test", fetcher)).rejects.toThrow(
      "Invalid response from the API. Please try again.",
    );
  });

  it.each([UploadCreatedResponse, UploadReceivedResponse, UploadStatusResponse])(
    "parses upload responses instead of asserting their type",
    async (schema) => {
      await expect(
        parseResponse(schema, Response.json({ status: "unexpected", transcriptId: 123 })),
      ).rejects.toThrow("Invalid response from the API. Please try again.");
    },
  );

  it("uses a safe fallback when an error response is not the documented JSON shape", async () => {
    const fetcher = vi
      .fn<typeof fetch>()
      .mockResolvedValue(Response.json({ error: { privateDetail: "secret" } }, { status: 502 }));
    await expect(queryEngine("SQLite", "hybrid", "passages", "test", fetcher)).rejects.toThrow(
      "Request failed (502). Please try again.",
    );
  });

  it("rejects malformed JSON with a safe error", async () => {
    const fetcher = vi.fn<typeof fetch>().mockResolvedValue(new Response("not JSON"));
    await expect(queryEngine("SQLite", "hybrid", "passages", "test", fetcher)).rejects.toThrow(
      "Invalid response from the API. Please try again.",
    );
  });
});
