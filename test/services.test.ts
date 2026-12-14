import { expectFailure } from "./simulation";
import {
  ServiceError,
  serviceErrorDetails,
  DIMENSIONS,
  EMBEDDING_MODEL,
  EMBEDDING_POOLING,
} from "../src/server/query-engine/model";
import {
  DeletionReader,
  DeletionWriter,
  Outbox,
  PassageOwners,
} from "../src/server/query-engine/state";
import type {
  requestEngineLayer,
  processorEngineLayer,
} from "../src/server/query-engine/coordination";
import { Effect, type Layer } from "effect";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { embeddingLayer, Embeddings } from "../src/server/query-engine/services";

const fixture = () => {
  const run = vi.fn<Parameters<typeof embeddingLayer>[0]["AI"]["run"]>();
  const layer = embeddingLayer({ AI: { run } });
  return {
    run,
    embed: (text = "database") =>
      Embeddings.use((embeddings) => embeddings.embed(text)).pipe(Effect.provide(layer)),
    embedMany: (texts: readonly string[]) =>
      Embeddings.use((embeddings) => embeddings.embedMany(texts)).pipe(Effect.provide(layer)),
  };
};

describe("Cloudflare adapters", () => {
  it("uses the fixed model and pooling and extracts the embedding", async () => {
    const f = fixture();
    const values = Array(DIMENSIONS).fill(0.1);
    f.run.mockResolvedValue({ data: [values] });
    const result = await Effect.runPromise(f.embed());
    expect(result).toEqual(values);
    expect(f.run).toHaveBeenCalledWith(
      EMBEDDING_MODEL,
      {
        text: ["database"],
        pooling: EMBEDDING_POOLING,
      },
      { signal: undefined },
    );
  });

  it.each([
    null,
    "unexpected response",
    { request_id: "unexpected-async-response" },
    { data: "invalid" },
    { data: [Array(DIMENSIONS).fill(1), Array(DIMENSIONS).fill(1)] },
    { data: [] },
    { data: [[1, 2]] },
    { data: [Array(DIMENSIONS).fill(NaN)] },
    { data: [Array(DIMENSIONS).fill(0)] },
  ])("rejects malformed embeddings before storage", async (response) => {
    const f = fixture();
    f.run.mockResolvedValue(response);
    await expectFailure(f.embed(), { operation: "AI.invalidEmbedding" });
  });
  it("sends multiple texts in one inference and preserves response order", async () => {
    const f = fixture();
    const a = Array(DIMENSIONS).fill(1),
      b = Array(DIMENSIONS).fill(2);
    f.run.mockResolvedValue({ data: [a, b] });
    const result = await Effect.runPromise(f.embedMany(["one", "two"]));
    expect(result).toEqual([a, b]);
    expect(f.run).toHaveBeenCalledTimes(1);
    expect(f.run.mock.calls[0]![1]).toMatchObject({ text: ["one", "two"] });
  });
  it("rejects missing vectors in a batch before storing any result", async () => {
    const f = fixture();
    f.run.mockResolvedValue({ data: [Array(DIMENSIONS).fill(1)] });
    const result = await Effect.runPromise(f.embedMany(["one", "two"]).pipe(Effect.flip));
    expect(result.operation).toBe("AI.invalidEmbedding");
  });
});

describe("service capabilities and diagnostics", () => {
  it("provides deletion mutation capabilities only to the processor", () => {
    type RequestServices = Layer.Success<ReturnType<typeof requestEngineLayer>>;
    type ProcessorServices = Layer.Success<ReturnType<typeof processorEngineLayer>>;
    expectTypeOf<
      Extract<RequestServices, typeof DeletionWriter.Identifier>
    >().toEqualTypeOf<never>();
    expectTypeOf<Extract<RequestServices, typeof Outbox.Identifier>>().toEqualTypeOf<never>();
    expectTypeOf<Extract<RequestServices, typeof DeletionReader.Identifier>>().toEqualTypeOf<
      typeof DeletionReader.Identifier
    >();
    expectTypeOf<Extract<RequestServices, typeof PassageOwners.Identifier>>().toEqualTypeOf<
      typeof PassageOwners.Identifier
    >();
    expectTypeOf<Extract<ProcessorServices, typeof DeletionWriter.Identifier>>().toEqualTypeOf<
      typeof DeletionWriter.Identifier
    >();
  });

  it.each([
    [400, false],
    [429, true],
    [503, true],
  ] as const)(
    "retains provider causes and preserves retry handling for status %s",
    async (status, retryable) => {
      const f = fixture();
      const cause = Object.assign(new Error("private provider response"), { status, code: 10001 });
      f.run.mockRejectedValue(cause);
      const error = await Effect.runPromise(f.embed().pipe(Effect.flip));
      expect(error.cause).toBe(cause);
      expect(error.retryable).toBe(retryable);
      expect(serviceErrorDetails(error)).toMatchObject({
        operation: "AI.embed",
        providerStatus: status,
        providerCode: 10001,
      });
      expect(JSON.stringify(error)).not.toContain("private provider response");
    },
  );

  it("extracts safe nested diagnostics without logging messages, SQL, tokens or stacks", () => {
    const inner = Object.assign(
      new Error("no such table: private_table; Bearer secret; transcript text"),
      { code: "SQLITE_ERROR" },
    );
    const cause = Object.assign(new Error("request body: private text", { cause: inner }), {
      status: 500,
    });
    const error = ServiceError({ operation: "Postgres.passageOwner", cause });
    expect(error.cause).toBe(cause);
    expect(serviceErrorDetails(error)).toEqual({
      operation: "Postgres.passageOwner",
      retryable: true,
      providerStatus: 500,
      providerCode: "SQLITE_ERROR",
      reason: "missing_table",
    });
    expect(Object.getOwnPropertyDescriptor(error, "cause")?.enumerable).toBe(false);
    for (const text of ["secret", "private_table", "transcript text", "request body"])
      expect(JSON.stringify(serviceErrorDetails(error))).not.toContain(text);
  });

  it("rejects arbitrary codes and bounds cyclic cause traversal", () => {
    const cause = {
      status: 700,
      code: "Bearer secret",
      message: "private",
      cause: undefined as unknown,
    };
    cause.cause = cause;
    expect(serviceErrorDetails(ServiceError({ operation: "R2.read", cause }))).toEqual({
      operation: "R2.read",
      retryable: true,
      providerStatus: undefined,
      providerCode: undefined,
      reason: undefined,
    });
  });

  it("retains PostgreSQL SQLSTATE without exposing query details", () => {
    const details = serviceErrorDetails(
      ServiceError({
        operation: "Postgres.queryKeyword",
        cause: Object.assign(new Error('relation "private_table" does not exist'), {
          code: "42P01",
          query: "SELECT private_text FROM private_table",
        }),
      }),
    );
    expect(details.providerCode).toBe("42P01");
    expect(JSON.stringify(details)).not.toContain("private");
  });
});
