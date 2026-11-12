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
import { cloudflareLayer, Embeddings, Vectors } from "../src/server/query-engine/services";
import { embedding } from "./fixture";

const fixture = () => {
  const env = {
    AI: { run: vi.fn<Parameters<typeof cloudflareLayer>[0]["AI"]["run"]>() },
    DOCUMENTS: {
      get: vi.fn<Env["DOCUMENTS"]["get"]>(),
      put: vi.fn<Env["DOCUMENTS"]["put"]>(),
    },
    VECTORS: {
      deleteByIds: vi.fn<Env["VECTORS"]["deleteByIds"]>(),
      getByIds: vi.fn<Env["VECTORS"]["getByIds"]>(),
      upsert: vi.fn<Env["VECTORS"]["upsert"]>(),
      query: vi.fn<Env["VECTORS"]["query"]>(),
    },
  };
  return { env, layer: cloudflareLayer(env) };
};

describe("Cloudflare adapters", () => {
  it("uses the fixed model and pooling and extracts the embedding", async () => {
    const f = fixture();
    const values = Array(DIMENSIONS).fill(0.1);
    f.env.AI.run.mockResolvedValue({ data: [values] });
    const result = await Effect.runPromise(
      Embeddings.use((embeddings) => embeddings.embed("database")).pipe(Effect.provide(f.layer)),
    );
    expect(result).toEqual(values);
    expect(f.env.AI.run).toHaveBeenCalledWith(EMBEDDING_MODEL, {
      text: ["database"],
      pooling: EMBEDDING_POOLING,
    });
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
  ])("rejects malformed embeddings before they can reach Vectorize", async (response) => {
    const f = fixture();
    f.env.AI.run.mockResolvedValue(response);
    const operation = await Effect.runPromise(
      Embeddings.use((embeddings) => embeddings.embed("database")).pipe(
        Effect.provide(f.layer),
        Effect.catchTag("ServiceError", (error) => Effect.succeed(error.operation)),
      ),
    );
    expect(operation).toBe("AI.invalidEmbedding");
  });

  it("reads the v2 mutation ID even though Wrangler generates legacy binding types", async () => {
    const f = fixture();
    // The extra legacy fields only satisfy the generated type. The adapter uses
    // the actual v2 mutationId field and validates it at runtime.
    const response = {
      count: 1,
      ids: ["id"],
      mutationId: "mutation-id",
    };
    f.env.VECTORS.upsert.mockResolvedValue(response);
    const result = await Effect.runPromise(
      Vectors.use((vectors) => vectors.upsert([{ id: "id", values: embedding(1) }])).pipe(
        Effect.provide(f.layer),
      ),
    );
    expect(result).toBe("mutation-id");
  });

  it("rejects a legacy index response instead of reporting false acceptance", async () => {
    const f = fixture();
    f.env.VECTORS.upsert.mockResolvedValue({ count: 1, ids: ["id"] });
    const result = await Effect.runPromise(
      Vectors.use((vectors) => vectors.upsert([{ id: "id", values: embedding(1) }])).pipe(
        Effect.provide(f.layer),
        Effect.catchTag("ServiceError", (error) => Effect.succeed(error.operation)),
      ),
    );
    expect(result).toBe("Vectorize.invalidMutation");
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
      f.env.AI.run.mockRejectedValue(cause);
      const error = await Effect.runPromise(
        Embeddings.use((embeddings) => embeddings.embed("database")).pipe(
          Effect.provide(f.layer),
          Effect.flip,
        ),
      );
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
    const error = ServiceError({ operation: "D1.passageOwner", cause });
    expect(error.cause).toBe(cause);
    expect(serviceErrorDetails(error)).toEqual({
      operation: "D1.passageOwner",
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
});
