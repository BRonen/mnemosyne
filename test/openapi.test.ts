import { createHash } from "node:crypto";
import { Schema } from "effect";
import { describe, expect, it, vi } from "vitest";
import { createApi } from "../src/server/api";
import {
  AnswerResponse,
  BackfillResponse,
  BatchResponse,
  ErrorResponse,
  FailedBatchesResponse,
  RetryBatchResponse,
  SearchResponse,
  UploadCreatedResponse,
  UploadReceivedResponse,
  UploadStatusResponse,
} from "../src/shared/api-schemas";
import { SearchInput } from "../src/server/query-engine/model";
import { fixture, token } from "./fixture";

// The subset inspected below; production schema conversion is also exercised in workerd.
type Operation = {
  operationId: string;
  security?: unknown;
  parameters: unknown[];
  requestBody: {
    content: Record<
      string,
      {
        schema: {
          required: string[];
          properties: Record<string, Record<string, unknown>>;
        };
      }
    >;
  };
  responses: Record<
    string,
    {
      content: Record<string, { schema: unknown }>;
      headers: Record<string, unknown>;
    }
  >;
};
type Spec = {
  openapi: string;
  servers: unknown;
  security: unknown;
  components: {
    securitySchemes: { bearerAuth: unknown };
    schemas: Record<string, Operation["requestBody"]["content"][string]["schema"]>;
  };
  paths: Record<string, Record<string, Operation>>;
};
const operation = (spec: Spec, path: string, method = "post") => spec.paths[path]![method]!;

const expectedRoutes = {
  "/uploads": "post",
  "/uploads/{transcriptId}/content": "put",
  "/uploads/{transcriptId}": "get,delete",
  "/uploads/{transcriptId}/deletion": "get",
  "/search": "post",
  "/search/passages": "post",
  "/search/answer": "post",
  "/search/transcript": "post",
  "/indexing/batches/failed": "get",
  "/indexing/health": "get",
  "/indexing/batches/{batchId}": "get",
  "/indexing/batches/{batchId}/retry": "post",
  "/indexes/keyword/backfill": "post",
  "/indexing/resume": "post",
};

describe("OpenAPI documentation", () => {
  it("serves public docs and documents every API operation with bearer authentication", async () => {
    const runner = vi.fn();
    const api = createApi(runner);
    const response = await api.request("/openapi.json", {}, { API_TOKEN: "secret-not-for-docs" });
    expect(response.status).toBe(200);
    const spec = await response.json<Spec>();
    expect(spec.openapi).toBe("3.1.0");
    expect(spec.servers).toEqual([{ url: "/", description: "Current server" }]);
    expect(spec.components.securitySchemes.bearerAuth).toMatchObject({
      type: "http",
      scheme: "bearer",
    });
    expect(spec.security).toEqual([{ bearerAuth: [] }]);
    expect(Object.keys(spec.paths).sort()).toEqual(Object.keys(expectedRoutes).sort());
    const ids = new Set();
    for (const [path, methods] of Object.entries(expectedRoutes)) {
      const item = spec.paths[path]!;
      expect(Object.keys(item).sort()).toEqual(methods.split(",").sort());
      for (const method of methods.split(",")) {
        const operation = item[method]!;
        expect(operation.security ?? spec.security).toEqual([{ bearerAuth: [] }]);
        expect(operation.responses[401]!.content["application/json"]!.schema).toBeDefined();
        expect(operation.responses[503]).toBeDefined();
        expect(operation.responses[405]!.headers.Allow).toBeDefined();
        expect(operation.operationId).toEqual(expect.any(String));
        ids.add(operation.operationId);
      }
    }
    expect(ids.size).toBe(
      Object.values(expectedRoutes).flatMap((methods) => methods.split(",")).length,
    );
    const checkRefs = (value: unknown): void => {
      if (value === null || typeof value !== "object") return;
      if ("$ref" in value) {
        expect(value.$ref).toMatch(/^#\/components\/schemas\//);
        expect(spec.components.schemas[String(value.$ref).split("/").at(-1)!]).toBeDefined();
      }
      for (const child of Object.values(value)) checkRefs(child);
    };
    checkRefs(spec);
    expect(JSON.stringify(spec)).not.toContain("secret-not-for-docs");
    const docs = await api.request("/docs", {}, {});
    expect(docs.status).toBe(200);
    expect(docs.headers.get("Content-Type")).toContain("text/html");
    const html = await docs.text();
    expect(html).toContain("SwaggerUIBundle");
    expect(html).toContain("/openapi.json");
    expect(html).toContain("persistAuthorization: false");
    expect(html).toContain('validatorUrl: ""');
    expect(runner).not.toHaveBeenCalled();
    expect((await api.request("/search", { method: "POST" }, { API_TOKEN: "secret" })).status).toBe(
      401,
    );
    expect((await api.request("/openapi.json", {}, {})).status).toBe(200);
  });

  it("generates Effect input constraints and documents streaming media, parameters, and headers", async () => {
    const spec = await (await createApi(vi.fn()).request("/openapi.json", {}, {})).json<Spec>();
    expect(operation(spec, "/search").requestBody.content["application/json"]!.schema).toEqual({
      $ref: "#/components/schemas/SearchInput",
    });
    const input = spec.components.schemas.SearchInput!;
    expect(input.required).toEqual(["query"]);
    expect(input.properties.query).toMatchObject({
      type: "string",
      minLength: 1,
      maxLength: 4096,
      pattern: "\\S",
    });
    expect(input.properties.topK).toMatchObject({ type: "integer", minimum: 1, maximum: 10 });
    expect(input.properties.minScore).toMatchObject({ type: "number", minimum: -1, maximum: 1 });
    expect(input.properties.mode).toMatchObject({
      type: "string",
      enum: ["semantic", "keyword", "hybrid"],
    });
    // JSON null is not equivalent to an omitted optional key in the API.
    expect(Schema.is(SearchInput)({ query: "backups", topK: null })).toBe(false);
    expect(input.properties.topK!.anyOf).toBeUndefined();
    const upload = spec.components.schemas.UploadInput!;
    expect(upload.properties.sizeBytes).toMatchObject({
      type: "integer",
      minimum: 1,
      maximum: 67108864,
    });
    const put = operation(spec, "/uploads/{transcriptId}/content", "put");
    expect(put.parameters).toContainEqual(
      expect.objectContaining({
        name: "transcriptId",
        in: "path",
        required: true,
        schema: { type: "string", pattern: "^(?:[a-f0-9-]{36}|[a-f0-9]{64})$" },
      }),
    );
    expect(Object.keys(put.requestBody.content)).toEqual(["text/plain"]);
    const download = operation(spec, "/search/transcript").responses;
    expect(Object.keys(download[200]!.content)).toEqual(["text/plain"]);
    for (const header of [
      "ETag",
      "Content-Length",
      "X-Transcript-Id",
      "X-Match-Start-Byte",
      "X-Match-End-Byte",
      "X-Search-Degraded",
    ])
      expect(download[200]!.headers[header]).toBeDefined();
    expect(download[404]).toBeDefined();
    expect(download[409]).toBeDefined();
    expect(operation(spec, "/indexing/batches/{batchId}/retry").requestBody).toBeUndefined();
  });

  it("keeps documented response schemas aligned with real upload, query, and indexing responses", async () => {
    const f = fixture();
    const check = async <S extends Schema.ConstraintDecoder<unknown>>(
      schema: S,
      response: Response,
      status = 200,
    ) => {
      expect(response.status).toBe(status);
      const value = await response.json();
      return Schema.decodeUnknownSync(schema)(value) as S["Type"];
    };
    const get = (path: string) =>
      f.run(
        new Request(`https://example.com${path}`, {
          headers: { Authorization: `Bearer ${token}` },
        }),
      );
    const text = "SQLite avoids another server. Café São Paulo 🌱.";
    const upload = await check(
      UploadCreatedResponse,
      await f.send("/uploads", {
        source: "postmortem",
        sha256: createHash("sha256").update(text).digest("hex"),
        sizeBytes: new TextEncoder().encode(text).length,
      }),
      201,
    );
    await check(
      UploadReceivedResponse,
      await f.run(
        new Request(`https://example.com${upload.uploadPath}`, {
          method: "PUT",
          headers: { Authorization: `Bearer ${token}`, "Content-Type": "text/plain" },
          body: text,
        }),
      ),
      201,
    );
    await check(UploadStatusResponse, await get(`/uploads/${upload.transcriptId}`));
    await f.poll();
    await check(UploadStatusResponse, await get(`/uploads/${upload.transcriptId}`));
    for (const mode of ["semantic", "keyword", "hybrid"]) {
      for (const path of ["/search", "/search/passages"])
        await check(SearchResponse, await f.send(path, { query: "SQLite", mode }));
    }
    await check(
      AnswerResponse,
      await f.send("/search/answer", { query: "Why SQLite?", mode: "semantic" }),
    );
    await check(BackfillResponse, await f.send("/indexes/keyword/backfill", {}));
    const batch = [...f.batches.values()][0]!;
    await check(BatchResponse, await get(`/indexing/batches/${batch.id}`));
    f.batches.set(batch.id, {
      ...batch,
      state: "failed",
      lease_token: null,
      lease_until: 0,
      last_error: "Vectorize.upsert",
    });
    const failed = await check(FailedBatchesResponse, await get("/indexing/batches/failed"));
    expect(failed.batches).toHaveLength(1);
    await check(UploadStatusResponse, await get(`/uploads/${upload.transcriptId}`));
    await check(RetryBatchResponse, await f.send(`/indexing/batches/${batch.id}/retry`, {}));
    await check(ErrorResponse, await f.send("/search", {}), 400);
  });
});
