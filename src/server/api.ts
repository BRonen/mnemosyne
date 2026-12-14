import {
  serviceErrorDetails,
  HttpError,
  SearchInput,
  UploadInput,
  type ServiceError,
} from "./query-engine/model";
import { emitMetric } from "./telemetry";
import {
  indexingHealth,
  getBatch,
  failedBatches,
  retryBatch,
  backfillKeywords,
  KeywordBackfillInput,
  ResumeInput,
  resumeTranscripts,
  createUpload,
  receiveUpload,
  uploadStatus,
} from "./query-engine/transcripts";
import { timingSafeEqual } from "node:crypto";
import { Effect, Schema } from "effect";
import { Hono, type Context, type Handler } from "hono";
import { swaggerUI } from "@hono/swagger-ui";
import { describeRoute, openAPIRouteHandler } from "hono-openapi";
import { apiOperations, deleteTranscriptOperation, openApiOptions } from "./openapi";
import { jsonResponse, readJson } from "./http";
import { search, searchPassages, searchTranscript } from "./query-engine/search";
import { answerQuery } from "./query-engine/answers";
import { tokenCount } from "./query-engine/chunking";
import { requestDeletion, deletionStatus } from "./query-engine/deletion";

type ApiServices = Effect.Services<
  | ReturnType<typeof search>
  | ReturnType<typeof searchTranscript>
  | ReturnType<typeof answerQuery>
  | ReturnType<typeof createUpload>
  | ReturnType<typeof receiveUpload>
  | ReturnType<typeof uploadStatus>
  | ReturnType<typeof getBatch>
  | ReturnType<typeof backfillKeywords>
>;
type ApiEffect = Effect.Effect<Response, HttpError | ServiceError, ApiServices>;

const jsonInput = <A>(
  request: Request,
  decode: (body: unknown) => Effect.Effect<A, Schema.SchemaError>,
  message: string,
) =>
  readJson(request).pipe(
    Effect.flatMap((body) =>
      decode(body).pipe(Effect.mapError(() => HttpError({ status: 400, message }))),
    ),
  );

const searchInput = (request: Request) =>
  jsonInput(
    request,
    Schema.decodeUnknownEffect(SearchInput),
    "Expected query (1–4096 nonblank characters), mode (semantic, keyword, hybrid), optional integer topK (1–10), and optional semantic minScore (-1–1)",
  ).pipe(
    Effect.flatMap((input) =>
      input.mode === "keyword" && input.minScore !== undefined
        ? Effect.fail(
            HttpError({
              status: 400,
              message: "minScore is a cosine cutoff; omit it in keyword mode",
            }),
          )
        : input.mode !== "keyword" && tokenCount(input.query) > 512
          ? Effect.fail(
              HttpError({ status: 400, message: "Query exceeds the model's 512-token limit" }),
            )
          : Effect.succeed(input),
    ),
  );

// Bindings are request-scoped. Production supplies Wrangler's Env; tests supply
// a token and an Effect runner backed by isolated in-memory services.
export const createApi = <Bindings extends { API_TOKEN?: string }>(
  run: (
    program: Effect.Effect<Response, never, ApiServices>,
    bindings: Bindings,
    signal: AbortSignal,
    workload: "search" | "lifecycle",
  ) => Promise<Response>,
) => {
  type ApiEnvironment = { Bindings: Bindings };
  const app = new Hono<ApiEnvironment>();

  // Public documentation is registered before authentication. No bindings or
  // transcript data enter the generated spec; try-it-out uses the user's token.
  app.get("/openapi.json", openAPIRouteHandler(app, openApiOptions));
  app.get(
    "/docs",
    swaggerUI({
      url: "/openapi.json",
      title: "Conversation Search API",
      persistAuthorization: false,
      validatorUrl: "",
    }),
  );

  app.use("*", async (c, next) => {
    const token = c.env.API_TOKEN;
    if (!token) return jsonResponse({ error: "API token is not configured" }, 503);
    const provided = Buffer.from(c.req.header("Authorization") ?? "");
    const expected = Buffer.from(`Bearer ${token}`);
    if (provided.length !== expected.length || !timingSafeEqual(provided, expected)) {
      return jsonResponse({ error: "Unauthorized" }, 401);
    }
    await next();
  });

  const execute = (c: Context<ApiEnvironment>, operation: ApiEffect) =>
    run(
      operation.pipe(
        Effect.catchTags({
          HttpError: (error) =>
            Effect.succeed(jsonResponse({ error: error.message }, error.status)),
          ServiceError: (error) =>
            Effect.logError("Backend operation failed", serviceErrorDetails(error)).pipe(
              Effect.map(() => {
                const response = jsonResponse(
                  { error: "Search service temporarily unavailable" },
                  error.retryAt === undefined ? 502 : 503,
                );
                if (error.retryAt !== undefined)
                  response.headers.set(
                    "Retry-After",
                    String(Math.max(1, Math.ceil((error.retryAt - Date.now()) / 1000))),
                  );
                return response;
              }),
            ),
        }),
        Effect.catchCause(() =>
          Effect.logError("Unexpected request failure").pipe(
            Effect.map(() => jsonResponse({ error: "Internal server error" }, 500)),
          ),
        ),
      ),
      c.env,
      c.req.raw.signal,
      c.req.path.startsWith("/search") ? "search" : "lifecycle",
    );

  const allowedMethods = new Map<string, string[]>();
  const route = <Path extends keyof typeof apiOperations>(
    method: "GET" | "POST" | "PUT" | "DELETE",
    path: Path,
    handler: Handler<ApiEnvironment, Path>,
    operation: Parameters<typeof describeRoute>[0] = apiOperations[path],
  ) => {
    allowedMethods.set(path, [...(allowedMethods.get(path) ?? []), method]);
    const wrongMethod = () =>
      new Response(null, { status: 405, headers: { Allow: allowedMethods.get(path)!.join(", ") } });
    app.on(
      method,
      path,
      describeRoute(operation),
      async (c, next) => {
        // Hono dispatches HEAD to GET; preserve the API's explicit method contract
        // without running a GET handler or touching storage for a HEAD request.
        if (c.req.method !== method) return wrongMethod();
        const startedAt = Date.now();
        let status = 500;
        try {
          await next();
          status = c.res.status;
        } finally {
          emitMetric("api.request", {
            operation: typeof operation.operationId === "string" ? operation.operationId : path,
            method,
            status,
            durationMs: Date.now() - startedAt,
          });
        }
      },
      handler,
    );
  };

  route("POST", "/uploads", (c) =>
    execute(
      c,
      jsonInput(
        c.req.raw,
        Schema.decodeUnknownEffect(UploadInput),
        "Expected sha256 (64 lowercase hex characters), source (1–256 nonblank characters) and sizeBytes (1–67108864)",
      ).pipe(
        Effect.flatMap(createUpload),
        Effect.map((value) => jsonResponse(value, 201)),
      ),
    ),
  );
  route("PUT", "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}/content", (c) =>
    execute(
      c,
      receiveUpload(c.req.param("transcriptId"), c.req.raw).pipe(
        Effect.map((value) => jsonResponse(value, 201)),
      ),
    ),
  );
  route("GET", "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}", (c) =>
    execute(
      c,
      uploadStatus(c.req.param("transcriptId")).pipe(Effect.map((value) => jsonResponse(value))),
    ),
  );
  route(
    "DELETE",
    "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}",
    (c) =>
      execute(
        c,
        requestDeletion(c.req.param("transcriptId")).pipe(
          Effect.map((value) => jsonResponse(value, value.status === "complete" ? 200 : 202)),
        ),
      ),
    deleteTranscriptOperation,
  );
  route("GET", "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}/deletion", (c) =>
    execute(
      c,
      deletionStatus(c.req.param("transcriptId")).pipe(Effect.map((value) => jsonResponse(value))),
    ),
  );

  route("POST", "/search", (c) =>
    execute(
      c,
      searchInput(c.req.raw).pipe(
        Effect.flatMap(search),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("POST", "/search/passages", (c) =>
    execute(
      c,
      searchInput(c.req.raw).pipe(
        Effect.flatMap(searchPassages),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("POST", "/search/answer", (c) =>
    execute(
      c,
      searchInput(c.req.raw).pipe(
        Effect.flatMap(answerQuery),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("POST", "/search/transcript", (c) =>
    execute(c, searchInput(c.req.raw).pipe(Effect.flatMap(searchTranscript))),
  );

  route("GET", "/indexing/health", (c) =>
    execute(
      c,
      Schema.decodeUnknownEffect(KeywordBackfillInput)(
        c.req.query("cursor") === undefined ? {} : { cursor: c.req.query("cursor") },
      ).pipe(
        Effect.mapError(() => HttpError({ status: 400, message: "Invalid health cursor" })),
        Effect.flatMap((input) => indexingHealth(input.cursor)),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("GET", "/indexing/batches/failed", (c) =>
    execute(
      c,
      Schema.decodeUnknownEffect(KeywordBackfillInput)(
        c.req.query("cursor") === undefined ? {} : { cursor: c.req.query("cursor") },
      ).pipe(
        Effect.mapError(() => HttpError({ status: 400, message: "Invalid batch cursor" })),
        Effect.flatMap((input) => failedBatches(input.cursor)),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("GET", "/indexing/batches/:batchId{[a-f0-9]{64}}", (c) =>
    execute(c, getBatch(c.req.param("batchId")).pipe(Effect.map((value) => jsonResponse(value)))),
  );
  route("POST", "/indexing/batches/:batchId{[a-f0-9]{64}}/retry", (c) =>
    execute(c, retryBatch(c.req.param("batchId")).pipe(Effect.map((value) => jsonResponse(value)))),
  );
  route("POST", "/indexes/keyword/backfill", (c) =>
    execute(
      c,
      jsonInput(
        c.req.raw,
        Schema.decodeUnknownEffect(KeywordBackfillInput),
        "Expected optional nonempty cursor (up to 4096 characters)",
      ).pipe(
        Effect.flatMap(backfillKeywords),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );
  route("POST", "/indexing/resume", (c) =>
    execute(
      c,
      jsonInput(
        c.req.raw,
        Schema.decodeUnknownEffect(ResumeInput),
        "Expected optional nonempty cursor (up to 4096 characters)",
      ).pipe(
        Effect.flatMap(resumeTranscripts),
        Effect.map((value) => jsonResponse(value)),
      ),
    ),
  );

  for (const [path, methods] of allowedMethods) {
    app.all(
      path,
      () => new Response(null, { status: 405, headers: { Allow: methods.join(", ") } }),
    );
  }
  app.notFound(() => jsonResponse({ error: "Not found" }, 404));
  app.onError(() => {
    // Framework/runner exceptions must not expose tokens, transcript content, or
    // upstream error bodies through Hono's default error handler.
    console.error("Unexpected API failure");
    return jsonResponse({ error: "Internal server error" }, 500);
  });
  return app;
};
