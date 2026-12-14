import { createHash } from "node:crypto";
import { JsonSchema, Schema, SchemaRepresentation } from "effect";
import type { describeRoute } from "hono-openapi";
import { SearchInput, UploadInput } from "./query-engine/model";
import { KeywordBackfillInput } from "./query-engine/transcripts";
import {
  IndexingHealthResponse,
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
  DeletionResponse,
  ResumeResponse,
} from "../shared/api-schemas";

type Operation = Parameters<typeof describeRoute>[0];
const schemas = {
  ResumeResponse,
  SearchInput,
  UploadInput,
  KeywordBackfillInput,
  IndexingHealthResponse,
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
  DeletionResponse,
  Text: Schema.String,
};
// Effect's native converter avoids the generic resolver's dynamic imports of
// whole schema-library namespaces. One shared document keeps component refs valid.
const asts = Object.entries(schemas).map(
  ([identifier, value]) => value.annotate({ identifier }).ast,
);
const schemaDocument = JsonSchema.toMultiDocumentOpenApi3_1(
  SchemaRepresentation.toJsonSchemaMultiDocument(
    SchemaRepresentation.toRepresentations([asts[0]!, ...asts.slice(1)]),
  ),
);
const schema = (name: keyof typeof schemas) => ({ $ref: `#/components/schemas/${name}` });
const json = (value: keyof typeof schemas, description: string) => ({
  description,
  content: { "application/json": { schema: schema(value) } },
});
const body = (value: keyof typeof schemas, example: unknown) => ({
  required: true,
  description: "UTF-8 JSON, at most 8192 bytes (including whitespace).",
  content: { "application/json": { schema: schema(value), example } },
});
const errors = (extra: Record<number, string> = {}) => ({
  ...Object.fromEntries(
    Object.entries({
      401: "Missing or incorrect bearer token.",
      500: "Unexpected internal error.",
      502: "A required backend service is unavailable.",
      503: "Shared capacity is occupied (Retry-After gives seconds), or API_TOKEN is not configured.",
      ...extra,
    }).map(([status, description]) => [
      status,
      {
        ...json("ErrorResponse", description),
        ...(status === "503"
          ? {
              headers: {
                "Retry-After": {
                  description: "Seconds before retrying when shared capacity is occupied.",
                  schema: { type: "integer" as const, minimum: 1 },
                },
              },
            }
          : {}),
      },
    ]),
  ),
  405: {
    description: "Method not allowed; empty body.",
    headers: {
      Allow: { description: "The supported HTTP method.", schema: { type: "string" as const } },
    },
  },
});
const jsonErrors = {
  400: "Malformed JSON or invalid input.",
  413: "JSON body exceeds 8192 bytes.",
  415: "Expected application/json.",
};
const transcriptParameter = {
  name: "transcriptId",
  in: "path" as const,
  required: true,
  description: "ID returned by POST /uploads.",
  schema: { type: "string" as const, pattern: "^(?:[a-f0-9-]{36}|[a-f0-9]{64})$" },
};
const batchParameter = {
  name: "batchId",
  in: "path" as const,
  required: true,
  schema: { type: "string" as const, pattern: "^[a-f0-9]{64}$" },
};
const exampleTranscript =
  "User: What backup schedule did we choose?\nAgent: Daily at 03:00 UTC, retained for fourteen days. Café São Paulo 🌱.\n";
const searchBody = body("SearchInput", {
  query: "What backup schedule did we choose for mnemosynesmoke1796840486603?",
  mode: "hybrid",
  topK: 5,
});
const searchDescription =
  "Defaults to hybrid mode and topK=5. Semantic and hybrid queries must fit 512 embedding tokens. Omit minScore in keyword mode. Hybrid search may succeed with one index unavailable; inspect retrieval.degraded and failedModes. Scores are cosine, BM25 (lower is better), or reciprocal-rank fusion, as indicated by scoreType.";
const cutoffDescription = `${searchDescription} Semantic candidates default to minScore=0.7; keyword candidates are not subject to a cosine cutoff.`;
const downloadHeaders = Object.fromEntries(
  Object.entries({
    "Content-Length": "Original file size in bytes.",
    ETag: "Original object's quoted ETag.",
    "X-Transcript-Id": "ID of the original transcript.",
    "X-Match-Id": "ID of the highest-scoring passage.",
    "X-Match-Score": "Score of the matched passage.",
    "X-Match-Score-Type": "cosine, bm25, or rrf.",
    "X-Search-Mode": "Requested search mode.",
    "X-Search-Used-Modes": "Comma-separated indexes used.",
    "X-Search-Failed-Modes": "Comma-separated indexes that failed, possibly empty.",
    "X-Search-Degraded": "true when an index failed.",
    "X-Match-Start-Byte": "Inclusive UTF-8 byte offset in the original.",
    "X-Match-End-Byte": "Exclusive UTF-8 byte offset in the original.",
  }).map(([name, description]) => [name, { description, schema: { type: "string" as const } }]),
);

// Metadata is attached by the same helper that registers the real Hono handlers.
// We only describe bodies here: readJson retains bounded parsing and PUT remains streamed.
export const apiOperations = {
  "/indexing/resume": {
    operationId: "resumeTranscriptProcessing",
    tags: ["Indexing"],
    summary: "Register existing transcripts with their processors",
    description:
      "Bounded cutover/recovery endpoint. Stop and drain processors before recovering existing jobs. Send {}, then each returned cursor until complete. Safely schedules existing jobs, including unfinished deletions; failed indexing batches require explicit retry.",
    requestBody: body("KeywordBackfillInput", {}),
    responses: {
      ...errors(jsonErrors),
      200: json("ResumeResponse", "Durable watches scheduled for this page."),
    },
  },
  "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}/deletion": {
    operationId: "getTranscriptDeletion",
    tags: ["Uploads"],
    summary: "Get resumable index deletion progress",
    parameters: [transcriptParameter],
    responses: {
      ...errors({ 404: "Deletion not found." }),
      200: json("DeletionResponse", "Current cleanup phase; the original is retained."),
    },
  },
  "/uploads": {
    operationId: "createUpload",
    tags: ["Uploads"],
    summary: "Create a transcript upload",
    description:
      "Declare the SHA-256 of the original bytes and exact UTF-8 byte length (1 byte to 64 MiB), then PUT content to uploadPath within 15 minutes. Indexing runs asynchronously after upload. Identical files share their ID and lifecycle; the first source name is retained. Skip PUT when alreadyUploaded is true. Deleted hashes return 409. The example size matches the example text in the PUT operation.",
    requestBody: body("UploadInput", {
      source: "postmortem-backups",
      sha256: createHash("sha256").update(exampleTranscript).digest("hex"),
      sizeBytes: new TextEncoder().encode(exampleTranscript).length,
    }),
    responses: {
      ...errors(jsonErrors),
      201: json(
        "UploadCreatedResponse",
        "Upload identity created or reused; alreadyUploaded indicates whether PUT is needed.",
      ),
    },
  },
  "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}/content": {
    operationId: "uploadTranscript",
    tags: ["Uploads"],
    summary: "Stream the original transcript",
    description:
      "Send uncompressed UTF-8 text with exactly the reserved sizeBytes. Content-Length is optional, but must match if supplied. Body is streamed to R2 and its SHA-256 verified before the upload can commit. Indexing validates UTF-8 asynchronously; poll upload status for failures.",
    parameters: [transcriptParameter],
    requestBody: {
      required: true,
      content: {
        "text/plain": {
          schema: schema("Text"),
          example: exampleTranscript,
        },
      },
    },
    responses: {
      ...errors({
        400: "Missing body or actual/declared size mismatch.",
        404: "Upload not found.",
        409: "Upload is no longer waiting or content already exists.",
        410: "Upload window expired.",
        413: "Transcript exceeds the byte limit.",
        415: "Expected uncompressed text/plain.",
      }),
      201: json("UploadReceivedResponse", "Original stored; asynchronous indexing follows."),
    },
  },
  "/uploads/:transcriptId{(?:[a-f0-9-]{36}|[a-f0-9]{64})}": {
    operationId: "getUploadStatus",
    tags: ["Uploads"],
    summary: "Get upload and indexing progress",
    description:
      "submitted means passage text and vectors have committed in Postgres. indexedPassages is the checkpointed passage count.",
    parameters: [transcriptParameter],
    responses: {
      ...errors({ 404: "Transcript not found." }),
      200: json("UploadStatusResponse", "Current progress and any active indexing batch."),
    },
  },
  "/search": {
    operationId: "search",
    tags: ["Search"],
    summary: "Search ranked passages",
    description: `${searchDescription} No default cosine cutoff. Empty results return 200.`,
    requestBody: searchBody,
    responses: {
      ...errors(jsonErrors),
      200: json("SearchResponse", "Ranked passages and retrieval diagnostics."),
    },
  },
  "/search/passages": {
    operationId: "searchPassages",
    tags: ["Search"],
    summary: "Search passages with a similarity cutoff",
    description: `${cutoffDescription} Empty results return 200.`,
    requestBody: searchBody,
    responses: {
      ...errors(jsonErrors),
      200: json("SearchResponse", "Qualifying passages and retrieval diagnostics."),
    },
  },
  "/search/answer": {
    operationId: "answerQuery",
    tags: ["Search"],
    summary: "Generate an answer with citations",
    description: `${cutoffDescription} Answers cite sources using [1], [2], etc. No matches or insufficient evidence returns 200 with a null answer and an explanatory status.`,
    requestBody: searchBody,
    responses: {
      ...errors(jsonErrors),
      200: json(
        "AnswerResponse",
        "Answer, cited sources with byte references, and retrieval diagnostics.",
      ),
    },
  },
  "/search/transcript": {
    operationId: "searchTranscript",
    tags: ["Search"],
    summary: "Download the best matching original transcript",
    description: `${searchDescription} Forces topK=1 and has no default cosine cutoff. Streams the full original file unchanged; X-Match headers identify the passage's byte range.`,
    requestBody: searchBody,
    responses: {
      ...errors({
        ...jsonErrors,
        404: "No match or original no longer exists.",
        409: "Original changed since indexing or match lacks an original reference.",
      }),
      200: {
        description: "Complete original UTF-8 transcript.",
        headers: downloadHeaders,
        content: { "text/plain": { schema: schema("Text") } },
      },
    },
  },
  "/indexing/health": {
    operationId: "getIndexingHealth",
    tags: ["Indexing"],
    summary: "Inspect job health and permanent failures",
    description:
      "Read-only inspection of up to 20 transcript actors. Reports missing/overdue alarms, stalled actions, permanent failures, and unreachable actors. Continue with cursor until null; this is a page, not a global health verdict.",
    parameters: [
      {
        name: "cursor",
        in: "query",
        required: false,
        schema: { type: "string", minLength: 1, maxLength: 4096 },
      },
    ],
    responses: {
      ...errors({ 400: "Invalid health cursor." }),
      200: json("IndexingHealthResponse", "Health observations and continuation cursor."),
    },
  },
  "/indexing/batches/failed": {
    operationId: "listFailedBatches",
    tags: ["Indexing"],
    summary: "List failed indexing batches",
    description:
      "Examines up to 20 transcript metadata records and reads failed batch status from their Durable Objects. A page may be empty and still have a cursor. Continue until cursor is null.",
    parameters: [
      {
        name: "cursor",
        in: "query",
        required: false,
        schema: { type: "string", minLength: 1, maxLength: 4096 },
      },
    ],
    responses: {
      ...errors({ 400: "Invalid batch cursor." }),
      200: json("FailedBatchesResponse", "Failed batches and pagination cursor."),
    },
  },
  "/indexing/batches/:batchId{[a-f0-9]{64}}": {
    operationId: "getIndexingBatch",
    tags: ["Indexing"],
    summary: "Get an indexing batch",
    parameters: [batchParameter],
    responses: {
      ...errors({ 404: "Batch not found." }),
      200: json("BatchResponse", "Batch progress, attempts, lease, receipt, and last error."),
    },
  },
  "/indexing/batches/:batchId{[a-f0-9]{64}}/retry": {
    operationId: "retryIndexingBatch",
    tags: ["Indexing"],
    summary: "Retry a failed indexing batch",
    description:
      "Durably queues a retry on the transcript processor, which resets the failed batch and resumes it. Duplicate queued requests are safe. No request body is needed.",
    parameters: [batchParameter],
    responses: {
      ...errors({ 404: "Batch not found.", 409: "Only failed batches can be retried." }),
      200: json("RetryBatchResponse", "Batch queued for retry."),
    },
  },
  "/indexes/keyword/backfill": {
    operationId: "backfillKeywordIndex",
    tags: ["Indexing"],
    summary: "Backfill the keyword index",
    description:
      "Processes up to 20 stored passage objects per page without changing originals or embeddings. Send {} first, then the returned cursor until complete=true. Replaying a page is safe.",
    requestBody: body("KeywordBackfillInput", {}),
    responses: {
      ...errors(jsonErrors),
      200: json("BackfillResponse", "Page progress and continuation cursor."),
    },
  },
} satisfies Record<string, Operation>;

export const deleteTranscriptOperation = {
  operationId: "deleteTranscriptIndex",
  tags: ["Uploads"],
  summary: "Remove a transcript from search, retaining its original",
  description:
    "Persistently blocks indexing and hides search matches, then removes vectors, keyword passages, derived R2 passages, outbox payloads and caches in resumable Durable Object alarm steps. The original R2 transcript and upload metadata remain. Repeating DELETE returns the existing operation. Poll GET /uploads/{transcriptId}/deletion. This is not erasure of the original file.",
  parameters: [transcriptParameter],
  responses: {
    ...errors({ 404: "Transcript not found." }),
    202: json("DeletionResponse", "Deletion durably queued or in progress."),
    200: json("DeletionResponse", "Deletion already completed."),
  },
} satisfies Operation;

export const openApiOptions = {
  documentation: {
    openapi: "3.1.0",
    info: {
      title: "Conversation Search API",
      version: "0.1.0",
      description:
        "Upload transcripts, query passages and originals, generate cited answers, and manage indexing. JSON bodies are limited to 8 KiB; transcript bodies to 64 MiB. All API operations require the server's API_TOKEN. Documentation is public.",
    },
    servers: [{ url: "/", description: "Current server" }],
    components: {
      schemas: schemaDocument.definitions,
      securitySchemes: {
        bearerAuth: {
          type: "http" as const,
          scheme: "bearer",
          description: "Enter API_TOKEN only, without the Bearer prefix.",
        },
      },
    },
    security: [{ bearerAuth: [] }],
  },
  // Only describeRoute registrations are included, not method guards or fallbacks.
  includeEmptyPaths: false,
};
