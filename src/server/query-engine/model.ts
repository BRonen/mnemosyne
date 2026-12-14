import { Schema, Effect } from "effect";
import { JobStatus, PassageText, SourceText, TranscriptReference } from "../../shared/models";

export {
  PassageText,
  SourceText,
  MAX_TRANSCRIPT_BYTES,
  UploadInput,
  TranscriptReference,
  SearchMode,
  SearchInput,
} from "../../shared/models";

export const EMBEDDING_MODEL = "@cf/baai/bge-small-en-v1.5";
export const EMBEDDING_POOLING = "cls";
export const DIMENSIONS = 384;
export const DEFAULT_MIN_SCORE = 0.7;

// A decoded embedding carries its invariants into the core. Parse this at AI,
// cache, and persisted-batch boundaries instead of repeating boolean checks.
export const EmbeddingValues = Schema.Array(Schema.Number.check(Schema.isFinite()))
  .check(
    Schema.isMinLength(DIMENSIONS),
    Schema.isMaxLength(DIMENSIONS),
    Schema.makeFilter((values) => values.some((value) => value !== 0), {
      expected: "a nonzero embedding",
    }),
  )
  .pipe(Schema.brand("EmbeddingValues"));
export type EmbeddingValues = typeof EmbeddingValues.Type;
export const EmbeddingResponse = Schema.Struct({ data: Schema.Tuple([EmbeddingValues]) });

export const Document = Schema.Struct({
  id: Schema.String,
  model: Schema.Literal(EMBEDDING_MODEL),
  text: PassageText,
  source: SourceText,
  chunkIndex: Schema.optional(Schema.Number),
  reference: Schema.optional(TranscriptReference),
});
export type Document = typeof Document.Type;

export const Job = Schema.Struct({
  id: Schema.String,
  source: SourceText,
  sizeBytes: Schema.Number,
  uploadExpiresAt: Schema.Number,
  uploadedAt: Schema.optional(Schema.Number),
  submittedAt: Schema.optional(Schema.Number),
  status: JobStatus,
  nextByte: Schema.Number,
  chunkIndex: Schema.Number,
  lastVectorMutationId: Schema.optional(Schema.String),
  etag: Schema.optional(Schema.String),
  error: Schema.optional(Schema.String),
  sha256: Schema.optional(Schema.String),
  ownershipTracked: Schema.optional(Schema.Literal(true)),
});
export type Job = typeof Job.Type;

export const InvalidTranscript = ({ message }: { readonly message: string }) =>
  Object.assign(new Error(message), {
    name: "InvalidTranscript",
    _tag: "InvalidTranscript" as const,
  });
export type InvalidTranscript = ReturnType<typeof InvalidTranscript>;

export const isInvalidTranscript = (error: unknown): error is InvalidTranscript =>
  error instanceof Error && "_tag" in error && error._tag === "InvalidTranscript";

export const ServiceError = ({
  operation,
  retryable = true,
  retryAt,
  cause,
}: {
  readonly operation: string;
  readonly retryable?: boolean;
  readonly retryAt?: number;
  readonly cause?: unknown;
}) =>
  Object.assign(new Error(operation, { cause }), {
    name: "ServiceError",
    _tag: "ServiceError" as const,
    operation,
    retryable,
    retryAt,
  });
export type ServiceError = ReturnType<typeof ServiceError>;

// Retain the original cause on the Error (non-enumerable). Logs deliberately
// project only bounded diagnostic codes: never messages, stacks, SQL or bodies.
export const serviceErrorDetails = (error: ServiceError) => {
  let providerStatus: number | undefined;
  let providerCode: string | number | undefined;
  let reason: string | undefined;
  let current: unknown = error.cause;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth++) {
    if (
      "status" in current &&
      typeof current.status === "number" &&
      Number.isInteger(current.status) &&
      current.status >= 100 &&
      current.status <= 599
    )
      providerStatus ??= current.status;
    const code = "code" in current ? current.code : undefined;
    if (typeof code === "number" && Number.isSafeInteger(code) && code >= 0 && code <= 99_999_999)
      providerCode ??= code;
    if (
      typeof code === "string" &&
      /^(?:[0-9]{3,8}|[0-9A-Z]{5}|(?:SQLITE|R2|AI|ERR)_[A-Z_]{1,48})$/.test(code)
    )
      providerCode ??= code;
    if ("name" in current && current.name === "SchemaError") reason ??= "invalid_response";
    const message =
      "message" in current && typeof current.message === "string" ? current.message : "";
    if (/no such table/i.test(message)) reason ??= "missing_table";
    else if (/no such column/i.test(message)) reason ??= "missing_column";
    else if (/unauthorized|not authorized|authentication/i.test(message)) reason ??= "unauthorized";
    else if (/rate.?limit|too many requests/i.test(message)) reason ??= "rate_limited";
    else if (/timed? ?out|timeout/i.test(message)) reason ??= "timeout";
    current = "cause" in current ? current.cause : undefined;
  }
  return {
    operation: error.operation,
    retryable: error.retryable,
    providerStatus,
    providerCode,
    reason,
  };
};

export const HttpError = ({
  status,
  message,
}: {
  readonly status: number;
  readonly message: string;
}) =>
  Object.assign(new Error(message), {
    name: "HttpError",
    _tag: "HttpError" as const,
    status,
  });
export type HttpError = ReturnType<typeof HttpError>;

export const isHttpError = (error: unknown): error is HttpError =>
  error instanceof Error &&
  "_tag" in error &&
  error._tag === "HttpError" &&
  "status" in error &&
  typeof error.status === "number";

export const hash = (value: unknown) =>
  Effect.tryPromise({
    try: async () =>
      Array.from(
        new Uint8Array(
          await crypto.subtle.digest("SHA-256", new TextEncoder().encode(JSON.stringify(value))),
        ),
        (byte) => byte.toString(16).padStart(2, "0"),
      ).join(""),
    catch: (cause) => ServiceError({ operation: "hash", cause }),
  });
