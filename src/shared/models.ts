import { Schema } from "effect";

// JSON contracts shared by the HTTP boundary, documentation, and browser.
// Keep these independent of Worker bindings and backend services.
export const FiniteNumber = Schema.Number.check(Schema.isFinite());
export const PassageText = Schema.String.check(
  Schema.isMinLength(1),
  Schema.isMaxLength(4096),
  Schema.isPattern(/\S/u),
);
export const SourceText = Schema.String.check(
  Schema.isMinLength(1),
  Schema.isMaxLength(256),
  Schema.isPattern(/\S/u),
);
export const MAX_TRANSCRIPT_BYTES = 64 * 1024 * 1024;
export const FileHash = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/u));
export const UploadInput = Schema.Struct({
  sha256: FileHash,
  source: SourceText,
  sizeBytes: Schema.Number.check(
    Schema.isInt(),
    Schema.isBetween({ minimum: 1, maximum: MAX_TRANSCRIPT_BYTES }),
  ),
});
export type UploadInput = typeof UploadInput.Type;
export const TranscriptReference = Schema.Struct({
  transcriptId: Schema.String,
  objectKey: Schema.String,
  etag: Schema.String,
  startByte: FiniteNumber.annotate({
    description: "Inclusive UTF-8 byte offset in the original transcript.",
  }),
  endByte: FiniteNumber.annotate({
    description: "Exclusive UTF-8 byte offset in the original transcript.",
  }),
});
export type TranscriptReference = typeof TranscriptReference.Type;
export const SearchMode = Schema.Literals(["semantic", "keyword", "hybrid"]);
export type SearchMode = typeof SearchMode.Type;
export const SearchInput = Schema.Struct({
  query: PassageText,
  mode: Schema.optionalKey(SearchMode),
  topK: Schema.optionalKey(
    Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 10 })),
  ),
  minScore: Schema.optionalKey(FiniteNumber.check(Schema.isBetween({ minimum: -1, maximum: 1 }))),
});
export type SearchInput = typeof SearchInput.Type;
export const JobStatus = Schema.Literals(["waiting", "processing", "submitted", "failed"]);
export const DeletionPhase = Schema.Literals([
  "discovering",
  "vectors",
  "confirming",
  "keywords",
  "cache",
  "finalizing",
  "complete",
]);
export const BatchStatus = Schema.Literals(["pending", "leased", "failed", "complete"]);
export const IndexMode = Schema.Literals(["semantic", "keyword"]);
export const Candidate = Schema.Struct({
  id: Schema.String,
  score: FiniteNumber,
  scoreType: Schema.Literals(["cosine", "bm25", "rrf"]),
  semanticScore: Schema.optionalKey(FiniteNumber),
  bm25Score: Schema.optionalKey(FiniteNumber),
});
export type Candidate = typeof Candidate.Type;
export const Retrieval = Schema.Struct({
  requestedMode: SearchMode,
  usedModes: Schema.Array(IndexMode),
  failedModes: Schema.Array(IndexMode),
  degraded: Schema.Boolean,
});
export type Retrieval = typeof Retrieval.Type;
