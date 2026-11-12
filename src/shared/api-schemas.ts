import { ProcessorStatus, ProcessorHealth } from "./processor";
import { Schema } from "effect";
import {
  BatchStatus,
  DeletionPhase,
  Candidate,
  FiniteNumber,
  JobStatus,
  PassageText,
  Retrieval,
  SourceText,
  TranscriptReference,
} from "./models";

const NumberValue = FiniteNumber;
export const ErrorResponse = Schema.Struct({ error: Schema.String });
export const RetrievalResponse = Retrieval;
export const PassageResponse = Schema.Struct({
  ...Candidate.fields,
  text: PassageText,
  source: SourceText,
  chunkIndex: Schema.optionalKey(NumberValue),
  reference: Schema.optionalKey(TranscriptReference),
});
export const SearchResponse = Schema.Struct({
  results: Schema.Array(PassageResponse),
  retrieval: RetrievalResponse,
});
const AnswerSource = Schema.Struct({ ...PassageResponse.fields, citation: NumberValue });
const EmptyAnswerFields = {
  answer: Schema.Null,
  sources: Schema.Array(AnswerSource).check(Schema.isMaxLength(0)),
  retrieval: RetrievalResponse,
};
export const AnswerResponse = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("answered"),
    answer: Schema.String.check(Schema.isMinLength(1), Schema.isPattern(/\S/u)),
    sources: Schema.Array(AnswerSource).check(Schema.isMinLength(1)),
    retrieval: RetrievalResponse,
  }),
  Schema.Struct({
    ...EmptyAnswerFields,
    status: Schema.Literal("no_matches"),
  }),
  Schema.Struct({
    ...EmptyAnswerFields,
    status: Schema.Literal("insufficient_context"),
  }),
]).pipe(Schema.toTaggedUnion("status"));
export const UploadCreatedResponse = Schema.Struct({
  transcriptId: Schema.String,
  objectKey: Schema.String,
  method: Schema.Literal("PUT"),
  uploadPath: Schema.String,
  expiresAt: NumberValue.annotate({
    description: "Upload deadline in Unix milliseconds (15-minute window).",
  }),
  status: JobStatus,
  alreadyUploaded: Schema.Boolean,
});
export const UploadReceivedResponse = Schema.Struct({
  transcriptId: Schema.String,
  objectKey: Schema.String,
  etag: Schema.String,
  status: Schema.Literal("uploaded"),
});
export const BatchResponse = Schema.Struct({
  id: Schema.String,
  transcriptId: Schema.String,
  startByte: NumberValue,
  status: BatchStatus,
  prepared: Schema.Boolean,
  payloadRetained: Schema.Boolean,
  attempts: NumberValue,
  nextAttemptAt: NumberValue.annotate({ description: "Unix milliseconds." }),
  leaseUntil: NumberValue.annotate({ description: "Unix milliseconds." }),
  mutationId: Schema.NullOr(Schema.String),
  error: Schema.NullOr(Schema.String),
});
export const DeletionResponse = Schema.Struct({
  transcriptId: Schema.String,
  status: Schema.Literals(["deleting", "complete"]),
  phase: DeletionPhase,
  originalRetained: Schema.Literal(true),
  processedPassages: NumberValue,
  attempts: NumberValue,
  nextAttemptAt: NumberValue,
  error: Schema.NullOr(Schema.String),
  createdAt: NumberValue,
  updatedAt: NumberValue,
});
export const UploadStatusResponse = Schema.Struct({
  processor: ProcessorStatus,
  transcriptId: Schema.String,
  source: SourceText,
  status: JobStatus,
  indexingBatch: Schema.optionalKey(BatchResponse),
  indexedPassages: NumberValue,
  uploadedAt: Schema.optionalKey(NumberValue),
  submittedAt: Schema.optionalKey(NumberValue),
  uploadToSubmissionMs: Schema.optionalKey(NumberValue),
  lastVectorMutationId: Schema.optionalKey(Schema.String),
  nextByte: NumberValue,
  sizeBytes: NumberValue,
  error: Schema.optionalKey(Schema.NullOr(Schema.String)),
  deletion: Schema.optionalKey(DeletionResponse),
});
export const FailedBatchesResponse = Schema.Struct({
  batches: Schema.Array(BatchResponse),
  cursor: Schema.NullOr(Schema.String),
});
export const RetryBatchResponse = Schema.Struct({
  id: Schema.String,
  status: Schema.Literal("pending"),
});
export const BackfillResponse = Schema.Struct({
  indexed: NumberValue,
  cursor: Schema.NullOr(Schema.String),
  complete: Schema.Boolean,
});

export const ResumeResponse = Schema.Struct({
  scheduled: NumberValue,
  cursor: Schema.NullOr(Schema.String),
  complete: Schema.Boolean,
});

export const IndexingHealthResponse = Schema.Struct({
  checked: NumberValue,
  jobs: Schema.Array(
    Schema.Struct({
      transcriptId: Schema.String,
      health: Schema.NullOr(ProcessorHealth),
      failedActions: Schema.Array(Schema.String),
      error: Schema.optionalKey(Schema.String),
    }),
  ),
  cursor: Schema.NullOr(Schema.String),
});
