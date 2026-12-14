import { Schema } from "effect";
import { DeletionPhase } from "./models";

const Counter = Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0));
const Time = Counter;
const Identity = {
  transcriptId: Schema.String.check(Schema.isPattern(/^(?:[a-f0-9-]{36}|[a-f0-9]{64})$/u)),
};
export const WatchEvent = Schema.Union([
  Schema.Struct({ ...Identity, kind: Schema.Literal("watch") }),
  Schema.Struct({ ...Identity, kind: Schema.Literal("delete") }),
  Schema.Struct({
    ...Identity,
    kind: Schema.Literal("retry"),
    batchId: Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/u)),
  }),
]).pipe(Schema.toTaggedUnion("kind"));
export type WatchEvent = typeof WatchEvent.Type;

export const Progress = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("indexing"),
    phase: Schema.Literals([
      "waiting_for_upload",
      "preparing",
      "embedding",
      "submitting_vectors",
      "checkpointing",
    ]),
  }),
  Schema.Struct({ kind: Schema.Literal("deletion"), phase: DeletionPhase }),
  Schema.Struct({
    kind: Schema.Literal("retry"),
    phase: Schema.Literal("resetting_batch"),
    batchId: Schema.String,
  }),
  Schema.Struct({ kind: Schema.Literal("adoption"), phase: Schema.Literal("importing") }),
]).pipe(Schema.toTaggedUnion("kind"));
export type Progress = typeof Progress.Type;

export const ActionState = Schema.Union([
  Schema.Struct({ status: Schema.Literal("queued") }),
  Schema.Struct({ status: Schema.Literal("running"), progress: Progress, startedAt: Time }),
  Schema.Struct({
    status: Schema.Literal("waiting"),
    progress: Progress,
    reason: Schema.Literals(["upload", "lease", "next_step", "vector_visibility", "capacity"]),
    nextAttemptAt: Time,
  }),
  Schema.Struct({
    status: Schema.Literal("retrying"),
    progress: Progress,
    error: Schema.String,
    nextAttemptAt: Time,
  }),
  Schema.Struct({ status: Schema.Literal("succeeded"), completedAt: Time }),
  Schema.Struct({
    status: Schema.Literal("failed"),
    progress: Progress,
    error: Schema.String,
    failedAt: Time,
  }),
  Schema.Struct({
    status: Schema.Literal("cancelled"),
    reason: Schema.Literal("deletion"),
    cancelledAt: Time,
  }),
]).pipe(Schema.toTaggedUnion("status"));
export type ActionState = typeof ActionState.Type;
export const ActionMetrics = Schema.Struct({
  lastProgressAt: Time,
  expectedWaitUntil: Time,
  phaseStartedAt: Schema.NullOr(Time),
  retries: Counter,
  lastRetryAt: Schema.NullOr(Time),
  failures: Counter,
  failureRecorded: Schema.Boolean,
  phaseDurationsMs: Schema.Record(Schema.String, Counter),
});
export type ActionMetrics = typeof ActionMetrics.Type;
export const HealthIssue = Schema.Struct({
  kind: Schema.Literals(["missing_alarm", "alarm_overdue", "action_stalled"]),
  action: Schema.optionalKey(Schema.Literals(["indexing", "deletion", "retry", "adoption"])),
  since: Time,
});
export type HealthIssue = typeof HealthIssue.Type;
export const ProcessorHealth = Schema.Struct({
  status: Schema.Literals(["healthy", "stuck"]),
  checkedAt: Time,
  issues: Schema.Array(HealthIssue),
});
export type ProcessorHealth = typeof ProcessorHealth.Type;
export const Action = Schema.Struct({
  id: Schema.String,
  kind: Schema.Literals(["indexing", "deletion", "retry", "adoption"]),
  batchId: Schema.optionalKey(Schema.String),
  requestedAt: Time,
  updatedAt: Time,
  runs: Counter,
  metrics: Schema.optionalKey(ActionMetrics),
  state: ActionState,
}).check(
  Schema.makeFilter(
    (action) =>
      action.id === action.kind &&
      (!("progress" in action.state) || action.state.progress.kind === action.kind) &&
      (action.kind !== "retry" ||
        (action.batchId !== undefined &&
          (!("progress" in action.state) ||
            action.state.progress.kind !== "retry" ||
            action.state.progress.batchId === action.batchId))),
    { expected: "an action whose identity, progress and retry batch agree" },
  ),
);
export type Action = typeof Action.Type;

export const ProcessorStatus = Schema.Struct({
  status: Schema.Literals(["idle", "scheduled", "running", "retrying"]),
  nextAttemptAt: Schema.NullOr(Time),
  actions: Schema.Array(Action),
  health: Schema.optionalKey(ProcessorHealth),
});
export type ProcessorStatus = typeof ProcessorStatus.Type;
