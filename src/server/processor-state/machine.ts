import { Schema } from "effect";
import {
  type Action,
  type ActionState,
  type Progress,
  WatchEvent,
  type ActionMetrics,
  type HealthIssue,
  type ProcessorHealth,
} from "../../shared/processor";

const Counter = Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0));
const Common = { event: WatchEvent, revision: Counter, failures: Counter };
export const Machine = Schema.Union([
  Schema.Struct({ ...Common, status: Schema.Literal("idle") }),
  Schema.Struct({ ...Common, status: Schema.Literal("scheduled"), nextAttemptAt: Counter }),
  Schema.Struct({
    ...Common,
    status: Schema.Literal("running"),
    startedAt: Counter,
    watchdogAt: Counter,
  }),
  Schema.Struct({
    ...Common,
    status: Schema.Literal("retrying"),
    nextAttemptAt: Counter,
    error: Schema.String,
  }),
]).pipe(Schema.toTaggedUnion("status"));
export type Machine = typeof Machine.Type;
export type Running = typeof Machine.cases.running.Type;
export type Pending = Exclude<Machine, { status: "idle" }>;
export const LegacyMachine = Schema.Struct(Common);

export const enqueue = (previous: Machine | null, event: WatchEvent, now: number): Pending => {
  const pending = previous?.status !== "idle" ? previous?.event : undefined;
  return {
    status: "scheduled",
    event:
      pending?.kind === "delete" || (event.kind === "watch" && pending?.kind === "retry")
        ? pending
        : event,
    revision: (previous?.revision ?? 0) + 1,
    failures: 0,
    nextAttemptAt: now,
  };
};
export const begin = (state: Pending, now: number): Running => ({
  event: state.event,
  revision: state.revision,
  failures: state.failures,
  status: "running",
  startedAt: now,
  watchdogAt: now + 60_000,
});
export const settle = (state: Running, nextAt: number | null, consumed: boolean): Machine => {
  const common = {
    event: consumed
      ? { kind: "watch" as const, transcriptId: state.event.transcriptId }
      : state.event,
    revision: state.revision,
    failures: 0,
  };
  return nextAt === null
    ? { ...common, status: "idle" }
    : { ...common, status: "scheduled", nextAttemptAt: nextAt };
};
export const fail = (
  state: Running,
  now: number,
  error: string,
): typeof Machine.cases.retrying.Type => ({
  event: state.event,
  revision: state.revision,
  failures: state.failures + 1,
  status: "retrying",
  error,
  nextAttemptAt: now + Math.min(3_600_000, 1_000 * 2 ** Math.min(state.failures + 1, 12)),
});
// Capacity is a scheduling decision, not an execution failure. Preserve the
// unconsumed intent and prior failure count until the external work can run.
export const defer = (
  state: Running,
  nextAttemptAt: number,
): typeof Machine.cases.scheduled.Type => ({
  event: state.event,
  revision: state.revision,
  failures: state.failures,
  status: "scheduled",
  nextAttemptAt,
});
export const alarmTime = (state: Machine): number | null =>
  Machine.match(state, {
    idle: () => null,
    running: (running) => running.watchdogAt,
    scheduled: (scheduled) => scheduled.nextAttemptAt,
    retrying: (retrying) => retrying.nextAttemptAt,
  });
export const actionId = (progress: Progress) => progress.kind;
export const eventProgress = (event: WatchEvent): Progress =>
  WatchEvent.match(event, {
    watch: (): Progress => ({ kind: "indexing", phase: "waiting_for_upload" }),
    delete: (): Progress => ({ kind: "deletion", phase: "discovering" }),
    retry: (retry): Progress => ({
      kind: "retry",
      phase: "resetting_batch",
      batchId: retry.batchId,
    }),
  });
export const queuedAction = (progress: Progress, now: number): Action => ({
  id: actionId(progress),
  kind: progress.kind,
  requestedAt: now,
  updatedAt: now,
  runs: 0,
  ...(progress.kind === "retry" ? { batchId: progress.batchId } : {}),
  state: { status: "queued" },
});
export const terminal = (state: ActionState) =>
  state.status === "succeeded" || state.status === "failed" || state.status === "cancelled";
export const startAction = (action: Action, progress: Progress, now: number): Action => ({
  ...action,
  updatedAt: now,
  runs: action.runs + 1,
  state: { status: "running", progress, startedAt: now },
});
export const advanceAction = (
  action: Action & { state: typeof ActionState.cases.running.Type },
  progress: Progress,
  now: number,
): Action => ({
  ...action,
  updatedAt: now,
  state: { ...action.state, progress },
});

export const ALARM_GRACE_MS = 5 * 60_000;
export const STALLED_ACTION_MS = 15 * 60_000;
const phase = (action: Action) => ("progress" in action.state ? action.state.progress.phase : null);
const initialMetrics = (action: Action): ActionMetrics => ({
  lastProgressAt: action.updatedAt,
  expectedWaitUntil: 0,
  phaseStartedAt: action.state.status === "running" ? action.updatedAt : null,
  retries: 0,
  lastRetryAt: null,
  failures: 0,
  failureRecorded: false,
  phaseDurationsMs: {},
});

// Metrics share the action's durable write. Repeated status reads never increment
// counters, and expected retry/lease waits never count as active processing time.
export const observeAction = (previous: Action | null, next: Action, now: number): Action => {
  const metrics = previous?.metrics ?? initialMetrics(previous ?? next);
  const beforePhase = previous ? phase(previous) : null;
  const afterPhase = phase(next);
  const changedPhase = beforePhase !== afterPhase;
  const leftRunning =
    previous?.state.status === "running" && (next.state.status !== "running" || changedPhase);
  const enteredRunning =
    next.state.status === "running" && (previous?.state.status !== "running" || changedPhase);
  const phaseDurationsMs = { ...metrics.phaseDurationsMs };
  if (leftRunning && beforePhase && metrics.phaseStartedAt !== null)
    phaseDurationsMs[beforePhase] =
      (phaseDurationsMs[beforePhase] ?? 0) + Math.max(0, now - metrics.phaseStartedAt);
  return {
    ...next,
    metrics: {
      lastProgressAt:
        changedPhase || (terminal(next.state) && previous?.state.status !== next.state.status)
          ? now
          : metrics.lastProgressAt,
      expectedWaitUntil:
        next.state.status === "retrying" ||
        (next.state.status === "waiting" && ["lease", "capacity"].includes(next.state.reason))
          ? next.state.nextAttemptAt
          : metrics.expectedWaitUntil,
      phaseStartedAt:
        next.state.status !== "running" ? null : enteredRunning ? now : metrics.phaseStartedAt,
      retries:
        metrics.retries +
        Number(
          next.state.status === "retrying" && metrics.lastRetryAt !== next.state.nextAttemptAt,
        ),
      lastRetryAt:
        next.state.status === "retrying" ? next.state.nextAttemptAt : metrics.lastRetryAt,
      failures:
        metrics.failures + Number(next.state.status === "failed" && !metrics.failureRecorded),
      failureRecorded:
        next.state.status === "queued"
          ? false
          : next.state.status === "failed" || metrics.failureRecorded,
      phaseDurationsMs,
    },
  };
};

export const processorHealth = (
  machine: Machine | null,
  actions: readonly Action[],
  actualAlarm: number | null,
  now: number,
): ProcessorHealth => {
  const active = actions.filter((action) => !terminal(action.state));
  const issues: HealthIssue[] = [];
  if ((machine && machine.status !== "idle") || active.length) {
    const expected = machine ? alarmTime(machine) : null;
    if (actualAlarm === null)
      issues.push({ kind: "missing_alarm", since: expected ?? active[0]?.updatedAt ?? now });
    else if (now > actualAlarm + ALARM_GRACE_MS)
      issues.push({ kind: "alarm_overdue", since: actualAlarm });
  }
  for (const action of active) {
    const state = action.state;
    // Uploads may legitimately wait for their one-hour arrival grace period.
    if (state.status === "waiting" && state.reason === "upload") continue;
    if ((state.status === "waiting" || state.status === "retrying") && state.nextAttemptAt > now)
      continue;
    const expectedWait =
      state.status === "retrying" ||
      (state.status === "waiting" && ["lease", "capacity"].includes(state.reason))
        ? state.nextAttemptAt
        : 0;
    const since = Math.max(
      action.metrics?.lastProgressAt ?? action.updatedAt,
      action.metrics?.expectedWaitUntil ?? 0,
      expectedWait,
    );
    if (now > since + STALLED_ACTION_MS)
      issues.push({ kind: "action_stalled", action: action.kind, since });
  }
  return { status: issues.length ? "stuck" : "healthy", checkedAt: now, issues };
};
