import { eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/durable-sqlite";
import { migrate } from "drizzle-orm/durable-sqlite/migrator";
import { Schema } from "effect";
import {
  Action,
  type ActionState,
  type Progress,
  type ProcessorStatus,
} from "../../shared/processor";
import {
  Machine,
  actionId,
  queuedAction,
  startAction,
  advanceAction,
  terminal,
  alarmTime,
  observeAction,
  processorHealth,
} from "./machine";
import * as tables from "./schema";
import migrations from "./migrations";
import { emitMetric, safeOperation } from "../telemetry";

export const workflowStore = (storage: DurableObjectStorage, actorId: string) => {
  const db = drizzle(storage, { schema: tables, logger: false });
  const readMachine = (): Machine | null => {
    const row = db
      .select()
      .from(tables.processorMachine)
      .where(eq(tables.processorMachine.id, 1))
      .get();
    return row ? Schema.decodeUnknownSync(Machine)(row.value) : null;
  };
  const writeMachine = (input: Machine) => {
    const value = Schema.decodeUnknownSync(Machine)(input);
    db.insert(tables.processorMachine)
      .values({ id: 1, value })
      .onConflictDoUpdate({ target: tables.processorMachine.id, set: { value } })
      .run();
  };
  const readAction = (id: string): Action | null => {
    const row = db
      .select()
      .from(tables.processorActions)
      .where(eq(tables.processorActions.id, id))
      .get();
    return row ? Schema.decodeUnknownSync(Action)(row.value) : null;
  };
  const writeAction = (input: Action) => {
    const previous = readAction(input.id);
    const value = Schema.decodeUnknownSync(Action)(observeAction(previous, input, Date.now()));
    db.insert(tables.processorActions)
      .values({ id: value.id, value })
      .onConflictDoUpdate({ target: tables.processorActions.id, set: { value } })
      .run();
    const previousPhase =
      previous && "progress" in previous.state ? previous.state.progress.phase : null;
    if (previousPhase) {
      const durationMs =
        (value.metrics?.phaseDurationsMs[previousPhase] ?? 0) -
        (previous?.metrics?.phaseDurationsMs[previousPhase] ?? 0);
      if (durationMs > 0)
        emitMetric("processor.phase", {
          actorId,
          action: value.kind,
          phase: previousPhase,
          durationMs,
        });
    }
    if (
      previous?.state.status !== value.state.status ||
      ("progress" in value.state &&
        (!previous ||
          !("progress" in previous.state) ||
          previous.state.progress.phase !== value.state.progress.phase))
    ) {
      emitMetric(
        "processor.action",
        {
          actorId,
          action: value.kind,
          status: value.state.status,
          phase: "progress" in value.state ? value.state.progress.phase : undefined,
          error: "error" in value.state ? safeOperation(value.state.error) : undefined,
          runs: value.runs,
          retries: value.metrics?.retries,
          failures: value.metrics?.failures,
          elapsedMs: Math.max(0, value.updatedAt - value.requestedAt),
          nextAttemptAt: "nextAttemptAt" in value.state ? value.state.nextAttemptAt : undefined,
        },
        value.state.status === "failed",
      );
    }
  };
  const lastProgress = (fallback: Progress): Progress => {
    const state = readAction(actionId(fallback))?.state;
    return state && "progress" in state ? state.progress : fallback;
  };
  const queue = (progress: Progress, force = false) => {
    const previous = readAction(actionId(progress));
    if (!previous || (force && previous.state.status !== "running")) {
      const queued = queuedAction(progress, Date.now());
      writeAction(
        previous ? { ...queued, requestedAt: previous.requestedAt, runs: previous.runs } : queued,
      );
    }
  };
  const start = (progress: Progress) => {
    const previous = readAction(actionId(progress)) ?? queuedAction(progress, Date.now());
    if (previous.state.status === "succeeded" || previous.state.status === "cancelled") return;
    writeAction(startAction(previous, progress, Date.now()));
  };
  const report = (progress: Progress) => {
    const previous = readAction(actionId(progress));
    if (previous?.state.status === "running")
      writeAction(advanceAction({ ...previous, state: previous.state }, progress, Date.now()));
    else start(progress);
  };
  const update = (progress: Progress, state: ActionState) => {
    const previous = readAction(actionId(progress)) ?? queuedAction(progress, Date.now());
    if (terminal(previous.state) && previous.state.status === state.status) return;
    writeAction({ ...previous, updatedAt: Date.now(), state });
  };
  const cancelIndexing = () => {
    for (const id of ["indexing", "retry"]) {
      const action = readAction(id);
      if (action && !terminal(action.state))
        writeAction({
          ...action,
          updatedAt: Date.now(),
          state: { status: "cancelled", reason: "deletion", cancelledAt: Date.now() },
        });
    }
  };
  const status = (actualAlarm: number | null, now = Date.now()): ProcessorStatus => {
    const machine = readMachine();
    const actions = db
      .select()
      .from(tables.processorActions)
      .orderBy(tables.processorActions.id)
      .all()
      .map((row) => Schema.decodeUnknownSync(Action)(row.value));
    return {
      status: machine?.status ?? "idle",
      nextAttemptAt: machine ? alarmTime(machine) : null,
      actions,
      health: processorHealth(machine, actions, actualAlarm, now),
    };
  };
  return {
    migrate: () => migrate(db, migrations),
    readMachine,
    writeMachine,
    readAction,
    lastProgress,
    queue,
    start,
    report,
    update,
    cancelIndexing,
    status,
  };
};
