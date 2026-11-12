import { WatchEvent, type Progress } from "../shared/processor";
import { DurableObject } from "cloudflare:workers";
import { Effect, Schema } from "effect";
import {
  applyIntent,
  runTranscriptStep,
  inspectOutcome,
  type ActionOutcome,
} from "./query-engine/processor";
import {
  readLocalDeletion,
  initialDeletion,
  readLocalBatch,
  readLatestBatch,
  compactCompletedBatches,
  COMPACTION_KEY,
  importLegacyStep,
  legacyBatch,
  legacyLatestBatch,
  legacyDeletion,
} from "./query-engine/state";
import { processorEngineLayer } from "./query-engine/coordination";

import { workflowStore } from "./processor-state/store";
import {
  LegacyMachine,
  enqueue,
  begin,
  settle,
  fail,
  alarmTime,
  eventProgress,
  type Running,
} from "./processor-state/machine";
import { emitMetric, safeOperation } from "./telemetry";
import { ServiceError, serviceErrorDetails } from "./query-engine/model";

// Cloudflare requires this class. State transitions and engine operations are
// ordinary typed functions; transactions contain only actor-local storage I/O.
export class TranscriptProcessor extends DurableObject<Env> {
  private readonly workflow;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.workflow = workflowStore(ctx.storage, ctx.id.toString());
    ctx.blockConcurrencyWhile(async () => {
      await this.workflow.migrate();
      await ctx.storage.transaction(async (tx) => {
        if (this.workflow.readMachine()) return;
        const raw = await tx.get("state");
        if (raw === undefined) return;
        const legacy = Schema.decodeUnknownSync(LegacyMachine)(raw);
        const due = await tx.getAlarm();
        this.workflow.writeMachine({
          ...legacy,
          status: "scheduled",
          nextAttemptAt: due ?? Date.now() + 1,
        });
        this.workflow.queue(eventProgress(legacy.event));
        // Reconcile old terminal records too: the previous format did not retain
        // action outcomes. One replay is safe even if its external work finished.
        if (due === null) await tx.setAlarm(Date.now() + 1);
        const deletion = await readLocalDeletion(tx);
        const batch = await readLatestBatch(tx);
        if (deletion?.phase === "complete")
          this.workflow.update(
            { kind: "deletion", phase: "complete" },
            { status: "succeeded", completedAt: deletion.updated_at },
          );
        else if (batch?.state === "failed")
          this.workflow.update(
            { kind: "indexing", phase: "preparing" },
            {
              status: "failed",
              progress: { kind: "indexing", phase: "preparing" },
              error: batch.last_error ?? "Indexing.failed",
              failedAt: batch.updated_at,
            },
          );
        // Remove the old control record only after its typed replacement commits.
        await tx.delete("state");
      });
      // One bounded, resumable local-storage upgrade for previously completed
      // batches. Never replace a processing alarm with a maintenance alarm.
      if (
        (await ctx.storage.get(COMPACTION_KEY)) !== true &&
        (await ctx.storage.getAlarm()) === null
      )
        await ctx.storage.setAlarm(Date.now() + 1);
    });
  }

  async status(id: string) {
    this.assertIdentity(id);
    const status = this.workflow.status(await this.ctx.storage.getAlarm());
    if (status.health?.status === "stuck")
      emitMetric(
        "processor.stuck",
        {
          transcriptId: id,
          issues: status.health.issues.map((issue) => issue.kind).join(","),
        },
        true,
      );
    return status;
  }

  private assertIdentity(id: string) {
    if (!this.env.TRANSCRIPT_JOBS.idFromName(id).equals(this.ctx.id))
      throw new Error("Transcript identity mismatch");
  }

  async deletion(id: string) {
    this.assertIdentity(id);
    return (
      (await readLocalDeletion(this.ctx.storage)) ??
      (id.length === 64 || (await this.ctx.storage.get("imported"))
        ? null
        : legacyDeletion(this.env.KEYWORDS, id))
    );
  }

  async batch(id: string) {
    const row =
      (await readLocalBatch(this.ctx.storage, id)) ??
      ((await this.ctx.storage.get("imported")) ? null : await legacyBatch(this.env.KEYWORDS, id));
    if (row) this.assertIdentity(row.job_id);
    return row;
  }

  async latestBatch(id: string) {
    this.assertIdentity(id);
    return (
      (await readLatestBatch(this.ctx.storage)) ??
      (id.length === 64 || (await this.ctx.storage.get("imported"))
        ? null
        : legacyLatestBatch(this.env.KEYWORDS, id))
    );
  }

  async watch(input: WatchEvent): Promise<void> {
    const event = Schema.decodeUnknownSync(WatchEvent)(input);
    this.assertIdentity(event.transcriptId);
    await this.ctx.storage.transaction(async (tx) => {
      if (event.kind === "delete" && !(await readLocalDeletion(tx)))
        await tx.put("deletion", initialDeletion(event.transcriptId));
      const state = enqueue(this.workflow.readMachine(), event, Date.now() + 1);
      this.workflow.queue(eventProgress(event), event.kind === "retry");
      this.workflow.writeMachine(state);
      await tx.setAlarm(alarmTime(state)!);
    });
  }

  async alarm(): Promise<void> {
    const alarmStartedAt = Date.now();
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    const compaction = await compactCompletedBatches(this.ctx.storage).catch(() => {
      // Preserve the watchdog and avoid logging a malformed stored payload.
      throw new Error("DO.batchCompaction");
    });
    if (compaction.compacted)
      emitMetric("processor.compaction", {
        actorId: this.ctx.id.toString(),
        batches: compaction.compacted,
      });
    const snapshot = await this.ctx.storage.transaction(async (tx) => {
      const current = this.workflow.readMachine();
      if (!current || current.status === "idle") {
        if (!compaction.complete) await tx.setAlarm(Date.now() + 1);
        else await tx.deleteAlarm();
        return null;
      }
      const health = this.workflow.status(alarmTime(current)).health;
      if (health?.status === "stuck")
        emitMetric(
          "processor.stuck",
          {
            transcriptId: current.event.transcriptId,
            issues: health.issues.map((issue) => issue.kind).join(","),
          },
          true,
        );
      const running = begin(current, Date.now());
      this.workflow.writeMachine(running);
      await tx.setAlarm(running.watchdogAt);
      return running;
    });
    if (!snapshot) return;
    const layer = processorEngineLayer(this.env, this.ctx.storage, this.workflow.report);
    let nextAt: number | null = Date.now() + 1;
    let consumed = false;
    let failure: ReturnType<typeof fail> | null = null;
    let active: Progress = eventProgress(snapshot.event);
    let outcome: ActionOutcome | null = null;
    let failureOperation = "Processor.stateFailed";
    let failureDetails: ReturnType<typeof serviceErrorDetails> | undefined;
    const observeFailure = <A, R>(program: Effect.Effect<A, ServiceError, R>) =>
      program.pipe(
        Effect.tapError((error) =>
          Effect.sync(() => {
            failureOperation = safeOperation(error.operation);
            failureDetails = serviceErrorDetails(error);
          }),
        ),
      );
    try {
      if (snapshot.event.transcriptId.length !== 64 && !(await this.ctx.storage.get("imported"))) {
        active = { kind: "adoption", phase: "importing" };
        this.workflow.start(active);
      }
      failureOperation = "Processor.adoptionFailed";
      const imported = await importLegacyStep(
        this.ctx.storage,
        this.env.KEYWORDS,
        this.env.DOCUMENTS,
        snapshot.event.transcriptId,
      );
      if (active.kind === "adoption")
        this.workflow.update(
          active,
          imported
            ? { status: "succeeded", completedAt: Date.now() }
            : { status: "waiting", progress: active, reason: "next_step", nextAttemptAt: nextAt },
        );
      failureOperation = "Processor.stateFailed";
      if (imported) {
        const deletion = await readLocalDeletion(this.ctx.storage);
        active = deletion
          ? { kind: "deletion", phase: deletion.phase }
          : this.workflow.lastProgress(eventProgress(snapshot.event));
        if (deletion) this.workflow.cancelIndexing();
        this.workflow.start(active);
        if (snapshot.event.kind === "watch") {
          nextAt = await Effect.runPromise(
            observeFailure(runTranscriptStep(snapshot.event.transcriptId)).pipe(
              Effect.provide(layer),
            ),
          );
          outcome = await Effect.runPromise(
            observeFailure(
              inspectOutcome(
                snapshot.event.transcriptId,
                nextAt,
                this.workflow.lastProgress(active),
              ),
            ).pipe(Effect.provide(layer)),
          );
        } else {
          await Effect.runPromise(
            observeFailure(applyIntent(snapshot.event)).pipe(Effect.provide(layer)),
          );
          consumed = true;
          outcome =
            snapshot.event.kind === "retry" && !deletion
              ? { progress: active, state: { status: "succeeded", completedAt: Date.now() } }
              : await Effect.runPromise(
                  observeFailure(
                    inspectOutcome(
                      snapshot.event.transcriptId,
                      nextAt,
                      this.workflow.lastProgress(active),
                    ),
                  ).pipe(Effect.provide(layer)),
                );
          if (snapshot.event.kind === "retry" && !deletion)
            this.workflow.queue({ kind: "indexing", phase: "preparing" }, true);
        }
      }
    } catch (cause) {
      failureDetails ??= serviceErrorDetails(ServiceError({ operation: failureOperation, cause }));
      failure = fail(snapshot, Date.now(), failureOperation);
      emitMetric(
        "processor.error",
        {
          ...failureDetails,
          transcriptId: snapshot.event.transcriptId,
          operation: failureOperation,
        },
        true,
      );
    }
    await this.finish(snapshot, active, outcome, nextAt, consumed, failure, !compaction.complete);
    emitMetric("processor.step", {
      transcriptId: snapshot.event.transcriptId,
      action: active.kind,
      durationMs: Date.now() - alarmStartedAt,
      status: failure ? "retrying" : (outcome?.state.status ?? "waiting"),
    });
  }

  private async finish(
    snapshot: Running,
    active: Progress,
    outcome: ActionOutcome | null,
    nextAt: number | null,
    consumed: boolean,
    failure: ReturnType<typeof fail> | null,
    moreCompaction: boolean,
  ) {
    await this.ctx.storage.transaction(async (tx) => {
      const current = this.workflow.readMachine();
      if (!current) throw new Error("Missing processor state");
      const deletion = await readLocalDeletion(tx);
      if (deletion && (active.kind === "indexing" || active.kind === "retry"))
        this.workflow.cancelIndexing();
      else if (failure?.status === "retrying")
        this.workflow.update(active, {
          status: "retrying",
          progress: this.workflow.lastProgress(active),
          error: failure.error,
          nextAttemptAt: failure.nextAttemptAt,
        });
      else if (outcome) this.workflow.update(outcome.progress, outcome.state);
      if (current.revision !== snapshot.revision) {
        // The pending command belongs to a newer RPC. Never erase it when this
        // invocation finishes, even if the external effect already succeeded.
        const pending = enqueue(current, current.event, Date.now() + 1);
        this.workflow.writeMachine(pending);
        await tx.setAlarm(alarmTime(pending)!);
        return;
      }
      const next = failure ?? settle(snapshot, nextAt, consumed);
      this.workflow.writeMachine(next);
      const alarm = alarmTime(next);
      if (alarm === null && moreCompaction) await tx.setAlarm(Date.now() + 1);
      else if (alarm === null) await tx.deleteAlarm();
      else await tx.setAlarm(alarm);
    });
  }
}
