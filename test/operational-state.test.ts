import { describe, expect, it } from "vitest";
import { Schema } from "effect";
import {
  queuedAction,
  startAction,
  begin,
  enqueue,
  observeAction,
  processorHealth,
  STALLED_ACTION_MS,
  ALARM_GRACE_MS,
} from "../src/server/processor-state/machine";
import { compactCompletedBatch, Batch } from "../src/server/query-engine/state";
import { uploadPresentation } from "../src/scripts/upload-status";
import { UploadStatusResponse } from "../src/shared/api-schemas";
import { Action, type Progress } from "../src/shared/processor";

const progress: Progress = { kind: "indexing", phase: "embedding" };
const id = "a".repeat(64);
const queued = queuedAction(progress, 100);
const running = observeAction(queued, startAction(queued, progress, 200), 200);
const machine = begin(enqueue(null, { kind: "watch", transcriptId: id }, 100), 200);
const job = (actions: readonly Action[]) =>
  Schema.decodeUnknownSync(UploadStatusResponse)({
    processor: { status: "running", nextAttemptAt: 1000, actions },
    transcriptId: id,
    source: "Example",
    status: "processing",
    indexedPassages: 4,
    nextByte: 500,
    sizeBytes: 1000,
  });

describe("operational state", () => {
  it("counts active phase time, excluding retry waits and duplicate observations", () => {
    const retry = observeAction(
      running,
      {
        ...running,
        updatedAt: 300,
        state: { status: "retrying", progress, error: "AI.embed", nextAttemptAt: 900 },
      },
      300,
    );
    expect(retry.metrics?.phaseDurationsMs.embedding).toBe(100);
    expect(retry.metrics?.retries).toBe(1);
    const duplicate = observeAction(retry, retry, 500);
    expect(duplicate.metrics).toEqual(retry.metrics);
    const resumed = observeAction(retry, startAction(retry, progress, 900), 900);
    const stillWaiting = observeAction(resumed, { ...resumed, state: retry.state }, 900);
    expect(stillWaiting.metrics?.retries).toBe(1);
    const failed = observeAction(
      resumed,
      {
        ...resumed,
        updatedAt: 1000,
        state: { status: "failed", progress, error: "AI.invalidEmbedding", failedAt: 1000 },
      },
      1000,
    );
    expect(failed.metrics?.phaseDurationsMs.embedding).toBe(200);
    expect(failed.metrics?.failures).toBe(1);
    expect(Schema.decodeUnknownSync(Action)(failed)).toEqual(failed);
  });

  it("reports stalled work even when its watchdog is still being rescheduled", () => {
    const now = 200 + STALLED_ACTION_MS + 1;
    expect(processorHealth(machine, [running], now + 1000, now).issues).toEqual([
      { kind: "action_stalled", action: "indexing", since: 200 },
    ]);
    expect(processorHealth(machine, [running], null, 1000).issues[0]?.kind).toBe("missing_alarm");
    expect(processorHealth(machine, [running], 500, 501 + ALARM_GRACE_MS).issues[0]?.kind).toBe(
      "alarm_overdue",
    );
  });

  it("does not flag a scheduled backoff or a legitimate upload wait as stalled", () => {
    const now = STALLED_ACTION_MS * 2;
    const retry: Action = {
      ...running,
      state: { status: "retrying", progress, error: "AI.embed", nextAttemptAt: now + 1000 },
    };
    expect(processorHealth(machine, [retry], now + 1000, now).status).toBe("healthy");
    expect(processorHealth(machine, [retry], now + 1000, now + 1000).status).toBe("healthy");
    const upload: Action = {
      ...running,
      state: {
        status: "waiting",
        progress: { kind: "indexing", phase: "waiting_for_upload" },
        reason: "upload",
        nextAttemptAt: now,
      },
    };
    expect(processorHealth(machine, [upload], now, now).status).toBe("healthy");
    expect(processorHealth(null, [], null, now).status).toBe("healthy");
  });

  it("preserves replay payloads until the batch is complete", () => {
    const batch: Batch = {
      id,
      job_id: id,
      start_byte: 0,
      state: "complete",
      payload: "saved vectors",
      attempts: 2,
      next_attempt_at: 0,
      lease_token: null,
      lease_until: 0,
      mutation_id: "receipt",
      last_error: null,
      created_at: 100,
      updated_at: 200,
    };
    expect(compactCompletedBatch(batch)).toEqual({ ...batch, payload: null });
    for (const state of ["pending", "leased", "failed"] as const) {
      const pending = Schema.decodeUnknownSync(Batch)({
        ...batch,
        state,
        ...(state === "leased" ? { lease_token: "lease", lease_until: 500 } : {}),
      });
      expect(compactCompletedBatch(pending)).toBe(pending);
    }
  });

  it("shows retry and removal ahead of stale top-level indexing status", () => {
    const retry = queuedAction({ kind: "retry", phase: "resetting_batch", batchId: id }, 300);
    expect(uploadPresentation({ ...job([retry]), status: "failed" }).terminal).toBe(false);
    const deletion = queuedAction({ kind: "deletion", phase: "discovering" }, 300);
    const value = uploadPresentation({ ...job([running, deletion]), status: "submitted" });
    expect(value.message).toContain("Removal queued");
    expect(value.terminal).toBe(false);
    expect(value.details.join(" ")).toContain("Generating embeddings");
  });

  it("never describes submitted vectors as confirmed semantic readiness", () => {
    const completed: Action = { ...running, state: { status: "succeeded", completedAt: 500 } };
    expect(uploadPresentation(job([completed])).message).toContain(
      "visibility is not yet confirmed",
    );
    const removed: Action = {
      ...queuedAction({ kind: "deletion", phase: "complete" }, 300),
      state: { status: "succeeded", completedAt: 600 },
    };
    const value = uploadPresentation(job([completed, removed]));
    expect(value.message).toContain("original transcript has been retained");
    expect(value.terminal).toBe(true);
  });
});

describe("persisted batch variants", () => {
  const row = {
    id,
    job_id: id,
    start_byte: 0,
    payload: null,
    attempts: 1,
    next_attempt_at: 0,
    mutation_id: null,
    last_error: null,
    created_at: 100,
    updated_at: 200,
    state: "leased",
    lease_token: "owner",
    lease_until: 300,
  };
  it.each([
    { lease_token: null },
    { lease_token: "" },
    { lease_until: 0 },
    { lease_until: Number.NaN },
    { attempts: 0 },
    { state: "pending" },
    { state: "complete" },
    { state: "failed" },
  ])("rejects invalid ownership at the storage boundary: %j", (patch) => {
    expect(() => Schema.decodeUnknownSync(Batch)({ ...row, ...patch })).toThrow();
  });
  it("reads existing rows without changing field names or discarding replay payloads", () => {
    expect(Schema.decodeUnknownSync(Batch)(row)).toEqual(row);
    for (const state of ["pending", "failed", "complete"]) {
      const stored = {
        ...row,
        state,
        lease_token: null,
        lease_until: 0,
        payload: "legacy payload",
      };
      expect(Schema.decodeUnknownSync(Batch)(stored)).toEqual(stored);
    }
  });
});
