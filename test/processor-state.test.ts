import { Schema } from "effect";
import { describe, expect, it } from "vitest";
import { Action, ActionState, type Progress, type WatchEvent } from "../src/shared/processor";
import {
  Machine,
  alarmTime,
  begin,
  enqueue,
  fail,
  defer,
  settle,
  queuedAction,
  startAction,
  advanceAction,
} from "../src/server/processor-state/machine";

const transcriptId = "a".repeat(64);
const watch: WatchEvent = { kind: "watch", transcriptId };
const deletion: WatchEvent = { kind: "delete", transcriptId };
const retry: WatchEvent = { kind: "retry", transcriptId, batchId: "b".repeat(64) };
const progress: Progress = { kind: "indexing", phase: "embedding" };

describe("typed processor state", () => {
  it("preserves a deletion or explicit retry when duplicate watches arrive", () => {
    const pendingDelete = begin(enqueue(null, deletion, 100), 101);
    expect(enqueue(pendingDelete, watch, 102).event).toEqual(deletion);
    expect(enqueue(pendingDelete, retry, 102).event).toEqual(deletion);
    expect(enqueue(enqueue(null, retry, 100), watch, 101).event).toEqual(retry);
    expect(enqueue(pendingDelete, watch, 102).revision).toBe(2);
    expect(enqueue(settle(pendingDelete, null, true), watch, 102).event).toEqual(watch);
  });

  it("arms a watchdog and consumes an intent only after successful execution", () => {
    const running = begin(enqueue(null, retry, 100), 101);
    expect(alarmTime(running)).toBe(60_101);
    expect(settle(running, 200, false).event).toEqual(retry);
    expect(settle(running, 200, true)).toMatchObject({
      status: "scheduled",
      event: watch,
      nextAttemptAt: 200,
    });
    expect(alarmTime(settle(running, null, true))).toBeNull();
    const failed = fail(running, 200, "R2.unavailable");
    expect(failed).toMatchObject({
      status: "retrying",
      event: retry,
      failures: 1,
      error: "R2.unavailable",
      nextAttemptAt: 2200,
    });
    expect(fail(begin({ ...failed, failures: 20 }, 300), 400, "failed").nextAttemptAt).toBe(
      3_600_400,
    );
  });

  it("defers capacity without consuming the intent or incrementing failures", () => {
    const running = begin({ ...enqueue(null, deletion, 100), failures: 2 }, 101);
    const waiting = defer(running, 5000);
    expect(Schema.decodeUnknownSync(Machine)(waiting)).toMatchObject({
      status: "scheduled",
      event: deletion,
      revision: running.revision,
      failures: 2,
      nextAttemptAt: 5000,
    });
    expect(fail(begin(waiting, 5000), 5001, "Postgres.unavailable").failures).toBe(3);
  });

  it("tracks action runs separately from phase transitions", () => {
    const queued = queuedAction(progress, 100);
    const running = startAction(queued, progress, 101);
    if (running.state.status !== "running") throw new Error("Expected running action");
    const advanced = advanceAction(
      { ...running, state: running.state },
      { kind: "indexing", phase: "checkpointing" },
      102,
    );
    expect(advanced).toMatchObject({
      requestedAt: 100,
      updatedAt: 102,
      runs: 1,
      state: { status: "running", startedAt: 101, progress: { phase: "checkpointing" } },
    });
    expect(startAction(advanced, progress, 103).runs).toBe(2);
    expect(Schema.decodeUnknownSync(Action)(advanced)).toEqual(advanced);
  });

  it("rejects corrupt persisted variants instead of allowing impossible partial states", () => {
    const parse = Schema.decodeUnknownSync(Machine);
    expect(() => parse({ status: "scheduled", event: watch, revision: 1, failures: 0 })).toThrow();
    expect(() =>
      parse({ status: "retrying", event: watch, revision: 1, failures: 0, nextAttemptAt: 10 }),
    ).toThrow();
    expect(() => parse({ status: "idle", event: watch, revision: -1, failures: 0 })).toThrow();
    const parseAction = Schema.decodeUnknownSync(ActionState);
    expect(() =>
      parseAction({
        status: "running",
        startedAt: 1,
        progress: { kind: "indexing", phase: "complete" },
      }),
    ).toThrow();
    expect(() => parseAction({ status: "failed", error: "failure", failedAt: 1 })).toThrow();
    expect(() =>
      Schema.decodeUnknownSync(Action)({
        ...queuedAction(progress, 1),
        state: {
          status: "running",
          startedAt: 1,
          progress: { kind: "deletion", phase: "discovering" },
        },
      }),
    ).toThrow();
    expect(() =>
      Schema.decodeUnknownSync(Action)({
        ...queuedAction({ kind: "retry", phase: "resetting_batch", batchId: "a" }, 1),
        batchId: undefined,
      }),
    ).toThrow();
  });
});
