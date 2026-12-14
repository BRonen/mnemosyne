import { ActionState, type Action, type Progress } from "../shared/processor";
import type { UploadStatusResponse } from "../shared/api-schemas";

type UploadStatus = typeof UploadStatusResponse.Type;
const names: Record<Action["kind"], string> = {
  indexing: "Indexing",
  deletion: "Removal",
  retry: "Retry",
  adoption: "Migration",
};
const phases: Record<Progress["phase"], string> = {
  waiting_for_upload: "Waiting for the upload to finish",
  preparing: "Preparing passages",
  embedding: "Generating embeddings",
  submitting_vectors: "Submitting passages for semantic search",
  checkpointing: "Saving progress",
  discovering: "Finding passages to remove",
  vectors: "Removing semantic search entries",
  confirming: "Waiting for semantic search removal",
  keywords: "Removing keyword search entries",
  cache: "Clearing cached passages",
  finalizing: "Finishing removal",
  complete: "Removal complete",
  resetting_batch: "Preparing to retry",
  importing: "Migrating existing progress",
};
const retryTime = (at: number, now: number) => {
  const seconds = Math.ceil(Math.max(0, at - now) / 1000);
  return seconds === 0
    ? "Next attempt is due now"
    : seconds < 60
      ? `Next attempt in ${seconds}s`
      : `Next attempt in ${Math.ceil(seconds / 60)} min`;
};
export const describeAction = (action: Action, now: number) =>
  `${names[action.kind]}: ${ActionState.match(action.state, {
    queued: () => "Queued",
    running: (state) => phases[state.progress.phase],
    waiting: (state) =>
      `${state.reason === "capacity" ? "Waiting for shared processing capacity" : state.reason === "upload" ? "Waiting for the upload to finish" : state.reason === "lease" ? "Waiting to resume safely" : phases[state.progress.phase]}. ${retryTime(state.nextAttemptAt, now)}`,
    retrying: (state) =>
      `${phases[state.progress.phase]} paused after an error. ${retryTime(state.nextAttemptAt, now)}`,
    succeeded: () => "Complete",
    failed: (state) => `${phases[state.progress.phase]} failed; a retry is required`,
    cancelled: () => "Cancelled because removal was requested",
  })}`;
const done = (action: Action) => ["succeeded", "failed", "cancelled"].includes(action.state.status);
export const uploadPresentation = (job: UploadStatus, now = Date.now()) => {
  const actions = job.processor.actions;
  const deletion = actions.find((action) => action.kind === "deletion");
  const indexing = actions.find((action) => action.kind === "indexing");
  const pendingRetry = actions.find((action) => action.kind === "retry" && !done(action));
  const adoption = actions.find((action) => action.kind === "adoption" && !done(action));
  const primary = deletion ?? (job.deletion ? undefined : (adoption ?? pendingRetry ?? indexing));
  const removed = job.deletion?.status === "complete" || deletion?.state.status === "succeeded";
  const removing = Boolean(job.deletion || deletion);
  const failed =
    !removed &&
    !removing &&
    (primary?.state.status === "failed" || (!primary && job.status === "failed"));
  const submitted =
    !removing &&
    !pendingRetry &&
    !adoption &&
    (indexing?.state.status === "succeeded" || (!indexing && job.status === "submitted"));
  const stuck = job.processor.health?.status === "stuck";
  let message = removed
    ? "Removed from search. The original transcript has been retained."
    : deletion?.state.status === "queued"
      ? "Removal queued. Waiting for the current processing step to finish."
      : primary && !submitted
        ? describeAction(primary, now)
        : removing
          ? `Removal in progress: ${phases[job.deletion!.phase]}.`
          : failed
            ? "Indexing failed. A retry is required."
            : submitted
              ? `Indexed ${job.indexedPassages} passage${job.indexedPassages === 1 ? "" : "s"}. Ready to search.`
              : job.status === "waiting"
                ? "Waiting for processing to start…"
                : `Indexing… ${job.indexedPassages} passages indexed so far.`;
  if (stuck) message = `Processing needs attention. ${message}`;
  const details = actions.map((action) => describeAction(action, now));
  if (!removed) details.push(`${job.indexedPassages} passages indexed so far.`);
  if (job.uploadToSubmissionMs !== undefined)
    details.push(`Upload to submission: ${(job.uploadToSubmissionMs / 1000).toFixed(1)}s.`);
  for (const issue of job.processor.health?.issues ?? [])
    details.push(
      issue.kind === "missing_alarm"
        ? "The next processing step is not scheduled."
        : issue.kind === "alarm_overdue"
          ? "The next processing step is more than five minutes overdue."
          : "No progress has been recorded for at least fifteen minutes outside the scheduled wait.",
    );
  return {
    message,
    details,
    error: Boolean(failed || stuck),
    terminal: Boolean(
      removed || submitted || failed || (!removing && primary?.state.status === "cancelled"),
    ),
  };
};
