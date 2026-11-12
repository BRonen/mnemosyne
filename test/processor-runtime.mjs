import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import path from "node:path";
import { readFile } from "node:fs/promises";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

// Real SQLite Durable Objects, RPC, alarms, R2 and D1. Only provider calls are
// intercepted; no test endpoint invokes alarm() or the processing functions.
const bundle = await build({
  stdin: {
    resolveDir: path.resolve("src"),
    contents: `
import app, { TranscriptProcessor } from '../dist/server/entry.mjs';
import { withEnv } from 'cloudflare:workers';
const testEnv = bindings => {
  const call = async (operation, input) => {
    const response = await bindings.CONTROL.fetch('https://control/', { method: 'POST', body: JSON.stringify({ operation, input }) });
    if (!response.ok) throw Object.assign(new Error('provider unavailable'), { status: response.status });
    return response.json();
  };
  return { ...bindings,
    AI: { run: (model, input) => call('embed', input) },
    VECTORS: {
      upsert: vectors => call('upsert', vectors),
      deleteByIds: ids => call('delete', ids),
      getByIds: ids => call('get', ids),
      query: () => Promise.resolve({ matches: [] })
    }
  };
};
export class TestTranscriptProcessor extends TranscriptProcessor {
  constructor(ctx, env) { super(ctx, testEnv(env)); }
  async restoreLegacyControl(id) {
    await this.ctx.storage.transaction(async tx => {
      this.ctx.storage.sql.exec('DELETE FROM processor_machine');
      this.ctx.storage.sql.exec('DELETE FROM processor_actions');
      await tx.put('state', { event: { kind: 'watch', transcriptId: id }, revision: 7, failures: 0 });
      const batches = await tx.list({ prefix: 'batch/' });
      for (const [key, batch] of batches) if (batch.state === 'complete') await tx.put(key, { ...batch, payload: 'old completed payload' });
      await tx.delete('completed-batch-compaction-v1');
      await tx.deleteAlarm();
    });
  }
  async hasLegacyControl() { return (await this.ctx.storage.get('state')) !== undefined; }
}
export default { fetch: (request, bindings, ctx) => {
  const env = testEnv(bindings);
  if (request.headers.has("X-Test-No-D1")) env.KEYWORDS = undefined;
  if (request.headers.has('X-Test-Lose-Completion')) {
    let calls = 0;
    env.TRANSCRIPT_JOBS = { getByName: id => ({ deletion: value => bindings.TRANSCRIPT_JOBS.getByName(id).deletion(value), watch: event => {
      if (++calls === 2) throw new Error('lost completion notification');
      return bindings.TRANSCRIPT_JOBS.getByName(id).watch(event);
    } }) };
  }
  return withEnv(env, () => app.fetch(request, env, ctx));
}};`,
  },
  bundle: true,
  format: "esm",
  platform: "browser",
  external: ["node:*", "cloudflare:*"],
  write: false,
});

const vectors = new Map();
const started = [];
let active = 0;
let peak = 0;
let hold;
let failVectors = 0;
const control = async (request) => {
  const { operation, input } = await request.json();
  if (operation === "embed") {
    started.push(input.text.join(" "));
    active++;
    peak = Math.max(peak, active);
    if (hold) await hold;
    active--;
    return Response.json({ data: input.text.map(() => Array(384).fill(0.1)) });
  }
  if (operation === "upsert") {
    if (failVectors) return new Response("upstream failure", { status: failVectors });
    for (const vector of input) vectors.set(vector.id, vector);
    return Response.json({ mutationId: "submitted" });
  }
  if (operation === "delete") {
    for (const id of input) vectors.delete(id);
    return Response.json({ mutationId: "deleted" });
  }
  assert.equal(operation, "get");
  return Response.json(input.flatMap((id) => (vectors.has(id) ? [vectors.get(id)] : [])));
};
const legacyOptions = {
  modules: true,
  script: bundle.outputFiles[0].text,
  compatibilityDate: "2026-12-09",
  compatibilityFlags: ["nodejs_compat"],
  durableObjects: { TRANSCRIPT_JOBS: { className: "TestTranscriptProcessor", useSQLite: true } },
  r2Buckets: ["DOCUMENTS"],
  d1Databases: ["KEYWORDS"],
  bindings: { API_TOKEN: "alarm-token" },
  serviceBindings: { CONTROL: control },
};
const options = convertV4MiniflareOptions(legacyOptions);
const mf = new Miniflare(options);
const headers = { Authorization: "Bearer alarm-token", "Content-Type": "application/json" };
const call = (route, init = {}) =>
  mf.dispatchFetch("https://example.com" + route, { headers, ...init });
const eventually = async (check) => {
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.fail("Timed out waiting for a Durable Object alarm");
};
const upload = async (text, extraHeaders = {}) => {
  const created = await call("/uploads", {
    method: "POST",
    body: JSON.stringify({
      source: "alarm-test",
      sha256: createHash("sha256").update(text).digest("hex"),
      sizeBytes: Buffer.byteLength(text),
    }),
  });
  assert.equal(created.status, 201);
  const job = await created.json();
  const stored = await call(job.uploadPath, {
    method: "PUT",
    headers: { ...headers, "Content-Type": "text/plain", ...extraHeaders },
    body: text,
  });
  assert.equal(stored.status, 201, await stored.text());
  return job;
};
const status = async (job) => (await call(`/uploads/${job.transcriptId}`)).json();
const action = async (job, kind = "indexing") =>
  (await status(job)).processor.actions.find((value) => value.kind === kind);
const actionStatus = (job, kind, expected) =>
  eventually(async () => {
    const value = await action(job, kind);
    return value?.state.status === expected && value;
  });
const submitted = async (job) => {
  await eventually(async () => (await status(job)).status === "submitted");
  await actionStatus(job, "indexing", "succeeded");
};
try {
  let db = await mf.getD1Database("KEYWORDS");
  let bucket = await mf.getR2Bucket("DOCUMENTS");
  for (const name of [
    "0001_keyword_index.sql",
    "0002_outbox_cache.sql",
    "0003_transcript_deletions.sql",
    "0004_actor_state_cutover.sql",
  ]) {
    const sql = await readFile(`migrations/${name}`, "utf8");
    await db.batch(
      sql
        .trim()
        .split(/\n\s*\n/)
        .map((statement) => db.prepare(statement)),
    );
  }

  // A real legacy pending batch and completed deletion must survive cutover.
  const legacyId = "00000000-0000-0000-0000-000000000001";
  const removedId = "00000000-0000-0000-0000-000000000002";
  const legacyText = "Legacy deployment recovered its unfinished indexing batch.";
  for (const [id, text, state] of [
    [legacyId, legacyText, "waiting"],
    [removedId, "Archived original", "submitted"],
  ]) {
    await bucket.put(
      `jobs/${id}.json`,
      JSON.stringify({
        id,
        source: "legacy",
        sizeBytes: Buffer.byteLength(text),
        uploadExpiresAt: Date.now() + 60_000,
        status: state,
        nextByte: state === "submitted" ? Buffer.byteLength(text) : 0,
        chunkIndex: 0,
      }),
    );
    await bucket.put(`transcripts/${id}.txt`, text);
  }
  await db
    .prepare(
      "INSERT INTO indexing_batches (id, job_id, start_byte, created_at, updated_at) VALUES (?, ?, 0, 1, 1)",
    )
    .bind("a".repeat(64), legacyId)
    .run();
  await db
    .prepare(
      "INSERT INTO transcript_deletions (transcript_id, phase, created_at, updated_at) VALUES (?, 'complete', 1, 1)",
    )
    .bind(removedId)
    .run();
  await db
    .prepare("INSERT OR IGNORE INTO search_tombstones (transcript_id) VALUES (?)")
    .bind(removedId)
    .run();
  const cleanupSql = await readFile("migrations/0005_remove_d1_execution_state.sql", "utf8");
  const cleanup = () =>
    db.batch(
      cleanupSql
        .trim()
        .split(/\n\s*\n/)
        .map((statement) => db.prepare(statement)),
    );
  await assert.rejects(cleanup, /CHECK constraint failed/);
  assert.equal((await call("/indexing/resume", { method: "POST", body: "{}" })).status, 200);
  await eventually(
    async () =>
      (await db
        .prepare(
          "SELECT (SELECT count(*) FROM indexing_batches WHERE do_migrated = 0) + (SELECT count(*) FROM transcript_deletions WHERE do_migrated = 0) AS n",
        )
        .first("n")) === 0,
  );
  await cleanup();
  assert.equal(
    await db
      .prepare(
        "SELECT count(*) AS n FROM sqlite_master WHERE name IN ('indexing_batches', 'transcript_deletions')",
      )
      .first("n"),
    0,
  );
  await submitted({ transcriptId: legacyId });
  assert.equal((await (await call(`/uploads/${removedId}/deletion`)).json()).status, "complete");
  assert.equal(
    (await (await call(`/indexing/batches/${"a".repeat(64)}`)).json()).status,
    "complete",
  );
  const baselineEmbeddings = started.length;

  // A blocked provider for one transcript cannot stop another transcript's alarm.
  let release;
  hold = new Promise((resolve) => {
    release = resolve;
  });
  const jobs = await Promise.all([
    upload("The database connection pool was exhausted."),
    upload("The payment webhook duplicated a capture."),
  ]);
  await eventually(() => active === 2);
  assert.equal(peak, 2);
  for (const job of jobs)
    assert.deepEqual((await action(job)).state.progress, { kind: "indexing", phase: "embedding" });
  // Repeat notifications while the alarm is awaiting external I/O.
  const namespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  for (const job of jobs)
    await namespace
      .getByName(job.transcriptId)
      .watch({ kind: "watch", transcriptId: job.transcriptId });
  assert.equal(started.length, baselineEmbeddings + 2);
  hold = undefined;
  release();
  await Promise.all(jobs.map(submitted));
  assert.equal(
    started.length,
    baselineEmbeddings + 2,
    "Duplicate notifications must not overlap or redo an indexing step",
  );

  // The persisted pre-upload watch survives a lost completion RPC.
  const recovered = await upload("Restore snapshots in the correct region.", {
    "X-Test-Lose-Completion": "1",
  });
  await submitted(recovered);

  const repeated = await (
    await call("/uploads", {
      method: "POST",
      body: JSON.stringify({
        source: "another filename",
        sizeBytes: Buffer.byteLength("Restore snapshots in the correct region."),
        sha256: recovered.transcriptId,
      }),
    })
  ).json();
  assert.equal(repeated.transcriptId, recovered.transcriptId);
  assert.equal(repeated.alreadyUploaded, true);

  // Do not let a fixed-length R2 upload commit before hash verification.
  const verifiedText = "Correct transcript bytes.";
  const incorrectText = "Incorrect transcript txt.";
  assert.equal(Buffer.byteLength(verifiedText), Buffer.byteLength(incorrectText));
  const verified = await (
    await call("/uploads", {
      method: "POST",
      body: JSON.stringify({
        source: "hash-check",
        sizeBytes: Buffer.byteLength(verifiedText),
        sha256: createHash("sha256").update(verifiedText).digest("hex"),
      }),
    })
  ).json();
  const incorrect = await call(verified.uploadPath, {
    method: "PUT",
    headers: { ...headers, "Content-Type": "text/plain" },
    body: incorrectText,
  });
  assert.equal(incorrect.status, 400, await incorrect.text());
  assert.equal(await bucket.head(verified.objectKey), null);

  // Recreate the Worker isolate after registering a watch but before R2 commits.
  // There is deliberately no completion RPC: the persisted alarm must recover it.
  const restartText = "The deploy restarted while the upload was in progress.";
  const restarting = await (
    await call("/uploads", {
      method: "POST",
      body: JSON.stringify({
        source: "restart-test",
        sha256: createHash("sha256").update(restartText).digest("hex"),
        sizeBytes: Buffer.byteLength(restartText),
      }),
    })
  ).json();
  await namespace
    .getByName(restarting.transcriptId)
    .watch({ kind: "watch", transcriptId: restarting.transcriptId });
  const waiting = await actionStatus(restarting, "indexing", "waiting");
  assert.equal(waiting.state.reason, "upload");
  assert.ok(waiting.state.nextAttemptAt > 0);
  await mf.setOptions(
    convertV4MiniflareOptions({
      ...legacyOptions,
      script: legacyOptions.script + "\n// Restart the worker isolate",
    }),
  );
  db = await mf.getD1Database("KEYWORDS");
  bucket = await mf.getR2Bucket("DOCUMENTS");
  assert.equal((await action(restarting)).state.status, "waiting");
  await bucket.put(restarting.objectKey, restartText);
  await submitted(restarting);

  // A permanent batch failure goes idle until explicit replay wakes this object.
  failVectors = 400;
  const failed = await upload("The expired signing key remained in the client cache.");
  const failure = await eventually(async () => {
    const value = await status(failed);
    return value.status === "failed" && value;
  });
  const failedAction = await actionStatus(failed, "indexing", "failed");
  const failureNamespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  assert.notEqual(
    (await failureNamespace.getByName(failed.transcriptId).batch(failure.indexingBatch.id)).payload,
    null,
  );
  assert.equal(failedAction.state.progress.phase, "submitting_vectors");
  failVectors = 0;
  const retried = await call(`/indexing/batches/${failure.indexingBatch.id}/retry`, {
    method: "POST",
  });
  assert.equal(retried.status, 200, await retried.text());
  await submitted(failed);
  await actionStatus(failed, "retry", "succeeded");
  assert.equal(
    (await failureNamespace.getByName(failed.transcriptId).batch(failure.indexingBatch.id)).payload,
    null,
  );
  assert.equal((await status(failed)).indexingBatch.payloadRetained, false);
  assert.equal((await status(failed)).indexingBatch.prepared, true);
  assert.equal((await action(failed)).metrics.failures, 1);
  assert.ok((await status(failed)).uploadToSubmissionMs >= 0);

  // Retryable failures retain the actual failed phase and their durable backoff.
  failVectors = 503;
  const transient = await upload("An upstream outage interrupted vector submission.");
  const retrying = await actionStatus(transient, "indexing", "retrying");
  assert.equal(retrying.state.progress.phase, "submitting_vectors");
  assert.ok(retrying.state.nextAttemptAt > Date.now());
  failVectors = 0;
  const removeTransient = await call(`/uploads/${transient.transcriptId}`, { method: "DELETE" });
  assert.equal(removeTransient.status, 202);
  await removeTransient.arrayBuffer();
  await actionStatus(transient, "deletion", "succeeded");
  await actionStatus(transient, "indexing", "cancelled");

  // Deletion arriving during embedding waits for that alarm, then cleans up any
  // in-flight write. The original survives and no later alarm resurrects vectors.
  hold = new Promise((resolve) => {
    release = resolve;
  });
  const deleting = await upload("A slow export job pinned the transaction snapshot.");
  await eventually(() => active === 1);
  const deleted = await call(`/uploads/${deleting.transcriptId}`, {
    method: "DELETE",
    headers: { ...headers, "X-Test-No-D1": "1" },
  });
  assert.equal(deleted.status, 202);
  const queued = await call(`/uploads/${deleting.transcriptId}/deletion`, {
    headers: { ...headers, "X-Test-No-D1": "1" },
  });
  assert.equal((await queued.json()).status, "deleting");
  await deleted.arrayBuffer();
  assert.equal((await action(deleting)).state.status, "running");
  assert.equal((await action(deleting, "deletion")).state.status, "queued");
  hold = undefined;
  release();
  await eventually(async () => (await status(deleting)).deletion?.status === "complete");
  await actionStatus(deleting, "deletion", "succeeded");
  await actionStatus(deleting, "indexing", "cancelled");
  const original = await bucket.get(deleting.objectKey);
  assert.equal(await original.text(), "A slow export job pinned the transaction snapshot.");
  const owners = await db
    .prepare("SELECT id FROM passage_owners WHERE transcript_id = ?")
    .bind(deleting.transcriptId)
    .all();
  assert.ok(owners.results.length > 0);
  for (const owner of owners.results) assert.ok(!vectors.has(owner.id));
  assert.equal(vectors.size, 6);
  assert.equal(
    (
      await call("/uploads", {
        method: "POST",
        body: JSON.stringify({
          source: "new name",
          sizeBytes: original.size,
          sha256: deleting.transcriptId,
        }),
      })
    ).status,
    409,
  );

  await mf.setOptions(
    convertV4MiniflareOptions({
      ...legacyOptions,
      script: legacyOptions.script + "\n// Verify persisted terminal state",
    }),
  );
  assert.equal(
    (await (await call(`/uploads/${deleting.transcriptId}/deletion`)).json()).status,
    "complete",
  );
  assert.equal((await status(failed)).indexingBatch.status, "complete");
  assert.equal((await action(failed)).state.status, "succeeded");
  assert.equal((await action(deleting)).state.status, "cancelled");
  assert.equal((await action(deleting, "deletion")).state.status, "succeeded");

  // Upgrade the previous actor-local KV control format without duplicating work.
  const finishedEmbeddingCount = started.length;
  const restoredNamespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  await restoredNamespace.getByName(failed.transcriptId).restoreLegacyControl(failed.transcriptId);
  await mf.setOptions(
    convertV4MiniflareOptions({
      ...legacyOptions,
      script: legacyOptions.script + "\n// Adopt legacy actor control state",
    }),
  );
  await submitted(failed);
  const upgradedNamespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  assert.equal(await upgradedNamespace.getByName(failed.transcriptId).hasLegacyControl(), false);
  await eventually(
    async () =>
      (await upgradedNamespace.getByName(failed.transcriptId).batch(failure.indexingBatch.id))
        .payload === null,
  );
  assert.equal(started.length, finishedEmbeddingCount);

  // Failure-list cursors now page the R2 job catalog, not a D1 batch index.
  for (let index = 0; index < 21; index++) {
    const text = `Unstarted reservation ${index}`;
    const reservation = await call("/uploads", {
      method: "POST",
      headers: { ...headers, "X-Test-No-D1": "1" },
      body: JSON.stringify({
        source: "pagination",
        sizeBytes: Buffer.byteLength(text),
        sha256: createHash("sha256").update(text).digest("hex"),
      }),
    });
    assert.equal(reservation.status, 201);
    await reservation.arrayBuffer();
  }
  const firstPage = await (await call("/indexing/batches/failed")).json();
  assert.ok(firstPage.cursor);
  assert.deepEqual(firstPage.batches, []);
  const nextPage = await call(
    `/indexing/batches/failed?cursor=${encodeURIComponent(firstPage.cursor)}`,
  );
  assert.equal(nextPage.status, 200);
  assert.equal((await nextPage.json()).cursor, null);

  console.log(
    "Durable Object runtime passed: guarded legacy-state adoption, D1 execution tables removed, hash verification and deduplication, actual alarms, concurrent uploads, duplicate watches, restart recovery, typed SQLite action states, persisted phases and backoff, explicit retry, deletion during indexing, original retention. No cloud calls.",
  );
} finally {
  await mf.dispose();
}
