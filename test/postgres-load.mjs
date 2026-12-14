import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";

// Finite workload, isolated DB, local bindings, synthetic 150ms inference. This
// is a regression/load probe, not a PlanetScale or Workers AI capacity estimate.
export const boundedLoad = async ({ call, mf, sql, setInferenceDelay, inferenceStats }) => {
  const count = 24;
  const concurrency = 8;
  const queryLimit = 240;
  const started = performance.now();
  const deadline = started + 120_000;
  const jobs = [];
  const deleted = new Set();
  const requests = [];
  const completionMs = [];
  let degradedQueries = 0;
  const samples = { database: 0, embedding: 0 };
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const timed = async (route, init, kind) => {
    assert.ok(performance.now() < deadline, "Bounded load deadline exceeded");
    const start = performance.now();
    const response = await call(route, init);
    requests.push({ kind, status: response.status, ms: performance.now() - start });
    assert.ok(
      response.status < 500 || response.status === 503,
      `Unexpected ${response.status}: ${await response.clone().text()}`,
    );
    return response;
  };
  const retry = async (route, init, kind) => {
    for (;;) {
      const response = await timed(route, init, kind);
      if (response.status !== 503) return response;
      const delay = Number(response.headers.get("Retry-After"));
      assert.ok(Number.isFinite(delay) && delay >= 1, "Backpressure needs Retry-After");
      await response.arrayBuffer();
      await sleep(delay * 1000);
    }
  };
  const pool = async (total, size, work) => {
    let next = 0;
    const results = await Promise.allSettled(
      Array.from({ length: size }, async () => {
        for (;;) {
          const i = next++;
          if (i >= total) return;
          await work(i);
        }
      }),
    );
    const errors = results
      .filter((result) => result.status === "rejected")
      .map((result) => result.reason);
    if (errors.length) throw new AggregateError(errors, "Load worker failure");
  };
  const namespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  const permits = (await mf.getDurableObjectNamespace("ADMISSION")).getByName("shared-v1");
  const bucket = await mf.getR2Bucket("DOCUMENTS");
  let finished = false;
  setInferenceDelay(150);
  const failures = [];
  const monitor = (async () => {
    while (!finished) {
      for (const [resource, cap] of [
        ["database", 16],
        ["embedding", 2],
      ]) {
        const state = await permits.snapshot(resource);
        const active = state?.leases.filter((l) => l.expiresAt > Date.now()).length ?? 0;
        samples[resource] = Math.max(samples[resource], active);
        assert.ok(active <= cap, `${resource} admission limit exceeded`);
      }
      await sleep(50);
    }
  })().catch((error) => {
    failures.push(error);
  });
  // All traffic tasks settle before teardown, even if an assertion fails.
  const traffic = await Promise.allSettled([
    pool(count, 6, async (i) => {
      const text =
        `User: loadneedle loadtranscript${i}\n` +
        Array.from(
          { length: 160 },
          (_, n) =>
            `Developer ${i}: incident ${n}, database retries and deployment recovery decision ${i}-${n}.\n`,
        ).join("");
      const sha256 = createHash("sha256").update(text).digest("hex");
      const metadata = {
        method: "POST",
        body: JSON.stringify({ source: `load-${i}`, sizeBytes: Buffer.byteLength(text), sha256 }),
      };
      const create = await retry("/uploads", metadata, "upload");
      assert.equal(create.status, 201);
      const job = {
        ...(await create.json()),
        text,
        index: i,
        deleting: i % 3 === 0,
        started: performance.now(),
      };
      jobs.push(job);
      const upload = await retry(
        job.uploadPath,
        {
          method: "PUT",
          headers: { Authorization: "Bearer postgres-test-token", "Content-Type": "text/plain" },
          body: text,
        },
        "upload",
      );
      assert.equal(upload.status, 201);
      if (job.deleting) {
        const response = await retry(
          "/uploads/" + job.transcriptId,
          { method: "DELETE" },
          "delete",
        );
        assert.ok([200, 202].includes(response.status));
        deleted.add(job.transcriptId);
      } else if (i % 4 === 0) {
        const duplicate = await retry("/uploads", metadata, "duplicate");
        assert.equal(duplicate.status, 201);
        assert.equal((await duplicate.json()).alreadyUploaded, true);
      }
      const stub = namespace.getByName(job.transcriptId);
      while (performance.now() < deadline) {
        const state = await stub.status(job.transcriptId);
        assert.ok(
          state.actions.every((a) => a.state.status !== "failed"),
          "Job exhausted its retry budget",
        );
        const action = state.actions.find(
          (a) => a.kind === (job.deleting ? "deletion" : "indexing"),
        );
        if (action?.state.status === "succeeded") {
          completionMs.push(performance.now() - job.started);
          return;
        }
        await sleep(100);
      }
      throw new Error(`Job failed to drain: ${job.transcriptId}`);
    }),
    pool(queryLimit, concurrency, async (i) => {
      const deletedBefore = new Set(deleted);
      const response = await timed(
        "/search",
        {
          method: "POST",
          body: JSON.stringify({
            query: i % 4 === 0 ? `loadneedle fresh${i}` : "loadneedle",
            mode: ["keyword", "semantic", "hybrid"][i % 3],
            topK: 10,
          }),
        },
        "query",
      );
      if (response.status === 503) {
        assert.ok(Number(response.headers.get("Retry-After")) >= 1);
        await response.arrayBuffer();
      } else {
        assert.equal(response.status, 200);
        const body = await response.json();
        if (body.retrieval.degraded) degradedQueries++;
        assert.ok(
          body.results.every((r) => !deletedBefore.has(r.reference.transcriptId)),
          "Deleted transcript leaked into a fresh search",
        );
      }
      await sleep(100);
    }),
  ]);
  finished = true;
  try {
    await monitor;
  } catch (error) {
    failures.push(error);
  }
  setInferenceDelay(0);
  for (const result of traffic) if (result.status === "rejected") failures.push(result.reason);
  if (failures.length) throw new AggregateError(failures, "Bounded load failed");
  assert.equal(jobs.length, count);
  for (const job of jobs) {
    const rows = (
      await sql.query(
        "SELECT p.* FROM mnemosyne.passages p JOIN mnemosyne.passage_owners o USING(id) WHERE o.transcript_id=$1",
        [job.transcriptId],
      )
    ).rows;
    if (job.deleting) {
      assert.equal(rows.length, 0);
      assert.equal(
        (await namespace.getByName(job.transcriptId).deletion(job.transcriptId)).phase,
        "complete",
      );
    } else {
      assert.ok(rows.length > 4, "Load must exercise multiple batches");
      assert.ok(
        rows.every((r) => r.embedding !== null),
        "No abandoned staged rows",
      );
      const ordered = rows.map((r) => r.document).sort((a, b) => a.chunkIndex - b.chunkIndex);
      assert.deepEqual(
        ordered.map((d) => d.chunkIndex),
        ordered.map((_, i) => i),
      );
      assert.equal(ordered[0].reference.startByte, 0);
      assert.equal(ordered.at(-1).reference.endByte, Buffer.byteLength(job.text));
      for (const document of ordered)
        assert.equal(
          Buffer.from(job.text)
            .subarray(document.reference.startByte, document.reference.endByte)
            .toString(),
          document.text,
        );
      // The chunker intentionally overlaps context. Require forward progress
      // and complete byte coverage, rather than incorrectly forbidding overlap.
      for (let i = 1; i < ordered.length; i++) {
        assert.ok(ordered[i].reference.startByte > ordered[i - 1].reference.startByte);
        assert.ok(ordered[i].reference.startByte <= ordered[i - 1].reference.endByte);
        assert.ok(ordered[i].reference.endByte > ordered[i - 1].reference.endByte);
      }
      const response = await retry(
        "/search",
        {
          method: "POST",
          body: JSON.stringify({ query: `loadtranscript${job.index}`, mode: "keyword" }),
        },
        "verification",
      );
      assert.equal(response.status, 200);
      assert.ok(
        (await response.json()).results.some((r) => r.reference.transcriptId === job.transcriptId),
      );
    }
    assert.equal(
      await (await bucket.get(job.objectKey)).text(),
      job.text,
      "Original must survive indexing/deletion",
    );
  }
  assert.ok(inferenceStats().peak <= 2, "Actual provider concurrency exceeded configured limit");
  assert.ok(inferenceStats().peak > 0);
  const stats = (values) => {
    const sorted = [...values].sort((a, b) => a - b);
    const percentile = (p) =>
      Math.round(sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1)] ?? 0);
    return {
      count: sorted.length,
      p50Ms: percentile(0.5),
      p95Ms: percentile(0.95),
      maxMs: Math.round(sorted.at(-1) ?? 0),
    };
  };
  const summary = {
    transcripts: count,
    deleted: deleted.size,
    queryConcurrency: concurrency,
    durationMs: Math.round(performance.now() - started),
    responses: Object.fromEntries(
      [...new Set(requests.map((r) => r.status))].map((s) => [
        s,
        requests.filter((r) => r.status === s).length,
      ]),
    ),
    degradedQueries,
    queries: stats(requests.filter((r) => r.kind === "query").map((r) => r.ms)),
    successfulQueries: stats(
      requests.filter((r) => r.kind === "query" && r.status === 200).map((r) => r.ms),
    ),
    completion: stats(completionMs),
    maximumObservedPermits: samples,
    inference: inferenceStats(),
  };
  assert.ok(summary.successfulQueries.count > 0, "Queries must make progress");
  assert.ok(summary.responses[503] > 0, "Workload must exercise backpressure");
  console.log("LOAD_RESULT " + JSON.stringify(summary));
  console.log(
    "PASS: bounded mixed load drains all jobs without retry-budget exhaustion, gaps, duplicates or deleted results",
  );
  return summary;
};
