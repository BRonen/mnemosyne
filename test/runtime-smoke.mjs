import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import path from "node:path";
import { readFile } from "node:fs/promises";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

// Exercise the built Astro app, its API routes, processor, local R2 and D1/FTS5.
// Provider calls and the scheduler are test doubles; withEnv shares bindings with
// Astro endpoints. This test advances processing deterministically. Real Durable
// Object alarms and RPC are exercised separately in processor-runtime.mjs.
// The extra processor route exists only in this test wrapper, never in the app.
const bundled = await build({
  stdin: {
    resolveDir: path.resolve("src"),
    contents: `
import app from '../dist/server/entry.mjs';
import { withEnv } from 'cloudflare:workers';
import { Effect } from 'effect';
import { applyIntent, runTranscriptStep } from './server/query-engine/processor';
import { processorEngineLayer } from './server/query-engine/coordination';
import { initialDeletion, readLocalDeletion } from './server/query-engine/state';
import { readLocalBatch, readLatestBatch } from './server/query-engine/state';
const stores = new Map();
const local = id => {
  if (stores.has(id)) return stores.get(id);
  const values = new Map();
  const storage = {
    values,
    get: async key => values.get(key),
    put: async (key, value) => { if (typeof key === 'string') values.set(key, value); else for (const [k, v] of Object.entries(key)) values.set(k, v); },
    delete: async keys => { for (const key of Array.isArray(keys) ? keys : [keys]) values.delete(key); },
    list: async ({prefix, limit = 1000}) => new Map([...values].filter(([key]) => key.startsWith(prefix)).slice(0, limit)),
    transaction: async run => run(storage),
  };
  stores.set(id, storage);
  return storage;
};
const watches = new Map();
const indexed = new Map();
const stats = { embeddings: 0, queries: 0, batches: [] };
export default { fetch: async (request, bindings, ctx) => {
  const env = { ...bindings,
    TRANSCRIPT_JOBS: { getByName: id => ({
      status: async () => ({ status: "idle", nextAttemptAt: null, actions: [] }),
      deletion: async () => readLocalDeletion(local(id)),
      batch: async batchId => readLocalBatch(local(id), batchId),
      latestBatch: async () => readLatestBatch(local(id)),
      watch: async event => {
      if (event.kind === 'delete' && !await readLocalDeletion(local(id))) await local(id).put('deletion', initialDeletion(id));
      const previous = watches.get(id);
      watches.set(id, previous?.kind === 'delete' || (event.kind === 'watch' && previous?.kind === 'retry') ? previous : event);
    } }) },
    AI: { run: async (model, input) => { if (model !== '@cf/ibm-granite/granite-4.0-h-micro') stats.embeddings++; return model === '@cf/ibm-granite/granite-4.0-h-micro'
      ? { choices: [{ finish_reason: 'stop', message: { role: 'assistant', content: JSON.stringify({ answer: 'SQLite avoids another server. [1]', citations: [1] }) } }] }
      : request.headers.get('X-Test-Fail') === 'embedding' ? Promise.reject(new Error('embedding outage'))
      : { data: input.text.map(() => Array(384).fill(0.1)) }; } },
    VECTORS: {
      deleteByIds: async (ids) => { for (const id of ids) indexed.delete(id); return { mutationId: "deleted" }; },
      getByIds: async (ids) => ids.filter(id => indexed.has(id)).map(id => indexed.get(id)),
      upsert: async (vectors) => { stats.batches.push(vectors.length); if (request.headers.get('X-Test-Fail') === 'vector') throw Object.assign(new Error('invalid request'), { status: 400 }); for (const v of vectors) indexed.set(v.id, v); return { mutationId: 'smoke' }; },
      query: async (_v, options) => { stats.queries++; return { matches: [...indexed.values()].slice(0, options.topK).map(v => ({ id: v.id, score: 0.9 })) }; }
    }
  };
  if (new URL(request.url).pathname === '/test-batches') return Response.json([...stores.values()].flatMap(storage => [...storage.values].filter(([key]) => key.startsWith('batch/')).map(([, row]) => row)));
  if (new URL(request.url).pathname === '/test-stats') return Response.json(stats);
  if (new URL(request.url).pathname === '/run-jobs') {
    for (const [id, event] of watches) {
      if (!await bindings.DOCUMENTS.head('jobs/' + id + '.json')) continue;
      if (event.kind !== 'watch') {
        await Effect.runPromise(applyIntent(event).pipe(Effect.provide(processorEngineLayer(env, local(id)))));
        watches.set(id, { kind: 'watch', transcriptId: id });
      }
      await Effect.runPromise(runTranscriptStep(id).pipe(Effect.provide(processorEngineLayer(env, local(id)))));
    }
    return new Response('ok');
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
const mf = new Miniflare(
  convertV4MiniflareOptions({
    modules: true,
    script: bundled.outputFiles[0].text,
    compatibilityDate: "2026-12-09",
    compatibilityFlags: ["nodejs_compat"],
    r2Buckets: ["DOCUMENTS"],
    d1Databases: ["KEYWORDS"],
    bindings: {
      API_TOKEN: "smoke-token",
    },
  }),
);
const send = (route, body) =>
  mf.dispatchFetch("https://example.com" + route, {
    method: "POST",
    headers: { Authorization: "Bearer smoke-token", "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
try {
  const home = await mf.dispatchFetch("https://example.com/");
  assert.equal(home.status, 200);
  assert.match(home.headers.get("Content-Type"), /text\/html/);
  const html = await home.text();
  assert.match(html, /Find it in your conversations/);
  assert.match(html, /id="upload-form"/);
  assert.match(html, /id="search-form"/);
  assert.ok(!html.includes("smoke-token"));
  const specResponse = await mf.dispatchFetch("https://example.com/openapi.json");
  assert.equal(specResponse.status, 200);
  const spec = await specResponse.json();
  assert.equal(spec.openapi, "3.1.0");
  assert.equal(Object.keys(spec.paths).length, 14);
  assert.deepEqual(spec.security, [{ bearerAuth: [] }]);
  assert.ok(spec.paths["/uploads/{transcriptId}/content"].put);
  assert.ok(spec.paths["/indexing/health"].get);
  assert.ok(!JSON.stringify(spec).includes("smoke-token"));
  const docs = await mf.dispatchFetch("https://example.com/docs");
  assert.equal(docs.status, 200);
  assert.match(docs.headers.get("Content-Type"), /text\/html/);
  const docsHtml = await docs.text();
  assert.match(docsHtml, /SwaggerUIBundle/);
  assert.match(docsHtml, /\/openapi\.json/);
  // Astro must forward every API method to the backend without redirecting,
  // prerendering an endpoint, or treating an unauthenticated API call as a page.
  for (const route of [
    "/uploads",
    "/search",
    "/search/answer",
    "/indexing/batches/failed",
    "/indexes/keyword/backfill",
  ]) {
    const response = await mf.dispatchFetch("https://example.com" + route);
    assert.equal(response.status, 401, route);
    assert.deepEqual(await response.json(), { error: "Unauthorized" });
  }
  const wrongMethod = await mf.dispatchFetch("https://example.com/search", {
    headers: { Authorization: "Bearer smoke-token" },
  });
  assert.equal(wrongMethod.status, 405);
  assert.equal(wrongMethod.headers.get("Allow"), "POST");
  const db = await mf.getD1Database("KEYWORDS");
  for (const name of [
    "0001_keyword_index.sql",
    "0002_outbox_cache.sql",
    "0003_transcript_deletions.sql",
    "0004_actor_state_cutover.sql",
    "0005_remove_d1_execution_state.sql",
  ]) {
    const migration = await readFile(`migrations/${name}`, "utf8");
    await db.batch(
      migration
        .trim()
        .split(/\n\s*\n/)
        .map((sql) => db.prepare(sql)),
    );
  }
  const text =
    "\uFEFFUser: Café e\u0301 😀 — Why SQLite?\r\nAgent: It avoids another server.\r\n".repeat(80);
  const bytes = new TextEncoder().encode(text);
  const response = await send("/uploads", {
    source: "runtime-smoke",
    sizeBytes: bytes.length,
    sha256: createHash("sha256").update(bytes).digest("hex"),
  });
  assert.equal(response.status, 201);
  const upload = await response.json();
  assert.equal(upload.url, undefined);
  const bucket = await mf.getR2Bucket("DOCUMENTS");
  const putUpload = (pathname, body, auth = "Bearer smoke-token") =>
    mf.dispatchFetch("https://example.com" + pathname, {
      method: "PUT",
      duplex: "half",
      headers: { Authorization: auth, "Content-Type": "text/plain; charset=utf-8" },
      body,
    });
  const unauthorized = await putUpload(upload.uploadPath, bytes, "Bearer wrong");
  assert.equal(unauthorized.status, 401);
  await unauthorized.arrayBuffer();
  assert.equal(await bucket.head(upload.objectKey), null);
  const uploaded = await putUpload(upload.uploadPath, bytes);
  assert.equal(uploaded.status, 201, await uploaded.text());
  assert.deepEqual(new Uint8Array(await (await bucket.get(upload.objectKey)).arrayBuffer()), bytes);
  const duplicate = await putUpload(upload.uploadPath, bytes);
  assert.equal(duplicate.status, 409, await duplicate.text());
  // Exercise the actual fixed-length adapter with unknown-length request streams.
  for (const contents of ["ab", "abcd"]) {
    const bad = await (
      await send("/uploads", {
        source: "bad-stream",
        sizeBytes: 3,
        sha256: createHash("sha256").update("abc").digest("hex"),
      })
    ).json();
    const body = new ReadableStream({
      start: (controller) => {
        controller.enqueue(new TextEncoder().encode(contents));
        controller.close();
      },
    });
    const rejected = await putUpload(bad.uploadPath, body);
    assert.equal(rejected.status, 400, await rejected.text());
    assert.equal(await bucket.head(bad.objectKey), null);
    const retried = await putUpload(bad.uploadPath, "abc");
    assert.equal(retried.status, 201, await retried.text());
    // Remove the fixture jobs so only the main transcript participates in processor assertions.
    await bucket.delete([
      bad.objectKey,
      `jobs/${bad.transcriptId}.json`,
      `pending/${bad.transcriptId}`,
    ]);
  }

  let state;
  for (let tick = 0; tick < 10; tick++) {
    assert.equal((await mf.dispatchFetch("https://example.com/run-jobs")).status, 200);
    const status = await mf.dispatchFetch("https://example.com/uploads/" + upload.transcriptId, {
      headers: { Authorization: "Bearer smoke-token" },
    });
    state = await status.json();
    if (state.status === "submitted") break;
  }
  assert.equal(state.status, "submitted");
  assert.ok(state.indexedPassages > 4);
  const stats = async () => (await mf.dispatchFetch("https://example.com/test-stats")).json();
  const submittedStats = await stats();
  assert.equal(submittedStats.batches[0], 4);
  assert.equal(
    submittedStats.batches.reduce((a, b) => a + b, 0),
    state.indexedPassages,
  );
  const actorBatches = async () =>
    (await mf.dispatchFetch("https://example.com/test-batches")).json();
  const batches = await actorBatches();
  assert.ok(
    batches.every(
      (batch) =>
        batch.state === "complete" && batch.mutation_id === "smoke" && batch.attempts === 1,
    ),
  );
  assert.equal(batches.length, submittedStats.batches.length);
  assert.equal(
    await db
      .prepare(
        "SELECT count(*) AS n FROM sqlite_master WHERE name IN ('indexing_batches', 'transcript_deletions')",
      )
      .first("n"),
    0,
  );
  // Cache retrieval results, reuse query embeddings after expiry, and invalidate on writes.
  const cachedQuery = { mode: "semantic", query: "SQLite cache verification", topK: 3 };
  await (await send("/search", cachedQuery)).arrayBuffer();
  const cold = await stats();
  await (await send("/search", cachedQuery)).arrayBuffer();
  assert.deepEqual(await stats(), cold);
  assert.equal(await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n"), 1);
  await db.prepare("UPDATE search_cache SET expires_at = 0").run();
  await (await send("/search", cachedQuery)).arrayBuffer();
  assert.equal((await stats()).queries, cold.queries + 1);
  assert.equal((await stats()).embeddings, cold.embeddings);
  await db
    .prepare(
      "INSERT INTO keyword_passages (id, text) VALUES ('cache-invalidation-probe', 'newtext')",
    )
    .run();
  await (await send("/search", cachedQuery)).arrayBuffer();
  assert.equal((await stats()).queries, cold.queries + 2);
  await db.prepare("DELETE FROM keyword_passages WHERE id = 'cache-invalidation-probe'").run();
  // A cache schema outage fails open instead of breaking the real retrieval path.
  await db.prepare("ALTER TABLE search_cache RENAME TO search_cache_disabled").run();
  const withoutCache = await send("/search", cachedQuery);
  assert.equal(withoutCache.status, 200);
  assert.ok((await withoutCache.json()).results.length > 0);
  await db.prepare("ALTER TABLE search_cache_disabled RENAME TO search_cache").run();
  // Entries have bounded storage even when many distinct questions arrive.
  await db
    .prepare(`WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 1001)
    INSERT INTO search_cache SELECT 'probe-' || x, '{}', ? FROM n`)
    .bind(Date.now() + 15_000)
    .run();
  await (await send("/search", { ...cachedQuery, query: "SQLite cache capacity" })).arrayBuffer();
  assert.equal(await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n"), 1000);
  await db.prepare("DELETE FROM search_cache").run();
  // Persist a permanent delivery failure, then replay the existing manifest via the API.
  const failedUpload = await (
    await send("/uploads", {
      source: "replay-probe",
      sizeBytes: 6,
      sha256: createHash("sha256").update("replay").digest("hex"),
    })
  ).json();
  assert.equal((await putUpload(failedUpload.uploadPath, "replay")).status, 201);
  await mf.dispatchFetch("https://example.com/run-jobs", { headers: { "X-Test-Fail": "vector" } });
  const failedBatch = (await actorBatches()).find(
    (batch) => batch.job_id === failedUpload.transcriptId,
  );
  assert.equal(failedBatch.state, "failed");
  assert.ok(failedBatch.payload);
  const failedListing = await (
    await mf.dispatchFetch("https://example.com/indexing/batches/failed", {
      headers: { Authorization: "Bearer smoke-token" },
    })
  ).json();
  assert.equal(failedListing.batches[0].id, failedBatch.id);
  const beforeReplay = await stats();
  assert.equal((await send(`/indexing/batches/${failedBatch.id}/retry`, {})).status, 200);
  await mf.dispatchFetch("https://example.com/run-jobs");
  assert.equal((await stats()).embeddings, beforeReplay.embeddings);
  assert.equal(
    (await actorBatches()).find((batch) => batch.id === failedBatch.id).state,
    "complete",
  );
  // Remove only the extra test passage from the lexical index to preserve later count assertions.
  const replayVectorId = JSON.parse(failedBatch.payload).vectors[0].id;
  await db.prepare("DELETE FROM keyword_passages WHERE id = ?").bind(replayVectorId).run();
  await bucket.delete(`chunks/${replayVectorId}.json`);
  const results = await (await send("/search", { query: "Why SQLite?", topK: 10 })).json();
  assert.ok(results.results.length > 0);
  const full = await send("/search/transcript", { query: "Why SQLite?" });
  assert.equal(full.status, 200);
  assert.equal(full.headers.get("X-Transcript-Id"), upload.transcriptId);
  assert.deepEqual(new Uint8Array(await full.arrayBuffer()), bytes);
  const passages = await (
    await send("/search/passages", { mode: "semantic", query: "Why SQLite?", minScore: 0.95 })
  ).json();
  assert.deepEqual(passages.results, []);
  const answer = await (await send("/search/answer", { query: "Why SQLite?" })).json();
  assert.equal(answer.status, "answered");
  assert.equal(answer.sources[0].reference.transcriptId, upload.transcriptId);
  const count = await db.prepare("SELECT COUNT(*) AS count FROM keyword_passages").first("count");
  assert.equal(count, state.indexedPassages);
  for (const mode of ["semantic", "keyword", "hybrid"]) {
    const matching = await (
      await send("/search/passages", { mode, query: "SQLite", topK: 3 })
    ).json();
    assert.equal(matching.retrieval.requestedMode, mode);
    assert.equal(matching.retrieval.degraded, false);
    assert.ok(matching.results.length > 0);
    assert.equal(
      matching.results[0].scoreType,
      mode === "semantic" ? "cosine" : mode === "keyword" ? "bm25" : "rrf",
    );
    const original = await send("/search/transcript", { mode, query: "SQLite" });
    assert.equal(original.headers.get("X-Search-Mode"), mode);
    assert.deepEqual(new Uint8Array(await original.arrayBuffer()), bytes);
    const generated = await (await send("/search/answer", { mode, query: "SQLite" })).json();
    assert.equal(generated.status, "answered");
    assert.equal(generated.retrieval.requestedMode, mode);
  }
  const fallback = await mf.dispatchFetch("https://example.com/search", {
    method: "POST",
    headers: {
      Authorization: "Bearer smoke-token",
      "Content-Type": "application/json",
      "X-Test-Fail": "embedding",
    },
    body: JSON.stringify({ query: "SQLite outage probe" }),
  });
  const cacheBeforeDegraded = await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n");
  const degraded = await fallback.json();
  assert.equal(degraded.retrieval.degraded, true);
  assert.deepEqual(degraded.retrieval.usedModes, ["keyword"]);
  assert.ok(degraded.results.length > 0);
  assert.equal(
    await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n"),
    cacheBeforeDegraded,
  );
  // Backfill replays exercise the same SQL upsert as ingestion without duplicating FTS rows.
  for (let pass = 0; pass < 2; pass++) {
    const backfill = await (await send("/indexes/keyword/backfill", {})).json();
    assert.equal(backfill.complete, true);
    assert.equal(backfill.indexed, state.indexedPassages);
  }
  assert.equal(
    await db.prepare("SELECT COUNT(*) AS count FROM keyword_passages").first("count"),
    count,
  );
  // Actual FTS5: punctuation is safe, accents normalize, and no tokens means no matches.
  for (const query of ["cafe", '"SQLite" OR (NEAR*)']) {
    const lexical = await (await send("/search", { mode: "keyword", query })).json();
    assert.ok(lexical.results.length > 0);
    assert.ok(lexical.results[0].score < 0);
  }
  const cacheBeforeEmpty = await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n");
  const punctuation = await (await send("/search", { mode: "keyword", query: "!!!" })).json();
  assert.deepEqual(punctuation.results, []);
  assert.equal(
    await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n"),
    cacheBeforeEmpty,
  );
  // Trigger updates/deletes must remove obsolete terms and preserve a single row.
  await db
    .prepare("INSERT INTO keyword_passages(id, text) VALUES (?, ?)")
    .bind("test-trigger", "uniquetermold")
    .run();
  await db
    .prepare("UPDATE keyword_passages SET text = ? WHERE id = ?")
    .bind("uniquetermnew", "test-trigger")
    .run();
  assert.equal(
    (
      await db
        .prepare("SELECT rowid FROM keyword_passages_fts WHERE keyword_passages_fts MATCH ?")
        .bind("uniquetermold")
        .all()
    ).results.length,
    0,
  );
  assert.equal(
    (
      await db
        .prepare("SELECT rowid FROM keyword_passages_fts WHERE keyword_passages_fts MATCH ?")
        .bind("uniquetermnew")
        .all()
    ).results.length,
    1,
  );
  await db.prepare("DELETE FROM keyword_passages WHERE id = ?").bind("test-trigger").run();
  assert.equal(
    (
      await db
        .prepare("SELECT rowid FROM keyword_passages_fts WHERE keyword_passages_fts MATCH ?")
        .bind("uniquetermnew")
        .all()
    ).results.length,
    0,
  );
  for (const match of results.results) {
    const r = match.reference;
    const original = await bucket.get(r.objectKey, {
      onlyIf: { etagMatches: r.etag },
      range: { offset: r.startByte, length: r.endByte - r.startByte },
    });
    assert.equal(
      new TextDecoder("utf-8", { ignoreBOM: true }).decode(await original.arrayBuffer()),
      match.text,
    );
  }
  assert.deepEqual(new Uint8Array(await (await bucket.get(upload.objectKey)).arrayBuffer()), bytes);
  await bucket.put(upload.objectKey, "Changed transcript");
  const changed = await send("/search/transcript", { query: "Why SQLite?" });
  assert.equal(changed.status, 409);
  await changed.arrayBuffer();
  await bucket.delete(upload.objectKey);
  const missing = await send("/search/transcript", { query: "Why SQLite?" });
  assert.equal(missing.status, 404);
  await missing.arrayBuffer();
  // Actor deletion state, SQL write fences, FTS cleanup and R2 preservation.
  const deletionText = "deletioncanary SQLite preserved original café 🌱";
  const deletionBytes = new TextEncoder().encode(deletionText);
  const deletionUpload = await (
    await send("/uploads", {
      source: "deletion-smoke",
      sizeBytes: deletionBytes.length,
      sha256: createHash("sha256").update(deletionBytes).digest("hex"),
    })
  ).json();
  assert.equal((await putUpload(deletionUpload.uploadPath, deletionBytes)).status, 201);
  await mf.dispatchFetch("https://example.com/run-jobs");
  const deletionOwner = await db
    .prepare("SELECT * FROM passage_owners WHERE transcript_id = ?")
    .bind(deletionUpload.transcriptId)
    .first();
  assert.ok(deletionOwner);
  const beforeDeletion = await (
    await send("/search", { query: "deletioncanary", mode: "keyword" })
  ).json();
  assert.equal(beforeDeletion.results[0].reference.transcriptId, deletionUpload.transcriptId);
  const deleteRequest = () =>
    mf.dispatchFetch("https://example.com/uploads/" + deletionUpload.transcriptId, {
      method: "DELETE",
      headers: { Authorization: "Bearer smoke-token" },
    });
  assert.equal((await deleteRequest()).status, 202);
  assert.equal((await deleteRequest()).status, 202);
  // The actor tombstone hides cached search results before asynchronous cleanup.
  assert.deepEqual(
    (await (await send("/search", { query: "deletioncanary", mode: "keyword" })).json()).results,
    [],
  );
  await mf.dispatchFetch("https://example.com/run-jobs");
  assert.equal(await db.prepare("SELECT COUNT(*) AS n FROM search_cache").first("n"), 0);
  // Existing and new keyword writes are fenced in SQL, including stale backfill.
  await db
    .prepare("UPDATE keyword_passages SET text = 'revived' WHERE id = ?")
    .bind(deletionOwner.id)
    .run();
  assert.equal(
    await db
      .prepare("SELECT text FROM keyword_passages WHERE id = ?")
      .bind(deletionOwner.id)
      .first("text"),
    deletionText,
  );
  let deletionState;
  for (let tick = 0; tick < 30; tick++) {
    await mf.dispatchFetch("https://example.com/run-jobs");
    const progress = await mf.dispatchFetch(
      "https://example.com/uploads/" + deletionUpload.transcriptId + "/deletion",
      { headers: { Authorization: "Bearer smoke-token" } },
    );
    assert.equal(progress.status, 200);
    deletionState = await progress.json();
    if (deletionState.status === "complete") break;
  }
  assert.equal(deletionState.status, "complete");
  assert.equal(deletionState.processedPassages, 1);
  assert.equal(deletionState.originalRetained, true);
  assert.equal((await deleteRequest()).status, 200);
  assert.equal(
    await db
      .prepare("SELECT COUNT(*) AS n FROM keyword_passages WHERE id = ?")
      .bind(deletionOwner.id)
      .first("n"),
    0,
  );
  assert.equal(
    (await actorBatches()).filter((batch) => batch.job_id === deletionUpload.transcriptId).length,
    0,
  );
  assert.equal(await bucket.get("chunks/" + deletionOwner.id + ".json"), null);
  assert.deepEqual(await (await bucket.get(deletionOwner.embedding_key)).json(), { deleted: true });
  assert.deepEqual(
    new Uint8Array(await (await bucket.get(deletionUpload.objectKey)).arrayBuffer()),
    deletionBytes,
  );
  await db
    .prepare("INSERT INTO keyword_passages(id, text) VALUES (?, 'revived')")
    .bind(deletionOwner.id)
    .run();
  assert.equal(
    await db
      .prepare("SELECT COUNT(*) AS n FROM keyword_passages WHERE id = ?")
      .bind(deletionOwner.id)
      .first("n"),
    0,
  );
  assert.equal(
    (
      await db
        .prepare(
          "SELECT rowid FROM keyword_passages_fts WHERE keyword_passages_fts MATCH 'deletioncanary'",
        )
        .all()
    ).results.length,
    0,
  );
  const stoppedUpload = await putUpload(deletionUpload.uploadPath, deletionBytes);
  assert.equal(stoppedUpload.status, 409);
  await stoppedUpload.arrayBuffer();
  console.log(
    "Runtime smoke passed: resumable deletion, SQL tombstone fencing, original retention; Astro page and API routing, authentication, processor, streaming uploads, batched outbox, failed-batch replay, persistent embeddings, result cache expiry/invalidation/capacity/fail-open, real D1/FTS5, retrieval modes, fallback, backfill, cited answers, exact UTF-8 bytes. No cloud calls.",
  );
} finally {
  await mf.dispose();
}
