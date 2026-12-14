import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { writeFile, mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { Client } from "pg";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { postgresInvariants } from "./postgres-invariants.mjs";
import { boundedLoad } from "./postgres-load.mjs";

// Real PostgreSQL + Lead/pgvector, SQLite Durable Objects, alarms and local R2.
// AI is the only provider stub. Never run this suite against a remote database.
const base = new URL(
  process.env.DATABASE_URL ?? "postgres://mnemosyne:local-development@127.0.0.1:5433/mnemosyne",
);
assert.ok(
  ["localhost", "127.0.0.1", "[::1]"].includes(base.hostname),
  "Tests require a local database",
);
const database = `mnemosyne_test_${randomUUID().replaceAll("-", "")}`;
const admin = new Client({ connectionString: base.href });
const testUrl = new URL(base);
testUrl.pathname = "/" + database;
const sql = new Client({ connectionString: testUrl.href });
const persist = await mkdtemp(path.join(os.tmpdir(), "mnemosyne-pg-"));
let mf;
let releaseEmbedding;
let embeddingGate;
let embeddings = 0;
let inferenceDelay = 0;
let activeInference = 0;
let peakInference = 0;
let loadInferenceCalls = 0;
const embeddingSizes = [];
const vectors = Array(384).fill(0.1);
const bundle = await build({
  stdin: {
    resolveDir: path.resolve("src"),
    contents: `
import app, { TranscriptProcessor, AdmissionController } from '../dist/server/entry.mjs';
import { withEnv } from 'cloudflare:workers';
export class TestAdmissionController extends AdmissionController {
  async snapshot(resource) { return await this.ctx.storage.get(resource); }
  async expire(resource) {
    await this.ctx.storage.transaction(async tx => {
      const state = await tx.get(resource);
      await tx.put(resource, { ...state, leases: state.leases.map(lease => ({ ...lease, expiresAt: 0 })), starts: [] });
    });
  }
}
const testEnv = bindings => ({ ...bindings, AI: { run: async (model, input) => {
  const response = await bindings.CONTROL.fetch('https://ai/', { method:'POST', body:JSON.stringify({model,input}) });
  if (!response.ok) throw Object.assign(new Error('test provider failure'), { status: response.status });
  return response.json();
} } });
export class TestTranscriptProcessor extends TranscriptProcessor {
  constructor(ctx, env) { super(ctx, testEnv(env)); }
  async accelerateRetry() {
    const id = await this.ctx.storage.get('latest-batch');
    const row = await this.ctx.storage.get('batch/'+id);
    if (row?.state === 'pending') await this.ctx.storage.put('batch/'+id, { ...row, next_attempt_at: 0 });
    const deletion = await this.ctx.storage.get('deletion');
    if (deletion) await this.ctx.storage.put('deletion', { ...deletion, next_attempt_at: 0 });
    await this.ctx.storage.setAlarm(Date.now()+1);
  }
}
export default { fetch: (request, bindings, ctx) => {
  const env = testEnv(bindings);
  if (new URL(request.url).pathname.startsWith('/search')) {
    env.TRANSCRIPT_JOBS = { getByName() { throw new Error('Search contacted a transcript actor'); } };
  }
  if(request.headers.has('X-Lose-Completion')) {
    let calls = 0;
    env.TRANSCRIPT_JOBS = { getByName: id => ({
      deletion: value => bindings.TRANSCRIPT_JOBS.getByName(id).deletion(value),
      watch: event => { if (++calls === 2) throw new Error('lost notification'); return bindings.TRANSCRIPT_JOBS.getByName(id).watch(event); }
    }) };
  }
  return withEnv(env, () => app.fetch(request, env, ctx));
}};`,
  },
  bundle: true,
  format: "esm",
  platform: "node",
  external: ["node:*", "cloudflare:*"],
  write: false,
});
const options = convertV4MiniflareOptions({
  modules: true,
  script: bundle.outputFiles[0].text,
  compatibilityDate: "2026-12-09",
  compatibilityFlags: ["nodejs_compat"],
  durableObjects: {
    TRANSCRIPT_JOBS: { className: "TestTranscriptProcessor", useSQLite: true },
    ADMISSION: { className: "TestAdmissionController", useSQLite: true },
  },
  resourcePersistencePath: persist,
  r2Buckets: ["DOCUMENTS"],
  hyperdrives: { SEARCH_DB: testUrl.href },
  bindings: {
    API_TOKEN: "postgres-test-token",
    DATABASE_CONCURRENCY: "16",
    EMBEDDING_CONCURRENCY: "2",
    EMBEDDING_REQUESTS_PER_MINUTE: "2400",
  },
  serviceBindings: {
    CONTROL: async (request) => {
      const { model, input } = await request.json();
      if (model.includes("granite"))
        return Response.json({
          choices: [
            {
              finish_reason: "stop",
              message: {
                role: "assistant",
                content: JSON.stringify({
                  answer: "Daily backups at 03:00 UTC. [1]",
                  citations: [1],
                }),
              },
            },
          ],
        });
      embeddings++;
      embeddingSizes.push(input.text.length);
      activeInference++;
      peakInference = Math.max(peakInference, activeInference);
      if (inferenceDelay) loadInferenceCalls++;
      try {
        if (embeddingGate) await embeddingGate;
        if (inferenceDelay) await new Promise((resolve) => setTimeout(resolve, inferenceDelay));
        return Response.json({ data: input.text.map(() => vectors) });
      } finally {
        activeInference--;
      }
    },
  },
});
const headers = { Authorization: "Bearer postgres-test-token", "Content-Type": "application/json" };
const call = (route, init = {}) =>
  mf.dispatchFetch("https://example.com" + route, { headers, ...init });
const json = async (response) => {
  assert.equal(
    response.status,
    200,
    `Expected 200, got ${response.status}: ${await response.clone().text()}`,
  );
  return response.json();
};
const eventually = async (label, check) => {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    const result = await check();
    if (result) return result;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Timed out: ${label}`);
};
const upload = async (text, loseCompletion = false) => {
  const response = await call("/uploads", {
    method: "POST",
    body: JSON.stringify({
      source: "postgres-test",
      sizeBytes: Buffer.byteLength(text),
      sha256: createHash("sha256").update(text).digest("hex"),
    }),
  });
  assert.equal(response.status, 201);
  const body = await response.json();
  if (!body.alreadyUploaded) {
    const stored = await call(body.uploadPath, {
      method: "PUT",
      headers: {
        ...headers,
        "Content-Type": "text/plain",
        ...(loseCompletion ? { "X-Lose-Completion": "yes" } : {}),
      },
      body: text,
    });
    assert.equal(stored.status, 201, await stored.clone().text());
  }
  return body;
};
const waitIndexed = (id) =>
  eventually("indexed", async () => {
    const value = await json(await call("/uploads/" + id));
    return value.status === "submitted" && value.indexingBatch?.status === "complete" && value;
  });
const search = (query, mode, endpoint = "/search") =>
  call(endpoint, { method: "POST", body: JSON.stringify({ query, mode }) }).then(json);
try {
  await admin.connect();
  await admin.query(`CREATE DATABASE ${database}`);
  for (let i = 0; i < 2; i++)
    execFileSync(process.execPath, ["scripts/postgres.mjs", "migrate"], {
      env: { ...process.env, DATABASE_URL: testUrl.href },
      stdio: "pipe",
    });
  await sql.connect();
  assert.equal(
    (await sql.query("SELECT extname FROM pg_extension WHERE extname IN ('vector','tin')"))
      .rowCount,
    2,
  );
  await postgresInvariants(testUrl.href, sql);
  mf = new Miniflare(options);
  const home = await mf.dispatchFetch("https://example.com/");
  assert.equal(home.status, 200);
  const html = await home.text();
  assert.match(html, /id="upload-form"/);
  assert.match(html, /id="search-form"/);
  assert.ok(!html.includes("postgres-test-token"));
  const spec = await json(await mf.dispatchFetch("https://example.com/openapi.json"));
  assert.equal(spec.openapi, "3.1.0");
  assert.deepEqual(spec.security, [{ bearerAuth: [] }]);
  assert.ok(spec.paths["/uploads/{transcriptId}/content"].put);
  assert.ok(spec.paths["/indexing/health"].get);
  assert.match(
    await (await mf.dispatchFetch("https://example.com/docs")).text(),
    /SwaggerUIBundle/,
  );
  for (const route of [
    "/uploads",
    "/search",
    "/search/answer",
    "/indexing/batches/failed",
    "/indexes/keyword/backfill",
  ])
    assert.equal((await mf.dispatchFetch("https://example.com" + route)).status, 401);
  assert.equal((await call("/search")).status, 405);
  assert.equal(
    (await call("/search", { method: "POST", body: JSON.stringify({ query: 123 }) })).status,
    400,
  );
  console.log(
    "PASS: public app, OpenAPI/Swagger, bearer authentication, routing and input parsing",
  );
  // Concurrent RPCs must atomically share the cap, including duplicate IDs.
  for (const [resource, limit] of [
    ["database", 16],
    ["embedding", 2],
  ]) {
    const burst = (await mf.getDurableObjectNamespace("ADMISSION")).getByName(`burst-${resource}`);
    const requests = Array.from({ length: 48 }, () => ({ resource, id: randomUUID() }));
    const results = await Promise.all(
      requests
        .flatMap((request) => [request, request])
        .map(async (request) => ({
          request,
          decision: JSON.parse(JSON.stringify(await burst.acquire(request))),
        })),
    );
    const granted = new Map(
      results.filter((r) => r.decision.status === "granted").map((r) => [r.request.id, r]),
    );
    assert.equal(granted.size, limit);
    assert.equal((await burst.snapshot(resource)).leases.length, limit);
    if (resource === "embedding")
      assert.equal((await burst.snapshot(resource)).starts.length, limit);
    const old = [...granted.values()][0];
    await burst.expire(resource);
    const fresh = JSON.parse(JSON.stringify(await burst.acquire(old.request)));
    assert.equal(fresh.status, "granted");
    await burst.release({
      ...old.request,
      expiresAt: old.decision.expiresAt,
      token: old.decision.token,
    });
    assert.equal(
      (await burst.snapshot(resource)).leases.length,
      1,
      "Stale release must not free a reacquired lease",
    );
    await burst.release({ ...old.request, expiresAt: fresh.expiresAt, token: fresh.token });
  }
  console.log(
    "PASS: concurrent duplicate permit bursts and stale release after expiry/reacquisition",
  );
  // Real shared controller: duplicate acquisition, durable restart, and safe release.
  let permits = (await mf.getDurableObjectNamespace("ADMISSION")).getByName("shared-v1");
  const permitA = { resource: "embedding", id: randomUUID() };
  const permitB = { resource: "embedding", id: randomUUID() };
  const grantedA = JSON.parse(JSON.stringify(await permits.acquire(permitA)));
  assert.equal(grantedA.status, "granted");
  assert.equal((await permits.acquire(permitA)).status, "granted");
  const grantedB = JSON.parse(JSON.stringify(await permits.acquire(permitB)));
  assert.equal(grantedB.status, "granted");
  assert.equal(
    (await permits.acquire({ resource: "embedding", id: randomUUID() })).status,
    "waiting",
  );
  await mf.dispose();
  mf = new Miniflare(options);
  permits = (await mf.getDurableObjectNamespace("ADMISSION")).getByName("shared-v1");
  assert.equal(
    (await permits.acquire({ resource: "embedding", id: randomUUID() })).status,
    "waiting",
  );
  await permits.release({ ...permitA, expiresAt: grantedA.expiresAt - 1, token: grantedA.token });
  assert.equal(
    (await permits.acquire({ resource: "embedding", id: randomUUID() })).status,
    "waiting",
  );
  const beforeWaiting = embeddings;
  const waiting = await upload(
    "User: capacityneedle\nAgent: Wait durably without spending retry attempts.",
  );
  await eventually("capacity wait", async () => {
    const status = await json(await call("/uploads/" + waiting.transcriptId));
    return (
      status.indexingBatch?.error === "Admission.capacity" && status.indexingBatch.attempts === 0
    );
  });
  assert.equal(embeddings, beforeWaiting);
  const busy = await call("/search", {
    method: "POST",
    body: JSON.stringify({ query: "uncached capacity query", mode: "semantic" }),
  });
  assert.equal(busy.status, 503);
  assert.ok(Number(busy.headers.get("Retry-After")) >= 1);
  await permits.release({ ...permitA, expiresAt: grantedA.expiresAt, token: grantedA.token });
  await permits.release({ ...permitA, expiresAt: grantedA.expiresAt, token: grantedA.token });
  await permits.release({ ...permitB, expiresAt: grantedB.expiresAt, token: grantedB.token });
  await (
    await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS")
  )
    .getByName(waiting.transcriptId)
    .accelerateRetry();
  await waitIndexed(waiting.transcriptId);
  console.log(
    "PASS: shared admission survives restart, duplicate acquire/release, HTTP backpressure and durable capacity waits",
  );
  // A persisted deletion intent must wait durably even when its initial SQL
  // fence cannot obtain a permit. A Worker restart must not lose the intent.
  const heldDatabase = await Promise.all(
    Array.from({ length: 16 }, async () => {
      const request = { resource: "database", id: randomUUID() };
      const decision = JSON.parse(JSON.stringify(await permits.acquire(request)));
      assert.equal(decision.status, "granted");
      return { ...request, expiresAt: decision.expiresAt, token: decision.token };
    }),
  );
  // Search uses the Hyperdrive pool even while background writers are saturated.
  const available = await search("capacityneedle", "keyword");
  assert.equal(available.retrieval.degraded, false);
  assert.equal(available.results[0].reference.transcriptId, waiting.transcriptId);
  const busyLifecycle = await call("/uploads/" + waiting.transcriptId + "/deletion");
  assert.equal(busyLifecycle.status, 503);
  assert.ok(Number(busyLifecycle.headers.get("Retry-After")) >= 1);
  let deletingForCapacity = (await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS")).getByName(
    waiting.transcriptId,
  );
  await deletingForCapacity.watch({ kind: "watch", transcriptId: waiting.transcriptId });
  const earlyWait = await eventually("capacity before batch claim", async () => {
    const action = (await deletingForCapacity.status(waiting.transcriptId)).actions.find(
      (a) => a.kind === "indexing",
    );
    return action && ["waiting", "retrying"].includes(action.state.status) && action;
  });
  assert.equal(earlyWait.state.status, "waiting");
  assert.equal(earlyWait.state.reason, "capacity");
  assert.equal(earlyWait.metrics.retries, 0);
  await deletingForCapacity.watch({ kind: "delete", transcriptId: waiting.transcriptId });
  const capacityAction = await eventually("deletion fence admission", async () => {
    const action = (await deletingForCapacity.status(waiting.transcriptId)).actions.find(
      (a) => a.kind === "deletion",
    );
    return action && ["waiting", "retrying"].includes(action.state.status) && action;
  });
  assert.equal(capacityAction.state.status, "waiting");
  assert.equal(capacityAction.state.reason, "capacity");
  assert.equal(capacityAction.metrics.retries, 0);
  assert.equal((await deletingForCapacity.deletion(waiting.transcriptId)).attempts, 0);
  await mf.dispose();
  mf = new Miniflare(options);
  permits = (await mf.getDurableObjectNamespace("ADMISSION")).getByName("shared-v1");
  for (const permit of heldDatabase) await permits.release(permit);
  deletingForCapacity = (await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS")).getByName(
    waiting.transcriptId,
  );
  // Natural alarm timing, no accelerateRetry: capacity must not incur failure backoff.
  await eventually(
    "deletion resumes after database capacity returns",
    async () => (await deletingForCapacity.deletion(waiting.transcriptId)).phase === "complete",
  );
  assert.equal((await search("capacityneedle", "keyword")).results.length, 0);
  assert.ok(await (await mf.getR2Bucket("DOCUMENTS")).get(waiting.objectKey));
  console.log(
    "PASS: exhausted database pool, deletion fence capacity wait and restart recovery without retry-budget loss",
  );
  const original =
    "User: café São Paulo backups\nAgent: Daily backups at 03:00 UTC, retained for fourteen days. 🌱";
  embeddingGate = new Promise((resolve) => {
    releaseEmbedding = resolve;
  });
  const first = await upload(original, true);
  await eventually(
    "staged passage",
    async () =>
      (await sql.query("SELECT 1 FROM mnemosyne.passages WHERE embedding IS NULL")).rowCount,
  );
  assert.equal((await search("backups", "keyword")).results.length, 0);
  releaseEmbedding();
  embeddingGate = undefined;
  await waitIndexed(first.transcriptId);
  const snapshotRows = (
    await sql.query(
      `SELECT o.*, p.document FROM mnemosyne.passage_owners o
    JOIN mnemosyne.passages p USING(id) WHERE o.transcript_id=$1`,
      [first.transcriptId],
    )
  ).rows;
  const count = (await sql.query("SELECT count(*)::int AS count FROM mnemosyne.passages")).rows[0]
    .count;
  assert.equal((await upload(original)).alreadyUploaded, true);
  assert.equal(
    (await sql.query("SELECT count(*)::int AS count FROM mnemosyne.passages")).rows[0].count,
    count,
  );
  for (const mode of ["semantic", "keyword", "hybrid"]) {
    const result = await search("café backups", mode);
    assert.equal(result.retrieval.degraded, false);
    const match = result.results.find((item) => item.reference.transcriptId === first.transcriptId);
    assert.ok(match);
    const ref = match.reference;
    assert.equal(Buffer.from(original).subarray(ref.startByte, ref.endByte).toString(), match.text);
  }
  const answer = await search("backups", "hybrid", "/search/answer");
  assert.ok(answer.answer.includes("03:00"));
  const full = await call("/search/transcript", {
    method: "POST",
    body: JSON.stringify({ query: "backups", mode: "keyword" }),
  });
  assert.equal(await full.text(), original);
  assert.equal((await search('" OR * NOT ( café ) --', "keyword")).retrieval.degraded, false);
  console.log(
    "PASS: migrations replay, staged visibility, lost upload notification, idempotent upload, semantic/BM25/hybrid search, citations and originals",
  );

  assert.ok((await sql.query("SELECT 1 FROM mnemosyne.search_cache")).rowCount > 0);
  await sql.query("UPDATE mnemosyne.search_cache SET expires_at=0");
  assert.equal(
    (await search("backups", "keyword")).results[0].reference.transcriptId,
    first.transcriptId,
  );

  await sql.query("UPDATE mnemosyne.search_cache SET value='{}'::jsonb");
  assert.equal((await search("backups", "keyword")).retrieval.degraded, false);
  await sql.query("DELETE FROM mnemosyne.search_cache");
  await sql.query(
    `INSERT INTO mnemosyne.search_cache(key,value,expires_at,slot,transcript_ids) SELECT 'capacity-'||i,'{}'::jsonb,0,i,ARRAY[]::text[] FROM generate_series(0,999) i`,
  );
  await search("backups", "keyword");
  assert.equal(
    (await sql.query("SELECT count(*)::int AS n FROM mnemosyne.search_cache")).rows[0].n,
    1000,
  );
  await sql.query("DELETE FROM mnemosyne.search_cache");
  await sql.query(`CREATE FUNCTION mnemosyne.fail_cache() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test cache failure' USING ERRCODE='58000'; END $$;
    CREATE TRIGGER test_fail_cache BEFORE INSERT ON mnemosyne.search_cache FOR EACH ROW EXECUTE FUNCTION mnemosyne.fail_cache()`);
  assert.equal((await search("backups", "keyword")).retrieval.degraded, false);
  await sql.query("DROP TRIGGER test_fail_cache ON mnemosyne.search_cache");
  console.log(
    "PASS: Postgres cache expiry, malformed-entry fallback, capacity and write-failure fallback",
  );

  const concurrent = await Promise.all([
    upload(
      "User: parallelalpha\nAgent: " +
        "Incident analysis of service saturation and request queues. ".repeat(200),
    ),
    upload(
      "User: parallelbeta\nAgent: " +
        "Incident review of database locks and failed background tasks. ".repeat(200),
    ),
  ]);
  const jobs = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  await Promise.all(
    concurrent.map(async (job) => {
      await jobs
        .getByName(job.transcriptId)
        .watch({ kind: "watch", transcriptId: job.transcriptId });
      const status = await waitIndexed(job.transcriptId);
      assert.ok(status.indexedPassages > 4);
    }),
  );
  assert.equal(
    (await search("parallelalpha", "keyword")).results[0].reference.transcriptId,
    concurrent[0].transcriptId,
  );
  assert.equal(
    (await search("parallelbeta", "keyword")).results[0].reference.transcriptId,
    concurrent[1].transcriptId,
  );
  console.log("PASS: concurrent multi-batch transcripts and duplicate watch events");

  assert.ok(
    embeddingSizes.some((size) => size > 1),
    "Expected a multi-text inference request",
  );
  assert.equal(
    (await sql.query("SELECT to_regclass('mnemosyne.search_generation') AS relation")).rows[0]
      .relation,
    null,
  );

  // Real DB statement failure: the DO must preserve the prepared payload for retry.
  await sql.query(`CREATE FUNCTION mnemosyne.fail_publish() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test transient failure' USING ERRCODE='58000'; END $$;
    CREATE TRIGGER test_fail_publish BEFORE UPDATE OF embedding ON mnemosyne.passages FOR EACH ROW EXECUTE FUNCTION mnemosyne.fail_publish()`);
  const retry = await upload(
    "User: retryneedle café\nAgent: bounded database retries preserve embeddings.",
  );
  const pending = await eventually("retry state", async () => {
    const s = await json(await call("/uploads/" + retry.transcriptId));
    return s.indexingBatch?.error === "Postgres.publishPassages" && s;
  });
  assert.equal(pending.indexingBatch.prepared, true);
  const embedCount = embeddings;
  await sql.query("DROP TRIGGER test_fail_publish ON mnemosyne.passages");
  await mf.dispose();
  mf = new Miniflare(options);
  const namespace = await mf.getDurableObjectNamespace("TRANSCRIPT_JOBS");
  await namespace.getByName(retry.transcriptId).accelerateRetry();
  await waitIndexed(retry.transcriptId);
  assert.equal(embeddings, embedCount);
  console.log(
    "PASS: DB failure, durable restart and prepared-batch replay without repeat inference",
  );

  // Deletion during an in-flight embedding cannot publish after the fence.
  embeddingGate = new Promise((resolve) => {
    releaseEmbedding = resolve;
  });
  const doomed = await upload(
    "User: doomedneedle\nAgent: this transcript must never become searchable.",
  );
  await eventually(
    "doomed staged",
    async () =>
      (
        await sql.query(
          "SELECT 1 FROM mnemosyne.passages p JOIN mnemosyne.passage_owners o USING(id) WHERE o.transcript_id=$1",
          [doomed.transcriptId],
        )
      ).rowCount,
  );
  const deleting = await call("/uploads/" + doomed.transcriptId, { method: "DELETE" });
  assert.equal(deleting.status, 202);
  releaseEmbedding();
  embeddingGate = undefined;
  await eventually(
    "deleted during embedding",
    async () =>
      (await json(await call("/uploads/" + doomed.transcriptId + "/deletion"))).status ===
      "complete",
  );
  assert.equal((await search("doomedneedle", "keyword")).results.length, 0);

  // Fill independent caches; deletion must only evict affected entries.
  await search("parallelalpha", "keyword");
  await search("backups", "keyword");
  const unrelated = (
    await sql.query(
      "SELECT key FROM mnemosyne.search_cache WHERE transcript_ids @> ARRAY[$1]::text[]",
      [concurrent[0].transcriptId],
    )
  ).rows.map((row) => row.key);
  assert.ok(unrelated.length > 0);
  await search("backups", "keyword");
  const owners = (
    await sql.query("SELECT * FROM mnemosyne.passage_owners WHERE transcript_id=$1", [
      first.transcriptId,
    ])
  ).rows;
  await sql.query(
    `CREATE TRIGGER test_fail_delete BEFORE DELETE ON mnemosyne.passages FOR EACH ROW EXECUTE FUNCTION mnemosyne.fail_publish()`,
  );
  // A failed SQL fence must leave a durable intent without acknowledging deletion.
  await sql.query(
    "CREATE TRIGGER test_fail_fence BEFORE INSERT ON mnemosyne.search_tombstones FOR EACH ROW EXECUTE FUNCTION mnemosyne.fail_publish()",
  );
  const remove = () => call("/uploads/" + first.transcriptId, { method: "DELETE" });
  assert.equal((await remove()).status, 502);
  assert.ok(await namespace.getByName(first.transcriptId).deletion(first.transcriptId));
  await sql.query("DROP TRIGGER test_fail_fence ON mnemosyne.search_tombstones");
  assert.equal((await remove()).status, 202);
  assert.equal(
    (
      await sql.query("SELECT 1 FROM mnemosyne.search_tombstones WHERE transcript_id=$1", [
        first.transcriptId,
      ])
    ).rowCount,
    1,
  );
  assert.equal((await search("backups", "keyword")).results.length, 0);
  await namespace.getByName(first.transcriptId).accelerateRetry();
  await eventually(
    "deletion retry",
    async () =>
      (await json(await call("/uploads/" + first.transcriptId + "/deletion"))).error ===
      "Postgres.deletePassages",
  );
  assert.equal((await search("backups", "keyword")).results.length, 0);
  await sql.query("DROP TRIGGER test_fail_delete ON mnemosyne.passages");
  await namespace.getByName(first.transcriptId).accelerateRetry();
  await eventually(
    "deleted",
    async () =>
      (await json(await call("/uploads/" + first.transcriptId + "/deletion"))).status ===
      "complete",
  );
  assert.equal((await call("/uploads/" + first.transcriptId, { method: "DELETE" })).status, 200);
  assert.equal(
    (
      await sql.query("SELECT 1 FROM mnemosyne.passages WHERE id=ANY($1::text[])", [
        owners.map((o) => o.id),
      ])
    ).rowCount,
    0,
  );
  assert.equal((await search("backups", "keyword")).results.length, 0);
  assert.equal(
    (
      await sql.query("SELECT key FROM mnemosyne.search_cache WHERE key=ANY($1::text[])", [
        unrelated,
      ])
    ).rowCount,
    unrelated.length,
  );
  const bucket = await mf.getR2Bucket("DOCUMENTS");
  assert.equal(await (await bucket.get(first.objectKey)).text(), original);
  for (const owner of owners)
    assert.deepEqual(await (await bucket.get(owner.embedding_key)).json(), { deleted: true });
  const again = await call("/uploads", {
    method: "POST",
    body: JSON.stringify({
      source: "again",
      sizeBytes: Buffer.byteLength(original),
      sha256: first.transcriptId,
    }),
  });
  assert.equal(again.status, 409);
  console.log(
    "PASS: deletion during embedding, idempotent cleanup, cache eviction, permanent tombstones and retained R2 originals",
  );

  const retryRow = (
    await sql.query(
      `SELECT o.*, p.document FROM mnemosyne.passage_owners o
    JOIN mnemosyne.passages p USING(id) WHERE o.transcript_id=$1`,
      [retry.transcriptId],
    )
  ).rows[0];
  const exported = [...snapshotRows, retryRow];
  const snapshot = path.join(persist, "snapshot.ndjson");
  const records = [
    ...exported.map((row) => ({
      kind: "owner",
      id: row.id,
      transcriptId: row.transcript_id,
      embeddingKey: row.embedding_key,
    })),
    // Put the fence last to prove the importer applies all fences before passages.
    ...exported.map((row) => ({ kind: "passage", document: row.document, values: vectors })),
    { kind: "tombstone", transcriptId: first.transcriptId },
  ];
  await writeFile(snapshot, records.map((record) => JSON.stringify(record)).join("\n"));
  const backfill = () =>
    execFileSync(process.execPath, ["scripts/postgres-backfill.mjs", snapshot], {
      env: { ...process.env, DATABASE_URL: testUrl.href },
      stdio: "pipe",
    });
  // Make the live passage absent, then exercise an interrupted import and resume.
  await sql.query("DELETE FROM mnemosyne.passages WHERE id=$1", [retryRow.id]);
  await sql.query(
    "CREATE TRIGGER test_fail_import BEFORE UPDATE OF embedding ON mnemosyne.passages FOR EACH ROW EXECUTE FUNCTION mnemosyne.fail_publish()",
  );
  assert.throws(backfill);
  await sql.query("DROP TRIGGER test_fail_import ON mnemosyne.passages");
  backfill();
  // Simulate lost progress acknowledgement after SQL commit, then replay twice.
  await sql.query("UPDATE mnemosyne.imports SET line=0");
  backfill();
  backfill();
  assert.equal(
    (
      await sql.query("SELECT 1 FROM mnemosyne.passages WHERE id=$1 AND embedding IS NOT NULL", [
        retryRow.id,
      ])
    ).rowCount,
    1,
  );
  assert.equal(
    (
      await sql.query("SELECT 1 FROM mnemosyne.passages WHERE id=ANY($1::text[])", [
        snapshotRows.map((row) => row.id),
      ])
    ).rowCount,
    0,
  );
  assert.equal(
    (await search("retryneedle", "keyword")).results[0].reference.transcriptId,
    retry.transcriptId,
  );
  console.log(
    "PASS: interrupted backfill, cursor resume, replay after lost acknowledgement and deletion fences applied before imports",
  );
  if (process.argv.includes("--load"))
    await boundedLoad({
      call,
      mf,
      sql,
      setInferenceDelay: (value) => {
        inferenceDelay = value;
        if (value) {
          peakInference = 0;
          loadInferenceCalls = 0;
        }
      },
      inferenceStats: () => ({
        peak: peakInference,
        calls: loadInferenceCalls,
        simulatedLatencyMs: 150,
      }),
    });
} finally {
  releaseEmbedding?.();
  await mf?.dispose();
  await sql.end();
  await admin.query(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`).catch(() => undefined);
  await admin.end();
  await rm(persist, { recursive: true, force: true });
}
