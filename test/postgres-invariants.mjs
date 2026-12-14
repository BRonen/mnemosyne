import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, rm } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import path from "node:path";
import { Client } from "pg";
import { Effect } from "effect";
import { build } from "esbuild";

// Exercise the actual adapters against PostgreSQL. Faults and clock control live
// only in this harness; no test switches are added to application code.
export const postgresInvariants = async (url, sql) => {
  await mkdir(".wrangler/tools", { recursive: true });
  const compiled = path.resolve(`.wrangler/tools/invariants-${randomUUID()}.mjs`);
  await build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
      export { postgresLayer, postgresFence } from './src/server/query-engine/postgres';
      export { Documents, Vectors, KeywordIndex } from './src/server/query-engine/services';
      export { SearchCache } from './src/server/query-engine/search';
      export { EMBEDDING_MODEL } from './src/server/query-engine/model';`,
    },
    outfile: compiled,
    bundle: true,
    platform: "node",
    format: "esm",
    packages: "external",
  });
  const {
    postgresLayer,
    postgresFence,
    Documents,
    Vectors,
    KeywordIndex,
    SearchCache,
    EMBEDDING_MODEL,
  } = await import(pathToFileURL(compiled).href);
  const layer = postgresLayer(url, "invariant-tests");
  const run = (effect) => Effect.runPromise(effect.pipe(Effect.provide(layer)));
  const transcriptId = randomUUID();
  const passages = Array.from({ length: 4 }, (_, i) => ({
    document: {
      id: `${transcriptId}-${i}`,
      model: EMBEDDING_MODEL,
      text: `atomicneedle passage ${i}`,
      source: "invariants",
      chunkIndex: i,
      reference: {
        transcriptId,
        objectKey: "test-only",
        etag: "test",
        startByte: i * 20,
        endByte: (i + 1) * 20,
      },
    },
    embeddingKey: `test-embedding-${transcriptId}-${i}`,
  }));
  const ids = passages.map(({ document }) => document.id);
  const vectors = ids.map((id, i) => ({ id, values: Array(384).fill((i + 1) / 10) }));
  const pending = [];
  const originalQuery = Client.prototype.query;
  const originalNow = Date.now;
  const guard = new Client({ connectionString: url });
  const cached = {
    candidates: [{ id: ids[0], score: 1, scoreType: "cosine" }],
    retrieval: {
      requestedMode: "semantic",
      usedModes: ["semantic"],
      failedModes: [],
      degraded: false,
    },
  };
  const lookup = (query) =>
    run(SearchCache.use((cache) => cache.lookup({ query, mode: "semantic" })));
  const put = (key, value = cached) => run(SearchCache.use((cache) => cache.put(key, value)));
  const waitFor = async (check) => {
    const deadline = performance.now() + 1500;
    while (performance.now() < deadline) {
      if (await check()) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("Expected PostgreSQL lock waiter");
  };
  try {
    await guard.connect();
    // A sequence is nontransactional: its value proves an earlier row executed
    // before the injected second-row failure rolled back the whole transaction.
    await sql.query(`CREATE SEQUENCE mnemosyne.test_row_count;
      CREATE FUNCTION mnemosyne.test_second_row() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN IF nextval('mnemosyne.test_row_count') = 2 THEN RAISE EXCEPTION 'second row failure' USING ERRCODE='58000'; END IF; RETURN NEW; END $$;
      CREATE TRIGGER test_second_row BEFORE INSERT ON mnemosyne.passages FOR EACH ROW EXECUTE FUNCTION mnemosyne.test_second_row()`);
    await assert.rejects(run(Documents.use((d) => d.stageMany(passages))));
    assert.equal(
      (await sql.query("SELECT last_value FROM mnemosyne.test_row_count")).rows[0].last_value,
      "2",
    );
    assert.equal(
      (await sql.query("SELECT 1 FROM mnemosyne.passage_owners WHERE id=ANY($1)", [ids])).rowCount,
      0,
    );
    assert.equal(
      (await sql.query("SELECT 1 FROM mnemosyne.passages WHERE id=ANY($1)", [ids])).rowCount,
      0,
    );
    await sql.query("DROP TRIGGER test_second_row ON mnemosyne.passages");
    await run(Documents.use((d) => d.stageMany(passages)));
    await sql.query(`ALTER SEQUENCE mnemosyne.test_row_count RESTART WITH 1;
      CREATE TRIGGER test_second_row BEFORE UPDATE OF embedding ON mnemosyne.passages FOR EACH ROW EXECUTE FUNCTION mnemosyne.test_second_row()`);
    await assert.rejects(run(Vectors.use((v) => v.upsert(vectors))));
    assert.equal(
      (await sql.query("SELECT last_value FROM mnemosyne.test_row_count")).rows[0].last_value,
      "2",
    );
    assert.equal(
      (
        await sql.query(
          "SELECT 1 FROM mnemosyne.passages WHERE id=ANY($1) AND embedding IS NOT NULL",
          [ids],
        )
      ).rowCount,
      0,
    );
    assert.deepEqual(await run(KeywordIndex.use((k) => k.query("atomicneedle", 10))), []);
    await sql.query("DROP TRIGGER test_second_row ON mnemosyne.passages");

    // COMMIT really succeeds. Lose only its client acknowledgement, then replay.
    let lost = false;
    Client.prototype.query = async function (...args) {
      const result = await originalQuery.apply(this, args);
      if (args[0] === "COMMIT" && !lost) {
        lost = true;
        throw new Error("Lost COMMIT acknowledgement");
      }
      return result;
    };
    await assert.rejects(run(Vectors.use((v) => v.upsert(vectors))));
    Client.prototype.query = originalQuery;
    assert.equal(lost, true);
    assert.equal(
      (
        await sql.query(
          "SELECT 1 FROM mnemosyne.passages WHERE id=ANY($1) AND embedding IS NOT NULL",
          [ids],
        )
      ).rowCount,
      4,
    );
    const before = (
      await sql.query("SELECT id,xmin::text FROM mnemosyne.passages WHERE id=ANY($1) ORDER BY id", [
        ids,
      ])
    ).rows;
    await run(Documents.use((d) => d.stageMany(passages)));
    await run(Vectors.use((v) => v.upsert(vectors)));
    assert.deepEqual(
      (
        await sql.query(
          "SELECT id,xmin::text FROM mnemosyne.passages WHERE id=ANY($1) ORDER BY id",
          [ids],
        )
      ).rows,
      before,
    );
    assert.equal((await run(KeywordIndex.use((k) => k.query("atomicneedle", 10)))).length, 4);
    const ranked = await run(
      Documents.use((d) => d.getMany(["missing", ids[2], ids[0], ids[1]], 2)),
    );
    assert.deepEqual(
      ranked.map((d) => d.id),
      [ids[2], ids[0]],
    );
    console.log(
      "PASS: multi-row staging/publication rollback and committed-but-unacknowledged replay",
    );

    let now = Math.floor(originalNow() / 15000) * 15000 + 100;
    Date.now = () => now;
    const first = await lookup("window boundary");
    await put(first.key);
    now = Math.floor(now / 15000) * 15000 + 14999;
    assert.deepEqual((await lookup("window boundary")).value, cached);
    now++;
    assert.equal((await lookup("window boundary")).value, null);
    await sql.query("DELETE FROM mnemosyne.search_cache WHERE key=$1", [first.key]);
    await put(first.key);
    assert.equal(
      (await sql.query("SELECT 1 FROM mnemosyne.search_cache WHERE key=$1", [first.key])).rowCount,
      0,
      "Late query must not extend freshness",
    );
    // Find two real query hashes that map to one slot, then exercise lookup and
    // replacement. Wrong results must never be returned for the evicted key.
    const slots = new Map();
    let collision;
    for (let i = 0; i < 1001; i++) {
      const query = `collision ${i}`;
      const { key } = await lookup(query);
      const slot = parseInt(key.split(":")[1].slice(0, 8), 16) % 1000;
      if (slots.has(slot)) {
        collision = [slots.get(slot), { query, key }];
        break;
      }
      slots.set(slot, { query, key });
    }
    assert.ok(collision);
    await put(collision[0].key);
    await put(collision[1].key, {
      ...cached,
      candidates: [{ ...cached.candidates[0], id: ids[1] }],
    });
    assert.equal((await lookup(collision[0].query)).value, null);
    assert.equal((await lookup(collision[1].query)).value.candidates[0].id, ids[1]);
    Date.now = originalNow;
    console.log("PASS: exact freshness boundary, late write expiry and real cache-slot collisions");

    // Actual pg socket cancellation while waiting for a lock must roll back,
    // settle the operation and release its permit before the next caller runs.
    await guard.query("BEGIN");
    await guard.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [transcriptId]);
    const abortController = new AbortController();
    let permitReleased = false;
    const abortLayer = postgresLayer(
      {
        url,
        gate: async (_resource, work) => {
          try {
            return await work(abortController.signal);
          } finally {
            permitReleased = true;
          }
        },
      },
      "abort-test",
    );
    const blockedWrite = Effect.runPromise(
      Documents.use((d) => d.stageMany(passages)).pipe(Effect.provide(abortLayer)),
    );
    const rejected = assert.rejects(blockedWrite);
    pending.push(rejected);
    await waitFor(
      async () =>
        (await sql.query("SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted"))
          .rowCount > 0,
    );
    assert.equal(permitReleased, false);
    abortController.abort();
    await rejected;
    assert.equal(permitReleased, true);
    await guard.query("COMMIT");
    assert.equal(
      (await sql.query("SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted"))
        .rowCount,
      0,
    );
    console.log(
      "PASS: aborted real PostgreSQL operation settles and releases its permit without leaked locks",
    );

    // Explicit lock barriers exercise both orderings of cache-write vs fence.
    for (const fenceFirst of [false, true]) {
      await sql.query("DELETE FROM mnemosyne.search_tombstones WHERE transcript_id=$1", [
        transcriptId,
      ]);
      const { key } = await lookup(`race ${fenceFirst}`);
      await guard.query("BEGIN");
      await guard.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [transcriptId]);
      const waiting = (n) =>
        waitFor(
          async () =>
            (
              await sql.query(
                "SELECT count(*)::int n FROM pg_locks WHERE locktype='advisory' AND NOT granted",
              )
            ).rows[0].n >= n,
        );
      const fence = () => postgresFence(url)(transcriptId);
      const firstOperation = fenceFirst ? fence() : put(key);
      pending.push(firstOperation);
      await waiting(1);
      const secondOperation = fenceFirst ? put(key) : fence();
      pending.push(secondOperation);
      await waiting(2);
      await guard.query("COMMIT");
      await Promise.all([firstOperation, secondOperation]);
      assert.equal(
        (
          await sql.query(
            "SELECT 1 FROM mnemosyne.search_cache WHERE transcript_ids @> ARRAY[$1]::text[]",
            [transcriptId],
          )
        ).rowCount,
        0,
      );
      assert.deepEqual(await run(Documents.use((d) => d.getMany(ids))), []);
    }
    console.log(
      "PASS: cache writer before/after concurrent PostgreSQL deletion fence cannot restore results",
    );
  } finally {
    Date.now = originalNow;
    Client.prototype.query = originalQuery;
    await guard.query("ROLLBACK").catch(() => undefined);
    await guard.end();
    await Promise.allSettled(pending);
    await sql.query(
      "DROP TRIGGER IF EXISTS test_second_row ON mnemosyne.passages; DROP FUNCTION IF EXISTS mnemosyne.test_second_row(); DROP SEQUENCE IF EXISTS mnemosyne.test_row_count",
    );
    await sql.query("DELETE FROM mnemosyne.passages WHERE id=ANY($1)", [ids]);
    await sql.query("DELETE FROM mnemosyne.passage_owners WHERE id=ANY($1)", [ids]);
    await sql.query("DELETE FROM mnemosyne.search_tombstones WHERE transcript_id=$1", [
      transcriptId,
    ]);
    await rm(compiled, { force: true });
  }
};
