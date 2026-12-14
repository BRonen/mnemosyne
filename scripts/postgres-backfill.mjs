import { createReadStream } from "node:fs";
import { mkdir, rm } from "node:fs/promises";
import { createHash, randomUUID } from "node:crypto";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import path from "node:path";
import { Client } from "pg";
import { Effect, Schema } from "effect";
import { build } from "esbuild";

const url = process.env.DATABASE_URL;
const file = process.argv[2];
if (!url || !file)
  throw new Error("Usage: DATABASE_URL=... npm run db:backfill -- snapshot.ndjson");
await mkdir(".wrangler/tools", { recursive: true });
const compiled = path.resolve(`.wrangler/tools/postgres-import-${randomUUID()}.mjs`);
const client = new Client({ connectionString: url, connectionTimeoutMillis: 5000 });
try {
  await build({
    entryPoints: ["src/server/query-engine/postgres.ts"],
    outfile: compiled,
    bundle: true,
    platform: "node",
    format: "esm",
    packages: "external",
  });
  const { PostgresImportRecord, importPostgresRecord } = await import(pathToFileURL(compiled).href);
  const parse = Schema.decodeUnknownSync(PostgresImportRecord);
  // Content identity prevents accidentally resuming a different export at an old cursor.
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(file)) hash.update(chunk);
  const snapshot = hash.digest("hex");
  await client.connect();
  await client.query(
    "CREATE TABLE IF NOT EXISTS mnemosyne.imports (snapshot text PRIMARY KEY, line bigint NOT NULL DEFAULT 0)",
  );
  await client.query("INSERT INTO mnemosyne.imports(snapshot) VALUES ($1) ON CONFLICT DO NOTHING", [
    snapshot,
  ]);
  const resume = Number(
    (await client.query("SELECT line FROM mnemosyne.imports WHERE snapshot=$1", [snapshot])).rows[0]
      .line,
  );
  // Validate the entire export before importing anything. Limit individual records.
  const records = async function* () {
    let line = 0;
    for await (const text of createInterface({
      input: createReadStream(file),
      crlfDelay: Infinity,
    })) {
      line++;
      if (Buffer.byteLength(text) > 128 * 1024) throw new Error("Import record exceeds 128 KiB");
      if (text.trim()) yield { line, record: parse(JSON.parse(text)) };
    }
  };
  for await (const entry of records()) void entry;
  for await (const { record } of records())
    if (record.kind !== "passage") await Effect.runPromise(importPostgresRecord(url, record));
  let imported = 0;
  for await (const { line, record } of records()) {
    if (line <= resume) continue;
    if (record.kind === "passage") {
      await Effect.runPromise(importPostgresRecord(url, record));
      imported++;
    }
    // After commit: a lost acknowledgement replays deterministic writes safely.
    await client.query("UPDATE mnemosyne.imports SET line=GREATEST(line,$2) WHERE snapshot=$1", [
      snapshot,
      line,
    ]);
  }
  console.log(`Backfill complete: ${imported} passage records processed`);
} catch (error) {
  console.error("Backfill failed:", error.operation ?? error.code ?? error.name);
  process.exitCode = 1;
} finally {
  await client.end();
  await rm(compiled, { force: true });
}
