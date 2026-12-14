import { createHash } from "node:crypto";
import { readFile, readdir } from "node:fs/promises";
import { Client } from "pg";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to the intended local or migration database");
if (process.argv[2] !== "migrate") throw new Error("Usage: npm run db:migrate");
const client = new Client({ connectionString: url, connectionTimeoutMillis: 5000 });
try {
  await client.connect();
  await client.query("BEGIN");
  await client.query("SELECT pg_advisory_xact_lock(hashtextextended('mnemosyne-schema', 0))");
  await client.query("CREATE SCHEMA IF NOT EXISTS mnemosyne");
  await client.query(
    "CREATE TABLE IF NOT EXISTS mnemosyne.migrations (name text PRIMARY KEY, sha256 text NOT NULL)",
  );
  for (const name of (await readdir(new URL("../postgres/", import.meta.url)))
    .filter((name) => name.endsWith(".sql"))
    .sort()) {
    const sql = await readFile(new URL(`../postgres/${name}`, import.meta.url), "utf8");
    const digest = createHash("sha256").update(sql).digest("hex");
    const previous = await client.query("SELECT sha256 FROM mnemosyne.migrations WHERE name=$1", [
      name,
    ]);
    if (previous.rows.length) {
      if (previous.rows[0].sha256 !== digest) throw new Error(`Applied migration changed: ${name}`);
      continue;
    }
    await client.query(sql);
    await client.query("INSERT INTO mnemosyne.migrations VALUES ($1,$2)", [name, digest]);
    console.log(`Applied ${name}`);
  }
  await client.query("COMMIT");
  console.log("Postgres schema is up to date");
} catch (error) {
  await client.query("ROLLBACK").catch(() => undefined);
  // Do not log connection strings or provider query text.
  console.error("Migration failed:", error.code ?? error.name);
  process.exitCode = 1;
} finally {
  await client.end();
}
