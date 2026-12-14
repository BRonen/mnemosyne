import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import { existsSync } from "node:fs";

// Explicit opt-in: this creates a tiny synthetic transcript on the selected deployment.
if (existsSync(".dev.vars")) process.loadEnvFile(".dev.vars");
const base = process.env.SEARCH_URL;
const token = process.env.API_TOKEN;
assert.ok(base && token, "Set SEARCH_URL and API_TOKEN (or put API_TOKEN in .dev.vars)");
assert.equal(new URL(base).protocol, "https:", "Live smoke tests require HTTPS");
const headers = { Authorization: `Bearer ${token}`, "Content-Type": "application/json" };
const send = (path, body) =>
  fetch(new URL(path, base), {
    method: body === undefined ? "GET" : "POST",
    headers,
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(60_000),
  });
const json = async (path, body) => {
  const response = await send(path, body);
  assert.ok(
    response.ok,
    `${path} returned HTTP ${response.status}: ${await response.clone().text()}`,
  );
  return response.json();
};
const waitFor = async (label, check, timeoutMs) => {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const result = await check();
    if (result) return result;
    assert.ok(Date.now() < deadline, `${label} did not complete within ${timeoutMs / 1000}s`);
    console.log(`Waiting for ${label}...`);
    await new Promise((resolve) => setTimeout(resolve, 15_000));
  }
};

const unauthenticated = await fetch(new URL("/search", base), {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ query: "authentication check", mode: "keyword" }),
  signal: AbortSignal.timeout(20_000),
});
assert.equal(unauthenticated.status, 401);
await unauthenticated.arrayBuffer();
const marker = `searchsmoke${Date.now()}`;
const transcript = `User: For ${marker}, what backup schedule did we choose?\nAgent: Daily backups at 03:00 UTC, retained for fourteen days.\nUser: Verification phrase: café São Paulo 🌱.\nAgent: Confirmed: daily backups at 03:00 UTC, with fourteen days of retention.\n`;
const bytes = Buffer.from(transcript);
const upload = await json("/uploads", {
  source: `smoke-test/${marker}`,
  sha256: createHash("sha256").update(bytes).digest("hex"),
  sizeBytes: bytes.length,
});
console.log(`Synthetic transcript: ${upload.transcriptId}`);
const put = await fetch(new URL(upload.uploadPath, base), {
  method: "PUT",
  headers: { ...headers, "Content-Type": "text/plain; charset=utf-8" },
  body: bytes,
  signal: AbortSignal.timeout(20_000),
});
assert.equal(put.status, 201, await put.text());
const state = await waitFor(
  "indexing submission",
  async () => {
    const status = await json(`/uploads/${upload.transcriptId}`);
    assert.notEqual(status.status, "failed", status.error);
    return status.status === "submitted" && status.indexingBatch?.status === "complete"
      ? status
      : null;
  },
  180_000,
);
assert.ok(state.lastVectorMutationId, "Missing Postgres commit acknowledgement");
assert.equal(state.indexingBatch.status, "complete");
const batch = await json(`/indexing/batches/${state.indexingBatch.id}`);
assert.equal(batch.mutationId, state.lastVectorMutationId);
assert.equal(batch.status, "complete");
console.log(`Postgres acknowledged commit: ${state.lastVectorMutationId}`);

const ourPassage = (result) =>
  result.results.find((passage) => passage.reference?.transcriptId === upload.transcriptId);
const checkMatch = (result, mode) => {
  const passage = ourPassage(result);
  assert.ok(passage, `${mode} did not find the synthetic transcript`);
  assert.equal(result.retrieval.degraded, false);
  assert.equal(
    bytes.subarray(passage.reference.startByte, passage.reference.endByte).toString("utf8"),
    passage.text,
  );
  console.log(`${mode}: matching passage and exact UTF-8 byte range verified`);
};
checkMatch(await json("/search", { query: marker, mode: "keyword", topK: 3 }), "keyword");
// Submission is not visibility. Wait for the specific passage, not a dashboard count.
const semantic = await waitFor(
  "Postgres search visibility",
  async () => {
    const result = await json("/search", { query: transcript, mode: "semantic", topK: 10 });
    return ourPassage(result) ? result : null;
  },
  600_000,
);
checkMatch(semantic, "semantic");
checkMatch(await json("/search", { query: transcript, mode: "hybrid", topK: 10 }), "hybrid");
checkMatch(
  await json("/search/passages", {
    query: "When are backups scheduled and how long are they retained?",
    mode: "semantic",
    topK: 10,
  }),
  "natural-language semantic passages",
);
const original = await send("/search/transcript", { query: marker, mode: "keyword" });
assert.equal(original.status, 200);
assert.deepEqual(Buffer.from(await original.arrayBuffer()), bytes);
console.log("Full transcript: exact original bytes verified");
const answer = await json("/search/answer", {
  query: `For ${marker}, what backup schedule and retention did we choose?`,
  mode: "hybrid",
  topK: 3,
});
assert.equal(answer.status, "answered");
assert.ok(answer.sources.some((source) => source.reference?.transcriptId === upload.transcriptId));
assert.equal(answer.retrieval.degraded, false);
console.log(JSON.stringify({ answer: answer.answer, citations: answer.sources.length }));
console.log("Live smoke passed. The synthetic transcript remains in the archive.");
