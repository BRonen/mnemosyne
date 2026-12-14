import http from "k6/http";
import { check } from "k6";
import execution from "k6/execution";
import { Counter, Rate, Trend } from "k6/metrics";

const baseUrl = (__ENV.BASE_URL || "").replace(/\/+$/, "");
const token = __ENV.API_TOKEN;

// Keep this workload identical between deployments. No uploads, deletes, or retries.
const queries = [
  "What caused database connection exhaustion and what pool limits were chosen?",
  "Why were payments captured twice and how was idempotency fixed?",
  "Why did the search index miss passages after a checkpoint failure?",
  "What went wrong with the backup restore region and how was it corrected?",
  "How did signing key rotation interact with the authentication cache?",
  "How were Unicode byte ranges fixed in transcript exports?",
  "What caused the webhook retry storm and how was it contained?",
  "How did tenant search cache isolation fail?",
  "Why did the schema migration cause database locks and a queue backlog?",
  "How did timezone handling affect alert silence expiration?",
  "What broke the mobile feature flag contract?",
  "How did delayed corruption discovery affect the backup retention decision?",
];
const modes = ["semantic", "keyword", "hybrid"];
const endpoints = ["passages", "transcript", "answer"];
const cases = queries.flatMap((query) =>
  modes.flatMap((mode) => endpoints.map((endpoint) => ({ query, mode, endpoint }))),
);
const repetitions = 3;
const iterations = cases.length * repetitions;
const completed = new Counter("completed_requests");
const backpressure = new Rate("backpressure");
const degraded = new Rate("degraded_retrieval");
const empty = new Rate("empty_results");
const successLatency = Object.fromEntries(
  endpoints.flatMap((endpoint) =>
    modes.map((mode) => [
      `${endpoint}_${mode}`,
      new Trend(`${endpoint}_${mode}_success_duration`, true),
    ]),
  ),
);

export const options = {
  cloud: {
    name: "mnemosyne-query-comparison",
    note: `Target: ${baseUrl}`,
    distribution: {
      sao_paulo: { loadZone: "amazon:br:sao paulo", percent: 100 },
    },
  },
  scenarios: {
    queries: {
      executor: "shared-iterations",
      vus: 4,
      iterations,
      maxDuration: "5m30s",
      gracefulStop: "30s",
    },
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
  thresholds: {
    completed_requests: [`count==${iterations}`],
    checks: ["rate==1"],
    http_req_failed: ["rate==0"],
    degraded_retrieval: ["rate==0"],
  },
};

export function setup() {
  // Cloud environment variables arrive on the runner, after local archiving.
  const errors = [];
  if (!baseUrl) errors.push("Missing BASE_URL. Pass -e BASE_URL=https://query.bronen.dev");
  else if (!/^https?:\/\/[^/?#\s]+$/.test(baseUrl))
    errors.push("Invalid BASE_URL. Use an HTTP(S) origin without an API path, query or fragment");
  if (!token?.trim())
    errors.push("Missing API_TOKEN. For hosted runs, set it in Grafana Cloud k6 environment variables");
  else if (/^Bearer\s/i.test(token))
    errors.push("API_TOKEN must contain only the token. Remove the Bearer prefix");
  if (errors.length) throw new Error(errors.join("\n"));
}

export default function () {
  const { query, mode, endpoint } = cases[execution.scenario.iterationInTest % cases.length];
  const tags = { endpoint, mode };
  const response = http.post(
    `${baseUrl}/search/${endpoint}`,
    JSON.stringify({ query, mode, topK: 5 }),
    {
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      tags,
      timeout: "30s",
      redirects: 0,
    },
  );
  completed.add(1, tags);
  backpressure.add(response.status === 503, tags);
  check(response, { "HTTP 200": (r) => r.status === 200 }, tags);
  if (response.status === 503) {
    check(
      response,
      { "503 includes Retry-After": (r) => Number(r.headers["Retry-After"]) > 0 },
      tags,
    );
  }
  if (response.status !== 200) return;

  let valid;
  let isDegraded;
  let isEmpty;
  if (endpoint === "transcript") {
    valid = Boolean(response.body && response.headers["X-Transcript-Id"]);
    isDegraded = response.headers["X-Search-Degraded"] === "true";
    valid &&= ["true", "false"].includes(response.headers["X-Search-Degraded"]);
    isEmpty = !response.body;
  } else {
    let body;
    try {
      body = response.json();
    } catch {
      // Report malformed responses as failed checks rather than aborting an iteration.
    }
    valid = body?.retrieval?.requestedMode === mode && typeof body.retrieval.degraded === "boolean";
    isDegraded = body?.retrieval?.degraded === true;
    if (endpoint === "passages") {
      valid &&= Array.isArray(body?.results);
      isEmpty = body?.results?.length === 0;
    } else {
      valid &&=
        Array.isArray(body?.sources) &&
        (body.status === "answered"
          ? typeof body.answer === "string" &&
            body.answer.trim().length > 0 &&
            body.sources.length > 0
          : ["no_matches", "insufficient_context"].includes(body.status) &&
            body.answer === null &&
            body.sources.length === 0);
      isEmpty = body?.status !== "answered";
    }
  }
  check(response, { "valid response": () => Boolean(valid) }, tags);
  degraded.add(isDegraded, tags);
  empty.add(Boolean(isEmpty), tags);
  if (valid && !isDegraded)
    successLatency[`${endpoint}_${mode}`].add(response.timings.duration, tags);
}
