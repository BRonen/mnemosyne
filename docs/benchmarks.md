# Query benchmarks

[Run on Grafana Cloud](#run-on-grafana-cloud) · [Run locally](#run-locally) · [Workload](#workload)

## Production results from December 13, 2026

**PostgreSQL reduced p95 latency by 88% for passages and 85% for full transcripts.**
The D1 + Vectorize baseline passed all thresholds. The final PostgreSQL run
failed because one keyword-mode `/search/answer` request reached the 30-second
client timeout (k6 error `1050`). The other 323 requests returned HTTP 200.

Both runs used the [12 sample transcripts](../examples/postmortems/transcripts/),
four virtual users in São Paulo and the same 12 questions. Each endpoint and
search mode combination received 36 requests. The figures below use Grafana
Cloud's finalized `http_req_duration` metrics across all requests, including
the timeout. The column headings include the Grafana run IDs.

| Metric                | D1 + Vectorize (9192626) | PlanetScale PostgreSQL (9195369) |
| --------------------- | -----------------------: | -------------------------------: |
| Execution time        |                    5 min |                       3 min 24 s |
| HTTP 200 responses    |                324 / 324 |                        323 / 324 |
| Passed checks         |                648 / 648 |                        646 / 647 |
| Degraded responses    |                        0 |                                0 |
| Mean request duration |                 3,563 ms |                         2,349 ms |
| Passage search p95    |                 2,998 ms |                           359 ms |
| Full transcript p95   |                 3,440 ms |                           499 ms |
| Generated answer p95  |                 9,714 ms |                         8,704 ms |

The timeout failed the HTTP 200 check. The script skips the response-body check
when it receives no HTTP response, which accounts for the one fewer check.

| Passage search p95 by mode | D1 + Vectorize | PlanetScale PostgreSQL |
| -------------------------- | -------------: | ---------------------: |
| Keyword (BM25)             |       1,223 ms |                 388 ms |
| Semantic                   |       1,783 ms |                 537 ms |
| Hybrid                     |       3,104 ms |                 356 ms |

These runs measure end-to-end performance on a small dataset. Answer latency
includes model generation. Both runs used a **30-second timeout for every endpoint**
and checked the exact request count inside k6. Commit `96e263a` preserves the benchmark settings.

## Run on Grafana Cloud

The [k6 script](../test/query-load.k6.js) targets one deployment at a time.
Run it from the repository root in the Nix shell or
[install k6](https://grafana.com/docs/k6/latest/set-up/install-k6/).
The cloud command runs all traffic from São Paulo. Check your account's
remaining [Grafana Cloud allowance](https://grafana.com/pricing/) and load
zone availability first. The target deployment also consumes Cloudflare,
PlanetScale and Workers AI resources.

1. Run `k6 cloud login` and select your Grafana stack. For a non-default
   project, set `K6_CLOUD_PROJECT_ID` to its ID from `k6 cloud project list`.
2. Put the application's `API_TOKEN` in the project's
   [cloud environment variables](https://grafana.com/docs/grafana-cloud/observe-and-act/testing/k6/author-run/cloud-scripting-extras/cloud-environment-variables/).
   Passing the token via `-e` would include it in the uploaded archive.
3. Set `BASE_URL` to your deployment origin. Use the first command for the
   legacy baseline and the second after the PostgreSQL deployment has indexed
   the same files. Save each result URL and deployment version.

```sh
npm run test:load:queries:cloud -- -e BASE_URL=https://search.example.com --tag backend=d1-vectorize
npm run test:load:queries:cloud -- -e BASE_URL=https://search.example.com --tag backend=postgres
```

The two deployments can use the same URL. The `backend` tag only labels metrics.
Both runs appear under `mnemosyne-query-comparison`. The cloud command excludes
local environment variables, so pass the non-secret URL explicitly as shown.

## Run locally

Set `BASE_URL` and `API_TOKEN` in your shell and select the label for your target.

```sh
npm run test:load:queries -- --tag backend=postgres
```

Append `--out json=/tmp/postgres-load.json` to save the tagged measurements.
Keep the load generator, dataset, cache preparation and background traffic
as consistent as possible between runs.

## Workload

Four virtual users share 324 iterations. Each of 12 questions runs three times
in each combination of search mode (`semantic`, `keyword`, `hybrid`) and endpoint
(`passages`, `transcript`, `answer`). Each request asks for five results.
The script sends no uploads, deletions or retries. The 108 answer requests
include model generation time.

The scenario has 5 minutes 30 seconds to start all iterations and 30 seconds
to finish outstanding requests. Every request has a 30-second timeout.
The thresholds require exactly 324 completions, all response checks passing,
zero HTTP failures and zero degraded retrievals. Empty results and valid
`no_matches` or `insufficient_context` answers are counted separately.

If the count threshold fails, compare `completed_requests` with the final
`http_reqs`, `iterations` and `dropped_iterations` metrics. In two earlier
runs Grafana reported 320 at evaluation and 324 in the final data. Check HTTP
failures separately. A request that timed out still counts as completed.

Compare p50, p95 and p99 by endpoint and mode. The custom success-duration
metrics exclude malformed and degraded responses. The historical table above
uses all requests. This benchmark measures end-to-end performance at fixed
concurrency, including cache reuse and provider latency.
