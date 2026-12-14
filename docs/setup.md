# Setup and deployment

Run commands from the repository root. For local development, start Docker and
choose either [npm](#docker-and-npm) or [Nix](#nix-development-shell).
PostgreSQL, R2 and Durable Objects run locally. **Workers AI uses your Cloudflare
account and consumes quota.** The [automated tests](testing.md) stub AI.

## Docker and npm

Use Node.js 22.23.4 or later. Install the dependencies and start PostgreSQL
on port 5433 with the project's pgvector and Lead image.

```sh
npm ci
docker build -t mnemosyne-postgres:local postgres
docker run --rm --name mnemosyne-postgres \
  -p 127.0.0.1:5433:5432 \
  -e POSTGRES_USER=mnemosyne -e POSTGRES_PASSWORD=local-development \
  -e POSTGRES_DB=mnemosyne \
  -v mnemosyne-postgres-data:/var/lib/postgresql mnemosyne-postgres:local
```

In a second terminal, wait for PostgreSQL to accept connections. Apply the
migrations and create the local secrets file.

```sh
export DATABASE_URL='postgres://mnemosyne:local-development@127.0.0.1:5433/mnemosyne'
npm run db:migrate
cp -n .dev.vars.example .dev.vars.postgres
```

Set `API_TOKEN` in `.dev.vars.postgres` to a private value of your choice.
Then sign in to Cloudflare and start Astro.

```sh
npx wrangler login
npm run dev
```

## Nix development shell

The [flake](../nix/flake.nix) provides Node.js, npm, the Docker client, psql,
curl, jq and k6. Start the Docker daemon separately. Use `direnv allow` or run
`nix develop path:./nix --no-pure-eval` in each terminal. The explicit path
also works with a SHA-256 Git repository.

```sh
app-setup
# Set API_TOKEN in .dev.vars.postgres before starting the app.
npx wrangler login
devenv-flake-up
```

In another shell, run `npm run db:migrate` once PostgreSQL is ready.
`app-setup` runs `npm ci`, builds the database image and creates the secrets
file if missing. The database persists in the `mnemosyne-postgres-data` volume.

## First search

Open [the app](http://127.0.0.1:8787/), enter the same token and upload a
[fictional post-mortem](../examples/postmortems/transcripts/). Wait for
`submitted`, then search for an incident detail. The browser computes the
file hash and polls for progress. Closing the tab leaves the job running.

Open [Swagger UI](http://127.0.0.1:8787/docs) and enter the token without the
`Bearer` prefix under **Authorize**, or follow the [curl examples](api-examples.md).
The UI and documentation are public. The upload, query and management routes
share a bearer token and one archive. Anyone with that token can access the
archive and request deletions.

## Deploy to Cloudflare

For an existing archive, read [Migrating an existing archive](#migrating-an-existing-archive)
before switching traffic.

1. Run `npm ci` and `npx wrangler login`. Choose the Cloudflare account that
   will own the Worker, R2 bucket, Durable Objects and Workers AI binding.
2. Provision PlanetScale PostgreSQL with pgvector and TIN. Set `DATABASE_URL`
   to the migration-role connection and run `npm run db:migrate`. Check the
   target first, since the Nix shell defaults to local PostgreSQL.
3. Grant the application role schema usage and table read/write access on
   `mnemosyne`. Create a Hyperdrive connection with this role and **disable
   Hyperdrive query caching** so deletion markers take effect immediately.
4. Create a private R2 bucket. In [wrangler.jsonc](../wrangler.jsonc), update
   the top-level `SEARCH_DB` Hyperdrive ID, `DOCUMENTS` bucket name, Worker
   name and custom domain for your account. Leave `env.postgres` for local use.
   Wrangler creates the two SQLite Durable Object namespaces through migrations.
5. Set the production token and deploy. Set `SITE_URL` to your own origin so
   Astro generates the correct sitemap.

```sh
npx wrangler secret put API_TOKEN --env=
SITE_URL=https://search.example.com npm run deploy
```

Check `/docs`, `/openapi.json` and `/sitemap-index.xml` on the deployed origin.
The optional [live smoke test](testing.md#live-smoke-test) creates a transcript.

## Migrating an existing archive

Pause uploads, deletions and backfills. Drain active processors and finish any
legacy D1-to-Durable-Object migration with the old deployment. Keep the original
R2 bucket, Durable Object namespaces, model, hashes and passage IDs. Export
**all passage owners and deletion markers**, plus each live passage document
and its 384-dimensional vector. The importer reuses these vectors.

The resumable importer accepts one JSON record per line.

```jsonc
{"kind":"owner","id":"passage-id","transcriptId":"transcript-hash","embeddingKey":"existing-cache-key"}
{"kind":"tombstone","transcriptId":"deleted-transcript-hash"}
// Use the complete existing R2 chunks/<id>.json object for document.
// Supply 384 finite numbers with at least one nonzero component.
{"kind":"passage","document":{"id":"...","model":"@cf/baai/bge-small-en-v1.5","text":"...","source":"...","reference":{"transcriptId":"...","objectKey":"...","etag":"...","startByte":0,"endByte":100}},"values":[0.1]}
```

The shortened vector above illustrates the shape only. Actual input is strict JSON
per line, without comments. Keep the export immutable while importing. Set
`DATABASE_URL` to the migration-role connection and run the importer.

```sh
npm run db:migrate
npm run db:backfill -- /path/to/snapshot.ndjson
```

The importer validates the snapshot, applies ownership and deletion records
first, then checkpoints progress by snapshot SHA-256. Rerun the same command
with the same file to resume. The importer only writes to PostgreSQL. It does
not export data or transfer R2 objects or Durable Object state.

Before resuming writes, compare the passage counts, ownership records, deletion
markers and search results. Keep the previous resources until you have verified
the cutover. After new PostgreSQL writes, rolling back requires reconciliation.
See [resuming existing jobs](api-examples.md#resume-existing-jobs).
