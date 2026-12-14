# Lead implements PlanetScale TIN's SQL for local tests; never deploy this image.
FROM planetscale/lead:e3ed2f4ce138-pg18@sha256:ebb795acccd7f7bdabc009ca9490b73c4dbb216f61bc4ebcc4d95e284cc96b76
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-18-pgvector && rm -rf /var/lib/apt/lists/*
