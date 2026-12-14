CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS tin;
CREATE SCHEMA IF NOT EXISTS mnemosyne;

-- Ownership survives deletion so delayed embedding-cache writes stay fenced.
CREATE TABLE mnemosyne.passage_owners (
  id text PRIMARY KEY,
  transcript_id text NOT NULL,
  embedding_key text NOT NULL
);
CREATE INDEX passage_owners_transcript ON mnemosyne.passage_owners (transcript_id, id);
CREATE INDEX passage_owners_embedding ON mnemosyne.passage_owners (embedding_key);
CREATE TABLE mnemosyne.search_tombstones (transcript_id text PRIMARY KEY);

-- A null vector is a durable staging row, invisible to both retrieval branches.
CREATE TABLE mnemosyne.passages (
  id text PRIMARY KEY REFERENCES mnemosyne.passage_owners(id),
  document jsonb NOT NULL,
  text text NOT NULL,
  embedding vector(384)
);
CREATE INDEX passages_vector ON mnemosyne.passages USING hnsw (embedding vector_cosine_ops);
CREATE INDEX passages_text ON mnemosyne.passages USING tin (text) WHERE embedding IS NOT NULL;

CREATE TABLE mnemosyne.search_generation (id integer PRIMARY KEY CHECK (id = 1), version bigint NOT NULL);
INSERT INTO mnemosyne.search_generation VALUES (1, 0);
CREATE TABLE mnemosyne.search_cache (key text PRIMARY KEY, value jsonb NOT NULL, expires_at bigint NOT NULL);
CREATE INDEX search_cache_expiry ON mnemosyne.search_cache (expires_at);

CREATE FUNCTION mnemosyne.invalidate_search() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  UPDATE mnemosyne.search_generation SET version = version + 1 WHERE id = 1;
  RETURN NULL;
END;
$$;
CREATE TRIGGER passages_changed AFTER INSERT OR UPDATE OR DELETE ON mnemosyne.passages
FOR EACH STATEMENT EXECUTE FUNCTION mnemosyne.invalidate_search();
CREATE TRIGGER tombstones_changed AFTER INSERT ON mnemosyne.search_tombstones
FOR EACH STATEMENT EXECUTE FUNCTION mnemosyne.invalidate_search();
