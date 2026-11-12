CREATE TABLE indexing_batches (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  start_byte INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','leased','failed','complete')),
  payload TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  lease_token TEXT,
  lease_until INTEGER NOT NULL DEFAULT 0,
  mutation_id TEXT,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE(job_id, start_byte)
);

CREATE INDEX indexing_batches_due ON indexing_batches(state, next_attempt_at, lease_until);

CREATE TABLE search_generation (id INTEGER PRIMARY KEY CHECK(id = 1), version INTEGER NOT NULL);

INSERT INTO search_generation VALUES (1, 0);

CREATE TRIGGER keyword_cache_insert AFTER INSERT ON keyword_passages BEGIN
  UPDATE search_generation SET version = version + 1 WHERE id = 1;
END;

CREATE TRIGGER keyword_cache_update AFTER UPDATE OF text ON keyword_passages BEGIN
  UPDATE search_generation SET version = version + 1 WHERE id = 1;
END;

CREATE TRIGGER keyword_cache_delete AFTER DELETE ON keyword_passages BEGIN
  UPDATE search_generation SET version = version + 1 WHERE id = 1;
END;

CREATE TABLE search_cache (key TEXT PRIMARY KEY, value TEXT NOT NULL, expires_at INTEGER NOT NULL);

CREATE INDEX search_cache_expiry ON search_cache(expires_at);
