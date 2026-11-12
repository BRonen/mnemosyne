CREATE TABLE transcript_deletions (
  transcript_id TEXT PRIMARY KEY,
  phase TEXT NOT NULL CHECK (phase IN ('discovering','vectors','confirming','keywords','cache','finalizing','complete')),
  cursor TEXT,
  items TEXT NOT NULL DEFAULT '[]',
  mutation_id TEXT,
  processed_passages INTEGER NOT NULL DEFAULT 0,
  revision INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE INDEX transcript_deletions_due ON transcript_deletions(phase, next_attempt_at, updated_at);

-- Retained ownership records are also fences against backfill and late writers.
CREATE TABLE passage_owners (
  id TEXT PRIMARY KEY,
  transcript_id TEXT NOT NULL,
  embedding_key TEXT NOT NULL
);

CREATE INDEX passage_owners_transcript ON passage_owners(transcript_id, id);

CREATE INDEX passage_owners_embedding ON passage_owners(embedding_key);

CREATE TRIGGER keyword_deleted_insert BEFORE INSERT ON keyword_passages
WHEN EXISTS (SELECT 1 FROM passage_owners p JOIN transcript_deletions d ON d.transcript_id = p.transcript_id WHERE p.id = new.id)
BEGIN
  SELECT RAISE(IGNORE);
END;

CREATE TRIGGER keyword_deleted_update BEFORE UPDATE ON keyword_passages
WHEN EXISTS (SELECT 1 FROM passage_owners p JOIN transcript_deletions d ON d.transcript_id = p.transcript_id WHERE p.id = new.id)
BEGIN
  SELECT RAISE(IGNORE);
END;

CREATE TRIGGER deletion_cache_invalidate AFTER INSERT ON transcript_deletions
BEGIN
  UPDATE search_generation SET version = version + 1 WHERE id = 1;
  DELETE FROM search_cache;
END;
