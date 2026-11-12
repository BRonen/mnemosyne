-- Apply with the old processors stopped. This prepares adoption; it does not
-- remove any execution state. The next migration is a guarded cleanup.
ALTER TABLE indexing_batches ADD COLUMN do_migrated INTEGER NOT NULL DEFAULT 0;

ALTER TABLE transcript_deletions ADD COLUMN do_migrated INTEGER NOT NULL DEFAULT 0;

-- Search metadata only: no workflow status, progress, retries, or payloads.
CREATE TABLE search_tombstones (transcript_id TEXT PRIMARY KEY);

INSERT INTO search_tombstones (transcript_id) SELECT transcript_id FROM transcript_deletions;

DROP TRIGGER keyword_deleted_insert;

DROP TRIGGER keyword_deleted_update;

DROP TRIGGER deletion_cache_invalidate;

CREATE TRIGGER keyword_deleted_insert BEFORE INSERT ON keyword_passages
WHEN EXISTS (SELECT 1 FROM passage_owners p JOIN search_tombstones d ON d.transcript_id = p.transcript_id WHERE p.id = new.id)
BEGIN
  SELECT RAISE(IGNORE);
END;

CREATE TRIGGER keyword_deleted_update BEFORE UPDATE ON keyword_passages
WHEN EXISTS (SELECT 1 FROM passage_owners p JOIN search_tombstones d ON d.transcript_id = p.transcript_id WHERE p.id = new.id)
BEGIN
  SELECT RAISE(IGNORE);
END;

CREATE TRIGGER deletion_cache_invalidate AFTER INSERT ON search_tombstones
BEGIN
  UPDATE search_generation SET version = version + 1 WHERE id = 1;
  DELETE FROM search_cache;
END;

-- Preserve the index fence for any legacy deletion accepted during cutover.
CREATE TRIGGER legacy_deletion_fence AFTER INSERT ON transcript_deletions
BEGIN
  INSERT OR IGNORE INTO search_tombstones (transcript_id) VALUES (new.transcript_id);
END;
