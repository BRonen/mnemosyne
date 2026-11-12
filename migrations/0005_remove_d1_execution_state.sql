-- Apply only after /indexing/resume has adopted all pages and its actors have
-- finished importing. Abort rather than discard any unadopted row.
CREATE TABLE IF NOT EXISTS actor_cutover_guard (remaining INTEGER NOT NULL CHECK (remaining = 0));

INSERT INTO actor_cutover_guard (remaining)
SELECT (SELECT count(*) FROM indexing_batches WHERE do_migrated = 0)
     + (SELECT count(*) FROM transcript_deletions WHERE do_migrated = 0);

DROP TABLE indexing_batches;

DROP TABLE transcript_deletions;

DROP TABLE actor_cutover_guard;
