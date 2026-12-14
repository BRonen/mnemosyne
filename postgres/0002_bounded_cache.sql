-- Remove the shared write hotspot. A cache is derived data and can be discarded.
DROP TRIGGER passages_changed ON mnemosyne.passages;
DROP TRIGGER tombstones_changed ON mnemosyne.search_tombstones;
DROP FUNCTION mnemosyne.invalidate_search();
DROP TABLE mnemosyne.search_generation;
TRUNCATE mnemosyne.search_cache;
ALTER TABLE mnemosyne.search_cache ADD COLUMN slot integer NOT NULL CHECK (slot >= 0 AND slot < 1000);
CREATE UNIQUE INDEX search_cache_slot ON mnemosyne.search_cache(slot);
ALTER TABLE mnemosyne.search_cache ADD COLUMN transcript_ids text[] NOT NULL;
CREATE INDEX search_cache_transcripts ON mnemosyne.search_cache USING gin(transcript_ids);
