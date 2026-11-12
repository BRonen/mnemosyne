CREATE TABLE keyword_passages (
  rowid INTEGER PRIMARY KEY,
  id TEXT NOT NULL UNIQUE,
  text TEXT NOT NULL
);

CREATE VIRTUAL TABLE keyword_passages_fts USING fts5(
  text,
  content='keyword_passages',
  content_rowid='rowid',
  tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER keyword_passages_insert AFTER INSERT ON keyword_passages BEGIN
  INSERT INTO keyword_passages_fts(rowid, text) VALUES (new.rowid, new.text);
END;

CREATE TRIGGER keyword_passages_delete AFTER DELETE ON keyword_passages BEGIN
  INSERT INTO keyword_passages_fts(keyword_passages_fts, rowid, text)
    VALUES ('delete', old.rowid, old.text);
END;

CREATE TRIGGER keyword_passages_update AFTER UPDATE OF text ON keyword_passages BEGIN
  INSERT INTO keyword_passages_fts(keyword_passages_fts, rowid, text)
    VALUES ('delete', old.rowid, old.text);
  INSERT INTO keyword_passages_fts(rowid, text) VALUES (new.rowid, new.text);
END;
