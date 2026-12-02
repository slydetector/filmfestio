-- FTS5 index over tmdb_releases.note for fast exact-phrase note search.
--
-- External-content: the table stores only the inverted index (not the text)
-- and maps rows back via tmdb_releases.rowid, so there is no data
-- duplication. The catalog/preview note queries (year_options, films,
-- count_films, note_breakdown) use `release_note_fts MATCH ?` (a phrase
-- query) instead of a leading-wildcard `LIKE '%term%'` full scan: ~26 MB of
-- index for 2M rows, and the queries drop from ~0.7-1.0s to ~10-30ms.

CREATE VIRTUAL TABLE release_note_fts USING fts5(
    note,
    content='tmdb_releases',
    content_rowid='rowid'
);

-- Keep the index in sync with tmdb_releases. These fire inside the writer's
-- existing transactions (the upsert's delete-then-insert, DeleteMovie's
-- cascade), so no writer code changes are needed.
CREATE TRIGGER release_note_ai AFTER INSERT ON tmdb_releases BEGIN
    INSERT INTO release_note_fts(rowid, note) VALUES (new.rowid, new.note);
END;
CREATE TRIGGER release_note_ad AFTER DELETE ON tmdb_releases BEGIN
    INSERT INTO release_note_fts(release_note_fts, rowid, note)
    VALUES ('delete', old.rowid, old.note);
END;
CREATE TRIGGER release_note_au AFTER UPDATE ON tmdb_releases BEGIN
    INSERT INTO release_note_fts(release_note_fts, rowid, note)
    VALUES ('delete', old.rowid, old.note);
    INSERT INTO release_note_fts(rowid, note) VALUES (new.rowid, new.note);
END;

-- One-time: index rows that already exist (e.g. an upgraded DB). No-op on a
-- fresh DB. Runs once at migration.
INSERT INTO release_note_fts(release_note_fts) VALUES ('rebuild');
