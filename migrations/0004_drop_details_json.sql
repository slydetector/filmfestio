-- Drop the write-only details_json column from tmdb_movies.
--
-- It stored the full TMDB detail object re-serialized (~1.25 KB/row, ~1.5 GB
-- across 1.28M rows — about 47% of the DB), but it was never read back: every
-- field the app uses is already in the flat columns. Dropping it reclaims the
-- space (SQLite rewrites the table) and shrinks each upsert.
ALTER TABLE tmdb_movies DROP COLUMN details_json;
