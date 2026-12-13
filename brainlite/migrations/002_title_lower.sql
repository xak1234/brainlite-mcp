-- Exact-title lookup for search (DESIGN 6 step 0b, amendment A4). Idempotent.
CREATE INDEX IF NOT EXISTS pages_title_lower ON pages (lower(left(title, 200))) WHERE deleted_at IS NULL;
UPDATE meta SET value = '2' WHERE key = 'schema_version';
