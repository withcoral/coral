-- Adds a backend-independent lowercase key for case-insensitive Directory
-- `userName` uniqueness (`kind = 'directory_user_name'`), while keeping
-- `value` stored with its exact original bytes so cross-channel comparisons
-- remain byte-for-byte (ADR 0047, ADR 0049).
--
-- Computing `lowercase_value` in Rust (`str::to_lowercase`) avoids SQLite's
-- ASCII-only `LOWER()` diverging from PostgreSQL's collation-dependent
-- `LOWER()` on non-ASCII Unicode letters.
--
-- rolling-upgrade: compatible. `lowercase_value` is nullable and no earlier
-- release writes `kind = 'directory_user_name'`, so existing rows and older
-- Coral writes satisfy the new column and partial unique index.
ALTER TABLE user_identifiers
    ADD COLUMN lowercase_value TEXT;

CREATE UNIQUE INDEX idx_user_identifiers_directory_user_name_lowercase
    ON user_identifiers (lowercase_value)
    WHERE kind = 'directory_user_name';
