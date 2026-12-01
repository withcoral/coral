-- One Sign-in Credential for a User: the one-way hash of a password, never
-- the password. A User holds none or one, so `user_id` is the key. It names a
-- `users` row and has no foreign key, as every other table that names a User.
--
-- `password_hash` is a PHC string that carries its algorithm and parameters,
-- so a later release can raise them and a stored hash still checks.
-- `failed_attempts` and `last_failed_at_unix_nanos` count the failed attempts
-- in a row; a new password resets them.
CREATE TABLE sign_in_credentials (
    user_id TEXT NOT NULL PRIMARY KEY,
    password_hash TEXT NOT NULL,
    set_at_unix_nanos BIGINT NOT NULL,
    failed_attempts BIGINT NOT NULL DEFAULT 0,
    last_failed_at_unix_nanos BIGINT
);
