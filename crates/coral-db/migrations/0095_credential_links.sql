-- One live Credential Link for a User: a single-use link that lets the User
-- set a Sign-in Credential and their name. A User holds none or one live link,
-- so `user_id` is the key; creating a new link replaces the older one. It
-- names a `users` row and has no foreign key, as every other table that names
-- a User.
--
-- `verifier` is the base64url SHA-256 digest of the link's value. Coral keeps
-- only the verifier, never the value.
CREATE TABLE credential_links (
    user_id TEXT NOT NULL PRIMARY KEY,
    verifier TEXT NOT NULL,
    expires_at_unix_nanos BIGINT NOT NULL,
    CONSTRAINT credential_links_verifier_uq UNIQUE (verifier)
);
