-- Coral's one VAPID key pair (RFC 8292), generated the first time a browser
-- asks for the public key. `singleton` keeps it to one row. The private key
-- PKCS #8 bytes are base64-encoded and sealed under `[credentials]`, bound to
-- `key_id`. A key Coral cannot decrypt is replaced with a new `key_id`.
CREATE TABLE notification_vapid_keys (
    key_id TEXT NOT NULL PRIMARY KEY,
    singleton BIGINT NOT NULL
        CONSTRAINT notification_vapid_keys_singleton UNIQUE
        CONSTRAINT notification_vapid_keys_one_row CHECK (singleton = 1),
    public_key TEXT NOT NULL,
    sealed_private_key TEXT NOT NULL,
    created_at_unix_nanos BIGINT NOT NULL
);

-- A User's Notification Subscription: a browser Web Push endpoint (or later,
-- Coral Desktop). It belongs to the User, not a Web Session, and serves every
-- Workspace of the User. `user_id` names a `users` row with no foreign key, as
-- every other table that names a User.
--
-- One Web Push endpoint names one Notification Subscription globally: when
-- another User turns notifications on in the same browser profile, the row
-- moves to that User. `endpoint` is nullable for channels without an endpoint
-- (Desktop); SQL unique constraints treat distinct NULLs as distinct.
CREATE TABLE notification_subscriptions (
    subscription_id TEXT NOT NULL PRIMARY KEY,
    user_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    endpoint TEXT CONSTRAINT notification_subscriptions_endpoint_uq UNIQUE,
    p256dh TEXT,
    sealed_auth TEXT,
    created_at_unix_nanos BIGINT NOT NULL,
    last_seen_at_unix_nanos BIGINT NOT NULL,
    CONSTRAINT notification_subscriptions_web_push_fields CHECK (
        channel <> 'web_push'
        OR (endpoint IS NOT NULL AND p256dh IS NOT NULL AND sealed_auth IS NOT NULL)
    )
);

CREATE INDEX notification_subscriptions_user_idx
    ON notification_subscriptions (user_id, created_at_unix_nanos);
