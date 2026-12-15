-- The public key is derived from this encrypted P-256 private key.
CREATE TABLE web_push_keys (
    singleton BIGINT NOT NULL PRIMARY KEY CHECK (singleton = 1),
    sealed_private_key TEXT
);
-- Lock this row even on first use. The first request supplies the key.
INSERT INTO web_push_keys (singleton) VALUES (1);

-- An endpoint is the identity across all Users. Index its digest so the
-- capability URL stays encrypted along with the browser's keys.
CREATE TABLE notification_subscriptions (
    endpoint_digest TEXT NOT NULL PRIMARY KEY,
    user_id TEXT NOT NULL,
    sealed_subscription TEXT NOT NULL,
    last_signed_in_at BIGINT NOT NULL
);

CREATE INDEX notification_subscriptions_by_user
    ON notification_subscriptions (user_id, last_signed_in_at, endpoint_digest);
