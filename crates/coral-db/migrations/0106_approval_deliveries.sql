-- Only active observations. A browser ending also retires its outstanding claims.
CREATE TABLE approval_deliveries (
    id TEXT NOT NULL PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    approval_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    endpoint_digest TEXT NOT NULL REFERENCES notification_subscriptions(endpoint_digest) ON DELETE CASCADE,
    -- The Owner's Membership `updated_at_unix_nanos` when the request was
    -- observed. A Membership that changed since is observed again.
    membership_updated_at_unix_nanos BIGINT NOT NULL,
    -- A claim moves due_at_unix_nanos to its expiry. A completed attempt clears it.
    due_at_unix_nanos BIGINT,
    claim_id TEXT,
    UNIQUE (workspace_id, approval_id, user_id, endpoint_digest)
);

CREATE INDEX approval_deliveries_due ON approval_deliveries (due_at_unix_nanos, id);
CREATE INDEX approval_deliveries_browser ON approval_deliveries (endpoint_digest);
