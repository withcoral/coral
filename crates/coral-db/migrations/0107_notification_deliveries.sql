-- Only active observations. A browser ending also retires its outstanding claims.
CREATE TABLE notification_deliveries (
    id TEXT NOT NULL PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    -- The request: an Approval Request or an Account Connection Request, as
    -- request_kind says.
    request_kind TEXT NOT NULL,
    request_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    endpoint_digest TEXT NOT NULL REFERENCES notification_subscriptions(endpoint_digest) ON DELETE CASCADE,
    -- A Workspace Owner's Membership `updated_at_unix_nanos` when the request
    -- was observed: a Membership that changed since is observed again. Zero
    -- for the invoking User's own request, whose role decides nothing.
    recipient_stamp BIGINT NOT NULL,
    -- A claim moves due_at_unix_nanos to its expiry. A completed attempt clears it.
    due_at_unix_nanos BIGINT,
    claim_id TEXT,
    UNIQUE (workspace_id, request_kind, request_id, user_id, endpoint_digest)
);

CREATE INDEX notification_deliveries_due ON notification_deliveries (due_at_unix_nanos, id);
CREATE INDEX notification_deliveries_browser ON notification_deliveries (endpoint_digest);
