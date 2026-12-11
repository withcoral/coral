-- Required Action Notifications tracked per User and Required Action (ADR 0048).
-- One row is written the first time the periodic pass sees a Required Action in
-- a User's queue, cleared when it leaves that User's queue, and deleted only
-- once the underlying request is terminal so a request that leaves and returns
-- sends nothing more.
CREATE TABLE required_action_notifications (
    notification_id TEXT NOT NULL PRIMARY KEY,
    user_id TEXT NOT NULL,
    request_kind TEXT NOT NULL,
    request_id TEXT NOT NULL,
    first_seen_at_unix_nanos BIGINT NOT NULL,
    cleared_at_unix_nanos BIGINT,
    CONSTRAINT required_action_notifications_user_request_uq
        UNIQUE (user_id, request_kind, request_id)
);

CREATE INDEX required_action_notifications_request_idx
    ON required_action_notifications (request_kind, request_id);

-- One delivery mark per (Required Action Notification, Notification Subscription).
-- A sender conditionally claims a row in `sending` with `claim_token` and
-- `claim_expires_at_unix_nanos`, delivers through the channel, and then marks
-- it `sent`. A crashed sender's lapsed claim can be reclaimed so delivery is at
-- least once with the same `notification_id`.
CREATE TABLE notification_deliveries (
    notification_id TEXT NOT NULL
        REFERENCES required_action_notifications (notification_id)
        ON DELETE CASCADE,
    subscription_id TEXT NOT NULL
        REFERENCES notification_subscriptions (subscription_id)
        ON DELETE CASCADE,
    state TEXT NOT NULL,
    claim_token TEXT,
    claim_expires_at_unix_nanos BIGINT,
    sent_at_unix_nanos BIGINT,
    cleared_at_unix_nanos BIGINT,
    PRIMARY KEY (notification_id, subscription_id)
);

CREATE INDEX notification_deliveries_subscription_idx
    ON notification_deliveries (subscription_id);
