CREATE INDEX notification_subscriptions_by_last_use
    ON notification_subscriptions (last_signed_in_at, endpoint_digest);
