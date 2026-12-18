-- How many attempts the push service did not accept. It sets the wait
-- before the next attempt.
ALTER TABLE notification_deliveries ADD COLUMN attempts BIGINT NOT NULL DEFAULT 0;
