-- Durable managed-service state ([cloud]): one cached Control Plane
-- snapshot of the Organization's Plan, enabled Enterprise Features, and
-- Execution pause reason, plus 5-minute UTC Execution count buckets pushed
-- idempotently to POST ${cloud.url}/usage.
CREATE TABLE cloud_state (
    singleton BIGINT NOT NULL PRIMARY KEY
        CONSTRAINT cloud_state_one_row CHECK (singleton = 1),
    revision BIGINT NOT NULL
        CONSTRAINT cloud_state_revision CHECK (revision >= 1),
    plan TEXT NOT NULL
        CONSTRAINT cloud_state_plan CHECK (plan IN ('team', 'enterprise')),
    features_json TEXT NOT NULL,
    executions_paused_reason TEXT
        CONSTRAINT cloud_state_paused_reason CHECK (
            executions_paused_reason IN ('payment_required', 'spend_limit_reached')
        ),
    synced_at BIGINT NOT NULL
);

CREATE TABLE cloud_execution_buckets (
    bucket_start BIGINT NOT NULL PRIMARY KEY
        CONSTRAINT cloud_execution_buckets_aligned CHECK (bucket_start % 300000000000 = 0),
    count BIGINT NOT NULL
        CONSTRAINT cloud_execution_buckets_count CHECK (count >= 0),
    synced_count BIGINT NOT NULL DEFAULT 0
        CONSTRAINT cloud_execution_buckets_synced CHECK (
            synced_count >= 0 AND synced_count <= count
        )
);

CREATE INDEX cloud_execution_buckets_unsynced_idx
    ON cloud_execution_buckets (bucket_start)
    WHERE count > synced_count;
