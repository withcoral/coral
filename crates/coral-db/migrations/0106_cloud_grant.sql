-- Preserve the last known grant while decoupling runtime access from billing.
CREATE TABLE cloud_grant (
    singleton BIGINT NOT NULL PRIMARY KEY
        CONSTRAINT cloud_grant_one_row CHECK (singleton = 1),
    revision BIGINT NOT NULL
        CONSTRAINT cloud_grant_revision CHECK (revision >= 1),
    edition TEXT NOT NULL
        CONSTRAINT cloud_grant_edition CHECK (edition IN ('community', 'enterprise')),
    features_json TEXT NOT NULL,
    executions_paused_reason TEXT
        CONSTRAINT cloud_grant_paused_reason CHECK (
            executions_paused_reason IN ('payment_required', 'spend_limit_reached')
        ),
    synced_at BIGINT NOT NULL
);

INSERT INTO cloud_grant (singleton, revision, edition, features_json, executions_paused_reason, synced_at)
SELECT singleton, revision,
       CASE plan WHEN 'team' THEN 'community' WHEN 'enterprise' THEN 'enterprise' END,
       features_json, executions_paused_reason, synced_at
FROM cloud_state;
