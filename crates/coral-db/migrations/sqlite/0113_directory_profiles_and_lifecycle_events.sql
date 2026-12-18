-- Retains structured Directory given and family names on `user_profiles` and
-- records Directory User changes as `organization_lifecycle_events` with their
-- channel, optional request method, and changed field paths (ADR 0049).
--
-- An older Coral keeps working: every added column is nullable, the wider CHECK
-- admits every action the previous rule did plus `'directory.user_changed'`,
-- and no earlier release writes `'directory.user_changed'` rows.
--
-- SQLite cannot change a CHECK constraint in place, so
-- `organization_lifecycle_events` is rebuilt: create it with the new columns
-- and rule, copy every row, drop the old table, and rename the new one.
ALTER TABLE user_profiles
    ADD COLUMN given_name TEXT;

ALTER TABLE user_profiles
    ADD COLUMN family_name TEXT;

CREATE TABLE organization_lifecycle_events_new (
    id TEXT NOT NULL PRIMARY KEY,
    actor_user_id TEXT NOT NULL,
    target_user_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN (
        'organization_membership.created', 'organization_membership.role_updated',
        'organization_membership.state_updated', 'organization_membership.removed',
        'organization_membership.email_updated', 'directory.user_changed'
    )),
    occurred_at_unix_nanos BIGINT NOT NULL,
    trace_id TEXT NOT NULL CHECK (LENGTH(trace_id) = 32),
    channel TEXT,
    request_method TEXT,
    changed_field_paths TEXT
);

INSERT INTO organization_lifecycle_events_new (
    id, actor_user_id, target_user_id, action, occurred_at_unix_nanos, trace_id
)
SELECT id, actor_user_id, target_user_id, action, occurred_at_unix_nanos, trace_id
FROM organization_lifecycle_events;

DROP TABLE organization_lifecycle_events;
ALTER TABLE organization_lifecycle_events_new RENAME TO organization_lifecycle_events;
