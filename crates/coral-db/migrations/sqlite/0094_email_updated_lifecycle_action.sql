-- An Organization Owner's change of a User's email records the lifecycle
-- action 'organization_membership.email_updated'.
--
-- An older Coral keeps working: the rule only allows one more value, and only
-- a change of email writes it. That change runs only with Built-in Sign-in,
-- which no release before this one offers.
--
-- SQLite cannot change a constraint, so the table is rebuilt: create it with
-- the new rule, copy every row, drop the old table, rename the new one.
CREATE TABLE organization_lifecycle_events_new (
    id TEXT NOT NULL PRIMARY KEY,
    actor_user_id TEXT NOT NULL,
    target_user_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN (
        'organization_membership.created', 'organization_membership.role_updated',
        'organization_membership.state_updated', 'organization_membership.removed',
        'organization_membership.email_updated'
    )),
    occurred_at_unix_nanos BIGINT NOT NULL,
    trace_id TEXT NOT NULL CHECK (LENGTH(trace_id) = 32)
);

INSERT INTO organization_lifecycle_events_new (
    id, actor_user_id, target_user_id, action, occurred_at_unix_nanos, trace_id
)
SELECT id, actor_user_id, target_user_id, action, occurred_at_unix_nanos, trace_id
FROM organization_lifecycle_events;

DROP TABLE organization_lifecycle_events;
ALTER TABLE organization_lifecycle_events_new RENAME TO organization_lifecycle_events;
