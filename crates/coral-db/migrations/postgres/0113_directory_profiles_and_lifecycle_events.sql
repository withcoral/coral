-- Retains structured Directory given and family names on `user_profiles` and
-- records Directory User changes as `organization_lifecycle_events` with their
-- channel, optional request method, and changed field paths (ADR 0049).
--
-- An older Coral keeps working: every added column is nullable, the wider CHECK
-- admits every action the previous rule did plus `'directory.user_changed'`,
-- and no earlier release writes `'directory.user_changed'` rows.
--
-- NOT VALID skips the row scan that would hold an ACCESS EXCLUSIVE lock on the
-- table; new writes are still checked. Reads and writes queue behind the ALTER
-- while it waits for its lock; `lock_timeout` bounds that wait to five seconds,
-- after which the migration fails and the queue clears.
-- rolling-upgrade: compatible. All new columns are nullable and the wider action CHECK admits every previous action plus one new value that no older release writes.
SET LOCAL lock_timeout = '5s';

ALTER TABLE user_profiles
    ADD COLUMN given_name TEXT,
    ADD COLUMN family_name TEXT;

ALTER TABLE organization_lifecycle_events
    ADD COLUMN channel TEXT,
    ADD COLUMN request_method TEXT,
    ADD COLUMN changed_field_paths TEXT,
    DROP CONSTRAINT organization_lifecycle_events_action_check,
    ADD CONSTRAINT organization_lifecycle_events_action_check
        CHECK (action IN (
            'organization_membership.created', 'organization_membership.role_updated',
            'organization_membership.state_updated', 'organization_membership.removed',
            'organization_membership.email_updated', 'directory.user_changed'
        )) NOT VALID;
