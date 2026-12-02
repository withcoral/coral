-- An Organization Owner's change of a User's email records the lifecycle
-- action 'organization_membership.email_updated'.
--
-- An older Coral keeps working: the rule only allows one more value, so every
-- existing row already passes it, and only a change of email writes the new
-- value. That change runs only with Built-in Sign-in, which no release before
-- this one offers.
--
-- NOT VALID skips the row scan that would hold an ACCESS EXCLUSIVE lock on the
-- table; new writes are still checked. Reads and writes queue behind the ALTER
-- while it waits for its lock; lock_timeout bounds that wait to five seconds,
-- after which the migration fails and the queue clears.
-- rolling-upgrade: compatible. The new rule admits every value the old one did and one more, so every row an older Coral writes still passes it.
SET LOCAL lock_timeout = '5s';

ALTER TABLE organization_lifecycle_events
    DROP CONSTRAINT organization_lifecycle_events_action_check,
    ADD CONSTRAINT organization_lifecycle_events_action_check
        CHECK (action IN (
            'organization_membership.created', 'organization_membership.role_updated',
            'organization_membership.state_updated', 'organization_membership.removed',
            'organization_membership.email_updated'
        )) NOT VALID;
