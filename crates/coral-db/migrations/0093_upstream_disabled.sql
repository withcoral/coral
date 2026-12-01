-- Whether an upstream identity directory has suspended the User's Organization
-- Membership, independent of an Organization Owner's manual `enabled` setting.
-- Effective authority requires `enabled = 1 AND upstream_disabled = 0`.
-- Defaults to 0 so existing Memberships and writes from the previous release
-- remain unsuspended upstream.
ALTER TABLE organization_authority_records
    ADD COLUMN upstream_disabled BIGINT NOT NULL DEFAULT 0
    CONSTRAINT organization_authority_records_upstream_disabled_valid
        CHECK (upstream_disabled IN (0, 1));
