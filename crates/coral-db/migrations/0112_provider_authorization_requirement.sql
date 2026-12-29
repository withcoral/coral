-- Discovered MCP OAuth metadata (issuer, resource, endpoints, DCR/CIMD
-- capabilities) follows the Provider across configuration-only edits
-- (`ProviderSetupSource::Current`) even when the catalog is listed anonymously
-- or the Provider currently uses Bearer or No authentication. Non-MCP
-- Providers and MCP servers with no discovered OAuth metadata keep NULL.
--
-- `authorization_requirement_generation_id` records the `active_generation_id`
-- this value was written for so that, during a rolling upgrade, a newer Coral
-- detects a row created or regenerated to another Generation by an older Coral
-- and ignores stale metadata.
ALTER TABLE provider_records ADD COLUMN authorization_requirement TEXT;
ALTER TABLE provider_records ADD COLUMN authorization_requirement_generation_id TEXT;

UPDATE provider_records
SET authorization_requirement = (
        SELECT s.authorization_requirement
        FROM provider_setups s
        WHERE s.workspace_id = provider_records.workspace_id
            AND s.input_kind = 'mcp'
            AND s.id = COALESCE(
                (
                    SELECT r.setup_id
                    FROM provider_regeneration_publications r
                    WHERE r.workspace_id = provider_records.workspace_id
                        AND r.provider_id = provider_records.id
                        AND r.outcome = 'succeeded'
                    ORDER BY r.completed_at_unix_nanos DESC, r.id DESC
                    LIMIT 1
                ),
                (
                    SELECT p.setup_id
                    FROM provider_publications p
                    WHERE p.workspace_id = provider_records.workspace_id
                        AND p.provider_id = provider_records.id
                        AND p.outcome = 'succeeded'
                    ORDER BY p.completed_at_unix_nanos DESC, p.id DESC
                    LIMIT 1
                )
            )
    ),
    authorization_requirement_generation_id = active_generation_id
WHERE EXISTS (
    SELECT 1
    FROM provider_generations g
    WHERE g.id = provider_records.active_generation_id
        AND g.input_kind = 'mcp'
);
