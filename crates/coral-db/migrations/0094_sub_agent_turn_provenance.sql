-- Adds 1-based chronological Turn numbers to `sub_agent_turns` and Sub-agent
-- Turn provenance to `task_interactions`.
--
-- All added columns stay nullable so the previous Coral release continues
-- inserting rows during a rolling upgrade.
ALTER TABLE sub_agent_turns
    ADD COLUMN turn_number INTEGER
    CONSTRAINT sub_agent_turns_turn_number_positive CHECK (turn_number >= 1);

UPDATE sub_agent_turns
SET turn_number = ranked.turn_number
FROM (
    SELECT
        id,
        CAST(
            ROW_NUMBER() OVER (
                PARTITION BY workspace_id, sub_agent_id
                ORDER BY started_at_unix_nanos ASC NULLS FIRST, id ASC
            ) AS INTEGER
        ) AS turn_number
    FROM sub_agent_turns
) AS ranked
WHERE sub_agent_turns.id = ranked.id
    AND sub_agent_turns.turn_number IS NULL;

ALTER TABLE task_interactions
    ADD COLUMN sub_agent_id TEXT;

ALTER TABLE task_interactions
    ADD COLUMN sub_agent_turn INTEGER
    CONSTRAINT task_interactions_sub_agent_turn_positive CHECK (sub_agent_turn >= 1)
    CONSTRAINT task_interactions_sub_agent_origin_consistent
        CHECK ((sub_agent_id IS NULL) = (sub_agent_turn IS NULL));
