-- Drops the retired Run Inbox table, which no change and no read of a Run has
-- used since step 0087. The Postgres half of this step bounds its wait for a
-- lock and names that step; Coral reads that name there for both databases.
DROP TABLE program_run_inbox;
