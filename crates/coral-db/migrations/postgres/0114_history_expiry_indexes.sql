-- Serves History Expiry's bytewise keyset selection over Task groups and
-- terminal Program Runs.
--
-- SQLx runs each step in a transaction, where `CONCURRENTLY` cannot run.
-- `lock_timeout` makes the step fail instead of queueing writes behind a lock
-- it cannot get; it does not bound the build.
-- squawk-ignore-file require-concurrent-index-creation
SET LOCAL lock_timeout = '5s';

CREATE INDEX idx_task_records_last_activity
    ON task_records (last_activity_at_unix_nanos, id COLLATE "C");

CREATE INDEX idx_program_run_records_terminal_expiry
    ON program_run_records (terminal_at_unix_nanos, id COLLATE "C")
    WHERE terminal_at_unix_nanos IS NOT NULL;
