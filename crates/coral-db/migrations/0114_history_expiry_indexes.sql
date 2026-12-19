CREATE INDEX idx_task_records_last_activity
    ON task_records (last_activity_at_unix_nanos, id);

CREATE INDEX idx_program_run_records_terminal_expiry
    ON program_run_records (terminal_at_unix_nanos, id)
    WHERE terminal_at_unix_nanos IS NOT NULL;
