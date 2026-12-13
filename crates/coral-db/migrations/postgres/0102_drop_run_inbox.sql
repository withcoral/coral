-- squawk-ignore-file ban-drop-table
-- Drops the retired Run Inbox table.
--
-- Nothing else names `program_run_inbox`: no foreign key refers to it, and it
-- has no view. It refers to `program_run_records`, so on Postgres dropping it
-- takes an `ACCESS EXCLUSIVE` lock on `program_run_records` until this step
-- commits; `lock_timeout` bounds that wait to five seconds.
-- rolling-upgrade: unused since step 0087, in v1.11.0. Coral stopped reading and writing program_run_inbox.
SET LOCAL lock_timeout = '5s';

DROP TABLE program_run_inbox;
