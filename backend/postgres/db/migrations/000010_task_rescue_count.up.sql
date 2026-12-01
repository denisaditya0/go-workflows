-- Counts consecutive workflow-task claims that began after the previous lease had
-- expired without the task completing — i.e. the worker that held it crashed or was
-- interrupted instead of returning an error. Unlike task_failure_count (graceful
-- Execute errors), this catches hard-crash loops that never return. Reset to 0 on
-- completion and used, with MaxWorkflowTaskAttempts, to quarantine a stuck instance.
ALTER TABLE instances ADD COLUMN task_rescue_count integer NOT NULL DEFAULT 0;
