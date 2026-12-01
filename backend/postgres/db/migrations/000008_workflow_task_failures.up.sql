-- Tracks consecutive workflow-task execution failures per instance so a workflow
-- that keeps failing before it can produce a result (e.g. executor construction,
-- metadata/propagator, or replay errors) can be quarantined instead of retried
-- forever. Reset to 0 whenever a workflow task completes successfully.
ALTER TABLE instances ADD COLUMN task_failure_count integer NOT NULL DEFAULT 0;
