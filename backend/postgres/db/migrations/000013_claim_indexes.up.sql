-- Indexes backing the batch claim queries (GetWorkflowTasks / GetActivityTasks),
-- the stats aggregations, and the diag workflow-name substring filter.
--
-- Batched claims select candidates by queue and stop at LIMIT, ordering by id for
-- FIFO fairness, so the queue + id prefix is the useful access path.

-- Claimable workflow instances: active (state = 0) and not yet completed. Partial
-- so the index holds only unfinished work, not terminal history.
CREATE INDEX IF NOT EXISTS idx_instances_claim
  ON instances (queue, id)
  WHERE state = 0 AND completed_at IS NULL;

-- Claimable activities. The common case is an unlocked task; expired leases are
-- rare and still served by idx_activities_locked_until_queue.
CREATE INDEX IF NOT EXISTS idx_activities_claim
  ON activities (queue, id)
  WHERE locked_until IS NULL;

-- Backs GetStats' "SELECT queue, COUNT(*) FROM activities GROUP BY queue".
CREATE INDEX IF NOT EXISTS idx_activities_queue
  ON activities (queue);

-- Trigram index for the workflow_name ILIKE '%substring%' filter used by the
-- instance list. pg_trgm is an extension and may be unavailable (missing contrib
-- files or insufficient privileges), so the migration must not fail if it cannot
-- be created: the index is optional and created only when the extension exists.
DO $$
BEGIN
    EXECUTE 'CREATE EXTENSION IF NOT EXISTS pg_trgm';
EXCEPTION
    WHEN insufficient_privilege OR feature_not_supported OR undefined_file THEN
        RAISE NOTICE 'pg_trgm unavailable; skipping workflow_name trigram index';
END $$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS idx_instances_workflow_name_trgm ON instances USING gin (workflow_name gin_trgm_ops)';
    END IF;
END $$;
