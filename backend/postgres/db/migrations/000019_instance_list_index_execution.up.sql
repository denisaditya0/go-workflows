-- The instance list pages over (created_at DESC, instance_id DESC,
-- execution_id DESC). The 000007 index stops at instance_id, so equal
-- created_at + instance_id rows (repeated instance IDs across ContinueAsNew)
-- could not be ordered or paginated deterministically. Replace it with the
-- three-column form, which also serves the two-column prefix.
DROP INDEX IF EXISTS idx_instances_created_at_instance_id;

CREATE INDEX IF NOT EXISTS idx_instances_created_at_instance_id_execution_id
  ON instances (created_at DESC, instance_id DESC, execution_id DESC);
