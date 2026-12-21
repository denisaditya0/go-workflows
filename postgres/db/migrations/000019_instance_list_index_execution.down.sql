DROP INDEX IF EXISTS idx_instances_created_at_instance_id_execution_id;

CREATE INDEX IF NOT EXISTS idx_instances_created_at_instance_id
  ON instances (created_at DESC, instance_id DESC);
