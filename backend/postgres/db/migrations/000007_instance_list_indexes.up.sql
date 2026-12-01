-- Backs the keyset-paginated instance list (diag.Backend.GetWorkflowInstancesFiltered),
-- which orders by (created_at DESC, instance_id DESC). Without this index that query
-- sorts the whole table on every page; with it the ORDER BY ... LIMIT becomes a bounded
-- index range scan.
--
-- Column order matches the query's ORDER BY exactly so Postgres can satisfy the sort
-- directly from the index and stop after LIMIT rows instead of materializing/sorting
-- the full result set.
CREATE INDEX IF NOT EXISTS idx_instances_created_at_instance_id
  ON instances (created_at DESC, instance_id DESC);
