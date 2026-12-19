-- The retention sweep deletes finished instances oldest-first:
--   WHERE completed_at < $1 ORDER BY completed_at, id LIMIT $2
-- The existing indexes lead with completed_at only as part of a wider claim
-- index, so the ORDER BY fell back to sorting. This partial index serves the
-- range scan and the order in one pass.
CREATE INDEX IF NOT EXISTS idx_instances_completed_at_id
  ON instances (completed_at, id)
  WHERE completed_at IS NOT NULL;
