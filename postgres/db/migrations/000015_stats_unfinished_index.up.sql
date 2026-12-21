-- Backs GetStats' active-instance count:
--     SELECT COUNT(*) FROM instances WHERE completed_at IS NULL
--
-- Without this index the count is a full table scan of instances on every
-- stats call (the diag/dashboard UI polls it). The partial predicate matches
-- the query exactly, so Postgres can satisfy the count with an index-only
-- scan over just the unfinished rows instead of scanning the whole table —
-- including terminal history that retention has not yet removed.
--
-- Plain CREATE INDEX (not CONCURRENTLY) matches the existing migrations; it
-- takes a brief lock on instances, which is acceptable for this library's
-- deployment model.

CREATE INDEX IF NOT EXISTS idx_instances_unfinished
  ON instances (id)
  WHERE completed_at IS NULL;
