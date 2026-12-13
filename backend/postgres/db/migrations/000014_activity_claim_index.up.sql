-- Replace the partial activity-claim index with a full (queue, id) index.
--
-- The partial index from 000013 (WHERE locked_until IS NULL) cannot serve the
-- claim predicate:
--     WHERE (locked_until IS NULL OR locked_until < $1) AND queue IN (...)
-- Postgres only uses a partial index when the query predicate *implies* the
-- index predicate; the OR admits expired leases (locked_until < $1), which the
-- index excludes, so the planner falls back to idx_activities_locked_until_queue
-- (leading column locked_until), which cannot satisfy ORDER BY id LIMIT n
-- without a sort — on the hottest query in the system.
--
-- A full (queue, id) index has no predicate to imply: the claim condition
-- becomes a plain filter on top of an index scan that already provides the
-- FIFO (queue, id) ordering the claim relies on. The workflow counterpart
-- (idx_instances_claim) is unaffected: its partial predicate
-- (state = 0 AND completed_at IS NULL) is a conjunct of the workflow claim
-- query, so it is implied and remains usable.
--
-- Plain CREATE INDEX (not CONCURRENTLY) matches the existing migrations; it
-- takes a brief lock on activities, which is acceptable for this library's
-- deployment model.

DROP INDEX IF EXISTS idx_activities_claim;
CREATE INDEX idx_activities_claim ON activities (queue, id);
