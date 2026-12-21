-- Restore the partial activity-claim index from 000013.
DROP INDEX IF EXISTS idx_activities_claim;
CREATE INDEX idx_activities_claim ON activities (queue, id) WHERE locked_until IS NULL;
