-- Convert opaque workflow metadata to jsonb so it can be queried and indexed (e.g. the
-- diag InstanceFilter.Metadata containment filter). Values are JSON written by the
-- engine; NULL and empty values become NULL.
ALTER TABLE instances
  ALTER COLUMN metadata TYPE jsonb
  USING CASE
    WHEN metadata IS NULL THEN NULL
    WHEN length(metadata) = 0 THEN NULL
    ELSE convert_from(metadata, 'UTF8')::jsonb
  END;

CREATE INDEX IF NOT EXISTS idx_instances_metadata_gin
  ON instances USING gin (metadata jsonb_path_ops);
