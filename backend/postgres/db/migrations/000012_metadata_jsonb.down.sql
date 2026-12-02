DROP INDEX IF EXISTS idx_instances_metadata_gin;

ALTER TABLE instances
  ALTER COLUMN metadata TYPE bytea
  USING CASE WHEN metadata IS NULL THEN NULL ELSE convert_to(metadata::text, 'UTF8') END;
