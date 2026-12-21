-- Restore the unconditional insert notification from 000011.
CREATE OR REPLACE FUNCTION notify_task_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('go_workflows_task_ready', '');
  RETURN NULL;
END;
$$;
