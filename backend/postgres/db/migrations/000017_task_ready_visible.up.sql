-- Only signal task-ready when the inserted row is claimable right away.
--
-- The 000011 trigger notified on every insert, including timer and retry events
-- whose visible_at is in the future. Those wake-ups could not find work, so the
-- poller backed off again - and nothing signalled when the row actually became
-- visible. Workers now report their next due time and sleep until then; this
-- trigger keeps only the wake-ups that can succeed (new signals, immediate
-- workflow tasks, fresh activities).
CREATE OR REPLACE FUNCTION notify_task_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.visible_at IS NULL OR NEW.visible_at <= now() THEN
    PERFORM pg_notify('go_workflows_task_ready', '');
  END IF;
  RETURN NULL;
END;
$$;
