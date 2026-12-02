-- Advisory task-ready notifications for opted-in workers. Inserts into the work
-- tables fire pg_notify so a worker can poll immediately instead of waiting for the
-- next poll interval. Notifications are delivered after commit; over-notifying is
-- harmless because workers still poll and may find nothing.
CREATE OR REPLACE FUNCTION notify_task_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('go_workflows_task_ready', '');
  RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_pending_events_task_ready ON pending_events;
CREATE TRIGGER trg_pending_events_task_ready
  AFTER INSERT ON pending_events
  FOR EACH ROW EXECUTE FUNCTION notify_task_ready();

DROP TRIGGER IF EXISTS trg_activities_task_ready ON activities;
CREATE TRIGGER trg_activities_task_ready
  AFTER INSERT ON activities
  FOR EACH ROW EXECUTE FUNCTION notify_task_ready();
