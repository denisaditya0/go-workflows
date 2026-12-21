DROP TRIGGER IF EXISTS trg_pending_events_task_ready ON pending_events;
DROP TRIGGER IF EXISTS trg_activities_task_ready ON activities;
DROP FUNCTION IF EXISTS notify_task_ready();
