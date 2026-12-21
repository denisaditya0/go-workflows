-- Persist in-flight activity progress and the time of the last heartbeat.
--
-- heartbeat_details holds the last value passed to activity.Heartbeat, so
-- operators can inspect progress while an activity is running (and a future
-- release can replay it into a retry). heartbeat_at lets tooling distinguish a
-- live worker from one that stopped heartbeating.
--
-- Both columns are nullable and unused until the activity calls
-- activity.Heartbeat, so existing rows and workflows are unaffected.

ALTER TABLE activities ADD COLUMN IF NOT EXISTS heartbeat_at timestamptz NULL;
ALTER TABLE activities ADD COLUMN IF NOT EXISTS heartbeat_details bytea NULL;
