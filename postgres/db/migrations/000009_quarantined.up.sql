-- Marks an instance that was quarantined (failed) because its workflow tasks kept
-- failing to execute, as opposed to an ordinary workflow failure. Lets the diag API
-- and UI filter/see dead-lettered instances like a job queue's "discarded" state.
ALTER TABLE instances ADD COLUMN quarantined boolean NOT NULL DEFAULT false;
