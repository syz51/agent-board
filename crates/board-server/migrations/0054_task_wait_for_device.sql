-- Server-tracked device-online wait condition so tasks waiting on a sleeping/offline
-- device park without filing a manual ask_user and auto-resume when that device heartbeats online.
ALTER TABLE tasks ADD COLUMN wait_for_device TEXT;
ALTER TABLE tasks ADD COLUMN wait_resume_status TEXT;

CREATE INDEX tasks_wait_for_device ON tasks (wait_for_device) WHERE wait_for_device IS NOT NULL;
