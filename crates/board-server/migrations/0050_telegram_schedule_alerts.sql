-- Opt-in per-category Telegram alerts for repeated scheduled-job failures and overdue jobs
-- (agent-board-760): tracks consecutive unhealthy reports on `scheduled_jobs` and records
-- each sent alert in `telegram_schedule_alerts` so ongoing incidents are deduplicated until
-- the job recovers.

ALTER TABLE scheduled_jobs ADD COLUMN unhealthy_reports INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scheduled_jobs ADD COLUMN unhealthy_since INTEGER;

CREATE TABLE telegram_schedule_alerts (
    job_key TEXT PRIMARY KEY REFERENCES scheduled_jobs(job_key) ON DELETE CASCADE,
    unhealthy_since INTEGER NOT NULL,
    sent_at INTEGER NOT NULL
) STRICT;
