-- State tracking for opt-in auto-filing of board-feedback on repeated scheduled-job
-- failures / online overdue jobs and continuously firing external alerts (agent-board-776).

ALTER TABLE scheduled_jobs ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scheduled_jobs ADD COLUMN failure_filed_streak INTEGER NOT NULL DEFAULT 0;
ALTER TABLE scheduled_jobs ADD COLUMN overdue_filed_at INTEGER;

CREATE TABLE external_alert_state (
    reporter_host TEXT NOT NULL,
    collector TEXT NOT NULL,
    signature TEXT NOT NULL,
    alert_name TEXT NOT NULL,
    target_host TEXT NOT NULL,
    severity TEXT NOT NULL,
    summary TEXT NOT NULL,
    source TEXT,
    first_firing_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    last_filed_at INTEGER,
    PRIMARY KEY (reporter_host, collector, signature)
) STRICT;

CREATE INDEX external_alert_state_signature ON external_alert_state (signature);
