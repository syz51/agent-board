-- Sustained T3 thread-listing hold alerts (agent-board-582): one row per (device, project)
-- that a device daemon currently cannot list in T3. `since` is when the server first saw
-- that project unlisted in the current spell; `last_seen` tracks the latest heartbeat
-- reporting it; `sent_at` is set once the Telegram alert for this spell is sent so daemon
-- and server restarts send no second alert. A heartbeat from the device that lists the
-- project again (or removes it from config.toml) deletes the row and ends the spell.
CREATE TABLE telegram_t3_holds (
    device TEXT NOT NULL REFERENCES devices(name) ON DELETE CASCADE,
    project TEXT NOT NULL,
    error TEXT NOT NULL,
    since INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    sent_at INTEGER,
    PRIMARY KEY (device, project)
) STRICT;
