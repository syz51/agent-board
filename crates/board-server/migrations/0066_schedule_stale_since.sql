-- Track when an actively reporting host first stops reporting a `(host, source)`
-- schedule inventory so retired sources (such as legacy T3 `scheduled-task:*` rows)
-- are automatically pruned after an active-host observation grace window
-- (agent-board-1239).

ALTER TABLE scheduled_jobs ADD COLUMN stale_since INTEGER;
