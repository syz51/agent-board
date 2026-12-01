-- User-only per-board exemption from the account weekly usage reserve and pace throttling (agent-board-863).
ALTER TABLE boards ADD COLUMN reserve_exempt INTEGER NOT NULL DEFAULT 0;
