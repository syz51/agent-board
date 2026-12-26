-- Partial index for bounded quota auto-resume queries
-- (`GET /v1/agents?state=ended&has_paused_until=true`).
CREATE INDEX IF NOT EXISTS agents_state_paused_until ON agents (state, paused_until)
    WHERE paused_until IS NOT NULL;
