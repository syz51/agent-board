-- Partial expression index for per-run event lookups (e.g. resumed_after_terminal_run)
-- and composite index for board-scoped run history queries in dispatch/claim.
CREATE INDEX IF NOT EXISTS events_run_id ON events (json_extract(payload, '$.run_id'))
    WHERE json_extract(payload, '$.run_id') IS NOT NULL;
CREATE INDEX IF NOT EXISTS runs_board_kind_state_ended ON runs (board, kind, state, ended_at);
