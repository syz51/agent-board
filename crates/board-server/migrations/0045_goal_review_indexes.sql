-- Partial and composite indexes for `latest_board_goal_review_times` in `dispatch::claim`:
-- 1. `events_board_goal_updated` eliminates scanning every `board_updated` event via `events_type`.
-- 2. `notes_goal_review_task_at` eliminates scanning every `decision` note across all boards.
-- 3. `runs_board_kind_state_ended` scopes goal/curate run lookups by `(board, kind)`.
CREATE INDEX IF NOT EXISTS events_board_goal_updated ON events (board, at)
    WHERE type = 'board_updated' AND json_extract(payload, '$.kind') = 'goal';
CREATE INDEX IF NOT EXISTS notes_goal_review_kind_at ON notes (kind, at DESC, task)
    WHERE kind = 'decision' AND substr(lower(ltrim(text)), 1, 12) = 'goal review:';
CREATE INDEX IF NOT EXISTS runs_board_kind_state_ended ON runs (board, kind, state, ended_at);
