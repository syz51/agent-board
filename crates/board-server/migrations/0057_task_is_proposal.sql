-- First-class typed proposal status (`tasks.is_proposal`), backfilled from existing
-- non-feedback tasks whose body or title starts with `Proposal:` (case-insensitive).
ALTER TABLE tasks ADD COLUMN is_proposal INTEGER NOT NULL DEFAULT 0 CHECK (is_proposal IN (0, 1));

UPDATE tasks
SET is_proposal = 1
WHERE NOT EXISTS (SELECT 1 FROM feedback f WHERE f.task = tasks.id)
  AND (
      LOWER(SUBSTR(LTRIM(body, ' ' || char(9) || char(10) || char(13)), 1, 9)) = 'proposal:'
      OR LOWER(SUBSTR(LTRIM(title, ' ' || char(9) || char(10) || char(13)), 1, 9)) = 'proposal:'
  );

-- Pending proposals are not ready work; clear stale ready_at on newly backfilled
-- open auto=0 proposals (e.g. title-prefixed proposals that previously landed ready=true).
UPDATE tasks
SET ready_at = NULL
WHERE is_proposal = 1 AND status = 'open' AND auto = 0;

CREATE INDEX IF NOT EXISTS tasks_open_proposals
    ON tasks (board, priority, number)
    WHERE status = 'open' AND auto = 0 AND is_proposal = 1;
