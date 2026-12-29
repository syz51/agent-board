-- Per-board capability requirements enforced alongside task-level requires during dispatch (agent-board-1151).
ALTER TABLE boards ADD COLUMN requires_json TEXT;
