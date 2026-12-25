-- Per-board post-merge deploy handling (`auto` default | `manual` merge-only).
ALTER TABLE boards ADD COLUMN deploy_mode TEXT NOT NULL DEFAULT 'auto';
