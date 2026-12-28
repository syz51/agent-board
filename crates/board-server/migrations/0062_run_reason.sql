-- Persist the failure, cancellation, orphan, and wait reason sent on run transitions
-- so `/v1/runs`, `board runs`, `board logs`, and `/runs/$id` surface why a run stopped
-- or waited without having to scan `events.payload`.
ALTER TABLE runs ADD COLUMN reason TEXT;
