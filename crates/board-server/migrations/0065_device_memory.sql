-- Persist latest live OS memory and pressure snapshot reported by device heartbeats
-- and pull-dispatch claims (agent-board-1212).
ALTER TABLE devices ADD COLUMN memory_json TEXT;
