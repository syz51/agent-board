-- Track when devices.free_units was last refreshed (by heartbeat or dispatch/claim)
-- separately from heartbeat_at so staleness stays heartbeat-driven while load spreading
-- never double-subtracts runs already reflected in free_units.
ALTER TABLE devices ADD COLUMN free_units_updated_at INTEGER;
UPDATE devices SET free_units_updated_at = heartbeat_at
WHERE heartbeat_at IS NOT NULL AND free_units IS NOT NULL;
