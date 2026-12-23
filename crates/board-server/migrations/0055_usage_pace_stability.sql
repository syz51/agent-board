-- Record each sample's weekly window reset timestamp so burn-rate projections
-- stay scoped to the active window, and preserve per-(window, day) pace anchors
-- across resets_at rounding jitter and transient replica flaps.
ALTER TABLE usage_bucket_samples ADD COLUMN seven_day_resets_at INTEGER;

CREATE TABLE usage_bucket_anchors (
    provider TEXT NOT NULL,
    account TEXT NOT NULL,
    resets_at INTEGER NOT NULL,
    day_start INTEGER NOT NULL,
    anchor_pct REAL NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (provider, account, resets_at, day_start)
) STRICT;

INSERT OR IGNORE INTO usage_bucket_anchors (
    provider,
    account,
    resets_at,
    day_start,
    anchor_pct,
    updated_at
)
SELECT
    provider,
    account,
    seven_day_resets_at,
    anchor_day_start,
    anchor_pct,
    COALESCE(read_at, anchor_day_start)
FROM usage_buckets
WHERE seven_day_resets_at IS NOT NULL
  AND anchor_day_start IS NOT NULL
  AND anchor_pct IS NOT NULL;
