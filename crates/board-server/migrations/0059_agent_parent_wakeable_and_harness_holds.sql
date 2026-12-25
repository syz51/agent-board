-- Generic delegation lineage, explicit wakeability, and multi-harness list holds
-- (Phase 2B of T3 decoupling, agent-board-1050).

-- 1. First-class indexed parent_agent column on agents, backfilled from legacy
--    native_ids["t3_parent"] so delegation CTEs work identically for any harness in
--    O(log N) without hardcoded 't3:' prefixing or JSON extraction.
ALTER TABLE agents ADD COLUMN parent_agent TEXT;

UPDATE agents
SET parent_agent = 't3:' || trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT))
WHERE parent_agent IS NULL
  AND typeof(json_extract(native_ids, '$.t3_parent')) = 'text'
  AND trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT)) != ''
  AND length(trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT))) <= 256
  AND instr(trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT)), char(0)) = 0
  AND trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT)) NOT GLOB '*[^A-Za-z0-9._:%-]*'
  AND ('t3:' || trim(CAST(json_extract(native_ids, '$.t3_parent') AS TEXT))) != id;

CREATE INDEX agents_parent_agent ON agents (parent_agent);
DROP INDEX IF EXISTS agents_t3_parent;

-- 2. Explicit wakeable capability flag on agents, backfilled to 1 for existing T3 threads.
ALTER TABLE agents ADD COLUMN wakeable INTEGER NOT NULL DEFAULT 0;

UPDATE agents
SET wakeable = 1
WHERE substr(id, 1, 3) = 't3:';

-- 3. Generalize telegram_t3_holds into telegram_harness_holds keyed by
--    (device, harness, project), preserving all active T3 hold spells and sent_at state.
CREATE TABLE telegram_harness_holds (
    device TEXT NOT NULL REFERENCES devices(name) ON DELETE CASCADE,
    harness TEXT NOT NULL DEFAULT 't3',
    project TEXT NOT NULL,
    error TEXT NOT NULL,
    since INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    sent_at INTEGER,
    PRIMARY KEY (device, harness, project)
) STRICT;

INSERT INTO telegram_harness_holds (device, harness, project, error, since, last_seen, sent_at)
SELECT device, 't3', project, error, since, last_seen, sent_at
FROM telegram_t3_holds;

DROP TABLE telegram_t3_holds;
