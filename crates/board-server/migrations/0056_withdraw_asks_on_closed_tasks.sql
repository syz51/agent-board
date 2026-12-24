-- Withdraw any existing open asks attached to already-closed (`done` or `dropped`) tasks,
-- recording a durable `ask_withdrawn` audit event per ask per the Trail Rule (agent-board-988).
INSERT INTO events (at, board, actor, type, task, payload)
SELECT
    CAST(unixepoch('subsec') * 1000 AS INTEGER),
    a.board,
    'server',
    'ask_withdrawn',
    a.task,
    json_object(
        'id', a.id,
        'auto', json('true'),
        'cause', CASE t.status
            WHEN 'done' THEN 'task_done_backfill'
            ELSE 'task_dropped_backfill'
        END,
        'task_status', t.status,
        'reason', 'backfill: task ' || t.id || ' is already ' || t.status
    )
FROM asks a
JOIN tasks t ON t.id = a.task
WHERE a.status = 'open'
  AND t.status IN ('done', 'dropped')
ORDER BY a.id;

UPDATE asks
SET status = 'withdrawn'
WHERE status = 'open'
  AND task IN (SELECT id FROM tasks WHERE status IN ('done', 'dropped'));
