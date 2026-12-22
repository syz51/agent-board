-- Extend `task_search` with Han-tokenized, script-folded columns (`title_han`, `body_han`,
-- `notes_han`) populated via the deterministic `han_index(...)` SQL scalar function so
-- 1-, 2-, and multi-character Chinese words match inside longer Han runs and across
-- Traditional/Simplified scripts, while keeping the raw `id`, `title`, `body`, and `notes`
-- columns unchanged for Latin search, ranking, and snippets.

DROP TRIGGER IF EXISTS task_search_task_insert;
DROP TRIGGER IF EXISTS task_search_task_update;
DROP TRIGGER IF EXISTS task_search_task_delete;
DROP TRIGGER IF EXISTS task_search_note_insert;
DROP TRIGGER IF EXISTS task_search_note_update;
DROP TRIGGER IF EXISTS task_search_note_delete;

DROP TABLE task_search;

CREATE VIRTUAL TABLE task_search USING fts5 (
    id, title, body, notes, title_han, body_han, notes_han,
    tokenize = 'porter unicode61'
);

INSERT OR IGNORE INTO task_search_docs (task) SELECT id FROM tasks ORDER BY rowid;

INSERT INTO task_search (rowid, id, title, body, notes, title_han, body_han, notes_han)
SELECT d.doc,
       t.id,
       t.title,
       concat_ws(char(10), t.body, t.acceptance, t.summary, t.blocked_reason),
       coalesce((SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = t.id), ''),
       han_index(t.title),
       han_index(concat_ws(char(10), t.body, t.acceptance, t.summary, t.blocked_reason)),
       han_index(coalesce((SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = t.id), ''))
FROM tasks t JOIN task_search_docs d ON d.task = t.id;

CREATE TRIGGER task_search_task_insert AFTER INSERT ON tasks BEGIN
    INSERT INTO task_search_docs (task) VALUES (new.id);
    INSERT INTO task_search (rowid, id, title, body, notes, title_han, body_han, notes_han)
    VALUES (
        (SELECT doc FROM task_search_docs WHERE task = new.id),
        new.id,
        new.title,
        concat_ws(char(10), new.body, new.acceptance, new.summary, new.blocked_reason),
        '',
        han_index(new.title),
        han_index(concat_ws(char(10), new.body, new.acceptance, new.summary, new.blocked_reason)),
        ''
    );
END;

CREATE TRIGGER task_search_task_update
AFTER UPDATE OF title, body, acceptance, summary, blocked_reason ON tasks
WHEN old.title IS NOT new.title OR old.body IS NOT new.body
    OR old.acceptance IS NOT new.acceptance OR old.summary IS NOT new.summary
    OR old.blocked_reason IS NOT new.blocked_reason
BEGIN
    UPDATE task_search
    SET title = new.title,
        body = concat_ws(char(10), new.body, new.acceptance, new.summary, new.blocked_reason),
        title_han = han_index(new.title),
        body_han = han_index(concat_ws(char(10), new.body, new.acceptance, new.summary, new.blocked_reason))
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = new.id);
END;

CREATE TRIGGER task_search_task_delete AFTER DELETE ON tasks BEGIN
    DELETE FROM task_search
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = old.id);
    DELETE FROM task_search_docs WHERE task = old.id;
END;

CREATE TRIGGER task_search_note_insert AFTER INSERT ON notes BEGIN
    UPDATE task_search
    SET notes = coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = new.task), ''),
        notes_han = han_index(coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = new.task), ''))
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = new.task);
END;

CREATE TRIGGER task_search_note_update AFTER UPDATE OF text, task ON notes BEGIN
    UPDATE task_search
    SET notes = coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = old.task), ''),
        notes_han = han_index(coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = old.task), ''))
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = old.task);
    UPDATE task_search
    SET notes = coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = new.task), ''),
        notes_han = han_index(coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = new.task), ''))
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = new.task);
END;

CREATE TRIGGER task_search_note_delete AFTER DELETE ON notes BEGIN
    UPDATE task_search
    SET notes = coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = old.task), ''),
        notes_han = han_index(coalesce(
            (SELECT group_concat(n.text, char(10)) FROM notes n WHERE n.task = old.task), ''))
    WHERE rowid = (SELECT doc FROM task_search_docs WHERE task = old.task);
END;
