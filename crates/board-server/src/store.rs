//! Loading rows into wire types, with the computed fields (`ready`, `owner_stale`, board
//! counts, the live coordinator).

use std::collections::{BTreeMap, HashMap, HashSet};

use board_proto::{
    Agent, AgentId, Ask, Board, BoardKind, BoardSlug, ChildTask, DeployMode, Event, EventType,
    Evidence, Handoff, Lease, Note, Priority, StatusCounts, Task, TaskDetail, TaskId, TaskOrigin,
    TaskSize, TaskStatus, Timestamp,
};
use rusqlite::types::ToSql;
use rusqlite::{OptionalExtension, Row, named_params, params};

use crate::db::{Ctx, parse_enum, parse_id, parse_json, ready_sql, ts};
use crate::error::{Result, not_found};

pub(crate) type NamedParams<'a> = Vec<(&'a str, &'a dyn ToSql)>;

/// Liveness facts about one agent.
#[derive(Debug, Clone)]
pub(crate) struct Seen {
    pub live: bool,
    pub last_seen: i64,
}

/// Whether `agent` is live: its device is not revoked (nor recreated after the agent
/// ended), and it was seen within the stale period, paused/ended while waiting for a
/// usage-limit reset still ahead, or linked to an active live managed run whose renewable
/// lease has not expired.
pub(crate) fn seen(cx: &Ctx<'_>, agent: &str) -> Result<Option<Seen>> {
    let sql = format!(
        "SELECT a.last_seen, a.state, a.paused_until, \
                EXISTS (SELECT 1 FROM runs r WHERE r.agent_id = a.id AND {}), \
                EXISTS (SELECT 1 FROM devices d WHERE d.name = a.device \
                        AND (d.revoked_at IS NOT NULL \
                             OR (a.state = 'ended' AND a.paused_until IS NULL \
                                 AND a.last_seen < d.created_at))) \
         FROM agents a WHERE a.id = :id",
        crate::ops::runs::LIVE_MANAGED_RUN
    );
    let now = cx.now_ms();
    let row = cx
        .db
        .prepare_cached(&sql)?
        .query_row(named_params! { ":id": agent, ":now": now }, |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, bool>(3)?,
                r.get::<_, bool>(4)?,
            ))
        })
        .optional()?;
    Ok(row.map(
        |(last_seen, state, paused_until, has_live_run, device_revoked)| Seen {
            live: !device_revoked && (live(cx, last_seen, &state, paused_until) || has_live_run),
            last_seen,
        },
    ))
}

/// Whether an agent with these columns is live (see [`seen`]).
pub(crate) fn live(cx: &Ctx<'_>, last_seen: i64, state: &str, paused_until: Option<i64>) -> bool {
    last_seen > cx.stale_cutoff()
        || (matches!(state, "paused" | "ended") && paused_until.is_some_and(|p| p > cx.now_ms()))
}

pub(crate) fn is_live(cx: &Ctx<'_>, agent: &str) -> Result<bool> {
    Ok(seen(cx, agent)?.is_some_and(|s| s.live))
}

pub(crate) fn handle_of(cx: &Ctx<'_>, agent: &str) -> Result<String> {
    Ok(cx
        .db
        .query_row("SELECT handle FROM agents WHERE id = ?1", [agent], |r| {
            r.get(0)
        })
        .optional()?
        .unwrap_or_else(|| agent.to_owned()))
}

// ---------------------------------------------------------------------------------------
// Tasks

const TASK_COLUMNS: &str = "t.id, t.board, t.parent, t.title, t.body, t.acceptance, t.status, \
     t.priority, t.blocked_reason, t.owner, t.auto, t.created_by, t.version, t.created_at, \
     t.updated_at, t.not_before, t.summary, \
     (SELECT a.handle FROM agents a WHERE a.id = t.owner), t.rank, \
     t.repo, t.weight, t.resource_units, t.requires_json, t.tolerations_json, \
     t.conflict_keys_json, t.affinity_json, t.preferred_runner, \
     t.origin, t.size, t.cooled_at, t.ready_at, t.expedited, t.wait_for_device, t.is_proposal";

/// Number of columns in [`TASK_COLUMNS`]; search queries append two snippet columns after it.
const TASK_COLUMN_COUNT: usize = 34;

/// List order over alias `t`: priority, then ranked tasks by rank, then the rest by number.
pub(crate) const LIST_ORDER: &str = "t.priority, t.rank IS NULL, t.rank, t.number, t.board";

fn task_row(r: &Row<'_>) -> rusqlite::Result<Task> {
    Ok(Task {
        id: parse_id(&r.get::<_, String>(0)?)?,
        board: parse_id(&r.get::<_, String>(1)?)?,
        parent: r
            .get::<_, Option<String>>(2)?
            .map(|p| parse_id(&p))
            .transpose()?,
        title: r.get(3)?,
        body: r.get(4)?,
        acceptance: r.get(5)?,
        status: parse_enum(&r.get::<_, String>(6)?)?,
        priority: parse_enum(&r.get::<_, String>(7)?)?,
        rank: r.get(18)?,
        blocked_reason: r.get(8)?,
        owner: r
            .get::<_, Option<String>>(9)?
            .map(|o| parse_id(&o))
            .transpose()?,
        owner_stale: false,
        proposal: false,
        is_proposal: Some(r.get(33)?),
        blockers: Vec::new(),
        ready: false,
        blockers_closed: false,
        not_before: r.get::<_, Option<i64>>(15)?.map(ts),
        auto: r.get(10)?,
        created_by: parse_id(&r.get::<_, String>(11)?)?,
        version: r.get(12)?,
        created_at: ts(r.get(13)?),
        updated_at: ts(r.get(14)?),
        feedback: None,
        summary: r.get(16)?,
        child_count: 0,
        owner_handle: r.get(17)?,
        snippet: None,
        any_word: false,
        dropped_words: Vec::new(),
        partial_matches: 0,
        partial_match_boards: Vec::new(),
        repo: r.get(19)?,
        weight: r
            .get::<_, Option<String>>(20)?
            .map(|w| parse_enum(&w))
            .transpose()?,
        resource_units: r.get(21)?,
        requires: r
            .get::<_, Option<String>>(22)?
            .map(|s| parse_json(&s))
            .transpose()?
            .unwrap_or_default(),
        tolerations: r
            .get::<_, Option<String>>(23)?
            .map(|s| parse_json(&s))
            .transpose()?
            .unwrap_or_default(),
        conflict_keys: r
            .get::<_, Option<String>>(24)?
            .map(|s| parse_json(&s))
            .transpose()?
            .unwrap_or_default(),
        affinity: r
            .get::<_, Option<String>>(25)?
            .map(|s| parse_json(&s))
            .transpose()?,
        preferred_runner: r.get(26)?,
        origin: Some(parse_enum::<TaskOrigin>(&r.get::<_, String>(27)?)?),
        size: r
            .get::<_, Option<String>>(28)?
            .map(|s| parse_enum::<TaskSize>(&s))
            .transpose()?,
        cooled_at: r.get::<_, Option<i64>>(29)?.map(ts),
        ready_at: r.get::<_, Option<i64>>(30)?.map(ts),
        report_count: 0,
        effective_priority: None,
        expedited: r.get(31)?,
        wait_for_device: r
            .get::<_, Option<String>>(32)?
            .map(|d| parse_id(&d))
            .transpose()?,
        claim_held: None,
    })
}

/// Marks around a found word in the text SQLite's `snippet` returns; stored text holds no
/// control characters.
const FOUND_START: char = '\u{1}';
const FOUND_END: char = '\u{2}';

fn format_fts_snippet(text: &str) -> Option<String> {
    if !text.contains(FOUND_START) {
        return None;
    }
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut open = false;
    let mut snippet: String = line
        .chars()
        .take(crate::search::SNIPPET_CHARS_MAX)
        .map(|c| match c {
            FOUND_START => {
                open = true;
                '['
            }
            FOUND_END => {
                open = false;
                ']'
            }
            c => c,
        })
        .collect();
    // The cut fell inside a found word: close its mark.
    if open {
        snippet.push(']');
    }
    Some(snippet)
}

/// A search result: the task, with the piece of its own text, or else of its notes, that
/// holds a found word. Words found only in the id or title need none: the line shows them.
fn found_task_row(r: &Row<'_>, han_terms: &[Vec<char>]) -> rusqlite::Result<Task> {
    let mut task = task_row(r)?;
    let body_fts: String = r.get(TASK_COLUMN_COUNT)?;
    if let Some(snippet) = format_fts_snippet(&body_fts) {
        task.snippet = Some(snippet);
        return Ok(task);
    }
    if !han_terms.is_empty() {
        let raw_body: String = r.get(TASK_COLUMN_COUNT + 2)?;
        if let Some(snippet) = crate::search::han_snippet(&raw_body, han_terms) {
            task.snippet = Some(snippet);
            return Ok(task);
        }
    }
    let notes_fts: String = r.get(TASK_COLUMN_COUNT + 1)?;
    if let Some(snippet) = format_fts_snippet(&notes_fts) {
        task.snippet = Some(snippet);
        return Ok(task);
    }
    if !han_terms.is_empty() {
        let raw_notes: String = r.get(TASK_COLUMN_COUNT + 3)?;
        if let Some(snippet) = crate::search::han_snippet(&raw_notes, han_terms) {
            task.snippet = Some(snippet);
        }
    }
    Ok(task)
}

/// How well a task's search document matches: lower is better. A word in the id or title
/// outweighs one in the task's own text, which outweighs one in its notes. Column weights
/// within one `bm25` do not do that: a score levels off with the word count and falls with
/// the document's length, so a short note would pass a long body. The place of the best
/// column sets a step (a `bm25` of columns that hold no word is 0, of others below 0), far
/// larger than any score, and the score orders the tasks of one step.
///
/// Whole-word matches sit in higher tiers (`-8M/-7M/-6M` when every search word matches
/// whole, `-5M/-4M/-3M` when some words of a multi-word search match whole) above
/// prefix-only matches (`-2M/-1M/0`), preserving id/title > body > notes within each tier.
///
/// Columns: `id, title, body, notes, title_han, body_han, notes_han`.
macro_rules! search_rank_tier {
    ($title:literal, $body:literal, $notes:literal) => {
        concat!(
            "(CASE ",
            "WHEN bm25(task_search, 1.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0) < 0 THEN ",
            $title,
            " ",
            "WHEN bm25(task_search, 0.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0) < 0 THEN ",
            $body,
            " ",
            "ELSE ",
            $notes,
            " END ",
            "+ bm25(task_search, 4.0, 4.0, 2.0, 1.0, 4.0, 2.0, 1.0))"
        )
    };
}

const SEARCH_RANK_PREFIX: &str = search_rank_tier!("-2000000.0", "-1000000.0", "0.0");
const SEARCH_RANK_EXACT_SOME: &str = search_rank_tier!("-5000000.0", "-4000000.0", "-3000000.0");
const SEARCH_RANK_EXACT_EVERY: &str = search_rank_tier!("-8000000.0", "-7000000.0", "-6000000.0");

const SEARCH_RANK_COALESCE_EVERY: &str = concat!(
    "COALESCE(exact_every.r, ",
    search_rank_tier!("-2000000.0", "-1000000.0", "0.0"),
    ")"
);
const SEARCH_RANK_COALESCE_EVERY_AND_SOME: &str = concat!(
    "COALESCE(exact_every.r, exact_any.r, ",
    search_rank_tier!("-2000000.0", "-1000000.0", "0.0"),
    ")"
);

/// The rank among tasks that hold only some of the words: the words a task holds, rare
/// ones above all, count before the column they are in, so there is no step. Whole-word
/// hits sit one step (`-1000000.0`) ahead of prefix-only hits.
const SEARCH_RANK_ANY: &str = "bm25(task_search, 4.0, 4.0, 2.0, 1.0, 4.0, 2.0, 1.0)";
const SEARCH_RANK_ANY_EXACT_BONUS: &str =
    "(-1000000.0 + bm25(task_search, 4.0, 4.0, 2.0, 1.0, 4.0, 2.0, 1.0))";
const SEARCH_RANK_ANY_WITH_EXACT: &str =
    "(COALESCE(exact_any.r, 0.0) + bm25(task_search, 4.0, 4.0, 2.0, 1.0, 4.0, 2.0, 1.0))";

const CTE_EXACT_EVERY: &str = concat!(
    "WITH exact_every AS MATERIALIZED (",
    "SELECT rowid AS doc, ",
    search_rank_tier!("-8000000.0", "-7000000.0", "-6000000.0"),
    " AS r FROM task_search WHERE task_search MATCH :match_exact_every) "
);
const CTE_EXACT_EVERY_AND_SOME: &str = concat!(
    "WITH exact_every AS MATERIALIZED (",
    "SELECT rowid AS doc, ",
    search_rank_tier!("-8000000.0", "-7000000.0", "-6000000.0"),
    " AS r FROM task_search WHERE task_search MATCH :match_exact_every), ",
    "exact_any AS MATERIALIZED (",
    "SELECT rowid AS doc, ",
    search_rank_tier!("-5000000.0", "-4000000.0", "-3000000.0"),
    " AS r FROM task_search WHERE task_search MATCH :match_exact_any) "
);
const CTE_ANY_EXACT: &str = "WITH exact_any AS MATERIALIZED (\
     SELECT rowid AS doc, \
            (-1000000.0 + bm25(task_search, 4.0, 4.0, 2.0, 1.0, 4.0, 2.0, 1.0)) AS r \
     FROM task_search WHERE task_search MATCH :match_exact_any) ";

const JOIN_EXACT_EVERY: &str = "LEFT JOIN exact_every ON exact_every.doc = task_search.rowid ";
const JOIN_EXACT_EVERY_AND_SOME: &str = "LEFT JOIN exact_every ON exact_every.doc = task_search.rowid \
     LEFT JOIN exact_any ON exact_any.doc = task_search.rowid ";
const JOIN_EXACT_ANY: &str = "LEFT JOIN exact_any ON exact_any.doc = task_search.rowid ";

/// Whole-word FTS5 queries used to lift exact word matches above prefix-only hits.
pub(crate) struct ExactMatch<'a> {
    /// Matches tasks holding every search word as a whole word.
    pub(crate) every: &'a str,
    /// For multi-word queries, matches tasks holding at least one search word as a whole
    /// word (distinct from `every`).
    pub(crate) any: Option<&'a str>,
}

/// How a search matches and ranks documents in `task_search`.
pub(crate) enum SearchSpec<'a> {
    Every {
        query: &'a str,
        exact: Option<ExactMatch<'a>>,
    },
    Any {
        query: &'a str,
        exact_any: Option<&'a str>,
    },
}

impl<'a> SearchSpec<'a> {
    /// SQL rank expression evaluated in both `ORDER BY` and `after` cursor predicates.
    pub(crate) fn rank_expr(&self) -> &'static str {
        match self {
            Self::Every { exact: None, .. } => SEARCH_RANK_PREFIX,
            Self::Every {
                exact: Some(ExactMatch { any: None, .. }),
                ..
            } => SEARCH_RANK_COALESCE_EVERY,
            Self::Every {
                exact: Some(ExactMatch { any: Some(_), .. }),
                ..
            } => SEARCH_RANK_COALESCE_EVERY_AND_SOME,
            Self::Any {
                exact_any: None, ..
            } => SEARCH_RANK_ANY,
            Self::Any {
                exact_any: Some(_), ..
            } => SEARCH_RANK_ANY_WITH_EXACT,
        }
    }

    fn cte_and_joins(&self) -> (&'static str, &'static str) {
        match self {
            Self::Every { exact: None, .. }
            | Self::Any {
                exact_any: None, ..
            } => ("", ""),
            Self::Every {
                exact: Some(ExactMatch { any: None, .. }),
                ..
            } => (CTE_EXACT_EVERY, JOIN_EXACT_EVERY),
            Self::Every {
                exact: Some(ExactMatch { any: Some(_), .. }),
                ..
            } => (CTE_EXACT_EVERY_AND_SOME, JOIN_EXACT_EVERY_AND_SOME),
            Self::Any {
                exact_any: Some(_), ..
            } => (CTE_ANY_EXACT, JOIN_EXACT_ANY),
        }
    }
}

/// Computes a single task's search rank under `spec`, returning `None` when the task does
/// not match the search. Produces the exact `f64` value used by [`load_tasks_found`] so
/// `after` pagination stays aligned across whole-word and prefix tiers.
pub(crate) fn search_task_rank(
    cx: &Ctx<'_>,
    spec: &SearchSpec<'_>,
    task_id: &str,
) -> Result<Option<f64>> {
    let Some(doc): Option<i64> = cx
        .db
        .prepare_cached("SELECT doc FROM task_search_docs WHERE task = ?1")?
        .query_row([task_id], |r| r.get(0))
        .optional()?
    else {
        return Ok(None);
    };
    let rank_for = |rank_sql: &str, query: &str| -> Result<Option<f64>> {
        let sql =
            format!("SELECT {rank_sql} FROM task_search WHERE task_search MATCH ?1 AND rowid = ?2");
        Ok(cx
            .db
            .prepare_cached(&sql)?
            .query_row(params![query, doc], |r| r.get(0))
            .optional()?)
    };
    match spec {
        SearchSpec::Every { query, exact } => {
            let Some(prefix_rank) = rank_for(SEARCH_RANK_PREFIX, query)? else {
                return Ok(None);
            };
            if let Some(exact) = exact {
                if let Some(r) = rank_for(SEARCH_RANK_EXACT_EVERY, exact.every)? {
                    return Ok(Some(r));
                }
                if let Some(any) = exact.any
                    && let Some(r) = rank_for(SEARCH_RANK_EXACT_SOME, any)?
                {
                    return Ok(Some(r));
                }
            }
            Ok(Some(prefix_rank))
        }
        SearchSpec::Any { query, exact_any } => {
            let Some(prefix_rank) = rank_for(SEARCH_RANK_ANY, query)? else {
                return Ok(None);
            };
            let bonus = match exact_any {
                Some(q) => rank_for(SEARCH_RANK_ANY_EXACT_BONUS, q)?.unwrap_or(0.0),
                None => 0.0,
            };
            Ok(Some(bonus + prefix_rank))
        }
    }
}

/// Loads tasks matching `filter` (SQL over alias `t`, may use `:now` and `:cutoff`), in
/// list order ([`LIST_ORDER`]).
pub(crate) fn load_tasks(cx: &Ctx<'_>, filter: &str, extra: &NamedParams<'_>) -> Result<Vec<Task>> {
    load_tasks_up_to(cx, filter, extra, None)
}

/// Like [`load_tasks`], the first `limit` of them when given.
pub(crate) fn load_tasks_up_to(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    limit: Option<usize>,
) -> Result<Vec<Task>> {
    let sql = format!(
        "SELECT {TASK_COLUMNS} FROM tasks t WHERE {filter} \
         ORDER BY {LIST_ORDER} LIMIT :limit"
    );
    query_tasks(cx, &sql, filter, extra, limit, task_row)
}

/// The tasks matching `filter` whose search document matches `spec`, best match first and
/// then in list order, each with its snippet.
pub(crate) fn load_tasks_found(
    cx: &Ctx<'_>,
    spec: &SearchSpec<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    limit: usize,
    han_terms: &[Vec<char>],
) -> Result<Vec<Task>> {
    let (cte, joins) = spec.cte_and_joins();
    let rank = spec.rank_expr();
    let raw_cols = if han_terms.is_empty() {
        ""
    } else {
        ", task_search.body, task_search.notes"
    };
    let sql = format!(
        "{cte}SELECT {TASK_COLUMNS}, \
                snippet(task_search, 2, char(1), char(2), '…', 12), \
                snippet(task_search, 3, char(1), char(2), '…', 12){raw_cols} \
         FROM task_search \
         JOIN task_search_docs d ON d.doc = task_search.rowid \
         JOIN tasks t ON t.id = d.task \
         {joins}WHERE task_search MATCH :match AND {filter} \
         ORDER BY {rank}, {LIST_ORDER} LIMIT :limit"
    );
    let mut params: NamedParams<'_> = Vec::with_capacity(extra.len() + 3);
    params.extend(extra.iter().copied());
    match spec {
        SearchSpec::Every { query, exact } => {
            params.push((":match", query));
            if let Some(exact) = exact {
                params.push((":match_exact_every", &exact.every));
                if let Some(any) = &exact.any {
                    params.push((":match_exact_any", any));
                }
            }
        }
        SearchSpec::Any { query, exact_any } => {
            params.push((":match", query));
            if let Some(any) = exact_any {
                params.push((":match_exact_any", any));
            }
        }
    }
    query_tasks(cx, &sql, filter, &params, Some(limit), |r| {
        found_task_row(r, han_terms)
    })
}

/// Summary of tasks that match some (but not all) words of a multi-word search.
pub(crate) struct PartialMatchSummary {
    pub count: u32,
    pub boards: Vec<BoardSlug>,
}

/// Counts tasks matching `filter` and `:match_any` that do NOT match `:match_every`,
/// grouped by board so callers learn both the total count and the distinct boards holding
/// partial matches in one query.
pub(crate) fn count_partial_matches(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    match_every: &str,
    match_any: &str,
) -> Result<PartialMatchSummary> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();
    let mut params: NamedParams<'_> = Vec::with_capacity(extra.len() + 4);
    params.push((":match_any", &match_any));
    params.push((":match_every", &match_every));
    if filter.contains(":now") {
        params.push((":now", &now));
    }
    if filter.contains(":cutoff") {
        params.push((":cutoff", &cutoff));
    }
    params.extend(extra.iter().copied());
    let sql = format!(
        "SELECT t.board, COUNT(*) \
         FROM task_search \
         JOIN task_search_docs d ON d.doc = task_search.rowid \
         JOIN tasks t ON t.id = d.task \
         WHERE task_search MATCH :match_any AND {filter} \
           AND d.doc NOT IN ( \
               SELECT rowid FROM task_search WHERE task_search MATCH :match_every \
           ) \
         GROUP BY t.board \
         ORDER BY t.board"
    );
    let mut stmt = cx.db.prepare_cached(&sql)?;
    let rows = stmt
        .query_map(params.as_slice(), |r| {
            let slug: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
            let n: i64 = r.get(1)?;
            Ok((slug, n))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut count: u32 = 0;
    let mut boards = Vec::with_capacity(rows.len());
    for (slug, n) in rows {
        let n = u32::try_from(n).unwrap_or(u32::MAX);
        if n > 0 {
            count = count.saturating_add(n);
            boards.push(slug);
        }
    }
    Ok(PartialMatchSummary { count, boards })
}

fn query_tasks(
    cx: &Ctx<'_>,
    sql: &str,
    filter: &str,
    extra: &NamedParams<'_>,
    limit: Option<usize>,
    row: impl FnMut(&Row<'_>) -> rusqlite::Result<Task>,
) -> Result<Vec<Task>> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();
    // A negative limit is no limit.
    let limit = limit.map_or(-1, |l| i64::try_from(l).unwrap_or(i64::MAX));
    let mut params: NamedParams<'_> = Vec::with_capacity(extra.len() + 3);
    params.push((":limit", &limit));
    if filter.contains(":now") {
        params.push((":now", &now));
    }
    if filter.contains(":cutoff") {
        params.push((":cutoff", &cutoff));
    }
    params.extend(extra.iter().copied());
    let mut stmt = cx.db.prepare_cached(sql)?;
    let tasks = stmt
        .query_map(params.as_slice(), row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    complete_tasks(cx, tasks)
}

/// The blockers of a batch of tasks, in blocker order. Every batch query binds its ids as
/// one JSON array read with `json_each`, so a batch is one statement whatever its size.
pub(crate) const BATCH_BLOCKERS: &str = "SELECT b.task, b.blocker, bt.status \
     FROM task_blockers b JOIN tasks bt ON bt.id = b.blocker \
     WHERE b.task IN (SELECT value FROM json_each(?1)) ORDER BY bt.number, bt.board";

/// How many children each of a batch of tasks has, along the `tasks_parent` index.
pub(crate) const BATCH_CHILD_COUNTS: &str = "SELECT parent, COUNT(*) FROM tasks \
     WHERE parent IN (SELECT value FROM json_each(?1)) GROUP BY parent";

/// Linked feedback report counts (direct feedback items, routed/duplicated links, duplicate
/// chains, and recurrences) across a batch of tasks in one query.
pub(crate) const BATCH_REPORT_COUNTS: &str = "WITH RECURSIVE linked(root, fb_task, depth) AS ( \
     SELECT j.value, f.task, 0 FROM json_each(?1) j JOIN feedback f ON f.task = j.value \
     UNION \
     SELECT j.value, f.task, 0 FROM json_each(?1) j \
       JOIN feedback f ON f.resolution_task = j.value AND f.resolution IN ('routed', 'duplicate') \
     UNION \
     SELECT l.root, f.task, l.depth + 1 FROM linked l \
       JOIN feedback f ON f.resolution = 'duplicate' AND f.resolution_task = l.fb_task \
       WHERE l.depth < 8 \
     UNION \
     SELECT l.root, f.task, l.depth + 1 FROM linked l \
       JOIN feedback f ON f.recurs = l.fb_task \
       WHERE l.depth < 8 \
     ) \
     SELECT l.root, COALESCE(SUM(f.reports), 0) \
     FROM (SELECT DISTINCT root, fb_task FROM linked) l \
     JOIN feedback f ON f.task = l.fb_task \
     GROUP BY l.root";

/// Minimum dependent priority (blocker Priority Inheritance) for a batch of tasks across
/// open/doing/review/blocked non-cooled dependents in one query.
pub(crate) const BATCH_DEPENDENT_PRIORITIES: &str = "WITH RECURSIVE deps(root, dep_id, depth) AS ( \
     SELECT b.blocker, b.task, 1 FROM task_blockers b \
       JOIN tasks dt ON dt.id = b.task \
       WHERE b.blocker IN (SELECT value FROM json_each(?1)) \
         AND dt.status IN ('open', 'doing', 'review', 'blocked') \
         AND dt.cooled_at IS NULL \
     UNION \
     SELECT d.root, b.task, d.depth + 1 FROM deps d \
       JOIN task_blockers b ON b.blocker = d.dep_id \
       JOIN tasks dt ON dt.id = b.task \
       WHERE d.depth < 8 \
         AND dt.status IN ('open', 'doing', 'review', 'blocked') \
         AND dt.cooled_at IS NULL \
     ) \
     SELECT d.root, MIN(dt.priority) FROM deps d \
     JOIN tasks dt ON dt.id = d.dep_id \
     GROUP BY d.root";

/// Fills in blockers, child counts, `owner_stale`, `ready`, `report_count`,
/// `effective_priority` and feedback, with one query for each across all of `tasks`.
fn complete_tasks(cx: &Ctx<'_>, mut tasks: Vec<Task>) -> Result<Vec<Task>> {
    if tasks.is_empty() {
        return Ok(tasks);
    }
    let ids = json_ids(tasks.iter().map(|t| t.id.as_str()));

    // Each task's blockers in blocker order, how many are neither done nor dropped, and
    // how many are dropped.
    let mut blockers: HashMap<String, (Vec<TaskId>, usize, usize)> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(BATCH_BLOCKERS)?;
    let mut rows = stmt.query([&ids])?;
    while let Some(r) = rows.next()? {
        let task: String = r.get(0)?;
        let blocker = parse_id(&r.get::<_, String>(1)?)?;
        let status: String = r.get(2)?;
        let entry = blockers.entry(task).or_insert_with(|| (Vec::new(), 0, 0));
        entry.0.push(blocker);
        entry.1 += usize::from(status != "done" && status != "dropped");
        entry.2 += usize::from(status == "dropped");
    }
    drop(rows);
    drop(stmt);

    let owners = json_ids(
        tasks
            .iter()
            .filter_map(|t| t.owner.as_ref().map(AgentId::as_str)),
    );
    let mut live_owners: HashSet<String> = HashSet::new();
    let owners_sql = format!(
        "SELECT a.id, a.last_seen, a.state, a.paused_until, \
                EXISTS (SELECT 1 FROM runs r WHERE r.agent_id = a.id AND {}), \
                EXISTS (SELECT 1 FROM devices d WHERE d.name = a.device \
                        AND (d.revoked_at IS NOT NULL \
                             OR (a.state = 'ended' AND a.paused_until IS NULL \
                                 AND a.last_seen < d.created_at))) \
         FROM agents a \
         WHERE a.id IN (SELECT value FROM json_each(:owners))",
        crate::ops::runs::LIVE_MANAGED_RUN
    );
    let now = cx.now_ms();
    let mut stmt = cx.db.prepare_cached(&owners_sql)?;
    let mut rows = stmt.query(named_params! { ":owners": &owners, ":now": now })?;
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        let has_live_run: bool = r.get(4)?;
        let device_revoked: bool = r.get(5)?;
        if !device_revoked
            && (live(cx, r.get(1)?, &r.get::<_, String>(2)?, r.get(3)?) || has_live_run)
        {
            live_owners.insert(id);
        }
    }
    drop(rows);
    drop(stmt);

    let child_counts: HashMap<String, u32> = cx
        .db
        .prepare_cached(BATCH_CHILD_COUNTS)?
        .query_map([&ids], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;

    let with_feedback: HashSet<String> = cx
        .db
        .prepare_cached(
            "SELECT task FROM feedback WHERE task IN (SELECT value FROM json_each(?1))",
        )?
        .query_map([&ids], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;

    let report_counts: HashMap<String, u32> = cx
        .db
        .prepare_cached(BATCH_REPORT_COUNTS)?
        .query_map([&ids], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;

    let dependent_priorities: HashMap<String, Priority> = cx
        .db
        .prepare_cached(BATCH_DEPENDENT_PRIORITIES)?
        .query_map([&ids], |r| {
            Ok((r.get(0)?, parse_enum::<Priority>(&r.get::<_, String>(1)?)?))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut feedback_by_task = crate::ops::feedback::load_batch(cx, &with_feedback)?;

    for task in &mut tasks {
        task.child_count = child_counts.get(task.id.as_str()).copied().unwrap_or(0);
        task.report_count = report_counts.get(task.id.as_str()).copied().unwrap_or(0);
        let eff = match dependent_priorities.get(task.id.as_str()).copied() {
            Some(dep) => task.priority.min(dep),
            None => task.priority,
        };
        task.effective_priority = Some(eff);
        let all_done = match blockers.remove(task.id.as_str()) {
            Some((ids, in_progress, dropped)) => {
                // Held by nothing that is still in progress. A blocked task stays blocked
                // when its last blocker is done, and a dropped blocker never counts as done.
                task.blockers_closed = in_progress == 0
                    && match task.status {
                        TaskStatus::Blocked => true,
                        TaskStatus::Open => dropped > 0,
                        _ => false,
                    };
                task.blockers = ids;
                in_progress == 0 && dropped == 0
            }
            None => true,
        };
        let owner_live = task
            .owner
            .as_ref()
            .is_some_and(|o| live_owners.contains(o.as_str()));
        task.owner_stale = task.owner.is_some() && !owner_live;
        let waiting = task.not_before.is_some_and(|at| at > cx.now);
        task.proposal = task.status == TaskStatus::Open
            && !task.auto
            && task.is_proposal.unwrap_or(false)
            && !with_feedback.contains(task.id.as_str());
        task.ready = task.status == TaskStatus::Open
            && task.cooled_at.is_none()
            && task.wait_for_device.is_none()
            && all_done
            && !owner_live
            && !waiting
            && !task.proposal;
        task.feedback = feedback_by_task.remove(task.id.as_str());
    }
    Ok(tasks)
}

/// Ids as one JSON array, for a batch query.
pub(crate) fn json_ids<'a>(ids: impl Iterator<Item = &'a str>) -> String {
    serde_json::to_string(&ids.collect::<Vec<_>>()).expect("strings serialize")
}

/// A task's evidence, oldest first.
pub(crate) fn load_evidence(cx: &Ctx<'_>, task: &str) -> Result<Vec<Evidence>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT kind, value, exit_code, agent, at FROM evidence WHERE task = ?1 ORDER BY id",
        )?
        .query_map([task], |r| {
            Ok(Evidence {
                kind: parse_enum(&r.get::<_, String>(0)?)?,
                value: r.get(1)?,
                exit_code: r.get(2)?,
                agent: parse_id(&r.get::<_, String>(3)?)?,
                at: ts(r.get(4)?),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(crate) fn find_task(cx: &Ctx<'_>, id: &TaskId) -> Result<Option<Task>> {
    Ok(load_tasks(cx, "t.id = :id", &vec![(":id", &id.as_str())])?
        .into_iter()
        .next())
}

pub(crate) fn get_task(cx: &Ctx<'_>, id: &TaskId) -> Result<Task> {
    find_task(cx, id)?.ok_or_else(|| {
        not_found(
            format!("task {id} does not exist"),
            format!(
                "check the id; task_list board={} lists its tasks",
                id.board()
            ),
        )
    })
}

pub(crate) fn task_detail(cx: &Ctx<'_>, id: &TaskId) -> Result<TaskDetail> {
    let task = get_task(cx, id)?;
    let notes = cx
        .db
        .prepare_cached("SELECT id, agent, kind, text, at FROM notes WHERE task = ?1 ORDER BY id")?
        .query_map([id.as_str()], |r| {
            Ok(Note {
                id: r.get(0)?,
                task: id.clone(),
                agent: parse_id(&r.get::<_, String>(1)?)?,
                kind: parse_enum(&r.get::<_, String>(2)?)?,
                text: r.get(3)?,
                at: ts(r.get(4)?),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let evidence = load_evidence(cx, id.as_str())?;
    let blocks = task_ids(
        cx,
        "SELECT b.task FROM task_blockers b JOIN tasks t ON t.id = b.task \
         WHERE b.blocker = ?1 ORDER BY t.number, t.board",
        id,
    )?;
    // Children with their statuses, loaded and completed as one batch; by id number.
    let mut child_tasks = load_tasks(cx, "t.parent = :parent", &vec![(":parent", &id.as_str())])?;
    child_tasks.sort_by_key(|t| t.id.number());
    let children = child_tasks.iter().map(|t| t.id.clone()).collect();
    let child_tasks = child_tasks
        .into_iter()
        .map(|t| ChildTask {
            id: t.id,
            title: t.title,
            status: t.status,
            ready: t.ready,
            owner: t.owner,
            owner_stale: t.owner_stale,
        })
        .collect();
    // Asks on this task, oldest first, so `task_show` shows open asks and user answers.
    let asks = load_asks(cx, "task = :task", &vec![(":task", &id.as_str())])?;
    // The newest events, oldest first; a cut history no longer starts with task_created.
    let mut history = latest_events(
        cx,
        "task = :task",
        &vec![(":task", &id.as_str())],
        0,
        TASK_HISTORY_LIMIT,
    )?;
    history.reverse();
    let named: HashSet<&str> = task
        .owner
        .iter()
        .chain([&task.created_by])
        .chain(notes.iter().map(|n| &n.agent))
        .chain(evidence.iter().map(|e| &e.agent))
        .chain(asks.iter().map(|a| &a.agent))
        .map(AgentId::as_str)
        .chain(history.iter().map(|e| e.actor.as_str()))
        .chain(
            task.feedback
                .iter()
                .filter_map(|f| f.resolution.as_ref())
                .map(|r| r.by.as_str()),
        )
        .collect();
    let mut handles = BTreeMap::new();
    for id in named
        .into_iter()
        .filter(|id| !matches!(*id, "user" | "server"))
    {
        let handle = handle_of(cx, id)?;
        if handle != id {
            handles.insert(id.to_owned(), handle);
        }
    }
    Ok(TaskDetail {
        task,
        notes,
        evidence,
        blocks,
        children,
        child_tasks,
        asks,
        history,
        handles,
    })
}

/// Events a task's detail shows at most.
pub(crate) const TASK_HISTORY_LIMIT: u32 = 200;

fn task_ids(cx: &Ctx<'_>, sql: &str, id: &TaskId) -> Result<Vec<TaskId>> {
    Ok(cx
        .db
        .prepare_cached(sql)?
        .query_map([id.as_str()], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

// ---------------------------------------------------------------------------------------
// Boards

pub(crate) fn counts(cx: &Ctx<'_>, board: &BoardSlug) -> Result<StatusCounts> {
    let mut counts = StatusCounts::default();
    let mut stmt = cx
        .db
        .prepare_cached("SELECT status, COUNT(*) FROM tasks WHERE board = ?1 GROUP BY status")?;
    let rows = stmt.query_map([board.as_str()], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?))
    })?;
    for row in rows {
        let (status, n) = row?;
        count_status(&mut counts, &status, n)?;
    }
    let ready_auto;
    (counts.ready, ready_auto) = cx.db.query_row(
        &format!(
            "SELECT COUNT(*), COALESCE(SUM(t.auto = 1), 0) FROM tasks t \
             WHERE t.board = :board AND {}",
            ready_sql("t")
        ),
        named_params! {
            ":board": board.as_str(),
            ":now": cx.now_ms(),
            ":cutoff": cx.stale_cutoff(),
        },
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    counts.ready_auto = Some(ready_auto);
    Ok(counts)
}

fn count_status(counts: &mut StatusCounts, status: &str, n: u32) -> Result<()> {
    match parse_enum::<TaskStatus>(status)? {
        TaskStatus::Open => counts.open = n,
        TaskStatus::Doing => counts.doing = n,
        TaskStatus::Blocked => counts.blocked = n,
        TaskStatus::Review => counts.review = n,
        TaskStatus::Done => counts.done = n,
        TaskStatus::Dropped => counts.dropped = n,
    }
    Ok(())
}

const BOARD_COLUMNS: &str = "slug, title, goal, status, repos, autopilot, home_devices, \
     coordinator, coordinator_expires_at, created_at, updated_at, temporary, parallel_tasks, \
     dispatch, usage_stop_at, verdict_judges, goal_review_every_secs, parallel_tasks_prev, \
     parallel_tasks_until, usage_stop_at_prev, usage_stop_at_until, kind, curate_every_secs, \
     reserve_exempt, paused_at, deploy_mode, requires_json";

/// A board's stored columns and its live coordinator, with nothing counted yet.
fn board_row(r: &Row<'_>, now_ms: i64) -> rusqlite::Result<Board> {
    let expires: Option<i64> = r.get(8)?;
    let coordinator: Option<String> = r.get(7)?;
    let parallel_tasks_prev: Option<u32> = r.get(17)?;
    let parallel_tasks_until: Option<i64> = r.get(18)?;
    let usage_stop_at_prev: Option<u32> = r.get(19)?;
    let usage_stop_at_until: Option<i64> = r.get(20)?;
    Ok(Board {
        slug: parse_id(&r.get::<_, String>(0)?)?,
        title: r.get(1)?,
        goal: r.get(2)?,
        status: parse_enum(&r.get::<_, String>(3)?)?,
        temporary: r.get(11)?,
        repos: parse_json(&r.get::<_, String>(4)?)?,
        autopilot: r.get(5)?,
        parallel_tasks: r.get(12)?,
        parallel_tasks_until: parallel_tasks_until.map(ts),
        parallel_tasks_prev: parallel_tasks_until.and(parallel_tasks_prev),
        usage_stop_at: r.get(14)?,
        usage_stop_at_until: usage_stop_at_until.map(ts),
        usage_stop_at_prev: usage_stop_at_until.and(usage_stop_at_prev),
        reserve_exempt: r.get(23)?,
        verdict_judges: r.get(15)?,
        goal_review_every_secs: r
            .get::<_, Option<i64>>(16)?
            .and_then(|v| u64::try_from(v).ok()),
        kind: parse_enum::<BoardKind>(&r.get::<_, String>(21)?)?,
        curate_every_secs: r
            .get::<_, Option<i64>>(22)?
            .and_then(|v| u64::try_from(v).ok()),
        deploy_mode: parse_enum::<DeployMode>(&r.get::<_, String>(25)?)?,
        requires: r
            .get::<_, Option<String>>(26)?
            .as_deref()
            .map(parse_json)
            .transpose()?
            .unwrap_or_default(),
        coordinator: match (coordinator, expires) {
            (Some(c), Some(e)) if e > now_ms => Some(parse_id(&c)?),
            _ => None,
        },
        dispatch: parse_enum(&r.get::<_, String>(13)?)?,
        home_devices: parse_json(&r.get::<_, String>(6)?)?,
        counts: StatusCounts::default(),
        open_asks: 0,
        paused_at: r.get::<_, Option<i64>>(24)?.map(ts),
        created_at: ts(r.get(9)?),
        updated_at: ts(r.get(10)?),
    })
}

/// A board that only has to exist, or whose settings or coordinator are read: its `counts`
/// and `open_asks` are zero. Counting a board's tasks reads every open one, so a caller
/// that shows neither number asks for this instead of [`get_board`].
pub(crate) fn get_board_uncounted(cx: &Ctx<'_>, slug: &BoardSlug) -> Result<Board> {
    find_board_uncounted(cx, slug)?.ok_or_else(|| board_missing(cx, slug))
}

fn find_board_uncounted(cx: &Ctx<'_>, slug: &BoardSlug) -> Result<Option<Board>> {
    let now_ms = cx.now_ms();
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {BOARD_COLUMNS} FROM boards WHERE slug = ?1"
        ))?
        .query_row([slug.as_str()], |r| board_row(r, now_ms))
        .optional()?)
}

pub(crate) fn find_board(cx: &Ctx<'_>, slug: &BoardSlug) -> Result<Option<Board>> {
    let Some(mut board) = find_board_uncounted(cx, slug)? else {
        return Ok(None);
    };
    board.counts = counts(cx, slug)?;
    board.open_asks = cx.db.query_row(
        "SELECT COUNT(*) FROM asks WHERE board = ?1 AND status = 'open'",
        [slug.as_str()],
        |r| r.get(0),
    )?;
    Ok(Some(board))
}

pub(crate) fn get_board(cx: &Ctx<'_>, slug: &BoardSlug) -> Result<Board> {
    find_board(cx, slug)?.ok_or_else(|| board_missing(cx, slug))
}

/// Maximum board slugs named inline in a `not_found` hint so the error stays concise.
const BOARD_HINT_LIMIT: usize = 20;

fn board_slug_hint(cx: &Ctx<'_>) -> String {
    let query = || -> rusqlite::Result<Vec<String>> {
        let mut stmt = cx
            .db
            .prepare_cached("SELECT slug FROM boards ORDER BY slug LIMIT ?1")?;
        let rows = stmt
            .query_map([(BOARD_HINT_LIMIT + 1) as i64], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    };
    let mut slugs = query().unwrap_or_default();
    if slugs.is_empty() {
        return "check the slug; GET /v1/boards lists the boards".to_owned();
    }
    let truncated = slugs.len() > BOARD_HINT_LIMIT;
    if truncated {
        slugs.truncate(BOARD_HINT_LIMIT);
    }
    let listed = slugs.join(", ");
    if truncated {
        format!(
            "check the slug; boards: {listed}, ... (GET /v1/boards or board_status board=\"all\" lists the boards)"
        )
    } else {
        format!(
            "check the slug; boards: {listed} (GET /v1/boards or board_status board=\"all\" lists the boards)"
        )
    }
}

pub(crate) fn board_missing(cx: &Ctx<'_>, slug: &BoardSlug) -> crate::Error {
    not_found(format!("board {slug} does not exist"), board_slug_hint(cx))
}

/// Every board's tasks by status: [`counts`]'s first query, for all boards at once.
pub(crate) const ALL_STATUS_COUNTS: &str =
    "SELECT board, status, COUNT(*) FROM tasks GROUP BY board, status";

/// Every board's ready tasks and how many of them are auto: [`counts`]'s second query, for
/// all boards at once. It searches each board's open tasks, as the query for one board does.
pub(crate) fn all_ready_counts_sql() -> String {
    format!(
        "SELECT b.slug, COUNT(*), COALESCE(SUM(t.auto = 1), 0) \
         FROM boards b CROSS JOIN tasks t ON t.board = b.slug WHERE {} GROUP BY b.slug",
        ready_sql("t")
    )
}

/// Every board's open asks.
pub(crate) const ALL_OPEN_ASKS: &str =
    "SELECT board, COUNT(*) FROM asks WHERE status = 'open' GROUP BY board";

/// Every active board without its task or ask counts (see [`get_board_uncounted`]).
pub(crate) fn list_active_boards_uncounted(cx: &Ctx<'_>) -> Result<Vec<Board>> {
    let now_ms = cx.now_ms();
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {BOARD_COLUMNS} FROM boards WHERE status = 'active' ORDER BY slug"
        ))?
        .query_map([], |r| board_row(r, now_ms))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Every board with its counts, as [`get_board`] gives each, in four statements however
/// many boards there are.
pub(crate) fn list_boards(cx: &Ctx<'_>) -> Result<Vec<Board>> {
    let now_ms = cx.now_ms();
    let mut boards = cx
        .db
        .prepare_cached(&format!("SELECT {BOARD_COLUMNS} FROM boards ORDER BY slug"))?
        .query_map([], |r| board_row(r, now_ms))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let at: HashMap<String, usize> = boards
        .iter()
        .enumerate()
        .map(|(i, board)| (board.slug.to_string(), i))
        .collect();
    for board in &mut boards {
        board.counts.ready_auto = Some(0);
    }
    let mut stmt = cx.db.prepare_cached(ALL_STATUS_COUNTS)?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        if let Some(&i) = at.get(&r.get::<_, String>(0)?) {
            count_status(&mut boards[i].counts, &r.get::<_, String>(1)?, r.get(2)?)?;
        }
    }
    let mut stmt = cx.db.prepare_cached(&all_ready_counts_sql())?;
    let mut rows = stmt.query(named_params! {
        ":now": now_ms,
        ":cutoff": cx.stale_cutoff(),
    })?;
    while let Some(r) = rows.next()? {
        if let Some(&i) = at.get(&r.get::<_, String>(0)?) {
            let counts = &mut boards[i].counts;
            counts.ready = r.get(1)?;
            counts.ready_auto = Some(r.get(2)?);
        }
    }
    let mut stmt = cx.db.prepare_cached(ALL_OPEN_ASKS)?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        if let Some(&i) = at.get(&r.get::<_, String>(0)?) {
            boards[i].open_asks = r.get(1)?;
        }
    }
    Ok(boards)
}

// ---------------------------------------------------------------------------------------
// Agents

const AGENT_COLUMNS: &str = "id, handle, runtime, device, role, title, repo, branch, cwd, \
     native_ids, forked_from, state, paused_until, last_seen, created_at, parent_agent, wakeable";

fn agent_row(r: &Row<'_>) -> rusqlite::Result<Agent> {
    Ok(Agent {
        id: parse_id(&r.get::<_, String>(0)?)?,
        handle: r.get(1)?,
        runtime: parse_enum(&r.get::<_, String>(2)?)?,
        device: parse_id(&r.get::<_, String>(3)?)?,
        role: parse_enum(&r.get::<_, String>(4)?)?,
        title: r.get(5)?,
        repo: r.get(6)?,
        branch: r.get(7)?,
        cwd: r.get(8)?,
        native_ids: parse_json::<BTreeMap<String, String>>(&r.get::<_, String>(9)?)?,
        forked_from: r
            .get::<_, Option<String>>(10)?
            .map(|f| parse_id(&f))
            .transpose()?,
        parent_agent: r
            .get::<_, Option<String>>(15)?
            .map(|p| parse_id(&p))
            .transpose()?,
        wakeable: Some(r.get::<_, bool>(16)?),
        state: parse_enum(&r.get::<_, String>(11)?)?,
        paused_until: r.get::<_, Option<i64>>(12)?.map(ts),
        boards: Vec::new(),
        last_seen: ts(r.get(13)?),
        created_at: ts(r.get(14)?),
    })
}

pub(crate) fn load_agents(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
) -> Result<Vec<Agent>> {
    let sql = format!("SELECT {AGENT_COLUMNS} FROM agents WHERE {filter} ORDER BY handle");
    let mut agents = cx
        .db
        .prepare_cached(&sql)?
        .query_map(extra.as_slice(), agent_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if agents.len() <= 1 {
        if let Some(agent) = agents.first_mut() {
            agent.boards = agent_boards(cx, &agent.id)?;
        }
        return Ok(agents);
    }
    // Every agent's boards in one query, each agent's in the order `agent_boards` gives.
    let mut stmt = cx.db.prepare_cached(BATCH_AGENT_BOARDS)?;
    let mut rows = stmt.query([json_ids(agents.iter().map(|a| a.id.as_str()))])?;
    let mut boards: HashMap<String, Vec<BoardSlug>> = HashMap::new();
    while let Some(r) = rows.next()? {
        boards
            .entry(r.get(0)?)
            .or_default()
            .push(parse_id(&r.get::<_, String>(1)?)?);
    }
    for agent in &mut agents {
        agent.boards = boards.remove(agent.id.as_str()).unwrap_or_default();
    }
    Ok(agents)
}

/// The boards of many agents in one query, the ids bound as one JSON array.
pub(crate) const BATCH_AGENT_BOARDS: &str = "SELECT agent, board FROM board_members \
     WHERE agent IN (SELECT value FROM json_each(?1)) ORDER BY board";

pub(crate) fn agent_boards(cx: &Ctx<'_>, agent: &AgentId) -> Result<Vec<BoardSlug>> {
    Ok(cx
        .db
        .prepare_cached("SELECT board FROM board_members WHERE agent = ?1 ORDER BY board")?
        .query_map([agent.as_str()], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(crate) fn find_agent(cx: &Ctx<'_>, id: &AgentId) -> Result<Option<Agent>> {
    Ok(load_agents(cx, "id = :id", &vec![(":id", &id.as_str())])?
        .into_iter()
        .next())
}

/// The agent `id` names: itself, or the agent whose short handle it is. Clients print
/// handles, so an agent may pass one back where an id is expected.
pub(crate) fn agent_by_id_or_handle(cx: &Ctx<'_>, id: &AgentId) -> Result<AgentId> {
    let by_handle: Option<String> = cx
        .db
        .query_row(
            "SELECT id FROM agents WHERE handle = ?1 \
             AND NOT EXISTS (SELECT 1 FROM agents WHERE id = ?1)",
            [id.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match by_handle {
        Some(found) => parse_id(&found)?,
        None => id.clone(),
    })
}

pub(crate) fn get_agent(cx: &Ctx<'_>, id: &AgentId) -> Result<Agent> {
    find_agent(cx, id)?.ok_or_else(|| agent_missing(id))
}

pub(crate) fn agent_missing(id: &AgentId) -> crate::Error {
    not_found(
        format!("agent {id} is not registered"),
        "register first with POST /v1/agents (the session-start hook does this)",
    )
}

pub(crate) fn find_handoff(cx: &Ctx<'_>, agent: &AgentId) -> Result<Option<Handoff>> {
    let Some(mut handoff) = cx
        .db
        .query_row(
            "SELECT now, next, blockers, version, updated_at FROM handoffs WHERE agent = ?1",
            [agent.as_str()],
            |r| {
                Ok(Handoff {
                    agent: agent.clone(),
                    now: r.get(0)?,
                    next: r.get(1)?,
                    blockers: r.get(2)?,
                    version: r.get(3)?,
                    updated_at: ts(r.get(4)?),
                    last_change_at: None,
                })
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    handoff.last_change_at = Some(last_change(cx, agent, handoff.updated_at)?);
    Ok(Some(handoff))
}

/// How long file edits may follow a handoff before it is stale: a handoff is written at
/// the end of a step, and the edits of the next step do not make it wrong at once.
pub(crate) fn handoff_files_grace() -> chrono::TimeDelta {
    chrono::TimeDelta::minutes(30)
}

/// When the agent last made a change its handoff must cover, among those after the
/// handoff: a claim, release, take or completion of a task, an update of a task that is
/// or was its own, or a file touch more than [`handoff_files_grace`] after the handoff.
/// A note, a new task, a lease, an ask, a new rank or an update of another agent's task adds to the
/// board and leaves the handoff as true as it was. Without such a change, the handoff's
/// own time. Reads only the agent's events newer than the handoff.
fn last_change(cx: &Ctx<'_>, agent: &AgentId, handoff_at: Timestamp) -> Result<Timestamp> {
    let mut stmt = cx.db.prepare_cached(
        "SELECT e.at, e.type, \
                json_extract(e.payload, '$.fields') IS NOT '[\"rank\"]' \
                AND (json_extract(e.payload, '$.previous_owner') = ?1 \
                     OR EXISTS (SELECT 1 FROM tasks t WHERE t.id = e.task AND t.owner = ?1)) \
         FROM events e WHERE e.actor = ?1 ORDER BY e.seq DESC",
    )?;
    let mut rows = stmt.query([agent.as_str()])?;
    let touch_from = handoff_at + handoff_files_grace();
    while let Some(row) = rows.next()? {
        let at = ts(row.get(0)?);
        if at <= handoff_at {
            break;
        }
        let covers = match parse_enum::<EventType>(&row.get::<_, String>(1)?)? {
            EventType::TaskClaimed
            | EventType::TaskReleased
            | EventType::TaskTaken
            | EventType::TaskDone => true,
            EventType::TaskUpdated => row.get::<_, Option<bool>>(2)?.unwrap_or(false),
            EventType::FilesTouched => at > touch_from,
            _ => false,
        };
        if covers {
            return Ok(at);
        }
    }
    Ok(handoff_at)
}

// ---------------------------------------------------------------------------------------
// Leases, asks, events

pub(crate) fn lease_row(r: &Row<'_>) -> rusqlite::Result<Lease> {
    Ok(Lease {
        id: r.get(0)?,
        agent: parse_id(&r.get::<_, String>(1)?)?,
        task: r
            .get::<_, Option<String>>(2)?
            .map(|t| parse_id(&t))
            .transpose()?,
        repo: r.get(3)?,
        glob: r.get(4)?,
        expires_at: ts(r.get(5)?),
        created_at: Some(ts(r.get(6)?)),
    })
}

pub(crate) const LEASE_COLUMNS: &str = "id, agent, task, repo, glob, expires_at, created_at";

/// Live (unexpired) leases in `repo`.
pub(crate) fn live_leases(cx: &Ctx<'_>, repo: &str) -> Result<Vec<Lease>> {
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {LEASE_COLUMNS} FROM leases WHERE repo = ?1 AND expires_at > ?2 ORDER BY id"
        ))?
        .query_map(params![repo, cx.now_ms()], lease_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

const ASK_COLUMNS: &str = "id, board, task, agent, kind, question, options, status, answer, \
     answered_via, created_at, answered_at, change, task_change";

fn ask_row(r: &Row<'_>) -> rusqlite::Result<Ask> {
    Ok(Ask {
        id: r.get(0)?,
        board: parse_id(&r.get::<_, String>(1)?)?,
        task: r
            .get::<_, Option<String>>(2)?
            .map(|t| parse_id(&t))
            .transpose()?,
        agent: parse_id(&r.get::<_, String>(3)?)?,
        kind: parse_enum(&r.get::<_, String>(4)?)?,
        question: r.get(5)?,
        options: parse_json(&r.get::<_, String>(6)?)?,
        status: parse_enum(&r.get::<_, String>(7)?)?,
        answer: r.get(8)?,
        answered_via: r.get(9)?,
        created_at: ts(r.get(10)?),
        answered_at: r.get::<_, Option<i64>>(11)?.map(ts),
        change: r
            .get::<_, Option<String>>(12)?
            .map(|c| parse_json(&c))
            .transpose()?,
        task_change: r
            .get::<_, Option<String>>(13)?
            .map(|c| parse_json(&c))
            .transpose()?,
    })
}

pub(crate) fn load_asks(cx: &Ctx<'_>, filter: &str, extra: &NamedParams<'_>) -> Result<Vec<Ask>> {
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {ASK_COLUMNS} FROM asks WHERE {filter} ORDER BY id"
        ))?
        .query_map(extra.as_slice(), ask_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The newest `limit` asks that pass `filter`, oldest first like [`load_asks`].
pub(crate) fn load_newest_asks(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    limit: u32,
) -> Result<Vec<Ask>> {
    let mut params = extra.clone();
    params.push((":limit", &limit));
    let mut asks = cx
        .db
        .prepare_cached(&format!(
            "SELECT {ASK_COLUMNS} FROM asks WHERE {filter} ORDER BY id DESC LIMIT :limit"
        ))?
        .query_map(params.as_slice(), ask_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    asks.reverse();
    Ok(asks)
}

pub(crate) fn find_ask(cx: &Ctx<'_>, id: i64) -> Result<Option<Ask>> {
    Ok(load_asks(cx, "id = :id", &vec![(":id", &id)])?
        .into_iter()
        .next())
}

pub(crate) fn get_ask(cx: &Ctx<'_>, id: i64) -> Result<Ask> {
    find_ask(cx, id)?.ok_or_else(|| {
        not_found(
            format!("ask {id} does not exist"),
            "check the id; GET /v1/asks lists the asks",
        )
    })
}

/// The columns [`event_row`] reads, in its order.
pub(crate) const EVENT_COLUMNS: &str = "seq, at, board, actor, type, task, payload";

pub(crate) fn event_row(r: &Row<'_>) -> rusqlite::Result<Event> {
    Ok(Event {
        seq: r.get(0)?,
        at: ts(r.get(1)?),
        board: r
            .get::<_, Option<String>>(2)?
            .map(|b| parse_id(&b))
            .transpose()?,
        actor: r.get(3)?,
        event_type: parse_enum(&r.get::<_, String>(4)?)?,
        task: r
            .get::<_, Option<String>>(5)?
            .map(|t| parse_id(&t))
            .transpose()?,
        payload: parse_json(&r.get::<_, String>(6)?)?,
    })
}

/// Events after `since` matching `filter`, oldest first, at most `limit`.
pub(crate) fn load_events(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    since: i64,
    limit: u32,
) -> Result<Vec<Event>> {
    let mut params: NamedParams<'_> = vec![(":since", &since), (":limit", &limit)];
    params.extend(extra.iter().copied());
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events \
             WHERE seq > :since AND {filter} ORDER BY seq LIMIT :limit"
        ))?
        .query_map(params.as_slice(), event_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Events with `at >= since_ms` matching `filter`, oldest first, at most `limit`.
pub(crate) fn load_events_since_at(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    since_ms: i64,
    limit: u32,
) -> Result<Vec<Event>> {
    let mut params: NamedParams<'_> = vec![(":since_ms", &since_ms), (":limit", &limit)];
    params.extend(extra.iter().copied());
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events \
             WHERE at >= :since_ms AND {filter} ORDER BY seq LIMIT :limit"
        ))?
        .query_map(params.as_slice(), event_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The newest `limit` events matching `filter` with `seq > since`, newest first.
pub(crate) fn latest_events(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    since: i64,
    limit: u32,
) -> Result<Vec<Event>> {
    let mut params: NamedParams<'_> = vec![(":since", &since), (":limit", &limit)];
    params.extend(extra.iter().copied());
    Ok(cx
        .db
        .prepare_cached(&latest_events_sql(filter))?
        .query_map(params.as_slice(), event_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The newest `limit` events matching `filter` with `at >= since_ms`, newest first.
pub(crate) fn latest_events_since_at(
    cx: &Ctx<'_>,
    filter: &str,
    extra: &NamedParams<'_>,
    since_ms: i64,
    limit: u32,
) -> Result<Vec<Event>> {
    let mut params: NamedParams<'_> = vec![(":since_ms", &since_ms), (":limit", &limit)];
    params.extend(extra.iter().copied());
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events \
             WHERE at >= :since_ms AND {filter} ORDER BY seq DESC LIMIT :limit"
        ))?
        .query_map(params.as_slice(), event_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The query of [`latest_events`].
pub(crate) fn latest_events_sql(filter: &str) -> String {
    format!(
        "SELECT {EVENT_COLUMNS} FROM events \
         WHERE seq > :since AND {filter} ORDER BY seq DESC LIMIT :limit"
    )
}
