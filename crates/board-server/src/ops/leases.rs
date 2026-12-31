use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

use board_proto::{
    AgentId, BoardSlug, CreateLeases, EventType, Lease, LeaseResult, Overlap, TOUCH_PATHS_MAX,
    TaskId, TouchResult, Touches,
};
use globset::{GlobBuilder, GlobMatcher};
use rusqlite::{OptionalExtension, params};

use crate::db::{Ctx, parse_id, parse_json, ts};
use crate::error::{Result, forbidden, invalid};
use crate::ops::{expires, touch_agent};
use crate::store::{
    LEASE_COLUMNS, NamedParams, agent_by_id_or_handle, get_board_uncounted, handle_of, is_live,
    lease_row, live_leases,
};
use crate::text::{check_path, normalize_repo};

/// Longest lease a request may ask for.
const MAX_LEASE_SECS: u32 = 24 * 3600;

fn matcher(glob: &str) -> Option<GlobMatcher> {
    GlobBuilder::new(glob)
        .literal_separator(true)
        .build()
        .ok()
        .map(|g| g.compile_matcher())
}

/// How many delegations deep [`delegation_family`] follows, so a cycle of `parent_agent`
/// links ends.
pub(crate) const DELEGATION_DEPTH: i64 = 8;

/// The recursive CTE `down(id, depth)`: agent `?1` at depth 0, then the agents it
/// delegated, down every branch, to depth `?2`. The join compares the indexed column
/// `agents.parent_agent` (`agents_parent_agent`) with `down.id`, so it is an O(log N)
/// index search per step across all harnesses. A macro, so queries built with `concat!`
/// stay constants.
macro_rules! delegated_down_cte {
    () => {
        "down(id, depth) AS ( \
           SELECT ?1, 0 \
           UNION \
           SELECT a.id, down.depth + 1 \
           FROM down JOIN agents a ON a.parent_agent = down.id \
           WHERE down.depth < ?2)"
    };
}
pub(crate) use delegated_down_cte;

/// The recursive CTE `up(id, depth)`: agent `?1` at depth 0, then the agents that
/// delegated it, up the chain, to depth `?2`, following `agents.parent_agent` by primary
/// key per step. A macro, as [`delegated_down_cte`].
macro_rules! delegated_up_cte {
    () => {
        "up(id, depth) AS ( \
           SELECT ?1, 0 \
           UNION \
           SELECT a.parent_agent, up.depth + 1 \
           FROM agents a JOIN up ON a.id = up.id \
           WHERE a.parent_agent IS NOT NULL AND up.depth < ?2)"
    };
}
pub(crate) use delegated_up_cte;

/// The query of [`delegation_family`]: `?1` the agent, `?2` the depth.
pub(crate) const DELEGATION_FAMILY: &str = concat!(
    "WITH RECURSIVE ",
    delegated_up_cte!(),
    ", ",
    delegated_down_cte!(),
    " SELECT id FROM up UNION SELECT id FROM down"
);

/// The agents that delegated `agent`, up the chain, and those it delegated, down every
/// branch (via `agents.parent_agent`, backfilled from legacy `native_ids["t3_parent"]`),
/// without `agent`. An agent and those it delegates do one piece of work, so their edits
/// and leases never overlap each other. Siblings are not family: parallel children can
/// collide.
pub(crate) fn delegation_family(cx: &Ctx<'_>, agent: &str) -> Result<HashSet<String>> {
    let mut family: HashSet<String> = cx
        .db
        .prepare_cached(DELEGATION_FAMILY)?
        .query_map(params![agent, DELEGATION_DEPTH], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    family.remove(agent);
    Ok(family)
}

/// A lease glob compiled once, to compare with many paths or globs.
pub(crate) struct Glob<'a> {
    text: &'a str,
    matcher: Option<GlobMatcher>,
}

impl<'a> Glob<'a> {
    pub(crate) fn new(text: &'a str) -> Self {
        Self {
            text,
            matcher: matcher(text),
        }
    }

    /// Does it cover the repo-relative `path`?
    pub(crate) fn matches(&self, path: &str) -> bool {
        self.text == path || self.matcher.as_ref().is_some_and(|m| m.is_match(path))
    }

    /// Could some path match both globs? Exact for literal paths; for two patterns, true
    /// when either matches the other's text or a recursive (`**`) glob covers the other's
    /// directory and their final segments' literal prefixes and suffixes can agree.
    pub(crate) fn overlaps(&self, other: &Glob<'_>) -> bool {
        if self.matches(other.text) || other.matches(self.text) {
            return true;
        }
        let (a, b) = (self.text, other.text);
        let (da, db) = (static_dir(a), static_dir(b));
        ((db.starts_with(da) && a.contains("**")) || (da.starts_with(db) && b.contains("**")))
            && final_segments_compatible(a, b)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalSegment<'a> {
    /// Cannot safely constrain the final path segment (e.g., backslash escape, trailing `/`,
    /// or last `/` inside `{...}` or `[...]`).
    Unconstrained,
    /// Exact literal filename with no glob metacharacters.
    Exact(&'a str),
    /// Glob pattern with guaranteed literal prefix and/or suffix on the final segment.
    Pattern { prefix: &'a str, suffix: &'a str },
}

const GLOB_META: [char; 6] = ['*', '?', '[', ']', '{', '}'];

/// Extracts literal prefix/suffix constraints on the final path segment of `glob`.
/// Always returns a necessary condition satisfied by every matched path's filename (never
/// stricter than the glob itself), falling back to `Unconstrained` on complex syntax.
fn final_segment(glob: &str) -> FinalSegment<'_> {
    if glob.contains('\\') || glob.is_empty() || glob.ends_with('/') {
        return FinalSegment::Unconstrained;
    }
    let seg = match glob.rfind('/') {
        Some(last_slash) => {
            // If the last `/` sits inside `{...}` or `[...]` (e.g. `src/{a/b.md,c/d.py}`),
            // the slice after it is not a standalone final segment.
            let mut brace_depth: i32 = 0;
            let mut in_bracket = false;
            for ch in glob[..last_slash].chars() {
                match ch {
                    '[' if !in_bracket => in_bracket = true,
                    ']' if in_bracket => in_bracket = false,
                    '{' if !in_bracket => brace_depth += 1,
                    '}' if !in_bracket => {
                        if brace_depth == 0 {
                            return FinalSegment::Unconstrained;
                        }
                        brace_depth -= 1;
                    }
                    _ => {}
                }
            }
            if brace_depth != 0 || in_bracket {
                return FinalSegment::Unconstrained;
            }
            &glob[last_slash + 1..]
        }
        None => glob,
    };
    let Some(first_meta) = seg.find(GLOB_META) else {
        return FinalSegment::Exact(seg);
    };
    let last_meta = seg.rfind(GLOB_META).expect("found above");
    // Stay conservative on the prefix when the final segment itself contains `**`; any
    // literal suffix after the final metacharacter still constrains the filename.
    let prefix = if seg.contains("**") {
        ""
    } else {
        &seg[..first_meta]
    };
    let suffix = &seg[last_meta + 1..];
    FinalSegment::Pattern { prefix, suffix }
}

fn final_segments_compatible(a: &str, b: &str) -> bool {
    match (final_segment(a), final_segment(b)) {
        (FinalSegment::Unconstrained, _) | (_, FinalSegment::Unconstrained) => true,
        (FinalSegment::Exact(fa), FinalSegment::Exact(fb)) => fa == fb,
        (FinalSegment::Exact(exact), FinalSegment::Pattern { prefix, suffix })
        | (FinalSegment::Pattern { prefix, suffix }, FinalSegment::Exact(exact)) => {
            exact.starts_with(prefix) && exact.ends_with(suffix)
        }
        (
            FinalSegment::Pattern {
                prefix: pa,
                suffix: sa,
            },
            FinalSegment::Pattern {
                prefix: pb,
                suffix: sb,
            },
        ) => (pa.starts_with(pb) || pb.starts_with(pa)) && (sa.ends_with(sb) || sb.ends_with(sa)),
    }
}

/// Whether some path could match both lease globs.
pub fn globs_overlap(a: &str, b: &str) -> bool {
    Glob::new(a).overlaps(&Glob::new(b))
}

/// Filters repo-relative `paths` to those matching `their_glob` and at least one glob in
/// `my_globs`, compiling each glob once. Returns up to `limit` matching paths (in input
/// order) and the total count of matching paths.
pub fn matching_overlap_paths<S: AsRef<str>>(
    my_globs: &[&str],
    their_glob: &str,
    paths: &[S],
    limit: usize,
) -> (Vec<String>, usize) {
    let theirs = Glob::new(their_glob);
    let mine: Vec<Glob<'_>> = my_globs.iter().map(|g| Glob::new(g)).collect();
    let mut matched = Vec::with_capacity(limit);
    let mut total = 0usize;
    for path in paths {
        let p = path.as_ref();
        if theirs.matches(p) && mine.iter().any(|g| g.matches(p)) {
            if matched.len() < limit {
                matched.push(p.to_owned());
            }
            total += 1;
        }
    }
    (matched, total)
}

/// The directory part of a glob before its first wildcard, such as `crates/board/` for
/// `crates/board/*.rs`.
fn static_dir(glob: &str) -> &str {
    let literal = glob.find(['*', '?', '[', '{']).map_or(glob, |i| &glob[..i]);
    literal.rfind('/').map_or("", |i| &literal[..=i])
}

/// Number of literal directory segments before the first wildcard (`crates/board/src/*.rs` -> 3,
/// `crates/board/**` -> 2, `src/**` -> 1, `**` -> 0).
pub(crate) fn static_dir_depth(glob: &str) -> usize {
    static_dir(glob)
        .split('/')
        .filter(|seg| !seg.is_empty())
        .count()
}

/// Whether a lease glob is a broad top-level or repo-root wildcard (`*`, `?`, `[`, `{` with
/// fewer than 2 literal directory segments, such as `**`, `*`, `src/**`, `docs/**`).
pub(crate) fn is_broad_lease_glob(glob: &str) -> bool {
    glob.contains(['*', '?', '[', '{']) && static_dir_depth(glob) < 2
}

/// Whether a lease glob is either a top-level broad wildcard or a recursive `**` glob
/// (e.g. `crates/board-server/**`, `web/src/**`), used for conflict telemetry breakdown.
pub(crate) fn is_broad_or_recursive_glob(glob: &str) -> bool {
    is_broad_lease_glob(glob) || glob.contains("**")
}

pub(crate) struct ValidLeases {
    pub req: CreateLeases,
}

pub(crate) fn validate_create(mut req: CreateLeases) -> Result<ValidLeases> {
    req.repo = normalize_repo(&req.repo)?;
    if req.globs.is_empty() || req.globs.len() > 50 {
        return Err(invalid(
            "send 1 to 50 globs",
            "lease the specific files you are about to edit, such as crates/board-server/src/ops/leases.rs",
        ));
    }
    for glob in &req.globs {
        check_path("glob", glob)?;
        if matcher(glob).is_none() {
            return Err(invalid(
                format!("glob {glob:?} is not a valid glob"),
                "use * within a directory, ** across directories, such as src/**/*.rs",
            ));
        }
    }
    // Drop repeats anywhere in the list, keeping the first of each.
    let mut seen = HashSet::new();
    req.globs.retain(|glob| seen.insert(glob.clone()));
    if let Some(ttl) = req.ttl_secs
        && (ttl == 0 || ttl > MAX_LEASE_SECS)
    {
        return Err(invalid(
            format!("ttl_secs {ttl} is out of range"),
            format!("send 1 to {MAX_LEASE_SECS} seconds, or leave it out for the default"),
        ));
    }
    Ok(ValidLeases { req })
}

pub(crate) fn create(cx: &mut Ctx<'_>, valid: ValidLeases) -> Result<LeaseResult> {
    let req = valid.req;
    touch_agent(cx, &req.agent)?;
    let mut warnings: Vec<String> = Vec::new();
    // The task the leases name: none for a closed task, whose leases have already ended.
    let mut task: Option<&TaskId> = req.task.as_ref();
    let board = match &req.task {
        Some(id) => {
            let (board, repos, status) = cx
                .db
                .query_row(
                    "SELECT t.board, b.repos, t.status FROM tasks t \
                     JOIN boards b ON b.slug = t.board WHERE t.id = ?1",
                    [id.as_str()],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    },
                )
                .optional()?
                .ok_or_else(|| {
                    invalid(
                        format!("task {id} does not exist"),
                        "check the task id, or leave task out",
                    )
                })?;
            let board = parse_id::<board_proto::BoardSlug>(&board)?;
            let repos: Vec<String> = parse_json(&repos)?;
            if !repos.is_empty() && !repos.contains(&req.repo) {
                warnings.push(format!(
                    "task {id} is on board {board}, which lists {}, not {}: peers working \
                     the task there get no warning from this lease; if you edit one of those \
                     repos, lease its files from a checkout of it",
                    repos.join(", "),
                    req.repo
                ));
            }
            if matches!(status.as_str(), "done" | "dropped") {
                warnings.push(format!(
                    "task {id} is {status}, so these leases name no task and end with your \
                     session or on expiry; if the work goes on, reopen and claim it, then \
                     lease again"
                ));
                task = None;
            }
            Some(board)
        }
        None => None,
    };
    let ttl_ms = req
        .ttl_secs
        .map_or(cx.s.lease_ms(), |s| i64::from(s) * 1000);
    let until = expires(cx, ttl_ms);
    let now = cx.now_ms();
    let mut leases = Vec::with_capacity(req.globs.len());
    let mut shared: Vec<&str> = Vec::new();
    for glob in &req.globs {
        let existing: Option<(i64, Option<String>, i64)> = cx
            .db
            .query_row(
                "SELECT id, task, expires_at FROM leases WHERE agent = ?1 AND repo = ?2 \
                 AND glob = ?3",
                params![req.agent.as_str(), req.repo, glob],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let id = match existing {
            Some((id, held_for, expires_at)) if expires_at > now => {
                // One lease row per glob: a live lease leased again for another task (or
                // none) names no task, so closing either task does not end the other's lease.
                // A live renewal keeps `created_at` and `id` (preserving earlier-lease seniority).
                let renewed = if held_for.as_deref() != task.map(|t| t.as_str()) {
                    shared.push(glob);
                    None
                } else {
                    task
                };
                cx.db.execute(
                    "UPDATE leases SET expires_at = ?2, task = ?3 WHERE id = ?1",
                    params![id, until, renewed.map(|t| t.as_str())],
                )?;
                id
            }
            other => {
                // An expired row not yet swept is replaced with a fresh insert so its new
                // `(created_at, id)` never compares earlier than a peer's same-millisecond lease.
                if let Some((expired_id, _, _)) = other {
                    cx.db
                        .execute("DELETE FROM leases WHERE id = ?1", [expired_id])?;
                }
                cx.db.execute(
                    "INSERT INTO leases (agent, task, repo, glob, expires_at, created_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        req.agent.as_str(),
                        task.map(|t| t.as_str()),
                        req.repo,
                        glob,
                        until,
                        now
                    ],
                )?;
                cx.db.last_insert_rowid()
            }
        };
        leases.push(cx.db.query_row(
            &format!("SELECT {LEASE_COLUMNS} FROM leases WHERE id = ?1"),
            [id],
            lease_row,
        )?);
    }
    if !shared.is_empty() {
        warnings.push(format!(
            "you already held {} for another task or for none, so {} no task and {} with \
             your session or on expiry, not with a task",
            shared.join(", "),
            if shared.len() == 1 {
                "it now names"
            } else {
                "they now name"
            },
            if shared.len() == 1 { "ends" } else { "end" }
        ));
    }
    let mut conflicts: Vec<Lease> = Vec::new();
    let mut later_conflicts: Vec<i64> = Vec::new();
    let family = delegation_family(cx, req.agent.as_str())?;
    let globs: Vec<Glob<'_>> = req.globs.iter().map(|g| Glob::new(g)).collect();
    let all_live = live_leases(cx, &req.repo)?;
    let my_live: Vec<(&Lease, Glob<'_>)> = all_live
        .iter()
        .filter(|l| l.agent == req.agent)
        .map(|l| (l, Glob::new(&l.glob)))
        .collect();
    for lease in &all_live {
        if lease.agent == req.agent
            || !is_live(cx, lease.agent.as_str())?
            || family.contains(lease.agent.as_str())
        {
            continue;
        }
        let theirs = Glob::new(&lease.glob);
        let overlapping_requested: Vec<&Glob<'_>> =
            globs.iter().filter(|g| g.overlaps(&theirs)).collect();
        if !overlapping_requested.is_empty() {
            let caller_earlier = overlapping_requested.iter().all(|g| {
                my_live.iter().any(|(mine, my_glob)| {
                    my_glob.overlaps(g)
                        && my_glob.overlaps(&theirs)
                        && (mine.created_at, mine.id) < (lease.created_at, lease.id)
                })
            });
            if caller_earlier {
                later_conflicts.push(lease.id);
            }
            drop(overlapping_requested);
            drop(theirs);
            conflicts.push(lease.clone());
        }
    }
    let earlier_conflict_lease_ids: Vec<i64> = conflicts
        .iter()
        .filter(|c| !later_conflicts.contains(&c.id))
        .map(|c| c.id)
        .collect();
    let broad_globs: Vec<&str> = req
        .globs
        .iter()
        .map(String::as_str)
        .filter(|g| is_broad_lease_glob(g))
        .collect();
    if !broad_globs.is_empty() {
        warnings.push(format!(
            "broad lease glob(s) {} cover a top-level folder or repo root; lease the specific \
             files you will edit instead to avoid false peer conflicts",
            broad_globs.join(", ")
        ));
    }
    if !conflicts.is_empty() {
        let conflicting_recursive: Vec<&str> = req
            .globs
            .iter()
            .zip(&globs)
            .filter(|(raw, g)| {
                raw.contains("**")
                    && !is_broad_lease_glob(raw)
                    && conflicts.iter().any(|c| g.overlaps(&Glob::new(&c.glob)))
            })
            .map(|(raw, _)| raw.as_str())
            .collect();
        if !conflicting_recursive.is_empty() {
            warnings.push(format!(
                "recursive lease glob(s) {} overlapped active peer lease(s); narrow to the \
                 specific files you will edit",
                conflicting_recursive.join(", ")
            ));
        }
    }
    let mut payload = serde_json::json!({
        "repo": req.repo,
        "globs": req.globs,
        "ids": leases.iter().map(|l| l.id).collect::<Vec<_>>(),
        "conflicts": conflicts.len(),
    });
    if !earlier_conflict_lease_ids.is_empty() {
        payload["conflict_lease_ids"] = serde_json::json!(earlier_conflict_lease_ids);
    }
    cx.emit(
        board.as_ref(),
        req.agent.as_str(),
        EventType::LeaseCreated,
        req.task.as_ref(),
        payload,
    )?;
    Ok(LeaseResult {
        leases,
        conflicts,
        later_conflicts,
        warning: (!warnings.is_empty()).then(|| warnings.join("; ")),
    })
}

#[derive(Debug, Default)]
pub(crate) struct LeaseFilter {
    pub board: Option<BoardSlug>,
    pub repo: Option<String>,
    pub agent: Option<AgentId>,
    pub task: Option<TaskId>,
}

/// Lists active (unexpired) leases matching `filter`, earliest first (`created_at, id`).
pub(crate) fn list(cx: &Ctx<'_>, filter: &LeaseFilter) -> Result<Vec<Lease>> {
    let now = cx.now_ms();
    let mut clauses: Vec<&str> = vec!["l.expires_at > :now"];
    let mut params: NamedParams<'_> = vec![(":now", &now)];

    let board = if let Some(board) = &filter.board {
        get_board_uncounted(cx, board)?;
        Some(board.as_str().to_owned())
    } else {
        None
    };
    if let Some(board) = &board {
        clauses.push(
            "(EXISTS (SELECT 1 FROM json_each((SELECT repos FROM boards WHERE slug = :board)) \
              WHERE value = l.repo) \
              OR l.task IN (SELECT id FROM tasks WHERE board = :board))",
        );
        params.push((":board", board));
    }
    if let Some(repo) = &filter.repo {
        clauses.push("l.repo = :repo");
        params.push((":repo", repo));
    }
    let agent = filter
        .agent
        .as_ref()
        .map(|a| agent_by_id_or_handle(cx, a))
        .transpose()?
        .map(|a| a.as_str().to_owned());
    if let Some(agent) = &agent {
        clauses.push("l.agent = :agent");
        params.push((":agent", agent));
    }
    let task = filter.task.as_ref().map(|t| t.as_str().to_owned());
    if let Some(task) = &task {
        clauses.push("l.task = :task");
        params.push((":task", task));
    }
    let cols = LEASE_COLUMNS
        .split(", ")
        .map(|c| format!("l.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {cols} FROM leases l WHERE {} ORDER BY l.created_at, l.id",
        clauses.join(" AND ")
    );
    let mut stmt = cx.db.prepare(&sql)?;
    let leases = stmt
        .query_map(params.as_slice(), lease_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(leases)
}

/// Releases lease `id` when it is still live and held by `agent`, or succeeds idempotently
/// when it was already released, auto-released, or expired. A live lease held by another
/// agent is still refused with `403 forbidden`.
pub(crate) fn release(cx: &mut Ctx<'_>, id: i64, agent: &AgentId) -> Result<()> {
    touch_agent(cx, agent)?;
    let Some(lease) = cx
        .db
        .query_row(
            &format!("SELECT {LEASE_COLUMNS} FROM leases WHERE id = ?1"),
            [id],
            lease_row,
        )
        .optional()?
    else {
        return Ok(());
    };
    if lease.expires_at.timestamp_millis() <= cx.now_ms() {
        cx.db.execute("DELETE FROM leases WHERE id = ?1", [id])?;
        cx.emit(
            None,
            "server",
            EventType::LeaseExpired,
            lease.task.as_ref(),
            serde_json::json!({
                "id": lease.id,
                "agent": lease.agent,
                "repo": lease.repo,
                "glob": lease.glob,
            }),
        )?;
        return Ok(());
    }
    if lease.agent != *agent {
        return Err(forbidden(
            format!("lease {id} belongs to {}", lease.agent),
            "only the agent holding a lease may release it",
        ));
    }
    cx.db.execute("DELETE FROM leases WHERE id = ?1", [id])?;
    cx.emit(
        None,
        agent.as_str(),
        EventType::LeaseReleased,
        lease.task.as_ref(),
        serde_json::json!({ "id": id, "repo": lease.repo, "glob": lease.glob }),
    )?;
    Ok(())
}

/// Deletes the leases that name `task`, which just went to done, dropped or open, recording
/// `lease_released` on `board` by `actor` for each, with the holder as `agent`. Work on a
/// closed or unowned task has stopped, so its leases would only warn peers, including the
/// task's next owner, about edits no one is making.
pub(crate) fn release_for_task(
    cx: &mut Ctx<'_>,
    task: &TaskId,
    board: &BoardSlug,
    actor: &str,
) -> Result<()> {
    let leases: Vec<Lease> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {LEASE_COLUMNS} FROM leases WHERE task = ?1 ORDER BY id"
        ))?
        .query_map([task.as_str()], lease_row)?
        .collect::<rusqlite::Result<_>>()?;
    cx.db
        .execute("DELETE FROM leases WHERE task = ?1", [task.as_str()])?;
    for lease in leases {
        cx.emit(
            Some(board),
            actor,
            EventType::LeaseReleased,
            Some(task),
            serde_json::json!({
                "id": lease.id,
                "agent": lease.agent,
                "repo": lease.repo,
                "glob": lease.glob,
            }),
        )?;
    }
    Ok(())
}

/// Deletes the leases that name `task` and belong to `owner`, recording a `lease_released`
/// event on `board` by `actor` for each so takeover never silently drops leases from the trail.
pub(crate) fn release_for_task_owner(
    cx: &mut Ctx<'_>,
    task: &TaskId,
    board: &BoardSlug,
    owner: &AgentId,
    actor: &str,
) -> Result<()> {
    let leases: Vec<Lease> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {LEASE_COLUMNS} FROM leases WHERE task = ?1 AND agent = ?2 ORDER BY id"
        ))?
        .query_map(params![task.as_str(), owner.as_str()], lease_row)?
        .collect::<rusqlite::Result<_>>()?;
    cx.db.execute(
        "DELETE FROM leases WHERE task = ?1 AND agent = ?2",
        params![task.as_str(), owner.as_str()],
    )?;
    for lease in leases {
        cx.emit(
            Some(board),
            actor,
            EventType::LeaseReleased,
            Some(task),
            serde_json::json!({
                "id": lease.id,
                "agent": lease.agent,
                "repo": lease.repo,
                "glob": lease.glob,
            }),
        )?;
    }
    Ok(())
}

pub(crate) fn validate_touches(mut req: Touches) -> Result<Touches> {
    req.repo = normalize_repo(&req.repo)?;
    if req.paths.is_empty() || req.paths.len() > TOUCH_PATHS_MAX {
        return Err(invalid(
            format!("send 1 to {TOUCH_PATHS_MAX} paths"),
            "send the files you changed, relative to the repo root",
        ));
    }
    for path in &req.paths {
        check_path("path", path)?;
    }
    req.paths.sort();
    req.paths.dedup();
    if let Some(extra) = req
        .modified
        .keys()
        .find(|path| req.paths.binary_search(path).is_err())
    {
        return Err(invalid(
            format!("modified names {extra:?}, which is not in paths"),
            "send modification times only for paths in the request",
        ));
    }
    Ok(req)
}

/// SQL that is true when a peer's touch `t` and the agent `me`'s touch of the same path
/// were both found by shell scans on one device with the same modification time: one write
/// that happened during both agents' shell calls, so neither can say whose it was. Such a
/// pair never counts as an overlap between the two; other peers still see both touches.
pub(crate) fn shared_scan(me: &str) -> String {
    format!(
        "(t.scanned = 1 AND EXISTS (SELECT 1 FROM touches m WHERE m.agent = {me} \
           AND m.repo = t.repo AND m.path = t.path AND m.scanned = 1 \
           AND m.modified = t.modified) \
         AND t.agent IN (SELECT id FROM agents \
           WHERE device = (SELECT device FROM agents WHERE id = {me})))"
    )
}

/// Peers of `?3` on its device: the only ones that can share its work tree.
const PEERS_ON_DEVICE: &str = "agent != ?3 AND agent IN (SELECT id FROM agents \
     WHERE device = (SELECT device FROM agents WHERE id = ?3))";

/// Whether a peer of `?3` on its device touched `?1`/`?2` with an edit tool at `?4`.
pub(crate) static PEER_WROTE: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT EXISTS (SELECT 1 FROM touches WHERE repo = ?1 AND path = ?2 \
         AND scanned = 0 AND modified = ?4 AND {PEERS_ON_DEVICE})"
    )
});

/// Removes the scanned touches of `?1`/`?2` at `?4` by peers of `?3` on its device.
pub(crate) static PEER_SCANS_DROP: LazyLock<String> = LazyLock::new(|| {
    format!(
        "DELETE FROM touches WHERE repo = ?1 AND path = ?2 \
         AND scanned = 1 AND modified = ?4 AND {PEERS_ON_DEVICE}"
    )
});

/// Peers' touches of `?1`/`?2` after `?4`, newest first, for `?3`'s overlaps.
pub(crate) static OVERLAP_TOUCHES: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT agent, at FROM touches t WHERE repo = ?1 AND path = ?2 AND agent != ?3 \
         AND at > ?4 AND NOT {} ORDER BY at DESC",
        shared_scan("?3")
    )
});

/// Records touched files, renews the agent's leases in the repo, and reports peers that
/// leased or touched the same paths recently.
pub(crate) fn touch(cx: &mut Ctx<'_>, req: Touches) -> Result<TouchResult> {
    touch_agent(cx, &req.agent)?;
    let now = cx.now_ms();
    let me = req.agent.as_str();
    let mut recorded = Vec::with_capacity(req.paths.len());
    for path in &req.paths {
        let modified = req.modified.get(path).map(|at| at.timestamp_millis());
        // A scanned path with the time of an edit-tool touch by a peer on the caller's
        // device (the only peers that can share its work tree) is the peer's write, made
        // during the caller's shell call. When the peer's touch comes second, it removes
        // the scanned one instead.
        if let Some(modified) = modified {
            if req.scanned {
                let peer_wrote: bool = cx
                    .db
                    .prepare_cached(&PEER_WROTE)?
                    .query_row(params![req.repo, path, me, modified], |r| r.get(0))?;
                if peer_wrote {
                    continue;
                }
            } else {
                cx.db
                    .prepare_cached(&PEER_SCANS_DROP)?
                    .execute(params![req.repo, path, me, modified])?;
            }
        }
        // A scanned report never replaces the caller's own edit-tool touch, which a peer's
        // matching write could then remove.
        let written = cx.db.execute(
            "INSERT INTO touches (agent, repo, path, at, scanned, modified) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT (agent, repo, path) DO UPDATE \
             SET at = ?4, scanned = ?5, modified = ?6 \
             WHERE touches.scanned = 1 OR excluded.scanned = 0",
            params![me, req.repo, path, now, req.scanned, modified],
        )?;
        if written > 0 {
            recorded.push(path.clone());
        }
    }
    cx.db.execute(
        "UPDATE leases SET expires_at = MAX(expires_at, ?4) \
         WHERE agent = ?1 AND repo = ?2 AND expires_at > ?3",
        params![
            req.agent.as_str(),
            req.repo,
            now,
            expires(cx, cx.s.lease_ms())
        ],
    )?;
    let overlaps = overlaps(cx, &req.agent, &req.repo, &req.paths)?;
    if !recorded.is_empty() {
        cx.emit(
            None,
            me,
            EventType::FilesTouched,
            None,
            serde_json::json!({
                "repo": req.repo,
                "paths": recorded,
                "overlaps": overlaps.iter().filter(|o| recorded.contains(&o.path)).count(),
            }),
        )?;
    }
    Ok(TouchResult { overlaps })
}

/// Registered checkout metadata for an agent, used to distinguish same-checkout vs
/// other-checkout/worktree overlaps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AgentCheckout {
    pub device: String,
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub cwd: Option<String>,
}

/// Looks up an agent's registered `(device, repo, branch, cwd)`.
pub(crate) fn agent_checkout(cx: &Ctx<'_>, agent: &str) -> Result<Option<AgentCheckout>> {
    cx.db
        .prepare_cached("SELECT device, repo, branch, cwd FROM agents WHERE id = ?1")?
        .query_row([agent], |r| {
            Ok(AgentCheckout {
                device: r.get(0)?,
                repo: r.get(1)?,
                branch: r.get(2)?,
                cwd: r.get(3)?,
            })
        })
        .optional()
        .map_err(Into::into)
}

fn normalize_checkout_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

/// True when a relative subpath between an enclosing directory and a nested directory enters
/// a nested git worktree container (such as `.claude/worktrees/...`, `.codex/worktrees/...`,
/// or `.worktrees/...`).
fn is_nested_worktree_tail(tail: &Path) -> bool {
    let comps: Vec<_> = tail
        .components()
        .filter_map(|c| match c {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    comps.contains(&".worktrees")
        || comps
            .windows(2)
            .any(|w| w[0].starts_with('.') && w[1] == "worktrees")
}

/// Determines whether `peer` is working in a different checkout/worktree from `me` for
/// `overlap_repo`, and returns the peer's registered branch when it belongs to `overlap_repo`.
///
/// Conservative on ambiguity: returns `false` (same checkout -> `re-read before editing`)
/// unless there is positive evidence that the two agents do not share a working tree:
/// - different devices,
/// - both registered on `overlap_repo` with non-equal paths and different branches,
/// - both registered on `overlap_repo` with disjoint `cwd` paths (neither encloses the other)
///   or a nested worktree subpath (`.claude/worktrees/...` or `.worktrees/...`), or
/// - both registered on `overlap_repo` with different branches when either `cwd` is absent.
pub(crate) fn peer_checkout_context(
    me: &AgentCheckout,
    peer: &AgentCheckout,
    overlap_repo: &str,
) -> (bool, Option<String>) {
    let peer_branch = peer
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|b| !b.is_empty() && peer.repo.as_deref() == Some(overlap_repo))
        .map(str::to_owned);
    if me.device != peer.device {
        return (true, peer_branch);
    }
    if me.repo.as_deref() != Some(overlap_repo) || peer.repo.as_deref() != Some(overlap_repo) {
        return (false, peer_branch);
    }
    let my_branch = me
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|b| !b.is_empty());
    let their_branch = peer_branch.as_deref();
    let branches_differ = matches!((my_branch, their_branch), (Some(a), Some(b)) if a != b);
    let my_cwd = me.cwd.as_deref().and_then(normalize_checkout_path);
    let their_cwd = peer.cwd.as_deref().and_then(normalize_checkout_path);
    let other_checkout = match (my_cwd, their_cwd) {
        (Some(a), Some(b)) => {
            if a == b {
                false
            } else if branches_differ {
                true
            } else if let Ok(tail) = b.strip_prefix(&a) {
                is_nested_worktree_tail(tail)
            } else if let Ok(tail) = a.strip_prefix(&b) {
                is_nested_worktree_tail(tail)
            } else {
                true
            }
        }
        _ => branches_differ,
    };
    (other_checkout, peer_branch)
}

/// Live peers' leases covering `paths`, and peers' touches of them within the window.
fn overlaps(cx: &Ctx<'_>, me: &AgentId, repo: &str, paths: &[String]) -> Result<Vec<Overlap>> {
    let mut out = Vec::new();
    let now = cx.now_ms();
    let my_checkout = agent_checkout(cx, me.as_str())?;
    let mut peer_checkouts: HashMap<String, Option<AgentCheckout>> = HashMap::new();
    let leases: Vec<(String, String, i64, i64, Option<String>)> = cx
        .db
        .prepare_cached(
            "SELECT agent, glob, created_at, id, task FROM leases \
             WHERE repo = ?1 AND expires_at > ?2 AND agent != ?3 ORDER BY created_at, id",
        )?
        .query_map(params![repo, now, me.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let my_leases: Vec<(String, i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT glob, created_at, id FROM leases \
             WHERE repo = ?1 AND expires_at > ?2 AND agent = ?3 ORDER BY created_at, id",
        )?
        .query_map(params![repo, now, me.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let globs: Vec<Glob<'_>> = leases.iter().map(|(_, g, _, _, _)| Glob::new(g)).collect();
    let my_globs: Vec<Glob<'_>> = my_leases.iter().map(|(g, _, _)| Glob::new(g)).collect();
    let family = delegation_family(cx, me.as_str())?;
    let window_start = now - cx.s.touch_ms();
    let mut checkout_for = |agent: &str| -> Result<(bool, Option<String>)> {
        let Some(mine) = my_checkout.as_ref() else {
            return Ok((false, None));
        };
        if !peer_checkouts.contains_key(agent) {
            let loaded = agent_checkout(cx, agent)?;
            peer_checkouts.insert(agent.to_owned(), loaded);
        }
        Ok(peer_checkouts
            .get(agent)
            .and_then(Option::as_ref)
            .map_or((false, None), |peer| {
                peer_checkout_context(mine, peer, repo)
            }))
    };
    for path in paths {
        let my_earliest = my_leases
            .iter()
            .zip(&my_globs)
            .find(|(_, g)| g.matches(path))
            .map(|((_, created_at, id), _)| (*created_at, *id));
        for ((agent, _, at, id, task), glob) in leases.iter().zip(&globs) {
            if glob.matches(path) && is_live(cx, agent)? && !family.contains(agent) {
                let (other_checkout, branch) = checkout_for(agent)?;
                out.push(Overlap {
                    path: path.clone(),
                    agent: parse_id(agent)?,
                    handle: handle_of(cx, agent)?,
                    via: "lease".to_owned(),
                    at: ts(*at),
                    task: task.as_deref().map(parse_id).transpose()?,
                    your_lease_earlier: my_earliest.map(|mine| mine < (*at, *id)),
                    other_checkout,
                    branch,
                });
            }
        }
        let touches: Vec<(String, i64)> = cx
            .db
            .prepare_cached(&OVERLAP_TOUCHES)?
            .query_map(params![repo, path, me.as_str(), window_start], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for (agent, at) in touches {
            if family.contains(&agent) {
                continue;
            }
            let (other_checkout, branch) = checkout_for(&agent)?;
            out.push(Overlap {
                path: path.clone(),
                agent: parse_id(&agent)?,
                handle: handle_of(cx, &agent)?,
                via: "touch".to_owned(),
                at: ts(at),
                task: None,
                your_lease_earlier: None,
                other_checkout,
                branch,
            });
        }
    }
    Ok(out)
}

/// Deletes expired leases, recording `lease_expired` for each.
pub(crate) fn sweep_expired(cx: &mut Ctx<'_>) -> Result<usize> {
    let expired: Vec<Lease> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {LEASE_COLUMNS} FROM leases WHERE expires_at <= ?1 ORDER BY id"
        ))?
        .query_map([cx.now_ms()], lease_row)?
        .collect::<rusqlite::Result<_>>()?;
    for lease in &expired {
        cx.db
            .execute("DELETE FROM leases WHERE id = ?1", [lease.id])?;
        cx.emit(
            None,
            "server",
            EventType::LeaseExpired,
            lease.task.as_ref(),
            serde_json::json!({
                "id": lease.id,
                "agent": lease.agent,
                "repo": lease.repo,
                "glob": lease.glob,
            }),
        )?;
    }
    Ok(expired.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn glob_matches(glob: &str, path: &str) -> bool {
        Glob::new(glob).matches(path)
    }

    #[test]
    fn glob_overlap() {
        assert!(globs_overlap("crates/**", "crates/board/*.rs"));
        assert!(globs_overlap("src/*.rs", "src/lib.rs"));
        assert!(globs_overlap("src/lib.rs", "src/lib.rs"));
        assert!(globs_overlap("**", "web/index.html"));
        assert!(!globs_overlap("src/*.rs", "src/*.toml"));
        assert!(!globs_overlap("src/*", "src/a/b.rs"));
        assert!(!globs_overlap("web/**", "crates/**"));
        assert!(glob_matches(
            "crates/board-server/**",
            "crates/board-server/src/lib.rs"
        ));
        assert!(!glob_matches("src/*.rs", "src/a/b.rs"));
    }

    #[test]
    fn glob_overlap_rejects_disjoint_final_segment_affixes_and_keeps_compatible_ones() {
        // Acceptance: disjoint extensions do not overlap; compatible prefix+suffix stays true.
        assert!(!globs_overlap("research/texts/*.md", "research/**/*.py"));
        assert!(!globs_overlap("research/**/*.py", "research/texts/*.md"));
        assert!(globs_overlap("research/texts/*.md", "research/**/search*"));
        assert!(globs_overlap("research/**/search*", "research/texts/*.md"));

        // Disjoint literal prefixes or suffixes across recursive globs.
        assert!(!globs_overlap(
            "research/texts/foo*.md",
            "research/**/bar*.md"
        ));
        assert!(!globs_overlap(
            "research/texts/*_test.rs",
            "research/**/*_spec.rs"
        ));
        assert!(!globs_overlap(
            "research/texts/shiji.md",
            "research/**/*.py"
        ));
        assert!(!globs_overlap(
            "research/texts/shiji.md",
            "research/**/search*"
        ));
        assert!(!globs_overlap(
            "research/texts/foo.md",
            "research/**/foo.md.bak*"
        ));
        assert!(!globs_overlap("research/**/foo.md", "research/**/bar.md"));

        // Compatible prefixes/suffixes, UTF-8 names, and conservative complex syntax stay true.
        assert!(globs_overlap("research/texts/foo*", "research/**/foobar*"));
        assert!(globs_overlap(
            "research/texts/*_test.rs",
            "research/**/*.rs"
        ));
        assert!(globs_overlap("research/texts/foo.md", "research/**/foo*"));
        assert!(globs_overlap("research/**", "research/texts/*.md"));
        assert!(globs_overlap("research/texts/**", "research/**/*.md"));
        assert!(globs_overlap(
            "research/{a/b.md,c/d.py}",
            "research/**/*.md"
        ));
        assert!(!globs_overlap(
            "research/texts/史記*.md",
            "research/**/*.py"
        ));
        assert!(globs_overlap("research/texts/史記*.md", "research/**/史*"));
    }

    #[test]
    fn matching_overlap_paths_filters_and_caps_at_limit() {
        let tracked = [
            "research/texts/alpha.md",
            "research/texts/search_1.md",
            "research/texts/search_2.md",
            "research/texts/search_3.md",
            "research/texts/search_4.md",
            "research/texts/search_5.md",
            "research/texts/search_6.md",
            "research/scripts/search.py",
        ];
        let (matched, total) =
            matching_overlap_paths(&["research/texts/*.md"], "research/**/search*", &tracked, 5);
        assert_eq!(total, 6);
        assert_eq!(
            matched,
            vec![
                "research/texts/search_1.md",
                "research/texts/search_2.md",
                "research/texts/search_3.md",
                "research/texts/search_4.md",
                "research/texts/search_5.md",
            ]
        );

        let (none, zero) =
            matching_overlap_paths(&["research/texts/*.md"], "research/**/other*", &tracked, 5);
        assert!(none.is_empty());
        assert_eq!(zero, 0);
    }
}
