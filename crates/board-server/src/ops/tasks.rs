use std::collections::{HashSet, VecDeque};

use board_proto::{
    AddNote, AgentId, AgentState, ApprovedProposalAccept, ApprovedTaskDrop, ApprovedTaskExpedite,
    ApprovedTaskTake, Board, BoardSlug, BoardStatus, ConflictKeySpec, CreateTask, DeviceName,
    DeviceRole, DoneTask, EVIDENCE_ITEMS_MAX, ErrorCode, EventType, EvidenceKind, Note, NoteKind,
    Priority, RankTasks, RankedTasks, ResourceWeight, SUMMARY_CHARS_MAX, TASKS_Q_CHARS_MAX,
    TASKS_Q_WORDS_MAX, TaintEffect, TaintToleration, Task, TaskAffinity, TaskChange, TaskId,
    TaskOrigin, TaskSize, TaskStatus, Timestamp, UpdateTask,
};
use chrono::{DateTime, TimeDelta};
use rusqlite::{OptionalExtension, params};

use crate::config::Settings;
use crate::db::{Ctx, enum_str, parse_id, proposal_sql, ready_sql, ts};
use crate::error::{
    Error, Result, bad_transition, conflict, forbidden, invalid, not_found, refused,
};
use crate::ops::devices::check_token;
use crate::ops::feedback::{DUPLICATE_DEPTH_MAX, LIVE_ITEMS};
use crate::ops::{join_board, note_agent_seen, touch_agent};
use crate::store::{
    ExactMatch, NamedParams, SearchSpec, count_partial_matches, find_agent, get_board_uncounted,
    get_task, handle_of, is_live, load_tasks_found, load_tasks_up_to, search_task_rank, seen,
};
use crate::text::{ago, canonicalize_task_repo, check_line, check_text, normalize_repo};

/// Status changes allowed through `PATCH` (`docs/API.md`). A parked task moves between
/// `review` and `blocked` directly as what it waits on changes; an unowned `open` task
/// may move directly to `review` when claimable, atomically claiming it for the caller
/// (without applying the `doing` / board concurrency limits since `review` does not occupy
/// a `doing` slot, matching `POST /v1/tasks/{id}/done`).
pub(crate) fn transition_allowed(from: TaskStatus, to: TaskStatus) -> bool {
    use TaskStatus::*;
    matches!(
        (from, to),
        (Open, Blocked | Review | Dropped)
            | (Doing, Blocked | Review | Open | Dropped)
            | (Blocked, Open | Doing | Review | Dropped)
            | (Review, Open | Doing | Blocked | Dropped)
            | (Done | Dropped, Open)
    )
}

fn allowed_targets(from: TaskStatus) -> Vec<&'static str> {
    use TaskStatus::*;
    [Open, Doing, Blocked, Review, Done, Dropped]
        .into_iter()
        .filter(|to| transition_allowed(from, *to))
        .map(status_str)
        .collect()
}

pub(crate) fn status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Open => "open",
        TaskStatus::Doing => "doing",
        TaskStatus::Blocked => "blocked",
        TaskStatus::Review => "review",
        TaskStatus::Done => "done",
        TaskStatus::Dropped => "dropped",
    }
}

fn parse_status_str(raw: &str) -> Option<TaskStatus> {
    match raw {
        "open" => Some(TaskStatus::Open),
        "doing" => Some(TaskStatus::Doing),
        "blocked" => Some(TaskStatus::Blocked),
        "review" => Some(TaskStatus::Review),
        "done" => Some(TaskStatus::Done),
        "dropped" => Some(TaskStatus::Dropped),
        _ => None,
    }
}

/// Parses `status` from `GET /v1/tasks`: a single status, a comma-separated list of
/// statuses (deduplicated in order), or `"ready"` as an alias for `ready=true`. Empty,
/// unknown, mixed (`ready` with stored statuses), or conflicting (`status=ready` with
/// `ready=false`) filters fail with `400 invalid`.
pub(crate) fn parse_status_filter(
    raw: Option<&str>,
    ready: Option<bool>,
) -> Result<(Vec<TaskStatus>, Option<bool>)> {
    let Some(raw) = raw else {
        return Ok((Vec::new(), ready));
    };
    let mut statuses = Vec::new();
    let mut saw_ready = false;
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed == "ready" {
            saw_ready = true;
            continue;
        }
        let status = parse_status_str(trimmed).ok_or_else(|| {
            invalid(
                format!(
                    "invalid status {trimmed:?}; expected one of open, doing, blocked, review, done, dropped, or ready"
                ),
                "send status=<status> (or a comma-separated list such as status=open,doing,blocked) or status=ready / ready=true",
            )
        })?;
        if !statuses.contains(&status) {
            statuses.push(status);
        }
    }
    if saw_ready && !statuses.is_empty() {
        return Err(invalid(
            "cannot combine status \"ready\" with other statuses: ready is a filter for ready open tasks, not a stored status",
            "send status=ready (or ready=true) alone, or a comma-separated list of stored statuses such as status=open,doing,blocked",
        ));
    }
    if saw_ready && ready == Some(false) {
        return Err(invalid(
            "status=ready conflicts with ready=false",
            "send either status=ready (or ready=true) or ready=false, not both",
        ));
    }
    let effective_ready = if saw_ready { Some(true) } else { ready };
    Ok((statuses, effective_ready))
}

pub(crate) fn priority_str(priority: Priority) -> &'static str {
    match priority {
        Priority::P1 => "p1",
        Priority::P2 => "p2",
        Priority::P3 => "p3",
    }
}

fn check_body(s: &Settings, body: &str, acceptance: &str) -> Result<()> {
    check_text("body", body, s.body_chars)?;
    check_text("acceptance", acceptance, s.body_chars)
}

fn resolve_create_proposal(explicit: Option<bool>, title: &str, body: &str) -> Result<bool> {
    board_proto::resolve_create_proposal(explicit, title, body).map_err(|next| {
        invalid(
            "task title or body starts like a proposal without `Proposal:` or proposal=true",
            next,
        )
    })
}

fn check_proposal_text(title: &str, body: &str, feedback: bool, accepted_auto: bool) -> Result<()> {
    if let Err(next) = board_proto::check_proposal_text(title, body, feedback, accepted_auto) {
        return Err(invalid(
            "task title or body starts like a proposal without `Proposal:` or proposal=true",
            next,
        ));
    }
    Ok(())
}

fn is_unaccepted_proposal(task: &Task) -> bool {
    task.is_proposal.unwrap_or(false) && !task.auto && task.feedback.is_none()
}

const TASK_UNITS_MAX: u32 = 64;
const TASK_REQUIRES_MAX: usize = 20;
const TASK_TOLERATIONS_MAX: usize = 20;
const TASK_CONFLICT_KEYS_MAX: usize = 20;
const TASK_AFFINITY_DEVICES_MAX: usize = 10;

fn check_weight(weight: Option<ResourceWeight>) -> Result<()> {
    if weight == Some(ResourceWeight::Unknown) {
        return Err(invalid(
            "unknown resource weight",
            "send weight as light, standard or heavy",
        ));
    }
    Ok(())
}

fn check_origin(origin: Option<TaskOrigin>) -> Result<()> {
    if origin == Some(TaskOrigin::Unknown) {
        return Err(invalid(
            "unknown task origin",
            "send origin as user, feedback or agent",
        ));
    }
    Ok(())
}

fn check_size(size: Option<TaskSize>) -> Result<()> {
    if size == Some(TaskSize::Unknown) {
        return Err(invalid("unknown task size", "send size as xs, s, m or l"));
    }
    Ok(())
}

fn check_resource_units(units: Option<u32>) -> Result<()> {
    if let Some(u) = units
        && !(1..=TASK_UNITS_MAX).contains(&u)
    {
        return Err(invalid(
            format!("resource_units={u} is out of range"),
            format!("send resource_units between 1 and {TASK_UNITS_MAX}"),
        ));
    }
    Ok(())
}

fn check_requires(items: Vec<String>) -> Result<Vec<String>> {
    if items.len() > TASK_REQUIRES_MAX {
        return Err(invalid(
            format!("a task has at most {TASK_REQUIRES_MAX} capability requirements"),
            format!("send at most {TASK_REQUIRES_MAX} entries in requires"),
        ));
    }
    let mut out = Vec::new();
    for item in items {
        let clean = check_token("requires", &item, 64)?;
        if !out.contains(&clean) {
            out.push(clean);
        }
    }
    Ok(out)
}

fn check_tolerations(items: Vec<TaintToleration>) -> Result<Vec<TaintToleration>> {
    if items.len() > TASK_TOLERATIONS_MAX {
        return Err(invalid(
            format!("a task has at most {TASK_TOLERATIONS_MAX} tolerations"),
            format!("send at most {TASK_TOLERATIONS_MAX} entries in tolerations"),
        ));
    }
    let mut out = Vec::new();
    for tol in items {
        if tol.effect == Some(TaintEffect::Unknown) {
            return Err(invalid(
                "unknown taint effect in tolerations",
                "send effect as no_schedule, prefer_no_schedule, or omit it",
            ));
        }
        let key = check_token("toleration key", &tol.key, 64)?;
        let value = tol
            .value
            .map(|v| check_token("toleration value", &v, 64))
            .transpose()?;
        let entry = TaintToleration {
            key,
            value,
            effect: tol.effect,
        };
        if !out.contains(&entry) {
            out.push(entry);
        }
    }
    Ok(out)
}

pub(crate) fn check_conflict_keys(items: Vec<ConflictKeySpec>) -> Result<Vec<ConflictKeySpec>> {
    if items.len() > TASK_CONFLICT_KEYS_MAX {
        return Err(invalid(
            format!("a task has at most {TASK_CONFLICT_KEYS_MAX} conflict keys"),
            format!("send at most {TASK_CONFLICT_KEYS_MAX} entries in conflict_keys"),
        ));
    }
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for spec in items {
        let key = check_token("conflict_key", &spec.key, 128)?;
        if !(1..=TASK_UNITS_MAX).contains(&spec.max) {
            return Err(invalid(
                format!("conflict_keys[{key:?}].max={} is out of range", spec.max),
                format!("send conflict_key max between 1 and {TASK_UNITS_MAX}"),
            ));
        }
        if !seen.insert(key.clone()) {
            return Err(invalid(
                format!("conflict key {key:?} is listed twice"),
                "list each conflict key once with its max concurrency",
            ));
        }
        out.push(ConflictKeySpec { key, max: spec.max });
    }
    Ok(out)
}

fn check_affinity(mut affinity: TaskAffinity) -> Result<TaskAffinity> {
    if affinity.preferred_devices.len() > TASK_AFFINITY_DEVICES_MAX {
        return Err(invalid(
            format!("affinity lists at most {TASK_AFFINITY_DEVICES_MAX} preferred devices"),
            format!("send at most {TASK_AFFINITY_DEVICES_MAX} preferred_devices"),
        ));
    }
    let mut devices = Vec::new();
    for d in affinity.preferred_devices {
        if !devices.contains(&d) {
            devices.push(d);
        }
    }
    affinity.preferred_devices = devices;
    Ok(affinity)
}

fn json_vec_opt<T: serde::Serialize>(items: &[T]) -> Option<String> {
    (!items.is_empty()).then(|| serde_json::to_string(items).expect("routing list serializes"))
}

pub(crate) fn validate_create(mut req: CreateTask, s: &Settings) -> Result<CreateTask> {
    crate::auth::check_known_agent_id("agent", &req.agent)?;
    check_line("title", &req.title, s.title_chars)?;
    check_body(s, &req.body, &req.acceptance)?;
    resolve_create_proposal(req.proposal, &req.title, &req.body)?;
    if req.blockers.len() > 20 {
        return Err(invalid(
            "a task has at most 20 blockers",
            "split the task, or depend on a parent task instead",
        ));
    }
    if let Some(repo) = req.repo.as_deref() {
        normalize_repo(repo)?;
    }
    check_weight(req.weight)?;
    check_origin(req.origin)?;
    check_size(req.size)?;
    let rank_modes = usize::from(req.rank.is_some())
        + usize::from(req.rank_top)
        + usize::from(req.before.is_some())
        + usize::from(req.after.is_some());
    if rank_modes > 1 {
        return Err(invalid(
            "rank, rank_top, before and after are mutually exclusive",
            "send at most one of rank, rank_top, before or after",
        ));
    }
    check_resource_units(req.resource_units)?;
    req.requires = check_requires(req.requires)?;
    req.tolerations = check_tolerations(req.tolerations)?;
    req.conflict_keys = check_conflict_keys(req.conflict_keys)?;
    req.affinity = req.affinity.map(check_affinity).transpose()?;
    req.preferred_runner = req
        .preferred_runner
        .as_deref()
        .map(|r| check_token("preferred_runner", r, 40))
        .transpose()?;
    Ok(req)
}

/// Checks a `PATCH` body and returns it as `update` takes it: a blank `blocked_reason`,
/// which clients send for "no reason", is read as absent, so it changes nothing.
pub(crate) fn validate_update(mut req: UpdateTask, s: &Settings) -> Result<UpdateTask> {
    if let Some(owner) = &req.owner {
        crate::auth::check_known_agent_id("owner", owner)?;
    }
    if let Some(title) = &req.title {
        check_line("title", title, s.title_chars)?;
    }
    check_body(
        s,
        req.body.as_deref().unwrap_or(""),
        req.acceptance.as_deref().unwrap_or(""),
    )?;
    req.blocked_reason = req.blocked_reason.filter(|r| !r.trim().is_empty());
    if let Some(reason) = &req.blocked_reason {
        check_line("blocked_reason", reason, s.note_chars)?;
    }
    // A blank reason is read as absent, so a drop that needs one is refused for want of it.
    req.reason = req.reason.filter(|r| !r.trim().is_empty());
    if let Some(reason) = &req.reason {
        if req.status != Some(TaskStatus::Dropped) {
            return Err(invalid(
                "reason applies only to a drop",
                "send status=dropped with the reason; for a blocked task send it as \
                 blocked_reason; else add the text as a note (task_note)",
            ));
        }
        check_text("reason", reason, s.note_chars)?;
    }
    if req.blockers.as_ref().is_some_and(|b| b.len() > 20) {
        return Err(invalid(
            "a task has at most 20 blockers",
            "split the task, or depend on a parent task instead",
        ));
    }
    if let Some(Some(repo)) = &req.repo {
        normalize_repo(repo)?;
    }
    if let Some(weight) = req.weight {
        check_weight(weight)?;
    }
    if let Some(size) = req.size {
        check_size(size)?;
    }
    let rank_modes = usize::from(req.rank.is_some())
        + usize::from(req.before.is_some())
        + usize::from(req.after.is_some());
    if rank_modes > 1 {
        return Err(invalid(
            "rank, before and after are mutually exclusive",
            "send at most one of rank, before or after",
        ));
    }
    if let Some(units) = req.resource_units {
        check_resource_units(units)?;
    }
    if let Some(requires) = req.requires.take() {
        req.requires = Some(check_requires(requires)?);
    }
    if let Some(tolerations) = req.tolerations.take() {
        req.tolerations = Some(check_tolerations(tolerations)?);
    }
    if let Some(conflict_keys) = req.conflict_keys.take() {
        req.conflict_keys = Some(check_conflict_keys(conflict_keys)?);
    }
    if let Some(affinity) = req.affinity.take() {
        req.affinity = Some(affinity.map(check_affinity).transpose()?);
    }
    if let Some(preferred_runner) = req.preferred_runner.take() {
        req.preferred_runner = Some(
            preferred_runner
                .as_deref()
                .map(|r| check_token("preferred_runner", r, 40))
                .transpose()?,
        );
    }
    Ok(req)
}

pub(crate) fn validate_done(req: &DoneTask, id: &TaskId) -> Result<()> {
    if req.evidence.is_empty() {
        return Err(Error::api(
            ErrorCode::EvidenceRequired,
            format!("done needs evidence for {id}"),
            "send at least one evidence item: a check with its exit_code, a commit, a pr or an artifact",
        ));
    }
    if req.evidence.len() > EVIDENCE_ITEMS_MAX {
        return Err(invalid(
            format!("at most {EVIDENCE_ITEMS_MAX} evidence items"),
            "send the checks and commits that show the acceptance is met",
        ));
    }
    if let Some(summary) = &req.summary {
        if summary.trim().is_empty() {
            return Err(invalid(
                "summary is empty",
                "send what changed and what the user should know, or leave summary out",
            ));
        }
        check_text("summary", summary, SUMMARY_CHARS_MAX)?;
    }
    for item in &req.evidence {
        check_line(
            "evidence value",
            &item.value,
            board_proto::EVIDENCE_VALUE_CHARS_MAX,
        )?;
        if item.kind == EvidenceKind::Check && item.exit_code.is_none() {
            return Err(Error::api(
                ErrorCode::EvidenceRequired,
                format!("check evidence {:?} has no exit_code", item.value),
                "send the command's exit_code with each check",
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_note(req: &AddNote, s: &Settings) -> Result<()> {
    if req.text.trim().is_empty() {
        return Err(invalid("note text is empty", "send the note text"));
    }
    check_text("text", &req.text, s.note_chars)
}

fn version_conflict(task: &Task, sent: i64) -> Error {
    conflict(
        format!(
            "{} is at version {}; you sent {sent}",
            task.id, task.version
        ),
        format!(
            "re-read {} (task_show) and retry with version {}",
            task.id, task.version
        ),
    )
}

/// The owner's identity for messages: handle and when it was last seen.
fn owner_desc(cx: &Ctx<'_>, owner: &AgentId) -> Result<String> {
    let handle = handle_of(cx, owner.as_str())?;
    Ok(match seen(cx, owner.as_str())? {
        Some(s) => format!(
            "{handle} (seen {} ago)",
            ago(TimeDelta::milliseconds(cx.now_ms() - s.last_seen))
        ),
        None => handle,
    })
}

/// Blockers must exist and not form a cycle. They may be on any board: the task is not
/// ready until they are done, wherever they are.
fn check_blockers(cx: &Ctx<'_>, task: Option<&TaskId>, blockers: &[TaskId]) -> Result<Vec<TaskId>> {
    let mut out: Vec<TaskId> = Vec::with_capacity(blockers.len());
    for blocker in blockers {
        if out.contains(blocker) {
            continue;
        }
        if Some(blocker) == task {
            return Err(invalid(
                format!("{blocker} cannot block itself"),
                "remove it from blockers",
            ));
        }
        if !cx.exists("SELECT 1 FROM tasks WHERE id = ?1", [blocker.as_str()])? {
            let board = blocker.board();
            let next = if cx.exists("SELECT 1 FROM boards WHERE slug = ?1", [board.as_str()])? {
                format!("check the id; task_list board={board} lists the tasks")
            } else {
                format!("there is no board {board}; check the id (board_status lists the boards)")
            };
            return Err(invalid(format!("blocker {blocker} does not exist"), next));
        }
        out.push(blocker.clone());
    }
    if let Some(task) = task {
        // A cycle exists if the task is reachable from a new blocker through blockers.
        let mut queue: VecDeque<String> = out.iter().map(|b| b.to_string()).collect();
        let mut visited: HashSet<String> = HashSet::new();
        let mut stmt = cx
            .db
            .prepare_cached("SELECT blocker FROM task_blockers WHERE task = ?1")?;
        while let Some(current) = queue.pop_front() {
            if !visited.insert(current.clone()) {
                continue;
            }
            let next: Vec<String> = stmt
                .query_map([&current], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for n in next {
                if n == task.as_str() {
                    return Err(invalid(
                        format!(
                            "{current} already waits on {task}, so blocking {task} on it forms a cycle"
                        ),
                        "remove that blocker; split the work if both depend on each other",
                    ));
                }
                queue.push_back(n);
            }
        }
    }
    Ok(out)
}

fn set_blockers(cx: &Ctx<'_>, task: &TaskId, blockers: &[TaskId]) -> Result<()> {
    cx.db
        .execute("DELETE FROM task_blockers WHERE task = ?1", [task.as_str()])?;
    for blocker in blockers {
        cx.db.execute(
            "INSERT INTO task_blockers (task, blocker) VALUES (?1, ?2)",
            params![task.as_str(), blocker.as_str()],
        )?;
    }
    Ok(())
}

/// Shifts non-closed tasks in `(board, priority)` (excluding `exclude`) whose `rank >= from_rank`
/// down by `+1` and emits a `task_updated` rank event for each shifted task without changing its
/// version or `updated_at`.
fn shift_ranks_from(
    cx: &mut Ctx<'_>,
    board: &BoardSlug,
    priority: Priority,
    from_rank: u32,
    exclude: Option<&TaskId>,
    actor: &str,
) -> Result<()> {
    let shifted: Vec<(TaskId, u32)> = cx
        .db
        .prepare_cached(
            "SELECT id, rank FROM tasks \
             WHERE board = ?1 AND priority = ?2 AND status NOT IN ('done', 'dropped') \
               AND rank IS NOT NULL AND rank >= ?3 AND id IS NOT ?4 \
             ORDER BY rank DESC, number DESC",
        )?
        .query_map(
            params![
                board.as_str(),
                priority_str(priority),
                from_rank,
                exclude.map(TaskId::as_str)
            ],
            |r| {
                let id: TaskId = parse_id(&r.get::<_, String>(0)?)?;
                let rank: u32 = r.get::<_, i64>(1)?.max(0) as u32;
                Ok((id, rank))
            },
        )?
        .collect::<rusqlite::Result<_>>()?;
    for (id, old_rank) in shifted {
        let new_rank = old_rank.saturating_add(1);
        cx.db.execute(
            "UPDATE tasks SET rank = ?2 WHERE id = ?1",
            params![id.as_str(), new_rank],
        )?;
        cx.emit(
            Some(board),
            actor,
            EventType::TaskUpdated,
            Some(&id),
            serde_json::json!({ "fields": ["rank"], "rank": new_rank }),
        )?;
    }
    Ok(())
}

struct RelativeRankPlan {
    target_rank: u32,
    shift_from: Option<u32>,
    rank_anchor: Option<(TaskId, u32)>,
}

/// Validates and computes a relative rank placement plan (`before` or `after` `anchor_id`)
/// inside `(board, priority)` without mutating any rows.
fn plan_relative_rank(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    priority: Priority,
    self_id: Option<&TaskId>,
    current_same_level_rank: Option<u32>,
    anchor_id: &TaskId,
    is_before: bool,
) -> Result<RelativeRankPlan> {
    if self_id == Some(anchor_id) {
        return Err(invalid(
            format!("{anchor_id} cannot be placed relative to itself"),
            "name another task on the same board and priority level",
        ));
    }
    let anchor = get_task(cx, anchor_id)?;
    if anchor.board != *board {
        return Err(invalid(
            format!("{anchor_id} is on board {}, not {board}", anchor.board),
            format!("name a task on board {board}"),
        ));
    }
    if anchor.priority != priority {
        return Err(invalid(
            format!(
                "{anchor_id} has priority {}, not {}",
                priority_str(anchor.priority),
                priority_str(priority)
            ),
            format!(
                "rank relative to a {} task, or change priority to {}",
                priority_str(priority),
                priority_str(anchor.priority)
            ),
        ));
    }
    if anchor.status.is_closed() {
        return Err(invalid(
            format!("{anchor_id} is closed and holds no rank"),
            "name an open, doing, review or blocked task",
        ));
    }
    match anchor.rank {
        Some(anchor_rank) => {
            let target = if is_before {
                anchor_rank.max(1)
            } else {
                anchor_rank.saturating_add(1)
            };
            let occupied_by_other: bool = cx.db.query_row(
                "SELECT EXISTS ( \
                     SELECT 1 FROM tasks \
                     WHERE board = ?1 AND priority = ?2 AND status NOT IN ('done', 'dropped') \
                       AND rank = ?3 AND id IS NOT ?4 \
                 )",
                params![
                    board.as_str(),
                    priority_str(priority),
                    target,
                    self_id.map(TaskId::as_str)
                ],
                |r| r.get(0),
            )?;
            let shift_from = if current_same_level_rank == Some(target) && !occupied_by_other {
                None
            } else if occupied_by_other {
                Some(target)
            } else {
                None
            };
            Ok(RelativeRankPlan {
                target_rank: target,
                shift_from,
                rank_anchor: None,
            })
        }
        None => {
            let max_rank: u32 = cx.db.query_row(
                "SELECT COALESCE(MAX(rank), 0) FROM tasks \
                 WHERE board = ?1 AND priority = ?2 AND status NOT IN ('done', 'dropped') \
                   AND id IS NOT ?3",
                params![
                    board.as_str(),
                    priority_str(priority),
                    self_id.map(TaskId::as_str)
                ],
                |r| Ok(r.get::<_, i64>(0)?.max(0) as u32),
            )?;
            let (self_rank, anchor_new_rank) = if is_before {
                (max_rank.saturating_add(1), max_rank.saturating_add(2))
            } else {
                (max_rank.saturating_add(2), max_rank.saturating_add(1))
            };
            Ok(RelativeRankPlan {
                target_rank: self_rank,
                shift_from: None,
                rank_anchor: Some((anchor_id.clone(), anchor_new_rank)),
            })
        }
    }
}

/// Applies the sibling mutations prepared by [`plan_relative_rank`].
fn apply_relative_rank(
    cx: &mut Ctx<'_>,
    board: &BoardSlug,
    priority: Priority,
    self_id: Option<&TaskId>,
    plan: RelativeRankPlan,
    actor: &str,
) -> Result<()> {
    if let Some(from_rank) = plan.shift_from {
        shift_ranks_from(cx, board, priority, from_rank, self_id, actor)?;
    }
    if let Some((anchor_id, anchor_new_rank)) = plan.rank_anchor {
        cx.db.execute(
            "UPDATE tasks SET rank = ?2 WHERE id = ?1",
            params![anchor_id.as_str(), anchor_new_rank],
        )?;
        cx.emit(
            Some(board),
            actor,
            EventType::TaskUpdated,
            Some(&anchor_id),
            serde_json::json!({ "fields": ["rank"], "rank": anchor_new_rank }),
        )?;
    }
    Ok(())
}

/// Computes and prepares the rank for placing a task relative to `anchor` (`before` or `after`)
/// inside `(board, priority)`. Validates the anchor before mutating any rows.
fn resolve_relative_rank(
    cx: &mut Ctx<'_>,
    board: &BoardSlug,
    priority: Priority,
    self_id: Option<&TaskId>,
    anchor_id: &TaskId,
    is_before: bool,
    actor: &str,
) -> Result<u32> {
    let plan = plan_relative_rank(cx, board, priority, self_id, None, anchor_id, is_before)?;
    let target = plan.target_rank;
    apply_relative_rank(cx, board, priority, self_id, plan, actor)?;
    Ok(target)
}

/// Validates and resolves rank placement for a newly created task.
fn resolve_create_rank(
    cx: &mut Ctx<'_>,
    req: &CreateTask,
    origin: TaskOrigin,
    proposal: bool,
    effective_claim: bool,
) -> Result<Option<u32>> {
    if let Some(ref anchor) = req.before {
        return Ok(Some(resolve_relative_rank(
            cx,
            &req.board,
            req.priority,
            None,
            anchor,
            true,
            req.agent.as_str(),
        )?));
    }
    if let Some(ref anchor) = req.after {
        return Ok(Some(resolve_relative_rank(
            cx,
            &req.board,
            req.priority,
            None,
            anchor,
            false,
            req.agent.as_str(),
        )?));
    }
    let place_top = req.rank_top
        || (req.rank.is_none() && origin == TaskOrigin::User && !proposal && !effective_claim);
    if place_top {
        shift_ranks_from(cx, &req.board, req.priority, 1, None, req.agent.as_str())?;
        return Ok(Some(1));
    }
    if let Some(r) = req.rank {
        let occupied: bool = cx.db.query_row(
            "SELECT EXISTS ( \
                 SELECT 1 FROM tasks \
                 WHERE board = ?1 AND priority = ?2 AND status NOT IN ('done', 'dropped') \
                   AND rank = ?3 \
             )",
            params![req.board.as_str(), priority_str(req.priority), r],
            |row| row.get(0),
        )?;
        if occupied {
            shift_ranks_from(cx, &req.board, req.priority, r, None, req.agent.as_str())?;
        }
        return Ok(Some(r));
    }
    Ok(None)
}

pub(crate) fn create(cx: &mut Ctx<'_>, mut req: CreateTask, by_user: bool) -> Result<Task> {
    let board = get_board_uncounted(cx, &req.board)?;
    req.repo = req
        .repo
        .as_deref()
        .map(|raw| canonicalize_task_repo(raw, &board.repos))
        .transpose()?;
    if by_user {
        note_agent_seen(cx, &req.agent)?;
    } else {
        touch_agent(cx, &req.agent)?;
    }
    if let Some(parent) = &req.parent {
        if parent.board() != req.board {
            let parent_board = parent.board();
            return Err(invalid(
                format!("parent {parent} is on another board"),
                format!(
                    "parent {parent} belongs to board {parent_board}, not {board}; a parent must \
                     be on the same board; for a task on another board, name it in the body, or \
                     make that task wait for this one by adding this one to its blockers",
                    board = req.board,
                ),
            ));
        }
        if !cx.exists("SELECT 1 FROM tasks WHERE id = ?1", [parent.as_str()])? {
            return Err(invalid(
                format!("parent {parent} does not exist"),
                "check the parent id",
            ));
        }
    }
    if req.expedited.is_some() && !by_user {
        return Err(forbidden(
            "only the user may set expedited",
            "bypassing the daily usage pace requires the user: create the task without expedited \
             and ask the user to expedite it (or when the user already approved expediting it in \
             their own words, run `board approved expedite <id> --said \"<their words>\"` after \
             creating it)",
        ));
    }
    let expedited = req.expedited.unwrap_or(false);
    if let Some(ref wait_dev) = req.wait_for_device {
        check_wait_for_device_exists(cx, wait_dev)?;
    }
    // A proposal waits for another agent's verdict, on every board: it is stored not auto
    // whatever was asked, and only an accept sets auto.
    let proposal = resolve_create_proposal(req.proposal, &req.title, &req.body)?;
    if proposal && req.claim {
        return Err(invalid(
            "a proposal cannot be claimed by the agent that files it",
            "file it without claim; another agent records a verdict, and an accept sets auto",
        ));
    }
    let auto = !proposal && req.auto.unwrap_or(board.autopilot);
    if auto {
        check_auto_device_requires(cx, &req.requires, &req.tolerations)?;
    }
    let blockers = check_blockers(cx, None, &req.blockers)?;
    let claim_held = if req.claim {
        check_claimable_new(cx, &board, &req, &blockers, expedited)?
    } else {
        None
    };
    let effective_claim = req.claim && claim_held.is_none();
    let origin = req.origin.unwrap_or_else(|| {
        if by_user || req.agent.as_str() == "user" {
            TaskOrigin::User
        } else {
            TaskOrigin::Agent
        }
    });
    // Validate & apply any relative/top rank shifts BEFORE allocating next_number so a bad
    // anchor never consumes a task number.
    let rank = resolve_create_rank(cx, &req, origin, proposal, effective_claim)?;
    let number: i64 = cx.db.query_row(
        "UPDATE boards SET next_number = next_number + 1 WHERE slug = ?1 RETURNING next_number - 1",
        [req.board.as_str()],
        |r| r.get(0),
    )?;
    let id = TaskId::new(&req.board, number as u64);
    let now = cx.now_ms();
    let not_before = req
        .not_before
        .map(|at| at.timestamp_millis())
        .filter(|&at| at > now);
    // A claimed task starts in doing, owned by its creator: no other agent sees it ready.
    // When the claim was held (paused or full board), the task is stored as open instead.
    let (status, owner, doing_since) = if effective_claim {
        (TaskStatus::Doing, Some(req.agent.as_str()), Some(now))
    } else {
        (TaskStatus::Open, None, None)
    };
    let wait_for_device = req.wait_for_device.as_ref().map(DeviceName::as_str);
    let wait_resume_status = wait_for_device.map(|_| "open");
    let ready_at = if status == TaskStatus::Open
        && !proposal
        && wait_for_device.is_none()
        && undone_blockers(cx, &blockers)?.is_empty()
    {
        Some(not_before.unwrap_or(now))
    } else {
        None
    };
    let origin_str = enum_str(&origin);
    let size_str = req.size.map(|sz| enum_str(&sz));
    let weight_str = req.weight.map(|w| enum_str(&w));
    let requires_json = json_vec_opt(&req.requires);
    let tolerations_json = json_vec_opt(&req.tolerations);
    let conflict_keys_json = json_vec_opt(&req.conflict_keys);
    let affinity_json = req
        .affinity
        .as_ref()
        .map(|a| serde_json::to_string(a).expect("affinity serializes"));
    cx.db.execute(
        "INSERT INTO tasks (id, board, number, parent, title, body, acceptance, status, priority, \
         auto, created_by, version, created_at, updated_at, not_before, owner, doing_since, \
         repo, weight, resource_units, requires_json, tolerations_json, conflict_keys_json, \
         affinity_json, preferred_runner, rank, origin, size, ready_at, expedited, \
         wait_for_device, wait_resume_status, is_proposal) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?13, ?8, ?9, ?10, 1, ?11, ?11, ?12, ?14, ?15, \
         ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31)",
        params![
            id.as_str(),
            req.board.as_str(),
            number,
            req.parent.as_ref().map(TaskId::as_str),
            req.title,
            req.body,
            req.acceptance,
            priority_str(req.priority),
            auto,
            req.agent.as_str(),
            now,
            not_before,
            status_str(status),
            owner,
            doing_since,
            req.repo,
            weight_str,
            req.resource_units,
            requires_json,
            tolerations_json,
            conflict_keys_json,
            affinity_json,
            req.preferred_runner,
            rank,
            origin_str,
            size_str,
            ready_at,
            expedited,
            wait_for_device,
            wait_resume_status,
            proposal,
        ],
    )?;
    set_blockers(cx, &id, &blockers)?;
    join_board(cx, &req.board, &req.agent)?;
    let mut payload = serde_json::json!({
        "title": req.title,
        "priority": req.priority,
        "origin": origin,
    });
    if proposal {
        payload["proposal"] = true.into();
    }
    if let Some(parent) = &req.parent {
        payload["parent"] = parent.as_str().into();
    }
    if let Some(r) = rank {
        payload["rank"] = r.into();
    }
    if let Some(sz) = req.size {
        payload["size"] = serde_json::json!(sz);
    }
    if effective_claim {
        payload["claimed"] = true.into();
    }
    if let Some(ref cause) = claim_held {
        payload["claim_requested"] = true.into();
        payload["claim_held"] = cause.as_str().into();
    }
    if expedited {
        payload["expedited"] = true.into();
    }
    if let Some(ref wait_dev) = req.wait_for_device {
        payload["wait_for_device"] = wait_dev.as_str().into();
    }
    cx.emit(
        Some(&req.board),
        req.agent.as_str(),
        EventType::TaskCreated,
        Some(&id),
        payload,
    )?;
    if effective_claim {
        // As a claim of an open task records it, so history and clients that follow
        // claims see who works on it.
        cx.emit(
            Some(&req.board),
            req.agent.as_str(),
            EventType::TaskClaimed,
            Some(&id),
            serde_json::json!({ "previous_owner": null }),
        )?;
        crate::ops::runs::sync_agent_doing_task(cx, &req.agent)?;
    } else if let Some(ref cause) = claim_held {
        record_refusal(cx, &id, req.agent.as_str(), cause, "held")?;
    }
    let mut task = get_task(cx, &id)?;
    task.claim_held = claim_held;
    Ok(task)
}

/// A task created with `claim` starts as a claim would leave it, so it must pass structural
/// preconditions (blockers done, no future `not_before`) before anything is written. When the
/// board is paused or at `min(parallel_tasks, pace_limit)`, returns `Ok(Some(cause))` so the
/// caller stores the task as `open` and records a held claim instead of refusing the whole call.
fn check_claimable_new(
    cx: &Ctx<'_>,
    board: &Board,
    req: &CreateTask,
    blockers: &[TaskId],
    expedited: bool,
) -> Result<Option<String>> {
    let waiting = holding_blockers(cx, req.parent.as_ref(), blockers, &req.agent)?;
    if !waiting.is_empty() {
        return Err(bad_transition(
            format!(
                "a claimed task starts in doing, but it would wait on {}",
                waiting.join(", ")
            ),
            format!(
                "add it without claim; it becomes ready when its blockers are done; \
                 {ALONGSIDE_RULE}"
            ),
        ));
    }
    if req
        .not_before
        .is_some_and(|at| at.timestamp_millis() > cx.now_ms())
    {
        return Err(bad_transition(
            "a claimed task starts in doing, but not_before is still ahead",
            "add it without claim, or without not_before if it should start now",
        ));
    }
    if let Some(ref wait_dev) = req.wait_for_device {
        return Err(bad_transition(
            format!(
                "a claimed task starts in doing, but it waits for device {wait_dev} to come online"
            ),
            "add it without claim so it parks until the device heartbeats online, or omit wait_for_device",
        ));
    }
    if let Some((cause, _)) = board_paused_hold(board) {
        return Ok(Some(cause));
    }
    let doing = doing_tasks(cx, &req.agent, None, req.parent.as_ref())?;
    if doing.len() >= cx.s.max_doing_per_agent as usize {
        return Err(refused(
            format!(
                "you already have {} in doing; nothing was created",
                doing.join(", ")
            ),
            format!(
                "finish {0} (task_done) or {1}, then add the task with claim again; or add it \
                 without claim",
                doing[0],
                park_hint(&doing[0])
            ),
        ));
    }
    if let Some((cause, _)) =
        board_limit_hold(cx, board, &req.agent, None, req.parent.as_ref(), expedited)?
    {
        return Ok(Some(cause));
    }
    Ok(None)
}

/// Duration (30 days) after which an unranked, untouched `p3` `agent`-origin open task
/// that blocks no active work is deterministically cooled into the Icebox (`cooled_at = now`).
pub(crate) const ICEBOX_COOL_AFTER_MS: i64 = 30 * 86_400_000;

/// Deterministic 30-day CoDel Icebox sweeper.
///
/// Auto-cools open tasks matching ALL of:
/// - `status = 'open'`, `cooled_at IS NULL`, `rank IS NULL`, `priority = 'p3'`, `origin = 'agent'`,
/// - unstarted & untouched for `>= 30 days` (`COALESCE(ready_at, created_at) <= now - 30d`,
///   `updated_at <= now - 30d`, and no notes in the last 30 days),
/// - NOT blocking any `open | doing | review | blocked` task,
/// - `not_before IS NULL OR not_before <= now`, and no active managed run.
///
/// Explicitly never cools `p1`, `p2`, `origin = 'user'`, `origin = 'feedback'`, ranked tasks
/// (`rank IS NOT NULL`), tasks on paused/closed boards, blockers of active work, or tasks with
/// future `not_before`. Records a Trail Rule `TaskUpdated` event (`reason = "ttl_cooled"`) for
/// each cooled task.
pub(crate) fn sweep_icebox(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let cutoff = now.saturating_sub(ICEBOX_COOL_AFTER_MS);
    let due: Vec<(TaskId, BoardSlug, i64)> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, MAX(COALESCE(t.ready_at, t.created_at), t.updated_at) \
             FROM tasks t \
             JOIN boards bd ON bd.slug = t.board \
             WHERE bd.status = 'active' \
               AND t.status = 'open' \
               AND t.cooled_at IS NULL \
               AND t.wait_for_device IS NULL \
               AND t.expedited = 0 \
               AND t.rank IS NULL \
               AND t.priority = 'p3' \
               AND t.origin = 'agent' \
               AND t.owner IS NULL \
               AND COALESCE(t.ready_at, t.created_at) <= ?1 \
               AND t.updated_at <= ?1 \
               AND (t.not_before IS NULL OR t.not_before <= ?2) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM notes n WHERE n.task = t.id AND n.at > ?1 \
               ) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM task_blockers b \
                   JOIN tasks dep ON dep.id = b.task \
                   WHERE b.blocker = t.id \
                     AND dep.status IN ('open', 'doing', 'review', 'blocked') \
               ) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM runs r \
                   WHERE r.task_id = t.id \
                     AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
               ) \
             ORDER BY t.board, t.number",
        )?
        .query_map(params![cutoff, now], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut cooled = 0;
    for (id, board, last_touch_ms) in due {
        let updated = cx.db.execute(
            "UPDATE tasks SET cooled_at = ?2, ready_at = NULL, version = version + 1, \
             updated_at = ?2 \
             WHERE id = ?1 AND status = 'open' AND cooled_at IS NULL",
            params![id.as_str(), now],
        )?;
        if updated == 0 {
            continue;
        }
        let idle_days = now.saturating_sub(last_touch_ms) / 86_400_000;
        cx.emit(
            Some(&board),
            "server",
            EventType::TaskUpdated,
            Some(&id),
            serde_json::json!({
                "fields": ["cooled_at", "ready_at"],
                "cooled_at": ts(now),
                "ready_at": null,
                "reason": "ttl_cooled",
                "cause": "ttl_cooled",
                "idle_days": idle_days,
                "threshold_days": 30,
                "last_activity_at": ts(last_touch_ms),
            }),
        )?;
        cooled += 1;
    }
    Ok(cooled)
}

/// Announces every `not_before` the clock has passed, once: a `task_updated` event by
/// `server` (no field changes; `not_before_passed` names the time) for open tasks, which
/// wakes the coordinator. The task itself is left as it is. Run by the sweeper.
pub(crate) fn announce_not_before(cx: &mut Ctx<'_>) -> Result<usize> {
    let due: Vec<(TaskId, BoardSlug, i64, String)> = cx
        .db
        .prepare_cached(
            "UPDATE tasks SET not_before_announced = 1 \
             WHERE not_before <= ?1 AND not_before_announced = 0 \
             RETURNING id, board, not_before, status",
        )?
        .query_map([cx.now_ms()], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
                r.get(3)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut announced = 0;
    for (id, board, at, status) in &due {
        // Only an open task can become ready; for the rest the date no longer matters.
        if status != "open" {
            continue;
        }
        cx.emit(
            Some(board),
            "server",
            EventType::TaskUpdated,
            Some(id),
            serde_json::json!({ "fields": [], "not_before_passed": ts(*at) }),
        )?;
        announced += 1;
    }
    Ok(announced)
}

/// Announces each task left in `review` for `review_quiet_secs` with no note from its
/// owner: a `task_updated` event by `server` (no field changes; `quiet_review` names the
/// last note or the move to review, `in_review_since` the move). The snapshot turns it into
/// an alert for the owner, or for the board's coordinator when the owner is gone. While the
/// task stays quiet it is announced again every `review_quiet_secs`; a note from the owner
/// or a new move to review starts the clock again. Run by the sweeper.
pub(crate) fn announce_quiet_reviews(cx: &mut Ctx<'_>) -> Result<usize> {
    let quiet: Vec<(TaskId, BoardSlug, i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT id, board, since, MAX(since, noted) FROM ( \
               SELECT t.id, t.board, \
                 COALESCE((SELECT MAX(e.at) FROM events e WHERE e.task = t.id \
                   AND e.type = 'task_updated' \
                   AND json_extract(e.payload, '$.to') = 'review'), t.updated_at) AS since, \
                 COALESCE((SELECT MAX(n.at) FROM notes n \
                   WHERE n.task = t.id AND n.agent = t.owner), 0) AS noted, \
                 COALESCE((SELECT MAX(e.at) FROM events e WHERE e.task = t.id \
                   AND e.type = 'task_updated' \
                   AND json_extract(e.payload, '$.quiet_review') IS NOT NULL), 0) AS announced \
               FROM tasks t WHERE t.status = 'review') \
             WHERE MAX(since, noted, announced) <= ?1",
        )?
        .query_map([cx.now_ms() - cx.s.review_quiet_ms()], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
                r.get(3)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for (id, board, since, last) in &quiet {
        cx.emit(
            Some(board),
            "server",
            EventType::TaskUpdated,
            Some(id),
            serde_json::json!({
                "fields": [],
                "quiet_review": ts(*last),
                "in_review_since": ts(*since),
            }),
        )?;
    }
    Ok(quiet.len())
}

/// The seq of `?1`'s last state change to `running`, 0 when it has none. Read backwards
/// along `events_actor`, so it stops at the newest match.
pub(crate) const LAST_RUN: &str = "SELECT COALESCE((SELECT seq FROM events \
     WHERE actor = ?1 AND type = 'agent_state_changed' \
       AND json_extract(payload, '$.to') = 'running' \
     ORDER BY seq DESC LIMIT 1), 0)";

/// When `?1` stopped running: its first state change to anything but `running` after seq
/// `?2`, its last change to `running`. A turn ending, a usage-limit pause and the session's
/// end all follow the same stop, so the spell away starts at the first of them. Its second
/// column is the `unseen_since` of a session the sweeper ended ([`end_unseen`]), which
/// stopped then, not when it was ended.
///
/// [`end_unseen`]: crate::ops::agents::end_unseen
pub(crate) const AWAY_SINCE: &str = "SELECT at, json_extract(payload, '$.unseen_since') FROM events \
     WHERE actor = ?1 AND seq > ?2 AND type = 'agent_state_changed' \
       AND json_extract(payload, '$.to') <> 'running' \
     ORDER BY seq LIMIT 1";

/// The seq of the last event that put task `?1` in `doing` or in new hands (a claim, a
/// take, a move to `doing`, a handover), 0 when none. Read backwards along `events_task`.
pub(crate) const ENTERED_DOING: &str = "SELECT COALESCE((SELECT seq FROM events \
     WHERE task = ?1 AND (type IN ('task_claimed', 'task_taken') \
       OR (type = 'task_updated' AND (json_extract(payload, '$.to') = 'doing' \
         OR json_extract(payload, '$.owner') IS NOT NULL))) \
     ORDER BY seq DESC LIMIT 1), 0)";

/// How many idle notices about agent `?3` task `?1` has after seq `?2`, and at or after
/// `?4` when that is not null, and when the first of them was recorded (null when none).
pub(crate) const TOLD: &str = "SELECT COUNT(*), MIN(at) FROM events \
     WHERE task = ?1 AND seq > ?2 AND type = 'task_updated' \
       AND json_extract(payload, '$.idle_doing') IS NOT NULL \
       AND json_extract(payload, '$.away') = ?3 AND (?4 IS NULL OR at >= ?4)";

/// Whether an agent that `?1` delegated, to depth `?2`, is at work: running and seen
/// after `?3`, or waiting for a usage-limit reset still to come (`?4`, now), paused or with
/// its session closed meanwhile.
pub(crate) const DELEGATE_AT_WORK: &str = concat!(
    "WITH RECURSIVE ",
    crate::ops::leases::delegated_down_cte!(),
    " SELECT EXISTS (SELECT 1 FROM down JOIN agents a ON a.id = down.id \
       WHERE down.depth > 0 \
         AND ((a.state = 'running' AND a.last_seen > ?3) \
           OR (a.state IN ('paused', 'ended') AND a.paused_until > ?4)))"
);

/// Announces each task in `doing` on an active board whose owner has been away for
/// `doing_idle_secs` while no thread it delegated (at any depth) is at work: a
/// `task_updated` event by `server` (no field changes; `idle_doing` names when the spell
/// away began, `away` the owner). Away means not running since then (idle, paused with no
/// reset ahead, or ended), or marked running but not seen for that long, as a turn cut
/// short by an error leaves a thread. An owner waiting for a usage-limit reset still to
/// come (paused, or ended meanwhile) is not away. Twice per spell at most: once at
/// `doing_idle_secs`, and once more at twice that, when the board's coordinator stands in
/// for a wakeable owner, unless the first came that late. An owner that runs again and stops
/// starts a new spell, and so does a running owner seen again. The snapshot shows it as an
/// alert to the owner, or to the board's coordinator, and the owner's device daemon wakes
/// a wakeable owner. Run by the sweeper.
pub(crate) fn announce_idle_doing(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let cutoff = now - cx.s.doing_idle_ms();
    let doing: Vec<(TaskId, BoardSlug, String, String, i64, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, t.owner, a.state, a.last_seen, a.paused_until FROM tasks t \
             JOIN agents a ON a.id = t.owner JOIN boards b ON b.slug = t.board \
             WHERE t.status = 'doing' AND b.status = 'active'",
        )?
        .query_map([], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut announced = 0;
    for (id, board, owner, state, last_seen, paused_until) in &doing {
        let running = state == "running";
        let waits_for_reset =
            matches!(state.as_str(), "paused" | "ended") && paused_until.is_some_and(|p| p > now);
        if waits_for_reset {
            continue;
        }
        let last_run: i64 = cx
            .db
            .prepare_cached(LAST_RUN)?
            .query_row([owner], |r| r.get(0))?;
        let since = if running {
            *last_seen
        } else {
            let stop: Option<(i64, Option<String>)> = cx
                .db
                .prepare_cached(AWAY_SINCE)?
                .query_row(params![owner, last_run], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            match stop {
                Some((at, None)) => at,
                Some((at, Some(unseen))) => DateTime::parse_from_rfc3339(&unseen)
                    .map_err(|e| Error::Internal(format!("unseen_since {unseen}: {e}")))?
                    .timestamp_millis()
                    .min(at),
                None => *last_seen,
            }
        };
        if since > cutoff {
            continue;
        }
        // Told this spell: notices after the owner last ran and after the task last came to
        // it. A session closing later moves neither, so it is the same spell. A running
        // owner's spell starts when it was last seen, so one seen again is told again.
        let entered: i64 = cx
            .db
            .prepare_cached(ENTERED_DOING)?
            .query_row([id.as_str()], |r| r.get(0))?;
        let (told, first): (i64, Option<i64>) = cx.db.prepare_cached(TOLD)?.query_row(
            params![
                id.as_str(),
                last_run.max(entered),
                owner,
                running.then_some(since)
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        // Once more at twice the period: the snapshot shows the coordinator a T3 owner's
        // notice only from then, and alerts are read once, so one that snapshot in between
        // passed the first. A first notice that came that late needs no repeat.
        let twice = since + 2 * cx.s.doing_idle_ms();
        let due = match told {
            0 => true,
            1 => now >= twice && first.is_some_and(|f| f < twice),
            _ => false,
        };
        if !due {
            continue;
        }
        let at_work: bool = cx.db.prepare_cached(DELEGATE_AT_WORK)?.query_row(
            params![owner, crate::ops::leases::DELEGATION_DEPTH, cutoff, now],
            |r| r.get(0),
        )?;
        if at_work {
            continue;
        }
        cx.emit(
            Some(board),
            "server",
            EventType::TaskUpdated,
            Some(id),
            serde_json::json!({
                "fields": [],
                "idle_doing": ts(since),
                "away": owner,
            }),
        )?;
        announced += 1;
    }
    Ok(announced)
}

/// Refuses to start a task whose `not_before` has not passed.
pub(crate) fn check_not_before(cx: &Ctx<'_>, task: &Task) -> Result<()> {
    match task.not_before {
        Some(at) if at > cx.now => Err(bad_transition(
            format!("{} waits until {}", task.id, at.format("%Y-%m-%d %H:%MZ")),
            format!(
                "pick a ready task (task_list ready=true), or clear its not_before (task_update {} not_before=none) if it should start now",
                task.id
            ),
        )),
        _ => Ok(()),
    }
}

/// Validates that `device` names an active (non-revoked) registered device.
fn check_wait_for_device_exists(cx: &Ctx<'_>, device: &DeviceName) -> Result<()> {
    if !cx.exists(
        "SELECT 1 FROM devices WHERE name = ?1 AND revoked_at IS NULL",
        [device.as_str()],
    )? {
        return Err(invalid(
            format!("wait_for_device names unknown or revoked device {device}"),
            "GET /v1/devices lists the active devices",
        ));
    }
    Ok(())
}

/// Rejects `requires` entries of the form `device:<name>` on an `auto` task when `<name>` is an
/// active registered device with an untolerated `NoSchedule` taint (including the implicit
/// `role=control:no_schedule` and `role=service-host:no_schedule` taints of `control` and
/// `service_host` devices).
fn check_auto_device_requires(
    cx: &Ctx<'_>,
    requires: &[String],
    tolerations: &[TaintToleration],
) -> Result<()> {
    for req in requires {
        let Some(raw_name) = req.strip_prefix(board_proto::DEVICE_CAPABILITY_PREFIX) else {
            continue;
        };
        let Ok(dev_name) = raw_name.parse::<DeviceName>() else {
            continue;
        };
        let Some((role, raw_taints)) =
            crate::ops::devices::active_device_role_and_taints(cx, &dev_name)?
        else {
            continue;
        };
        let taints = crate::ops::dispatch::effective_device_taints_for(role, &raw_taints);
        let untolerated: Vec<String> = taints
            .iter()
            .filter(|t| {
                t.effect == TaintEffect::NoSchedule
                    && !crate::ops::dispatch::is_tolerated(t, tolerations)
            })
            .map(|t| match &t.value {
                Some(v) => format!("{}={v}:no_schedule", t.key),
                None => format!("{}:no_schedule", t.key),
            })
            .collect();
        if !untolerated.is_empty() {
            let taint_list = untolerated.join(", ");
            let detail = match role {
                DeviceRole::Control => format!("control device {dev_name} ({taint_list})"),
                DeviceRole::ServiceHost => {
                    format!("service_host device {dev_name} ({taint_list})")
                }
                DeviceRole::Runner | DeviceRole::Unknown => {
                    format!("device {dev_name} with no_schedule taint {taint_list}")
                }
            };
            return Err(invalid(
                format!(
                    "requires {req:?} on an auto task targets {detail}, which cannot schedule auto \
                     tasks"
                ),
                format!(
                    "omit {req} from requires so an online runner can execute it (e.g. over \
                     SSH/API), target a schedulable runner device from `board devices`, or set \
                     auto=false if the task should not be auto-dispatched"
                ),
            ));
        }
    }
    Ok(())
}

/// Refuses starting a task that is still parked waiting for a device to come online.
pub(crate) fn check_wait_for_device(task: &Task) -> Result<()> {
    if let Some(ref device) = task.wait_for_device {
        return Err(bad_transition(
            format!(
                "{} waits for device {device} to come online, so it cannot start yet",
                task.id
            ),
            format!(
                "wait for {device} to heartbeat online, or clear the wait (task_update {} \
                 wait_for_device=none) if it should start now",
                task.id
            ),
        ));
    }
    Ok(())
}

/// A time as stored: whole milliseconds.
fn to_millis(at: Timestamp) -> Timestamp {
    ts(at.timestamp_millis())
}

/// Filters of `GET /v1/tasks`.
#[derive(Debug, Default)]
pub(crate) struct TaskFilter {
    pub board: Option<BoardSlug>,
    pub statuses: Vec<TaskStatus>,
    pub owner: Option<AgentId>,
    pub ready: Option<bool>,
    /// Only pending proposals (true), or none of them (false).
    pub proposal: Option<bool>,
    /// Only the direct children of this task.
    pub parent: Option<TaskId>,
    /// Only feedback items that take reports (true), or none of them (false).
    pub live: Option<bool>,
    /// Only done and dropped tasks (true), or none of them (false).
    pub closed: Option<bool>,
    /// Only cooled Icebox tasks (`Some(true)`), or exclude Icebox tasks (`None | Some(false)`).
    pub icebox: Option<bool>,
    /// A search for these words ([`search_words`]), best match first; none is no search.
    pub words: Vec<String>,
    /// Words past [`TASKS_Q_WORDS_MAX`] dropped from `q` so the search ran on the first 8.
    pub dropped_words: Vec<String>,
    /// Match tasks holding any word of `words` directly instead of requiring every word first.
    pub any_word: bool,
    /// Only tasks with an event after this point.
    pub since: Option<Since>,
    /// Only the tasks that follow this one in list order: the cursor of a cut list.
    pub after: Option<TaskId>,
    pub limit: usize,
}

/// The point a `since` filter starts after: an event sequence number or a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Since {
    Seq(i64),
    At(Timestamp),
}

/// Reads `since`: digits alone are an event sequence number, anything else an RFC 3339
/// time. A blank value is no filter, as a blank `q` is.
pub(crate) fn parse_since(since: Option<&str>) -> Result<Option<Since>> {
    let Some(since) = since.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed = if since.bytes().all(|b| b.is_ascii_digit()) {
        since.parse().ok().map(Since::Seq)
    } else {
        chrono::DateTime::parse_from_rfc3339(since)
            .ok()
            .map(|at| Since::At(at.to_utc()))
    };
    parsed.map(Some).ok_or_else(|| {
        invalid(
            "since is neither an event sequence number nor an RFC 3339 time",
            "send since=<seq> (the snapshot's seq, or an event's) or a time such as \
             since=2026-01-02T03:04:05Z",
        )
    })
}

/// Words extracted from a `q` search: at most [`TASKS_Q_WORDS_MAX`] kept for FTS5 and
/// any remaining words returned as `dropped_words` so callers can report what was ignored.
pub(crate) struct SearchWords {
    pub words: Vec<String>,
    pub dropped_words: Vec<String>,
}

/// The words of a `q` search: split at white space. A blank `q` is no search, as on
/// `/v1/errors`. Queries with more than [`TASKS_Q_WORDS_MAX`] words keep the first 8 and
/// report the rest in `dropped_words`; `TASKS_Q_CHARS_MAX` still refuses longer queries.
pub(crate) fn search_words(q: Option<&str>) -> Result<SearchWords> {
    let Some(q) = q.filter(|q| !q.trim().is_empty()) else {
        return Ok(SearchWords {
            words: Vec::new(),
            dropped_words: Vec::new(),
        });
    };
    check_line("q", q, TASKS_Q_CHARS_MAX)?;
    let mut words: Vec<String> = q.split_whitespace().map(str::to_owned).collect();
    let dropped_words = if words.len() > TASKS_Q_WORDS_MAX {
        words.split_off(TASKS_Q_WORDS_MAX)
    } else {
        Vec::new()
    };
    Ok(SearchWords {
        words,
        dropped_words,
    })
}

/// Builds the FTS5 query for search words; see [`crate::search::search_query`].
fn search_query(words: &[String], any: bool) -> Option<String> {
    crate::search::search_query(words, any)
}

pub(crate) fn list(cx: &Ctx<'_>, filter: TaskFilter) -> Result<Vec<Task>> {
    let board = if let Some(board) = &filter.board {
        get_board_uncounted(cx, board)?;
        Some(board.as_str().to_owned())
    } else {
        None
    };
    let mut status_vals: Vec<&'static str> = Vec::new();
    for status in filter.statuses {
        let s = status_str(status);
        if !status_vals.contains(&s) {
            status_vals.push(s);
        }
    }
    let owner = filter
        .owner
        .as_ref()
        .map(|o| crate::store::agent_by_id_or_handle(cx, o))
        .transpose()?
        .map(|o| o.as_str().to_owned());
    let mut clauses = vec!["1 = 1"];
    let mut params: NamedParams<'_> = Vec::new();
    if let Some(board) = &board {
        clauses.push("t.board = :board");
        params.push((":board", board));
    }
    const STATUS_PARAMS: [&str; 6] = [
        ":status_0",
        ":status_1",
        ":status_2",
        ":status_3",
        ":status_4",
        ":status_5",
    ];
    let status_clause = match status_vals.len() {
        0 => None,
        1 => Some("t.status = :status".to_owned()),
        n => {
            debug_assert!(n <= STATUS_PARAMS.len());
            let placeholders = STATUS_PARAMS[..n].join(", ");
            Some(format!("t.status IN ({placeholders})"))
        }
    };
    if let Some(clause) = &status_clause {
        clauses.push(clause);
        if status_vals.len() == 1 {
            params.push((":status", &status_vals[0]));
        } else {
            for (name, val) in STATUS_PARAMS.iter().zip(status_vals.iter()) {
                params.push((*name, val));
            }
        }
    }
    if let Some(owner) = &owner {
        clauses.push("t.owner = :owner");
        params.push((":owner", owner));
    }
    let parent = filter.parent.as_ref().map(TaskId::as_str);
    if let Some(parent) = &parent {
        clauses.push("t.parent = :parent");
        params.push((":parent", parent));
    }
    // The same test as `Task::ready`, so the limit applies in SQL.
    let ready = match filter.ready {
        Some(true) => Some(ready_sql("t")),
        Some(false) => Some(format!("NOT {}", ready_sql("t"))),
        None => None,
    };
    if let Some(ready) = &ready {
        clauses.push(ready);
    }
    let proposal = match filter.proposal {
        Some(true) => Some(proposal_sql("t")),
        Some(false) => Some(format!("NOT {}", proposal_sql("t"))),
        None => None,
    };
    if let Some(proposal) = &proposal {
        clauses.push(proposal);
    }
    match filter.closed {
        Some(true) => clauses.push("t.status IN ('done', 'dropped')"),
        Some(false) => clauses.push("t.status NOT IN ('done', 'dropped')"),
        None => {}
    }
    match filter.icebox {
        Some(true) => clauses.push("t.cooled_at IS NOT NULL"),
        Some(false) | None => clauses.push("t.cooled_at IS NULL"),
    }
    // Feedback items are filed on the feedback board. On a board without any, `live=true`
    // can only be a mistake, so say where they are rather than answer with an empty list.
    if filter.live == Some(true)
        && let Some(board) = &filter.board
        && *board != cx.s.feedback_board
        && !cx.exists(
            "SELECT 1 FROM tasks t JOIN feedback f ON f.task = t.id WHERE t.board = ?1",
            [board.as_str()],
        )?
    {
        let feedback = &cx.s.feedback_board;
        return Err(invalid(
            format!(
                "board {board} holds no feedback items for live to list; they are on board {feedback}"
            ),
            format!("send board={feedback} with live=true, or leave board out"),
        ));
    }
    let live = filter.live.map(|want| {
        let not = if want { "" } else { "NOT " };
        format!("t.id {not}IN ({LIVE_ITEMS})")
    });
    let live_depth = DUPLICATE_DEPTH_MAX as i64;
    if let Some(live) = &live {
        clauses.push(live);
        params.push((":live_depth", &live_depth));
    }
    // A task changes with an event that names it (a note, a claim, an update, an ask). The
    // server's own notices (an update of no field) and the leases held for it change nothing
    // an agent wrote. The `events_task` index finds a task's events; the sequence form also
    // seeks in it, the time form reads that task's events.
    let since = match filter.since {
        Some(Since::Seq(seq)) => Some(("e.seq", seq)),
        Some(Since::At(at)) => Some(("e.at", at.timestamp_millis())),
        None => None,
    };
    let since_sql = since.map(|(column, _)| {
        format!(
            "EXISTS (SELECT 1 FROM events e WHERE e.task = t.id AND {column} > :since \
             AND e.type NOT IN ('lease_created', 'lease_released', 'lease_expired') \
             AND NOT (e.type = 'task_updated' \
                      AND json_array_length(e.payload, '$.fields') = 0))"
        )
    });
    if let (Some(sql), Some((_, value))) = (&since_sql, &since) {
        clauses.push(sql);
        params.push((":since", value));
    }
    let after = filter.after.as_ref().map(TaskId::as_str);
    if let Some(after) = &after
        && !cx.exists("SELECT 1 FROM tasks WHERE id = ?1", [after])?
    {
        return Err(not_found(
            format!("after names {after}, which is not a task"),
            "send after=<the id of the last task of the list you continue>",
        ));
    }
    if filter.words.is_empty() {
        // The cursor's place is read as the list is, so a page follows the task's place now.
        if let Some(after) = &after {
            clauses.push(AFTER_IN_LIST_ORDER);
            params.push((":after", after));
        }
        return load_tasks_up_to(cx, &clauses.join(" AND "), &params, Some(filter.limit));
    }

    // A search lists the best match first. With `any_word=true`, match tasks holding any
    // word directly. Otherwise, match tasks holding every word first; when at least one
    // matches, count how many other tasks hold some of the words so callers know partial
    // matches exist; when none holds every word, fall back to tasks holding any word.
    let (Some(every), Some(any)) = (
        search_query(&filter.words, false),
        search_query(&filter.words, true),
    ) else {
        return Ok(Vec::new());
    };
    let exact_every = crate::search::exact_search_query(&filter.words, false);
    let exact_any = crate::search::exact_search_query(&filter.words, true);
    let every_spec = SearchSpec::Every {
        query: &every,
        exact: exact_every.as_deref().map(|ee| ExactMatch {
            every: ee,
            any: exact_any.as_deref().filter(|ea| *ea != ee),
        }),
    };
    let any_spec = SearchSpec::Any {
        query: &any,
        exact_any: exact_any.as_deref(),
    };
    let han_terms = crate::search::han_highlight_terms(&filter.words);
    let found = |spec: &SearchSpec<'_>, after: Option<&str>, limit: usize| {
        found_page(cx, &clauses, &params, spec, after, limit, &han_terms)
    };
    let not_listed = || {
        invalid(
            format!(
                "after names {}, which this search does not list",
                after.unwrap_or_default()
            ),
            "send after=<the id of the last task of the page before> with the same q and \
             filters",
        )
    };
    if filter.any_word && every != any {
        let mut some = found(&any_spec, after, filter.limit)?.ok_or_else(not_listed)?;
        for task in &mut some {
            task.any_word = true;
            if !filter.dropped_words.is_empty() {
                task.dropped_words = filter.dropped_words.clone();
            }
        }
        return Ok(some);
    }
    let page = found(&every_spec, after, filter.limit)?;
    // One word: both searches are the same.
    if every == any || page.as_ref().is_some_and(|tasks| !tasks.is_empty()) {
        let mut tasks = page.ok_or_else(not_listed)?;
        if every != any && !tasks.is_empty() {
            let partial = count_partial_matches(cx, &clauses.join(" AND "), &params, &every, &any)?;
            if partial.count > 0 {
                for task in &mut tasks {
                    task.partial_matches = partial.count;
                    task.partial_match_boards = partial.boards.clone();
                }
            }
        }
        if !filter.dropped_words.is_empty() {
            for task in &mut tasks {
                task.dropped_words = filter.dropped_words.clone();
            }
        }
        return Ok(tasks);
    }
    // An empty page after a cursor is the end of a list that has tasks with every word.
    if after.is_some() && found(&every_spec, None, 1)?.is_some_and(|tasks| !tasks.is_empty()) {
        return page.ok_or_else(not_listed);
    }
    let mut some = found(&any_spec, after, filter.limit)?.ok_or_else(not_listed)?;
    for task in &mut some {
        task.any_word = true;
        if !filter.dropped_words.is_empty() {
            task.dropped_words = filter.dropped_words.clone();
        }
    }
    Ok(some)
}

/// The cursor clause of a list in list order; expects `:after`.
const AFTER_IN_LIST_ORDER: &str = "(t.priority, t.rank IS NULL, COALESCE(t.rank, 0), t.number, t.board) > \
     (SELECT c.priority, c.rank IS NULL, COALESCE(c.rank, 0), c.number, c.board \
      FROM tasks c WHERE c.id = :after)";

/// One page of a search matching `spec`, after the task `after` when given.
/// None when the search does not list that task: its place is its rank under `spec`.
fn found_page(
    cx: &Ctx<'_>,
    clauses: &[&str],
    params: &NamedParams<'_>,
    spec: &SearchSpec<'_>,
    after: Option<&str>,
    limit: usize,
    han_terms: &[Vec<char>],
) -> Result<Option<Vec<Task>>> {
    let mut clauses = clauses.to_vec();
    let mut params = params.clone();
    let rank = match after {
        Some(after) => match search_task_rank(cx, spec, after)? {
            Some(r) => Some(r),
            None => return Ok(None),
        },
        None => None,
    };
    let rank_expr = spec.rank_expr();
    let cursor =
        format!("({rank_expr} > :rank OR ({rank_expr} = :rank AND {AFTER_IN_LIST_ORDER}))");
    if let (Some(rank), Some(after)) = (&rank, &after) {
        clauses.push(&cursor);
        params.push((":rank", rank));
        params.push((":after", after));
    }
    load_tasks_found(cx, spec, &clauses.join(" AND "), &params, limit, han_terms).map(Some)
}

/// The tasks the agent has in `doing`, other than `except` and any ancestor of a task under
/// `parent`.
fn doing_tasks(
    cx: &Ctx<'_>,
    agent: &AgentId,
    except: Option<&TaskId>,
    parent: Option<&TaskId>,
) -> Result<Vec<String>> {
    match parent {
        None => Ok(cx
            .db
            .prepare_cached(
                "SELECT id FROM tasks WHERE owner = ?1 AND status = 'doing' AND id IS NOT ?2 \
                 ORDER BY id",
            )?
            .query_map(params![agent.as_str(), except.map(TaskId::as_str)], |r| {
                r.get(0)
            })?
            .collect::<rusqlite::Result<_>>()?),
        Some(parent) => Ok(cx
            .db
            .prepare_cached(
                "WITH RECURSIVE up(id) AS ( \
                     SELECT ?3 \
                     UNION \
                     SELECT t.parent FROM tasks t JOIN up ON t.id = up.id \
                     WHERE t.parent IS NOT NULL \
                 ) \
                 SELECT id FROM tasks \
                 WHERE owner = ?1 AND status = 'doing' AND id IS NOT ?2 \
                   AND NOT EXISTS (SELECT 1 FROM up WHERE up.id = tasks.id) \
                 ORDER BY id",
            )?
            .query_map(
                params![agent.as_str(), except.map(TaskId::as_str), parent.as_str()],
                |r| r.get(0),
            )?
            .collect::<rusqlite::Result<_>>()?),
    }
}

/// How to park the task in doing by what it waits on (the coordinator prompt's rule).
fn park_hint(task: &str) -> String {
    format!(
        "park it by what it waits on: CI or a review -> task_update {task} status=review, then \
         task_note {task} naming the PR; another task, the user or anything else -> task_update \
         {task} status=blocked with blocked_reason (or blockers); only a date -> release {task} \
         and set its not_before"
    )
}

fn check_doing_limit(
    cx: &Ctx<'_>,
    agent: &AgentId,
    task: &TaskId,
    parent: Option<&TaskId>,
) -> Result<()> {
    let doing = doing_tasks(cx, agent, Some(task), parent)?;
    if doing.len() >= cx.s.max_doing_per_agent as usize {
        return Err(refused(
            format!("you already have {} in doing", doing.join(", ")),
            format!(
                "finish {0} (task_done) or {1}, then claim {task}",
                doing[0],
                park_hint(&doing[0])
            ),
        ));
    }
    Ok(())
}

/// If `board` is paused, returns `(cause, next)` explaining why no new task may enter `doing`.
fn board_paused_hold(board: &Board) -> Option<(String, String)> {
    if board.status != BoardStatus::Paused {
        return None;
    }
    let since = board
        .paused_at
        .map(|at| format!(" since {}", at.format("%Y-%m-%d %H:%MZ")))
        .unwrap_or_default();
    let cause = format!(
        "board {} is paused{since}, so no task may enter doing",
        board.slug
    );
    let next = format!(
        "resume {} (`board resume {}`) before starting work; notes, findings, task_add, \
         feedback, asks, handoffs, and task_done of tasks already in doing are still accepted",
        board.slug, board.slug
    );
    Some((cause, next))
}

/// Checks the board's `min(parallel_tasks, pace_limit)` leaf-doing gate for a task entering
/// `doing` on `board`. A task with a child task in `doing` holds no slot, so delegating a
/// child task under an in-progress parent keeps 1 leaf slot rather than 2, and resuming a
/// parent whose child is already in `doing` adds 0 leaf slots.
fn board_limit_hold(
    cx: &Ctx<'_>,
    board: &Board,
    agent: &AgentId,
    task_id: Option<&TaskId>,
    parent: Option<&TaskId>,
    expedited: bool,
) -> Result<Option<(String, String)>> {
    let parallel = board.parallel_tasks;
    let (pace_limit, pace_detail) = if board.reserve_exempt {
        (parallel, None)
    } else {
        let runtime: Option<board_proto::Runtime> = cx
            .db
            .query_row(
                "SELECT runtime FROM agents WHERE id = ?1",
                [agent.as_str()],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .and_then(|s| serde_json::from_value(serde_json::Value::String(s)).ok());
        let usage = match runtime {
            Some(rt) => crate::ops::usage::latest_for_runtime(cx, rt)?,
            None => crate::ops::usage::latest(cx)?,
        };
        match usage {
            Some(usage) => {
                let raw = usage.pace_limit(parallel, cx.now);
                let eff = if raw == 0 && expedited && !usage.hard_line_reached(cx.now) {
                    parallel.min(1)
                } else {
                    raw
                };
                let detail = if eff < parallel {
                    match (usage.seven_day, usage.pace_at(cx.now)) {
                        (Some(w), Some(p)) if usage.hard_line_reached(cx.now) => Some(format!(
                            "weekly hard reserve reached (week {:.1}% >= {:.1}%)",
                            w.percent,
                            p.hard_line()
                        )),
                        (Some(w), Some(p)) => Some(format!(
                            "weekly pace limit {eff} of parallel_tasks={parallel} \
                             (week {:.1}%, projected {:.1}%, line {:.1}%)",
                            w.percent, p.projected, p.line
                        )),
                        _ => Some(format!(
                            "weekly pace limit {eff} of parallel_tasks={parallel}"
                        )),
                    }
                } else {
                    None
                };
                (eff, detail)
            }
            None => (parallel, None),
        }
    };
    let limit = parallel.min(pace_limit) as usize;
    if limit == 0 {
        let why = pace_detail
            .unwrap_or_else(|| format!("weekly pace limit 0 of parallel_tasks={parallel}"));
        return Ok(Some((
            format!("board {} is held by {why}", board.slug),
            "wait for the next pace day or weekly reset, or have the user adjust the reserve \
             or claim with a user token (--override-limit)"
                .to_owned(),
        )));
    }
    // A task that already has a child task in `doing` holds no slot of its own.
    if let Some(tid) = task_id {
        let has_doing_child: bool = cx.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE parent = ?1 AND status = 'doing')",
            [tid.as_str()],
            |r| r.get(0),
        )?;
        if has_doing_child {
            return Ok(None);
        }
    }
    // Leaf tasks currently in `doing` on this board that will still be leaf tasks once this
    // task enters `doing` (its direct parent, if in `doing`, will gain a child in `doing` and
    // therefore hold no slot).
    let holders: Vec<String> = cx
        .db
        .prepare_cached(
            "SELECT t.id FROM tasks t \
             WHERE t.board = ?1 \
               AND t.status = 'doing' \
               AND t.id IS NOT ?2 \
               AND (?3 IS NULL OR t.id != ?3) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM tasks c \
                   WHERE c.parent = t.id AND c.status = 'doing' \
               ) \
             ORDER BY t.number, t.id",
        )?
        .query_map(
            params![
                board.slug.as_str(),
                task_id.map(TaskId::as_str),
                parent.map(TaskId::as_str),
            ],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?;
    if holders.len() >= limit {
        let list = holders.join(", ");
        let verb = if holders.len() == 1 {
            "holds the slot"
        } else {
            "hold the slots"
        };
        let cause = match pace_detail {
            Some(detail) => format!(
                "board {} is at its pace limit ({}/{limit}; {detail}): {list} {verb}",
                board.slug,
                holders.len()
            ),
            None => format!(
                "board {} is at its parallel_tasks limit ({}/{limit}): {list} {verb}",
                board.slug,
                holders.len()
            ),
        };
        let next = format!(
            "wait for {list} to finish or park (review/blocked), ask the user to raise \
             parallel_tasks, or have the user claim with a user token (--override-limit)"
        );
        return Ok(Some((cause, next)));
    }
    Ok(None)
}

/// Blockers of `task` that are not done, with their statuses.
pub(crate) fn open_blockers(cx: &Ctx<'_>, task: &TaskId) -> Result<Vec<(String, String)>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT b.blocker, t.status FROM task_blockers b JOIN tasks t ON t.id = b.blocker \
             WHERE b.task = ?1 AND t.status != 'done' ORDER BY t.number, t.board",
        )?
        .query_map([task.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

/// What a refusal for blockers adds: the blockers that do not hold a start.
const ALONGSIDE_RULE: &str = "a blocker in review that is an ancestor of the task or yours \
                              does not hold it, so a task done in that blocker's PR is claimed \
                              and moved to review with a note naming the PR";

/// Refuses `agent`'s start of `task` while a blocker holds it ([`holding_blockers`]).
pub(crate) fn check_blockers_done(cx: &Ctx<'_>, task: &Task, agent: &AgentId) -> Result<()> {
    let waiting = holding_blockers(cx, task.parent.as_ref(), &task.blockers, agent)?;
    if waiting.is_empty() {
        return Ok(());
    }
    Err(bad_transition(
        format!("{} waits on {}", task.id, waiting.join(", ")),
        format!(
            "pick a ready task (task_list ready=true), or help finish its blockers; \
             {ALONGSIDE_RULE}"
        ),
    ))
}

/// The tasks in `blockers` that hold a start of a task under `parent` by `agent`, each as
/// `id (status)`: those not done, except one in `review` that is an ancestor of the task
/// (`parent` or above) or that `agent` owns. The task's work then goes out in that
/// blocker's PR, so it moves to `review` alongside it. It stays out of `ready` all the
/// same, so no coordinator starts it.
fn holding_blockers(
    cx: &Ctx<'_>,
    parent: Option<&TaskId>,
    blockers: &[TaskId],
    agent: &AgentId,
) -> Result<Vec<String>> {
    // Read only once a blocker in review that is not the agent's needs it.
    let mut ancestors: Option<HashSet<String>> = None;
    let mut statement = cx
        .db
        .prepare_cached("SELECT status, owner FROM tasks WHERE id = ?1 AND status != 'done'")?;
    let mut waiting = Vec::new();
    for b in blockers {
        let row: Option<(String, Option<String>)> = statement
            .query_row([b.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((status, owner)) = row else {
            continue;
        };
        if status == status_str(TaskStatus::Review) {
            if owner.as_deref() == Some(agent.as_str()) {
                continue;
            }
            let ancestors = match &mut ancestors {
                Some(set) => set,
                None => ancestors.insert(match parent {
                    Some(parent) => cx
                        .db
                        .prepare_cached(
                            "WITH RECURSIVE up(id) AS (SELECT ?1 UNION SELECT t.parent \
                             FROM tasks t JOIN up ON t.id = up.id WHERE t.parent IS NOT NULL) \
                             SELECT id FROM up",
                        )?
                        .query_map([parent.as_str()], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                    None => HashSet::new(),
                }),
            };
            if ancestors.contains(b.as_str()) {
                continue;
            }
        }
        waiting.push(format!("{b} ({status})"));
    }
    Ok(waiting)
}

/// Validates and formats the `verdict` text for `POST /v1/tasks/{id}/claim` with
/// `accept = true`, guaranteeing the stored `decision` note satisfies
/// [`is_verdict_accept_note`] and fits `note_limit`.
fn format_accept_verdict(raw: Option<&str>, id: &TaskId, note_limit: usize) -> Result<String> {
    let trimmed = raw.map(str::trim).unwrap_or("");
    if trimmed.is_empty() {
        return Err(invalid(
            "accept=true requires a non-empty verdict",
            format!(
                "pass verdict text explaining why {id} is accepted (CLI: board claim {id} \
                 --accept --verdict \"<reason>\"; MCP: task_claim {id} accept=true \
                 verdict=\"<reason>\")"
            ),
        ));
    }
    let note = if is_verdict_accept_note(trimmed) {
        trimmed.to_owned()
    } else if trimmed
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("verdict:"))
    {
        return Err(invalid(
            "accept=true verdict must be an accept verdict, not another verdict kind",
            format!(
                "omit the `verdict:` prefix or start with `verdict: accept` when accepting {id} \
                 on claim"
            ),
        ));
    } else {
        format!("verdict: accept — {trimmed}")
    };
    check_text("verdict", &note, note_limit)?;
    Ok(note)
}

/// Claims an open task: one conditional update, so concurrent claims have one winner. A
/// parked task (review or blocked) that is the caller's or nobody's resumes instead. When
/// `accept` is true, atomically writes a `verdict: accept` decision note, sets `auto = true`,
/// and claims a pending proposal for a non-proposer in one transaction.
pub(crate) fn claim(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    accept: bool,
    verdict: Option<&str>,
    override_limit: bool,
    by_user: bool,
) -> Result<Task> {
    if override_limit && !by_user {
        return Err(forbidden(
            "only a user token may set override_limit",
            "omit override_limit, wait for a free slot on the board, or have the user claim with \
             a user token (--override-limit)",
        ));
    }
    if !accept && verdict.is_some() {
        return Err(invalid(
            "verdict requires accept=true",
            format!(
                "pass accept=true (CLI: board claim {id} --accept --verdict \"<reason>\") to \
                 accept and claim a pending proposal, or omit verdict for an ordinary claim"
            ),
        ));
    }
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    let board = get_board_uncounted(cx, &task.board)?;
    if accept {
        if !task.proposal {
            if task.status.is_closed() {
                return Err(bad_transition(
                    format!(
                        "{id} is {}, not a pending proposal",
                        status_str(task.status)
                    ),
                    format!("reopen it first (task_update {id} status=open) if it needs more work"),
                ));
            }
            if task.is_proposal.unwrap_or(false) && task.feedback.is_none() && task.auto {
                return Err(bad_transition(
                    format!("{id} is already accepted (auto=true), not a pending proposal"),
                    format!("claim it without accept (task_claim {id}; CLI: board claim {id})"),
                ));
            }
            if task.status != TaskStatus::Open {
                return Err(bad_transition(
                    format!(
                        "{id} is {}, not an open pending proposal",
                        status_str(task.status)
                    ),
                    format!(
                        "move it to open first (task_update {id} status=open) if it is an \
                         unaccepted proposal, or claim it without accept"
                    ),
                ));
            }
            return Err(bad_transition(
                format!("{id} is not a pending proposal"),
                format!("claim it without accept (task_claim {id}; CLI: board claim {id})"),
            ));
        }
        if agent == &task.created_by {
            return Err(forbidden(
                format!("the proposer ({agent}) cannot accept their own proposal {id}"),
                format!(
                    "wait for a verdict judge or another agent to accept {id}; if the user \
                     explicitly approved it in chat, run `board approved accept {id} --said \
                     \"<their words>\" --claim` (or file it as a normal task and drop {id} as \
                     superseded)"
                ),
            ));
        }
        let verdict_note = format_accept_verdict(verdict, id, cx.s.note_chars)?;
        if let Some(owner) = task.owner.as_ref().filter(|o| *o != agent)
            && !task.owner_stale
        {
            return Err(refused(
                format!("claim refused: {} owns {id}", owner_desc(cx, owner)?),
                if left_unrun(cx, &task, owner, agent)? {
                    format!(
                        "pick another task from ready (task_list ready=true); {}",
                        left_owner_hint(id)
                    )
                } else {
                    "pick another task from ready (task_list ready=true)".to_owned()
                },
            ));
        }
        check_active_managed_worker_run(cx, id, agent, "claim")?;
        if let Some(ask) = open_ask(cx, id)? {
            return Err(bad_transition(
                format!("{id} waits on ask #{ask}, so claiming does not accept or start it"),
                format!(
                    "wait for the user's answer to ask #{ask}, or {}; then accept and claim it \
                     again",
                    withdraw_hint(ask)
                ),
            ));
        }
        check_blockers_done(cx, &task, agent)?;
        check_not_before(cx, &task)?;
        check_wait_for_device(&task)?;
        if !override_limit && let Some((cause, next)) = board_paused_hold(&board) {
            return Err(refused(cause, next));
        }
        check_doing_limit(cx, agent, id, task.parent.as_ref())?;
        if !override_limit
            && let Some((cause, next)) = board_limit_hold(
                cx,
                &board,
                agent,
                Some(id),
                task.parent.as_ref(),
                task.expedited,
            )?
        {
            return Err(refused(cause, next));
        }
        let now = cx.now_ms();
        let previous = task.owner.clone();
        let updated = cx.db.execute(
            "UPDATE tasks SET auto = 1, status = 'doing', owner = ?2, doing_since = ?3, \
             cooled_at = NULL, ready_at = NULL, version = version + 1, updated_at = ?3 \
             WHERE id = ?1 AND status = 'open' AND auto = 0 AND version = ?4",
            params![id.as_str(), agent.as_str(), now, task.version],
        )?;
        if updated != 1 {
            return Err(refused(
                format!("claim refused: {id} changed while claiming"),
                "re-read it and pick another task from ready",
            ));
        }
        let note = insert_note(cx, &task.board, id, agent, NoteKind::Decision, verdict_note)?;
        if let Some(prev) = previous.as_ref().filter(|o| *o != agent) {
            crate::ops::leases::release_for_task_owner(cx, id, &task.board, prev, agent.as_str())?;
        }
        join_board(cx, &task.board, agent)?;
        let mut fields = vec!["auto"];
        if task.cooled_at.is_some() {
            fields.push("cooled_at");
        }
        cx.emit(
            Some(&task.board),
            agent.as_str(),
            EventType::TaskUpdated,
            Some(id),
            serde_json::json!({
                "fields": fields,
                "auto": true,
                "claimed": true,
                "verdict_note": note.id,
            }),
        )?;
        let mut claim_payload = serde_json::json!({
            "previous_owner": previous,
            "accepted": true,
            "verdict_note": note.id,
        });
        if override_limit {
            claim_payload["override_limit"] = true.into();
        }
        cx.emit(
            Some(&task.board),
            agent.as_str(),
            EventType::TaskClaimed,
            Some(id),
            claim_payload,
        )?;
        crate::ops::runs::sync_agent_doing_task(cx, agent)?;
        if let Some(prev) = previous.as_ref().filter(|o| *o != agent) {
            crate::ops::runs::sync_agent_doing_task(cx, prev)?;
        }
        return get_task(cx, id);
    }
    let owned_by_me = task.owner.as_ref() == Some(agent);
    if owned_by_me && task.status == TaskStatus::Doing {
        return Ok(task);
    }
    if let Some(owner) = task.owner.as_ref().filter(|o| *o != agent)
        && !task.owner_stale
        && !task.status.is_closed()
    {
        // A stand-in or interactive recovery caller is told its step without counting as a
        // refused claim.
        if let Some(state) = acts_for_owner(cx, &task, agent)? {
            let (session_state, who) = match state {
                OwnerStandInState::Ended => (
                    "has ended",
                    format!("you created {id} or delegated its owner"),
                ),
                OwnerStandInState::Idle => ("is idle", "you delegated its owner".to_owned()),
            };
            return Err(bad_transition(
                format!(
                    "{id} is {} and its owner {}'s session {session_state}; claim does not take it",
                    status_str(task.status),
                    owner_desc(cx, owner)?
                ),
                format!(
                    "{who}: take it with {}, or move or close it as its owner would",
                    take_hint(id)
                ),
            ));
        }
        if let Some(state) = interactive_recovery_state(cx, &task, owner, agent)? {
            let session_state = match state {
                OwnerStandInState::Ended => "has ended",
                OwnerStandInState::Idle => "is idle",
            };
            return Err(bad_transition(
                format!(
                    "{id} is {} and its owner {}'s session {session_state}; claim does not take it",
                    status_str(task.status),
                    owner_desc(cx, owner)?
                ),
                format!(
                    "take it with {}, or release it with task_update {id} status=open",
                    take_hint(id)
                ),
            ));
        }
        return Err(refused(
            format!("claim refused: {} owns {id}", owner_desc(cx, owner)?),
            if left_unrun(cx, &task, owner, agent)? {
                format!(
                    "pick another task from ready (task_list ready=true); {}",
                    left_owner_hint(id)
                )
            } else {
                "pick another task from ready (task_list ready=true)".to_owned()
            },
        ));
    }
    if matches!(task.status, TaskStatus::Review | TaskStatus::Blocked)
        && (owned_by_me || task.owner.is_none())
    {
        check_active_managed_worker_run(cx, id, agent, "claim")?;
        return resume(cx, &task, agent, override_limit);
    }
    // Left: a closed task, or one in progress whose owner is stale.
    if task.status.is_closed() {
        return Err(bad_transition(
            format!(
                "{id} is {}; closed tasks cannot be claimed",
                status_str(task.status)
            ),
            format!("reopen it first (task_update {id} status=open) if it needs more work"),
        ));
    }
    if task.status != TaskStatus::Open {
        return Err(bad_transition(
            format!(
                "{id} is {} and its owner is stale; claim does not take it",
                status_str(task.status)
            ),
            format!("take it with {}", take_hint(id)),
        ));
    }
    if is_unaccepted_proposal(&task) {
        return Err(unaccepted_proposal(id));
    }
    check_active_managed_worker_run(cx, id, agent, "claim")?;
    check_blockers_done(cx, &task, agent)?;
    check_not_before(cx, &task)?;
    check_wait_for_device(&task)?;
    if !override_limit && let Some((cause, next)) = board_paused_hold(&board) {
        return Err(refused(cause, next));
    }
    check_doing_limit(cx, agent, id, task.parent.as_ref())?;
    if !override_limit
        && let Some((cause, next)) = board_limit_hold(
            cx,
            &board,
            agent,
            Some(id),
            task.parent.as_ref(),
            task.expedited,
        )?
    {
        return Err(refused(cause, next));
    }
    let now = cx.now_ms();
    let previous = task.owner.clone();
    let updated = cx.db.execute(
        "UPDATE tasks SET status = 'doing', owner = ?2, doing_since = ?3, cooled_at = NULL, \
         version = version + 1, updated_at = ?3 WHERE id = ?1 AND status = 'open' AND version = ?4",
        params![id.as_str(), agent.as_str(), now, task.version],
    )?;
    if updated != 1 {
        return Err(refused(
            format!("claim refused: {id} changed while claiming"),
            "re-read it and pick another task from ready",
        ));
    }
    join_board(cx, &task.board, agent)?;
    let mut claim_payload = serde_json::json!({ "previous_owner": previous });
    if override_limit {
        claim_payload["override_limit"] = true.into();
    }
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskClaimed,
        Some(id),
        claim_payload,
    )?;
    crate::ops::runs::sync_agent_doing_task(cx, agent)?;
    get_task(cx, id)
}

/// The oldest open ask on `task`, if any.
pub(crate) fn open_ask(cx: &Ctx<'_>, task: &TaskId) -> Result<Option<i64>> {
    Ok(cx
        .db
        .query_row(
            "SELECT id FROM asks WHERE task = ?1 AND status = 'open' ORDER BY id LIMIT 1",
            [task.as_str()],
            |r| r.get(0),
        )
        .optional()?)
}

/// Who last set or changed `task`'s `blocked_reason`: the actor of the latest update that
/// lists the field. `None` when the log no longer holds that event.
fn reason_set_by(cx: &Ctx<'_>, task: &TaskId) -> Result<Option<String>> {
    Ok(cx
        .db
        .query_row(
            "SELECT e.actor FROM events e WHERE e.task = ?1 AND e.type = 'task_updated' \
             AND EXISTS (SELECT 1 FROM json_each(e.payload, '$.fields') f \
                         WHERE f.value = 'blocked_reason') \
             ORDER BY e.seq DESC LIMIT 1",
            [task.as_str()],
            |r| r.get(0),
        )
        .optional()?)
}

/// How the agent that asked `ask` withdraws it, through MCP or the CLI.
fn withdraw_hint(ask: i64) -> String {
    format!(
        "withdraw it if you asked it and it no longer applies (ask_withdraw {ask}; CLI: board \
         withdraw {ask})"
    )
}

/// Resumes a parked task (review or blocked) that is the caller's or nobody's, for
/// `claim`: a claim's checks, then `update` with `status: doing`, so the change and its
/// event are the same as `task_update status=doing` and stats do not count it as a claim
/// from ready. An open ask on the task refuses it: it waits on the user. So does a
/// `blocked_reason` that someone else set, which may name such a wait. A `blocked_reason`
/// the caller itself set (on its own task or on nobody's task) is its own to judge, so
/// its claim clears it, as `status: doing` does.
fn resume(cx: &mut Ctx<'_>, task: &Task, agent: &AgentId, override_limit: bool) -> Result<Task> {
    let id = &task.id;
    let owned = task.owner.as_ref() == Some(agent);
    // Stored only on blocked tasks and only when not blank.
    if let Some(reason) = &task.blocked_reason
        && reason_set_by(cx, id)?.as_deref() != Some(agent.as_str())
    {
        return Err(bad_transition(
            format!("{id} is blocked for \"{reason}\", so claiming does not resume it"),
            if owned {
                format!(
                    "once \"{reason}\" no longer holds, resume it ({}), which clears the \
                     reason, or close it with task_done {id} if its work is finished",
                    resume_hint(id)
                )
            } else {
                format!(
                    "once \"{reason}\" no longer holds, clear the reason with task_update {id} \
                     status=open, then task_claim {id}"
                )
            },
        ));
    }
    if let Some(ask) = open_ask(cx, id)? {
        return Err(bad_transition(
            format!("{id} waits on ask #{ask}, so claiming does not resume it"),
            format!(
                "wait for the user's answer to ask #{ask}, or {}; then claim it again",
                withdraw_hint(ask)
            ),
        ));
    }
    let waiting = holding_blockers(cx, task.parent.as_ref(), &task.blockers, agent)?;
    if !waiting.is_empty() {
        return Err(bad_transition(
            format!("{id} waits on {}", waiting.join(", ")),
            format!(
                "help finish them, or remove the ones it no longer waits on (task_update {id} \
                 with blockers), then claim it again; {ALONGSIDE_RULE}"
            ),
        ));
    }
    check_not_before(cx, task)?;
    check_wait_for_device(task)?;
    update_inner(
        cx,
        id,
        Some(agent),
        UpdateTask {
            agent: Some(agent.clone().into()),
            version: task.version,
            status: Some(TaskStatus::Doing),
            title: None,
            body: None,
            acceptance: None,
            priority: None,
            blockers: None,
            blocked_reason: None,
            auto: None,
            not_before: None,
            rank: None,
            owner: None,
            reason: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: None,
            tolerations: None,
            conflict_keys: None,
            affinity: None,
            preferred_runner: None,
            size: None,
            cooled: None,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
            parent: None,
        },
        false,
        override_limit,
    )
}

/// Records a refused or held claim in `claim_refusals` (Trail Rule: time, cause, agent, task,
/// and kind `'refused'`, `'take_refused'`, or `'held'`). For refused claims the claim
/// transaction itself rolled back, so the API handler calls this in its own write transaction.
pub(crate) fn record_refusal(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &str,
    cause: &str,
    kind: &str,
) -> Result<()> {
    cx.db.execute(
        "INSERT INTO claim_refusals (task, agent, at, cause, kind) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![id.as_str(), agent, cx.now_ms(), cause, kind],
    )?;
    Ok(())
}

/// Resolves the agent label for a `PATCH /v1/tasks/{id}` refusal when a user session sends
/// no `X-Board-Agent` header and no `owner`: prefers the task's current owner, else `"user"`.
pub(crate) fn task_owner_or_user(cx: &Ctx<'_>, id: &TaskId) -> String {
    cx.db
        .query_row(
            "SELECT owner FROM tasks WHERE id = ?1",
            [id.as_str()],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten()
        .unwrap_or_else(|| "user".to_owned())
}

/// Takes a task whose owner is stale, whose owner the caller stands in for
/// ([`acts_for_owner`]), or whose owner qualifies for interactive recovery. When nobody owns
/// the task, delegates to [`claim`] so every claim/resume guard applies and `task_claimed`
/// (or `task_updated` on resume) is emitted rather than `task_taken`.
pub(crate) fn take(cx: &mut Ctx<'_>, id: &TaskId, agent: &AgentId, by_user: bool) -> Result<Task> {
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    let Some(owner) = task.owner.clone() else {
        return claim(cx, id, agent, false, None, false, by_user);
    };
    if owner == *agent {
        return Ok(task);
    }
    if task.status.is_closed() {
        return Err(bad_transition(
            format!("{id} is {}", status_str(task.status)),
            format!("reopen it first (task_update {id} status=open) if it needs more work"),
        ));
    }
    let stand_in = !task.owner_stale && acts_for_owner(cx, &task, agent)?.is_some();
    let interactive_recovery = if !task.owner_stale && !stand_in {
        interactive_recovery_state(cx, &task, &owner, agent)?
    } else {
        None
    };
    if !task.owner_stale && !stand_in && interactive_recovery.is_none() {
        let hours = cx.s.owner_stale_after_secs / 3600;
        let reason_desc = if has_live_managed_run(cx, &task, &owner)? {
            "a managed run is still active on it".to_owned()
        } else {
            owner_session_desc(cx, &owner)?
        };
        return Err(refused(
            format!(
                "take refused: {} owns {id} ({reason_desc}); owners count as stale after {hours}h unseen",
                owner_desc(cx, &owner)?,
            ),
            // The board's coordinator (or a live judge) and the user can hand a live owner's
            // task over directly; other callers wait (even when the owner left on an unrun
            // board, since a take starts work).
            if by_user || crate::ops::judges::has_coordinator_rights(cx, &task.board, agent)? {
                format!(
                    "to take it over before the owner is stale, hand it to yourself: \
                     task_update {id} owner={agent}, or board update {id} --owner {agent}"
                )
            } else if left_unrun(cx, &task, &owner, agent)? {
                format!(
                    "{}; to work on it yourself, take it once the owner is stale",
                    left_owner_hint(id)
                )
            } else {
                format!("pick another task from ready (task_list ready=true); {STAND_IN_RULE}")
            },
        ));
    }
    check_active_managed_worker_run(cx, id, agent, "take")?;
    let mut claim_held: Option<String> = None;
    let status = match task.status {
        TaskStatus::Blocked => TaskStatus::Blocked,
        TaskStatus::Review => {
            let waiting = holding_blockers(cx, task.parent.as_ref(), &task.blockers, agent)?;
            let mut waits: Vec<String> = Vec::new();
            if !waiting.is_empty() {
                waits.push(format!("on {}", waiting.join(", ")));
            }
            if let Some(at) = task.not_before.filter(|&at| at > cx.now) {
                waits.push(format!("until {}", at.format("%Y-%m-%d %H:%MZ")));
            }
            if waits.is_empty() {
                TaskStatus::Doing
            } else {
                claim_held = Some(format!(
                    "{id} waits {}, so it stayed in review",
                    waits.join(" and ")
                ));
                TaskStatus::Review
            }
        }
        _ => TaskStatus::Doing,
    };
    if task.status == TaskStatus::Open {
        check_blockers_done(cx, &task, agent)?;
        check_not_before(cx, &task)?;
    }
    if status == TaskStatus::Doing {
        check_wait_for_device(&task)?;
        let board = get_board_uncounted(cx, &task.board)?;
        if let Some((cause, next)) = board_paused_hold(&board) {
            return Err(refused(cause, next));
        }
        // A stale owner's review task whose work is finished needs no take, and no room.
        check_doing_limit(cx, agent, id, task.parent.as_ref()).map_err(|e| match e {
            Error::Api(mut e) if task.status == TaskStatus::Review && task.owner_stale => {
                e.next = Some(format!(
                    "{}; or, if its work is finished, close it without taking it: {}",
                    e.next.unwrap_or_default(),
                    done_take_hint(id)
                ));
                Error::Api(e)
            }
            e => e,
        })?;
        if task.status != TaskStatus::Doing
            && let Some((cause, next)) = board_limit_hold(
                cx,
                &board,
                agent,
                Some(id),
                task.parent.as_ref(),
                task.expedited,
            )?
        {
            return Err(refused(cause, next));
        }
    }
    let now = cx.now_ms();
    cx.db.execute(
        "UPDATE tasks SET owner = ?2, status = ?3, cooled_at = NULL, doing_since = CASE WHEN ?3 = 'doing' THEN ?4 \
         ELSE doing_since END, version = version + 1, updated_at = ?4 WHERE id = ?1",
        params![id.as_str(), agent.as_str(), status_str(status), now],
    )?;
    join_board(cx, &task.board, agent)?;
    let mut payload = if stand_in {
        serde_json::json!({ "from": owner, "status": status, "stand_in": true })
    } else if let Some(state) = interactive_recovery {
        let owner_state = match state {
            OwnerStandInState::Ended => "ended",
            OwnerStandInState::Idle => "idle",
        };
        serde_json::json!({
            "from": owner,
            "status": status,
            "interactive_recovery": true,
            "owner_state": owner_state,
        })
    } else {
        serde_json::json!({ "from": owner, "status": status })
    };
    if let Some(ref cause) = claim_held {
        payload["claim_held"] = cause.as_str().into();
    }
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskTaken,
        Some(id),
        payload,
    )?;
    crate::ops::runs::sync_agent_doing_task(cx, agent)?;
    crate::ops::runs::sync_agent_doing_task(cx, &owner)?;
    if task.status == TaskStatus::Review && status != TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            agent.as_str(),
            &format!("task {id} was taken into {}", status_str(status)),
        )?;
    }
    let mut taken = get_task(cx, id)?;
    taken.claim_held = claim_held;
    Ok(taken)
}

/// Checks the user's quoted words on an approved task takeover.
pub(crate) fn validate_approved_take(req: &ApprovedTaskTake) -> Result<()> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve taking this task",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)
}

/// Whether `owner` (or a thread it delegated) is actively in a turn right now.
fn owner_actively_working(cx: &Ctx<'_>, owner: &AgentId) -> Result<bool> {
    let state: Option<String> = cx
        .db
        .query_row(
            "SELECT state FROM agents WHERE id = ?1",
            [owner.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(state.as_deref() == Some("running") || delegate_at_work(cx, owner)?)
}

/// Takes a task into `doing` for `agent` when the user explicitly approved the takeover in
/// their own words (`POST /v1/tasks/{id}/approved-take`). Refuses closed tasks, unaccepted
/// proposals, tasks still holding an open ask, and non-blocked tasks whose non-stale owner
/// is actively working. Clears `blocked_reason`, releases the previous owner's leases on the
/// task, and records a `task_taken` event with `approved: "said"`, `said`, and `device`.
pub(crate) fn approved_take(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    said: &str,
    device: Option<&DeviceName>,
) -> Result<Task> {
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    if task.status.is_closed() {
        return Err(bad_transition(
            format!("{id} is {}", status_str(task.status)),
            format!("reopen it first (task_update {id} status=open) if it needs more work"),
        ));
    }
    if is_unaccepted_proposal(&task) {
        return Err(unaccepted_proposal(id));
    }
    if let Some(ask) = open_ask(cx, id)? {
        return Err(bad_transition(
            format!("{id} still waits on open ask #{ask}"),
            format!(
                "answer ask #{ask} first with `board approved answer {ask} \"<answer>\" --said \
                 \"<their words>\"`, then take {id}"
            ),
        ));
    }
    let live_run: Option<(String, String, Option<String>)> = cx
        .db
        .query_row(
            "SELECT id, state, agent_id FROM runs \
             WHERE origin = 'managed' AND task_id = ?1 \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
               AND NOT (kind = 'merge' AND state = 'waiting_external') \
               AND (agent_id IS NULL OR agent_id != ?2) \
             ORDER BY updated_at DESC, id DESC LIMIT 1",
            params![id.as_str(), agent.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((run_id, run_state, run_agent)) = live_run {
        let who = run_agent.as_deref().unwrap_or("unassigned");
        return Err(refused(
            format!(
                "approved take refused: managed run {run_id} ({who}) is still {run_state} on {id}"
            ),
            format!(
                "wait for run {run_id} to finish or cancel it first (`board cancel {run_id}`), \
                 then take {id}"
            ),
        ));
    }
    if let Some(owner) = task.owner.as_ref().filter(|o| *o != agent)
        && !task.owner_stale
        && task.status != TaskStatus::Blocked
        && owner_actively_working(cx, owner)?
    {
        return Err(refused(
            format!(
                "approved take refused: {} is actively working on {id} ({})",
                owner_desc(cx, owner)?,
                owner_session_desc(cx, owner)?
            ),
            format!("wait for {owner} to finish or pause before taking {id}"),
        ));
    }
    let waiting = holding_blockers(cx, task.parent.as_ref(), &task.blockers, agent)?;
    if !waiting.is_empty() {
        return Err(bad_transition(
            format!("{id} waits on {}", waiting.join(", ")),
            format!("finish or clear its blockers first, then take {id}; {ALONGSIDE_RULE}"),
        ));
    }
    check_not_before(cx, &task)?;
    let board = get_board_uncounted(cx, &task.board)?;
    if let Some((cause, next)) = board_paused_hold(&board) {
        return Err(refused(cause, next));
    }
    check_doing_limit(cx, agent, id, task.parent.as_ref())?;
    if task.status != TaskStatus::Doing
        && let Some((cause, next)) = board_limit_hold(
            cx,
            &board,
            agent,
            Some(id),
            task.parent.as_ref(),
            task.expedited,
        )?
    {
        return Err(refused(cause, next));
    }
    let now = cx.now_ms();
    let previous_owner = task.owner.clone();
    cx.db.execute(
        "UPDATE tasks SET owner = ?2, status = 'doing', blocked_reason = NULL, \
         wait_for_device = NULL, wait_resume_status = NULL, \
         cooled_at = NULL, ready_at = NULL, doing_since = ?3, version = version + 1, \
         updated_at = ?3 WHERE id = ?1",
        params![id.as_str(), agent.as_str(), now],
    )?;
    if let Some(prev) = previous_owner.as_ref().filter(|o| *o != agent) {
        crate::ops::leases::release_for_task_owner(cx, id, &task.board, prev, agent.as_str())?;
    }
    join_board(cx, &task.board, agent)?;
    let mut payload = serde_json::json!({
        "from": previous_owner,
        "from_status": task.status,
        "status": TaskStatus::Doing,
        "approved": "said",
        "said": said,
    });
    if let Some(device) = device {
        payload["device"] = device.as_str().into();
    }
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskTaken,
        Some(id),
        payload,
    )?;
    crate::ops::runs::sync_agent_doing_task(cx, agent)?;
    if let Some(prev) = previous_owner.as_ref().filter(|o| *o != agent) {
        crate::ops::runs::sync_agent_doing_task(cx, prev)?;
    }
    if task.status == TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            agent.as_str(),
            &format!("task {id} was taken into doing"),
        )?;
    }
    get_task(cx, id)
}

/// Checks the user's quoted words on an approved proposal accept.
pub(crate) fn validate_approved_accept(req: &ApprovedProposalAccept) -> Result<()> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve accepting this proposal",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)
}

/// Accepts/promotes a pending proposal for `agent` when the user explicitly approved it in
/// their own words (`POST /v1/tasks/{id}/approved-accept`). Also handles open already-accepted
/// tasks (`auto=true`) idempotently (or claims them directly when `req.claim` is set) and open
/// `auto=false` tasks whose title starts with `Proposal:`. Refuses closed, non-open, feedback,
/// and ordinary non-proposal (`auto=false`) tasks. When `req.claim` is set, enforces all
/// standard claim checks (live owner, open ask, blockers, `not_before`, `wait_for_device`,
/// paused board, doing limit, parallel/pace limit) atomically in the same transaction before
/// writing any state so a refused claim leaves `auto`, `priority`, and `rank` unchanged.
/// Records an immutable `task_updated` event (and `task_claimed` when claimed) carrying
/// `approved: "said"`, `said`, `actor = agent`, and `device`.
pub(crate) fn approved_accept(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    req: &ApprovedProposalAccept,
    device: Option<&DeviceName>,
) -> Result<Task> {
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    if task.status.is_closed() {
        return Err(bad_transition(
            format!(
                "{id} is {}, not a pending proposal",
                status_str(task.status)
            ),
            format!("reopen it first (task_update {id} status=open) if it needs more work"),
        ));
    }
    if task.feedback.is_some() {
        return Err(bad_transition(
            format!("{id} is a feedback item, not a pending proposal"),
            format!(
                "triage feedback items directly (task_update {id} or task_done {id}) rather \
                 than using approved-accept"
            ),
        ));
    }
    if task.status != TaskStatus::Open {
        let next = if task.status == TaskStatus::Doing {
            if task.owner.as_ref() == Some(agent) {
                format!("you already own {id} in doing; continue working on it directly")
            } else {
                format!(
                    "{id} is already in doing; wait for its owner or use \
                     `board approved take {id} --said \"<their words>\"` to take it over"
                )
            }
        } else {
            format!(
                "move it to open first (task_update {id} status=open) if it is an unaccepted \
                 proposal, or use `board approved take {id}` to take over a parked task"
            )
        };
        return Err(bad_transition(
            format!(
                "{id} is {}, not an open pending proposal",
                status_str(task.status)
            ),
            next,
        ));
    }
    if !task.proposal && !task.auto {
        return Err(bad_transition(
            format!("{id} is not a pending proposal"),
            format!("use task_update {id} or task_claim {id} directly for ordinary tasks"),
        ));
    }

    if req.claim {
        if let Some(owner) = task.owner.as_ref().filter(|o| *o != agent)
            && !task.owner_stale
        {
            return Err(refused(
                format!("claim refused: {} owns {id}", owner_desc(cx, owner)?),
                "pick another task from ready (task_list ready=true)".to_owned(),
            ));
        }
        check_active_managed_worker_run(cx, id, agent, "claim")?;
        if let Some(ask) = open_ask(cx, id)? {
            return Err(bad_transition(
                format!("{id} still waits on open ask #{ask}"),
                format!(
                    "answer ask #{ask} first with `board approved answer {ask} \"<answer>\" \
                     --said \"<their words>\"`, then accept and claim {id}"
                ),
            ));
        }
        check_blockers_done(cx, &task, agent)?;
        check_not_before(cx, &task)?;
        check_wait_for_device(&task)?;
        let board = get_board_uncounted(cx, &task.board)?;
        if let Some((cause, next)) = board_paused_hold(&board) {
            return Err(refused(cause, next));
        }
        check_doing_limit(cx, agent, id, task.parent.as_ref())?;
        if let Some((cause, next)) = board_limit_hold(
            cx,
            &board,
            agent,
            Some(id),
            task.parent.as_ref(),
            task.expedited,
        )? {
            return Err(refused(cause, next));
        }
    }

    let already_accepted = task.auto;
    if !already_accepted {
        check_auto_device_requires(cx, &task.requires, &task.tolerations)?;
    }

    let priority = req.priority.unwrap_or(task.priority);
    let rank = if req.rank_top {
        let occupied_by_other: bool = cx.db.query_row(
            "SELECT EXISTS ( \
                 SELECT 1 FROM tasks \
                 WHERE board = ?1 AND priority = ?2 AND status NOT IN ('done', 'dropped') \
                   AND rank = 1 AND id IS NOT ?3 \
             )",
            params![task.board.as_str(), priority_str(priority), id.as_str()],
            |r| r.get(0),
        )?;
        if occupied_by_other {
            shift_ranks_from(cx, &task.board, priority, 1, Some(id), agent.as_str())?;
        }
        Some(1)
    } else if priority != task.priority {
        None
    } else {
        task.rank
    };

    let now = cx.now_ms();
    let previous_owner = task.owner.clone();
    let mut fields = Vec::new();
    if !already_accepted {
        fields.push("auto");
    }
    if priority != task.priority {
        fields.push("priority");
    }
    if rank != task.rank {
        fields.push("rank");
    }
    if task.cooled_at.is_some() {
        fields.push("cooled_at");
    }

    if req.claim {
        cx.db.execute(
            "UPDATE tasks SET auto = 1, priority = ?2, rank = ?3, status = 'doing', \
             owner = ?4, blocked_reason = NULL, cooled_at = NULL, ready_at = NULL, \
             doing_since = ?5, version = version + 1, updated_at = ?5 WHERE id = ?1",
            params![
                id.as_str(),
                priority_str(priority),
                rank,
                agent.as_str(),
                now
            ],
        )?;
        if let Some(prev) = previous_owner.as_ref().filter(|o| *o != agent) {
            crate::ops::leases::release_for_task_owner(cx, id, &task.board, prev, agent.as_str())?;
        }
        join_board(cx, &task.board, agent)?;
    } else if !already_accepted {
        let unblocked_open =
            task.wait_for_device.is_none() && undone_blockers(cx, &task.blockers)?.is_empty();
        let ready_at_ms: Option<i64> = if unblocked_open {
            if let Some(existing) = task.ready_at {
                Some(existing.timestamp_millis())
            } else if let Some(nb) = task.not_before.filter(|&nb| nb.timestamp_millis() > now) {
                Some(nb.timestamp_millis())
            } else {
                Some(now)
            }
        } else {
            None
        };
        cx.db.execute(
            "UPDATE tasks SET auto = 1, priority = ?2, rank = ?3, cooled_at = NULL, \
             ready_at = ?4, version = version + 1, updated_at = ?5 WHERE id = ?1",
            params![id.as_str(), priority_str(priority), rank, ready_at_ms, now],
        )?;
    } else if !fields.is_empty() {
        cx.db.execute(
            "UPDATE tasks SET priority = ?2, rank = ?3, cooled_at = NULL, \
             version = version + 1, updated_at = ?4 WHERE id = ?1",
            params![id.as_str(), priority_str(priority), rank, now],
        )?;
    }

    let mut payload = serde_json::json!({
        "fields": fields,
        "auto": true,
        "approved": "said",
        "said": req.said,
    });
    if already_accepted {
        payload["already_accepted"] = serde_json::json!(true);
    }
    if priority != task.priority {
        payload["priority"] = serde_json::json!(priority);
    }
    if rank != task.rank {
        payload["rank"] = serde_json::json!(rank);
    }
    if req.claim {
        payload["claimed"] = serde_json::json!(true);
    }
    if let Some(device) = device {
        payload["device"] = device.as_str().into();
    }
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskUpdated,
        Some(id),
        payload,
    )?;

    if req.claim {
        let mut claim_payload = serde_json::json!({
            "previous_owner": previous_owner,
            "approved": "said",
            "said": req.said,
        });
        if already_accepted {
            claim_payload["already_accepted"] = serde_json::json!(true);
        }
        if let Some(device) = device {
            claim_payload["device"] = device.as_str().into();
        }
        cx.emit(
            Some(&task.board),
            agent.as_str(),
            EventType::TaskClaimed,
            Some(id),
            claim_payload,
        )?;
        crate::ops::runs::sync_agent_doing_task(cx, agent)?;
        if let Some(prev) = previous_owner.as_ref().filter(|o| *o != agent) {
            crate::ops::runs::sync_agent_doing_task(cx, prev)?;
        }
    }
    get_task(cx, id)
}

/// Checks the user's quoted words on an approved task expedite change.
pub(crate) fn validate_approved_expedite(req: &ApprovedTaskExpedite) -> Result<()> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve setting or clearing expedited on this task",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)
}

/// Sets or clears `expedited` on a task for `agent` when the user explicitly approved it in
/// their own words (`POST /v1/tasks/{id}/approved-expedite`). Refuses setting `expedited = true`
/// on closed tasks. Records an immutable `task_updated` event carrying `actor = agent`,
/// `device`, `approved: "said"`, `said`, `expedited`, and `expedited_from`.
pub(crate) fn approved_expedite(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    req: &ApprovedTaskExpedite,
    device: Option<&DeviceName>,
) -> Result<Task> {
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    if req.expedited && task.status.is_closed() {
        return Err(invalid(
            format!("closed tasks cannot be expedited ({id})"),
            format!("reopen {id} first (status=open), then expedite it"),
        ));
    }
    let now = cx.now_ms();
    let changed = task.expedited != req.expedited;
    let fields: Vec<&str> = if changed { vec!["expedited"] } else { vec![] };
    if changed {
        cx.db.execute(
            "UPDATE tasks SET expedited = ?2, version = version + 1, updated_at = ?3 \
             WHERE id = ?1",
            params![id.as_str(), req.expedited, now],
        )?;
    }
    let mut payload = serde_json::json!({
        "fields": fields,
        "expedited": req.expedited,
        "expedited_from": task.expedited,
        "approved": "said",
        "said": req.said,
    });
    if let Some(device) = device {
        payload["device"] = device.as_str().into();
    }
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskUpdated,
        Some(id),
        payload,
    )?;
    get_task(cx, id)
}

/// How the user approved dropping a task (including `origin=user` tasks). The `task_updated`
/// event records it so every approved drop leaves a durable Trail Rule audit record.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DropApproval<'a> {
    /// The user answered ask `id`, asked by `agent`, with its approving option.
    Ask { id: i64, agent: &'a AgentId },
    /// The user said `said`; the calling registered agent on `device`'s approver/user login
    /// quotes it (`POST /v1/tasks/{id}/approved-drop`).
    Said {
        said: &'a str,
        device: Option<&'a DeviceName>,
    },
    /// The user authorized answering ask `id` (asked by `agent`) in chat (`said`), spoken
    /// for by the caller on `device`'s approver/user login (`POST /v1/asks/{id}/approved`).
    AskSaid {
        id: i64,
        agent: &'a AgentId,
        said: &'a str,
        device: Option<&'a DeviceName>,
    },
}

/// Checks the user's quoted words and optional drop reason on an approved task drop,
/// normalizing a blank `reason` to `None`.
pub(crate) fn validate_approved_drop(
    mut req: ApprovedTaskDrop,
    s: &Settings,
) -> Result<ApprovedTaskDrop> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve dropping this task",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)?;
    req.reason = req.reason.filter(|r| !r.trim().is_empty());
    if let Some(reason) = &req.reason {
        check_text("reason", reason, s.note_chars)?;
    }
    Ok(req)
}

/// Drops a task (including `origin=user` tasks) for `agent` when the user explicitly
/// approved dropping it in their own words (`POST /v1/tasks/{id}/approved-drop`). Refuses
/// `done` tasks, handles already-`dropped` tasks idempotently, and always emits an audited
/// `task_updated` event carrying `actor = agent`, `device`, `approved: "said"`, `said`, and
/// optional `reason`.
pub(crate) fn approved_drop(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    req: &ApprovedTaskDrop,
    device: Option<&DeviceName>,
) -> Result<Task> {
    touch_agent(cx, agent)?;
    apply_approved_drop(
        cx,
        agent.as_str(),
        Some(agent),
        id,
        req.reason.as_deref(),
        DropApproval::Said {
            said: &req.said,
            device,
        },
        false,
    )
}

/// Applies an ask's `TaskChange` (`drop: true`) inside the same transaction as answering the
/// ask. Handles already-`dropped` tasks idempotently and never overwrites a `done` task
/// (leaving it `done` with a Trail Rule audit event noting `skipped: "already_done"`).
pub(crate) fn drop_from_ask(
    cx: &mut Ctx<'_>,
    actor: &str,
    id: &TaskId,
    change: &TaskChange,
    approval: DropApproval<'_>,
) -> Result<Task> {
    if !change.drop {
        return get_task(cx, id);
    }
    let ask_agent = match approval {
        DropApproval::Ask { agent, .. } | DropApproval::AskSaid { agent, .. } => Some(agent),
        DropApproval::Said { .. } => None,
    };
    apply_approved_drop(
        cx,
        actor,
        ask_agent,
        id,
        change.reason.as_deref(),
        approval,
        true,
    )
}

fn attach_drop_approval(payload: &mut serde_json::Value, approval: DropApproval<'_>) {
    match approval {
        DropApproval::Ask { id, agent } => {
            payload["approved"] = "ask".into();
            payload["ask"] = id.into();
            payload["agent"] = agent.as_str().into();
        }
        DropApproval::Said { said, device } => {
            payload["approved"] = "said".into();
            payload["said"] = said.into();
            if let Some(device) = device {
                payload["device"] = device.as_str().into();
            }
        }
        DropApproval::AskSaid {
            id,
            agent,
            said,
            device,
        } => {
            payload["approved"] = "said".into();
            payload["ask"] = id.into();
            payload["agent"] = agent.as_str().into();
            payload["said"] = said.into();
            if let Some(device) = device {
                payload["device"] = device.as_str().into();
            }
        }
    }
}

fn apply_approved_drop(
    cx: &mut Ctx<'_>,
    actor: &str,
    note_agent: Option<&AgentId>,
    id: &TaskId,
    reason: Option<&str>,
    approval: DropApproval<'_>,
    allow_done_skip: bool,
) -> Result<Task> {
    let task = get_task(cx, id)?;
    let reason = reason.filter(|r| !r.trim().is_empty());
    if task.status == TaskStatus::Done {
        if !allow_done_skip {
            return Err(bad_transition(
                format!("{id} is done; done tasks cannot be dropped"),
                format!(
                    "reopen {id} first (task_update {id} status=open) if it genuinely needs to be \
                     dropped"
                ),
            ));
        }
        let mut payload = serde_json::json!({
            "fields": [],
            "skipped": "already_done",
        });
        attach_drop_approval(&mut payload, approval);
        cx.emit(
            Some(&task.board),
            actor,
            EventType::TaskUpdated,
            Some(id),
            payload,
        )?;
        return Ok(task);
    }
    if task.status == TaskStatus::Dropped {
        let mut fields: Vec<&str> = Vec::new();
        if let Some(reason_text) = reason {
            if let Some(agent) = note_agent {
                insert_note(
                    cx,
                    &task.board,
                    id,
                    agent,
                    NoteKind::Decision,
                    reason_text.to_owned(),
                )?;
            }
            fields.push("reason");
        }
        let mut payload = serde_json::json!({
            "fields": fields,
            "already_dropped": true,
        });
        if let Some(reason_text) = reason {
            payload["reason"] = serde_json::json!(reason_text);
        }
        attach_drop_approval(&mut payload, approval);
        cx.emit(
            Some(&task.board),
            actor,
            EventType::TaskUpdated,
            Some(id),
            payload,
        )?;
        return Ok(task);
    }

    let now = cx.now_ms();
    let mut fields: Vec<&str> = vec!["status"];
    if task.blocked_reason.is_some() {
        fields.push("blocked_reason");
    }
    if task.rank.is_some() {
        fields.push("rank");
    }
    if task.cooled_at.is_some() {
        fields.push("cooled_at");
    }
    if task.expedited {
        fields.push("expedited");
    }
    if task.wait_for_device.is_some() {
        fields.push("wait_for_device");
    }
    cx.db.execute(
        "UPDATE tasks SET status = 'dropped', blocked_reason = NULL, rank = NULL, \
         cooled_at = NULL, ready_at = NULL, expedited = 0, wait_for_device = NULL, \
         wait_resume_status = NULL, done_at = NULL, summary = NULL, \
         version = version + 1, updated_at = ?2 WHERE id = ?1",
        params![id.as_str(), now],
    )?;
    if let Some(reason_text) = reason
        && let Some(agent) = note_agent
    {
        insert_note(
            cx,
            &task.board,
            id,
            agent,
            NoteKind::Decision,
            reason_text.to_owned(),
        )?;
    }
    crate::ops::leases::release_for_task(cx, id, &task.board, actor)?;
    crate::ops::asks::withdraw_for_closed_task(cx, id, actor, TaskStatus::Dropped)?;
    if task.status == TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            actor,
            &format!("task {id} moved from review to dropped"),
        )?;
    }
    let mut payload = serde_json::json!({
        "fields": fields,
        "from": task.status,
        "to": TaskStatus::Dropped,
    });
    if let Some(reason_text) = reason {
        payload["reason"] = serde_json::json!(reason_text);
    }
    if task.rank.is_some() {
        payload["rank"] = serde_json::Value::Null;
    }
    if task.cooled_at.is_some() {
        payload["cooled_at"] = serde_json::Value::Null;
    }
    if task.expedited {
        payload["expedited"] = serde_json::json!(false);
        payload["expedited_from"] = serde_json::json!(true);
    }
    if task.wait_for_device.is_some() {
        payload["wait_for_device"] = serde_json::Value::Null;
    }
    attach_drop_approval(&mut payload, approval);
    cx.emit(
        Some(&task.board),
        actor,
        EventType::TaskUpdated,
        Some(id),
        payload,
    )?;
    if let Some(ref owner) = task.owner {
        crate::ops::runs::sync_agent_doing_task(cx, owner)?;
    }
    get_task(cx, id)
}

/// The query of [`acts_for_owner`]: whether `?3` delegated `?1`, directly or through
/// its own children, within depth `?2`.
pub(crate) const DELEGATED_BY: &str = concat!(
    "WITH RECURSIVE ",
    crate::ops::leases::delegated_up_cte!(),
    " SELECT EXISTS (SELECT 1 FROM up WHERE depth > 0 AND id = ?3)"
);

/// Why `owner`'s session permits an authorized stand-in right now (with no usage-limit
/// reset ahead and no delegated thread at work).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerStandInState {
    /// Owner's session is `ended`: both the task's non-feedback creator and any delegating
    /// parent may stand in.
    Ended,
    /// Owner's session is `idle`: only a delegating parent (in the `parent_agent` chain) may
    /// stand in.
    Idle,
}

/// Whether `owner`'s session is `ended` or `idle` with nothing of it left to come back:
/// no usage-limit reset ahead, and no thread it delegated (at any depth) is at work, as
/// [`DELEGATE_AT_WORK`] judges for the idle sweep.
fn owner_stand_in_state(cx: &Ctx<'_>, owner: &AgentId) -> Result<Option<OwnerStandInState>> {
    let now = cx.now_ms();
    let row: Option<(String, Option<i64>)> = cx
        .db
        .query_row(
            "SELECT state, paused_until FROM agents WHERE id = ?1",
            [owner.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state, paused_until)) = row else {
        return Ok(None);
    };
    if paused_until.is_some_and(|p| p > now) {
        return Ok(None);
    }
    let kind = match state.as_str() {
        "ended" => OwnerStandInState::Ended,
        "idle" => OwnerStandInState::Idle,
        _ => return Ok(None),
    };
    if delegate_at_work(cx, owner)? {
        return Ok(None);
    }
    Ok(Some(kind))
}

/// Whether `owner`'s session has ended with nothing of it left to come back: its state is
/// `ended`, with no usage-limit reset ahead, and no thread it delegated (at any depth) is
/// at work, as [`DELEGATE_AT_WORK`] judges for the idle sweep.
pub(crate) fn owner_session_ended(cx: &Ctx<'_>, owner: &AgentId) -> Result<bool> {
    let now = cx.now_ms();
    let ended = cx
        .db
        .query_row(
            "SELECT state = 'ended' AND (paused_until IS NULL OR paused_until <= ?2) \
             FROM agents WHERE id = ?1",
            params![owner.as_str(), now],
            |r| r.get::<_, bool>(0),
        )
        .optional()?
        .unwrap_or(false);
    Ok(ended && !delegate_at_work(cx, owner)?)
}

/// Whether a thread that `owner` delegated (at any depth) is at work, as
/// [`DELEGATE_AT_WORK`] judges for the idle sweep.
pub(crate) fn delegate_at_work(cx: &Ctx<'_>, owner: &AgentId) -> Result<bool> {
    let now = cx.now_ms();
    Ok(cx.db.prepare_cached(DELEGATE_AT_WORK)?.query_row(
        params![
            owner.as_str(),
            crate::ops::leases::DELEGATION_DEPTH,
            now - cx.s.doing_idle_ms(),
            now
        ],
        |r| r.get(0),
    )?)
}

/// Whether `agent` stands in for `task`'s owner (`docs/API.md`, "Tasks"), returning
/// whether the owner's session is [`OwnerStandInState::Ended`] or
/// [`OwnerStandInState::Idle`]:
/// - When the owner's session has ended ([`owner_session_ended`]), the task's creator
///   (unless it is a feedback item, whose creator is only its reporter) or any agent that
///   delegated the owner (whose `parent_agent` chain leads from the owner to `agent`) stands
///   in.
/// - When the owner's session is `idle` (with no usage-limit reset ahead and no delegate
///   at work), only an agent that delegated the owner stands in; creator-only stand-in stays
///   scoped to `ended`.
///
/// Such an agent may take the task at once and move, hand over, release or close it as its
/// owner may, so a parent can finish what its finished or idle child still owns.
fn acts_for_owner(cx: &Ctx<'_>, task: &Task, agent: &AgentId) -> Result<Option<OwnerStandInState>> {
    let Some(owner) = task.owner.as_ref().filter(|o| *o != agent) else {
        return Ok(None);
    };
    let delegated: bool = cx.db.prepare_cached(DELEGATED_BY)?.query_row(
        params![
            owner.as_str(),
            crate::ops::leases::DELEGATION_DEPTH,
            agent.as_str()
        ],
        |r| r.get(0),
    )?;
    if delegated {
        return owner_stand_in_state(cx, owner);
    }
    let created = task.created_by == *agent && task.feedback.is_none();
    if created && owner_session_ended(cx, owner)? {
        return Ok(Some(OwnerStandInState::Ended));
    }
    Ok(None)
}

/// Whether an active `origin = 'managed'` run (excluding a waiting merge run) exists on
/// `task` or `owner`.
fn has_live_managed_run(cx: &Ctx<'_>, task: &Task, owner: &AgentId) -> Result<bool> {
    Ok(cx.db.query_row(
        "SELECT EXISTS( \
             SELECT 1 FROM runs \
             WHERE origin = 'managed' \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
               AND NOT (kind = 'merge' AND state = 'waiting_external') \
               AND (task_id = ?1 OR agent_id = ?2) \
         )",
        params![task.id.as_str(), owner.as_str()],
        |r| r.get(0),
    )?)
}

/// Refuses claiming or taking `id` when an active managed worker run
/// (`origin = 'managed'`, `kind = 'worker'`, `state IN ('leased', 'starting', 'running')`)
/// holds `id` without belonging to `agent` (`agent_id IS NULL OR agent_id != agent`).
/// Prevents interactive agents from racing a daemon-leased worker during its
/// `leased`/`starting` window before the spawned worker calls `claim`.
fn check_active_managed_worker_run(
    cx: &Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    action: &str,
) -> Result<()> {
    let active: Option<(String, String, String, Option<String>)> = cx
        .db
        .query_row(
            "SELECT id, state, device, agent_id FROM runs \
             WHERE origin = 'managed' \
               AND kind = 'worker' \
               AND task_id = ?1 \
               AND state IN ('leased', 'starting', 'running') \
               AND (agent_id IS NULL OR agent_id != ?2) \
             ORDER BY updated_at DESC, id DESC LIMIT 1",
            params![id.as_str(), agent.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((run_id, run_state, device, run_agent)) = active {
        let who = match run_agent.as_deref() {
            Some(a) => format!(" ({a})"),
            None => String::new(),
        };
        return Err(refused(
            format!(
                "{action} refused: managed worker run {run_id}{who} on {device} is already \
                 {run_state} for {id}"
            ),
            format!(
                "pick another task from ready (task_list ready=true), or wait for {run_id} on \
                 {device} to finish or cancel it (`board cancel {run_id}`) before claiming \
                 {id}"
            ),
        ));
    }
    Ok(())
}

/// Whether `agent` is a `dispatch:` agent or is currently executing any active
/// daemon-dispatched `origin = 'managed'` run (`worker`, `review`, `verdict`, `triage`,
/// `goal`, `curate`, `merge`, `housekeeping`, `command`). Managed judges retain
/// coordinator rights on their own board via `has_coordinator_rights`, while excluding all
/// managed runs here keeps cross-board and autonomous worker boundaries intact.
fn is_managed_agent(cx: &Ctx<'_>, agent: &AgentId) -> Result<bool> {
    if agent.source() == board_proto::AgentSource::Dispatch {
        return Ok(true);
    }
    Ok(cx.db.query_row(
        "SELECT EXISTS( \
             SELECT 1 FROM runs \
             WHERE origin = 'managed' \
               AND agent_id = ?1 \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
         )",
        [agent.as_str()],
        |r| r.get(0),
    )?)
}

/// Whether an interactive (non-managed) `agent` may recover `task` from `owner` without
/// waiting for `owner_stale`: `owner` has no live managed run on the task or itself, no
/// usage-limit reset ahead, and no delegated thread at work, and its session is either
/// left/ended (`OwnerStandInState::Ended`) or `idle` (`OwnerStandInState::Idle`).
///
/// Active peers (`running` and recently seen, `paused`, waiting on a usage-limit reset,
/// delegating live work, or owning a live managed run) stay protected against concurrent
/// clobbering, and daemon-dispatched managed runs / `dispatch:` agents never use this path.
fn interactive_recovery_state(
    cx: &Ctx<'_>,
    task: &Task,
    owner: &AgentId,
    agent: &AgentId,
) -> Result<Option<OwnerStandInState>> {
    if owner == agent || is_managed_agent(cx, agent)? || has_live_managed_run(cx, task, owner)? {
        return Ok(None);
    }
    if owner_left(cx, owner)? {
        return Ok(Some(OwnerStandInState::Ended));
    }
    if owner_stand_in_state(cx, owner)? == Some(OwnerStandInState::Idle) {
        return Ok(Some(OwnerStandInState::Idle));
    }
    Ok(None)
}

/// What the task's creator, delegating parent, or an interactive agent may do when standing
/// in or recovering an ended/idle owner's task, for refusals of other callers.
const STAND_IN_RULE: &str = "the task's creator may take, move or close it once the owner's \
     session has ended, the agents that delegated its owner once it is idle or ended, and an \
     interactive agent may release, move, hand over or take it once the owner is idle or ended";

/// Why `owner` still holds its task against a caller that does not stand in for it, for
/// refusals: the state of its session, and what of it is left to come back.
fn owner_session_desc(cx: &Ctx<'_>, owner: &AgentId) -> Result<String> {
    let now = cx.now_ms();
    let Some((state, paused_until)) = cx
        .db
        .query_row(
            "SELECT state, paused_until FROM agents WHERE id = ?1",
            [owner.as_str()],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?)),
        )
        .optional()?
    else {
        return Ok("it is not registered".to_owned());
    };
    if let Some(until) = paused_until.filter(|&p| p > now) {
        let when = ts(until).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        return Ok(match state.as_str() {
            "ended" => format!(
                "its session ended while a usage limit holds it, and it comes back after the \
                 reset at {when}"
            ),
            _ => format!(
                "its session is {state} while a usage limit holds it, and it comes back after \
                 the reset at {when}"
            ),
        });
    }
    Ok(match state.as_str() {
        "ended" if delegate_at_work(cx, owner)? => {
            "its session ended, but a thread it delegated is still at work".to_owned()
        }
        "ended" => "its session has ended".to_owned(),
        "idle" if delegate_at_work(cx, owner)? => {
            "its session is idle, but a thread it delegated is still at work".to_owned()
        }
        _ => format!("its session is {state}"),
    })
}

/// The owner of `task`, or an agent standing in for it ([`acts_for_owner`]), may go on;
/// anyone else is refused, with the step that fits the caller.
fn require_owner(cx: &Ctx<'_>, task: &Task, agent: &AgentId, action: &str) -> Result<()> {
    let id = &task.id;
    match &task.owner {
        Some(owner) if owner == agent => Ok(()),
        Some(_) if acts_for_owner(cx, task, agent)?.is_some() => Ok(()),
        Some(owner) => {
            let ended = owner_session_ended(cx, owner)?;
            let live_managed = has_live_managed_run(cx, task, owner)?;
            let message = if live_managed {
                format!(
                    "only the owner {owner} may {action} {id}: a managed run is still active on it"
                )
            } else if ended {
                format!(
                    "{owner} owns {id} and its session has ended, but you do not stand in \
                     for it, so you may not {action} it"
                )
            } else {
                format!(
                    "only the owner {owner} may {action} {id}: {}",
                    owner_session_desc(cx, owner)?
                )
            };
            let left = left_unrun(cx, task, owner, agent)?;
            let interactive_review = action == "complete"
                && task.status == TaskStatus::Review
                && interactive_recovery_state(cx, task, owner, agent)?.is_some();
            let next = if ended
                && crate::ops::judges::has_coordinator_rights(cx, &task.board, agent)?
            {
                format!(
                    "the owner's session has ended; with the board's coordinator rights, hand \
                     it to yourself first (task_update {id} owner={agent}), then {action} it"
                )
            } else if action == "complete"
                && (left
                    || interactive_review
                    || (task.status == TaskStatus::Review && task.owner_stale))
            {
                format!(
                    "the owner is stale, idle or has left: close it in one step with {}",
                    done_take_hint(id)
                )
            } else if action == "complete" && review_takeable_after_managed_work(cx, task, owner)? {
                format!(
                    "its managed worker finished or review passed: close it in one step with {}",
                    done_take_hint(id)
                )
            } else if task.owner_stale {
                let take = format!("the owner is stale: take it first with {}", take_hint(id));
                if left {
                    format!("{take}; also, {}", left_owner_hint(id))
                } else {
                    take
                }
            } else if left {
                left_owner_hint(id)
            } else if action == "complete"
                && interactive_recovery_state(cx, task, owner, agent)?.is_some()
            {
                format!(
                    "the owner is idle or has ended: take it first with {}, then {action} it",
                    take_hint(id)
                )
            } else {
                let hours = cx.s.owner_stale_after_secs / 3600;
                format!(
                    "ask the owner in a note (task_note {id}); {STAND_IN_RULE}, and anyone may \
                     take it once the owner is stale ({hours}h unseen)"
                )
            };
            Err(forbidden(message, next))
        }
        None => Err(forbidden(
            format!("nobody owns {id}, so it cannot be {action}d by you"),
            format!("claim it first with task_claim {id}"),
        )),
    }
}

/// Who may change the status of `task` (`docs/API.md`, "Tasks"): anyone while it has no
/// owner or is closed; otherwise its owner, an agent standing in for it
/// ([`acts_for_owner`]), the board's coordinator (or a live judge of the board) or the
/// user. Others take a stale owner's task first, which is logged.
fn require_status_rights(
    cx: &Ctx<'_>,
    task: &Task,
    agent: Option<&AgentId>,
    by_user: bool,
    action: &str,
) -> Result<()> {
    if task.owner.is_none() || task.status.is_closed() || by_user {
        return Ok(());
    }
    let Some(agent) = agent else {
        return Err(forbidden(
            format!(
                "only the owner, the board's coordinator or the user may {action} {}",
                task.id
            ),
            "send your agent id in X-Board-Agent and in the body, or use a user session",
        ));
    };
    if crate::ops::judges::has_coordinator_rights(cx, &task.board, agent)? {
        return Ok(());
    }
    if let Some(owner) = task.owner.as_ref()
        && interactive_recovery_state(cx, task, owner, agent)?.is_some()
    {
        return Ok(());
    }
    require_owner(cx, task, agent, action)
}

/// Who may hand `task` to `target` (`docs/API.md`, "Tasks"): its owner, an agent standing in
/// for it ([`acts_for_owner`]), the board's coordinator (or a live judge of the board) or
/// the user. `owned` is whether the task has an owner once the request's status change
/// applies, and `to` that status. The target must be a live agent.
fn check_handover(
    cx: &Ctx<'_>,
    task: &Task,
    agent: Option<&AgentId>,
    by_user: bool,
    target: &AgentId,
    owned: bool,
    to: TaskStatus,
) -> Result<()> {
    let id = &task.id;
    let allowed = by_user
        || match agent {
            Some(agent) => {
                task.owner.as_ref() == Some(agent)
                    || crate::ops::judges::has_coordinator_rights(cx, &task.board, agent)?
                    || acts_for_owner(cx, task, agent)?.is_some()
                    || match task.owner.as_ref() {
                        Some(owner) => {
                            interactive_recovery_state(cx, task, owner, agent)?.is_some()
                        }
                        None => false,
                    }
            }
            None => false,
        };
    if !allowed {
        return Err(match &task.owner {
            Some(owner) => {
                let live_managed = has_live_managed_run(cx, task, owner)?;
                let reason_desc = if live_managed {
                    "a managed run is still active on it".to_owned()
                } else {
                    owner_session_desc(cx, owner)?
                };
                forbidden(
                    format!(
                        "only the owner {owner}, the board's coordinator or the user may hand \
                         {id} over, and a stand-in once the owner's session is idle (delegating \
                         parent) or ended: {reason_desc}"
                    ),
                    if task.owner_stale {
                        format!(
                            "the owner is stale: take it first ({}), then hand it over",
                            take_hint(id)
                        )
                    } else if live_managed {
                        format!("wait for the active managed run on {id} to finish, then try again")
                    } else {
                        format!("ask the owner in a note (task_note {id}); {STAND_IN_RULE}")
                    },
                )
            }
            None => forbidden(
                format!(
                    "nobody owns {id}; only the board's coordinator or the user may give it to an agent"
                ),
                if task.status == TaskStatus::Open {
                    format!("to work on it yourself, claim it (task_claim {id})")
                } else {
                    format!(
                        "to work on it yourself, resume it ({}) without owner",
                        resume_hint(id)
                    )
                },
            ),
        });
    }
    if to == TaskStatus::Open {
        return Err(invalid(
            format!("an open task has no owner, so {id} cannot be handed over"),
            if task.status == TaskStatus::Open {
                format!("claim it first (task_claim {id}), then hand it over with owner")
            } else {
                format!(
                    "leave owner out to release {id}, or send owner without status=open to hand it over"
                )
            },
        ));
    }
    if to.is_closed() {
        return Err(bad_transition(
            if task.status == to {
                format!("{id} is {}, so it cannot be handed over", status_str(to))
            } else {
                format!(
                    "{id} cannot be handed over while it moves to {}",
                    status_str(to)
                )
            },
            if task.status == to {
                format!("reopen it (task_update {id} status=open) and claim it to work on it")
            } else {
                format!("leave owner out to move it to {}", status_str(to))
            },
        ));
    }
    if !owned {
        return Err(invalid(
            format!("nobody owns {id}, so it cannot be handed over"),
            format!(
                "resume it for that agent: {} owner={target}",
                resume_hint(id)
            ),
        ));
    }
    let Some(found) = find_agent(cx, target)? else {
        return Err(not_found(
            format!("agent {target} is not registered"),
            "hand it to an agent that has started a session: its id shows among the peers in board_snapshot",
        ));
    };
    if found.state == AgentState::Ended || !is_live(cx, target.as_str())? {
        return Err(invalid(
            format!(
                "agent {target} is not live (its session ended or it is stale), so it would never finish {id}"
            ),
            "hand it to a live agent among the peers in board_snapshot, or to yourself",
        ));
    }
    Ok(())
}

/// The refusal of an unaccepted proposal moving to doing. The hint keeps the proposer
/// from accepting it itself while naming the exact accept calls for a reviewer or user.
pub(crate) fn unaccepted_proposal(id: &TaskId) -> Error {
    bad_transition(
        format!(
            "{id} is a proposal not yet accepted: it becomes work only once another agent accepts it"
        ),
        format!(
            "pick other ready work (task_list ready=true); an agent that did not file it may \
             accept and claim a single-judge proposal in one call with `board claim {id} \
             --accept --verdict \"<reason>\"` (MCP: task_claim {id} accept=true \
             verdict=\"<reason>\"), or review it with a `verdict:` decision note and accept with \
             task_update {id} auto=true (or board update {id} --auto true) before claiming; \
             if the user explicitly approved it in chat, run \
             `board approved accept {id} --said \"<their words>\" --claim`"
        ),
    )
}

/// Whether `text` is a `verdict:` accept decision note (leading whitespace ignored,
/// `"verdict:"` followed by optional whitespace and `"accept"` or `"accepted"` at a word
/// boundary, case-insensitive).
pub(crate) fn is_verdict_accept_note(text: &str) -> bool {
    let trimmed = text.trim_start();
    let Some(prefix) = trimmed.get(..8) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case("verdict:") {
        return false;
    }
    let after = trimmed[8..].trim_start();
    let Some(word) = after.get(..6) else {
        return false;
    };
    if !word.eq_ignore_ascii_case("accept") {
        return false;
    }
    match after.as_bytes().get(6) {
        None => true,
        Some(&b) if !b.is_ascii_alphanumeric() => true,
        Some(_) => {
            after[6..]
                .get(..2)
                .is_some_and(|s| s.eq_ignore_ascii_case("ed"))
                && after
                    .as_bytes()
                    .get(8)
                    .is_none_or(|b| !b.is_ascii_alphanumeric())
        }
    }
}

/// Whether a `decision` note starting `"verdict:"` with `"accept"` (case-insensitive)
/// written by a non-proposer (`agent != task.created_by`) exists on `task`.
fn has_non_proposer_verdict_accept(cx: &Ctx<'_>, task: &Task) -> Result<bool> {
    let mut stmt = cx.db.prepare_cached(
        "SELECT text FROM notes \
         WHERE task = ?1 AND kind = 'decision' AND agent != ?2",
    )?;
    let mut rows = stmt.query(params![task.id.as_str(), task.created_by.as_str()])?;
    while let Some(row) = rows.next()? {
        let text: String = row.get(0)?;
        if is_verdict_accept_note(&text) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Guards non-user `task_update` accepting an unaccepted proposal (`is_unaccepted_proposal`)
/// — either by flipping `auto=false` to `auto=true`, or by clearing `proposal=false` while
/// keeping `auto=false` (e.g. user-owned work). Refuses when the caller is missing an agent
/// id or is the proposer (`created_by`) with `403 forbidden`, or when no `verdict:` accept
/// decision note by a non-proposer exists with `400 invalid_transition`.
fn check_proposal_accept(
    cx: &Ctx<'_>,
    task: &Task,
    actor_agent: Option<&AgentId>,
    by_user: bool,
) -> Result<()> {
    if by_user || !is_unaccepted_proposal(task) {
        return Ok(());
    }
    let id = &task.id;
    let Some(agent) = actor_agent else {
        return Err(forbidden(
            format!("accepting proposal {id} requires a non-proposer agent or user session"),
            "send your agent id in X-Board-Agent and in the body, or use a user session",
        ));
    };
    if agent == &task.created_by {
        return Err(forbidden(
            format!("the proposer ({agent}) cannot accept their own proposal {id}"),
            format!(
                "wait for a verdict judge or another agent to record a `verdict:` accept \
                 decision note and accept {id}; if the user explicitly approved it in chat, \
                 run `board approved accept {id} --said \"<their words>\"`"
            ),
        ));
    }
    if !has_non_proposer_verdict_accept(cx, task)? {
        return Err(bad_transition(
            format!(
                "{id} is an unaccepted proposal without a `verdict:` accept decision note by \
                 a non-proposer"
            ),
            format!(
                "wait for a verdict judge, or if you are reviewing {id}, record a decision \
                 note starting `verdict: accept` (task_note {id} kind=decision) before \
                 setting auto=true or clearing proposal=false; if the user explicitly approved \
                 it in chat, run `board approved accept {id} --said \"<their words>\"`"
            ),
        ));
    }
    Ok(())
}

/// Guards `task_update` toggling the typed `proposal` flag (`tasks.is_proposal`).
///
/// - Clearing (`false`) on an unaccepted proposal without `auto=true` requires either a user
///   session (`by_user`) or a non-proposer agent after a non-proposer `verdict: accept`
///   decision note is recorded (same acceptance gate as `auto=true`).
/// - Setting (`true`) is refused on feedback items, with `auto=true`, or outside `open`/`blocked`.
fn check_proposal_flag_update(
    cx: &Ctx<'_>,
    task: &Task,
    actor_agent: Option<&AgentId>,
    req: &UpdateTask,
    to: TaskStatus,
    effective_auto: bool,
    by_user: bool,
) -> Result<()> {
    let id = &task.id;
    match req.proposal {
        Some(false) => {
            if !effective_auto {
                check_proposal_accept(cx, task, actor_agent, by_user)?;
            }
        }
        Some(true) => {
            if task.feedback.is_some() {
                return Err(invalid(
                    format!("{id} is a feedback item, not a proposal"),
                    format!("triage feedback item {id} directly instead of setting proposal=true"),
                ));
            }
            if !task.is_proposal.unwrap_or(false) {
                if req.auto == Some(true) {
                    return Err(invalid(
                        format!("cannot mark {id} as a proposal with auto=true"),
                        "omit auto or set auto=false when marking a task as a proposal",
                    ));
                }
                if !matches!(to, TaskStatus::Open | TaskStatus::Blocked) {
                    return Err(bad_transition(
                        format!(
                            "only open or blocked tasks can be marked as proposals ({id} is {})",
                            status_str(to)
                        ),
                        format!("move {id} to open or blocked first before setting proposal=true"),
                    ));
                }
            }
        }
        None => {}
    }
    Ok(())
}

/// How to take a stale owner's task, through MCP or the CLI.
fn take_hint(id: &TaskId) -> String {
    format!("task_claim {id} take=true, or board take {id}")
}

/// How to mark `id` done with evidence, through MCP or the CLI.
pub(crate) fn done_hint(id: &TaskId) -> String {
    format!(
        "task_done {id} (checks/commits/prs/artifacts), or board done {id} \
         --check <cmd> --exit 0 | --commit <sha> | --pr <url> | --artifact <path>"
    )
}

/// How to close a stale owner's review task in one step, through MCP or the CLI.
pub(crate) fn done_take_hint(id: &TaskId) -> String {
    format!("task_done {id} take=true and a pr or a passed check, or board done {id} --take")
}

/// How to move a parked task back to doing.
fn resume_hint(id: &TaskId) -> String {
    format!("task_update {id} status=doing")
}

/// `check_doing_limit` for `owner`, worded for the caller when someone else is the owner.
fn check_owner_doing_limit(
    cx: &Ctx<'_>,
    owner: &AgentId,
    caller: Option<&AgentId>,
    task: &TaskId,
    parent: Option<&TaskId>,
) -> Result<()> {
    if Some(owner) == caller {
        return check_doing_limit(cx, owner, task, parent);
    }
    let doing = doing_tasks(cx, owner, Some(task), parent)?;
    if doing.len() >= cx.s.max_doing_per_agent as usize {
        return Err(refused(
            format!("{owner} already has {} in doing", doing.join(", ")),
            format!(
                "hand {task} to another agent, or wait until {owner} finishes {0} or moves it to review or blocked",
                doing[0]
            ),
        ));
    }
    Ok(())
}

pub(crate) fn release(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    agent: &AgentId,
    by_user: bool,
) -> Result<Task> {
    touch_agent(cx, agent)?;
    let task = get_task(cx, id)?;
    if task.owner.is_none() {
        // Nothing to release: refused with the "claim it first" hint.
        require_owner(cx, &task, agent, "release")?;
    }
    require_status_rights(cx, &task, Some(agent), by_user, "release")?;
    if task.status.is_closed() {
        return Err(bad_transition(
            format!("{id} is {}", status_str(task.status)),
            "closed tasks have nothing to release",
        ));
    }
    let now = cx.now_ms();
    let ready_after_release = !is_unaccepted_proposal(&task)
        && task.not_before.is_none_or(|at| at <= cx.now)
        && undone_blockers(cx, &task.blockers)?.is_empty();
    let ready_at = ready_after_release.then_some(now);
    cx.db.execute(
        "UPDATE tasks SET status = 'open', owner = NULL, doing_since = NULL, blocked_reason = NULL, \
         wait_for_device = NULL, wait_resume_status = NULL, \
         cooled_at = NULL, ready_at = ?3, version = version + 1, updated_at = ?2 WHERE id = ?1",
        params![id.as_str(), now, ready_at],
    )?;
    crate::ops::leases::release_for_task(cx, id, &task.board, agent.as_str())?;
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskReleased,
        Some(id),
        serde_json::json!({ "from": task.status }),
    )?;
    if let Some(ref prev_owner) = task.owner {
        crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
    }
    if task.status == TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            agent.as_str(),
            &format!("task {id} was released to open"),
        )?;
    }
    get_task(cx, id)
}

struct ReadyCheck<'a> {
    id: &'a TaskId,
    parent: Option<&'a TaskId>,
    blockers: &'a [TaskId],
    not_before: Option<Timestamp>,
    wait_for_device: Option<&'a DeviceName>,
    owner: &'a AgentId,
    target_status: TaskStatus,
}

/// Refuses a `PATCH` into `doing` (or claiming an `open` task directly into `review`) for
/// `owner` while `blockers` (the list the request leaves) has one that holds it
/// ([`holding_blockers`]), `not_before` is still ahead, or `wait_for_device` is set, as a
/// claim would.
fn check_ready_to_start(cx: &Ctx<'_>, check: ReadyCheck<'_>) -> Result<()> {
    let ReadyCheck {
        id,
        parent,
        blockers,
        not_before,
        wait_for_device,
        owner,
        target_status,
    } = check;
    let waiting = holding_blockers(cx, parent, blockers, owner)?;
    // All waits at once, so one refusal names everything that holds the task.
    let mut waits: Vec<String> = Vec::new();
    let mut drop: Vec<&str> = Vec::new();
    if !waiting.is_empty() {
        waits.push(format!("on {}", waiting.join(", ")));
        drop.push("blockers=[the rest]");
    }
    if let Some(at) = not_before.filter(|&at| at > cx.now) {
        waits.push(format!("until {}", at.format("%Y-%m-%d %H:%MZ")));
        drop.push("not_before=none");
    }
    if let Some(device) = wait_for_device {
        waits.push(format!("for device {device} to come online"));
        drop.push("wait_for_device=none");
    }
    if waits.is_empty() {
        return Ok(());
    }
    let target = status_str(target_status);
    Err(bad_transition(
        format!(
            "{id} waits {}, so it cannot move to {target}",
            waits.join(" and ")
        ),
        format!(
            "wait until that ends, or drop what it no longer waits on in the same request \
             (task_update {id} status={target} {}); {ALONGSIDE_RULE}",
            drop.join(" ")
        ),
    ))
}

/// The tasks in `blockers` that are not done, each as `id (status)`.
fn undone_blockers(cx: &Ctx<'_>, blockers: &[TaskId]) -> Result<Vec<String>> {
    let mut statement = cx
        .db
        .prepare_cached("SELECT status FROM tasks WHERE id = ?1 AND status != 'done'")?;
    let mut waiting = Vec::new();
    for b in blockers {
        let status: Option<String> = statement.query_row([b.as_str()], |r| r.get(0)).optional()?;
        if let Some(status) = status {
            waiting.push(format!("{b} ({status})"));
        }
    }
    Ok(waiting)
}

/// Validates a new `parent` on `PATCH /v1/tasks/{id}`: same board, exists, not the task
/// itself, and not one of the task's descendants (which would form a cycle).
fn validate_update_parent(
    cx: &Ctx<'_>,
    id: &TaskId,
    board: &BoardSlug,
    new_parent: &TaskId,
) -> Result<()> {
    if new_parent == id {
        return Err(invalid(
            format!("{id} cannot be its own parent"),
            format!(
                "choose another task on {board} as parent, or clear it with parent=null \
                 (CLI: --parent none)"
            ),
        ));
    }
    if new_parent.board() != *board {
        let parent_board = new_parent.board();
        return Err(invalid(
            format!("parent {new_parent} is on another board"),
            format!(
                "parent {new_parent} belongs to board {parent_board}, not {board}; a parent must \
                 be on the same board; for a task on another board, name it in the body, or make \
                 that task wait for this one by adding this one to its blockers"
            ),
        ));
    }
    if !cx.exists("SELECT 1 FROM tasks WHERE id = ?1", [new_parent.as_str()])? {
        return Err(invalid(
            format!("parent {new_parent} does not exist"),
            "check the parent id",
        ));
    }
    let creates_cycle: bool = cx
        .db
        .prepare_cached(
            "WITH RECURSIVE up(id) AS ( \
                 SELECT ?1 \
                 UNION \
                 SELECT t.parent FROM tasks t JOIN up ON t.id = up.id \
                 WHERE t.parent IS NOT NULL \
             ) \
             SELECT EXISTS(SELECT 1 FROM up WHERE id = ?2)",
        )?
        .query_row(params![new_parent.as_str(), id.as_str()], |r| r.get(0))?;
    if creates_cycle {
        return Err(invalid(
            format!("parent {new_parent} is a descendant of {id}, which would create a cycle"),
            format!(
                "choose a parent outside {id}'s subtree, move {new_parent} out from under {id} \
                 first, or clear {id}'s parent with parent=null (CLI: --parent none)"
            ),
        ));
    }
    Ok(())
}

pub(crate) fn update(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    actor_agent: Option<&AgentId>,
    req: UpdateTask,
    by_user: bool,
) -> Result<Task> {
    update_inner(cx, id, actor_agent, req, by_user, false)
}

fn update_inner(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    actor_agent: Option<&AgentId>,
    mut req: UpdateTask,
    by_user: bool,
    override_limit: bool,
) -> Result<Task> {
    if let Some(agent) = actor_agent {
        if by_user {
            note_agent_seen(cx, agent)?;
        } else {
            touch_agent(cx, agent)?;
        }
    }
    let task = get_task(cx, id)?;
    if req.version != task.version {
        return Err(version_conflict(&task, req.version));
    }
    if let Some(Some(raw)) = &req.repo {
        let board = get_board_uncounted(cx, &task.board)?;
        req.repo = Some(Some(canonicalize_task_repo(raw, &board.repos)?));
    }
    let parent = match &req.parent {
        None => task.parent.clone(),
        Some(None) => None,
        Some(Some(new_parent)) => {
            validate_update_parent(cx, id, &task.board, new_parent)?;
            Some(new_parent.clone())
        }
    };
    if req.expedited.is_some() && !by_user {
        return Err(forbidden(
            "only the user may set or clear expedited",
            format!(
                "bypassing the daily usage pace requires the user: ask the user (ask_user), \
                 have the user run `board update {id} --expedite true|false` (or toggle Expedite \
                 in the web view), or when the user already approved this in their own words, run \
                 `board approved expedite {id} --said \"<their words>\"` (add `--clear` to clear)"
            ),
        ));
    }
    if req.auto == Some(true) {
        check_proposal_accept(cx, &task, actor_agent, by_user)?;
    }
    let actor = actor_agent.map_or("user", AgentId::as_str);
    let from = task.status;
    // Clearing `wait_for_device` on a blocked task without specifying `status` auto-resumes it
    // to its stored `wait_resume_status` (`review` when still owned, else `open`) when no
    // `blocked_reason`, undone blocker, or open ask remains — matching device-online unparking.
    let mut prechecked_blockers: Option<Vec<TaskId>> = None;
    let mut auto_resumed_from_device_wait = false;
    let mut open_ask_blocking_device_clear: Option<i64> = None;
    let to = if req.status.is_none()
        && from == TaskStatus::Blocked
        && matches!(req.wait_for_device, Some(None))
        && task.wait_for_device.is_some()
        && req.blocked_reason.is_none()
        && task.blocked_reason.is_none()
    {
        let effective_blockers = match &req.blockers {
            Some(new) => {
                let checked = check_blockers(cx, Some(id), new)?;
                prechecked_blockers.insert(checked).as_slice()
            }
            None => task.blockers.as_slice(),
        };
        if undone_blockers(cx, effective_blockers)?.is_empty() {
            if let Some(ask_id) = open_ask(cx, id)? {
                open_ask_blocking_device_clear = Some(ask_id);
                TaskStatus::Blocked
            } else {
                let stored_resume: Option<String> = cx
                    .db
                    .prepare_cached("SELECT wait_resume_status FROM tasks WHERE id = ?1")?
                    .query_row([id.as_str()], |r| r.get::<_, Option<String>>(0))
                    .optional()?
                    .flatten();
                auto_resumed_from_device_wait = true;
                if stored_resume.as_deref() == Some("review") && task.owner.is_some() {
                    TaskStatus::Review
                } else {
                    TaskStatus::Open
                }
            }
        } else {
            TaskStatus::Blocked
        }
    } else {
        req.status.unwrap_or(from)
    };
    let was_proposal = task.is_proposal.unwrap_or(false);
    let effective_is_proposal = req.proposal.unwrap_or(was_proposal);
    let effective_auto = if req.proposal == Some(true) && !was_proposal {
        false
    } else {
        req.auto.unwrap_or(task.auto)
    };
    check_proposal_flag_update(cx, &task, actor_agent, &req, to, effective_auto, by_user)?;
    if req.proposal.is_none()
        && !effective_is_proposal
        && (req.title.is_some() || req.body.is_some())
    {
        check_proposal_text(
            req.title.as_deref().unwrap_or(""),
            req.body.as_deref().unwrap_or(""),
            task.feedback.is_some(),
            effective_auto,
        )?;
    }
    let mut owner = task.owner.clone();
    let mut fields: Vec<&str> = Vec::new();
    if parent != task.parent {
        fields.push("parent");
    }
    // The owner that left the task this drop is for, when the caller does not own it.
    let mut left_owner: Option<AgentId> = None;

    if to != from {
        if !transition_allowed(from, to) {
            let next = match to {
                TaskStatus::Doing if from == TaskStatus::Open => {
                    format!("claim it with task_claim {id}")
                }
                TaskStatus::Done => format!("mark it done with {}", done_hint(id)),
                _ => format!(
                    "from {} it can move to: {}",
                    status_str(from),
                    allowed_targets(from).join(", ")
                ),
            };
            return Err(bad_transition(
                format!(
                    "{id} cannot go from {} to {}",
                    status_str(from),
                    status_str(to)
                ),
                next,
            ));
        }
        // On a board nobody runs, an agent on its repositories drops a task whose owner has
        // left ([`left_unrun`]), and says why. When an interactive caller drops another
        // owner's ended/idle task via interactive recovery (not owner, coordinator, user,
        // or stand-in), require a drop reason and record `left_owner` for the Trail Rule too.
        if let Err(refusal) = require_status_rights(cx, &task, actor_agent, by_user, "move") {
            match (
                actor_agent,
                task.owner.as_ref().filter(|_| to == TaskStatus::Dropped),
            ) {
                (Some(agent), Some(owner)) if left_unrun(cx, &task, owner, agent)? => {
                    if req.reason.is_none() {
                        return Err(invalid(
                            format!(
                                "dropping {id} for its owner {}, who has left, needs a reason",
                                handle_of(cx, owner.as_str())?
                            ),
                            format!("send why with the drop: {}", drop_hint(id)),
                        ));
                    }
                    left_owner = Some(owner.clone());
                }
                _ => return Err(refusal),
            }
        } else if to == TaskStatus::Dropped
            && !by_user
            && let (Some(agent), Some(owner)) = (actor_agent, task.owner.as_ref())
            && owner != agent
            && !crate::ops::judges::has_coordinator_rights(cx, &task.board, agent)?
            && acts_for_owner(cx, &task, agent)?.is_none()
        {
            if req.reason.is_none() {
                return Err(invalid(
                    format!(
                        "dropping {id} for its owner {}, who is idle or has ended, needs a reason",
                        handle_of(cx, owner.as_str())?
                    ),
                    format!("send why with the drop: {}", drop_hint(id)),
                ));
            }
            left_owner = Some(owner.clone());
        }
        // The proposal gate holds on every way into doing or review, not only claim: a
        // proposal moved to blocked and on to doing, or directly from open to review, is
        // still unaccepted. Unowned blocked -> review still hits the owner guard below.
        if (to == TaskStatus::Doing
            || (to == TaskStatus::Review && (from == TaskStatus::Open || owner.is_some())))
            && effective_is_proposal
            && !effective_auto
            && task.feedback.is_none()
        {
            return Err(unaccepted_proposal(id));
        }
        match to {
            // Open means unowned, whatever it was before.
            TaskStatus::Open => owner = None,
            // Whoever moves a task to doing works on it, as with claim and take. A direct
            // user session has no agent id of its own, so moving into doing requires naming
            // a live agent `owner` (validated via handover below).
            TaskStatus::Doing => {
                if let Some(agent) = actor_agent {
                    owner = Some(agent.clone());
                } else if req.owner.is_none() {
                    return Err(invalid(
                        format!("only an agent may own {id} in doing"),
                        format!(
                            "send owner=<live agent id> to assign {id}, or act as an agent with X-Board-Agent"
                        ),
                    ));
                } else {
                    owner = None;
                }
            }
            TaskStatus::Dropped if !by_user && task.origin == Some(TaskOrigin::User) => {
                return Err(crate::error::forbidden(
                    format!("only the user may drop origin=user task {id}"),
                    format!(
                        "if {id} already shipped, claim/resume it and close with task_done citing \
                         the commit/PR; otherwise ask the user with the drop attached \
                         (ask_user with task=\"{id}\" and task_change={{\"drop\": true}}; CLI: \
                         board ask --task {id} --drop \"<question>\") and set status=blocked: the \
                         server drops {id} when they pick the first option. When the user already \
                         approved dropping {id} in their own words, run \
                         `board approved drop {id} --said \"<their words>\"` (add `--reason \"<why>\"`)"
                    ),
                ));
            }
            // Moving an open task directly into review claims it for the caller (or for the
            // explicitly named live agent on a user session), just as moving into doing does.
            TaskStatus::Review if from == TaskStatus::Open => {
                if let Some(agent) = actor_agent {
                    owner = Some(agent.clone());
                } else if req.owner.is_none() {
                    return Err(invalid(
                        format!("only an agent may own {id} in review"),
                        format!(
                            "send owner=<live agent id> to assign {id}, or act as an agent with X-Board-Agent"
                        ),
                    ));
                } else {
                    owner = None;
                }
            }
            // A task in review has an owner to finish it, who came through doing and so
            // past the proposal gate.
            TaskStatus::Review if owner.is_none() => {
                return Err(bad_transition(
                    format!("nobody owns {id}, so it cannot wait in review"),
                    format!(
                        "to work on it yourself, resume it ({}), then move it to review",
                        resume_hint(id)
                    ),
                ));
            }
            _ => {}
        }
        fields.push("status");
    }
    // A handover names another owner than the status change leaves.
    let target = req
        .owner
        .as_ref()
        .map(|t| crate::store::agent_by_id_or_handle(cx, t))
        .transpose()?;
    let claimed_into_review = from == TaskStatus::Open && to == TaskStatus::Review;
    let owned_for_handover = owner.is_some() || to == TaskStatus::Doing || claimed_into_review;
    if let Some(target) = target.as_ref().filter(|t| owner.as_ref() != Some(*t)) {
        check_handover(
            cx,
            &task,
            actor_agent,
            by_user,
            target,
            owned_for_handover,
            to,
        )?;
        owner = Some(target.clone());
    }
    if owner != task.owner {
        fields.push("owner");
    }

    let blockers = match &req.blockers {
        Some(new) => {
            let new = match prechecked_blockers {
                Some(checked) => checked,
                None => check_blockers(cx, Some(id), new)?,
            };
            // The same set in another order is no change.
            let as_set = |list: &[TaskId]| list.iter().cloned().collect::<HashSet<TaskId>>();
            if as_set(&new) != as_set(&task.blockers) {
                fields.push("blockers");
            }
            new
        }
        None => task.blockers.clone(),
    };

    // Validate `wait_for_device` before checking blocked-reason rules so a `blocked` task parked
    // on a sleeping device does not require a separate `blocked_reason` or `blockers`.
    if let Some(Some(ref wait_dev)) = req.wait_for_device {
        if to.is_closed() {
            return Err(invalid(
                format!("closed tasks cannot wait for a device ({id})"),
                format!("reopen {id} first (status=open), or omit wait_for_device"),
            ));
        }
        if to == TaskStatus::Doing {
            return Err(invalid(
                format!("a doing task cannot wait for a device ({id})"),
                format!(
                    "park {id} with status=blocked (or status=open or status=review) alongside \
                     wait_for_device={wait_dev}"
                ),
            ));
        }
        check_wait_for_device_exists(cx, wait_dev)?;
    }
    let wait_for_device = if to.is_closed() {
        None
    } else {
        match req.wait_for_device {
            Some(new) => new,
            None => task.wait_for_device.clone(),
        }
    };
    if wait_for_device != task.wait_for_device {
        fields.push("wait_for_device");
    }
    let wait_resume_status: Option<String> = if wait_for_device.is_none() {
        None
    } else if to == TaskStatus::Review {
        Some("review".to_owned())
    } else if to == TaskStatus::Open {
        Some("open".to_owned())
    } else if from == TaskStatus::Review {
        Some("review".to_owned())
    } else if task.wait_for_device.is_some() {
        cx.db
            .prepare_cached("SELECT wait_resume_status FROM tasks WHERE id = ?1")?
            .query_row([id.as_str()], |r| r.get::<_, Option<String>>(0))
            .optional()?
            .flatten()
            .or_else(|| Some("open".to_owned()))
    } else {
        Some("open".to_owned())
    };

    // Blank reasons were read as absent at the boundary; stored ones are never blank.
    let blocked_reason = if to == TaskStatus::Blocked {
        let reason = req
            .blocked_reason
            .clone()
            .or_else(|| task.blocked_reason.clone())
            .or_else(|| {
                open_ask_blocking_device_clear.map(|ask_id| format!("waiting on ask #{ask_id}"))
            });
        if reason.is_none()
            && wait_for_device.is_none()
            && undone_blockers(cx, &blockers)?.is_empty()
        {
            return Err(invalid(
                format!(
                    "blocked needs a reason, wait_for_device, or a blocker that is not done ({id})"
                ),
                "send blocked_reason, wait_for_device, or blockers naming the tasks it waits on",
            ));
        }
        reason
    } else {
        if req.blocked_reason.is_some() {
            return Err(invalid(
                "blocked_reason applies only to blocked tasks",
                format!("send status=blocked with the reason, or leave blocked_reason out ({id})"),
            ));
        }
        None
    };
    if blocked_reason != task.blocked_reason {
        fields.push("blocked_reason");
    }

    let mut text_field = |name: &'static str, new: &Option<String>, old: &str| -> String {
        match new {
            Some(v) if v != old => {
                fields.push(name);
                v.clone()
            }
            _ => old.to_owned(),
        }
    };
    let title = text_field("title", &req.title, &task.title);
    let body = text_field("body", &req.body, &task.body);
    let acceptance = text_field("acceptance", &req.acceptance, &task.acceptance);
    let priority = req.priority.unwrap_or(task.priority);
    if priority != task.priority {
        fields.push("priority");
    }
    // Check icebox (`cooled`) and `expedited` before mutating relative ranks so validation fails cleanly.
    if req.cooled == Some(true) && to != TaskStatus::Open {
        return Err(invalid(
            format!("only open tasks can be cooled into the icebox ({id})"),
            "leave status=open when cooling a task",
        ));
    }
    if req.expedited == Some(true) && to.is_closed() {
        return Err(invalid(
            format!("closed tasks cannot be expedited ({id})"),
            format!("reopen {id} first (status=open), then set expedited=true"),
        ));
    }
    let expedited = if to.is_closed() {
        false
    } else {
        req.expedited.unwrap_or(task.expedited)
    };
    if expedited != task.expedited {
        fields.push("expedited");
    }
    let now = cx.now_ms();
    let cooled_at: Option<Timestamp> = if to != TaskStatus::Open {
        None
    } else {
        match req.cooled {
            Some(true) => Some(task.cooled_at.unwrap_or_else(|| ts(now))),
            Some(false) => None,
            None => task.cooled_at,
        }
    };
    if cooled_at != task.cooled_at {
        fields.push("cooled_at");
    }
    let size = match req.size {
        Some(new) => new,
        None => task.size,
    };
    if size != task.size {
        fields.push("size");
    }
    // A rank orders a task inside one priority level, so it does not follow the task to
    // another level unless the same request sets one there. A closed task holds none: it
    // waits for nothing, and a reopened one is placed anew.
    let relative_target = if to.is_closed() {
        None
    } else if let Some(ref anchor) = req.before {
        Some((anchor, true))
    } else {
        req.after.as_ref().map(|anchor| (anchor, false))
    };
    let same_level_rank = (priority == task.priority).then_some(task.rank).flatten();
    let mut relative_plan: Option<RelativeRankPlan> = None;
    let rank = match (relative_target, req.rank) {
        _ if to.is_closed() => None,
        (Some((anchor, is_before)), _) => {
            let plan = plan_relative_rank(
                cx,
                &task.board,
                priority,
                Some(id),
                same_level_rank,
                anchor,
                is_before,
            )?;
            let target = plan.target_rank;
            relative_plan = Some(plan);
            Some(target)
        }
        (None, Some(new)) => new,
        (None, None) if priority != task.priority => None,
        (None, None) => task.rank,
    };
    if rank != task.rank {
        fields.push("rank");
    }
    let is_proposal = effective_is_proposal;
    if is_proposal != was_proposal {
        fields.push("proposal");
    }
    let auto = effective_auto;
    if auto != task.auto {
        fields.push("auto");
    }
    // A time already passed means no wait, as on create.
    let not_before = match req.not_before {
        Some(new) => new.map(to_millis).filter(|&at| at > cx.now),
        None => task.not_before,
    };
    if not_before != task.not_before {
        fields.push("not_before");
    }
    let repo = match req.repo {
        Some(new) => new,
        None => task.repo.clone(),
    };
    if repo != task.repo {
        fields.push("repo");
    }
    let weight = match req.weight {
        Some(new) => new,
        None => task.weight,
    };
    if weight != task.weight {
        fields.push("weight");
    }
    let resource_units = match req.resource_units {
        Some(new) => new,
        None => task.resource_units,
    };
    if resource_units != task.resource_units {
        fields.push("resource_units");
    }
    let sent_requires = req.requires.is_some();
    let requires = match req.requires {
        Some(new) => new,
        None => task.requires.clone(),
    };
    if requires != task.requires {
        fields.push("requires");
    }
    let sent_tolerations = req.tolerations.is_some();
    let tolerations = match req.tolerations {
        Some(new) => new,
        None => task.tolerations.clone(),
    };
    if tolerations != task.tolerations {
        fields.push("tolerations");
    }
    if auto
        && !to.is_closed()
        && (sent_requires || req.auto == Some(true) || sent_tolerations || from.is_closed())
    {
        check_auto_device_requires(cx, &requires, &tolerations)?;
    }
    let conflict_keys = match req.conflict_keys {
        Some(new) => new,
        None => task.conflict_keys.clone(),
    };
    if conflict_keys != task.conflict_keys {
        fields.push("conflict_keys");
    }
    let affinity = match req.affinity {
        Some(new) => new,
        None => task.affinity.clone(),
    };
    if affinity != task.affinity {
        fields.push("affinity");
    }
    let preferred_runner = match req.preferred_runner {
        Some(new) => new,
        None => task.preferred_runner.clone(),
    };
    if preferred_runner != task.preferred_runner {
        fields.push("preferred_runner");
    }
    // Starting work — or claiming an open task directly into review — waits as a claim
    // does, on what the task names after this request: the same request may remove the
    // blockers or the not_before it no longer waits on. Checked before the doing limit,
    // as a claim does, so no task is parked for a refused move.
    if (to == TaskStatus::Doing && from != TaskStatus::Doing) || claimed_into_review {
        if claimed_into_review && let Some(ask) = open_ask(cx, id)? {
            return Err(bad_transition(
                format!("{id} waits on ask #{ask}, so it cannot move to review"),
                format!(
                    "wait for the user's answer to ask #{ask}, or {}; then move it to review",
                    withdraw_hint(ask)
                ),
            ));
        }
        // A move to doing or open->review always leaves an agent owner; actor_agent is the
        // fallback all the same.
        if let Some(starter) = owner.as_ref().or(actor_agent) {
            check_ready_to_start(
                cx,
                ReadyCheck {
                    id: &task.id,
                    parent: parent.as_ref(),
                    blockers: &blockers,
                    not_before,
                    wait_for_device: wait_for_device.as_ref(),
                    owner: starter,
                    target_status: to,
                },
            )?;
            if claimed_into_review && !by_user {
                check_active_managed_worker_run(cx, id, starter, "claim")?;
            }
        }
    }
    // A task entering doing, or changing hands in doing, counts against its owner's limit.
    // Entering doing also passes the board's pause and `min(parallel_tasks, pace_limit)` gate.
    if let Some(worker) = owner
        .as_ref()
        .filter(|_| to == TaskStatus::Doing && (from != to || owner != task.owner))
    {
        let entering_doing = from != TaskStatus::Doing;
        if entering_doing && !by_user {
            check_active_managed_worker_run(cx, id, worker, "claim")?;
        }
        let board = if entering_doing && !override_limit {
            Some(get_board_uncounted(cx, &task.board)?)
        } else {
            None
        };
        if let Some(ref board) = board
            && let Some((cause, next)) = board_paused_hold(board)
        {
            return Err(refused(cause, next));
        }
        check_owner_doing_limit(cx, worker, actor_agent, id, parent.as_ref())?;
        if let Some(ref board) = board
            && let Some((cause, next)) =
                board_limit_hold(cx, board, worker, Some(id), parent.as_ref(), expedited)?
        {
            return Err(refused(cause, next));
        }
    }
    // Validation let a reason through only with a drop. It is kept even when the task was
    // already dropped and nothing else changes, so a reason sent late is not lost. When called
    // by an agent, it is kept as a `decision` note; when called directly as `user` (no agent
    // id), `Note.agent` stays a valid `AgentId` for `/v1` compatibility and the reason is
    // recorded on the `task_updated` event instead.
    let mut user_drop_reason: Option<String> = None;
    if let Some(reason) = req.reason {
        if let Some(agent) = actor_agent {
            insert_note(cx, &task.board, id, agent, NoteKind::Decision, reason)?;
        } else {
            user_drop_reason = Some(reason);
        }
    }
    let has_sibling_rank_work = relative_plan
        .as_ref()
        .is_some_and(|p| p.shift_from.is_some() || p.rank_anchor.is_some());
    if fields.is_empty() && !has_sibling_rank_work {
        if let Some(reason) = user_drop_reason {
            cx.emit(
                Some(&task.board),
                actor,
                EventType::TaskUpdated,
                Some(id),
                serde_json::json!({ "fields": ["reason"], "reason": reason }),
            )?;
        }
        return Ok(task);
    }
    if let Some(plan) = relative_plan {
        apply_relative_rank(cx, &task.board, priority, Some(id), plan, actor)?;
    }
    if fields.is_empty() {
        return get_task(cx, id);
    }

    // A rank alone places the task and changes nothing of it: its version and `updated_at`
    // stay, so no writer holding the task meets a conflict and no age restarts.
    let placed_only = fields == ["rank"];
    let write_weight = fields.contains(&"weight");
    let write_tolerations = fields.contains(&"tolerations");
    let weight_str = weight.map(|w| enum_str(&w));
    let size_str = size.map(|sz| enum_str(&sz));
    let is_proposal_after = is_proposal && !auto && task.feedback.is_none();
    let unblocked_open = to == TaskStatus::Open
        && cooled_at.is_none()
        && wait_for_device.is_none()
        && !is_proposal_after
        && undone_blockers(cx, &blockers)?.is_empty();
    let ready_at_ms: Option<i64> = if unblocked_open {
        if let Some(nb) = not_before.filter(|&nb| nb.timestamp_millis() > now) {
            Some(nb.timestamp_millis())
        } else if !task.ready || task.ready_at.is_none() {
            Some(now)
        } else {
            task.ready_at.map(|t| t.timestamp_millis())
        }
    } else if cooled_at.is_some()
        || wait_for_device.is_some()
        || is_proposal_after
        || to.is_closed()
        || to == TaskStatus::Blocked
    {
        None
    } else {
        task.ready_at.map(|t| t.timestamp_millis())
    };
    let requires_json = json_vec_opt(&requires);
    let tolerations_json = json_vec_opt(&tolerations);
    let conflict_keys_json = json_vec_opt(&conflict_keys);
    let affinity_json = affinity
        .as_ref()
        .map(|a| serde_json::to_string(a).expect("affinity serializes"));
    cx.db.execute(
        "UPDATE tasks SET status = ?2, owner = ?3, title = ?4, body = ?5, acceptance = ?6, \
         priority = ?7, auto = ?8, blocked_reason = ?9, version = version + ?13, \
         updated_at = CASE WHEN ?13 = 1 THEN ?10 ELSE updated_at END, \
         not_before_announced = CASE WHEN not_before IS ?11 THEN not_before_announced ELSE 0 END, \
         not_before = ?11, rank = ?12, \
         doing_since = CASE WHEN ?2 = 'doing' OR ?31 THEN COALESCE(doing_since, ?10) \
                            WHEN ?2 = 'open' THEN NULL ELSE doing_since END, \
         done_at = CASE WHEN ?2 = 'done' THEN done_at ELSE NULL END, \
         summary = CASE WHEN ?2 = 'done' THEN summary ELSE NULL END, \
         repo = ?14, weight = CASE WHEN ?22 THEN ?15 ELSE weight END, resource_units = ?16, \
         requires_json = ?17, \
         tolerations_json = CASE WHEN ?23 THEN ?18 ELSE tolerations_json END, \
         conflict_keys_json = ?19, affinity_json = ?20, \
         preferred_runner = ?21, size = ?24, cooled_at = ?25, ready_at = ?26, expedited = ?27, \
         wait_for_device = ?28, wait_resume_status = ?29, is_proposal = ?30, parent = ?32 \
         WHERE id = ?1",
        params![
            id.as_str(),
            status_str(to),
            owner.as_ref().map(AgentId::as_str),
            title,
            body,
            acceptance,
            priority_str(priority),
            auto,
            blocked_reason,
            now,
            not_before.map(|at| at.timestamp_millis()),
            rank,
            i64::from(!placed_only),
            repo,
            weight_str,
            resource_units,
            requires_json,
            tolerations_json,
            conflict_keys_json,
            affinity_json,
            preferred_runner,
            write_weight,
            write_tolerations,
            size_str,
            cooled_at.map(|at| at.timestamp_millis()),
            ready_at_ms,
            expedited,
            wait_for_device.as_ref().map(DeviceName::as_str),
            wait_resume_status,
            is_proposal,
            claimed_into_review,
            parent.as_ref().map(TaskId::as_str),
        ],
    )?;
    if fields.contains(&"blockers") {
        set_blockers(cx, id, &blockers)?;
    }
    // Work on the task has stopped: done or dropped, or open (unowned, for the next owner).
    if to != from && (to.is_closed() || to == TaskStatus::Open) {
        crate::ops::leases::release_for_task(cx, id, &task.board, actor)?;
    }
    if to != from && to.is_closed() {
        crate::ops::asks::withdraw_for_closed_task(cx, id, actor, to)?;
    }
    if from == TaskStatus::Review && to != TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            actor,
            &format!("task {id} moved from review to {}", status_str(to)),
        )?;
    }
    if from.is_closed() && to == TaskStatus::Open {
        // A reopened feedback item is live again.
        crate::ops::feedback::reopen(cx, id)?;
    }
    if let Some(new_owner) = owner.as_ref().filter(|o| task.owner.as_ref() != Some(*o)) {
        join_board(cx, &task.board, new_owner)?;
    }
    let mut payload = serde_json::json!({ "fields": fields });
    if let Some(left) = &left_owner {
        payload["left_owner"] = serde_json::json!(left);
    }
    if to != from {
        payload["from"] = serde_json::json!(from);
        payload["to"] = serde_json::json!(to);
        if to == TaskStatus::Doing && override_limit {
            payload["override_limit"] = true.into();
        }
    }
    if let Some(reason) = &user_drop_reason {
        payload["reason"] = serde_json::json!(reason);
    }
    if fields.contains(&"title") {
        payload["title"] = serde_json::json!(title);
    }
    if fields.contains(&"auto") {
        payload["auto"] = serde_json::json!(auto);
    }
    if fields.contains(&"proposal") {
        payload["proposal"] = serde_json::json!(is_proposal);
    }
    if fields.contains(&"not_before") {
        payload["not_before"] = serde_json::json!(not_before);
    }
    if fields.contains(&"rank") {
        payload["rank"] = serde_json::json!(rank);
    }
    if fields.contains(&"size") {
        payload["size"] = serde_json::json!(size);
    }
    if fields.contains(&"cooled_at") {
        payload["cooled_at"] = serde_json::json!(cooled_at);
    }
    if fields.contains(&"expedited") {
        payload["expedited"] = serde_json::json!(expedited);
        payload["expedited_from"] = serde_json::json!(task.expedited);
    }
    if fields.contains(&"wait_for_device") {
        payload["wait_for_device"] = serde_json::json!(wait_for_device);
        if let Some(ref prev_dev) = task.wait_for_device {
            payload["previous_wait_for_device"] = serde_json::json!(prev_dev);
        }
    }
    if auto_resumed_from_device_wait {
        payload["cause"] = serde_json::json!("wait_for_device_cleared");
    }
    if let Some(ask_id) = open_ask_blocking_device_clear {
        payload["open_ask"] = serde_json::json!(ask_id);
        payload["blocked_reason"] = serde_json::json!(blocked_reason);
    }
    if fields.contains(&"owner") {
        payload["owner"] = serde_json::json!(owner);
        payload["previous_owner"] = serde_json::json!(task.owner);
    }
    if fields.contains(&"parent") {
        payload["parent"] = serde_json::json!(parent);
        payload["previous_parent"] = serde_json::json!(task.parent);
    }
    if claimed_into_review {
        cx.emit(
            Some(&task.board),
            actor,
            EventType::TaskClaimed,
            Some(id),
            serde_json::json!({ "previous_owner": serde_json::Value::Null }),
        )?;
    }
    cx.emit(
        Some(&task.board),
        actor,
        EventType::TaskUpdated,
        Some(id),
        payload,
    )?;
    if to != from || owner != task.owner {
        if let Some(ref new_owner) = owner {
            crate::ops::runs::sync_agent_doing_task(cx, new_owner)?;
        }
        if let Some(ref prev_owner) = task.owner
            && task.owner != owner
        {
            crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
        }
    }
    get_task(cx, id)
}

/// Most tasks one [`RankTasks`] call orders.
pub(crate) const RANK_TASKS_MAX: usize = 500;

pub(crate) fn validate_rank(req: &RankTasks) -> Result<()> {
    if req.tasks.len() > RANK_TASKS_MAX {
        return Err(invalid(
            format!("one call ranks at most {RANK_TASKS_MAX} tasks"),
            "send the first tasks of each priority level; the rest follow them by number",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    if let Some(twice) = req.tasks.iter().find(|id| !seen.insert(*id)) {
        return Err(invalid(
            format!("{twice} is listed twice"),
            "list each task once, first to start first",
        ));
    }
    Ok(())
}

/// Orders tasks of `board` inside their priority levels: the listed tasks get the ranks
/// 1, 2, 3 and so on in the order sent, counted per level. With `clear_others`, every other
/// open task of the board loses its rank while active (`doing`, `review`, `blocked`) tasks keep
/// theirs so bounced work retains its queue slot. A rank places a task and changes nothing of
/// it, so its version and `updated_at` stay. A closed task takes no rank.
pub(crate) fn rank(
    cx: &mut Ctx<'_>,
    board: &BoardSlug,
    actor_agent: Option<&AgentId>,
    req: RankTasks,
    by_user: bool,
) -> Result<RankedTasks> {
    if let Some(agent) = actor_agent {
        if by_user {
            note_agent_seen(cx, agent)?;
        } else {
            touch_agent(cx, agent)?;
        }
    }
    let actor = actor_agent.map_or("user", AgentId::as_str);
    get_board_uncounted(cx, board)?;
    let mut next = [0u32; 3];
    let mut changes: Vec<(TaskId, Option<u32>)> = Vec::new();
    let mut tasks = Vec::with_capacity(req.tasks.len());
    let mut closed = Vec::new();
    for id in &req.tasks {
        let mut task = get_task(cx, id)?;
        if &task.board != board {
            return Err(invalid(
                format!("{id} is on board {}, not {board}", task.board),
                format!("rank it with the tasks of {}", task.board),
            ));
        }
        if task.status.is_closed() {
            closed.push(id.to_string());
            continue;
        }
        let level = &mut next[task.priority as usize];
        *level += 1;
        if task.rank != Some(*level) {
            changes.push((id.clone(), Some(*level)));
            task.rank = Some(*level);
        }
        tasks.push(task);
    }
    if !closed.is_empty() {
        return Err(invalid(
            format!("done or dropped, so not ranked: {}", closed.join(", ")),
            "send the list again without them; a closed task holds no rank",
        ));
    }
    if req.clear_others {
        let listed: HashSet<&TaskId> = req.tasks.iter().collect();
        let mut stmt = cx.db.prepare_cached(
            "SELECT id FROM tasks WHERE board = ?1 AND status = 'open' AND rank IS NOT NULL",
        )?;
        let ranked = stmt
            .query_map([board.as_str()], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        for id in ranked {
            let id: TaskId = parse_id(&id)?;
            if !listed.contains(&id) {
                changes.push((id, None));
            }
        }
    }
    for (id, rank) in &changes {
        cx.db.execute(
            "UPDATE tasks SET rank = ?2 WHERE id = ?1",
            params![id.as_str(), rank],
        )?;
        cx.emit(
            Some(board),
            actor,
            EventType::TaskUpdated,
            Some(id),
            serde_json::json!({ "fields": ["rank"], "rank": rank }),
        )?;
    }
    Ok(RankedTasks { tasks })
}

/// Whether nobody runs `board`: it is active with neither a coordinator (the server drops
/// one whose lease ran out) nor autopilot, whose dispatcher closes reviewed tasks itself.
pub(crate) fn nobody_runs(board: &Board) -> bool {
    board.status == BoardStatus::Active && board.coordinator.is_none() && !board.autopilot
}

/// How long unseen a session still marked `running` counts as having stopped without an
/// end hook (`owner_left_secs`): the sweeper marks it `ended` then
/// ([`crate::ops::agents::end_unseen`]), and an owner unseen that long has left its task
/// ([`owner_left`]) even before the sweep runs.
pub(crate) fn owner_left_ms(cx: &Ctx<'_>) -> i64 {
    cx.s.owner_left_ms()
}

/// Whether `owner` has left its task: its session ended with nothing of it left to come
/// back ([`owner_session_ended`]), or it stopped without an end hook. A running session
/// marks itself seen at each hook, so one that is still `running` and unseen for
/// [`owner_left_ms`], with no usage-limit reset ahead and no delegated thread at work,
/// has stopped. An idle session normally waits, on CI or on the user, and has not left;
/// Antigravity defines no `SessionEnd` hook, so an idle Antigravity session unseen for
/// `owner_stale_after_secs` (with no usage-limit reset ahead and no delegated thread at
/// work) has also left, matching [`crate::ops::agents::end_unseen`].
pub(crate) fn owner_left(cx: &Ctx<'_>, owner: &AgentId) -> Result<bool> {
    if owner_session_ended(cx, owner)? {
        return Ok(true);
    }
    let now = cx.now_ms();
    let stopped = cx
        .db
        .query_row(
            "SELECT ((state = 'running' AND last_seen <= ?2) \
                  OR (state = 'idle' AND runtime = 'antigravity' AND last_seen <= ?3)) \
             AND (paused_until IS NULL OR paused_until <= ?4) FROM agents WHERE id = ?1",
            params![
                owner.as_str(),
                now - owner_left_ms(cx),
                now - cx.s.stale_ms(),
                now,
            ],
            |r| r.get::<_, bool>(0),
        )
        .optional()?
        .unwrap_or(false);
    Ok(stopped && !delegate_at_work(cx, owner)?)
}

/// Whether `agent` may drop `task`, or close it in one step, for an `owner` that is not
/// stale: the task is not closed, nobody runs its board ([`nobody_runs`]), so no
/// coordinator finishes or drops a task for an owner that left ([`owner_left`]), and
/// `agent` works on one of the board's repositories, as the agents told of such a task do.
/// A take that starts work still waits until the owner is stale.
fn left_unrun(cx: &Ctx<'_>, task: &Task, owner: &AgentId, agent: &AgentId) -> Result<bool> {
    if task.status.is_closed() || has_live_managed_run(cx, task, owner)? {
        return Ok(false);
    }
    let board = get_board_uncounted(cx, &task.board)?;
    if !nobody_runs(&board) {
        return Ok(false);
    }
    let on_repo = find_agent(cx, agent)?
        .and_then(|a| a.repo)
        .is_some_and(|r| board.repos.contains(&r));
    Ok(on_repo && owner_left(cx, owner)?)
}

/// The call that drops `id` with the reason it needs.
pub(crate) fn drop_hint(id: &TaskId) -> String {
    format!(
        "task_update {id} status=dropped reason=<why>, or board update {id} --status dropped \
         --reason <why>"
    )
}

/// What an agent may do with a left owner's task on a board nobody runs ([`left_unrun`]),
/// for refusals that name another step.
fn left_owner_hint(id: &TaskId) -> String {
    format!(
        "nobody runs this board and the owner has left, so you may drop {id} with a reason \
         ({}), or close it once its work has landed ({})",
        drop_hint(id),
        done_take_hint(id)
    )
}

/// Whether a `review` task may be closed in one step (`done` with `take=true`) without
/// waiting for `owner_stale`: no live managed run is active on the task or its owner, the
/// owner is neither actively running (unless it has left) nor paused for a future reset nor
/// delegating live work, and either (a) `owner` ran a managed `worker` run on `task` that
/// has already reached a terminal state, or (b) `task` has a standing `review: pass`.
///
/// This lets an operator or interactive session close a `review` task whose PR has already
/// landed without waiting 24h for an ephemeral settled managed worker to turn stale, while
/// keeping interactive-owned unreviewed tasks and in-flight runs guarded.
fn review_takeable_after_managed_work(cx: &Ctx<'_>, task: &Task, owner: &AgentId) -> Result<bool> {
    if task.status != TaskStatus::Review {
        return Ok(false);
    }
    if has_live_managed_run(cx, task, owner)? {
        return Ok(false);
    }
    let now = cx.now_ms();
    let owner_busy: bool = cx
        .db
        .query_row(
            "SELECT (state = 'running' OR (paused_until IS NOT NULL AND paused_until > ?2)) \
             FROM agents WHERE id = ?1",
            params![owner.as_str(), now],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false);
    if (owner_busy && !owner_left(cx, owner)?) || delegate_at_work(cx, owner)? {
        return Ok(false);
    }
    let managed_worker_finished: bool = cx.db.query_row(
        "SELECT EXISTS( \
             SELECT 1 FROM runs \
             WHERE origin = 'managed' \
               AND kind = 'worker' \
               AND task_id = ?1 \
               AND agent_id = ?2 \
               AND state IN ('succeeded', 'failed', 'cancelled', 'preempted', 'orphaned') \
               AND (state != 'cancelled' OR started_at IS NOT NULL) \
         )",
        params![task.id.as_str(), owner.as_str()],
        |r| r.get(0),
    )?;
    if managed_worker_finished {
        return Ok(true);
    }
    Ok(crate::ops::runs::standing_review_pass(cx, &task.id)?.is_some())
}

/// `take` on done: the owner that `agent` takes `task` from as it closes it, or `None` when
/// `agent` needs no take (its own task, nobody's, or one it stands in for), which leaves
/// the caller to [`require_owner`]. A left owner's task on a board nobody runs
/// ([`left_unrun`]) is closed this way from `doing`, `review` or `blocked`; a stale owner's
/// or one eligible under [`review_takeable_after_managed_work`] only from `review`, whose
/// work is finished. The take never moves the task to `doing`, so the doing limit does not
/// apply. A task still in progress whose owner is only stale is taken with [`take`], which
/// keeps the limit.
fn done_take(
    cx: &Ctx<'_>,
    task: &Task,
    agent: &AgentId,
) -> Result<Option<(AgentId, Option<OwnerStandInState>)>> {
    let id = &task.id;
    let Some(owner) = task.owner.as_ref().filter(|o| *o != agent) else {
        return Ok(None);
    };
    // A stand-in closes the task as its owner may, whether or not the owner is stale too.
    if acts_for_owner(cx, task, agent)?.is_some() {
        return Ok(None);
    }
    if left_unrun(cx, task, owner, agent)? || review_takeable_after_managed_work(cx, task, owner)? {
        return Ok(Some((owner.clone(), None)));
    }
    if !task.owner_stale
        && task.status == TaskStatus::Review
        && let Some(state) = interactive_recovery_state(cx, task, owner, agent)?
    {
        return Ok(Some((owner.clone(), Some(state))));
    }
    if !task.owner_stale {
        if task.status != TaskStatus::Review
            && interactive_recovery_state(cx, task, owner, agent)?.is_some()
        {
            return Err(bad_transition(
                format!(
                    "{id} is {}; take on done closes an idle or ended owner's task only in review",
                    status_str(task.status)
                ),
                format!(
                    "take it first ({}), then finish its work and mark it done",
                    take_hint(id)
                ),
            ));
        }
        let hours = cx.s.owner_stale_after_secs / 3600;
        let ask = format!("ask the owner in a note (task_note {id}); {STAND_IN_RULE}");
        let live_managed = has_live_managed_run(cx, task, owner)?;
        let reason_desc = if live_managed {
            "a managed run is still active on it".to_owned()
        } else {
            owner_session_desc(cx, owner)?
        };
        return Err(refused(
            format!(
                "take refused: {} owns {id} ({reason_desc}); owners count as stale after {hours}h unseen",
                owner_desc(cx, owner)?,
            ),
            if live_managed {
                format!("wait for the active managed run on {id} to finish, then try again")
            } else if nobody_runs(&get_board_uncounted(cx, &task.board)?) {
                format!(
                    "{ask}; nobody runs this board, so an agent on one of its repositories \
                     may drop it with a reason, or close it with take, once the owner's \
                     session has ended, or has stayed running for {} unseen",
                    ago(TimeDelta::milliseconds(owner_left_ms(cx)))
                )
            } else {
                ask
            },
        ));
    }
    if task.status != TaskStatus::Review {
        return Err(bad_transition(
            format!(
                "{id} is {}; take on done closes a stale owner's task only in review",
                status_str(task.status)
            ),
            format!(
                "take it first ({}), then finish its work and mark it done",
                take_hint(id)
            ),
        ));
    }
    Ok(Some((owner.clone(), None)))
}

/// Checks that an unowned non-closed `task` can be claimed by `agent` as part of `done`:
/// the same guards as [`claim`] / [`resume`], minus the `doing` limit since `done` leaves
/// `doing` at once. Unclaimable states are refused with `400 invalid_transition`.
fn check_claimable_for_done(cx: &Ctx<'_>, task: &Task, agent: &AgentId) -> Result<()> {
    let id = &task.id;
    if !matches!(
        task.status,
        TaskStatus::Open | TaskStatus::Review | TaskStatus::Blocked
    ) {
        return Err(bad_transition(
            format!(
                "{id} is {}; only open, review or blocked unowned tasks can be claimed and done",
                status_str(task.status)
            ),
            format!("re-read {id} (task_show {id})"),
        ));
    }
    if matches!(task.status, TaskStatus::Review | TaskStatus::Blocked) {
        if let Some(reason) = &task.blocked_reason
            && reason_set_by(cx, id)?.as_deref() != Some(agent.as_str())
        {
            return Err(bad_transition(
                format!("{id} is blocked for \"{reason}\", so claiming does not resume it"),
                format!(
                    "once \"{reason}\" no longer holds, clear the reason with task_update {id} \
                     status=open, then mark it done (task_done {id})"
                ),
            ));
        }
        if let Some(ask) = open_ask(cx, id)? {
            return Err(bad_transition(
                format!("{id} waits on ask #{ask}, so it cannot be done yet"),
                format!(
                    "wait for the user's answer to ask #{ask}, or {}; then mark it done",
                    withdraw_hint(ask)
                ),
            ));
        }
    }
    if is_unaccepted_proposal(task) {
        return Err(unaccepted_proposal(id));
    }
    if task.status != TaskStatus::Blocked {
        check_blockers_done(cx, task, agent)?;
    }
    check_not_before(cx, task)?;
    check_wait_for_device(task)?;
    Ok(())
}

pub(crate) fn done(cx: &mut Ctx<'_>, id: &TaskId, req: DoneTask) -> Result<Task> {
    touch_agent(cx, &req.agent)?;
    let task = get_task(cx, id)?;
    if req.version != task.version {
        return Err(version_conflict(&task, req.version));
    }
    if task.status.is_closed() {
        return Err(bad_transition(
            format!(
                "{id} is {}; only doing, review or blocked tasks can be done",
                status_str(task.status)
            ),
            format!(
                "it is closed already; reopen it (task_update {id} status=open) if it needs more work"
            ),
        ));
    }
    if is_unaccepted_proposal(&task) {
        return Err(unaccepted_proposal(id));
    }
    let taken_from = if req.take {
        done_take(cx, &task, &req.agent)?
    } else {
        None
    };
    let claimed = if taken_from.is_none() && task.owner.is_none() {
        check_claimable_for_done(cx, &task, &req.agent)?;
        true
    } else {
        false
    };
    if taken_from.is_none() && !claimed {
        require_owner(cx, &task, &req.agent, "complete")?;
    } else if taken_from.is_some()
        && !req.evidence.iter().any(|e| match e.kind {
            EvidenceKind::Pr => true,
            EvidenceKind::Check => e.exit_code == Some(0),
            _ => false,
        })
    {
        // The closer did not do the work, so it shows that the work landed.
        return Err(Error::api(
            ErrorCode::EvidenceRequired,
            format!("closing {id} for its owner needs a pr or a passed check as evidence"),
            "send the merged pull request, or a check you ran that exited with 0",
        ));
    }
    // The owner closes its blocked task directly: the wait often ends off the board, and
    // resuming it first would hit the doing limit. Done clears `blocked_reason`.
    if !claimed
        && !matches!(
            task.status,
            TaskStatus::Doing | TaskStatus::Review | TaskStatus::Blocked
        )
    {
        return Err(bad_transition(
            format!(
                "{id} is {}; only doing, review or blocked tasks can be done",
                status_str(task.status)
            ),
            format!("claim it first with task_claim {id}"),
        ));
    }
    // What a blocked task still names as its wait is settled before it closes, so no ask
    // stays open for the user and no waiting task becomes ready early.
    if task.status == TaskStatus::Blocked {
        if let Some(ask) = open_ask(cx, id)? {
            return Err(bad_transition(
                format!("{id} waits on ask #{ask}, so it cannot be done yet"),
                format!(
                    "wait for the user's answer to ask #{ask}, or {}; then mark it done",
                    withdraw_hint(ask)
                ),
            ));
        }
        let waiting = open_blockers(cx, id)?;
        if !waiting.is_empty() {
            let list: Vec<String> = waiting.iter().map(|(b, s)| format!("{b} ({s})")).collect();
            return Err(bad_transition(
                format!(
                    "{id} waits on {}, so it cannot be done yet",
                    list.join(", ")
                ),
                format!(
                    "help finish them, or remove the ones it no longer waits on (task_update {id} \
                     with blockers), then mark it done"
                ),
            ));
        }
    }
    let now = cx.now_ms();
    for item in &req.evidence {
        cx.db.execute(
            "INSERT INTO evidence (task, kind, value, exit_code, agent, at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                id.as_str(),
                enum_str(&item.kind),
                item.value,
                item.exit_code,
                req.agent.as_str(),
                now
            ],
        )?;
    }
    if let Some((from, recovery_state)) = &taken_from {
        join_board(cx, &task.board, &req.agent)?;
        let payload = if let Some(state) = recovery_state {
            let owner_state = match state {
                OwnerStandInState::Ended => "ended",
                OwnerStandInState::Idle => "idle",
            };
            serde_json::json!({
                "from": from,
                "status": task.status,
                "interactive_recovery": true,
                "owner_state": owner_state,
            })
        } else {
            serde_json::json!({ "from": from, "status": task.status })
        };
        cx.emit(
            Some(&task.board),
            req.agent.as_str(),
            EventType::TaskTaken,
            Some(id),
            payload,
        )?;
    } else if claimed {
        join_board(cx, &task.board, &req.agent)?;
        cx.emit(
            Some(&task.board),
            req.agent.as_str(),
            EventType::TaskClaimed,
            Some(id),
            serde_json::json!({ "previous_owner": null }),
        )?;
    }
    let new_owner = if taken_from.is_some() || claimed {
        Some(&req.agent)
    } else {
        task.owner.as_ref()
    };
    let claim_doing_since = claimed.then_some(now);
    cx.db.execute(
        "UPDATE tasks SET status = 'done', done_at = ?2, blocked_reason = NULL, summary = ?3, \
         rank = NULL, cooled_at = NULL, ready_at = NULL, expedited = 0, \
         wait_for_device = NULL, wait_resume_status = NULL, owner = ?4, \
         doing_since = COALESCE(doing_since, ?5), \
         version = version + 1, updated_at = ?2 WHERE id = ?1",
        params![
            id.as_str(),
            now,
            req.summary,
            new_owner.map(AgentId::as_str),
            claim_doing_since,
        ],
    )?;
    // Refresh `ready_at` on open non-cooled dependents whose last blocker just completed.
    cx.db.execute(
        "UPDATE tasks SET ready_at = CASE \
             WHEN not_before IS NOT NULL AND not_before > ?2 THEN not_before \
             ELSE ?2 \
         END \
         WHERE id IN (SELECT task FROM task_blockers WHERE blocker = ?1) \
           AND status = 'open' AND cooled_at IS NULL AND wait_for_device IS NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM task_blockers b JOIN tasks bt ON bt.id = b.blocker \
               WHERE b.task = tasks.id AND bt.status != 'done' \
           ) \
           AND NOT (auto = 0 AND is_proposal = 1 \
                    AND NOT EXISTS (SELECT 1 FROM feedback f WHERE f.task = tasks.id))",
        params![id.as_str(), now],
    )?;
    crate::ops::leases::release_for_task(cx, id, &task.board, req.agent.as_str())?;
    crate::ops::asks::withdraw_for_closed_task(cx, id, req.agent.as_str(), TaskStatus::Done)?;
    let doing_since: Option<i64> = cx.db.query_row(
        "SELECT doing_since FROM tasks WHERE id = ?1",
        [id.as_str()],
        |r| r.get(0),
    )?;
    let mut done_payload = serde_json::json!({
        "evidence": req.evidence,
        "doing_ms": doing_since.map(|d| now - d),
    });
    if task.expedited {
        done_payload["expedited_cleared"] = serde_json::json!(true);
    }
    cx.emit(
        Some(&task.board),
        req.agent.as_str(),
        EventType::TaskDone,
        Some(id),
        done_payload,
    )?;
    crate::ops::runs::sync_agent_doing_task(cx, &req.agent)?;
    if let Some(ref prev_owner) = task.owner
        && *prev_owner != req.agent
    {
        crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
    }
    if task.status == TaskStatus::Review {
        crate::ops::runs::cancel_waiting_merge_runs_for_task(
            cx,
            id,
            req.agent.as_str(),
            &format!("task {id} was marked done"),
        )?;
    }
    get_task(cx, id)
}

pub(crate) fn add_note(cx: &mut Ctx<'_>, id: &TaskId, req: AddNote) -> Result<Note> {
    touch_agent(cx, &req.agent)?;
    let task = get_task(cx, id)?;
    insert_note(cx, &task.board, id, &req.agent, req.kind, req.text)
}

/// Stores a note on the task and records its `note_added` event: the one path for notes
/// an agent adds and for the reason a drop keeps.
fn insert_note(
    cx: &mut Ctx<'_>,
    board: &BoardSlug,
    id: &TaskId,
    agent: &AgentId,
    kind: NoteKind,
    text: String,
) -> Result<Note> {
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            id.as_str(),
            agent.as_str(),
            enum_str(&kind),
            text,
            cx.now_ms()
        ],
    )?;
    let note_id = cx.db.last_insert_rowid();
    cx.emit(
        Some(board),
        agent.as_str(),
        EventType::NoteAdded,
        Some(id),
        serde_json::json!({ "note": note_id, "kind": kind }),
    )?;
    Ok(Note {
        id: note_id,
        task: id.clone(),
        agent: agent.clone(),
        kind,
        text,
        at: cx.now,
    })
}

/// Parses a task id from a path segment.
pub(crate) fn parse_task_id(raw: &str) -> Result<TaskId> {
    raw.parse().map_err(|e: board_proto::InvalidId| {
        not_found(
            e.to_string(),
            "task ids look like <board>-<number>, such as factory-12",
        )
    })
}

/// Device-RPC protocol feature token advertised by online daemons that poll `/rpc/poll`.
const DEVICE_RPC_FEATURE: &str = "device-rpc-v1";

/// Read-only context gathered before calling `task.surface` over device RPC.
pub(crate) struct PreparedSurface {
    pub candidates: Vec<DeviceName>,
    pub rpc_params: serde_json::Value,
    pub focused_ask_id: Option<i64>,
    pub repo: Option<String>,
    pub expected_owner: Option<AgentId>,
}

/// Parsed device-RPC result from `task.surface` ready to be committed atomically on the server.
pub(crate) struct SurfaceLaunchOutcome {
    pub device: DeviceName,
    pub host_kind: String,
    pub native_id_key: String,
    pub session_id: String,
    pub agent_id: AgentId,
    pub runtime: Option<board_proto::Runtime>,
    pub deep_link: Option<String>,
    pub project: Option<String>,
    pub worktree: Option<String>,
    pub worktree_id: Option<String>,
    pub branch: Option<String>,
    pub transcript_path: Option<String>,
    pub title: Option<String>,
    pub repo: Option<String>,
    pub ask_id: Option<i64>,
    pub expected_owner: Option<AgentId>,
}

fn is_actively_surfaced_owner(
    id: &TaskId,
    task: &Task,
    owner: &board_proto::Agent,
    ask_id: Option<i64>,
) -> bool {
    if owner.state == AgentState::Ended {
        return false;
    }
    let same_task = owner
        .native_ids
        .get("surfaced_task")
        .is_some_and(|t| t == id.as_str());
    if !same_task {
        return false;
    }
    if task.status == TaskStatus::Doing {
        return true;
    }
    ask_id.is_some_and(|aid| {
        owner
            .native_ids
            .get("surfaced_ask")
            .is_some_and(|recorded| recorded == &aid.to_string())
    })
}

fn is_live_interactive_owner(cx: &Ctx<'_>, owner: &board_proto::Agent) -> Result<bool> {
    if owner.state == AgentState::Ended {
        return Ok(false);
    }
    if !owner.id.source().tracks_interactive_run()
        || owner.id.source() == board_proto::AgentSource::Acp
    {
        return Ok(false);
    }
    Ok(!is_managed_agent(cx, &owner.id)?)
}

fn active_surface_conflict(
    id: &TaskId,
    owner: &board_proto::Agent,
    ask_id: Option<i64>,
    taken_during_rpc: bool,
) -> Error {
    let host_kind = owner
        .native_ids
        .get("host_kind")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let link = owner
        .native_ids
        .get("session_link")
        .or_else(|| owner.native_ids.get("t3_link"))
        .or_else(|| owner.native_ids.get("cockpit_link"))
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let kind_label = host_kind.map_or_else(String::new, |k| format!(" ({k})"));
    let msg = if taken_during_rpc {
        format!(
            "{id} ownership transitioned during surfacing to interactive session {}{kind_label} on {}",
            owner.id, owner.device
        )
    } else {
        let ask_label = ask_id.map_or_else(String::new, |aid| format!(" for ask #{aid}"));
        format!(
            "{id} is already actively surfaced{ask_label} in interactive session {}{kind_label} on {}",
            owner.id, owner.device
        )
    };
    let next = match link {
        Some(url) => format!(
            "open the existing session for {id} ({} on {}, {url}), or release {id} (`board release {id}`) before surfacing again",
            owner.id, owner.device
        ),
        None => format!(
            "open the existing session for {id} ({} on {}), or release {id} (`board release {id}`) before surfacing again",
            owner.id, owner.device
        ),
    };
    conflict(msg, next)
}

fn clip_surface_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Enforces cross-device boundaries when `POST /v1/tasks/{id}/surface` is called with a
/// non-user device token (`own_device`):
/// - Refuses surfacing when any active managed run for `id` belongs to another device
///   (`run.device != own_device`), preserving per-device run ownership.
/// - Refuses taking over a `doing` task owned by a live (non-ended) agent on another device
///   (`owner.device != own_device`) unless an open ask is waiting on user intervention.
fn check_non_user_surface_scope(
    cx: &Ctx<'_>,
    id: &TaskId,
    task: &Task,
    owner_agent: Option<&board_proto::Agent>,
    has_open_ask: bool,
    own_device: &DeviceName,
) -> Result<()> {
    let foreign_run: Option<(String, String)> = cx
        .db
        .prepare_cached(
            "SELECT id, device FROM runs \
             WHERE origin = 'managed' \
               AND task_id = ?1 \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
               AND device != ?2 \
             ORDER BY created_at, id \
             LIMIT 1",
        )?
        .query_row(params![id.as_str(), own_device.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    if let Some((run_id, run_device)) = foreign_run {
        return Err(forbidden(
            format!(
                "cannot surface {id} with device {own_device}'s token while active managed run {run_id} belongs to device {run_device}"
            ),
            "authenticate with a --user token or the web UI to surface a task with an active managed run on another device",
        ));
    }
    if task.status == TaskStatus::Doing
        && !has_open_ask
        && let Some(owner) = owner_agent
        && owner.device != *own_device
        && owner.state != AgentState::Ended
    {
        return Err(forbidden(
            format!(
                "cannot take over doing task {id} owned by {} on device {} with device {own_device}'s token",
                owner.id, owner.device
            ),
            "authenticate with a --user token or the web UI to take over a live task on another device",
        ));
    }
    Ok(())
}

/// Validates a `POST /v1/tasks/{id}/surface` request and gathers bounded task, ask, handoff,
/// run, note, and target-device context for the `task.surface` device RPC.
pub(crate) fn prepare_surface(
    cx: &Ctx<'_>,
    id: &TaskId,
    explicit_device: Option<&DeviceName>,
    ask_id: Option<i64>,
    non_user_device: Option<&DeviceName>,
) -> Result<PreparedSurface> {
    let detail = crate::store::task_detail(cx, id)?;
    let task = &detail.task;
    if task.status.is_closed() {
        return Err(bad_transition(
            format!("{id} is {}", status_str(task.status)),
            format!("reopen it first (board update {id} --status open) before surfacing"),
        ));
    }
    if is_unaccepted_proposal(task) {
        return Err(unaccepted_proposal(id));
    }
    let board = get_board_uncounted(cx, &task.board)?;

    if let Some(aid) = ask_id {
        let ask = crate::store::get_ask(cx, aid)?;
        if ask.task.as_ref() != Some(id) {
            return Err(invalid(
                format!("ask #{aid} is not attached to task {id}"),
                format!("omit ask_id or pass an open ask attached to {id}"),
            ));
        }
        if ask.status != board_proto::AskStatus::Open {
            return Err(bad_transition(
                format!("ask #{aid} is already {}", enum_str(&ask.status)),
                format!("omit ask_id to surface {id} without focusing a closed ask"),
            ));
        }
    }

    let mut open_asks: Vec<&board_proto::Ask> = detail
        .asks
        .iter()
        .filter(|a| a.status == board_proto::AskStatus::Open)
        .collect();
    if let Some(aid) = ask_id {
        open_asks.sort_by_key(|a| (a.id != aid, a.id));
    }
    let focused_ask_id = ask_id.or_else(|| open_asks.first().map(|a| a.id));

    let owner_agent = match task.owner.as_ref() {
        Some(owner) => find_agent(cx, owner)?,
        None => None,
    };
    if let Some(ref owner) = owner_agent
        && is_actively_surfaced_owner(id, task, owner, focused_ask_id)
    {
        return Err(active_surface_conflict(id, owner, focused_ask_id, false));
    }
    if let Some(own_device) = non_user_device {
        check_non_user_surface_scope(
            cx,
            id,
            task,
            owner_agent.as_ref(),
            !open_asks.is_empty(),
            own_device,
        )?;
    }

    let mut handoff = None;
    if let Some(owner) = task.owner.as_ref() {
        handoff = crate::store::find_handoff(cx, owner)?;
    }
    if handoff.is_none()
        && let Some(first_ask) = open_asks.first()
    {
        handoff = crate::store::find_handoff(cx, &first_ask.agent)?;
    }

    let task_runs = crate::ops::runs::list(
        cx,
        board_proto::RunFilter {
            task: Some(id.clone()),
            limit: Some(10),
            ..Default::default()
        },
    )?;
    let latest_run = task_runs
        .iter()
        .find(|r| r.kind == board_proto::RunKind::Worker && r.state.is_active())
        .or_else(|| {
            task_runs
                .iter()
                .find(|r| r.kind == board_proto::RunKind::Worker)
        })
        .or_else(|| task_runs.first());

    let lease_repos = if task.repo.is_none() && board.repos.len() > 1 {
        crate::ops::dispatch::load_single_task_lease_repos(cx, &task.id)?
    } else {
        Vec::new()
    };
    let repo = crate::ops::dispatch::effective_task_repo(task, &board, &lease_repos);

    let preferred_device = latest_run
        .map(|r| r.device.clone())
        .or_else(|| owner_agent.as_ref().map(|a| a.device.clone()));

    let candidates = if let Some(dev) = explicit_device {
        crate::ops::devices::get_active_entry(cx, dev)?;
        vec![dev.clone()]
    } else {
        let entries = crate::ops::devices::list_entries(cx)?;
        let mut eligible: Vec<board_proto::DeviceEntry> = entries
            .into_iter()
            .filter(|d| {
                d.status == board_proto::DeviceStatus::Online
                    && d.status_source == board_proto::DeviceStatusSource::Heartbeat
                    && d.protocol_features.iter().any(|f| f == DEVICE_RPC_FEATURE)
            })
            .collect();
        if eligible.is_empty() {
            return Err(refused(
                format!(
                    "no online device advertising {DEVICE_RPC_FEATURE} is available to surface {id}"
                ),
                "start `board watch` on a device with an interactive host and retry, or pass --device <alias>",
            ));
        }
        let repo_targets: Vec<String> = repo
            .iter()
            .cloned()
            .chain(board.repos.iter().cloned())
            .collect();
        let has_repo = |d: &board_proto::DeviceEntry| -> bool {
            !repo_targets.is_empty()
                && d.repos
                    .iter()
                    .any(|r| repo_targets.iter().any(|t| t.eq_ignore_ascii_case(r)))
        };
        eligible.sort_by(|a, b| {
            a.drain
                .cmp(&b.drain)
                .then_with(|| has_repo(b).cmp(&has_repo(a)))
                .then_with(|| {
                    (preferred_device.as_ref() == Some(&b.name))
                        .cmp(&(preferred_device.as_ref() == Some(&a.name)))
                })
                .then_with(|| b.preference.cmp(&a.preference))
                .then_with(|| b.free_units.unwrap_or(0).cmp(&a.free_units.unwrap_or(0)))
                .then_with(|| a.name.cmp(&b.name))
        });
        eligible.into_iter().map(|d| d.name).collect()
    };

    let open_asks_json: Vec<serde_json::Value> = open_asks
        .iter()
        .take(5)
        .map(|a| {
            serde_json::json!({
                "id": a.id,
                "kind": enum_str(&a.kind),
                "agent": a.agent,
                "question": clip_surface_text(&a.question, 1_500),
                "options": a.options,
                "created_at": a.created_at,
            })
        })
        .collect();

    let recent_notes_json: Vec<serde_json::Value> = detail
        .notes
        .iter()
        .rev()
        .take(6)
        .map(|n| {
            serde_json::json!({
                "id": n.id,
                "kind": enum_str(&n.kind),
                "agent": n.agent,
                "text": clip_surface_text(&n.text, 600),
                "at": n.at,
            })
        })
        .collect();

    let handoff_json = handoff.map(|h| {
        serde_json::json!({
            "agent": h.agent,
            "now": clip_surface_text(&h.now, 1_000),
            "next": clip_surface_text(&h.next, 800),
            "blockers": clip_surface_text(&h.blockers, 800),
            "updated_at": h.updated_at,
        })
    });

    let latest_run_json = latest_run.map(|r| {
        serde_json::json!({
            "id": r.id,
            "runner": r.runner,
            "device": r.device,
            "state": r.state,
            "worktree_branch": r.worktree_branch,
            "cwd": r.cwd,
            "transcript_uri": r.transcript_uri,
        })
    });

    let rpc_params = serde_json::json!({
        "task_id": task.id,
        "board": task.board,
        "title": clip_surface_text(&task.title, 300),
        "status": status_str(task.status),
        "priority": priority_str(task.priority),
        "body": clip_surface_text(&task.body, 3_000),
        "acceptance": clip_surface_text(&task.acceptance, 1_200),
        "blocked_reason": task.blocked_reason.as_deref().map(|r| clip_surface_text(r, 600)),
        "repo": repo,
        "board_repos": board.repos,
        "owner": task.owner,
        "previous_branch": latest_run
            .and_then(|r| r.worktree_branch.as_deref())
            .or_else(|| owner_agent.as_ref().and_then(|a| a.branch.as_deref())),
        "previous_cwd": latest_run
            .and_then(|r| r.cwd.as_deref())
            .or_else(|| owner_agent.as_ref().and_then(|a| a.cwd.as_deref())),
        "ask_id": focused_ask_id,
        "open_asks": open_asks_json,
        "handoff": handoff_json,
        "latest_run": latest_run_json,
        "recent_notes": recent_notes_json,
    });

    Ok(PreparedSurface {
        candidates,
        rpc_params,
        focused_ask_id,
        repo,
        expected_owner: task.owner.clone(),
    })
}

fn runtime_for_surface_host(host_kind: &str) -> board_proto::Runtime {
    match host_kind.trim().to_ascii_lowercase().as_str() {
        "t3" => board_proto::Runtime::Claude,
        "orca" => board_proto::Runtime::Antigravity,
        "herdr" | "herder" => board_proto::Runtime::Herder,
        "pi" => board_proto::Runtime::Pi,
        "opencode" => board_proto::Runtime::Opencode,
        _ => board_proto::Runtime::Acp,
    }
}

/// Atomically registers the newly launched interactive session, cancels any active managed
/// runs for `id`, transfers task ownership into `doing` (holding autopilot dispatch), and
/// writes a durable Trail Rule note recording the handoff.
pub(crate) fn commit_surface(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    actor: &str,
    non_user_device: Option<&DeviceName>,
    launch: SurfaceLaunchOutcome,
) -> Result<board_proto::SurfaceTaskResponse> {
    let task = get_task(cx, id)?;
    if task.status.is_closed() {
        return Err(bad_transition(
            format!("{id} is {}", status_str(task.status)),
            format!("reopen it first (board update {id} --status open) before surfacing"),
        ));
    }
    if is_unaccepted_proposal(&task) {
        return Err(unaccepted_proposal(id));
    }
    let previous_owner = task.owner.clone();
    let owner_agent = match previous_owner.as_ref() {
        Some(current_owner) if current_owner != &launch.agent_id => find_agent(cx, current_owner)?,
        _ => None,
    };
    if let Some(ref owner_agent) = owner_agent {
        if is_actively_surfaced_owner(id, &task, owner_agent, launch.ask_id) {
            return Err(active_surface_conflict(
                id,
                owner_agent,
                launch.ask_id,
                false,
            ));
        }
        if previous_owner != launch.expected_owner && is_live_interactive_owner(cx, owner_agent)? {
            return Err(active_surface_conflict(id, owner_agent, None, true));
        }
    }
    if let Some(own_device) = non_user_device {
        let has_open_ask: bool = cx
            .db
            .prepare_cached("SELECT 1 FROM asks WHERE task = ?1 AND status = 'open' LIMIT 1")?
            .query_row([id.as_str()], |_| Ok(true))
            .optional()?
            .unwrap_or(false);
        check_non_user_surface_scope(
            cx,
            id,
            &task,
            owner_agent.as_ref(),
            has_open_ask,
            own_device,
        )?;
    }

    let mut native_ids = std::collections::BTreeMap::new();
    let native_key = launch.native_id_key.trim();
    if !native_key.is_empty() && native_key.len() <= 64 {
        native_ids.insert(native_key.to_owned(), launch.session_id.clone());
    }
    native_ids.insert("surfaced_task".to_owned(), id.to_string());
    if let Some(aid) = launch.ask_id {
        native_ids.insert("surfaced_ask".to_owned(), aid.to_string());
    }
    if !launch.host_kind.trim().is_empty() {
        native_ids.insert("host_kind".to_owned(), launch.host_kind.trim().to_owned());
    }
    if let Some(link) = launch
        .deep_link
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= board_proto::NATIVE_ID_CHARS_MAX)
    {
        if link.starts_with(board_proto::T3_LINK_PREFIX)
            && link.len() > board_proto::T3_LINK_PREFIX.len()
            && !link.chars().any(char::is_whitespace)
        {
            if launch.host_kind == "t3" {
                native_ids.insert("t3_link".to_owned(), link.to_owned());
            }
            native_ids.insert("session_link".to_owned(), link.to_owned());
        } else if !link.chars().any(|c| c.is_control()) {
            native_ids.insert("cockpit_link".to_owned(), link.to_owned());
        }
    }

    let runtime = launch
        .runtime
        .filter(|rt| *rt != board_proto::Runtime::Unknown)
        .unwrap_or_else(|| runtime_for_surface_host(&launch.host_kind));
    let reg_req = board_proto::RegisterAgent {
        id: launch.agent_id.clone(),
        runtime,
        device: launch.device.clone(),
        role: board_proto::AgentRole::Worker,
        title: launch
            .title
            .as_deref()
            .map(|t| clip_surface_text(t, board_proto::AGENT_TITLE_CHARS_MAX))
            .filter(|t| !t.trim().is_empty()),
        repo: launch.repo.clone(),
        branch: launch
            .branch
            .as_deref()
            .map(|b| clip_surface_text(b, 200))
            .filter(|b| !b.trim().is_empty()),
        cwd: launch
            .worktree
            .as_deref()
            .map(|w| clip_surface_text(w, 1000))
            .filter(|w| !w.trim().is_empty()),
        native_ids,
        forked_from: previous_owner
            .as_ref()
            .filter(|prev| *prev != &launch.agent_id)
            .cloned(),
        parent_agent: None,
        wakeable: Some(true),
    };
    let reg = crate::ops::agents::validate_register(reg_req)?;
    crate::ops::agents::register(cx, reg, true)?;

    let cancel_reason = format!(
        "task {id} surfaced into {} session {} on {} by {actor}",
        launch.host_kind, launch.session_id, launch.device
    );
    let cancelled_runs =
        crate::ops::runs::cancel_active_managed_runs_for_task(cx, id, actor, &cancel_reason)?;

    let now = cx.now_ms();
    cx.db.execute(
        "UPDATE tasks SET owner = ?2, status = 'doing', blocked_reason = NULL, \
         wait_for_device = NULL, wait_resume_status = NULL, \
         cooled_at = NULL, ready_at = NULL, doing_since = ?3, version = version + 1, \
         updated_at = ?3 WHERE id = ?1",
        params![id.as_str(), launch.agent_id.as_str(), now],
    )?;
    if let Some(ref prev) = previous_owner
        && prev != &launch.agent_id
    {
        crate::ops::leases::release_for_task_owner(
            cx,
            id,
            &task.board,
            prev,
            launch.agent_id.as_str(),
        )?;
    }
    join_board(cx, &task.board, &launch.agent_id)?;
    crate::ops::runs::sync_agent_doing_task(cx, &launch.agent_id)?;
    if let Some(ref prev) = previous_owner
        && prev != &launch.agent_id
    {
        crate::ops::runs::sync_agent_doing_task(cx, prev)?;
    }

    let mut taken_payload = serde_json::json!({
        "from": previous_owner,
        "status": TaskStatus::Doing,
        "surfaced": true,
        "actor": actor,
        "device": launch.device,
        "host_kind": launch.host_kind,
        "session_id": launch.session_id,
        "cancelled_managed_runs": cancelled_runs,
    });
    if let Some(ref link) = launch.deep_link {
        taken_payload["deep_link"] = serde_json::json!(link);
    }
    if let Some(aid) = launch.ask_id {
        taken_payload["ask_id"] = serde_json::json!(aid);
    }
    if let Some(ref branch) = launch.branch {
        taken_payload["branch"] = serde_json::json!(branch);
    }
    if let Some(ref wt) = launch.worktree {
        taken_payload["worktree"] = serde_json::json!(wt);
    }
    if let Some(ref wt_id) = launch.worktree_id {
        taken_payload["worktree_id"] = serde_json::json!(wt_id);
    }
    if let Some(ref transcript) = launch.transcript_path {
        taken_payload["transcript_path"] = serde_json::json!(transcript);
    }
    cx.emit(
        Some(&task.board),
        launch.agent_id.as_str(),
        EventType::TaskTaken,
        Some(id),
        taken_payload,
    )?;

    // Durable Trail Rule note recording timestamp, cause, acting caller, previous owner,
    // session id/link, workspace branch/worktree, ask id, and transcript path.
    let mut note_parts = vec![format!(
        "Surfaced {id} at {} into {} session {} (agent {}) on {} by {actor} (autopilot held while owned interactively; previous status: {}, previous owner: {}, cancelled managed runs: {cancelled_runs}).",
        cx.now.to_rfc3339(),
        launch.host_kind,
        launch.session_id,
        launch.agent_id,
        launch.device,
        status_str(task.status),
        previous_owner.as_ref().map_or("none", AgentId::as_str),
    )];
    if let Some(ref link) = launch.deep_link {
        note_parts.push(format!("link: {link}"));
    }
    if let Some(ref branch) = launch.branch {
        note_parts.push(format!("branch: {branch}"));
    }
    if let Some(ref wt) = launch.worktree {
        note_parts.push(format!("worktree: {wt}"));
    }
    if let Some(ref wt_id) = launch.worktree_id {
        note_parts.push(format!("worktree_id: {wt_id}"));
    }
    if let Some(aid) = launch.ask_id {
        note_parts.push(format!("ask: #{aid}"));
    }
    if let Some(ref transcript) = launch.transcript_path {
        note_parts.push(format!("transcript: {transcript}"));
    }
    let note = insert_note(
        cx,
        &task.board,
        id,
        &launch.agent_id,
        NoteKind::Note,
        note_parts.join("\n"),
    )?;

    let updated_task = get_task(cx, id)?;
    Ok(board_proto::SurfaceTaskResponse {
        task: updated_task,
        device: launch.device,
        host_kind: launch.host_kind,
        session_id: launch.session_id,
        agent_id: launch.agent_id,
        deep_link: launch.deep_link,
        project: launch.project,
        worktree: launch.worktree,
        worktree_id: launch.worktree_id,
        branch: launch.branch,
        transcript_path: launch.transcript_path,
        ask_id: launch.ask_id,
        note_id: Some(note.id),
        previous_owner,
    })
}

/// Terminal outcome applied to a task previously parked as `blocked` on a detached
/// `request_secret` prompt. Never carries plaintext secret bytes.
#[derive(Debug, Clone)]
pub(crate) enum SecretTaskResolution {
    Saved {
        file: Option<String>,
        expires_at: Option<Timestamp>,
        answered_locally: bool,
    },
    Declined,
    TimedOut,
    Cancelled,
}

const SECRET_BLOCKED_REASON_PREFIX: &str = "waiting on secret request ";

/// Canonical `blocked_reason` recorded when a managed task is parked on a pending secret prompt.
/// Always begins with `waiting on secret request <request_id>` so resolution checks can verify
/// the task is still parked on this exact secret request before unblocking it.
pub(crate) fn secret_blocked_reason(request_id: &str, label: &str) -> String {
    format!("{SECRET_BLOCKED_REASON_PREFIX}{request_id} (\"{label}\")")
}

/// Parses a `blocked_reason` written by [`secret_blocked_reason`] (or a bare
/// `waiting on secret request <request_id>`) into `(request_id, optional_label)`.
///
/// Returns `None` for any other `blocked_reason` (including reconciled/timed-out reasons and
/// free-form prose such as `"waiting on secret request from Alice"`).
fn parse_secret_blocked_reason(reason: &str) -> Option<(&str, Option<&str>)> {
    let rest = reason.strip_prefix(SECRET_BLOCKED_REASON_PREFIX)?;
    let (raw_id, tail) = match rest.split_once(char::is_whitespace) {
        Some((id, tail)) => (id, tail.trim()),
        None => (rest, ""),
    };
    board_proto::validate_secret_request_id(raw_id).ok()?;
    if tail.is_empty() {
        return Some((raw_id, None));
    }
    let label = tail
        .strip_prefix("(\"")
        .and_then(|s| s.strip_suffix("\")"))?;
    let label = (!label.is_empty()).then_some(label);
    Some((raw_id, label))
}

/// Resolves `(task_id, should_park_on_detach)` for a `POST /v1/secrets` call:
/// - `should_park_on_detach` is `true` when the caller requested it (`BOARD_MANAGED=1`) OR
///   when `agent` owns a live managed ACP run (`origin = 'managed' AND runner = 'acp'`).
/// - `task_id` prefers an existing explicit task id (when owned by `agent` or matching its
///   active managed run), else the live managed ACP run's `task_id`, else `agent`'s `doing` task.
pub(crate) fn resolve_secret_task_context(
    cx: &Ctx<'_>,
    agent: Option<&AgentId>,
    explicit_task: Option<&TaskId>,
    requested_park: bool,
) -> Result<(Option<TaskId>, bool)> {
    let live_acp_run: Option<Option<TaskId>> = if let Some(agent_id) = agent {
        cx.db
            .prepare_cached(
                "SELECT task_id FROM runs \
                 WHERE agent_id = ?1 \
                   AND origin = 'managed' \
                   AND runner = 'acp' \
                   AND state IN ('leased', 'starting', 'running', 'waiting_external') \
                 ORDER BY updated_at DESC, id DESC \
                 LIMIT 1",
            )?
            .query_row([agent_id.as_str()], |r| {
                r.get::<_, Option<String>>(0)?
                    .map(|s| parse_id(&s))
                    .transpose()
            })
            .optional()?
    } else {
        None
    };

    let should_park = requested_park || live_acp_run.is_some();
    let live_acp_task = live_acp_run.flatten();

    if let Some(tid) = explicit_task
        && let Ok(task) = get_task(cx, tid)
    {
        let owned_or_run =
            agent.is_none() || task.owner.as_ref() == agent || live_acp_task.as_ref() == Some(tid);
        if owned_or_run {
            return Ok((Some(task.id), should_park));
        }
    }

    if let Some(tid) = live_acp_task {
        return Ok((Some(tid), should_park));
    }

    let doing_task: Option<TaskId> = if let Some(agent_id) = agent {
        cx.db
            .prepare_cached(
                "SELECT id FROM tasks \
                 WHERE owner = ?1 AND status = 'doing' \
                 ORDER BY doing_since DESC, id ASC \
                 LIMIT 1",
            )?
            .query_row([agent_id.as_str()], |r| parse_id(&r.get::<_, String>(0)?))
            .optional()?
    } else {
        None
    };

    Ok((doing_task, should_park))
}

/// Parks an agent's `doing` task as `blocked` when `request_secret` detaches in a managed ACP
/// worker, preventing hourly housekeeping release and re-dispatch loops.
///
/// Idempotent if the task is already `blocked` waiting on `request_id`. Returns `Ok(Some(id))`
/// when parked (or already parked on `request_id`), or `Ok(None)` when no eligible `doing` task
/// exists. Writes Trail Rule `task_updated` event + durable non-secret `Note`.
pub(crate) fn park_task_for_secret(
    cx: &mut Ctx<'_>,
    task_id: Option<&TaskId>,
    agent: Option<&AgentId>,
    device: &DeviceName,
    request_id: &str,
    label: &str,
    web_url: Option<&str>,
) -> Result<Option<TaskId>> {
    let target_id = match task_id {
        Some(tid) => tid.clone(),
        None => {
            let Some(agent_id) = agent else {
                return Ok(None);
            };
            let Some(found) = cx
                .db
                .prepare_cached(
                    "SELECT id FROM tasks \
                     WHERE owner = ?1 AND status = 'doing' \
                     ORDER BY doing_since DESC, id ASC \
                     LIMIT 1",
                )?
                .query_row([agent_id.as_str()], |r| parse_id(&r.get::<_, String>(0)?))
                .optional()?
            else {
                return Ok(None);
            };
            found
        }
    };

    let task = match get_task(cx, &target_id) {
        Ok(t) => t,
        Err(err) if err.code() == Some(ErrorCode::NotFound) => return Ok(None),
        Err(err) => return Err(err),
    };

    if task.status == TaskStatus::Blocked
        && task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains(request_id))
    {
        return Ok(Some(task.id));
    }

    if task.status != TaskStatus::Doing {
        return Ok(None);
    }
    if let Some(expected) = agent
        && task.owner.as_ref() != Some(expected)
    {
        return Ok(None);
    }

    let now = cx.now_ms();
    let reason = secret_blocked_reason(request_id, label);
    let updated = cx.db.execute(
        "UPDATE tasks \
         SET status = 'blocked', \
             blocked_reason = ?2, \
             ready_at = NULL, \
             version = version + 1, \
             updated_at = ?3 \
         WHERE id = ?1 AND status = 'doing' AND version = ?4",
        params![task.id.as_str(), reason, now, task.version],
    )?;
    if updated == 0 {
        return Ok(None);
    }

    let actor = agent
        .map(AgentId::as_str)
        .or_else(|| task.owner.as_ref().map(AgentId::as_str))
        .unwrap_or("server");
    crate::ops::leases::release_for_task(cx, &task.id, &task.board, actor)?;
    if let Some(ref owner) = task.owner {
        crate::ops::runs::sync_agent_doing_task(cx, owner)?;
    }

    let mut payload = serde_json::json!({
        "fields": ["status", "blocked_reason"],
        "from": TaskStatus::Doing,
        "to": TaskStatus::Blocked,
        "blocked_reason": reason,
        "secret_request_id": request_id,
        "device": device,
        "reason": "secret_request_detached",
        "cause": "request_secret detached in managed worker",
        "auto": task.auto,
    });
    if let Some(url) = web_url {
        payload["web_url"] = serde_json::json!(url);
    }
    cx.emit(
        Some(&task.board),
        actor,
        EventType::TaskUpdated,
        Some(&task.id),
        payload,
    )?;

    let note_agent = agent
        .cloned()
        .or_else(|| task.owner.clone())
        .or_else(|| format!("dispatch:{device}").parse::<AgentId>().ok());
    if let Some(note_agent) = note_agent {
        let url_suffix = web_url.map(|u| format!(" ({u})")).unwrap_or_default();
        let text = format!(
            "note: parked blocked waiting on detached secret request {request_id} \
             (\"{label}\") on device {device}{url_suffix}; will unblock automatically when answered."
        );
        insert_note(cx, &task.board, &task.id, &note_agent, NoteKind::Note, text)?;
    }

    Ok(Some(task.id))
}

/// Applies the terminal outcome of a secret prompt to a task that was parked `blocked` on it:
/// - `Saved`: writes a non-secret note (file path + expiry, never plaintext) and unblocks the
///   task back to `open` (clearing `owner`, `doing_since`, `blocked_reason`, releasing leases)
///   unless an open `ask_user` or undone blocker still holds it, in which case it keeps
///   `status = blocked`, replaces the stale secret `blocked_reason` (noting the open ask, or
///   clearing it to `None` when undone blockers alone hold the task), and emits a Trail Rule
///   `task_updated` event.
/// - `Declined` / `TimedOut` / `Cancelled`: keeps the task `blocked` (preventing re-dispatch
///   loops), updates `blocked_reason`, and writes a durable Trail Rule note + event.
pub(crate) fn resolve_parked_secret_task(
    cx: &mut Ctx<'_>,
    task_id: &TaskId,
    request_id: &str,
    label: &str,
    device: &DeviceName,
    agent: Option<&AgentId>,
    resolution: SecretTaskResolution,
) -> Result<bool> {
    let task = match get_task(cx, task_id) {
        Ok(t) => t,
        Err(err) if err.code() == Some(ErrorCode::NotFound) => return Ok(false),
        Err(err) => return Err(err),
    };

    if task.status != TaskStatus::Blocked
        || !task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains(request_id))
    {
        return Ok(false);
    }

    let now = cx.now_ms();
    let note_agent = agent
        .cloned()
        .or_else(|| task.owner.clone())
        .or_else(|| format!("dispatch:{device}").parse::<AgentId>().ok());

    match resolution {
        SecretTaskResolution::Saved {
            file,
            expires_at,
            answered_locally,
        } => {
            let open_ask_id = open_ask(cx, task_id)?;
            let undone = undone_blockers(cx, &task.blockers)?;
            let can_unblock = open_ask_id.is_none() && undone.is_empty();

            let exp_display = expires_at
                .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| "unknown".to_owned());
            let unblock_suffix = if can_unblock {
                " Task unblocked to open for dispatch."
            } else {
                " Task remains blocked due to an open ask or undone blocker."
            };
            let note_text = if let Some(ref path) = file {
                format!(
                    "note: secret request {request_id} (\"{label}\") was answered on device \
                     {device}; saved to 0600 file `{path}` (expires {exp_display}). Pipe this \
                     file directly into commands and never read or print its contents into \
                     chat.{unblock_suffix}"
                )
            } else if answered_locally {
                format!(
                    "note: secret request {request_id} (\"{label}\") was answered locally on \
                     device {device} (expires {exp_display}).{unblock_suffix}"
                )
            } else {
                format!(
                    "note: secret request {request_id} (\"{label}\") was answered on device \
                     {device} (expires {exp_display}).{unblock_suffix}"
                )
            };

            if !can_unblock {
                let new_reason = open_ask_id.map(|ask_id| format!("waiting on ask #{ask_id}"));
                let cause = match (open_ask_id, undone.is_empty()) {
                    (Some(ask_id), true) => format!(
                        "secret request answered; task remains blocked on open ask #{ask_id}"
                    ),
                    (Some(ask_id), false) => format!(
                        "secret request answered; task remains blocked on open ask #{ask_id} and \
                         undone blockers: {}",
                        undone.join(", ")
                    ),
                    (None, false) => format!(
                        "secret request answered; task remains blocked on undone blockers: {}",
                        undone.join(", ")
                    ),
                    (None, true) => {
                        unreachable!("!can_unblock requires an open ask or undone blocker")
                    }
                };

                let updated = cx.db.execute(
                    "UPDATE tasks \
                     SET blocked_reason = ?2, \
                         version = version + 1, \
                         updated_at = ?3 \
                     WHERE id = ?1 AND status = 'blocked' AND version = ?4",
                    params![task_id.as_str(), new_reason, now, task.version],
                )?;
                if updated == 0 {
                    return Ok(false);
                }

                if let Some(ref na) = note_agent {
                    insert_note(cx, &task.board, task_id, na, NoteKind::Note, note_text)?;
                }

                let mut payload = serde_json::json!({
                    "fields": ["blocked_reason"],
                    "blocked_reason": new_reason,
                    "previous_blocked_reason": task.blocked_reason,
                    "secret_request_id": request_id,
                    "device": device,
                    "reason": "secret_answered_still_blocked",
                    "cause": cause,
                    "auto": task.auto,
                });
                if let Some(ask_id) = open_ask_id {
                    payload["open_ask"] = serde_json::json!(ask_id);
                }
                if !undone.is_empty() {
                    payload["undone_blockers"] = serde_json::json!(undone);
                }
                cx.emit(
                    Some(&task.board),
                    "server",
                    EventType::TaskUpdated,
                    Some(task_id),
                    payload,
                )?;
                return Ok(true);
            }

            let is_proposal = is_unaccepted_proposal(&task);
            let ready_at_ms =
                if task.cooled_at.is_none() && !is_proposal && task.wait_for_device.is_none() {
                    Some(
                        task.not_before
                            .filter(|&nb| nb > cx.now)
                            .map(|t| t.timestamp_millis())
                            .unwrap_or(now),
                    )
                } else {
                    None
                };

            let updated = cx.db.execute(
                "UPDATE tasks \
                 SET status = 'open', \
                     owner = NULL, \
                     doing_since = NULL, \
                     blocked_reason = NULL, \
                     ready_at = ?2, \
                     version = version + 1, \
                     updated_at = ?3 \
                 WHERE id = ?1 AND status = 'blocked' AND version = ?4",
                params![task_id.as_str(), ready_at_ms, now, task.version],
            )?;
            if updated == 0 {
                return Ok(false);
            }

            if let Some(ref na) = note_agent {
                insert_note(cx, &task.board, task_id, na, NoteKind::Note, note_text)?;
            }

            crate::ops::leases::release_for_task(cx, task_id, &task.board, "server")?;
            if let Some(ref prev_owner) = task.owner {
                crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
            }

            let mut fields = vec!["status", "blocked_reason"];
            if task.owner.is_some() {
                fields.push("owner");
            }
            let payload = serde_json::json!({
                "fields": fields,
                "from": TaskStatus::Blocked,
                "to": TaskStatus::Open,
                "owner": null,
                "previous_owner": task.owner,
                "blocked_reason": null,
                "previous_blocked_reason": task.blocked_reason,
                "secret_request_id": request_id,
                "device": device,
                "reason": "secret_answered",
                "cause": "secret request answered; task unblocked for dispatch",
                "auto": task.auto,
            });
            cx.emit(
                Some(&task.board),
                "server",
                EventType::TaskUpdated,
                Some(task_id),
                payload,
            )?;
            Ok(true)
        }
        SecretTaskResolution::Declined
        | SecretTaskResolution::TimedOut
        | SecretTaskResolution::Cancelled => {
            let (new_reason, event_reason, cause, note_kind, note_text) = match resolution {
                SecretTaskResolution::Declined => (
                    format!("secret request {request_id} (\"{label}\") declined by user"),
                    "secret_declined",
                    "secret request was declined by the user; task remains blocked",
                    NoteKind::Decision,
                    format!(
                        "decision: secret request {request_id} (\"{label}\") was declined by the \
                         user; task remains blocked until reopened or dropped."
                    ),
                ),
                SecretTaskResolution::TimedOut => (
                    format!("secret request {request_id} (\"{label}\") timed out before answer"),
                    "secret_timed_out",
                    "secret request timed out before answer; task remains blocked to avoid re-dispatch loops",
                    NoteKind::Note,
                    format!(
                        "note: secret request {request_id} (\"{label}\") timed out before it was \
                         answered; task remains blocked to prevent re-dispatch loops. Reopen when \
                         ready to retry."
                    ),
                ),
                SecretTaskResolution::Cancelled => (
                    format!("secret request {request_id} (\"{label}\") cancelled"),
                    "secret_cancelled",
                    "secret request was cancelled; task remains blocked",
                    NoteKind::Note,
                    format!(
                        "note: secret request {request_id} (\"{label}\") was cancelled; task \
                         remains blocked until reopened or dropped."
                    ),
                ),
                SecretTaskResolution::Saved { .. } => unreachable!(),
            };

            if task.blocked_reason.as_deref() == Some(new_reason.as_str()) {
                return Ok(false);
            }

            let updated = cx.db.execute(
                "UPDATE tasks \
                 SET blocked_reason = ?2, \
                     version = version + 1, \
                     updated_at = ?3 \
                 WHERE id = ?1 AND status = 'blocked' AND version = ?4",
                params![task_id.as_str(), new_reason, now, task.version],
            )?;
            if updated == 0 {
                return Ok(false);
            }

            if let Some(ref na) = note_agent {
                insert_note(cx, &task.board, task_id, na, note_kind, note_text)?;
            }

            cx.emit(
                Some(&task.board),
                "server",
                EventType::TaskUpdated,
                Some(task_id),
                serde_json::json!({
                    "fields": ["blocked_reason"],
                    "blocked_reason": new_reason,
                    "previous_blocked_reason": task.blocked_reason,
                    "secret_request_id": request_id,
                    "device": device,
                    "reason": event_reason,
                    "cause": cause,
                    "auto": task.auto,
                }),
            )?;
            Ok(true)
        }
    }
}

/// Reconciles `blocked` tasks still pointing at an in-memory secret request (`waiting on secret
/// request <id>...`) whose `<id>` is no longer tracked by [`crate::secret_broker::SecretBroker`]
/// (for example after a `board-server` restart cleared the strictly in-memory broker).
///
/// Keeps `status = 'blocked'` (matching `TimedOut`/`Cancelled` semantics so server restarts never
/// trigger blind re-dispatch loops), rewrites `blocked_reason` to explain the restart eviction
/// and how to reopen, and writes a Trail Rule `Note` and `task_updated` event. Idempotent on
/// repeat sweeps because reconciled tasks no longer begin with `waiting on secret request `.
pub(crate) fn reconcile_orphaned_secret_tasks(
    cx: &mut Ctx<'_>,
    is_tracked: impl Fn(&str) -> bool,
) -> Result<usize> {
    struct Candidate {
        id: TaskId,
        board: BoardSlug,
        blocked_reason: String,
        version: i64,
        auto: bool,
    }

    let candidates: Vec<Candidate> = {
        let mut stmt = cx.db.prepare_cached(
            "SELECT id, board, blocked_reason, version, auto \
             FROM tasks \
             WHERE status = 'blocked' \
               AND blocked_reason GLOB 'waiting on secret request *' \
             ORDER BY id ASC",
        )?;
        stmt.query_map([], |r| {
            let id_raw: String = r.get(0)?;
            let board_raw: String = r.get(1)?;
            let blocked_reason: String = r.get(2)?;
            let version: i64 = r.get(3)?;
            let auto: bool = r.get::<_, i64>(4)? != 0;
            Ok((id_raw, board_raw, blocked_reason, version, auto))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .map(|(id_raw, board_raw, blocked_reason, version, auto)| {
            Ok(Candidate {
                id: parse_id(&id_raw)?,
                board: parse_id(&board_raw)?,
                blocked_reason,
                version,
                auto,
            })
        })
        .collect::<Result<Vec<_>>>()?
    };

    if candidates.is_empty() {
        return Ok(0);
    }

    let now = cx.now_ms();
    let note_agent: AgentId = "dispatch:server"
        .parse()
        .expect("dispatch:server is a valid AgentId");
    let mut reconciled = 0;

    for row in candidates {
        let Some((request_id, label)) = parse_secret_blocked_reason(&row.blocked_reason) else {
            continue;
        };
        if is_tracked(request_id) {
            continue;
        }
        let label_suffix = label.map(|l| format!(" (\"{l}\")")).unwrap_or_default();
        let new_reason = format!(
            "secret request {request_id}{label_suffix} was lost on board-server restart; \
             reopen task (`board update {} --status open`) to re-request",
            row.id
        );
        let updated = cx.db.execute(
            "UPDATE tasks \
             SET blocked_reason = ?2, \
                 version = version + 1, \
                 updated_at = ?3 \
             WHERE id = ?1 AND status = 'blocked' AND version = ?4",
            params![row.id.as_str(), new_reason, now, row.version],
        )?;
        if updated == 0 {
            continue;
        }

        let note_text = format!(
            "note: secret request {request_id}{label_suffix} was lost when board-server \
             restarted (ephemeral in-memory SecretBroker cleared); task remains blocked to \
             prevent re-dispatch loops. Reopen (`board update {} --status open`) when ready to \
             re-request.",
            row.id
        );
        insert_note(
            cx,
            &row.board,
            &row.id,
            &note_agent,
            NoteKind::Note,
            note_text,
        )?;
        cx.emit(
            Some(&row.board),
            "server",
            EventType::TaskUpdated,
            Some(&row.id),
            serde_json::json!({
                "fields": ["blocked_reason"],
                "blocked_reason": new_reason,
                "previous_blocked_reason": row.blocked_reason,
                "secret_request_id": request_id,
                "reason": "secret_lost_on_restart",
                "cause": "in-memory secret prompt missing after board-server restart; task remains blocked to avoid re-dispatch loops",
                "auto": row.auto,
            }),
        )?;
        reconciled += 1;
    }

    Ok(reconciled)
}

#[cfg(test)]
mod tests {
    use super::{parse_secret_blocked_reason, runtime_for_surface_host, secret_blocked_reason};
    use board_proto::Runtime;

    #[test]
    fn runtime_for_surface_host_maps_orca_to_antigravity() {
        assert_eq!(runtime_for_surface_host("orca"), Runtime::Antigravity);
        assert_eq!(runtime_for_surface_host(" Orca "), Runtime::Antigravity);
        assert_eq!(runtime_for_surface_host("t3"), Runtime::Claude);
        assert_eq!(runtime_for_surface_host("herder"), Runtime::Herder);
        assert_eq!(runtime_for_surface_host("herdr"), Runtime::Herder);
        assert_eq!(runtime_for_surface_host("pi"), Runtime::Pi);
        assert_eq!(runtime_for_surface_host("opencode"), Runtime::Opencode);
        assert_eq!(runtime_for_surface_host("unknown"), Runtime::Acp);
    }

    #[test]
    fn parse_secret_blocked_reason_extracts_canonical_and_bare_ids_and_rejects_non_matches() {
        let canonical = secret_blocked_reason("sec-0123abcd", "Prod API token (v2)");
        assert_eq!(
            parse_secret_blocked_reason(&canonical),
            Some(("sec-0123abcd", Some("Prod API token (v2)")))
        );
        assert_eq!(
            parse_secret_blocked_reason("waiting on secret request sec-bare_1.2"),
            Some(("sec-bare_1.2", None))
        );
        assert_eq!(
            parse_secret_blocked_reason("waiting on secret request sec-empty (\"\")"),
            Some(("sec-empty", None))
        );
        assert_eq!(
            parse_secret_blocked_reason("waiting on secret request from Alice"),
            None
        );
        assert_eq!(
            parse_secret_blocked_reason("waiting on secret request ../bad (\"x\")"),
            None
        );
        assert_eq!(
            parse_secret_blocked_reason(
                "secret request sec-0123abcd (\"Prod\") was lost on board-server restart; reopen"
            ),
            None
        );
        assert_eq!(
            parse_secret_blocked_reason(
                "secret request sec-0123abcd (\"Prod\") timed out before answer"
            ),
            None
        );
    }
}
