//! Best-effort deterministic context pre-packing for daemon-dispatched workers and judges
//! (`RunKind::Worker`, `RunKind::Triage`, `RunKind::Verdict`, `RunKind::Review`, and
//! `RunKind::Goal`).
//!
//! Prefetches task details, PR metadata + bounded git diffs, board goals, compact
//! duplicate-detection indices, and matching `setups.toml` entries in Rust before launching
//! the session so workers and judges can act on Turn 1 without burning extra turns on
//! redundant `task_show`, `board_status`, or unfiltered `task_list` calls.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use futures_util::future::join_all;
use tokio::io::AsyncReadExt as _;

use board_proto::{
    Board, BoardSlug, FeedbackActivity, FeedbackSource, Note, NoteKind, Priority, ResolutionKind,
    TASKS_LIMIT_MAX, Task, TaskDetail, TaskId, TaskOrigin, TaskSize, TaskStatus, Timestamp,
};
use chrono::TimeDelta;

use crate::client::{Client, TaskQuery};
use crate::gh::{Checks, MergeState, PrState, PullRequest, ReviewDecision};

const MAX_TRIAGE_CANDIDATES: usize = 25;
const MAX_VERDICT_INDEX: usize = 30;
const MAX_GOAL_DONE_ITEMS: usize = 12;
const GOAL_DONE_WINDOW_DAYS: i64 = 30;
const MAX_GOAL_DROPPED_ITEMS: usize = 8;
const MAX_GOAL_OPEN_ITEMS: usize = 15;
const MAX_CURATE_FRONTIER: usize = 15;
const MAX_CURATE_PROPOSALS: usize = 15;
const MAX_CURATE_BACKLOG: usize = 20;
const MAX_CURATE_STALE_P2: usize = 10;
const CURATE_STALE_P2_DAYS: i64 = 21;
const MAX_CURATE_COMMITS: usize = 30;
const CURATE_GOAL_BUDGET: usize = 1_500;
const CURATE_FRONTIER_BUDGET: usize = 3_000;
const CURATE_PROPOSALS_BUDGET: usize = 6_000;
const CURATE_BACKLOG_BUDGET: usize = 3_500;
const CURATE_STALE_P2_BUDGET: usize = 2_000;
const CURATE_GIT_LOG_BUDGET: usize = 3_000;
const MAX_PLAIN_NOTES_BATCH: usize = 4;
const MAX_PLAIN_NOTES_REVIEW: usize = 6;
const MAX_PLAIN_NOTE_CHARS: usize = 450;
/// Read-side cap for `decision` and `finding` notes in prepack. Intentionally decoupled from
/// the server's 16,000-char write ceiling so prepack stays within `SOFT_TOTAL_BUDGET`; any
/// clipped note emits an explicit `board show <id> --detailed` pointer.
const MAX_KEY_NOTE_CHARS: usize = 1_500;

/// Soft character budget for the pre-packed body before `brief::append_prepacked_context`'s
/// hard `PREPACKED_CONTEXT_CHARS_MAX` (10,000) outer fence, reserving space for trailing
/// sections (candidates, `setups.toml`, board index, children) so tail truncation never
/// silently drops them.
const SOFT_TOTAL_BUDGET: usize = 9_400;
const TRIAGE_CANDIDATES_BUDGET: usize = 2_200;
const TRIAGE_SETUPS_BUDGET: usize = 1_500;
const VERDICT_INDEX_BUDGET: usize = 2_500;
const VERDICT_GOAL_BUDGET: usize = 1_000;
const BOARD_REPOS_LINE_BUDGET: usize = 240;
const TASK_REQUIRES_LINE_BUDGET: usize = 240;
const GOAL_TEXT_BUDGET: usize = 1_800;
const GOAL_LAST_DONE_BUDGET: usize = 1_500;
const GOAL_DONE_BUDGET: usize = 2_400;
const GOAL_DROPPED_BUDGET: usize = 1_200;
const GOAL_OPEN_BUDGET: usize = 1_800;
const REVIEW_CHILDREN_BUDGET: usize = 1_200;
const REVIEW_ACCEPTANCE_BUDGET: usize = 1_200;
const REVIEW_BODY_BUDGET: usize = 2_200;
const WORKER_CHILDREN_BUDGET: usize = 1_000;
const WORKER_ACCEPTANCE_BUDGET: usize = 1_400;
const WORKER_BODY_BUDGET: usize = 2_600;
const WORKER_PRIOR_WORK_BUDGET: usize = 1_800;
const WORKER_PRIOR_DIFF_STAT_BUDGET: usize = 1_000;
const WORKER_PRIOR_LOG_BUDGET: usize = 450;
const REVIEW_DIFF_STAT_BUDGET: usize = 2_000;
/// Upper bound on pre-packed unified diff bytes for `RunKind::Review` (`24 KiB`).
pub(crate) const REVIEW_DIFF_MAX_BYTES: usize = 24 * 1024;
/// Upper bound on `git diff --name-only` bytes read for adaptive review classification (`64 KiB`).
const REVIEW_DIFF_FILES_MAX_BYTES: usize = 64 * 1024;
const GIT_DIFF_TIMEOUT: Duration = Duration::from_secs(10);

/// Best-effort pre-packed context for a `RunKind::Triage` judge run.
pub(crate) async fn build_triage_context(
    client: &Client,
    board: &BoardSlug,
    tasks: &[TaskId],
    project: &Path,
) -> String {
    let setups_path = project.join("setups.toml");
    let (detail_results, setups_res) = tokio::join!(
        join_all(
            tasks
                .iter()
                .map(|tid| async move { (tid, client.task(tid).await) })
        ),
        tokio::fs::read_to_string(setups_path),
    );
    let mut details = Vec::with_capacity(tasks.len());
    for (tid, res) in detail_results {
        match res {
            Ok(detail) => details.push(detail),
            Err(err) => tracing::debug!("triage prepack: fetching {tid} failed: {err:#}"),
        }
    }

    let abouts: BTreeSet<String> = details
        .iter()
        .filter_map(|d| d.task.feedback.as_ref().map(|f| f.about.clone()))
        .collect();

    let candidates = if !abouts.is_empty() {
        fetch_triage_candidates(client, board).await
    } else {
        Vec::new()
    };

    let setups_text = setups_res.ok();
    format_triage_context(&details, &candidates, setups_text.as_deref())
}

/// Best-effort pre-packed context for a `RunKind::Verdict` judge run (including `board.goal`
/// and multi-repo `board.repos`).
pub(crate) async fn build_verdict_context(
    client: &Client,
    board: &BoardSlug,
    board_goal: &str,
    board_repos: &[String],
    tasks: &[TaskId],
) -> String {
    let open_query = TaskQuery {
        board: Some(board.clone()),
        closed: Some(false),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let (detail_results, board_tasks_res) = tokio::join!(
        join_all(
            tasks
                .iter()
                .map(|tid| async move { (tid, client.task(tid).await) })
        ),
        client.tasks(&open_query),
    );
    let mut details = Vec::with_capacity(tasks.len());
    for (tid, res) in detail_results {
        match res {
            Ok(detail) => details.push(detail),
            Err(err) => tracing::debug!("verdict prepack: fetching {tid} failed: {err:#}"),
        }
    }

    let board_tasks = match board_tasks_res {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!("verdict prepack: listing open tasks on {board} failed: {err:#}");
            Vec::new()
        }
    };

    format_verdict_context(board_goal, board_repos, &details, &board_tasks)
}

/// Best-effort pre-packed context for a `RunKind::Goal` judge run: includes `board.goal`,
/// current counts, the exact triggering `last_done_id` detail (when known), recently closed
/// tasks, and open/blocked tasks.
pub(crate) async fn build_goal_context(
    client: &Client,
    board: &Board,
    last_done_id: Option<&TaskId>,
    now: Timestamp,
) -> String {
    // `GET /v1/tasks` returns tasks in priority + number ascending order, not newest-first,
    // so window `done` tasks to the last 30 days first (keeping boards with >1,000 done tasks
    // from hitting `TASKS_LIMIT_MAX` with only the oldest completions), falling back to an
    // unfiltered `status=done` query only when fewer than `MAX_GOAL_DONE_ITEMS + 1` return.
    let done_since = now - TimeDelta::days(GOAL_DONE_WINDOW_DAYS);
    let dropped_since = now - TimeDelta::days(14);
    let done_query = TaskQuery {
        board: Some(board.slug.clone()),
        status: Some(TaskStatus::Done),
        since: Some(done_since.to_rfc3339()),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let dropped_query = TaskQuery {
        board: Some(board.slug.clone()),
        status: Some(TaskStatus::Dropped),
        since: Some(dropped_since.to_rfc3339()),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let open_query = TaskQuery {
        board: Some(board.slug.clone()),
        closed: Some(false),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let last_done_fut = async {
        match last_done_id {
            Some(tid) => match client.task(tid).await {
                Ok(detail) => Some(detail),
                Err(err) => {
                    tracing::debug!(
                        "goal prepack: fetching last done task {tid} on {} failed: {err:#}",
                        board.slug
                    );
                    None
                }
            },
            None => None,
        }
    };
    let (last_done, done_res, dropped_res, open_res) = tokio::join!(
        last_done_fut,
        client.tasks(&done_query),
        client.tasks(&dropped_query),
        client.tasks(&open_query)
    );
    let recent_done = match done_res {
        Ok(mut list) => {
            if list.len() < MAX_GOAL_DONE_ITEMS + 1 {
                let fallback_done_query = TaskQuery {
                    board: Some(board.slug.clone()),
                    status: Some(TaskStatus::Done),
                    limit: Some(TASKS_LIMIT_MAX),
                    ..TaskQuery::default()
                };
                match client.tasks(&fallback_done_query).await {
                    Ok(all_done) => {
                        let mut seen: BTreeSet<TaskId> =
                            list.iter().map(|t| t.id.clone()).collect();
                        list.extend(all_done.into_iter().filter(|t| seen.insert(t.id.clone())));
                    }
                    Err(err) => {
                        tracing::debug!(
                            "goal prepack: fallback listing done tasks on {} failed: {err:#}",
                            board.slug
                        );
                    }
                }
            }
            list
        }
        Err(err) => {
            tracing::debug!(
                "goal prepack: listing done tasks on {} failed: {err:#}",
                board.slug
            );
            Vec::new()
        }
    };
    let recent_dropped = match dropped_res {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!(
                "goal prepack: listing dropped tasks on {} failed: {err:#}",
                board.slug
            );
            Vec::new()
        }
    };
    let open_tasks = match open_res {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!(
                "goal prepack: listing open tasks on {} failed: {err:#}",
                board.slug
            );
            Vec::new()
        }
    };
    format_goal_context_with_dropped(
        board,
        last_done.as_ref(),
        &recent_done,
        &recent_dropped,
        Some(dropped_since),
        &open_tasks,
    )
}

/// Pure formatter for `RunKind::Goal` pre-packed context (unit-testable without network I/O).
#[cfg(test)]
pub(crate) fn format_goal_context(
    board: &Board,
    last_done: Option<&TaskDetail>,
    recent_done: &[Task],
    open_tasks: &[Task],
) -> String {
    format_goal_context_with_dropped(board, last_done, recent_done, &[], None, open_tasks)
}

/// Pure formatter for `RunKind::Goal` pre-packed context including recently dropped tasks
/// (14d) so periodic goal reviews can audit drops and rescue mistakenly dropped defects.
pub(crate) fn format_goal_context_with_dropped(
    board: &Board,
    last_done: Option<&TaskDetail>,
    recent_done: &[Task],
    recent_dropped: &[Task],
    dropped_since: Option<Timestamp>,
    open_tasks: &[Task],
) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "### Board {} ({})",
        board.slug,
        one_line(&board.title, 120)
    );
    if let Some(repos_line) = format_board_repos_line(&board.repos) {
        let _ = writeln!(out, "{repos_line}");
    }
    let c = &board.counts;
    let _ = writeln!(
        out,
        "counts: open {} · doing {} · blocked {} · review {} · done {} · ready {} (auto {})",
        c.open,
        c.doing,
        c.blocked,
        c.review,
        c.done,
        c.ready,
        c.ready_auto.unwrap_or(0)
    );
    if !board.goal.trim().is_empty() {
        let (goal, cut) = truncate_chars_flag(board.goal.trim(), GOAL_TEXT_BUDGET);
        let _ = writeln!(out, "\n### Board goal\n{goal}");
        if cut {
            let _ = writeln!(
                out,
                "(goal truncated; run `board status --board {}` if needed)",
                board.slug
            );
        }
    }

    if let Some(detail) = last_done {
        let task = &detail.task;
        let mut section = String::new();
        let repo_part = task_repo_tag(task.repo.as_deref());
        let _ = writeln!(
            section,
            "\n### Last finished task ({})\n- {} [{} {}]{} {}",
            task.id,
            task.id,
            status_str(task.status),
            priority_str(task.priority),
            repo_part,
            one_line(&task.title, 140),
        );
        if let Some(summary) = task
            .summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let _ = writeln!(section, "Summary: {}", one_line(summary, 300));
        }
        let notes_budget = GOAL_LAST_DONE_BUDGET.saturating_sub(section.chars().count());
        write_goal_last_done_notes(
            &mut section,
            &task.id,
            &detail.notes,
            &detail.handles,
            notes_budget,
        );
        out.push_str(&section);
    }

    let done_maybe_cut = recent_done.len() >= TASKS_LIMIT_MAX as usize;
    let last_done_id = last_done.map(|d| &d.task.id);
    let mut done_sorted: Vec<&Task> = recent_done
        .iter()
        .filter(|t| last_done_id.is_none_or(|id| &t.id != id))
        .collect();
    done_sorted.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.id.number().cmp(&a.id.number()))
    });
    done_sorted.truncate(MAX_GOAL_DONE_ITEMS);
    if !done_sorted.is_empty() {
        let mut section =
            format!("\n### Recently finished tasks (up to {MAX_GOAL_DONE_ITEMS}, newest first)\n");
        for task in done_sorted {
            let summary = task
                .summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!(" — {}", one_line(s, 160)))
                .unwrap_or_default();
            let repo_part = task_repo_tag(task.repo.as_deref());
            let line = format!(
                "- {} [{}]{} {}{summary}\n",
                task.id,
                priority_str(task.priority),
                repo_part,
                one_line(&task.title, 120),
            );
            if section.chars().count() + line.chars().count() > GOAL_DONE_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        if done_maybe_cut {
            let _ = writeln!(
                section,
                "(done list reached the {TASKS_LIMIT_MAX}-task page limit; run `board ls --board {} --status done --since <date>` if newer finished tasks may be omitted)",
                board.slug
            );
        }
        out.push_str(&section);
    }

    let dropped_maybe_cut = recent_dropped.len() >= TASKS_LIMIT_MAX as usize;
    let mut dropped_sorted: Vec<&Task> = recent_dropped
        .iter()
        .filter(|t| {
            t.status == TaskStatus::Dropped
                && dropped_since.is_none_or(|cutoff| t.updated_at >= cutoff)
        })
        .collect();
    dropped_sorted.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.id.number().cmp(&a.id.number()))
    });
    dropped_sorted.truncate(MAX_GOAL_DROPPED_ITEMS);
    if !dropped_sorted.is_empty() || dropped_maybe_cut {
        let mut section = format!(
            "\n### Recently dropped tasks (14d, up to {MAX_GOAL_DROPPED_ITEMS} — audit for mistaken drops)\n"
        );
        for task in dropped_sorted {
            let origin = match task.origin {
                Some(TaskOrigin::User) => " [user]",
                Some(TaskOrigin::Feedback) => " [fb]",
                _ => "",
            };
            let repo_part = task_repo_tag(task.repo.as_deref());
            let line = format!(
                "- {} [{}{origin}]{} {} (dropped {})\n",
                task.id,
                priority_str(task.priority),
                repo_part,
                one_line(&task.title, 120),
                task.updated_at.format("%Y-%m-%d"),
            );
            if section.chars().count() + line.chars().count() > GOAL_DROPPED_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        if dropped_maybe_cut {
            let _ = writeln!(
                section,
                "(dropped list reached the {TASKS_LIMIT_MAX}-task page limit; run `board ls --board {} --status dropped --since <date>` if newer drops may be omitted)",
                board.slug
            );
        }
        out.push_str(&section);
    }

    let mut open_sorted: Vec<&Task> = open_tasks
        .iter()
        .filter(|t| !matches!(t.status, TaskStatus::Done | TaskStatus::Dropped))
        .collect();
    open_sorted.sort_by(|a, b| {
        goal_status_rank(a.status)
            .cmp(&goal_status_rank(b.status))
            .then_with(|| a.priority.cmp(&b.priority))
            .then_with(|| a.id.cmp(&b.id))
    });
    open_sorted.truncate(MAX_GOAL_OPEN_ITEMS);
    if !open_sorted.is_empty() {
        let mut section = format!("\n### Open/active tasks (up to {MAX_GOAL_OPEN_ITEMS})\n");
        for task in open_sorted {
            let tag = if task.proposal { " proposal" } else { "" };
            let reason = if task.status == TaskStatus::Blocked {
                task.blocked_reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| format!(" — {}", one_line(s, 100)))
                    .unwrap_or_default()
            } else {
                String::new()
            };
            let wait_part = task
                .wait_for_device
                .as_ref()
                .map(|dev| format!(" (waits for device {dev})"))
                .unwrap_or_default();
            let repo_part = task_repo_tag(task.repo.as_deref());
            let line = format!(
                "- {} [{} {}{tag}]{} {}{wait_part}{reason}\n",
                task.id,
                status_str(task.status),
                priority_str(task.priority),
                repo_part,
                one_line(&task.title, 120),
            );
            if section.chars().count() + line.chars().count() > GOAL_OPEN_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        out.push_str(&section);
    }

    out.trim().to_owned()
}

/// Best-effort deterministic pre-packed context for a `RunKind::Curate` judge (~4–5k tokens):
/// 1. Board goal + 14d inflow/outflow ratio (`created_14d` vs `closed_14d`),
/// 2. Current ranked Top-15 Frontier (`id | prio | rank | size | reports | title`),
/// 3. Up to 15 pending `Proposals` (sorted by priority + `report_count`),
/// 4. Up to 20 top unranked ready Backlog candidates (sorted by priority + WSJF + reports + recency),
/// 5. Up to 10 oldest stale unranked agent-origin P2 open tasks (`updated_at <= now - 21d`),
/// 6. Last 30 merged commits (`git log --oneline -n 30`) from `git_dir`.
pub(crate) async fn build_curate_context(
    client: &Client,
    board: &Board,
    git_dir: &Path,
    now: Timestamp,
) -> String {
    let open_query = TaskQuery {
        board: Some(board.slug.clone()),
        closed: Some(false),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let closed_query = TaskQuery {
        board: Some(board.slug.clone()),
        closed: Some(true),
        since: Some((now - TimeDelta::days(14)).to_rfc3339()),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    let (open_res, closed_res, git_log) = tokio::join!(
        client.tasks(&open_query),
        client.tasks(&closed_query),
        collect_recent_commits(git_dir),
    );
    let open_tasks = match open_res {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!(
                "curate prepack: listing open tasks on {} failed: {err:#}",
                board.slug
            );
            Vec::new()
        }
    };
    let recent_closed = match closed_res {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!(
                "curate prepack: listing recent closed tasks on {} failed: {err:#}",
                board.slug
            );
            Vec::new()
        }
    };
    format_curate_context(board, &open_tasks, &recent_closed, git_log.as_deref(), now)
}

/// Best-effort read of the last 30 commits (`git log --oneline -n 30`) on `origin/main` or `HEAD`.
pub(crate) async fn collect_recent_commits(git_dir: &Path) -> Option<String> {
    let count = MAX_CURATE_COMMITS.to_string();
    for rev in ["origin/main", "origin/HEAD", "HEAD"] {
        if let Some(log) = run_git_diff(
            git_dir,
            &["log", "--oneline", "-n", &count, rev],
            CURATE_GIT_LOG_BUDGET * 2,
        )
        .await
            && !log.trim().is_empty()
        {
            return Some(log);
        }
    }
    None
}

fn curate_wsjf_score(task: &Task) -> f64 {
    let size_weight = task.size.map_or(3.0, TaskSize::weight);
    let report_bonus = (6.0 * (1.0 + f64::from(task.report_count)).ln()).min(30.0);
    let impact = 10.0 + report_bonus;
    (3.0 * impact / size_weight).min(100.0)
}

fn size_str(size: Option<TaskSize>) -> &'static str {
    match size {
        Some(TaskSize::Xs) => "xs",
        Some(TaskSize::S) => "s",
        Some(TaskSize::M) => "m",
        Some(TaskSize::L) => "l",
        Some(TaskSize::Unknown) | None => "-",
    }
}

fn origin_tag(origin: Option<TaskOrigin>) -> &'static str {
    match origin {
        Some(TaskOrigin::User) => " [user]",
        Some(TaskOrigin::Feedback) => " [fb]",
        Some(TaskOrigin::Agent | TaskOrigin::Unknown) | None => "",
    }
}

/// Pure formatter for `RunKind::Curate` pre-packed context (unit-testable without network I/O).
pub(crate) fn format_curate_context(
    board: &Board,
    open_tasks: &[Task],
    recent_closed: &[Task],
    git_log: Option<&str>,
    now: Timestamp,
) -> String {
    let mut out = String::new();
    let window_start = now - TimeDelta::days(14);
    let created_14d = open_tasks
        .iter()
        .chain(recent_closed.iter())
        .filter(|t| t.created_at >= window_start)
        .count();
    let closed_14d = recent_closed
        .iter()
        .filter(|t| t.status.is_closed() && t.updated_at >= window_start)
        .count();
    let flow_line = if closed_14d == 0 {
        if created_14d > 0 {
            format!("14d flow: created {created_14d} / closed 0 (OVERLOADED — raise admission bar)")
        } else {
            "14d flow: created 0 / closed 0 (steady)".to_owned()
        }
    } else {
        let ratio = (created_14d as f64) / (closed_14d as f64);
        let status = if ratio > 1.2 {
            "OVERLOADED — raise admission bar"
        } else if ratio > 1.0 {
            "slightly above capacity"
        } else {
            "healthy drain"
        };
        format!(
            "14d flow: created {created_14d} / closed {closed_14d} (λ/μ = {ratio:.2}, {status})"
        )
    };

    let _ = writeln!(
        out,
        "### Board {} ({})",
        board.slug,
        one_line(&board.title, 120)
    );
    if let Some(repos_line) = format_board_repos_line(&board.repos) {
        let _ = writeln!(out, "{repos_line}");
    }
    let c = &board.counts;
    let _ = writeln!(
        out,
        "counts: open {} · doing {} · blocked {} · review {} · done {} · ready {} (auto {})",
        c.open,
        c.doing,
        c.blocked,
        c.review,
        c.done,
        c.ready,
        c.ready_auto.unwrap_or(0)
    );
    let _ = writeln!(out, "{flow_line}");

    if !board.goal.trim().is_empty() {
        let (goal, cut) = truncate_chars_flag(board.goal.trim(), CURATE_GOAL_BUDGET);
        let _ = writeln!(out, "\n### Board goal\n{goal}");
        if cut {
            let _ = writeln!(
                out,
                "(goal truncated; run `board status --board {}` if needed)",
                board.slug
            );
        }
    }

    // 2. Current ranked Top-15 Frontier (`ready && auto && rank.is_some()`).
    let mut frontier: Vec<&Task> = open_tasks
        .iter()
        .filter(|t| t.ready && t.auto && t.rank.is_some() && t.cooled_at.is_none())
        .collect();
    frontier.sort_by(|a, b| {
        let pa = a.effective_priority.unwrap_or(a.priority);
        let pb = b.effective_priority.unwrap_or(b.priority);
        pa.cmp(&pb)
            .then_with(|| a.rank.unwrap_or(u32::MAX).cmp(&b.rank.unwrap_or(u32::MAX)))
            .then_with(|| a.id.cmp(&b.id))
    });
    let total_frontier = frontier.len();
    frontier.truncate(MAX_CURATE_FRONTIER);
    {
        let mut section = format!(
            "\n### Current ranked Top-{MAX_CURATE_FRONTIER} Frontier ({total_frontier} ranked ready)\n"
        );
        if frontier.is_empty() {
            section.push_str("(empty — publish a crisp Top-20 with `board rank`)\n");
        } else {
            section.push_str("id | prio | rank | size | reports | title\n");
            for task in frontier {
                let eff = task.effective_priority.unwrap_or(task.priority);
                let repo_col = curate_task_repo_col(task.repo.as_deref());
                let line = format!(
                    "{} | {} | #{} | {} | {} | {}{}{repo_col}\n",
                    task.id,
                    priority_str(eff),
                    task.rank.unwrap_or(0),
                    size_str(task.size),
                    task.report_count,
                    one_line(&task.title, 100),
                    origin_tag(task.origin),
                );
                if section.chars().count() + line.chars().count() > CURATE_FRONTIER_BUDGET {
                    break;
                }
                section.push_str(&line);
            }
        }
        out.push_str(&section);
    }

    // 3. Up to 15 pending Proposals sorted by `(effective_priority, report_count DESC, rank, created_at)`.
    let mut proposals: Vec<&Task> = open_tasks
        .iter()
        .filter(|t| t.proposal && t.status == TaskStatus::Open && t.cooled_at.is_none())
        .collect();
    proposals.sort_by(|a, b| {
        let pa = a.effective_priority.unwrap_or(a.priority);
        let pb = b.effective_priority.unwrap_or(b.priority);
        pa.cmp(&pb)
            .then_with(|| b.report_count.cmp(&a.report_count))
            .then_with(|| a.rank.is_none().cmp(&b.rank.is_none()))
            .then_with(|| a.rank.unwrap_or(u32::MAX).cmp(&b.rank.unwrap_or(u32::MAX)))
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.id.cmp(&b.id))
    });
    let total_proposals = proposals.len();
    proposals.truncate(MAX_CURATE_PROPOSALS);
    if !proposals.is_empty() {
        let mut section = format!(
            "\n### Pending Proposals (showing {} of {total_proposals})\n",
            proposals.len()
        );
        for task in proposals {
            let eff = task.effective_priority.unwrap_or(task.priority);
            let excerpt = one_line(task.body.trim(), 220);
            let repo_part = task_repo_tag(task.repo.as_deref());
            let line = format!(
                "- {} [{} size={} reports={}{}]{repo_part} {}\n  {}\n",
                task.id,
                priority_str(eff),
                size_str(task.size),
                task.report_count,
                origin_tag(task.origin),
                one_line(&task.title, 100),
                excerpt,
            );
            if section.chars().count() + line.chars().count() > CURATE_PROPOSALS_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        out.push_str(&section);
    }

    // 4. Up to 20 top unranked ready Backlog candidates (priority + WSJF + report_count + recency).
    let mut backlog: Vec<&Task> = open_tasks
        .iter()
        .filter(|t| t.ready && t.auto && t.rank.is_none() && t.cooled_at.is_none())
        .collect();
    backlog.sort_by(|a, b| {
        let pa = a.effective_priority.unwrap_or(a.priority);
        let pb = b.effective_priority.unwrap_or(b.priority);
        pa.cmp(&pb)
            .then_with(|| curate_wsjf_score(b).total_cmp(&curate_wsjf_score(a)))
            .then_with(|| b.report_count.cmp(&a.report_count))
            .then_with(|| b.created_at.cmp(&a.created_at))
            .then_with(|| a.id.cmp(&b.id))
    });
    let total_backlog = backlog.len();
    backlog.truncate(MAX_CURATE_BACKLOG);
    if !backlog.is_empty() {
        let mut section = format!(
            "\n### Top Unranked Ready Backlog Candidates (showing {} of {total_backlog})\n\
             id | prio | size | reports | title\n",
            backlog.len()
        );
        for task in backlog {
            let eff = task.effective_priority.unwrap_or(task.priority);
            let repo_col = curate_task_repo_col(task.repo.as_deref());
            let line = format!(
                "{} | {} | {} | {} | {}{}{repo_col}\n",
                task.id,
                priority_str(eff),
                size_str(task.size),
                task.report_count,
                one_line(&task.title, 100),
                origin_tag(task.origin),
            );
            if section.chars().count() + line.chars().count() > CURATE_BACKLOG_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        out.push_str(&section);
    }

    // 5. Up to 10 oldest untouched unranked agent-origin P2 open tasks (`updated_at <= now - 21d`).
    let stale_p2_cutoff = now - TimeDelta::days(CURATE_STALE_P2_DAYS);
    let mut stale_p2: Vec<&Task> = open_tasks
        .iter()
        .filter(|t| {
            t.status == TaskStatus::Open
                && t.auto
                && !t.proposal
                && t.rank.is_none()
                && t.cooled_at.is_none()
                && !t.expedited
                && t.priority == Priority::P2
                && t.effective_priority.unwrap_or(t.priority) == Priority::P2
                && matches!(t.origin, Some(TaskOrigin::Agent) | None)
                && t.feedback.is_none()
                && t.owner.is_none()
                && t.not_before.is_none_or(|nb| nb <= now)
                && t.wait_for_device.is_none()
                && t.updated_at <= stale_p2_cutoff
        })
        .collect();
    stale_p2.sort_by(|a, b| {
        a.updated_at
            .cmp(&b.updated_at)
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.id.cmp(&b.id))
    });
    let total_stale_p2 = stale_p2.len();
    stale_p2.truncate(MAX_CURATE_STALE_P2);
    if !stale_p2.is_empty() {
        let mut section = format!(
            "\n### Stale Unranked P2s (untouched >={CURATE_STALE_P2_DAYS}d, showing {} of {total_stale_p2}, oldest first)\n\
             id | idle | size | reports | title\n",
            stale_p2.len()
        );
        for task in stale_p2 {
            let idle_days = (now - task.updated_at).num_days().max(0);
            let repo_col = curate_task_repo_col(task.repo.as_deref());
            let line = format!(
                "{} | {idle_days}d | {} | {} | {}{repo_col}\n",
                task.id,
                size_str(task.size),
                task.report_count,
                one_line(&task.title, 100),
            );
            if section.chars().count() + line.chars().count() > CURATE_STALE_P2_BUDGET {
                break;
            }
            section.push_str(&line);
        }
        out.push_str(&section);
    }

    // 6. Last 30 merged commits (`git log --oneline -n 30`).
    if let Some(log) = git_log.map(str::trim).filter(|s| !s.is_empty()) {
        let (log_cut, _) = truncate_chars_flag(log, CURATE_GIT_LOG_BUDGET);
        let _ = writeln!(
            out,
            "\n### Recent merged commits (`git log --oneline -n {MAX_CURATE_COMMITS}`)\n```text\n{log_cut}\n```"
        );
    }

    out.trim().to_owned()
}

/// Deterministic summary of prior pushed commits and/or an open (often draft) pull request
/// left behind by an earlier (for example orphaned, preempted, or failed) worker run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PriorWorkerWork {
    /// Prior branch name on `origin` (without the `origin/` prefix, e.g. `task/agent-board-1040`).
    pub branch: String,
    /// `true` when the new worker's worktree was already based on `origin/<branch>`.
    pub worktree_based_on_prior: bool,
    /// Full HEAD commit SHA of the prior branch (or the open PR's `headRefOid`).
    pub head_sha: Option<String>,
    /// Comparison base ref used for `ahead_commits`, `commit_log`, and `diff_stat`
    /// (for example `origin/main`).
    pub base_ref: Option<String>,
    /// Number of commits on the prior branch ahead of `base_ref`.
    pub ahead_commits: Option<usize>,
    /// Compact `git log --oneline -n 5` of commits ahead of `base_ref`.
    pub commit_log: Option<String>,
    /// Output of `git diff --stat <base_ref>...<prior_ref>`.
    pub diff_stat: Option<String>,
    /// Open pull request URL referencing this task or branch, if any.
    pub pr_url: Option<String>,
    /// `true` when `pr_url` is a draft pull request.
    pub pr_draft: bool,
    /// Compact summary of the most recent prior interrupted/failed worker run, if any.
    pub prior_run_summary: Option<String>,
}

/// Deterministically inspects `git_dir` for prior pushed work on `origin/<prior_branch>`
/// (HEAD SHA, commit count, compact `git log --oneline`, and `git diff --stat`) and combines
/// it with any open/draft PR metadata and prior run summary.
///
/// Returns `None` when there is no open PR and `origin/<prior_branch>` has zero commits ahead
/// of the base branch (or could not be inspected at all), so clean tasks keep their exact
/// default pre-packed context.
pub(crate) async fn collect_prior_worker_work(
    git_dir: &Path,
    prior_branch: &str,
    base_branch: Option<&str>,
    worktree_based_on_prior: bool,
    open_pr: Option<&PullRequest>,
    prior_run_summary: Option<String>,
) -> Option<PriorWorkerWork> {
    let prior_branch = prior_branch.trim().trim_start_matches("origin/");
    if prior_branch.is_empty() && open_pr.is_none() {
        return None;
    }
    let prior_ref = (!prior_branch.is_empty()).then(|| format!("origin/{prior_branch}"));
    let resolved_ref_sha = match prior_ref.as_deref() {
        Some(r) => run_git_diff(git_dir, &["rev-parse", "--verify", "--quiet", r], 128)
            .await
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty()),
        None => None,
    };
    let pr_head_sha = open_pr
        .map(|pr| pr.head_oid.trim())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let head_sha = resolved_ref_sha.clone().or(pr_head_sha);

    let mut base_candidates: Vec<String> = Vec::new();
    let mut push_base = |candidate: String| {
        if !candidate.is_empty() && !base_candidates.contains(&candidate) {
            base_candidates.push(candidate);
        }
    };
    if let Some(pr) = open_pr {
        let pr_base = pr.base_ref.trim().trim_start_matches("origin/");
        if !pr_base.is_empty() {
            push_base(format!("origin/{pr_base}"));
        }
    }
    if let Some(b) = base_branch
        .map(str::trim)
        .map(|s| s.strip_prefix("origin/").unwrap_or(s).trim())
        .filter(|s| !s.is_empty())
    {
        push_base(format!("origin/{b}"));
    }
    push_base("origin/HEAD".to_owned());
    push_base("origin/main".to_owned());
    push_base("origin/master".to_owned());

    let mut cmp_base: Option<String> = None;
    for candidate in &base_candidates {
        if run_git_diff(
            git_dir,
            &["rev-parse", "--verify", "--quiet", candidate],
            128,
        )
        .await
        .is_some_and(|s| !s.trim().is_empty())
        {
            cmp_base = Some(candidate.clone());
            break;
        }
    }

    let tip_ref: Option<&str> = if resolved_ref_sha.is_some() {
        prior_ref.as_deref()
    } else {
        None
    };

    let mut ahead_commits: Option<usize> = None;
    let mut commit_log: Option<String> = None;
    let mut diff_stat: Option<String> = None;
    if let (Some(base), Some(tip)) = (cmp_base.as_deref(), tip_ref) {
        let log_range = format!("{base}..{tip}");
        let diff_range = format!("{base}...{tip}");
        let count_raw = run_git_diff(git_dir, &["rev-list", "--count", &log_range], 64).await;
        ahead_commits = count_raw.and_then(|s| s.trim().parse::<usize>().ok());
        if ahead_commits.is_none_or(|c| c > 0) {
            let log_args = ["log", "--oneline", "-n", "5", log_range.as_str()];
            let stat_args = ["diff", "--stat", diff_range.as_str()];
            let (log_res, stat_res) = tokio::join!(
                run_git_diff(git_dir, &log_args, WORKER_PRIOR_LOG_BUDGET * 4),
                run_git_diff(git_dir, &stat_args, WORKER_PRIOR_DIFF_STAT_BUDGET * 4),
            );
            commit_log = log_res
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            diff_stat = stat_res
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
        }
    }

    // If no open PR exists and the remote branch has 0 commits ahead of base (or could not be
    // verified at all), treat the task as clean rather than injecting empty prior-work noise.
    if open_pr.is_none() {
        match ahead_commits {
            Some(0) => return None,
            None if diff_stat.is_none() && head_sha.is_none() => return None,
            _ => {}
        }
    }

    let branch = if !prior_branch.is_empty() {
        prior_branch.to_owned()
    } else {
        open_pr
            .map(|pr| pr.head_ref.trim().to_owned())
            .unwrap_or_default()
    };

    Some(PriorWorkerWork {
        branch,
        worktree_based_on_prior,
        head_sha,
        base_ref: cmp_base,
        ahead_commits,
        commit_log,
        diff_stat,
        pr_url: open_pr
            .map(|pr| pr.url.trim().to_owned())
            .filter(|s| !s.is_empty()),
        pr_draft: open_pr.is_some_and(|pr| pr.draft),
        prior_run_summary: prior_run_summary
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty()),
    })
}

fn format_prior_worker_work_section(prior: &PriorWorkerWork) -> String {
    let mut section = String::from("\n#### Prior work to resume\n");
    if !prior.branch.is_empty() {
        let base_note = if prior.worktree_based_on_prior {
            format!("worktree based on origin/{}", prior.branch)
        } else {
            format!("worktree on default base — fetch origin/{}", prior.branch)
        };
        let _ = writeln!(section, "prior_branch: {} ({base_note})", prior.branch);
    }
    if let Some(sha) = prior
        .head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let _ = writeln!(section, "head_sha: {sha}");
    }
    if let Some(url) = prior
        .pr_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let kind = if prior.pr_draft {
            "draft, open"
        } else {
            "open"
        };
        let _ = writeln!(section, "pr: {url} ({kind})");
    }
    if let Some(summary) = prior
        .prior_run_summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let _ = writeln!(section, "prior_run: {}", one_line(summary, 220));
    }
    if let Some(count) = prior.ahead_commits {
        match prior
            .base_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(base) => {
                let _ = writeln!(section, "commits_ahead_of_{base}: {count}");
            }
            None => {
                let _ = writeln!(section, "commits_ahead: {count}");
            }
        }
    }
    if let Some(log) = prior
        .commit_log
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let log_cap = WORKER_PRIOR_LOG_BUDGET
            .min(WORKER_PRIOR_WORK_BUDGET.saturating_sub(section.chars().count() + 40));
        if log_cap >= 40 {
            let (log_cut, _) = truncate_chars_flag(log, log_cap);
            let _ = writeln!(section, "```text\n{log_cut}\n```");
        }
    }
    if let Some(stat) = prior
        .diff_stat
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let stat_cap = WORKER_PRIOR_DIFF_STAT_BUDGET
            .min(WORKER_PRIOR_WORK_BUDGET.saturating_sub(section.chars().count() + 40));
        if stat_cap >= 40 {
            let (stat_cut, truncated) = truncate_chars_flag(stat, stat_cap);
            let _ = writeln!(section, "diff_stat:\n```text\n{stat_cut}\n```");
            if truncated {
                let _ = writeln!(
                    section,
                    "(prior diff stat truncated; run `git diff --stat` if needed)"
                );
            }
        }
    }
    section
}

/// Formats an already-fetched [`TaskDetail`] for a `RunKind::Worker` run so the worker can
/// act on Turn 1 without redundant `task_show` calls.
#[cfg(test)]
pub(crate) fn format_worker_context(
    detail: &TaskDetail,
    branch: Option<&str>,
    repo: Option<&str>,
) -> String {
    format_worker_context_with_prior(detail, branch, repo, None)
}

/// Formats an already-fetched [`TaskDetail`] for a `RunKind::Worker` run, optionally
/// injecting a compact `#### Prior work to resume` section when an earlier (for example
/// orphaned, preempted, or failed) worker left pushed commits or an open/draft PR.
///
/// When `prior_work` is `None`, output is byte-for-byte identical to [`format_worker_context`].
pub(crate) fn format_worker_context_with_prior(
    detail: &TaskDetail,
    branch: Option<&str>,
    repo: Option<&str>,
    prior_work: Option<&PriorWorkerWork>,
) -> String {
    let mut out = String::new();
    let task = &detail.task;
    let _ = writeln!(
        out,
        "### {} [{}] ({}) {}",
        task.id,
        priority_str(task.priority),
        status_str(task.status),
        one_line(&task.title, 160),
    );
    if let Some(repo) = repo.map(str::trim).filter(|s| !s.is_empty()) {
        let _ = writeln!(out, "repo: {repo}");
    }
    if let Some(branch) = branch.map(str::trim).filter(|s| !s.is_empty()) {
        let _ = writeln!(out, "branch: {branch}");
    }
    if let Some(parent) = &task.parent {
        let _ = writeln!(out, "parent: {parent}");
    }
    if let Some(requires_line) = format_task_requires_line(&task.requires) {
        let _ = writeln!(out, "{requires_line}");
    }
    if !task.blockers.is_empty() {
        let list: Vec<&str> = task.blockers.iter().map(TaskId::as_str).collect();
        let _ = writeln!(out, "blockers: {}", list.join(", "));
    }
    if !detail.blocks.is_empty() {
        let list: Vec<&str> = detail.blocks.iter().map(TaskId::as_str).collect();
        let _ = writeln!(out, "blocks: {}", list.join(", "));
    }
    if let Some(reason) = task
        .blocked_reason
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        let _ = writeln!(out, "blocked_reason: {}", one_line(reason, 200));
    }

    let (children_section, children_truncated) =
        format_children_section(detail, WORKER_CHILDREN_BUDGET);
    let prior_section = prior_work
        .map(format_prior_worker_work_section)
        .unwrap_or_default();

    let mut body_truncated = false;
    if !task.body.trim().is_empty() {
        let (body, cut) = truncate_chars_flag(task.body.trim(), WORKER_BODY_BUDGET);
        body_truncated = cut;
        let _ = writeln!(out, "\n#### Body\n{body}");
    }
    if !task.acceptance.trim().is_empty() {
        let (acc, cut) = truncate_chars_flag(task.acceptance.trim(), WORKER_ACCEPTANCE_BUDGET);
        body_truncated |= cut;
        let _ = writeln!(out, "\n#### Acceptance\n{acc}");
    }
    if !prior_section.is_empty() {
        out.push_str(&prior_section);
    }

    let remaining_for_notes = SOFT_TOTAL_BUDGET
        .saturating_sub(out.chars().count())
        .saturating_sub(children_section.chars().count())
        .saturating_sub(140);
    let notes_truncated = write_notes_preserving_key_kinds(
        &mut out,
        &task.id,
        &detail.notes,
        &detail.handles,
        MAX_PLAIN_NOTES_REVIEW,
        remaining_for_notes,
    );

    if body_truncated {
        let _ = writeln!(
            out,
            "(body/acceptance truncated; run `board show {} --detailed` if full text is needed)",
            task.id
        );
    } else if !notes_truncated && !children_truncated && detail.asks.is_empty() {
        let complete_line = format!(
            "prepack: complete (full body, acceptance, and all {} note(s) included — do not run `board show {}`)\n",
            detail.notes.len(),
            task.id
        );
        if out.chars().count() + children_section.chars().count() + complete_line.chars().count()
            <= SOFT_TOTAL_BUDGET
        {
            out.push_str(&complete_line);
        }
    }
    if !children_section.is_empty() {
        out.push_str(&children_section);
    }
    out.trim().to_owned()
}

/// Exact line-change counts parsed from non-truncated `git diff --no-renames --numstat`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiffLineCounts {
    pub additions: usize,
    pub deletions: usize,
}

impl DiffLineCounts {
    pub(crate) fn total(self) -> usize {
        self.additions.saturating_add(self.deletions)
    }
}

/// Pre-packed context plus changed file paths and diff metrics for a pre-merge
/// `RunKind::Review` judge.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ReviewContext {
    pub text: String,
    pub diff_stat: Option<String>,
    pub changed_files: Vec<String>,
    pub files_truncated: bool,
    /// Exact `(additions, deletions)` when `--numstat` succeeded cleanly without truncation
    /// or binary diffs. `None` when truncated, binary, or unavailable (fail closed).
    pub line_counts: Option<DiffLineCounts>,
    /// `true` only when the diff was computed directly from `origin/<base_ref>...<head_oid>`
    /// matching `pr.head_oid`.
    pub head_oid_verified: bool,
}

/// Collected `git diff` artifacts for a pre-merge `RunKind::Review` judge.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ReviewGitDiff {
    pub stat: Option<String>,
    pub unified: Option<String>,
    pub changed_files: Vec<String>,
    pub files_truncated: bool,
    pub line_counts: Option<DiffLineCounts>,
    pub head_oid_verified: bool,
}

/// Best-effort pre-packed context for a pre-merge `RunKind::Review` judge: combines the
/// task detail, `gh.view` PR metadata (URL, head SHA, CI check summary), `git diff --stat`,
/// a bounded unified diff (`<= 24 KiB`), and the list of changed file paths and line counts
/// read from `git_dir`.
pub(crate) async fn build_review_context_with_files(
    detail: &TaskDetail,
    pr: Option<&PullRequest>,
    git_dir: &Path,
    worktree_base: Option<&str>,
) -> ReviewContext {
    let diff = collect_review_git_diff_details(git_dir, pr, worktree_base).await;
    let text =
        format_review_context_with_pr(detail, pr, diff.stat.as_deref(), diff.unified.as_deref());
    ReviewContext {
        text,
        diff_stat: diff.stat,
        changed_files: diff.changed_files,
        files_truncated: diff.files_truncated,
        line_counts: diff.line_counts,
        head_oid_verified: diff.head_oid_verified,
    }
}

/// Best-effort pre-packed context text for a pre-merge `RunKind::Review` judge.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) async fn build_review_context(
    detail: &TaskDetail,
    pr: Option<&PullRequest>,
    git_dir: &Path,
    worktree_base: Option<&str>,
) -> String {
    build_review_context_with_files(detail, pr, git_dir, worktree_base)
        .await
        .text
}

/// Formats the already-fetched [`TaskDetail`] for a `RunKind::Review` judge run (without PR
/// diff extras, e.g. for `AfterMerge` reviews or unit tests).
pub(crate) fn format_review_context(detail: &TaskDetail) -> String {
    format_review_context_with_pr(detail, None, None, None)
}

/// Pure formatter for a `RunKind::Review` judge run, including optional PR metadata,
/// `git diff --stat`, and bounded unified diff (`<= 24 KiB`).
pub(crate) fn format_review_context_with_pr(
    detail: &TaskDetail,
    pr: Option<&PullRequest>,
    diff_stat: Option<&str>,
    unified_diff: Option<&str>,
) -> String {
    let mut out = String::new();
    let task = &detail.task;
    let owner = task
        .owner
        .as_ref()
        .map(|a| resolve_handle(&detail.handles, a.as_str()))
        .unwrap_or("unowned");
    let _ = writeln!(
        out,
        "### {} [{}] ({}) owner={} {}",
        task.id,
        priority_str(task.priority),
        status_str(task.status),
        owner,
        one_line(&task.title, 160),
    );
    if let Some(parent) = &task.parent {
        let _ = writeln!(out, "parent: {parent}");
    }
    if let Some(requires_line) = format_task_requires_line(&task.requires) {
        let _ = writeln!(out, "{requires_line}");
    }
    if !task.blockers.is_empty() {
        let list: Vec<&str> = task.blockers.iter().map(TaskId::as_str).collect();
        let _ = writeln!(out, "blockers: {}", list.join(", "));
    }
    if !detail.blocks.is_empty() {
        let list: Vec<&str> = detail.blocks.iter().map(TaskId::as_str).collect();
        let _ = writeln!(out, "blocks: {}", list.join(", "));
    }
    if let Some(reason) = task
        .blocked_reason
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        let _ = writeln!(out, "blocked_reason: {}", one_line(reason, 200));
    }

    // Build trailing children section first so we know its exact size.
    let (children_section, _) = format_children_section(detail, REVIEW_CHILDREN_BUDGET);

    let mut body_truncated = false;
    if !task.body.trim().is_empty() {
        let (body, cut) = truncate_chars_flag(task.body.trim(), REVIEW_BODY_BUDGET);
        body_truncated = cut;
        let _ = writeln!(out, "\n#### Body\n{body}");
    }
    if !task.acceptance.trim().is_empty() {
        let (acc, cut) = truncate_chars_flag(task.acceptance.trim(), REVIEW_ACCEPTANCE_BUDGET);
        body_truncated |= cut;
        let _ = writeln!(out, "\n#### Acceptance\n{acc}");
    }

    let remaining_for_notes = SOFT_TOTAL_BUDGET
        .saturating_sub(out.chars().count())
        .saturating_sub(children_section.chars().count())
        .saturating_sub(120);
    write_notes_preserving_key_kinds(
        &mut out,
        &task.id,
        &detail.notes,
        &detail.handles,
        MAX_PLAIN_NOTES_REVIEW,
        remaining_for_notes,
    );

    if body_truncated {
        let _ = writeln!(
            out,
            "(body/acceptance truncated; run `board show {} --detailed` if full text is needed)",
            task.id
        );
    }
    if !children_section.is_empty() {
        out.push_str(&children_section);
    }

    if let Some(pr) = pr {
        let _ = writeln!(out, "\n#### Pull request");
        let _ = writeln!(out, "url: {}", pr.url);
        let _ = writeln!(
            out,
            "state: {} | draft: {} | base: {} | head: {}",
            pr_state_str(pr.state),
            pr.draft,
            pr.base_ref,
            pr.head_ref,
        );
        if !pr.head_oid.is_empty() {
            let _ = writeln!(out, "headRefOid: {}", pr.head_oid);
        }
        if let Some(mc) = pr.merge_commit.as_deref().filter(|s| !s.is_empty()) {
            let _ = writeln!(out, "mergeCommit: {mc}");
        }
        let _ = writeln!(
            out,
            "merge_state: {} | review: {} | checks: {}",
            merge_state_str(pr.merge_state),
            review_decision_str(pr.review_decision),
            checks_summary(&pr.checks, &pr.passed_checks),
        );
        if pr.checks == Checks::Passed && !pr.passed_checks.is_empty() && !pr.head_oid.is_empty() {
            let _ = writeln!(
                out,
                "ci_verified_head: {} | passed_checks: {} (CI passed on exact headRefOid; trust green CI and focus on logic, invariants, and uncovered gaps rather than re-running the full CI test suite)",
                pr.head_oid,
                pr.passed_checks.join(", "),
            );
        }
    }

    if let Some(stat) = diff_stat.map(str::trim).filter(|s| !s.is_empty()) {
        let (stat_cut, truncated) = truncate_chars_flag(stat, REVIEW_DIFF_STAT_BUDGET);
        let _ = writeln!(out, "\n#### Diff stat\n```text\n{stat_cut}\n```");
        if truncated {
            let _ = writeln!(
                out,
                "(diff stat truncated; run `git diff --stat` if needed)"
            );
        }
    }

    if let Some(diff) = unified_diff.map(str::trim).filter(|s| !s.is_empty()) {
        // Reserve room for `append_prepacked_context_with_limit`'s outer fence, our diff code
        // fence, and the truncation warning so the outer wrapper never slices off the closing
        // fence or truncation notice.
        const REVIEW_WRAPPER_AND_FENCE_OVERHEAD: usize = 600;
        let max_diff_chars = crate::brief::REVIEW_PREPACKED_CONTEXT_CHARS_MAX
            .saturating_sub(REVIEW_WRAPPER_AND_FENCE_OVERHEAD)
            .saturating_sub(out.chars().count());
        let (byte_cut, byte_truncated) = truncate_bytes_utf8(diff, REVIEW_DIFF_MAX_BYTES);
        let (diff_cut, char_truncated) = truncate_chars_flag(byte_cut, max_diff_chars);
        let truncated = byte_truncated || char_truncated;
        if !diff_cut.is_empty() {
            let _ = writeln!(out, "\n#### Unified diff\n```diff\n{diff_cut}\n```");
            if truncated {
                let _ = writeln!(
                    out,
                    "(unified diff truncated at 24 KiB; run `gh pr diff` or `git diff` if needed)"
                );
            }
        }
    }

    out.trim().to_owned()
}

/// Best-effort read of `git diff --stat` and unified `git diff` from `git_dir` for a
/// pre-merge review judge.
#[cfg(test)]
pub(crate) async fn collect_review_git_diff(
    git_dir: &Path,
    pr: Option<&PullRequest>,
    worktree_base: Option<&str>,
) -> (Option<String>, Option<String>) {
    let diff = collect_review_git_diff_details(git_dir, pr, worktree_base).await;
    (diff.stat, diff.unified)
}

/// Best-effort read of `git diff --stat`, unified `git diff`, and `--no-renames --numstat`
/// changed paths + line counts from `git_dir` for a pre-merge review judge.
pub(crate) async fn collect_review_git_diff_details(
    git_dir: &Path,
    pr: Option<&PullRequest>,
    worktree_base: Option<&str>,
) -> ReviewGitDiff {
    let candidates: Vec<(String, bool)> = if let Some(pr) = pr {
        if pr.state == PrState::Merged {
            pr.merge_commit
                .as_deref()
                .filter(|c| !c.is_empty())
                .map(|c| vec![(format!("{c}^1..{c}"), false)])
                .unwrap_or_default()
        } else if !pr.base_ref.is_empty() && !pr.head_ref.is_empty() {
            let mut ranges = Vec::new();
            if !pr.head_oid.is_empty() {
                ranges.push((format!("origin/{}...{}", pr.base_ref, pr.head_oid), true));
            }
            let remote_head = format!("origin/{}...origin/{}", pr.base_ref, pr.head_ref);
            if !ranges.iter().any(|(r, _)| r == &remote_head) {
                ranges.push((remote_head, false));
            }
            if let Some(base) = worktree_base.filter(|b| !b.is_empty()) {
                let alt = format!("origin/{}...{base}", pr.base_ref);
                if !ranges.iter().any(|(r, _)| r == &alt) {
                    ranges.push((alt, false));
                }
            }
            ranges
        } else {
            Vec::new()
        }
    } else if let Some(head) = worktree_base.filter(|b| !b.is_empty()) {
        vec![
            (format!("origin/HEAD...{head}"), false),
            (format!("origin/main...{head}"), false),
        ]
    } else {
        Vec::new()
    };

    for (range, matches_head_oid) in candidates {
        let stat_args = ["diff", "--stat", range.as_str()];
        let unified_args = ["diff", range.as_str()];
        let numstat_args = [
            "-c",
            "core.quotePath=false",
            "diff",
            "--no-renames",
            "--numstat",
            range.as_str(),
        ];
        let (stat, unified, numstat_raw) = tokio::join!(
            run_git_diff(git_dir, &stat_args, REVIEW_DIFF_STAT_BUDGET * 4),
            run_git_diff(git_dir, &unified_args, REVIEW_DIFF_MAX_BYTES),
            run_git_diff_bounded(git_dir, &numstat_args, REVIEW_DIFF_FILES_MAX_BYTES),
        );
        let Some(stat) = stat else {
            continue;
        };
        let (changed_files, files_truncated, line_counts) = match numstat_raw {
            Some((raw, truncated)) => {
                let (paths, counts) = parse_numstat(&raw, truncated);
                (paths, truncated, counts)
            }
            None => (Vec::new(), false, None),
        };
        if stat.trim().is_empty()
            && unified.as_deref().is_none_or(|d| d.trim().is_empty())
            && changed_files.is_empty()
        {
            return ReviewGitDiff::default();
        }
        return ReviewGitDiff {
            stat: (!stat.trim().is_empty()).then_some(stat),
            unified: unified.filter(|d| !d.trim().is_empty()),
            changed_files,
            files_truncated,
            line_counts,
            head_oid_verified: matches_head_oid,
        };
    }
    ReviewGitDiff::default()
}

/// Parses `git diff --no-renames --numstat` output into unique changed file paths and exact
/// `(additions, deletions)` counts. Fails closed (`None` counts) on truncation, malformed
/// rows, or binary (`-`) entries so deterministic gates never undercount a diff.
pub(crate) fn parse_numstat(raw: &str, truncated: bool) -> (Vec<String>, Option<DiffLineCounts>) {
    let mut seen = BTreeSet::new();
    let mut paths = Vec::new();
    let mut additions: usize = 0;
    let mut deletions: usize = 0;
    let mut counts_valid = !truncated;

    for line in raw.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(3, '\t');
        let (Some(add_s), Some(del_s), Some(path)) = (parts.next(), parts.next(), parts.next())
        else {
            counts_valid = false;
            continue;
        };
        let path = path.trim();
        if path.is_empty() {
            counts_valid = false;
            continue;
        }
        if seen.insert(path.to_owned()) {
            paths.push(path.to_owned());
        }
        if add_s == "-" || del_s == "-" {
            counts_valid = false;
            continue;
        }
        match (add_s.parse::<usize>(), del_s.parse::<usize>()) {
            (Ok(a), Ok(d)) => {
                if let (Some(na), Some(nd)) = (additions.checked_add(a), deletions.checked_add(d)) {
                    additions = na;
                    deletions = nd;
                } else {
                    counts_valid = false;
                }
            }
            _ => counts_valid = false,
        }
    }

    let counts = (counts_valid && !paths.is_empty()).then_some(DiffLineCounts {
        additions,
        deletions,
    });
    (paths, counts)
}

/// Runs `git` and streams at most `max_bytes + 1` bytes from stdout so multi-MB diffs
/// never buffer in memory or time out. The extra byte lets callers detect truncation.
async fn run_git_diff(git_dir: &Path, args: &[&str], max_bytes: usize) -> Option<String> {
    run_git_diff_bounded(git_dir, args, max_bytes)
        .await
        .map(|(text, _)| text)
}

async fn run_git_diff_bounded(
    git_dir: &Path,
    args: &[&str],
    max_bytes: usize,
) -> Option<(String, bool)> {
    let mut cmd = tokio::process::Command::new("git");
    cmd.arg("--no-optional-locks")
        .arg("-C")
        .arg(git_dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = cmd.spawn().ok()?;
    let stdout = child.stdout.take()?;
    let limit = max_bytes.saturating_add(1);
    let mut buf = Vec::with_capacity(limit.min(32 * 1024));
    let read_res = tokio::time::timeout(
        GIT_DIFF_TIMEOUT,
        stdout.take(limit as u64).read_to_end(&mut buf),
    )
    .await;
    if read_res.ok()?.is_err() {
        let _ = child.kill().await;
        return None;
    }
    if buf.len() >= limit {
        // Hit the stream cap; kill git so we don't wait for the rest of a huge diff.
        let _ = child.kill().await;
        return Some((String::from_utf8_lossy(&buf).into_owned(), true));
    }
    let status = tokio::time::timeout(GIT_DIFF_TIMEOUT, child.wait())
        .await
        .ok()?
        .ok()?;
    if !status.success() {
        return None;
    }
    Some((String::from_utf8_lossy(&buf).into_owned(), false))
}

fn pr_state_str(state: PrState) -> &'static str {
    match state {
        PrState::Open => "open",
        PrState::Merged => "merged",
        PrState::Closed => "closed",
    }
}

fn merge_state_str(state: MergeState) -> &'static str {
    match state {
        MergeState::Clean => "clean",
        MergeState::Behind => "behind",
        MergeState::Conflict => "conflict",
        MergeState::Unknown => "unknown",
        MergeState::Waits => "waits",
    }
}

fn review_decision_str(decision: ReviewDecision) -> &'static str {
    match decision {
        ReviewDecision::None => "none",
        ReviewDecision::Approved => "approved",
        ReviewDecision::ReviewRequired => "review_required",
        ReviewDecision::ChangesRequested => "changes_requested",
    }
}

fn checks_summary(checks: &Checks, passed_checks: &[String]) -> String {
    match checks {
        Checks::Passed if passed_checks.is_empty() => {
            "none (no passing CI checks reported)".to_owned()
        }
        Checks::Passed => format!("passed ({})", passed_checks.join(", ")),
        Checks::Pending => "pending".to_owned(),
        Checks::Failed(names) if names.is_empty() => "failed".to_owned(),
        Checks::Failed(names) => format!("failed ({})", names.join(", ")),
    }
}

fn truncate_bytes_utf8(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

fn format_children_section(detail: &TaskDetail, budget: usize) -> (String, bool) {
    let mut section = String::new();
    let mut truncated = false;
    if !detail.child_tasks.is_empty() {
        let _ = writeln!(section, "\n#### Children ({})", detail.child_tasks.len());
        for (shown, child) in detail.child_tasks.iter().enumerate() {
            let line = format!(
                "- {} [{}] {}\n",
                child.id,
                status_str(child.status),
                one_line(&child.title, 120)
            );
            if section.chars().count() + line.chars().count() + 48 > budget {
                let omitted = detail.child_tasks.len() - shown;
                let _ = writeln!(section, "... ({omitted} more children)");
                truncated = true;
                break;
            }
            section.push_str(&line);
        }
    } else if !detail.children.is_empty() {
        let list: Vec<&str> = detail.children.iter().map(TaskId::as_str).collect();
        let (joined, cut) = truncate_chars_flag(&list.join(", "), budget.saturating_sub(24));
        truncated = cut;
        let _ = writeln!(section, "\n#### Children\n{joined}");
    }
    (section, truncated)
}

async fn fetch_triage_candidates(client: &Client, board: &BoardSlug) -> Vec<Task> {
    let live_query = TaskQuery {
        board: Some(board.clone()),
        live: Some(true),
        limit: Some(TASKS_LIMIT_MAX),
        ..TaskQuery::default()
    };
    match client.tasks(&live_query).await {
        Ok(tasks) => tasks,
        Err(err) => {
            tracing::debug!(
                "triage prepack: live list failed ({err:#}); falling back to open list"
            );
            let fallback = TaskQuery {
                board: Some(board.clone()),
                closed: Some(false),
                limit: Some(TASKS_LIMIT_MAX),
                ..TaskQuery::default()
            };
            client.tasks(&fallback).await.unwrap_or_default()
        }
    }
}

/// Pure formatter for triage pre-packed context (unit-testable without network I/O).
///
/// Budgets trailing lookup sections (`Same-about candidates` and `Matching setups.toml
/// entries`) first so every item in a multi-item batch plus both lookup sections fit inside
/// [`SOFT_TOTAL_BUDGET`] without tail truncation.
pub(crate) fn format_triage_context(
    details: &[TaskDetail],
    candidates: &[Task],
    setups_toml: Option<&str>,
) -> String {
    let mut batch_ids = BTreeSet::new();
    let mut abouts = BTreeSet::new();
    for detail in details {
        batch_ids.insert(detail.task.id.clone());
        if let Some(fb) = &detail.task.feedback {
            abouts.insert(fb.about.clone());
        }
    }

    // Build trailing lookup sections first within bounded budgets so they are never cut off.
    let candidates_section = if !abouts.is_empty() {
        format_triage_candidates_section(candidates, &batch_ids, &abouts, TRIAGE_CANDIDATES_BUDGET)
    } else {
        String::new()
    };
    let setups_section = if let (false, Some(raw_toml)) = (abouts.is_empty(), setups_toml) {
        let extracted = extract_matching_setups(raw_toml, &abouts);
        if extracted.is_empty() {
            String::new()
        } else {
            let (clipped, _) = truncate_chars_flag(&extracted, TRIAGE_SETUPS_BUDGET);
            format!("### Matching setups.toml entries\n{clipped}\n")
        }
    } else {
        String::new()
    };

    let reserved = candidates_section.chars().count() + setups_section.chars().count();
    let items_budget = SOFT_TOTAL_BUDGET.saturating_sub(reserved);
    let per_item_budget = if details.is_empty() {
        items_budget
    } else {
        (items_budget / details.len()).max(500)
    };

    let mut out = String::new();
    for detail in details {
        let item_start = out.chars().count();
        let task = &detail.task;
        let _ = writeln!(
            out,
            "### {} [{}] ({}) {}",
            task.id,
            priority_str(task.priority),
            status_str(task.status),
            one_line(&task.title, 160),
        );
        if let Some(fb) = &task.feedback {
            let _ = write!(
                out,
                "about: {} | source: {} | reports: {} | signature: {}",
                fb.about,
                feedback_source_str(fb.source),
                fb.reports,
                one_line(&fb.signature, 120),
            );
            if let Some(activity) = fb.activity {
                let _ = write!(out, " | activity: {}", feedback_activity_str(activity));
            }
            if let Some(recurs) = &fb.recurs {
                let _ = write!(out, " | recurs: {recurs}");
            }
            out.push('\n');
            if !fb.reporters.is_empty() {
                let shown: Vec<&str> = fb
                    .reporters
                    .iter()
                    .rev()
                    .take(5)
                    .map(|a| resolve_handle(&detail.handles, a.as_str()))
                    .collect();
                let _ = writeln!(
                    out,
                    "reporters ({}): {}",
                    fb.reporters.len(),
                    shown.join(", ")
                );
            }
            if let Some(res) = &fb.resolution {
                let _ = write!(out, "resolution: {}", resolution_str(res.kind));
                if let Some(t) = &res.task {
                    let _ = write!(out, " -> {t}");
                }
                if let Some(r) = &res.reason {
                    let _ = write!(out, " ({})", one_line(r, 140));
                }
                out.push('\n');
            }
        }

        let header_used = out.chars().count().saturating_sub(item_start);
        let item_rem = per_item_budget.saturating_sub(header_used);
        let body_cap = if detail.notes.is_empty() {
            item_rem.min(1_800)
        } else {
            (item_rem / 2).clamp(250, 1_400)
        };
        if !task.body.trim().is_empty() {
            let (body, cut) = truncate_chars_flag(task.body.trim(), body_cap);
            let _ = writeln!(out, "{body}");
            if cut {
                let _ = writeln!(
                    out,
                    "(body truncated; run `board show {} --detailed` if needed)",
                    task.id
                );
            }
        }
        let notes_budget = per_item_budget
            .saturating_sub(out.chars().count().saturating_sub(item_start))
            .max(400);
        write_notes_preserving_key_kinds(
            &mut out,
            &task.id,
            &detail.notes,
            &detail.handles,
            MAX_PLAIN_NOTES_BATCH,
            notes_budget,
        );
        out.push('\n');
    }

    if !candidates_section.is_empty() {
        out.push_str(&candidates_section);
        out.push('\n');
    }
    if !setups_section.is_empty() {
        out.push_str(&setups_section);
    }

    out.trim().to_owned()
}

fn format_triage_candidates_section(
    candidates: &[Task],
    batch_ids: &BTreeSet<TaskId>,
    abouts: &BTreeSet<String>,
    budget: usize,
) -> String {
    let mut matching: Vec<&Task> = candidates
        .iter()
        .filter(|t| !batch_ids.contains(&t.id))
        .filter(|t| {
            t.feedback
                .as_ref()
                .is_some_and(|fb| abouts.contains(&fb.about))
        })
        .collect();
    matching.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    matching.truncate(MAX_TRIAGE_CANDIDATES);
    if matching.is_empty() {
        return String::new();
    }
    let mut section =
        format!("### Same-about recent/live candidates (up to {MAX_TRIAGE_CANDIDATES})\n");
    for item in matching {
        let about = item
            .feedback
            .as_ref()
            .map(|f| f.about.as_str())
            .unwrap_or("other");
        let res = item
            .feedback
            .as_ref()
            .and_then(|f| f.resolution.as_ref())
            .map(|r| match &r.task {
                Some(t) => format!("{}->{t}", resolution_str(r.kind)),
                None => resolution_str(r.kind).to_owned(),
            })
            .unwrap_or_else(|| "unresolved".to_owned());
        let line = format!(
            "{} [{}/{}] {}: {}\n",
            item.id,
            status_str(item.status),
            res,
            about,
            one_line(&item.title, 120),
        );
        if section.chars().count() + line.chars().count() > budget {
            break;
        }
        section.push_str(&line);
    }
    section
}

/// Extracts only the `[[setup]]` sections from `setups.toml` whose `id` matches one of
/// `abouts` (exact match, or prefix before `:` such as `skills:rust` matching `skills`).
pub(crate) fn extract_matching_setups(raw_toml: &str, abouts: &BTreeSet<String>) -> String {
    let Ok(doc) = toml::from_str::<toml::Value>(raw_toml) else {
        return String::new();
    };
    let Some(setups) = doc.get("setup").and_then(toml::Value::as_array) else {
        return String::new();
    };

    let mut targets = BTreeSet::new();
    for about in abouts {
        let lower = about.trim().to_ascii_lowercase();
        if !lower.is_empty() {
            if let Some((prefix, _)) = lower.split_once(':') {
                targets.insert(prefix.to_owned());
            }
            targets.insert(lower);
        }
    }

    let mut out = String::new();
    for entry in setups {
        let Some(id) = entry.get("id").and_then(toml::Value::as_str) else {
            continue;
        };
        if !targets.contains(&id.to_ascii_lowercase()) {
            continue;
        }
        let title = entry
            .get("title")
            .and_then(toml::Value::as_str)
            .unwrap_or("");
        let channel = entry
            .get("channel")
            .and_then(toml::Value::as_str)
            .unwrap_or("board");
        let owner_board = entry
            .get("owner")
            .and_then(|o| o.get("board"))
            .and_then(toml::Value::as_str);
        let owner_repo = entry
            .get("owner")
            .and_then(|o| o.get("repo"))
            .and_then(toml::Value::as_str);
        let owner_parent = entry
            .get("owner")
            .and_then(|o| o.get("parent"))
            .and_then(toml::Value::as_str);

        let _ = write!(out, "- {id}: {}", one_line(title, 120));
        let _ = write!(out, " | channel={channel}");
        if let Some(b) = owner_board {
            let _ = write!(out, " | board={b}");
        }
        if let Some(r) = owner_repo {
            let _ = write!(out, " | repo={r}");
        }
        if let Some(p) = owner_parent {
            let _ = write!(out, " | parent={p}");
        }
        out.push('\n');
        if let Some(change) = entry.get("change").and_then(toml::Value::as_str) {
            let _ = writeln!(out, "  change: {}", one_line(change, 180));
        }
        if let Some(verify) = entry.get("verify").and_then(toml::Value::as_array) {
            let cmds: Vec<&str> = verify.iter().filter_map(toml::Value::as_str).collect();
            if !cmds.is_empty() {
                let _ = writeln!(out, "  verify: {}", cmds.join("; "));
            }
        }
    }
    out.trim_end().to_owned()
}

/// Pure formatter for verdict pre-packed context (unit-testable without network I/O).
///
/// Includes multi-repo `board_repos` (when more than one), `board_goal` (when non-empty),
/// and reserves explicit budget for the trailing open/active board task index so duplicate
/// candidates are never truncated off the tail in a multi-proposal batch.
pub(crate) fn format_verdict_context(
    board_goal: &str,
    board_repos: &[String],
    details: &[TaskDetail],
    board_tasks: &[Task],
) -> String {
    let mut proposal_ids = BTreeSet::new();
    let mut parents = BTreeSet::new();
    let mut keywords = BTreeSet::new();
    for detail in details {
        proposal_ids.insert(detail.task.id.clone());
        if let Some(parent) = &detail.task.parent {
            parents.insert(parent.clone());
        }
        for word in title_keywords(&detail.task.title) {
            keywords.insert(word);
        }
    }

    let mut header_section = String::new();
    if let Some(repos_line) = format_board_repos_line(board_repos) {
        let _ = writeln!(header_section, "{repos_line}\n");
    }
    if !board_goal.trim().is_empty() {
        let (goal, cut) = truncate_chars_flag(board_goal.trim(), VERDICT_GOAL_BUDGET);
        let note = if cut {
            "\n(goal truncated; run `board status` if needed)"
        } else {
            ""
        };
        let _ = write!(header_section, "### Board goal\n{goal}{note}\n\n");
    }

    let index_section = format_verdict_index_section(
        board_tasks,
        &proposal_ids,
        &parents,
        &keywords,
        VERDICT_INDEX_BUDGET,
    );

    let items_budget = SOFT_TOTAL_BUDGET
        .saturating_sub(header_section.chars().count())
        .saturating_sub(index_section.chars().count());
    let per_item_budget = if details.is_empty() {
        items_budget
    } else {
        (items_budget / details.len()).max(500)
    };

    let mut out = header_section;
    for detail in details {
        let item_start = out.chars().count();
        let task = &detail.task;
        let proposer = resolve_handle(&detail.handles, task.created_by.as_str());
        let parent_str = task.parent.as_ref().map(TaskId::as_str).unwrap_or("none");
        let repo_part = task_repo_tag(task.repo.as_deref());
        let _ = writeln!(
            out,
            "### {} [{}] proposer={} parent={}{repo_part} {}",
            task.id,
            priority_str(task.priority),
            proposer,
            parent_str,
            one_line(&task.title, 160),
        );
        let header_used = out.chars().count().saturating_sub(item_start);
        let item_rem = per_item_budget.saturating_sub(header_used);
        let body_cap = (item_rem * 3 / 5).clamp(250, 1_500);
        let acc_cap = (item_rem / 4).clamp(150, 600);
        let mut truncated = false;
        if !task.body.trim().is_empty() {
            let (body, cut) = truncate_chars_flag(task.body.trim(), body_cap);
            truncated |= cut;
            let _ = writeln!(out, "{body}");
        }
        if !task.acceptance.trim().is_empty() {
            let (acc, cut) = truncate_chars_flag(task.acceptance.trim(), acc_cap);
            truncated |= cut;
            let _ = writeln!(out, "Acceptance:\n{acc}");
        }
        let notes_budget = per_item_budget
            .saturating_sub(out.chars().count().saturating_sub(item_start))
            .max(350);
        write_notes_preserving_key_kinds(
            &mut out,
            &task.id,
            &detail.notes,
            &detail.handles,
            MAX_PLAIN_NOTES_BATCH,
            notes_budget,
        );
        if truncated {
            let _ = writeln!(
                out,
                "(body/acceptance truncated; run `board show {} --detailed` if needed)",
                task.id
            );
        }
        out.push('\n');
    }

    if !index_section.is_empty() {
        out.push_str(&index_section);
    }

    out.trim().to_owned()
}

fn format_verdict_index_section(
    board_tasks: &[Task],
    proposal_ids: &BTreeSet<TaskId>,
    parents: &BTreeSet<TaskId>,
    keywords: &BTreeSet<String>,
    budget: usize,
) -> String {
    let mut index: Vec<(u8, usize, &Task)> = board_tasks
        .iter()
        .filter(|t| !proposal_ids.contains(&t.id))
        .filter(|t| {
            matches!(
                t.status,
                TaskStatus::Open | TaskStatus::Doing | TaskStatus::Review | TaskStatus::Blocked
            )
        })
        .map(|t| {
            let same_parent =
                t.parent.as_ref().is_some_and(|p| parents.contains(p)) || parents.contains(&t.id);
            let overlap = title_keywords(&t.title)
                .into_iter()
                .filter(|w| keywords.contains(w))
                .count();
            let tier = if same_parent {
                0
            } else if overlap > 0 {
                1
            } else {
                2
            };
            (tier, overlap, t)
        })
        .collect();

    index.sort_by(|(tier_a, ov_a, a), (tier_b, ov_b, b)| {
        tier_a
            .cmp(tier_b)
            .then_with(|| ov_b.cmp(ov_a))
            .then_with(|| status_rank(a.status).cmp(&status_rank(b.status)))
            .then_with(|| b.updated_at.cmp(&a.updated_at))
            .then_with(|| a.id.cmp(&b.id))
    });
    index.truncate(MAX_VERDICT_INDEX);

    if index.is_empty() {
        return String::new();
    }
    let mut section = format!(
        "### Open/active board tasks index (up to {MAX_VERDICT_INDEX}, prioritized by parent & title overlap)\n"
    );
    for (_, _, t) in index {
        let parent_part = t
            .parent
            .as_ref()
            .map(|p| format!(" (parent={p})"))
            .unwrap_or_default();
        let repo_part = task_repo_tag(t.repo.as_deref());
        let line = format!(
            "{} [{} {}]{parent_part}{repo_part} {}\n",
            t.id,
            status_str(t.status),
            priority_str(t.priority),
            one_line(&t.title, 120),
        );
        if section.chars().count() + line.chars().count() > budget {
            break;
        }
        section.push_str(&line);
    }
    section
}

/// Writes task notes in chronological order, ALWAYS preserving every `decision` and `finding`
/// note (clipped at `MAX_KEY_NOTE_CHARS`, decoupled from the server's write ceiling) alongside
/// the most recent plain `note` entries that fit within `budget`. When older plain notes are
/// omitted or any note is clipped, emits an explicit pointer to `board show <id> --detailed`.
fn write_notes_preserving_key_kinds(
    out: &mut String,
    task_id: &TaskId,
    notes: &[Note],
    handles: &BTreeMap<String, String>,
    max_plain_notes: usize,
    budget: usize,
) -> bool {
    if notes.is_empty() {
        return false;
    }

    let is_key = |k: NoteKind| matches!(k, NoteKind::Decision | NoteKind::Finding);
    let mut keep = vec![false; notes.len()];
    let mut key_count = 0usize;
    for (idx, note) in notes.iter().enumerate() {
        if is_key(note.kind) {
            keep[idx] = true;
            key_count += 1;
        }
    }

    // Also include the newest `max_plain_notes` plain notes (preserving chronological order).
    let mut plain_kept = 0usize;
    for idx in (0..notes.len()).rev() {
        if !keep[idx] && plain_kept < max_plain_notes {
            keep[idx] = true;
            plain_kept += 1;
        }
    }

    // Format key notes first to see how much budget remains for plain notes.
    let mut formatted: Vec<(usize, bool, String)> = Vec::new();
    let mut key_chars = 0usize;
    let mut any_clipped = false;
    for (idx, note) in notes.iter().enumerate() {
        if !keep[idx] {
            continue;
        }
        let key = is_key(note.kind);
        let limit = if key {
            MAX_KEY_NOTE_CHARS
        } else {
            MAX_PLAIN_NOTE_CHARS
        };
        let (text, cut) = truncate_chars_flag(note.text.trim(), limit);
        any_clipped |= cut;
        let by = resolve_handle(handles, note.agent.as_str());
        let date = note.at.format("%Y-%m-%d %H:%MZ");
        let line = format!("- [{date} {} {by}] {text}\n", note_kind_str(note.kind));
        if key {
            key_chars += line.chars().count();
        }
        formatted.push((idx, key, line));
    }

    // If plain notes push past budget, drop the oldest plain notes first while keeping all
    // key (`decision`/`finding`) notes intact.
    let mut plain_budget = budget.saturating_sub(key_chars).saturating_sub(80);
    let mut final_include = vec![false; formatted.len()];
    for (pos, (_, key, _)) in formatted.iter().enumerate() {
        if *key {
            final_include[pos] = true;
        }
    }
    for (pos, (_, key, line)) in formatted.iter().enumerate().rev() {
        if !key {
            let len = line.chars().count();
            if len <= plain_budget {
                final_include[pos] = true;
                plain_budget -= len;
            }
        }
    }

    let shown = final_include.iter().filter(|&&b| b).count();
    let omitted = notes.len().saturating_sub(shown);
    let _ = writeln!(
        out,
        "Notes ({shown} shown of {}, all {key_count} decision/finding included):",
        notes.len()
    );
    for (pos, (_, _, line)) in formatted.into_iter().enumerate() {
        if final_include[pos] {
            out.push_str(&line);
        }
    }
    if omitted > 0 || any_clipped {
        let _ = writeln!(
            out,
            "(truncated: {omitted} older plain note(s) omitted; run `board show {task_id} --detailed` if needed)"
        );
        return true;
    }
    false
}

fn is_goal_review_note(note: &Note) -> bool {
    let trimmed = note.text.trim_start();
    trimmed
        .get(..12)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("goal review:"))
}

fn is_cut_dropped_note(note: &Note) -> bool {
    !board_proto::extract_dropped_verdict_cuts(&note.text).is_empty()
        || note.text.to_ascii_lowercase().contains("cut: dropped")
}

/// Clips a `cut: dropped` note to `max_chars` while keeping dropped `cut:` lines visible
/// even when they appear after a long `verdict:` preamble.
fn clip_cut_dropped_note_text(text: &str, max_chars: usize) -> (String, bool) {
    if text.chars().count() <= max_chars {
        return (text.to_owned(), false);
    }
    let mut cut_lines = board_proto::extract_dropped_verdict_cuts(text);
    if cut_lines.is_empty() {
        cut_lines = text
            .lines()
            .map(str::trim)
            .filter(|line| line.to_ascii_lowercase().contains("cut: dropped"))
            .map(str::to_owned)
            .collect();
    }
    if cut_lines.is_empty() {
        return truncate_chars_flag(text, max_chars);
    }
    let (plain_clip, _) = truncate_chars_flag(text, max_chars);
    if cut_lines.iter().all(|line| plain_clip.contains(line)) {
        return (plain_clip, true);
    }

    let cuts_joined = cut_lines.join("\n");
    let cuts_len = cuts_joined.chars().count();
    let sep = " … ";
    let sep_len = sep.chars().count();
    let first_line = text.lines().next().unwrap_or("").trim();
    if !first_line.is_empty() && first_line != cut_lines[0] && cuts_len + sep_len + 16 <= max_chars
    {
        let head_budget = max_chars - cuts_len - sep_len;
        let head: String = first_line.chars().take(head_budget).collect();
        let head = head.trim_end();
        return (format!("{head}{sep}{cuts_joined}"), true);
    }
    (truncate_chars_flag(&cuts_joined, max_chars).0, true)
}

/// Writes `Last finished task` notes for `RunKind::Goal` strictly within `budget` chars.
///
/// Unlike `write_notes_preserving_key_kinds` (used by Worker, Review, Verdict, and Triage
/// prepack where every decision/finding must remain visible), Goal prepack shares a strict
/// total budget across five sections (`GOAL_LAST_DONE_BUDGET` = 1,500 chars). When all
/// candidate notes fit unmodified within `budget`, they are rendered in chronological order.
/// Otherwise notes are prioritized for Goal review:
/// 0. `goal review:` notes (Step 2 idempotency)
/// 1. `cut: dropped` / dropped-cut verdict notes (Step 3 audit)
/// 2. Newest remaining `decision` note (e.g. final `review: pass`)
/// 3. Other `decision` / `finding` notes (newest first)
/// 4. Plain notes (newest first, up to `MAX_PLAIN_NOTES_BATCH`)
///
/// Essential notes (tiers 0–2) share the budget via water-filling so no single long note
/// can starve `goal review:` or `cut: dropped`; any clipped or omitted note emits an
/// explicit `board show <id> --detailed` pointer.
fn write_goal_last_done_notes(
    out: &mut String,
    task_id: &TaskId,
    notes: &[Note],
    handles: &BTreeMap<String, String>,
    budget: usize,
) {
    if notes.is_empty() || budget == 0 {
        return;
    }

    const MIN_NOTE_TEXT_CHARS: usize = 40;
    let is_key = |k: NoteKind| matches!(k, NoteKind::Decision | NoteKind::Finding);
    let key_count = notes.iter().filter(|n| is_key(n.kind)).count();

    struct GoalNote {
        idx: usize,
        tier: u8,
        key: bool,
        cut_dropped: bool,
        prefix: String,
        prefix_chars: usize,
        trimmed_text: String,
        capped_text: String,
        capped_clipped: bool,
        full_line_chars: usize,
        min_line_chars: usize,
    }

    // Identify the newest `Decision` note that is not already a `goal review:` or
    // `cut: dropped` note (typically the final `review: pass` or closing decision).
    let newest_decision_idx = notes
        .iter()
        .enumerate()
        .rev()
        .find(|(_, n)| {
            n.kind == NoteKind::Decision && !is_goal_review_note(n) && !is_cut_dropped_note(n)
        })
        .map(|(idx, _)| idx);

    // Keep all key notes, all `goal review:`/`cut: dropped` notes, plus the newest
    // `MAX_PLAIN_NOTES_BATCH` plain notes as candidates.
    let mut keep_candidate = vec![false; notes.len()];
    for (idx, note) in notes.iter().enumerate() {
        if is_key(note.kind) || is_goal_review_note(note) || is_cut_dropped_note(note) {
            keep_candidate[idx] = true;
        }
    }
    let mut plain_kept = 0usize;
    for idx in (0..notes.len()).rev() {
        if !keep_candidate[idx] && plain_kept < MAX_PLAIN_NOTES_BATCH {
            keep_candidate[idx] = true;
            plain_kept += 1;
        }
    }

    let mut candidates: Vec<GoalNote> = Vec::new();
    for (idx, note) in notes.iter().enumerate() {
        if !keep_candidate[idx] {
            continue;
        }
        let goal_review = is_goal_review_note(note);
        let cut_dropped = is_cut_dropped_note(note);
        let key = is_key(note.kind);
        let tier = if goal_review {
            0
        } else if cut_dropped {
            1
        } else if newest_decision_idx == Some(idx) {
            2
        } else if key {
            3
        } else {
            4
        };
        let by = resolve_handle(handles, note.agent.as_str());
        let date = note.at.format("%Y-%m-%d %H:%MZ");
        let prefix = format!("- [{date} {} {by}] ", note_kind_str(note.kind));
        let prefix_chars = prefix.chars().count();
        let trimmed_text = note.text.trim().to_owned();
        let cap = if key || goal_review || cut_dropped {
            MAX_KEY_NOTE_CHARS
        } else {
            MAX_PLAIN_NOTE_CHARS
        };
        let (capped_text, capped_clipped) = if cut_dropped && tier == 1 {
            clip_cut_dropped_note_text(&trimmed_text, cap)
        } else {
            truncate_chars_flag(&trimmed_text, cap)
        };
        let full_line_chars = prefix_chars + capped_text.chars().count() + 1;
        let min_line_chars = full_line_chars.min(prefix_chars + MIN_NOTE_TEXT_CHARS + 1);
        candidates.push(GoalNote {
            idx,
            tier,
            key,
            cut_dropped,
            prefix,
            prefix_chars,
            trimmed_text,
            capped_text,
            capped_clipped,
            full_line_chars,
            min_line_chars,
        });
    }

    let format_header = |shown: usize, key_shown: usize| -> String {
        if key_shown == key_count {
            format!(
                "Notes ({shown} shown of {}, all {key_count} decision/finding included):\n",
                notes.len()
            )
        } else {
            format!(
                "Notes ({shown} shown of {}, {key_shown}/{key_count} decision/finding included):\n",
                notes.len()
            )
        }
    };
    let format_footer = |omitted: usize| -> String {
        if omitted > 0 {
            format!(
                "(truncated: {omitted} note(s) omitted; run `board show {task_id} --detailed` if needed)\n"
            )
        } else {
            format!(
                "(truncated: note(s) clipped; run `board show {task_id} --detailed` if needed)\n"
            )
        }
    };

    // Fast path: all candidates fit unmodified within `budget`.
    let all_key_shown = candidates.iter().filter(|c| c.key).count();
    let all_omitted = notes.len().saturating_sub(candidates.len());
    let all_any_clipped = candidates.iter().any(|c| c.capped_clipped);
    let fast_header = format_header(candidates.len(), all_key_shown);
    let fast_footer = if all_omitted > 0 || all_any_clipped {
        format_footer(all_omitted)
    } else {
        String::new()
    };
    let fast_total = fast_header.chars().count()
        + candidates.iter().map(|c| c.full_line_chars).sum::<usize>()
        + fast_footer.chars().count();
    if fast_total <= budget {
        out.push_str(&fast_header);
        for c in &candidates {
            out.push_str(&c.prefix);
            out.push_str(&c.capped_text);
            out.push('\n');
        }
        out.push_str(&fast_footer);
        return;
    }

    // Bounded path: reserve exact upper-bound space for header and truncation footer.
    let n = notes.len();
    let max_header_chars =
        format!("Notes ({n} shown of {n}, all {key_count} decision/finding included):\n")
            .chars()
            .count()
            .max(
                format!(
                    "Notes ({n} shown of {n}, {key_count}/{key_count} decision/finding included):\n"
                )
                .chars()
                .count(),
            );
    let max_footer_chars = format_footer(n)
        .chars()
        .count()
        .max(format_footer(0).chars().count());
    let overhead = max_header_chars + max_footer_chars;
    if budget <= overhead {
        let header = format_header(0, 0);
        let footer = format_footer(n);
        if header.chars().count() + footer.chars().count() <= budget {
            out.push_str(&header);
            out.push_str(&footer);
        }
        return;
    }
    let body_budget = budget - overhead;

    // Priority order: lower tier first, then newer note (higher `idx`) first.
    let mut order: Vec<usize> = (0..candidates.len()).collect();
    order.sort_by(|&a, &b| {
        candidates[a]
            .tier
            .cmp(&candidates[b].tier)
            .then_with(|| candidates[b].idx.cmp(&candidates[a].idx))
    });

    // 1. Reserve minimum space for essential notes (tiers 0..=2) so a single long note
    //    never starves `goal review:`, `cut: dropped`, or the newest decision.
    let mut alloc = vec![0usize; candidates.len()];
    let mut essential: Vec<usize> = Vec::new();
    let mut used = 0usize;
    for &pos in &order {
        if candidates[pos].tier > 2 {
            continue;
        }
        let min_len = candidates[pos].min_line_chars;
        if used + min_len <= body_budget {
            alloc[pos] = min_len;
            used += min_len;
            essential.push(pos);
        }
    }

    // 2. Water-fill remaining budget across essential notes that still want more chars.
    let mut remaining = body_budget.saturating_sub(used);
    while remaining > 0 {
        let hungry: Vec<usize> = essential
            .iter()
            .copied()
            .filter(|&pos| alloc[pos] < candidates[pos].full_line_chars)
            .collect();
        if hungry.is_empty() {
            break;
        }
        let share = (remaining / hungry.len()).max(1);
        for pos in hungry {
            if remaining == 0 {
                break;
            }
            let need = candidates[pos].full_line_chars - alloc[pos];
            let give = need.min(share).min(remaining);
            alloc[pos] += give;
            remaining -= give;
        }
    }

    // 3. Spend any leftover budget on remaining key notes (tier 3) and plain notes (tier 4).
    for &pos in &order {
        if candidates[pos].tier <= 2 || remaining == 0 {
            continue;
        }
        let c = &candidates[pos];
        if c.full_line_chars <= remaining {
            alloc[pos] = c.full_line_chars;
            remaining -= c.full_line_chars;
        } else if (c.tier == 3 || alloc.iter().all(|&a| a == 0)) && remaining >= c.min_line_chars {
            alloc[pos] = remaining;
            break;
        }
    }

    // Emit selected notes in chronological order (candidates are already sorted by `idx`).
    let mut lines: Vec<String> = Vec::new();
    let mut key_shown = 0usize;
    let mut any_clipped = false;
    for (pos, c) in candidates.iter().enumerate() {
        let limit = alloc[pos];
        if limit == 0 {
            continue;
        }
        if c.key {
            key_shown += 1;
        }
        let text_budget = limit.saturating_sub(c.prefix_chars + 1);
        let (text, clipped) = if limit >= c.full_line_chars {
            (c.capped_text.clone(), c.capped_clipped)
        } else if c.cut_dropped && c.tier == 1 {
            clip_cut_dropped_note_text(&c.trimmed_text, text_budget)
        } else {
            truncate_chars_flag(&c.trimmed_text, text_budget)
        };
        any_clipped |= clipped;
        lines.push(format!("{}{text}\n", c.prefix));
    }

    let shown = lines.len();
    let omitted = notes.len().saturating_sub(shown);
    out.push_str(&format_header(shown, key_shown));
    for line in lines {
        out.push_str(&line);
    }
    if omitted > 0 || any_clipped {
        out.push_str(&format_footer(omitted));
    }
}

fn resolve_handle<'a>(handles: &'a BTreeMap<String, String>, agent: &'a str) -> &'a str {
    handles.get(agent).map(String::as_str).unwrap_or(agent)
}

fn title_keywords(title: &str) -> BTreeSet<String> {
    const STOPWORDS: &[&str] = &[
        "the", "and", "for", "with", "from", "that", "this", "when", "into", "only", "after",
        "before", "about", "under", "over", "without", "instead",
    ];
    title
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .map(|w| w.to_ascii_lowercase())
        .filter(|w| w.len() >= 3 && !STOPWORDS.contains(&w.as_str()))
        .collect()
}

fn status_rank(status: TaskStatus) -> u8 {
    match status {
        TaskStatus::Doing => 0,
        TaskStatus::Review => 1,
        TaskStatus::Open => 2,
        TaskStatus::Blocked => 3,
        TaskStatus::Done | TaskStatus::Dropped => 4,
    }
}

fn goal_status_rank(status: TaskStatus) -> u8 {
    match status {
        TaskStatus::Doing => 0,
        TaskStatus::Review => 1,
        TaskStatus::Blocked => 2,
        TaskStatus::Open => 3,
        TaskStatus::Done | TaskStatus::Dropped => 4,
    }
}

fn status_str(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Open => "open",
        TaskStatus::Doing => "doing",
        TaskStatus::Review => "review",
        TaskStatus::Blocked => "blocked",
        TaskStatus::Done => "done",
        TaskStatus::Dropped => "dropped",
    }
}

fn priority_str(priority: Priority) -> &'static str {
    match priority {
        Priority::P1 => "p1",
        Priority::P2 => "p2",
        Priority::P3 => "p3",
    }
}

fn note_kind_str(kind: NoteKind) -> &'static str {
    match kind {
        NoteKind::Note => "note",
        NoteKind::Finding => "finding",
        NoteKind::Decision => "decision",
        NoteKind::Feedback => "feedback",
    }
}

fn feedback_source_str(source: FeedbackSource) -> &'static str {
    match source {
        FeedbackSource::Agent => "agent",
        FeedbackSource::Capture => "capture",
        FeedbackSource::Signal => "signal",
    }
}

fn feedback_activity_str(activity: FeedbackActivity) -> &'static str {
    match activity {
        FeedbackActivity::Explore => "explore",
        FeedbackActivity::Research => "research",
        FeedbackActivity::Design => "design",
        FeedbackActivity::Plan => "plan",
        FeedbackActivity::Build => "build",
        FeedbackActivity::Verify => "verify",
        FeedbackActivity::Review => "review",
        FeedbackActivity::Operate => "operate",
        FeedbackActivity::Other => "other",
        FeedbackActivity::Unknown => "unknown",
    }
}

fn resolution_str(kind: ResolutionKind) -> &'static str {
    match kind {
        ResolutionKind::Routed => "routed",
        ResolutionKind::Duplicate => "duplicate",
        ResolutionKind::Forwarded => "forwarded",
        ResolutionKind::Declined => "declined",
        ResolutionKind::Fixed => "fixed",
        ResolutionKind::Unknown => "unknown",
    }
}

fn format_board_repos_line(repos: &[String]) -> Option<String> {
    let clean: Vec<String> = repos
        .iter()
        .map(|r| one_line(r, 120))
        .filter(|r| !r.is_empty())
        .collect();
    if clean.len() <= 1 {
        return None;
    }
    let prefix = "repos: ";
    let joined = clean.join(", ");
    let (bounded, _) = truncate_chars_flag(
        &joined,
        BOARD_REPOS_LINE_BUDGET.saturating_sub(prefix.len()),
    );
    Some(format!("{prefix}{bounded}"))
}

fn format_task_requires_line(requires: &[String]) -> Option<String> {
    let clean: Vec<String> = requires
        .iter()
        .map(|r| one_line(r, 64))
        .filter(|r| !r.is_empty())
        .collect();
    if clean.is_empty() {
        return None;
    }
    let prefix = "requires: ";
    let joined = clean.join(", ");
    let (bounded, _) = truncate_chars_flag(
        &joined,
        TASK_REQUIRES_LINE_BUDGET.saturating_sub(prefix.len()),
    );
    Some(format!("{prefix}{bounded}"))
}

fn task_repo_tag(repo: Option<&str>) -> String {
    repo.map(|r| one_line(r, 120))
        .filter(|r| !r.is_empty())
        .map(|r| format!(" repo={r}"))
        .unwrap_or_default()
}

fn curate_task_repo_col(repo: Option<&str>) -> String {
    repo.map(|r| one_line(r, 120))
        .filter(|r| !r.is_empty())
        .map(|r| format!(" | repo={r}"))
        .unwrap_or_default()
}

fn one_line(text: &str, max_chars: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars_flag(&flat, max_chars).0
}

fn truncate_chars_flag(text: &str, max_chars: usize) -> (String, bool) {
    if text.chars().count() <= max_chars {
        return (text.to_owned(), false);
    }
    let mut cut: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    cut.push('…');
    (cut, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use board_proto::{AgentId, ChildTask, Feedback, FeedbackResolution, Timestamp};

    fn ts(raw: &str) -> Timestamp {
        raw.parse().unwrap()
    }

    fn make_task(id: &str, title: &str, status: TaskStatus) -> Task {
        let task_id: TaskId = id.parse().unwrap();
        let board = task_id.board().clone();
        Task {
            id: task_id,
            board,
            parent: None,
            title: title.to_owned(),
            body: String::new(),
            acceptance: String::new(),
            status,
            priority: Priority::P2,
            rank: None,
            blocked_reason: None,
            owner: None,
            owner_stale: false,
            blockers: Vec::new(),
            ready: status == TaskStatus::Open,
            blockers_closed: false,
            proposal: false,
            is_proposal: None,
            not_before: None,
            auto: true,
            created_by: "t3:creator".parse::<AgentId>().unwrap(),
            version: 1,
            created_at: ts("2026-11-24T10:00:00Z"),
            updated_at: ts("2026-11-24T10:00:00Z"),
            feedback: None,
            summary: None,
            child_count: 0,
            owner_handle: None,
            snippet: None,
            any_word: false,
            dropped_words: Vec::new(),
            partial_matches: 0,
            partial_match_boards: Vec::new(),
            repo: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            cooled_at: None,
            ready_at: None,
            report_count: 0,
            effective_priority: None,
            expedited: false,
            wait_for_device: None,
            claim_held: None,
        }
    }

    fn make_detail(task: Task, notes: Vec<Note>, children: Vec<ChildTask>) -> TaskDetail {
        TaskDetail {
            task,
            notes,
            evidence: Vec::new(),
            blocks: Vec::new(),
            children: children.iter().map(|c| c.id.clone()).collect(),
            child_tasks: children,
            asks: Vec::new(),
            history: Vec::new(),
            handles: BTreeMap::from([("t3:creator".to_owned(), "t3:crea".to_owned())]),
        }
    }

    #[test]
    fn triage_context_packs_items_same_about_candidates_and_matching_setups() {
        let mut target = make_task(
            "board-feedback-100",
            "Board MCP fails with no agent id",
            TaskStatus::Open,
        );
        target.body = "Detailed report body".to_owned();
        target.feedback = Some(Feedback {
            about: "board".to_owned(),
            activity: Some(FeedbackActivity::Review),
            source: FeedbackSource::Agent,
            signature: "board:no-agent-id".to_owned(),
            reports: 3,
            reporters: vec!["t3:creator".parse().unwrap()],
            last_reported_at: ts("2026-11-24T12:00:00Z"),
            resolution: None,
            recurs: Some("board-feedback-50".parse().unwrap()),
        });

        let mut cand_same = make_task(
            "board-feedback-90",
            "Earlier board MCP identity issue",
            TaskStatus::Done,
        );
        cand_same.updated_at = ts("2026-11-24T11:00:00Z");
        cand_same.feedback = Some(Feedback {
            about: "board".to_owned(),
            activity: None,
            source: FeedbackSource::Agent,
            signature: "board:earlier".to_owned(),
            reports: 5,
            reporters: Vec::new(),
            last_reported_at: ts("2026-11-24T11:00:00Z"),
            resolution: Some(FeedbackResolution {
                kind: ResolutionKind::Routed,
                task: Some("agent-board-694".parse().unwrap()),
                reason: None,
                at: ts("2026-11-24T11:00:00Z"),
                by: "t3:judge".to_owned(),
            }),
            recurs: None,
        });

        let mut cand_other =
            make_task("board-feedback-91", "Unrelated git issue", TaskStatus::Open);
        cand_other.feedback = Some(Feedback {
            about: "git".to_owned(),
            activity: None,
            source: FeedbackSource::Agent,
            signature: "git:other".to_owned(),
            reports: 1,
            reporters: Vec::new(),
            last_reported_at: ts("2026-11-24T11:30:00Z"),
            resolution: None,
            recurs: None,
        });

        let setups = r#"
[[setup]]
id = "board"
title = "Work board"
owner = { repo = "github.com/example/agent-board", board = "agent-board" }
channel = "board"
change = "Open a PR on agent-board"
verify = ["cargo test"]

[[setup]]
id = "git"
title = "Git settings"
owner = { repo = "github.com/example/dotfiles", board = "dotfiles" }
channel = "board"
"#;

        let text = format_triage_context(
            &[make_detail(target, Vec::new(), Vec::new())],
            &[cand_same, cand_other],
            Some(setups),
        );
        assert!(text.contains("board-feedback-100 [p2] (open)"), "{text}");
        assert!(
            text.contains("about: board | source: agent | reports: 3"),
            "{text}"
        );
        assert!(text.contains("recurs: board-feedback-50"), "{text}");
        assert!(
            text.contains("board-feedback-90 [done/routed->agent-board-694] board:"),
            "{text}"
        );
        assert!(!text.contains("board-feedback-91"), "{text}");
        assert!(
            text.contains("- board: Work board | channel=board | board=agent-board"),
            "{text}"
        );
        assert!(!text.contains("- git:"), "{text}");
    }

    #[test]
    fn triage_batch_preserves_all_items_candidates_and_setups_under_budget() {
        let mut details = Vec::new();
        for i in 1..=5 {
            let mut t = make_task(
                &format!("board-feedback-20{i}"),
                &format!("Batch item {i}"),
                TaskStatus::Open,
            );
            t.body = "B".repeat(3_500);
            t.feedback = Some(Feedback {
                about: "board".to_owned(),
                activity: None,
                source: FeedbackSource::Agent,
                signature: format!("board:sig-{i}"),
                reports: 1,
                reporters: Vec::new(),
                last_reported_at: ts("2026-11-24T12:00:00Z"),
                resolution: None,
                recurs: None,
            });
            details.push(make_detail(t, Vec::new(), Vec::new()));
        }
        let mut cand = make_task("board-feedback-199", "Existing duplicate", TaskStatus::Open);
        cand.feedback = Some(Feedback {
            about: "board".to_owned(),
            activity: None,
            source: FeedbackSource::Agent,
            signature: "board:existing".to_owned(),
            reports: 2,
            reporters: Vec::new(),
            last_reported_at: ts("2026-11-24T11:00:00Z"),
            resolution: None,
            recurs: None,
        });
        let setups = r#"
[[setup]]
id = "board"
title = "Work board"
owner = { repo = "github.com/example/agent-board", board = "agent-board" }
channel = "board"
"#;
        let text = format_triage_context(&details, &[cand], Some(setups));
        assert!(
            text.chars().count() < crate::brief::PREPACKED_CONTEXT_CHARS_MAX,
            "5-item batch must fit under PREPACKED_CONTEXT_CHARS_MAX, got {}",
            text.chars().count()
        );
        for i in 1..=5 {
            assert!(text.contains(&format!("board-feedback-20{i}")), "{text}");
        }
        assert!(text.contains("board-feedback-199"), "{text}");
        assert!(text.contains("- board: Work board"), "{text}");
    }

    #[test]
    fn verdict_context_prioritizes_same_parent_and_title_overlap_and_caps_at_30() {
        let mut prop = make_task(
            "factory-10",
            "Add scheduler debounce window for triage",
            TaskStatus::Open,
        );
        prop.parent = Some("factory-1".parse().unwrap());
        prop.body = "Proposal: coalesce rapid triage triggers.".to_owned();
        prop.acceptance = "Tests pass".to_owned();

        let mut same_parent = make_task("factory-2", "Unrelated sibling", TaskStatus::Open);
        same_parent.parent = Some("factory-1".parse().unwrap());

        let mut overlap = make_task(
            "factory-3",
            "Tune triage debounce timing",
            TaskStatus::Doing,
        );
        overlap.updated_at = ts("2026-11-24T09:00:00Z");

        let mut board_tasks = vec![prop.clone(), same_parent, overlap];
        for i in 20..60 {
            board_tasks.push(make_task(
                &format!("factory-{i}"),
                &format!("Generic unrelated task {i}"),
                TaskStatus::Open,
            ));
        }

        let text = format_verdict_context(
            "Keep board latency under 1s and minimize token waste.",
            &[],
            &[make_detail(prop, Vec::new(), Vec::new())],
            &board_tasks,
        );
        assert!(
            text.contains("### Board goal\nKeep board latency under 1s and minimize token waste."),
            "{text}"
        );
        assert!(
            text.contains("factory-10 [p2] proposer=t3:crea parent=factory-1"),
            "{text}"
        );
        assert!(
            text.contains("Proposal: coalesce rapid triage triggers."),
            "{text}"
        );
        let idx_pos_sibling = text.find("factory-2 [open p2] (parent=factory-1)").unwrap();
        let idx_pos_overlap = text.find("factory-3 [doing p2]").unwrap();
        let idx_pos_generic = text.find("factory-20 [open p2]").unwrap();
        assert!(idx_pos_sibling < idx_pos_overlap && idx_pos_overlap < idx_pos_generic);
        // Excluded target proposal itself from index and capped at 30 rows.
        let index_section = text
            .split("### Open/active board tasks index")
            .nth(1)
            .unwrap();
        let row_count = index_section
            .lines()
            .filter(|l| l.starts_with("factory-"))
            .count();
        assert_eq!(row_count, MAX_VERDICT_INDEX);
        assert!(!index_section.contains("factory-10 "));
    }

    #[test]
    fn review_context_preserves_every_old_decision_and_finding_note_and_children() {
        let mut task = make_task("factory-7", "Implement token telemetry", TaskStatus::Review);
        task.owner = Some("t3:creator".parse().unwrap());
        task.body = "Full implementation details.".to_owned();
        task.acceptance = "cargo test passes\nmetrics emitted".to_owned();

        let mut notes = vec![
            Note {
                id: 1,
                task: task.id.clone(),
                agent: "t3:creator".parse().unwrap(),
                kind: NoteKind::Finding,
                text: "EARLIEST_FINDING: must not be dropped".to_owned(),
                at: ts("2026-11-24T10:00:00Z"),
            },
            Note {
                id: 2,
                task: task.id.clone(),
                agent: "t3:creator".parse().unwrap(),
                kind: NoteKind::Decision,
                text: "review: fail — earliest failure count matters".to_owned(),
                at: ts("2026-11-24T10:05:00Z"),
            },
        ];
        for i in 3..=16 {
            notes.push(Note {
                id: i,
                task: task.id.clone(),
                agent: "t3:creator".parse().unwrap(),
                kind: NoteKind::Note,
                text: format!("Plain progress note #{i}"),
                at: ts("2026-11-24T11:00:00Z"),
            });
        }
        let child = ChildTask {
            id: "factory-8".parse().unwrap(),
            title: "Deploy after merge".to_owned(),
            status: TaskStatus::Open,
            ready: true,
            owner: None,
            owner_stale: false,
        };

        let text = format_review_context(&make_detail(task, notes, vec![child]));
        assert!(
            text.contains("factory-7 [p2] (review) owner=t3:crea"),
            "{text}"
        );
        assert!(
            text.contains("EARLIEST_FINDING: must not be dropped"),
            "{text}"
        );
        assert!(
            text.contains("review: fail — earliest failure count matters"),
            "{text}"
        );
        assert!(text.contains("Plain progress note #16"), "{text}");
        assert!(text.contains("board show factory-7 --detailed"), "{text}");
        assert!(
            text.contains("- factory-8 [open] Deploy after merge"),
            "{text}"
        );
    }

    #[test]
    fn worker_context_packs_body_acceptance_notes_blockers_and_branch() {
        let mut task = make_task("factory-42", "Optimize hook path", TaskStatus::Open);
        task.body = "Remove slow round-trip on PreInvocation.".to_owned();
        task.acceptance = "cargo test --workspace passes".to_owned();
        task.blockers = vec!["factory-40".parse().unwrap()];
        let notes = vec![Note {
            id: 1,
            task: task.id.clone(),
            agent: "t3:creator".parse().unwrap(),
            kind: NoteKind::Finding,
            text: "Must keep halt semantics intact".to_owned(),
            at: ts("2026-11-24T10:00:00Z"),
        }];
        let text = format_worker_context(
            &make_detail(task, notes, Vec::new()),
            Some("task/factory-42"),
            Some("github.com/example/agent-board"),
        );
        assert!(
            text.contains("factory-42 [p2] (open) Optimize hook path"),
            "{text}"
        );
        assert!(
            text.contains("repo: github.com/example/agent-board"),
            "{text}"
        );
        assert!(text.contains("branch: task/factory-42"), "{text}");
        assert!(text.contains("blockers: factory-40"), "{text}");
        assert!(
            text.contains("Remove slow round-trip on PreInvocation."),
            "{text}"
        );
        assert!(text.contains("cargo test --workspace passes"), "{text}");
        assert!(text.contains("Must keep halt semantics intact"), "{text}");
        assert!(
            text.contains("prepack: complete (full body, acceptance, and all 1 note(s) included — do not run `board show factory-42`)"),
            "{text}"
        );
    }

    #[test]
    fn worker_context_omits_complete_marker_when_body_or_notes_truncated() {
        let mut task = make_task("factory-43", "Long task", TaskStatus::Open);
        task.body = "x".repeat(WORKER_BODY_BUDGET + 50);
        let text = format_worker_context(&make_detail(task, Vec::new(), Vec::new()), None, None);
        assert!(!text.contains("prepack: complete"), "{text}");
        assert!(text.contains("body/acceptance truncated"), "{text}");

        let task2 = make_task("factory-44", "Many notes", TaskStatus::Open);
        let notes: Vec<Note> = (1..=(MAX_PLAIN_NOTES_REVIEW as i64 + 2))
            .map(|i| Note {
                id: i,
                task: task2.id.clone(),
                agent: "t3:worker".parse().unwrap(),
                kind: NoteKind::Note,
                text: format!("plain note {i}"),
                at: ts("2026-11-24T10:00:00Z"),
            })
            .collect();
        let text2 = format_worker_context(&make_detail(task2, notes, Vec::new()), None, None);
        assert!(!text2.contains("prepack: complete"), "{text2}");
        assert!(text2.contains("older plain note(s) omitted"), "{text2}");

        // Non-empty asks (e.g. answered user ask) must suppress `prepack: complete` so the
        // worker still fetches full ask/answer history via `board show`.
        let task3 = make_task("factory-45", "Task with ask", TaskStatus::Open);
        let mut detail3 = make_detail(task3, Vec::new(), Vec::new());
        detail3.asks.push(board_proto::Ask {
            id: 1,
            board: "factory".parse().unwrap(),
            task: Some(detail3.task.id.clone()),
            agent: "t3:worker".parse().unwrap(),
            kind: board_proto::AskKind::Decision,
            question: "Which option?".to_owned(),
            options: vec!["A".to_owned(), "B".to_owned()],
            status: board_proto::AskStatus::Answered,
            answer: Some("A".to_owned()),
            answered_via: Some("cli".to_owned()),
            created_at: ts("2026-11-24T10:00:00Z"),
            answered_at: Some(ts("2026-11-24T10:05:00Z")),
            change: None,
            task_change: None,
        });
        let text3 = format_worker_context(&detail3, None, None);
        assert!(!text3.contains("prepack: complete"), "{text3}");

        // Truncated children list must also suppress `prepack: complete`.
        let task4 = make_task("factory-46", "Parent with many children", TaskStatus::Open);
        let mut detail4 = make_detail(task4, Vec::new(), Vec::new());
        detail4.child_tasks = (1..=30)
            .map(|i| board_proto::ChildTask {
                id: format!("factory-{}", 100 + i).parse().unwrap(),
                title: format!("Child task with a moderately descriptive title number {i}"),
                status: TaskStatus::Open,
                ready: true,
                owner: None,
                owner_stale: false,
            })
            .collect();
        let text4 = format_worker_context(&detail4, None, None);
        assert!(!text4.contains("prepack: complete"), "{text4}");
        assert!(text4.contains("more children"), "{text4}");
    }

    #[test]
    fn review_context_with_pr_packs_metadata_stat_and_bounds_diff_to_24kb() {
        let mut task = make_task("factory-9", "Add prepacking", TaskStatus::Review);
        // Stress worst-case body + notes + stat + 24 KiB diff so we verify the closing fence
        // and truncation notice always fit inside `REVIEW_PREPACKED_CONTEXT_CHARS_MAX`.
        task.body = "B".repeat(2_500);
        task.acceptance = "A".repeat(1_400);
        let notes: Vec<Note> = (1..=8)
            .map(|i| Note {
                id: i,
                task: task.id.clone(),
                agent: "t3:creator".parse().unwrap(),
                kind: NoteKind::Finding,
                text: "F".repeat(750),
                at: ts("2026-11-24T10:00:00Z"),
            })
            .collect();
        let pr = PullRequest {
            url: "https://github.com/o/r/pull/99".to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-9".to_owned(),
            head_oid: "deadbeef1234567890".to_owned(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned(), "web".to_owned()],
            billing_refused_checks: Vec::new(),
        };
        let stat = " src/lib.rs | 10 +++++-----\n".repeat(120);
        let huge_diff = "diff --git a/a.rs b/a.rs\n".to_owned() + &"+🔥line\n".repeat(6_000);
        assert!(huge_diff.len() > REVIEW_DIFF_MAX_BYTES);

        let text = format_review_context_with_pr(
            &make_detail(task.clone(), notes, Vec::new()),
            Some(&pr),
            Some(&stat),
            Some(&huge_diff),
        );
        assert!(
            text.contains("url: https://github.com/o/r/pull/99"),
            "{text}"
        );
        assert!(text.contains("headRefOid: deadbeef1234567890"), "{text}");
        assert!(text.contains("checks: passed (rust, web)"), "{text}");
        assert!(
            text.contains("ci_verified_head: deadbeef1234567890 | passed_checks: rust, web"),
            "green CI on exact headRefOid must be clearly surfaced: {text}"
        );
        assert!(text.contains("#### Diff stat"), "{text}");
        assert!(text.contains("#### Unified diff"), "{text}");
        assert!(
            text.contains("unified diff truncated at 24 KiB"),
            "oversized diff must note truncation: {text}"
        );
        let wrapped = crate::brief::append_prepacked_context_with_limit(
            String::new(),
            &text,
            crate::brief::REVIEW_PREPACKED_CONTEXT_CHARS_MAX,
        );
        assert!(
            wrapped.contains("\n```\n(unified diff truncated at 24 KiB;"),
            "outer wrapper must preserve closing diff fence and truncation notice"
        );
        assert!(
            wrapped.chars().count() <= crate::brief::REVIEW_PREPACKED_CONTEXT_CHARS_MAX,
            "got {} chars",
            wrapped.chars().count()
        );

        // Empty `passed_checks` must NOT report `checks: passed` so reviewers still verify locally.
        let mut pr_no_ci = pr.clone();
        pr_no_ci.passed_checks.clear();
        let no_ci_text = format_review_context_with_pr(
            &make_detail(task, Vec::new(), Vec::new()),
            Some(&pr_no_ci),
            None,
            None,
        );
        assert!(
            no_ci_text.contains("checks: none (no passing CI checks reported)"),
            "{no_ci_text}"
        );
        assert!(
            !no_ci_text.contains("ci_verified_head:"),
            "empty passed_checks must not emit ci_verified_head: {no_ci_text}"
        );
    }

    #[test]
    fn goal_context_packs_goal_counts_recent_done_and_open_tasks() {
        let mut board = Board {
            slug: "factory".parse().unwrap(),
            title: "Factory".to_owned(),
            goal: "Ship zero-waste autopilot runtime.".to_owned(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".to_owned()],
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 2,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: None,
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts {
                open: 2,
                doing: 0,
                blocked: 1,
                review: 0,
                done: 12,
                dropped: 1,
                ready: 1,
                ready_auto: Some(0),
            },
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-11-01T00:00:00Z"),
            updated_at: ts("2026-11-24T12:00:00Z"),
        };
        let mut done_a = make_task("factory-10", "Older done", TaskStatus::Done);
        done_a.updated_at = ts("2026-11-23T10:00:00Z");
        let mut done_b = make_task("factory-11", "Middle done", TaskStatus::Done);
        done_b.updated_at = ts("2026-11-24T10:00:00Z");
        done_b.summary = Some("Merged PR #41".to_owned());
        let mut done_c = make_task("factory-12", "Newest done", TaskStatus::Done);
        done_c.updated_at = ts("2026-11-24T12:00:00Z");
        done_c.summary = Some("Merged PR #42".to_owned());
        let mut open_blocked = make_task("factory-13", "Waiting on user", TaskStatus::Blocked);
        open_blocked.blocked_reason = Some("Needs API key rotation decision".to_owned());
        board.counts.blocked = 1;

        let mut last_done_detail = TaskDetail {
            task: done_c.clone(),
            notes: vec![Note {
                id: 1,
                task: done_c.id.clone(),
                agent: "t3:judge".parse().unwrap(),
                kind: NoteKind::Decision,
                text: "goal review: no new tasks needed".to_owned(),
                at: ts("2026-11-24T12:05:00Z"),
            }],
            evidence: Vec::new(),
            blocks: Vec::new(),
            history: Vec::new(),
            children: Vec::new(),
            child_tasks: Vec::new(),
            asks: Vec::new(),
            handles: BTreeMap::new(),
        };
        let text = format_goal_context(
            &board,
            Some(&last_done_detail),
            &[done_a, done_b, done_c],
            &[open_blocked],
        );
        assert!(
            text.contains("### Board goal\nShip zero-waste autopilot runtime."),
            "{text}"
        );
        assert!(
            text.contains("### Last finished task (factory-12)"),
            "{text}"
        );
        assert!(text.contains("goal review: no new tasks needed"), "{text}");
        assert!(
            text.contains("open 2 · doing 0 · blocked 1 · review 0 · done 12 · ready 1 (auto 0)"),
            "{text}"
        );
        // `last_done` (factory-12) is not duplicated inside Recently finished tasks.
        assert!(
            !text.contains("- factory-12 [p2] Newest done"),
            "last_done should not be duplicated in recently finished list: {text}"
        );
        let pos_b = text
            .find("factory-11 [p2] Middle done — Merged PR #41")
            .unwrap();
        let pos_a = text.find("factory-10 [p2] Older done").unwrap();
        assert!(pos_b < pos_a, "newest done task must appear first: {text}");
        assert!(
            text.contains(
                "factory-13 [blocked p2] Waiting on user — Needs API key rotation decision"
            ),
            "{text}"
        );
        assert!(
            text.chars().count() <= SOFT_TOTAL_BUDGET,
            "goal prepack should stay inside SOFT_TOTAL_BUDGET"
        );

        // Even with >25 done tasks where a lower-numbered task finished last, the explicit
        // `last_done` section names that exact task with its notes at the top.
        let mut many_done: Vec<Task> = (1..=30)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Task {n}"),
                    TaskStatus::Done,
                );
                t.updated_at = ts("2026-11-24T00:00:00Z") + TimeDelta::minutes(n);
                t
            })
            .collect();
        many_done[4].updated_at = ts("2026-11-24T12:00:00Z"); // factory-5 finished last
        last_done_detail.task = many_done[4].clone();
        last_done_detail.notes.clear();
        let many_text = format_goal_context(&board, Some(&last_done_detail), &many_done, &[]);
        assert!(
            many_text.contains("### Last finished task (factory-5)"),
            "{many_text}"
        );
    }

    #[tokio::test]
    async fn collect_review_git_diff_reads_stat_and_unified_diff_from_real_repo() {
        let dir = tempfile::tempdir().unwrap();
        let origin = dir.path().join("origin.git");
        let work = dir.path().join("work");
        let run_git = |cwd: &Path, args: &[&str]| {
            let status = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .expect("git");
            assert!(
                status.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&status.stderr)
            );
            String::from_utf8_lossy(&status.stdout).trim().to_owned()
        };
        std::fs::create_dir_all(&origin).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        run_git(&origin, &["init", "--bare", "-b", "main"]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("hello.txt"), "one\n").unwrap();
        run_git(&work, &["add", "hello.txt"]);
        run_git(&work, &["commit", "-m", "init"]);
        run_git(&work, &["push", "-u", "origin", "main"]);

        run_git(&work, &["checkout", "-b", "task/factory-9"]);
        std::fs::write(work.join("hello.txt"), "one\ntwo\n").unwrap();
        run_git(&work, &["commit", "-am", "add two"]);
        let head_oid = run_git(&work, &["rev-parse", "HEAD"]);
        run_git(&work, &["push", "-u", "origin", "task/factory-9"]);
        run_git(&work, &["checkout", "main"]);

        let pr = PullRequest {
            url: "https://github.com/o/r/pull/9".to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-9".to_owned(),
            head_oid,
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Clean,
            draft_mergeable: false,
            review_decision: ReviewDecision::None,
            checks: Checks::Passed,
            passed_checks: vec!["rust".to_owned()],
            billing_refused_checks: Vec::new(),
        };
        let (stat, diff) =
            collect_review_git_diff(&work, Some(&pr), Some("origin/task/factory-9")).await;
        let stat = stat.expect("diff stat");
        let diff = diff.expect("unified diff");
        assert!(stat.contains("hello.txt"), "{stat}");
        assert!(diff.contains("+two"), "{diff}");

        let details =
            collect_review_git_diff_details(&work, Some(&pr), Some("origin/task/factory-9")).await;
        assert_eq!(details.changed_files, vec!["hello.txt".to_owned()]);
        assert!(!details.files_truncated);
        assert!(details.head_oid_verified);
        assert_eq!(
            details.line_counts,
            Some(DiffLineCounts {
                additions: 1,
                deletions: 0,
            })
        );
    }

    #[test]
    fn parse_numstat_counts_lines_and_fails_closed_on_binary_or_truncation() {
        let (files, counts) = parse_numstat("12\t4\tsrc/lib.rs\n3\t1\tREADME.md\n", false);
        assert_eq!(files, vec!["src/lib.rs", "README.md"]);
        assert_eq!(
            counts,
            Some(DiffLineCounts {
                additions: 15,
                deletions: 5,
            })
        );
        assert_eq!(counts.unwrap().total(), 20);

        // Binary entry (`-\t-\t...`) keeps path but fails closed on counts.
        let (bin_files, bin_counts) = parse_numstat("1\t0\tREADME.md\n-\t-\tlogo.png\n", false);
        assert_eq!(bin_files, vec!["README.md", "logo.png"]);
        assert_eq!(bin_counts, None);

        // Truncated numstat fails closed on counts.
        let (_, trunc_counts) = parse_numstat("1\t0\tREADME.md\n", true);
        assert_eq!(trunc_counts, None);

        // Empty numstat yields empty files and None counts.
        let (empty_files, empty_counts) = parse_numstat("", false);
        assert!(empty_files.is_empty());
        assert_eq!(empty_counts, None);
    }

    #[test]
    fn curate_context_packs_all_five_sections_with_overload_ratio_and_wsjf_ordering() {
        let now = ts("2026-11-25T12:00:00Z");
        let board = Board {
            slug: "factory".parse().unwrap(),
            title: "Factory".to_owned(),
            goal: "Keep the Top-20 frontier crisp and prune obsolete backlog.".to_owned(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".to_owned()],
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 2,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: Some(86_400),
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts {
                open: 6,
                doing: 1,
                blocked: 0,
                review: 0,
                done: 2,
                dropped: 0,
                ready: 4,
                ready_auto: Some(3),
            },
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-11-01T00:00:00Z"),
            updated_at: now,
        };

        // 1. Ranked Frontier tasks (P1 rank 2 must sort before P2 rank 1).
        let mut front_p2 = make_task("factory-1", "Ranked P2", TaskStatus::Open);
        front_p2.ready = true;
        front_p2.rank = Some(1);
        front_p2.size = Some(board_proto::TaskSize::S);
        front_p2.created_at = ts("2026-11-20T00:00:00Z");

        let mut front_p1 = make_task("factory-2", "Ranked P1", TaskStatus::Open);
        front_p1.priority = Priority::P1;
        front_p1.effective_priority = Some(Priority::P1);
        front_p1.ready = true;
        front_p1.rank = Some(2);
        front_p1.origin = Some(board_proto::TaskOrigin::User);
        front_p1.created_at = ts("2026-11-21T00:00:00Z");

        // 2. Pending proposals (high report_count sorts first; cooled proposal excluded).
        let mut prop_low = make_task("factory-3", "Low report proposal", TaskStatus::Open);
        prop_low.auto = false;
        prop_low.proposal = true;
        prop_low.body = "Proposal: nice to have cleanup".to_owned();
        prop_low.report_count = 1;
        prop_low.created_at = ts("2026-11-22T00:00:00Z");

        let mut prop_hot = make_task("factory-4", "Hot repeated proposal", TaskStatus::Open);
        prop_hot.auto = false;
        prop_hot.proposal = true;
        prop_hot.body = "Proposal: recurring pain".to_owned();
        prop_hot.report_count = 4;
        prop_hot.origin = Some(board_proto::TaskOrigin::Feedback);
        prop_hot.created_at = ts("2026-11-23T00:00:00Z");

        let mut prop_cooled = make_task("factory-5", "Cooled Icebox proposal", TaskStatus::Open);
        prop_cooled.auto = false;
        prop_cooled.proposal = true;
        prop_cooled.cooled_at = Some(ts("2026-11-24T00:00:00Z"));
        prop_cooled.created_at = ts("2026-11-01T00:00:00Z");

        // 3. Unranked ready backlog candidates: size XS must beat size L via WSJF within P2.
        let mut unranked_l = make_task("factory-6", "Big unranked L task", TaskStatus::Open);
        unranked_l.ready = true;
        unranked_l.size = Some(board_proto::TaskSize::L);
        unranked_l.created_at = ts("2026-11-24T00:00:00Z");

        let mut unranked_xs = make_task("factory-7", "Small unranked XS task", TaskStatus::Open);
        unranked_xs.ready = true;
        unranked_xs.size = Some(board_proto::TaskSize::Xs);
        unranked_xs.created_at = ts("2026-11-24T00:00:00Z");

        // 4. Recent done tasks (only 1 closed within last 14d vs 6 opened within 14d -> overload!).
        let mut done_recent = make_task("factory-8", "Shipped yesterday", TaskStatus::Done);
        done_recent.updated_at = ts("2026-11-24T12:00:00Z");
        let mut done_old = make_task("factory-9", "Shipped last month", TaskStatus::Done);
        done_old.updated_at = ts("2026-10-01T12:00:00Z");

        let git_log = "abc1234 Fix auth retry\ndef5678 Ship curate judge\n";
        let text = format_curate_context(
            &board,
            &[
                front_p2,
                front_p1,
                prop_low,
                prop_hot,
                prop_cooled,
                unranked_l,
                unranked_xs,
            ],
            &[done_recent, done_old],
            Some(git_log),
            now,
        );

        assert!(
            text.chars().count() <= crate::brief::CURATE_PREPACKED_CONTEXT_CHARS_MAX,
            "curate context exceeded budget: {}",
            text.chars().count()
        );
        // Section 1: goal + 14d λ/μ overload warning (8 created in 14d vs 1 closed in 14d).
        assert!(
            text.contains("### Board factory (Factory)"),
            "missing section 1: {text}"
        );
        assert!(
            text.contains("14d flow: created 8 / closed 1 (λ/μ = 8.00, OVERLOADED"),
            "missing 14d arrival/completion ratio: {text}"
        );
        assert!(
            text.contains("### Board goal\nKeep the Top-20 frontier crisp"),
            "missing board goal: {text}"
        );

        // Section 2: Frontier ordering (P1 factory-2 before P2 factory-1).
        let pos_f2 = text.find("factory-2 | p1 | #2").unwrap();
        let pos_f1 = text.find("factory-1 | p2 | #1").unwrap();
        assert!(pos_f2 < pos_f1, "P1 must lead frontier: {text}");

        // Section 3: Pending Proposals (hot factory-4 before low factory-3; cooled factory-5 omitted).
        let pos_p4 = text.find("factory-4 [p2 size=- reports=4 [fb]]").unwrap();
        let pos_p3 = text.find("factory-3 [p2 size=- reports=1]").unwrap();
        assert!(
            pos_p4 < pos_p3,
            "higher report_count must lead proposals: {text}"
        );
        assert!(
            !text.contains("factory-5"),
            "cooled Icebox proposal must not appear in Curate pending proposals: {text}"
        );

        // Section 4: Unranked ready Backlog (XS factory-7 before L factory-6 by WSJF).
        let pos_xs = text.find("factory-7 | p2 | xs").unwrap();
        let pos_l = text.find("factory-6 | p2 | l").unwrap();
        assert!(pos_xs < pos_l, "XS must beat L by WSJF: {text}");

        // Section 5: Recent merged commits.
        assert!(text.contains("abc1234 Fix auth retry"), "{text}");
        assert!(text.contains("def5678 Ship curate judge"), "{text}");
        assert!(
            !text.contains("### Stale Unranked P2s"),
            "fresh tasks must not emit Stale Unranked P2s section: {text}"
        );
    }

    #[test]
    fn curate_context_surfaces_bounded_stale_unranked_p2s_with_exclusions_and_budget() {
        let now = ts("2026-12-22T12:00:00Z");
        let board = Board {
            slug: "factory".parse().unwrap(),
            title: "Factory".to_owned(),
            goal: "Keep P2 backlog crisp.".to_owned(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".to_owned()],
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 2,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: Some(86_400),
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts::default(),
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-10-01T00:00:00Z"),
            updated_at: now,
        };

        let stale_p2 = |id: &str, title: &str, days_ago: i64| {
            let mut t = make_task(id, title, TaskStatus::Open);
            t.priority = Priority::P2;
            t.origin = Some(TaskOrigin::Agent);
            t.created_at = now - TimeDelta::days(days_ago + 2);
            t.updated_at = now - TimeDelta::days(days_ago);
            t
        };

        // Qualifying tasks covering exact 21d threshold, ordering, legacy origin=None, size, reports.
        let mut oldest = stale_p2("factory-101", "Oldest stale P2", 45);
        oldest.size = Some(TaskSize::M);
        oldest.report_count = 3;

        let mut middle = stale_p2("factory-102", "Middle stale P2", 30);
        middle.origin = None; // legacy pre-origin server defaults to agent
        middle.size = Some(TaskSize::S);
        middle.report_count = 1;

        let exact_cutoff = stale_p2("factory-103", "Exact 21d boundary P2", 21);

        // Excluded tasks:
        let just_under = stale_p2("factory-201", "20d fresh P2", 20);

        let mut user_origin = stale_p2("factory-202", "User-origin stale P2", 50);
        user_origin.origin = Some(TaskOrigin::User);

        let mut fb_origin = stale_p2("factory-203", "Feedback-origin stale P2", 50);
        fb_origin.origin = Some(TaskOrigin::Feedback);

        let mut unknown_origin = stale_p2("factory-204", "Unknown-origin stale P2", 50);
        unknown_origin.origin = Some(TaskOrigin::Unknown);

        let mut legacy_fb = stale_p2("factory-205", "Legacy feedback payload stale P2", 50);
        legacy_fb.origin = None;
        legacy_fb.feedback = Some(Feedback {
            about: "board".to_owned(),
            activity: None,
            source: FeedbackSource::Agent,
            signature: "board:legacy".to_owned(),
            reports: 1,
            reporters: Vec::new(),
            last_reported_at: now - TimeDelta::days(50),
            resolution: None,
            recurs: None,
        });

        let mut ranked = stale_p2("factory-206", "Ranked stale P2", 50);
        ranked.rank = Some(3);

        let mut p1 = stale_p2("factory-207", "Stale P1", 50);
        p1.priority = Priority::P1;

        let mut p3 = stale_p2("factory-208", "Stale P3", 50);
        p3.priority = Priority::P3;

        let mut p2_inherited_p1 = stale_p2("factory-209", "P2 blocking P1", 50);
        p2_inherited_p1.effective_priority = Some(Priority::P1);

        let mut p3_inherited_p2 = stale_p2("factory-210", "P3 blocking P2", 50);
        p3_inherited_p2.priority = Priority::P3;
        p3_inherited_p2.effective_priority = Some(Priority::P2);

        let mut cooled = stale_p2("factory-211", "Already cooled P2", 50);
        cooled.cooled_at = Some(now - TimeDelta::days(5));

        let mut pending_prop = stale_p2("factory-212", "Pending proposal P2", 50);
        pending_prop.proposal = true;
        pending_prop.auto = false;

        let mut manual_non_auto = stale_p2("factory-213", "Manual user-action P2", 50);
        manual_non_auto.auto = false;

        let mut blocked_status = stale_p2("factory-214", "Blocked P2", 50);
        blocked_status.status = TaskStatus::Blocked;

        let mut owned = stale_p2("factory-215", "Owned open P2", 50);
        owned.owner = Some("t3:worker".parse().unwrap());

        let mut expedited = stale_p2("factory-216", "Expedited P2", 50);
        expedited.expedited = true;

        let mut deferred = stale_p2("factory-217", "Deferred not_before P2", 50);
        deferred.not_before = Some(now + TimeDelta::days(3));

        let mut waiting_device = stale_p2("factory-218", "Waiting on sleeping device P2", 50);
        waiting_device.wait_for_device = Some("sleep-mac".parse().unwrap());

        let text = format_curate_context(
            &board,
            &[
                exact_cutoff,
                oldest,
                middle,
                just_under,
                user_origin,
                fb_origin,
                unknown_origin,
                legacy_fb,
                ranked,
                p1,
                p3,
                p2_inherited_p1,
                p3_inherited_p2,
                cooled,
                pending_prop,
                manual_non_auto,
                blocked_status,
                owned,
                expedited,
                deferred,
                waiting_device,
            ],
            &[],
            None,
            now,
        );

        let stale_section = text
            .split("### Stale Unranked P2s (untouched >=21d, showing 3 of 3, oldest first)\n")
            .nth(1)
            .unwrap_or_else(|| panic!("missing stale P2 section: {text}"));
        let pos_101 = stale_section
            .find("factory-101 | 45d | m | 3 | Oldest stale P2")
            .unwrap_or_else(|| panic!("missing factory-101: {stale_section}"));
        let pos_102 = stale_section
            .find("factory-102 | 30d | s | 1 | Middle stale P2")
            .unwrap_or_else(|| panic!("missing factory-102: {stale_section}"));
        let pos_103 = stale_section
            .find("factory-103 | 21d | - | 0 | Exact 21d boundary P2")
            .unwrap_or_else(|| panic!("missing factory-103: {stale_section}"));
        assert!(
            pos_101 < pos_102 && pos_102 < pos_103,
            "stale P2s must sort oldest updated_at first: {stale_section}"
        );
        for excluded_id in 201..=218 {
            let needle = format!("factory-{excluded_id} |");
            assert!(
                !stale_section.contains(&needle),
                "excluded {needle} must not appear in Stale Unranked P2s: {stale_section}"
            );
        }

        // Bounding: 15 qualifying stale P2s -> capped at 10 oldest (`showing 10 of 15`).
        let many_stale: Vec<Task> = (1..=15)
            .map(|n| stale_p2(&format!("factory-{n}"), &format!("Stale task {n}"), 20 + n))
            .collect();
        let bounded_text = format_curate_context(&board, &many_stale, &[], None, now);
        let bounded_section = bounded_text
            .split("### Stale Unranked P2s (untouched >=21d, showing 10 of 15, oldest first)\n")
            .nth(1)
            .unwrap_or_else(|| panic!("missing bounded stale P2 header: {bounded_text}"));
        let rows: Vec<&str> = bounded_section
            .lines()
            .filter(|l| l.starts_with("factory-"))
            .collect();
        assert_eq!(rows.len(), MAX_CURATE_STALE_P2, "{bounded_section}");
        // Tasks 15 (35d old) down to 6 (26d old) kept; tasks 5..=1 (25d..21d) omitted.
        assert!(rows[0].starts_with("factory-15 | 35d |"), "{rows:?}");
        assert!(rows[9].starts_with("factory-6 | 26d |"), "{rows:?}");
        for newer in 1..=5 {
            assert!(
                !bounded_section.contains(&format!("factory-{newer} |")),
                "newer stale task factory-{newer} should be truncated beyond top 10: {bounded_section}"
            );
        }

        // Worst-case full Curate context across all 6 sections stays under CURATE_PREPACKED_CONTEXT_CHARS_MAX.
        let mut full_board = board;
        full_board.goal = "Goal sentence with concrete targets and invariants. ".repeat(50);
        let mut all_open = Vec::new();
        for n in 1..=20 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Frontier task {n} {}", "detail ".repeat(20)),
                TaskStatus::Open,
            );
            t.rank = Some(n);
            all_open.push(t);
        }
        for n in 21..=40 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Proposal task {n} {}", "detail ".repeat(20)),
                TaskStatus::Open,
            );
            t.proposal = true;
            t.auto = false;
            t.body = "Proposal body with verifiable evidence. ".repeat(12);
            all_open.push(t);
        }
        for n in 41..=70 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Backlog task {n} {}", "detail ".repeat(20)),
                TaskStatus::Open,
            );
            t.updated_at = now - TimeDelta::days(2);
            all_open.push(t);
        }
        for n in 71..=85 {
            all_open.push(stale_p2(
                &format!("factory-{n}"),
                &format!("Stale unranked P2 task {n} {}", "detail ".repeat(20)),
                25 + i64::from(n - 70),
            ));
        }
        let big_log = (1..=35)
            .map(|n| {
                format!("deadbeef{n:02} Commit message summarizing merged change {n} with context")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let full_text = format_curate_context(&full_board, &all_open, &[], Some(&big_log), now);
        let wrapped = crate::brief::append_prepacked_context_with_limit(
            String::new(),
            &full_text,
            crate::brief::CURATE_PREPACKED_CONTEXT_CHARS_MAX,
        );
        assert!(
            !wrapped.contains("... [truncated]"),
            "worst-case Curate prepack must fit within CURATE_PREPACKED_CONTEXT_CHARS_MAX ({} chars)",
            wrapped.chars().count()
        );
        assert!(
            wrapped.contains("### Stale Unranked P2s")
                && wrapped.contains("### Recent merged commits"),
            "all trailing sections must survive intact"
        );

        // Curate prompt itself stays under JUDGE_BRIEF_CHARS_MAX and covers stale P2 actions.
        let curate_brief =
            crate::brief::judge_brief(crate::brief::JudgeKind::Curate, &full_board.slug, &[]);
        assert!(
            curate_brief.chars().count() < crate::brief::JUDGE_BRIEF_CHARS_MAX,
            "curate brief has {} chars (limit {})",
            curate_brief.chars().count(),
            crate::brief::JUDGE_BRIEF_CHARS_MAX
        );
        for needle in [
            "Stale Unranked P2s",
            "--priority p3",
            "--priority p3 --cool",
            "origin=user",
            "origin=feedback",
        ] {
            assert!(
                curate_brief.contains(needle),
                "curate prompt missing {needle:?}: {curate_brief}"
            );
        }
    }

    #[test]
    fn goal_context_includes_recently_dropped_tasks_for_self_healing_audit() {
        let now = ts("2026-11-26T12:00:00Z");
        let board = Board {
            slug: "factory".parse().unwrap(),
            title: "Factory".to_owned(),
            goal: "Zero information loss.".to_owned(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".to_owned()],
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 2,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: Some(86_400),
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts::default(),
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-11-01T00:00:00Z"),
            updated_at: now,
        };
        let mut older_drop = make_task("factory-10", "Older dropped proposal", TaskStatus::Dropped);
        older_drop.updated_at = ts("2026-11-20T00:00:00Z");
        let mut newer_drop = make_task(
            "factory-11",
            "Newer dropped audit item",
            TaskStatus::Dropped,
        );
        newer_drop.priority = Priority::P1;
        newer_drop.origin = Some(TaskOrigin::User);
        newer_drop.updated_at = ts("2026-11-25T00:00:00Z");

        let mut stale_drop = make_task("factory-9", "Ancient dropped item", TaskStatus::Dropped);
        stale_drop.updated_at = ts("2026-10-01T00:00:00Z");

        let text = format_goal_context_with_dropped(
            &board,
            None,
            &[],
            &[stale_drop, older_drop, newer_drop],
            Some(now - TimeDelta::days(14)),
            &[],
        );
        assert!(
            text.contains("### Recently dropped tasks (14d, up to 8 — audit for mistaken drops)"),
            "{text}"
        );
        assert!(
            !text.contains("factory-9"),
            "drops older than 14d relative to now must be excluded: {text}"
        );
        let pos_new = text
            .find("factory-11 [p1 [user]] Newer dropped audit item")
            .unwrap();
        let pos_old = text.find("factory-10 [p2] Older dropped proposal").unwrap();
        assert!(
            pos_new < pos_old,
            "newest dropped task must sort first: {text}"
        );

        // Even when every section is maximally filled, `format_goal_context_with_dropped`
        // stays within `SOFT_TOTAL_BUDGET` so `append_prepacked_context` never truncates
        // the trailing `Open/active tasks` section.
        let mut big_board = board;
        big_board.goal = "Goal sentence with concrete milestone details. ".repeat(60);
        let big_done: Vec<Task> = (1..=25)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Completed task {n} {}", "detail ".repeat(15)),
                    TaskStatus::Done,
                );
                t.summary = Some("Merged pull request with detailed verification. ".repeat(5));
                t
            })
            .collect();
        let big_dropped: Vec<Task> = (26..=45)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Dropped proposal {n} {}", "context ".repeat(15)),
                    TaskStatus::Dropped,
                );
                t.updated_at = now - TimeDelta::days(1);
                t
            })
            .collect();
        let big_open: Vec<Task> = (46..=70)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Open or blocked task {n} {}", "scope ".repeat(15)),
                    if n <= 49 {
                        TaskStatus::Open
                    } else {
                        TaskStatus::Blocked
                    },
                );
                if n == 50 {
                    t.blocked_reason = Some("Waiting for external credential rotation".to_owned());
                }
                t
            })
            .collect();
        let big_last = TaskDetail {
            task: big_done[0].clone(),
            notes: vec![Note {
                id: 1,
                task: big_done[0].id.clone(),
                agent: "t3:worker".parse().unwrap(),
                kind: NoteKind::Decision,
                text: "decision detail ".repeat(80),
                at: now,
            }],
            evidence: Vec::new(),
            blocks: Vec::new(),
            history: Vec::new(),
            children: Vec::new(),
            child_tasks: Vec::new(),
            asks: Vec::new(),
            handles: BTreeMap::new(),
        };
        let bounded = format_goal_context_with_dropped(
            &big_board,
            Some(&big_last),
            &big_done,
            &big_dropped,
            Some(now - TimeDelta::days(14)),
            &big_open,
        );
        assert!(
            bounded.chars().count() <= SOFT_TOTAL_BUDGET,
            "full goal prepack exceeded SOFT_TOTAL_BUDGET ({} > {SOFT_TOTAL_BUDGET})",
            bounded.chars().count()
        );
        let wrapped = crate::brief::append_prepacked_context(String::new(), &bounded);
        assert!(
            !wrapped.contains("... [truncated]"),
            "goal prepack must fit inside PREPACKED_CONTEXT_CHARS_MAX without tail truncation"
        );
        assert!(
            wrapped.contains("factory-50 [blocked p2]")
                && wrapped.contains("Waiting for external credential rotation"),
            "trailing Open/active tasks and blocked reason must survive intact: {wrapped}"
        );
    }

    #[test]
    fn key_note_budget_stays_decoupled_and_clips_with_detailed_pointer() {
        assert!(
            (1_500..=2_000).contains(&MAX_KEY_NOTE_CHARS),
            "MAX_KEY_NOTE_CHARS ({MAX_KEY_NOTE_CHARS}) must stay decoupled from write ceiling ({})",
            crate::ops::limits().note_chars
        );
        assert!(MAX_KEY_NOTE_CHARS < crate::ops::limits().note_chars);

        let now = ts("2026-12-22T12:00:00Z");
        let tid: TaskId = "factory-99".parse().unwrap();
        let long_decision = format!("verdict: accept. {}", "d".repeat(5_000));
        let notes = vec![Note {
            id: 1,
            task: tid.clone(),
            agent: "t3:judge".parse().unwrap(),
            kind: NoteKind::Decision,
            text: long_decision,
            at: now,
        }];
        let mut out = String::new();
        write_notes_preserving_key_kinds(
            &mut out,
            &tid,
            &notes,
            &BTreeMap::new(),
            MAX_PLAIN_NOTES_BATCH,
            3_000,
        );
        assert!(
            out.contains("board show factory-99 --detailed"),
            "clipped key note must emit --detailed pointer: {out}"
        );
        assert!(out.contains("verdict: accept."), "{out}");
        assert!(
            out.chars().count() < MAX_KEY_NOTE_CHARS + 300,
            "prepack note output must stay bounded: {} chars",
            out.chars().count()
        );
    }

    #[test]
    fn truncated_goal_pointers_use_plain_board_status_without_detailed() {
        let long_goal = "g".repeat(2_500);
        let board = Board {
            slug: "factory".parse().unwrap(),
            title: "Factory".to_owned(),
            goal: long_goal.clone(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos: vec!["github.com/o/r".to_owned()],
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 1,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: None,
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts {
                open: 0,
                doing: 0,
                blocked: 0,
                review: 0,
                done: 0,
                dropped: 0,
                ready: 0,
                ready_auto: Some(0),
            },
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-11-01T00:00:00Z"),
            updated_at: ts("2026-11-24T12:00:00Z"),
        };

        let goal_ctx = format_goal_context(&board, None, &[], &[]);
        assert!(
            goal_ctx.contains("(goal truncated; run `board status --board factory` if needed)"),
            "goal prepack pointer must use plain board status: {goal_ctx}"
        );
        assert!(!goal_ctx.contains("board status --board factory --detailed"));

        let curate_ctx = format_curate_context(&board, &[], &[], None, ts("2026-11-24T12:00:00Z"));
        assert!(
            curate_ctx.contains("(goal truncated; run `board status --board factory` if needed)"),
            "curate prepack pointer must use plain board status: {curate_ctx}"
        );
        assert!(!curate_ctx.contains("board status --board factory --detailed"));

        let verdict_ctx = format_verdict_context(&long_goal, &board.repos, &[], &[]);
        assert!(
            verdict_ctx.contains("(goal truncated; run `board status` if needed)"),
            "verdict prepack pointer must use plain board status: {verdict_ctx}"
        );
        assert!(!verdict_ctx.contains("board status --detailed"));
    }

    #[tokio::test]
    async fn collect_prior_worker_work_inspects_branch_commits_and_skips_empty_branch() {
        let dir = tempfile::tempdir().unwrap();
        let bare = dir.path().join("origin.git");
        let work = dir.path().join("repo");
        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        run_git(&bare, &["init", "--bare", "--initial-branch=main"]);
        run_git(&work, &["init", "--initial-branch=main"]);
        run_git(&work, &["config", "user.email", "test@example.com"]);
        run_git(&work, &["config", "user.name", "Test"]);
        std::fs::write(work.join("README.md"), "hello\n").unwrap();
        run_git(&work, &["add", "README.md"]);
        run_git(&work, &["commit", "-m", "init"]);
        run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        // Branch with 2 pushed commits ahead of origin/main.
        run_git(&work, &["checkout", "-b", "task/factory-42"]);
        std::fs::write(work.join("feature.rs"), "pub fn a() {}\n").unwrap();
        run_git(&work, &["add", "feature.rs"]);
        run_git(&work, &["commit", "-m", "feat: step 1"]);
        std::fs::write(work.join("feature.rs"), "pub fn a() {}\npub fn b() {}\n").unwrap();
        run_git(&work, &["add", "feature.rs"]);
        run_git(&work, &["commit", "-m", "feat: step 2"]);
        let expected_sha = run_git(&work, &["rev-parse", "HEAD"]);
        run_git(&work, &["push", "origin", "task/factory-42"]);

        // Empty branch at exact same commit as origin/main (0 commits ahead).
        run_git(&work, &["checkout", "main"]);
        run_git(&work, &["checkout", "-b", "task/factory-43"]);
        run_git(&work, &["push", "origin", "task/factory-43"]);
        run_git(&work, &["fetch", "origin"]);

        let draft_pr = PullRequest {
            url: "https://github.com/o/r/pull/42".to_owned(),
            state: PrState::Open,
            draft: true,
            base_ref: "main".to_owned(),
            head_ref: "task/factory-42".to_owned(),
            head_oid: expected_sha.clone(),
            cross_repository: false,
            merge_commit: None,
            merge_state: MergeState::Waits,
            draft_mergeable: true,
            review_decision: ReviewDecision::None,
            checks: Checks::Pending,
            passed_checks: Vec::new(),
            billing_refused_checks: Vec::new(),
        };

        let collected = collect_prior_worker_work(
            &work,
            "task/factory-42",
            None,
            true,
            Some(&draft_pr),
            Some("run-prev (orphaned) on pro".to_owned()),
        )
        .await
        .expect("branch with commits must produce PriorWorkerWork");
        assert_eq!(collected.branch, "task/factory-42");
        assert!(collected.worktree_based_on_prior);
        assert_eq!(collected.head_sha.as_deref(), Some(expected_sha.as_str()));
        assert_eq!(collected.ahead_commits, Some(2));
        assert!(
            collected
                .commit_log
                .as_deref()
                .is_some_and(|l| l.contains("feat: step 1") && l.contains("feat: step 2")),
            "{collected:?}"
        );
        assert!(
            collected
                .diff_stat
                .as_deref()
                .is_some_and(|s| s.contains("feature.rs")),
            "{collected:?}"
        );
        assert_eq!(
            collected.pr_url.as_deref(),
            Some("https://github.com/o/r/pull/42")
        );
        assert!(collected.pr_draft);
        assert_eq!(
            collected.prior_run_summary.as_deref(),
            Some("run-prev (orphaned) on pro")
        );

        // Empty branch with 0 commits and no open PR returns None (clean start).
        let empty =
            collect_prior_worker_work(&work, "task/factory-43", None, true, None, None).await;
        assert!(
            empty.is_none(),
            "0-commit branch without open PR must not inject prior work: {empty:?}"
        );

        // Empty branch WITH an open draft PR still surfaces the PR.
        let mut empty_pr = draft_pr.clone();
        empty_pr.head_ref = "task/factory-43".to_owned();
        let with_pr =
            collect_prior_worker_work(&work, "task/factory-43", None, true, Some(&empty_pr), None)
                .await
                .expect("open draft PR must still produce PriorWorkerWork");
        assert_eq!(
            with_pr.pr_url.as_deref(),
            Some("https://github.com/o/r/pull/42")
        );
        assert!(with_pr.pr_draft);
    }

    #[test]
    fn format_worker_context_with_prior_preserves_clean_output_and_injects_resume_section() {
        let mut task = make_task("factory-42", "Resume orphaned branch", TaskStatus::Open);
        task.body = "Implement recovery.".to_owned();
        task.acceptance = "Tests pass.".to_owned();
        let detail = make_detail(task, Vec::new(), Vec::new());

        let clean = format_worker_context(&detail, Some("task/factory-42"), Some("github.com/o/r"));
        let clean_via_with_prior = format_worker_context_with_prior(
            &detail,
            Some("task/factory-42"),
            Some("github.com/o/r"),
            None,
        );
        assert_eq!(
            clean, clean_via_with_prior,
            "clean tasks must produce byte-for-byte identical prepack context"
        );
        assert!(!clean.contains("Prior work to resume"));

        let prior = PriorWorkerWork {
            branch: "task/factory-42".to_owned(),
            worktree_based_on_prior: true,
            head_sha: Some("0123456789abcdef0123456789abcdef01234567".to_owned()),
            base_ref: Some("origin/main".to_owned()),
            ahead_commits: Some(2),
            commit_log: Some("0123456 feat: step 2\nabcdef0 feat: step 1".to_owned()),
            diff_stat: Some(
                " crates/board/src/daemon.rs | 42 ++++++++++++++++++++++++++++++++++++++++++\n 1 file changed, 42 insertions(+)"
                    .to_owned(),
            ),
            pr_url: Some("https://github.com/o/r/pull/42".to_owned()),
            pr_draft: true,
            prior_run_summary: Some("run-9 (orphaned) on pro, branch `task/factory-42`".to_owned()),
        };
        let resumed = format_worker_context_with_prior(
            &detail,
            Some("task/factory-42-20261226-041900"),
            Some("github.com/o/r"),
            Some(&prior),
        );
        for needle in [
            "#### Prior work to resume",
            "prior_branch: task/factory-42 (worktree based on origin/task/factory-42)",
            "head_sha: 0123456789abcdef0123456789abcdef01234567",
            "pr: https://github.com/o/r/pull/42 (draft, open)",
            "prior_run: run-9 (orphaned) on pro, branch `task/factory-42`",
            "commits_ahead_of_origin/main: 2",
            "0123456 feat: step 2",
            "crates/board/src/daemon.rs | 42",
        ] {
            assert!(resumed.contains(needle), "missing {needle:?} in {resumed}");
        }
        let wrapped = crate::brief::append_prepacked_context(String::new(), &resumed);
        assert!(
            !wrapped.contains("... [truncated]"),
            "resumed worker prepack must fit within outer fence"
        );
    }

    fn make_board(repos: Vec<String>, now: Timestamp) -> Board {
        Board {
            slug: "suite".parse().unwrap(),
            title: "Multi-repo Suite".to_owned(),
            goal: "Ship api and web in lockstep.".to_owned(),
            status: board_proto::BoardStatus::Active,
            autopilot: true,
            temporary: false,
            repos,
            home_devices: vec!["mac".parse().unwrap()],
            coordinator: None,
            parallel_tasks: 2,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: 90,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: board_proto::BoardKind::Project,
            curate_every_secs: Some(86_400),
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            dispatch: board_proto::Dispatch::Daemon,
            counts: board_proto::StatusCounts::default(),
            open_asks: 0,
            paused_at: None,
            created_at: ts("2026-11-01T00:00:00Z"),
            updated_at: now,
        }
    }

    #[test]
    fn single_repo_boards_omit_board_repos_and_unset_task_repo_in_judge_prepack() {
        let now = ts("2026-11-26T12:00:00Z");
        let single_board = make_board(vec!["github.com/o/solo".to_owned()], now);

        let mut last_done = make_task("suite-1", "Finished item", TaskStatus::Done);
        last_done.repo = Some("   ".to_owned()); // whitespace-only treated as unset
        let done_item = make_task("suite-2", "Older finished item", TaskStatus::Done);
        let mut dropped_item = make_task("suite-3", "Dropped item", TaskStatus::Dropped);
        dropped_item.updated_at = now - TimeDelta::days(1);
        let mut frontier_item = make_task("suite-4", "Ranked item", TaskStatus::Open);
        frontier_item.rank = Some(1);
        let mut proposal_item = make_task("suite-5", "Pending proposal", TaskStatus::Open);
        proposal_item.proposal = true;
        proposal_item.auto = false;
        proposal_item.body = "Proposal: keep single-repo prepack clean.".to_owned();
        let backlog_item = make_task("suite-6", "Unranked ready item", TaskStatus::Open);
        let mut stale_item = make_task("suite-7", "Stale P2 item", TaskStatus::Open);
        stale_item.updated_at = now - TimeDelta::days(30);

        let goal_ctx = format_goal_context_with_dropped(
            &single_board,
            Some(&make_detail(last_done, Vec::new(), Vec::new())),
            &[done_item],
            &[dropped_item],
            Some(now - TimeDelta::days(14)),
            &[frontier_item.clone(), proposal_item.clone()],
        );
        assert!(!goal_ctx.contains("repos:"), "{goal_ctx}");
        assert!(!goal_ctx.contains("repo="), "{goal_ctx}");

        let curate_ctx = format_curate_context(
            &single_board,
            &[
                frontier_item.clone(),
                proposal_item.clone(),
                backlog_item.clone(),
                stale_item,
            ],
            &[],
            None,
            now,
        );
        assert!(!curate_ctx.contains("repos:"), "{curate_ctx}");
        assert!(!curate_ctx.contains("repo="), "{curate_ctx}");

        let verdict_ctx = format_verdict_context(
            &single_board.goal,
            &single_board.repos,
            &[make_detail(proposal_item, Vec::new(), Vec::new())],
            &[frontier_item, backlog_item],
        );
        assert!(!verdict_ctx.contains("repos:"), "{verdict_ctx}");
        assert!(!verdict_ctx.contains("repo="), "{verdict_ctx}");
    }

    #[test]
    fn multi_repo_boards_surface_board_repos_and_task_repo_in_goal_curate_and_verdict() {
        let now = ts("2026-11-26T12:00:00Z");
        let repos = vec!["github.com/o/api".to_owned(), "github.com/o/web".to_owned()];
        let board = make_board(repos.clone(), now);

        let mut last_done = make_task("suite-1", "Ship API endpoint", TaskStatus::Done);
        last_done.repo = Some("github.com/o/api".to_owned());

        let mut older_done = make_task("suite-2", "Ship Web view", TaskStatus::Done);
        older_done.repo = Some("github.com/o/web".to_owned());
        older_done.updated_at = now - TimeDelta::hours(2);

        let mut dropped_item = make_task("suite-3", "Obsolete API spike", TaskStatus::Dropped);
        dropped_item.repo = Some("github.com/o/api".to_owned());
        dropped_item.updated_at = now - TimeDelta::days(1);

        let mut frontier_item = make_task("suite-4", "Add API rate limit", TaskStatus::Open);
        frontier_item.rank = Some(1);
        frontier_item.repo = Some("github.com/o/api".to_owned());

        let mut proposal_item = make_task("suite-5", "Add Web dark mode", TaskStatus::Open);
        proposal_item.proposal = true;
        proposal_item.auto = false;
        proposal_item.repo = Some("github.com/o/web".to_owned());
        proposal_item.body = "Proposal: add theme toggle in web app.".to_owned();

        let mut backlog_item = make_task("suite-6", "Backlog API index", TaskStatus::Open);
        backlog_item.repo = Some("github.com/o/api".to_owned());

        let mut stale_item = make_task("suite-7", "Stale Web cleanup", TaskStatus::Open);
        stale_item.repo = Some("github.com/o/web".to_owned());
        stale_item.updated_at = now - TimeDelta::days(30);

        let no_repo_open = make_task("suite-8", "Board-level docs", TaskStatus::Open);

        // 1. Goal context
        let goal_ctx = format_goal_context_with_dropped(
            &board,
            Some(&make_detail(last_done, Vec::new(), Vec::new())),
            &[older_done],
            &[dropped_item],
            Some(now - TimeDelta::days(14)),
            &[frontier_item.clone(), no_repo_open.clone()],
        );
        assert!(
            goal_ctx.contains("repos: github.com/o/api, github.com/o/web\n"),
            "{goal_ctx}"
        );
        assert!(
            goal_ctx.contains("- suite-1 [done p2] repo=github.com/o/api Ship API endpoint"),
            "{goal_ctx}"
        );
        assert!(
            goal_ctx.contains("- suite-2 [p2] repo=github.com/o/web Ship Web view"),
            "{goal_ctx}"
        );
        assert!(
            goal_ctx.contains("- suite-3 [p2] repo=github.com/o/api Obsolete API spike"),
            "{goal_ctx}"
        );
        assert!(
            goal_ctx.contains("- suite-4 [open p2] repo=github.com/o/api Add API rate limit"),
            "{goal_ctx}"
        );
        assert!(
            goal_ctx.contains("- suite-8 [open p2] Board-level docs\n")
                || goal_ctx.ends_with("- suite-8 [open p2] Board-level docs"),
            "task without repo must omit repo= tag: {goal_ctx}"
        );

        // 2. Curate context
        let curate_ctx = format_curate_context(
            &board,
            &[
                frontier_item.clone(),
                proposal_item.clone(),
                backlog_item.clone(),
                stale_item,
                no_repo_open.clone(),
            ],
            &[],
            None,
            now,
        );
        assert!(
            curate_ctx.contains("repos: github.com/o/api, github.com/o/web\n"),
            "{curate_ctx}"
        );
        assert!(
            curate_ctx
                .contains("suite-4 | p2 | #1 | - | 0 | Add API rate limit | repo=github.com/o/api"),
            "{curate_ctx}"
        );
        assert!(
            curate_ctx.contains(
                "- suite-5 [p2 size=- reports=0] repo=github.com/o/web Add Web dark mode"
            ),
            "{curate_ctx}"
        );
        assert!(
            curate_ctx.contains("suite-6 | p2 | - | 0 | Backlog API index | repo=github.com/o/api"),
            "{curate_ctx}"
        );
        assert!(
            curate_ctx
                .contains("suite-7 | 30d | - | 0 | Stale Web cleanup | repo=github.com/o/web"),
            "{curate_ctx}"
        );
        assert!(
            curate_ctx.contains("suite-8 | p2 | - | 0 | Board-level docs\n"),
            "task without repo must omit repo column: {curate_ctx}"
        );

        // 3. Verdict context (with goal and without goal)
        let verdict_ctx = format_verdict_context(
            &board.goal,
            &repos,
            &[make_detail(proposal_item.clone(), Vec::new(), Vec::new())],
            &[proposal_item.clone(), frontier_item, no_repo_open],
        );
        assert!(
            verdict_ctx
                .starts_with("repos: github.com/o/api, github.com/o/web\n\n### Board goal\n"),
            "{verdict_ctx}"
        );
        assert!(
            verdict_ctx.contains(
                "### suite-5 [p2] proposer=t3:crea parent=none repo=github.com/o/web Add Web dark mode"
            ),
            "{verdict_ctx}"
        );
        assert!(
            verdict_ctx.contains("suite-4 [open p2] repo=github.com/o/api Add API rate limit"),
            "{verdict_ctx}"
        );
        assert!(
            verdict_ctx.contains("suite-8 [open p2] Board-level docs"),
            "index task without repo must omit repo= tag: {verdict_ctx}"
        );
        assert!(
            !verdict_ctx.contains("suite-8 [open p2] repo="),
            "{verdict_ctx}"
        );

        let verdict_no_goal = format_verdict_context(
            "",
            &repos,
            &[make_detail(proposal_item, Vec::new(), Vec::new())],
            &[],
        );
        assert!(
            verdict_no_goal.starts_with("repos: github.com/o/api, github.com/o/web\n\n### suite-5"),
            "multi-repo header must still appear when board goal is empty: {verdict_no_goal}"
        );

        // Budget check: even with many repos and repo-tagged tasks, all three stay within outer fences.
        let many_repos: Vec<String> = (1..=12)
            .map(|i| format!("github.com/example-organization/service-component-{i:02}"))
            .collect();
        let mut big_board = make_board(many_repos.clone(), now);
        big_board.goal = "Maintain tight multi-repo invariants across every service. ".repeat(50);
        let mut many_tasks = Vec::new();
        for n in 1..=35 {
            let mut t = make_task(
                &format!("suite-{n}"),
                &format!("Cross-repo task {n} {}", "detail ".repeat(12)),
                TaskStatus::Open,
            );
            t.repo = Some(many_repos[(n as usize) % many_repos.len()].clone());
            if n <= 15 {
                t.rank = Some(n);
            } else if n <= 25 {
                t.proposal = true;
                t.auto = false;
                t.body = "Proposal body with verifiable evidence. ".repeat(10);
            }
            many_tasks.push(t);
        }
        let goal_bounded = format_goal_context_with_dropped(
            &big_board,
            None,
            &[],
            &[],
            Some(now - TimeDelta::days(14)),
            &many_tasks,
        );
        assert!(
            !crate::brief::append_prepacked_context(String::new(), &goal_bounded)
                .contains("... [truncated]"),
            "multi-repo goal prepack must fit within PREPACKED_CONTEXT_CHARS_MAX"
        );
        let curate_bounded = format_curate_context(&big_board, &many_tasks, &[], None, now);
        assert!(
            !crate::brief::append_prepacked_context_with_limit(
                String::new(),
                &curate_bounded,
                crate::brief::CURATE_PREPACKED_CONTEXT_CHARS_MAX,
            )
            .contains("... [truncated]"),
            "multi-repo curate prepack must fit within CURATE_PREPACKED_CONTEXT_CHARS_MAX"
        );
        let verdict_details: Vec<TaskDetail> = many_tasks
            .iter()
            .filter(|t| t.proposal)
            .take(5)
            .cloned()
            .map(|t| make_detail(t, Vec::new(), Vec::new()))
            .collect();
        let verdict_bounded =
            format_verdict_context(&big_board.goal, &many_repos, &verdict_details, &many_tasks);
        assert!(
            !crate::brief::append_prepacked_context(String::new(), &verdict_bounded)
                .contains("... [truncated]"),
            "multi-repo verdict prepack must fit within PREPACKED_CONTEXT_CHARS_MAX"
        );
    }

    async fn spawn_goal_tasks_mock(
        tasks: Vec<Task>,
    ) -> (
        Client,
        std::sync::Arc<std::sync::Mutex<Vec<BTreeMap<String, String>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::extract::{Path as AxumPath, Query, State};
        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::{Json, Router};
        use std::sync::{Arc, Mutex};

        #[derive(Clone)]
        struct MockState {
            tasks: Arc<Vec<Task>>,
            queries: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        }

        async fn list_tasks(
            State(state): State<MockState>,
            Query(params): Query<BTreeMap<String, String>>,
        ) -> Json<Vec<Task>> {
            state.queries.lock().unwrap().push(params.clone());
            let status_filter = params.get("status").map(String::as_str);
            let closed_filter = params.get("closed").and_then(|v| v.parse::<bool>().ok());
            let since_filter = params
                .get("since")
                .and_then(|raw| raw.parse::<Timestamp>().ok());
            let limit = params
                .get("limit")
                .and_then(|raw| raw.parse::<usize>().ok())
                .unwrap_or(TASKS_LIMIT_MAX as usize);

            let mut out: Vec<Task> = state
                .tasks
                .iter()
                .filter(|t| match status_filter {
                    Some("done") => t.status == TaskStatus::Done,
                    Some("dropped") => t.status == TaskStatus::Dropped,
                    Some("open") => t.status == TaskStatus::Open,
                    Some(_) => false,
                    None => true,
                })
                .filter(|t| match closed_filter {
                    Some(true) => t.status.is_closed(),
                    Some(false) => !t.status.is_closed(),
                    None => true,
                })
                .filter(|t| since_filter.is_none_or(|cutoff| t.updated_at > cutoff))
                .cloned()
                .collect();
            // Mirror `GET /v1/tasks`: priority + number ascending, capped at `limit`.
            out.sort_by(|a, b| {
                a.priority
                    .cmp(&b.priority)
                    .then_with(|| a.id.number().cmp(&b.id.number()))
            });
            out.truncate(limit);
            Json(out)
        }

        async fn get_task(
            State(state): State<MockState>,
            AxumPath(id): AxumPath<String>,
        ) -> Result<Json<TaskDetail>, StatusCode> {
            let Some(task) = state.tasks.iter().find(|t| t.id.as_str() == id).cloned() else {
                return Err(StatusCode::NOT_FOUND);
            };
            Ok(Json(make_detail(task, Vec::new(), Vec::new())))
        }

        let queries = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            tasks: Arc::new(tasks),
            queries: Arc::clone(&queries),
        };
        let app = Router::new()
            .route("/v1/tasks", get(list_tasks))
            .route("/v1/tasks/{id}", get(get_task))
            .with_state(state);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let client = Client::new(
            &format!("http://{addr}"),
            "test-token".to_owned(),
            None,
            Some(Duration::from_secs(5)),
        )
        .unwrap();
        (client, queries, handle)
    }

    fn make_goal_board(done_count: u32, now: Timestamp) -> Board {
        let mut board = make_board(vec!["github.com/o/factory".to_owned()], now);
        board.slug = "factory".parse().unwrap();
        board.title = "Factory".to_owned();
        board.goal = "Keep recent completions visible even on large boards.".to_owned();
        board.counts.done = done_count;
        board
    }

    #[tokio::test]
    async fn build_goal_context_windows_done_query_on_high_volume_board() {
        let now = ts("2026-12-31T12:00:00Z");
        let expected_done_since = (now - TimeDelta::days(GOAL_DONE_WINDOW_DAYS)).to_rfc3339();
        let mut tasks = Vec::with_capacity(1_050);
        for n in 1..=1_030_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Historical done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(90) + TimeDelta::minutes(n);
            tasks.push(t);
        }
        for n in 1_031..=1_050_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Recent done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(10) + TimeDelta::hours(n - 1_030);
            tasks.push(t);
        }

        let (client, queries, server) = spawn_goal_tasks_mock(tasks).await;
        let board = make_goal_board(1_050, now);
        let last_done_id: TaskId = "factory-1050".parse().unwrap();

        let text = build_goal_context(&client, &board, Some(&last_done_id), now).await;
        server.abort();

        let done_queries: Vec<BTreeMap<String, String>> = queries
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q.get("status").map(String::as_str) == Some("done"))
            .cloned()
            .collect();
        assert_eq!(
            done_queries.len(),
            1,
            "active board with >= MAX_GOAL_DONE_ITEMS + 1 recent completions must not issue fallback query: {done_queries:?}"
        );
        assert_eq!(
            done_queries[0].get("since").map(String::as_str),
            Some(expected_done_since.as_str()),
            "done_query must pass 30d since window"
        );

        assert!(
            text.contains("### Last finished task (factory-1050)"),
            "{text}"
        );
        assert!(
            text.contains("- factory-1049 [p2] Recent done 1049"),
            "newest completion after last_done must appear: {text}"
        );
        assert!(
            text.contains("- factory-1038 [p2] Recent done 1038"),
            "12th newest completion must appear: {text}"
        );
        assert!(
            !text.contains("- factory-1050 [p2] Recent done 1050"),
            "last_done must not be duplicated in recently finished section: {text}"
        );
        assert!(
            !text.contains("Historical done 1\n"),
            "historical tasks outside the 30d window must not displace recent completions: {text}"
        );
        assert!(
            !text.contains("task page limit"),
            "windowed query under TASKS_LIMIT_MAX must not emit page-limit warning: {text}"
        );
    }

    #[tokio::test]
    async fn build_goal_context_falls_back_to_unfiltered_done_query_on_quiet_board() {
        let now = ts("2026-12-31T12:00:00Z");
        let expected_done_since = (now - TimeDelta::days(GOAL_DONE_WINDOW_DAYS)).to_rfc3339();
        let mut tasks = Vec::new();
        for n in 1..=20_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Older done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(65) + TimeDelta::days(n);
            tasks.push(t);
        }
        for n in 21..=23_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Recent done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(5) + TimeDelta::days(n - 20);
            tasks.push(t);
        }

        let (client, queries, server) = spawn_goal_tasks_mock(tasks).await;
        let board = make_goal_board(23, now);
        let last_done_id: TaskId = "factory-23".parse().unwrap();

        let text = build_goal_context(&client, &board, Some(&last_done_id), now).await;
        server.abort();

        let done_queries: Vec<BTreeMap<String, String>> = queries
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q.get("status").map(String::as_str) == Some("done"))
            .cloned()
            .collect();
        assert_eq!(
            done_queries.len(),
            2,
            "quiet board with < MAX_GOAL_DONE_ITEMS + 1 recent completions must fall back: {done_queries:?}"
        );
        assert_eq!(
            done_queries[0].get("since").map(String::as_str),
            Some(expected_done_since.as_str()),
            "first done_query must use 30d since window"
        );
        assert_eq!(
            done_queries[1].get("since"),
            None,
            "fallback done_query must omit since"
        );

        assert!(
            text.contains("### Last finished task (factory-23)"),
            "{text}"
        );
        let pos_recent = text.find("- factory-22 [p2] Recent done 22").unwrap();
        let pos_older = text.find("- factory-20 [p2] Older done 20").unwrap();
        assert!(
            pos_recent < pos_older,
            "recent completions must precede older fallback tasks: {text}"
        );
        assert!(
            text.contains("- factory-11 [p2] Older done 11"),
            "fallback should fill up to MAX_GOAL_DONE_ITEMS (12) historical tasks: {text}"
        );
        assert!(
            !text.contains("- factory-10 [p2] Older done 10"),
            "only up to MAX_GOAL_DONE_ITEMS tasks should be shown: {text}"
        );
        assert!(!text.contains("task page limit"), "{text}");
    }

    #[tokio::test]
    async fn build_goal_context_fallback_boundary_and_preserves_recent_above_limit() {
        let now = ts("2026-12-31T12:00:00Z");

        // Exact boundary: MAX_GOAL_DONE_ITEMS (12) recent tasks triggers fallback, while
        // MAX_GOAL_DONE_ITEMS + 1 (13) recent tasks does not.
        for (recent_count, want_queries) in [
            (MAX_GOAL_DONE_ITEMS as i64, 2usize),
            ((MAX_GOAL_DONE_ITEMS + 1) as i64, 1usize),
        ] {
            let mut tasks = Vec::new();
            let mut older = make_task("factory-1", "Older done 1", TaskStatus::Done);
            older.updated_at = now - TimeDelta::days(60);
            tasks.push(older);
            for i in 1..=recent_count {
                let mut t = make_task(
                    &format!("factory-{}", 10 + i),
                    &format!("Recent done {i}"),
                    TaskStatus::Done,
                );
                t.updated_at = now - TimeDelta::days(10) + TimeDelta::hours(i);
                tasks.push(t);
            }
            let (client, queries, server) = spawn_goal_tasks_mock(tasks).await;
            let board = make_goal_board((1 + recent_count) as u32, now);
            let _ = build_goal_context(&client, &board, None, now).await;
            server.abort();

            let done_queries = queries
                .lock()
                .unwrap()
                .iter()
                .filter(|q| q.get("status").map(String::as_str) == Some("done"))
                .count();
            assert_eq!(
                done_queries, want_queries,
                "recent_count={recent_count} expected {want_queries} status=done queries"
            );
        }

        // Formerly high-volume board that went quiet (>1,000 historical done + 2 recent in 30d):
        // fallback merges historical tasks without discarding the 2 recent completions.
        let mut tasks = Vec::with_capacity(1_012);
        for n in 1..=1_010_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Historical done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(90) + TimeDelta::minutes(n);
            tasks.push(t);
        }
        for n in 1_011..=1_012_i64 {
            let mut t = make_task(
                &format!("factory-{n}"),
                &format!("Recent done {n}"),
                TaskStatus::Done,
            );
            t.updated_at = now - TimeDelta::days(2) + TimeDelta::hours(n - 1_010);
            tasks.push(t);
        }
        let (client, queries, server) = spawn_goal_tasks_mock(tasks).await;
        let board = make_goal_board(1_012, now);
        let text = build_goal_context(&client, &board, None, now).await;
        server.abort();

        let done_queries = queries
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q.get("status").map(String::as_str) == Some("done"))
            .count();
        assert_eq!(done_queries, 2);
        let pos_recent = text.find("- factory-1012 [p2] Recent done 1012").unwrap();
        let pos_hist = text
            .find("- factory-1000 [p2] Historical done 1000")
            .unwrap();
        assert!(
            pos_recent < pos_hist,
            "recent completions must stay ahead of fallback historical tasks: {text}"
        );
        assert!(
            text.contains("task page limit"),
            "capped fallback on >1000 historical done tasks should keep page-limit warning: {text}"
        );
    }

    #[test]
    fn curate_stale_p2_excludes_wait_for_device_tasks() {
        let now = ts("2026-12-31T12:00:00Z");
        let board = make_board(vec!["github.com/o/r".to_owned()], now);

        let mut qualifying = make_task("suite-1", "Qualifying stale P2", TaskStatus::Open);
        qualifying.priority = Priority::P2;
        qualifying.origin = Some(TaskOrigin::Agent);
        qualifying.created_at = now - TimeDelta::days(40);
        qualifying.updated_at = now - TimeDelta::days(35);

        let mut parked_on_device =
            make_task("suite-2", "Parked on sleeping laptop", TaskStatus::Open);
        parked_on_device.priority = Priority::P2;
        parked_on_device.origin = Some(TaskOrigin::Agent);
        parked_on_device.created_at = now - TimeDelta::days(45);
        parked_on_device.updated_at = now - TimeDelta::days(40);
        parked_on_device.wait_for_device = Some("laptop-air".parse().unwrap());

        let text = format_curate_context(&board, &[qualifying, parked_on_device], &[], None, now);
        let stale_section = text
            .split("### Stale Unranked P2s (untouched >=21d, showing 1 of 1, oldest first)\n")
            .nth(1)
            .unwrap_or_else(|| panic!("missing stale P2 section: {text}"));
        assert!(
            stale_section.contains("suite-1 | 35d | - | 0 | Qualifying stale P2"),
            "{stale_section}"
        );
        assert!(
            !stale_section.contains("suite-2 |"),
            "wait_for_device P2 must be excluded from Stale Unranked P2s: {stale_section}"
        );
    }

    #[test]
    fn goal_context_renders_wait_for_device_on_open_and_blocked_tasks() {
        let now = ts("2026-12-31T12:00:00Z");
        let board = make_board(vec!["github.com/o/r".to_owned()], now);

        let mut blocked_wait_only = make_task("suite-1", "Run GPU eval", TaskStatus::Blocked);
        blocked_wait_only.wait_for_device = Some("gpu-box".parse().unwrap());

        let mut blocked_wait_and_reason =
            make_task("suite-2", "Capture desktop screenshot", TaskStatus::Blocked);
        blocked_wait_and_reason.wait_for_device = Some("mac-pro".parse().unwrap());
        blocked_wait_and_reason.blocked_reason = Some("Needs signed-in session".to_owned());

        let mut open_wait = make_task("suite-3", "Build Xcode archive", TaskStatus::Open);
        open_wait.wait_for_device = Some("mac-air".parse().unwrap());

        let plain_open = make_task("suite-4", "Regular open task", TaskStatus::Open);

        let text = format_goal_context(
            &board,
            None,
            &[],
            &[
                blocked_wait_only,
                blocked_wait_and_reason,
                open_wait,
                plain_open,
            ],
        );
        assert!(
            text.contains("- suite-1 [blocked p2] Run GPU eval (waits for device gpu-box)\n")
                || text.ends_with("- suite-1 [blocked p2] Run GPU eval (waits for device gpu-box)"),
            "blocked task parked on device without blocked_reason must show wait_for_device: {text}"
        );
        assert!(
            text.contains(
                "- suite-2 [blocked p2] Capture desktop screenshot (waits for device mac-pro) — Needs signed-in session"
            ),
            "blocked task with both wait_for_device and blocked_reason must show both: {text}"
        );
        assert!(
            text.contains("- suite-3 [open p2] Build Xcode archive (waits for device mac-air)\n"),
            "open task parked on device must show wait_for_device: {text}"
        );
        assert!(
            text.contains("- suite-4 [open p2] Regular open task\n")
                || text.ends_with("- suite-4 [open p2] Regular open task"),
            "task without wait_for_device must omit device tag: {text}"
        );

        // Budget check: 20 long open/blocked tasks with wait_for_device still stay inside budget.
        let many_waiting: Vec<Task> = (1..=20)
            .map(|n| {
                let mut t = make_task(
                    &format!("suite-{}", 100 + n),
                    &format!("Device-parked task {n} {}", "scope ".repeat(18)),
                    if n % 2 == 0 {
                        TaskStatus::Blocked
                    } else {
                        TaskStatus::Open
                    },
                );
                t.wait_for_device = Some("mac-studio-workstation-01".parse().unwrap());
                if t.status == TaskStatus::Blocked {
                    t.blocked_reason = Some("Waiting for external host reboot".to_owned());
                }
                t
            })
            .collect();
        let bounded = format_goal_context(&board, None, &[], &many_waiting);
        assert!(
            bounded.chars().count() <= SOFT_TOTAL_BUDGET,
            "goal prepack with wait_for_device tasks exceeded SOFT_TOTAL_BUDGET: {}",
            bounded.chars().count()
        );
        assert!(
            !crate::brief::append_prepacked_context(String::new(), &bounded)
                .contains("... [truncated]"),
            "goal prepack with wait_for_device tasks must fit within PREPACKED_CONTEXT_CHARS_MAX"
        );
    }

    #[test]
    fn worker_and_review_contexts_render_non_empty_requires_within_budgets() {
        // 1. Empty or whitespace-only requires omits the `requires:` line in both contexts.
        let mut empty_task = make_task("suite-10", "Portable change", TaskStatus::Open);
        empty_task.requires = vec!["   ".to_owned(), "\n\t".to_owned()];
        let empty_detail = make_detail(empty_task, Vec::new(), Vec::new());
        let empty_worker = format_worker_context(&empty_detail, None, None);
        let empty_review = format_review_context(&empty_detail);
        assert!(
            !empty_worker.contains("requires:"),
            "worker context must omit empty requires: {empty_worker}"
        );
        assert!(
            !empty_review.contains("requires:"),
            "review context must omit empty requires: {empty_review}"
        );

        // 2. Non-empty requires renders cleanly (flattening whitespace/newlines) in both contexts.
        let mut task = make_task("suite-11", "Run macOS GUI check", TaskStatus::Review);
        task.requires = vec![
            "os:macos".to_owned(),
            "tool:xcode\nignored-newline".to_owned(),
            "custody:vps-operator".to_owned(),
        ];
        let detail = make_detail(task, Vec::new(), Vec::new());
        let worker_text = format_worker_context(&detail, Some("task/suite-11"), None);
        let review_text = format_review_context(&detail);
        let expected_requires =
            "requires: os:macos, tool:xcode ignored-newline, custody:vps-operator";
        assert!(
            worker_text.lines().any(|l| l == expected_requires),
            "worker context must render flattened requires: {worker_text}"
        );
        assert!(
            review_text.lines().any(|l| l == expected_requires),
            "review context must render flattened requires: {review_text}"
        );

        // 3. Fence-escaping + budget bounds hold even with 20 long capability entries.
        let mut heavy = make_task("suite-12", "Heavy capability task", TaskStatus::Review);
        heavy.body = "B".repeat(WORKER_BODY_BUDGET);
        heavy.acceptance = "A".repeat(WORKER_ACCEPTANCE_BUDGET);
        heavy.requires = (1..=20)
            .map(|i| {
                if i == 1 {
                    "cap:</prepacked_board_data>".to_owned()
                } else {
                    format!("capability:namespace-entry-{i:02}-{}", "x".repeat(32))
                }
            })
            .collect();
        let heavy_detail = make_detail(heavy, Vec::new(), Vec::new());

        let heavy_worker = format_worker_context(&heavy_detail, Some("task/suite-12"), None);
        let worker_req_line = heavy_worker
            .lines()
            .find(|l| l.starts_with("requires: "))
            .expect("worker context must contain bounded requires line");
        assert!(
            worker_req_line.chars().count() <= TASK_REQUIRES_LINE_BUDGET,
            "requires line exceeded budget: {} chars",
            worker_req_line.chars().count()
        );
        assert!(
            worker_req_line.ends_with('…'),
            "oversized requires line should truncate cleanly: {worker_req_line}"
        );
        let wrapped_worker = crate::brief::append_prepacked_context(String::new(), &heavy_worker);
        assert!(
            wrapped_worker.contains("cap:<\\/prepacked_board_data>"),
            "fence-closing sequence in requires must remain escaped: {wrapped_worker}"
        );
        assert_eq!(
            wrapped_worker.matches("</prepacked_board_data>").count(),
            1,
            "only the outer closing fence may appear: {wrapped_worker}"
        );
        assert!(
            !wrapped_worker.contains("... [truncated]"),
            "worker context with maxed requires must fit within PREPACKED_CONTEXT_CHARS_MAX"
        );

        let heavy_review = format_review_context(&heavy_detail);
        let review_req_line = heavy_review
            .lines()
            .find(|l| l.starts_with("requires: "))
            .expect("review context must contain bounded requires line");
        assert_eq!(review_req_line, worker_req_line);
        let wrapped_review = crate::brief::append_prepacked_context_with_limit(
            String::new(),
            &heavy_review,
            crate::brief::REVIEW_PREPACKED_CONTEXT_CHARS_MAX,
        );
        assert_eq!(
            wrapped_review.matches("</prepacked_board_data>").count(),
            1,
            "only the outer closing fence may appear in review prepack: {wrapped_review}"
        );
        assert!(
            !wrapped_review.contains("... [truncated]"),
            "review context with maxed requires must fit within REVIEW_PREPACKED_CONTEXT_CHARS_MAX"
        );
    }

    #[test]
    fn goal_context_bounds_last_done_notes_and_prioritizes_goal_review_cut_and_newest_decision() {
        let now = ts("2026-12-31T12:00:00Z");
        let mut board = make_board(vec!["github.com/o/r".to_owned()], now);
        board.goal = "Goal sentence with concrete milestone details. ".repeat(60);

        let big_done: Vec<Task> = (1..=25)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Completed task {n} {}", "detail ".repeat(15)),
                    TaskStatus::Done,
                );
                t.summary = Some("Merged pull request with detailed verification. ".repeat(5));
                t
            })
            .collect();
        let big_dropped: Vec<Task> = (26..=45)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Dropped proposal {n} {}", "context ".repeat(15)),
                    TaskStatus::Dropped,
                );
                t.updated_at = now - TimeDelta::days(1);
                t
            })
            .collect();
        let big_open: Vec<Task> = (46..=70)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Open task {n} {}", "scope ".repeat(15)),
                    if n == 70 {
                        TaskStatus::Blocked
                    } else {
                        TaskStatus::Open
                    },
                );
                if n == 70 {
                    t.blocked_reason = Some("Waiting for external credential rotation".to_owned());
                }
                t
            })
            .collect();

        // 1. Six large decision/finding notes on `last_done`, including a long `verdict:` note
        //    with a trailing `cut: ..., dropped:` line, three large findings, a final
        //    `review: pass` decision, and a `goal review:` decision.
        let last_id = big_done[0].id.clone();
        let notes_with_goal_review = vec![
            Note {
                id: 1,
                task: last_id.clone(),
                agent: "t3:verdict".parse().unwrap(),
                kind: NoteKind::Decision,
                text: format!(
                    "verdict: accept — detailed rationale {}\ncut: legacy fan-out, dropped: low ROI",
                    "r".repeat(1_000)
                ),
                at: now - TimeDelta::hours(6),
            },
            Note {
                id: 2,
                task: last_id.clone(),
                agent: "t3:worker".parse().unwrap(),
                kind: NoteKind::Finding,
                text: format!("finding-alpha: {}", "a".repeat(1_200)),
                at: now - TimeDelta::hours(5),
            },
            Note {
                id: 3,
                task: last_id.clone(),
                agent: "t3:worker".parse().unwrap(),
                kind: NoteKind::Finding,
                text: format!("finding-beta: {}", "b".repeat(1_200)),
                at: now - TimeDelta::hours(4),
            },
            Note {
                id: 4,
                task: last_id.clone(),
                agent: "t3:worker".parse().unwrap(),
                kind: NoteKind::Finding,
                text: format!("finding-gamma: {}", "g".repeat(1_200)),
                at: now - TimeDelta::hours(3),
            },
            Note {
                id: 5,
                task: last_id.clone(),
                agent: "t3:reviewer".parse().unwrap(),
                kind: NoteKind::Decision,
                text: format!("review: pass — verified PR #999 {}", "p".repeat(1_100)),
                at: now - TimeDelta::hours(2),
            },
            Note {
                id: 6,
                task: last_id.clone(),
                agent: "t3:goal".parse().unwrap(),
                kind: NoteKind::Decision,
                text: format!("goal review: filed factory-100 {}", "z".repeat(900)),
                at: now - TimeDelta::hours(1),
            },
        ];
        let big_last = make_detail(big_done[0].clone(), notes_with_goal_review.clone(), vec![]);
        let bounded = format_goal_context_with_dropped(
            &board,
            Some(&big_last),
            &big_done,
            &big_dropped,
            Some(now - TimeDelta::days(14)),
            &big_open,
        );

        let last_start = bounded
            .find("\n### Last finished task (")
            .expect("missing Last finished task section");
        let last_end = bounded[last_start + 1..]
            .find("\n### ")
            .map(|rel| last_start + 1 + rel)
            .unwrap_or(bounded.len());
        let last_section = &bounded[last_start..last_end];
        assert!(
            last_section.chars().count() <= GOAL_LAST_DONE_BUDGET,
            "Last finished task section exceeded GOAL_LAST_DONE_BUDGET ({} > {GOAL_LAST_DONE_BUDGET}):\n{last_section}",
            last_section.chars().count()
        );
        assert!(
            bounded.chars().count() <= SOFT_TOTAL_BUDGET,
            "goal prepack with 6 large last_done notes exceeded SOFT_TOTAL_BUDGET ({} > {SOFT_TOTAL_BUDGET})",
            bounded.chars().count()
        );
        let wrapped = crate::brief::append_prepacked_context(String::new(), &bounded);
        assert!(
            !wrapped.contains("... [truncated]"),
            "goal prepack with 6 large last_done notes must not tail-truncate under PREPACKED_CONTEXT_CHARS_MAX"
        );
        assert!(
            last_section.contains("goal review: filed factory-100"),
            "goal review: note must survive bounding: {last_section}"
        );
        assert!(
            last_section.contains("cut: legacy fan-out, dropped: low ROI"),
            "cut: dropped verdict line must survive bounding: {last_section}"
        );
        assert!(
            last_section.contains("review: pass — verified PR #999"),
            "newest decision note must survive bounding: {last_section}"
        );
        assert!(
            last_section.contains("board show factory-1 --detailed"),
            "truncated last_done notes must emit --detailed pointer: {last_section}"
        );
        assert!(
            !last_section.contains("finding-alpha:"),
            "older non-essential findings must be omitted to stay within GOAL_LAST_DONE_BUDGET: {last_section}"
        );
        assert!(
            wrapped.contains("factory-70 [blocked p2]")
                && wrapped.contains("Waiting for external credential rotation"),
            "blocked task in trailing Open/active section must survive intact: {wrapped}"
        );

        // 2. Live pre-goal-review case (no `goal review:` yet) with a standalone `cut: dropped`
        //    note plus 5 large decision/finding notes still stays bounded and keeps both
        //    `cut: dropped` and the newest `review: pass` decision.
        let mut pre_goal_notes = notes_with_goal_review[1..5].to_vec();
        pre_goal_notes.insert(
            0,
            Note {
                id: 10,
                task: last_id.clone(),
                agent: "t3:verdict".parse().unwrap(),
                kind: NoteKind::Decision,
                text: format!(
                    "cut: dropped redundant telemetry task — {}",
                    "c".repeat(1_000)
                ),
                at: now - TimeDelta::hours(6),
            },
        );
        let pre_goal_last = make_detail(big_done[0].clone(), pre_goal_notes, vec![]);
        let pre_goal_ctx = format_goal_context_with_dropped(
            &board,
            Some(&pre_goal_last),
            &big_done,
            &big_dropped,
            Some(now - TimeDelta::days(14)),
            &big_open,
        );
        let pg_start = pre_goal_ctx
            .find("\n### Last finished task (")
            .expect("missing Last finished task section");
        let pg_end = pre_goal_ctx[pg_start + 1..]
            .find("\n### ")
            .map(|rel| pg_start + 1 + rel)
            .unwrap_or(pre_goal_ctx.len());
        let pg_section = &pre_goal_ctx[pg_start..pg_end];
        assert!(
            pg_section.chars().count() <= GOAL_LAST_DONE_BUDGET,
            "pre-goal Last finished task exceeded GOAL_LAST_DONE_BUDGET ({} > {GOAL_LAST_DONE_BUDGET})",
            pg_section.chars().count()
        );
        assert!(
            pg_section.contains("cut: dropped redundant telemetry task"),
            "standalone cut: dropped note must survive bounding: {pg_section}"
        );
        assert!(
            pg_section.contains("review: pass — verified PR #999"),
            "newest decision note must survive bounding: {pg_section}"
        );
        assert!(
            pg_section.contains("board show factory-1 --detailed"),
            "truncated pre-goal notes must emit --detailed pointer: {pg_section}"
        );
        assert!(
            !crate::brief::append_prepacked_context(String::new(), &pre_goal_ctx)
                .contains("... [truncated]"),
            "pre-goal context with 5 large notes must not tail-truncate"
        );

        // 3. Non-goal check: `write_notes_preserving_key_kinds` (used by Worker/Review/Verdict/
        //    Triage) still includes every decision/finding note intact.
        let mut preserved = String::new();
        write_notes_preserving_key_kinds(
            &mut preserved,
            &last_id,
            &notes_with_goal_review,
            &BTreeMap::new(),
            MAX_PLAIN_NOTES_BATCH,
            GOAL_LAST_DONE_BUDGET,
        );
        for needle in [
            "cut: legacy fan-out, dropped: low ROI",
            "finding-alpha:",
            "finding-beta:",
            "finding-gamma:",
            "review: pass — verified PR #999",
            "goal review: filed factory-100",
        ] {
            assert!(
                preserved.contains(needle),
                "write_notes_preserving_key_kinds must keep `{needle}` for non-Goal prepack: {preserved}"
            );
        }
    }

    #[test]
    fn goal_context_ranks_blocked_ahead_of_open_even_with_twenty_plus_open_tasks() {
        let now = ts("2026-12-31T12:00:00Z");
        let board = make_board(vec!["github.com/o/r".to_owned()], now);

        let mut tasks: Vec<Task> = (1..=25)
            .map(|n| {
                let mut t = make_task(
                    &format!("factory-{n}"),
                    &format!("Plain open backlog task {n}"),
                    TaskStatus::Open,
                );
                if n <= 5 {
                    t.priority = Priority::P1;
                }
                t
            })
            .collect();

        let doing = make_task("factory-90", "Active worker task", TaskStatus::Doing);
        let review = make_task("factory-91", "PR awaiting review", TaskStatus::Review);

        let mut blocked_p3 = make_task("factory-92", "Low-prio blocked task", TaskStatus::Blocked);
        blocked_p3.priority = Priority::P3;
        blocked_p3.blocked_reason = Some("Waiting on user design choice".to_owned());

        let mut blocked_p1 = make_task("factory-93", "Urgent blocked task", TaskStatus::Blocked);
        blocked_p1.priority = Priority::P1;
        blocked_p1.blocked_reason = Some("Missing production secret".to_owned());

        tasks.push(blocked_p3);
        tasks.push(blocked_p1);
        tasks.push(review);
        tasks.push(doing);

        let text = format_goal_context_with_dropped(&board, None, &[], &[], None, &tasks);

        let pos_doing = text
            .find("factory-90 [doing p2] Active worker task")
            .expect("doing task missing");
        let pos_review = text
            .find("factory-91 [review p2] PR awaiting review")
            .expect("review task missing");
        let pos_blocked_p1 = text
            .find("factory-93 [blocked p1] Urgent blocked task — Missing production secret")
            .expect("blocked p1 task with reason missing");
        let pos_blocked_p3 = text
            .find("factory-92 [blocked p3] Low-prio blocked task — Waiting on user design choice")
            .expect("blocked p3 task with reason missing");
        let pos_open_p1 = text
            .find("factory-1 [open p1] Plain open backlog task 1")
            .expect("open p1 task missing");

        assert!(
            pos_doing < pos_review
                && pos_review < pos_blocked_p1
                && pos_blocked_p1 < pos_blocked_p3
                && pos_blocked_p3 < pos_open_p1,
            "expected Doing -> Review -> Blocked (by priority) -> Open ordering:\n{text}"
        );
        assert!(
            text.chars().count() <= SOFT_TOTAL_BUDGET,
            "goal prepack exceeded SOFT_TOTAL_BUDGET"
        );
        assert!(
            !crate::brief::append_prepacked_context(String::new(), &text)
                .contains("... [truncated]"),
            "goal prepack with 25+ open/blocked tasks must not tail-truncate"
        );
    }
}
