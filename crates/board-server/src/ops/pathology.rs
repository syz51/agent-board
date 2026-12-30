//! Automated scheduling pathology signals (`docs/SCHEDULER_DESIGN.md`, Section 6.2).
//!
//! Runs periodically in the server sweeper with an injectable clock, detecting chronic
//! pathologies and filing deduplicated `FeedbackSource::Signal` items on `feedback_board`
//! while using `pathology_state` to prevent 60-second sweeper alert storms.

use std::collections::{BTreeMap, HashMap, HashSet};

use board_proto::{
    AgentId, Board, BoardSlug, BoardStatus, DeviceEntry, DeviceName, DeviceStatus,
    DeviceStatusSource, FEEDBACK_SIGNATURE_MAX, TaintEffect, Task, TaskId,
};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::auth::hex;
use crate::db::{Ctx, parse_id, ready_sql};
use crate::error::Result;
use crate::ops::devices::list_entries as list_device_entries;
use crate::ops::dispatch::{effective_device_taints, is_tolerated, task_weight_and_units};
use crate::ops::feedback::file_signal;
use crate::ops::runs::{board_worker_wake_ms_by_board, last_ready_ms_for_worker_with_board_wake};
use crate::store::{list_boards, load_tasks};

/// Minimum interval between repeated reports for the same pathology signature (1 hour).
const PATHOLOGY_COOLDOWN_MS: i64 = 3_600_000;
/// Rolling window for orphan storms and runner spawn failures (1 hour).
const ROLLING_HOUR_MS: i64 = 3_600_000;
/// Rolling window for conflict-key contention ratio (24 hours).
const ROLLING_DAY_MS: i64 = 24 * 3_600_000;
/// Maximum running duration (ms) for a failed run to count as a fast spawn failure (30s).
const FAST_SPAWN_FAIL_MS: i64 = 30_000;
/// Minimum conflict-key holds in 24h before `conflict_hot` can trigger.
/// Keeps brief single-file `:merge` serialization holds (e.g. 6-17 holds across active hours)
/// from firing false alerts while still catching sustained lock contention.
const CONFLICT_HOT_MIN_HOLDS: u32 = 30;
/// Minimum distinct UTC hours with conflict-key holds in 24h before `conflict_hot` can trigger.
const CONFLICT_HOT_MIN_HELD_HOURS: u32 = 3;
/// Minimum non-duplicate/non-shipped agent drops in 24h on one board before `drop_burst` fires.
const DROP_BURST_MIN_DROPS: usize = 5;
/// Minimum `cut: ..., dropped:` verdict clauses in 24h on one board before `drop_burst` fires.
const DROP_BURST_MIN_CUTS: usize = 3;

/// Summary of one [`sweep_pathologies`] execution (used for logging and tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PathologySweepSummary {
    pub filed: Vec<TaskId>,
    pub updated: Vec<TaskId>,
    pub skipped_cooldown: usize,
}

fn server_reporter() -> AgentId {
    "dispatch:server"
        .parse()
        .expect("dispatch:server is a valid AgentId")
}

fn device_reporter(device: &DeviceName) -> AgentId {
    AgentId::dispatch(device)
}

fn bounded_signature(prefix: &str, suffix: &str) -> String {
    let raw = format!("{prefix}:{suffix}");
    if raw.chars().count() <= FEEDBACK_SIGNATURE_MAX {
        return raw;
    }
    let digest = hex(&Sha256::digest(raw.as_bytes()));
    let keep = FEEDBACK_SIGNATURE_MAX.saturating_sub(13);
    let head: String = raw.chars().take(keep).collect();
    format!("{head}:{}", &digest[..12])
}

struct SignalEmission<'a> {
    kind: &'a str,
    about: &'a str,
    signature: String,
    title: String,
    body: String,
    summary: String,
    reporter: AgentId,
    first_seen_at: i64,
}

fn emit_with_cooldown(
    cx: &mut Ctx<'_>,
    sig: SignalEmission<'_>,
    out: &mut PathologySweepSummary,
) -> Result<()> {
    let now = cx.now_ms();
    let existing: Option<(Option<i64>, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT first_seen_at, last_filed_at FROM pathology_state WHERE signature = ?1",
        )?
        .query_row([&sig.signature], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;

    let first_seen = existing
        .and_then(|(f, _)| f)
        .map_or(sig.first_seen_at, |f| f.min(sig.first_seen_at));
    if let Some((_, Some(last_filed))) = existing
        && now.saturating_sub(last_filed) < PATHOLOGY_COOLDOWN_MS
    {
        cx.db.execute(
            "UPDATE pathology_state SET last_seen_at = ?2 WHERE signature = ?1",
            params![sig.signature, now],
        )?;
        out.skipped_cooldown += 1;
        return Ok(());
    }

    let (task_id, created) = file_signal(
        cx,
        sig.about,
        &sig.signature,
        &sig.title,
        &sig.body,
        &sig.summary,
        &sig.reporter,
    )?;
    if created {
        out.filed.push(task_id);
    } else {
        out.updated.push(task_id);
    }

    cx.db.execute(
        "INSERT INTO pathology_state (signature, kind, first_seen_at, last_seen_at, last_filed_at) \
         VALUES (?1, ?2, ?3, ?4, ?4) \
         ON CONFLICT(signature) DO UPDATE SET \
             first_seen_at = COALESCE(pathology_state.first_seen_at, excluded.first_seen_at), \
             last_seen_at = excluded.last_seen_at, \
             last_filed_at = excluded.last_filed_at",
        params![sig.signature, sig.kind, first_seen, now],
    )?;
    Ok(())
}

/// Runs all 6 automated scheduler/board pathology detectors against the current clock and
/// database state.
pub(crate) fn sweep_pathologies(cx: &mut Ctx<'_>) -> Result<PathologySweepSummary> {
    let mut out = PathologySweepSummary::default();
    detect_unschedulable(cx, &mut out)?;
    detect_starvation(cx, &mut out)?;
    detect_orphan_storm(cx, &mut out)?;
    detect_conflict_hot(cx, &mut out)?;
    detect_spawn_fail(cx, &mut out)?;
    detect_drop_burst(cx, &mut out)?;
    Ok(out)
}

fn device_matches_worker_task(
    device: &DeviceEntry,
    task: &Task,
    effective_requires: &[String],
    repo: Option<&str>,
    cost_units: u32,
) -> bool {
    let taints = effective_device_taints(device);
    for taint in &taints {
        if taint.effect == TaintEffect::NoSchedule && !is_tolerated(taint, &task.tolerations) {
            return false;
        }
    }
    for req_cap in effective_requires {
        if !board_proto::device_has_capability(&device.name, &device.capabilities, req_cap) {
            return false;
        }
    }
    let has_runner = if let Some(ref pref) = task.preferred_runner {
        device.runners.iter().any(|r| r == pref)
            || device
                .runners
                .iter()
                .any(|r| board_proto::is_llm_runner(r, &device.capabilities))
    } else {
        device
            .runners
            .iter()
            .any(|r| board_proto::is_llm_runner(r, &device.capabilities))
    };
    if !has_runner {
        return false;
    }
    if let Some(repo) = repo {
        let has_warm = device.repos.iter().any(|r| r == repo);
        let can_clone = crate::ops::dispatch::supports_on_demand_clone(
            &device.capabilities,
            &device.protocol_features,
        );
        if !has_warm && !can_clone {
            return false;
        }
    }
    if let Some(cap) = device.capacity
        && cap.weight_units < cost_units
    {
        return false;
    }
    true
}

/// Whether an offline or stale `sleepable` non-draining device can satisfy `task` once it
/// wakes:
/// - If it has heartbeated before (`heartbeat_at.is_some()`), matches against its last-known
///   capabilities, runners, repos, capacity, and taints via [`device_matches_worker_task`].
/// - If it has never heartbeated yet (`status == Offline`, no metadata yet), suppresses
///   `unschedulable` only when `task.requires` explicitly targets `device:<name>` and its
///   hard `NoSchedule` taints are tolerated.
fn sleeping_device_matches_worker_task(
    device: &DeviceEntry,
    task: &Task,
    effective_requires: &[String],
    repo: Option<&str>,
    cost_units: u32,
) -> bool {
    if !device.sleepable || device.drain || device.status == DeviceStatus::Online {
        return false;
    }
    if device.heartbeat_at.is_some() {
        return device_matches_worker_task(device, task, effective_requires, repo, cost_units);
    }
    let taints = effective_device_taints(device);
    for taint in &taints {
        if taint.effect == TaintEffect::NoSchedule && !is_tolerated(taint, &task.tolerations) {
            return false;
        }
    }
    let expected = board_proto::device_capability(&device.name);
    effective_requires
        .iter()
        .any(|req_cap| req_cap == &expected)
}

/// 1. `signal:scheduler:unschedulable` — ready `auto` task on an active autopilot board
///    matches zero online untainted non-draining devices for > `unschedulable_after_secs`,
///    excluding tasks whose matching device is an offline/stale `sleepable` host.
fn detect_unschedulable(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let threshold_ms = cx.s.unschedulable_after_ms();

    let boards: HashMap<BoardSlug, Board> = list_boards(cx)?
        .into_iter()
        .filter(|b| b.status == BoardStatus::Active && b.autopilot)
        .map(|b| (b.slug.clone(), b))
        .collect();
    if boards.is_empty() {
        return Ok(());
    }

    let all_devices = list_device_entries(cx)?;
    let online_devices: Vec<DeviceEntry> = all_devices
        .iter()
        .filter(|d| {
            d.status == DeviceStatus::Online
                && d.status_source == DeviceStatusSource::Heartbeat
                && !d.drain
        })
        .cloned()
        .collect();
    let sleeping_devices: Vec<DeviceEntry> = all_devices
        .into_iter()
        .filter(|d| d.sleepable && !d.drain && d.status != DeviceStatus::Online)
        .collect();

    let filter = format!(
        "{} AND t.auto = 1 \
         AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id) \
         AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active' AND b.autopilot = 1) \
         AND NOT EXISTS ( \
             SELECT 1 FROM runs r \
             WHERE r.task_id = t.id AND r.kind = 'worker' \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
         )",
        ready_sql("t")
    );
    let ready_tasks = load_tasks(cx, &filter, &Vec::new())?;

    let mut active_unschedulable_sigs: HashSet<String> = HashSet::new();
    let lease_repos_map = crate::ops::dispatch::load_task_lease_repos(cx, &ready_tasks, &boards)?;
    for task in ready_tasks {
        let Some(board) = boards.get(&task.board) else {
            continue;
        };
        let lease_repos = lease_repos_map
            .get(&task.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let repo = board_proto::resolve_task_repo(
            task.repo.as_deref(),
            &board.repos,
            &task.title,
            &task.body,
            &task.acceptance,
            lease_repos,
        );
        let (_, cost_units) = task_weight_and_units(&task);
        let effective_requires = board_proto::merge_requires(&board.requires, &task.requires);
        let any_match = online_devices.iter().any(|dev| {
            device_matches_worker_task(dev, &task, &effective_requires, repo.as_deref(), cost_units)
        });
        if any_match {
            continue;
        }
        let waited_on_sleeping = sleeping_devices.iter().any(|dev| {
            sleeping_device_matches_worker_task(
                dev,
                &task,
                &effective_requires,
                repo.as_deref(),
                cost_units,
            )
        });
        if waited_on_sleeping {
            continue;
        }

        let signature = bounded_signature("signal:scheduler:unschedulable", task.id.as_str());
        active_unschedulable_sigs.insert(signature.clone());

        // Track consecutive unschedulable duration starting from when zero online devices
        // first matched this task (not when the task was created), preserving `last_filed_at`.
        let prev_first_seen: Option<i64> = cx
            .db
            .prepare_cached("SELECT first_seen_at FROM pathology_state WHERE signature = ?1")?
            .query_row([&signature], |r| r.get::<_, Option<i64>>(0))
            .optional()?
            .flatten();
        let observed_since = prev_first_seen.unwrap_or(now);
        cx.db.execute(
            "INSERT INTO pathology_state (signature, kind, first_seen_at, last_seen_at, last_filed_at) \
             VALUES (?1, 'unschedulable', ?2, ?3, NULL) \
             ON CONFLICT(signature) DO UPDATE SET \
                 first_seen_at = COALESCE(pathology_state.first_seen_at, excluded.first_seen_at), \
                 last_seen_at = excluded.last_seen_at",
            params![signature, observed_since, now],
        )?;

        let waited_ms = now.saturating_sub(observed_since);
        if waited_ms < threshold_ms {
            continue;
        }

        let waited_mins = waited_ms / 60_000;
        let reqs = if effective_requires.is_empty() {
            "none".to_owned()
        } else {
            effective_requires.join(", ")
        };
        let title = format!(
            "scheduler: {} unschedulable for {}m (0/{} online devices match)",
            task.id,
            waited_mins,
            online_devices.len()
        );
        let body = format!(
            "{title}\n\nReady auto task {} on board {} has matched zero online untainted \
             non-draining devices for {} minutes (threshold: {}s).\n\n\
             Requires: {reqs}\n\
             Cost units: {cost_units}\n\
             Repo: {}\n\
             Online runner devices checked: {}",
            task.id,
            task.board,
            waited_mins,
            cx.s.unschedulable_after_secs,
            repo.as_deref().unwrap_or("none"),
            online_devices.len(),
        );
        let summary = format!(
            "{} unschedulable for {}m (0/{} online devices match)",
            task.id,
            waited_mins,
            online_devices.len()
        );
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "unschedulable",
                about: "scheduler",
                signature,
                title,
                body,
                summary,
                reporter: server_reporter(),
                first_seen_at: observed_since,
            },
            out,
        )?;
    }

    // Reset `first_seen_at` for tasks that became schedulable or closed, deleting the row
    // once its cooldown has expired (preserving `last_filed_at` while inside cooldown so a
    // flapping device cannot bypass the 1-hour deduplication window).
    let tracked: Vec<(String, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT signature, last_filed_at FROM pathology_state WHERE kind = 'unschedulable'",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (sig, last_filed_at) in tracked {
        if !active_unschedulable_sigs.contains(&sig) {
            let in_cooldown =
                last_filed_at.is_some_and(|lf| now.saturating_sub(lf) < PATHOLOGY_COOLDOWN_MS);
            if in_cooldown {
                cx.db.execute(
                    "UPDATE pathology_state SET first_seen_at = NULL WHERE signature = ?1",
                    [&sig],
                )?;
            } else {
                cx.db
                    .execute("DELETE FROM pathology_state WHERE signature = ?1", [&sig])?;
            }
        }
    }

    Ok(())
}

/// 2. `signal:scheduler:starvation` — an active autopilot board's ready `auto` task has
///    waited > `starvation_after_secs` (default 6h) while other boards claimed runs.
fn detect_starvation(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let window_ms = cx.s.starvation_after_ms();
    let from = now.saturating_sub(window_ms);

    let boards: HashMap<BoardSlug, Board> = list_boards(cx)?
        .into_iter()
        .filter(|b| b.status == BoardStatus::Active && b.autopilot)
        .map(|b| (b.slug.clone(), b))
        .collect();
    if boards.is_empty() {
        return Ok(());
    }

    let online_devices: Vec<DeviceEntry> = list_device_entries(cx)?
        .into_iter()
        .filter(|d| {
            d.status == DeviceStatus::Online
                && d.status_source == DeviceStatusSource::Heartbeat
                && !d.drain
        })
        .collect();

    // Load fresh usage readings so boards intentionally held by quota (`usage_stop_at` or
    // `pace_limit == 0`) are never falsely reported as starved.
    let fresh_usages: Vec<board_proto::Usage> = crate::ops::usage::list_buckets(cx)?
        .into_iter()
        .filter_map(|b| b.as_usage())
        .filter(|u| u.fresh(cx.now))
        .collect();

    // Count live worker occupancy per board (`doing` tasks union active managed worker runs)
    // so boards currently at their `parallel_tasks` cap are not falsely reported as starved.
    let mut board_occupied_tasks: HashMap<BoardSlug, HashSet<TaskId>> = HashMap::new();
    let mut board_taskless_workers: HashMap<BoardSlug, u32> = HashMap::new();
    {
        let mut stmt = cx
            .db
            .prepare_cached("SELECT board, id FROM tasks WHERE status = 'doing'")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let b: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
            let tid: TaskId = parse_id(&r.get::<_, String>(1)?)?;
            board_occupied_tasks.entry(b).or_default().insert(tid);
        }
    }
    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT board, task_id FROM runs \
             WHERE board IS NOT NULL AND origin = 'managed' AND kind = 'worker' \
               AND state IN ('leased', 'starting', 'running', 'waiting_external') \
               AND (lease_expires_at IS NULL OR lease_expires_at > ?1)",
        )?;
        let mut rows = stmt.query([now])?;
        while let Some(r) = rows.next()? {
            let b: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
            if let Some(tid) = r.get::<_, Option<String>>(1)? {
                board_occupied_tasks
                    .entry(b)
                    .or_default()
                    .insert(parse_id(&tid)?);
            } else {
                *board_taskless_workers.entry(b).or_insert(0) += 1;
            }
        }
    }

    // Count pre-merge `review` and post-merge deploy-pending tasks per board so boards
    // intentionally paused by worker review-backlog or deploy-backlog backpressure are not
    // falsely reported as starved.
    let review_tasks = load_tasks(
        cx,
        "t.status = 'review' AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active' AND b.autopilot = 1)",
        &Vec::new(),
    )?;
    let (review_count_by_board, deploy_backlog_by_board) =
        crate::ops::dispatch::count_review_and_deploy_backlogs(cx, &review_tasks)?;

    let filter = format!(
        "{} AND t.auto = 1 \
         AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id) \
         AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active' AND b.autopilot = 1) \
         AND NOT EXISTS ( \
             SELECT 1 FROM runs r \
             WHERE r.task_id = t.id AND r.kind = 'worker' \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
         )",
        ready_sql("t")
    );
    let ready_tasks = load_tasks(cx, &filter, &Vec::new())?;
    if ready_tasks.is_empty() {
        return Ok(());
    }

    // Preload each board's latest autopilot/active wake timestamp so boards that only
    // became dispatchable inside `[from, now]` get a full starvation window before alerting
    // and never report off-autopilot/paused backlog age as starvation duration.
    let board_woke_by_board = board_worker_wake_ms_by_board(cx, now)?;

    // Group schedulable ready tasks past `starvation_after_ms` by board, keeping the oldest.
    struct BoardWait {
        oldest_task: TaskId,
        oldest_ready_at: i64,
        waiting_count: u32,
    }
    let mut starved_candidates: BTreeMap<BoardSlug, BoardWait> = BTreeMap::new();
    for task in ready_tasks {
        let Some(board) = boards.get(&task.board) else {
            continue;
        };
        let board_woke = board_woke_by_board.get(&task.board).copied();
        if board_woke.is_some_and(|woke| now.saturating_sub(woke) < window_ms) {
            continue;
        }
        if !fresh_usages.is_empty()
            && fresh_usages.iter().all(|u| {
                u.over(board.usage_stop_at, cx.now).is_some()
                    || (!board.reserve_exempt && u.pace_limit(board.parallel_tasks, cx.now) == 0)
            })
        {
            continue;
        }
        let occupied = board_occupied_tasks
            .get(&task.board)
            .map_or(0, HashSet::len) as u32
            + board_taskless_workers
                .get(&task.board)
                .copied()
                .unwrap_or(0);
        if occupied >= board.parallel_tasks {
            continue;
        }
        let review_count = review_count_by_board.get(&task.board).copied().unwrap_or(0);
        if review_count >= crate::ops::dispatch::review_backlog_limit(board.parallel_tasks) {
            continue;
        }
        let deploy_count = deploy_backlog_by_board
            .get(&task.board)
            .copied()
            .unwrap_or(0);
        if deploy_count
            >= crate::ops::dispatch::deploy_backlog_limit(
                board.parallel_tasks,
                cx.s.deploy_batch_max_size_clamped(),
            )
        {
            continue;
        }
        let lease_repos = if task.repo.is_none() && board.repos.len() > 1 {
            crate::ops::dispatch::load_single_task_lease_repos(cx, &task.id)?
        } else {
            Vec::new()
        };
        let repo = board_proto::resolve_task_repo(
            task.repo.as_deref(),
            &board.repos,
            &task.title,
            &task.body,
            &task.acceptance,
            &lease_repos,
        );
        let (_, cost_units) = task_weight_and_units(&task);
        let effective_requires = board_proto::merge_requires(&board.requires, &task.requires);
        let any_match = online_devices.iter().any(|dev| {
            device_matches_worker_task(dev, &task, &effective_requires, repo.as_deref(), cost_units)
        });
        if !any_match {
            continue;
        }
        let ready_at =
            last_ready_ms_for_worker_with_board_wake(cx, &task.id, now, None, board_woke)?
                .unwrap_or_else(|| task.created_at.timestamp_millis());
        if now.saturating_sub(ready_at) < window_ms {
            continue;
        }
        let entry = starved_candidates
            .entry(task.board.clone())
            .or_insert_with(|| BoardWait {
                oldest_task: task.id.clone(),
                oldest_ready_at: ready_at,
                waiting_count: 0,
            });
        entry.waiting_count += 1;
        if ready_at < entry.oldest_ready_at {
            entry.oldest_ready_at = ready_at;
            entry.oldest_task = task.id;
        }
    }
    if starved_candidates.is_empty() {
        return Ok(());
    }

    // Count recent managed `worker` runs per board in `[from, now]` (excluding non-worker
    // judge/curate/triage/merge/housekeeping runs so brief maintenance runs on other boards
    // never trigger false worker-starvation alerts).
    let mut runs_by_board: HashMap<BoardSlug, u32> = HashMap::new();
    let mut total_recent_runs: u32 = 0;
    let mut stmt = cx.db.prepare_cached(
        "SELECT board, COUNT(*) FROM runs \
         WHERE board IS NOT NULL AND origin = 'managed' \
           AND kind = 'worker' \
           AND created_at >= ?1 \
         GROUP BY board",
    )?;
    let mut rows = stmt.query([from])?;
    while let Some(r) = rows.next()? {
        let slug: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
        let count: u32 = r.get(1)?;
        runs_by_board.insert(slug, count);
        total_recent_runs = total_recent_runs.saturating_add(count);
    }
    drop(rows);

    // Skip any board that was intentionally held by quota or review/deploy backpressure
    // within `[from, now]` so lifting weekly pace control or clearing a review/deploy
    // backlog never fires spurious wake-up starvation alerts before the board has had a
    // full unheld starvation window to claim work.
    let mut recently_held_boards: HashSet<BoardSlug> = HashSet::new();
    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT DISTINCT board FROM scheduler_holds \
             WHERE board IS NOT NULL AND at >= ?1 \
               AND (reason = 'quota' \
                    OR (reason = 'capacity' AND detail LIKE '%paused new workers while%'))",
        )?;
        let mut rows = stmt.query([from])?;
        while let Some(r) = rows.next()? {
            recently_held_boards.insert(parse_id(&r.get::<_, String>(0)?)?);
        }
    }

    for (board, wait) in starved_candidates {
        if recently_held_boards.contains(&board) {
            continue;
        }
        let board_runs = runs_by_board.get(&board).copied().unwrap_or(0);
        let other_runs = total_recent_runs.saturating_sub(board_runs);
        if board_runs > 0 || other_runs == 0 {
            continue;
        }
        // Also skip if a long-running managed worker run on this board finished inside
        // `[from, now]` (its `created_at` predates `from`, so `runs_by_board` missed it).
        let had_recent_worker_completion: bool = cx
            .db
            .prepare_cached(
                "SELECT EXISTS( \
                     SELECT 1 FROM runs \
                     WHERE board = ?1 AND origin = 'managed' AND kind = 'worker' \
                       AND state IN ('succeeded', 'failed', 'orphaned', 'preempted', 'cancelled') \
                       AND ended_at >= ?2 \
                 )",
            )?
            .query_row(params![board.as_str(), from], |r| r.get(0))?;
        if had_recent_worker_completion {
            continue;
        }
        let waited_hours = (now.saturating_sub(wait.oldest_ready_at) as f64) / 3_600_000.0;
        let signature = bounded_signature("signal:scheduler:starvation", board.as_str());
        let title = format!(
            "scheduler: board {board} starved for {waited_hours:.1}h ({other_runs} worker runs on other boards)"
        );
        let body = format!(
            "{title}\n\nBoard {board} has {} ready auto task(s) (oldest: {}, waiting \
             {waited_hours:.1}h >= threshold {}s) with 0 managed worker runs claimed in the window \
             while other boards claimed {other_runs} managed worker run(s).\n\n\
             Inspect `GET /v1/stats/scheduler` and consider raising `w_age` or `w_fair` via \
             `board admin replay-schedule`.",
            wait.waiting_count, wait.oldest_task, cx.s.starvation_after_secs,
        );
        let summary = format!(
            "board {board} starved {waited_hours:.1}h ({} ready, 0 worker runs vs {other_runs} on other boards)",
            wait.waiting_count
        );
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "starvation",
                about: "scheduler",
                signature,
                title,
                body,
                summary,
                reporter: server_reporter(),
                first_seen_at: wait.oldest_ready_at,
            },
            out,
        )?;
    }
    Ok(())
}

/// 3. `signal:scheduler:orphan_storm` — a device orphaned >= `orphan_storm_count` (default 3)
///    runs within a rolling 1-hour window.
fn detect_orphan_storm(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let from = now.saturating_sub(ROLLING_HOUR_MS);
    let threshold = cx.s.orphan_storm_count;

    let rows: Vec<(DeviceName, u32, i64)> = cx
        .db
        .prepare_cached(
            "SELECT device, COUNT(*), MIN(COALESCE(ended_at, updated_at)) FROM runs \
             WHERE state = 'orphaned' AND COALESCE(ended_at, updated_at) >= ?1 \
             GROUP BY device HAVING COUNT(*) >= ?2 ORDER BY device",
        )?
        .query_map(params![from, threshold], |r| {
            Ok((parse_id(&r.get::<_, String>(0)?)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;

    for (device, count, first_at) in rows {
        let run_ids: Vec<String> = cx
            .db
            .prepare_cached(
                "SELECT id FROM runs \
                 WHERE device = ?1 AND state = 'orphaned' AND COALESCE(ended_at, updated_at) >= ?2 \
                 ORDER BY COALESCE(ended_at, updated_at) DESC LIMIT 10",
            )?
            .query_map(params![device.as_str(), from], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;

        let signature = bounded_signature("signal:scheduler:orphan_storm", device.as_str());
        let title = format!("scheduler: orphan storm on {device} ({count} runs in 1h)");
        let body = format!(
            "{title}\n\nDevice {device} orphaned {count} run(s) within the last 1 hour \
             (threshold: {threshold}).\n\n\
             Recent orphaned runs: {}\n\
             Check device sleep/network stability, daemon lease renewal heartbeats, or \
             `lease_ttl_secs`.",
            run_ids.join(", "),
        );
        let summary = format!("device {device} orphaned {count} runs in rolling 1h window");
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "orphan_storm",
                about: "scheduler",
                signature,
                title,
                body,
                summary,
                reporter: device_reporter(&device),
                first_seen_at: first_at,
            },
            out,
        )?;
    }
    Ok(())
}

/// 4. `signal:scheduler:conflict_hot` — a `conflict_key` held claims for >= `conflict_hot_percent`
///    (default 30%) of active hours over a rolling 24h window (with at least
///    [`CONFLICT_HOT_MIN_HOLDS`] holds across at least [`CONFLICT_HOT_MIN_HELD_HOURS`] distinct
///    UTC hours).
fn detect_conflict_hot(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let from = now.saturating_sub(ROLLING_DAY_MS);
    let pct_threshold = f64::from(cx.s.conflict_hot_percent);

    let active_hours: u32 = cx.db.query_row(
        "SELECT COUNT(*) FROM ( \
             SELECT created_at / 3600000 AS hr FROM runs WHERE created_at >= ?1 \
             UNION \
             SELECT at / 3600000 AS hr FROM scheduler_holds WHERE at >= ?1 \
         )",
        [from],
        |r| r.get(0),
    )?;
    if active_hours == 0 {
        return Ok(());
    }

    let rows: Vec<(String, u32, u32, i64)> = cx
        .db
        .prepare_cached(
            "SELECT conflict_key, COUNT(*), COUNT(DISTINCT at / 3600000), MIN(at) \
             FROM scheduler_holds \
             WHERE reason = 'conflict_key' AND conflict_key IS NOT NULL AND at >= ?1 \
             GROUP BY conflict_key \
             HAVING COUNT(*) >= ?2 AND COUNT(DISTINCT at / 3600000) >= ?3 \
             ORDER BY COUNT(*) DESC, conflict_key",
        )?
        .query_map(
            params![from, CONFLICT_HOT_MIN_HOLDS, CONFLICT_HOT_MIN_HELD_HOURS],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
        .collect::<rusqlite::Result<_>>()?;

    for (key, holds, held_hours, first_at) in rows {
        if u64::from(held_hours) * 100
            < u64::from(active_hours) * u64::from(cx.s.conflict_hot_percent)
        {
            continue;
        }
        let ratio_pct = (f64::from(held_hours) * 100.0) / f64::from(active_hours);
        let signature = bounded_signature("signal:scheduler:conflict_hot", &key);
        let title = format!(
            "scheduler: conflict key {key} hot ({ratio_pct:.0}% of active hours, {holds} holds)"
        );
        let body = format!(
            "{title}\n\nConflict key `{key}` blocked claims in {held_hours}/{active_hours} \
             active hours ({ratio_pct:.1}% >= {pct_threshold:.0}%) with {holds} recorded hold(s) \
             over the last 24 hours.\n\n\
             Consider shortening merge/write lock hold times or tuning concurrency caps."
        );
        let summary = format!(
            "conflict key {key} held {held_hours}/{active_hours} active hours ({ratio_pct:.1}%, {holds} holds)"
        );
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "conflict_hot",
                about: "scheduler",
                signature,
                title,
                body,
                summary,
                reporter: server_reporter(),
                first_seen_at: first_at,
            },
            out,
        )?;
    }
    Ok(())
}

/// 5. `signal:runner:spawn_fail` — a `(device, runner)` pair had >= `spawn_fail_count`
///    (default 3) fast `failed` runs (`running_secs <= 30` or never started) within 1 hour.
fn detect_spawn_fail(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let from = now.saturating_sub(ROLLING_HOUR_MS);
    let threshold = cx.s.spawn_fail_count;

    let rows: Vec<(DeviceName, String, u32, i64)> = cx
        .db
        .prepare_cached(
            "SELECT device, runner, COUNT(*), MIN(COALESCE(ended_at, updated_at)) FROM runs \
             WHERE state = 'failed' \
               AND COALESCE(ended_at, updated_at) >= ?1 \
               AND (started_at IS NULL OR (COALESCE(ended_at, updated_at) - started_at) <= ?2) \
             GROUP BY device, runner \
             HAVING COUNT(*) >= ?3 \
             ORDER BY device, runner",
        )?
        .query_map(params![from, FAST_SPAWN_FAIL_MS, threshold], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    for (device, runner, count, first_at) in rows {
        let run_ids: Vec<String> = cx
            .db
            .prepare_cached(
                "SELECT id FROM runs \
                 WHERE device = ?1 AND runner = ?2 AND state = 'failed' \
                   AND COALESCE(ended_at, updated_at) >= ?3 \
                   AND (started_at IS NULL OR (COALESCE(ended_at, updated_at) - started_at) <= ?4) \
                 ORDER BY COALESCE(ended_at, updated_at) DESC LIMIT 10",
            )?
            .query_map(
                params![device.as_str(), &runner, from, FAST_SPAWN_FAIL_MS],
                |r| r.get(0),
            )?
            .collect::<rusqlite::Result<_>>()?;

        let signature =
            bounded_signature("signal:runner:spawn_fail", &format!("{device}:{runner}"));
        let title = format!("runner: {runner} on {device} failed fast {count} times in 1h");
        let body = format!(
            "{title}\n\nRunner `{runner}` on device `{device}` had {count} fast failed run(s) \
             (<= 30s or never started) within the last 1 hour (threshold: {threshold}).\n\n\
             Recent failed runs: {}\n\
             Verify binary availability, auth/env, and local worktree state on `{device}`.",
            run_ids.join(", "),
        );
        let summary = format!("runner {runner} on {device} had {count} fast spawn failures in 1h");
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "spawn_fail",
                about: "runner",
                signature,
                title,
                body,
                summary,
                reporter: device_reporter(&device),
                first_seen_at: first_at,
            },
            out,
        )?;
    }
    Ok(())
}

fn reason_has_word(reason: &str, word: &str) -> bool {
    reason
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| tok == word)
}

/// Returns true if `haystack` contains `phrase` at ASCII alphanumeric boundaries on edges where
/// `phrase` starts or ends with an ASCII alphanumeric byte. When `reject_negated` is true,
/// matches immediately preceded by a negation word (`not`, `never`, `isn't`, etc.) are skipped.
fn contains_bounded_phrase(haystack: &str, phrase: &str, reject_negated: bool) -> bool {
    let bytes = haystack.as_bytes();
    let check_start = phrase
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric);
    let check_end = phrase
        .as_bytes()
        .last()
        .is_some_and(u8::is_ascii_alphanumeric);
    let mut offset = 0;
    while let Some(pos) = haystack[offset..].find(phrase) {
        let start = offset + pos;
        let end = start + phrase.len();
        let start_ok = !check_start || start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let end_ok = !check_end || end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if start_ok && end_ok {
            let negated = reject_negated
                && haystack[..start]
                    .trim_end()
                    .rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '\'')
                    .next()
                    .is_some_and(|prev| {
                        matches!(
                            prev,
                            "not"
                                | "never"
                                | "isn't"
                                | "wasn't"
                                | "aren't"
                                | "weren't"
                                | "haven't"
                                | "hasn't"
                        )
                    });
            if !negated {
                return true;
            }
        }
        offset = start + haystack[start..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

fn has_numbered_ref(lower: &str, prefixes: &[&str]) -> bool {
    let bytes = lower.as_bytes();
    for prefix in prefixes {
        let check_start = prefix
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric);
        let mut offset = 0;
        while let Some(pos) = lower[offset..].find(prefix) {
            let start = offset + pos;
            let after = start + prefix.len();
            let start_ok = !check_start || start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
            if start_ok && bytes.get(after).is_some_and(u8::is_ascii_digit) {
                return true;
            }
            offset = start + lower[start..].chars().next().map_or(1, char::len_utf8);
        }
    }
    false
}

fn has_commit_hash(lower: &str) -> bool {
    if lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| {
            (7..=40).contains(&tok.len())
                && tok.bytes().all(|b| b.is_ascii_hexdigit())
                && tok.bytes().any(|b| b.is_ascii_digit())
                && tok.bytes().any(|b| b.is_ascii_alphabetic())
        })
    {
        return true;
    }
    let bytes = lower.as_bytes();
    let mut offset = 0;
    while let Some(pos) = lower[offset..].find("commit ") {
        let start = offset + pos;
        let start_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        if start_ok {
            let rest = lower[start + "commit ".len()..].trim_start_matches(['`', '"', '\'']);
            let tok = rest
                .split(|c: char| !c.is_ascii_alphanumeric())
                .next()
                .unwrap_or("");
            if (7..=40).contains(&tok.len()) && tok.bytes().all(|b| b.is_ascii_hexdigit()) {
                return true;
            }
        }
        offset = start + 1;
    }
    false
}

fn has_file_ext(segment: &str) -> bool {
    let Some((stem, ext)) = segment.rsplit_once('.') else {
        return false;
    };
    !stem.is_empty()
        && stem.bytes().any(|b| b.is_ascii_alphabetic())
        && (1..=8).contains(&ext.len())
        && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        && ext.bytes().any(|b| b.is_ascii_alphabetic())
}

fn has_file_path(lower: &str) -> bool {
    const WRAP: &[char] = &[
        '(', ')', '[', ']', '{', '}', '<', '>', '\'', '"', '`', ',', ';', '!', '?',
    ];
    for raw in lower.split_whitespace() {
        let token = raw.trim_matches(WRAP).trim_end_matches(['.', ':']);
        if token.is_empty() || token.contains("://") {
            continue;
        }
        let (before_line, has_line) = match token.split_once(':') {
            Some((p, rest)) if rest.as_bytes().first().is_some_and(u8::is_ascii_digit) => (p, true),
            _ => (token, false),
        };
        let path_part = before_line.split_once('#').map_or(before_line, |(p, _)| p);

        if path_part.contains('/') {
            let segments: Vec<&str> = path_part.split('/').filter(|s| !s.is_empty()).collect();
            if segments.len() < 2 {
                continue;
            }
            let all_path_chars = segments.iter().all(|seg| {
                seg.bytes().all(|b| {
                    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'~' | b'*')
                })
            });
            if !all_path_chars {
                continue;
            }
            let has_alpha_seg = segments
                .iter()
                .any(|seg| seg.bytes().any(|b| b.is_ascii_alphabetic()));
            if !has_alpha_seg {
                continue;
            }
            let explicit_root = path_part.starts_with('/')
                || path_part.starts_with("./")
                || path_part.starts_with("~/");
            if segments.last().is_some_and(|last| has_file_ext(last)) || explicit_root {
                return true;
            }
        } else if has_line && has_file_ext(path_part) {
            return true;
        }
    }
    false
}

fn has_task_id_marker(lower: &str, board_slugs: &HashSet<String>) -> bool {
    const NON_TASK_PREFIXES: &[&str] = &[
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec",
        "sha", "utf", "ascii", "iso", "rfc", "http", "https", "tls", "ssl", "ipv", "base", "x86",
        "arm", "ec", "step", "phase", "part", "item", "issue", "level", "tier", "priority",
        "version", "stage", "round", "attempt", "retry", "day", "week", "month", "year", "hour",
        "min", "sec",
    ];

    for raw in lower.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-')) {
        let tok = raw.trim_matches('-');
        let Some((slug, num)) = tok.rsplit_once('-') else {
            continue;
        };
        if !(1..=6).contains(&num.len())
            || num.starts_with('0')
            || !num.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        if slug.is_empty()
            || slug.len() > 40
            || !slug.as_bytes()[0].is_ascii_alphabetic()
            || slug.ends_with('-')
            || slug.contains("--")
        {
            continue;
        }
        if board_slugs.contains(slug) {
            return true;
        }
        if slug.len() >= 2 && !NON_TASK_PREFIXES.contains(&slug) {
            return true;
        }
    }
    false
}

fn has_drop_evidence(lower: &str, board_slugs: &HashSet<String>) -> bool {
    has_numbered_ref(
        lower,
        &["pr #", "pr#", "pull request #", "/pull/", "note #"],
    ) || contains_bounded_phrase(lower, "evidence:", false)
        || contains_bounded_phrase(lower, "audit (", false)
        || reason_has_word(lower, "audited")
        || has_commit_hash(lower)
        || has_file_path(lower)
        || has_task_id_marker(lower, board_slugs)
}

fn is_excluded_drop_reason(reason: &str, board_slugs: &HashSet<String>) -> bool {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("duplicate")
        || lower.contains("superseded")
        || lower.contains("user dropped")
        || lower.contains("user-directed drop")
        || lower.contains("user chose to drop")
        || lower.starts_with("verdict: merge")
    {
        return true;
    }

    const ALREADY_DONE_PHRASES: &[&str] = &[
        "already shipped",
        "already implemented",
        "already fixed",
        "already resolved",
        "already solved",
        "already landed",
        "already merged",
        "already done",
        "already complete",
        "already completed",
        "already addressed",
    ];
    if ALREADY_DONE_PHRASES
        .iter()
        .any(|phrase| contains_bounded_phrase(&lower, phrase, true))
    {
        return true;
    }

    if !has_drop_evidence(&lower, board_slugs) {
        return false;
    }

    if contains_bounded_phrase(&lower, "obsolete", true) {
        return true;
    }

    const EVIDENCED_DONE_PHRASES: &[&str] = &[
        "completed:",
        "completed in",
        "completed by",
        "completed (",
        "implemented:",
        "implemented in",
        "implemented by",
        "implemented for",
        "implemented (",
        "long complete",
    ];
    EVIDENCED_DONE_PHRASES
        .iter()
        .any(|phrase| contains_bounded_phrase(&lower, phrase, true))
}

/// 6. `signal:board:drop_burst` — a board saw >= `DROP_BURST_MIN_DROPS` (5) non-duplicate /
///    non-already-done / non-evidenced-obsolete agent drops OR >= `DROP_BURST_MIN_CUTS` (3)
///    `cut: ..., dropped:` verdict clauses in the last 24 hours. Surfaces potential information
///    loss to `board-feedback` for automated healing audit.
fn detect_drop_burst(cx: &mut Ctx<'_>, out: &mut PathologySweepSummary) -> Result<()> {
    let now = cx.now_ms();
    let from = now.saturating_sub(ROLLING_DAY_MS);

    #[derive(Default)]
    struct BoardDropActivity {
        dropped_tasks: Vec<(TaskId, i64)>,
        cut_clauses: Vec<(String, TaskId, i64)>,
        first_seen_at: Option<i64>,
    }

    let mut by_board: BTreeMap<BoardSlug, BoardDropActivity> = BTreeMap::new();

    let dropped_rows: Vec<(TaskId, BoardSlug, i64)> = cx
        .db
        .prepare_cached(
            "SELECT id, board, updated_at FROM tasks \
             WHERE status = 'dropped' AND updated_at >= ?1 \
               AND NOT EXISTS (SELECT 1 FROM feedback f \
                               WHERE f.task = tasks.id AND f.resolution IS NOT NULL) \
             ORDER BY updated_at DESC, number DESC",
        )?
        .query_map([from], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let board_slugs: HashSet<String> = if dropped_rows.is_empty() {
        HashSet::new()
    } else {
        cx.db
            .prepare_cached("SELECT slug FROM boards")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<_>>()?
    };

    for (task_id, board, updated_at) in dropped_rows {
        let (dropped_by, reason) = crate::ops::updates::load_drop_attribution(cx, &task_id)?;
        // Direct user drops (`dropped_by.is_none()`) are intentional user calls; skip them.
        if dropped_by.is_none() {
            continue;
        }
        if let Some(reason) = reason
            && is_excluded_drop_reason(&reason, &board_slugs)
        {
            continue;
        }
        let entry = by_board.entry(board).or_default();
        entry.dropped_tasks.push((task_id, updated_at));
        entry.first_seen_at = Some(
            entry
                .first_seen_at
                .map_or(updated_at, |f| f.min(updated_at)),
        );
    }

    let cut_rows: Vec<(i64, TaskId, BoardSlug, i64, String)> = cx
        .db
        .prepare_cached(
            "SELECT n.id, n.task, t.board, n.at, n.text \
             FROM notes n \
             JOIN tasks t ON t.id = n.task \
             WHERE n.kind = 'decision' AND n.at >= ?1 \
               AND lower(ltrim(n.text)) LIKE 'verdict:%' \
               AND lower(n.text) LIKE '%cut:%' \
             ORDER BY n.at DESC, n.id DESC",
        )?
        .query_map([from], |r| {
            Ok((
                r.get(0)?,
                parse_id(&r.get::<_, String>(1)?)?,
                parse_id(&r.get::<_, String>(2)?)?,
                r.get(3)?,
                r.get(4)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    for (note_id, task_id, board, at, text) in cut_rows {
        let cut_lines: Vec<String> = board_proto::extract_dropped_verdict_cuts(&text)
            .into_iter()
            .filter(|line| {
                let lower = line.to_ascii_lowercase();
                // Match exclusions strictly against the drop reason after `dropped:`,
                // never against the dropped item title/description.
                let reason = lower
                    .split_once("dropped:")
                    .map(|(_, r)| r.trim())
                    .unwrap_or("");
                !(reason_has_word(reason, "duplicate")
                    || reason_has_word(reason, "superseded")
                    || reason_has_word(reason, "intentional")
                    || reason_has_word(reason, "invariant")
                    || reason_has_word(reason, "guard")
                    || reason.contains("already "))
            })
            .collect();
        if cut_lines.is_empty() {
            continue;
        }
        let entry = by_board.entry(board).or_default();
        for _ in cut_lines {
            entry
                .cut_clauses
                .push((format!("{task_id}#{note_id}"), task_id.clone(), at));
        }
        entry.first_seen_at = Some(entry.first_seen_at.map_or(at, |f| f.min(at)));
    }

    for (board, activity) in by_board {
        let signature = bounded_signature("signal:board:drop_burst", board.as_str());
        // Anchor lookback to the latest resolved drop_burst signal for this board so resolving
        // a burst does not immediately re-trigger on the same pre-existing 24h drops/cuts.
        let last_resolved_at: Option<i64> = cx
            .db
            .prepare_cached(
                "SELECT MAX(COALESCE(t.done_at, t.updated_at)) \
                 FROM feedback f \
                 JOIN tasks t ON t.id = f.task \
                 WHERE f.signature = ?1 \
                   AND (f.resolution IS NOT NULL OR t.status IN ('done', 'dropped'))",
            )?
            .query_row([signature.as_str()], |r| r.get(0))?;
        let cutoff = last_resolved_at.map_or(from, |r| from.max(r));

        let dropped_tasks: Vec<TaskId> = activity
            .dropped_tasks
            .into_iter()
            .filter(|(_, at)| *at > cutoff)
            .map(|(id, _)| id)
            .collect();
        let filtered_cuts: Vec<(String, TaskId, i64)> = activity
            .cut_clauses
            .into_iter()
            .filter(|(_, _, at)| *at > cutoff)
            .collect();
        let distinct_cut_tasks: std::collections::HashSet<&TaskId> =
            filtered_cuts.iter().map(|(_, t, _)| t).collect();
        let mut cut_refs: Vec<String> = Vec::new();
        for (r, _, _) in &filtered_cuts {
            if !cut_refs.contains(r) {
                cut_refs.push(r.clone());
            }
        }

        let drop_count = dropped_tasks.len();
        // Require dropped verdict cuts across at least 2 distinct tasks so a single multi-item
        // bundle split does not misfire as a board-wide drop burst.
        let cut_count = if distinct_cut_tasks.len() >= 2 {
            filtered_cuts.len()
        } else {
            0
        };
        if drop_count < DROP_BURST_MIN_DROPS && cut_count < DROP_BURST_MIN_CUTS {
            continue;
        }
        let dropped_preview: Vec<&str> =
            dropped_tasks.iter().take(10).map(TaskId::as_str).collect();
        let cuts_preview: Vec<&str> = if cut_count > 0 {
            cut_refs.iter().take(10).map(String::as_str).collect()
        } else {
            Vec::new()
        };
        let title = format!(
            "board: {board} had {drop_count} agent drops and {cut_count} dropped verdict cuts in 24h"
        );
        let body = format!(
            "{title}\n\nBoard `{board}` exceeded the 24h drop/cut audit threshold \
             (drops: {drop_count}/{DROP_BURST_MIN_DROPS}, dropped verdict cut clauses: \
             {cut_count}/{DROP_BURST_MIN_CUTS}).\n\n\
             Dropped tasks: {}\n\
             Verdict cut notes: {}\n\n\
             Audit `GET /v1/updates?board={board}` and re-file or cool to Icebox any valid \
             defect that was dropped due to bundle crossfire or a judge misread.",
            if dropped_preview.is_empty() {
                "none".to_owned()
            } else {
                dropped_preview.join(", ")
            },
            if cuts_preview.is_empty() {
                "none".to_owned()
            } else {
                cuts_preview.join(", ")
            },
        );
        let summary = format!(
            "board {board}: {drop_count} agent drops + {cut_count} dropped verdict cuts in 24h"
        );
        emit_with_cooldown(
            cx,
            SignalEmission {
                kind: "drop_burst",
                about: "board",
                signature,
                title,
                body,
                summary,
                reporter: server_reporter(),
                first_seen_at: activity.first_seen_at.unwrap_or(now),
            },
            out,
        )?;
    }
    Ok(())
}
