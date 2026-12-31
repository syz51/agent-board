use std::collections::{BTreeMap, HashMap, HashSet};

use board_proto::{
    AgentState, BoardSchedulerStats, BoardSlug, BoardStats, DeviceName, DeviceRole,
    DeviceSchedulerStats, DeviceStatus, DispatchHoldReason, EvidenceKind, KindTokenStats,
    LatencyPercentiles, NewEvidence, PolicyVersionStats, SCHEDULER_HOLDS_LIMIT_DEFAULT,
    SCHEDULER_HOLDS_LIMIT_MAX, SCHEDULER_HOLDS_WINDOW_HOURS_DEFAULT, SchedulerHold,
    SchedulerHoldsResponse, SchedulerStats, Stats, TaskId, Timestamp,
};
use rusqlite::types::ValueRef;
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;

use crate::db::{Ctx, enum_str, parse_enum, parse_id, parse_json, ts};
use crate::error::{Result, invalid};
use crate::ops::devices::{check_token, list_entries as list_device_entries};

/// The longest window stats read, in days. The server keeps the history they read
/// (events and refused claims) this long; see [`prune_history`].
pub(crate) const MAX_DAYS: u32 = 365;

/// The most rows of each table that one [`prune_history`] transaction deletes, so pruning
/// never holds the write lock for long.
pub(crate) const PRUNE_BATCH: usize = 1_000;

/// Delivered or expired `sticky_wakes` stay this long before pruning.
pub(crate) const STICKY_WAKES_RETENTION_DAYS: i64 = 7;

/// Ended, unreferenced `agents` stay this long before pruning.
pub(crate) const ENDED_AGENTS_RETENTION_DAYS: i64 = 30;

const DAY_MS: i64 = 86_400_000;
const HOUR_MS: i64 = 3_600_000;

/// `GET /v1/scheduler/holds` query, validated by [`SchedulerHoldsFilter::new`].
#[derive(Deserialize)]
pub(crate) struct SchedulerHoldsQuery {
    pub board: Option<BoardSlug>,
    pub task: Option<TaskId>,
    pub device: Option<DeviceName>,
    pub reason: Option<DispatchHoldReason>,
    pub policy_version: Option<String>,
    pub since: Option<Timestamp>,
    pub limit: Option<u32>,
}

/// Validated filters for `GET /v1/scheduler/holds`.
pub(crate) struct SchedulerHoldsFilter {
    pub since: i64,
    pub board: Option<BoardSlug>,
    pub task: Option<TaskId>,
    pub device: Option<DeviceName>,
    pub reason: Option<String>,
    pub policy_version: Option<String>,
    pub limit: u32,
}

impl SchedulerHoldsFilter {
    /// Validates query parameters at the API boundary. `since` defaults to
    /// [`SCHEDULER_HOLDS_WINDOW_HOURS_DEFAULT`] hours back from now and never reaches back past
    /// the server's retention horizon; `limit` defaults to [`SCHEDULER_HOLDS_LIMIT_DEFAULT`].
    pub(crate) fn new(cx: &Ctx<'_>, q: SchedulerHoldsQuery) -> Result<Self> {
        let limit = q.limit.unwrap_or(SCHEDULER_HOLDS_LIMIT_DEFAULT);
        if !(1..=SCHEDULER_HOLDS_LIMIT_MAX).contains(&limit) {
            return Err(invalid(
                format!("limit={limit} is out of range"),
                format!("send limit between 1 and {SCHEDULER_HOLDS_LIMIT_MAX}"),
            ));
        }
        let reason = match q.reason {
            Some(DispatchHoldReason::Unknown) => {
                return Err(invalid(
                    "unknown scheduler hold reason filter",
                    "send reason as drain, quota, conflict_key, lease_overlap, capacity, taint, \
                     requires, parallel_tasks, judge_cap, runner, repo, spawn_backoff, \
                     load_spread or tier_yield",
                ));
            }
            Some(r) => Some(enum_str(&r)),
            None => None,
        };
        let policy_version = q
            .policy_version
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| check_token("policy_version", s, 64))
            .transpose()?;
        let now = cx.now_ms();
        let kept = now.saturating_sub(cx.s.error_retention_ms());
        let since = q.since.map_or_else(
            || now.saturating_sub(i64::from(SCHEDULER_HOLDS_WINDOW_HOURS_DEFAULT) * HOUR_MS),
            |at| at.timestamp_millis(),
        );
        Ok(Self {
            since: since.max(kept),
            board: q.board,
            task: q.task,
            device: q.device,
            reason,
            policy_version,
            limit,
        })
    }
}

/// `GET /v1/scheduler/holds`: lists recorded `scheduler_holds` rows matching `filter`,
/// newest first, plus the total matching count in the window.
pub(crate) fn scheduler_holds(
    cx: &Ctx<'_>,
    filter: &SchedulerHoldsFilter,
) -> Result<SchedulerHoldsResponse> {
    let board_str = filter.board.as_ref().map(BoardSlug::as_str);
    let task_str = filter.task.as_ref().map(TaskId::as_str);
    let device_str = filter.device.as_ref().map(DeviceName::as_str);
    let reason_str = filter.reason.as_deref();
    let policy_str = filter.policy_version.as_deref();

    let total_i64: i64 = cx
        .db
        .prepare_cached(
            "SELECT COUNT(*) FROM scheduler_holds \
             WHERE at >= ?1 \
               AND (?2 IS NULL OR board = ?2) \
               AND (?3 IS NULL OR task_id = ?3) \
               AND (?4 IS NULL OR device = ?4) \
               AND (?5 IS NULL OR reason = ?5) \
               AND (?6 IS NULL OR policy_version = ?6)",
        )?
        .query_row(
            params![
                filter.since,
                board_str,
                task_str,
                device_str,
                reason_str,
                policy_str
            ],
            |r| r.get(0),
        )?;
    let total = u32::try_from(total_i64.max(0)).unwrap_or(u32::MAX);

    let holds: Vec<SchedulerHold> = cx
        .db
        .prepare_cached(
            "SELECT id, at, board, task_id, device, reason, detail, conflict_key, policy_version \
             FROM scheduler_holds \
             WHERE at >= ?1 \
               AND (?2 IS NULL OR board = ?2) \
               AND (?3 IS NULL OR task_id = ?3) \
               AND (?4 IS NULL OR device = ?4) \
               AND (?5 IS NULL OR reason = ?5) \
               AND (?6 IS NULL OR policy_version = ?6) \
             ORDER BY at DESC, id DESC \
             LIMIT ?7",
        )?
        .query_map(
            params![
                filter.since,
                board_str,
                task_str,
                device_str,
                reason_str,
                policy_str,
                i64::from(filter.limit),
            ],
            |r| {
                let board: Option<BoardSlug> = r
                    .get::<_, Option<String>>(2)?
                    .map(|s| parse_id(&s))
                    .transpose()?;
                let task_id: Option<TaskId> = r
                    .get::<_, Option<String>>(3)?
                    .map(|s| parse_id(&s))
                    .transpose()?;
                let device: Option<DeviceName> = r
                    .get::<_, Option<String>>(4)?
                    .map(|s| parse_id(&s))
                    .transpose()?;
                let reason: DispatchHoldReason = parse_enum(&r.get::<_, String>(5)?)?;
                Ok(SchedulerHold {
                    id: r.get(0)?,
                    at: ts(r.get(1)?),
                    board,
                    task_id,
                    device,
                    reason,
                    detail: r.get(6)?,
                    conflict_key: r.get(7)?,
                    policy_version: r.get(8)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?;

    Ok(SchedulerHoldsResponse {
        since: ts(filter.since),
        holds,
        total,
        retention_days: cx.s.error_retention_days,
    })
}

/// Counts of stale rows removed in one [`prune_operational_tables`] transaction.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrunedOperational {
    pub sticky_wakes: usize,
    pub run_outcomes: usize,
    pub runs: usize,
    pub scheduler_evaluations: usize,
    pub agents: usize,
}

/// Deletes up to [`PRUNE_BATCH`] events and as many refused claims older than
/// [`MAX_DAYS`], oldest first. The newest event always stays, so the feed's position
/// (`max_seq`) holds. Returns how many events and refused claims went.
pub(crate) fn prune_history(cx: &Ctx<'_>) -> Result<(usize, usize)> {
    let before = cx.now_ms() - i64::from(MAX_DAYS) * 86_400_000;
    // Events are appended in time order, so the oldest by sequence are the old ones; taking
    // them by key reads at most one batch even when nothing is due.
    let events = cx.db.execute(
        "DELETE FROM events WHERE seq IN (SELECT seq FROM events ORDER BY seq LIMIT ?2) \
         AND at < ?1 AND seq < (SELECT MAX(seq) FROM events)",
        params![before, PRUNE_BATCH as i64],
    )?;
    let refusals = cx.db.execute(
        "DELETE FROM claim_refusals WHERE id IN \
         (SELECT id FROM claim_refusals WHERE at < ?1 ORDER BY at LIMIT ?2)",
        params![before, PRUNE_BATCH as i64],
    )?;
    Ok((events, refusals))
}

/// Deletes up to [`PRUNE_BATCH`] stale rows from each operational table so long-running
/// servers stay bounded:
/// - delivered/expired `sticky_wakes` older than [`STICKY_WAKES_RETENTION_DAYS`];
/// - `run_outcomes`, terminal `runs`, and `scheduler_evaluations` older than [`MAX_DAYS`]
///   (always keeping the newest `scheduler_evaluations` row and any evaluation linked to
///   an open feedback task);
/// - ended, unreferenced non-dispatch `agents` older than [`ENDED_AGENTS_RETENTION_DAYS`]
///   (cleaning up their dependent `board_members`, `handoffs`, and `touches` rows first).
pub(crate) fn prune_operational_tables(cx: &Ctx<'_>) -> Result<PrunedOperational> {
    let now = cx.now_ms();
    let batch = PRUNE_BATCH as i64;
    let wakes_before = now.saturating_sub(STICKY_WAKES_RETENTION_DAYS * DAY_MS);
    let history_before = now.saturating_sub(i64::from(MAX_DAYS) * DAY_MS);
    let agents_before = now.saturating_sub(ENDED_AGENTS_RETENTION_DAYS * DAY_MS);

    let sticky_wakes = cx.db.execute(
        "DELETE FROM sticky_wakes \
         WHERE id IN ( \
             SELECT id FROM sticky_wakes \
              WHERE (delivered_at IS NOT NULL OR expires_at IS NOT NULL) \
                AND COALESCE(delivered_at, expires_at, created_at) < ?1 \
              ORDER BY id ASC \
              LIMIT ?2 \
         )",
        params![wakes_before, batch],
    )?;

    let run_outcomes = cx.db.execute(
        "DELETE FROM run_outcomes \
         WHERE run_id IN ( \
             SELECT run_id FROM run_outcomes \
              WHERE recorded_at < ?1 \
              ORDER BY recorded_at ASC, run_id ASC \
              LIMIT ?2 \
         )",
        params![history_before, batch],
    )?;

    let runs = cx.db.execute(
        "DELETE FROM runs \
         WHERE id IN ( \
             SELECT id FROM runs \
              WHERE state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                AND COALESCE(ended_at, updated_at, created_at) < ?1 \
                AND NOT EXISTS ( \
                    SELECT 1 FROM run_outcomes ro \
                     WHERE ro.run_id = runs.id AND ro.recorded_at >= ?1 \
                ) \
              ORDER BY created_at ASC, id ASC \
              LIMIT ?2 \
         )",
        params![history_before, batch],
    )?;

    let scheduler_evaluations = cx.db.execute(
        "DELETE FROM scheduler_evaluations \
         WHERE id IN ( \
             SELECT id FROM scheduler_evaluations \
              WHERE evaluated_at < ?1 \
                AND id < (SELECT MAX(id) FROM scheduler_evaluations) \
                AND (feedback_task_id IS NULL OR NOT EXISTS ( \
                    SELECT 1 FROM tasks t \
                     WHERE t.id = scheduler_evaluations.feedback_task_id \
                       AND t.status IN ('open', 'doing', 'review', 'blocked') \
                )) \
              ORDER BY evaluated_at ASC, id ASC \
              LIMIT ?2 \
         )",
        params![history_before, batch],
    )?;

    let stale_agents: Vec<String> = {
        let mut stmt = cx.db.prepare_cached(
            "SELECT a.id FROM agents a \
              WHERE a.state = 'ended' \
                AND a.last_seen < ?1 \
                AND a.id NOT LIKE 'dispatch:%' \
                AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.owner = a.id) \
                AND NOT EXISTS (SELECT 1 FROM boards b WHERE b.coordinator = a.id) \
                AND NOT EXISTS (SELECT 1 FROM judges j WHERE j.agent = a.id) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM runs r \
                     WHERE r.agent_id = a.id \
                       AND r.state NOT IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                ) \
                AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.agent = a.id) \
              ORDER BY a.last_seen ASC, a.id ASC \
              LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![agents_before, batch], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };

    let mut agents = 0usize;
    if !stale_agents.is_empty() {
        let mut del_members = cx
            .db
            .prepare_cached("DELETE FROM board_members WHERE agent = ?1")?;
        let mut del_handoffs = cx
            .db
            .prepare_cached("DELETE FROM handoffs WHERE agent = ?1")?;
        let mut del_touches = cx
            .db
            .prepare_cached("DELETE FROM touches WHERE agent = ?1")?;
        let mut del_agent = cx.db.prepare_cached("DELETE FROM agents WHERE id = ?1")?;
        for id in &stale_agents {
            del_members.execute([id])?;
            del_handoffs.execute([id])?;
            del_touches.execute([id])?;
            agents += del_agent.execute([id])?;
        }
    }

    Ok(PrunedOperational {
        sticky_wakes,
        run_outcomes,
        runs,
        scheduler_evaluations,
        agents,
    })
}

pub(crate) fn validate_days(days: Option<u32>) -> Result<u32> {
    match days.unwrap_or(7) {
        d @ 1..=MAX_DAYS => Ok(d),
        d => Err(invalid(
            format!("days={d} is out of range"),
            format!("send days between 1 and {MAX_DAYS}"),
        )),
    }
}

pub(crate) fn median_of(mut values: Vec<f64>) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    Some(if values.len().is_multiple_of(2) {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    })
}

fn median(values: Vec<f64>) -> Option<f64> {
    median_of(values)
}

/// The value below which `share` of the values fall, by nearest rank.
pub(crate) fn percentile_of(mut values: Vec<f64>, share: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let rank = (share * values.len() as f64).ceil() as usize;
    Some(values[rank.clamp(1, values.len()) - 1])
}

fn percentile(values: Vec<f64>, share: f64) -> Option<f64> {
    percentile_of(values, share)
}

fn latency_percentiles(values: Vec<f64>) -> LatencyPercentiles {
    let count = values.len() as u32;
    LatencyPercentiles {
        count,
        p50: median_of(values.clone()),
        p90: percentile_of(values, 0.9),
    }
}

/// `GET /v1/stats/scheduler?days=7&board=&policy_version=`: aggregates `run_outcomes`,
/// `devices`, and `scheduler_holds` over `[now - days, now]`.
pub(crate) fn scheduler_stats(
    cx: &Ctx<'_>,
    days: u32,
    board: Option<&BoardSlug>,
    policy_version: Option<&str>,
) -> Result<SchedulerStats> {
    let from = cx.now_ms().saturating_sub(i64::from(days) * DAY_MS);
    let board_str = board.map(BoardSlug::as_str);

    struct OutcomeRow {
        board: Option<BoardSlug>,
        device: Option<DeviceName>,
        kind: String,
        terminal_state: String,
        ready_to_leased_secs: Option<i64>,
        leased_to_running_secs: Option<i64>,
        running_secs: Option<i64>,
        conflict_wait_secs: Option<i64>,
        weight_unit_minutes: Option<f64>,
        tokens_in: Option<i64>,
        cached_tokens: Option<i64>,
        tokens_out: Option<i64>,
        reasoning_tokens: Option<i64>,
        warm_cache_hit: Option<i64>,
        ci_runs_before_merge: Option<i64>,
        review_rounds: Option<i64>,
        first_pass_merge: Option<i64>,
        policy_version: Option<String>,
    }

    let rows: Vec<OutcomeRow> = cx
        .db
        .prepare_cached(
            "SELECT board, device, kind, terminal_state, ready_to_leased_secs, \
                    leased_to_running_secs, running_secs, conflict_wait_secs, \
                    weight_unit_minutes, tokens_in, cached_tokens, tokens_out, \
                    reasoning_tokens, warm_cache_hit, ci_runs_before_merge, \
                    review_rounds, first_pass_merge, policy_version \
             FROM run_outcomes \
             WHERE recorded_at >= ?1 \
               AND (?2 IS NULL OR board = ?2) \
               AND (?3 IS NULL OR policy_version = ?3)",
        )?
        .query_map(params![from, board_str, policy_version], |r| {
            Ok(OutcomeRow {
                board: r
                    .get::<_, Option<String>>(0)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                device: r
                    .get::<_, Option<String>>(1)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                kind: r.get(2)?,
                terminal_state: r.get(3)?,
                ready_to_leased_secs: r.get(4)?,
                leased_to_running_secs: r.get(5)?,
                running_secs: r.get(6)?,
                conflict_wait_secs: r.get(7)?,
                weight_unit_minutes: r.get(8)?,
                tokens_in: r.get(9)?,
                cached_tokens: r.get(10)?,
                tokens_out: r.get(11)?,
                reasoning_tokens: r.get(12)?,
                warm_cache_hit: r.get(13)?,
                ci_runs_before_merge: r.get(14)?,
                review_rounds: r.get(15)?,
                first_pass_merge: r.get(16)?,
                policy_version: r.get(17)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut runs_total: u32 = 0;
    let mut runs_by_kind: BTreeMap<String, u32> = BTreeMap::new();
    let mut runs_by_terminal_state: BTreeMap<String, u32> = BTreeMap::new();
    let mut orphaned_total: u32 = 0;
    let mut fpm_yes: u32 = 0;
    let mut fpm_n: u32 = 0;
    let mut wch_yes: u32 = 0;
    let mut wch_n: u32 = 0;
    let mut ci_sum: f64 = 0.0;
    let mut ci_n: u32 = 0;
    let mut rr_sum: f64 = 0.0;
    let mut rr_n: u32 = 0;
    let mut total_wum: f64 = 0.0;

    let mut runs_with_tokens: u32 = 0;
    let mut has_tokens_in = false;
    let mut has_cached_tokens = false;
    let mut has_tokens_out = false;
    let mut has_reasoning_tokens = false;
    let mut tokens_in_sum: u64 = 0;
    let mut cached_tokens_sum: u64 = 0;
    let mut tokens_out_sum: u64 = 0;
    let mut reasoning_tokens_sum: u64 = 0;
    let mut cache_num_cached: u64 = 0;
    let mut cache_denom_in: u64 = 0;
    #[derive(Default)]
    struct KindTokAgg {
        runs: u32,
        tokens_in: u64,
        cached_tokens: u64,
        tokens_out: u64,
        reasoning_tokens: u64,
        cache_num_cached: u64,
        cache_denom_in: u64,
    }
    let mut tokens_by_kind_agg: BTreeMap<String, KindTokAgg> = BTreeMap::new();

    let mut ready_waits: Vec<f64> = Vec::new();
    let mut lease_waits: Vec<f64> = Vec::new();
    let mut run_durations: Vec<f64> = Vec::new();
    let mut conflict_waits: Vec<f64> = Vec::new();

    #[derive(Default)]
    struct DevAgg {
        runs: u32,
        succeeded: u32,
        failed: u32,
        orphaned: u32,
        wum: f64,
    }
    #[derive(Default)]
    struct BoardAgg {
        runs: u32,
        succeeded: u32,
        orphaned: u32,
        waits: Vec<f64>,
        wum: f64,
        holds: BTreeMap<String, u32>,
    }
    #[derive(Default)]
    struct PolicyAgg {
        runs: u32,
        succeeded: u32,
        failed: u32,
        orphaned: u32,
        waits: Vec<f64>,
        running: Vec<f64>,
        fpm_yes: u32,
        fpm_n: u32,
        wch_yes: u32,
        wch_n: u32,
        wum: f64,
    }

    let mut by_device: BTreeMap<DeviceName, DevAgg> = BTreeMap::new();
    let mut by_board: BTreeMap<BoardSlug, BoardAgg> = BTreeMap::new();
    let mut by_policy: BTreeMap<String, PolicyAgg> = BTreeMap::new();

    for row in rows {
        runs_total += 1;
        let is_interactive = row.kind == "interactive";
        let kind_key = row.kind.clone();
        *runs_by_kind.entry(row.kind).or_insert(0) += 1;
        *runs_by_terminal_state
            .entry(row.terminal_state.clone())
            .or_insert(0) += 1;
        let has_tokens = row.tokens_in.is_some()
            || row.cached_tokens.is_some()
            || row.tokens_out.is_some()
            || row.reasoning_tokens.is_some();
        if has_tokens {
            if row.tokens_in.is_some() {
                has_tokens_in = true;
            }
            if row.cached_tokens.is_some() {
                has_cached_tokens = true;
            }
            if row.tokens_out.is_some() {
                has_tokens_out = true;
            }
            if row.reasoning_tokens.is_some() {
                has_reasoning_tokens = true;
            }
            let ti = row
                .tokens_in
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(0);
            let ct = row
                .cached_tokens
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(0);
            let to = row
                .tokens_out
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(0);
            let rt = row
                .reasoning_tokens
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(0);
            runs_with_tokens += 1;
            tokens_in_sum = tokens_in_sum.saturating_add(ti);
            cached_tokens_sum = cached_tokens_sum.saturating_add(ct);
            tokens_out_sum = tokens_out_sum.saturating_add(to);
            reasoning_tokens_sum = reasoning_tokens_sum.saturating_add(rt);
            let kt = tokens_by_kind_agg.entry(kind_key).or_default();
            kt.runs += 1;
            kt.tokens_in = kt.tokens_in.saturating_add(ti);
            kt.cached_tokens = kt.cached_tokens.saturating_add(ct);
            kt.tokens_out = kt.tokens_out.saturating_add(to);
            kt.reasoning_tokens = kt.reasoning_tokens.saturating_add(rt);
            if ti > 0 && row.cached_tokens.is_some() {
                let capped = ct.min(ti);
                cache_num_cached = cache_num_cached.saturating_add(capped);
                cache_denom_in = cache_denom_in.saturating_add(ti);
                kt.cache_num_cached = kt.cache_num_cached.saturating_add(capped);
                kt.cache_denom_in = kt.cache_denom_in.saturating_add(ti);
            }
        }
        let is_succ = row.terminal_state == "succeeded";
        let is_fail = row.terminal_state == "failed";
        let is_orph = row.terminal_state == "orphaned";
        if is_orph {
            orphaned_total += 1;
        }
        if let Some(v) = row.first_pass_merge {
            fpm_n += 1;
            if v != 0 {
                fpm_yes += 1;
            }
        }
        if let Some(v) = row.warm_cache_hit {
            wch_n += 1;
            if v != 0 {
                wch_yes += 1;
            }
        }
        if let Some(v) = row.ci_runs_before_merge {
            ci_sum += v as f64;
            ci_n += 1;
        }
        if let Some(v) = row.review_rounds {
            rr_sum += v as f64;
            rr_n += 1;
        }
        // Skip latency and weight-unit-minute aggregation for interactive runs (including
        // legacy historical `run_outcomes` rows with non-null multi-day wall-clock spans),
        // while keeping `runs_by_kind["interactive"]` and `tokens_by_kind["interactive"]`.
        let wum = if is_interactive {
            0.0
        } else {
            row.weight_unit_minutes.unwrap_or(0.0)
        };
        total_wum += wum;

        if !is_interactive {
            if let Some(v) = row.ready_to_leased_secs {
                ready_waits.push(v as f64);
            }
            if let Some(v) = row.leased_to_running_secs {
                lease_waits.push(v as f64);
            }
            if let Some(v) = row.running_secs {
                run_durations.push(v as f64);
            }
            if let Some(v) = row.conflict_wait_secs {
                conflict_waits.push(v as f64);
            }
        }

        if let Some(dev) = row.device {
            let agg = by_device.entry(dev).or_default();
            agg.runs += 1;
            if is_succ {
                agg.succeeded += 1;
            }
            if is_fail {
                agg.failed += 1;
            }
            if is_orph {
                agg.orphaned += 1;
            }
            agg.wum += wum;
        }

        if let Some(b) = row.board {
            let agg = by_board.entry(b).or_default();
            agg.runs += 1;
            if is_succ {
                agg.succeeded += 1;
            }
            if is_orph {
                agg.orphaned += 1;
            }
            if !is_interactive && let Some(v) = row.ready_to_leased_secs {
                agg.waits.push(v as f64);
            }
            agg.wum += wum;
        }

        let pv = row
            .policy_version
            .unwrap_or_else(|| "unversioned".to_owned());
        let pagg = by_policy.entry(pv).or_default();
        pagg.runs += 1;
        if is_succ {
            pagg.succeeded += 1;
        }
        if is_fail {
            pagg.failed += 1;
        }
        if is_orph {
            pagg.orphaned += 1;
        }
        if !is_interactive {
            if let Some(v) = row.ready_to_leased_secs {
                pagg.waits.push(v as f64);
            }
            if let Some(v) = row.running_secs {
                pagg.running.push(v as f64);
            }
        }
        if let Some(v) = row.first_pass_merge {
            pagg.fpm_n += 1;
            if v != 0 {
                pagg.fpm_yes += 1;
            }
        }
        if let Some(v) = row.warm_cache_hit {
            pagg.wch_n += 1;
            if v != 0 {
                pagg.wch_yes += 1;
            }
        }
        pagg.wum += wum;
    }

    // Aggregate `scheduler_holds` over the window (total and per-board), scoped to the same
    // optional `board` and `policy_version` cohort filters as `run_outcomes`.
    let mut holds_by_reason: BTreeMap<String, u32> = BTreeMap::new();
    let hold_rows: Vec<(Option<BoardSlug>, String, u32)> = cx
        .db
        .prepare_cached(
            "SELECT board, reason, COUNT(*) FROM scheduler_holds \
             WHERE at >= ?1 \
               AND (?2 IS NULL OR board = ?2) \
               AND (?3 IS NULL OR policy_version = ?3) \
             GROUP BY board, reason",
        )?
        .query_map(params![from, board_str, policy_version], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                r.get(1)?,
                r.get(2)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for (b, reason, count) in hold_rows {
        *holds_by_reason.entry(reason.clone()).or_insert(0) += count;
        if let Some(b) = b {
            let agg = by_board.entry(b).or_default();
            *agg.holds.entry(reason).or_insert(0) += count;
        }
    }

    // Build `per_device` with live status from `devices`. Keep `device_statuses` for every
    // device so non-runner devices with historical runs in the window keep their live status,
    // but only seed zero-run rows for `DeviceRole::Runner` devices.
    let live_devices = list_device_entries(cx)?;
    let mut device_statuses: BTreeMap<DeviceName, DeviceStatus> = BTreeMap::new();
    for dev in live_devices {
        device_statuses.insert(dev.name.clone(), dev.status);
        if board.is_none() && policy_version.is_none() && dev.role == DeviceRole::Runner {
            by_device.entry(dev.name).or_default();
        }
    }
    let per_device: Vec<DeviceSchedulerStats> = by_device
        .into_iter()
        .map(|(device, agg)| DeviceSchedulerStats {
            status: device_statuses
                .get(&device)
                .copied()
                .unwrap_or(DeviceStatus::Offline),
            device,
            runs: agg.runs,
            succeeded: agg.succeeded,
            failed: agg.failed,
            orphaned: agg.orphaned,
            weight_unit_minutes: agg.wum,
        })
        .collect();

    // Build `per_board` with fair-share % of total board weight_unit_minutes.
    let total_board_wum: f64 = by_board.values().map(|b| b.wum).sum();
    let per_board: Vec<BoardSchedulerStats> = by_board
        .into_iter()
        .map(|(board, agg)| BoardSchedulerStats {
            board,
            runs: agg.runs,
            succeeded: agg.succeeded,
            orphaned: agg.orphaned,
            ready_to_leased_p50_secs: median_of(agg.waits.clone()),
            ready_to_leased_p90_secs: percentile_of(agg.waits, 0.9),
            weight_unit_minutes: agg.wum,
            fair_share_percent: if total_board_wum > 0.0 {
                (agg.wum / total_board_wum) * 100.0
            } else {
                0.0
            },
            holds_by_reason: agg.holds,
        })
        .collect();

    // Build `per_policy_version` cohort comparison.
    let per_policy_version: Vec<PolicyVersionStats> = by_policy
        .into_iter()
        .map(|(policy_version, agg)| PolicyVersionStats {
            policy_version,
            runs: agg.runs,
            succeeded: agg.succeeded,
            failed: agg.failed,
            orphaned: agg.orphaned,
            orphan_rate: if agg.runs > 0 {
                f64::from(agg.orphaned) / f64::from(agg.runs)
            } else {
                0.0
            },
            ready_to_leased_p50_secs: median_of(agg.waits.clone()),
            ready_to_leased_p90_secs: percentile_of(agg.waits, 0.9),
            running_p50_secs: median_of(agg.running),
            first_pass_merge_rate: (agg.fpm_n > 0)
                .then(|| f64::from(agg.fpm_yes) / f64::from(agg.fpm_n)),
            warm_cache_hit_rate: (agg.wch_n > 0)
                .then(|| f64::from(agg.wch_yes) / f64::from(agg.wch_n)),
            total_weight_unit_minutes: agg.wum,
        })
        .collect();

    let tokens_by_kind: BTreeMap<String, KindTokenStats> = tokens_by_kind_agg
        .into_iter()
        .map(|(k, agg)| {
            (
                k,
                KindTokenStats {
                    runs: agg.runs,
                    tokens_in: agg.tokens_in,
                    cached_tokens: agg.cached_tokens,
                    tokens_out: agg.tokens_out,
                    reasoning_tokens: agg.reasoning_tokens,
                    cache_hit_rate: (agg.cache_denom_in > 0).then(|| {
                        (agg.cache_num_cached as f64 / agg.cache_denom_in as f64).clamp(0.0, 1.0)
                    }),
                },
            )
        })
        .collect();

    let latest_evaluation = crate::ops::autotune::latest_evaluation(cx)?;

    Ok(SchedulerStats {
        days,
        since: ts(from),
        board: board.cloned(),
        policy_version: policy_version.map(str::to_owned),
        runs_total,
        runs_by_kind,
        runs_by_terminal_state,
        orphan_rate: if runs_total > 0 {
            f64::from(orphaned_total) / f64::from(runs_total)
        } else {
            0.0
        },
        first_pass_merge_rate: (fpm_n > 0).then(|| f64::from(fpm_yes) / f64::from(fpm_n)),
        warm_cache_hit_rate: (wch_n > 0).then(|| f64::from(wch_yes) / f64::from(wch_n)),
        ready_to_leased_secs: latency_percentiles(ready_waits),
        leased_to_running_secs: latency_percentiles(lease_waits),
        running_secs: latency_percentiles(run_durations),
        conflict_wait_secs: latency_percentiles(conflict_waits),
        total_weight_unit_minutes: total_wum,
        avg_ci_runs_before_merge: (ci_n > 0).then(|| ci_sum / f64::from(ci_n)),
        avg_review_rounds: (rr_n > 0).then(|| rr_sum / f64::from(rr_n)),
        runs_with_tokens,
        tokens_in_total: has_tokens_in.then_some(tokens_in_sum),
        cached_tokens_total: has_cached_tokens.then_some(cached_tokens_sum),
        tokens_out_total: has_tokens_out.then_some(tokens_out_sum),
        reasoning_tokens_total: has_reasoning_tokens.then_some(reasoning_tokens_sum),
        token_cache_hit_rate: (cache_denom_in > 0)
            .then(|| (cache_num_cached as f64 / cache_denom_in as f64).clamp(0.0, 1.0)),
        tokens_by_kind,
        per_device,
        per_board,
        per_policy_version,
        holds_by_reason,
        latest_evaluation,
    })
}

/// The fields of a `task_done` payload that stats read.
#[derive(Deserialize)]
struct DonePayload {
    evidence: Vec<NewEvidence>,
    /// Set when a feedback item was resolved: its evidence is the resolution.
    #[serde(default)]
    resolution: Option<serde::de::IgnoredAny>,
}

pub(crate) fn stats(cx: &Ctx<'_>, days: u32) -> Result<Stats> {
    let from = cx.now_ms() - i64::from(days) * DAY_MS;
    // Events are appended in time order: the first by key is the oldest.
    let oldest: Option<i64> = cx
        .db
        .query_row("SELECT at FROM events ORDER BY seq LIMIT 1", [], |r| {
            r.get(0)
        })
        .optional()?;
    let since = oldest.map_or(from, |oldest| oldest.max(from));
    let count_events = |kind: &str| -> Result<u32> {
        Ok(cx.db.query_row(
            "SELECT COUNT(*) FROM events WHERE type = ?1 AND at >= ?2",
            params![kind, from],
            |r| r.get(0),
        )?)
    };
    let conflicts = conflicts_summary(cx, from)?;
    let done_payloads = cx
        .db
        .prepare_cached(
            "SELECT seq, payload, task, board FROM events \
             WHERE type = 'task_done' AND at >= ?1",
        )?
        .query_map([from], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut doing_minutes = Vec::new();
    let mut without_check = 0;
    let mut under_a_minute = 0;
    let mut done_by_board: HashMap<String, Vec<DoneRow>> = HashMap::new();
    for (seq, payload, task, board) in done_payloads {
        let done: DonePayload = parse_json(&payload)?;
        // Feedback items (with a resolution) are routed, not worked: neither count applies.
        if done.resolution.is_none() && !done.evidence.iter().any(|e| e.kind == EvidenceKind::Check)
        {
            without_check += 1;
        }
        let cycle = match task.as_deref() {
            Some(task) => doing_cycle(cx, seq, task)?,
            None => DoingCycle::default(),
        };
        let minutes = cycle.doing_ms.map(|ms| ms as f64 / 60_000.0);
        if let Some(ms) = cycle.doing_ms {
            // A takeover restarts `doing`: finishing a stale owner's work quickly is not
            // work done off the board.
            if ms < 60_000 && done.resolution.is_none() && !cycle.taken {
                under_a_minute += 1;
            }
            doing_minutes.push(ms as f64 / 60_000.0);
        }
        if let (Some(board), Some(_)) = (board, task) {
            let prs = done
                .evidence
                .iter()
                .filter(|e| e.kind == EvidenceKind::Pr)
                .count() as u32;
            done_by_board.entry(board).or_default().push(DoneRow {
                prs,
                doing_minutes: minutes,
            });
        }
    }
    let answer_minutes: Vec<f64> = cx
        .db
        .prepare_cached(
            "SELECT answered_at - created_at FROM asks WHERE answered_at IS NOT NULL \
             AND answered_at >= ?1",
        )?
        .query_map([from], |r| r.get::<_, i64>(0))?
        .map(|ms| ms.map(|ms| ms as f64 / 60_000.0))
        .collect::<rusqlite::Result<_>>()?;
    Ok(Stats {
        days,
        tasks_created: count_events("task_created")?,
        tasks_done: count_events("task_done")?,
        claims_refused: cx.db.query_row(
            "SELECT COUNT(*) FROM claim_refusals WHERE at >= ?1 AND kind = 'refused'",
            [from],
            |r| r.get(0),
        )?,
        // A stand-in, interactive recovery of an ended/idle owner, or a user-approved
        // interactive takeover takes a task that is not stale.
        tasks_taken_stale: cx.db.query_row(
            "SELECT COUNT(*) FROM events WHERE type = 'task_taken' AND at >= ?1 \
             AND json_extract(payload, '$.stand_in') IS NULL \
             AND json_extract(payload, '$.interactive_recovery') IS NULL \
             AND json_extract(payload, '$.approved') IS NULL",
            [from],
            |r| r.get(0),
        )?,
        lease_conflicts: conflicts.total(),
        lease_conflict_breakdown: Some(conflicts.breakdown),
        asks_created: cx.db.query_row(
            "SELECT COUNT(*) FROM asks WHERE created_at >= ?1",
            [from],
            |r| r.get(0),
        )?,
        asks_answered: answer_minutes.len() as u32,
        ask_answer_minutes_median: median(answer_minutes),
        doing_minutes_median: median(doing_minutes),
        done_without_check_evidence: without_check,
        done_under_a_minute: Some(under_a_minute),
        feedback: crate::ops::feedback::stats(cx, from)?,
        since: Some(ts(since)),
        boards: board_stats(cx, from, since, done_by_board, &conflicts.by_repo)?,
    })
}

/// Maximum number of top conflicting globs/paths returned in [`LeaseConflictBreakdown::top_globs`].
const MAX_TOP_CONFLICT_GLOBS: usize = 10;

/// Conflicting `lease_created` and overlapping `files_touched` events since `?1`: the
/// single indexed scan that [`conflicts_summary`] runs once for the global total, the
/// breakdown, and every board.
pub(crate) const CONFLICTS_BY_REPO: &str = "SELECT type, json_extract(payload, '$.repo'), \
     COALESCE(json_extract(payload, CASE type WHEN 'lease_created' THEN '$.conflicts' \
                                         ELSE '$.overlaps' END), 0), \
     json_extract(payload, CASE type WHEN 'lease_created' THEN '$.globs' \
                                     ELSE '$.paths' END) \
     FROM events WHERE type IN ('lease_created', 'files_touched') AND at >= ?1 \
     AND COALESCE(json_extract(payload, CASE type WHEN 'lease_created' THEN '$.conflicts' \
                                             ELSE '$.overlaps' END), 0) > 0";

#[derive(Default)]
struct RepoConflictCounts {
    lease_created: u32,
    file_touch: u32,
}

struct ConflictsSummary {
    by_repo: Vec<(Option<String>, RepoConflictCounts)>,
    breakdown: board_proto::LeaseConflictBreakdown,
}

impl ConflictsSummary {
    fn total(&self) -> u32 {
        self.breakdown.lease_created_conflicts + self.breakdown.file_touch_overlaps
    }
}

/// Lease conflicts and touch overlaps since `from`, aggregated in a single indexed pass
/// into per-repo splits and a global breakdown by source, broad-glob share, and top globs.
fn conflicts_summary(cx: &Ctx<'_>, from: i64) -> Result<ConflictsSummary> {
    let mut by_repo_map: HashMap<Option<String>, RepoConflictCounts> = HashMap::new();
    let mut glob_stats: HashMap<(String, String, &'static str), (u32, u32, bool)> = HashMap::new();
    let mut breakdown = board_proto::LeaseConflictBreakdown::default();

    let mut stmt = cx.db.prepare_cached(CONFLICTS_BY_REPO)?;
    let mut rows = stmt.query([from])?;
    while let Some(r) = rows.next()? {
        let ev_type: String = r.get(0)?;
        // A board's repositories are strings, so a `repo` of another type matches none.
        let repo = match r.get_ref(1)? {
            ValueRef::Text(repo) => Some(String::from_utf8_lossy(repo).into_owned()),
            _ => None,
        };
        let n: u32 = r.get(2)?;
        if n == 0 {
            continue;
        }
        let globs_raw: Option<String> = match r.get_ref(3)? {
            ValueRef::Text(raw) => Some(String::from_utf8_lossy(raw).into_owned()),
            _ => None,
        };
        let items: Vec<String> = globs_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Vec<String>>(raw).ok())
            .unwrap_or_default();

        let repo_entry = by_repo_map.entry(repo.clone()).or_default();
        let repo_key = repo.unwrap_or_default();
        let mut seen_in_event: HashSet<&str> = HashSet::new();

        if ev_type == "lease_created" {
            repo_entry.lease_created = repo_entry.lease_created.saturating_add(n);
            breakdown.lease_created_conflicts = breakdown.lease_created_conflicts.saturating_add(n);
            breakdown.lease_created_events = breakdown.lease_created_events.saturating_add(1);
            if items
                .iter()
                .any(|g| crate::ops::leases::is_broad_or_recursive_glob(g))
            {
                breakdown.lease_created_broad_glob_conflicts = breakdown
                    .lease_created_broad_glob_conflicts
                    .saturating_add(n);
                breakdown.lease_created_broad_glob_events =
                    breakdown.lease_created_broad_glob_events.saturating_add(1);
            }
            for glob in &items {
                if !seen_in_event.insert(glob.as_str()) {
                    continue;
                }
                let broad = crate::ops::leases::is_broad_or_recursive_glob(glob);
                let entry = glob_stats
                    .entry((repo_key.clone(), glob.clone(), "lease_created"))
                    .or_insert((0, 0, broad));
                entry.0 = entry.0.saturating_add(n);
                entry.1 = entry.1.saturating_add(1);
            }
        } else {
            repo_entry.file_touch = repo_entry.file_touch.saturating_add(n);
            breakdown.file_touch_overlaps = breakdown.file_touch_overlaps.saturating_add(n);
            breakdown.file_touch_overlap_events =
                breakdown.file_touch_overlap_events.saturating_add(1);
            for path in &items {
                if !seen_in_event.insert(path.as_str()) {
                    continue;
                }
                let entry = glob_stats
                    .entry((repo_key.clone(), path.clone(), "files_touched"))
                    .or_insert((0, 0, false));
                entry.0 = entry.0.saturating_add(n);
                entry.1 = entry.1.saturating_add(1);
            }
        }
    }

    let mut top: Vec<board_proto::LeaseConflictGlobStat> = glob_stats
        .into_iter()
        .map(|((repo, glob, source), (conflicts, events, broad))| {
            board_proto::LeaseConflictGlobStat {
                repo,
                glob,
                source: source.to_owned(),
                conflicts,
                events,
                broad,
            }
        })
        .collect();
    top.sort_by(|a, b| {
        b.conflicts
            .cmp(&a.conflicts)
            .then_with(|| b.events.cmp(&a.events))
            .then_with(|| a.repo.cmp(&b.repo))
            .then_with(|| a.glob.cmp(&b.glob))
            .then_with(|| a.source.cmp(&b.source))
    });
    top.truncate(MAX_TOP_CONFLICT_GLOBS);
    breakdown.top_globs = top;

    Ok(ConflictsSummary {
        by_repo: by_repo_map.into_iter().collect(),
        breakdown,
    })
}

/// A `task_done` event of a board's task, as its board's stats read it.
struct DoneRow {
    /// PR links in its evidence.
    prs: u32,
    /// Minutes spent in `doing` since the task's previous `task_done`, excluding time in
    /// `blocked`, `review`, and `open`; `None` when it was not in `doing`.
    doing_minutes: Option<f64>,
}

/// Per-board numbers for each board with events since `from`; rates are per day since
/// `since`, the oldest time the window covers. `done` holds the window's `task_done`
/// events by board.
fn board_stats(
    cx: &Ctx<'_>,
    from: i64,
    since: i64,
    mut done: HashMap<String, Vec<DoneRow>>,
    conflicts: &[(Option<String>, RepoConflictCounts)],
) -> Result<Vec<BoardStats>> {
    let days = ((cx.now_ms() - since) as f64 / DAY_MS as f64).max(1.0 / 1440.0);
    // A board's newest event, by key, says whether it has any since `from`: one index
    // lookup per board instead of a scan of every event.
    let boards: Vec<(String, String)> = cx
        .db
        .prepare_cached(
            "SELECT slug, repos FROM boards b WHERE (SELECT e.at FROM events e \
             WHERE e.board = b.slug ORDER BY e.seq DESC LIMIT 1) >= ?1 ORDER BY slug",
        )?
        .query_map([from], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut out = Vec::with_capacity(boards.len());
    for (slug, repos) in boards {
        let repos: Vec<String> = parse_json(&repos)?;
        let waits = waits(cx, &slug, from)?;
        let done = done.remove(&slug).unwrap_or_default();
        let doing: Vec<f64> = done.iter().filter_map(|d| d.doing_minutes).collect();
        let pauses = pauses(cx, &slug, from)?;
        let tasks_done = done.len() as u32;
        let limit_pauses = pauses.len() as u32;
        let (board_lc, board_ft) = conflicts
            .iter()
            .filter(|(repo, _)| repo.as_ref().is_some_and(|repo| repos.contains(repo)))
            .fold((0u32, 0u32), |(lc, ft), (_, c)| {
                (
                    lc.saturating_add(c.lease_created),
                    ft.saturating_add(c.file_touch),
                )
            });
        out.push(BoardStats {
            board: parse_id(&slug)?,
            claims: waits.len() as u32,
            wait_minutes_median: median(waits.clone()),
            wait_minutes_p90: percentile(waits, 0.9),
            tasks_done,
            done_per_day: f64::from(tasks_done) / days,
            doing_minutes_median: median(doing),
            // On the board's repos, whichever board's task (if any) the lease names.
            lease_conflicts: board_lc.saturating_add(board_ft),
            lease_created_conflicts: Some(board_lc),
            file_touch_overlaps: Some(board_ft),
            reopened_after_review: cx.db.query_row(
                "SELECT COUNT(*) FROM events \
                 WHERE type IN ('task_released', 'task_updated') AND at >= ?2 AND board = ?1 \
                 AND json_extract(payload, '$.from') = 'review' \
                 AND (type = 'task_released' \
                      OR json_extract(payload, '$.to') IN ('open', 'doing'))",
                params![slug, from],
                |r| r.get(0),
            )?,
            pr_links: done.iter().map(|d| d.prs).sum(),
            limit_pauses,
            limit_pauses_per_day: f64::from(limit_pauses) / days,
            paused_hours: pauses.iter().fold(0.0, |hours, p| hours + p.hours),
            peak_running_at_pause: pauses.iter().map(|p| p.running).max(),
        });
    }
    Ok(out)
}

/// Minutes each auto task of `board` claimed since `from` waited from ready to claimed.
/// Ready at the latest of: its latest creation, release, move to `open`, or change of
/// `auto`, blockers or `not_before`; the `not_before` it then has; and its last blocker
/// done. A task created claimed never waited, unless it was released since.
fn waits(cx: &Ctx<'_>, board: &str, from: i64) -> Result<Vec<f64>> {
    let claims: Vec<(i64, i64, String, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT e.seq, e.at, e.task, t.not_before FROM events e JOIN tasks t \
             ON t.id = e.task \
             WHERE e.type = 'task_claimed' AND e.board = ?1 AND e.at >= ?2 AND t.auto = 1",
        )?
        .query_map(params![board, from], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut waits = Vec::with_capacity(claims.len());
    for (seq, at, task, row_not_before) in claims {
        // Each event that makes the task ready again replaces the last: a `not_before`
        // cleared or moved earlier makes it ready sooner than one still ahead.
        let mut reset: Option<i64> = None;
        let mut not_before: Option<i64> = None;
        // Whether `not_before` is known: set by a change or named by its passing. Until
        // then it is the one the task was created with.
        let mut not_before_known = false;
        let mut created_claimed = false;
        let mut stmt = cx.db.prepare_cached(
            "SELECT type, at, payload FROM events WHERE task = ?1 AND seq < ?2 \
             AND type IN ('task_created', 'task_released', 'task_updated') ORDER BY seq",
        )?;
        let mut rows = stmt.query(params![task, seq])?;
        while let Some(r) = rows.next()? {
            let kind: String = r.get(0)?;
            let event_at: i64 = r.get(1)?;
            let payload: serde_json::Value = parse_json(&r.get::<_, String>(2)?)?;
            let time = |field: &str| {
                payload[field]
                    .as_str()
                    .and_then(|t| t.parse::<Timestamp>().ok())
                    .map(|t| t.timestamp_millis())
            };
            match kind.as_str() {
                "task_created" => {
                    created_claimed = payload["claimed"] == true;
                    reset = Some(event_at);
                }
                "task_released" => {
                    created_claimed = false;
                    reset = Some(event_at);
                }
                _ => {
                    let fields = payload["fields"].as_array();
                    let changed = |f: &str| fields.is_some_and(|fs| fs.iter().any(|v| v == f));
                    if changed("not_before") {
                        not_before = time("not_before");
                        not_before_known = true;
                    }
                    if let Some(passed) = time("not_before_passed") {
                        not_before = Some(passed);
                        not_before_known = true;
                    }
                    if payload["to"] == "open" {
                        created_claimed = false;
                    }
                    if payload["to"] == "open"
                        || changed("not_before")
                        || changed("auto")
                        || changed("blockers")
                    {
                        reset = Some(event_at);
                    }
                }
            }
        }
        drop(rows);
        if created_claimed {
            continue;
        }
        // The task's row holds the `not_before` it was created with until a change: a
        // claim before the sweeper announced it passing still waited for it.
        if !not_before_known
            && row_not_before.is_some()
            && !cx.exists(
                "SELECT 1 FROM events WHERE task = ?1 AND type = 'task_updated' \
                 AND EXISTS (SELECT 1 FROM json_each(payload, '$.fields') \
                             WHERE value = 'not_before')",
                [&task],
            )?
        {
            not_before = row_not_before;
        }
        let blockers_done: Option<i64> = cx.db.query_row(
            "SELECT MAX(e.at) FROM task_blockers b JOIN events e \
             ON e.task = b.blocker AND e.type = 'task_done' AND e.seq < ?2 WHERE b.task = ?1",
            params![task, seq],
            |r| r.get(0),
        )?;
        if let Some(ready) = [reset, not_before, blockers_done]
            .into_iter()
            .flatten()
            .max()
        {
            waits.push((at - ready).max(0) as f64 / 60_000.0);
        }
    }
    Ok(waits)
}

/// Doing time and takeover state for one `task_done` cycle since the task's previous
/// `task_done`.
#[derive(Default)]
struct DoingCycle {
    /// Milliseconds spent in `doing` (time in `blocked`, `review`, and `open` excluded);
    /// `None` when the task was not in `doing`.
    doing_ms: Option<i64>,
    /// Whether a `task_taken` event occurred during the cycle.
    taken: bool,
}

/// Computes [`DoingCycle`] for the `task_done` event at `seq` on `task` by summing `doing`
/// intervals since the task's previous `task_done` (time in `blocked`, `review`, and `open`
/// excluded).
fn doing_cycle(cx: &Ctx<'_>, seq: i64, task: &str) -> Result<DoingCycle> {
    let mut doing_since: Option<i64> = None;
    let mut doing_ms: Option<i64> = None;
    let mut taken = false;
    let mut stmt = cx.db.prepare_cached(
        "SELECT type, at, payload FROM events WHERE task = ?1 AND seq <= ?2 \
         AND seq > COALESCE((SELECT MAX(seq) FROM events WHERE task = ?1 \
                             AND type = 'task_done' AND seq < ?2), 0) \
         AND type IN ('task_created', 'task_claimed', 'task_taken', 'task_updated', \
                      'task_released', 'task_done') ORDER BY seq",
    )?;
    let mut events = stmt.query(params![task, seq])?;
    while let Some(r) = events.next()? {
        let kind: String = r.get(0)?;
        let at: i64 = r.get(1)?;
        let payload: serde_json::Value = parse_json(&r.get::<_, String>(2)?)?;
        if kind == "task_taken" {
            taken = true;
        }
        let to = match kind.as_str() {
            "task_created" if payload["claimed"] == true => "doing",
            "task_created" => continue,
            "task_claimed" => "doing",
            "task_taken" => payload["status"].as_str().unwrap_or("doing"),
            "task_updated" => match payload["to"].as_str() {
                Some(to) => to,
                None => continue,
            },
            "task_released" => "open",
            _ => "done",
        };
        match (doing_since, to == "doing") {
            (Some(start), false) => {
                *doing_ms.get_or_insert(0) += (at - start).max(0);
                doing_since = None;
            }
            (None, true) => doing_since = Some(at),
            _ => {}
        }
    }
    Ok(DoingCycle { doing_ms, taken })
}

/// A usage-limit pause of a member agent of a board.
struct Pause {
    /// Hours paused: until its reset (extended by a repeat naming a later one), an earlier
    /// move to a working state, an earlier end of the session when it named no reset, or
    /// now.
    hours: f64,
    /// Member agents running just before it paused, itself included.
    running: u32,
}

/// A pause still being replayed.
struct OpenPause {
    start: i64,
    until: Option<i64>,
    running: u32,
}

impl OpenPause {
    fn close(self, at: i64) -> Pause {
        let end = self.until.map_or(at, |until| until.min(at));
        Pause {
            hours: (end - self.start).max(0) as f64 / 3_600_000.0,
            running: self.running,
        }
    }
}

/// The pauses of `board`'s member agents since `from`, each after the agent joined.
fn pauses(cx: &Ctx<'_>, board: &str, from: i64) -> Result<Vec<Pause>> {
    #[derive(Deserialize)]
    struct Change {
        from: AgentState,
        to: AgentState,
        paused_until: Option<Timestamp>,
    }
    let rows: Vec<(i64, i64, String, String)> = cx
        .db
        .prepare_cached(
            "SELECT e.seq, e.at, e.actor, e.payload FROM events e \
             JOIN board_members m ON m.agent = e.actor AND m.board = ?1 \
             WHERE e.type = 'agent_state_changed' AND e.at >= ?2 AND e.at >= m.joined_at \
             ORDER BY e.actor, e.seq",
        )?
        .query_map(params![board, from], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let now = cx.now_ms();
    let mut pauses = Vec::new();
    let mut agent: Option<String> = None;
    let mut open: Option<OpenPause> = None;
    for (seq, at, actor, payload) in rows {
        if agent.as_deref() != Some(actor.as_str()) {
            pauses.extend(open.take().map(|p| p.close(now)));
            agent = Some(actor);
        }
        let change: Change = parse_json(&payload)?;
        let until = change.paused_until.map(|t| t.timestamp_millis());
        match change.to {
            AgentState::Paused => {
                if change.from == AgentState::Paused {
                    match open.as_mut() {
                        // A repeat before the reset: a later reset extends the pause.
                        Some(p) if p.until.is_none_or(|u| at < u) => {
                            p.until = p.until.max(until);
                            continue;
                        }
                        // The reset passed while the agent stayed paused: a new limit.
                        Some(_) => {}
                        // Paused before the window or before it joined.
                        None => continue,
                    }
                }
                pauses.extend(open.take().map(|p| p.close(at)));
                open = Some(OpenPause {
                    start: at,
                    until,
                    running: running_at(cx, board, seq, at)?,
                });
            }
            // A session that ends keeps a reset it waits for, so the pause holds until
            // then; without one, nothing is left waiting.
            AgentState::Ended if open.as_ref().is_some_and(|p| p.until.is_some()) => {}
            _ => pauses.extend(open.take().map(|p| p.close(at))),
        }
    }
    pauses.extend(open.take().map(|p| p.close(now)));
    Ok(pauses)
}

/// Member agents of `board` running when the event `seq` at `at` paused one of them:
/// running by their latest registration or state change before it, and live, with an
/// event of their own within the staleness threshold.
fn running_at(cx: &Ctx<'_>, board: &str, seq: i64, at: i64) -> Result<u32> {
    Ok(cx.db.query_row(
        "SELECT COUNT(*) FROM board_members m \
         WHERE m.board = ?1 AND m.joined_at <= ?2 \
         AND (SELECT CASE e.type WHEN 'agent_registered' THEN 'running' \
                     ELSE json_extract(e.payload, '$.to') END \
              FROM events e WHERE e.actor = m.agent \
              AND e.type IN ('agent_state_changed', 'agent_registered') AND e.seq < ?3 \
              ORDER BY e.seq DESC LIMIT 1) = 'running' \
         AND (SELECT e.at FROM events e WHERE e.actor = m.agent AND e.seq <= ?3 \
              ORDER BY e.seq DESC LIMIT 1) > ?4",
        params![board, at, seq, at - cx.s.stale_ms()],
        |r| r.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::{median, percentile};

    #[test]
    fn percentiles_by_nearest_rank() {
        assert_eq!(percentile(vec![], 0.9), None);
        assert_eq!(percentile(vec![5.0], 0.9), Some(5.0));
        let ten: Vec<f64> = (1..=10).map(f64::from).collect();
        assert_eq!(percentile(ten.clone(), 0.9), Some(9.0));
        assert_eq!(percentile(ten, 0.5), Some(5.0));
    }

    #[test]
    fn medians() {
        assert_eq!(median(vec![]), None);
        assert_eq!(median(vec![3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median(vec![4.0, 1.0, 2.0, 3.0]), Some(2.5));
    }
}
