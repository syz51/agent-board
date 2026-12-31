//! Unified runs, fleet-wide conflict locks, lease expiry sweeper, and dispatcher-agnostic
//! standing review verification.

use std::collections::HashMap;

use board_proto::{
    Agent, AgentId, AgentSource, AgentState, BoardSlug, CancelRunRequest, CancelRunResponse,
    ConflictKeySpec, ConflictLock, CreateRun, DeviceName, EventType, Note, PushRunEvents,
    RUN_CANCEL_REASON_CHARS_MAX, RUN_EVENT_META_BYTES_MAX, RUN_EVENT_SUMMARY_CHARS_MAX,
    RUN_EVENTS_BATCH_MAX, RUN_EVENTS_CAP, RUN_EVENTS_LIMIT_MAX, RUN_STEER_MESSAGE_CHARS_MAX,
    RUNS_LIMIT_DEFAULT, RUNS_LIMIT_MAX, Run, RunEventKind, RunEventRecord, RunFilter, RunId,
    RunKind, RunOrigin, RunState, SteerRunRequest, SteerRunResponse, StickyWake, TaskId,
    TaskStatus, Timestamp, UpdateRun,
};
use rusqlite::{OptionalExtension, Row, params};
use sha2::{Digest, Sha256};

use crate::auth::{hex, random_hex};
use crate::db::{Ctx, enum_str, parse_enum, parse_id, parse_json, ts};
use crate::error::{Result, bad_transition, forbidden, invalid, not_found, refused};
use crate::ops::devices::check_token;
use crate::ops::expires;
use crate::ops::tasks::check_conflict_keys;
use crate::store::{NamedParams, agent_by_id_or_handle, get_board_uncounted, get_task, json_ids};
use crate::text::{check_line, check_line_or, check_text};

/// Longest renewable run lease a request may ask for (24 hours).
pub(crate) const MAX_RUN_LEASE_SECS: u64 = 24 * 3600;
/// Minimum wait lease duration (seconds) for a `RunKind::Merge` run parked in
/// `waiting_external` while polling external CI / PR merge state (30 minutes).
/// Dynamically extended by `ops::dispatch::waiting_merge_lease_ms` to always exceed the
/// run's adaptive poll backoff by 15 minutes so a healthy fleet re-polls well before
/// expiry, while guaranteeing `sweep_expired` orphans stuck runs if all runners go away.
pub(crate) const MERGE_WAIT_LEASE_SECS: u64 = 30 * 60;
/// Maximum weighted cost units per run.
const RUN_COST_UNITS_MAX: u32 = 64;
/// Maximum serialized byte size of `Run::outcome`.
const RUN_OUTCOME_BYTES_MAX: usize = 65_536;
/// Maximum length of `UpdateRun::reason`, in characters.
const RUN_REASON_CHARS_MAX: usize = 500;
/// Deterministic ID prefix for interactive runs auto-upserted from `/v1/agents` hooks.
const INTERACTIVE_RUN_PREFIX: &str = "run-interactive-";
/// Standard weighted cost units for an active interactive session.
const INTERACTIVE_RUN_COST_UNITS: u32 = 2;
/// Maximum length of `Run::attach_hint`, matching [`check_optional_fields`].
const ATTACH_HINT_CHARS_MAX: usize = 500;
/// Retention window for `run_events` of terminal unarchived runs (7 days after `ended_at`).
const RUN_EVENTS_RETENTION_MS: i64 = 7 * 86_400_000;
/// Grace window for `run_events` after a terminal run records `transcript_uri` (1 hour).
const RUN_EVENTS_ARCHIVED_GRACE_MS: i64 = 3_600_000;
/// Age threshold (3 days / 72h) after which an `origin = 'interactive'` run stuck in
/// `waiting_external` without run or agent activity is reconciled to `orphaned` (and its
/// abandoned `idle`/`paused` agent transitioned to `ended`) with Trail Rule records.
pub(crate) const INTERACTIVE_WAITING_STALE_MS: i64 = 3 * 86_400_000;

/// SQL predicate over alias `r` for a live managed run that grants its `agent_id`
/// coordinator rights on its board without requiring a per-board coordinator lease.
/// Expects named parameter `:now`.
pub(crate) const LIVE_RUN_RIGHTS: &str = "r.origin = 'managed' \
     AND r.kind IN ('review', 'verdict', 'triage', 'goal', 'curate', 'merge', 'housekeeping') \
     AND r.state IN ('leased', 'starting', 'running', 'waiting_external') \
     AND r.lease_expires_at IS NOT NULL \
     AND r.lease_expires_at > :now";

/// SQL predicate over alias `r` for any active live managed run (including `worker` and
/// `command`) whose renewable lease has not expired. Expects named parameter `:now`.
pub(crate) const LIVE_MANAGED_RUN: &str = "r.origin = 'managed' \
     AND r.state IN ('leased', 'starting', 'running', 'waiting_external') \
     AND r.lease_expires_at IS NOT NULL \
     AND r.lease_expires_at > :now";

pub(crate) const RUN_COLUMNS: &str = "r.id, r.task_id, r.board, r.kind, r.origin, r.device, r.runner, \
     r.agent_id, r.state, r.lease_expires_at, r.worktree_branch, r.cwd, r.title, \
     r.attach_hint, r.cost_units, r.policy_version, r.outcome_json, r.transcript_uri, \
     r.transcript_sha256, r.created_at, r.started_at, r.ended_at, r.updated_at, r.reason";

pub(crate) fn run_row(r: &Row<'_>) -> rusqlite::Result<Run> {
    Ok(Run {
        id: parse_id(&r.get::<_, String>(0)?)?,
        task_id: r
            .get::<_, Option<String>>(1)?
            .map(|s| parse_id(&s))
            .transpose()?,
        board: r
            .get::<_, Option<String>>(2)?
            .map(|s| parse_id(&s))
            .transpose()?,
        kind: parse_enum(&r.get::<_, String>(3)?)?,
        origin: parse_enum(&r.get::<_, String>(4)?)?,
        device: parse_id(&r.get::<_, String>(5)?)?,
        runner: r.get(6)?,
        agent_id: r
            .get::<_, Option<String>>(7)?
            .map(|s| parse_id(&s))
            .transpose()?,
        state: parse_enum(&r.get::<_, String>(8)?)?,
        lease_expires_at: r.get::<_, Option<i64>>(9)?.map(ts),
        worktree_branch: r.get(10)?,
        cwd: r.get(11)?,
        title: r.get(12)?,
        attach_hint: r.get(13)?,
        cost_units: r.get(14)?,
        policy_version: r.get(15)?,
        outcome: r
            .get::<_, Option<String>>(16)?
            .map(|s| parse_json(&s))
            .transpose()?,
        reason: r.get(23)?,
        transcript_uri: r.get(17)?,
        transcript_sha256: r.get(18)?,
        conflict_locks: Vec::new(),
        created_at: ts(r.get(19)?),
        started_at: r.get::<_, Option<i64>>(20)?.map(ts),
        ended_at: r.get::<_, Option<i64>>(21)?.map(ts),
        updated_at: ts(r.get(22)?),
    })
}

fn complete_runs(cx: &Ctx<'_>, mut runs: Vec<Run>) -> Result<Vec<Run>> {
    if runs.is_empty() {
        return Ok(runs);
    }
    let ids = json_ids(runs.iter().map(|r| r.id.as_str()));
    let mut locks: HashMap<String, Vec<ConflictLock>> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT key, run_id, max_holders, acquired_at FROM conflict_locks \
         WHERE run_id IN (SELECT value FROM json_each(?1)) ORDER BY key",
    )?;
    let mut rows = stmt.query([&ids])?;
    while let Some(r) = rows.next()? {
        let run_id_str: String = r.get(1)?;
        let lock = ConflictLock {
            key: r.get(0)?,
            run_id: parse_id(&run_id_str)?,
            max_holders: r.get(2)?,
            acquired_at: ts(r.get(3)?),
        };
        locks.entry(run_id_str).or_default().push(lock);
    }
    for run in &mut runs {
        if let Some(held) = locks.remove(run.id.as_str()) {
            run.conflict_locks = held;
        }
    }
    Ok(runs)
}

fn allowed_targets(from: RunState) -> Vec<&'static str> {
    use RunState::*;
    [
        Queued,
        Leased,
        Starting,
        Running,
        WaitingExternal,
        Succeeded,
        Failed,
        Preempted,
        Orphaned,
        Cancelled,
    ]
    .into_iter()
    .filter(|&to| from.can_transition_to(to))
    .map(state_str)
    .collect()
}

fn state_str(state: RunState) -> &'static str {
    match state {
        RunState::Queued => "queued",
        RunState::Leased => "leased",
        RunState::Starting => "starting",
        RunState::Running => "running",
        RunState::WaitingExternal => "waiting_external",
        RunState::Succeeded => "succeeded",
        RunState::Failed => "failed",
        RunState::Preempted => "preempted",
        RunState::Orphaned => "orphaned",
        RunState::Cancelled => "cancelled",
        RunState::Unknown => "unknown",
    }
}

fn check_lease_ttl(ttl: Option<u64>, at: Option<Timestamp>) -> Result<()> {
    if ttl.is_some() && at.is_some() {
        return Err(invalid(
            "both lease_ttl_secs and lease_expires_at were sent",
            "send either lease_ttl_secs or lease_expires_at, not both",
        ));
    }
    if let Some(secs) = ttl
        && !(1..=MAX_RUN_LEASE_SECS).contains(&secs)
    {
        return Err(invalid(
            format!("lease_ttl_secs={secs} is out of range"),
            format!("send lease_ttl_secs between 1 and {MAX_RUN_LEASE_SECS}"),
        ));
    }
    Ok(())
}

fn check_lease_expiry(now: Timestamp, at: Timestamp) -> Result<i64> {
    let now_ms = now.timestamp_millis();
    let at_ms = at.timestamp_millis();
    if at_ms <= now_ms {
        return Err(invalid(
            "lease_expires_at is not in the future",
            "send a lease_expires_at timestamp ahead of the server clock, or use lease_ttl_secs",
        ));
    }
    let max_ms =
        now_ms.saturating_add(i64::try_from(MAX_RUN_LEASE_SECS * 1000).unwrap_or(i64::MAX));
    if at_ms > max_ms {
        return Err(invalid(
            format!("lease_expires_at exceeds the {MAX_RUN_LEASE_SECS}s maximum TTL"),
            format!("send a lease at most {MAX_RUN_LEASE_SECS} seconds ahead"),
        ));
    }
    Ok(at_ms)
}

#[derive(Default)]
struct OptionalRunFields<'a> {
    worktree_branch: Option<&'a str>,
    cwd: Option<&'a str>,
    title: Option<&'a str>,
    attach_hint: Option<&'a str>,
    transcript_uri: Option<&'a str>,
    outcome: Option<&'a serde_json::Value>,
}

fn check_optional_fields(fields: &OptionalRunFields<'_>) -> Result<()> {
    if let Some(branch) = fields.worktree_branch {
        check_line("worktree_branch", branch, 200)?;
    }
    if let Some(cwd) = fields.cwd {
        check_line("cwd", cwd, 1000)?;
    }
    if let Some(title) = fields.title {
        check_line_or("title", title, board_proto::AGENT_TITLE_CHARS_MAX, None)?;
    }
    if let Some(hint) = fields.attach_hint {
        check_line("attach_hint", hint, 500)?;
    }
    if let Some(uri) = fields.transcript_uri {
        check_line("transcript_uri", uri, 1000)?;
    }
    if let Some(val) = fields.outcome {
        let len = serde_json::to_string(val)
            .map(|s| s.len())
            .unwrap_or(usize::MAX);
        if len > RUN_OUTCOME_BYTES_MAX {
            return Err(invalid(
                format!("outcome JSON is {len} bytes; the limit is {RUN_OUTCOME_BYTES_MAX}"),
                "store large payloads in object storage and link them via transcript_uri",
            ));
        }
    }
    Ok(())
}

/// Validates `POST /v1/runs` at the API boundary.
pub(crate) fn validate_create(mut req: CreateRun) -> Result<CreateRun> {
    if req.kind == RunKind::Unknown {
        return Err(invalid(
            "unknown run kind",
            "send kind as worker, review, verdict, triage, goal, curate, merge, housekeeping, command or interactive",
        ));
    }
    if req.origin == RunOrigin::Unknown {
        return Err(invalid(
            "unknown run origin",
            "send origin as managed or interactive",
        ));
    }
    if let Some(state) = req.state {
        if state == RunState::Unknown {
            return Err(invalid(
                "unknown run state",
                "send initial state as queued, leased, starting or running",
            ));
        }
        if !matches!(
            state,
            RunState::Queued | RunState::Leased | RunState::Starting | RunState::Running
        ) {
            return Err(invalid(
                format!("a run cannot be created in state {}", state_str(state)),
                "create runs in queued, leased, starting or running, then transition via PATCH /v1/runs/{id}",
            ));
        }
    }
    req.runner = check_token("runner", &req.runner, 40)?;
    if !(1..=RUN_COST_UNITS_MAX).contains(&req.cost_units) {
        return Err(invalid(
            format!("cost_units={} is out of range", req.cost_units),
            format!("send cost_units between 1 and {RUN_COST_UNITS_MAX}"),
        ));
    }
    check_lease_ttl(req.lease_ttl_secs, req.lease_expires_at)?;
    if let Some(agent) = &req.agent_id {
        crate::auth::check_known_agent_id("agent_id", agent)?;
    }
    if let Some(agent) = &req.agent_id
        && let Some(device) = agent.dispatch_device()
        && device != req.device
    {
        return Err(invalid(
            format!(
                "{agent} is the dispatch agent of device {device}, not of {}",
                req.device
            ),
            format!(
                "name device {}'s own dispatch agent or leave agent_id out",
                req.device
            ),
        ));
    }
    req.policy_version = req
        .policy_version
        .as_deref()
        .map(|pv| check_token("policy_version", pv, 64))
        .transpose()?;
    check_optional_fields(&OptionalRunFields {
        worktree_branch: req.worktree_branch.as_deref(),
        cwd: req.cwd.as_deref(),
        title: req.title.as_deref(),
        attach_hint: req.attach_hint.as_deref(),
        ..OptionalRunFields::default()
    })?;
    req.conflict_keys = check_conflict_keys(req.conflict_keys)?;
    let initial_state = req.state.unwrap_or(match req.origin {
        RunOrigin::Managed => RunState::Leased,
        RunOrigin::Interactive => RunState::Running,
        RunOrigin::Unknown => unreachable!("validated above"),
    });
    if initial_state == RunState::Queued
        && (req.lease_ttl_secs.is_some()
            || req.lease_expires_at.is_some()
            || !req.conflict_keys.is_empty())
    {
        return Err(invalid(
            "a queued run cannot carry a lease or conflict_keys",
            "omit lease_ttl_secs, lease_expires_at and conflict_keys until the run transitions to leased",
        ));
    }
    Ok(req)
}

/// Validates `GET /v1/runs` query filters.
pub(crate) fn validate_filter(filter: RunFilter) -> Result<RunFilter> {
    if let Some(agent) = &filter.agent {
        crate::auth::check_known_agent_id("agent", agent)?;
    }
    if filter.kind == Some(RunKind::Unknown) {
        return Err(invalid(
            "unknown run kind filter",
            "send kind as worker, review, verdict, triage, goal, curate, merge, housekeeping, command or interactive",
        ));
    }
    if filter.origin == Some(RunOrigin::Unknown) {
        return Err(invalid(
            "unknown run origin filter",
            "send origin as managed or interactive",
        ));
    }
    if filter.state == Some(RunState::Unknown) {
        return Err(invalid(
            "unknown run state filter",
            "send state as queued, leased, starting, running, waiting_external, succeeded, failed, preempted, orphaned or cancelled",
        ));
    }
    Ok(filter)
}

/// Validates `PATCH /v1/runs/{id}` at the API boundary.
pub(crate) fn validate_update(mut req: UpdateRun) -> Result<UpdateRun> {
    if let Some(Some(agent_id)) = &req.agent_id {
        crate::auth::check_known_agent_id("agent_id", agent_id)?;
    }
    if req.state == Some(RunState::Unknown) {
        return Err(invalid(
            "unknown run state",
            "send state as queued, leased, starting, running, waiting_external, succeeded, failed, preempted, orphaned or cancelled",
        ));
    }
    check_lease_ttl(req.lease_ttl_secs, req.lease_expires_at)?;
    if let Some(reason) = &req.reason {
        check_text("reason", reason, RUN_REASON_CHARS_MAX)?;
    }
    if let Some(pv) = req.policy_version.take() {
        req.policy_version = Some(
            pv.as_deref()
                .map(|s| check_token("policy_version", s, 64))
                .transpose()?,
        );
    }
    if let Some(sha) = req.transcript_sha256.take() {
        req.transcript_sha256 = Some(
            sha.as_deref()
                .map(|s| check_token("transcript_sha256", s, 128))
                .transpose()?,
        );
    }
    check_optional_fields(&OptionalRunFields {
        worktree_branch: req.worktree_branch.as_ref().and_then(|o| o.as_deref()),
        cwd: req.cwd.as_ref().and_then(|o| o.as_deref()),
        title: req.title.as_ref().and_then(|o| o.as_deref()),
        attach_hint: req.attach_hint.as_ref().and_then(|o| o.as_deref()),
        transcript_uri: req.transcript_uri.as_ref().and_then(|o| o.as_deref()),
        outcome: req.outcome.as_ref().and_then(|o| o.as_ref()),
    })?;
    req.conflict_keys = check_conflict_keys(req.conflict_keys)?;
    Ok(req)
}

pub(crate) fn new_run_id(cx: &Ctx<'_>) -> Result<RunId> {
    for _ in 0..8 {
        let candidate: RunId = format!("run-{}", random_hex::<12>())
            .parse()
            .expect("run-<hex> is a valid RunId");
        if !cx.exists("SELECT 1 FROM runs WHERE id = ?1", [candidate.as_str()])? {
            return Ok(candidate);
        }
    }
    unreachable!("96-bit random run ids do not collide")
}

/// Atomically acquires `specs` in `conflict_locks` for `run_id`, refusing with `409
/// claim_refused` if any key is already at capacity. Skips keys already held by `run_id`.
pub(crate) fn acquire_conflict_locks(
    cx: &Ctx<'_>,
    run_id: &RunId,
    specs: &[ConflictKeySpec],
) -> Result<Vec<String>> {
    let now = cx.now_ms();
    let mut acquired = Vec::new();
    for spec in specs {
        let existing: Vec<(String, u32)> = cx
            .db
            .prepare_cached(
                "SELECT run_id, max_holders FROM conflict_locks WHERE key = ?1 \
                 ORDER BY acquired_at, run_id",
            )?
            .query_map([&spec.key], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        if existing.iter().any(|(holder, _)| holder == run_id.as_str()) {
            continue;
        }
        let effective_max = existing.iter().map(|(_, m)| *m).fold(spec.max, u32::min);
        if existing.len() >= effective_max as usize {
            let holders: Vec<&str> = existing.iter().map(|(h, _)| h.as_str()).collect();
            return Err(refused(
                format!(
                    "conflict lock {:?} is at capacity ({}/{effective_max}, held by {})",
                    spec.key,
                    existing.len(),
                    holders.join(", ")
                ),
                format!(
                    "wait for {} to reach a terminal state (which releases {:?}) or pick another task",
                    holders.join(", "),
                    spec.key
                ),
            ));
        }
        cx.db.execute(
            "INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
             VALUES (?1, ?2, ?3, ?4)",
            params![spec.key, run_id.as_str(), spec.max, now],
        )?;
        acquired.push(spec.key.clone());
    }
    Ok(acquired)
}

/// Returns `true` when `key` is a per-repo write concurrency lock (`repo:<repo>:write`).
pub(crate) fn is_repo_write_lock_key(key: &str) -> bool {
    key.strip_prefix("repo:")
        .and_then(|rest| rest.strip_suffix(":write"))
        .is_some_and(|repo| !repo.is_empty())
}

/// Releases every conflict lock held by `run_id` and returns the released keys in order.
fn release_conflict_locks(cx: &Ctx<'_>, run_id: &RunId) -> Result<Vec<String>> {
    let keys: Vec<String> = cx
        .db
        .prepare_cached("SELECT key FROM conflict_locks WHERE run_id = ?1 ORDER BY key")?
        .query_map([run_id.as_str()], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    if !keys.is_empty() {
        cx.db.execute(
            "DELETE FROM conflict_locks WHERE run_id = ?1",
            [run_id.as_str()],
        )?;
    }
    Ok(keys)
}

/// Releases every `repo:*:write` conflict lock held by `run_id` and returns the released keys
/// in order. Non-write locks (such as `verdict:*`, `triage:*`, `repo:*:merge`, or custom
/// exclusive task locks) are preserved.
fn release_repo_write_locks(cx: &Ctx<'_>, run_id: &RunId) -> Result<Vec<String>> {
    let keys: Vec<String> = cx
        .db
        .prepare_cached("SELECT key FROM conflict_locks WHERE run_id = ?1 ORDER BY key")?
        .query_map([run_id.as_str()], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|k| is_repo_write_lock_key(k))
        .collect();
    for key in &keys {
        cx.db.execute(
            "DELETE FROM conflict_locks WHERE run_id = ?1 AND key = ?2",
            params![run_id.as_str(), key],
        )?;
    }
    Ok(keys)
}

/// Re-acquires all `repo:*:write` conflict locks belonging to a managed run when it resumes
/// `waiting_external -> running` (both the derived `repo:<repo>:write` lock for `worker` runs
/// and any explicit `repo:*:write` entries declared in `task.conflict_keys`).
///
/// Allows temporary overshoot above `max_holders` when peer workers filled the board's slots
/// while this run was waiting externally, so the already-resumed run's lease renewal never
/// fails with `409 claim_refused` (which would orphan an active run), while immediately
/// accounting for its locks so `dispatch/claim` holds new conflicting runs until concurrency
/// drops below `max_holders`.
fn reacquire_repo_write_locks_on_resume(cx: &Ctx<'_>, run: &Run) -> Result<Vec<String>> {
    if run.origin != RunOrigin::Managed {
        return Ok(Vec::new());
    }
    let Some(ref task_id) = run.task_id else {
        return Ok(Vec::new());
    };
    type TaskLockRow = (
        Option<String>,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<u32>,
    );
    let row: Option<TaskLockRow> = cx
        .db
        .prepare_cached(
            "SELECT t.repo, t.title, t.body, t.acceptance, t.conflict_keys_json, \
                    b.repos, b.parallel_tasks \
             FROM tasks t \
             LEFT JOIN boards b ON b.slug = t.board \
             WHERE t.id = ?1",
        )?
        .query_row([task_id.as_str()], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })
        .optional()?;
    let Some((
        task_repo,
        task_title,
        task_body,
        task_acceptance,
        task_keys_json,
        board_repos_json,
        board_parallel,
    )) = row
    else {
        return Ok(Vec::new());
    };

    let explicit_keys: Vec<ConflictKeySpec> = task_keys_json
        .as_deref()
        .map(parse_json)
        .transpose()?
        .unwrap_or_default();
    let mut specs_by_key: std::collections::BTreeMap<String, u32> =
        std::collections::BTreeMap::new();
    if run.kind == RunKind::Worker
        && let Some(parallel_tasks) = board_parallel
    {
        let board_repos: Vec<String> = board_repos_json
            .as_deref()
            .map(parse_json)
            .transpose()?
            .unwrap_or_default();
        let lease_repos = if task_repo.is_none() && board_repos.len() > 1 {
            crate::ops::dispatch::load_single_task_lease_repos(cx, task_id)?
        } else {
            Vec::new()
        };
        let repo = board_proto::resolve_task_repo(
            task_repo.as_deref(),
            &board_repos,
            &task_title,
            &task_body,
            &task_acceptance,
            &lease_repos,
        );
        if let Some(repo) = repo {
            specs_by_key.insert(format!("repo:{repo}:write"), parallel_tasks.max(1));
        }
    }
    for spec in explicit_keys {
        if !is_repo_write_lock_key(&spec.key) {
            continue;
        }
        let max = spec.max.max(1);
        specs_by_key
            .entry(spec.key)
            .and_modify(|cur| *cur = (*cur).min(max))
            .or_insert(max);
    }

    let now = cx.now_ms();
    let mut reacquired = Vec::new();
    for (key, max_holders) in specs_by_key {
        if cx.exists(
            "SELECT 1 FROM conflict_locks WHERE key = ?1 AND run_id = ?2",
            params![&key, run.id.as_str()],
        )? {
            continue;
        }
        cx.db.execute(
            "INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
             VALUES (?1, ?2, ?3, ?4)",
            params![&key, run.id.as_str(), max_holders, now],
        )?;
        reacquired.push(key);
    }
    Ok(reacquired)
}

/// Reconciles any `waiting_external` runs still holding `repo:*:write` rows (or any
/// conflict lock on a `waiting_external` `merge` run) in `conflict_locks`, emitting a
/// Trail Rule `run_updated` event for each affected run.
pub(crate) fn sweep_waiting_external_write_locks(cx: &mut Ctx<'_>) -> Result<usize> {
    let rows: Vec<(String, String, String)> = cx
        .db
        .prepare_cached(
            "SELECT cl.run_id, cl.key, r.kind \
             FROM conflict_locks cl \
             JOIN runs r ON r.id = cl.run_id \
             WHERE r.state = 'waiting_external' \
             ORDER BY cl.run_id, cl.key",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut by_run: Vec<(String, Vec<String>)> = Vec::new();
    for (run_id, key, kind) in rows {
        if kind != "merge" && !is_repo_write_lock_key(&key) {
            continue;
        }
        if let Some((last_id, keys)) = by_run.last_mut()
            && *last_id == run_id
        {
            keys.push(key);
        } else {
            by_run.push((run_id, vec![key]));
        }
    }
    for (run_id_str, keys) in &by_run {
        let run_id: RunId = parse_id(run_id_str)?;
        let run = get(cx, &run_id)?;
        for key in keys {
            cx.db.execute(
                "DELETE FROM conflict_locks WHERE run_id = ?1 AND key = ?2",
                params![run_id.as_str(), key],
            )?;
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            EventType::RunUpdated,
            run.task_id.as_ref(),
            serde_json::json!({
                "run_id": run.id,
                "kind": run.kind,
                "device": run.device,
                "fields": ["conflict_keys"],
                "state": RunState::WaitingExternal,
                "cause": "waiting_external_write_lock_released",
                "released_locks": keys,
            }),
        )?;
    }
    Ok(by_run.len())
}

/// Loads one run by id with its currently held `conflict_locks`.
pub(crate) fn get(cx: &Ctx<'_>, id: &RunId) -> Result<Run> {
    let run = cx
        .db
        .prepare_cached(&format!("SELECT {RUN_COLUMNS} FROM runs r WHERE r.id = ?1"))?
        .query_row([id.as_str()], run_row)
        .optional()?
        .ok_or_else(|| {
            not_found(
                format!("run {id} does not exist"),
                "GET /v1/runs lists the runs",
            )
        })?;
    Ok(complete_runs(cx, vec![run])?
        .into_iter()
        .next()
        .expect("one run in, one run out"))
}

/// Lists runs matching `filter`, newest first (`ORDER BY created_at DESC, id DESC`).
pub(crate) fn list(cx: &Ctx<'_>, filter: RunFilter) -> Result<Vec<Run>> {
    let mut clauses = vec!["1 = 1"];
    let mut params: NamedParams<'_> = Vec::new();
    let board = filter.board.as_ref().map(|b| b.as_str().to_owned());
    let task = filter.task.as_ref().map(|t| t.as_str().to_owned());
    let device = filter.device.as_ref().map(|d| d.as_str().to_owned());
    let agent = filter
        .agent
        .as_ref()
        .map(|a| agent_by_id_or_handle(cx, a))
        .transpose()?
        .map(|a| a.as_str().to_owned());
    let kind = filter.kind.map(|k| enum_str(&k));
    let origin = filter.origin.map(|o| enum_str(&o));
    let state = filter.state.map(|s| enum_str(&s));
    let limit = i64::from(
        filter
            .limit
            .unwrap_or(RUNS_LIMIT_DEFAULT)
            .clamp(1, RUNS_LIMIT_MAX),
    );

    if let Some(ref board) = board {
        clauses.push("r.board = :board");
        params.push((":board", board));
    }
    if let Some(ref task) = task {
        clauses.push("r.task_id = :task");
        params.push((":task", task));
    }
    if let Some(ref device) = device {
        clauses.push("r.device = :device");
        params.push((":device", device));
    }
    if let Some(ref agent) = agent {
        clauses.push("r.agent_id = :agent");
        params.push((":agent", agent));
    }
    if let Some(ref kind) = kind {
        clauses.push("r.kind = :kind");
        params.push((":kind", kind));
    }
    if let Some(ref origin) = origin {
        clauses.push("r.origin = :origin");
        params.push((":origin", origin));
    }
    if let Some(ref state) = state {
        clauses.push("r.state = :state");
        params.push((":state", state));
    }
    match filter.active {
        Some(true) => {
            clauses
                .push("r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external')");
        }
        Some(false) => {
            clauses
                .push("r.state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled')");
        }
        None => {}
    }
    params.push((":limit", &limit));

    let sql = format!(
        "SELECT {RUN_COLUMNS} FROM runs r WHERE {} ORDER BY r.created_at DESC, r.id DESC LIMIT :limit",
        clauses.join(" AND ")
    );
    let runs = cx
        .db
        .prepare_cached(&sql)?
        .query_map(params.as_slice(), run_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    complete_runs(cx, runs)
}

/// Creates a new `Run` (`POST /v1/runs`), acquiring any requested `conflict_keys` atomically
/// and recording a `run_created` event.
pub(crate) fn create(cx: &mut Ctx<'_>, actor: &str, req: CreateRun) -> Result<Run> {
    if !cx.exists(
        "SELECT 1 FROM devices WHERE name = ?1 AND revoked_at IS NULL",
        [req.device.as_str()],
    )? {
        return Err(not_found(
            format!("no active device named {}", req.device),
            "GET /v1/devices lists the active devices",
        ));
    }
    let board = match (&req.task_id, &req.board) {
        (Some(task_id), maybe_board) => {
            let task = get_task(cx, task_id)?;
            if let Some(board) = maybe_board
                && *board != task.board
            {
                return Err(invalid(
                    format!("task {task_id} is on board {}, not {board}", task.board),
                    format!(
                        "send board={} or leave board out to derive it from {task_id}",
                        task.board
                    ),
                ));
            }
            Some(task.board)
        }
        (None, Some(board)) => {
            get_board_uncounted(cx, board)?;
            Some(board.clone())
        }
        (None, None) => None,
    };
    let agent_id = req
        .agent_id
        .as_ref()
        .map(|a| agent_by_id_or_handle(cx, a))
        .transpose()?;
    let state = req.state.unwrap_or(match req.origin {
        RunOrigin::Managed => RunState::Leased,
        RunOrigin::Interactive => RunState::Running,
        RunOrigin::Unknown => unreachable!("validated at boundary"),
    });
    let lease_expires_at: Option<i64> = if state == RunState::Queued {
        None
    } else if let Some(at) = req.lease_expires_at {
        Some(check_lease_expiry(cx.now, at)?)
    } else if let Some(ttl) = req.lease_ttl_secs {
        Some(expires(cx, i64::try_from(ttl * 1000).unwrap_or(i64::MAX)))
    } else if req.origin == RunOrigin::Managed {
        let policy = crate::ops::policy::active(cx)?;
        Some(expires(
            cx,
            crate::ops::policy::effective_lease_ms(cx, &policy),
        ))
    } else {
        None
    };

    let now = cx.now_ms();
    let started_at = (state == RunState::Running).then_some(now);
    let id = new_run_id(cx)?;

    cx.db.execute(
        "INSERT INTO runs ( \
             id, task_id, board, kind, origin, device, runner, agent_id, state, \
             lease_expires_at, worktree_branch, cwd, title, attach_hint, cost_units, \
             policy_version, created_at, started_at, ended_at, updated_at \
         ) VALUES ( \
             ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, \
             ?10, ?11, ?12, ?13, ?14, ?15, \
             ?16, ?17, ?18, NULL, ?17 \
         )",
        params![
            id.as_str(),
            req.task_id.as_ref().map(TaskId::as_str),
            board.as_ref().map(BoardSlug::as_str),
            enum_str(&req.kind),
            enum_str(&req.origin),
            req.device.as_str(),
            req.runner,
            agent_id.as_ref().map(AgentId::as_str),
            enum_str(&state),
            lease_expires_at,
            req.worktree_branch,
            req.cwd,
            req.title,
            req.attach_hint,
            req.cost_units,
            req.policy_version,
            now,
            started_at,
        ],
    )?;

    let acquired = acquire_conflict_locks(cx, &id, &req.conflict_keys)?;
    if req.origin == RunOrigin::Managed
        && !state.is_terminal()
        && state != RunState::Queued
        && let Some(ref agent) = agent_id
    {
        absorb_auto_interactive_runs(cx, &id, agent)?;
    }
    let mut payload = serde_json::json!({
        "run_id": id,
        "kind": req.kind,
        "origin": req.origin,
        "device": req.device,
        "runner": req.runner,
        "state": state,
        "cost_units": req.cost_units,
    });
    if let Some(ref agent) = agent_id {
        payload["agent_id"] = serde_json::json!(agent);
    }
    if let Some(at) = lease_expires_at {
        payload["lease_expires_at"] = serde_json::json!(ts(at));
    }
    if !acquired.is_empty() {
        payload["conflict_keys"] = serde_json::json!(acquired);
    }
    cx.emit(
        board.as_ref(),
        actor,
        EventType::RunCreated,
        req.task_id.as_ref(),
        payload,
    )?;
    get(cx, &id)
}

/// Result of [`update`]: either the updated run, or a committed refusal (for example when a
/// managed worker's target task stopped being eligible before `starting`/`running`, so the
/// server atomically cancelled the run with a Trail Rule `run_cancelled` event before
/// returning `409 claim_refused`).
pub(crate) enum UpdateOutcome {
    Updated(Box<Run>),
    Rejected(crate::error::Error),
}

struct TaskIneligible {
    cause: String,
    next: String,
    task_status: Option<String>,
    task_owner: Option<String>,
    task_ready: Option<bool>,
    task_auto: Option<bool>,
    open_blockers: Vec<String>,
}

/// Checks whether `before` (a managed `worker` run transitioning `leased -> starting`,
/// `leased -> running`, or `starting -> running`) still has an eligible target task.
/// Returns `Some(TaskIneligible)` when the task is gone, no longer `open` and ready for a
/// worker (unblocked, unowned/stale, `auto=true`, uncooled, not waiting `not_before`, no
/// `wait_for_device`, not a pending proposal, not a feedback item), or owned by a different
/// live agent — unless the task is already owned by this run's own `agent_id`.
fn managed_worker_task_ineligible(
    cx: &Ctx<'_>,
    before: &Run,
    next_state: RunState,
    agent_id: Option<&AgentId>,
) -> Result<Option<TaskIneligible>> {
    let Some(ref task_id) = before.task_id else {
        return Ok(None);
    };
    let task = match get_task(cx, task_id) {
        Ok(task) => task,
        Err(crate::error::Error::Api(ref e)) if e.code == board_proto::ErrorCode::NotFound => {
            return Ok(Some(TaskIneligible {
                cause: format!(
                    "run {} cannot transition from {} to {}: task {task_id} no longer exists",
                    before.id,
                    state_str(before.state),
                    state_str(next_state),
                ),
                next: format!(
                    "run {} was cancelled automatically; abort worker startup and clean up its \
                     worktree",
                    before.id
                ),
                task_status: None,
                task_owner: None,
                task_ready: None,
                task_auto: None,
                open_blockers: Vec::new(),
            }));
        }
        Err(err) => return Err(err),
    };
    let owned_by_self = agent_id.is_some() && task.owner.as_ref() == agent_id;
    let open_blockers =
        if task.status == TaskStatus::Open && !task.blockers.is_empty() && !task.ready {
            crate::ops::tasks::open_blockers(cx, task_id)?
        } else {
            Vec::new()
        };
    let owner_ok = task.owner.is_none() || task.owner_stale || owned_by_self;
    let waiting_not_before = task.not_before.is_some_and(|at| at > cx.now);
    let eligible = match task.status {
        TaskStatus::Open => {
            owner_ok
                && task.auto
                && open_blockers.is_empty()
                && task.cooled_at.is_none()
                && task.wait_for_device.is_none()
                && !waiting_not_before
                && !task.proposal
                && task.feedback.is_none()
                && (task.ready || owned_by_self)
        }
        TaskStatus::Doing => owned_by_self,
        TaskStatus::Review | TaskStatus::Blocked | TaskStatus::Done | TaskStatus::Dropped => {
            owned_by_self && before.state == RunState::Starting && next_state == RunState::Running
        }
    };
    if eligible {
        return Ok(None);
    }
    let status_name = crate::ops::tasks::status_str(task.status);
    let open_blocker_ids: Vec<String> = open_blockers.iter().map(|(id, _)| id.clone()).collect();
    let detail = if task.status == TaskStatus::Open {
        let mut reasons = Vec::new();
        if !owner_ok && let Some(owner) = task.owner.as_ref() {
            reasons.push(format!("owned by live agent {owner}"));
        }
        if !open_blockers.is_empty() {
            let labels: Vec<String> = open_blockers
                .iter()
                .map(|(id, st)| format!("{id} ({st})"))
                .collect();
            reasons.push(format!("waits on {}", labels.join(", ")));
        }
        if !task.auto {
            if task.proposal {
                reasons.push("is a pending proposal (auto=false)".to_owned());
            } else {
                reasons.push("auto=false".to_owned());
            }
        }
        if let Some(at) = task.not_before.filter(|&at| at > cx.now) {
            reasons.push(format!("not_before={}", at.to_rfc3339()));
        }
        if task.cooled_at.is_some() {
            reasons.push("cooled".to_owned());
        }
        if let Some(ref dev) = task.wait_for_device {
            reasons.push(format!("wait_for_device={dev}"));
        }
        if task.feedback.is_some() {
            reasons.push("feedback item".to_owned());
        }
        if reasons.is_empty() {
            reasons.push("not ready".to_owned());
        }
        format!("task {task_id} is open but {}", reasons.join("; "))
    } else {
        match task.owner.as_ref() {
            Some(owner) => format!("task {task_id} is {status_name} (owned by {owner})"),
            None => format!("task {task_id} is {status_name}"),
        }
    };
    Ok(Some(TaskIneligible {
        cause: format!(
            "run {} cannot transition from {} to {}: {detail}",
            before.id,
            state_str(before.state),
            state_str(next_state),
        ),
        next: format!(
            "run {} was cancelled automatically; abort worker startup and clean up its worktree",
            before.id
        ),
        task_status: Some(status_name.to_owned()),
        task_owner: task.owner.map(|o| o.to_string()),
        task_ready: Some(task.ready),
        task_auto: Some(task.auto),
        open_blockers: open_blocker_ids,
    }))
}

/// Updates a run's state, lease expiry, or metadata (`PATCH /v1/runs/{id}`).
/// Enforces caller ownership via [`authorize_run_control`] (user, owning device daemon, or
/// the run's own agent for `interactive` runs), strict Run state machine transitions,
/// atomic `conflict_locks` release on terminal states, and Trail Rule event emission.
pub(crate) fn update(
    cx: &mut Ctx<'_>,
    id: &RunId,
    actor: &str,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
    req: UpdateRun,
) -> Result<UpdateOutcome> {
    let before = get(cx, id)?;
    authorize_run_control(&before, "update", caller_device, caller_agent, by_user)?;

    if let Some(Some(ref agent)) = req.agent_id
        && let Some(device) = agent.dispatch_device()
        && device != before.device
    {
        return Err(invalid(
            format!(
                "{agent} is the dispatch agent of device {device}, not of {}",
                before.device
            ),
            format!("name device {}'s own dispatch agent", before.device),
        ));
    }

    if before.state.is_terminal() || before.state == RunState::Unknown {
        if let Some(target) = req.state {
            return Err(bad_transition(
                if before.state == RunState::Unknown {
                    format!(
                        "run {id} is in an unknown state from a newer server and cannot transition"
                    )
                } else {
                    format!(
                        "run {id} is already in terminal state {} and cannot transition to {}",
                        state_str(before.state),
                        state_str(target)
                    )
                },
                if before.state == RunState::Unknown {
                    "upgrade the server before transitioning this run"
                } else {
                    "terminal runs cannot transition; create a new run instead"
                },
            ));
        }
        if req.lease_ttl_secs.is_some() || req.lease_expires_at.is_some() {
            return Err(bad_transition(
                format!(
                    "cannot renew lease on run {id} in state {}",
                    state_str(before.state)
                ),
                "omit lease_ttl_secs and lease_expires_at on terminal or unknown-state runs",
            ));
        }
        if !req.conflict_keys.is_empty() {
            return Err(bad_transition(
                format!(
                    "cannot acquire conflict locks on run {id} in state {}",
                    state_str(before.state)
                ),
                "terminal or unknown-state runs cannot acquire conflict locks",
            ));
        }
    }

    let (next_state, state_changed) = match req.state {
        Some(target) if target != before.state => {
            if !before.state.can_transition_to(target) {
                let allowed = allowed_targets(before.state);
                let hint = if allowed.is_empty() {
                    "terminal runs cannot transition".to_owned()
                } else {
                    format!(
                        "allowed transitions from {}: {}",
                        state_str(before.state),
                        allowed.join(", ")
                    )
                };
                return Err(bad_transition(
                    format!(
                        "cannot transition run {id} from {} to {}",
                        state_str(before.state),
                        state_str(target)
                    ),
                    hint,
                ));
            }
            (target, true)
        }
        _ => (before.state, false),
    };

    if next_state == RunState::Queued
        && (req.lease_ttl_secs.is_some()
            || req.lease_expires_at.is_some()
            || !req.conflict_keys.is_empty())
    {
        return Err(invalid(
            "a queued run cannot carry a lease or conflict_keys",
            "transition the run to leased before setting a lease or acquiring conflict_keys",
        ));
    }
    if next_state.is_terminal() && (req.lease_ttl_secs.is_some() || req.lease_expires_at.is_some())
    {
        return Err(invalid(
            "cannot set a lease while transitioning to a terminal state",
            "omit lease_ttl_secs and lease_expires_at when ending a run",
        ));
    }
    if next_state.is_terminal() && !req.conflict_keys.is_empty() {
        return Err(invalid(
            "cannot acquire conflict_keys while transitioning to a terminal state",
            "omit conflict_keys when ending a run",
        ));
    }
    if next_state == RunState::WaitingExternal {
        if before.kind == RunKind::Merge && !req.conflict_keys.is_empty() {
            return Err(invalid(
                "cannot acquire conflict_keys on a merge run while in waiting_external",
                "omit conflict_keys while waiting_external; merge locks are released on wait and re-acquired when dispatch re-claims the run",
            ));
        }
        if req
            .conflict_keys
            .iter()
            .any(|spec| is_repo_write_lock_key(&spec.key))
        {
            return Err(invalid(
                "cannot acquire repo:*:write conflict_keys while in waiting_external",
                "omit repo:*:write conflict_keys while waiting_external; repo write locks are released on wait and re-acquired on resume",
            ));
        }
    }

    let now = cx.now_ms();
    let new_lease_expires_at: Option<i64> = if next_state.is_terminal() {
        None
    } else if let Some(at) = req.lease_expires_at {
        Some(check_lease_expiry(cx.now, at)?)
    } else if let Some(ttl) = req.lease_ttl_secs {
        Some(expires(cx, i64::try_from(ttl * 1000).unwrap_or(i64::MAX)))
    } else if before.kind == RunKind::Merge
        && next_state == RunState::WaitingExternal
        && before.origin == RunOrigin::Managed
    {
        let effective_outcome = match req.outcome.as_ref() {
            Some(v) => v.as_ref(),
            None => before.outcome.as_ref(),
        };
        Some(expires(
            cx,
            crate::ops::dispatch::waiting_merge_lease_ms(effective_outcome),
        ))
    } else if before.state == RunState::Queued
        && next_state == RunState::Leased
        && before.origin == RunOrigin::Managed
    {
        let policy = crate::ops::policy::active(cx)?;
        Some(expires(
            cx,
            crate::ops::policy::effective_lease_ms(cx, &policy),
        ))
    } else {
        before.lease_expires_at.map(|t| t.timestamp_millis())
    };
    let lease_changed =
        new_lease_expires_at != before.lease_expires_at.map(|t| t.timestamp_millis());

    let started_at: Option<i64> = match before.started_at {
        Some(at) => Some(at.timestamp_millis()),
        None if next_state == RunState::Running => Some(now),
        None => None,
    };
    let ended_at: Option<i64> = match before.ended_at {
        Some(at) => Some(at.timestamp_millis()),
        None if next_state.is_terminal() => Some(now),
        None => None,
    };

    let mut fields: Vec<&str> = Vec::new();
    if state_changed {
        fields.push("state");
    }

    let agent_id = match req.agent_id {
        Some(Some(ref a)) => {
            let resolved = agent_by_id_or_handle(cx, a)?;
            if before.agent_id.as_ref() != Some(&resolved) {
                fields.push("agent_id");
            }
            Some(resolved)
        }
        Some(None) => {
            if before.agent_id.is_some() {
                fields.push("agent_id");
            }
            None
        }
        None => before.agent_id.clone(),
    };
    let worktree_branch = match req.worktree_branch {
        Some(v) => {
            if v != before.worktree_branch {
                fields.push("worktree_branch");
            }
            v
        }
        None => before.worktree_branch.clone(),
    };
    let cwd = match req.cwd {
        Some(v) => {
            if v != before.cwd {
                fields.push("cwd");
            }
            v
        }
        None => before.cwd.clone(),
    };
    let title = match req.title {
        Some(v) => {
            if v != before.title {
                fields.push("title");
            }
            v
        }
        None => before.title.clone(),
    };
    let attach_hint = match req.attach_hint {
        Some(v) => {
            if v != before.attach_hint {
                fields.push("attach_hint");
            }
            v
        }
        None => before.attach_hint.clone(),
    };
    let policy_version = match req.policy_version {
        Some(v) => {
            if v != before.policy_version {
                fields.push("policy_version");
            }
            v
        }
        None => before.policy_version.clone(),
    };
    let outcome = match req.outcome {
        Some(v) => {
            if v != before.outcome {
                fields.push("outcome");
            }
            v
        }
        None => before.outcome.clone(),
    };
    let transcript_uri = match req.transcript_uri {
        Some(v) => {
            if v != before.transcript_uri {
                fields.push("transcript_uri");
            }
            v
        }
        None => before.transcript_uri.clone(),
    };
    let transcript_sha256 = match req.transcript_sha256 {
        Some(v) => {
            if v != before.transcript_sha256 {
                fields.push("transcript_sha256");
            }
            v
        }
        None => before.transcript_sha256.clone(),
    };
    let reason = match req.reason.as_deref() {
        Some(raw) => {
            let next = if raw.trim().is_empty() {
                None
            } else {
                Some(raw.to_owned())
            };
            if next != before.reason {
                fields.push("reason");
            }
            next
        }
        None => {
            if state_changed
                && (next_state == RunState::Succeeded
                    || (before.state == RunState::WaitingExternal
                        && matches!(
                            next_state,
                            RunState::Leased | RunState::Starting | RunState::Running
                        )))
            {
                None
            } else {
                before.reason.clone()
            }
        }
    };

    if state_changed
        && before.origin == RunOrigin::Managed
        && before.kind == RunKind::Worker
        && matches!(before.state, RunState::Leased | RunState::Starting)
        && matches!(next_state, RunState::Starting | RunState::Running)
        && let Some(ineligible) =
            managed_worker_task_ineligible(cx, &before, next_state, agent_id.as_ref())?
    {
        let released_locks = release_conflict_locks(cx, id)?;
        let expired_wakes = expire_run_wakes(cx, id, now)?;
        cx.db.execute(
            "UPDATE runs SET state = 'cancelled', lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
            params![id.as_str(), now, &ineligible.cause],
        )?;
        record_run_outcome(cx, id)?;
        let mut payload = serde_json::json!({
            "run_id": id,
            "kind": before.kind,
            "device": before.device,
            "fields": ["state"],
            "from": before.state,
            "to": RunState::Cancelled,
            "attempted_to": next_state,
            "cause": "task_ineligible_for_worker",
            "reason": ineligible.cause,
        });
        if let Some(ref status) = ineligible.task_status {
            payload["task_status"] = serde_json::json!(status);
        }
        if let Some(ref owner) = ineligible.task_owner {
            payload["task_owner"] = serde_json::json!(owner);
        }
        if let Some(ready) = ineligible.task_ready {
            payload["task_ready"] = serde_json::json!(ready);
        }
        if let Some(auto) = ineligible.task_auto {
            payload["task_auto"] = serde_json::json!(auto);
        }
        if !ineligible.open_blockers.is_empty() {
            payload["open_blockers"] = serde_json::json!(ineligible.open_blockers);
        }
        if let Some(ref branch) = worktree_branch {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if !released_locks.is_empty() {
            payload["released_locks"] = serde_json::json!(released_locks);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            before.board.as_ref(),
            actor,
            EventType::RunCancelled,
            before.task_id.as_ref(),
            payload,
        )?;
        return Ok(UpdateOutcome::Rejected(refused(
            ineligible.cause,
            ineligible.next,
        )));
    }

    let mut acquired_locks = if !next_state.is_terminal() && !req.conflict_keys.is_empty() {
        acquire_conflict_locks(cx, id, &req.conflict_keys)?
    } else {
        Vec::new()
    };
    if state_changed && before.state == RunState::WaitingExternal && next_state == RunState::Running
    {
        acquired_locks.extend(reacquire_repo_write_locks_on_resume(cx, &before)?);
    }
    if !acquired_locks.is_empty() {
        fields.push("conflict_keys");
    }

    let (released_locks, expired_wakes) = if state_changed && next_state.is_terminal() {
        (
            release_conflict_locks(cx, id)?,
            expire_run_wakes(cx, id, now)?,
        )
    } else if next_state == RunState::WaitingExternal {
        let released = if before.kind == RunKind::Merge {
            release_conflict_locks(cx, id)?
        } else {
            release_repo_write_locks(cx, id)?
        };
        (released, Vec::new())
    } else {
        (Vec::new(), Vec::new())
    };
    if !state_changed && !released_locks.is_empty() && !fields.contains(&"conflict_keys") {
        fields.push("conflict_keys");
    }

    if fields.is_empty() && !lease_changed {
        return Ok(UpdateOutcome::Updated(Box::new(before)));
    }

    let outcome_json = outcome
        .as_ref()
        .map(|v| serde_json::to_string(v).expect("outcome serializes"));
    cx.db.execute(
        "UPDATE runs SET \
             state = CASE WHEN ?1 THEN ?2 ELSE state END, \
             lease_expires_at = ?3, \
             agent_id = ?4, \
             worktree_branch = ?5, \
             cwd = ?6, \
             title = ?7, \
             attach_hint = ?8, \
             policy_version = ?9, \
             outcome_json = ?10, \
             transcript_uri = ?11, \
             transcript_sha256 = ?12, \
             reason = ?13, \
             started_at = ?14, \
             ended_at = ?15, \
             updated_at = ?16 \
         WHERE id = ?17",
        params![
            state_changed,
            enum_str(&next_state),
            new_lease_expires_at,
            agent_id.as_ref().map(AgentId::as_str),
            worktree_branch,
            cwd,
            title,
            attach_hint,
            policy_version,
            outcome_json,
            transcript_uri,
            transcript_sha256,
            reason,
            started_at,
            ended_at,
            now,
            id.as_str(),
        ],
    )?;

    if before.origin == RunOrigin::Managed
        && !before.state.is_terminal()
        && next_state != RunState::Queued
        && !(next_state == RunState::Cancelled && before.started_at.is_none())
        && let Some(ref agent) = agent_id
    {
        absorb_auto_interactive_runs(cx, id, agent)?;
    }

    if (state_changed && next_state.is_terminal())
        || (before.state.is_terminal() && fields.contains(&"outcome"))
    {
        record_run_outcome(cx, id)?;
    }

    if state_changed
        && matches!(
            next_state,
            RunState::Succeeded | RunState::Failed | RunState::Preempted | RunState::Cancelled
        )
        && !(next_state == RunState::Cancelled && before.started_at.is_none())
        && before.origin == RunOrigin::Managed
        && let Some(ref agent) = agent_id
    {
        settle_finished_managed_agent(
            cx,
            agent,
            id,
            next_state,
            &before.runner,
            before.device.as_str(),
        )?;
    }

    // Trail Rule: emit a durable event for state transitions and meaningful metadata changes,
    // without spamming the event log on pure 30s lease-renewal heartbeats.
    if !fields.is_empty() {
        let event_type = if state_changed && next_state == RunState::Cancelled {
            EventType::RunCancelled
        } else if state_changed && next_state == RunState::Orphaned {
            EventType::RunOrphaned
        } else {
            EventType::RunUpdated
        };
        let mut payload = serde_json::json!({
            "run_id": id,
            "kind": before.kind,
            "device": before.device,
            "fields": fields,
        });
        if state_changed {
            payload["from"] = serde_json::json!(before.state);
            payload["to"] = serde_json::json!(next_state);
        }
        if let Some(ref reason) = req.reason {
            payload["reason"] = serde_json::json!(reason);
        }
        if let Some(ref branch) = worktree_branch
            && matches!(next_state, RunState::Orphaned | RunState::Cancelled)
        {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if state_changed
            && next_state == RunState::Orphaned
            && let Some(prev_exp) = before.lease_expires_at
        {
            payload["lease_expires_at"] = serde_json::json!(prev_exp);
        }
        if !acquired_locks.is_empty() {
            payload["acquired_locks"] = serde_json::json!(acquired_locks);
        }
        if !released_locks.is_empty() {
            payload["released_locks"] = serde_json::json!(released_locks);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            before.board.as_ref(),
            actor,
            event_type,
            before.task_id.as_ref(),
            payload,
        )?;
    }

    Ok(UpdateOutcome::Updated(Box::new(get(cx, id)?)))
}

/// Sweeps managed runs whose renewable lease has expired (`lease_expires_at <= now`) while
/// in `leased | starting | running | waiting_external`, managed `waiting_external` runs
/// whose hosting device went stale beyond `sticky_grace_secs`, and pending `sticky_wakes`
/// targeting orphaned/terminal runs or devices stale beyond `sticky_grace_secs`.
///
/// Each transitioned run is marked `orphaned`, releases its `conflict_locks`, expires any
/// pending `sticky_wakes`, and emits a Trail Rule `run_orphaned` event. Standalone expired
/// sticky wakes emit a Trail Rule `run_updated` fallback event carrying the wake payload.
pub(crate) fn sweep_expired(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let sticky_grace_ms = crate::ops::policy::effective_sticky_grace_ms(cx)?;
    let sticky_cutoff = now.saturating_sub(sticky_grace_ms);

    // 0. Reconcile obsolete managed `waiting_external` `merge` runs BEFORE lease-expiry
    //    orphaning so a parked merge run whose task left `review`, lost its standing pass,
    //    handed off to the LLM after-merge review judge, or lives on a closed board is
    //    cleanly `cancelled` (`cause: "merge_wait_obsolete"`) rather than falsely marked
    //    `orphaned`.
    let obsolete_waiting_merges = sweep_obsolete_waiting_merge_runs(cx)?;

    // 0b. Reconcile managed `worker` runs parked in `waiting_external` whose task was
    //     explicitly paused (`status = 'blocked'`, `auto = false`) with no open ask and no
    //     pending wake, so idle ACP/worker runs release device capacity cleanly.
    let paused_waiting_workers = sweep_paused_waiting_worker_runs(cx)?;

    // 1. Managed live runs whose renewable lease expired (`lease_expires_at <= now`).
    let expired: Vec<Run> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.origin = 'managed' \
               AND r.state IN ('leased', 'starting', 'running', 'waiting_external') \
               AND r.lease_expires_at IS NOT NULL \
               AND r.lease_expires_at <= ?1 \
             ORDER BY r.lease_expires_at, r.id"
        ))?
        .query_map([now], run_row)?
        .collect::<rusqlite::Result<_>>()?;
    for run in &expired {
        let released = release_conflict_locks(cx, &run.id)?;
        let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
        let expired_at = run.lease_expires_at.expect("selected with IS NOT NULL");
        let expired_by_ms = now.saturating_sub(expired_at.timestamp_millis());
        let reason = format!("lease expired on {}", run.device);
        cx.db.execute(
            "UPDATE runs SET state = 'orphaned', lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
            params![run.id.as_str(), now, &reason],
        )?;
        record_run_outcome(cx, &run.id)?;
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "from": run.state,
            "to": RunState::Orphaned,
            "device": run.device,
            "runner": run.runner,
            "cause": "lease_expired",
            "reason": reason,
            "lease_expires_at": expired_at,
            "expired_by_ms": expired_by_ms,
        });
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        if let Some(ref branch) = run.worktree_branch {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if !released.is_empty() {
            payload["released_locks"] = serde_json::json!(released);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            EventType::RunOrphaned,
            run.task_id.as_ref(),
            payload,
        )?;
    }

    // 2. Managed `waiting_external` runs whose hosting device was revoked or whose heartbeat
    //    (falling back to `created_at` if never heartbeated) is stale beyond `sticky_grace_secs`:
    //    orphan them and expire their sticky wakes so another awake device can pick up recovery.
    //    Runs paused on quota (`agents.state IN ('paused', 'ended') AND paused_until > now`)
    //    stay intact while their device is merely asleep/stale (not revoked).
    //    Deterministic `merge` runs parked in `waiting_external` are NOT sticky to `r.device`
    //    (any awake deterministic runner can re-claim them via `POST /v1/dispatch/claim`) and
    //    are bounded instead by their wait lease (step 1) and task-status cleanup (step 2b).
    struct StaleWaiting {
        run: Run,
        heartbeat_at: Option<i64>,
        device_created_at: i64,
        device_revoked_at: Option<i64>,
    }
    let stale_waiting: Vec<StaleWaiting> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS}, d.heartbeat_at, d.created_at, d.revoked_at FROM runs r \
             JOIN devices d ON d.name = r.device \
             LEFT JOIN agents ag ON ag.id = r.agent_id \
             WHERE r.origin = 'managed' \
               AND r.state = 'waiting_external' \
               AND r.kind != 'merge' \
               AND ( \
                   d.revoked_at IS NOT NULL \
                   OR ( \
                       COALESCE(d.heartbeat_at, d.created_at) <= ?1 \
                       AND NOT ( \
                           ag.id IS NOT NULL \
                           AND ag.state IN ('paused', 'ended') \
                           AND ag.paused_until IS NOT NULL \
                           AND ag.paused_until > ?2 \
                       ) \
                   ) \
               ) \
             ORDER BY COALESCE(d.heartbeat_at, d.created_at), r.id"
        ))?
        .query_map(params![sticky_cutoff, now], |r| {
            Ok(StaleWaiting {
                run: run_row(r)?,
                heartbeat_at: r.get(24)?,
                device_created_at: r.get(25)?,
                device_revoked_at: r.get(26)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    for StaleWaiting {
        run,
        heartbeat_at,
        device_created_at,
        device_revoked_at,
    } in &stale_waiting
    {
        let released = release_conflict_locks(cx, &run.id)?;
        let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
        let last_seen_ms = heartbeat_at.unwrap_or(*device_created_at);
        let stale_by_ms = now.saturating_sub(last_seen_ms);
        let (cause, reason) = if device_revoked_at.is_some() {
            (
                "device_revoked_sticky_fallback",
                format!(
                    "hosting device {} was revoked while waiting_external",
                    run.device
                ),
            )
        } else {
            (
                "device_stale_sticky_fallback",
                format!(
                    "hosting device {} heartbeat stale beyond sticky grace ({}s)",
                    run.device,
                    sticky_grace_ms / 1000
                ),
            )
        };
        cx.db.execute(
            "UPDATE runs SET state = 'orphaned', lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
            params![run.id.as_str(), now, &reason],
        )?;
        record_run_outcome(cx, &run.id)?;
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "from": run.state,
            "to": RunState::Orphaned,
            "device": run.device,
            "runner": run.runner,
            "cause": cause,
            "reason": reason,
            "stale_by_ms": stale_by_ms,
        });
        if let Some(hb) = heartbeat_at {
            payload["heartbeat_at"] = serde_json::json!(ts(*hb));
        }
        if let Some(rev) = device_revoked_at {
            payload["revoked_at"] = serde_json::json!(ts(*rev));
        }
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        if let Some(ref branch) = run.worktree_branch {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if !released.is_empty() {
            payload["released_locks"] = serde_json::json!(released);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            EventType::RunOrphaned,
            run.task_id.as_ref(),
            payload,
        )?;
    }

    // 3. Pending sticky wakes whose run is already terminal, whose device is revoked/missing,
    //    or whose device's heartbeat (falling back to `created_at`) is stale beyond
    //    `sticky_grace_secs` (unless the target run is waiting on a quota reset): mark expired
    //    with a Trail Rule fallback event.
    struct FallbackWake {
        wake: StickyWake,
        board: Option<BoardSlug>,
        task_id: Option<TaskId>,
        run_state: Option<String>,
        heartbeat_at: Option<i64>,
        device_revoked_at: Option<i64>,
    }
    let fallback_wakes: Vec<FallbackWake> = cx
        .db
        .prepare_cached(
            "SELECT sw.id, sw.run_id, sw.agent_id, sw.device, sw.kind, sw.payload_json, \
                    sw.created_at, sw.delivered_at, sw.expires_at, \
                    r.board, r.task_id, r.state, d.heartbeat_at, d.revoked_at \
             FROM sticky_wakes sw \
             LEFT JOIN runs r ON r.id = sw.run_id \
             LEFT JOIN devices d ON d.name = sw.device \
             LEFT JOIN agents ag ON ag.id = COALESCE(sw.agent_id, r.agent_id) \
             WHERE sw.delivered_at IS NULL \
               AND (sw.expires_at IS NULL OR sw.expires_at > ?1) \
               AND ( \
                   r.state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                   OR d.name IS NULL \
                   OR d.revoked_at IS NOT NULL \
                   OR ( \
                       COALESCE(d.heartbeat_at, d.created_at) <= ?2 \
                       AND NOT ( \
                           r.state = 'waiting_external' \
                           AND ag.id IS NOT NULL \
                           AND ag.state IN ('paused', 'ended') \
                           AND ag.paused_until IS NOT NULL \
                           AND ag.paused_until > ?1 \
                       ) \
                   ) \
               ) \
             ORDER BY sw.created_at, sw.id",
        )?
        .query_map(params![now, sticky_cutoff], |r| {
            Ok(FallbackWake {
                wake: sticky_wake_row(r)?,
                board: r
                    .get::<_, Option<String>>(9)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                task_id: r
                    .get::<_, Option<String>>(10)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                run_state: r.get::<_, Option<String>>(11)?,
                heartbeat_at: r.get::<_, Option<i64>>(12)?,
                device_revoked_at: r.get::<_, Option<i64>>(13)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    for FallbackWake {
        wake,
        board,
        task_id,
        run_state,
        heartbeat_at,
        device_revoked_at,
    } in &fallback_wakes
    {
        cx.db.execute(
            "UPDATE sticky_wakes SET expires_at = ?2 WHERE id = ?1",
            params![wake.id, now],
        )?;
        let cause = if run_state.as_deref().is_some_and(|s| {
            matches!(
                s,
                "succeeded" | "failed" | "preempted" | "orphaned" | "cancelled"
            )
        }) {
            "sticky_wake_run_terminal"
        } else if device_revoked_at.is_some() {
            "sticky_wake_device_revoked"
        } else {
            "sticky_wake_device_stale"
        };
        let mut payload = serde_json::json!({
            "wake_id": wake.id,
            "device": wake.device,
            "wake_kind": wake.kind,
            "wake_payload": wake.payload,
            "cause": cause,
            "expired_at": ts(now),
        });
        if let Some(rev) = device_revoked_at {
            payload["revoked_at"] = serde_json::json!(ts(*rev));
        }
        if let Some(ref run_id) = wake.run_id {
            payload["run_id"] = serde_json::json!(run_id);
        }
        if let Some(ref agent_id) = wake.agent_id {
            payload["agent_id"] = serde_json::json!(agent_id);
        }
        if let Some(hb) = heartbeat_at {
            payload["heartbeat_at"] = serde_json::json!(ts(*hb));
            payload["stale_by_ms"] = serde_json::json!(now.saturating_sub(*hb));
        }
        cx.emit(
            board.as_ref(),
            "server",
            EventType::RunUpdated,
            task_id.as_ref(),
            payload,
        )?;
    }

    // 4. Reconcile any pre-existing `waiting_external` runs still holding `repo:*:write`
    //    conflict locks (e.g., rows left over before waiting runs released write locks).
    let released_waiting = sweep_waiting_external_write_locks(cx)?;

    // 5. Reconcile any managed agents still marked `running` whose managed runs are all
    //    terminal (e.g., managed ACP/t3 sessions with Stop hooks suppressed), transitioning
    //    ACP agents to `ended` and non-ACP (e.g. `t3`) agents to `idle` while releasing leases.
    let settled_managed_agents = sweep_finished_managed_agents(cx)?;

    // 6. Reconcile stale `origin = 'interactive'` runs whose backing agent ended/vanished,
    //    whose hosting device was revoked/removed, or that have sat in `waiting_external`
    //    without activity past `INTERACTIVE_WAITING_STALE_MS`.
    let stale_interactive_runs = sweep_stale_interactive_runs(cx)?;

    Ok(obsolete_waiting_merges
        + paused_waiting_workers
        + expired.len()
        + stale_waiting.len()
        + fallback_wakes.len()
        + released_waiting
        + settled_managed_agents
        + stale_interactive_runs)
}

/// Cancels any other managed `merge` runs parked in `waiting_external` for `tasks` when a
/// batched deploy train re-claims or creates `keep_run_id` covering those tasks.
pub(crate) fn cancel_superseded_waiting_merge_runs(
    cx: &mut Ctx<'_>,
    keep_run_id: &RunId,
    tasks: &[TaskId],
    actor: &str,
) -> Result<usize> {
    if tasks.is_empty() {
        return Ok(0);
    }
    let json_ids = json_ids(tasks.iter().map(TaskId::as_str));
    let waiting: Vec<Run> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.origin = 'managed' \
               AND r.kind = 'merge' \
               AND r.state = 'waiting_external' \
               AND r.id != ?1 \
               AND r.task_id IN (SELECT value FROM json_each(?2)) \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map(params![keep_run_id.as_str(), &json_ids], run_row)?
        .collect::<rusqlite::Result<_>>()?;
    let now = cx.now_ms();
    let reason = format!("coalesced into deploy train run {keep_run_id}");
    for run in &waiting {
        cancel_waiting_merge_run_row(
            cx,
            run,
            actor,
            "coalesced_into_deploy_train",
            &reason,
            None,
            now,
        )?;
    }
    Ok(waiting.len())
}

/// Cancels any managed `merge` runs currently parked in `waiting_external` for `task_id`
/// (e.g. when the task leaves `review`), releasing locks, expiring wakes, and writing a
/// Trail Rule `run_cancelled` event.
pub(crate) fn cancel_waiting_merge_runs_for_task(
    cx: &mut Ctx<'_>,
    task_id: &TaskId,
    actor: &str,
    reason: &str,
) -> Result<usize> {
    let waiting: Vec<Run> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.origin = 'managed' \
               AND r.kind = 'merge' \
               AND r.state = 'waiting_external' \
               AND r.task_id = ?1 \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map([task_id.as_str()], run_row)?
        .collect::<rusqlite::Result<_>>()?;
    let now = cx.now_ms();
    for run in &waiting {
        cancel_waiting_merge_run_row(cx, run, actor, "task_left_review", reason, None, now)?;
    }
    Ok(waiting.len())
}

/// Cancels (or enqueues a `cancel` sticky wake for) every active managed run currently
/// targeting `task_id` when the task is surfaced into an interactive cockpit session so
/// no headless worker or merge runner can race with the live interactive owner.
pub(crate) fn cancel_active_managed_runs_for_task(
    cx: &mut Ctx<'_>,
    task_id: &TaskId,
    actor: &str,
    reason: &str,
) -> Result<usize> {
    let active: Vec<Run> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.origin = 'managed' \
               AND r.task_id = ?1 \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map([task_id.as_str()], run_row)?
        .collect::<rusqlite::Result<_>>()?;
    let now = cx.now_ms();
    for run in &active {
        if run.state == RunState::Queued
            || (run.kind == RunKind::Merge && run.state == RunState::WaitingExternal)
        {
            cancel_waiting_merge_run_row(cx, run, actor, "task_surfaced", reason, None, now)?;
            continue;
        }
        let wake_payload = serde_json::json!({
            "run_id": run.id,
            "board": run.board,
            "task_id": run.task_id,
            "reason": reason,
            "actor": actor,
            "cause": "task_surfaced",
        });
        cx.db.execute(
            "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
             VALUES (?1, ?2, ?3, 'cancel', ?4, ?5)",
            params![
                run.id.as_str(),
                run.agent_id.as_ref().map(AgentId::as_str),
                run.device.as_str(),
                wake_payload.to_string(),
                now,
            ],
        )?;
        let wake_id = cx.db.last_insert_rowid();
        cx.db.execute(
            "UPDATE runs SET reason = ?2, updated_at = ?3 WHERE id = ?1",
            params![run.id.as_str(), reason, now],
        )?;
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "wake_id": wake_id,
            "kind": run.kind,
            "device": run.device,
            "state": run.state,
            "status": "cancel_requested",
            "cause": "task_surfaced",
            "reason": reason,
        });
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        cx.emit(
            run.board.as_ref(),
            actor,
            EventType::RunCancelled,
            run.task_id.as_ref(),
            payload,
        )?;
    }
    Ok(active.len())
}

fn cancel_waiting_merge_run_row(
    cx: &mut Ctx<'_>,
    run: &Run,
    actor: &str,
    cause: &str,
    reason: &str,
    task_status: Option<&str>,
    now: i64,
) -> Result<()> {
    let released = release_conflict_locks(cx, &run.id)?;
    let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
    cx.db.execute(
        "UPDATE runs SET state = 'cancelled', lease_expires_at = NULL, reason = ?3, \
         ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
        params![run.id.as_str(), now, reason],
    )?;
    record_run_outcome(cx, &run.id)?;
    let mut payload = serde_json::json!({
        "run_id": run.id,
        "kind": run.kind,
        "device": run.device,
        "from": run.state,
        "to": RunState::Cancelled,
        "cause": cause,
        "reason": reason,
    });
    if let Some(status) = task_status {
        payload["task_status"] = serde_json::json!(status);
    }
    if !released.is_empty() {
        payload["released_locks"] = serde_json::json!(released);
    }
    if !expired_wakes.is_empty() {
        payload["expired_wakes"] = serde_json::json!(expired_wakes);
    }
    cx.emit(
        run.board.as_ref(),
        actor,
        EventType::RunCancelled,
        run.task_id.as_ref(),
        payload,
    )?;
    Ok(())
}

fn sweep_obsolete_waiting_merge_runs(cx: &mut Ctx<'_>) -> Result<usize> {
    type ObsoleteWaitingRow = (Run, Option<String>, Option<String>, Option<String>);
    let waiting: Vec<ObsoleteWaitingRow> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS}, t.status, b.status, b.deploy_mode FROM runs r \
             LEFT JOIN tasks t ON t.id = r.task_id \
             LEFT JOIN boards b ON b.slug = COALESCE(t.board, r.board) \
             WHERE r.origin = 'managed' \
               AND r.kind = 'merge' \
               AND r.state = 'waiting_external' \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map([], |r| {
            Ok((run_row(r)?, r.get(24)?, r.get(25)?, r.get(26)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let now = cx.now_ms();
    let mut cancelled = 0usize;
    for (run, task_status, board_status, board_deploy_mode) in waiting {
        let obsolete_reason: Option<String> = match (&run.task_id, task_status.as_deref()) {
            (None, _) => Some("waiting merge run has no task_id".to_owned()),
            (Some(tid), None) => Some(format!("task {tid} no longer exists")),
            (Some(tid), Some(st)) if st != "review" => {
                Some(format!("task {tid} is now {st}, no longer in review"))
            }
            (Some(_), Some(_)) if board_status.as_deref() == Some("closed") => {
                Some("board is closed".to_owned())
            }
            (Some(tid), Some(_)) => match standing_review_pass(cx, tid)? {
                None => Some(format!("task {tid} no longer has a standing review: pass")),
                Some(pass_note) => {
                    let handed_off_to_llm_after_merge = board_deploy_mode.as_deref()
                        != Some("manual")
                        && has_after_merge_checks(&pass_note.text)
                        && after_merge_ready_at(cx, tid, pass_note.id)?.is_some()
                        && (!is_standard_upgrade_deploy_pass(&pass_note.text)
                            || has_det_after_merge_fallback_note(cx, tid, pass_note.id)?);
                    if handed_off_to_llm_after_merge {
                        Some(format!(
                            "task {tid} handed off to LLM after-merge review judge"
                        ))
                    } else {
                        None
                    }
                }
            },
        };
        if let Some(reason) = obsolete_reason {
            cancel_waiting_merge_run_row(
                cx,
                &run,
                "server",
                "merge_wait_obsolete",
                &reason,
                task_status.as_deref(),
                now,
            )?;
            cancelled += 1;
        }
    }
    Ok(cancelled)
}

/// Cancels managed `worker` runs parked in `waiting_external` whose task is paused
/// (`status = 'blocked'`, `auto = false`) with no open ask, no pending non-cancel sticky
/// wake, and whose agent is not waiting on a future usage-limit reset. Releases held
/// conflict locks, expires wakes, records `run_outcomes`, settles the managed agent, and
/// emits a Trail Rule `run_cancelled` event (`cause: "task_paused_no_open_ask"`).
fn sweep_paused_waiting_worker_runs(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let paused: Vec<(Run, Option<String>)> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS}, t.blocked_reason \
             FROM runs r \
             JOIN tasks t ON t.id = r.task_id \
             LEFT JOIN agents ag ON ag.id = r.agent_id \
             WHERE r.origin = 'managed' \
               AND r.kind = 'worker' \
               AND r.state = 'waiting_external' \
               AND t.status = 'blocked' \
               AND t.auto = 0 \
               AND NOT EXISTS ( \
                   SELECT 1 FROM asks oa \
                   WHERE oa.task = t.id AND oa.status = 'open' \
               ) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM sticky_wakes sw \
                   WHERE (sw.run_id = r.id OR (r.agent_id IS NOT NULL AND sw.agent_id = r.agent_id)) \
                     AND sw.delivered_at IS NULL \
                     AND (sw.expires_at IS NULL OR sw.expires_at > ?1) \
                     AND sw.kind != 'cancel' \
               ) \
               AND NOT ( \
                   ag.id IS NOT NULL \
                   AND ag.state IN ('paused', 'ended') \
                   AND ag.paused_until IS NOT NULL \
                   AND ag.paused_until > ?1 \
               ) \
             ORDER BY r.updated_at, r.id"
        ))?
        .query_map([now], |r| Ok((run_row(r)?, r.get(24)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut cancelled = 0usize;
    for (run, blocked_reason) in &paused {
        let task_id = run.task_id.as_ref().expect("joined on t.id = r.task_id");
        let released = release_conflict_locks(cx, &run.id)?;
        let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
        let reason = format!(
            "task {task_id} is blocked with auto=false and no open ask; cancelling idle waiting_external worker"
        );
        cx.db.execute(
            "UPDATE runs SET state = 'cancelled', lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
            params![run.id.as_str(), now, &reason],
        )?;
        record_run_outcome(cx, &run.id)?;
        if run.started_at.is_some()
            && let Some(ref agent) = run.agent_id
        {
            settle_finished_managed_agent(
                cx,
                agent,
                &run.id,
                RunState::Cancelled,
                &run.runner,
                run.device.as_str(),
            )?;
        }
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "device": run.device,
            "runner": run.runner,
            "from": run.state,
            "to": RunState::Cancelled,
            "cause": "task_paused_no_open_ask",
            "reason": reason,
            "task_status": "blocked",
            "task_auto": false,
        });
        if let Some(br) = blocked_reason {
            payload["blocked_reason"] = serde_json::json!(br);
        }
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        if let Some(ref branch) = run.worktree_branch {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if !released.is_empty() {
            payload["released_locks"] = serde_json::json!(released);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            EventType::RunCancelled,
            run.task_id.as_ref(),
            payload,
        )?;
        cancelled += 1;
    }
    Ok(cancelled)
}

/// Reconciles active `origin = 'interactive'` runs whose backing session is gone:
/// 1. Backing agent already `ended` (closes run as `succeeded`) or missing (`orphaned`).
/// 2. Hosting device revoked or missing (`orphaned`).
/// 3. Run stuck in `waiting_external` for at least [`INTERACTIVE_WAITING_STALE_MS`] (72h)
///    without run or agent activity while the agent is `idle`/`paused` with no future
///    `paused_until`, no live coordinator/judge/managed run, and no active delegated child
///    (`orphaned`, and transitions the abandoned agent to `ended` releasing its leases).
///
/// Every transition writes a Trail Rule event (`run_orphaned` / `run_updated`, plus
/// `agent_state_changed` when ending an abandoned agent).
fn sweep_stale_interactive_runs(cx: &mut Ctx<'_>) -> Result<usize> {
    struct InteractiveCandidate {
        run: Run,
        agent_state: Option<String>,
        agent_last_seen: Option<i64>,
        agent_paused_until: Option<i64>,
        device_name: Option<String>,
        device_revoked_at: Option<i64>,
    }

    let now = cx.now_ms();
    let rows: Vec<InteractiveCandidate> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS}, ag.state, ag.last_seen, ag.paused_until, \
                    d.name, d.revoked_at \
             FROM runs r \
             LEFT JOIN agents ag ON ag.id = r.agent_id \
             LEFT JOIN devices d ON d.name = r.device \
             WHERE r.origin = 'interactive' \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY r.updated_at, r.id"
        ))?
        .query_map([], |r| {
            Ok(InteractiveCandidate {
                run: run_row(r)?,
                agent_state: r.get(24)?,
                agent_last_seen: r.get(25)?,
                agent_paused_until: r.get(26)?,
                device_name: r.get(27)?,
                device_revoked_at: r.get(28)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut reconciled = 0usize;
    let live_judge_sql = format!(
        "SELECT EXISTS(SELECT 1 FROM judges j WHERE j.agent = :agent AND {})",
        crate::ops::judges::LIVE
    );
    let live_managed_sql = format!(
        "SELECT EXISTS(SELECT 1 FROM runs r WHERE r.agent_id = :agent AND {})",
        LIVE_MANAGED_RUN
    );

    for cand in rows {
        let InteractiveCandidate {
            run,
            agent_state,
            agent_last_seen,
            agent_paused_until,
            device_name,
            device_revoked_at,
        } = cand;
        let updated_at_ms = run.updated_at.timestamp_millis();
        let last_activity_ms = agent_last_seen.map_or(updated_at_ms, |ls| ls.max(updated_at_ms));
        let stale_by_ms = now.saturating_sub(last_activity_ms);

        let (target_state, cause, reason, maybe_end_agent) = match agent_state.as_deref() {
            Some("ended") => (
                RunState::Succeeded,
                "interactive_agent_ended",
                "interactive agent already ended".to_owned(),
                false,
            ),
            None if run.agent_id.is_some() => (
                RunState::Orphaned,
                "interactive_agent_missing",
                "interactive agent no longer exists".to_owned(),
                false,
            ),
            _ if device_revoked_at.is_some() => (
                RunState::Orphaned,
                "interactive_device_revoked",
                format!(
                    "hosting device {} was revoked while interactive run was {}",
                    run.device,
                    state_str(run.state)
                ),
                true,
            ),
            _ if device_name.is_none() => (
                RunState::Orphaned,
                "interactive_device_missing",
                format!(
                    "hosting device {} no longer exists while interactive run was {}",
                    run.device,
                    state_str(run.state)
                ),
                true,
            ),
            Some("idle" | "paused") | None
                if run.state == RunState::WaitingExternal
                    && stale_by_ms >= INTERACTIVE_WAITING_STALE_MS =>
            {
                if agent_paused_until.is_some_and(|p| p > now) {
                    continue;
                }
                if let Some(ref agent_id) = run.agent_id {
                    let is_coord: bool = cx
                        .db
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM boards \
                         WHERE coordinator = ?1 AND coordinator_expires_at > ?2)",
                        )?
                        .query_row(params![agent_id.as_str(), now], |r| r.get(0))?;
                    if is_coord {
                        continue;
                    }
                    let is_judge: bool = cx.db.prepare_cached(&live_judge_sql)?.query_row(
                        rusqlite::named_params! { ":agent": agent_id.as_str(), ":now": now },
                        |r| r.get(0),
                    )?;
                    if is_judge {
                        continue;
                    }
                    let has_managed: bool = cx.db.prepare_cached(&live_managed_sql)?.query_row(
                        rusqlite::named_params! { ":agent": agent_id.as_str(), ":now": now },
                        |r| r.get(0),
                    )?;
                    if has_managed {
                        continue;
                    }
                    if crate::ops::tasks::delegate_at_work(cx, agent_id)? {
                        continue;
                    }
                }
                let stale_hours = stale_by_ms / 3_600_000;
                (
                    RunState::Orphaned,
                    "interactive_waiting_stale",
                    format!(
                        "interactive session stale in waiting_external for {stale_hours}h without activity"
                    ),
                    true,
                )
            }
            _ => continue,
        };

        let released = release_conflict_locks(cx, &run.id)?;
        let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
        cx.db.execute(
            "UPDATE runs SET state = ?2, lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?4), updated_at = ?4 WHERE id = ?1",
            params![run.id.as_str(), enum_str(&target_state), &reason, now],
        )?;
        record_run_outcome(cx, &run.id)?;

        let event_type = if target_state == RunState::Orphaned {
            EventType::RunOrphaned
        } else {
            EventType::RunUpdated
        };
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "origin": run.origin,
            "from": run.state,
            "to": target_state,
            "device": run.device,
            "runner": run.runner,
            "cause": cause,
            "reason": reason,
            "stale_by_ms": stale_by_ms,
            "updated_at": run.updated_at,
        });
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        if let Some(ls) = agent_last_seen {
            payload["last_seen"] = serde_json::json!(ts(ls));
        }
        if let Some(rev) = device_revoked_at {
            payload["revoked_at"] = serde_json::json!(ts(rev));
        }
        if !released.is_empty() {
            payload["released_locks"] = serde_json::json!(released);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            event_type,
            run.task_id.as_ref(),
            payload,
        )?;

        if maybe_end_agent
            && let Some(ref agent_id) = run.agent_id
            && let Some(prev_str) = agent_state.as_deref()
            && prev_str != "ended"
            && !agent_paused_until.is_some_and(|p| p > now)
        {
            let still_active_run: bool = cx
                .db
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM runs \
                     WHERE agent_id = ?1 \
                       AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external'))",
                )?
                .query_row([agent_id.as_str()], |r| r.get(0))?;
            let is_coord: bool = cx
                .db
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM boards \
                     WHERE coordinator = ?1 AND coordinator_expires_at > ?2)",
                )?
                .query_row(params![agent_id.as_str(), now], |r| r.get(0))?;
            let is_judge: bool = cx.db.prepare_cached(&live_judge_sql)?.query_row(
                rusqlite::named_params! { ":agent": agent_id.as_str(), ":now": now },
                |r| r.get(0),
            )?;
            if !still_active_run
                && !is_coord
                && !is_judge
                && !crate::ops::tasks::delegate_at_work(cx, agent_id)?
            {
                let prev_state: AgentState = parse_enum(prev_str)?;
                cx.db.execute(
                    "UPDATE agents SET state = 'ended', paused_until = NULL WHERE id = ?1",
                    [agent_id.as_str()],
                )?;
                crate::ops::agents::release_leases(cx, agent_id)?;
                cx.emit(
                    None,
                    agent_id.as_str(),
                    EventType::AgentStateChanged,
                    None,
                    serde_json::json!({
                        "from": prev_state,
                        "to": AgentState::Ended,
                        "paused_until": null,
                        "unseen_since": ts(agent_last_seen.unwrap_or(updated_at_ms)),
                        "cause": cause,
                        "run_id": run.id,
                    }),
                )?;
            }
        }
        reconciled += 1;
    }
    Ok(reconciled)
}

/// Target terminal [`AgentState`] when a managed run finishes without a `Stop` hook:
/// non-resumable runners (such as `acp`, `pi`, `opencode`, `herder`, standalone CLI
/// subprocesses, or `t3` on a device advertising `runner:t3:oneshot`) exit and cannot be
/// resumed (`Ended`), whereas resumable runners (such as `t3` by default, or any non-T3
/// runner whose device advertises `runner:<name>:resumable`) keep a resumable thread alive
/// (`Idle`) so `review: changes` wakes still resume it while deterministic merges and
/// `done --take` no longer stall for `owner_left_secs`.
#[derive(Clone, Copy)]
enum ManagedTerminalState {
    Ended,
    Idle,
}

impl ManagedTerminalState {
    fn for_runner(runner: &str, device_capabilities: &[String]) -> Self {
        if board_proto::is_resumable_runner(runner, device_capabilities) {
            Self::Idle
        } else {
            Self::Ended
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Ended => "ended",
            Self::Idle => "idle",
        }
    }

    fn agent_state(self) -> AgentState {
        match self {
            Self::Ended => AgentState::Ended,
            Self::Idle => AgentState::Idle,
        }
    }
}

/// Reads `devices.capabilities_json` for `device`, defaulting to empty when the device row
/// is absent or its JSON cannot be decoded as a string list.
fn device_capabilities(cx: &Ctx<'_>, device: &str) -> Result<Vec<String>> {
    let json: Option<String> = cx
        .db
        .prepare_cached("SELECT capabilities_json FROM devices WHERE name = ?1")?
        .query_row([device], |r| r.get(0))
        .optional()?;
    Ok(json
        .as_deref()
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
        .unwrap_or_default())
}

struct FinishedManagedRun {
    run_id: RunId,
    run_state: RunState,
    runner: String,
    device: String,
    ended_at: i64,
}

/// Latest terminal event sequence for a managed run, excluding live `cancel_requested`
/// events emitted while the run is still active.
pub(crate) const TERMINAL_RUN_EVENT_SEQ_SQL: &str = "\
    SELECT MAX(seq) FROM events \
    WHERE json_extract(payload, '$.run_id') = ?1 \
      AND ( \
          type = 'run_orphaned' \
          OR (type = 'run_cancelled' \
              AND COALESCE(json_extract(payload, '$.status'), '') != 'cancel_requested') \
          OR (type = 'run_updated' \
              AND json_extract(payload, '$.to') IN ('succeeded', 'failed', 'preempted', 'cancelled')) \
      )";

/// Returns `true` when `agent` has shown newer activity or an explicit `running` state
/// transition after `run_id` reached its terminal state (e.g. an interactive resume of a
/// previously managed T3 thread), so background reconciliation and review-readiness checks
/// leave `running` intact. Post-terminal metadata patches (e.g. `transcript_uri`/`outcome`)
/// and live `cancel_requested` events do not advance `terminal_seq`.
pub(crate) fn resumed_after_terminal_run(
    cx: &Ctx<'_>,
    agent: &AgentId,
    run_id: &RunId,
    agent_last_seen: i64,
    run_ended_at: i64,
) -> Result<bool> {
    if agent_last_seen > run_ended_at {
        return Ok(true);
    }
    let terminal_seq: Option<i64> = cx
        .db
        .prepare_cached(TERMINAL_RUN_EVENT_SEQ_SQL)?
        .query_row([run_id.as_str()], |r| r.get(0))?;
    let Some(terminal_seq) = terminal_seq else {
        return Ok(false);
    };
    let restarted: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS( \
                 SELECT 1 FROM events \
                 WHERE actor = ?1 \
                   AND type = 'agent_state_changed' \
                   AND json_extract(payload, '$.to') = 'running' \
                   AND seq > ?2 \
             )",
        )?
        .query_row(params![agent.as_str(), terminal_seq], |r| r.get(0))?;
    Ok(restarted)
}

/// Returns the latest started terminal managed run for `agent` when `agent` is still
/// `running` (not paused for a future reset), has no active run, live coordinator lease,
/// live judge registration, or delegated child still at work, and its latest started
/// terminal managed run is non-orphan (`succeeded`, `failed`, `preempted`, or `cancelled`).
/// When `check_resumed` is `true`, also returns `None` if `agent` was interactively resumed
/// after that run ended.
fn latest_finished_managed_run(
    cx: &Ctx<'_>,
    agent: &AgentId,
    check_resumed: bool,
) -> Result<Option<FinishedManagedRun>> {
    if agent.as_str().starts_with("dispatch:") {
        return Ok(None);
    }
    let now = cx.now_ms();
    let sql = format!(
        "SELECT a.last_seen FROM agents a \
         WHERE a.id = :id AND a.state = 'running' \
           AND (a.paused_until IS NULL OR a.paused_until <= :now) \
           AND NOT EXISTS (SELECT 1 FROM boards b \
                           WHERE b.coordinator = a.id AND b.coordinator_expires_at > :now) \
           AND NOT EXISTS (SELECT 1 FROM judges j WHERE j.agent = a.id AND {}) \
           AND NOT EXISTS (SELECT 1 FROM runs r \
                           WHERE r.agent_id = a.id \
                             AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external'))",
        crate::ops::judges::LIVE,
    );
    let Some(last_seen): Option<i64> = cx
        .db
        .prepare_cached(&sql)?
        .query_row(
            rusqlite::named_params! { ":id": agent.as_str(), ":now": now },
            |r| r.get(0),
        )
        .optional()?
    else {
        return Ok(None);
    };
    let latest: Option<FinishedManagedRun> = cx
        .db
        .prepare_cached(
            "SELECT id, state, runner, device, COALESCE(ended_at, updated_at) FROM runs \
             WHERE agent_id = ?1 AND origin = 'managed' \
               AND state IN ('succeeded', 'failed', 'preempted', 'cancelled', 'orphaned') \
               AND (state != 'cancelled' OR started_at IS NOT NULL) \
             ORDER BY COALESCE(ended_at, updated_at) DESC, id DESC LIMIT 1",
        )?
        .query_row([agent.as_str()], |r| {
            Ok(FinishedManagedRun {
                run_id: parse_id(&r.get::<_, String>(0)?)?,
                run_state: parse_enum(&r.get::<_, String>(1)?)?,
                runner: r.get(2)?,
                device: r.get(3)?,
                ended_at: r.get(4)?,
            })
        })
        .optional()?;
    let Some(finished) = latest else {
        return Ok(None);
    };
    // Leave orphaned latest runs to `end_unseen` rather than matching an older clean run.
    if finished.run_state == RunState::Orphaned {
        return Ok(None);
    }
    if crate::ops::tasks::delegate_at_work(cx, agent)? {
        return Ok(None);
    }
    if check_resumed
        && resumed_after_terminal_run(cx, agent, &finished.run_id, last_seen, finished.ended_at)?
    {
        return Ok(None);
    }
    Ok(Some(finished))
}

/// Returns `true` when `agent` is still marked `running` (not paused for a future reset),
/// its latest started terminal managed run ended non-orphaned without a subsequent
/// interactive resume, and it has no active run, live coordinator lease, live judge
/// registration, or delegated child still at work.
pub(crate) fn is_finished_managed_agent(cx: &Ctx<'_>, agent: &AgentId) -> Result<bool> {
    Ok(latest_finished_managed_run(cx, agent, true)?.is_some())
}

/// Returns `(run_id, run_state, ended_at_ms)` when `owner` is a non-resumable managed worker
/// whose latest started terminal managed run targeted `task_id` (`kind = 'worker'`) and ended
/// in a terminal state (`succeeded`, `failed`, `preempted`, `cancelled`, or `orphaned`), with
/// no active run on `owner` or `task_id`, no live coordinator lease or judge registration, and
/// no subsequent interactive resume.
///
/// Used by `HousekeepingAction::ReleaseAwayOwner` to promptly reopen (or park `blocked` on an
/// open ask) `doing` tasks abandoned by one-shot managed runners (e.g. `acp` preempted during
/// a daemon restart or crashed/orphaned) instead of waiting 65 minutes for `idle_doing`.
pub(crate) fn terminal_non_resumable_worker_run(
    cx: &Ctx<'_>,
    owner: &AgentId,
    task_id: &TaskId,
    owner_state: &str,
    owner_last_seen: i64,
) -> Result<Option<(RunId, RunState, i64)>> {
    if owner.as_str().starts_with("dispatch:") {
        return Ok(None);
    }
    let now = cx.now_ms();
    let busy_sql = format!(
        "SELECT EXISTS( \
             SELECT 1 FROM boards b \
             WHERE b.coordinator = :owner AND b.coordinator_expires_at > :now \
         ) OR EXISTS( \
             SELECT 1 FROM judges j WHERE j.agent = :owner AND {} \
         ) OR EXISTS( \
             SELECT 1 FROM runs r \
             WHERE r.agent_id = :owner \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
         ) OR EXISTS( \
             SELECT 1 FROM runs r \
             WHERE r.task_id = :task_id AND r.kind = 'worker' \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
         )",
        crate::ops::judges::LIVE,
    );
    let busy: bool = cx.db.prepare_cached(&busy_sql)?.query_row(
        rusqlite::named_params! {
            ":owner": owner.as_str(),
            ":task_id": task_id.as_str(),
            ":now": now,
        },
        |r| r.get(0),
    )?;
    if busy {
        return Ok(None);
    }

    struct LatestManagedRun {
        run_id: RunId,
        kind: RunKind,
        task_id: Option<TaskId>,
        run_state: RunState,
        runner: String,
        device: String,
        ended_at: i64,
    }
    let latest: Option<LatestManagedRun> = cx
        .db
        .prepare_cached(
            "SELECT id, kind, task_id, state, runner, device, COALESCE(ended_at, updated_at) \
             FROM runs \
             WHERE agent_id = ?1 AND origin = 'managed' \
               AND state IN ('succeeded', 'failed', 'preempted', 'cancelled', 'orphaned') \
               AND (state != 'cancelled' OR started_at IS NOT NULL) \
             ORDER BY COALESCE(ended_at, updated_at) DESC, id DESC LIMIT 1",
        )?
        .query_row([owner.as_str()], |r| {
            let task_id = r
                .get::<_, Option<String>>(2)?
                .map(|s| parse_id(&s))
                .transpose()?;
            Ok(LatestManagedRun {
                run_id: parse_id(&r.get::<_, String>(0)?)?,
                kind: parse_enum(&r.get::<_, String>(1)?)?,
                task_id,
                run_state: parse_enum(&r.get::<_, String>(3)?)?,
                runner: r.get(4)?,
                device: r.get(5)?,
                ended_at: r.get(6)?,
            })
        })
        .optional()?;
    let Some(finished) = latest else {
        return Ok(None);
    };
    if finished.kind != RunKind::Worker || finished.task_id.as_ref() != Some(task_id) {
        return Ok(None);
    }
    let capabilities = device_capabilities(cx, &finished.device)?;
    if board_proto::is_resumable_runner(&finished.runner, &capabilities) {
        return Ok(None);
    }
    // Non-orphaned terminal runs settle non-resumable agents to `ended` inside the run PATCH;
    // if `owner_state` is `running`, the agent was revived or is still live. Orphaned runs
    // deliberately leave `agents.state = 'running'` for `end_unseen`, so allow `running` there
    // while still checking `resumed_after_terminal_run` below.
    if finished.run_state != RunState::Orphaned && owner_state == "running" {
        return Ok(None);
    }
    // Only check `resumed_after_terminal_run` when the agent is `running` or `idle`: a real
    // revive from `ended` via `touch_agent` flips `state` back to `running`, whereas a late
    // exit hook (`set_state(ended)`) or an expired quota pause (`set_state(paused)` whose
    // `paused_until <= now`) advances `last_seen` without reviving the worker and must not
    // suppress fast-release.
    if matches!(owner_state, "running" | "idle")
        && resumed_after_terminal_run(
            cx,
            owner,
            &finished.run_id,
            owner_last_seen,
            finished.ended_at,
        )?
    {
        return Ok(None);
    }
    Ok(Some((
        finished.run_id,
        finished.run_state,
        finished.ended_at,
    )))
}

/// Transitions a managed run's registered `agent_id` out of `running` (`ended` for
/// non-resumable runners or `t3` with `runner:t3:oneshot`, `idle` for resumable runners such
/// as `t3` or runners advertising `runner:<name>:resumable`) once its run reaches a started
/// non-orphan terminal state (`succeeded`, `failed`, `preempted`, `cancelled`), provided no
/// active run, live coordinator lease, live judge registration, or delegated child still uses
/// that agent. Managed sessions suppress `Stop` hooks to save tokens, so the server settles
/// the agent authoritatively on clean exit while leaving `orphaned` runs to `end_unseen`.
fn settle_finished_managed_agent(
    cx: &mut Ctx<'_>,
    agent: &AgentId,
    run_id: &RunId,
    run_state: RunState,
    runner: &str,
    device: &str,
) -> Result<bool> {
    if latest_finished_managed_run(cx, agent, false)?.is_none() {
        return Ok(false);
    }
    let capabilities = device_capabilities(cx, device)?;
    mark_managed_agent_terminal(
        cx,
        agent,
        run_id,
        run_state,
        ManagedTerminalState::for_runner(runner, &capabilities),
    )
}

fn mark_managed_agent_terminal(
    cx: &mut Ctx<'_>,
    agent: &AgentId,
    run_id: &RunId,
    run_state: RunState,
    target_state: ManagedTerminalState,
) -> Result<bool> {
    let changed = cx.db.execute(
        "UPDATE agents SET state = ?2, paused_until = NULL WHERE id = ?1 AND state = 'running'",
        params![agent.as_str(), target_state.as_str()],
    )?;
    if changed == 0 {
        return Ok(false);
    }
    crate::ops::agents::release_leases(cx, agent)?;
    cx.emit(
        None,
        agent.as_str(),
        EventType::AgentStateChanged,
        None,
        serde_json::json!({
            "from": AgentState::Running,
            "to": target_state.agent_state(),
            "paused_until": null,
            "cause": "managed_run_terminal",
            "run_id": run_id,
            "run_state": run_state,
        }),
    )?;
    Ok(true)
}

/// Reconciles any `agents` row still marked `running` whose latest started terminal managed
/// run ended non-orphaned (with no active run, live coordinator lease, live judge
/// registration, delegated child still at work, or interactive resume after the run ended),
/// marking non-resumable runner agents (e.g. `acp`, `pi`, `opencode`, `herder`) `ended` and
/// resumable runner agents (e.g. `t3`) `idle`, and releasing leases.
pub(crate) fn sweep_finished_managed_agents(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let sql = format!(
        "SELECT a.id FROM agents a \
         WHERE a.state = 'running' \
           AND (a.paused_until IS NULL OR a.paused_until <= :now) \
           AND a.id NOT LIKE 'dispatch:%' \
           AND EXISTS (SELECT 1 FROM runs r \
                       WHERE r.agent_id = a.id AND r.origin = 'managed' \
                         AND r.state IN ('succeeded', 'failed', 'preempted', 'cancelled') \
                         AND (r.state != 'cancelled' OR r.started_at IS NOT NULL)) \
           AND NOT EXISTS (SELECT 1 FROM boards b \
                           WHERE b.coordinator = a.id AND b.coordinator_expires_at > :now) \
           AND NOT EXISTS (SELECT 1 FROM judges j WHERE j.agent = a.id AND {}) \
           AND NOT EXISTS (SELECT 1 FROM runs r \
                           WHERE r.agent_id = a.id \
                             AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external')) \
         ORDER BY a.id",
        crate::ops::judges::LIVE,
    );
    let candidates: Vec<AgentId> = cx
        .db
        .prepare_cached(&sql)?
        .query_map(rusqlite::named_params! { ":now": now }, |r| {
            parse_id(&r.get::<_, String>(0)?)
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut settled = 0;
    for agent in candidates {
        if let Some(finished) = latest_finished_managed_run(cx, &agent, true)? {
            let capabilities = device_capabilities(cx, &finished.device)?;
            if mark_managed_agent_terminal(
                cx,
                &agent,
                &finished.run_id,
                finished.run_state,
                ManagedTerminalState::for_runner(&finished.runner, &capabilities),
            )? {
                settled += 1;
            }
        }
    }
    Ok(settled)
}

// ---------------------------------------------------------------------------------------
// Sticky wakes

const STICKY_WAKE_COLUMNS: &str = "id, run_id, agent_id, device, kind, payload_json, \
     created_at, delivered_at, expires_at";

fn sticky_wake_row(r: &Row<'_>) -> rusqlite::Result<StickyWake> {
    Ok(StickyWake {
        id: r.get(0)?,
        run_id: r
            .get::<_, Option<String>>(1)?
            .map(|s| parse_id(&s))
            .transpose()?,
        agent_id: r
            .get::<_, Option<String>>(2)?
            .map(|s| parse_id(&s))
            .transpose()?,
        device: parse_id(&r.get::<_, String>(3)?)?,
        kind: r.get(4)?,
        payload: parse_json(&r.get::<_, String>(5)?)?,
        created_at: ts(r.get(6)?),
        delivered_at: r.get::<_, Option<i64>>(7)?.map(ts),
        expires_at: r.get::<_, Option<i64>>(8)?.map(ts),
    })
}

fn expire_run_wakes(cx: &Ctx<'_>, run_id: &RunId, now: i64) -> Result<Vec<i64>> {
    let ids: Vec<i64> = cx
        .db
        .prepare_cached(
            "SELECT id FROM sticky_wakes \
             WHERE run_id = ?1 AND delivered_at IS NULL \
               AND (expires_at IS NULL OR expires_at > ?2) \
             ORDER BY id",
        )?
        .query_map(params![run_id.as_str(), now], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    if !ids.is_empty() {
        cx.db.execute(
            "UPDATE sticky_wakes SET expires_at = ?2 \
             WHERE run_id = ?1 AND delivered_at IS NULL \
               AND (expires_at IS NULL OR expires_at > ?2)",
            params![run_id.as_str(), now],
        )?;
    }
    Ok(ids)
}

/// Routes a follow-up wake into `sticky_wakes` when `agent` currently has a live managed
/// run (`starting | running | waiting_external` with unexpired lease).
pub(crate) fn enqueue_sticky_wake_for_agent(
    cx: &Ctx<'_>,
    agent: &AgentId,
    kind: &str,
    payload: serde_json::Value,
) -> Result<Option<i64>> {
    let now = cx.now_ms();
    let target: Option<(String, String)> = cx
        .db
        .prepare_cached(
            "SELECT id, device FROM runs \
             WHERE agent_id = ?1 AND origin = 'managed' \
               AND state IN ('starting', 'running', 'waiting_external') \
               AND (lease_expires_at IS NULL OR lease_expires_at > ?2) \
             ORDER BY updated_at DESC, id DESC LIMIT 1",
        )?
        .query_row(params![agent.as_str(), now], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((run_id, device)) = target else {
        return Ok(None);
    };
    cx.db.execute(
        "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            run_id,
            agent.as_str(),
            device,
            kind,
            payload.to_string(),
            now
        ],
    )?;
    Ok(Some(cx.db.last_insert_rowid()))
}

/// Lists undelivered, unexpired sticky wakes for `device` whose target run (if any) is still
/// non-terminal, oldest first (`GET /v1/devices/{name}/wakes`).
pub(crate) fn list_device_wakes(cx: &Ctx<'_>, device: &DeviceName) -> Result<Vec<StickyWake>> {
    if !cx.exists(
        "SELECT 1 FROM devices WHERE name = ?1 AND revoked_at IS NULL",
        [device.as_str()],
    )? {
        return Err(not_found(
            format!("no active device named {device}"),
            "GET /v1/devices lists the active devices",
        ));
    }
    let now = cx.now_ms();
    Ok(cx
        .db
        .prepare_cached(
            "SELECT sw.id, sw.run_id, sw.agent_id, sw.device, sw.kind, sw.payload_json, \
                    sw.created_at, sw.delivered_at, sw.expires_at \
             FROM sticky_wakes sw \
             LEFT JOIN runs r ON r.id = sw.run_id \
             WHERE sw.device = ?1 AND sw.delivered_at IS NULL \
               AND (sw.expires_at IS NULL OR sw.expires_at > ?2) \
               AND (r.id IS NULL OR r.state NOT IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled')) \
             ORDER BY sw.created_at, sw.id",
        )?
        .query_map(params![device.as_str(), now], sticky_wake_row)?
        .collect::<rusqlite::Result<_>>()?)
}

/// Marks sticky wake `id` delivered (`POST /v1/wakes/{id}/ack`). Authorized for the wake's
/// owning device daemon (no `X-Board-Agent` or `dispatch:<device>`) or a user token;
/// idempotent once delivered.
pub(crate) fn ack_wake(
    cx: &mut Ctx<'_>,
    id: i64,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
) -> Result<StickyWake> {
    let wake = cx
        .db
        .prepare_cached(&format!(
            "SELECT {STICKY_WAKE_COLUMNS} FROM sticky_wakes WHERE id = ?1"
        ))?
        .query_row([id], sticky_wake_row)
        .optional()?
        .ok_or_else(|| {
            not_found(
                format!("sticky wake {id} does not exist"),
                "GET /v1/devices/{name}/wakes lists pending wakes for your device",
            )
        })?;
    if !by_user {
        if caller_device != Some(&wake.device) {
            return Err(forbidden(
                format!("sticky wake {id} belongs to device {}", wake.device),
                format!(
                    "only device {} or the user may acknowledge sticky wake {id}",
                    wake.device
                ),
            ));
        }
        if let Some(agent) = caller_agent
            && agent.dispatch_device().as_ref() != Some(&wake.device)
        {
            return Err(forbidden(
                format!(
                    "agent {agent} cannot acknowledge sticky wake {id} on device {}",
                    wake.device
                ),
                format!(
                    "only the user or device {}'s daemon (dispatch:{}) may acknowledge sticky wakes",
                    wake.device, wake.device
                ),
            ));
        }
    }
    if wake.delivered_at.is_none() {
        cx.db.execute(
            "UPDATE sticky_wakes SET delivered_at = ?2 WHERE id = ?1 AND delivered_at IS NULL",
            params![id, cx.now_ms()],
        )?;
    }
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {STICKY_WAKE_COLUMNS} FROM sticky_wakes WHERE id = ?1"
        ))?
        .query_row([id], sticky_wake_row)?)
}

// ---------------------------------------------------------------------------------------
// Dispatcher-agnostic standing `review: pass` verification

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReviewVerdict {
    Pass,
    Fail,
    Void,
}

/// Parses a `review:` decision note verdict, matching `crates/board/src/daemon/judges.rs`.
pub(crate) fn review_verdict(text: &str) -> Option<ReviewVerdict> {
    let mut rest = text.trim_start();
    for kind in ["decision:", "finding:", "note:"] {
        if let Some(after) = rest.strip_prefix(kind) {
            rest = after.trim_start();
            break;
        }
    }
    let after = rest.strip_prefix("review:")?.trim_start().to_lowercase();
    if after.starts_with("pass") {
        Some(ReviewVerdict::Pass)
    } else if after.starts_with("fail") {
        Some(ReviewVerdict::Fail)
    } else if after.starts_with("void") {
        Some(ReviewVerdict::Void)
    } else {
        None
    }
}

fn clean_sha_token(raw: &str) -> &str {
    raw.trim()
        .trim_matches(|c: char| matches!(c, '`' | '\'' | '"' | ',' | '.' | ';' | ')' | '('))
}

fn normalize_head_sha_token(raw: &str) -> Option<String> {
    let token = clean_sha_token(raw.split_whitespace().next()?);
    if token.is_empty()
        || token.len() > 64
        || token.eq_ignore_ascii_case("none")
        || token.eq_ignore_ascii_case("n/a")
        || !token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    {
        return None;
    }
    Some(token.to_ascii_lowercase())
}

fn is_hex_sha_str(s: &str) -> bool {
    (7..=40).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn same_head_sha(a: &str, b: &str) -> bool {
    if a.eq_ignore_ascii_case(b) {
        return true;
    }
    if !is_hex_sha_str(a) || !is_hex_sha_str(b) {
        return false;
    }
    let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    long.get(..short.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(short))
}

fn record_distinct_head_sha(distinct: &mut Vec<String>, raw: &str) {
    let Some(candidate) = normalize_head_sha_token(raw) else {
        return;
    };
    if let Some(existing) = distinct.iter_mut().find(|e| same_head_sha(e, &candidate)) {
        if candidate.len() > existing.len() {
            *existing = candidate;
        }
    } else {
        distinct.push(candidate);
    }
}

/// Extracts `head:` / `head_oid:` / `headRefOid:` / `prior_head:` SHA tokens from a
/// `review:` decision note, matching `crates/board/src/daemon/judges.rs::tagged_head`.
fn extract_review_note_head_shas(text: &str, distinct: &mut Vec<String>) {
    for line in text.lines() {
        let trimmed = line.trim().trim_start_matches(['-', '*']).trim_start();
        let Some((tag, val)) = trimmed.split_once(':') else {
            continue;
        };
        let tag = tag.trim();
        if tag.eq_ignore_ascii_case("head")
            || tag.eq_ignore_ascii_case("head_oid")
            || tag.eq_ignore_ascii_case("headrefoid")
            || tag.eq_ignore_ascii_case("prior_head")
        {
            record_distinct_head_sha(distinct, val);
        }
    }
}

fn extract_outcome_head_shas(
    obj: &serde_json::Map<String, serde_json::Value>,
    include_prev: bool,
    distinct: &mut Vec<String>,
) {
    for key in ["head_oid", "pr_head_sha"] {
        if let Some(s) = obj.get(key).and_then(serde_json::Value::as_str) {
            record_distinct_head_sha(distinct, s);
        }
    }
    if include_prev {
        for key in ["prev_pr_head_sha", "old_head"] {
            if let Some(s) = obj.get(key).and_then(serde_json::Value::as_str) {
                record_distinct_head_sha(distinct, s);
            }
        }
    }
}

/// Legacy dispatcher note prefix written when starting a review judge thread.
const LEGACY_JUDGE_NOTE_PREFIX: &str = "note: the dispatcher started a review judge for this task:";

/// Dispatcher Trail Rule note prefix written once a task's PR merged (or had `pr: none`)
/// and its standing `review: pass` note listed `after merge:` checks waiting for an
/// after-merge review judge.
pub(crate) const AFTER_MERGE_READY_NOTE_PREFIX: &str =
    "note: merged; waiting for after-merge checks";

/// Trail Rule `finding` note prefix written by `DeterministicRunner` when an automatic
/// `deploy/upgrade.sh` after-merge deploy fails and hands back to the LLM `AfterMerge` judge.
pub(crate) const DET_AFTER_MERGE_FALLBACK_PREFIX: &str =
    "finding: deterministic after-merge deploy failed";

/// Extracts non-empty `after merge:` / `after-merge:` check values from a `review: pass` note,
/// matching `crates/board/src/daemon/judges.rs::after_merge_checks`.
pub(crate) fn extract_after_merge_checks(text: &str) -> Vec<&str> {
    text.lines()
        .filter_map(|line| {
            let trimmed = line.trim().trim_start_matches(['-', '*']).trim_start();
            let (tag, val) = trimmed.split_once(':')?;
            let tag = tag.trim();
            if !tag.eq_ignore_ascii_case("after merge") && !tag.eq_ignore_ascii_case("after-merge")
            {
                return None;
            }
            let val = val.trim();
            let norm = val.trim_end_matches(['.', ',', ';']);
            if norm.is_empty()
                || norm.eq_ignore_ascii_case("none")
                || norm.eq_ignore_ascii_case("n/a")
            {
                None
            } else {
                Some(val)
            }
        })
        .collect()
}

/// Whether `text` (a `review: pass` decision note) lists at least one non-empty
/// `after merge: <check>` (or `after-merge: <check>`) line, matching
/// `crates/board/src/daemon/judges.rs::after_merge_checks`.
pub(crate) fn has_after_merge_checks(text: &str) -> bool {
    !extract_after_merge_checks(text).is_empty()
}

/// Returns `true` when one `after merge:` line describes ONLY a standard mechanical
/// `deploy/upgrade.sh --yes` deploy with no custom flags or extra verification steps attached.
///
/// Uses a strict token allowlist (shared by `board-server` and `board`'s `DeterministicRunner`)
/// so unknown flags (e.g. `--dry-run`, `--rollback`) or appended verification clauses (e.g.
/// `deploy/upgrade.sh --yes and verify alerts`) always fall back to the LLM `AfterMerge` judge.
pub fn is_standard_upgrade_deploy_check(check: &str) -> bool {
    let mut s = check.trim();
    // Reject shell chaining, redirection, command substitution, or multiline input upfront.
    if s.is_empty()
        || s.bytes()
            .any(|b| matches!(b, b'&' | b'|' | b';' | b'$' | b'>' | b'<' | b'\n' | b'\r'))
    {
        return false;
    }
    // Strip optional leading markdown list bullet.
    if let Some(rest) = s.strip_prefix("- ").or_else(|| s.strip_prefix("* ")) {
        s = rest.trim();
    }
    // Strip optional small allowlist of leading prose verbs (case-insensitive).
    let lower = s.to_ascii_lowercase();
    for prefix in [
        "run ",
        "execute ",
        "deploy via ",
        "deploy with ",
        "deploy using ",
        "deploy: ",
        "deploy ",
    ] {
        if lower.starts_with(prefix) {
            s = s[prefix.len()..].trim();
            break;
        }
    }
    // Strip optional allowlist of trailing location/timing suffixes (and trailing period).
    s = s.trim_end_matches('.').trim();
    loop {
        let lower_tail = s.to_ascii_lowercase();
        let mut stripped = false;
        for suffix in [
            " on main",
            " on the server",
            " on vps",
            " on server and devices",
            " on server and home devices",
            " (server + devices)",
            " (server and devices)",
            " after merge",
            " after ci",
            " (after ci)",
            " (after merge)",
        ] {
            if lower_tail.ends_with(suffix) {
                s = s[..s.len() - suffix.len()].trim_end_matches('.').trim();
                stripped = true;
                break;
            }
        }
        if !stripped {
            break;
        }
    }
    // Unwrap a single matching pair of outer backticks or quotes around the command itself.
    for quote in ['`', '"', '\''] {
        if let Some(inner) = s.strip_prefix(quote).and_then(|r| r.strip_suffix(quote)) {
            s = inner.trim();
            break;
        }
    }
    // Any remaining backticks/quotes indicate extra prose or embedded commands.
    if s.contains(['`', '"', '\'']) {
        return false;
    }

    let mut tokens = s.split_ascii_whitespace();
    let Some(cmd) = tokens.next() else {
        return false;
    };
    if !matches!(cmd, "deploy/upgrade.sh" | "./deploy/upgrade.sh") {
        return false;
    }

    let mut seen_yes = false;
    let mut seen_ref = false;
    for tok in tokens {
        match tok {
            "--yes" | "-y" if !seen_yes => {
                seen_yes = true;
            }
            "<sha>" | "<commit>" | "<merge_commit>" | "<merge-commit>" | "main" if !seen_ref => {
                seen_ref = true;
            }
            other
                if !seen_ref
                    && (7..=40).contains(&other.len())
                    && other.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                seen_ref = true;
            }
            _ => return false,
        }
    }
    true
}

/// Returns `true` when `text` has at least one `after merge:` check and EVERY listed check
/// is a standard mechanical `deploy/upgrade.sh` deploy eligible for `DeterministicRunner`.
pub(crate) fn is_standard_upgrade_deploy_pass(text: &str) -> bool {
    let checks = extract_after_merge_checks(text);
    !checks.is_empty() && checks.iter().all(|c| is_standard_upgrade_deploy_check(c))
}

/// Whether a dispatcher (`dispatch:*`) has written [`DET_AFTER_MERGE_FALLBACK_PREFIX`] on
/// `task_id` after `pass_note_id`, signaling that deterministic after-merge deploy failed
/// and the task must fall back to the LLM `AfterMerge` review judge.
pub(crate) fn has_det_after_merge_fallback_note(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    pass_note_id: i64,
) -> Result<bool> {
    let exists: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM notes n \
                 WHERE n.task = ?1 AND n.id > ?2 \
                   AND substr(n.agent, 1, 9) = 'dispatch:' \
                   AND substr(n.text, 1, length(?3)) = ?3 \
             )",
        )?
        .query_row(
            params![
                task_id.as_str(),
                pass_note_id,
                DET_AFTER_MERGE_FALLBACK_PREFIX
            ],
            |r| r.get(0),
        )?;
    Ok(exists)
}

/// Returns the timestamp (epoch ms) of the dispatcher's [`AFTER_MERGE_READY_NOTE_PREFIX`]
/// note written on `task_id` after `pass_note_id`, or `None` if no such note exists yet.
pub(crate) fn after_merge_ready_at(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    pass_note_id: i64,
) -> Result<Option<i64>> {
    let at: Option<i64> = cx
        .db
        .prepare_cached(
            "SELECT MAX(n.at) FROM notes n \
             WHERE n.task = ?1 AND n.id > ?2 \
               AND substr(n.agent, 1, 9) = 'dispatch:' \
               AND substr(n.text, 1, length(?3)) = ?3",
        )?
        .query_row(
            params![
                task_id.as_str(),
                pass_note_id,
                AFTER_MERGE_READY_NOTE_PREFIX
            ],
            |r| r.get(0),
        )?;
    Ok(at)
}

/// Whether `agent` was registered as a managed review runner or legacy review judge for
/// `task_id` on `board` (on any device).
pub(crate) fn is_registered_reviewer(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    task_id: &TaskId,
    agent: &AgentId,
) -> Result<bool> {
    // 1. Registered managed `review` Run for this task (any device) that was actually
    //    leased/started (excluding `queued` and `queued -> cancelled` runs).
    let by_run: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM runs r \
                 WHERE r.task_id = ?1 AND r.kind = 'review' AND r.origin = 'managed' \
                   AND r.agent_id = ?2 \
                   AND r.state != 'queued' \
                   AND (r.state != 'cancelled' OR r.started_at IS NOT NULL) \
             )",
        )?
        .query_row(params![task_id.as_str(), agent.as_str()], |r| r.get(0))?;
    if by_run {
        return Ok(true);
    }

    // 2. Legacy registered review judge (live row in `judges`, or durable `board_updated`
    //    judge-registration event via `events_board_judge` partial index, or exact-match
    //    legacy dispatcher start note — never SQLite LIKE against untrusted agent ids).
    let suffix = format!("(agent {agent})");
    let by_legacy_judge: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM judges j \
                 WHERE j.board = ?1 AND j.agent = ?2 AND j.kind = 'review' \
                   AND EXISTS (SELECT 1 FROM json_each(j.tasks) jt WHERE jt.value = ?3) \
             ) OR EXISTS ( \
                 SELECT 1 FROM events e \
                 WHERE e.board = ?1 AND e.type = 'board_updated' \
                   AND json_extract(e.payload, '$.judge') = ?2 \
                   AND json_extract(e.payload, '$.kind') = 'review' \
                   AND EXISTS ( \
                       SELECT 1 FROM json_each(json_extract(e.payload, '$.tasks')) jt \
                       WHERE jt.value = ?3 \
                   ) \
             ) OR EXISTS ( \
                 SELECT 1 FROM notes n \
                 WHERE n.task = ?3 AND substr(n.agent, 1, 9) = 'dispatch:' \
                   AND substr(n.text, 1, length(?4)) = ?4 \
                   AND length(n.text) >= length(?4) + length(?5) \
                   AND substr(n.text, -length(?5)) = ?5 \
             )",
        )?
        .query_row(
            params![
                board.as_str(),
                agent.as_str(),
                task_id.as_str(),
                LEGACY_JUDGE_NOTE_PREFIX,
                suffix,
            ],
            |r| r.get(0),
        )?;
    Ok(by_legacy_judge)
}

/// Checks whether `task_id` currently has a standing `review: pass` decision note.
///
/// Returns `Ok(Some(note))` if and only if:
/// 1. The task is currently in `review`.
/// 2. Its newest `decision` note carrying an authoritative `review:` verdict was written
///    **after** the task's latest move to `review` (non-dispatcher `review: void` notes are
///    ignored because only `dispatch:<device>` may void a review pass).
/// 3. That verdict is `review: pass` (a `review: fail` or a dispatcher `review: void`—even
///    from a run that exited `succeeded`—never counts as a standing pass).
/// 4. The note's author is not the task's owner and matches either a registered `review`
///    [`Run`] for `task_id` (on any device) or a legacy registered review judge.
pub(crate) fn standing_review_pass(cx: &Ctx<'_>, task_id: &TaskId) -> Result<Option<Note>> {
    let task = get_task(cx, task_id)?;
    standing_review_pass_for_task(cx, &task)
}

/// Like [`standing_review_pass`], using an already-loaded [`Task`] instead of re-fetching it
/// from SQLite.
pub(crate) fn standing_review_pass_for_task(
    cx: &Ctx<'_>,
    task: &board_proto::Task,
) -> Result<Option<Note>> {
    if task.status != TaskStatus::Review {
        return Ok(None);
    }
    let task_id = &task.id;
    let latest_review: Option<(i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT seq, at FROM events \
             WHERE task = ?1 AND type = 'task_updated' \
               AND ( \
                   ( \
                       json_extract(payload, '$.to') = 'review' \
                       AND NOT ( \
                           json_extract(payload, '$.from') = 'blocked' \
                           AND substr(actor, 1, 9) = 'dispatch:' \
                       ) \
                   ) \
                   OR json_extract(payload, '$.to') IN ('doing', 'open') \
               ) \
             ORDER BY seq DESC LIMIT 1",
        )?
        .query_row([task_id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;

    let decision_notes: Vec<(Note, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT n.id, n.agent, n.kind, n.text, n.at, \
                    (SELECT e.seq FROM events e \
                     WHERE e.task = n.task AND e.type = 'note_added' \
                       AND json_extract(e.payload, '$.note') = n.id \
                     ORDER BY e.seq DESC LIMIT 1) AS note_seq \
             FROM notes n \
             WHERE n.task = ?1 AND n.kind = 'decision' \
             ORDER BY n.id DESC",
        )?
        .query_map([task_id.as_str()], |r| {
            Ok((
                Note {
                    id: r.get(0)?,
                    task: task_id.clone(),
                    agent: parse_id(&r.get::<_, String>(1)?)?,
                    kind: parse_enum(&r.get::<_, String>(2)?)?,
                    text: r.get(3)?,
                    at: ts(r.get(4)?),
                },
                r.get(5)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let Some((note, note_seq, verdict)) = decision_notes.into_iter().find_map(|(note, seq)| {
        let verdict = review_verdict(&note.text)?;
        if verdict == ReviewVerdict::Void && note.agent.source() != AgentSource::Dispatch {
            return None;
        }
        Some((note, seq, verdict))
    }) else {
        return Ok(None);
    };

    if let Some((review_seq, review_at)) = latest_review {
        let after_review = match note_seq {
            Some(seq) => seq > review_seq,
            None => note.at.timestamp_millis() > review_at,
        };
        if !after_review {
            return Ok(None);
        }
    }

    if verdict != ReviewVerdict::Pass {
        return Ok(None);
    }
    if task.owner.as_ref() == Some(&note.agent) {
        return Ok(None);
    }
    if !is_registered_reviewer(cx, &task.board, task_id, &note.agent)? {
        return Ok(None);
    }
    Ok(Some(note))
}

// ---------------------------------------------------------------------------------------
// Interactive session unification

fn interactive_runner(agent: &Agent) -> String {
    if agent.id.source() == AgentSource::T3
        || agent.native_ids.contains_key("t3_link")
        || agent.native_ids.contains_key("t3_thread")
    {
        "t3".to_owned()
    } else if agent.id.source() == AgentSource::Orca
        || agent.native_ids.contains_key("orca_session_id")
    {
        "orca".to_owned()
    } else {
        enum_str(&agent.runtime)
    }
}

fn interactive_attach_hint(agent: &Agent) -> Option<String> {
    if let Some(link) = agent
        .native_ids
        .get("session_link")
        .or_else(|| agent.native_ids.get("thread_link"))
        .or_else(|| agent.native_ids.get("t3_link"))
    {
        return Some(link.clone());
    }
    let cwd = agent.cwd.as_deref().filter(|c| !c.is_empty())?;
    let ssh = if cwd.starts_with('/') {
        format!("ssh://{}{cwd}", agent.device)
    } else {
        format!("ssh://{}/{cwd}", agent.device)
    };
    if ssh.chars().count() <= ATTACH_HINT_CHARS_MAX {
        Some(ssh)
    } else if cwd.chars().count() <= ATTACH_HINT_CHARS_MAX {
        Some(cwd.to_owned())
    } else {
        None
    }
}

fn doing_task_for_agent(cx: &Ctx<'_>, agent: &AgentId) -> Result<Option<(TaskId, BoardSlug)>> {
    cx.db
        .prepare_cached(
            "SELECT id, board FROM tasks \
             WHERE owner = ?1 AND status = 'doing' \
             ORDER BY doing_since DESC, id DESC LIMIT 1",
        )?
        .query_row([agent.as_str()], |r| {
            Ok((
                parse_id::<TaskId>(&r.get::<_, String>(0)?)?,
                parse_id::<BoardSlug>(&r.get::<_, String>(1)?)?,
            ))
        })
        .optional()
        .map_err(Into::into)
}

fn primary_board_for_agent(
    cx: &Ctx<'_>,
    agent: &Agent,
    doing_board: Option<&BoardSlug>,
) -> Result<Option<BoardSlug>> {
    if let Some(board) = doing_board {
        return Ok(Some(board.clone()));
    }
    if let Some(repo) = agent.repo.as_deref() {
        let boards = crate::ops::agents::boards_for_repo(cx, repo)?;
        if boards.len() == 1 {
            return Ok(Some(boards.into_iter().next().expect("checked len == 1")));
        }
    }
    let joined: Vec<BoardSlug> = cx
        .db
        .prepare_cached(
            "SELECT b.slug FROM board_members m \
             JOIN boards b ON b.slug = m.board \
             WHERE m.agent = ?1 AND b.status = 'active' \
             ORDER BY b.slug",
        )?
        .query_map([agent.id.as_str()], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<_>>()?;
    if joined.len() == 1 {
        Ok(Some(joined.into_iter().next().expect("checked len == 1")))
    } else {
        Ok(None)
    }
}

fn active_managed_run_for_agent(cx: &Ctx<'_>, agent: &AgentId) -> Result<Option<RunId>> {
    cx.db
        .prepare_cached(
            "SELECT id FROM runs \
             WHERE agent_id = ?1 AND origin = 'managed' \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY updated_at DESC, id DESC LIMIT 1",
        )?
        .query_row([agent.as_str()], |r| parse_id(&r.get::<_, String>(0)?))
        .optional()
        .map_err(Into::into)
}

fn active_interactive_run_for_agent(cx: &Ctx<'_>, agent: &AgentId) -> Result<Option<RunId>> {
    cx.db
        .prepare_cached(
            "SELECT id FROM runs \
             WHERE agent_id = ?1 AND origin = 'interactive' \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY updated_at DESC, id DESC LIMIT 1",
        )?
        .query_row([agent.as_str()], |r| parse_id(&r.get::<_, String>(0)?))
        .optional()
        .map_err(Into::into)
}

fn next_interactive_run_id(cx: &Ctx<'_>, agent: &AgentId) -> Result<RunId> {
    let digest = hex(&Sha256::digest(agent.as_str().as_bytes()));
    let base = format!("{INTERACTIVE_RUN_PREFIX}{}", &digest[..12]);
    if !cx.exists("SELECT 1 FROM runs WHERE id = ?1", [&base])? {
        return Ok(base
            .parse()
            .expect("run-interactive-<hex> is a valid RunId"));
    }
    for n in 2u32..=1000 {
        let candidate = format!("{base}-{n}");
        if !cx.exists("SELECT 1 FROM runs WHERE id = ?1", [&candidate])? {
            return Ok(candidate
                .parse()
                .expect("run-interactive-<hex>-<n> is a valid RunId"));
        }
    }
    for _ in 0..8 {
        let candidate = format!("{INTERACTIVE_RUN_PREFIX}{}", random_hex::<12>());
        if !cx.exists("SELECT 1 FROM runs WHERE id = ?1", [&candidate])? {
            return Ok(candidate
                .parse()
                .expect("run-interactive-<hex> is a valid RunId"));
        }
    }
    unreachable!("96-bit random interactive run ids do not collide")
}

/// When a live managed run is created or updated with `agent_id`, absorbs any active
/// auto-upserted interactive placeholder run (`run-interactive-*`) that raced ahead during
/// `SessionStart`, preserving any metadata it captured without leaving a duplicate run.
pub(crate) fn absorb_auto_interactive_runs(
    cx: &Ctx<'_>,
    managed_id: &RunId,
    agent: &AgentId,
) -> Result<()> {
    struct InteractivePlaceholder {
        id: String,
        branch: Option<String>,
        cwd: Option<String>,
        title: Option<String>,
        attach_hint: Option<String>,
    }
    let placeholders: Vec<InteractivePlaceholder> = cx
        .db
        .prepare_cached(
            "SELECT id, worktree_branch, cwd, title, attach_hint FROM runs \
             WHERE agent_id = ?1 \
               AND origin = 'interactive' \
               AND kind = 'interactive' \
               AND id LIKE 'run-interactive-%' \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY updated_at DESC, id DESC",
        )?
        .query_map([agent.as_str()], |r| {
            Ok(InteractivePlaceholder {
                id: r.get(0)?,
                branch: r.get(1)?,
                cwd: r.get(2)?,
                title: r.get(3)?,
                attach_hint: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let Some(newest) = placeholders.first() else {
        return Ok(());
    };
    cx.db.execute(
        "UPDATE runs SET \
             worktree_branch = COALESCE(worktree_branch, ?2), \
             cwd = COALESCE(cwd, ?3), \
             title = COALESCE(title, ?4), \
             attach_hint = COALESCE(attach_hint, ?5) \
         WHERE id = ?1",
        params![
            managed_id.as_str(),
            newest.branch,
            newest.cwd,
            newest.title,
            newest.attach_hint,
        ],
    )?;
    for placeholder in &placeholders {
        cx.db
            .execute("DELETE FROM runs WHERE id = ?1", [placeholder.id.as_str()])?;
    }
    Ok(())
}

/// Upserts an active `origin = 'interactive'` `Run` for `agent` inside `POST /v1/agents`,
/// or syncs session metadata onto an existing active `origin = 'managed'` `Run` without
/// creating a duplicate. Skips non-LLM agents (`dispatch:<device>`, `script:<name>`).
pub(crate) fn upsert_for_registered_agent(cx: &mut Ctx<'_>, agent: &Agent) -> Result<()> {
    if !agent.id.source().tracks_interactive_run() {
        return Ok(());
    }
    let now = cx.now_ms();
    let doing = doing_task_for_agent(cx, &agent.id)?;
    let attach_hint = interactive_attach_hint(agent);

    if let Some(managed_id) = active_managed_run_for_agent(cx, &agent.id)? {
        let doing_task = doing.as_ref().map(|(t, _)| t.as_str());
        let doing_board = doing.as_ref().map(|(_, b)| b.as_str());
        // Only an explicit session/thread web link overrides an existing managed `attach_hint`;
        // a synthesized `ssh://` fallback only fills a missing `attach_hint` so we never
        // clobber a managed runner's explicit attach URI.
        let explicit_attach = agent
            .native_ids
            .get("session_link")
            .or_else(|| agent.native_ids.get("thread_link"))
            .or_else(|| agent.native_ids.get("t3_link"))
            .map(String::as_str);
        cx.db.execute(
            "UPDATE runs SET \
                 worktree_branch = COALESCE(?2, worktree_branch), \
                 cwd = COALESCE(?3, cwd), \
                 title = COALESCE(?4, title), \
                 attach_hint = COALESCE(?5, attach_hint, ?6), \
                 task_id = COALESCE(task_id, ?7), \
                 board = COALESCE(board, ?8), \
                 updated_at = ?9 \
             WHERE id = ?1 \
               AND ( \
                   COALESCE(?2, worktree_branch) IS NOT worktree_branch \
                   OR COALESCE(?3, cwd) IS NOT cwd \
                   OR COALESCE(?4, title) IS NOT title \
                   OR COALESCE(?5, attach_hint, ?6) IS NOT attach_hint \
                   OR COALESCE(task_id, ?7) IS NOT task_id \
                   OR COALESCE(board, ?8) IS NOT board \
               )",
            params![
                managed_id.as_str(),
                agent.branch.as_deref(),
                agent.cwd.as_deref(),
                agent.title.as_deref(),
                explicit_attach,
                attach_hint.as_deref(),
                doing_task,
                doing_board,
                now,
            ],
        )?;
        return Ok(());
    }

    // `runs.device` references `devices(name)`. Skip silently if a user token registered an
    // agent with a synthetic device name not present in `devices`.
    if !cx.exists(
        "SELECT 1 FROM devices WHERE name = ?1",
        [agent.device.as_str()],
    )? {
        return Ok(());
    }

    let board = primary_board_for_agent(cx, agent, doing.as_ref().map(|(_, b)| b))?;
    let task_id = doing.as_ref().map(|(t, _)| t);
    let runner = interactive_runner(agent);

    if let Some(run_id) = active_interactive_run_for_agent(cx, &agent.id)? {
        cx.db.execute(
            "UPDATE runs SET \
                 task_id = ?2, \
                 board = ?3, \
                 device = ?4, \
                 runner = ?5, \
                 state = 'running', \
                 worktree_branch = ?6, \
                 cwd = ?7, \
                 title = COALESCE(?8, title), \
                 attach_hint = ?9, \
                 started_at = COALESCE(started_at, ?10), \
                 ended_at = NULL, \
                 updated_at = ?10 \
             WHERE id = ?1",
            params![
                run_id.as_str(),
                task_id.map(TaskId::as_str),
                board.as_ref().map(BoardSlug::as_str),
                agent.device.as_str(),
                runner,
                agent.branch.as_deref(),
                agent.cwd.as_deref(),
                agent.title.as_deref(),
                attach_hint.as_deref(),
                now,
            ],
        )?;
        return Ok(());
    }

    let id = next_interactive_run_id(cx, &agent.id)?;
    cx.db.execute(
        "INSERT INTO runs ( \
             id, task_id, board, kind, origin, device, runner, agent_id, state, \
             lease_expires_at, worktree_branch, cwd, title, attach_hint, cost_units, \
             policy_version, created_at, started_at, ended_at, updated_at \
         ) VALUES ( \
             ?1, ?2, ?3, 'interactive', 'interactive', ?4, ?5, ?6, 'running', \
             NULL, ?7, ?8, ?9, ?10, ?11, \
             NULL, ?12, ?12, NULL, ?12 \
         )",
        params![
            id.as_str(),
            task_id.map(TaskId::as_str),
            board.as_ref().map(BoardSlug::as_str),
            agent.device.as_str(),
            runner,
            agent.id.as_str(),
            agent.branch.as_deref(),
            agent.cwd.as_deref(),
            agent.title.as_deref(),
            attach_hint.as_deref(),
            INTERACTIVE_RUN_COST_UNITS,
            now,
        ],
    )?;
    Ok(())
}

/// Merges cumulative [`board_proto::TokenUsage`] counters into an optional existing
/// `outcome_json` object, preserving all other keys and taking the maximum of each token
/// counter so cumulative metrics never regress across `Stop`/`SessionEnd` updates.
fn merge_token_usage_json(
    existing_json: Option<&str>,
    usage: &board_proto::TokenUsage,
) -> Option<String> {
    if !usage.is_non_zero() {
        return None;
    }
    let existing =
        existing_json.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    serde_json::to_string(&usage.merge_into_outcome_json(existing.as_ref())).ok()
}

fn apply_interactive_token_usage(
    cx: &Ctx<'_>,
    run_id: &RunId,
    token_usage: Option<&board_proto::TokenUsage>,
) -> Result<()> {
    let Some(usage) = token_usage.filter(|u| u.is_non_zero()) else {
        return Ok(());
    };
    let existing: Option<String> = cx
        .db
        .prepare_cached("SELECT outcome_json FROM runs WHERE id = ?1")?
        .query_row([run_id.as_str()], |r| r.get(0))
        .optional()?
        .flatten();
    if let Some(merged) = merge_token_usage_json(existing.as_deref(), usage) {
        cx.db.execute(
            "UPDATE runs SET outcome_json = ?2 WHERE id = ?1",
            params![run_id.as_str(), merged],
        )?;
    }
    Ok(())
}

/// Syncs an agent's active `origin = 'interactive'` `Run` with its hook lifecycle state:
/// - `Running` → `RunState::Running` (and creates a fresh interactive run if none is active
///   and the agent has no active managed run)
/// - `Idle` / `Paused` → `RunState::WaitingExternal` (merging optional cumulative `token_usage`)
/// - `Ended` → `RunState::Succeeded` (`ended_at = now`, merging optional cumulative `token_usage`)
pub(crate) fn sync_for_agent_state(
    cx: &mut Ctx<'_>,
    id: &AgentId,
    state: AgentState,
    token_usage: Option<&board_proto::TokenUsage>,
) -> Result<()> {
    if !id.source().tracks_interactive_run() {
        return Ok(());
    }
    if state == AgentState::Ended {
        return end_interactive_for_agent(cx, id, token_usage);
    }
    if active_managed_run_for_agent(cx, id)?.is_some() {
        return Ok(());
    }
    let now = cx.now_ms();
    match state {
        AgentState::Running => {
            if let Some(run_id) = active_interactive_run_for_agent(cx, id)? {
                let doing = doing_task_for_agent(cx, id)?;
                let doing_task = doing.as_ref().map(|(t, _)| t.as_str());
                let doing_board = doing.as_ref().map(|(_, b)| b.as_str());
                cx.db.execute(
                    "UPDATE runs SET \
                         state = 'running', \
                         task_id = ?2, \
                         board = COALESCE(?3, board), \
                         started_at = COALESCE(started_at, ?4), \
                         updated_at = ?4 \
                     WHERE id = ?1",
                    params![run_id.as_str(), doing_task, doing_board, now],
                )?;
            } else {
                let agent = crate::store::get_agent(cx, id)?;
                upsert_for_registered_agent(cx, &agent)?;
            }
        }
        AgentState::Idle | AgentState::Paused => {
            if let Some(run_id) = active_interactive_run_for_agent(cx, id)? {
                let released_locks = release_repo_write_locks(cx, &run_id)?;
                let before = if !released_locks.is_empty() {
                    Some(get(cx, &run_id)?)
                } else {
                    None
                };
                let doing = doing_task_for_agent(cx, id)?;
                let doing_task = doing.as_ref().map(|(t, _)| t.as_str());
                let doing_board = doing.as_ref().map(|(_, b)| b.as_str());
                cx.db.execute(
                    "UPDATE runs SET \
                         state = 'waiting_external', \
                         task_id = ?2, \
                         board = COALESCE(?3, board), \
                         updated_at = ?4 \
                     WHERE id = ?1",
                    params![run_id.as_str(), doing_task, doing_board, now],
                )?;
                apply_interactive_token_usage(cx, &run_id, token_usage)?;
                if let Some(before) = before {
                    let state_changed = before.state != RunState::WaitingExternal;
                    let mut payload = serde_json::json!({
                        "run_id": before.id,
                        "kind": before.kind,
                        "device": before.device,
                        "fields": if state_changed {
                            vec!["state", "conflict_keys"]
                        } else {
                            vec!["conflict_keys"]
                        },
                        "released_locks": released_locks,
                    });
                    if state_changed {
                        payload["from"] = serde_json::json!(before.state);
                        payload["to"] = serde_json::json!(RunState::WaitingExternal);
                    }
                    cx.emit(
                        doing.as_ref().map(|(_, b)| b).or(before.board.as_ref()),
                        id.as_str(),
                        EventType::RunUpdated,
                        doing.as_ref().map(|(t, _)| t).or(before.task_id.as_ref()),
                        payload,
                    )?;
                }
            }
        }
        AgentState::Ended => unreachable!("handled above"),
    }
    Ok(())
}

/// Closes every active `origin = 'interactive'` `Run` for `id` (`state = 'succeeded'`,
/// `ended_at = now`), releasing any held `conflict_locks` and expiring any pending
/// `sticky_wakes`. Called on explicit `SessionEnd` and by `end_unseen`.
pub(crate) fn end_interactive_for_agent(
    cx: &mut Ctx<'_>,
    id: &AgentId,
    token_usage: Option<&board_proto::TokenUsage>,
) -> Result<()> {
    if !id.source().tracks_interactive_run() {
        return Ok(());
    }
    let now = cx.now_ms();
    let active_ids: Vec<RunId> = cx
        .db
        .prepare_cached(
            "SELECT id FROM runs \
             WHERE agent_id = ?1 \
               AND origin = 'interactive' \
               AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY id",
        )?
        .query_map([id.as_str()], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<_>>()?;
    for run_id in &active_ids {
        release_conflict_locks(cx, run_id)?;
        expire_run_wakes(cx, run_id, now)?;
        apply_interactive_token_usage(cx, run_id, token_usage)?;
        cx.db.execute(
            "UPDATE runs SET \
                 state = 'succeeded', \
                 ended_at = COALESCE(ended_at, ?2), \
                 updated_at = ?2 \
             WHERE id = ?1",
            params![run_id.as_str(), now],
        )?;
        record_run_outcome(cx, run_id)?;
    }
    Ok(())
}

/// Orphans every active run hosted on a revoked device (except cross-device
/// `waiting_external` deterministic merge runs), releasing held `conflict_locks`,
/// expiring pending `sticky_wakes` on the device, recording `run_outcomes`, and emitting
/// Trail Rule `run_orphaned` / `run_updated` events.
pub(crate) fn orphan_for_revoked_device(cx: &mut Ctx<'_>, device: &DeviceName) -> Result<usize> {
    let now = cx.now_ms();
    let runs: Vec<Run> = cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.device = ?1 \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
               AND NOT (r.origin = 'managed' AND r.kind = 'merge' AND r.state = 'waiting_external') \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map([device.as_str()], run_row)?
        .collect::<rusqlite::Result<_>>()?;

    let reason = format!("hosting device {device} was revoked");
    for run in &runs {
        let released = release_conflict_locks(cx, &run.id)?;
        let expired_wakes = expire_run_wakes(cx, &run.id, now)?;
        cx.db.execute(
            "UPDATE runs SET \
                 state = 'orphaned', \
                 lease_expires_at = NULL, \
                 reason = ?3, \
                 ended_at = COALESCE(ended_at, ?2), \
                 updated_at = ?2 \
             WHERE id = ?1",
            params![run.id.as_str(), now, &reason],
        )?;
        record_run_outcome(cx, &run.id)?;

        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "origin": run.origin,
            "from": run.state,
            "to": RunState::Orphaned,
            "device": run.device,
            "runner": run.runner,
            "cause": "device_revoked",
            "reason": reason,
            "revoked_at": ts(now),
        });
        if let Some(ref agent) = run.agent_id {
            payload["agent_id"] = serde_json::json!(agent);
        }
        if let Some(ref branch) = run.worktree_branch {
            payload["worktree_branch"] = serde_json::json!(branch);
        }
        if !released.is_empty() {
            payload["released_locks"] = serde_json::json!(released);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            "server",
            EventType::RunOrphaned,
            run.task_id.as_ref(),
            payload,
        )?;
    }

    // Expire any remaining pending sticky wakes targeting the revoked device.
    struct PendingWake {
        wake: StickyWake,
        board: Option<BoardSlug>,
        task_id: Option<TaskId>,
    }
    let pending_wakes: Vec<PendingWake> = cx
        .db
        .prepare_cached(
            "SELECT sw.id, sw.run_id, sw.agent_id, sw.device, sw.kind, sw.payload_json, \
                    sw.created_at, sw.delivered_at, sw.expires_at, \
                    r.board, r.task_id \
             FROM sticky_wakes sw \
             LEFT JOIN runs r ON r.id = sw.run_id \
             WHERE sw.device = ?1 \
               AND sw.delivered_at IS NULL \
               AND (sw.expires_at IS NULL OR sw.expires_at > ?2) \
             ORDER BY sw.created_at, sw.id",
        )?
        .query_map(params![device.as_str(), now], |r| {
            Ok(PendingWake {
                wake: sticky_wake_row(r)?,
                board: r
                    .get::<_, Option<String>>(9)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                task_id: r
                    .get::<_, Option<String>>(10)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    for PendingWake {
        wake,
        board,
        task_id,
    } in &pending_wakes
    {
        cx.db.execute(
            "UPDATE sticky_wakes SET expires_at = ?2 WHERE id = ?1",
            params![wake.id, now],
        )?;
        let mut payload = serde_json::json!({
            "wake_id": wake.id,
            "device": wake.device,
            "wake_kind": wake.kind,
            "wake_payload": wake.payload,
            "cause": "sticky_wake_device_revoked",
            "revoked_at": ts(now),
            "expired_at": ts(now),
        });
        if let Some(ref run_id) = wake.run_id {
            payload["run_id"] = serde_json::json!(run_id);
        }
        if let Some(ref agent_id) = wake.agent_id {
            payload["agent_id"] = serde_json::json!(agent_id);
        }
        cx.emit(
            board.as_ref(),
            "server",
            EventType::RunUpdated,
            task_id.as_ref(),
            payload,
        )?;
    }

    Ok(runs.len())
}

/// Atomically computes and upserts the `run_outcomes` telemetry row for a terminal `Run`.
pub(crate) fn record_run_outcome(cx: &Ctx<'_>, run_id: &RunId) -> Result<()> {
    let run = get(cx, run_id)?;
    if !run.state.is_terminal() {
        return Ok(());
    }
    let is_interactive = run.origin == RunOrigin::Interactive || run.kind == RunKind::Interactive;
    let created_ms = run.created_at.timestamp_millis();
    let started_ms = run.started_at.map(|t| t.timestamp_millis());
    let ended_ms = run
        .ended_at
        .map(|t| t.timestamp_millis())
        .unwrap_or_else(|| cx.now_ms());

    // Interactive sessions stay open in `waiting_external` for days/weeks until closed;
    // omit scheduler timing and weight-unit-minute metrics so idle wall-clock span never
    // skews scheduler latency or fair-share rollups (token telemetry is still recorded).
    let ready_ms = if is_interactive {
        None
    } else {
        let stored_ready_ms: Option<i64> = cx
            .db
            .prepare_cached("SELECT ready_at FROM runs WHERE id = ?1")?
            .query_row([run.id.as_str()], |r| r.get(0))
            .optional()?
            .flatten()
            .map(|r: i64| r.min(created_ms));
        match stored_ready_ms {
            Some(r) => Some(r),
            None => match &run.task_id {
                Some(tid) => last_ready_ms_for_run(cx, tid, run.kind, created_ms, Some(&run.id))?,
                None => None,
            },
        }
    };
    let (ready_to_leased_secs, leased_to_running_secs, running_secs, weight_unit_minutes) =
        if is_interactive {
            (None, None, None, None)
        } else {
            let ready_to_leased_secs = ready_ms.map(|r| (created_ms - r).max(0) / 1000);
            let leased_to_running_secs = started_ms.map(|s| (s - created_ms).max(0) / 1000);
            let running_secs = started_ms.map(|s| (ended_ms - s).max(0) / 1000);
            let weight_unit_minutes =
                running_secs.map(|secs| f64::from(run.cost_units) * (secs as f64) / 60.0);
            (
                ready_to_leased_secs,
                leased_to_running_secs,
                running_secs,
                weight_unit_minutes,
            )
        };

    let (orphan_count, retry_count): (i64, i64) = if let Some(ref tid) = run.task_id {
        cx.db.query_row(
            "SELECT \
                 COALESCE(SUM(CASE WHEN state = 'orphaned' THEN 1 ELSE 0 END), 0), \
                 COALESCE(SUM(CASE WHEN state IN ('orphaned', 'failed') THEN 1 ELSE 0 END), 0) \
             FROM runs \
             WHERE task_id = ?1 AND kind = ?2 AND id != ?3 \
               AND (created_at < ?4 OR (created_at = ?4 AND id < ?3))",
            params![
                tid.as_str(),
                enum_str(&run.kind),
                run.id.as_str(),
                created_ms
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
    } else {
        (0, 0)
    };

    let outcome_obj = run.outcome.as_ref().and_then(serde_json::Value::as_object);
    let opt_str = |k: &str| -> Option<String> {
        outcome_obj
            .and_then(|m| m.get(k))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let opt_nonneg_i64 = |k: &str| -> Option<i64> {
        outcome_obj
            .and_then(|m| m.get(k))
            .and_then(serde_json::Value::as_i64)
            .filter(|&v| v >= 0)
    };
    let opt_bool_i64 = |k: &str| -> Option<i64> {
        outcome_obj
            .and_then(|m| m.get(k))
            .and_then(serde_json::Value::as_bool)
            .map(i64::from)
    };

    let quota_bucket = opt_str("quota_bucket");
    let tokens_in = opt_nonneg_i64("tokens_in");
    let cached_tokens = opt_nonneg_i64("cached_tokens");
    let tokens_out = opt_nonneg_i64("tokens_out");
    let reasoning_tokens = opt_nonneg_i64("reasoning_tokens");
    let mut warm_cache_hit = opt_bool_i64("warm_cache_hit");
    if warm_cache_hit.is_none()
        && let (Some(ti), Some(ct)) = (tokens_in, cached_tokens)
        && ti > 0
    {
        warm_cache_hit = Some(i64::from(ct.saturating_mul(2) >= ti));
    }
    let mut ci_runs_before_merge = opt_nonneg_i64("ci_runs_before_merge");
    let mut review_rounds = opt_nonneg_i64("review_rounds");
    let mut first_pass_merge = opt_bool_i64("first_pass_merge");
    let outcome_status = opt_str("status");
    // Skip writing `run_outcomes` rows for `deferred`/`noop` merge polls (including
    // cancelled waiting-merge runs whose task moved out of review) so repetitive CI
    // checks do not bloat scheduler telemetry and autotune sample counts.
    if run.kind == RunKind::Merge
        && matches!(run.state, RunState::Succeeded | RunState::Cancelled)
        && matches!(outcome_status.as_deref(), Some("deferred" | "noop"))
    {
        return Ok(());
    }
    // Skip writing `run_outcomes` rows for zero-LLM cancelled pre-review deferrals
    // (`review_ci_pending`, `review_pr_wait`, `review_branch_updated`, `noop`) so
    // repetitive pre-review polls do not inflate managed run counts, skew
    // `ready_to_leased_secs`, or dilute autotune orphan-rate denominators. Genuine
    // cancelled review runs and deterministic bounce outcomes still record normally.
    if run.kind == RunKind::Review
        && run.state == RunState::Cancelled
        && matches!(
            outcome_status.as_deref(),
            Some("review_ci_pending" | "review_pr_wait" | "review_branch_updated" | "noop")
        )
    {
        return Ok(());
    }
    let is_non_merge_outcome = matches!(
        outcome_status.as_deref(),
        Some(
            "awaiting_after_merge"
                | "fallback_after_merge"
                | "deferred"
                | "noop"
                | "unclear"
                | "re_review_requested"
                | "reopened"
                | "blocked_for_review"
        )
    );
    if run.kind == RunKind::Merge
        && run.state == RunState::Succeeded
        && !is_non_merge_outcome
        && let Some(ref tid) = run.task_id
    {
        let needs_review_metrics = review_rounds.is_none() || first_pass_merge.is_none();
        let derive_ci_runs = if ci_runs_before_merge.is_none() {
            opt_str("pr_url").is_some()
                || cx
                    .db
                    .prepare_cached(
                        "SELECT EXISTS (SELECT 1 FROM evidence WHERE task = ?1 AND kind = 'pr')",
                    )?
                    .query_row([tid.as_str()], |r| r.get::<_, bool>(0))?
        } else {
            false
        };

        if needs_review_metrics || derive_ci_runs {
            let mut verdict_notes: i64 = 0;
            let mut has_fail_note = false;
            let mut distinct_heads: Vec<String> = Vec::new();
            let mut stmt = cx
                .db
                .prepare_cached("SELECT text FROM notes WHERE task = ?1 AND kind = 'decision'")?;
            let mut note_rows = stmt.query([tid.as_str()])?;
            while let Some(r) = note_rows.next()? {
                let text: String = r.get(0)?;
                let verdict = review_verdict(&text);
                if derive_ci_runs && verdict.is_some() {
                    extract_review_note_head_shas(&text, &mut distinct_heads);
                }
                match verdict {
                    Some(ReviewVerdict::Pass) => {
                        // A pre-merge pass listing `after merge:` checks pairs with its
                        // post-merge review verdict; skip it so a clean two-stage pass counts
                        // as one review round rather than two.
                        if !has_after_merge_checks(&text) {
                            verdict_notes += 1;
                        }
                    }
                    Some(ReviewVerdict::Fail) => {
                        verdict_notes += 1;
                        has_fail_note = true;
                    }
                    Some(ReviewVerdict::Void) | None => {}
                }
            }
            drop(note_rows);
            if needs_review_metrics {
                let computed_rounds = if let Some(rr) = review_rounds {
                    rr
                } else {
                    let completed_reviews: i64 = cx.db.query_row(
                        "SELECT COUNT(*) FROM runs \
                         WHERE task_id = ?1 AND kind = 'review' AND state = 'succeeded' \
                           AND (title IS NULL OR substr(title, 1, 12) != 'after-merge ')",
                        [tid.as_str()],
                        |r| r.get(0),
                    )?;
                    let rounds = completed_reviews.max(verdict_notes);
                    review_rounds = Some(rounds);
                    rounds
                };
                if first_pass_merge.is_none() {
                    first_pass_merge = Some(i64::from(!has_fail_note && computed_rounds <= 1));
                }
            }
            if derive_ci_runs {
                let current_is_after_merge = run
                    .title
                    .as_deref()
                    .is_some_and(|t| t.starts_with("after-merge "));
                if let Some(obj) = outcome_obj {
                    extract_outcome_head_shas(obj, !current_is_after_merge, &mut distinct_heads);
                }
                let mut run_stmt = cx.db.prepare_cached(
                    "SELECT id, kind, title, outcome_json FROM runs \
                     WHERE task_id = ?1 AND kind IN ('review', 'merge') \
                       AND outcome_json IS NOT NULL",
                )?;
                let mut run_rows = run_stmt.query([tid.as_str()])?;
                while let Some(r) = run_rows.next()? {
                    let row_id: String = r.get(0)?;
                    let row_kind: String = r.get(1)?;
                    let row_title: Option<String> = r.get(2)?;
                    let raw_json: String = r.get(3)?;
                    let is_after_merge = row_title
                        .as_deref()
                        .is_some_and(|t| t.starts_with("after-merge "));
                    if is_after_merge && row_kind == "review" {
                        continue;
                    }
                    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw_json) else {
                        continue;
                    };
                    let Some(obj) = val.as_object() else {
                        continue;
                    };
                    if is_after_merge {
                        // Deferred `after-merge` runs store the `main` merge/deploy commit in
                        // `pr_head_sha` for image-wait backoff; only read `merged_and_done`
                        // outcomes (which carry the PR head SHA, not the main deploy commit).
                        let is_merged_done = row_id == run.id.as_str()
                            || obj.get("status").and_then(serde_json::Value::as_str)
                                == Some("merged_and_done");
                        if !is_merged_done {
                            continue;
                        }
                        extract_outcome_head_shas(obj, false, &mut distinct_heads);
                    } else {
                        extract_outcome_head_shas(obj, true, &mut distinct_heads);
                    }
                }
                drop(run_rows);
                ci_runs_before_merge = Some(
                    i64::try_from(distinct_heads.len())
                        .unwrap_or(i64::MAX)
                        .max(1),
                );
            }
        }
    }
    let mut conflict_wait_secs = if is_interactive {
        None
    } else {
        opt_nonneg_i64("conflict_wait_secs")
    };
    if !is_interactive
        && conflict_wait_secs.is_none()
        && let Some(ref tid) = run.task_id
    {
        let window_start = ready_ms.unwrap_or_else(|| created_ms.saturating_sub(24 * 3_600_000));
        let earliest_hold: Option<i64> = cx
            .db
            .prepare_cached(
                "SELECT MIN(at) FROM scheduler_holds \
                 WHERE task_id = ?1 AND reason = 'conflict_key' \
                   AND at >= ?2 AND at <= ?3",
            )?
            .query_row(params![tid.as_str(), window_start, created_ms], |r| {
                r.get(0)
            })?;
        if let Some(hold_at) = earliest_hold {
            conflict_wait_secs = Some((created_ms - hold_at).max(0) / 1000);
        }
    }

    cx.db.execute(
        "INSERT INTO run_outcomes ( \
             run_id, board, task_id, device, kind, terminal_state, \
             ready_to_leased_secs, leased_to_running_secs, running_secs, conflict_wait_secs, \
             weight_unit_minutes, quota_bucket, tokens_in, cached_tokens, tokens_out, \
             reasoning_tokens, warm_cache_hit, \
             orphan_count, retry_count, ci_runs_before_merge, review_rounds, first_pass_merge, \
             policy_version, recorded_at \
         ) VALUES ( \
             ?1, ?2, ?3, ?4, ?5, ?6, \
             ?7, ?8, ?9, ?10, \
             ?11, ?12, ?13, ?14, ?15, \
             ?16, ?17, \
             ?18, ?19, ?20, ?21, ?22, \
             ?23, ?24 \
         ) ON CONFLICT(run_id) DO UPDATE SET \
             board = excluded.board, \
             task_id = excluded.task_id, \
             device = excluded.device, \
             kind = excluded.kind, \
             terminal_state = excluded.terminal_state, \
             ready_to_leased_secs = excluded.ready_to_leased_secs, \
             leased_to_running_secs = excluded.leased_to_running_secs, \
             running_secs = excluded.running_secs, \
             conflict_wait_secs = excluded.conflict_wait_secs, \
             weight_unit_minutes = excluded.weight_unit_minutes, \
             quota_bucket = excluded.quota_bucket, \
             tokens_in = excluded.tokens_in, \
             cached_tokens = excluded.cached_tokens, \
             tokens_out = excluded.tokens_out, \
             reasoning_tokens = excluded.reasoning_tokens, \
             warm_cache_hit = excluded.warm_cache_hit, \
             orphan_count = excluded.orphan_count, \
             retry_count = excluded.retry_count, \
             ci_runs_before_merge = excluded.ci_runs_before_merge, \
             review_rounds = excluded.review_rounds, \
             first_pass_merge = excluded.first_pass_merge, \
             policy_version = excluded.policy_version, \
             recorded_at = excluded.recorded_at",
        params![
            run.id.as_str(),
            run.board.as_ref().map(BoardSlug::as_str),
            run.task_id.as_ref().map(TaskId::as_str),
            run.device.as_str(),
            enum_str(&run.kind),
            enum_str(&run.state),
            ready_to_leased_secs,
            leased_to_running_secs,
            running_secs,
            conflict_wait_secs,
            weight_unit_minutes,
            quota_bucket,
            tokens_in,
            cached_tokens,
            tokens_out,
            reasoning_tokens,
            warm_cache_hit,
            orphan_count,
            retry_count,
            ci_runs_before_merge,
            review_rounds,
            first_pass_merge,
            run.policy_version.as_deref(),
            ended_ms,
        ],
    )?;
    Ok(())
}

/// Latest timestamp at or before `at_ms` when each board became eligible for managed worker
/// dispatch via `board_updated` enabling `autopilot` or transitioning `status` to `active`.
///
/// Legacy `board_updated` events predating explicit `$.autopilot` values only listed
/// `"autopilot"` in `$.fields`; treating `$.autopilot IS NULL` as a wake transition keeps
/// historical activation events accurate for boards that are currently on autopilot.
pub(crate) fn board_worker_wake_ms_by_board(
    cx: &Ctx<'_>,
    at_ms: i64,
) -> Result<HashMap<BoardSlug, i64>> {
    let mut out = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT board, MAX(at) FROM events \
         WHERE type = 'board_updated' AND at <= ?1 AND board IS NOT NULL \
           AND json_type(payload, '$.fields') = 'array' \
           AND EXISTS ( \
               SELECT 1 FROM json_each(payload, '$.fields') \
               WHERE (value = 'autopilot' \
                      AND (json_extract(payload, '$.autopilot') IS NULL \
                           OR json_extract(payload, '$.autopilot') = 1)) \
                  OR (value = 'status' \
                      AND (json_extract(payload, '$.status') IS NULL \
                           OR json_extract(payload, '$.status') = 'active')) \
           ) \
         GROUP BY board",
    )?;
    let mut rows = stmt.query([at_ms])?;
    while let Some(r) = rows.next()? {
        let slug: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
        let woke: i64 = r.get(1)?;
        out.insert(slug, woke);
    }
    Ok(out)
}

pub(crate) fn board_worker_wake_ms(cx: &Ctx<'_>, board: &str, at_ms: i64) -> Result<Option<i64>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT MAX(at) FROM events \
             WHERE type = 'board_updated' AND at <= ?1 AND board = ?2 \
               AND json_type(payload, '$.fields') = 'array' \
               AND EXISTS ( \
                   SELECT 1 FROM json_each(payload, '$.fields') \
                   WHERE (value = 'autopilot' \
                          AND (json_extract(payload, '$.autopilot') IS NULL \
                               OR json_extract(payload, '$.autopilot') = 1)) \
                      OR (value = 'status' \
                          AND (json_extract(payload, '$.status') IS NULL \
                               OR json_extract(payload, '$.status') = 'active')) \
               )",
        )?
        .query_row(params![at_ms, board], |r| r.get(0))?)
}

fn board_verdict_wake_ms(cx: &Ctx<'_>, board: &str, at_ms: i64) -> Result<Option<i64>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT MAX(at) FROM events \
             WHERE type = 'board_updated' AND at <= ?1 AND board = ?2 \
               AND json_type(payload, '$.fields') = 'array' \
               AND EXISTS ( \
                   SELECT 1 FROM json_each(payload, '$.fields') \
                   WHERE (value = 'autopilot' \
                          AND (json_extract(payload, '$.autopilot') IS NULL \
                               OR json_extract(payload, '$.autopilot') = 1)) \
                      OR (value = 'status' \
                          AND (json_extract(payload, '$.status') IS NULL \
                               OR json_extract(payload, '$.status') = 'active')) \
                      OR (value = 'verdict_judges' \
                          AND (json_extract(payload, '$.verdict_judges') IS NULL \
                               OR json_extract(payload, '$.verdict_judges') = 1)) \
               )",
        )?
        .query_row(params![at_ms, board], |r| r.get(0))?)
}

pub(crate) fn prior_terminal_run_ended_ms(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    kind: RunKind,
    at_ms: i64,
    exclude_run_id: Option<&RunId>,
) -> Result<Option<i64>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT MAX(COALESCE(ended_at, updated_at)) FROM runs \
             WHERE task_id = ?1 AND kind = ?2 \
               AND state IN ('succeeded', 'orphaned', 'failed', 'preempted', 'cancelled') \
               AND COALESCE(ended_at, updated_at) <= ?3 \
               AND (?4 IS NULL OR id != ?4)",
        )?
        .query_row(
            params![
                task_id.as_str(),
                enum_str(&kind),
                at_ms,
                exclude_run_id.map(RunId::as_str)
            ],
            |r| r.get(0),
        )?)
}

/// Computes the latest time `task_id` became ready for `kind` at or before `leased_ms`.
pub(crate) fn last_ready_ms_for_run(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    kind: RunKind,
    leased_ms: i64,
    exclude_run_id: Option<&RunId>,
) -> Result<Option<i64>> {
    last_ready_ms_for_run_inner(cx, task_id, kind, leased_ms, exclude_run_id, None)
}

/// Like [`last_ready_ms_for_run`] for [`RunKind::Worker`], reusing a precomputed board wake
/// timestamp from [`board_worker_wake_ms_by_board`] to avoid repeated `board_updated` scans.
pub(crate) fn last_ready_ms_for_worker_with_board_wake(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    leased_ms: i64,
    exclude_run_id: Option<&RunId>,
    board_woke_ms: Option<i64>,
) -> Result<Option<i64>> {
    last_ready_ms_for_run_inner(
        cx,
        task_id,
        RunKind::Worker,
        leased_ms,
        exclude_run_id,
        Some(board_woke_ms),
    )
}

fn last_ready_ms_for_run_inner(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    kind: RunKind,
    leased_ms: i64,
    exclude_run_id: Option<&RunId>,
    board_woke_override: Option<Option<i64>>,
) -> Result<Option<i64>> {
    let row: Option<(String, i64, Option<i64>, Option<i64>)> = cx
        .db
        .prepare_cached("SELECT board, created_at, not_before, ready_at FROM tasks WHERE id = ?1")?
        .query_row([task_id.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;
    let Some((board, created_at, not_before, task_ready_at)) = row else {
        return Ok(None);
    };
    let ready = match kind {
        RunKind::Review => {
            let entered_review: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND type = 'task_updated' \
                       AND json_extract(payload, '$.to') = 'review' \
                       AND at <= ?2",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            entered_review.unwrap_or(created_at)
        }
        RunKind::Merge => {
            let pass_at: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM notes \
                     WHERE task = ?1 AND kind = 'decision' AND at <= ?2",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            pass_at.unwrap_or(created_at)
        }
        RunKind::Worker => {
            let reset: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND at <= ?2 \
                       AND (type = 'task_released' \
                            OR (type = 'task_updated' \
                                AND (json_extract(payload, '$.to') = 'open' \
                                     OR (json_type(payload, '$.fields') = 'array' \
                                         AND EXISTS ( \
                                             SELECT 1 FROM json_each(payload, '$.fields') \
                                             WHERE (value = 'auto' \
                                                    AND (json_extract(payload, '$.auto') IS NULL \
                                                         OR json_extract(payload, '$.auto') = 1)) \
                                                OR (value = 'cooled_at' \
                                                    AND json_extract(payload, '$.cooled_at') IS NULL) \
                                                OR (value = 'wait_for_device' \
                                                    AND json_extract(payload, '$.wait_for_device') IS NULL) \
                                         )))))",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let board_woke = match board_woke_override {
                Some(precomputed) => precomputed,
                None => board_worker_wake_ms(cx, &board, leased_ms)?,
            };
            let blocker_done: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(e.at) FROM task_blockers b \
                     JOIN events e ON e.task = b.blocker AND e.type = 'task_done' \
                     WHERE b.task = ?1 AND e.at <= ?2",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let prior_ended: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(COALESCE(ended_at, updated_at)) FROM runs \
                     WHERE task_id = ?1 AND kind = 'worker' \
                       AND state IN ('orphaned', 'failed', 'preempted', 'cancelled') \
                       AND COALESCE(ended_at, updated_at) <= ?2 \
                       AND (?3 IS NULL OR id != ?3)",
                )?
                .query_row(
                    params![
                        task_id.as_str(),
                        leased_ms,
                        exclude_run_id.map(RunId::as_str)
                    ],
                    |r| r.get(0),
                )?;
            let nb = not_before.filter(|&t| t <= leased_ms);
            [
                Some(created_at),
                reset,
                board_woke,
                blocker_done,
                prior_ended,
                nb,
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(created_at)
        }
        RunKind::Verdict => {
            let reset: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND at <= ?2 \
                       AND (type = 'task_released' \
                            OR (type = 'task_updated' \
                                AND (json_extract(payload, '$.to') = 'open' \
                                     OR (json_type(payload, '$.fields') = 'array' \
                                         AND EXISTS ( \
                                             SELECT 1 FROM json_each(payload, '$.fields') \
                                             WHERE (value = 'proposal' \
                                                    AND (json_extract(payload, '$.proposal') IS NULL \
                                                         OR json_extract(payload, '$.proposal') = 1)) \
                                                OR (value = 'auto' \
                                                    AND json_extract(payload, '$.auto') = 0) \
                                                OR (value = 'cooled_at' \
                                                    AND json_extract(payload, '$.cooled_at') IS NULL) \
                                                OR (value = 'not_before' \
                                                    AND json_extract(payload, '$.not_before') IS NULL) \
                                                OR (value = 'expedited' \
                                                    AND json_extract(payload, '$.expedited') = 1) \
                                                OR value = 'priority' \
                                         )))))",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let board_woke = match board_woke_override {
                Some(precomputed) => precomputed,
                None => board_verdict_wake_ms(cx, &board, leased_ms)?,
            };
            let prior_ended = prior_terminal_run_ended_ms(
                cx,
                task_id,
                RunKind::Verdict,
                leased_ms,
                exclude_run_id,
            )?;
            let waking_after_prior = if let Some(prior_end) = prior_ended {
                let note_or_update: Option<i64> = cx
                    .db
                    .prepare_cached(
                        "SELECT MAX(at) FROM events \
                         WHERE task = ?1 AND at > ?2 AND at <= ?3 \
                           AND ((type = 'note_added' \
                                 AND json_extract(payload, '$.verdict_hold_run') IS NULL) \
                                OR (type = 'task_updated' \
                                    AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]'))",
                    )?
                    .query_row(params![task_id.as_str(), prior_end, leased_ms], |r| {
                        r.get(0)
                    })?;
                let blocker_done: Option<i64> = cx
                    .db
                    .prepare_cached(
                        "SELECT MAX(e.at) FROM task_blockers b \
                         JOIN events e ON e.task = b.blocker \
                         WHERE b.task = ?1 AND e.at > ?2 AND e.at <= ?3 \
                           AND (e.type = 'task_done' \
                                OR (e.type = 'task_updated' AND json_extract(e.payload, '$.to') = 'dropped'))",
                    )?
                    .query_row(params![task_id.as_str(), prior_end, leased_ms], |r| {
                        r.get(0)
                    })?;
                note_or_update.max(blocker_done)
            } else {
                None
            };
            let nb = not_before.filter(|&t| t <= leased_ms);
            [
                Some(created_at),
                reset,
                board_woke,
                prior_ended,
                waking_after_prior,
                nb,
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(created_at)
        }
        RunKind::Triage => {
            let reset: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND at <= ?2 \
                       AND (type = 'task_released' \
                            OR (type = 'task_updated' \
                                AND (json_extract(payload, '$.to') = 'open' \
                                     OR (json_type(payload, '$.fields') = 'array' \
                                         AND EXISTS ( \
                                             SELECT 1 FROM json_each(payload, '$.fields') \
                                             WHERE (value = 'cooled_at' \
                                                    AND json_extract(payload, '$.cooled_at') IS NULL) \
                                                OR (value = 'not_before' \
                                                    AND json_extract(payload, '$.not_before') IS NULL) \
                                                OR (value = 'wait_for_device' \
                                                    AND json_extract(payload, '$.wait_for_device') IS NULL) \
                                         )))))",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let board_woke = match board_woke_override {
                Some(precomputed) => precomputed,
                None => board_worker_wake_ms(cx, &board, leased_ms)?,
            };
            let blocker_done: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(e.at) FROM task_blockers b \
                     JOIN events e ON e.task = b.blocker AND e.type = 'task_done' \
                     WHERE b.task = ?1 AND e.at <= ?2",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let prior_ended = prior_terminal_run_ended_ms(
                cx,
                task_id,
                RunKind::Triage,
                leased_ms,
                exclude_run_id,
            )?;
            let waking_after_prior = if let Some(prior_end) = prior_ended {
                let event_wake: Option<i64> = cx
                    .db
                    .prepare_cached(
                        "SELECT MAX(at) FROM events \
                         WHERE task = ?1 AND at > ?2 AND at <= ?3 \
                           AND ((type = 'note_added' \
                                 AND json_extract(payload, '$.triage_hold_run') IS NULL) \
                                OR type IN ('evidence_added', 'ask_answered') \
                                OR (type = 'task_updated' \
                                    AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]'))",
                    )?
                    .query_row(params![task_id.as_str(), prior_end, leased_ms], |r| {
                        r.get(0)
                    })?;
                let reported_wake: Option<i64> = cx
                    .db
                    .prepare_cached(
                        "SELECT last_reported_at FROM feedback \
                         WHERE task = ?1 AND last_reported_at > ?2 AND last_reported_at <= ?3",
                    )?
                    .query_row(params![task_id.as_str(), prior_end, leased_ms], |r| {
                        r.get(0)
                    })
                    .optional()?;
                event_wake.max(reported_wake)
            } else {
                None
            };
            let nb = not_before.filter(|&t| t <= leased_ms);
            let task_ready = task_ready_at.filter(|&t| t <= leased_ms);
            [
                Some(created_at),
                task_ready,
                reset,
                board_woke,
                blocker_done,
                prior_ended,
                waking_after_prior,
                nb,
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(created_at)
        }
        RunKind::Goal => {
            let task_done_at: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND type = 'task_done' AND at <= ?2",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let board_woke = match board_woke_override {
                Some(precomputed) => precomputed,
                None => board_worker_wake_ms(cx, &board, leased_ms)?,
            };
            let prior_ended: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(COALESCE(ended_at, updated_at)) FROM runs \
                     WHERE (task_id = ?1 OR board = ?2) AND kind = 'goal' \
                       AND state IN ('succeeded', 'orphaned', 'failed', 'preempted', 'cancelled') \
                       AND COALESCE(ended_at, updated_at) <= ?3 \
                       AND (?4 IS NULL OR id != ?4)",
                )?
                .query_row(
                    params![
                        task_id.as_str(),
                        board.as_str(),
                        leased_ms,
                        exclude_run_id.map(RunId::as_str)
                    ],
                    |r| r.get(0),
                )?;
            [
                Some(task_done_at.unwrap_or(created_at)),
                board_woke,
                prior_ended,
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(created_at)
        }
        RunKind::Housekeeping => {
            let latest_event: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) FROM events \
                     WHERE task = ?1 AND at <= ?2 \
                       AND type IN ('ask_answered', 'task_updated', 'task_claimed')",
                )?
                .query_row(params![task_id.as_str(), leased_ms], |r| r.get(0))?;
            let idle_grace_ready: Option<i64> = cx
                .db
                .prepare_cached(
                    "SELECT MAX(at) + ?3 FROM events \
                     WHERE task = ?1 AND type = 'task_updated' \
                       AND json_extract(payload, '$.idle_doing') IS NOT NULL \
                       AND at + ?3 <= ?2",
                )?
                .query_row(
                    params![
                        task_id.as_str(),
                        leased_ms,
                        crate::ops::dispatch::RELEASE_GRACE_MS
                    ],
                    |r| r.get(0),
                )?;
            let board_woke = match board_woke_override {
                Some(precomputed) => precomputed,
                None => board_worker_wake_ms(cx, &board, leased_ms)?,
            };
            let prior_ended = prior_terminal_run_ended_ms(
                cx,
                task_id,
                RunKind::Housekeeping,
                leased_ms,
                exclude_run_id,
            )?;
            [
                Some(created_at),
                latest_event,
                idle_grace_ready,
                board_woke,
                prior_ended,
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(created_at)
        }
        RunKind::Curate | RunKind::Command | RunKind::Interactive | RunKind::Unknown => created_at,
    };
    Ok(Some(ready.min(leased_ms)))
}

/// Keeps an active `origin = 'interactive'` `Run`'s `task_id` (and `board`) in sync with
/// `agent`'s current `doing` task whenever tasks are claimed, updated, released, or done.
pub(crate) fn sync_agent_doing_task(cx: &Ctx<'_>, agent: &AgentId) -> Result<()> {
    if !agent.source().tracks_interactive_run() {
        return Ok(());
    }
    let Some(run_id) = active_interactive_run_for_agent(cx, agent)? else {
        return Ok(());
    };
    let doing = doing_task_for_agent(cx, agent)?;
    let now = cx.now_ms();
    match doing {
        Some((task_id, board)) => {
            cx.db.execute(
                "UPDATE runs SET task_id = ?2, board = ?3, updated_at = ?4 \
                 WHERE id = ?1 AND (task_id IS NOT ?2 OR board IS NOT ?3)",
                params![run_id.as_str(), task_id.as_str(), board.as_str(), now],
            )?;
        }
        None => {
            cx.db.execute(
                "UPDATE runs SET task_id = NULL, updated_at = ?2 \
                 WHERE id = ?1 AND task_id IS NOT NULL",
                params![run_id.as_str(), now],
            )?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Live run events (`POST/GET /v1/runs/{id}/events`), steering (`POST /v1/runs/{id}/steer`),
// cancellation (`POST /v1/runs/{id}/cancel`), and retention pruning.

fn run_event_row(r: &Row<'_>) -> rusqlite::Result<RunEventRecord> {
    Ok(RunEventRecord {
        run_id: parse_id(&r.get::<_, String>(0)?)?,
        seq: r.get(1)?,
        at: ts(r.get(2)?),
        kind: parse_enum(&r.get::<_, String>(3)?)?,
        summary: r.get(4)?,
        meta: r
            .get::<_, Option<String>>(5)?
            .map(|s| parse_json(&s))
            .transpose()?,
    })
}

/// Validates `POST /v1/runs/{id}/events` at the API boundary.
pub(crate) fn validate_push_events(req: PushRunEvents) -> Result<PushRunEvents> {
    if req.events.len() > RUN_EVENTS_BATCH_MAX {
        return Err(invalid(
            format!(
                "events batch has {} entries; the limit is {RUN_EVENTS_BATCH_MAX}",
                req.events.len()
            ),
            format!("send at most {RUN_EVENTS_BATCH_MAX} events per request"),
        ));
    }
    for (idx, ev) in req.events.iter().enumerate() {
        if ev.seq <= 0 {
            return Err(invalid(
                format!("events[{idx}].seq={} must be positive", ev.seq),
                "send positive monotonic sequence numbers starting at 1",
            ));
        }
        if ev.kind == RunEventKind::Unknown {
            return Err(invalid(
                format!("events[{idx}].kind is unknown"),
                "send kind as phase, tool, note, message, pr, error, cancelled or done",
            ));
        }
        check_line("summary", &ev.summary, RUN_EVENT_SUMMARY_CHARS_MAX)?;
        if let Some(meta) = &ev.meta {
            let len = serde_json::to_string(meta)
                .map(|s| s.len())
                .unwrap_or(usize::MAX);
            if len > RUN_EVENT_META_BYTES_MAX {
                return Err(invalid(
                    format!(
                        "events[{idx}].meta is {len} bytes; the limit is {RUN_EVENT_META_BYTES_MAX}"
                    ),
                    "keep live event metadata compact and archive large payloads in the full transcript",
                ));
            }
        }
    }
    Ok(req)
}

/// Appends a batch of structured live events to `run_events`, atomically prunes oldest rows
/// beyond [`RUN_EVENTS_CAP`] (200) per run in the same `BEGIN IMMEDIATE` transaction, and
/// queues retained newly inserted records for post-commit SSE broadcast.
pub(crate) fn push_events(
    cx: &mut Ctx<'_>,
    id: &RunId,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
    mut req: PushRunEvents,
) -> Result<Vec<RunEventRecord>> {
    let run = get(cx, id)?;
    if !by_user && caller_device != Some(&run.device) {
        return Err(forbidden(
            format!("run {id} belongs to device {}", run.device),
            format!(
                "only device {} or the user may push live events for run {id}",
                run.device
            ),
        ));
    }
    if !by_user
        && let Some(agent) = caller_agent
        && agent.dispatch_device().as_ref() != Some(&run.device)
        && run.agent_id.as_ref() != Some(agent)
    {
        return Err(forbidden(
            format!(
                "agent {agent} cannot push events for run {id} on device {}",
                run.device
            ),
            format!(
                "only the user, device {}'s daemon (dispatch:{}), or the run's own agent may push events",
                run.device, run.device
            ),
        ));
    }
    if req.events.is_empty() {
        return Ok(Vec::new());
    }

    req.events.sort_by_key(|e| e.seq);
    let mut inserted = Vec::new();
    for ev in req.events {
        let at_ts = ev.at.map(crate::clock::truncate).unwrap_or(cx.now);
        let meta_json = ev
            .meta
            .as_ref()
            .map(|v| serde_json::to_string(v).expect("run event meta serializes"));
        let changed = cx.db.execute(
            "INSERT INTO run_events (run_id, seq, at, kind, summary, meta_json) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT(run_id, seq) DO NOTHING",
            params![
                id.as_str(),
                ev.seq,
                at_ts.timestamp_millis(),
                enum_str(&ev.kind),
                ev.summary,
                meta_json,
            ],
        )?;
        if changed > 0 {
            inserted.push(RunEventRecord {
                run_id: id.clone(),
                seq: ev.seq,
                at: at_ts,
                kind: ev.kind,
                summary: ev.summary,
                meta: ev.meta,
            });
        }
    }

    // Enforce bounded cap of latest `RUN_EVENTS_CAP` (200) events per run atomically.
    cx.db.execute(
        "DELETE FROM run_events \
         WHERE run_id = ?1 \
           AND seq NOT IN ( \
               SELECT seq FROM run_events \
               WHERE run_id = ?1 \
               ORDER BY seq DESC \
               LIMIT ?2 \
           )",
        params![id.as_str(), RUN_EVENTS_CAP as i64],
    )?;

    if !inserted.is_empty() {
        let min_kept: Option<i64> = cx.db.query_row(
            "SELECT MIN(seq) FROM run_events WHERE run_id = ?1",
            [id.as_str()],
            |r| r.get(0),
        )?;
        if let Some(min_seq) = min_kept {
            inserted.retain(|ev| ev.seq >= min_seq);
        } else {
            inserted.clear();
        }
        cx.broadcast_run_events(inserted.clone());
    }
    Ok(inserted)
}

/// Reads stored live events for `id`, oldest first.
///
/// When `after_seq` is `Some(seq)`, returns up to `limit` events with `seq > seq` in ascending
/// `seq` order (forward pagination / SSE backlog). When `after_seq` is `None`, returns the newest
/// `limit` retained events in ascending `seq` order.
pub(crate) fn list_events(
    cx: &Ctx<'_>,
    id: &RunId,
    after_seq: Option<i64>,
    limit: u32,
) -> Result<Vec<RunEventRecord>> {
    let limit = i64::from(limit.clamp(1, RUN_EVENTS_LIMIT_MAX));
    let events = match after_seq {
        Some(after_seq) => cx
            .db
            .prepare_cached(
                "SELECT run_id, seq, at, kind, summary, meta_json \
                 FROM run_events \
                 WHERE run_id = ?1 AND seq > ?2 \
                 ORDER BY seq ASC \
                 LIMIT ?3",
            )?
            .query_map(params![id.as_str(), after_seq, limit], run_event_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?,
        None => {
            let mut tail = cx
                .db
                .prepare_cached(
                    "SELECT run_id, seq, at, kind, summary, meta_json \
                     FROM run_events \
                     WHERE run_id = ?1 \
                     ORDER BY seq DESC \
                     LIMIT ?2",
                )?
                .query_map(params![id.as_str(), limit], run_event_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tail.reverse();
            tail
        }
    };
    Ok(events)
}

/// Validates `POST /v1/runs/{id}/steer` at the API boundary.
pub(crate) fn validate_steer(req: SteerRunRequest) -> Result<SteerRunRequest> {
    if req.message.trim().is_empty() {
        return Err(invalid(
            "message is empty",
            "send a non-empty steering message",
        ));
    }
    check_text("message", &req.message, RUN_STEER_MESSAGE_CHARS_MAX)?;
    Ok(req)
}

/// Verifies caller authorization for steering, cancelling, or updating `run`: allowed for the user
/// (`--user` token or browser login), the run's owning device daemon (no `X-Board-Agent` or
/// `dispatch:<run.device>`), or (for `interactive` runs) the run's own agent on that device.
fn authorize_run_control(
    run: &Run,
    action: &str,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
) -> Result<()> {
    if by_user {
        return Ok(());
    }
    if caller_device != Some(&run.device) {
        return Err(forbidden(
            format!("run {} belongs to device {}", run.id, run.device),
            format!(
                "only the user or device {} may {action} run {}",
                run.device, run.id
            ),
        ));
    }
    if let Some(agent) = caller_agent {
        let is_own_dispatch = agent.dispatch_device().as_ref() == Some(&run.device);
        let is_own_interactive =
            run.origin == RunOrigin::Interactive && run.agent_id.as_ref() == Some(agent);
        if !is_own_dispatch && !is_own_interactive {
            let next = if run.origin == RunOrigin::Interactive {
                format!(
                    "only the user, device {}'s daemon (dispatch:{}), or the run's own agent may {action} this interactive run",
                    run.device, run.device
                )
            } else {
                format!(
                    "only the user or device {}'s daemon (dispatch:{}) may {action} this run",
                    run.device, run.device
                )
            };
            return Err(forbidden(
                format!(
                    "agent {agent} cannot {action} run {} on device {}",
                    run.id, run.device
                ),
                next,
            ));
        }
    }
    Ok(())
}

/// Enqueues a `kind = "steer"` sticky wake targeting the active run's device and writes a
/// Trail Rule `run_steered` event (`POST /v1/runs/{id}/steer`).
pub(crate) fn steer(
    cx: &mut Ctx<'_>,
    id: &RunId,
    actor: &str,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
    req: SteerRunRequest,
) -> Result<SteerRunResponse> {
    let run = get(cx, id)?;
    authorize_run_control(&run, "steer", caller_device, caller_agent, by_user)?;
    if !run.state.is_live() {
        return Err(bad_transition(
            format!("cannot steer run {id} in state {}", state_str(run.state)),
            "only active runs (leased, starting, running, waiting_external) can be steered",
        ));
    }
    let now = cx.now_ms();
    let wake_payload = serde_json::json!({
        "run_id": run.id,
        "board": run.board,
        "task_id": run.task_id,
        "message": req.message,
        "actor": actor,
    });
    cx.db.execute(
        "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
         VALUES (?1, ?2, ?3, 'steer', ?4, ?5)",
        params![
            run.id.as_str(),
            run.agent_id.as_ref().map(AgentId::as_str),
            run.device.as_str(),
            wake_payload.to_string(),
            now,
        ],
    )?;
    let wake_id = cx.db.last_insert_rowid();

    let mut event_payload = serde_json::json!({
        "run_id": run.id,
        "wake_id": wake_id,
        "kind": run.kind,
        "device": run.device,
        "state": run.state,
        "message": req.message,
    });
    if let Some(ref agent) = run.agent_id {
        event_payload["agent_id"] = serde_json::json!(agent);
    }
    cx.emit(
        run.board.as_ref(),
        actor,
        EventType::RunSteered,
        run.task_id.as_ref(),
        event_payload,
    )?;

    Ok(SteerRunResponse {
        wake_id,
        run_id: run.id,
        device: run.device,
    })
}

/// Validates `POST /v1/runs/{id}/cancel` at the API boundary.
pub(crate) fn validate_cancel(req: CancelRunRequest) -> Result<CancelRunRequest> {
    if let Some(ref reason) = req.reason {
        if reason.trim().is_empty() {
            return Err(invalid(
                "reason is empty",
                "omit reason or send a non-empty cancellation reason",
            ));
        }
        check_text("reason", reason, RUN_CANCEL_REASON_CHARS_MAX)?;
    }
    Ok(req)
}

/// Cancels a non-terminal run (`POST /v1/runs/{id}/cancel`):
/// - `queued` runs transition immediately to `cancelled` (releasing any `conflict_locks`,
///   expiring pending `sticky_wakes`, and recording `run_outcomes`);
/// - active (`leased | starting | running | waiting_external`) runs enqueue a `kind = "cancel"`
///   sticky wake targeting `run.device`.
///
/// Both paths emit a Trail Rule `run_cancelled` event carrying `actor` and `reason`.
pub(crate) fn cancel(
    cx: &mut Ctx<'_>,
    id: &RunId,
    actor: &str,
    caller_device: Option<&DeviceName>,
    caller_agent: Option<&AgentId>,
    by_user: bool,
    req: CancelRunRequest,
) -> Result<CancelRunResponse> {
    let run = get(cx, id)?;
    authorize_run_control(&run, "cancel", caller_device, caller_agent, by_user)?;
    if !run.state.is_active() {
        return Err(bad_transition(
            format!(
                "run {id} is already in state {} and cannot be cancelled",
                state_str(run.state)
            ),
            "only queued or active runs can be cancelled",
        ));
    }
    let now = cx.now_ms();
    let reason = req
        .reason
        .unwrap_or_else(|| format!("cancelled by {actor}"));

    if run.state == RunState::Queued
        || (run.kind == RunKind::Merge && run.state == RunState::WaitingExternal)
    {
        let released_locks = release_conflict_locks(cx, id)?;
        let expired_wakes = expire_run_wakes(cx, id, now)?;
        cx.db.execute(
            "UPDATE runs SET state = 'cancelled', lease_expires_at = NULL, reason = ?3, \
             ended_at = COALESCE(ended_at, ?2), updated_at = ?2 WHERE id = ?1",
            params![id.as_str(), now, &reason],
        )?;
        record_run_outcome(cx, id)?;
        let mut payload = serde_json::json!({
            "run_id": run.id,
            "kind": run.kind,
            "device": run.device,
            "from": run.state,
            "to": RunState::Cancelled,
            "reason": reason,
        });
        if !released_locks.is_empty() {
            payload["released_locks"] = serde_json::json!(released_locks);
        }
        if !expired_wakes.is_empty() {
            payload["expired_wakes"] = serde_json::json!(expired_wakes);
        }
        cx.emit(
            run.board.as_ref(),
            actor,
            EventType::RunCancelled,
            run.task_id.as_ref(),
            payload,
        )?;
        return Ok(CancelRunResponse {
            run_id: run.id,
            device: run.device,
            state: RunState::Cancelled,
            wake_id: None,
        });
    }

    let wake_payload = serde_json::json!({
        "run_id": run.id,
        "board": run.board,
        "task_id": run.task_id,
        "reason": reason,
        "actor": actor,
    });
    cx.db.execute(
        "INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
         VALUES (?1, ?2, ?3, 'cancel', ?4, ?5)",
        params![
            run.id.as_str(),
            run.agent_id.as_ref().map(AgentId::as_str),
            run.device.as_str(),
            wake_payload.to_string(),
            now,
        ],
    )?;
    let wake_id = cx.db.last_insert_rowid();
    cx.db.execute(
        "UPDATE runs SET reason = ?2, updated_at = ?3 WHERE id = ?1",
        params![id.as_str(), &reason, now],
    )?;

    let mut payload = serde_json::json!({
        "run_id": run.id,
        "wake_id": wake_id,
        "kind": run.kind,
        "device": run.device,
        "state": run.state,
        "status": "cancel_requested",
        "reason": reason,
    });
    if let Some(ref agent) = run.agent_id {
        payload["agent_id"] = serde_json::json!(agent);
    }
    if let Some(ref branch) = run.worktree_branch {
        payload["worktree_branch"] = serde_json::json!(branch);
    }
    cx.emit(
        run.board.as_ref(),
        actor,
        EventType::RunCancelled,
        run.task_id.as_ref(),
        payload,
    )?;

    Ok(CancelRunResponse {
        run_id: run.id,
        device: run.device,
        state: run.state,
        wake_id: Some(wake_id),
    })
}

/// SQL for [`prune_run_events`]: drives from distinct `run_id` values still present in
/// `run_events` (covering PK scan) and probes `runs` by primary key instead of scanning
/// the entire `runs` table every minute.
pub(crate) const PRUNE_RUN_EVENTS_SQL: &str = "\
    DELETE FROM run_events \
    WHERE run_id IN ( \
        SELECT re.run_id \
        FROM (SELECT DISTINCT run_id FROM run_events) re \
        JOIN runs r ON r.id = re.run_id \
        WHERE r.state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
          AND ( \
              (r.transcript_uri IS NOT NULL AND COALESCE(r.updated_at, r.ended_at, r.created_at) <= ?1) \
              OR COALESCE(r.ended_at, r.updated_at, r.created_at) <= ?2 \
          ) \
    )";

/// Prunes `run_events` for terminal runs older than retention (7 days after `ended_at`), or
/// once `transcript_uri` has been recorded and the 1-hour grace period has elapsed.
pub(crate) fn prune_run_events(cx: &Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let archived_cutoff = now.saturating_sub(RUN_EVENTS_ARCHIVED_GRACE_MS);
    let retention_cutoff = now.saturating_sub(RUN_EVENTS_RETENTION_MS);
    let removed = cx
        .db
        .prepare_cached(PRUNE_RUN_EVENTS_SQL)?
        .execute(params![archived_cutoff, retention_cutoff])?;
    Ok(removed)
}
