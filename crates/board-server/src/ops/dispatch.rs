//! Atomic pull-based scheduler (`POST /v1/dispatch/claim`):
//! Kueue-style Admission, Kubernetes Filter/Taints, Slurm Multifactor Score/Fair-Share/Backfill,
//! fleet-wide `conflict_keys`, and 3-minute renewable `Run` leases split across a read-only
//! enumeration/filtering phase (`prepare_claim`) and a brief `BEGIN IMMEDIATE` revalidation +
//! grant transaction (`commit_claim`).

use std::collections::{BTreeMap, HashMap, HashSet};

use board_proto::{
    AgentId, Board, BoardKind, BoardSlug, ClaimedRun, ConflictKeySpec, DETERMINISTIC_RUNNER,
    DISPATCH_MAX_CLAIMS_DEFAULT, DISPATCH_MAX_CLAIMS_LIMIT, DeployMode, DeviceEntry,
    DeviceMemorySnapshot, DeviceName, DeviceRole, DeviceStatus, DispatchClaimRequest,
    DispatchClaimResponse, DispatchHoldReason, DispatchHoldSummary, EventType,
    GIT_CLONE_CAPABILITY, GIT_CLONE_ON_DEMAND_FEATURE, HousekeepingAction, JudgeKind,
    LEGACY_USAGE_ACCOUNT, LEGACY_USAGE_PROVIDER, Note, NoteKind, Priority, ResourceWeight, Run,
    RunId, RunKind, RunOrigin, RunState, SchedulerPolicy, SchedulerWeights, ScoreBreakdown, Taint,
    TaintEffect, TaintToleration, Task, TaskAffinity, TaskId, TaskOrigin, TaskSize, Timestamp,
    Usage, W_AGE_MAX,
};
use chrono::DateTime;
use rusqlite::{OptionalExtension, named_params, params};

use crate::db::{
    Ctx, enum_str, live_sql, parse_enum, parse_id, parse_json, proposal_sql, ready_sql, ts,
};
use crate::error::{Result, invalid};
use crate::ops::devices::{
    check_token_list, get_active_entry,
    list_entries_with_free_updated as list_device_entries_with_free_updated,
    validate_memory_snapshot,
};
use crate::ops::expires;
use crate::ops::judges::LIVE as LIVE_JUDGE;
use crate::ops::runs::{
    RUN_COLUMNS, ReviewVerdict, acquire_conflict_locks, after_merge_ready_at,
    extract_after_merge_checks, get as get_run, has_after_merge_checks,
    has_det_after_merge_fallback_note, is_standard_upgrade_deploy_pass, new_run_id, review_verdict,
    run_row, standing_review_pass_for_task,
};
use crate::ops::tasks::{ENTERED_DOING, LAST_RUN, delegate_at_work};
use crate::ops::usage::{get_bucket, validate_bucket_key};
use crate::store::{list_active_boards_uncounted, load_tasks};
use crate::text::normalize_repo;

/// Maximum active judges allowed per board at once.
const JUDGES_AT_ONCE: usize = 2;
/// Maximum active verdict judges allowed across all off-autopilot boards together.
const HOME_VERDICTS_AT_ONCE: usize = 2;
/// Maximum proposals in one verdict batch or feedback items in one triage batch.
const JUDGE_TASKS_AT_ONCE: usize = 5;
/// Exponential backoff (5m -> 15m -> 60m) after consecutive no-op managed `RunKind::Triage`
/// runs that exit `succeeded` without resolving or mutating the feedback task.
const TRIAGE_NOOP_BACKOFF_MS: [i64; 3] = [5 * 60 * 1000, 15 * 60 * 1000, 60 * 60 * 1000];
/// Consecutive no-op succeeded managed `RunKind::Triage` runs after which the server holds
/// the feedback task and writes a single Trail Rule note (initial run + 3 backoff retries).
const TRIAGE_NOOP_MAX_CONSECUTIVE: usize = TRIAGE_NOOP_BACKOFF_MS.len() + 1;
/// Grace period after the server's repeat `idle_doing` notice before housekeeping releases.
pub(crate) const RELEASE_GRACE_MS: i64 = 5 * 60 * 1000;
/// Per-task merge cooldown floor after a deferred merge run whose checks failed (5 minutes).
const MERGE_COOLDOWN_CHECKS_FAILED_MS: i64 = 300 * 1000;
/// Exponential per-task merge backoff for consecutive generic `deferred`/`noop` polls:
/// 1m -> 3m -> 5m -> 10m -> 15m -> 15m -> 30m -> 30m -> 60m -> 120m (caps at 2h).
/// Polls 1-3 preserve fast 1m/3m/5m checks; polls 4-8 cover 20-90m CI/deploy windows;
/// polls 9-10 back off to 1h-2h so even a 24h stall stays strictly below 20 polls
/// (real task activity or a new PR head SHA clears/resets cooldown immediately).
const MERGE_COOLDOWN_DEFERRED_BACKOFF_MS: [i64; 10] = [
    60 * 1000,
    180 * 1000,
    300 * 1000,
    600 * 1000,
    900 * 1000,
    900 * 1000,
    1800 * 1000,
    1800 * 1000,
    3600 * 1000,
    7200 * 1000,
];
/// Adaptive backoff for a repo's active serialized pre-merge head while sibling PRs are
/// queued behind it (up to [`ACTIVE_MERGE_HEAD_MAX_WAIT_MS`], 25m): keeps 60s polling for
/// the first 3 polls (catching fast CI repos promptly), then backs off 2m -> 3m -> 5m -> 10m
/// so 16-31m CI waits stay around 8-9 polls instead of 25+.
const MERGE_COOLDOWN_ACTIVE_HEAD_BACKOFF_MS: [i64; 7] = [
    60 * 1000,
    60 * 1000,
    60 * 1000,
    120 * 1000,
    180 * 1000,
    300 * 1000,
    600 * 1000,
];
/// Bounded exponential backoff (15s -> 30s -> 60s -> 300s -> 600s -> 1800s -> 3600s) when
/// GitHub transiently returns `UNKNOWN` mergeability right after a push or sibling
/// base-branch merge: fast enough on the first 1-3 polls to avoid backoff inversion behind
/// lower-priority PRs, while backing off cleanly if `UNKNOWN` persists.
const MERGE_COOLDOWN_COMPUTING_MERGEABLE_MS: [i64; 7] = [
    15 * 1000,
    30 * 1000,
    60 * 1000,
    300 * 1000,
    600 * 1000,
    1800 * 1000,
    3600 * 1000,
];
/// Extra grace headroom (15 minutes) added on top of a `waiting_external` merge run's
/// backoff cooldown when sizing its wait lease so `sweep_expired` never orphans a healthy
/// long-backoff run before its next scheduled poll.
const MERGE_WAIT_LEASE_GRACE_MS: i64 = 15 * 60 * 1000;
/// Deferred outcome reason emitted by `advance_pr` when `MergeState::Unknown` persists.
const MERGE_REASON_COMPUTING_MERGEABILITY: &str = "waiting for GitHub to compute PR mergeability";
/// Deferred outcome reason emitted by `advance_pr` when `gh pr merge` reports a merge is
/// already in progress on GitHub and the immediate re-read still sees the PR open.
const MERGE_REASON_ALREADY_IN_PROGRESS: &str =
    "merge already in progress on GitHub; waiting for merged state";
/// Maximum time (25 minutes) a `branch_updated` pre-merge run in `waiting_external` may hold
/// its repo's single-file pre-merge queue before sibling PRs are allowed to advance.
const ACTIVE_MERGE_HEAD_MAX_WAIT_MS: i64 = 25 * 60 * 1000;
/// Per-task merge cooldown after a failed merge run (120 seconds).
const MERGE_COOLDOWN_FAILED_MS: i64 = 120 * 1000;
/// Maximum running duration (ms) for a failed pull-dispatched LLM run to count as a fast
/// spawn failure (matching `ops::pathology::FAST_SPAWN_FAIL_MS`, 30 seconds).
const LLM_FAST_SPAWN_FAIL_MS: i64 = 30 * 1000;
/// Exponential per-`(device, runner, kind, subject)` backoff after consecutive fast spawn
/// failures on pull-dispatched LLM runs: 30s -> 60s -> 120s -> 300s.
const LLM_SPAWN_FAIL_BACKOFF_MS: [i64; 4] = [30 * 1000, 60 * 1000, 120 * 1000, 300 * 1000];
/// Maximum gap (ms) between consecutive fast spawn failures counted toward one backoff streak
/// (1 hour, matching `ops::pathology::ROLLING_HOUR_MS`).
const LLM_SPAWN_FAIL_STREAK_GAP_MS: i64 = 3_600_000;
/// Grace window before dispatching a pre-merge `Review` on a task with no PR URL or `pr: none`
/// note yet (15 minutes).
const REVIEW_PR_FALLBACK_GRACE_MS: i64 = 15 * 60 * 1000;
/// Default per-task poll cooldown (60 seconds) after a pull-dispatched pre-merge `Review`
/// run was deterministically deferred at $0 (`review_ci_pending`, `review_branch_updated`,
/// or `review_pr_wait`).
const REVIEW_DEFER_DEFAULT_COOLDOWN_MS: i64 = 60 * 1000;
/// Adaptive server-side backoff ladder for consecutive trailing $0 pre-review deferral runs
/// on the same `(task_id, status, head_oid)`: 60s -> 120s -> 180s -> 300s.
const REVIEW_DEFER_BACKOFF_MS: [i64; 4] = [60 * 1000, 120 * 1000, 180 * 1000, 300 * 1000];
/// Bounds (1s..=300s) on the `defer_secs` hint carried by a deferred pre-review `outcome`.
const REVIEW_DEFER_COOLDOWN_MIN_MS: i64 = 1_000;
const REVIEW_DEFER_COOLDOWN_MAX_MS: i64 = 300 * 1000;
/// Maximum number of extracted likely paths tracked per worker candidate.
const MAX_LIKELY_PATHS_PER_TASK: usize = 50;
/// Maximum number of auto-derived repo-relative path `conflict_keys` attached to an open
/// worker candidate when `explicit_conflict_keys` is empty.
const MAX_DERIVED_PATH_CONFLICT_KEYS: usize = 16;
/// Maximum Frontier rank (`1..=3`) treated as top-ranked for hot-file reservation and
/// `lease_overlap` age-out anti-starvation (alongside `expedited` and `Priority::P1`).
const HOT_FILE_PRIORITY_MAX_RANK: u32 = 3;
/// Maximum continuous wait (30 minutes) a top-ranked worker (`expedited`, `Priority::P1`, or
/// Frontier `rank <= 3`) may be held by heuristic active-lease `lease_overlap` before the soft
/// pre-dispatch hold ages out so the worker's hunk-level overlap check can decide.
const LEASE_OVERLAP_AGE_OUT_MS: i64 = 30 * 60 * 1000;
/// Lookback window (4 hours) for locating the start of an active `lease_overlap` hold episode
/// in `scheduler_holds` (bounded by the task's latest managed run activity so each new attempt
/// starts a fresh timer).
const LEASE_OVERLAP_HOLD_WINDOW_MS: i64 = 4 * 3_600_000;
/// Grace window (5 minutes) after a worker reopens a task (`doing -> open`) to associate a
/// follow-up lease-yield note authored by the yielding worker with that yield.
const LEASE_YIELD_NOTE_GRACE_MS: i64 = 5 * 60 * 1000;
/// Marker in `scheduler_holds.detail` distinguishing hot-file reservation holds from direct
/// active-lease overlaps so reservation holds never prematurely age out a waiting task once the
/// higher-ranked task starts.
const LEASE_OVERLAP_RESERVED_MARKER: &str = "reserved for higher-ranked waiting task";
/// Marker in `scheduler_holds.detail` distinguishing post-yield suppression holds (a worker
/// already booted and yielded back to `open` due to an overlapping lease) from soft heuristic
/// overlaps so yield-loop suppression is never bypassed by heuristic age-out.
const LEASE_OVERLAP_YIELD_SUPPRESSED_MARKER: &str = "suppressed after lease-overlap yield";
/// Fallback re-dispatch cooldown (3 minutes) when a managed worker exits cleanly
/// (`state = 'succeeded'`) having returned its task to `open` with zero commits and no
/// explicit active lease was matched for post-yield suppression. Prevents tight-loop
/// paid-run respawns while still retrying promptly after transient yields.
const WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MS: i64 = 3 * 60 * 1000;
/// Marker in `scheduler_holds.detail` for zero-commit worker yield cooldown holds.
const WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER: &str =
    "cooling down after zero-commit worker yield";
/// Marker written by the daemon's empty-worktree cleanup note when a worker exits with zero
/// commits.
const WORKER_STOPPED_WITHOUT_COMMITS_MARKER: &str = "worker stopped without commits";
/// Rolling fair-share consumption window (24 hours).
const FAIR_SHARE_WINDOW_MS: i64 = 24 * 3_600_000;
/// Bounds matching `ops::devices`.
const DEVICE_UNITS_MAX: u32 = 10_000;
const DEVICE_RUNNERS_MAX: usize = 32;
const DEVICE_CAPABILITIES_MAX: usize = 64;
const DEVICE_REPOS_MAX: usize = 200;

/// Minimum ranked Up Next Frontier size before triggering a frontier-refill `Curate` pass.
const CURATE_FRONTIER_MIN: usize = 10;
/// Open uncooled task count threshold that qualifies a board as having work to curate.
const CURATE_OPEN_TASKS_MIN: usize = 10;
/// Minimum cooldown between frontier-refill (or retry) `Curate` runs on one board (1 hour).
const CURATE_REFILL_COOLDOWN_MS: i64 = 3_600_000;
/// Maximum pending proposals pre-packed into a single `Curate` pass (matches
/// `crates/board/src/daemon/prepack.rs::MAX_CURATE_PROPOSALS`). When an idle board still
/// exceeds this count after a productive `Curate` pass, an early follow-up pass is allowed
/// after [`CURATE_REFILL_COOLDOWN_MS`].
const MAX_CURATE_PROPOSALS: usize = 15;
/// Report count threshold that fast-lanes a pending proposal to immediate `Verdict`.
const VERDICT_FAST_LANE_REPORTS: u32 = 3;
/// Required device capability for deterministic `deploy/upgrade.sh --yes` after-merge runs
/// (auto-advertised by `board watch` whenever `~/.config/agent-board/upgrade.conf` exists).
const DEPLOY_UPGRADE_CONF_CAPABILITY: &str = "deploy:upgrade-conf";
/// Bounded scoring boost applied to open `Worker` candidates that need rework on an existing
/// draft PR / prior review bounce (`review: fail`, dispatcher `review: void`, or prior worker
/// run + PR URL/evidence). Strictly inside the 5,000-point worker priority band (`2_450.0` >
/// max rank `2_400.0`, and `2_450.0 + 2_500.0 = 4_950.0 < 5_000.0`) so unfinished draft PRs
/// land ahead of fresh tasks of the same priority without ever inverting priority (`P1 > P2 >
/// P3`) or expedited bands.
pub(crate) const WORKER_REWORK_BOOST: f64 = 2_450.0;
/// Minimum elapsed time since a task's PR / review WIP first opened before stale-WIP aging
/// floors its effective scheduling priority at `Priority::P2` (24 hours).
pub(crate) const WIP_AGE_PROMOTE_P2_MS: i64 = 24 * 60 * 60 * 1000;
/// Minimum elapsed time since a task's PR / review WIP first opened before stale-WIP aging
/// floors its effective scheduling priority at `Priority::P1` (48 hours).
pub(crate) const WIP_AGE_PROMOTE_P1_MS: i64 = 48 * 60 * 60 * 1000;

/// Audit record attached to `run_created` / `run_updated` events when stale-WIP aging promoted
/// an open PR / review task's effective scheduling priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WipAgePromotion {
    from: Priority,
    to: Priority,
    wip_since_ms: i64,
    wip_age_ms: i64,
}

/// Escalates a WIP candidate's effective scheduling priority once its PR / review WIP has
/// been open for `>= 24h` (floor `Priority::P2`) or `>= 48h` (floor `Priority::P1`). Never
/// lowers priority and never applies when `wip_since_ms` is `None` (unstarted backlog tasks).
fn apply_wip_age_promotion(
    base: Priority,
    wip_since_ms: Option<i64>,
    now_ms: i64,
) -> (Priority, Option<WipAgePromotion>) {
    let Some(since_ms) = wip_since_ms else {
        return (base, None);
    };
    let wip_age_ms = now_ms.saturating_sub(since_ms);
    let floor = if wip_age_ms >= WIP_AGE_PROMOTE_P1_MS {
        Priority::P1
    } else if wip_age_ms >= WIP_AGE_PROMOTE_P2_MS {
        Priority::P2
    } else {
        return (base, None);
    };
    let promoted = base.min(floor);
    if promoted != base {
        (
            promoted,
            Some(WipAgePromotion {
                from: base,
                to: promoted,
                wip_since_ms: since_ms,
                wip_age_ms,
            }),
        )
    } else {
        (base, None)
    }
}

/// Preferred runner for managed autopilot LLM runs (`Worker`, `Review`, `Verdict`, `Triage`,
/// `Goal`, `Curate`): honors an explicit task-level `preferred_runner` when set, otherwise
/// prefers `"acp"` so devices advertising both `"t3"` and `"acp"` run managed LLM work
/// headlessly while devices without `"acp"` fall back cleanly to `"t3"`.
fn managed_llm_preferred_runner(task_preferred: Option<String>) -> Option<String> {
    task_preferred.or_else(|| Some("acp".to_owned()))
}

/// All managed run kinds eligible for `POST /v1/dispatch/claim`.
const ALL_MANAGED_KINDS: [RunKind; 9] = [
    RunKind::Worker,
    RunKind::Review,
    RunKind::Verdict,
    RunKind::Triage,
    RunKind::Goal,
    RunKind::Curate,
    RunKind::Merge,
    RunKind::Housekeeping,
    RunKind::Command,
];

/// Deduplication window for persisting `scheduler_holds` rows per `(board, task_id, reason)`.
const HOLD_DEDUP_MS: i64 = 3_600_000;
/// Minimum free-capacity ratio advantage (`peer_ratio - req_ratio`) required before the
/// requesting device yields a candidate to an online eligible peer. Strict inequality prevents
/// livelock: the peer(s) achieving the fleet maximum ratio always claim immediately.
const LOAD_SPREAD_RATIO_EPS: f64 = 1e-6;
/// Grace window (75s — past one 60s `reconcile_every` cycle, shorter than 90s
/// `device_stale_secs`) during which a candidate yielded via `load_spread` waits for an online
/// eligible same-tier peer to claim it before the requesting device takes it so work is never
/// stranded.
const PEER_YIELD_GRACE_MS: i64 = 75 * 1000;
/// Short anti-stranding grace window (20s, backed by SSE wakeups) during which a lower-tier
/// runner yields a candidate via `tier_yield` while an online higher-tier peer advertises
/// headroom (`effective_free >= cost_units`) before claiming so work is never stranded.
const TIER_YIELD_GRACE_MS: i64 = 20 * 1000;
/// Window after which an old unclaimed `load_spread` or `tier_yield` hold expires so a later
/// retry starts a fresh grace window instead of bypassing peer yielding forever.
const PEER_YIELD_WINDOW_MS: i64 = 10 * 60 * 1000;

/// Validated `POST /v1/dispatch/claim` input passed to [`prepare_claim`] and [`commit_claim`].
#[derive(Debug, Clone)]
pub(crate) struct ValidatedClaim {
    pub device: DeviceName,
    pub free_units: u32,
    pub memory: Option<DeviceMemorySnapshot>,
    pub runners: Vec<String>,
    pub capabilities: Vec<String>,
    pub repos: Vec<String>,
    pub supported_kinds: Vec<RunKind>,
    pub quota_provider: String,
    pub quota_account: String,
    pub max_claims: u32,
}

/// Validates `POST /v1/dispatch/claim` at the API boundary.
pub(crate) fn validate_claim(req: DispatchClaimRequest) -> Result<ValidatedClaim> {
    if req.free_units > DEVICE_UNITS_MAX {
        return Err(invalid(
            format!("free_units={} is out of range", req.free_units),
            format!("send free_units between 0 and {DEVICE_UNITS_MAX}"),
        ));
    }
    let memory = req.memory.map(validate_memory_snapshot).transpose()?;
    let runners = check_token_list("runners", req.runners, DEVICE_RUNNERS_MAX, 40)?;
    let capabilities = check_token_list(
        "capabilities",
        req.capabilities,
        DEVICE_CAPABILITIES_MAX,
        64,
    )?;
    if req.repos.len() > DEVICE_REPOS_MAX {
        return Err(invalid(
            format!("a claim may advertise at most {DEVICE_REPOS_MAX} repos"),
            format!("send at most {DEVICE_REPOS_MAX} repos"),
        ));
    }
    let mut repos = Vec::new();
    for raw in req.repos {
        let key = normalize_repo(&raw)?;
        if !repos.contains(&key) {
            repos.push(key);
        }
    }
    let mut supported_kinds = Vec::new();
    for kind in req.supported_kinds {
        if kind == RunKind::Unknown {
            return Err(invalid(
                "unknown run kind in supported_kinds",
                "send supported_kinds from worker, review, verdict, triage, goal, curate, merge, housekeeping, command",
            ));
        }
        if kind == RunKind::Interactive {
            return Err(invalid(
                "interactive runs cannot be claimed via dispatch",
                "omit interactive from supported_kinds",
            ));
        }
        if !supported_kinds.contains(&kind) {
            supported_kinds.push(kind);
        }
    }
    if supported_kinds.is_empty() {
        supported_kinds.extend(ALL_MANAGED_KINDS);
    }
    let (quota_provider, quota_account) = match req.quota_bucket {
        Some(bucket) => (
            validate_bucket_key("quota_bucket.provider", &bucket.provider)?,
            validate_bucket_key("quota_bucket.account", &bucket.account)?,
        ),
        None => (
            LEGACY_USAGE_PROVIDER.to_owned(),
            LEGACY_USAGE_ACCOUNT.to_owned(),
        ),
    };
    let max_claims = req
        .max_claims
        .unwrap_or(DISPATCH_MAX_CLAIMS_DEFAULT)
        .clamp(1, DISPATCH_MAX_CLAIMS_LIMIT);

    Ok(ValidatedClaim {
        device: req.device,
        free_units: req.free_units,
        memory,
        runners,
        capabilities,
        repos,
        supported_kinds,
        quota_provider,
        quota_account,
        max_claims,
    })
}

#[derive(Debug, Clone, Default)]
struct LeaseYieldSuppression {
    /// Specific active peer lease IDs that conflicted with this task's `lease_created` (or were
    /// cited as `lease #<id>` in a lease-yield note) during its latest yield attempt.
    conflict_lease_ids: Vec<i64>,
    /// Peer task IDs explicitly named in a lease-yield note written around the latest yield.
    conflict_tasks: Vec<TaskId>,
    /// Timestamp (ms) of the latest yield event/note; `conflict_tasks` only matches peer leases
    /// created at or before this timestamp so releasing/expiring the conflicting lease unblocks
    /// the task immediately even if the peer later starts a new lease.
    yield_at_ms: i64,
    /// Fallback cooldown deadline (ms) when the latest managed worker exited cleanly
    /// (`state = 'succeeded'`) having returned the task to `open` with zero commits and without
    /// identifying any conflicting lease ID or peer task ID.
    zero_commit_cooldown_until_ms: Option<i64>,
}

#[derive(Debug, Clone)]
struct Candidate {
    /// Stable deduplication key within this claim transaction.
    key: String,
    kind: RunKind,
    expedited: bool,
    rework: bool,
    board: BoardSlug,
    task_id: Option<TaskId>,
    tasks: Vec<TaskId>,
    title: String,
    priority: Priority,
    rank: Option<u32>,
    size: Option<TaskSize>,
    report_count: u32,
    blocker_fanout: u32,
    created_at: Timestamp,
    ready_at: Timestamp,
    cost_units: u32,
    weight_tier: ResourceWeight,
    repo: Option<String>,
    needs_local_repo: bool,
    zero_llm: bool,
    requires: Vec<String>,
    /// Candidate/task-level requirements prior to merging `board.requires`. `Some(...)` marks
    /// run kinds that inherit `board.requires` (re-merged in `commit_claim` if the board changes);
    /// `None` marks deterministic board/GitHub control runs (`Merge`, `Housekeeping`).
    base_requires: Option<Vec<String>>,
    tolerations: Vec<TaintToleration>,
    affinity: Option<TaskAffinity>,
    preferred_runner: Option<String>,
    conflict_keys: Vec<ConflictKeySpec>,
    derived_path_conflict_keys: Vec<ConflictKeySpec>,
    explicit_conflict_keys: Vec<ConflictKeySpec>,
    likely_paths: Vec<String>,
    yield_suppression: Option<LeaseYieldSuppression>,
    housekeeping_action: Option<HousekeepingAction>,
    existing_run: Option<(RunId, RunState)>,
    existing_run_updated_at: Option<i64>,
    task_version: Option<i64>,
    read_board_parallel_tasks: Option<u32>,
    is_after_merge: bool,
    verdict_fast_lane: bool,
    wip_age_promotion: Option<WipAgePromotion>,
    required_online_devices: Vec<DeviceName>,
}

/// Precomputed Stage 3b (`llm_spawn_fail_backoff`) result for a specific runner on `req.device`.
struct PrecomputedBackoff {
    runner: String,
    hold: Option<(usize, i64, i64)>,
}

#[derive(Debug, Clone, Copy, Default)]
struct PeerYieldFirstHolds {
    load_spread: Option<i64>,
    tier_yield: Option<i64>,
}

struct PreparedCandidate {
    cand: Candidate,
    spawn_backoff: Option<PrecomputedBackoff>,
    peer_spawn_backoffs: HashSet<DeviceName>,
    peer_yield_first_holds: Option<PeerYieldFirstHolds>,
    first_lease_overlap_hold_at: Option<i64>,
}

struct PreparedReady {
    candidates: Vec<PreparedCandidate>,
    verdict_holds: Vec<VerdictHold>,
    triage_holds: Vec<TriageHold>,
    after_merge_device_holds: Vec<HoldRecord>,
    recent_board_units: HashMap<BoardSlug, u64>,
    total_recent_units: u64,
    read_req_active_managed_units: u32,
    read_review_tasks: HashMap<TaskId, (BoardSlug, i64, DeployMode, bool)>,
    read_max_event_seq: i64,
    checked_peers: HashSet<DeviceName>,
}

enum PreparedPlan {
    Draining,
    Empty,
    Ready(Box<PreparedReady>),
}

/// Output of the read-only scheduling phase ([`prepare_claim`]), handed to [`commit_claim`]
/// inside `BEGIN IMMEDIATE` for strict atomic revalidation and grant.
pub(crate) struct PreparedClaim {
    req: ValidatedClaim,
    plan: PreparedPlan,
}

#[cfg(test)]
impl PreparedClaim {
    pub(crate) fn has_candidate(
        &self,
        kind: RunKind,
        is_after_merge: bool,
        existing_run_id: Option<&str>,
        task_id: &str,
    ) -> bool {
        let PreparedPlan::Ready(ready) = &self.plan else {
            return false;
        };
        ready.candidates.iter().any(|pc| {
            pc.cand.kind == kind
                && pc.cand.is_after_merge == is_after_merge
                && pc.cand.existing_run.as_ref().map(|(id, _)| id.as_str()) == existing_run_id
                && pc.cand.tasks.iter().any(|t| t.as_str() == task_id)
        })
    }

    pub(crate) fn has_board_candidate(&self, kind: RunKind, board: &str) -> bool {
        let PreparedPlan::Ready(ready) = &self.plan else {
            return false;
        };
        ready
            .candidates
            .iter()
            .any(|pc| pc.cand.kind == kind && pc.cand.board.as_str() == board)
    }

    pub(crate) fn merge_candidates_from(&mut self, other: PreparedClaim) {
        let (PreparedPlan::Ready(dst), PreparedPlan::Ready(src)) = (&mut self.plan, other.plan)
        else {
            panic!("both PreparedClaims must be Ready to merge candidates");
        };
        dst.candidates.extend(src.candidates);
    }

    pub(crate) fn rewrite_first_candidate_for_overlap_test(
        &mut self,
        kind: RunKind,
        new_key: &str,
        new_task_id: Option<&str>,
        new_tasks: &[&str],
        clear_conflict_keys: bool,
    ) {
        let PreparedPlan::Ready(ready) = &mut self.plan else {
            panic!("PreparedClaim must be Ready");
        };
        let pc = ready
            .candidates
            .iter_mut()
            .find(|pc| pc.cand.kind == kind)
            .expect("candidate of expected kind must exist");
        pc.cand.key = new_key.to_owned();
        if let Some(tid) = new_task_id {
            pc.cand.task_id = Some(tid.parse().expect("valid task id"));
        }
        if !new_tasks.is_empty() {
            pc.cand.tasks = new_tasks
                .iter()
                .map(|t| t.parse().expect("valid task id"))
                .collect();
        }
        if clear_conflict_keys {
            pc.cand.conflict_keys.clear();
        }
    }
}

struct LiveJudgeRow {
    board: BoardSlug,
    agent: AgentId,
    kind: JudgeKind,
    tasks: Vec<TaskId>,
    running: bool,
}

struct ActiveTaskLease {
    lease_id: Option<i64>,
    glob: String,
    task_id: Option<TaskId>,
    created_at_ms: i64,
    /// True when inserted from a worker granted in an earlier round of this same
    /// `commit_claim` call (never bypassed by `lease_overlap` age-out in the same burst).
    claimed_this_call: bool,
}

/// Live file leases held by active `doing` or `review` tasks (or untagged live leases held by
/// an agent that currently owns a `doing` or `review` task), keyed by normalized repo.
type ActiveTaskLeases = HashMap<String, Vec<ActiveTaskLease>>;

/// Hot file paths reserved within a single dispatch round by strictly higher-scoring
/// top-ranked workers held on `lease_overlap`, keyed by normalized repo -> `(glob, waiter)`.
type ReservedHotPaths = HashMap<String, Vec<(String, Option<TaskId>)>>;

/// Trail Rule metadata attached to a `run_created` event when a top-ranked worker bypasses a
/// heuristic `lease_overlap` hold after waiting past [`LEASE_OVERLAP_AGE_OUT_MS`].
struct LeaseOverlapAgedOut {
    waited_ms: i64,
    path: String,
    active_glob: String,
    holder: String,
}

/// Mutable in-transaction scheduler state updated after each grant in a multi-claim call.
struct SchedulerState {
    boards: HashMap<BoardSlug, Board>,
    /// Tasks currently in `doing` per board.
    doing_tasks_by_board: HashMap<BoardSlug, HashSet<TaskId>>,
    /// Pre-merge tasks currently in `review` per board (for worker review-backlog backpressure).
    review_count_by_board: HashMap<BoardSlug, usize>,
    /// Already-merged tasks in `review` waiting only for post-merge deploy per board.
    deploy_backlog_by_board: HashMap<BoardSlug, usize>,
    /// Active worker runs (`leased | starting | running`) whose `task_id` is not in `doing`
    /// (so `doing.len() + unclaimed_worker_runs` is the exact union count).
    unclaimed_worker_runs_by_board: HashMap<BoardSlug, usize>,
    /// Active judge count (`review | verdict | triage | goal`) per board.
    active_judges_by_board: HashMap<BoardSlug, usize>,
    /// Active off-autopilot verdict judges across all off-autopilot active boards.
    off_autopilot_verdicts: usize,
    /// Current `conflict_locks`: `key -> (holder_count, min_max_holders)`.
    conflict_locks: HashMap<String, (u32, u32)>,
    /// Live file leases held by active `doing` or `review` tasks (and workers claimed earlier
    /// in this multi-claim call), grouped by normalized repo.
    active_task_leases: ActiveTaskLeases,
    /// Recent 24h managed `cost_units` consumed per board (for fair-share).
    recent_board_units: HashMap<BoardSlug, u64>,
    /// Total recent 24h managed `cost_units` across all boards.
    total_recent_units: u64,
    /// Target LLM usage reading for `(quota_provider, quota_account)`.
    usage: Option<Usage>,
}

impl SchedulerState {
    /// Total in-flight workers across active autopilot boards (tasks in `doing` union
    /// unclaimed `leased | starting | running` managed worker runs). Excluding off-autopilot
    /// boards prevents unrelated interactive `doing` tasks from starving throttled autopilot
    /// boards down to 0 workers.
    fn total_in_flight_autopilot_workers(&self) -> usize {
        let mut total = 0usize;
        for (slug, board) in &self.boards {
            if !board.autopilot {
                continue;
            }
            let doing = self.doing_tasks_by_board.get(slug).map_or(0, HashSet::len);
            let unclaimed = self
                .unclaimed_worker_runs_by_board
                .get(slug)
                .copied()
                .unwrap_or(0);
            total = total.saturating_add(doing).saturating_add(unclaimed);
        }
        total
    }
}

/// Stage 1 + read-only Stage 3 / Stage 3b precomputation run on a read-only WAL connection
/// outside SQLite's `BEGIN IMMEDIATE` writer lock.
pub(crate) fn prepare_claim(cx: &Ctx<'_>, req: ValidatedClaim) -> Result<PreparedClaim> {
    let device = get_active_entry(cx, &req.device)?;
    if device.drain {
        return Ok(PreparedClaim {
            req,
            plan: PreparedPlan::Draining,
        });
    }

    let active_boards = list_active_boards_uncounted(cx)?;
    if active_boards.is_empty() {
        return Ok(PreparedClaim {
            req,
            plan: PreparedPlan::Empty,
        });
    }

    let eff_runners: &[String] = if req.runners.is_empty() {
        &device.runners
    } else {
        &req.runners
    };
    let eff_caps: &[String] = if req.capabilities.is_empty() {
        &device.capabilities
    } else {
        &req.capabilities
    };
    let eff_repos: &[String] = if req.repos.is_empty() {
        &device.repos
    } else {
        &req.repos
    };
    let eff_taints = effective_device_taints(&device);

    let read_max_event_seq: i64 = cx
        .db
        .prepare_cached("SELECT COALESCE(MAX(seq), 0) FROM events")?
        .query_row([], |r| r.get(0))?;
    let active_runs = load_active_managed_runs(cx)?;
    let live_judges = load_live_judges(cx)?;
    let conflict_locks = load_conflict_locks_effective(cx)?;
    let all_devices = list_device_entries_with_free_updated(cx)?;
    let (active_managed_by_device, online_peers) =
        build_online_peers(&req.device, &all_devices, &active_runs);
    let read_req_active_managed_units = active_managed_by_device
        .get(&req.device)
        .copied()
        .unwrap_or(0);
    let (recent_board_units, total_recent_units) = load_recent_consumption(cx)?;

    // Doing tasks across active boards (for housekeeping and blocker independence).
    let doing_tasks = load_tasks(
        cx,
        "t.status = 'doing' AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active')",
        &Vec::new(),
    )?;
    let mut blocked_by_in_progress: HashSet<TaskId> = HashSet::new();
    for t in &doing_tasks {
        for b in &t.blockers {
            blocked_by_in_progress.insert(b.clone());
        }
    }
    let active_worker_task_ids: Vec<TaskId> = active_runs
        .iter()
        .filter(|r| r.kind == RunKind::Worker)
        .filter_map(|r| r.task_id.clone())
        .collect();
    if !active_worker_task_ids.is_empty() {
        let json_ids = crate::store::json_ids(active_worker_task_ids.iter().map(TaskId::as_str));
        let mut stmt = cx.db.prepare_cached(
            "SELECT blocker FROM task_blockers WHERE task IN (SELECT value FROM json_each(?1))",
        )?;
        let rows = stmt.query_map([&json_ids], |r| parse_id::<TaskId>(&r.get::<_, String>(0)?))?;
        for row in rows {
            blocked_by_in_progress.insert(row?);
        }
    }

    let mut boards_map: HashMap<BoardSlug, Board> = HashMap::with_capacity(active_boards.len());
    for b in &active_boards {
        boards_map.insert(b.slug.clone(), b.clone());
    }

    let review_tasks = load_tasks(
        cx,
        "t.status = 'review' AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active')",
        &Vec::new(),
    )?;
    let mut read_review_tasks: HashMap<TaskId, (BoardSlug, i64, DeployMode, bool)> =
        HashMap::with_capacity(review_tasks.len());
    let mut verdict_holds: Vec<VerdictHold> = Vec::new();
    let mut triage_holds: Vec<TriageHold> = Vec::new();
    let mut after_merge_device_holds: Vec<HoldRecord> = Vec::new();

    // Stage 1: Candidate Enumeration across all active boards (read-only).
    let raw_candidates = enumerate_candidates(
        cx,
        &active_boards,
        &boards_map,
        &active_runs,
        &live_judges,
        &conflict_locks,
        &doing_tasks,
        &review_tasks,
        &all_devices,
        &blocked_by_in_progress,
        &mut read_review_tasks,
        &mut verdict_holds,
        &mut triage_holds,
        &mut after_merge_device_holds,
    )?;

    let checked_peers: HashSet<DeviceName> =
        online_peers.iter().map(|p| p.entry.name.clone()).collect();

    // Read-only filtering & precomputation of DB-backed spawn-backoff and load-spread grace
    // windows outside the writer lock. Candidates that fail Stage 3 or Stage 3b are kept so
    // `commit_claim` preserves exact Stage 2 -> Stage 3 -> Stage 3b hold-reason precedence.
    let mut candidates = Vec::with_capacity(raw_candidates.len());
    for cand in raw_candidates {
        if !req.supported_kinds.contains(&cand.kind) {
            continue;
        }
        let mut spawn_backoff = None;
        let mut peer_spawn_backoffs = HashSet::new();
        let mut peer_yield_first_holds = None;
        if let Ok(chosen_runner) = filter_candidate(
            &cand,
            &req.device,
            &eff_taints,
            eff_caps,
            eff_runners,
            eff_repos,
            &device.protocol_features,
        ) {
            let hold = llm_spawn_fail_backoff(cx, &req.device, &chosen_runner, &cand)?;
            let backed_off = hold.is_some();
            spawn_backoff = Some(PrecomputedBackoff {
                runner: chosen_runner,
                hold,
            });
            if !backed_off && !online_peers.is_empty() {
                for peer in &online_peers {
                    if let Ok(peer_runner) = filter_candidate(
                        &cand,
                        &peer.entry.name,
                        &peer.eff_taints,
                        &peer.entry.capabilities,
                        &peer.entry.runners,
                        &peer.entry.repos,
                        &peer.entry.protocol_features,
                    ) && llm_spawn_fail_backoff(cx, &peer.entry.name, &peer_runner, &cand)?
                        .is_some()
                    {
                        peer_spawn_backoffs.insert(peer.entry.name.clone());
                    }
                }
                peer_yield_first_holds = Some(load_peer_yield_first_holds(cx, &cand)?);
            }
        }
        let first_lease_overlap_hold_at =
            if is_hot_file_priority(&cand) && !cand.likely_paths.is_empty() {
                first_active_lease_overlap_hold_at(cx, &cand)?
            } else {
                None
            };
        candidates.push(PreparedCandidate {
            cand,
            spawn_backoff,
            peer_spawn_backoffs,
            peer_yield_first_holds,
            first_lease_overlap_hold_at,
        });
    }

    Ok(PreparedClaim {
        req,
        plan: PreparedPlan::Ready(Box::new(PreparedReady {
            candidates,
            verdict_holds,
            triage_holds,
            after_merge_device_holds,
            recent_board_units,
            total_recent_units,
            read_req_active_managed_units,
            read_review_tasks,
            read_max_event_seq,
            checked_peers,
        })),
    })
}

/// Runs inside one brief `BEGIN IMMEDIATE` transaction: reloads fresh concurrency, device,
/// board, lock, lease, and quota state, strictly revalidates candidate freshness and admission
/// before granting, updates `devices.free_units`, and records deduplicated holds.
pub(crate) fn commit_claim(
    cx: &mut Ctx<'_>,
    actor: &str,
    prepared: PreparedClaim,
) -> Result<DispatchClaimResponse> {
    let PreparedClaim { req, plan } = prepared;
    let device = get_active_entry(cx, &req.device)?;
    if device.drain || matches!(plan, PreparedPlan::Draining) {
        return Ok(DispatchClaimResponse {
            claimed: Vec::new(),
            holds_summary: vec![DispatchHoldSummary {
                reason: DispatchHoldReason::Drain,
                count: 1,
                detail: Some(format!("device {} is draining", device.name)),
            }],
        });
    }
    let mut ready = match plan {
        PreparedPlan::Draining => unreachable!(),
        PreparedPlan::Empty => return Ok(DispatchClaimResponse::default()),
        PreparedPlan::Ready(r) => *r,
    };

    let active_boards = list_active_boards_uncounted(cx)?;
    if active_boards.is_empty() {
        return Ok(DispatchClaimResponse::default());
    }

    let eff_runners: &[String] = if req.runners.is_empty() {
        &device.runners
    } else {
        &req.runners
    };
    let eff_caps: &[String] = if req.capabilities.is_empty() {
        &device.capabilities
    } else {
        &req.capabilities
    };
    let eff_repos: &[String] = if req.repos.is_empty() {
        &device.repos
    } else {
        &req.repos
    };
    let eff_taints = effective_device_taints(&device);

    // Reconcile any legacy `waiting_external` write/merge locks before reading `conflict_locks`.
    crate::ops::runs::sweep_waiting_external_write_locks(cx)?;

    let commit_entry_event_seq: i64 = cx
        .db
        .prepare_cached("SELECT COALESCE(MAX(seq), 0) FROM events")?
        .query_row([], |r| r.get(0))?;
    let active_policy = crate::ops::policy::active(cx)?;
    let active_runs = load_active_managed_runs(cx)?;
    let live_judges = load_live_judges(cx)?;
    let conflict_locks = load_conflict_locks(cx)?;
    let active_task_leases = load_active_task_leases(cx)?;
    let all_devices = list_device_entries_with_free_updated(cx)?;
    let device_status_map: HashMap<DeviceName, DeviceStatus> = all_devices
        .iter()
        .map(|(d, _)| (d.name.clone(), d.status))
        .collect();
    let req_free_updated_at = all_devices
        .iter()
        .find(|(d, _)| d.name == req.device)
        .and_then(|(_, updated_at)| *updated_at);
    let (active_managed_by_device, online_peers) =
        build_online_peers(&req.device, &all_devices, &active_runs);
    let mut usage =
        get_bucket(cx, &req.quota_provider, &req.quota_account)?.and_then(|b| b.as_usage());
    if usage.is_none()
        && (req.quota_provider != LEGACY_USAGE_PROVIDER
            || req.quota_account != LEGACY_USAGE_ACCOUNT)
    {
        usage =
            get_bucket(cx, LEGACY_USAGE_PROVIDER, LEGACY_USAGE_ACCOUNT)?.and_then(|b| b.as_usage());
    }

    let DoingAndBlocked {
        doing_tasks_by_board,
        blocked_by_in_progress,
    } = load_doing_and_blocked_lightweight(cx, &active_runs)?;

    let mut boards_map: HashMap<BoardSlug, Board> = HashMap::with_capacity(active_boards.len());
    for b in active_boards {
        boards_map.insert(b.slug.clone(), b);
    }

    // Refresh board-level capability requirements and derived `repo:<repo>:write` conflict key
    // caps if `board.requires` or `board.parallel_tasks` changed between `prepare_claim` and
    // `commit_claim`.
    for pc in &mut ready.candidates {
        let Some(board) = boards_map.get(&pc.cand.board) else {
            continue;
        };
        if let Some(ref base_requires) = pc.cand.base_requires {
            pc.cand.requires = board_proto::merge_requires(&board.requires, base_requires);
        }
        if pc.cand.kind == RunKind::Worker
            && pc.cand.read_board_parallel_tasks != Some(board.parallel_tasks)
        {
            let derived = pc.cand.repo.as_ref().map(|r| ConflictKeySpec {
                key: format!("repo:{r}:write"),
                max: board.parallel_tasks,
            });
            pc.cand.conflict_keys = merge_worker_conflict_keys(
                derived,
                &pc.cand.derived_path_conflict_keys,
                &pc.cand.explicit_conflict_keys,
            );
            pc.cand.read_board_parallel_tasks = Some(board.parallel_tasks);
        }
    }

    // Compute fresh worker union slots, judge counts, and active-run exclusion sets.
    let mut unclaimed_worker_runs_by_board: HashMap<BoardSlug, usize> = HashMap::new();
    let mut active_judges_by_board: HashMap<BoardSlug, usize> = HashMap::new();
    let mut active_judge_agents: HashSet<(BoardSlug, AgentId)> = HashSet::new();
    let mut off_autopilot_verdicts: usize = 0;
    let mut active_task_kinds: HashSet<(TaskId, RunKind)> = HashSet::new();
    let mut waiting_merge_runs: HashMap<TaskId, &Run> = HashMap::new();
    let mut active_boards_with_runs: HashSet<BoardSlug> = HashSet::new();
    let mut active_verdict_tasks: HashSet<TaskId> = HashSet::new();
    let mut active_triage_tasks: HashSet<TaskId> = HashSet::new();
    let mut active_curate_boards: HashSet<BoardSlug> = HashSet::new();

    for run in &active_runs {
        if let Some(ref board) = run.board {
            active_boards_with_runs.insert(board.clone());
            if run.kind == RunKind::Curate && run.state.is_live() {
                active_curate_boards.insert(board.clone());
            }
            if boards_map.contains_key(board) {
                if run.kind == RunKind::Worker
                    && matches!(
                        run.state,
                        RunState::Leased | RunState::Starting | RunState::Running
                    )
                {
                    let already_doing = run.task_id.as_ref().is_some_and(|tid| {
                        doing_tasks_by_board
                            .get(board)
                            .is_some_and(|set| set.contains(tid))
                    });
                    if !already_doing {
                        *unclaimed_worker_runs_by_board
                            .entry(board.clone())
                            .or_insert(0) += 1;
                    }
                }
                if is_judge_kind(run.kind) && run.state.is_live() {
                    *active_judges_by_board.entry(board.clone()).or_insert(0) += 1;
                    if let Some(ref agent) = run.agent_id {
                        active_judge_agents.insert((board.clone(), agent.clone()));
                    }
                    if run.kind == RunKind::Verdict
                        && boards_map.get(board).is_some_and(|b| !b.autopilot)
                    {
                        off_autopilot_verdicts += 1;
                    }
                }
            }
        }
        if let Some(ref tid) = run.task_id {
            if run.kind == RunKind::Merge && run.state == RunState::WaitingExternal {
                waiting_merge_runs.insert(tid.clone(), run);
                continue;
            }
            active_task_kinds.insert((tid.clone(), run.kind));
            if run.kind == RunKind::Verdict {
                active_verdict_tasks.insert(tid.clone());
            }
            if run.kind == RunKind::Triage {
                active_triage_tasks.insert(tid.clone());
            }
        }
    }

    let mut legacy_judge_tasks: HashSet<(JudgeKind, TaskId)> = HashSet::new();
    let mut legacy_boards_with_judges: HashSet<BoardSlug> = HashSet::new();
    let mut legacy_verdict_boards: HashSet<BoardSlug> = HashSet::new();
    for judge in &live_judges {
        legacy_boards_with_judges.insert(judge.board.clone());
        if judge.kind == JudgeKind::Verdict {
            legacy_verdict_boards.insert(judge.board.clone());
        }
        for tid in &judge.tasks {
            legacy_judge_tasks.insert((judge.kind, tid.clone()));
        }
        if !judge.running || !boards_map.contains_key(&judge.board) {
            continue;
        }
        if active_judge_agents.contains(&(judge.board.clone(), judge.agent.clone())) {
            continue;
        }
        *active_judges_by_board
            .entry(judge.board.clone())
            .or_insert(0) += 1;
        if judge.kind == JudgeKind::Verdict
            && boards_map.get(&judge.board).is_some_and(|b| !b.autopilot)
        {
            off_autopilot_verdicts += 1;
        }
    }

    let active_merge_head_by_repo =
        load_active_merge_heads_by_repo(cx, &waiting_merge_runs, &boards_map)?;

    let (review_count_by_board, deploy_backlog_by_board) =
        refresh_review_backlogs_lightweight(cx, &ready, commit_entry_event_seq)?;

    let mut fresh = FreshDispatchView {
        active_runs: &active_runs,
        active_task_kinds,
        waiting_merge_runs,
        active_merge_head_by_repo,
        active_boards_with_runs,
        active_verdict_tasks,
        active_triage_tasks,
        active_curate_boards,
        legacy_judge_tasks,
        legacy_boards_with_judges,
        legacy_verdict_boards,
        blocked_by_in_progress,
        read_max_event_seq: ready.read_max_event_seq,
        commit_entry_event_seq,
        write_max_event_seq: commit_entry_event_seq,
    };

    let mut state = SchedulerState {
        boards: boards_map,
        doing_tasks_by_board,
        review_count_by_board,
        deploy_backlog_by_board,
        unclaimed_worker_runs_by_board,
        active_judges_by_board,
        off_autopilot_verdicts,
        conflict_locks,
        active_task_leases,
        recent_board_units: ready.recent_board_units,
        total_recent_units: ready.total_recent_units,
        usage,
    };

    let mut req_active_managed_units = active_managed_by_device
        .get(&req.device)
        .copied()
        .unwrap_or(0);
    // Deduct units claimed concurrently on `req.device` between `prepare_claim` and
    // `commit_claim` so overlapping requests from the same device cannot oversubscribe it.
    let concurrent_claimed_on_device =
        req_active_managed_units.saturating_sub(ready.read_req_active_managed_units);
    let mut remaining_units = req.free_units.saturating_sub(concurrent_claimed_on_device);

    let mut claimed_keys: HashSet<String> = HashSet::new();
    let mut stale_keys: HashSet<String> = HashSet::new();
    let mut claimed: Vec<ClaimedRun> = Vec::new();
    let mut first_pass_holds: Vec<HoldRecord> = Vec::new();
    let soft_throttled = state
        .usage
        .as_ref()
        .is_some_and(|u| u.soft_throttled(cx.now));
    let mut yielded_scopes = YieldedScopes::default();

    for claim_round in 0..req.max_claims {
        let (req_eff_free, req_cap, req_free_ratio) =
            requesting_device_free_ratio(&device, remaining_units, req_active_managed_units);
        let mut round_holds: Vec<HoldRecord> = Vec::new();
        let mut eligible: Vec<(
            &PreparedCandidate,
            String,
            ScoreBreakdown,
            Option<LeaseOverlapAgedOut>,
        )> = Vec::new();
        let mut reserved_hot_paths: ReservedHotPaths = HashMap::new();

        // Evaluate Stage 2 admission in descending base-score order so top-ranked waiting
        // workers held by `lease_overlap` reserve their hot `likely_paths` before lower-ranked
        // candidates are admitted in the same round.
        let mut ordered_candidates: Vec<(usize, ScoreBreakdown)> = Vec::new();
        for (idx, pc) in ready.candidates.iter().enumerate() {
            let cand = &pc.cand;
            if claimed_keys.contains(&cand.key) || stale_keys.contains(&cand.key) {
                continue;
            }
            let Some(board) = state.boards.get(&cand.board) else {
                continue;
            };
            if !is_candidate_in_memory_fresh(
                cand,
                board,
                &state,
                &fresh,
                cx.s.default_goal_review_every_secs,
            ) {
                continue;
            }
            let breakdown = compute_base_score(
                cx,
                cand,
                board,
                &device,
                &eff_taints,
                eff_repos,
                &state,
                &active_policy.weights,
            );
            ordered_candidates.push((idx, breakdown));
        }
        ordered_candidates.sort_by(|(ia, sa), (ib, sb)| {
            let a = &ready.candidates[*ia].cand;
            let b = &ready.candidates[*ib].cand;
            sb.total()
                .total_cmp(&sa.total())
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.board.cmp(&b.board))
                .then_with(|| a.task_id.cmp(&b.task_id))
                .then_with(|| a.key.cmp(&b.key))
        });

        for (idx, breakdown) in ordered_candidates {
            let pc = &ready.candidates[idx];
            let cand = &pc.cand;
            let Some(board) = state.boards.get(&cand.board) else {
                continue;
            };

            // Stage 2: Admission Gate (revalidated atomically against fresh write-tx state).
            let aged_out = match admit_candidate(
                cx,
                cand,
                board,
                &state,
                pc.first_lease_overlap_hold_at,
                &reserved_hot_paths,
            ) {
                Ok(aged_out) => aged_out,
                Err((reason, detail, conflict_key)) => {
                    let path_conflict_hold = (reason == DispatchHoldReason::LeaseOverlap
                        && !detail.contains(WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER))
                        || (reason == DispatchHoldReason::ConflictKey
                            && conflict_key
                                .as_deref()
                                .is_some_and(is_derived_path_conflict_key));
                    if path_conflict_hold
                        && is_hot_file_priority(cand)
                        && let Some(ref repo) = cand.repo
                        && !cand.likely_paths.is_empty()
                        && !has_saturated_non_path_conflict_key(cand, &state.conflict_locks)
                        && candidate_runnable_on_any_device(
                            cand,
                            &req.device,
                            &eff_taints,
                            eff_caps,
                            eff_runners,
                            eff_repos,
                            &device.protocol_features,
                            &online_peers,
                        )
                    {
                        let entry = reserved_hot_paths.entry(repo.clone()).or_default();
                        for path in &cand.likely_paths {
                            if is_scoped_glob_for_scheduling(path) {
                                entry.push((path.clone(), cand.task_id.clone()));
                            }
                        }
                    }
                    round_holds.push(HoldRecord {
                        key: cand.key.clone(),
                        board: cand.board.clone(),
                        task_id: cand.task_id.clone(),
                        reason,
                        detail,
                        conflict_key,
                    });
                    continue;
                }
            };

            // Stage 2b: Device-targeted after-merge review requires every explicitly targeted
            // fleet device to be online right now (re-checked atomically inside commit_claim).
            if !cand.required_online_devices.is_empty() {
                let offline_desc =
                    offline_device_descriptions(&cand.required_online_devices, &device_status_map);
                if !offline_desc.is_empty() {
                    round_holds.push(HoldRecord {
                        key: cand.key.clone(),
                        board: cand.board.clone(),
                        task_id: cand.task_id.clone(),
                        reason: DispatchHoldReason::Requires,
                        detail: format!(
                            "after-merge review targets offline/asleep device(s): {}",
                            offline_desc.join(", ")
                        ),
                        conflict_key: None,
                    });
                    continue;
                }
            }

            // Stage 3: Filter (re-checked in memory against fresh device state).
            let chosen_runner = match filter_candidate(
                cand,
                &req.device,
                &eff_taints,
                eff_caps,
                eff_runners,
                eff_repos,
                &device.protocol_features,
            ) {
                Ok(r) => r,
                Err((reason, detail)) => {
                    round_holds.push(HoldRecord {
                        key: cand.key.clone(),
                        board: cand.board.clone(),
                        task_id: cand.task_id.clone(),
                        reason,
                        detail,
                        conflict_key: None,
                    });
                    continue;
                }
            };

            // Stage 3b: Fast spawn-failure backoff (uses read-phase precomputation when the
            // selected runner matches; falls back to querying if the runner changed).
            let backoff = match &pc.spawn_backoff {
                Some(pre) if pre.runner == chosen_runner => pre.hold,
                _ => llm_spawn_fail_backoff(cx, &req.device, &chosen_runner, cand)?,
            };
            if let Some((streak, backoff_ms, remaining_secs)) = backoff {
                round_holds.push(HoldRecord {
                    key: cand.key.clone(),
                    board: cand.board.clone(),
                    task_id: cand.task_id.clone(),
                    reason: DispatchHoldReason::SpawnBackoff,
                    detail: format!(
                        "{} backed off on {} ({chosen_runner}) for {remaining_secs}s after {streak} fast spawn failure(s) (window {}s)",
                        cand.title,
                        req.device,
                        backoff_ms / 1000
                    ),
                    conflict_key: None,
                });
                continue;
            }

            eligible.push((pc, chosen_runner, breakdown, aged_out));
        }

        // Capacity partition + Slurm backfill bonus before ranking so cross-device load
        // spreading evaluates candidates in deterministic score order (highest score first).
        let mut max_blocked_score = f64::NEG_INFINITY;
        let mut capacity_fitting: Vec<(
            &PreparedCandidate,
            String,
            ScoreBreakdown,
            Option<LeaseOverlapAgedOut>,
        )> = Vec::new();
        for (pc, runner, breakdown, aged_out) in eligible {
            let cand = &pc.cand;
            // Zero-LLM deterministic control runs (`Merge`, `Housekeeping`) stay unblocked
            // even when the requesting device's hard OS memory pressure gate clamped
            // `free_units = 0` (`agent-board-1212`).
            let deterministic_control_exempt = cand.zero_llm
                && cand.preferred_runner.as_deref() == Some(DETERMINISTIC_RUNNER)
                && req.memory.as_ref().is_some_and(|m| m.gate_tripped);
            if cand.cost_units > remaining_units && !deterministic_control_exempt {
                let total = breakdown.total();
                if total > max_blocked_score {
                    max_blocked_score = total;
                }
                round_holds.push(HoldRecord {
                    key: cand.key.clone(),
                    board: cand.board.clone(),
                    task_id: cand.task_id.clone(),
                    reason: DispatchHoldReason::Capacity,
                    detail: format!(
                        "{} requires {} units, only {remaining_units} free",
                        cand.title, cand.cost_units
                    ),
                    conflict_key: None,
                });
            } else {
                capacity_fitting.push((pc, runner, breakdown, aged_out));
            }
        }

        // Apply backfill bonus when a higher-scoring heavier candidate couldn't fit.
        for (pc, _, breakdown, _) in &mut capacity_fitting {
            if max_blocked_score.is_finite() && max_blocked_score > breakdown.total() {
                breakdown.backfill =
                    active_policy.weights.w_backfill / f64::from(pc.cand.cost_units.max(1));
            }
        }

        // Stage 4: Rank fitting candidates deterministically (highest score first).
        capacity_fitting.sort_by(|(a, _, sa, _), (b, _, sb, _)| {
            sb.total()
                .total_cmp(&sa.total())
                .then_with(|| a.cand.created_at.cmp(&b.cand.created_at))
                .then_with(|| a.cand.board.cmp(&b.cand.board))
                .then_with(|| a.cand.task_id.cmp(&b.cand.task_id))
                .then_with(|| a.cand.key.cmp(&b.cand.key))
        });

        // Stage 4b + Stage 5: Tiered spillover / cross-device load spreading and DB revalidation
        // in descending score order. Once a higher-ranked candidate yields via `tier_yield` or
        // `load_spread`, lower-ranked candidates sharing its board concurrency pool or any
        // `conflict_key` are skipped for the rest of this claim call so they cannot steal the
        // reserved slot (e.g. via a stale grace hold or on a later round after `remaining_units`
        // shrinks) or accumulate premature yield holds while shadowed.
        let mut granted_winner: Option<(&Candidate, ClaimedRun, i64)> = None;
        for (pc, chosen_runner, breakdown, aged_out) in capacity_fitting {
            let cand = &pc.cand;
            let Some(board) = state.boards.get(&cand.board) else {
                stale_keys.insert(cand.key.clone());
                continue;
            };
            if yielded_scopes.blocks(cand, board, &state, soft_throttled) {
                continue;
            }
            if let Some((reason, detail)) = should_yield_to_peer(
                cx,
                pc,
                board,
                &device,
                eff_repos,
                &eff_taints,
                req_active_managed_units,
                req_eff_free,
                req_cap,
                req_free_ratio,
                &online_peers,
                &ready.checked_peers,
            )? {
                if !revalidate_candidate_db(cx, cand, board, &fresh)? {
                    stale_keys.insert(cand.key.clone());
                    continue;
                }
                round_holds.push(HoldRecord {
                    key: cand.key.clone(),
                    board: cand.board.clone(),
                    task_id: cand.task_id.clone(),
                    reason,
                    detail,
                    conflict_key: None,
                });
                yielded_scopes.record(cand, board, soft_throttled);
                continue;
            }
            if !revalidate_candidate_db(cx, cand, board, &fresh)? {
                stale_keys.insert(cand.key.clone());
                continue;
            }
            let spillover = collect_tier_spillover(
                cand,
                board,
                &device,
                &eff_taints,
                &all_devices,
                &active_managed_by_device,
                &online_peers,
            );
            let (granted, event_seq) = grant_candidate(
                cx,
                actor,
                &req.device,
                cand,
                &chosen_runner,
                breakdown,
                &active_policy,
                aged_out.as_ref(),
                spillover.as_deref(),
            )?;
            granted_winner = Some((cand, granted, event_seq));
            break;
        }

        if claim_round == 0 {
            first_pass_holds = round_holds;
        } else {
            // Preserve quota and peer-yield holds triggered on follow-up rounds of a
            // multi-claim burst so Trail Rule `scheduler_holds` and `holds_summary` always
            // record the throttle or peer yield (deduplicated per `(key, reason)`).
            for hold in round_holds {
                if matches!(
                    hold.reason,
                    DispatchHoldReason::Quota
                        | DispatchHoldReason::LoadSpread
                        | DispatchHoldReason::TierYield
                ) && !first_pass_holds
                    .iter()
                    .any(|existing| existing.key == hold.key && existing.reason == hold.reason)
                {
                    first_pass_holds.push(hold);
                }
            }
        }

        let Some((winner, granted, event_seq)) = granted_winner else {
            break;
        };

        remaining_units = remaining_units.saturating_sub(winner.cost_units);
        req_active_managed_units = req_active_managed_units.saturating_add(winner.cost_units);
        claimed_keys.insert(winner.key.clone());
        fresh.record_granted(cx, winner, &granted.run.id, event_seq)?;

        // Update in-transaction accounting for subsequent rounds in this same call.
        for spec in &winner.conflict_keys {
            let entry = state
                .conflict_locks
                .entry(spec.key.clone())
                .or_insert((0, spec.max));
            entry.0 += 1;
            entry.1 = entry.1.min(spec.max);
        }
        if winner.kind == RunKind::Worker {
            *state
                .unclaimed_worker_runs_by_board
                .entry(winner.board.clone())
                .or_insert(0) += 1;
            if let Some(ref repo) = winner.repo
                && !winner.likely_paths.is_empty()
            {
                let entry = state.active_task_leases.entry(repo.clone()).or_default();
                let now_ms = cx.now_ms();
                for path in &winner.likely_paths {
                    if is_scoped_glob_for_scheduling(path) {
                        entry.push(ActiveTaskLease {
                            lease_id: None,
                            glob: path.clone(),
                            task_id: winner.task_id.clone(),
                            created_at_ms: now_ms,
                            claimed_this_call: true,
                        });
                    }
                }
            }
        }
        if is_judge_kind(winner.kind) {
            *state
                .active_judges_by_board
                .entry(winner.board.clone())
                .or_insert(0) += 1;
            if winner.kind == RunKind::Verdict
                && state
                    .boards
                    .get(&winner.board)
                    .is_some_and(|b| !b.autopilot)
            {
                state.off_autopilot_verdicts += 1;
            }
        }
        *state
            .recent_board_units
            .entry(winner.board.clone())
            .or_insert(0) += u64::from(winner.cost_units);
        state.total_recent_units += u64::from(winner.cost_units);

        claimed.push(granted);
    }

    // Refresh the requesting device's stored `free_units`, `free_units_updated_at`, and
    // `memory_json` (when provided) when it is already heartbeating (without touching
    // `heartbeat_at` so staleness stays heartbeat-driven) so peers polling immediately after
    // this call see fresh post-claim / interactive utilization and live OS memory pressure
    // without double-subtracting runs already reflected here.
    if device.heartbeat_at.is_some() {
        let updated_free = match device.capacity.map(|c| c.weight_units) {
            Some(cap) => remaining_units.min(cap),
            None => remaining_units,
        };
        let now_ms = cx.now_ms();
        let memory_changed = req.memory.is_some() && device.memory != req.memory;
        if device.free_units != Some(updated_free)
            || req_free_updated_at.is_none_or(|at| at < now_ms)
            || memory_changed
        {
            if let Some(ref mem) = req.memory {
                let mem_json = serde_json::to_string(mem).expect("memory snapshot serializes");
                cx.db.execute(
                    "UPDATE devices SET free_units = ?2, free_units_updated_at = ?3, \
                     memory_json = ?4 WHERE name = ?1 AND revoked_at IS NULL",
                    params![req.device.as_str(), updated_free, now_ms, mem_json],
                )?;
            } else {
                cx.db.execute(
                    "UPDATE devices SET free_units = ?2, free_units_updated_at = ?3 \
                     WHERE name = ?1 AND revoked_at IS NULL",
                    params![req.device.as_str(), updated_free, now_ms],
                )?;
            }
        }
    }

    if req.supported_kinds.contains(&RunKind::Verdict) && !ready.verdict_holds.is_empty() {
        let events_changed = commit_entry_event_seq != ready.read_max_event_seq;
        let still_pending_sql = events_changed.then(|| {
            format!(
                "SELECT EXISTS (SELECT 1 FROM tasks t \
                 WHERE t.id = ?1 AND {} AND t.cooled_at IS NULL)",
                proposal_sql("t")
            )
        });
        for hold in &ready.verdict_holds {
            if let Some(ref sql) = still_pending_sql
                && !hold.judge_left_note
            {
                let still_pending: bool = cx
                    .db
                    .prepare_cached(sql)?
                    .query_row([hold.task_id.as_str()], |r| r.get(0))?;
                let task_mutated = cx.exists(
                    "SELECT 1 FROM events WHERE task = ?1 AND seq > ?2",
                    params![hold.task_id.as_str(), ready.read_max_event_seq],
                )?;
                if !still_pending || task_mutated {
                    continue;
                }
            }
            ensure_verdict_hold_note(cx, &device.name, hold)?;
        }
    }

    if req.supported_kinds.contains(&RunKind::Triage) && !ready.triage_holds.is_empty() {
        let events_changed = commit_entry_event_seq != ready.read_max_event_seq;
        let now = cx.now_ms();
        let cutoff = cx.stale_cutoff();
        let still_ready_sql = events_changed.then(|| {
            format!(
                "SELECT EXISTS (SELECT 1 FROM tasks t \
                 WHERE t.id = :id AND {} \
                   AND EXISTS (SELECT 1 FROM feedback ff WHERE ff.task = t.id))",
                ready_sql("t")
            )
        });
        for hold in &ready.triage_holds {
            if let Some(ref sql) = still_ready_sql {
                let still_ready: bool = cx.db.prepare_cached(sql)?.query_row(
                    named_params! {
                        ":id": hold.task_id.as_str(),
                        ":now": now,
                        ":cutoff": cutoff,
                    },
                    |r| r.get(0),
                )?;
                let task_mutated = cx.exists(
                    "SELECT 1 FROM events WHERE task = ?1 AND seq > ?2",
                    params![hold.task_id.as_str(), ready.read_max_event_seq],
                )?;
                if !still_ready || task_mutated {
                    continue;
                }
            }
            let reported_after: bool = cx
                .db
                .prepare_cached(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM feedback \
                         WHERE task = ?1 AND last_reported_at > ?2 \
                     )",
                )?
                .query_row(params![hold.task_id.as_str(), hold.ended_at_ms], |r| {
                    r.get(0)
                })?;
            if reported_after {
                continue;
            }
            ensure_triage_hold_note(cx, &device.name, hold)?;
        }
    }

    if req.supported_kinds.contains(&RunKind::Review) && !ready.after_merge_device_holds.is_empty()
    {
        first_pass_holds.extend(ready.after_merge_device_holds);
    }

    // Persist deduplicated rolling telemetry holds for unclaimed candidates, then summarize.
    record_scheduler_holds(
        cx,
        &req.device,
        &active_policy.version,
        &first_pass_holds,
        &claimed_keys,
    )?;
    let holds_summary = summarize_holds(first_pass_holds, &claimed_keys);
    Ok(DispatchClaimResponse {
        claimed,
        holds_summary,
    })
}

struct OnlinePeer {
    entry: DeviceEntry,
    eff_taints: Vec<Taint>,
    cap_units: u32,
    effective_free: u32,
    active_managed_units: u32,
    free_ratio: f64,
}

fn build_online_peers(
    req_device: &DeviceName,
    all_devices: &[(DeviceEntry, Option<i64>)],
    active_runs: &[Run],
) -> (HashMap<DeviceName, u32>, Vec<OnlinePeer>) {
    let mut active_managed_by_device: HashMap<DeviceName, u32> = HashMap::new();
    let mut active_run_starts: HashMap<DeviceName, Vec<(i64, u32)>> = HashMap::new();
    for run in active_runs {
        if run.origin != RunOrigin::Managed
            || !matches!(
                run.state,
                RunState::Leased | RunState::Starting | RunState::Running
            )
        {
            continue;
        }
        *active_managed_by_device
            .entry(run.device.clone())
            .or_insert(0) += run.cost_units;
        active_run_starts
            .entry(run.device.clone())
            .or_default()
            .push((run.created_at.timestamp_millis(), run.cost_units));
    }

    let mut peers = Vec::new();
    for (dev, free_units_updated_at) in all_devices {
        if dev.name == *req_device || dev.drain || dev.status != DeviceStatus::Online {
            continue;
        }
        let Some(cap_units) = dev.capacity.map(|c| c.weight_units).filter(|&u| u > 0) else {
            continue;
        };
        let Some(reported_free) = dev.free_units else {
            continue;
        };
        let Some(hb_ms) = dev.heartbeat_at.map(|t| t.timestamp_millis()) else {
            continue;
        };
        let free_at_ms = free_units_updated_at.map_or(hb_ms, |u| u.max(hb_ms));
        let all_active = active_managed_by_device
            .get(&dev.name)
            .copied()
            .unwrap_or(0);
        let post_update: u32 = active_run_starts.get(&dev.name).map_or(0, |starts| {
            starts
                .iter()
                .filter(|(created_at, _)| *created_at > free_at_ms)
                .map(|(_, units)| *units)
                .sum()
        });
        // Treat any peer reporting OS memory pressure (`gate_tripped=true` or
        // `pressure_level >= 2`) as immediately saturated (`effective_free = 0`) so
        // lower-tier peers spill over at 0s and same-tier peers never yield to it.
        if dev
            .memory
            .as_ref()
            .is_some_and(DeviceMemorySnapshot::is_pressured)
        {
            continue;
        }
        let effective_free = reported_free
            .saturating_sub(post_update)
            .min(cap_units.saturating_sub(all_active));
        if effective_free == 0 {
            continue;
        }
        let eff_taints = effective_device_taints(dev);
        let free_ratio = f64::from(effective_free) / f64::from(cap_units);
        peers.push(OnlinePeer {
            entry: dev.clone(),
            eff_taints,
            cap_units,
            effective_free,
            active_managed_units: all_active,
            free_ratio,
        });
    }

    peers.sort_by(|a, b| {
        (a.active_managed_units > 0)
            .cmp(&(b.active_managed_units > 0))
            .then_with(|| b.free_ratio.total_cmp(&a.free_ratio))
            .then_with(|| b.entry.preference.cmp(&a.entry.preference))
            .then_with(|| b.effective_free.cmp(&a.effective_free))
            .then_with(|| a.entry.name.cmp(&b.entry.name))
    });
    (active_managed_by_device, peers)
}

fn requesting_device_free_ratio(
    device: &DeviceEntry,
    remaining_units: u32,
    req_active_managed_units: u32,
) -> (u32, u32, f64) {
    let (eff_free, cap) = match device.capacity.map(|c| c.weight_units).filter(|&u| u > 0) {
        Some(cap) => {
            let eff = remaining_units.min(cap.saturating_sub(req_active_managed_units));
            (eff, cap.max(remaining_units))
        }
        None => {
            let cap = remaining_units
                .saturating_add(req_active_managed_units)
                .max(1);
            (remaining_units, cap)
        }
    };
    (eff_free, cap, f64::from(eff_free) / f64::from(cap))
}

/// Effective routing tier for one `(device, candidate, board)` tuple in tiered spillover
/// dispatch and offline replay.
///
/// Ordered highest-priority first:
/// 1. Explicit per-task `affinity.prefer_device` match
/// 2. Fewer untolerated `PreferNoSchedule` soft taints (so e.g. untainted Pro outranks
///    `weight=heavy:PreferNoSchedule` Air on heavy tasks)
/// 3. `board.home_devices` match (so Pro-pinned boards stay on Pro)
/// 4. Device `preference` (so primary tier `pref=20` fills before spillover tier `pref=5`)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CandidateTier {
    pub prefer_device: bool,
    pub soft_taint_rank: std::cmp::Reverse<usize>,
    pub home_device: bool,
    pub preference: i32,
}

impl std::fmt::Display for CandidateTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "tier(home={}, pref={}",
            self.home_device, self.preference
        )?;
        if self.prefer_device {
            write!(f, ", prefer_device=true")?;
        }
        if self.soft_taint_rank.0 > 0 {
            write!(f, ", soft_taints={}", self.soft_taint_rank.0)?;
        }
        write!(f, ")")
    }
}

pub(crate) fn count_untolerated_soft_taints_for(
    taints: &[Taint],
    weight_tier: ResourceWeight,
    tolerations: &[TaintToleration],
) -> usize {
    let cand_weight = weight_label(weight_tier);
    taints
        .iter()
        .filter(|t| {
            if t.effect != TaintEffect::PreferNoSchedule {
                return false;
            }
            if is_tolerated(t, tolerations) {
                return false;
            }
            if t.key == "weight"
                && let Some(ref val) = t.value
                && val != cand_weight
            {
                return false;
            }
            true
        })
        .count()
}

pub(crate) fn candidate_tier(
    device_name: &DeviceName,
    device_preference: i32,
    device_taints: &[Taint],
    board_home_devices: &[DeviceName],
    weight_tier: ResourceWeight,
    tolerations: &[TaintToleration],
    affinity: Option<&TaskAffinity>,
) -> CandidateTier {
    let prefer_device = affinity
        .and_then(|a| a.prefer_device.as_ref())
        .is_some_and(|d| d == device_name);
    let soft_taints = count_untolerated_soft_taints_for(device_taints, weight_tier, tolerations);
    let home_device = board_home_devices.iter().any(|d| d == device_name);
    CandidateTier {
        prefer_device,
        soft_taint_rank: std::cmp::Reverse(soft_taints),
        home_device,
        preference: device_preference,
    }
}

fn latest_candidate_run_activity_ms(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    task_id: Option<&TaskId>,
) -> Result<Option<i64>> {
    if let Some(tid) = task_id {
        Ok(cx
            .db
            .prepare_cached(
                "SELECT MAX(CASE WHEN updated_at > created_at THEN updated_at ELSE created_at END) \
                 FROM runs \
                 WHERE origin = 'managed' AND task_id = ?1",
            )?
            .query_row([tid.as_str()], |r| r.get(0))?)
    } else {
        Ok(cx
            .db
            .prepare_cached(
                "SELECT MAX(CASE WHEN updated_at > created_at THEN updated_at ELSE created_at END) \
                 FROM runs \
                 WHERE origin = 'managed' AND board = ?1 AND task_id IS NULL",
            )?
            .query_row([board.as_str()], |r| r.get(0))?)
    }
}

fn is_hot_file_priority(cand: &Candidate) -> bool {
    cand.kind == RunKind::Worker
        && (cand.expedited
            || cand.priority == Priority::P1
            || cand.rank.is_some_and(|r| r <= HOT_FILE_PRIORITY_MAX_RANK))
}

fn first_active_lease_overlap_hold_at(cx: &Ctx<'_>, cand: &Candidate) -> Result<Option<i64>> {
    let Some(ref task_id) = cand.task_id else {
        return Ok(None);
    };
    let now = cx.now_ms();
    let window_start = now.saturating_sub(LEASE_OVERLAP_HOLD_WINDOW_MS);
    let after_run =
        latest_candidate_run_activity_ms(cx, &cand.board, Some(task_id))?.unwrap_or(i64::MIN);
    let floor = window_start.max(after_run);
    Ok(cx
        .db
        .prepare_cached(
            "SELECT MIN(at) FROM scheduler_holds \
             WHERE board = ?1 AND task_id = ?2 AND reason = 'lease_overlap' \
               AND (detail IS NULL OR (detail NOT LIKE ?3 AND detail NOT LIKE ?4 AND detail NOT LIKE ?5)) \
               AND at > ?6",
        )?
        .query_row(
            params![
                cand.board.as_str(),
                task_id.as_str(),
                format!("%{LEASE_OVERLAP_RESERVED_MARKER}%"),
                format!("%{LEASE_OVERLAP_YIELD_SUPPRESSED_MARKER}%"),
                format!("%{WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER}%"),
                floor,
            ],
            |r| r.get(0),
        )?)
}

fn derived_path_conflict_key(repo: &str, path: &str) -> String {
    format!("repo:{repo}:path:{path}")
}

fn parse_derived_path_conflict_key(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix("repo:")?;
    let (repo, path) = rest.split_once(":path:")?;
    if repo.is_empty() || path.is_empty() {
        return None;
    }
    Some((repo, path))
}

fn is_derived_path_conflict_key(key: &str) -> bool {
    parse_derived_path_conflict_key(key).is_some()
}

fn has_saturated_non_path_conflict_key(
    cand: &Candidate,
    conflict_locks: &HashMap<String, (u32, u32)>,
) -> bool {
    cand.conflict_keys.iter().any(|spec| {
        !is_derived_path_conflict_key(&spec.key)
            && conflict_locks
                .get(&spec.key)
                .is_some_and(|&(holders, existing_max)| holders >= existing_max.min(spec.max))
    })
}

#[allow(clippy::too_many_arguments)]
fn candidate_runnable_on_any_device(
    cand: &Candidate,
    req_device: &DeviceName,
    req_taints: &[Taint],
    req_caps: &[String],
    req_runners: &[String],
    req_repos: &[String],
    req_protocol_features: &[String],
    online_peers: &[OnlinePeer],
) -> bool {
    if filter_candidate(
        cand,
        req_device,
        req_taints,
        req_caps,
        req_runners,
        req_repos,
        req_protocol_features,
    )
    .is_ok()
    {
        return true;
    }
    online_peers.iter().any(|peer| {
        filter_candidate(
            cand,
            &peer.entry.name,
            &peer.eff_taints,
            &peer.entry.capabilities,
            &peer.entry.runners,
            &peer.entry.repos,
            &peer.entry.protocol_features,
        )
        .is_ok()
    })
}

fn load_peer_yield_first_holds(cx: &Ctx<'_>, cand: &Candidate) -> Result<PeerYieldFirstHolds> {
    let now = cx.now_ms();
    let window_start = now.saturating_sub(PEER_YIELD_WINDOW_MS);
    let after_run = latest_candidate_run_activity_ms(cx, &cand.board, cand.task_id.as_ref())?
        .unwrap_or(i64::MIN);
    let floor = window_start.max(after_run);
    let mut stmt = cx.db.prepare_cached(
        "SELECT reason, MIN(at) FROM scheduler_holds \
         WHERE board IS ?1 AND task_id IS ?2 \
           AND reason IN ('load_spread', 'tier_yield') \
           AND at > ?3 \
         GROUP BY reason",
    )?;
    let mut out = PeerYieldFirstHolds::default();
    let mut rows = stmt.query(params![
        cand.board.as_str(),
        cand.task_id.as_ref().map(TaskId::as_str),
        floor,
    ])?;
    while let Some(row) = rows.next()? {
        let reason: String = row.get(0)?;
        let first_at: Option<i64> = row.get(1)?;
        match reason.as_str() {
            "load_spread" => out.load_spread = first_at,
            "tier_yield" => out.tier_yield = first_at,
            _ => {}
        }
    }
    Ok(out)
}

fn format_peer_memory_detail(mem: Option<&DeviceMemorySnapshot>) -> String {
    let Some(m) = mem else {
        return String::new();
    };
    let mut parts = Vec::new();
    if let Some(pct) = m.free_pct {
        parts.push(format!("free_pct={pct:.0}%"));
    }
    if let Some(avail) = m.avail_gib {
        parts.push(format!("avail_gib={avail:.2}"));
    }
    if let Some(pressure) = m.pressure_level {
        parts.push(format!("pressure_level={pressure}"));
    }
    if let Some(some) = m.psi_some_avg10 {
        parts.push(format!("psi_some_avg10={some:.1}"));
    }
    if let Some(full) = m.psi_full_avg10 {
        parts.push(format!("psi_full_avg10={full:.1}"));
    }
    if m.gate_tripped {
        parts.push("gate_tripped=true".to_owned());
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(", {}", parts.join(", "))
    }
}

/// Trail Rule record attached to `run_created`/`run_updated` when a lower-tier runner claims
/// work via spillover past one or more online higher-tier peers (e.g. saturated by OS memory
/// pressure, saturated by unit capacity, or bypassed after `tier_yield` grace elapsed).
struct TierSpilloverPeer {
    device: DeviceName,
    tier: CandidateTier,
    reason: &'static str,
    effective_free: u32,
    memory: Option<DeviceMemorySnapshot>,
}

fn collect_tier_spillover(
    cand: &Candidate,
    board: &Board,
    req_device: &DeviceEntry,
    req_taints: &[Taint],
    all_devices: &[(DeviceEntry, Option<i64>)],
    active_managed_by_device: &HashMap<DeviceName, u32>,
    online_peers: &[OnlinePeer],
) -> Option<Vec<TierSpilloverPeer>> {
    let self_tier = candidate_tier(
        &req_device.name,
        req_device.preference,
        req_taints,
        &board.home_devices,
        cand.weight_tier,
        &cand.tolerations,
        cand.affinity.as_ref(),
    );
    let mut out = Vec::new();
    for (dev, _) in all_devices {
        if dev.name == req_device.name || dev.drain || dev.status != DeviceStatus::Online {
            continue;
        }
        let eff_taints = effective_device_taints(dev);
        let peer_tier = candidate_tier(
            &dev.name,
            dev.preference,
            &eff_taints,
            &board.home_devices,
            cand.weight_tier,
            &cand.tolerations,
            cand.affinity.as_ref(),
        );
        if peer_tier <= self_tier {
            continue;
        }
        if filter_candidate(
            cand,
            &dev.name,
            &eff_taints,
            &dev.capabilities,
            &dev.runners,
            &dev.repos,
            &dev.protocol_features,
        )
        .is_err()
        {
            continue;
        }
        let pressured = dev
            .memory
            .as_ref()
            .is_some_and(DeviceMemorySnapshot::is_pressured);
        let effective_free = if pressured {
            0
        } else if let Some(p) = online_peers.iter().find(|p| p.entry.name == dev.name) {
            p.effective_free
        } else {
            let cap = dev.capacity.map(|c| c.weight_units).unwrap_or(0);
            let active = active_managed_by_device
                .get(&dev.name)
                .copied()
                .unwrap_or(0);
            dev.free_units.unwrap_or(0).min(cap.saturating_sub(active))
        };
        let reason = if pressured {
            "memory_pressure"
        } else if effective_free < cand.cost_units {
            "capacity"
        } else {
            "grace_elapsed"
        };
        out.push(TierSpilloverPeer {
            device: dev.name.clone(),
            tier: peer_tier,
            reason,
            effective_free,
            memory: dev.memory.clone(),
        });
    }
    (!out.is_empty()).then_some(out)
}

#[allow(clippy::too_many_arguments)]
fn should_yield_to_peer(
    cx: &Ctx<'_>,
    pc: &PreparedCandidate,
    board: &Board,
    device: &DeviceEntry,
    eff_repos: &[String],
    eff_taints: &[Taint],
    req_active_managed_units: u32,
    req_eff_free: u32,
    req_cap: u32,
    req_free_ratio: f64,
    online_peers: &[OnlinePeer],
    checked_peers: &HashSet<DeviceName>,
) -> Result<Option<(DispatchHoldReason, String)>> {
    let cand = &pc.cand;
    if online_peers.is_empty() {
        return Ok(None);
    }
    if cand
        .affinity
        .as_ref()
        .and_then(|a| a.prefer_device.as_ref())
        == Some(&device.name)
    {
        return Ok(None);
    }

    let self_tier = candidate_tier(
        &device.name,
        device.preference,
        eff_taints,
        &board.home_devices,
        cand.weight_tier,
        &cand.tolerations,
        cand.affinity.as_ref(),
    );
    let req_has_warm_repo = cand.needs_local_repo
        && cand
            .repo
            .as_ref()
            .is_some_and(|r| eff_repos.iter().any(|dr| dr == r));

    let mut best_higher_tier: Option<(CandidateTier, &OnlinePeer)> = None;
    let mut best_same_tier: Option<&OnlinePeer> = None;

    for peer in online_peers {
        if peer.effective_free < cand.cost_units {
            continue;
        }
        let peer_tier = candidate_tier(
            &peer.entry.name,
            peer.entry.preference,
            &peer.eff_taints,
            &board.home_devices,
            cand.weight_tier,
            &cand.tolerations,
            cand.affinity.as_ref(),
        );
        // Higher-tier runners never yield to lower-tier peers.
        if peer_tier < self_tier {
            continue;
        }
        // Same-tier LeastAllocated spreading: an idle runner always claims immediately
        // (preventing fixed `reserve_runs` deductions from starving smaller hosts and
        // guaranteeing livelock-freedom); a busy runner yields only to a strictly less-loaded
        // same-tier peer.
        if peer_tier == self_tier {
            if req_active_managed_units == 0 {
                continue;
            }
            let peer_is_less_loaded = peer.active_managed_units == 0
                || peer.free_ratio > req_free_ratio + LOAD_SPREAD_RATIO_EPS;
            if !peer_is_less_loaded {
                continue;
            }
        }
        if !peer_tier.prefer_device
            && req_has_warm_repo
            && !peer
                .entry
                .repos
                .iter()
                .any(|dr| Some(dr.as_str()) == cand.repo.as_deref())
        {
            continue;
        }
        let Ok(peer_runner) = filter_candidate(
            cand,
            &peer.entry.name,
            &peer.eff_taints,
            &peer.entry.capabilities,
            &peer.entry.runners,
            &peer.entry.repos,
            &peer.entry.protocol_features,
        ) else {
            continue;
        };
        let peer_backed_off = if checked_peers.contains(&peer.entry.name) {
            pc.peer_spawn_backoffs.contains(&peer.entry.name)
        } else {
            llm_spawn_fail_backoff(cx, &peer.entry.name, &peer_runner, cand)?.is_some()
        };
        if peer_backed_off {
            continue;
        }

        if peer_tier > self_tier {
            let is_better = match best_higher_tier {
                None => true,
                Some((best_tier, best_peer)) => peer_tier
                    .cmp(&best_tier)
                    .then_with(|| {
                        (peer.active_managed_units == 0).cmp(&(best_peer.active_managed_units == 0))
                    })
                    .then_with(|| peer.free_ratio.total_cmp(&best_peer.free_ratio))
                    .then_with(|| peer.effective_free.cmp(&best_peer.effective_free))
                    .then_with(|| best_peer.entry.name.cmp(&peer.entry.name))
                    .is_gt(),
            };
            if is_better {
                best_higher_tier = Some((peer_tier, peer));
            }
        } else if best_same_tier.is_none() {
            best_same_tier = Some(peer);
        }
    }

    // Cross-tier yielding takes strict precedence over same-tier load spreading and applies
    // even when the lower-tier requesting device is idle (`req_active_managed_units == 0`),
    // with a 20s anti-stranding grace window backed by SSE wakeups.
    if let Some((peer_tier, peer)) = best_higher_tier {
        let first_holds = match pc.peer_yield_first_holds {
            Some(holds) => holds,
            None => load_peer_yield_first_holds(cx, cand)?,
        };
        let now = cx.now_ms();
        let grace_elapsed = first_holds.tier_yield.is_some_and(|at| {
            let age = now.saturating_sub(at);
            (TIER_YIELD_GRACE_MS..PEER_YIELD_WINDOW_MS).contains(&age)
        });
        if grace_elapsed {
            return Ok(None);
        }
        let peer_mem = format_peer_memory_detail(peer.entry.memory.as_ref());
        return Ok(Some((
            DispatchHoldReason::TierYield,
            format!(
                "{} yielded by {} [{self_tier}] ({req_eff_free}/{req_cap}u free, {:.0}%, {req_active_managed_units}u active) to higher-tier peer {} [{peer_tier}] ({}/{}u free, {:.0}%, {}u active, cost {}u, grace {}s{peer_mem})",
                cand.title,
                device.name,
                req_free_ratio * 100.0,
                peer.entry.name,
                peer.effective_free,
                peer.cap_units,
                peer.free_ratio * 100.0,
                peer.active_managed_units,
                cand.cost_units,
                TIER_YIELD_GRACE_MS / 1000,
            ),
        )));
    }

    let Some(peer) = best_same_tier else {
        return Ok(None);
    };
    let first_holds = match pc.peer_yield_first_holds {
        Some(holds) => holds,
        None => load_peer_yield_first_holds(cx, cand)?,
    };
    let now = cx.now_ms();
    let grace_elapsed = first_holds.load_spread.is_some_and(|at| {
        let age = now.saturating_sub(at);
        (PEER_YIELD_GRACE_MS..PEER_YIELD_WINDOW_MS).contains(&age)
    });
    if grace_elapsed {
        return Ok(None);
    }

    let peer_mem = format_peer_memory_detail(peer.entry.memory.as_ref());
    Ok(Some((
        DispatchHoldReason::LoadSpread,
        format!(
            "{} yielded by {} ({req_eff_free}/{req_cap}u free, {:.0}%, {req_active_managed_units}u active) to online peer {} ({}/{}u free, {:.0}%, {}u active, cost {}u{peer_mem})",
            cand.title,
            device.name,
            req_free_ratio * 100.0,
            peer.entry.name,
            peer.effective_free,
            peer.cap_units,
            peer.free_ratio * 100.0,
            peer.active_managed_units,
            cand.cost_units,
        ),
    )))
}

/// Concurrency scopes for which a higher-ranked candidate already yielded via `load_spread`
/// during the current claim call. Lower-ranked candidates sharing any of these scopes must
/// neither claim the reserved slot nor accumulate premature `load_spread` holds/grace,
/// including across follow-up `claim_round`s when `remaining_units` shrinks below the
/// yielded candidate's `cost_units`.
#[derive(Default)]
struct YieldedScopes<'a> {
    worker_boards: HashSet<&'a BoardSlug>,
    judge_boards: HashSet<&'a BoardSlug>,
    conflict_keys: HashSet<&'a str>,
    soft_throttled_worker: bool,
    off_autopilot_verdicts: usize,
}

impl<'a> YieldedScopes<'a> {
    fn blocks(
        &self,
        cand: &Candidate,
        board: &Board,
        state: &SchedulerState,
        soft_throttled: bool,
    ) -> bool {
        if cand.kind == RunKind::Worker {
            if self.worker_boards.contains(&cand.board) {
                return true;
            }
            if self.soft_throttled_worker
                && soft_throttled
                && !cand.zero_llm
                && !board.reserve_exempt
                && !is_expedite_soft_bypass(cand, board)
            {
                return true;
            }
        }
        if is_judge_kind(cand.kind) {
            if self.judge_boards.contains(&cand.board) {
                return true;
            }
            if cand.kind == RunKind::Verdict
                && !board.autopilot
                && state
                    .off_autopilot_verdicts
                    .saturating_add(self.off_autopilot_verdicts)
                    >= HOME_VERDICTS_AT_ONCE
            {
                return true;
            }
        }
        cand.conflict_keys
            .iter()
            .any(|spec| self.conflict_keys.contains(spec.key.as_str()))
    }

    fn record(&mut self, cand: &'a Candidate, board: &Board, soft_throttled: bool) {
        if cand.kind == RunKind::Worker {
            self.worker_boards.insert(&cand.board);
            if soft_throttled && !cand.zero_llm && !board.reserve_exempt {
                self.soft_throttled_worker = true;
            }
        }
        if is_judge_kind(cand.kind) {
            self.judge_boards.insert(&cand.board);
            if cand.kind == RunKind::Verdict && !board.autopilot {
                self.off_autopilot_verdicts = self.off_autopilot_verdicts.saturating_add(1);
            }
        }
        for spec in &cand.conflict_keys {
            self.conflict_keys.insert(spec.key.as_str());
        }
    }
}

struct HoldRecord {
    key: String,
    board: BoardSlug,
    task_id: Option<TaskId>,
    reason: DispatchHoldReason,
    detail: String,
    conflict_key: Option<String>,
}

fn is_recorded_hold_reason(reason: DispatchHoldReason) -> bool {
    matches!(
        reason,
        DispatchHoldReason::Quota
            | DispatchHoldReason::ConflictKey
            | DispatchHoldReason::LeaseOverlap
            | DispatchHoldReason::Capacity
            | DispatchHoldReason::Taint
            | DispatchHoldReason::Requires
            | DispatchHoldReason::SpawnBackoff
            | DispatchHoldReason::LoadSpread
            | DispatchHoldReason::TierYield
    )
}

/// Persists compact hold telemetry rows (rate-limited to one row per `(board, task_id,
/// reason, conflict_key, policy_version)` per hour, or per `load_spread` / `tier_yield` yield
/// episode) so `GET /v1/stats/scheduler` and `conflict_hot` pathology detection have exact
/// empirical hold counts without bloating the database.
fn record_scheduler_holds(
    cx: &Ctx<'_>,
    device: &DeviceName,
    policy_version: &str,
    holds: &[HoldRecord],
    claimed_keys: &HashSet<String>,
) -> Result<()> {
    let now = cx.now_ms();
    let default_cutoff = now.saturating_sub(HOLD_DEDUP_MS);
    let mut seen_this_call: HashSet<(&str, Option<&str>, DispatchHoldReason, Option<&str>)> =
        HashSet::new();
    for hold in holds {
        if claimed_keys.contains(&hold.key) || !is_recorded_hold_reason(hold.reason) {
            continue;
        }
        let task_str = hold.task_id.as_ref().map(TaskId::as_str);
        let ck_str = hold.conflict_key.as_deref();
        if !seen_this_call.insert((hold.board.as_str(), task_str, hold.reason, ck_str)) {
            continue;
        }
        let cutoff = if hold.reason == DispatchHoldReason::LoadSpread {
            let run_floor =
                latest_candidate_run_activity_ms(cx, &hold.board, hold.task_id.as_ref())?
                    .unwrap_or(i64::MIN);
            now.saturating_sub(PEER_YIELD_GRACE_MS).max(run_floor)
        } else if hold.reason == DispatchHoldReason::TierYield {
            let run_floor =
                latest_candidate_run_activity_ms(cx, &hold.board, hold.task_id.as_ref())?
                    .unwrap_or(i64::MIN);
            now.saturating_sub(TIER_YIELD_GRACE_MS).max(run_floor)
        } else if hold.reason == DispatchHoldReason::LeaseOverlap {
            let run_floor =
                latest_candidate_run_activity_ms(cx, &hold.board, hold.task_id.as_ref())?
                    .unwrap_or(i64::MIN);
            default_cutoff.max(run_floor)
        } else {
            default_cutoff
        };
        let reason_str = enum_str(&hold.reason);
        let already: bool = if hold.reason == DispatchHoldReason::LeaseOverlap {
            let reserved_like = format!("%{LEASE_OVERLAP_RESERVED_MARKER}%");
            let yield_like = format!("%{LEASE_OVERLAP_YIELD_SUPPRESSED_MARKER}%");
            let cooldown_like = format!("%{WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER}%");
            if hold.detail.contains(LEASE_OVERLAP_RESERVED_MARKER) {
                cx.db
                    .prepare_cached(
                        "SELECT EXISTS ( \
                             SELECT 1 FROM scheduler_holds \
                             WHERE board IS ?1 AND task_id IS ?2 AND reason = ?3 \
                               AND conflict_key IS ?4 AND policy_version IS ?5 AND at > ?6 \
                               AND detail LIKE ?7 \
                         )",
                    )?
                    .query_row(
                        params![
                            hold.board.as_str(),
                            task_str,
                            &reason_str,
                            ck_str,
                            policy_version,
                            cutoff,
                            &reserved_like,
                        ],
                        |r| r.get(0),
                    )?
            } else if hold.detail.contains(LEASE_OVERLAP_YIELD_SUPPRESSED_MARKER) {
                cx.db
                    .prepare_cached(
                        "SELECT EXISTS ( \
                             SELECT 1 FROM scheduler_holds \
                             WHERE board IS ?1 AND task_id IS ?2 AND reason = ?3 \
                               AND conflict_key IS ?4 AND policy_version IS ?5 AND at > ?6 \
                               AND detail LIKE ?7 \
                         )",
                    )?
                    .query_row(
                        params![
                            hold.board.as_str(),
                            task_str,
                            &reason_str,
                            ck_str,
                            policy_version,
                            cutoff,
                            &yield_like,
                        ],
                        |r| r.get(0),
                    )?
            } else if hold
                .detail
                .contains(WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER)
            {
                cx.db
                    .prepare_cached(
                        "SELECT EXISTS ( \
                             SELECT 1 FROM scheduler_holds \
                             WHERE board IS ?1 AND task_id IS ?2 AND reason = ?3 \
                               AND conflict_key IS ?4 AND policy_version IS ?5 AND at > ?6 \
                               AND detail LIKE ?7 \
                         )",
                    )?
                    .query_row(
                        params![
                            hold.board.as_str(),
                            task_str,
                            &reason_str,
                            ck_str,
                            policy_version,
                            cutoff,
                            &cooldown_like,
                        ],
                        |r| r.get(0),
                    )?
            } else {
                cx.db
                    .prepare_cached(
                        "SELECT EXISTS ( \
                             SELECT 1 FROM scheduler_holds \
                             WHERE board IS ?1 AND task_id IS ?2 AND reason = ?3 \
                               AND conflict_key IS ?4 AND policy_version IS ?5 AND at > ?6 \
                               AND (detail IS NULL OR (detail NOT LIKE ?7 AND detail NOT LIKE ?8 AND detail NOT LIKE ?9)) \
                         )",
                    )?
                    .query_row(
                        params![
                            hold.board.as_str(),
                            task_str,
                            &reason_str,
                            ck_str,
                            policy_version,
                            cutoff,
                            &reserved_like,
                            &yield_like,
                            &cooldown_like,
                        ],
                        |r| r.get(0),
                    )?
            }
        } else {
            cx.db
                .prepare_cached(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM scheduler_holds \
                         WHERE board IS ?1 AND task_id IS ?2 AND reason = ?3 \
                           AND conflict_key IS ?4 AND policy_version IS ?5 AND at > ?6 \
                     )",
                )?
                .query_row(
                    params![
                        hold.board.as_str(),
                        task_str,
                        &reason_str,
                        ck_str,
                        policy_version,
                        cutoff
                    ],
                    |r| r.get(0),
                )?
        };
        if already {
            continue;
        }
        cx.db.execute(
            "INSERT INTO scheduler_holds ( \
                 at, board, task_id, device, reason, detail, conflict_key, policy_version \
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                now,
                hold.board.as_str(),
                task_str,
                device.as_str(),
                reason_str,
                hold.detail,
                ck_str,
                policy_version,
            ],
        )?;
    }
    Ok(())
}

fn summarize_holds(
    holds: Vec<HoldRecord>,
    claimed_keys: &HashSet<String>,
) -> Vec<DispatchHoldSummary> {
    let mut grouped: BTreeMap<DispatchHoldReason, (u32, Option<String>)> = BTreeMap::new();
    for hold in holds {
        if claimed_keys.contains(&hold.key) {
            continue;
        }
        let entry = grouped.entry(hold.reason).or_insert((0, None));
        entry.0 += 1;
        if entry.1.is_none() {
            entry.1 = Some(hold.detail);
        }
    }
    grouped
        .into_iter()
        .map(|(reason, (count, detail))| DispatchHoldSummary {
            reason,
            count,
            detail,
        })
        .collect()
}

fn is_judge_kind(kind: RunKind) -> bool {
    matches!(
        kind,
        RunKind::Review | RunKind::Verdict | RunKind::Triage | RunKind::Goal | RunKind::Curate
    )
}

fn is_llm_pull_kind(kind: RunKind) -> bool {
    matches!(
        kind,
        RunKind::Worker
            | RunKind::Review
            | RunKind::Verdict
            | RunKind::Triage
            | RunKind::Goal
            | RunKind::Curate
    )
}

pub(crate) fn effective_device_taints_for(role: DeviceRole, device_taints: &[Taint]) -> Vec<Taint> {
    let mut taints = device_taints.to_vec();
    let has_role_no_schedule = taints
        .iter()
        .any(|t| t.key == "role" && t.effect == TaintEffect::NoSchedule);
    if !has_role_no_schedule {
        match role {
            DeviceRole::Control => taints.push(Taint {
                key: "role".to_owned(),
                value: Some("control".to_owned()),
                effect: TaintEffect::NoSchedule,
            }),
            DeviceRole::ServiceHost => taints.push(Taint {
                key: "role".to_owned(),
                value: Some("service-host".to_owned()),
                effect: TaintEffect::NoSchedule,
            }),
            DeviceRole::Runner | DeviceRole::Unknown => {}
        }
    }
    taints
}

pub(crate) fn effective_device_taints(device: &DeviceEntry) -> Vec<Taint> {
    effective_device_taints_for(device.role, &device.taints)
}

fn load_active_managed_runs(cx: &Ctx<'_>) -> Result<Vec<Run>> {
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM runs r \
             WHERE r.origin = 'managed' \
               AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
             ORDER BY r.created_at, r.id"
        ))?
        .query_map([], run_row)?
        .collect::<rusqlite::Result<_>>()?)
}

fn load_live_judges(cx: &Ctx<'_>) -> Result<Vec<LiveJudgeRow>> {
    let sql = format!(
        "SELECT j.board, j.agent, j.kind, j.tasks, \
                COALESCE((SELECT a.state = 'running' FROM agents a WHERE a.id = j.agent), 1) \
         FROM judges j WHERE {LIVE_JUDGE}"
    );
    Ok(cx
        .db
        .prepare_cached(&sql)?
        .query_map(named_params! { ":now": cx.now_ms() }, |r| {
            Ok(LiveJudgeRow {
                board: parse_id(&r.get::<_, String>(0)?)?,
                agent: parse_id(&r.get::<_, String>(1)?)?,
                kind: parse_enum(&r.get::<_, String>(2)?)?,
                tasks: parse_json(&r.get::<_, String>(3)?)?,
                running: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

fn load_conflict_locks(cx: &Ctx<'_>) -> Result<HashMap<String, (u32, u32)>> {
    let mut map = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT key, COUNT(*), MIN(max_holders) FROM conflict_locks GROUP BY key",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        map.insert(
            r.get::<_, String>(0)?,
            (r.get::<_, u32>(1)?, r.get::<_, u32>(2)?),
        );
    }
    Ok(map)
}

/// Read-only view of `conflict_locks` for [`prepare_claim`] that ignores stale
/// `waiting_external` locks (`repo:*:write` or any lock on a `waiting_external` `merge` run)
/// that [`commit_claim`] will reconcile via `sweep_waiting_external_write_locks`.
fn load_conflict_locks_effective(cx: &Ctx<'_>) -> Result<HashMap<String, (u32, u32)>> {
    let mut map: HashMap<String, (u32, u32)> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT cl.key, cl.max_holders, r.state, r.kind \
         FROM conflict_locks cl \
         LEFT JOIN runs r ON r.id = cl.run_id",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let key: String = r.get(0)?;
        let max_holders: u32 = r.get(1)?;
        let state: Option<String> = r.get(2)?;
        let kind: Option<String> = r.get(3)?;
        if state.as_deref() == Some("waiting_external")
            && (kind.as_deref() == Some("merge") || crate::ops::runs::is_repo_write_lock_key(&key))
        {
            continue;
        }
        map.entry(key)
            .and_modify(|(count, min_max)| {
                *count += 1;
                *min_max = (*min_max).min(max_holders);
            })
            .or_insert((1, max_holders));
    }
    Ok(map)
}

struct DoingAndBlocked {
    doing_tasks_by_board: HashMap<BoardSlug, HashSet<TaskId>>,
    blocked_by_in_progress: HashSet<TaskId>,
}

/// Lightweight replacement for `load_tasks(doing)` inside [`commit_claim`]: loads only
/// `(task_id, board)` for `doing` tasks on active boards and `blocked_by_in_progress`
/// (blockers of `doing` tasks and active managed worker runs).
fn load_doing_and_blocked_lightweight(
    cx: &Ctx<'_>,
    active_runs: &[Run],
) -> Result<DoingAndBlocked> {
    let mut doing_tasks_by_board: HashMap<BoardSlug, HashSet<TaskId>> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT t.id, t.board FROM tasks t \
         JOIN boards b ON b.slug = t.board \
         WHERE t.status = 'doing' AND b.status = 'active'",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        let board: BoardSlug = parse_id(&r.get::<_, String>(1)?)?;
        doing_tasks_by_board.entry(board).or_default().insert(tid);
    }
    drop(rows);
    drop(stmt);

    let mut blocked_by_in_progress: HashSet<TaskId> = HashSet::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT tb.blocker FROM task_blockers tb \
         JOIN tasks t ON t.id = tb.task \
         JOIN boards b ON b.slug = t.board \
         WHERE t.status = 'doing' AND b.status = 'active'",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        blocked_by_in_progress.insert(parse_id(&r.get::<_, String>(0)?)?);
    }
    drop(rows);
    drop(stmt);

    let active_worker_task_ids: Vec<TaskId> = active_runs
        .iter()
        .filter(|r| r.kind == RunKind::Worker)
        .filter_map(|r| r.task_id.clone())
        .collect();
    if !active_worker_task_ids.is_empty() {
        let json_ids = crate::store::json_ids(active_worker_task_ids.iter().map(TaskId::as_str));
        let mut stmt = cx.db.prepare_cached(
            "SELECT blocker FROM task_blockers WHERE task IN (SELECT value FROM json_each(?1))",
        )?;
        let rows = stmt.query_map([&json_ids], |r| parse_id::<TaskId>(&r.get::<_, String>(0)?))?;
        for row in rows {
            blocked_by_in_progress.insert(row?);
        }
    }

    Ok(DoingAndBlocked {
        doing_tasks_by_board,
        blocked_by_in_progress,
    })
}

/// Computes the current serializing pre-merge head task per repo from fresh `waiting_merge_runs`
/// so concurrent pre-merge `Merge` claims preserve single-file pre-merge serialization.
///
/// Uses the exact same `(waiting_merge_active_since_ms, wip_age_promoted_priority, rank, task_id)`
/// tie-breaker as [`enumerate_candidates`] so read-phase selection and commit-phase freshness
/// verification never disagree when two sibling PRs share `active_since_ms`.
fn load_active_merge_heads_by_repo(
    cx: &Ctx<'_>,
    waiting_merge_runs: &HashMap<TaskId, &Run>,
    boards_map: &HashMap<BoardSlug, Board>,
) -> Result<HashMap<String, TaskId>> {
    let now_ms = cx.now_ms();
    struct SerializingHead<'a> {
        repo: String,
        tid: TaskId,
        run: &'a Run,
        prio: Priority,
        rank: Option<u32>,
        updated_at_ms: i64,
    }
    let mut entries: Vec<SerializingHead<'_>> = Vec::new();
    let mut repo_counts: HashMap<String, usize> = HashMap::new();
    for (tid, run) in waiting_merge_runs {
        if !is_serializing_merge_head_run(run, now_ms) {
            continue;
        }
        struct HeadRow {
            board_raw: String,
            task_repo: Option<String>,
            title: String,
            body: String,
            acceptance: String,
            prio_raw: String,
            rank: Option<u32>,
            updated_at_ms: i64,
        }
        let row: Option<HeadRow> = cx
            .db
            .prepare_cached(
                "SELECT board, repo, title, body, acceptance, priority, rank, updated_at \
                 FROM tasks WHERE id = ?1 AND status = 'review'",
            )?
            .query_row([tid.as_str()], |r| {
                Ok(HeadRow {
                    board_raw: r.get(0)?,
                    task_repo: r.get(1)?,
                    title: r.get(2)?,
                    body: r.get(3)?,
                    acceptance: r.get(4)?,
                    prio_raw: r.get(5)?,
                    rank: r.get(6)?,
                    updated_at_ms: r.get(7)?,
                })
            })
            .optional()?;
        let Some(HeadRow {
            board_raw,
            task_repo,
            title,
            body,
            acceptance,
            prio_raw,
            rank,
            updated_at_ms,
        }) = row
        else {
            continue;
        };
        let board_slug: BoardSlug = parse_id(&board_raw)?;
        let Some(board) = boards_map.get(&board_slug) else {
            continue;
        };
        let lease_repos = if task_repo.is_none() && board.repos.len() > 1 {
            load_single_task_lease_repos(cx, tid)?
        } else {
            Vec::new()
        };
        let Some(repo) = board_proto::resolve_task_repo(
            task_repo.as_deref(),
            &board.repos,
            &title,
            &body,
            &acceptance,
            &lease_repos,
        )
        .map(std::borrow::Cow::into_owned) else {
            continue;
        };
        let prio: Priority = parse_enum(&prio_raw)?;
        *repo_counts.entry(repo.clone()).or_insert(0) += 1;
        entries.push(SerializingHead {
            repo,
            tid: tid.clone(),
            run,
            prio,
            rank,
            updated_at_ms,
        });
    }

    // Only load WIP timestamps when a repo actually has >= 2 competing serializing heads
    // (0 extra SQL queries in the common 0-or-1-head case).
    let contested_ids: Vec<&TaskId> = entries
        .iter()
        .filter(|e| repo_counts.get(&e.repo).copied().unwrap_or(0) > 1)
        .map(|e| &e.tid)
        .collect();
    let wip_since_map = if contested_ids.is_empty() {
        HashMap::new()
    } else {
        load_review_wip_since_for_ids(cx, &contested_ids)?
    };

    let mut heads: HashMap<String, (i64, Priority, u32, TaskId)> = HashMap::new();
    for entry in entries {
        let effective_prio = if repo_counts.get(&entry.repo).copied().unwrap_or(0) > 1 {
            let wip_since_ms = wip_since_map
                .get(&entry.tid)
                .copied()
                .unwrap_or(entry.updated_at_ms);
            apply_wip_age_promotion(entry.prio, Some(wip_since_ms), now_ms).0
        } else {
            entry.prio
        };
        let candidate_key = (
            waiting_merge_active_since_ms(entry.run),
            effective_prio,
            entry.rank.unwrap_or(u32::MAX),
            entry.tid,
        );
        match heads.get(&entry.repo) {
            Some(existing) if *existing <= candidate_key => {}
            _ => {
                heads.insert(entry.repo, candidate_key);
            }
        }
    }
    Ok(heads
        .into_iter()
        .map(|(r, (_, _, _, tid))| (r, tid))
        .collect())
}

/// Refreshes per-board `review` and post-merge `deploy` backlog counts inside [`commit_claim`]
/// without running `load_tasks`, reusing the read-phase classification for unchanged review
/// tasks and re-classifying only tasks that entered or mutated since `read_max_event_seq`.
fn refresh_review_backlogs_lightweight(
    cx: &Ctx<'_>,
    ready: &PreparedReady,
    write_max_event_seq: i64,
) -> Result<(HashMap<BoardSlug, usize>, HashMap<BoardSlug, usize>)> {
    if !ready
        .candidates
        .iter()
        .any(|c| c.cand.kind == RunKind::Worker)
    {
        return Ok((HashMap::new(), HashMap::new()));
    }
    let rows: Vec<(TaskId, BoardSlug, i64, DeployMode)> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, t.updated_at, b.deploy_mode FROM tasks t \
             JOIN boards b ON b.slug = t.board \
             WHERE t.status = 'review' AND b.status = 'active' AND b.autopilot = 1",
        )?
        .query_map([], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_id(&r.get::<_, String>(1)?)?,
                r.get(2)?,
                parse_enum::<DeployMode>(&r.get::<_, String>(3)?)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let events_unchanged = write_max_event_seq == ready.read_max_event_seq;
    let mut review_count_by_board: HashMap<BoardSlug, usize> = HashMap::new();
    let mut deploy_backlog_by_board: HashMap<BoardSlug, usize> = HashMap::new();
    for (tid, board, updated_at, deploy_mode) in rows {
        let is_post_merge_deploy = if deploy_mode == DeployMode::Manual {
            false
        } else {
            match ready.read_review_tasks.get(&tid) {
                Some((prev_board, prev_updated, prev_deploy_mode, prev_is_deploy))
                    if events_unchanged
                        && *prev_board == board
                        && *prev_updated == updated_at
                        && *prev_deploy_mode == deploy_mode =>
                {
                    *prev_is_deploy
                }
                Some((prev_board, prev_updated, prev_deploy_mode, prev_is_deploy))
                    if *prev_board == board
                        && *prev_updated == updated_at
                        && *prev_deploy_mode == deploy_mode
                        && !cx.exists(
                            "SELECT 1 FROM events WHERE task = ?1 AND seq > ?2 \
                             AND type IN ('note_added', 'task_updated')",
                            params![tid.as_str(), ready.read_max_event_seq],
                        )? =>
                {
                    *prev_is_deploy
                }
                _ => match crate::ops::runs::standing_review_pass(cx, &tid)? {
                    Some(pass) => {
                        has_after_merge_checks(&pass.text)
                            && after_merge_ready_at(cx, &tid, pass.id)?.is_some()
                    }
                    None => false,
                },
            }
        };
        if is_post_merge_deploy {
            *deploy_backlog_by_board.entry(board).or_insert(0) += 1;
        } else {
            *review_count_by_board.entry(board).or_insert(0) += 1;
        }
    }
    Ok((review_count_by_board, deploy_backlog_by_board))
}

struct FreshDispatchView<'a> {
    active_runs: &'a [Run],
    active_task_kinds: HashSet<(TaskId, RunKind)>,
    waiting_merge_runs: HashMap<TaskId, &'a Run>,
    active_merge_head_by_repo: HashMap<String, TaskId>,
    active_boards_with_runs: HashSet<BoardSlug>,
    active_verdict_tasks: HashSet<TaskId>,
    active_triage_tasks: HashSet<TaskId>,
    active_curate_boards: HashSet<BoardSlug>,
    legacy_judge_tasks: HashSet<(JudgeKind, TaskId)>,
    legacy_boards_with_judges: HashSet<BoardSlug>,
    legacy_verdict_boards: HashSet<BoardSlug>,
    blocked_by_in_progress: HashSet<TaskId>,
    read_max_event_seq: i64,
    commit_entry_event_seq: i64,
    write_max_event_seq: i64,
}

impl FreshDispatchView<'_> {
    /// Updates in-memory freshness sets after `grant_candidate` succeeds inside [`commit_claim`]
    /// so later rounds in a `max_claims > 1` call observe runs granted in earlier rounds.
    fn record_granted(
        &mut self,
        cx: &Ctx<'_>,
        winner: &Candidate,
        granted_run_id: &RunId,
        event_seq: i64,
    ) -> Result<()> {
        self.active_boards_with_runs.insert(winner.board.clone());
        if winner.kind == RunKind::Curate {
            self.active_curate_boards.insert(winner.board.clone());
        }
        for tid in winner.task_id.iter().chain(winner.tasks.iter()) {
            self.active_task_kinds.insert((tid.clone(), winner.kind));
            match winner.kind {
                RunKind::Verdict => {
                    self.active_verdict_tasks.insert(tid.clone());
                }
                RunKind::Triage => {
                    self.active_triage_tasks.insert(tid.clone());
                }
                RunKind::Merge => {
                    self.waiting_merge_runs.remove(tid);
                }
                _ => {}
            }
        }
        if winner.kind == RunKind::Merge {
            self.waiting_merge_runs
                .retain(|_, r| r.id != *granted_run_id);
        }
        if winner.kind == RunKind::Worker
            && let Some(ref tid) = winner.task_id
        {
            let mut stmt = cx
                .db
                .prepare_cached("SELECT blocker FROM task_blockers WHERE task = ?1")?;
            let rows = stmt.query_map([tid.as_str()], |r| {
                parse_id::<TaskId>(&r.get::<_, String>(0)?)
            })?;
            for row in rows {
                self.blocked_by_in_progress.insert(row?);
            }
        }
        self.write_max_event_seq = self.write_max_event_seq.max(event_seq);
        Ok(())
    }
}

/// Fast in-memory freshness check inside [`commit_claim`] against the write-transaction's
/// active runs, live judges, doing tasks, board flags, and active merge heads.
fn is_candidate_in_memory_fresh(
    cand: &Candidate,
    board: &Board,
    state: &SchedulerState,
    fresh: &FreshDispatchView<'_>,
    default_goal_review_every_secs: Option<u64>,
) -> bool {
    match cand.kind {
        RunKind::Worker => {
            if !board.autopilot {
                return false;
            }
            let Some(ref tid) = cand.task_id else {
                return false;
            };
            if fresh
                .active_task_kinds
                .contains(&(tid.clone(), RunKind::Worker))
                || state
                    .doing_tasks_by_board
                    .get(&cand.board)
                    .is_some_and(|set| set.contains(tid))
                || fresh.blocked_by_in_progress.contains(tid)
            {
                return false;
            }
        }
        RunKind::Review => {
            if cand.is_after_merge && board.deploy_mode == DeployMode::Manual {
                return false;
            }
            for tid in &cand.tasks {
                if fresh
                    .active_task_kinds
                    .contains(&(tid.clone(), RunKind::Review))
                    || fresh
                        .active_task_kinds
                        .contains(&(tid.clone(), RunKind::Merge))
                    || fresh
                        .legacy_judge_tasks
                        .contains(&(JudgeKind::Review, tid.clone()))
                {
                    return false;
                }
            }
            if !cand.is_after_merge
                && let Some(ref tid) = cand.task_id
                && fresh
                    .active_task_kinds
                    .contains(&(tid.clone(), RunKind::Worker))
            {
                return false;
            }
        }
        RunKind::Merge => {
            if cand.is_after_merge && board.deploy_mode == DeployMode::Manual {
                return false;
            }
            for tid in &cand.tasks {
                if fresh
                    .active_task_kinds
                    .contains(&(tid.clone(), RunKind::Merge))
                    || fresh
                        .active_task_kinds
                        .contains(&(tid.clone(), RunKind::Review))
                    || fresh
                        .legacy_judge_tasks
                        .contains(&(JudgeKind::Review, tid.clone()))
                {
                    return false;
                }
            }
            if let Some((ref existing_id, RunState::WaitingExternal)) = cand.existing_run {
                let matching = fresh
                    .waiting_merge_runs
                    .values()
                    .find(|r| r.id == *existing_id);
                let Some(run) = matching else {
                    return false;
                };
                if let Some(expected_updated) = cand.existing_run_updated_at
                    && run.updated_at.timestamp_millis() != expected_updated
                {
                    return false;
                }
            } else {
                for tid in &cand.tasks {
                    if fresh.waiting_merge_runs.contains_key(tid) {
                        return false;
                    }
                }
            }
            if !cand.is_after_merge
                && let Some(ref repo) = cand.repo
                && let Some(head_id) = fresh.active_merge_head_by_repo.get(repo)
                && cand.task_id.as_ref() != Some(head_id)
            {
                return false;
            }
        }
        RunKind::Verdict => {
            if !board.verdict_judges {
                return false;
            }
            if board.autopilot
                && !crate::ops::boards::curate_disabled(board)
                && !cand.verdict_fast_lane
            {
                return false;
            }
            if !board.autopilot && fresh.legacy_verdict_boards.contains(&cand.board) {
                return false;
            }
            for tid in &cand.tasks {
                if fresh.active_verdict_tasks.contains(tid)
                    || fresh
                        .legacy_judge_tasks
                        .contains(&(JudgeKind::Verdict, tid.clone()))
                {
                    return false;
                }
            }
        }
        RunKind::Triage => {
            if !board.autopilot {
                return false;
            }
            for tid in &cand.tasks {
                if fresh.active_triage_tasks.contains(tid)
                    || fresh
                        .legacy_judge_tasks
                        .contains(&(JudgeKind::Triage, tid.clone()))
                {
                    return false;
                }
            }
        }
        RunKind::Goal => {
            if !board.autopilot
                || board.goal.trim().is_empty()
                || crate::ops::boards::goal_review_disabled(board, default_goal_review_every_secs)
            {
                return false;
            }
            if fresh.active_boards_with_runs.contains(&cand.board)
                || fresh.legacy_boards_with_judges.contains(&cand.board)
                || state
                    .doing_tasks_by_board
                    .get(&cand.board)
                    .is_some_and(|set| !set.is_empty())
            {
                return false;
            }
        }
        RunKind::Curate => {
            if !board.autopilot
                || board.kind != BoardKind::Project
                || crate::ops::boards::effective_curate_every_secs(board).is_none()
                || fresh.active_curate_boards.contains(&cand.board)
            {
                return false;
            }
        }
        RunKind::Housekeeping => {
            if !board.autopilot {
                return false;
            }
            if let Some(ref tid) = cand.task_id
                && fresh
                    .active_task_kinds
                    .contains(&(tid.clone(), RunKind::Housekeeping))
            {
                return false;
            }
        }
        RunKind::Command => {
            if !board.autopilot {
                return false;
            }
            let Some((ref existing_id, RunState::Queued)) = cand.existing_run else {
                return false;
            };
            if !fresh
                .active_runs
                .iter()
                .any(|r| r.id == *existing_id && r.state == RunState::Queued)
            {
                return false;
            }
        }
        RunKind::Interactive | RunKind::Unknown => return false,
    }
    true
}

/// Primary-key DB freshness check called inside `BEGIN IMMEDIATE` right before granting the
/// winning candidate so concurrent writes (`task_claim`, `task_update`, `task_done`,
/// `run_create`, `ask_answer`, etc.) between [`prepare_claim`] and [`commit_claim`] never
/// produce a stale grant or double-claim.
fn revalidate_candidate_db(
    cx: &Ctx<'_>,
    cand: &Candidate,
    board: &Board,
    fresh: &FreshDispatchView<'_>,
) -> Result<bool> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();
    match cand.kind {
        RunKind::Worker => {
            let Some(ref tid) = cand.task_id else {
                return Ok(false);
            };
            let sql = format!(
                "SELECT t.board, t.version, t.repo, t.requires_json, t.tolerations_json, \
                        t.conflict_keys_json, t.expedited, t.weight, t.resource_units, \
                        t.preferred_runner, t.affinity_json, t.title, t.body, t.acceptance \
                 FROM tasks t \
                 WHERE t.id = :id \
                   AND {} \
                   AND t.auto = 1 \
                   AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id)",
                ready_sql("t")
            );
            struct WorkerCheckRow {
                board: String,
                version: i64,
                repo: Option<String>,
                requires_json: Option<String>,
                tolerations_json: Option<String>,
                conflict_keys_json: Option<String>,
                expedited: bool,
                weight: Option<String>,
                resource_units: Option<u32>,
                preferred_runner: Option<String>,
                affinity_json: Option<String>,
                title: String,
                body: String,
                acceptance: String,
            }
            let row: Option<WorkerCheckRow> = cx
                .db
                .prepare_cached(&sql)?
                .query_row(
                    named_params! { ":id": tid.as_str(), ":now": now, ":cutoff": cutoff },
                    |r| {
                        Ok(WorkerCheckRow {
                            board: r.get(0)?,
                            version: r.get(1)?,
                            repo: r.get(2)?,
                            requires_json: r.get(3)?,
                            tolerations_json: r.get(4)?,
                            conflict_keys_json: r.get(5)?,
                            expedited: r.get(6)?,
                            weight: r.get(7)?,
                            resource_units: r.get(8)?,
                            preferred_runner: r.get(9)?,
                            affinity_json: r.get(10)?,
                            title: r.get(11)?,
                            body: r.get(12)?,
                            acceptance: r.get(13)?,
                        })
                    },
                )
                .optional()?;
            let Some(row) = row else {
                return Ok(false);
            };
            if row.board != cand.board.as_str() {
                return Ok(false);
            }
            if cand.task_version.is_some_and(|v| v != row.version) {
                let lease_repos = if row.repo.is_none() && board.repos.len() > 1 {
                    load_single_task_lease_repos(cx, tid)?
                } else {
                    Vec::new()
                };
                let eff_repo = board_proto::resolve_task_repo(
                    row.repo.as_deref(),
                    &board.repos,
                    &row.title,
                    &row.body,
                    &row.acceptance,
                    &lease_repos,
                )
                .map(std::borrow::Cow::into_owned);
                let task_requires: Vec<String> = row
                    .requires_json
                    .as_deref()
                    .map(parse_json)
                    .transpose()?
                    .unwrap_or_default();
                let requires = board_proto::merge_requires(&board.requires, &task_requires);
                let tolerations: Vec<TaintToleration> = row
                    .tolerations_json
                    .as_deref()
                    .map(parse_json)
                    .transpose()?
                    .unwrap_or_default();
                let explicit_keys: Vec<ConflictKeySpec> = row
                    .conflict_keys_json
                    .as_deref()
                    .map(parse_json)
                    .transpose()?
                    .unwrap_or_default();
                let derived_path_keys = derive_worker_path_conflict_keys(
                    eff_repo.as_deref(),
                    &explicit_keys,
                    &row.title,
                    &row.body,
                    &row.acceptance,
                );
                let weight: Option<ResourceWeight> =
                    row.weight.as_deref().map(parse_enum).transpose()?;
                let (weight_tier, cost_units) = weight_and_units(weight, row.resource_units);
                let affinity: Option<TaskAffinity> =
                    row.affinity_json.as_deref().map(parse_json).transpose()?;
                if eff_repo != cand.repo
                    || requires != cand.requires
                    || tolerations != cand.tolerations
                    || explicit_keys != cand.explicit_conflict_keys
                    || derived_path_keys != cand.derived_path_conflict_keys
                    || row.expedited != cand.expedited
                    || weight_tier != cand.weight_tier
                    || cost_units != cand.cost_units
                    || managed_llm_preferred_runner(row.preferred_runner) != cand.preferred_runner
                    || affinity != cand.affinity
                {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        RunKind::Review => {
            if cand.is_after_merge && board.deploy_mode == DeployMode::Manual {
                return Ok(false);
            }
            for tid in &cand.tasks {
                if !cx.exists(
                    "SELECT 1 FROM tasks WHERE id = ?1 AND board = ?2 AND status = 'review' \
                     AND wait_for_device IS NULL",
                    params![tid.as_str(), cand.board.as_str()],
                )? {
                    return Ok(false);
                }
            }
            if fresh.write_max_event_seq != fresh.read_max_event_seq {
                if cand.is_after_merge {
                    for tid in &cand.tasks {
                        let Some(pass_note) = crate::ops::runs::standing_review_pass(cx, tid)?
                        else {
                            return Ok(false);
                        };
                        if !has_after_merge_checks(&pass_note.text)
                            || after_merge_ready_at(cx, tid, pass_note.id)?.is_none()
                        {
                            return Ok(false);
                        }
                        let det_deploy_eligible = is_standard_upgrade_deploy_pass(&pass_note.text)
                            && !has_det_after_merge_fallback_note(cx, tid, pass_note.id)?;
                        if det_deploy_eligible {
                            return Ok(false);
                        }
                    }
                } else if let Some(ref tid) = cand.task_id {
                    if crate::ops::runs::standing_review_pass(cx, tid)?.is_some() {
                        return Ok(false);
                    }
                    if let Some(latest_review) = load_latest_terminal_review_run_for(cx, tid)?
                        && is_review_in_deferral_cooldown(cx, tid, &latest_review)?
                    {
                        return Ok(false);
                    }
                    let owner: Option<String> = cx
                        .db
                        .prepare_cached("SELECT owner FROM tasks WHERE id = ?1")?
                        .query_row([tid.as_str()], |r| r.get(0))
                        .optional()?
                        .flatten();
                    if let Some(owner_raw) = owner
                        && let Ok(owner_id) = owner_raw.parse::<AgentId>()
                    {
                        let owner_state: Option<String> = cx
                            .db
                            .prepare_cached("SELECT state FROM agents WHERE id = ?1")?
                            .query_row([owner_id.as_str()], |r| r.get(0))
                            .optional()?;
                        if owner_state.as_deref() == Some("running")
                            && !crate::ops::tasks::owner_left(cx, &owner_id)?
                            && !crate::ops::runs::is_finished_managed_agent(cx, &owner_id)?
                        {
                            return Ok(false);
                        }
                    }
                }
            }
            Ok(true)
        }
        RunKind::Merge => {
            if cand.is_after_merge && board.deploy_mode == DeployMode::Manual {
                return Ok(false);
            }
            for tid in &cand.tasks {
                if !cx.exists(
                    "SELECT 1 FROM tasks WHERE id = ?1 AND board = ?2 AND status = 'review' \
                     AND wait_for_device IS NULL",
                    params![tid.as_str(), cand.board.as_str()],
                )? {
                    return Ok(false);
                }
                if fresh.write_max_event_seq != fresh.read_max_event_seq {
                    if cand.existing_run.is_none()
                        && fresh.commit_entry_event_seq != fresh.read_max_event_seq
                        && cx.exists(
                            "SELECT 1 FROM events \
                             WHERE task = ?1 AND seq > ?2 AND seq <= ?3 \
                               AND type IN ('run_created', 'run_updated') \
                               AND json_extract(payload, '$.kind') = 'merge'",
                            params![
                                tid.as_str(),
                                fresh.read_max_event_seq,
                                fresh.commit_entry_event_seq,
                            ],
                        )?
                    {
                        return Ok(false);
                    }
                    let Some(pass_note) = crate::ops::runs::standing_review_pass(cx, tid)? else {
                        return Ok(false);
                    };
                    let after_merge_ready = board.deploy_mode != DeployMode::Manual
                        && has_after_merge_checks(&pass_note.text)
                        && after_merge_ready_at(cx, tid, pass_note.id)?.is_some();
                    if cand.is_after_merge {
                        if !after_merge_ready
                            || !is_standard_upgrade_deploy_pass(&pass_note.text)
                            || has_det_after_merge_fallback_note(cx, tid, pass_note.id)?
                        {
                            return Ok(false);
                        }
                    } else if after_merge_ready {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        RunKind::Verdict => {
            if fresh.commit_entry_event_seq != fresh.read_max_event_seq
                && cx.exists(
                    "SELECT 1 FROM events \
                     WHERE board = ?1 AND seq > ?2 AND seq <= ?3 \
                       AND type IN ('run_created', 'run_updated') \
                       AND json_extract(payload, '$.kind') = 'verdict'",
                    params![
                        cand.board.as_str(),
                        fresh.read_max_event_seq,
                        fresh.commit_entry_event_seq,
                    ],
                )?
            {
                return Ok(false);
            }
            let sql = format!(
                "SELECT 1 FROM tasks t \
                 WHERE t.id = :id AND t.board = :board \
                   AND {} AND t.cooled_at IS NULL",
                proposal_sql("t")
            );
            for tid in &cand.tasks {
                let exists = cx
                    .db
                    .prepare_cached(&sql)?
                    .query_row(
                        named_params! { ":id": tid.as_str(), ":board": cand.board.as_str() },
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if !exists {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        RunKind::Triage => {
            if fresh.commit_entry_event_seq != fresh.read_max_event_seq
                && cx.exists(
                    "SELECT 1 FROM events \
                     WHERE board = ?1 AND seq > ?2 AND seq <= ?3 \
                       AND type IN ('run_created', 'run_updated') \
                       AND json_extract(payload, '$.kind') = 'triage'",
                    params![
                        cand.board.as_str(),
                        fresh.read_max_event_seq,
                        fresh.commit_entry_event_seq,
                    ],
                )?
            {
                return Ok(false);
            }
            let sql = format!(
                "SELECT 1 FROM tasks t \
                 WHERE t.id = :id AND t.board = :board \
                   AND {} \
                   AND EXISTS (SELECT 1 FROM feedback ff WHERE ff.task = t.id)",
                ready_sql("t")
            );
            for tid in &cand.tasks {
                let exists = cx
                    .db
                    .prepare_cached(&sql)?
                    .query_row(
                        named_params! {
                            ":id": tid.as_str(),
                            ":board": cand.board.as_str(),
                            ":now": now,
                            ":cutoff": cutoff,
                        },
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if !exists {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        RunKind::Goal => {
            if fresh.write_max_event_seq != fresh.read_max_event_seq {
                if cx.exists(
                    "SELECT 1 FROM tasks WHERE board = ?1 AND status IN ('doing', 'review')",
                    [cand.board.as_str()],
                )? {
                    return Ok(false);
                }
                let rdy_sql = format!(
                    "SELECT 1 FROM tasks t \
                     WHERE t.board = :board AND {} AND t.auto = 1 \
                       AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id)",
                    ready_sql("t")
                );
                let has_ready = cx
                    .db
                    .prepare_cached(&rdy_sql)?
                    .query_row(
                        named_params! {
                            ":board": cand.board.as_str(),
                            ":now": now,
                            ":cutoff": cutoff,
                        },
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if has_ready {
                    return Ok(false);
                }
                if fresh.commit_entry_event_seq != fresh.read_max_event_seq
                    && cx.exists(
                        "SELECT 1 FROM events \
                         WHERE board = ?1 AND seq > ?2 AND seq <= ?3 \
                           AND type IN ('run_created', 'run_updated') \
                           AND json_extract(payload, '$.kind') = 'goal'",
                        params![
                            cand.board.as_str(),
                            fresh.read_max_event_seq,
                            fresh.commit_entry_event_seq,
                        ],
                    )?
                {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        RunKind::Curate => Ok(fresh.commit_entry_event_seq == fresh.read_max_event_seq
            || !cx.exists(
                "SELECT 1 FROM events \
                 WHERE board = ?1 AND seq > ?2 AND seq <= ?3 \
                   AND type IN ('run_created', 'run_updated') \
                   AND json_extract(payload, '$.kind') = 'curate'",
                params![
                    cand.board.as_str(),
                    fresh.read_max_event_seq,
                    fresh.commit_entry_event_seq,
                ],
            )?),
        RunKind::Housekeeping => match &cand.housekeeping_action {
            Some(HousekeepingAction::AnswerGoneAsker {
                ask_id,
                task_id,
                asker,
            }) => {
                if !cx.exists(
                    "SELECT 1 FROM asks WHERE id = ?1 AND status = 'answered' AND task = ?2",
                    params![ask_id, task_id.as_str()],
                )? {
                    return Ok(false);
                }
                let is_dispatch_asker = asker
                    .as_ref()
                    .is_some_and(|a| a.source() == board_proto::AgentSource::Dispatch);
                let task_ok = if is_dispatch_asker {
                    cx.exists(
                        "SELECT 1 FROM tasks WHERE id = ?1 AND status = 'blocked'",
                        [task_id.as_str()],
                    )?
                } else {
                    cx.exists(
                        "SELECT 1 FROM tasks t \
                         WHERE t.id = ?1 \
                           AND ( \
                               t.status IN ('doing', 'review') \
                               OR ( \
                                   t.status = 'blocked' \
                                   AND (t.auto = 1 OR t.owner IS NULL) \
                                   AND NOT EXISTS ( \
                                       SELECT 1 FROM asks oa \
                                       WHERE oa.task = t.id AND oa.status = 'open' \
                                   ) \
                               ) \
                           )",
                        [task_id.as_str()],
                    )?
                };
                if !task_ok {
                    return Ok(false);
                }
                if let Some(asker_id) = asker {
                    if cx.exists(
                        "SELECT 1 FROM sticky_wakes \
                         WHERE agent_id = ?1 AND delivered_at IS NULL \
                           AND (expires_at IS NULL OR expires_at > ?2)",
                        params![asker_id.as_str(), now],
                    )? {
                        return Ok(false);
                    }
                    if !is_dispatch_asker && fresh.write_max_event_seq != fresh.read_max_event_seq {
                        let marker = format!("ask #{ask_id}");
                        if cx.exists(
                            "SELECT 1 FROM notes n \
                             JOIN asks a ON a.id = ?2 \
                             WHERE n.task = ?1 AND n.kind = 'decision' \
                               AND n.at >= COALESCE(a.answered_at, a.created_at) \
                               AND instr(n.text, ?3) > 0",
                            params![task_id.as_str(), ask_id, marker],
                        )? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            Some(HousekeepingAction::ReleaseAwayOwner { task_id, owner, .. }) => {
                if !cx.exists(
                    "SELECT 1 FROM tasks WHERE id = ?1 AND status = 'doing' AND owner = ?2",
                    params![task_id.as_str(), owner.as_str()],
                )? {
                    return Ok(false);
                }
                if fresh.write_max_event_seq != fresh.read_max_event_seq {
                    let agent_info: Option<(String, i64, Option<i64>)> = cx
                        .db
                        .prepare_cached(
                            "SELECT state, last_seen, paused_until FROM agents WHERE id = ?1",
                        )?
                        .query_row([owner.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                        .optional()?;
                    let Some((state, last_seen, paused_until)) = agent_info else {
                        return Ok(false);
                    };
                    if (matches!(state.as_str(), "paused" | "ended")
                        && paused_until.is_some_and(|p| p > now))
                        || delegate_at_work(cx, owner)?
                    {
                        return Ok(false);
                    }
                    let has_active_run = cx.exists(
                        "SELECT 1 FROM runs \
                         WHERE (agent_id = ?1 OR (task_id = ?2 AND kind = 'worker')) \
                           AND state IN ('queued', 'leased', 'starting', 'running', 'waiting_external')",
                        params![owner.as_str(), task_id.as_str()],
                    )?;
                    if has_active_run {
                        return Ok(false);
                    }
                    if state == "running"
                        && crate::ops::runs::terminal_non_resumable_worker_run(
                            cx, owner, task_id, &state, last_seen,
                        )?
                        .is_none()
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Some(HousekeepingAction::Unknown) | None => Ok(false),
        },
        RunKind::Command => {
            let Some((ref run_id, RunState::Queued)) = cand.existing_run else {
                return Ok(false);
            };
            cx.exists(
                "SELECT 1 FROM runs WHERE id = ?1 AND state = 'queued'",
                [run_id.as_str()],
            )
        }
        RunKind::Interactive | RunKind::Unknown => Ok(false),
    }
}

/// Loads live file leases held by active `doing` or `review` tasks (or untagged live leases
/// held by an agent that currently owns a `doing` or `review` task), grouped by normalized repo.
///
/// For `review` tasks, unexpired task-tagged leases remain active even after the worker session
/// ends (until the task leaves `review`, the lease is released, or the lease TTL expires).
fn load_active_task_leases(cx: &Ctx<'_>) -> Result<ActiveTaskLeases> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();
    let mut map: ActiveTaskLeases = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT l.id, l.repo, l.glob, \
                COALESCE( \
                    l.task, \
                    (SELECT dt.id FROM tasks dt \
                     WHERE dt.owner = l.agent AND dt.status IN ('doing', 'review') \
                     ORDER BY CASE WHEN dt.status = 'doing' THEN 0 ELSE 1 END, \
                              dt.updated_at DESC \
                     LIMIT 1) \
                ), \
                l.created_at \
         FROM leases l \
         LEFT JOIN tasks lt ON lt.id = l.task \
         LEFT JOIN agents a ON a.id = l.agent \
         WHERE l.expires_at > ?1 \
           AND ( \
               lt.status = 'review' \
               OR (lt.status = 'doing' \
                   AND (a.id IS NULL OR (a.state != 'ended' AND a.last_seen > ?2))) \
               OR (l.task IS NULL \
                   AND (a.id IS NULL OR (a.state != 'ended' AND a.last_seen > ?2)) \
                   AND EXISTS ( \
                       SELECT 1 FROM tasks dt \
                       WHERE dt.owner = l.agent AND dt.status IN ('doing', 'review') \
                   )) \
           ) \
         ORDER BY l.created_at, l.id",
    )?;
    let mut rows = stmt.query(params![now, cutoff])?;
    while let Some(r) = rows.next()? {
        let lease_id: i64 = r.get(0)?;
        let repo: String = r.get(1)?;
        let glob: String = r.get(2)?;
        let task_id: Option<TaskId> = r
            .get::<_, Option<String>>(3)?
            .map(|s| parse_id(&s))
            .transpose()?;
        let created_at_ms: i64 = r.get(4)?;
        map.entry(repo).or_default().push(ActiveTaskLease {
            lease_id: Some(lease_id),
            glob,
            task_id,
            created_at_ms,
            claimed_this_call: false,
        });
    }
    Ok(map)
}

/// Batch-loads the number of open/active non-cooled dependent tasks blocked by each task in
/// `tasks` (blocker fanout for WSJF).
fn load_blocker_fanout(cx: &Ctx<'_>, tasks: &[Task]) -> Result<HashMap<TaskId, u32>> {
    if tasks.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(tasks.iter().map(|t| t.id.as_str()));
    let mut stmt = cx.db.prepare_cached(
        "SELECT b.blocker, COUNT(*) \
         FROM task_blockers b \
         JOIN tasks dep ON dep.id = b.task \
         WHERE b.blocker IN (SELECT value FROM json_each(?1)) \
           AND dep.status IN ('open', 'doing', 'review', 'blocked') \
           AND dep.cooled_at IS NULL \
         GROUP BY b.blocker",
    )?;
    let mut map = HashMap::new();
    let mut rows = stmt.query([&json_ids])?;
    while let Some(r) = rows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        let count: u32 = u32::try_from(r.get::<_, i64>(1)?.max(0)).unwrap_or(u32::MAX);
        map.insert(tid, count);
    }
    Ok(map)
}

struct WorkerNotesAndRework {
    notes: HashMap<TaskId, Vec<String>>,
    /// Open worker tasks eligible for rework boost, mapped to their `wip_since_ms` (earliest
    /// trustworthy PR or review timestamp so repeated bounces never reset WIP age).
    rework_wip_since: HashMap<TaskId, i64>,
}

fn record_min_ms(map: &mut HashMap<TaskId, i64>, tid: TaskId, at_ms: i64) {
    map.entry(tid)
        .and_modify(|cur| *cur = (*cur).min(at_ms))
        .or_insert(at_ms);
}

fn earliest_post_work_pr_note(
    pr_note_times: &HashMap<TaskId, Vec<i64>>,
    first_work_at: &HashMap<TaskId, i64>,
    tid: &TaskId,
) -> Option<i64> {
    let &work_at = first_work_at.get(tid)?;
    pr_note_times
        .get(tid)?
        .iter()
        .copied()
        .filter(|&at| at >= work_at)
        .min()
}

struct WipSignals {
    notes: HashMap<TaskId, Vec<String>>,
    review_decision_rework: HashMap<TaskId, i64>,
    review_pass_earliest: HashMap<TaskId, i64>,
    pr_note_times: HashMap<TaskId, Vec<i64>>,
    pr_evidence_earliest: HashMap<TaskId, i64>,
    first_work_at: HashMap<TaskId, i64>,
    review_run_earliest: HashMap<TaskId, i64>,
    review_entry_earliest: HashMap<TaskId, i64>,
}

/// Shared batched loader for trustworthy PR / review WIP signals across open worker rework,
/// pre-merge `Review`/`Merge` candidates, and multi-head `load_active_merge_heads_by_repo`.
///
/// Anti-backdating invariant: PR URL notes only count when recorded at or after `first_work_at`
/// (earliest started/succeeded `worker` run, `task_claimed`, `task_taken`, or `task_updated`
/// transition into `doing`), so historical PR links in proposals or verdicts never backdate WIP.
fn load_wip_signals(
    cx: &Ctx<'_>,
    task_ids: &[&TaskId],
    collect_notes: bool,
    only_query_runs_for_candidates: bool,
    collect_review_entry: bool,
) -> Result<WipSignals> {
    let mut signals = WipSignals {
        notes: HashMap::new(),
        review_decision_rework: HashMap::new(),
        review_pass_earliest: HashMap::new(),
        pr_note_times: HashMap::new(),
        pr_evidence_earliest: HashMap::new(),
        first_work_at: HashMap::new(),
        review_run_earliest: HashMap::new(),
        review_entry_earliest: HashMap::new(),
    };
    if task_ids.is_empty() {
        return Ok(signals);
    }
    let json_ids = crate::store::json_ids(task_ids.iter().map(|id| id.as_str()));

    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, agent, kind, text, at FROM notes \
             WHERE task IN (SELECT value FROM json_each(?1))",
        )?;
        let mut rows = stmt.query([&json_ids])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let agent_raw: String = r.get(1)?;
            let kind_raw: String = r.get(2)?;
            let text: String = r.get(3)?;
            let at_ms: i64 = r.get(4)?;

            if kind_raw == "decision" {
                match review_verdict(&text) {
                    Some(ReviewVerdict::Fail) => {
                        record_min_ms(&mut signals.review_decision_rework, tid.clone(), at_ms);
                    }
                    Some(ReviewVerdict::Void)
                        if agent_raw
                            .parse::<AgentId>()
                            .is_ok_and(|a| a.source() == board_proto::AgentSource::Dispatch) =>
                    {
                        record_min_ms(&mut signals.review_decision_rework, tid.clone(), at_ms);
                    }
                    Some(ReviewVerdict::Pass) => {
                        record_min_ms(&mut signals.review_pass_earliest, tid.clone(), at_ms);
                    }
                    _ => {}
                }
            }
            if note_has_pr_url(&text) {
                signals
                    .pr_note_times
                    .entry(tid.clone())
                    .or_default()
                    .push(at_ms);
            }
            if collect_notes {
                signals.notes.entry(tid).or_default().push(text);
            }
        }
    }

    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, MIN(at) FROM evidence \
             WHERE task IN (SELECT value FROM json_each(?1)) \
               AND kind = 'pr' \
             GROUP BY task",
        )?;
        let mut rows = stmt.query([&json_ids])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let at_ms: i64 = r.get(1)?;
            record_min_ms(&mut signals.pr_evidence_earliest, tid, at_ms);
        }
    }

    let query_ids: Vec<&TaskId> = if only_query_runs_for_candidates {
        task_ids
            .iter()
            .copied()
            .filter(|tid| {
                signals.review_decision_rework.contains_key(*tid)
                    || signals.pr_evidence_earliest.contains_key(*tid)
                    || signals.pr_note_times.contains_key(*tid)
            })
            .collect()
    } else {
        task_ids.to_vec()
    };
    if query_ids.is_empty() {
        return Ok(signals);
    }

    let query_json = crate::store::json_ids(query_ids.iter().map(|id| id.as_str()));
    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task_id, kind, MIN(COALESCE(started_at, created_at)) \
             FROM runs \
             WHERE task_id IN (SELECT value FROM json_each(?1)) \
               AND ((kind = 'worker' AND (started_at IS NOT NULL OR state = 'succeeded')) \
                    OR kind = 'review') \
             GROUP BY task_id, kind",
        )?;
        let mut rows = stmt.query([&query_json])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let kind: String = r.get(1)?;
            let at_ms: i64 = r.get(2)?;
            if kind == "review" {
                record_min_ms(&mut signals.review_run_earliest, tid, at_ms);
            } else {
                record_min_ms(&mut signals.first_work_at, tid, at_ms);
            }
        }
    }

    if collect_review_entry {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, \
                    CASE WHEN type = 'task_updated' AND json_extract(payload, '$.to') = 'review' \
                         THEN 'review' ELSE 'work' END AS bucket, \
                    MIN(at) \
             FROM events \
             WHERE task IN (SELECT value FROM json_each(?1)) \
               AND (type IN ('task_claimed', 'task_taken') \
                    OR (type = 'task_updated' \
                        AND json_extract(payload, '$.to') IN ('doing', 'review'))) \
             GROUP BY task, bucket",
        )?;
        let mut rows = stmt.query([&query_json])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let bucket: String = r.get(1)?;
            let at_ms: i64 = r.get(2)?;
            if bucket == "review" {
                record_min_ms(&mut signals.review_entry_earliest, tid, at_ms);
            } else {
                record_min_ms(&mut signals.first_work_at, tid, at_ms);
            }
        }
    } else {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, MIN(at) \
             FROM events \
             WHERE task IN (SELECT value FROM json_each(?1)) \
               AND (type IN ('task_claimed', 'task_taken') \
                    OR (type = 'task_updated' AND json_extract(payload, '$.to') = 'doing')) \
             GROUP BY task",
        )?;
        let mut rows = stmt.query([&query_json])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let at_ms: i64 = r.get(1)?;
            record_min_ms(&mut signals.first_work_at, tid, at_ms);
        }
    }

    Ok(signals)
}

/// Batch-loads note texts (for pre-dispatch file-path extraction) and identifies open worker
/// tasks eligible for the bounded draft-PR rework boost along with their trustworthy
/// `wip_since_ms` (earliest PR/review timestamp):
/// 1. Any `decision` note carrying `review: fail` (including deterministic
///    `review: fail (conflict rework)` bounces) or a dispatcher-authored (`dispatch:*`)
///    `review: void` reopen note; OR
/// 2. A prior started/succeeded `worker` run (or `task_claimed`/`task_taken`/`-> doing`
///    transition) paired with either `pr` evidence or a PR URL note recorded at or after
///    that work started.
fn load_worker_notes_and_rework(cx: &Ctx<'_>, tasks: &[Task]) -> Result<WorkerNotesAndRework> {
    let task_ids: Vec<&TaskId> = tasks.iter().map(|t| &t.id).collect();
    let signals = load_wip_signals(cx, &task_ids, true, true, false)?;

    let mut rework_wip_since: HashMap<TaskId, i64> = HashMap::new();
    for tid in task_ids {
        let post_work_pr =
            earliest_post_work_pr_note(&signals.pr_note_times, &signals.first_work_at, tid);
        let has_decision_rework = signals.review_decision_rework.contains_key(tid);
        let has_pr_rework = signals.first_work_at.contains_key(tid)
            && (signals.pr_evidence_earliest.contains_key(tid) || post_work_pr.is_some());
        if !has_decision_rework && !has_pr_rework {
            continue;
        }
        if let Some(since_ms) = [
            signals.pr_evidence_earliest.get(tid).copied(),
            post_work_pr,
            signals.review_decision_rework.get(tid).copied(),
            signals.review_pass_earliest.get(tid).copied(),
            signals.review_run_earliest.get(tid).copied(),
        ]
        .into_iter()
        .flatten()
        .min()
        {
            rework_wip_since.insert(tid.clone(), since_ms);
        }
    }

    Ok(WorkerNotesAndRework {
        notes: signals.notes,
        rework_wip_since,
    })
}

/// Batch-loads the earliest trustworthy PR / review open timestamp (`wip_since_ms`) for tasks
/// in `review` so pre-merge `Review` and `Merge` candidates age continuously from when their
/// PR / review WIP first started rather than resetting on bounces or `task.updated_at`.
fn load_review_wip_since(cx: &Ctx<'_>, tasks: &[Task]) -> Result<HashMap<TaskId, i64>> {
    let task_ids: Vec<&TaskId> = tasks.iter().map(|t| &t.id).collect();
    load_review_wip_since_for_ids(cx, &task_ids)
}

fn load_review_wip_since_for_ids(
    cx: &Ctx<'_>,
    task_ids: &[&TaskId],
) -> Result<HashMap<TaskId, i64>> {
    let signals = load_wip_signals(cx, task_ids, false, false, true)?;
    let mut wip_since_map: HashMap<TaskId, i64> = HashMap::new();
    for tid in task_ids {
        let post_work_pr =
            earliest_post_work_pr_note(&signals.pr_note_times, &signals.first_work_at, tid);
        if let Some(since_ms) = [
            signals.pr_evidence_earliest.get(tid).copied(),
            post_work_pr,
            signals.review_decision_rework.get(tid).copied(),
            signals.review_pass_earliest.get(tid).copied(),
            signals.review_run_earliest.get(tid).copied(),
            signals.review_entry_earliest.get(tid).copied(),
        ]
        .into_iter()
        .flatten()
        .min()
        {
            wip_since_map.insert((*tid).clone(), since_ms);
        }
    }
    Ok(wip_since_map)
}

#[derive(Default)]
struct PriorLeaseAttempt {
    actor: Option<String>,
    started_at: Option<i64>,
    has_lease_created: bool,
    closed: bool,
    reached_review: bool,
    had_lease_conflict: bool,
    /// `(normalized_glob, repo)` entries still retained in this attempt.
    globs: Vec<(String, Option<String>)>,
    /// Every `(normalized_glob, repo)` leased during this attempt before explicit releases.
    /// Used as a fallback when the attempt hit a lease conflict and explicitly released all
    /// of its leases purely to yield back to `open`.
    all_globs: Vec<(String, Option<String>)>,
}

fn normalize_prior_glob(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let clean = trimmed.strip_prefix("./").unwrap_or(trimmed);
    (!clean.is_empty()).then(|| clean.to_owned())
}

/// Batch-loads active (else historical `lease_created`) repository keys for tasks that lack
/// an explicit `task.repo` on multi-repo boards.
pub(crate) fn load_task_lease_repos(
    cx: &Ctx<'_>,
    tasks: &[Task],
    boards_map: &HashMap<BoardSlug, Board>,
) -> Result<HashMap<TaskId, Vec<String>>> {
    let target_ids: Vec<&str> = tasks
        .iter()
        .filter(|t| t.repo.is_none() && boards_map.get(&t.board).is_some_and(|b| b.repos.len() > 1))
        .map(|t| t.id.as_str())
        .collect();
    load_lease_repos_for_ids(cx, &target_ids)
}

pub(crate) fn load_single_task_lease_repos(cx: &Ctx<'_>, task_id: &TaskId) -> Result<Vec<String>> {
    let mut map = load_lease_repos_for_ids(cx, &[task_id.as_str()])?;
    Ok(map.remove(task_id).unwrap_or_default())
}

fn load_lease_repos_for_ids(
    cx: &Ctx<'_>,
    task_ids: &[&str],
) -> Result<HashMap<TaskId, Vec<String>>> {
    if task_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(task_ids.iter().copied());
    let now = cx.now_ms();
    let mut out: HashMap<TaskId, Vec<String>> = HashMap::new();
    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, repo FROM leases \
             WHERE task IN (SELECT value FROM json_each(?1)) \
               AND expires_at > ?2 \
             ORDER BY created_at, id",
        )?;
        let mut rows = stmt.query(params![&json_ids, now])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let repo: String = r.get(1)?;
            let entry = out.entry(tid).or_default();
            if !entry.contains(&repo) {
                entry.push(repo);
            }
        }
    }
    let missing_ids: Vec<&str> = task_ids
        .iter()
        .copied()
        .filter(|id| !out.keys().any(|tid| tid.as_str() == *id))
        .collect();
    if !missing_ids.is_empty() {
        let missing_json = crate::store::json_ids(missing_ids.into_iter());
        let mut stmt = cx.db.prepare_cached(
            "SELECT task, json_extract(payload, '$.repo') FROM events \
             WHERE task IN (SELECT value FROM json_each(?1)) \
               AND type = 'lease_created' \
             ORDER BY seq ASC",
        )?;
        let mut rows = stmt.query([&missing_json])?;
        while let Some(r) = rows.next()? {
            let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
            let Some(repo) = r.get::<_, Option<String>>(1)? else {
                continue;
            };
            let entry = out.entry(tid).or_default();
            if !entry.contains(&repo) {
                entry.push(repo);
            }
        }
    }
    Ok(out)
}

pub(crate) fn effective_task_repo(
    task: &Task,
    board: &Board,
    lease_repos: &[String],
) -> Option<String> {
    board_proto::resolve_task_repo(
        task.repo.as_deref(),
        &board.repos,
        &task.title,
        &task.body,
        &task.acceptance,
        lease_repos,
    )
    .map(std::borrow::Cow::into_owned)
}

/// Batch-loads prior `lease_created` globs recorded for `tasks` (for retry overlap avoidance),
/// restricted to each task's latest lease-holding attempt, excluding globs explicitly released
/// via `DELETE /v1/leases/{id}`, and narrowing completed (`review`-reached) attempts to actually
/// touched files when the worker recorded `touches` in the matching repo.
fn load_prior_lease_globs(cx: &Ctx<'_>, tasks: &[Task]) -> Result<HashMap<TaskId, Vec<String>>> {
    if tasks.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(tasks.iter().map(|t| t.id.as_str()));
    let mut stmt = cx.db.prepare_cached(
        "SELECT task, at, type, actor, board, payload \
         FROM events \
         WHERE task IN (SELECT value FROM json_each(?1)) \
           AND ( \
               type IN ('task_claimed', 'lease_created', 'lease_released') \
               OR (type = 'task_updated' \
                   AND json_extract(payload, '$.to') IN ('open', 'review', 'done', 'dropped')) \
           ) \
         ORDER BY task, seq ASC",
    )?;

    let mut state_by_task: HashMap<TaskId, (PriorLeaseAttempt, Option<PriorLeaseAttempt>)> =
        HashMap::new();
    let mut rows = stmt.query([&json_ids])?;
    while let Some(r) = rows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        let at_ms: i64 = r.get(1)?;
        let ev_type: String = r.get(2)?;
        let actor: String = r.get(3)?;
        let board: Option<String> = r.get(4)?;
        let payload_raw: String = r.get(5)?;
        let payload: serde_json::Value = serde_json::from_str(&payload_raw).unwrap_or_default();

        let (current, last_with_leases) = state_by_task.entry(tid).or_default();
        match ev_type.as_str() {
            "task_claimed" => {
                if current.has_lease_created {
                    if current.closed || current.actor.as_deref() != Some(actor.as_str()) {
                        *last_with_leases = Some(std::mem::take(current));
                        current.actor = Some(actor);
                        current.started_at = Some(at_ms);
                    } else {
                        current.started_at =
                            Some(current.started_at.map_or(at_ms, |prev| prev.min(at_ms)));
                    }
                } else {
                    current.actor = Some(actor);
                    current.started_at = Some(at_ms);
                    current.closed = false;
                    current.reached_review = false;
                }
            }
            "lease_created" => {
                if current.has_lease_created && current.closed {
                    *last_with_leases = Some(std::mem::take(current));
                    current.actor = Some(actor.clone());
                    current.started_at = Some(at_ms);
                } else {
                    if current.actor.is_none() {
                        current.actor = Some(actor.clone());
                    }
                    if current.started_at.is_none() {
                        current.started_at = Some(at_ms);
                    }
                }
                current.has_lease_created = true;
                let had_conflict = payload
                    .get("conflicts")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0)
                    > 0
                    || payload
                        .get("conflict_lease_ids")
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|arr| !arr.is_empty());
                if had_conflict {
                    current.had_lease_conflict = true;
                }
                let repo = payload
                    .get("repo")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned);
                if let Some(arr) = payload.get("globs").and_then(serde_json::Value::as_array) {
                    for g in arr.iter().filter_map(serde_json::Value::as_str) {
                        if let Some(clean) = normalize_prior_glob(g) {
                            if !current
                                .globs
                                .iter()
                                .any(|(eg, er)| eg == &clean && er == &repo)
                            {
                                current.globs.push((clean.clone(), repo.clone()));
                            }
                            if !current
                                .all_globs
                                .iter()
                                .any(|(eg, er)| eg == &clean && er == &repo)
                            {
                                current.all_globs.push((clean, repo.clone()));
                            }
                        }
                    }
                }
            }
            "lease_released" => {
                // `DELETE /v1/leases/{id}` emits `board IS NULL` with no `$.agent` field;
                // bulk releases (`release_for_task` / `release_for_task_owner`) set both.
                let is_explicit = board.is_none() && payload.get("agent").is_none();
                if is_explicit {
                    if let Some(glob) = payload
                        .get("glob")
                        .and_then(serde_json::Value::as_str)
                        .and_then(normalize_prior_glob)
                    {
                        let rel_repo = payload.get("repo").and_then(serde_json::Value::as_str);
                        current.globs.retain(|(g, r)| {
                            if g != &glob {
                                return true;
                            }
                            match (r.as_deref(), rel_repo) {
                                (Some(a), Some(b)) => a != b,
                                _ => false,
                            }
                        });
                    }
                } else {
                    current.closed = true;
                }
            }
            "task_updated" => match payload.get("to").and_then(serde_json::Value::as_str) {
                Some("review") => {
                    current.reached_review = true;
                }
                Some("open" | "done" | "dropped") => {
                    current.closed = true;
                }
                _ => {}
            },
            _ => {}
        }
    }
    drop(rows);

    let mut chosen_by_task: HashMap<TaskId, PriorLeaseAttempt> = HashMap::new();
    let mut review_actors: HashSet<String> = HashSet::new();
    for (tid, (current, last_with_leases)) in state_by_task {
        let chosen = if current.has_lease_created {
            Some(current)
        } else {
            last_with_leases
        };
        if let Some(mut attempt) = chosen {
            // When a worker hits a lease conflict and explicitly releases every lease to
            // yield back to `open`, preserve the attempted globs so subsequent dispatches
            // still avoid overlapping any OTHER peer that later holds the same hot files.
            if attempt.globs.is_empty()
                && attempt.had_lease_conflict
                && !attempt.reached_review
                && !attempt.all_globs.is_empty()
            {
                attempt.globs = std::mem::take(&mut attempt.all_globs);
            }
            if !attempt.globs.is_empty() {
                if attempt.reached_review
                    && let Some(ref actor) = attempt.actor
                {
                    review_actors.insert(actor.clone());
                }
                chosen_by_task.insert(tid, attempt);
            }
        }
    }

    // For completed attempts that reached `review`, batch-load recorded file `touches` so
    // speculative/unmodified leased globs do not poison subsequent rework runs.
    let mut touches_by_agent: HashMap<String, Vec<(String, String, i64)>> = HashMap::new();
    if !review_actors.is_empty() {
        let agents_json = crate::store::json_ids(review_actors.iter().map(String::as_str));
        let mut tstmt = cx.db.prepare_cached(
            "SELECT agent, repo, path, at FROM touches \
             WHERE agent IN (SELECT value FROM json_each(?1)) \
             ORDER BY agent, path",
        )?;
        let mut trows = tstmt.query([&agents_json])?;
        while let Some(r) = trows.next()? {
            let agent: String = r.get(0)?;
            let repo: String = r.get(1)?;
            let path: String = r.get(2)?;
            let at_ms: i64 = r.get(3)?;
            touches_by_agent
                .entry(agent)
                .or_default()
                .push((repo, path, at_ms));
        }
    }

    let mut map: HashMap<TaskId, Vec<String>> = HashMap::new();
    for (tid, attempt) in chosen_by_task {
        let mut narrowed: Vec<String> = Vec::new();
        if attempt.reached_review
            && let Some(ref actor) = attempt.actor
            && let Some(agent_touches) = touches_by_agent.get(actor)
        {
            let started_at = attempt.started_at.unwrap_or(i64::MIN);
            let mut seen = HashSet::new();
            for (touch_repo, touch_path, touch_at) in agent_touches {
                if *touch_at < started_at {
                    continue;
                }
                let Some(clean_touch) = normalize_prior_glob(touch_path) else {
                    continue;
                };
                let matches_leased = attempt.globs.iter().any(|(g, r)| {
                    r.as_deref().is_none_or(|rr| rr == touch_repo.as_str())
                        && crate::ops::leases::globs_overlap(&clean_touch, g)
                });
                if matches_leased && seen.insert(clean_touch.clone()) {
                    narrowed.push(clean_touch);
                }
            }
        }
        let globs = if !narrowed.is_empty() {
            narrowed
        } else {
            let mut seen = HashSet::new();
            attempt
                .globs
                .into_iter()
                .filter_map(|(g, _)| seen.insert(g.clone()).then_some(g))
                .collect()
        };
        if !globs.is_empty() {
            map.insert(tid, globs);
        }
    }
    Ok(map)
}

/// Minimum literal directory segments before a glob wildcard (`*`, `?`, `[`, `{`) required
/// for heuristic `lease_overlap` extraction and hot-file reservation (`infra/ansible/**` has
/// depth 2; repo-wide globs like `infra/**`, `crates/*`, and `**/models--*` have depth 0–1).
const MIN_HEURISTIC_GLOB_DIR_DEPTH: usize = 2;

fn static_dir_depth(glob: &str) -> usize {
    let literal = glob.find(['*', '?', '[', '{']).map_or(glob, |i| &glob[..i]);
    let dir = literal.rfind('/').map_or("", |i| &literal[..i]);
    dir.split('/').filter(|seg| !seg.is_empty()).count()
}

fn is_scoped_glob_for_scheduling(path: &str) -> bool {
    if !path.contains(['*', '?', '[', '{']) {
        return true;
    }
    static_dir_depth(path) >= MIN_HEURISTIC_GLOB_DIR_DEPTH
}

fn strip_markdown_wrappers(mut s: &str) -> &str {
    loop {
        let trimmed = s
            .trim_matches(['`', '"', '\'', '(', ')', '[', ']', '<', '>', ',', ';', ':'])
            .trim_end_matches(['.', '!', '?']);
        let next = if let Some(inner) = trimmed
            .strip_prefix("**")
            .and_then(|x| x.strip_suffix("**"))
        {
            inner
        } else if let Some(inner) = trimmed
            .strip_prefix("~~")
            .and_then(|x| x.strip_suffix("~~"))
        {
            inner
        } else if let Some(inner) = trimmed
            .strip_prefix("__")
            .and_then(|x| x.strip_suffix("__"))
        {
            inner
        } else if trimmed.len() >= 2
            && trimmed.starts_with('*')
            && trimmed.ends_with('*')
            && !trimmed.starts_with("**")
            && !trimmed.ends_with("**")
        {
            &trimmed[1..trimmed.len() - 1]
        } else if let Some(rest) = trimmed.strip_prefix("**")
            && !rest.starts_with('/')
        {
            rest
        } else if let Some(rest) = trimmed.strip_suffix("**")
            && !rest.ends_with('/')
        {
            rest
        } else if trimmed != s {
            trimmed
        } else {
            return trimmed;
        };
        if next == s {
            return trimmed;
        }
        s = next;
    }
}

fn is_plausible_path_token(raw: &str) -> Option<String> {
    let trimmed = strip_markdown_wrappers(raw);
    if trimmed.is_empty() || trimmed.len() > 200 {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("mailto:")
        || lower.starts_with("file://")
    {
        return None;
    }
    // Strip trailing `#L10-L20` or `:42` / `:42-50` line-number suffixes, then strip any
    // remaining markdown wrappers (e.g. `` `crates/a.rs`:42 `` -> `crates/a.rs`).
    let no_frag = trimmed.split('#').next().unwrap_or(trimmed);
    let no_line = match no_frag.rsplit_once(':') {
        Some((head, tail))
            if !tail.is_empty()
                && tail
                    .chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '-' | ':')) =>
        {
            head
        }
        _ => no_frag,
    };
    let unwrapped = strip_markdown_wrappers(no_line);
    let clean = unwrapped.strip_prefix("./").unwrap_or(unwrapped);
    if clean.starts_with('/')
        || clean.starts_with("../")
        || clean.contains("..")
        || clean.contains("//")
    {
        return None;
    }
    if !clean.contains('/') {
        const ROOT_FILENAMES: &[&str] = &[
            "README.md",
            "Cargo.toml",
            "Cargo.lock",
            "GEMINI.md",
            "CLAUDE.md",
            "AGENTS.md",
            "package.json",
            "package.blood",
            "pyproject.toml",
            "config.example.toml",
            "Dockerfile",
            "Containerfile",
            "Makefile",
            "Justfile",
        ];
        return ROOT_FILENAMES.contains(&clean).then(|| clean.to_owned());
    }
    if !clean
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/' | '*' | '?'))
    {
        return None;
    }
    if clean.contains("**")
        && clean
            .split('/')
            .any(|seg| seg.contains("**") && seg != "**")
    {
        return None;
    }
    if clean.ends_with('/') {
        let dir = clean.trim_end_matches('/');
        if dir.is_empty() {
            return None;
        }
        let glob = format!("{dir}/**");
        return is_scoped_glob_for_scheduling(&glob).then_some(glob);
    }
    if clean.contains(['*', '?']) {
        return is_scoped_glob_for_scheduling(clean).then(|| clean.to_owned());
    }
    const EXTS: &[&str] = &[
        ".rs",
        ".ts",
        ".tsx",
        ".js",
        ".jsx",
        ".mjs",
        ".cjs",
        ".mts",
        ".cts",
        ".sql",
        ".toml",
        ".md",
        ".mdx",
        ".json",
        ".jsonl",
        ".yml",
        ".yaml",
        ".sh",
        ".zsh",
        ".bash",
        ".fish",
        ".ps1",
        ".bat",
        ".py",
        ".css",
        ".scss",
        ".html",
        ".svg",
        ".svelte",
        ".vue",
        ".go",
        ".c",
        ".h",
        ".cpp",
        ".hpp",
        ".swift",
        ".kt",
        ".java",
        ".rb",
        ".xml",
        ".txt",
        ".lock",
        ".proto",
        ".nix",
        ".hcl",
        ".conf",
        ".cfg",
        ".ini",
        ".service",
        ".timer",
        ".socket",
        ".target",
        ".plist",
        ".j2",
        ".jinja2",
        ".tmpl",
        ".ctmpl",
        ".tf",
        ".tfvars",
        ".blood",
        ".lean",
        ".cs",
        ".unity",
        ".prefab",
        ".mat",
        ".asset",
        ".anim",
        ".controller",
        ".tex",
        ".bib",
        ".zig",
        ".ex",
        ".exs",
        ".hs",
        ".ml",
        ".mli",
        ".graphql",
    ];
    let clean_lower = clean.to_ascii_lowercase();
    if EXTS.iter().any(|ext| clean_lower.ends_with(ext)) {
        return Some(clean.to_owned());
    }
    const KNOWN_BASENAMES: &[&str] = &[
        "Dockerfile",
        "Containerfile",
        "Makefile",
        "Justfile",
        "Caddyfile",
        "Procfile",
    ];
    if let Some((_, base)) = clean.rsplit_once('/')
        && KNOWN_BASENAMES.contains(&base)
    {
        return Some(clean.to_owned());
    }
    None
}

fn is_url_token(raw: &str) -> bool {
    let trimmed = strip_markdown_wrappers(raw).to_ascii_lowercase();
    trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("mailto:")
        || trimmed.starts_with("file://")
}

fn push_plausible_path(
    candidate: &str,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
    cap: usize,
) -> bool {
    if out.len() >= cap {
        return false;
    }
    if let Some(path) = is_plausible_path_token(candidate) {
        if seen.insert(path.clone()) {
            out.push(path);
        }
        return true;
    }
    false
}

fn extract_paths_from_text_capped(
    text: &str,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
    cap: usize,
) {
    for tok in text.split_whitespace() {
        if out.len() >= cap {
            break;
        }
        if is_url_token(tok) {
            continue;
        }
        if push_plausible_path(tok, out, seen, cap) {
            continue;
        }
        // Handle Markdown links `[label](target)` where target may be a repo-relative path.
        if let Some((label, target)) = tok.split_once("](") {
            push_plausible_path(label, out, seen, cap);
            push_plausible_path(target, out, seen, cap);
            continue;
        }
        // Handle comma-separated path lists without spaces (e.g. `src/a.rs,src/b.rs`) and
        // `flag=path` / `key=path` forms (e.g. `--file=crates/board/src/daemon.rs`).
        let parts: Vec<&str> = if tok.contains(',') {
            tok.split(',').collect()
        } else {
            vec![tok]
        };
        for part in parts {
            if out.len() >= cap {
                break;
            }
            if is_url_token(part) {
                continue;
            }
            if push_plausible_path(part, out, seen, cap) {
                continue;
            }
            if let Some((_, rhs)) = part.split_once('=')
                && !is_url_token(rhs)
            {
                push_plausible_path(rhs, out, seen, cap);
            }
        }
    }
}

fn extract_paths_from_text(text: &str, out: &mut Vec<String>, seen: &mut HashSet<String>) {
    extract_paths_from_text_capped(text, out, seen, MAX_LIKELY_PATHS_PER_TASK);
}

fn extract_task_text_paths(title: &str, body: &str, acceptance: &str, cap: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    extract_paths_from_text_capped(title, &mut out, &mut seen, cap);
    extract_paths_from_text_capped(body, &mut out, &mut seen, cap);
    extract_paths_from_text_capped(acceptance, &mut out, &mut seen, cap);
    out
}

fn derive_worker_path_conflict_keys(
    repo: Option<&str>,
    explicit_conflict_keys: &[ConflictKeySpec],
    title: &str,
    body: &str,
    acceptance: &str,
) -> Vec<ConflictKeySpec> {
    if !explicit_conflict_keys.is_empty() {
        return Vec::new();
    }
    let Some(repo) = repo else {
        return Vec::new();
    };
    extract_task_text_paths(title, body, acceptance, MAX_DERIVED_PATH_CONFLICT_KEYS)
        .into_iter()
        .filter(|path| is_scoped_glob_for_scheduling(path))
        .map(|path| ConflictKeySpec {
            key: derived_path_conflict_key(repo, &path),
            max: 1,
        })
        .collect()
}

fn collect_likely_paths(
    task: &Task,
    notes: Option<&[String]>,
    prior_globs: Option<&[String]>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    if let Some(globs) = prior_globs {
        for g in globs {
            if out.len() >= MAX_LIKELY_PATHS_PER_TASK {
                break;
            }
            let clean = g.trim().strip_prefix("./").unwrap_or(g.trim());
            if !clean.is_empty() && seen.insert(clean.to_owned()) {
                out.push(clean.to_owned());
            }
        }
    }
    for spec in &task.conflict_keys {
        if out.len() >= MAX_LIKELY_PATHS_PER_TASK {
            break;
        }
        let rest = parse_derived_path_conflict_key(&spec.key)
            .map(|(_, path)| path)
            .or_else(|| spec.key.strip_prefix("path:"))
            .or_else(|| spec.key.strip_prefix("file:"))
            .or_else(|| spec.key.strip_prefix("glob:"));
        if let Some(p) = rest {
            let clean = p.trim().strip_prefix("./").unwrap_or(p.trim());
            if !clean.is_empty() && seen.insert(clean.to_owned()) {
                out.push(clean.to_owned());
            }
        }
    }
    extract_paths_from_text(&task.title, &mut out, &mut seen);
    extract_paths_from_text(&task.body, &mut out, &mut seen);
    extract_paths_from_text(&task.acceptance, &mut out, &mut seen);
    if let Some(notes) = notes {
        for n in notes {
            extract_paths_from_text(n, &mut out, &mut seen);
        }
    }
    out
}

fn is_lease_yield_note(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("lease_overlap") {
        return true;
    }
    if !lower.contains("lease") {
        return false;
    }
    const YIELD_CUES: &[&str] = &[
        "overlap", "conflict", "yield", "earlier", "senior", "held by", "holds", "stop", "reopen",
        "defer", "wait", "return", "releas", "block",
    ];
    YIELD_CUES.iter().any(|cue| lower.contains(cue))
}

/// Maximum lease IDs expanded from a single `#start-#end` range in a yield note.
const MAX_LEASE_ID_RANGE_SPAN: i64 = 64;

fn parse_lease_id_token(tok: &str, out: &mut Vec<i64>) -> bool {
    let mut parsed_any = false;
    for part in tok.split('/') {
        let part = part.trim_matches([',', ';', '(', ')', '[', ']']);
        if let Some((start_s, end_s)) = part.split_once('-').or_else(|| part.split_once('\u{2013}'))
            && let Some(start_digits) = start_s.strip_prefix('#')
            && !start_digits.is_empty()
            && start_digits.bytes().all(|b| b.is_ascii_digit())
            && let Some(end_digits) = end_s.strip_prefix('#').or(Some(end_s))
            && !end_digits.is_empty()
            && end_digits.bytes().all(|b| b.is_ascii_digit())
            && let (Ok(start), Ok(end)) = (start_digits.parse::<i64>(), end_digits.parse::<i64>())
            && start <= end
            && end.saturating_sub(start) < MAX_LEASE_ID_RANGE_SPAN
        {
            for lid in start..=end {
                if !out.contains(&lid) {
                    out.push(lid);
                }
            }
            parsed_any = true;
            continue;
        }
        if let Some(digits) = part.strip_prefix('#')
            && !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && let Ok(lid) = digits.parse::<i64>()
        {
            if !out.contains(&lid) {
                out.push(lid);
            }
            parsed_any = true;
        }
    }
    parsed_any
}

fn extract_referenced_task_ids_and_lease_ids(
    text: &str,
    self_id: &TaskId,
) -> (Vec<TaskId>, Vec<i64>) {
    let mut tasks = Vec::new();
    let mut lease_ids = Vec::new();
    let mut prev_was_lease = false;
    for raw in text.split_whitespace() {
        let trimmed = raw
            .trim_matches([
                '`', '"', '\'', '(', ')', '[', ']', '<', '>', ',', ';', ':', '*',
            ])
            .trim_end_matches(['.', '!', '?']);
        let parsed_lease_id = if prev_was_lease {
            parse_lease_id_token(trimmed, &mut lease_ids)
        } else {
            false
        };
        let keep_conjunction =
            prev_was_lease && (trimmed.eq_ignore_ascii_case("and") || trimmed == "&");
        prev_was_lease = parsed_lease_id
            || keep_conjunction
            || trimmed.eq_ignore_ascii_case("lease")
            || trimmed.eq_ignore_ascii_case("leases");
        let task_token = trimmed
            .strip_suffix("'s")
            .or_else(|| trimmed.strip_suffix("\u{2019}s"))
            .unwrap_or(trimmed);
        if let Ok(tid) = task_token.parse::<TaskId>()
            && &tid != self_id
            && !tasks.contains(&tid)
        {
            tasks.push(tid);
        }
    }
    (tasks, lease_ids)
}

/// Batch-loads post-yield suppression signals for open worker candidates whose latest attempt
/// yielded back to `open` due to an overlapping lease (via `lease_created.conflict_lease_ids`
/// and/or a lease-yield note naming the conflicting peer task or lease ID), or whose latest
/// managed worker exited cleanly with zero commits returning the task to `open`.
fn load_lease_yield_suppressions(
    cx: &Ctx<'_>,
    tasks: &[Task],
) -> Result<HashMap<TaskId, LeaseYieldSuppression>> {
    if tasks.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(tasks.iter().map(|t| t.id.as_str()));

    #[derive(Default)]
    struct YieldAttemptState {
        attempt_start_ms: Option<i64>,
        attempt_actor: Option<String>,
        reached_review: bool,
        last_non_yield_ms: Option<i64>,
        conflict_lease_ids: Vec<i64>,
        latest_yield: Option<LatestYieldWindow>,
    }
    struct LatestYieldWindow {
        started_at_ms: i64,
        yield_at_ms: i64,
        actors: Vec<String>,
        conflict_lease_ids: Vec<i64>,
        returned_from_doing: bool,
        managed_succeeded_ended_at_ms: Option<i64>,
    }

    let mut by_task: HashMap<TaskId, YieldAttemptState> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT task, at, type, actor, payload \
         FROM events \
         WHERE task IN (SELECT value FROM json_each(?1)) \
           AND ( \
               type IN ('task_claimed', 'lease_created', 'task_released') \
               OR (type = 'task_updated' \
                   AND json_extract(payload, '$.to') IN ('open', 'review', 'done', 'dropped')) \
           ) \
         ORDER BY task, seq ASC",
    )?;
    let mut rows = stmt.query([&json_ids])?;
    while let Some(r) = rows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        let at_ms: i64 = r.get(1)?;
        let ev_type: String = r.get(2)?;
        let actor: String = r.get(3)?;
        let payload_raw: String = r.get(4)?;
        let payload: serde_json::Value = serde_json::from_str(&payload_raw).unwrap_or_default();

        let st = by_task.entry(tid).or_default();
        match ev_type.as_str() {
            "task_claimed" => {
                st.attempt_start_ms = Some(at_ms);
                st.attempt_actor = Some(actor);
                st.reached_review = false;
                st.conflict_lease_ids.clear();
                st.latest_yield = None;
            }
            "lease_created" => {
                if st.attempt_start_ms.is_none() {
                    st.attempt_start_ms = Some(at_ms);
                }
                if st.attempt_actor.is_none() {
                    st.attempt_actor = Some(actor);
                }
                if let Some(arr) = payload
                    .get("conflict_lease_ids")
                    .and_then(serde_json::Value::as_array)
                {
                    for lid in arr.iter().filter_map(serde_json::Value::as_i64) {
                        if !st.conflict_lease_ids.contains(&lid) {
                            st.conflict_lease_ids.push(lid);
                        }
                    }
                }
            }
            "task_released" => {
                let from = payload.get("from").and_then(serde_json::Value::as_str);
                if from == Some("doing") && !st.reached_review {
                    let mut actors = vec![actor];
                    if let Some(ref owner) = st.attempt_actor
                        && !actors.contains(owner)
                    {
                        actors.push(owner.clone());
                    }
                    st.latest_yield = Some(LatestYieldWindow {
                        started_at_ms: st.attempt_start_ms.unwrap_or(at_ms),
                        yield_at_ms: at_ms,
                        actors,
                        conflict_lease_ids: std::mem::take(&mut st.conflict_lease_ids),
                        returned_from_doing: true,
                        managed_succeeded_ended_at_ms: None,
                    });
                } else {
                    st.latest_yield = None;
                    st.last_non_yield_ms =
                        Some(st.last_non_yield_ms.map_or(at_ms, |prev| prev.max(at_ms)));
                    st.conflict_lease_ids.clear();
                }
                st.attempt_start_ms = None;
                st.attempt_actor = None;
                st.reached_review = false;
            }
            "task_updated" => {
                let to = payload.get("to").and_then(serde_json::Value::as_str);
                let from = payload.get("from").and_then(serde_json::Value::as_str);
                match to {
                    Some("review") => {
                        st.reached_review = true;
                        st.last_non_yield_ms =
                            Some(st.last_non_yield_ms.map_or(at_ms, |prev| prev.max(at_ms)));
                        st.latest_yield = None;
                    }
                    Some("done" | "dropped") => {
                        st.latest_yield = None;
                        st.last_non_yield_ms =
                            Some(st.last_non_yield_ms.map_or(at_ms, |prev| prev.max(at_ms)));
                        st.conflict_lease_ids.clear();
                        st.attempt_start_ms = None;
                        st.attempt_actor = None;
                        st.reached_review = false;
                    }
                    Some("open") => {
                        if from == Some("doing") && !st.reached_review {
                            let mut actors = vec![actor];
                            if let Some(ref owner) = st.attempt_actor
                                && !actors.contains(owner)
                            {
                                actors.push(owner.clone());
                            }
                            if let Some(prev) = payload
                                .get("previous_owner")
                                .and_then(serde_json::Value::as_str)
                                && !actors.iter().any(|a| a == prev)
                            {
                                actors.push(prev.to_owned());
                            }
                            st.latest_yield = Some(LatestYieldWindow {
                                started_at_ms: st.attempt_start_ms.unwrap_or(at_ms),
                                yield_at_ms: at_ms,
                                actors,
                                conflict_lease_ids: std::mem::take(&mut st.conflict_lease_ids),
                                returned_from_doing: true,
                                managed_succeeded_ended_at_ms: None,
                            });
                        } else {
                            st.latest_yield = None;
                            st.last_non_yield_ms =
                                Some(st.last_non_yield_ms.map_or(at_ms, |prev| prev.max(at_ms)));
                            st.conflict_lease_ids.clear();
                        }
                        st.attempt_start_ms = None;
                        st.attempt_actor = None;
                        st.reached_review = false;
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    drop(rows);
    drop(stmt);

    // Correlate the latest terminal managed worker run with each yield window (for clean
    // zero-commit yield cooldowns) and also include tasks whose latest managed worker run ended
    // without claiming `doing` (e.g. worker saw an active lease in `board leases`, wrote a
    // lease-yield note, and exited).
    let mut rstmt = cx.db.prepare_cached(
        "SELECT task_id, state, created_at, COALESCE(ended_at, updated_at), agent_id \
         FROM runs \
         WHERE origin = 'managed' AND kind = 'worker' \
           AND state IN ('succeeded', 'failed', 'cancelled', 'orphaned') \
           AND task_id IN (SELECT value FROM json_each(?1)) \
         ORDER BY task_id, created_at DESC, COALESCE(ended_at, updated_at) DESC, id DESC",
    )?;
    let mut seen_run_task: HashSet<TaskId> = HashSet::new();
    let mut rrows = rstmt.query([&json_ids])?;
    while let Some(r) = rrows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        if !seen_run_task.insert(tid.clone()) {
            continue;
        }
        let state: String = r.get(1)?;
        let created_at: i64 = r.get(2)?;
        let ended_at: i64 = r.get(3)?;
        let agent_id: Option<String> = r.get(4)?;
        let succeeded = state == "succeeded";
        let st = by_task.entry(tid).or_default();
        if let Some(ref mut win) = st.latest_yield {
            if ended_at >= win.started_at_ms && created_at <= win.yield_at_ms {
                if let Some(ref agent) = agent_id
                    && !win.actors.contains(agent)
                {
                    win.actors.push(agent.clone());
                }
                if succeeded {
                    win.managed_succeeded_ended_at_ms = Some(ended_at);
                }
            }
        } else if !st.reached_review
            && st.last_non_yield_ms.is_none_or(|t| ended_at > t)
            && st.attempt_start_ms.is_none_or(|s| s <= ended_at)
        {
            let actors = agent_id.into_iter().collect();
            st.latest_yield = Some(LatestYieldWindow {
                started_at_ms: created_at,
                yield_at_ms: ended_at,
                actors,
                conflict_lease_ids: std::mem::take(&mut st.conflict_lease_ids),
                returned_from_doing: false,
                managed_succeeded_ended_at_ms: succeeded.then_some(ended_at),
            });
        }
    }
    drop(rrows);
    drop(rstmt);

    let mut windows: HashMap<TaskId, LatestYieldWindow> = by_task
        .into_iter()
        .filter_map(|(tid, st)| st.latest_yield.map(|w| (tid, w)))
        .collect();
    if windows.is_empty() {
        return Ok(HashMap::new());
    }

    let window_ids = crate::store::json_ids(windows.keys().map(TaskId::as_str));
    let mut notes_by_task: HashMap<TaskId, Vec<(i64, String, String)>> = HashMap::new();
    let mut nstmt = cx.db.prepare_cached(
        "SELECT task, at, agent, text FROM notes \
         WHERE task IN (SELECT value FROM json_each(?1)) \
         ORDER BY task, id ASC",
    )?;
    let mut nrows = nstmt.query([&window_ids])?;
    while let Some(r) = nrows.next()? {
        let tid: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        notes_by_task
            .entry(tid)
            .or_default()
            .push((r.get(1)?, r.get(2)?, r.get(3)?));
    }
    drop(nrows);
    drop(nstmt);

    let mut out: HashMap<TaskId, LeaseYieldSuppression> = HashMap::new();
    for (tid, win) in windows.drain() {
        let mut sup = LeaseYieldSuppression {
            conflict_lease_ids: win.conflict_lease_ids,
            conflict_tasks: Vec::new(),
            yield_at_ms: win.yield_at_ms,
            zero_commit_cooldown_until_ms: None,
        };
        let mut has_pr_in_attempt = false;
        let mut has_stopped_without_commits_note = false;
        if let Some(notes) = notes_by_task.get(&tid) {
            let note_anchor = win
                .managed_succeeded_ended_at_ms
                .map_or(win.yield_at_ms, |e| win.yield_at_ms.max(e));
            let max_at = note_anchor.saturating_add(LEASE_YIELD_NOTE_GRACE_MS);
            for (note_at, author, text) in notes {
                if *note_at < win.started_at_ms || *note_at > max_at {
                    continue;
                }
                if text.contains(WORKER_STOPPED_WITHOUT_COMMITS_MARKER) {
                    has_stopped_without_commits_note = true;
                }
                if *note_at > win.yield_at_ms
                    && !win.actors.is_empty()
                    && !win.actors.iter().any(|a| a == author)
                {
                    continue;
                }
                if is_lease_yield_note(text) {
                    let (ref_tasks, ref_leases) =
                        extract_referenced_task_ids_and_lease_ids(text, &tid);
                    for rt in ref_tasks {
                        if !sup.conflict_tasks.contains(&rt) {
                            sup.conflict_tasks.push(rt);
                        }
                    }
                    for lid in ref_leases {
                        if !sup.conflict_lease_ids.contains(&lid) {
                            sup.conflict_lease_ids.push(lid);
                        }
                    }
                    sup.yield_at_ms = sup.yield_at_ms.max(*note_at);
                } else if note_has_pr_url(text) {
                    has_pr_in_attempt = true;
                }
            }
        }
        if sup.conflict_lease_ids.is_empty()
            && sup.conflict_tasks.is_empty()
            && !has_pr_in_attempt
            && (win.returned_from_doing || has_stopped_without_commits_note)
            && let Some(ended_at_ms) = win.managed_succeeded_ended_at_ms
        {
            let anchor_ms = win.yield_at_ms.max(ended_at_ms);
            sup.zero_commit_cooldown_until_ms =
                Some(anchor_ms.saturating_add(WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MS));
        }
        if !sup.conflict_lease_ids.is_empty()
            || !sup.conflict_tasks.is_empty()
            || sup.zero_commit_cooldown_until_ms.is_some()
        {
            out.insert(tid, sup);
        }
    }
    Ok(out)
}

fn note_has_pr_url(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    for tok in lower.split_whitespace() {
        let url = tok
            .find("https://")
            .or_else(|| tok.find("http://"))
            .map(|idx| {
                tok[idx..].trim_end_matches(|c: char| {
                    matches!(
                        c,
                        '`' | '(' | ')' | '[' | ']' | '<' | '>' | ',' | '.' | ';' | '"' | '\''
                    )
                })
            });
        if let Some(u) = url
            && (u.contains("/pull/") || u.contains("/pulls/") || u.contains("/merge_requests/"))
        {
            return true;
        }
    }
    false
}

fn note_has_pr_or_none(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("pr: none") || lower.contains("pr:none") {
        return true;
    }
    note_has_pr_url(&lower)
}

/// Server-side pre-merge `Review` readiness gate: requires (a) no active managed worker or merge
/// run and owner is not actively `running` (or `owner_left` is true), AND (b) the task already has
/// a PR URL in notes/evidence or a `pr: none` note, or has waited in `review` past
/// [`REVIEW_PR_FALLBACK_GRACE_MS`].
fn is_review_ready(
    cx: &Ctx<'_>,
    task: &Task,
    active_task_kinds: &HashSet<(TaskId, RunKind)>,
) -> Result<bool> {
    if active_task_kinds.contains(&(task.id.clone(), RunKind::Worker))
        || active_task_kinds.contains(&(task.id.clone(), RunKind::Merge))
    {
        return Ok(false);
    }
    if let Some(ref owner) = task.owner {
        let owner_state: Option<String> = cx
            .db
            .prepare_cached("SELECT state FROM agents WHERE id = ?1")?
            .query_row([owner.as_str()], |r| r.get(0))
            .optional()?;
        if owner_state.as_deref() == Some("running")
            && !crate::ops::tasks::owner_left(cx, owner)?
            && !crate::ops::runs::is_finished_managed_agent(cx, owner)?
        {
            return Ok(false);
        }
    }
    let has_pr_evidence: bool = cx
        .db
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM evidence WHERE task = ?1 AND kind = 'pr')")?
        .query_row([task.id.as_str()], |r| r.get(0))?;
    if has_pr_evidence {
        return Ok(true);
    }
    let mut stmt = cx
        .db
        .prepare_cached("SELECT text FROM notes WHERE task = ?1")?;
    let mut rows = stmt.query([task.id.as_str()])?;
    while let Some(r) = rows.next()? {
        let text: String = r.get(0)?;
        if note_has_pr_or_none(&text) {
            return Ok(true);
        }
    }
    drop(rows);
    let in_review_since: i64 = cx
        .db
        .prepare_cached(
            "SELECT MAX(at) FROM events \
             WHERE task = ?1 AND type = 'task_updated' \
               AND json_extract(payload, '$.to') = 'review'",
        )?
        .query_row([task.id.as_str()], |r| r.get::<_, Option<i64>>(0))?
        .unwrap_or_else(|| task.updated_at.timestamp_millis());
    Ok(cx.now_ms().saturating_sub(in_review_since) >= REVIEW_PR_FALLBACK_GRACE_MS)
}

fn load_recent_consumption(cx: &Ctx<'_>) -> Result<(HashMap<BoardSlug, u64>, u64)> {
    let since = cx.now_ms().saturating_sub(FAIR_SHARE_WINDOW_MS);
    let mut per_board = HashMap::new();
    let mut total: u64 = 0;
    let mut stmt = cx.db.prepare_cached(
        "SELECT board, COALESCE(SUM(cost_units), 0) FROM runs \
         WHERE board IS NOT NULL AND origin = 'managed' AND created_at >= ?1 \
         GROUP BY board",
    )?;
    let mut rows = stmt.query([since])?;
    while let Some(r) = rows.next()? {
        let board: BoardSlug = parse_id(&r.get::<_, String>(0)?)?;
        let units: i64 = r.get(1)?;
        let u = u64::try_from(units.max(0)).unwrap_or(0);
        per_board.insert(board, u);
        total = total.saturating_add(u);
    }
    Ok((per_board, total))
}

pub(crate) fn merge_conflict_keys(
    derived: Option<ConflictKeySpec>,
    explicit: &[ConflictKeySpec],
) -> Vec<ConflictKeySpec> {
    merge_worker_conflict_keys(derived, &[], explicit)
}

fn merge_worker_conflict_keys(
    derived_write: Option<ConflictKeySpec>,
    derived_paths: &[ConflictKeySpec],
    explicit: &[ConflictKeySpec],
) -> Vec<ConflictKeySpec> {
    let mut out: Vec<ConflictKeySpec> = Vec::new();
    for spec in derived_write
        .into_iter()
        .chain(derived_paths.iter().cloned())
        .chain(explicit.iter().cloned())
    {
        if let Some(existing) = out.iter_mut().find(|s| s.key == spec.key) {
            existing.max = existing.max.min(spec.max);
        } else {
            out.push(spec);
        }
    }
    out
}

fn weight_and_units(
    weight: Option<ResourceWeight>,
    resource_units: Option<u32>,
) -> (ResourceWeight, u32) {
    let units = resource_units
        .or_else(|| weight.and_then(ResourceWeight::default_units))
        .unwrap_or(2);
    let tier = match weight {
        Some(w) if w != ResourceWeight::Unknown => w,
        _ => {
            if units >= 4 {
                ResourceWeight::Heavy
            } else if units <= 1 {
                ResourceWeight::Light
            } else {
                ResourceWeight::Standard
            }
        }
    };
    (tier, units)
}

pub(crate) fn task_weight_and_units(task: &Task) -> (ResourceWeight, u32) {
    weight_and_units(task.weight, task.resource_units)
}

fn verdict_lock_key(board: &BoardSlug, parent: Option<&TaskId>, repo: Option<&str>) -> String {
    let base = match parent {
        Some(p) => format!("verdict:{board}:{p}"),
        None => format!("verdict:{board}:root"),
    };
    match repo {
        Some(repo) => format!("{base}:{repo}"),
        None => base,
    }
}

#[allow(clippy::too_many_arguments)]
fn enumerate_candidates(
    cx: &Ctx<'_>,
    active_boards: &[Board],
    boards_map: &HashMap<BoardSlug, Board>,
    active_runs: &[Run],
    live_judges: &[LiveJudgeRow],
    conflict_locks: &HashMap<String, (u32, u32)>,
    doing_tasks: &[Task],
    review_tasks: &[Task],
    all_devices: &[(DeviceEntry, Option<i64>)],
    blocked_by_in_progress: &HashSet<TaskId>,
    read_review_tasks: &mut HashMap<TaskId, (BoardSlug, i64, DeployMode, bool)>,
    verdict_holds: &mut Vec<VerdictHold>,
    triage_holds: &mut Vec<TriageHold>,
    after_merge_device_holds: &mut Vec<HoldRecord>,
) -> Result<Vec<Candidate>> {
    let mut out: Vec<Candidate> = Vec::new();
    let now_ms = cx.now_ms();

    // Index active runs for quick exclusion checks.
    // Managed `Merge` runs parked in `waiting_external` are NOT excluded from dispatch:
    // they are re-claimed in place on the next CI poll (once their per-task backoff
    // expires or task activity clears it) so pending CI never inserts a new `runs` row
    // every 5 minutes.
    let mut active_task_kinds: HashSet<(TaskId, RunKind)> = HashSet::new();
    let mut waiting_merge_runs: HashMap<TaskId, &Run> = HashMap::new();
    let mut active_boards_with_runs: HashSet<BoardSlug> = HashSet::new();
    let mut active_verdict_tasks: HashSet<TaskId> = HashSet::new();
    let mut active_triage_tasks: HashSet<TaskId> = HashSet::new();
    for run in active_runs {
        if let Some(ref b) = run.board {
            active_boards_with_runs.insert(b.clone());
        }
        if let Some(ref tid) = run.task_id {
            if run.kind == RunKind::Merge && run.state == RunState::WaitingExternal {
                // `active_runs` is ordered oldest-first; keep the newest waiting merge run.
                waiting_merge_runs.insert(tid.clone(), run);
                continue;
            }
            active_task_kinds.insert((tid.clone(), run.kind));
            if run.kind == RunKind::Verdict {
                active_verdict_tasks.insert(tid.clone());
            }
            if run.kind == RunKind::Triage {
                active_triage_tasks.insert(tid.clone());
            }
        }
    }

    let mut legacy_judge_tasks: HashSet<(JudgeKind, TaskId)> = HashSet::new();
    let mut legacy_boards_with_judges: HashSet<BoardSlug> = HashSet::new();
    let mut legacy_verdict_boards: HashSet<BoardSlug> = HashSet::new();
    for j in live_judges {
        legacy_boards_with_judges.insert(j.board.clone());
        if j.kind == JudgeKind::Verdict {
            legacy_verdict_boards.insert(j.board.clone());
        }
        for tid in &j.tasks {
            legacy_judge_tasks.insert((j.kind, tid.clone()));
        }
    }

    // Track per-board activity for goal review eligibility.
    let mut boards_with_doing: HashSet<BoardSlug> = HashSet::new();
    for t in doing_tasks {
        boards_with_doing.insert(t.board.clone());
    }
    let mut boards_with_review: HashSet<BoardSlug> = HashSet::new();
    let mut boards_with_ready_auto: HashSet<BoardSlug> = HashSet::new();
    let mut boards_with_proposals: HashSet<BoardSlug> = HashSet::new();
    let mut feedback_board_has_ready = false;

    // 1. Workers: ready `auto` non-proposal, non-feedback tasks on active autopilot boards.
    let ready_filter = format!(
        "{} AND t.auto = 1 \
         AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id) \
         AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active' AND b.autopilot = 1)",
        ready_sql("t")
    );
    let ready_auto = load_tasks(cx, &ready_filter, &Vec::new())?;
    let blocker_fanout_map = load_blocker_fanout(cx, &ready_auto)?;
    let WorkerNotesAndRework {
        notes: notes_text_map,
        rework_wip_since,
    } = load_worker_notes_and_rework(cx, &ready_auto)?;
    let prior_globs_map = load_prior_lease_globs(cx, &ready_auto)?;
    let worker_lease_repos_map = load_task_lease_repos(cx, &ready_auto, boards_map)?;
    let mut yield_suppressions = load_lease_yield_suppressions(cx, &ready_auto)?;
    for task in ready_auto {
        boards_with_ready_auto.insert(task.board.clone());
        if active_task_kinds.contains(&(task.id.clone(), RunKind::Worker)) {
            continue;
        }
        if blocked_by_in_progress.contains(&task.id) {
            continue;
        }
        let Some(board) = boards_map.get(&task.board) else {
            continue;
        };
        let lease_repos = worker_lease_repos_map
            .get(&task.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let repo = effective_task_repo(&task, board, lease_repos);
        let (weight_tier, cost_units) = task_weight_and_units(&task);
        let derived = repo.as_ref().map(|r| ConflictKeySpec {
            key: format!("repo:{r}:write"),
            max: board.parallel_tasks,
        });
        let derived_path_conflict_keys = derive_worker_path_conflict_keys(
            repo.as_deref(),
            &task.conflict_keys,
            &task.title,
            &task.body,
            &task.acceptance,
        );
        let conflict_keys =
            merge_worker_conflict_keys(derived, &derived_path_conflict_keys, &task.conflict_keys);
        let likely_paths = collect_likely_paths(
            &task,
            notes_text_map.get(&task.id).map(Vec::as_slice),
            prior_globs_map.get(&task.id).map(Vec::as_slice),
        );
        let yield_suppression = yield_suppressions.remove(&task.id);
        let base_prio = task.effective_priority.unwrap_or(task.priority);
        let wip_since_ms = rework_wip_since.get(&task.id).copied();
        let rework = wip_since_ms.is_some();
        let (eff_prio, wip_age_promotion) =
            apply_wip_age_promotion(base_prio, wip_since_ms, now_ms);
        let ready_at = wip_since_ms
            .map(ts)
            .unwrap_or_else(|| task.ready_at.unwrap_or(task.created_at));
        let blocker_fanout = blocker_fanout_map.get(&task.id).copied().unwrap_or(0);
        let task_version = task.version;
        out.push(Candidate {
            key: format!("worker:{}", task.id),
            kind: RunKind::Worker,
            expedited: task.expedited,
            rework,
            board: task.board.clone(),
            task_id: Some(task.id.clone()),
            tasks: vec![task.id.clone()],
            title: format!("work {} {}", task.id, task.title),
            priority: eff_prio,
            rank: task.rank,
            size: task.size,
            report_count: task.report_count,
            blocker_fanout,
            created_at: task.created_at,
            ready_at,
            cost_units,
            weight_tier,
            repo,
            needs_local_repo: true,
            zero_llm: false,
            requires: board_proto::merge_requires(&board.requires, &task.requires),
            base_requires: Some(task.requires),
            tolerations: task.tolerations,
            affinity: task.affinity,
            preferred_runner: managed_llm_preferred_runner(task.preferred_runner),
            conflict_keys,
            derived_path_conflict_keys,
            explicit_conflict_keys: task.conflict_keys,
            likely_paths,
            yield_suppression,
            housekeeping_action: None,
            existing_run: None,
            existing_run_updated_at: None,
            task_version: Some(task_version),
            read_board_parallel_tasks: Some(board.parallel_tasks),
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion,
            required_online_devices: Vec::new(),
        });
    }

    // 2 & 3. Review & Merge: tasks in `review` on active boards (both autopilot and off-autopilot).
    // Collect `awaiting_after_merge` deploy-eligible tasks by `(board, repo)` so sibling merges
    // in a wave ride ONE batched Deploy Train (zero-LLM for standard `deploy/upgrade.sh`, or a
    // single serialized `after-merge` review train for repos with host-specific deploys).
    struct DeployTrainEntry<'a> {
        task: &'a Task,
        eff_prio: Priority,
        blocker_fanout: u32,
        ready_at_ms: i64,
        required_online_devices: Vec<DeviceName>,
    }
    let registered_device_names: Vec<DeviceName> =
        all_devices.iter().map(|(d, _)| d.name.clone()).collect();
    let device_status_map: HashMap<DeviceName, DeviceStatus> = all_devices
        .iter()
        .map(|(d, _)| (d.name.clone(), d.status))
        .collect();
    let latest_merge_runs = load_latest_terminal_merge_runs(cx, review_tasks)?;
    let latest_review_runs = load_latest_terminal_review_runs(cx, review_tasks)?;
    let review_blocker_fanout = load_blocker_fanout(cx, review_tasks)?;
    let review_wip_since = load_review_wip_since(cx, review_tasks)?;
    let mut boards_with_inflight_pre_merge: HashSet<BoardSlug> = HashSet::new();
    let mut det_deploy_groups: BTreeMap<(BoardSlug, Option<String>), Vec<DeployTrainEntry<'_>>> =
        BTreeMap::new();
    let mut det_deploy_in_cooldown: HashSet<(BoardSlug, Option<String>)> = HashSet::new();
    let mut llm_after_merge_groups: BTreeMap<
        (BoardSlug, Option<String>),
        Vec<DeployTrainEntry<'_>>,
    > = BTreeMap::new();
    struct PreMergeEntry<'a> {
        task: &'a Task,
        pass_note: Note,
        repo: Option<String>,
        eff_prio: Priority,
        wip_since_ms: i64,
        wip_age_promotion: Option<WipAgePromotion>,
    }
    let mut pre_merge_entries: Vec<PreMergeEntry<'_>> = Vec::new();
    let review_lease_repos_map = load_task_lease_repos(cx, review_tasks, boards_map)?;
    for task in review_tasks {
        if task.wait_for_device.is_some() {
            continue;
        }
        boards_with_review.insert(task.board.clone());
        let Some(board) = boards_map.get(&task.board) else {
            continue;
        };
        let lease_repos = review_lease_repos_map
            .get(&task.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let repo = effective_task_repo(task, board, lease_repos);
        let eff_prio = task.effective_priority.unwrap_or(task.priority);
        let blocker_fanout = review_blocker_fanout.get(&task.id).copied().unwrap_or(0);
        let wip_since_ms = review_wip_since
            .get(&task.id)
            .copied()
            .unwrap_or_else(|| task.updated_at.timestamp_millis());
        if let Some(pass_note) = standing_review_pass_for_task(cx, task)? {
            let ready_at_ms = if board.deploy_mode != DeployMode::Manual
                && has_after_merge_checks(&pass_note.text)
            {
                after_merge_ready_at(cx, &task.id, pass_note.id)?
            } else {
                None
            };
            if let Some(ready_at_ms) = ready_at_ms {
                read_review_tasks.insert(
                    task.id.clone(),
                    (
                        task.board.clone(),
                        task.updated_at.timestamp_millis(),
                        board.deploy_mode,
                        true,
                    ),
                );
                // Standard mechanical `deploy/upgrade.sh --yes` after-merge checks run
                // deterministically inside `DeterministicRunner` at 0 LLM tokens, falling
                // back to the LLM `AfterMerge` review judge if custom checks exist or if
                // deterministic deploy posted a fallback finding note.
                let det_deploy_eligible = is_standard_upgrade_deploy_pass(&pass_note.text)
                    && !has_det_after_merge_fallback_note(cx, &task.id, pass_note.id)?;
                let task_deploy_lock = format!("deploy:{}", task.id);
                if det_deploy_eligible {
                    if active_task_kinds.contains(&(task.id.clone(), RunKind::Merge))
                        || active_task_kinds.contains(&(task.id.clone(), RunKind::Review))
                        || legacy_judge_tasks.contains(&(JudgeKind::Review, task.id.clone()))
                        || conflict_locks.contains_key(&task_deploy_lock)
                    {
                        continue;
                    }
                    if let Some(waiting_merge) = waiting_merge_runs.get(&task.id) {
                        if is_waiting_merge_in_cooldown(
                            cx,
                            &task.id,
                            &pass_note,
                            waiting_merge,
                            false,
                        )? {
                            det_deploy_in_cooldown.insert((task.board.clone(), repo.clone()));
                            continue;
                        }
                    } else if let Some(latest_merge) = latest_merge_runs.get(&task.id)
                        && is_merge_in_cooldown(cx, &task.id, &pass_note, latest_merge)?
                    {
                        det_deploy_in_cooldown.insert((task.board.clone(), repo.clone()));
                        continue;
                    }
                    det_deploy_groups
                        .entry((task.board.clone(), repo))
                        .or_default()
                        .push(DeployTrainEntry {
                            task,
                            eff_prio,
                            blocker_fanout,
                            ready_at_ms,
                            required_online_devices: Vec::new(),
                        });
                } else {
                    if active_task_kinds.contains(&(task.id.clone(), RunKind::Review))
                        || active_task_kinds.contains(&(task.id.clone(), RunKind::Merge))
                        || conflict_locks.contains_key(&task_deploy_lock)
                        || legacy_judge_tasks.contains(&(JudgeKind::Review, task.id.clone()))
                    {
                        continue;
                    }
                    let effective_requires =
                        board_proto::merge_requires(&board.requires, &task.requires);
                    let targeted_devices = after_merge_targeted_devices(
                        &pass_note.text,
                        &effective_requires,
                        &registered_device_names,
                    );
                    let offline_desc =
                        offline_device_descriptions(&targeted_devices, &device_status_map);
                    if !offline_desc.is_empty() {
                        after_merge_device_holds.push(HoldRecord {
                            key: format!("review:{}", task.id),
                            board: task.board.clone(),
                            task_id: Some(task.id.clone()),
                            reason: DispatchHoldReason::Requires,
                            detail: format!(
                                "after-merge review targets offline/asleep device(s): {}",
                                offline_desc.join(", ")
                            ),
                            conflict_key: None,
                        });
                        continue;
                    }
                    llm_after_merge_groups
                        .entry((task.board.clone(), repo))
                        .or_default()
                        .push(DeployTrainEntry {
                            task,
                            eff_prio,
                            blocker_fanout,
                            ready_at_ms,
                            required_online_devices: targeted_devices,
                        });
                }
            } else {
                read_review_tasks.insert(
                    task.id.clone(),
                    (
                        task.board.clone(),
                        task.updated_at.timestamp_millis(),
                        board.deploy_mode,
                        false,
                    ),
                );
                boards_with_inflight_pre_merge.insert(task.board.clone());
                let (merge_prio, wip_age_promotion) =
                    apply_wip_age_promotion(eff_prio, Some(wip_since_ms), now_ms);
                pre_merge_entries.push(PreMergeEntry {
                    task,
                    pass_note,
                    repo,
                    eff_prio: merge_prio,
                    wip_since_ms,
                    wip_age_promotion,
                });
            }
        } else {
            read_review_tasks.insert(
                task.id.clone(),
                (
                    task.board.clone(),
                    task.updated_at.timestamp_millis(),
                    board.deploy_mode,
                    false,
                ),
            );
            boards_with_inflight_pre_merge.insert(task.board.clone());
            // Pre-merge Review candidate (LLM, standard cost 2), gated on owner/PR readiness
            // and any per-task deterministic pre-review deferral cooldown.
            if active_task_kinds.contains(&(task.id.clone(), RunKind::Review))
                || active_task_kinds.contains(&(task.id.clone(), RunKind::Merge))
                || legacy_judge_tasks.contains(&(JudgeKind::Review, task.id.clone()))
                || !is_review_ready(cx, task, &active_task_kinds)?
            {
                continue;
            }
            if let Some(latest_review) = latest_review_runs.get(&task.id)
                && is_review_in_deferral_cooldown(cx, &task.id, latest_review)?
            {
                continue;
            }
            let (review_prio, wip_age_promotion) =
                apply_wip_age_promotion(eff_prio, Some(wip_since_ms), now_ms);
            out.push(Candidate {
                key: format!("review:{}", task.id),
                kind: RunKind::Review,
                expedited: task.expedited,
                rework: false,
                board: task.board.clone(),
                task_id: Some(task.id.clone()),
                tasks: vec![task.id.clone()],
                title: format!("review {} {}", task.id, task.title),
                priority: review_prio,
                rank: task.rank,
                size: task.size,
                report_count: task.report_count,
                blocker_fanout: 0,
                created_at: task.updated_at,
                ready_at: ts(wip_since_ms),
                cost_units: 2,
                weight_tier: ResourceWeight::Standard,
                repo,
                needs_local_repo: true,
                zero_llm: false,
                requires: board_proto::merge_requires(&board.requires, &task.requires),
                base_requires: Some(task.requires.clone()),
                tolerations: task.tolerations.clone(),
                affinity: task.affinity.clone(),
                preferred_runner: managed_llm_preferred_runner(task.preferred_runner.clone()),
                conflict_keys: task.conflict_keys.clone(),
                derived_path_conflict_keys: Vec::new(),
                explicit_conflict_keys: Vec::new(),
                likely_paths: Vec::new(),
                yield_suppression: None,
                housekeeping_action: None,
                existing_run: None,
                existing_run_updated_at: None,
                task_version: None,
                read_board_parallel_tasks: None,
                is_after_merge: false,
                verdict_fast_lane: false,
                wip_age_promotion,
                required_online_devices: Vec::new(),
            });
        }
    }

    // Emit pre-merge `Merge` candidates with per-repo single-file serialization whenever a PR
    // on that repo already called `gh pr update-branch` (`branch_updated`) and is actively
    // waiting in `waiting_external` for its fresh CI run (runs that are currently `leased`/
    // `starting`/`running` already hold `repo:<repo>:merge` in `conflict_locks`). This prevents
    // N sibling PRs on a strict-up-to-date repo from concurrently calling `update-branch`,
    // racing CI, and invalidating each other in a loop.
    let mut pre_merge_count_by_repo: HashMap<String, usize> = HashMap::new();
    // Map repo -> (active_since_ms, eff_prio, rank_sort, task_id).
    let mut active_merge_head_by_repo: HashMap<String, (i64, Priority, u32, TaskId)> =
        HashMap::new();
    for entry in &pre_merge_entries {
        let Some(ref repo) = entry.repo else {
            continue;
        };
        *pre_merge_count_by_repo.entry(repo.clone()).or_insert(0) += 1;
        let Some(serializing_wait) = waiting_merge_runs
            .get(&entry.task.id)
            .filter(|run| is_serializing_merge_head_run(run, now_ms))
        else {
            continue;
        };
        let head_prio =
            apply_wip_age_promotion(entry.task.priority, Some(entry.wip_since_ms), now_ms).0;
        let candidate_key = (
            waiting_merge_active_since_ms(serializing_wait),
            head_prio,
            entry.task.rank.unwrap_or(u32::MAX),
            entry.task.id.clone(),
        );
        match active_merge_head_by_repo.get(repo) {
            Some(existing) if *existing <= candidate_key => {}
            _ => {
                active_merge_head_by_repo.insert(repo.clone(), candidate_key);
            }
        }
    }

    for entry in pre_merge_entries {
        let task = entry.task;
        let pass_note = entry.pass_note;
        let repo = entry.repo;
        let eff_prio = entry.eff_prio;
        let is_active_head = repo.as_ref().is_some_and(|r| {
            active_merge_head_by_repo
                .get(r)
                .is_some_and(|(_, _, _, head_id)| head_id == &task.id)
        });
        if let Some(ref r) = repo
            && let Some((_, _, _, head_id)) = active_merge_head_by_repo.get(r)
            && head_id != &task.id
        {
            continue;
        }
        // Merge candidate (zero-LLM, deterministic, cost 1, repo:<repo>:merge max 1).
        if active_task_kinds.contains(&(task.id.clone(), RunKind::Merge))
            || active_task_kinds.contains(&(task.id.clone(), RunKind::Review))
            || legacy_judge_tasks.contains(&(JudgeKind::Review, task.id.clone()))
        {
            continue;
        }
        let has_queued_siblings = is_active_head
            && repo
                .as_ref()
                .and_then(|r| pre_merge_count_by_repo.get(r))
                .copied()
                .unwrap_or(0)
                > 1;
        let (existing_waiting, existing_updated_at) =
            if let Some(waiting_merge) = waiting_merge_runs.get(&task.id) {
                if is_waiting_merge_in_cooldown(
                    cx,
                    &task.id,
                    &pass_note,
                    waiting_merge,
                    has_queued_siblings,
                )? {
                    continue;
                }
                (
                    Some((waiting_merge.id.clone(), RunState::WaitingExternal)),
                    Some(waiting_merge.updated_at.timestamp_millis()),
                )
            } else {
                if let Some(latest_merge) = latest_merge_runs.get(&task.id)
                    && is_merge_in_cooldown(cx, &task.id, &pass_note, latest_merge)?
                {
                    continue;
                }
                (None, None)
            };
        let derived = repo.as_ref().map(|r| ConflictKeySpec {
            key: format!("repo:{r}:merge"),
            max: 1,
        });
        let conflict_keys = merge_conflict_keys(derived, &task.conflict_keys);
        out.push(Candidate {
            key: format!("merge:{}", task.id),
            kind: RunKind::Merge,
            expedited: task.expedited,
            rework: false,
            board: task.board.clone(),
            task_id: Some(task.id.clone()),
            tasks: vec![task.id.clone()],
            title: format!("merge {} {}", task.id, task.title),
            priority: eff_prio,
            rank: task.rank,
            size: task.size,
            report_count: task.report_count,
            blocker_fanout: 0,
            created_at: task.updated_at,
            ready_at: ts(entry.wip_since_ms),
            cost_units: 1,
            weight_tier: ResourceWeight::Light,
            repo,
            needs_local_repo: false,
            zero_llm: true,
            requires: Vec::new(),
            base_requires: None,
            tolerations: task.tolerations.clone(),
            affinity: task.affinity.clone(),
            preferred_runner: Some("deterministic".to_owned()),
            conflict_keys,
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: existing_waiting,
            existing_run_updated_at: existing_updated_at,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: entry.wip_age_promotion,
            required_online_devices: Vec::new(),
        });
    }

    // Flush batched Deploy Trains (both zero-LLM deterministic deploys and LLM after-merge
    // review trains) once the wave completes, a P1/blocker task requires immediate deploy,
    // batch size hits the cap, or the quiet/max-wait window elapses.
    let deploy_debounce_ms = cx.s.deploy_batch_debounce_ms();
    let deploy_max_wait_ms = cx.s.deploy_batch_max_wait_ms();
    let deploy_max_size = cx.s.deploy_batch_max_size_clamped();
    let should_flush_train = |batch: &[DeployTrainEntry<'_>], has_sibling_inflight: bool| -> bool {
        if deploy_debounce_ms == 0 || !has_sibling_inflight || batch.len() >= deploy_max_size {
            return true;
        }
        if batch
            .iter()
            .any(|e| e.task.expedited || e.eff_prio == Priority::P1 || e.blocker_fanout > 0)
        {
            return true;
        }
        let newest_ready = batch.iter().map(|e| e.ready_at_ms).max().unwrap_or(now_ms);
        let oldest_ready = batch.iter().map(|e| e.ready_at_ms).min().unwrap_or(now_ms);
        now_ms.saturating_sub(newest_ready) >= deploy_debounce_ms
            || now_ms.saturating_sub(oldest_ready) >= deploy_max_wait_ms
    };

    for ((board_slug, repo), mut entries) in det_deploy_groups {
        if det_deploy_in_cooldown.contains(&(board_slug.clone(), repo.clone())) {
            continue;
        }
        entries.sort_by(|a, b| {
            b.task
                .expedited
                .cmp(&a.task.expedited)
                .then_with(|| a.eff_prio.cmp(&b.eff_prio))
                .then_with(|| a.task.rank.is_none().cmp(&b.task.rank.is_none()))
                .then_with(|| {
                    a.task
                        .rank
                        .unwrap_or(u32::MAX)
                        .cmp(&b.task.rank.unwrap_or(u32::MAX))
                })
                .then_with(|| a.ready_at_ms.cmp(&b.ready_at_ms))
                .then_with(|| a.task.id.cmp(&b.task.id))
        });
        entries.truncate(deploy_max_size);
        let has_sibling = boards_with_inflight_pre_merge.contains(&board_slug);
        if !should_flush_train(&entries, has_sibling) {
            continue;
        }
        let Some(first) = entries.first() else {
            continue;
        };
        let eff_prio = entries
            .iter()
            .map(|e| e.eff_prio)
            .min()
            .unwrap_or(first.eff_prio);
        let max_fanout = entries.iter().map(|e| e.blocker_fanout).max().unwrap_or(0);
        let train_expedited = entries.iter().any(|e| e.task.expedited);
        let mut extra_keys: Vec<ConflictKeySpec> = Vec::new();
        if let Some(ref r) = repo {
            extra_keys.push(ConflictKeySpec {
                key: format!("repo:{r}:deploy"),
                max: 1,
            });
        }
        for e in &entries {
            extra_keys.push(ConflictKeySpec {
                key: format!("deploy:{}", e.task.id),
                max: 1,
            });
            extra_keys.extend(e.task.conflict_keys.iter().cloned());
        }
        // Deterministic `after-merge-deploy` deploys already-merged commits on `main`, so it
        // serializes on `repo:<repo>:deploy` and per-task `deploy:<task>` without holding
        // `repo:<repo>:merge` (allowing pre-merge PRs to keep merging for the next train).
        let conflict_keys = merge_conflict_keys(None, &extra_keys);
        let title = if entries.len() == 1 {
            format!("after-merge-deploy {} {}", first.task.id, first.task.title)
        } else {
            format!(
                "after-merge-deploy {} ({} tasks: {})",
                board_slug,
                entries.len(),
                first.task.id
            )
        };
        let existing_waiting_run = entries
            .iter()
            .find_map(|e| waiting_merge_runs.get(&e.task.id).copied());
        let existing_waiting =
            existing_waiting_run.map(|r| (r.id.clone(), RunState::WaitingExternal));
        let existing_updated_at = existing_waiting_run.map(|r| r.updated_at.timestamp_millis());
        out.push(Candidate {
            key: format!("merge:{}", first.task.id),
            kind: RunKind::Merge,
            expedited: train_expedited,
            rework: false,
            board: board_slug,
            task_id: Some(first.task.id.clone()),
            tasks: entries.iter().map(|e| e.task.id.clone()).collect(),
            title,
            priority: eff_prio,
            rank: first.task.rank,
            size: first.task.size,
            report_count: entries
                .iter()
                .map(|e| e.task.report_count)
                .max()
                .unwrap_or(0),
            blocker_fanout: max_fanout,
            created_at: first.task.updated_at,
            ready_at: first.task.updated_at,
            cost_units: 1,
            weight_tier: ResourceWeight::Light,
            repo,
            needs_local_repo: true,
            zero_llm: true,
            requires: vec![DEPLOY_UPGRADE_CONF_CAPABILITY.to_owned()],
            base_requires: None,
            tolerations: first.task.tolerations.clone(),
            affinity: first.task.affinity.clone(),
            preferred_runner: Some("deterministic".to_owned()),
            conflict_keys,
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: existing_waiting,
            existing_run_updated_at: existing_updated_at,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: true,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    for ((board_slug, repo), mut entries) in llm_after_merge_groups {
        entries.sort_by(|a, b| {
            b.task
                .expedited
                .cmp(&a.task.expedited)
                .then_with(|| a.eff_prio.cmp(&b.eff_prio))
                .then_with(|| a.task.rank.is_none().cmp(&b.task.rank.is_none()))
                .then_with(|| {
                    a.task
                        .rank
                        .unwrap_or(u32::MAX)
                        .cmp(&b.task.rank.unwrap_or(u32::MAX))
                })
                .then_with(|| a.ready_at_ms.cmp(&b.ready_at_ms))
                .then_with(|| a.task.id.cmp(&b.task.id))
        });
        entries.truncate(deploy_max_size);
        let has_sibling = boards_with_inflight_pre_merge.contains(&board_slug);
        if !should_flush_train(&entries, has_sibling) {
            continue;
        }
        let Some(first) = entries.first() else {
            continue;
        };
        let eff_prio = entries
            .iter()
            .map(|e| e.eff_prio)
            .min()
            .unwrap_or(first.eff_prio);
        let max_fanout = entries.iter().map(|e| e.blocker_fanout).max().unwrap_or(0);
        let train_expedited = entries.iter().any(|e| e.task.expedited);
        let mut extra_keys: Vec<ConflictKeySpec> = Vec::new();
        let mut base_requires: Vec<String> = Vec::new();
        let mut required_online_devices: Vec<DeviceName> = Vec::new();
        for e in &entries {
            extra_keys.push(ConflictKeySpec {
                key: format!("deploy:{}", e.task.id),
                max: 1,
            });
            extra_keys.extend(e.task.conflict_keys.iter().cloned());
            for req in &e.task.requires {
                if !base_requires.contains(req) {
                    base_requires.push(req.clone());
                }
            }
            for dev in &e.required_online_devices {
                if !required_online_devices.contains(dev) {
                    required_online_devices.push(dev.clone());
                }
            }
        }
        let board_requires = boards_map
            .get(&board_slug)
            .map(|b| b.requires.as_slice())
            .unwrap_or(&[]);
        let requires = board_proto::merge_requires(board_requires, &base_requires);
        let derived = repo.as_ref().map(|r| ConflictKeySpec {
            key: format!("repo:{r}:deploy"),
            max: 1,
        });
        let conflict_keys = merge_conflict_keys(derived, &extra_keys);
        let title = if entries.len() == 1 {
            format!("after-merge {} {}", first.task.id, first.task.title)
        } else {
            format!(
                "after-merge {} ({} tasks: {})",
                board_slug,
                entries.len(),
                first.task.id
            )
        };
        out.push(Candidate {
            key: format!("review:{}", first.task.id),
            kind: RunKind::Review,
            expedited: train_expedited,
            rework: false,
            board: board_slug,
            task_id: Some(first.task.id.clone()),
            tasks: entries.iter().map(|e| e.task.id.clone()).collect(),
            title,
            priority: eff_prio,
            rank: first.task.rank,
            size: first.task.size,
            report_count: entries
                .iter()
                .map(|e| e.task.report_count)
                .max()
                .unwrap_or(0),
            blocker_fanout: max_fanout,
            created_at: first.task.updated_at,
            ready_at: first.task.updated_at,
            cost_units: 2,
            weight_tier: ResourceWeight::Standard,
            repo,
            needs_local_repo: true,
            zero_llm: false,
            requires,
            base_requires: Some(base_requires),
            tolerations: first.task.tolerations.clone(),
            affinity: first.task.affinity.clone(),
            preferred_runner: managed_llm_preferred_runner(first.task.preferred_runner.clone()),
            conflict_keys,
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: None,
            existing_run_updated_at: None,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: true,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices,
        });
    }

    // 4. Housekeeping: (a) answered asks whose asker is gone; (b) doing tasks past repeat
    //    `idle_doing` + grace whose owner is away. Zero-LLM, deterministic, cost 1.
    enumerate_housekeeping(
        cx,
        &active_task_kinds,
        conflict_locks,
        doing_tasks,
        &mut out,
    )?;

    let debounce_ms = cx.s.judge_batch_debounce_ms();
    let min_batch =
        cx.s.effective_judge_batch_min_size()
            .min(JUDGE_TASKS_AT_ONCE);

    // 5. Verdict: pending proposals on active boards with `verdict_judges == true`
    //    (BOTH autopilot AND off-autopilot), grouped by `(board, parent)` (up to 5).
    //    On active autopilot project boards where `Curate` is enabled
    //    (`curate_every_secs != Some(0)`), only fast-lane proposals (`effective_priority == P1`,
    //    `origin == User`, or `report_count >= 3`) trigger immediate `Verdict`; normal p2/p3
    //    agent proposals wait quietly in `Proposals` at 0 LLM cost until `RunKind::Curate`.
    let proposal_filter = format!(
        "{} AND t.cooled_at IS NULL AND EXISTS (SELECT 1 FROM boards b WHERE b.slug = t.board AND b.status = 'active' AND b.verdict_judges = 1)",
        proposal_sql("t")
    );
    let proposals = load_tasks(cx, &proposal_filter, &Vec::new())?;
    let mut candidate_proposals: Vec<Task> = Vec::with_capacity(proposals.len());
    // Per-board summary of lazy (non-fast-lane) pending proposals deferred from `Verdict` to
    // `Curate` on active autopilot boards with `verdict_judges == true`.
    let mut lazy_proposals_by_board: HashMap<BoardSlug, LazyProposalSummary> = HashMap::new();
    for p in proposals {
        let Some(board) = boards_map.get(&p.board) else {
            continue;
        };
        let lazy_curate_board = board.autopilot && !crate::ops::boards::curate_disabled(board);
        let fast_lane = p.expedited
            || p.effective_priority.unwrap_or(p.priority) == Priority::P1
            || p.origin == Some(TaskOrigin::User)
            || p.report_count >= VERDICT_FAST_LANE_REPORTS;
        if lazy_curate_board && !fast_lane {
            let entry = lazy_proposals_by_board.entry(p.board.clone()).or_default();
            entry.count += 1;
            let activity = p
                .created_at
                .timestamp_millis()
                .max(p.updated_at.timestamp_millis());
            entry.latest_activity_ms = Some(
                entry
                    .latest_activity_ms
                    .map_or(activity, |prev| prev.max(activity)),
            );
            entry.ids.push(p.id);
            continue;
        }
        candidate_proposals.push(p);
    }
    let latest_verdict_runs = load_latest_succeeded_verdict_runs(cx, &candidate_proposals)?;
    let verdict_lease_repos_map = load_task_lease_repos(cx, &candidate_proposals, boards_map)?;
    let mut by_board_parent_repo: BTreeMap<(BoardSlug, Option<TaskId>, Option<String>), Vec<Task>> =
        BTreeMap::new();
    for p in candidate_proposals {
        if let Some(latest) = latest_verdict_runs.get(&p.id)
            && let Some(hold) = check_verdict_hold(cx, &p, latest)?
        {
            verdict_holds.push(hold);
            continue;
        }
        let Some(board) = boards_map.get(&p.board) else {
            continue;
        };
        boards_with_proposals.insert(p.board.clone());
        let repo_bucket = if board.repos.len() > 1 {
            let lease_repos = verdict_lease_repos_map
                .get(&p.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            effective_task_repo(&p, board, lease_repos)
        } else {
            None
        };
        by_board_parent_repo
            .entry((p.board.clone(), p.parent.clone(), repo_bucket))
            .or_default()
            .push(p);
    }
    for ((board_slug, parent, repo_bucket), group) in by_board_parent_repo {
        let Some(board) = boards_map.get(&board_slug) else {
            continue;
        };
        let lock_key = verdict_lock_key(&board_slug, parent.as_ref(), repo_bucket.as_deref());
        let base_lock_key = verdict_lock_key(&board_slug, parent.as_ref(), None);
        if conflict_locks.contains_key(&lock_key)
            || (repo_bucket.is_some() && conflict_locks.contains_key(&base_lock_key))
        {
            continue;
        }
        if !board.autopilot && legacy_verdict_boards.contains(&board_slug) {
            continue;
        }
        if group.iter().any(|t| {
            active_verdict_tasks.contains(&t.id)
                || legacy_judge_tasks.contains(&(JudgeKind::Verdict, t.id.clone()))
        }) {
            continue;
        }
        let under = parent
            .as_ref()
            .map_or_else(|| "no parent".to_owned(), |p| format!("under {p}"));
        let sort_proposals = |items: &mut Vec<Task>| {
            items.sort_by(|a, b| {
                let pa = a.effective_priority.unwrap_or(a.priority);
                let pb = b.effective_priority.unwrap_or(b.priority);
                pa.cmp(&pb)
                    .then_with(|| b.report_count.cmp(&a.report_count))
                    .then_with(|| a.rank.is_none().cmp(&b.rank.is_none()))
                    .then_with(|| a.rank.unwrap_or(u32::MAX).cmp(&b.rank.unwrap_or(u32::MAX)))
                    .then_with(|| a.created_at.cmp(&b.created_at))
                    .then_with(|| a.id.cmp(&b.id))
            });
        };
        // Partition expedited proposals apart from normal ones so expedited proposals skip
        // batch debounce and are never bundled with unexpedited proposals.
        let (mut exp_group, mut norm_group): (Vec<Task>, Vec<Task>) =
            group.into_iter().partition(|t| t.expedited);
        sort_proposals(&mut exp_group);
        sort_proposals(&mut norm_group);

        for (is_expedited, sub_group) in [(true, exp_group), (false, norm_group)] {
            if sub_group.is_empty() {
                continue;
            }
            let batch: Vec<Task> = sub_group.into_iter().take(JUDGE_TASKS_AT_ONCE).collect();
            let Some(first) = batch.first() else {
                continue;
            };
            let priority = batch
                .iter()
                .map(|t| t.effective_priority.unwrap_or(t.priority))
                .min()
                .unwrap_or(Priority::P2);
            let max_report_count = batch.iter().map(|t| t.report_count).max().unwrap_or(0);
            let oldest_created_at = batch
                .iter()
                .map(|t| t.created_at)
                .min()
                .unwrap_or(first.created_at);
            if !is_expedited
                && debounce_ms > 0
                && batch.len() < min_batch
                && priority != Priority::P1
                && max_report_count < 5
                && cx
                    .now_ms()
                    .saturating_sub(oldest_created_at.timestamp_millis())
                    < debounce_ms
            {
                continue;
            }
            let repo = repo_bucket.clone().or_else(|| {
                let lease_repos = verdict_lease_repos_map
                    .get(&first.id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                effective_task_repo(first, board, lease_repos)
            });
            let key = if is_expedited {
                format!("{lock_key}:expedited")
            } else {
                lock_key.clone()
            };
            let verdict_fast_lane = batch.iter().all(|p| {
                p.expedited
                    || p.effective_priority.unwrap_or(p.priority) == Priority::P1
                    || p.origin == Some(TaskOrigin::User)
                    || p.report_count >= VERDICT_FAST_LANE_REPORTS
            });
            let ready_at = crate::ops::runs::last_ready_ms_for_run(
                cx,
                &first.id,
                RunKind::Verdict,
                now_ms,
                None,
            )?
            .map(|derived| {
                let fallback = first
                    .ready_at
                    .unwrap_or(first.created_at)
                    .timestamp_millis();
                ts(derived.max(fallback).min(now_ms))
            })
            .unwrap_or_else(|| first.ready_at.unwrap_or(first.created_at));
            out.push(Candidate {
                key,
                kind: RunKind::Verdict,
                expedited: is_expedited,
                rework: false,
                board: board_slug.clone(),
                task_id: Some(first.id.clone()),
                tasks: batch.iter().map(|t| t.id.clone()).collect(),
                title: format!("verdict {} ({under})", first.id),
                priority,
                rank: first.rank,
                size: first.size,
                report_count: max_report_count,
                blocker_fanout: 0,
                created_at: first.created_at,
                ready_at,
                cost_units: 1,
                weight_tier: ResourceWeight::Light,
                repo,
                needs_local_repo: true,
                zero_llm: false,
                requires: board.requires.clone(),
                base_requires: Some(Vec::new()),
                tolerations: first.tolerations.clone(),
                affinity: first.affinity.clone(),
                preferred_runner: managed_llm_preferred_runner(first.preferred_runner.clone()),
                conflict_keys: vec![ConflictKeySpec {
                    key: lock_key.clone(),
                    max: 1,
                }],
                derived_path_conflict_keys: Vec::new(),
                explicit_conflict_keys: Vec::new(),
                likely_paths: Vec::new(),
                yield_suppression: None,
                housekeeping_action: None,
                existing_run: None,
                existing_run_updated_at: None,
                task_version: None,
                read_board_parallel_tasks: None,
                is_after_merge: false,
                verdict_fast_lane,
                wip_age_promotion: None,
                required_online_devices: Vec::new(),
            });
        }
    }

    // 6. Triage: ready feedback items on `feedback_board` when active & autopilot on.
    if let Some(fb_board) = boards_map.get(&cx.s.feedback_board)
        && fb_board.autopilot
    {
        let fb_slug = fb_board.slug.as_str();
        let fb_filter = format!(
            "t.board = :board AND {} AND EXISTS (SELECT 1 FROM feedback ff WHERE ff.task = t.id)",
            ready_sql("t")
        );
        let loaded_fb_items = load_tasks(cx, &fb_filter, &vec![(":board", &fb_slug)])?;
        let mut inactive_fb_items: Vec<Task> = Vec::with_capacity(loaded_fb_items.len());
        for item in loaded_fb_items {
            if active_triage_tasks.contains(&item.id)
                || conflict_locks.contains_key(&format!("triage:{}", item.id))
                || legacy_judge_tasks.contains(&(JudgeKind::Triage, item.id.clone()))
            {
                feedback_board_has_ready = true;
                continue;
            }
            inactive_fb_items.push(item);
        }
        let recent_triage_runs =
            load_recent_succeeded_triage_runs(cx, &fb_board.slug, &inactive_fb_items)?;
        let mut fb_items: Vec<Task> = Vec::with_capacity(inactive_fb_items.len());
        for item in inactive_fb_items {
            if let Some(runs) = recent_triage_runs.get(&item.id) {
                match check_triage_noop_state(cx, &item, runs)? {
                    TriageNoopState::Ready => {}
                    TriageNoopState::Backoff => {
                        feedback_board_has_ready = true;
                        continue;
                    }
                    TriageNoopState::Capped(hold) => {
                        triage_holds.push(hold);
                        continue;
                    }
                }
            }
            feedback_board_has_ready = true;
            fb_items.push(item);
        }
        let sort_fb = |items: &mut Vec<Task>| {
            items.sort_by(|a, b| {
                let pa = a.effective_priority.unwrap_or(a.priority);
                let pb = b.effective_priority.unwrap_or(b.priority);
                pa.cmp(&pb)
                    .then_with(|| b.report_count.cmp(&a.report_count))
                    .then_with(|| a.rank.is_none().cmp(&b.rank.is_none()))
                    .then_with(|| a.rank.unwrap_or(u32::MAX).cmp(&b.rank.unwrap_or(u32::MAX)))
                    .then_with(|| a.created_at.cmp(&b.created_at))
                    .then_with(|| a.id.cmp(&b.id))
            });
        };
        let triage_lease_repos_map = load_task_lease_repos(cx, &fb_items, boards_map)?;
        let (mut exp_items, mut norm_items): (Vec<Task>, Vec<Task>) =
            fb_items.into_iter().partition(|t| t.expedited);
        sort_fb(&mut exp_items);
        sort_fb(&mut norm_items);

        // Expedited feedback items always run as singletons and skip batch debounce.
        for item in exp_items {
            let priority = item.effective_priority.unwrap_or(item.priority);
            let lease_repos = triage_lease_repos_map
                .get(&item.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let repo = effective_task_repo(&item, fb_board, lease_repos);
            let lock_key = format!("triage:{}", item.id);
            let ready_at = crate::ops::runs::last_ready_ms_for_run(
                cx,
                &item.id,
                RunKind::Triage,
                now_ms,
                None,
            )?
            .map(|derived| {
                let fallback = item.ready_at.unwrap_or(item.created_at).timestamp_millis();
                ts(derived.max(fallback).min(now_ms))
            })
            .unwrap_or_else(|| item.ready_at.unwrap_or(item.created_at));
            out.push(Candidate {
                key: lock_key.clone(),
                kind: RunKind::Triage,
                expedited: true,
                rework: false,
                board: fb_board.slug.clone(),
                task_id: Some(item.id.clone()),
                tasks: vec![item.id.clone()],
                title: format!("triage {}", item.id),
                priority,
                rank: item.rank,
                size: item.size,
                report_count: item.report_count,
                blocker_fanout: 0,
                created_at: item.created_at,
                ready_at,
                cost_units: 1,
                weight_tier: ResourceWeight::Light,
                repo,
                needs_local_repo: true,
                zero_llm: false,
                requires: fb_board.requires.clone(),
                base_requires: Some(Vec::new()),
                tolerations: item.tolerations,
                affinity: item.affinity,
                preferred_runner: managed_llm_preferred_runner(item.preferred_runner),
                conflict_keys: vec![ConflictKeySpec {
                    key: lock_key,
                    max: 1,
                }],
                derived_path_conflict_keys: Vec::new(),
                explicit_conflict_keys: Vec::new(),
                likely_paths: Vec::new(),
                yield_suppression: None,
                housekeeping_action: None,
                existing_run: None,
                existing_run_updated_at: None,
                task_version: None,
                read_board_parallel_tasks: None,
                is_after_merge: false,
                verdict_fast_lane: false,
                wip_age_promotion: None,
                required_online_devices: Vec::new(),
            });
        }

        for chunk in norm_items.chunks(JUDGE_TASKS_AT_ONCE) {
            let first = &chunk[0];
            let priority = chunk
                .iter()
                .map(|t| t.effective_priority.unwrap_or(t.priority))
                .min()
                .unwrap_or(Priority::P2);
            let max_report_count = chunk.iter().map(|t| t.report_count).max().unwrap_or(0);
            let oldest_created_at = chunk
                .iter()
                .map(|t| t.created_at)
                .min()
                .unwrap_or(first.created_at);
            if debounce_ms > 0
                && chunk.len() < min_batch
                && priority != Priority::P1
                && max_report_count < 5
                && cx
                    .now_ms()
                    .saturating_sub(oldest_created_at.timestamp_millis())
                    < debounce_ms
            {
                continue;
            }
            let lease_repos = triage_lease_repos_map
                .get(&first.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let repo = effective_task_repo(first, fb_board, lease_repos);
            let conflict_keys = chunk
                .iter()
                .map(|t| ConflictKeySpec {
                    key: format!("triage:{}", t.id),
                    max: 1,
                })
                .collect();
            let ready_at = crate::ops::runs::last_ready_ms_for_run(
                cx,
                &first.id,
                RunKind::Triage,
                now_ms,
                None,
            )?
            .map(|derived| {
                let fallback = first
                    .ready_at
                    .unwrap_or(first.created_at)
                    .timestamp_millis();
                ts(derived.max(fallback).min(now_ms))
            })
            .unwrap_or_else(|| first.ready_at.unwrap_or(first.created_at));
            out.push(Candidate {
                key: format!("triage:{}", first.id),
                kind: RunKind::Triage,
                expedited: false,
                rework: false,
                board: fb_board.slug.clone(),
                task_id: Some(first.id.clone()),
                tasks: chunk.iter().map(|t| t.id.clone()).collect(),
                title: format!("triage {}", first.id),
                priority,
                rank: first.rank,
                size: first.size,
                report_count: max_report_count,
                blocker_fanout: 0,
                created_at: first.created_at,
                ready_at,
                cost_units: 1,
                weight_tier: ResourceWeight::Light,
                repo,
                needs_local_repo: true,
                zero_llm: false,
                requires: fb_board.requires.clone(),
                base_requires: Some(Vec::new()),
                tolerations: first.tolerations.clone(),
                affinity: first.affinity.clone(),
                preferred_runner: managed_llm_preferred_runner(first.preferred_runner.clone()),
                conflict_keys,
                derived_path_conflict_keys: Vec::new(),
                explicit_conflict_keys: Vec::new(),
                likely_paths: Vec::new(),
                yield_suppression: None,
                housekeeping_action: None,
                existing_run: None,
                existing_run_updated_at: None,
                task_version: None,
                read_board_parallel_tasks: None,
                is_after_merge: false,
                verdict_fast_lane: false,
                wip_age_promotion: None,
                required_online_devices: Vec::new(),
            });
        }
    }

    // 7. Goal: active autopilot project boards with non-empty goal, goal review enabled, at least
    //    one `task_done` since last goal review started, past any per-board
    //    `goal_review_every_secs` cooldown, and nothing in progress/review/ready-auto/waiting-for-judge.
    for board in active_boards {
        if !board.autopilot
            || board.goal.trim().is_empty()
            || crate::ops::boards::goal_review_disabled(board, cx.s.default_goal_review_every_secs)
        {
            continue;
        }
        let slug = &board.slug;
        let has_pending_triage = *slug == cx.s.feedback_board && feedback_board_has_ready;
        if boards_with_doing.contains(slug)
            || boards_with_review.contains(slug)
            || boards_with_ready_auto.contains(slug)
            || (board.verdict_judges && boards_with_proposals.contains(slug))
            || has_pending_triage
            || active_boards_with_runs.contains(slug)
            || legacy_boards_with_judges.contains(slug)
        {
            continue;
        }
        let Some((last_done_at, last_done_task)) = latest_board_task_done(cx, slug)? else {
            continue;
        };
        if let Some(ref tid) = last_done_task
            && task_has_goal_review_note_since(cx, tid, last_done_at)?
        {
            continue;
        }
        let (last_goal_started_at, last_goal_at) = latest_board_goal_review_times(cx, slug)?;
        if last_goal_started_at.is_some_and(|g| g >= last_done_at) {
            continue;
        }
        let mut goal_ready_at_ms = last_done_at;
        if let Some(interval_secs) = crate::ops::boards::effective_goal_review_every_secs(
            board,
            &cx.s.feedback_board,
            cx.s.default_goal_review_every_secs,
        ) && let Some(last_at) = last_goal_at
        {
            let interval_ms = i64::try_from(interval_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
            if cx.now_ms().saturating_sub(last_at) < interval_ms {
                continue;
            }
            goal_ready_at_ms = goal_ready_at_ms.max(last_at.saturating_add(interval_ms));
        }
        let lock_key = format!("goal:{slug}");
        if conflict_locks.contains_key(&lock_key) {
            continue;
        }
        if let Some(ref tid) = last_done_task {
            if let Some(derived) =
                crate::ops::runs::last_ready_ms_for_run(cx, tid, RunKind::Goal, now_ms, None)?
            {
                goal_ready_at_ms = goal_ready_at_ms.max(derived);
            }
        } else if let Some(woke) =
            crate::ops::runs::board_worker_wake_ms(cx, slug.as_str(), now_ms)?
        {
            goal_ready_at_ms = goal_ready_at_ms.max(woke);
        }
        goal_ready_at_ms = goal_ready_at_ms.min(now_ms);
        out.push(Candidate {
            key: lock_key.clone(),
            kind: RunKind::Goal,
            expedited: false,
            rework: false,
            board: slug.clone(),
            task_id: last_done_task.clone(),
            tasks: last_done_task.into_iter().collect(),
            title: format!("goal review {slug}"),
            priority: Priority::P3,
            rank: None,
            size: None,
            report_count: 0,
            blocker_fanout: 0,
            created_at: ts(last_done_at),
            ready_at: ts(goal_ready_at_ms),
            cost_units: 1,
            weight_tier: ResourceWeight::Light,
            repo: board.repos.first().cloned(),
            needs_local_repo: true,
            zero_llm: false,
            requires: board.requires.clone(),
            base_requires: Some(Vec::new()),
            tolerations: Vec::new(),
            affinity: None,
            preferred_runner: managed_llm_preferred_runner(None),
            conflict_keys: vec![ConflictKeySpec {
                key: lock_key,
                max: 1,
            }],
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: None,
            existing_run_updated_at: None,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    // 7b. Curate: active autopilot `BoardKind::Project` boards with curation enabled
    //     (`curate_every_secs != Some(0)`), 1 at a time per board, `cost_units = 2`,
    //     when work exists (at least 1 pending proposal OR >= 10 open uncooled tasks OR
    //     ranked Up Next Frontier < 10 with unranked ready tasks available) AND either:
    //     (a) no `Curate` run succeeded in the last `curate_every_secs.unwrap_or(86_400)`s, OR
    //     (b) the ranked Up Next Frontier dropped below 10 tasks with unranked ready tasks
    //         available and board tasks changed since the last succeeded `Curate`, OR
    //     (c) the board is idle (`ready_auto == 0`) with `pending_proposals >= 1`, past the 1h
    //         cooldown, and either a pending proposal was created/updated after the last
    //         succeeded `Curate` or `pending_proposals > MAX_CURATE_PROPOSALS` after a
    //         productive pass (never looping hourly when proposals are left untouched).
    let active_curate_boards: HashSet<BoardSlug> = active_runs
        .iter()
        .filter(|r| r.kind == RunKind::Curate && r.state.is_live())
        .filter_map(|r| r.board.clone())
        .collect();
    let active_verdict_boards: HashSet<BoardSlug> = active_runs
        .iter()
        .filter(|r| r.kind == RunKind::Verdict && r.state.is_live())
        .filter_map(|r| r.board.clone())
        .chain(
            live_judges
                .iter()
                .filter(|j| j.kind == JudgeKind::Verdict)
                .map(|j| j.board.clone()),
        )
        .collect();
    for board in active_boards {
        if !board.autopilot || board.kind != BoardKind::Project {
            continue;
        }
        let Some(interval_secs) = crate::ops::boards::effective_curate_every_secs(board) else {
            continue;
        };
        let slug = &board.slug;
        let lock_key = format!("curate:{slug}");
        if conflict_locks.contains_key(&lock_key) || active_curate_boards.contains(slug) {
            continue;
        }
        let metrics = board_curate_metrics(cx, slug)?;
        // Frontier refill requires at least 2 ready tasks total (ranking 1 lone task against
        // nothing with 0 proposals and <10 open tasks adds no ordering value).
        let can_refill_frontier = metrics.ranked_frontier < CURATE_FRONTIER_MIN
            && metrics.unranked_ready >= 1
            && metrics.ranked_frontier + metrics.unranked_ready >= 2;
        let has_work = metrics.pending_proposals >= 1
            || metrics.open_uncooled >= CURATE_OPEN_TASKS_MIN
            || can_refill_frontier;
        if !has_work {
            continue;
        }
        let (last_succeeded_ms, last_attempt_ms) = latest_board_curate_times(cx, slug)?;
        let now_ms = cx.now_ms();
        let interval_ms = i64::try_from(interval_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
        let past_attempt_cooldown =
            last_attempt_ms.is_none_or(|t| now_ms.saturating_sub(t) >= CURATE_REFILL_COOLDOWN_MS);
        let daily_due = last_succeeded_ms.is_none_or(|t| now_ms.saturating_sub(t) >= interval_ms)
            && past_attempt_cooldown;
        // Frontier refill runs early (past the 1h cooldown) ONLY when ranked frontier < 10 with
        // unranked ready tasks available AND board tasks actually changed since the last
        // succeeded Curate run (so a Curate that intentionally ranked <10 tasks never loops
        // hourly).
        let board_changed_since_curate = last_succeeded_ms
            .is_none_or(|t| metrics.latest_task_activity_ms.is_some_and(|a| a > t));
        let frontier_refill_due =
            can_refill_frontier && past_attempt_cooldown && board_changed_since_curate;
        // Idle-board proposal wake-up: when `ready_auto == 0` and pending proposals are waiting,
        // run early (past the 1h cooldown) if a pending proposal was created/updated since the
        // last succeeded Curate run started (by an actor other than that Curate run), or if
        // pending proposals overflowed `MAX_CURATE_PROPOSALS` after a pass that resolved at
        // least one proposal (preventing hourly loops when Curate intentionally leaves pending
        // proposals untouched). When `verdict_judges` is enabled, defer to `Verdict` on
        // fast-lane proposals and only wake `Curate` early for lazy (non-fast-lane) proposals
        // while no `Verdict` run is pending or active on the board.
        let ready_auto = metrics.ranked_frontier + metrics.unranked_ready;
        let idle_proposals_due =
            if !daily_due && !frontier_refill_due && ready_auto == 0 && past_attempt_cooldown {
                let verdict_busy = board.verdict_judges
                    && (boards_with_proposals.contains(slug)
                        || active_verdict_boards.contains(slug));
                let (idle_proposal_count, idle_latest_activity_ms, only_task_ids) =
                    if board.verdict_judges {
                        match lazy_proposals_by_board.get(slug) {
                            Some(summary) => (
                                summary.count,
                                summary.latest_activity_ms,
                                Some(summary.ids.as_slice()),
                            ),
                            None => (0, None, None),
                        }
                    } else {
                        (
                            metrics.pending_proposals,
                            metrics.latest_proposal_activity_ms,
                            None,
                        )
                    };
                if verdict_busy || idle_proposal_count == 0 {
                    false
                } else if last_succeeded_ms
                    .is_none_or(|t| idle_latest_activity_ms.is_some_and(|a| a > t))
                {
                    true
                } else {
                    let latest_run = latest_succeeded_curate_run(cx, slug)?;
                    if curate_proposal_changed_during_or_after_run(
                        cx,
                        slug,
                        latest_run.as_ref(),
                        idle_latest_activity_ms,
                        only_task_ids,
                    )? {
                        true
                    } else if metrics.pending_proposals > MAX_CURATE_PROPOSALS {
                        curate_overflow_has_progress(cx, slug, latest_run.as_ref())?
                    } else {
                        false
                    }
                }
            } else {
                false
            };
        if !daily_due && !frontier_refill_due && !idle_proposals_due {
            continue;
        }
        let created_at = ts(last_succeeded_ms.unwrap_or(now_ms));
        out.push(Candidate {
            key: lock_key.clone(),
            kind: RunKind::Curate,
            expedited: false,
            rework: false,
            board: slug.clone(),
            task_id: None,
            tasks: Vec::new(),
            title: format!("curate {slug}"),
            priority: Priority::P3,
            rank: None,
            size: None,
            report_count: 0,
            blocker_fanout: 0,
            created_at,
            ready_at: created_at,
            cost_units: 2,
            weight_tier: ResourceWeight::Standard,
            repo: board.repos.first().cloned(),
            needs_local_repo: true,
            zero_llm: false,
            requires: board.requires.clone(),
            base_requires: Some(Vec::new()),
            tolerations: Vec::new(),
            affinity: None,
            preferred_runner: managed_llm_preferred_runner(None),
            conflict_keys: vec![ConflictKeySpec {
                key: lock_key,
                max: 1,
            }],
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: None,
            existing_run_updated_at: None,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    // 8. Explicitly `queued` `command` runs on active autopilot boards.
    for run in active_runs {
        if run.kind != RunKind::Command || run.state != RunState::Queued {
            continue;
        }
        let Some(ref board_slug) = run.board else {
            continue;
        };
        let Some(board) = boards_map.get(board_slug) else {
            continue;
        };
        if !board.autopilot {
            continue;
        }
        let linked_task = match &run.task_id {
            Some(tid) => crate::store::find_task(cx, tid)?,
            None => None,
        };
        let repo = match linked_task.as_ref() {
            Some(t) => {
                let lease_repos = if t.repo.is_none() && board.repos.len() > 1 {
                    load_single_task_lease_repos(cx, &t.id)?
                } else {
                    Vec::new()
                };
                effective_task_repo(t, board, &lease_repos)
            }
            None => None,
        }
        .or_else(|| board.repos.first().cloned());
        let zero_llm = run.runner == "deterministic";
        let weight_tier = if run.cost_units >= 4 {
            ResourceWeight::Heavy
        } else if run.cost_units <= 1 {
            ResourceWeight::Light
        } else {
            ResourceWeight::Standard
        };
        let (
            expedited,
            priority,
            rank,
            size,
            report_count,
            task_requires,
            tolerations,
            affinity,
            conflict_keys,
        ) = match linked_task {
            Some(t) => (
                t.expedited,
                t.effective_priority.unwrap_or(t.priority),
                t.rank,
                t.size,
                t.report_count,
                t.requires,
                t.tolerations,
                t.affinity,
                t.conflict_keys,
            ),
            None => (
                false,
                Priority::P2,
                None,
                None,
                0,
                Vec::new(),
                Vec::new(),
                None,
                Vec::new(),
            ),
        };
        let requires = board_proto::merge_requires(&board.requires, &task_requires);
        out.push(Candidate {
            key: format!("command:{}", run.id),
            kind: RunKind::Command,
            expedited,
            rework: false,
            board: board_slug.clone(),
            task_id: run.task_id.clone(),
            tasks: run.task_id.iter().cloned().collect(),
            title: run
                .title
                .clone()
                .unwrap_or_else(|| format!("command {}", run.id)),
            priority,
            rank,
            size,
            report_count,
            blocker_fanout: 0,
            created_at: run.created_at,
            ready_at: run.created_at,
            cost_units: run.cost_units.max(1),
            weight_tier,
            repo,
            needs_local_repo: !zero_llm,
            zero_llm,
            requires,
            base_requires: Some(task_requires),
            tolerations,
            affinity,
            preferred_runner: Some(run.runner.clone()),
            conflict_keys,
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: None,
            existing_run: Some((run.id.clone(), RunState::Queued)),
            existing_run_updated_at: Some(run.updated_at.timestamp_millis()),
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    Ok(out)
}

fn enumerate_housekeeping(
    cx: &Ctx<'_>,
    active_task_kinds: &HashSet<(TaskId, RunKind)>,
    conflict_locks: &HashMap<String, (u32, u32)>,
    doing_tasks: &[Task],
    out: &mut Vec<Candidate>,
) -> Result<()> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();

    // (a) Answered asks on active autopilot boards whose asking agent is gone/unreachable
    //     while the task is still held (`doing | blocked | review`) and no live managed run
    //     or pending sticky wake is actively handling wake-up for that agent. Covers:
    //     - owner / ownerless asks (ignoring `blocked` tasks explicitly paused with `auto = 0`
    //       or still holding another open ask);
    //     - non-owner review/after-merge judge asks on `blocked` (`auto = 1`) tasks with no
    //       remaining open ask (verified below via `is_registered_reviewer` or latest
    //       `review -> blocked` event actor);
    //     - `dispatch:*` asks on `blocked` tasks whose `blocked_reason` names `ask #<id>:`.
    struct GoneAskRow {
        ask_id: i64,
        board: BoardSlug,
        task_id: TaskId,
        task_owner: Option<AgentId>,
        asker: AgentId,
        priority: Priority,
        answered_at: i64,
        expedited: bool,
        agent_state: Option<String>,
        agent_last_seen: Option<i64>,
        agent_paused_until: Option<i64>,
        standard_gone: bool,
    }
    let gone_asks: Vec<GoneAskRow> = cx
        .db
        .prepare_cached(&format!(
            "SELECT a.id, a.board, a.task, t.owner, a.agent, t.priority, \
                    COALESCE(a.answered_at, a.created_at), t.expedited, \
                    ag.state, ag.last_seen, ag.paused_until, \
                    ((ag.state = 'ended' AND (ag.paused_until IS NULL OR ag.paused_until <= :now)) \
                     OR NOT {live}) \
             FROM asks a \
             JOIN boards b ON b.slug = a.board \
             JOIN tasks t ON t.id = a.task \
             LEFT JOIN agents ag ON ag.id = a.agent \
             WHERE a.status = 'answered' \
               AND a.task IS NOT NULL \
               AND b.status = 'active' AND b.autopilot = 1 \
               AND ( \
                   ( \
                       ( \
                           t.status IN ('doing', 'review') \
                           OR ( \
                               t.status = 'blocked' \
                               AND (t.auto = 1 OR t.owner IS NULL) \
                               AND NOT EXISTS ( \
                                   SELECT 1 FROM asks oa \
                                   WHERE oa.task = t.id AND oa.status = 'open' \
                               ) \
                           ) \
                       ) \
                       AND ( \
                           t.owner IS NULL \
                           OR t.owner = a.agent \
                           OR (t.status = 'blocked' AND substr(a.agent, 1, 9) != 'dispatch:') \
                       ) \
                       AND ( \
                           (ag.state = 'ended' AND (ag.paused_until IS NULL OR ag.paused_until <= :now)) \
                           OR NOT {live} \
                           OR ( \
                               (ag.paused_until IS NULL OR ag.paused_until <= :now) \
                               AND EXISTS ( \
                                   SELECT 1 FROM runs orp \
                                   WHERE orp.agent_id = a.agent \
                                     AND orp.origin = 'managed' \
                                     AND orp.state = 'orphaned' \
                                     AND orp.task_id = t.id \
                               ) \
                           ) \
                       ) \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM runs r \
                           WHERE r.agent_id = a.agent \
                             AND r.origin = 'managed' \
                             AND r.state IN ('leased', 'starting', 'running', 'waiting_external') \
                             AND (r.lease_expires_at IS NULL OR r.lease_expires_at > :now) \
                       ) \
                   ) \
                   OR ( \
                       substr(a.agent, 1, 9) = 'dispatch:' \
                       AND t.status = 'blocked' \
                       AND t.blocked_reason IS NOT NULL \
                       AND instr(t.blocked_reason, 'ask #' || a.id || ':') > 0 \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM asks oa \
                           WHERE oa.task = t.id AND oa.status = 'open' \
                       ) \
                   ) \
               ) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM sticky_wakes sw \
                   WHERE sw.agent_id = a.agent \
                     AND ( \
                         (sw.delivered_at IS NULL AND (sw.expires_at IS NULL OR sw.expires_at > :now)) \
                         OR (sw.delivered_at IS NOT NULL \
                             AND sw.kind = 'answered' \
                             AND json_extract(sw.payload_json, '$.ask_id') = a.id) \
                     ) \
               ) \
             ORDER BY a.answered_at, a.id",
            live = live_sql("a.agent"),
        ))?
        .query_map(named_params! { ":now": now, ":cutoff": cutoff }, |r| {
            Ok(GoneAskRow {
                ask_id: r.get(0)?,
                board: parse_id(&r.get::<_, String>(1)?)?,
                task_id: parse_id(&r.get::<_, String>(2)?)?,
                task_owner: r
                    .get::<_, Option<String>>(3)?
                    .map(|s| parse_id(&s))
                    .transpose()?,
                asker: parse_id(&r.get::<_, String>(4)?)?,
                priority: parse_enum(&r.get::<_, String>(5)?)?,
                answered_at: r.get(6)?,
                expedited: r.get::<_, i64>(7)? != 0,
                agent_state: r.get(8)?,
                agent_last_seen: r.get(9)?,
                agent_paused_until: r.get(10)?,
                standard_gone: r.get::<_, i64>(11)? != 0,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    for row in gone_asks {
        let GoneAskRow {
            ask_id,
            board,
            task_id,
            task_owner,
            asker,
            priority,
            answered_at,
            expedited,
            agent_state,
            agent_last_seen,
            agent_paused_until,
            standard_gone,
        } = row;
        let lock_key = format!("housekeeping:ask:{ask_id}");
        if conflict_locks.contains_key(&lock_key)
            || active_task_kinds.contains(&(task_id.clone(), RunKind::Housekeeping))
        {
            continue;
        }
        // When a non-dispatch asker only matched via an `orphaned` managed run (still marked
        // `running` with a recent `last_seen` for `end_unseen`), confirm it is genuinely a
        // non-resumable managed worker that has not resumed since the orphan event.
        let orphan_gone_at = if asker.source() != board_proto::AgentSource::Dispatch
            && !standard_gone
        {
            let (Some(st), Some(ls)) = (agent_state.as_deref(), agent_last_seen) else {
                continue;
            };
            let Some((_, _, ended_at)) =
                crate::ops::runs::terminal_non_resumable_worker_run(cx, &asker, &task_id, st, ls)?
            else {
                continue;
            };
            Some(ended_at)
        } else {
            None
        };
        // When a non-owner, non-dispatch agent asked on a `blocked` task, only schedule
        // housekeeping if that agent was a registered reviewer for the task (pre-merge or
        // after-merge) or was the actor that last moved the task from `review` to `blocked`
        // (covering batched after-merge review runs whose primary `runs.task_id` is a sibling).
        if asker.source() != board_proto::AgentSource::Dispatch
            && task_owner.as_ref().is_some_and(|o| o != &asker)
        {
            let is_reviewer =
                crate::ops::runs::is_registered_reviewer(cx, &board, &task_id, &asker)?;
            let blocked_from_review_by_asker = if is_reviewer {
                true
            } else {
                cx.db
                    .prepare_cached(
                        "SELECT actor, json_extract(payload, '$.from') FROM events \
                         WHERE task = ?1 AND type = 'task_updated' \
                           AND json_extract(payload, '$.to') = 'blocked' \
                         ORDER BY seq DESC LIMIT 1",
                    )?
                    .query_row([task_id.as_str()], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                    })
                    .optional()?
                    .is_some_and(|(actor, from)| {
                        actor == asker.as_str() && from.as_deref() == Some("review")
                    })
            };
            if !blocked_from_review_by_asker {
                continue;
            }
        }
        // Skip non-dispatch asks if a decision note already recorded this ask's answer after
        // it was answered. Dispatch asks stay gated on `t.status = 'blocked'` matching
        // `ask #<id>:` so a transient failure after writing the note still retries the transition.
        if asker.source() != board_proto::AgentSource::Dispatch {
            let marker = format!("ask #{ask_id}");
            let already_noted: bool = cx
                .db
                .prepare_cached(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM notes \
                         WHERE task = ?1 AND kind = 'decision' AND at >= ?2 \
                           AND instr(text, ?3) > 0 \
                     )",
                )?
                .query_row(params![task_id.as_str(), answered_at, marker], |r| r.get(0))?;
            if already_noted {
                continue;
            }
        }
        let agent_gone_at = if asker.source() == board_proto::AgentSource::Dispatch {
            None
        } else if let Some(ended_at) = orphan_gone_at {
            Some(ended_at)
        } else if agent_state.as_deref() == Some("ended") {
            agent_last_seen.map(|ls| {
                agent_paused_until
                    .filter(|&p| p <= now)
                    .map_or(ls, |p| ls.max(p))
            })
        } else {
            agent_last_seen
                .map(|ls| ls.saturating_add(now.saturating_sub(cutoff)))
                .filter(|&t| t <= now)
        };
        let board_woke = crate::ops::runs::board_worker_wake_ms(cx, board.as_str(), now)?;
        let prior_ended = crate::ops::runs::prior_terminal_run_ended_ms(
            cx,
            &task_id,
            RunKind::Housekeeping,
            now,
            None,
        )?;
        let hk_ready_at = [Some(answered_at), agent_gone_at, board_woke, prior_ended]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(answered_at)
            .min(now);
        out.push(Candidate {
            key: lock_key.clone(),
            kind: RunKind::Housekeeping,
            expedited,
            rework: false,
            board,
            task_id: Some(task_id.clone()),
            tasks: vec![task_id.clone()],
            title: format!("housekeeping answer ask #{ask_id} for {task_id}"),
            priority,
            rank: None,
            size: None,
            report_count: 0,
            blocker_fanout: 0,
            created_at: ts(answered_at),
            ready_at: ts(hk_ready_at),
            cost_units: 1,
            weight_tier: ResourceWeight::Light,
            repo: None,
            needs_local_repo: false,
            zero_llm: true,
            requires: Vec::new(),
            base_requires: None,
            tolerations: Vec::new(),
            affinity: None,
            preferred_runner: Some("deterministic".to_owned()),
            conflict_keys: vec![ConflictKeySpec {
                key: lock_key,
                max: 1,
            }],
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: Some(HousekeepingAction::AnswerGoneAsker {
                ask_id,
                task_id,
                asker: Some(asker),
            }),
            existing_run: None,
            existing_run_updated_at: None,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    // (b) `doing` tasks on active autopilot boards whose owner is either:
    //     - a non-resumable managed worker whose latest worker run already reached a terminal
    //       state (`preempted`, `failed`, `orphaned`, `cancelled`, or `succeeded` without
    //       leaving `doing`) — eligible immediately without waiting 65m for `idle_doing`, or
    //     - past repeat `idle_doing` + grace while still away (interactive/resumable owners).
    for task in doing_tasks {
        let Some(ref owner) = task.owner else {
            continue;
        };
        let is_autopilot: bool = cx
            .db
            .prepare_cached("SELECT autopilot FROM boards WHERE slug = ?1 AND status = 'active'")?
            .query_row([task.board.as_str()], |r| r.get(0))
            .optional()?
            .unwrap_or(false);
        if !is_autopilot {
            continue;
        }
        let lock_key = format!("housekeeping:task:{}", task.id);
        if conflict_locks.contains_key(&lock_key)
            || active_task_kinds.contains(&(task.id.clone(), RunKind::Housekeeping))
        {
            continue;
        }
        let agent_info: Option<(String, i64, Option<i64>)> = cx
            .db
            .prepare_cached("SELECT state, last_seen, paused_until FROM agents WHERE id = ?1")?
            .query_row([owner.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        let Some((state, last_seen, paused_until)) = agent_info else {
            continue;
        };
        let waits_for_reset =
            matches!(state.as_str(), "paused" | "ended") && paused_until.is_some_and(|p| p > now);
        if waits_for_reset {
            continue;
        }
        if delegate_at_work(cx, owner)? {
            continue;
        }
        let (noticed_at, away_since, grace_ready) = if let Some((_run_id, _run_state, ended_at)) =
            crate::ops::runs::terminal_non_resumable_worker_run(
                cx, owner, &task.id, &state, last_seen,
            )? {
            (ended_at, Some(ts(ended_at)), ended_at)
        } else {
            let last_run: i64 = cx
                .db
                .prepare_cached(LAST_RUN)?
                .query_row([owner.as_str()], |r| r.get(0))?;
            let entered: i64 = cx
                .db
                .prepare_cached(ENTERED_DOING)?
                .query_row([task.id.as_str()], |r| r.get(0))?;
            let running = state == "running";
            // Match `ops::tasks::announce_idle_doing` spell boundaries: group by `idle_doing`
            // spell timestamp and, when `running`, only count notices at/after `last_seen`.
            let spell: Option<(i64, i64, String)> = cx
                .db
                .prepare_cached(
                    "SELECT COUNT(*), MAX(at), json_extract(payload, '$.idle_doing') AS spell \
                     FROM events \
                     WHERE task = ?1 AND seq > ?2 AND type = 'task_updated' \
                       AND json_extract(payload, '$.idle_doing') IS NOT NULL \
                       AND json_extract(payload, '$.away') = ?3 \
                       AND (?4 IS NULL OR at >= ?4) \
                     GROUP BY spell \
                     ORDER BY MAX(seq) DESC \
                     LIMIT 1",
                )?
                .query_row(
                    params![
                        task.id.as_str(),
                        last_run.max(entered),
                        owner.as_str(),
                        running.then_some(last_seen)
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((count, noticed_at, idle_since)) = spell else {
                continue;
            };
            let away_since = DateTime::parse_from_rfc3339(&idle_since)
                .ok()
                .map(|dt| dt.to_utc());
            // Release after either the repeat notice (`count >= 2`) or a late first notice
            // recorded at or past twice `doing_idle_secs`, for which `announce_idle_doing`
            // emits no separate repeat.
            let twice_ms = away_since.map(|dt| {
                dt.timestamp_millis()
                    .saturating_add(2 * cx.s.doing_idle_ms())
            });
            let late_first = count >= 1 && twice_ms.is_some_and(|twice| noticed_at >= twice);
            if count < 2 && !late_first {
                continue;
            }
            if now < noticed_at.saturating_add(RELEASE_GRACE_MS) {
                continue;
            }
            // A transition back to `running` already advanced `last_run` and excluded the spell
            // above, and an `ended` agent's API call revives it to `running` via `touch_agent`.
            // Keep the `last_seen > noticed_at` guard for non-`ended` states so an `idle` or
            // `paused` owner calling board APIs during the grace window is not released, while
            // still letting T3's idle-to-`ended` session close proceed.
            if state != "ended" && last_seen > noticed_at {
                continue;
            }
            (
                noticed_at,
                away_since,
                noticed_at.saturating_add(RELEASE_GRACE_MS),
            )
        };
        let board_woke = crate::ops::runs::board_worker_wake_ms(cx, task.board.as_str(), now)?;
        let prior_ended = crate::ops::runs::prior_terminal_run_ended_ms(
            cx,
            &task.id,
            RunKind::Housekeeping,
            now,
            None,
        )?;
        let hk_ready_at = [Some(grace_ready), board_woke, prior_ended]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(grace_ready)
            .min(now);
        out.push(Candidate {
            key: lock_key.clone(),
            kind: RunKind::Housekeeping,
            expedited: task.expedited,
            rework: false,
            board: task.board.clone(),
            task_id: Some(task.id.clone()),
            tasks: vec![task.id.clone()],
            title: format!("housekeeping release away owner of {}", task.id),
            priority: task.effective_priority.unwrap_or(task.priority),
            rank: None,
            size: None,
            report_count: 0,
            blocker_fanout: 0,
            created_at: ts(noticed_at),
            ready_at: ts(hk_ready_at),
            cost_units: 1,
            weight_tier: ResourceWeight::Light,
            repo: None,
            needs_local_repo: false,
            zero_llm: true,
            requires: Vec::new(),
            base_requires: None,
            tolerations: Vec::new(),
            affinity: None,
            preferred_runner: Some("deterministic".to_owned()),
            conflict_keys: vec![ConflictKeySpec {
                key: lock_key,
                max: 1,
            }],
            derived_path_conflict_keys: Vec::new(),
            explicit_conflict_keys: Vec::new(),
            likely_paths: Vec::new(),
            yield_suppression: None,
            housekeeping_action: Some(HousekeepingAction::ReleaseAwayOwner {
                task_id: task.id.clone(),
                owner: owner.clone(),
                away_since,
            }),
            existing_run: None,
            existing_run_updated_at: None,
            task_version: None,
            read_board_parallel_tasks: None,
            is_after_merge: false,
            verdict_fast_lane: false,
            wip_age_promotion: None,
            required_online_devices: Vec::new(),
        });
    }

    Ok(())
}

/// Per-board backlog counts deciding whether `RunKind::Curate` has work to do.
struct BoardCurateMetrics {
    pending_proposals: usize,
    open_uncooled: usize,
    ranked_frontier: usize,
    unranked_ready: usize,
    latest_task_activity_ms: Option<i64>,
    latest_proposal_activity_ms: Option<i64>,
}

fn board_curate_metrics(cx: &Ctx<'_>, board: &BoardSlug) -> Result<BoardCurateMetrics> {
    let now = cx.now_ms();
    let cutoff = cx.stale_cutoff();
    let prop_sql = proposal_sql("t");
    let rdy_sql = ready_sql("t");
    let sql = format!(
        "SELECT \
             COALESCE(SUM(CASE WHEN {prop_sql} AND t.cooled_at IS NULL THEN 1 ELSE 0 END), 0), \
             COALESCE(SUM(CASE WHEN t.status = 'open' AND t.cooled_at IS NULL THEN 1 ELSE 0 END), 0), \
             COALESCE(SUM(CASE WHEN {rdy_sql} AND t.auto = 1 AND t.rank IS NOT NULL \
                  AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id) THEN 1 ELSE 0 END), 0), \
             COALESCE(SUM(CASE WHEN {rdy_sql} AND t.auto = 1 AND t.rank IS NULL \
                  AND NOT EXISTS (SELECT 1 FROM feedback rf WHERE rf.task = t.id) \
                  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.task_id = t.id \
                      AND r.origin = 'managed' AND r.kind = 'worker' \
                      AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external')) \
                  THEN 1 ELSE 0 END), 0), \
             MAX(t.updated_at), \
             MAX(CASE WHEN {prop_sql} AND t.cooled_at IS NULL \
                  THEN MAX(t.created_at, t.updated_at) END) \
         FROM tasks t WHERE t.board = :board"
    );
    let board_str = board.as_str();
    let (pending, open, ranked, unranked, latest_activity, latest_proposal_activity): (
        i64,
        i64,
        i64,
        i64,
        Option<i64>,
        Option<i64>,
    ) = cx.db.prepare_cached(&sql)?.query_row(
        named_params! { ":board": board_str, ":now": now, ":cutoff": cutoff },
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    Ok(BoardCurateMetrics {
        pending_proposals: usize::try_from(pending.max(0)).unwrap_or(0),
        open_uncooled: usize::try_from(open.max(0)).unwrap_or(0),
        ranked_frontier: usize::try_from(ranked.max(0)).unwrap_or(0),
        unranked_ready: usize::try_from(unranked.max(0)).unwrap_or(0),
        latest_task_activity_ms: latest_activity,
        latest_proposal_activity_ms: latest_proposal_activity,
    })
}

/// Summary of lazy (non-fast-lane) pending proposals deferred from `Verdict` to `Curate`.
#[derive(Default)]
struct LazyProposalSummary {
    count: usize,
    latest_activity_ms: Option<i64>,
    ids: Vec<TaskId>,
}

/// Latest succeeded `Curate` run metadata used for idle-board proposal wake-up checks.
struct LatestSucceededCurateRun {
    id: String,
    agent_id: Option<String>,
    started_at_ms: i64,
}

/// Query for a board's latest succeeded `curate` run (`runs_board_kind_state_ended`).
pub(crate) const LATEST_SUCCEEDED_CURATE_RUN_SQL: &str = "\
    SELECT id, agent_id, COALESCE(started_at, created_at) \
    FROM runs \
    WHERE board = ?1 AND kind = 'curate' AND state = 'succeeded' \
    ORDER BY ended_at DESC, rowid DESC \
    LIMIT 1";

fn latest_succeeded_curate_run(
    cx: &Ctx<'_>,
    board: &BoardSlug,
) -> Result<Option<LatestSucceededCurateRun>> {
    cx.db
        .prepare_cached(LATEST_SUCCEEDED_CURATE_RUN_SQL)?
        .query_row([board.as_str()], |r| {
            Ok(LatestSucceededCurateRun {
                id: r.get(0)?,
                agent_id: r.get(1)?,
                started_at_ms: r.get(2)?,
            })
        })
        .optional()
        .map_err(Into::into)
}

/// Returns `true` when at least one proposal was actually resolved out of the pending queue
/// (accepted via `auto = true` or `proposal = false`, dropped/closed/moved out of `open`, or
/// cooled) during or after the board's latest succeeded `Curate` run, meaning an overflow pass
/// (`pending_proposals > MAX_CURATE_PROPOSALS`) has shifted proposals to inspect rather than
/// looping on an untouched queue.
fn curate_overflow_has_progress(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    latest_run: Option<&LatestSucceededCurateRun>,
) -> Result<bool> {
    let Some(run) = latest_run else {
        return Ok(true);
    };
    let start_seq: Option<i64> = cx
        .db
        .prepare_cached(
            "SELECT MIN(seq) FROM events \
             WHERE json_extract(payload, '$.run_id') = ?1 \
               AND type IN ('run_created', 'run_updated')",
        )?
        .query_row([run.id.as_str()], |r| r.get(0))?;
    if let Some(seq) = start_seq {
        return cx.exists(
            "SELECT 1 FROM events e \
             JOIN tasks t ON t.id = e.task \
             WHERE e.board = ?1 AND e.seq > ?2 \
               AND e.type = 'task_updated' \
               AND NOT EXISTS (SELECT 1 FROM feedback pf WHERE pf.task = t.id) \
               AND ( \
                   json_extract(e.payload, '$.proposal') = 0 \
                   OR ( \
                       t.is_proposal = 1 \
                       AND ( \
                           json_extract(e.payload, '$.auto') = 1 \
                           OR json_extract(e.payload, '$.to') IN ('dropped', 'done', 'doing', 'review', 'blocked') \
                           OR json_extract(e.payload, '$.cooled_at') IS NOT NULL \
                       ) \
                   ) \
               )",
            params![board.as_str(), seq],
        );
    }
    let prop_sql = proposal_sql("t");
    let sql = format!(
        "SELECT 1 FROM tasks t \
         WHERE t.board = ?1 AND t.is_proposal = 1 AND t.updated_at >= ?2 \
           AND NOT EXISTS (SELECT 1 FROM feedback pf WHERE pf.task = t.id) \
           AND NOT ({prop_sql} AND t.cooled_at IS NULL)"
    );
    cx.exists(&sql, params![board.as_str(), run.started_at_ms])
}

/// Checks the boundary window (`started_at_ms <= latest_proposal_activity_ms <= ended_at_ms`):
/// returns `true` when a pending uncooled proposal (restricted to `only_task_ids` when
/// `verdict_judges` is enabled) was created or non-rank-updated either:
/// - strictly after the latest succeeded `Curate` run's terminal event `seq` (same-ms arrival),
///   or
/// - while that `Curate` run was executing (`seq > start_seq`) by an actor other than that
///   `Curate` run's `agent_id` (so proposals filed mid-run are not missed for 24h, while
///   `Curate`'s own edits during the run never cause an hourly loop).
fn curate_proposal_changed_during_or_after_run(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    latest_run: Option<&LatestSucceededCurateRun>,
    latest_proposal_activity_ms: Option<i64>,
    only_task_ids: Option<&[TaskId]>,
) -> Result<bool> {
    let Some(run) = latest_run else {
        return Ok(true);
    };
    let Some(latest_activity) = latest_proposal_activity_ms else {
        return Ok(false);
    };
    if latest_activity < run.started_at_ms {
        return Ok(false);
    }
    let start_seq: Option<i64> = cx
        .db
        .prepare_cached(
            "SELECT MIN(seq) FROM events \
             WHERE json_extract(payload, '$.run_id') = ?1 \
               AND type IN ('run_created', 'run_updated')",
        )?
        .query_row([run.id.as_str()], |r| r.get(0))?;
    let Some(start_seq) = start_seq else {
        return Ok(false);
    };
    let terminal_seq: Option<i64> = cx
        .db
        .prepare_cached(crate::ops::runs::TERMINAL_RUN_EVENT_SEQ_SQL)?
        .query_row([run.id.as_str()], |r| r.get(0))?;
    let prop_sql = proposal_sql("t");
    let id_filter = if only_task_ids.is_some() {
        "AND e.task IN (SELECT value FROM json_each(?5))"
    } else {
        ""
    };
    let sql = format!(
        "SELECT 1 FROM events e \
         JOIN tasks t ON t.id = e.task \
         WHERE e.board = ?1 AND e.seq > ?2 \
           AND {prop_sql} AND t.cooled_at IS NULL \
           {id_filter} \
           AND ( \
               e.type = 'task_created' \
               OR ( \
                   e.type = 'task_updated' \
                   AND NOT ( \
                       e.actor = 'server' \
                       AND COALESCE(json_array_length(json_extract(e.payload, '$.fields')), 0) = 0 \
                   ) \
                   AND COALESCE(json_extract(e.payload, '$.fields'), '') != '[\"rank\"]' \
               ) \
           ) \
           AND ( \
               (?3 IS NOT NULL AND e.seq > ?3) \
               OR ?4 IS NULL \
               OR e.actor != ?4 \
           )"
    );
    if let Some(ids) = only_task_ids {
        let json_ids = crate::store::json_ids(ids.iter().map(TaskId::as_str));
        cx.exists(
            &sql,
            params![
                board.as_str(),
                start_seq,
                terminal_seq,
                run.agent_id.as_deref(),
                json_ids
            ],
        )
    } else {
        cx.exists(
            &sql,
            params![
                board.as_str(),
                start_seq,
                terminal_seq,
                run.agent_id.as_deref()
            ],
        )
    }
}

/// Query for a board's latest `curate` run timestamps (`runs_board_kind_state_ended`).
pub(crate) const LATEST_BOARD_CURATE_TIMES_SQL: &str = "\
    SELECT \
        MAX(CASE WHEN state = 'succeeded' THEN COALESCE(ended_at, started_at, created_at) END), \
        MAX(CASE WHEN state IN ('succeeded', 'failed', 'orphaned', 'preempted') \
            THEN COALESCE(ended_at, started_at, created_at) END) \
    FROM runs \
    WHERE board = ?1 AND kind = 'curate'";

/// Returns `(last_succeeded_ms, last_attempt_ms)` for `RunKind::Curate` runs on `board`.
fn latest_board_curate_times(
    cx: &Ctx<'_>,
    board: &BoardSlug,
) -> Result<(Option<i64>, Option<i64>)> {
    let row: (Option<i64>, Option<i64>) = cx
        .db
        .prepare_cached(LATEST_BOARD_CURATE_TIMES_SQL)?
        .query_row([board.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(row)
}

fn latest_board_task_done(
    cx: &Ctx<'_>,
    board: &BoardSlug,
) -> Result<Option<(i64, Option<TaskId>)>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT e.at, t.id \
             FROM events e \
             LEFT JOIN tasks t ON t.id = e.task \
             WHERE e.board = ?1 AND e.type = 'task_done' \
             ORDER BY e.at DESC, e.seq DESC \
             LIMIT 1",
        )?
        .query_row([board.as_str()], |r| {
            let at: i64 = r.get(0)?;
            let task: Option<String> = r.get(1)?;
            Ok((at, task.as_deref().map(parse_id).transpose()?))
        })
        .optional()?)
}

/// Whether a task has a `goal review:` decision note recorded at or after `?2`
/// (`notes_goal_review_kind_at`).
pub(crate) const TASK_HAS_GOAL_REVIEW_NOTE_SINCE_SQL: &str = "\
    SELECT EXISTS ( \
        SELECT 1 FROM notes \
        WHERE task = ?1 AND kind = 'decision' AND at >= ?2 \
          AND substr(lower(ltrim(text)), 1, 12) = 'goal review:' \
    )";

/// Whether `task` already has a `goal review:` decision note recorded at or after `since_ms`
/// (e.g. from a manual review or a managed goal run that posted its note before being orphaned).
fn task_has_goal_review_note_since(cx: &Ctx<'_>, task: &TaskId, since_ms: i64) -> Result<bool> {
    Ok(cx
        .db
        .prepare_cached(TASK_HAS_GOAL_REVIEW_NOTE_SINCE_SQL)?
        .query_row(params![task.as_str(), since_ms], |r| r.get(0))?)
}

/// Query for a board's latest `goal` run timestamps (`runs_board_kind_state_ended`).
pub(crate) const LATEST_BOARD_GOAL_REVIEW_TIMES_SQL: &str = "\
    SELECT \
        MAX(CASE WHEN state = 'succeeded' \
            THEN COALESCE(started_at, created_at) END), \
        MAX(CASE WHEN state IN ('succeeded', 'orphaned', 'preempted') \
                      OR (state IN ('failed', 'cancelled') AND started_at IS NOT NULL) \
            THEN COALESCE(ended_at, started_at, created_at) END) \
    FROM runs \
    WHERE board = ?1 AND kind = 'goal'";

/// Latest legacy `board_updated` goal-review event timestamp for a board
/// (`events_board_goal_updated`).
pub(crate) const GOAL_REVIEW_EVENT_TIME_SQL: &str = "\
    SELECT MAX(at) FROM events \
    WHERE board = ?1 AND type = 'board_updated' \
      AND json_extract(payload, '$.kind') = 'goal'";

/// Latest `goal review:` decision note timestamp on a board (`notes_goal_review_kind_at`).
pub(crate) const GOAL_REVIEW_NOTE_TIME_SQL: &str = "\
    SELECT MAX(n.at) FROM notes n \
    JOIN tasks t ON t.id = n.task \
    WHERE t.board = ?1 AND n.kind = 'decision' \
      AND substr(lower(ltrim(n.text)), 1, 12) = 'goal review:'";
/// Returns `(last_succeeded_started_ms, last_cooldown_ms)` for goal reviews on `board`:
/// - `last_succeeded_started_ms` combines succeeded managed `goal` runs
///   (`COALESCE(started_at, created_at)`) with legacy `board_updated` goal events so
///   `task_done` freshness skips only already-covered completions without permanently
///   swallowing completions after a failed or orphaned run.
/// - `last_cooldown_ms` enforces `goal_review_every_secs` across succeeded, orphaned,
///   preempted, and started (`started_at IS NOT NULL`) failed/cancelled managed `goal` runs
///   (`COALESCE(ended_at, started_at, created_at)`), legacy `board_updated` goal events, and
///   `goal review:` decision notes on the board, while leaving unstarted pre-run failures or
///   cancellations (`started_at IS NULL`, 0 LLM tokens) to fast `spawn_backoff` / sibling hosts.
pub(crate) fn latest_board_goal_review_times(
    cx: &Ctx<'_>,
    board: &BoardSlug,
) -> Result<(Option<i64>, Option<i64>)> {
    let (run_started, run_cooldown): (Option<i64>, Option<i64>) = cx
        .db
        .prepare_cached(LATEST_BOARD_GOAL_REVIEW_TIMES_SQL)?
        .query_row([board.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let event_at: Option<i64> = cx
        .db
        .prepare_cached(GOAL_REVIEW_EVENT_TIME_SQL)?
        .query_row([board.as_str()], |r| r.get(0))?;
    let note_at: Option<i64> = cx
        .db
        .prepare_cached(GOAL_REVIEW_NOTE_TIME_SQL)?
        .query_row([board.as_str()], |r| r.get(0))?;
    let merge = |a: Option<i64>, b: Option<i64>| match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (x, y) => x.or(y),
    };
    Ok((
        merge(run_started, event_at),
        merge(merge(run_cooldown, event_at), note_at),
    ))
}

/// Pre-merge worker review-backlog cap for a board (`max(3, parallel_tasks * 2)`).
pub(crate) fn review_backlog_limit(parallel_tasks: u32) -> usize {
    (parallel_tasks.max(1) as usize * 2).max(3)
}

/// Post-merge deploy-backlog cap for a board (`max(deploy_batch_max_size * 2,
/// review_backlog_limit * 2)`). Kept separate from [`review_backlog_limit`] so a healthy
/// batched deploy train of already-merged PRs never freezes workers while a stalled deploy
/// pipeline still applies backpressure.
pub(crate) fn deploy_backlog_limit(parallel_tasks: u32, deploy_batch_max_size: usize) -> usize {
    (deploy_batch_max_size.max(1) * 2).max(review_backlog_limit(parallel_tasks) * 2)
}

/// Classifies `review_tasks` per board into `(pre_merge_review, post_merge_deploy)`: a task in
/// `review` whose standing `review: pass` names `after merge:` checks and already has a
/// dispatcher `AFTER_MERGE_READY_NOTE_PREFIX` note is already merged on `main` and waiting only
/// for post-merge deploy.
pub(crate) fn count_review_and_deploy_backlogs(
    cx: &Ctx<'_>,
    review_tasks: &[Task],
) -> Result<(HashMap<BoardSlug, usize>, HashMap<BoardSlug, usize>)> {
    let manual_deploy_boards: HashSet<BoardSlug> = cx
        .db
        .prepare_cached("SELECT slug FROM boards WHERE deploy_mode = 'manual'")?
        .query_map([], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<_>>()?;
    let mut pre_merge: HashMap<BoardSlug, usize> = HashMap::new();
    let mut post_merge_deploy: HashMap<BoardSlug, usize> = HashMap::new();
    for task in review_tasks {
        let is_post_merge_deploy = if manual_deploy_boards.contains(&task.board) {
            false
        } else {
            match standing_review_pass_for_task(cx, task)? {
                Some(pass) => {
                    has_after_merge_checks(&pass.text)
                        && after_merge_ready_at(cx, &task.id, pass.id)?.is_some()
                }
                None => false,
            }
        };
        if is_post_merge_deploy {
            *post_merge_deploy.entry(task.board.clone()).or_insert(0) += 1;
        } else {
            *pre_merge.entry(task.board.clone()).or_insert(0) += 1;
        }
    }
    Ok((pre_merge, post_merge_deploy))
}

/// Pending proposal held from `RunKind::Verdict` dispatch because a succeeded verdict run
/// already left it pending and unchanged.
struct VerdictHold {
    board: BoardSlug,
    task_id: TaskId,
    run_id: String,
    ended_at_ms: i64,
    judge_left_note: bool,
}

/// Latest succeeded managed `RunKind::Verdict` run covering a pending proposal.
struct LatestVerdictRun {
    id: String,
    agent_id: Option<AgentId>,
    created_at_ms: i64,
    ended_at_ms: i64,
    start_seq: Option<i64>,
    end_seq: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VerdictStance {
    Accept,
    Decline,
}

/// Prefix for the one-time Trail Rule note written when a succeeded verdict run leaves a
/// proposal pending without writing any judge note of its own.
const VERDICT_HOLD_NOTE_PREFIX: &str = "note: holding verdict judges for ";

/// Classifies a substantive `verdict:` decision note into an accept/decline vote (ignoring
/// non-decisive notes such as `"No verdict yet; it stays pending"` or `"verdict: pending"`).
fn verdict_vote_stance(kind: NoteKind, text: &str) -> Option<VerdictStance> {
    if kind != NoteKind::Decision {
        return None;
    }
    let mut s = text.trim_start();
    if let Some(rest) = s.strip_prefix("decision:") {
        s = rest.trim_start();
    }
    let lower = s.to_ascii_lowercase();
    let rest = lower.strip_prefix("verdict:")?.trim_start();
    if rest.starts_with("accept") {
        Some(VerdictStance::Accept)
    } else if rest.starts_with("tentative decline")
        || rest.starts_with("tentative cut")
        || rest.starts_with("decline")
        || rest.starts_with("merge")
    {
        Some(VerdictStance::Decline)
    } else {
        None
    }
}

/// Loads the newest succeeded `RunKind::Verdict` run covering each task in `proposals`
/// (matching both `runs.task_id` and batched `run_created` `payload.tasks` entries).
fn load_latest_succeeded_verdict_runs(
    cx: &Ctx<'_>,
    proposals: &[Task],
) -> Result<HashMap<TaskId, LatestVerdictRun>> {
    if proposals.is_empty() {
        return Ok(HashMap::new());
    }
    let mut by_board: HashMap<BoardSlug, (HashSet<TaskId>, i64)> = HashMap::new();
    for p in proposals {
        let created_ms = p.created_at.timestamp_millis();
        let entry = by_board
            .entry(p.board.clone())
            .or_insert_with(|| (HashSet::new(), created_ms));
        entry.0.insert(p.id.clone());
        entry.1 = entry.1.min(created_ms);
    }
    let mut out: HashMap<TaskId, LatestVerdictRun> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT r.id, r.task_id, r.agent_id, r.created_at, COALESCE(r.ended_at, r.updated_at), \
                (SELECT json_extract(e.payload, '$.tasks') \
                 FROM events e \
                 WHERE json_extract(e.payload, '$.run_id') = r.id \
                   AND e.type = 'run_created' \
                 ORDER BY e.seq DESC LIMIT 1) \
         FROM runs r \
         WHERE r.board = ?1 AND r.kind = 'verdict' AND r.state = 'succeeded' \
           AND r.ended_at >= ?2 \
         ORDER BY r.ended_at DESC, r.rowid DESC",
    )?;
    let mut seq_stmt = cx.db.prepare_cached(
        "SELECT MIN(e.seq), \
                COALESCE( \
                    MAX(CASE \
                        WHEN e.type = 'run_updated' \
                             AND json_extract(e.payload, '$.to') = 'succeeded' THEN e.seq \
                        WHEN e.type = 'run_created' \
                             AND json_extract(e.payload, '$.state') = 'succeeded' THEN e.seq \
                    END), \
                    MAX(e.seq) \
                ) \
         FROM events e \
         WHERE json_extract(e.payload, '$.run_id') = ?1 \
           AND e.type IN ('run_created', 'run_updated')",
    )?;
    for (board, (mut remaining, min_created_ms)) in by_board {
        let mut rows = stmt.query(params![board.as_str(), min_created_ms])?;
        while let Some(r) = rows.next()? {
            let run_id: String = r.get(0)?;
            let primary_task: Option<TaskId> = r
                .get::<_, Option<String>>(1)?
                .as_deref()
                .map(parse_id)
                .transpose()?;
            let agent_id: Option<AgentId> = r
                .get::<_, Option<String>>(2)?
                .as_deref()
                .map(parse_id)
                .transpose()?;
            let created_at_ms: i64 = r.get(3)?;
            let ended_at_ms: i64 = r.get(4)?;
            let tasks_json: Option<String> = r.get(5)?;

            let mut covered: Vec<TaskId> = Vec::new();
            if let Some(tid) = primary_task {
                covered.push(tid);
            }
            if let Some(raw) = tasks_json
                && let Ok(batch) = serde_json::from_str::<Vec<TaskId>>(&raw)
            {
                for tid in batch {
                    if !covered.contains(&tid) {
                        covered.push(tid);
                    }
                }
            }
            let matched: Vec<TaskId> = covered
                .into_iter()
                .filter(|tid| remaining.remove(tid))
                .collect();
            if !matched.is_empty() {
                let (start_seq, end_seq): (Option<i64>, Option<i64>) =
                    seq_stmt.query_row([run_id.as_str()], |sr| Ok((sr.get(0)?, sr.get(1)?)))?;
                for tid in matched {
                    out.insert(
                        tid,
                        LatestVerdictRun {
                            id: run_id.clone(),
                            agent_id: agent_id.clone(),
                            created_at_ms,
                            ended_at_ms,
                            start_seq,
                            end_seq,
                        },
                    );
                }
            }
            if remaining.is_empty() {
                break;
            }
        }
    }
    Ok(out)
}

/// Whether `task` or any of its blockers changed after `latest_run` ended.
fn has_waking_change_after_verdict(
    cx: &Ctx<'_>,
    task: &Task,
    latest_run: &LatestVerdictRun,
) -> Result<bool> {
    if latest_run.end_seq.is_none() && task.updated_at.timestamp_millis() > latest_run.ended_at_ms {
        return Ok(true);
    }
    let task_changed: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM events \
                 WHERE task = ?1 \
                   AND ( \
                       (?2 IS NOT NULL AND seq > ?2) \
                       OR (?2 IS NULL AND at > ?3) \
                   ) \
                   AND ( \
                       (type = 'note_added' \
                        AND json_extract(payload, '$.verdict_hold_run') IS NULL) \
                       OR ( \
                           type = 'task_updated' \
                           AND NOT ( \
                               actor = 'server' \
                               AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
                           ) \
                           AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]' \
                       ) \
                   ) \
             )",
        )?
        .query_row(
            params![
                task.id.as_str(),
                latest_run.end_seq,
                latest_run.ended_at_ms
            ],
            |r| r.get(0),
        )?;
    if task_changed {
        return Ok(true);
    }
    if !task.blockers.is_empty() {
        let mut blocker_stmt = cx.db.prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM events \
                 WHERE task = ?1 \
                   AND ( \
                       (?2 IS NOT NULL AND seq > ?2) \
                       OR (?2 IS NULL AND at > ?3) \
                   ) \
                   AND ( \
                       type = 'task_done' \
                       OR (type = 'task_updated' AND json_extract(payload, '$.to') = 'dropped') \
                   ) \
             )",
        )?;
        for blocker in &task.blockers {
            let changed: bool = blocker_stmt.query_row(
                params![blocker.as_str(), latest_run.end_seq, latest_run.ended_at_ms],
                |r| r.get(0),
            )?;
            if changed {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Loads succeeded `RunKind::Verdict` runs covering `task` (matching `runs.task_id` or
/// batched `run_created` `payload.tasks`) that ended at or after `task.created_at`.
fn load_succeeded_verdict_runs_for_task(
    cx: &Ctx<'_>,
    task: &Task,
) -> Result<Vec<LatestVerdictRun>> {
    let mut stmt = cx.db.prepare_cached(
        "SELECT r.id, r.task_id, r.agent_id, r.created_at, COALESCE(r.ended_at, r.updated_at), \
                (SELECT json_extract(e.payload, '$.tasks') \
                 FROM events e \
                 WHERE json_extract(e.payload, '$.run_id') = r.id \
                   AND e.type = 'run_created' \
                 ORDER BY e.seq DESC LIMIT 1) \
         FROM runs r \
         WHERE r.board = ?1 AND r.kind = 'verdict' AND r.state = 'succeeded' \
           AND r.ended_at >= ?2 \
         ORDER BY r.ended_at DESC, r.rowid DESC",
    )?;
    let mut seq_stmt = cx.db.prepare_cached(
        "SELECT MIN(e.seq), \
                COALESCE( \
                    MAX(CASE \
                        WHEN e.type = 'run_updated' \
                             AND json_extract(e.payload, '$.to') = 'succeeded' THEN e.seq \
                        WHEN e.type = 'run_created' \
                             AND json_extract(e.payload, '$.state') = 'succeeded' THEN e.seq \
                    END), \
                    MAX(e.seq) \
                ) \
         FROM events e \
         WHERE json_extract(e.payload, '$.run_id') = ?1 \
           AND e.type IN ('run_created', 'run_updated')",
    )?;
    let mut out = Vec::new();
    let mut rows = stmt.query(params![
        task.board.as_str(),
        task.created_at.timestamp_millis()
    ])?;
    while let Some(r) = rows.next()? {
        let run_id: String = r.get(0)?;
        let primary_task: Option<TaskId> = r
            .get::<_, Option<String>>(1)?
            .as_deref()
            .map(parse_id)
            .transpose()?;
        let tasks_json: Option<String> = r.get(5)?;
        let covers_task = primary_task.as_ref() == Some(&task.id)
            || tasks_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Vec<TaskId>>(raw).ok())
                .is_some_and(|batch| batch.contains(&task.id));
        if !covers_task {
            continue;
        }
        let agent_id: Option<AgentId> = r
            .get::<_, Option<String>>(2)?
            .as_deref()
            .map(parse_id)
            .transpose()?;
        let created_at_ms: i64 = r.get(3)?;
        let ended_at_ms: i64 = r.get(4)?;
        let (start_seq, end_seq): (Option<i64>, Option<i64>) =
            seq_stmt.query_row([run_id.as_str()], |sr| Ok((sr.get(0)?, sr.get(1)?)))?;
        out.push(LatestVerdictRun {
            id: run_id,
            agent_id,
            created_at_ms,
            ended_at_ms,
            start_seq,
            end_seq,
        });
    }
    Ok(out)
}

/// Latest waking non-note change (`task_updated` outside a succeeded verdict judge's own
/// run window, or blocker `task_done`/`dropped`) strictly before `latest_run` started,
/// separating earlier verdict cycles from the current one.
fn latest_verdict_cycle_floor(
    cx: &Ctx<'_>,
    task: &Task,
    latest_run: &LatestVerdictRun,
) -> Result<(Option<i64>, Option<i64>)> {
    let mut floor_seq: Option<i64> = None;
    let mut floor_at: Option<i64> = None;
    let task_updates: Vec<(i64, i64, String)> = {
        let mut stmt = cx.db.prepare_cached(
            "SELECT seq, at, actor FROM events \
             WHERE task = ?1 \
               AND ( \
                   (?2 IS NOT NULL AND seq < ?2) \
                   OR (?2 IS NULL AND at < ?3) \
               ) \
               AND type = 'task_updated' \
               AND NOT ( \
                   actor = 'server' \
                   AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
               ) \
               AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]' \
             ORDER BY seq DESC",
        )?;
        let mut rows = stmt.query(params![
            task.id.as_str(),
            latest_run.start_seq,
            latest_run.created_at_ms
        ])?;
        let mut updates = Vec::new();
        while let Some(r) = rows.next()? {
            updates.push((r.get(0)?, r.get(1)?, r.get(2)?));
        }
        updates
    };
    if !task_updates.is_empty() {
        let verdict_runs = load_succeeded_verdict_runs_for_task(cx, task)?;
        for (ev_seq, ev_at, ev_actor) in task_updates {
            let by_verdict_judge_in_run = verdict_runs.iter().any(|r| {
                let in_window = match (r.start_seq, r.end_seq) {
                    (Some(s), Some(e)) => ev_seq >= s && ev_seq <= e,
                    _ => ev_at >= r.created_at_ms && ev_at <= r.ended_at_ms,
                };
                in_window && r.agent_id.as_ref().is_some_and(|a| a.as_str() == ev_actor)
            });
            if !by_verdict_judge_in_run {
                floor_seq = Some(ev_seq);
                floor_at = Some(ev_at);
                break;
            }
        }
    }
    if !task.blockers.is_empty() {
        let mut stmt = cx.db.prepare_cached(
            "SELECT seq, at FROM events \
             WHERE task = ?1 \
               AND ( \
                   (?2 IS NOT NULL AND seq < ?2) \
                   OR (?2 IS NULL AND at < ?3) \
               ) \
               AND ( \
                   type = 'task_done' \
                   OR (type = 'task_updated' AND json_extract(payload, '$.to') = 'dropped') \
               ) \
             ORDER BY seq DESC LIMIT 1",
        )?;
        for blocker in &task.blockers {
            if let Some((s, a)) = stmt
                .query_row(
                    params![
                        blocker.as_str(),
                        latest_run.start_seq,
                        latest_run.created_at_ms
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                && floor_seq.is_none_or(|cur| s > cur)
            {
                floor_seq = Some(s);
                floor_at = Some(a);
            }
        }
    }
    Ok((floor_seq, floor_at))
}

/// Checks whether a pending proposal should be held from `RunKind::Verdict` dispatch after
/// `latest_run` succeeded and left it pending.
///
/// Returns `Ok(None)` when the proposal is eligible again (it or a blocker changed after
/// `latest_run` ended, or `latest_run` recorded a new independent judge's substantive vote
/// awaiting a 2nd judge or 3rd tie-breaking judge). Otherwise returns `Ok(Some(VerdictHold))`.
fn check_verdict_hold(
    cx: &Ctx<'_>,
    task: &Task,
    latest_run: &LatestVerdictRun,
) -> Result<Option<VerdictHold>> {
    if has_waking_change_after_verdict(cx, task, latest_run)? {
        return Ok(None);
    }

    // Load `note_added` events for this task so we know each note's global event seq and
    // whether it is a dispatcher hold note.
    let mut note_events: HashMap<i64, (i64, bool)> = HashMap::new();
    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT json_extract(payload, '$.note'), seq, \
                    json_extract(payload, '$.verdict_hold_run') IS NOT NULL \
             FROM events \
             WHERE task = ?1 AND type = 'note_added'",
        )?;
        let mut rows = stmt.query([task.id.as_str()])?;
        while let Some(r) = rows.next()? {
            if let Some(note_id) = r.get::<_, Option<i64>>(0)? {
                note_events.insert(note_id, (r.get(1)?, r.get(2)?));
            }
        }
    }

    let (floor_seq, floor_at) = latest_verdict_cycle_floor(cx, task, latest_run)?;
    let mut judge_left_note = false;
    let mut votes_before_run: HashMap<AgentId, VerdictStance> = HashMap::new();
    let mut votes_during_run: HashMap<AgentId, VerdictStance> = HashMap::new();

    {
        let mut stmt = cx.db.prepare_cached(
            "SELECT id, agent, kind, text, at FROM notes WHERE task = ?1 ORDER BY id ASC",
        )?;
        let mut rows = stmt.query([task.id.as_str()])?;
        while let Some(r) = rows.next()? {
            let note_id: i64 = r.get(0)?;
            if let Some(&(_, true)) = note_events.get(&note_id) {
                continue;
            }
            let note_seq = note_events.get(&note_id).map(|&(s, _)| s);
            let agent: AgentId = parse_id(&r.get::<_, String>(1)?)?;
            let kind: NoteKind = parse_enum(&r.get::<_, String>(2)?)?;
            let text: String = r.get(3)?;
            let at_ms: i64 = r.get(4)?;

            let in_run_window = match (latest_run.start_seq, latest_run.end_seq, note_seq) {
                (Some(s), Some(e), Some(ns)) => ns >= s && ns <= e,
                _ => at_ms >= latest_run.created_at_ms && at_ms <= latest_run.ended_at_ms,
            };
            let by_run_agent = latest_run
                .agent_id
                .as_ref()
                .is_none_or(|run_agent| *run_agent == agent);
            let during_run = in_run_window && by_run_agent;
            if during_run {
                judge_left_note = true;
            }

            let in_cycle = match (floor_seq, note_seq) {
                (Some(fs), Some(ns)) => ns > fs,
                _ => floor_at.is_none_or(|fa| at_ms > fa),
            };
            if !in_cycle {
                continue;
            }
            if let Some(stance) = verdict_vote_stance(kind, &text) {
                if during_run {
                    votes_during_run.insert(agent, stance);
                } else {
                    let before_end = match (latest_run.end_seq, note_seq) {
                        (Some(e), Some(ns)) => ns <= e,
                        _ => at_ms <= latest_run.ended_at_ms,
                    };
                    if before_end {
                        votes_before_run.insert(agent, stance);
                    }
                }
            }
        }
    }

    // Allow a 2nd independent judge (1 voter) or 3rd tie-breaking judge (1 accept vs 1
    // decline across 2 distinct voters) ONLY when `latest_run` itself added a new voter's
    // substantive verdict vote.
    let added_new_voter = votes_during_run
        .keys()
        .any(|agent| !votes_before_run.contains_key(agent));
    if added_new_voter {
        let mut combined = votes_before_run;
        combined.extend(votes_during_run);
        let total = combined.len();
        let accepts = combined
            .values()
            .filter(|&&s| s == VerdictStance::Accept)
            .count();
        let declines = combined
            .values()
            .filter(|&&s| s == VerdictStance::Decline)
            .count();
        if total == 1 || (total == 2 && accepts == 1 && declines == 1) {
            return Ok(None);
        }
    }

    Ok(Some(VerdictHold {
        board: task.board.clone(),
        task_id: task.id.clone(),
        run_id: latest_run.id.clone(),
        ended_at_ms: latest_run.ended_at_ms,
        judge_left_note,
    }))
}

/// Writes one Trail Rule note on a held pending proposal when its succeeded verdict run
/// left no note of its own, so the task always carries a board record of why no further
/// verdict judge runs.
fn ensure_verdict_hold_note(
    cx: &mut Ctx<'_>,
    device: &DeviceName,
    hold: &VerdictHold,
) -> Result<()> {
    if hold.judge_left_note {
        return Ok(());
    }
    let already: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM events \
                 WHERE task = ?1 AND type = 'note_added' \
                   AND json_extract(payload, '$.verdict_hold_run') = ?2 \
             )",
        )?
        .query_row(params![hold.task_id.as_str(), hold.run_id.as_str()], |r| {
            r.get(0)
        })?;
    if already {
        return Ok(());
    }
    let dispatch_agent = format!("dispatch:{device}");
    let ended = ts(hold.ended_at_ms).format("%Y-%m-%d %H:%MZ");
    let text = format!(
        "{VERDICT_HOLD_NOTE_PREFIX}{}: verdict run {} ended at {} leaving this proposal \
         pending with no judge note; waiting for a change to the proposal or a blocker",
        hold.task_id, hold.run_id, ended
    );
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'note', ?3, ?4)",
        params![hold.task_id.as_str(), &dispatch_agent, &text, cx.now_ms()],
    )?;
    let note_id = cx.db.last_insert_rowid();
    cx.emit(
        Some(&hold.board),
        &dispatch_agent,
        EventType::NoteAdded,
        Some(&hold.task_id),
        serde_json::json!({
            "note": note_id,
            "kind": NoteKind::Note,
            "verdict_hold_run": hold.run_id,
        }),
    )?;
    Ok(())
}

/// Prefix for the one-time Trail Rule note written when a feedback item is held after
/// hitting the consecutive no-op managed `RunKind::Triage` run cap.
const TRIAGE_HOLD_NOTE_PREFIX: &str = "note: holding triage judges for ";

/// Feedback item held from `RunKind::Triage` dispatch after hitting the consecutive no-op
/// succeeded managed triage run cap.
struct TriageHold {
    board: BoardSlug,
    task_id: TaskId,
    run_id: String,
    ended_at_ms: i64,
    noop_count: usize,
}

/// Recent succeeded managed `RunKind::Triage` run covering a ready feedback item.
struct SucceededTriageRun {
    id: String,
    created_at_ms: i64,
    ended_at_ms: i64,
    start_seq: Option<i64>,
    end_seq: Option<i64>,
}

enum TriageNoopState {
    Ready,
    Backoff,
    Capped(TriageHold),
}

/// Loads up to [`TRIAGE_NOOP_MAX_CONSECUTIVE`] newest succeeded managed `RunKind::Triage` runs
/// covering each feedback item in `items` (matching both `runs.task_id` and batched
/// `run_created` `payload.tasks` entries).
fn load_recent_succeeded_triage_runs(
    cx: &Ctx<'_>,
    board: &BoardSlug,
    items: &[Task],
) -> Result<HashMap<TaskId, Vec<SucceededTriageRun>>> {
    if items.is_empty() {
        return Ok(HashMap::new());
    }
    let mut remaining: HashSet<TaskId> = HashSet::with_capacity(items.len());
    let mut min_created_ms = i64::MAX;
    for item in items {
        remaining.insert(item.id.clone());
        min_created_ms = min_created_ms.min(item.created_at.timestamp_millis());
    }

    let mut out: HashMap<TaskId, Vec<SucceededTriageRun>> = HashMap::new();
    let mut stmt = cx.db.prepare_cached(
        "SELECT r.id, r.task_id, r.created_at, COALESCE(r.ended_at, r.updated_at), \
                (SELECT json_extract(e.payload, '$.tasks') \
                 FROM events e \
                 WHERE json_extract(e.payload, '$.run_id') = r.id \
                   AND e.type = 'run_created' \
                 ORDER BY e.seq DESC LIMIT 1) \
         FROM runs r \
         WHERE r.board = ?1 AND r.kind = 'triage' AND r.origin = 'managed' \
           AND r.state = 'succeeded' AND r.ended_at >= ?2 \
         ORDER BY r.ended_at DESC, r.rowid DESC",
    )?;
    let mut seq_stmt = cx.db.prepare_cached(
        "SELECT MIN(e.seq), \
                COALESCE( \
                    MAX(CASE \
                        WHEN e.type = 'run_updated' \
                             AND json_extract(e.payload, '$.to') = 'succeeded' THEN e.seq \
                        WHEN e.type = 'run_created' \
                             AND json_extract(e.payload, '$.state') = 'succeeded' THEN e.seq \
                    END), \
                    MAX(e.seq) \
                ) \
         FROM events e \
         WHERE json_extract(e.payload, '$.run_id') = ?1 \
           AND e.type IN ('run_created', 'run_updated')",
    )?;
    let mut rows = stmt.query(params![board.as_str(), min_created_ms])?;
    while let Some(r) = rows.next()? {
        let run_id: String = r.get(0)?;
        let primary_task: Option<TaskId> = r
            .get::<_, Option<String>>(1)?
            .as_deref()
            .map(parse_id)
            .transpose()?;
        let created_at_ms: i64 = r.get(2)?;
        let ended_at_ms: i64 = r.get(3)?;
        let tasks_json: Option<String> = r.get(4)?;

        let mut covered: Vec<TaskId> = Vec::new();
        if let Some(tid) = primary_task {
            covered.push(tid);
        }
        if let Some(raw) = tasks_json
            && let Ok(batch) = serde_json::from_str::<Vec<TaskId>>(&raw)
        {
            for tid in batch {
                if !covered.contains(&tid) {
                    covered.push(tid);
                }
            }
        }
        let matched: Vec<TaskId> = covered
            .into_iter()
            .filter(|tid| remaining.contains(tid))
            .collect();
        if !matched.is_empty() {
            let (start_seq, end_seq): (Option<i64>, Option<i64>) =
                seq_stmt.query_row([run_id.as_str()], |sr| Ok((sr.get(0)?, sr.get(1)?)))?;
            for tid in matched {
                let list = out.entry(tid.clone()).or_default();
                list.push(SucceededTriageRun {
                    id: run_id.clone(),
                    created_at_ms,
                    ended_at_ms,
                    start_seq,
                    end_seq,
                });
                if list.len() >= TRIAGE_NOOP_MAX_CONSECUTIVE {
                    remaining.remove(&tid);
                }
            }
        }
        if remaining.is_empty() {
            break;
        }
    }
    Ok(out)
}

/// Evaluates the consecutive no-op managed `RunKind::Triage` streak for `task`.
///
/// `runs` must be ordered newest-first (`ended_at DESC`). Any real mutation on `task`
/// (`note_added` excluding dispatcher triage hold notes, `evidence_added`, `ask_answered`,
/// non-rank/non-empty `task_updated`, or a newer feedback report) at or after a run started
/// breaks the no-op tail and re-arms triage.
fn check_triage_noop_state(
    cx: &Ctx<'_>,
    task: &Task,
    runs: &[SucceededTriageRun],
) -> Result<TriageNoopState> {
    let Some(latest) = runs.first() else {
        return Ok(TriageNoopState::Ready);
    };

    let latest_mutation: Option<(i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT seq, at FROM events \
             WHERE task = ?1 \
               AND ( \
                   (type = 'note_added' \
                    AND json_extract(payload, '$.triage_hold_run') IS NULL) \
                   OR type IN ('evidence_added', 'ask_answered') \
                   OR ( \
                       type = 'task_updated' \
                       AND NOT ( \
                           actor = 'server' \
                           AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
                       ) \
                       AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]' \
                   ) \
               ) \
             ORDER BY seq DESC LIMIT 1",
        )?
        .query_row([task.id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;

    let task_created_ms = task.created_at.timestamp_millis();
    let last_report_ms = task.feedback.as_ref().and_then(|fb| {
        let rep_ms = fb.last_reported_at.timestamp_millis();
        (fb.reports > 1 || rep_ms > task_created_ms).then_some(rep_ms)
    });

    let mut streak: usize = 0;
    for run in runs {
        if run.end_seq.is_none() && task.updated_at.timestamp_millis() > run.ended_at_ms {
            break;
        }
        if let Some((mut_seq, mut_at)) = latest_mutation {
            let mutated_during_or_after = match run.start_seq {
                Some(start_seq) => mut_seq >= start_seq,
                None => mut_at >= run.created_at_ms,
            };
            if mutated_during_or_after {
                break;
            }
        }
        if last_report_ms.is_some_and(|rep_ms| rep_ms > run.created_at_ms) {
            break;
        }
        streak += 1;
        if streak >= TRIAGE_NOOP_MAX_CONSECUTIVE {
            break;
        }
    }

    if streak == 0 {
        return Ok(TriageNoopState::Ready);
    }
    if streak >= TRIAGE_NOOP_MAX_CONSECUTIVE {
        return Ok(TriageNoopState::Capped(TriageHold {
            board: task.board.clone(),
            task_id: task.id.clone(),
            run_id: latest.id.clone(),
            ended_at_ms: latest.ended_at_ms,
            noop_count: streak,
        }));
    }

    let backoff_ms = TRIAGE_NOOP_BACKOFF_MS[streak - 1];
    if cx.now_ms() < latest.ended_at_ms.saturating_add(backoff_ms) {
        return Ok(TriageNoopState::Backoff);
    }
    Ok(TriageNoopState::Ready)
}

/// Writes one Trail Rule note on a held feedback item when consecutive no-op succeeded
/// managed triage runs hit [`TRIAGE_NOOP_MAX_CONSECUTIVE`], so the task always carries a
/// durable board record of why triage stopped dispatching.
fn ensure_triage_hold_note(cx: &mut Ctx<'_>, device: &DeviceName, hold: &TriageHold) -> Result<()> {
    let already: bool = cx
        .db
        .prepare_cached(
            "SELECT EXISTS ( \
                 SELECT 1 FROM events \
                 WHERE task = ?1 AND type = 'note_added' \
                   AND json_extract(payload, '$.triage_hold_run') = ?2 \
             )",
        )?
        .query_row(params![hold.task_id.as_str(), hold.run_id.as_str()], |r| {
            r.get(0)
        })?;
    if already {
        return Ok(());
    }
    let dispatch_agent = format!("dispatch:{device}");
    let ended = ts(hold.ended_at_ms).format("%Y-%m-%d %H:%MZ");
    let text = format!(
        "{TRIAGE_HOLD_NOTE_PREFIX}{}: {} consecutive succeeded managed triage runs \
         (latest run {} ended at {}) exited without resolving or mutating this feedback item; \
         holding triage until a new report, note, or task update arrives",
        hold.task_id, hold.noop_count, hold.run_id, ended
    );
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'note', ?3, ?4)",
        params![hold.task_id.as_str(), &dispatch_agent, &text, cx.now_ms()],
    )?;
    let note_id = cx.db.last_insert_rowid();
    cx.emit(
        Some(&hold.board),
        &dispatch_agent,
        EventType::NoteAdded,
        Some(&hold.task_id),
        serde_json::json!({
            "note": note_id,
            "kind": NoteKind::Note,
            "triage_hold_run": hold.run_id,
            "triage_noop_count": hold.noop_count,
        }),
    )?;
    Ok(())
}

struct LatestMergeRun {
    id: String,
    state: RunState,
    outcome: Option<serde_json::Value>,
    created_at_ms: i64,
    ended_at_ms: i64,
}

fn load_latest_terminal_merge_runs(
    cx: &Ctx<'_>,
    review_tasks: &[Task],
) -> Result<HashMap<TaskId, LatestMergeRun>> {
    if review_tasks.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(review_tasks.iter().map(|t| t.id.as_str()));
    let mut stmt = cx.db.prepare_cached(
        "SELECT r.task_id, r.id, r.state, r.outcome_json, r.created_at, \
                COALESCE(r.ended_at, r.updated_at) AS ended_at \
         FROM runs r \
         WHERE r.task_id IN (SELECT value FROM json_each(?1)) \
           AND r.kind = 'merge' \
           AND r.state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
         ORDER BY r.task_id, r.created_at DESC, COALESCE(r.ended_at, r.updated_at) DESC, r.rowid DESC",
    )?;
    let mut out = HashMap::new();
    let mut rows = stmt.query([&json_ids])?;
    while let Some(r) = rows.next()? {
        let task_id: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        if out.contains_key(&task_id) {
            continue;
        }
        let outcome = r
            .get::<_, Option<String>>(3)?
            .map(|s| parse_json(&s))
            .transpose()?;
        out.insert(
            task_id,
            LatestMergeRun {
                id: r.get(1)?,
                state: parse_enum(&r.get::<_, String>(2)?)?,
                outcome,
                created_at_ms: r.get(4)?,
                ended_at_ms: r.get(5)?,
            },
        );
    }
    Ok(out)
}

struct LatestReviewRun {
    id: String,
    state: RunState,
    outcome: Option<serde_json::Value>,
    ended_at_ms: i64,
}

fn load_latest_terminal_review_runs(
    cx: &Ctx<'_>,
    tasks: &[Task],
) -> Result<HashMap<TaskId, LatestReviewRun>> {
    if tasks.is_empty() {
        return Ok(HashMap::new());
    }
    let json_ids = crate::store::json_ids(tasks.iter().map(|t| t.id.as_str()));
    let mut stmt = cx.db.prepare_cached(
        "SELECT task_id, id, state, outcome_json, COALESCE(ended_at, updated_at) AS ended_at \
         FROM runs \
         WHERE origin = 'managed' AND kind = 'review' \
           AND task_id IN (SELECT value FROM json_each(?1)) \
           AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
         ORDER BY task_id, COALESCE(ended_at, updated_at) DESC, created_at DESC, rowid DESC",
    )?;
    let mut rows = stmt.query([&json_ids])?;
    let mut out = HashMap::new();
    while let Some(r) = rows.next()? {
        let task_id: TaskId = parse_id(&r.get::<_, String>(0)?)?;
        if out.contains_key(&task_id) {
            continue;
        }
        let outcome = r
            .get::<_, Option<String>>(3)?
            .map(|s| parse_json(&s))
            .transpose()?;
        out.insert(
            task_id,
            LatestReviewRun {
                id: r.get(1)?,
                state: parse_enum(&r.get::<_, String>(2)?)?,
                outcome,
                ended_at_ms: r.get(4)?,
            },
        );
    }
    Ok(out)
}

fn load_latest_terminal_review_run_for(
    cx: &Ctx<'_>,
    task_id: &TaskId,
) -> Result<Option<LatestReviewRun>> {
    cx.db
        .prepare_cached(
            "SELECT id, state, outcome_json, COALESCE(ended_at, updated_at) AS ended_at \
             FROM runs \
             WHERE origin = 'managed' AND kind = 'review' AND task_id = ?1 \
               AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
             ORDER BY COALESCE(ended_at, updated_at) DESC, created_at DESC, rowid DESC \
             LIMIT 1",
        )?
        .query_row([task_id.as_str()], |r| {
            let outcome = r
                .get::<_, Option<String>>(2)?
                .map(|s| parse_json(&s))
                .transpose()?;
            Ok(LatestReviewRun {
                id: r.get(0)?,
                state: parse_enum(&r.get::<_, String>(1)?)?,
                outcome,
                ended_at_ms: r.get(3)?,
            })
        })
        .optional()
        .map_err(Into::into)
}

fn review_deferral_status(state: RunState, outcome: Option<&serde_json::Value>) -> Option<&str> {
    if state != RunState::Cancelled {
        return None;
    }
    match outcome
        .and_then(|v| v.get("status"))
        .and_then(serde_json::Value::as_str)
    {
        Some(s @ ("review_ci_pending" | "review_branch_updated" | "review_pr_wait")) => Some(s),
        _ => None,
    }
}

fn review_deferral_head_oid(outcome: Option<&serde_json::Value>) -> Option<&str> {
    outcome
        .and_then(|v| v.get("head_oid"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Returns `true` when `latest_review` places `task_id` in per-task pre-review deferral
/// cooldown (after a $0 deterministic pre-review check deferred on `review_ci_pending`,
/// `review_branch_updated`, or `review_pr_wait`). Consecutive trailing deferrals with the
/// same `(task_id, status, head_oid)` escalate along [`REVIEW_DEFER_BACKOFF_MS`]
/// (`60s -> 120s -> 180s -> 300s`), floored by `defer_secs` and clamped to
/// `[REVIEW_DEFER_COOLDOWN_MIN_MS, REVIEW_DEFER_COOLDOWN_MAX_MS]` and `wait_until`.
/// Cleared early (and streak reset) by any newer note, non-rank task mutation, or changed
/// `head_oid` / deferral status.
fn is_review_in_deferral_cooldown(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    latest_review: &LatestReviewRun,
) -> Result<bool> {
    let Some(target_status) =
        review_deferral_status(latest_review.state, latest_review.outcome.as_ref())
    else {
        return Ok(false);
    };
    let wait_until_ms = latest_review
        .outcome
        .as_ref()
        .and_then(|v| v.get("wait_until"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.timestamp_millis());
    let now_ms = cx.now_ms();
    if now_ms
        >= latest_review
            .ended_at_ms
            .saturating_add(REVIEW_DEFER_COOLDOWN_MAX_MS)
        || wait_until_ms.is_some_and(|w| now_ms >= w)
    {
        return Ok(false);
    }

    let run_seq = run_latest_event_seq(cx, None, Some(task_id), &latest_review.id)?;
    let latest_act: Option<(i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT seq, at FROM events \
             WHERE task = ?1 \
               AND ( \
                   type IN ('note_added', 'task_claimed', 'task_taken', 'task_released') \
                   OR ( \
                       type = 'task_updated' \
                       AND NOT ( \
                           actor = 'server' \
                           AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
                       ) \
                       AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]' \
                   ) \
               ) \
             ORDER BY seq DESC LIMIT 1",
        )?
        .query_row([task_id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    if let Some((act_seq, act_at)) = latest_act {
        let cleared = match run_seq {
            Some(rseq) => act_seq > rseq,
            None => act_at > latest_review.ended_at_ms,
        };
        if cleared {
            return Ok(false);
        }
    }

    let target_head_oid = review_deferral_head_oid(latest_review.outcome.as_ref());
    let mut prior_candidates: Vec<(String, i64)> = Vec::new();
    {
        let mut seen_latest = false;
        let mut stmt = cx.db.prepare_cached(
            "SELECT id, state, outcome_json, COALESCE(ended_at, updated_at) AS ended_at \
             FROM runs \
             WHERE origin = 'managed' AND kind = 'review' AND task_id = ?1 \
               AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
             ORDER BY COALESCE(ended_at, updated_at) DESC, created_at DESC, rowid DESC \
             LIMIT 8",
        )?;
        let mut rows = stmt.query([task_id.as_str()])?;
        while let Some(r) = rows.next()? {
            let run_id: String = r.get(0)?;
            if !seen_latest {
                if run_id == latest_review.id {
                    seen_latest = true;
                }
                continue;
            }
            if prior_candidates.len() + 1 >= REVIEW_DEFER_BACKOFF_MS.len() {
                break;
            }
            let state: RunState = parse_enum(&r.get::<_, String>(1)?)?;
            let outcome: Option<serde_json::Value> = r
                .get::<_, Option<String>>(2)?
                .map(|s| parse_json(&s))
                .transpose()?;
            if review_deferral_status(state, outcome.as_ref()) != Some(target_status) {
                break;
            }
            if review_deferral_head_oid(outcome.as_ref()) != target_head_oid {
                break;
            }
            prior_candidates.push((run_id, r.get(3)?));
        }
    }

    let mut streak: usize = 1;
    for (prev_id, prev_ended_at_ms) in prior_candidates {
        if let Some((act_seq, act_at)) = latest_act {
            let prev_seq = run_latest_event_seq(cx, None, Some(task_id), &prev_id)?;
            let predates_act = match prev_seq {
                Some(seq) => seq < act_seq,
                None => prev_ended_at_ms < act_at,
            };
            if predates_act {
                break;
            }
        }
        streak += 1;
    }

    let hint_ms = latest_review
        .outcome
        .as_ref()
        .and_then(|v| v.get("defer_secs"))
        .and_then(serde_json::Value::as_i64)
        .map(|s| s.saturating_mul(1_000))
        .unwrap_or(REVIEW_DEFER_DEFAULT_COOLDOWN_MS);
    let ladder_ms = REVIEW_DEFER_BACKOFF_MS[streak
        .saturating_sub(1)
        .min(REVIEW_DEFER_BACKOFF_MS.len() - 1)];
    let defer_ms = ladder_ms
        .max(hint_ms)
        .clamp(REVIEW_DEFER_COOLDOWN_MIN_MS, REVIEW_DEFER_COOLDOWN_MAX_MS);
    let mut until_ms = latest_review.ended_at_ms.saturating_add(defer_ms);
    if let Some(wait_until) = wait_until_ms {
        until_ms = until_ms.min(wait_until);
    }
    Ok(now_ms < until_ms)
}

/// Extracts registered fleet devices explicitly targeted by an after-merge `review: pass`
/// note's `after merge:` checks or explicit `device:<name>` entries in `task.requires`.
fn after_merge_targeted_devices(
    pass_text: &str,
    task_requires: &[String],
    registered_devices: &[DeviceName],
) -> Vec<DeviceName> {
    let checks = extract_after_merge_checks(pass_text);
    let mut targeted = board_proto::targeted_devices_in_checks(&checks, registered_devices);
    for req in task_requires {
        if let Some(target_name) = req.strip_prefix(board_proto::DEVICE_CAPABILITY_PREFIX)
            && let Some(dev) = registered_devices
                .iter()
                .find(|d| d.as_str().eq_ignore_ascii_case(target_name))
            && !targeted.contains(dev)
        {
            targeted.push(dev.clone());
        }
    }
    targeted
}

fn offline_device_descriptions(
    targeted: &[DeviceName],
    device_status_map: &HashMap<DeviceName, DeviceStatus>,
) -> Vec<String> {
    let mut offline = Vec::new();
    for dev in targeted {
        let status = device_status_map
            .get(dev)
            .copied()
            .unwrap_or(DeviceStatus::Offline);
        if status != DeviceStatus::Online {
            let label = match status {
                DeviceStatus::Stale => "stale/asleep",
                DeviceStatus::Offline => "offline",
                DeviceStatus::Online | DeviceStatus::Unknown => "offline",
            };
            offline.push(format!("{dev} ({label})"));
        }
    }
    offline
}

/// SQL predicate matching real task activity (`note_added` or `task_updated` excluding
/// empty-field server notices and pure `["rank"]` shifts from sibling task ranking).
const REAL_MERGE_ACTIVITY_SQL: &str = "( \
    type = 'note_added' \
    OR ( \
        type = 'task_updated' \
        AND NOT ( \
            actor = 'server' \
            AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
        ) \
        AND COALESCE(json_extract(payload, '$.fields'), '') != '[\"rank\"]' \
    ) \
)";

struct MergeCooldownAnchors {
    pass_note_seq: Option<i64>,
    latest_review: Option<(i64, i64)>,
    merge_created_seq: Option<i64>,
    merge_latest_seq: Option<i64>,
}

fn load_merge_cooldown_anchors(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    pass_note: &Note,
    run_id: &str,
) -> Result<MergeCooldownAnchors> {
    let pass_note_seq: Option<i64> = cx
        .db
        .prepare_cached(
            "SELECT seq FROM events \
             WHERE task = ?1 AND type = 'note_added' \
               AND json_extract(payload, '$.note') = ?2 \
             ORDER BY seq DESC LIMIT 1",
        )?
        .query_row(params![task_id.as_str(), pass_note.id], |r| r.get(0))
        .optional()?;
    let latest_review: Option<(i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT seq, at FROM events \
             WHERE task = ?1 AND type = 'task_updated' \
               AND json_extract(payload, '$.to') = 'review' \
             ORDER BY seq DESC LIMIT 1",
        )?
        .query_row([task_id.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let (merge_created_seq, merge_latest_seq): (Option<i64>, Option<i64>) = cx
        .db
        .prepare_cached(
            "SELECT MIN(seq), MAX(seq) FROM events \
             WHERE task = ?1 AND type IN ('run_created', 'run_updated') \
               AND json_extract(payload, '$.run_id') = ?2",
        )?
        .query_row(params![task_id.as_str(), run_id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    Ok(MergeCooldownAnchors {
        pass_note_seq,
        latest_review,
        merge_created_seq,
        merge_latest_seq,
    })
}

fn has_newer_merge_activity(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    after_seq: Option<i64>,
    after_ms: i64,
) -> Result<bool> {
    let sql = format!(
        "SELECT EXISTS ( \
             SELECT 1 FROM events \
             WHERE task = ?1 \
               AND {REAL_MERGE_ACTIVITY_SQL} \
               AND ( \
                   (?2 IS NOT NULL AND seq > ?2) \
                   OR (?2 IS NULL AND at > ?3) \
               ) \
         )"
    );
    Ok(cx
        .db
        .prepare_cached(&sql)?
        .query_row(params![task_id.as_str(), after_seq, after_ms], |r| r.get(0))?)
}

fn waiting_merge_active_since_ms(run: &Run) -> i64 {
    run.outcome
        .as_ref()
        .and_then(|v| v.get("first_deferred_at"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.timestamp_millis())
        .unwrap_or_else(|| run.created_at.timestamp_millis())
}

/// Returns `true` when `run` (a pre-merge `RunKind::Merge` parked in `waiting_external`)
/// updated its PR branch from `main` and is actively waiting for those checks to finish
/// within [`ACTIVE_MERGE_HEAD_MAX_WAIT_MS`], so it holds the repo's single-file pre-merge
/// queue until it merges, fails checks, or hits the safety valve.
fn is_serializing_merge_head_run(run: &Run, now_ms: i64) -> bool {
    let Some(outcome) = run.outcome.as_ref() else {
        return false;
    };
    if outcome.get("status").and_then(serde_json::Value::as_str) != Some("deferred") {
        return false;
    }
    let reason = outcome.get("reason").and_then(serde_json::Value::as_str);
    let branch_updated = outcome
        .get("branch_updated")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let active_wait = reason == Some("updated PR branch from base; waiting for checks")
        || (branch_updated
            && matches!(
                reason,
                Some(
                    "checks still pending"
                        | "merge submitted; waiting for GitHub to report merged state"
                        | MERGE_REASON_ALREADY_IN_PROGRESS
                        | MERGE_REASON_COMPUTING_MERGEABILITY
                )
            ));
    active_wait
        && now_ms.saturating_sub(waiting_merge_active_since_ms(run)) < ACTIVE_MERGE_HEAD_MAX_WAIT_MS
}

/// Computes the server-side re-poll cooldown (ms) for a coalesced `RunKind::Merge` run
/// parked in `waiting_external` from its structured `outcome` JSON and whether it is
/// actively holding a repo's single-file pre-merge queue with queued siblings.
pub(crate) fn waiting_merge_cooldown_ms(
    outcome: Option<&serde_json::Value>,
    fast_active_head: bool,
) -> i64 {
    let outcome_reason = outcome
        .and_then(|v| v.get("reason"))
        .and_then(serde_json::Value::as_str);
    let poll_count = outcome
        .and_then(|v| v.get("poll_count"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(1);
    let unknown_polls = outcome
        .and_then(|v| v.get("unknown_polls"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(1);

    if outcome_reason == Some(MERGE_REASON_COMPUTING_MERGEABILITY) {
        let idx = unknown_polls
            .saturating_sub(1)
            .min(MERGE_COOLDOWN_COMPUTING_MERGEABLE_MS.len() - 1);
        MERGE_COOLDOWN_COMPUTING_MERGEABLE_MS[idx]
    } else if outcome_reason.is_some_and(|r| r.starts_with("checks failed")) {
        let idx = poll_count
            .saturating_sub(1)
            .min(MERGE_COOLDOWN_DEFERRED_BACKOFF_MS.len() - 1);
        MERGE_COOLDOWN_DEFERRED_BACKOFF_MS[idx].max(MERGE_COOLDOWN_CHECKS_FAILED_MS)
    } else if fast_active_head {
        let idx = poll_count
            .saturating_sub(1)
            .min(MERGE_COOLDOWN_ACTIVE_HEAD_BACKOFF_MS.len() - 1);
        MERGE_COOLDOWN_ACTIVE_HEAD_BACKOFF_MS[idx]
    } else {
        let idx = poll_count
            .saturating_sub(1)
            .min(MERGE_COOLDOWN_DEFERRED_BACKOFF_MS.len() - 1);
        MERGE_COOLDOWN_DEFERRED_BACKOFF_MS[idx]
    }
}

/// Computes the default wait lease duration (ms) for a managed `RunKind::Merge` run parked
/// in `waiting_external`: at least [`crate::ops::runs::MERGE_WAIT_LEASE_SECS`] (30m), and
/// always at least [`MERGE_WAIT_LEASE_GRACE_MS`] (15m) longer than the run's non-active-head
/// backoff cooldown (clamped to [`crate::ops::runs::MAX_RUN_LEASE_SECS`]).
pub(crate) fn waiting_merge_lease_ms(outcome: Option<&serde_json::Value>) -> i64 {
    let base_ms = i64::try_from(crate::ops::runs::MERGE_WAIT_LEASE_SECS * 1000).unwrap_or(i64::MAX);
    let max_ms = i64::try_from(crate::ops::runs::MAX_RUN_LEASE_SECS * 1000).unwrap_or(i64::MAX);
    let cooldown_ms = waiting_merge_cooldown_ms(outcome, false);
    cooldown_ms
        .saturating_add(MERGE_WAIT_LEASE_GRACE_MS)
        .max(base_ms)
        .min(max_ms)
}

/// Returns `true` when `waiting_merge` (a managed `RunKind::Merge` run parked in
/// `waiting_external`) is still within its per-task backoff window for the current
/// standing `pass_note`.
///
/// When `fast_active_head` is `true` (this run is holding its repo's single-file pre-merge
/// queue with sibling PRs waiting behind it), generic pending polls use
/// [`MERGE_COOLDOWN_ACTIVE_HEAD_BACKOFF_MS`] (`60s` for polls 1-3, then `2m -> 3m -> 5m -> 10m`)
/// instead of the steeper long-wait backoff schedule.
fn is_waiting_merge_in_cooldown(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    pass_note: &Note,
    waiting_merge: &Run,
    fast_active_head: bool,
) -> Result<bool> {
    let anchors = load_merge_cooldown_anchors(cx, task_id, pass_note, waiting_merge.id.as_str())?;
    let last_polled_ms = waiting_merge.updated_at.timestamp_millis();

    // A newer standing `review: pass` note or newer move to `review` clears cooldown
    // immediately so the parked merge run re-polls right away.
    let before_pass = match (anchors.merge_latest_seq, anchors.pass_note_seq) {
        (Some(m_seq), Some(p_seq)) => m_seq < p_seq,
        _ => last_polled_ms < pass_note.at.timestamp_millis(),
    };
    if before_pass {
        return Ok(false);
    }
    if let Some((review_seq, review_at_ms)) = anchors.latest_review {
        let before_review = match anchors.merge_latest_seq {
            Some(m_seq) => m_seq < review_seq,
            None => last_polled_ms < review_at_ms,
        };
        if before_review {
            return Ok(false);
        }
    }

    let cooldown_ms = waiting_merge_cooldown_ms(waiting_merge.outcome.as_ref(), fast_active_head);

    if cx.now_ms() >= last_polled_ms.saturating_add(cooldown_ms) {
        return Ok(false);
    }

    Ok(!has_newer_merge_activity(
        cx,
        task_id,
        anchors.merge_latest_seq,
        last_polled_ms,
    )?)
}

/// Returns `true` when `latest_merge` places `task_id` in per-task merge cooldown or
/// `unclear` suppression for the current standing `pass_note`.
fn is_merge_in_cooldown(
    cx: &Ctx<'_>,
    task_id: &TaskId,
    pass_note: &Note,
    latest_merge: &LatestMergeRun,
) -> Result<bool> {
    let anchors = load_merge_cooldown_anchors(cx, task_id, pass_note, &latest_merge.id)?;

    // Ignore merge runs that predate the current standing pass note or a newer move to review.
    let before_pass = match (anchors.merge_created_seq, anchors.pass_note_seq) {
        (Some(m_seq), Some(p_seq)) => m_seq < p_seq,
        _ => latest_merge.created_at_ms < pass_note.at.timestamp_millis(),
    };
    if before_pass {
        return Ok(false);
    }
    if let Some((review_seq, review_at_ms)) = anchors.latest_review {
        let before_review = match anchors.merge_created_seq {
            Some(m_seq) => m_seq < review_seq,
            None => latest_merge.created_at_ms < review_at_ms,
        };
        if before_review {
            return Ok(false);
        }
    }

    let outcome_status = latest_merge
        .outcome
        .as_ref()
        .and_then(|v| v.get("status"))
        .and_then(serde_json::Value::as_str);
    let outcome_reason = latest_merge
        .outcome
        .as_ref()
        .and_then(|v| v.get("reason"))
        .and_then(serde_json::Value::as_str);

    // 1. `unclear` merge outcome: suppress until a newer `review: pass` note or newer move
    //    to `review` (checked above).
    if latest_merge.state == RunState::Succeeded && outcome_status == Some("unclear") {
        return Ok(true);
    }

    // 2 & 3. Timed cooldown for `deferred`/`noop` (exponential backoff up to 2h on
    //    consecutive generic polls, floored at 300s when checks failed) and `failed` (120s),
    //    cleared early by a newer `note_added` or `task_updated` event on this task after
    //    the merge ended.
    let cooldown_ms = match latest_merge.state {
        RunState::Succeeded if matches!(outcome_status, Some("deferred" | "noop")) => {
            let checks_failed = outcome_reason.is_some_and(|r| r.starts_with("checks failed"));
            let computing = outcome_reason == Some(MERGE_REASON_COMPUTING_MERGEABILITY);
            let mut floor_ms = pass_note.at.timestamp_millis();
            if let Some((_, review_at_ms)) = anchors.latest_review {
                floor_ms = floor_ms.max(review_at_ms);
            }
            let prev_sql = format!(
                "SELECT MAX(at) FROM events \
                 WHERE task = ?1 AND {REAL_MERGE_ACTIVITY_SQL} AND at < ?2"
            );
            let prev_activity_ms: Option<i64> = cx
                .db
                .prepare_cached(&prev_sql)?
                .query_row(params![task_id.as_str(), latest_merge.created_at_ms], |r| {
                    r.get(0)
                })?;
            if let Some(act_ms) = prev_activity_ms {
                floor_ms = floor_ms.max(act_ms);
            }
            let mut streak: usize = 0;
            let mut stmt = cx.db.prepare_cached(
                "SELECT state, outcome_json FROM runs \
                 WHERE task_id = ?1 AND kind = 'merge' \
                   AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                   AND created_at >= ?2 \
                 ORDER BY created_at DESC, COALESCE(ended_at, updated_at) DESC, rowid DESC \
                 LIMIT 16",
            )?;
            let mut rows = stmt.query(params![task_id.as_str(), floor_ms])?;
            while let Some(r) = rows.next()? {
                let st: String = r.get(0)?;
                let oj: Option<String> = r.get(1)?;
                let parsed: Option<serde_json::Value> =
                    oj.as_deref().and_then(|s| serde_json::from_str(s).ok());
                let ost = parsed
                    .as_ref()
                    .and_then(|v| v.get("status"))
                    .and_then(serde_json::Value::as_str);
                let oreason = parsed
                    .as_ref()
                    .and_then(|v| v.get("reason"))
                    .and_then(serde_json::Value::as_str);
                let matches_streak = if computing {
                    oreason == Some(MERGE_REASON_COMPUTING_MERGEABILITY)
                } else if checks_failed {
                    oreason.is_some_and(|r| r.starts_with("checks failed"))
                } else {
                    oreason != Some(MERGE_REASON_COMPUTING_MERGEABILITY)
                        && !oreason.is_some_and(|r| r.starts_with("checks failed"))
                };
                if st == "succeeded" && matches!(ost, Some("deferred" | "noop")) && matches_streak {
                    streak += 1;
                } else {
                    break;
                }
            }
            if computing {
                let idx = streak
                    .saturating_sub(1)
                    .min(MERGE_COOLDOWN_COMPUTING_MERGEABLE_MS.len() - 1);
                MERGE_COOLDOWN_COMPUTING_MERGEABLE_MS[idx]
            } else if checks_failed {
                let idx = streak
                    .saturating_sub(1)
                    .min(MERGE_COOLDOWN_DEFERRED_BACKOFF_MS.len() - 1);
                MERGE_COOLDOWN_DEFERRED_BACKOFF_MS[idx].max(MERGE_COOLDOWN_CHECKS_FAILED_MS)
            } else {
                let idx = streak
                    .saturating_sub(1)
                    .min(MERGE_COOLDOWN_DEFERRED_BACKOFF_MS.len() - 1);
                MERGE_COOLDOWN_DEFERRED_BACKOFF_MS[idx]
            }
        }
        RunState::Failed => MERGE_COOLDOWN_FAILED_MS,
        _ => return Ok(false),
    };

    if cx.now_ms() >= latest_merge.ended_at_ms.saturating_add(cooldown_ms) {
        return Ok(false);
    }

    Ok(!has_newer_merge_activity(
        cx,
        task_id,
        anchors.merge_latest_seq,
        latest_merge.ended_at_ms,
    )?)
}

struct LlmTerminalRunRow {
    id: String,
    state: String,
    started_at_ms: Option<i64>,
    ended_at_ms: i64,
    rowid: i64,
}

struct SucceededRunRef {
    id: String,
    board: Option<BoardSlug>,
    task_id: Option<TaskId>,
    ended_at_ms: i64,
    rowid: i64,
}

fn is_fast_spawn_fail_row(row: &LlmTerminalRunRow) -> bool {
    row.state == "failed"
        && row
            .started_at_ms
            .is_none_or(|s| row.ended_at_ms.saturating_sub(s) <= LLM_FAST_SPAWN_FAIL_MS)
}

fn run_latest_event_seq(
    cx: &Ctx<'_>,
    board: Option<&BoardSlug>,
    task_id: Option<&TaskId>,
    run_id: &str,
) -> Result<Option<i64>> {
    if let Some(tid) = task_id {
        let seq: Option<i64> = cx
            .db
            .prepare_cached(
                "SELECT MAX(seq) FROM events \
                 WHERE task = ?1 \
                   AND type IN ('run_created', 'run_updated', 'run_cancelled', 'run_orphaned') \
                   AND json_extract(payload, '$.run_id') = ?2",
            )?
            .query_row(params![tid.as_str(), run_id], |r| r.get(0))?;
        if seq.is_some() {
            return Ok(seq);
        }
    }
    if let Some(b) = board {
        return Ok(cx
            .db
            .prepare_cached(
                "SELECT MAX(seq) FROM events \
                 WHERE board = ?1 \
                   AND type IN ('run_created', 'run_updated', 'run_cancelled', 'run_orphaned') \
                   AND json_extract(payload, '$.run_id') = ?2",
            )?
            .query_row(params![b.as_str(), run_id], |r| r.get(0))?);
    }
    Ok(None)
}

fn latest_clearing_activity(
    cx: &Ctx<'_>,
    cand: &Candidate,
    task_scoped_id: Option<&TaskId>,
) -> Result<Option<(i64, i64)>> {
    match cand.kind {
        RunKind::Worker | RunKind::Review | RunKind::Verdict | RunKind::Triage => {
            let ids: Vec<&str> = if !cand.tasks.is_empty() {
                cand.tasks.iter().map(TaskId::as_str).collect()
            } else {
                task_scoped_id.into_iter().map(TaskId::as_str).collect()
            };
            if ids.is_empty() {
                return Ok(None);
            }
            let json_ids = crate::store::json_ids(ids.into_iter());
            Ok(cx
                .db
                .prepare_cached(
                    "SELECT seq, at FROM events \
                     WHERE task IN (SELECT value FROM json_each(?1)) \
                       AND ( \
                           type IN ('note_added', 'task_claimed', 'task_taken', 'task_released') \
                           OR ( \
                               type = 'task_updated' \
                               AND NOT ( \
                                   actor = 'server' \
                                   AND COALESCE(json_array_length(json_extract(payload, '$.fields')), 0) = 0 \
                               ) \
                           ) \
                       ) \
                     ORDER BY seq DESC LIMIT 1",
                )?
                .query_row([&json_ids], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?)
        }
        RunKind::Goal => Ok(cx
            .db
            .prepare_cached(
                "SELECT seq, at FROM events \
                 WHERE board = ?1 AND type = 'task_done' \
                 ORDER BY seq DESC LIMIT 1",
            )?
            .query_row([cand.board.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?),
        RunKind::Curate => Ok(cx
            .db
            .prepare_cached(
                "SELECT seq, at FROM events \
                 WHERE board = ?1 AND type IN ('task_created', 'task_done') \
                 ORDER BY seq DESC LIMIT 1",
            )?
            .query_row([cand.board.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?),
        _ => Ok(None),
    }
}

fn load_latest_succeeded_run(
    cx: &Ctx<'_>,
    sql: &str,
    p1: &str,
    p2: &str,
) -> Result<Option<SucceededRunRef>> {
    let row = cx
        .db
        .prepare_cached(sql)?
        .query_row(params![p1, p2], |r| {
            let board_raw: Option<String> = r.get(1)?;
            let task_raw: Option<String> = r.get(2)?;
            Ok(SucceededRunRef {
                id: r.get(0)?,
                board: board_raw.as_deref().map(parse_id).transpose()?,
                task_id: task_raw.as_deref().map(parse_id).transpose()?,
                ended_at_ms: r.get(3)?,
                rowid: r.get(4)?,
            })
        })
        .optional()?;
    Ok(row)
}

/// Query for a board's latest succeeded managed run of a given kind
/// (`runs_board_kind_state_ended`).
pub(crate) const LATEST_BOARD_SUCCEEDED_RUN_SQL: &str = "\
    SELECT id, board, task_id, COALESCE(ended_at, updated_at) AS ended_at, rowid \
    FROM runs \
    WHERE origin = 'managed' AND board = ?1 AND kind = ?2 AND state = 'succeeded' \
    ORDER BY COALESCE(ended_at, updated_at) DESC, rowid DESC LIMIT 1";

fn succeeded_is_after_fail(
    cx: &Ctx<'_>,
    succ: &SucceededRunRef,
    succ_seq: &mut Option<Option<i64>>,
    fail: &LlmTerminalRunRow,
    fail_seq: Option<i64>,
) -> Result<bool> {
    if succ.ended_at_ms > fail.ended_at_ms {
        return Ok(true);
    }
    if succ.ended_at_ms < fail.ended_at_ms {
        return Ok(false);
    }
    let s_seq = match *succ_seq {
        Some(cached) => cached,
        None => {
            let loaded =
                run_latest_event_seq(cx, succ.board.as_ref(), succ.task_id.as_ref(), &succ.id)?;
            *succ_seq = Some(loaded);
            loaded
        }
    };
    Ok(match (s_seq, fail_seq) {
        (Some(ss), Some(fs)) => ss > fs,
        _ => succ.rowid > fail.rowid,
    })
}

/// Returns `Some((streak, backoff_ms, remaining_secs))` when `cand` is currently in exponential
/// fast spawn-failure backoff on `(device, runner)` (`30s -> 60s -> 120s -> 300s`).
///
/// Backoff applies per `(device, runner, kind, subject)` so device-local spawn errors never
/// block alternate eligible devices or unrelated tasks, and clears immediately when:
/// - the backoff window expires,
/// - a task in `cand` receives a real update/note (or a board `task_done` for `Goal`), or
/// - another managed run succeeds on `(device, runner)` or for the same `(subject, kind)`.
fn llm_spawn_fail_backoff(
    cx: &Ctx<'_>,
    device: &DeviceName,
    runner: &str,
    cand: &Candidate,
) -> Result<Option<(usize, i64, i64)>> {
    if !is_llm_pull_kind(cand.kind) {
        return Ok(None);
    }
    let task_scoped_id: Option<&TaskId> = match cand.kind {
        RunKind::Worker | RunKind::Review | RunKind::Verdict | RunKind::Triage => {
            cand.task_id.as_ref()
        }
        RunKind::Goal | RunKind::Curate => None,
        _ => return Ok(None),
    };
    let kind_str = enum_str(&cand.kind);
    let rows: Vec<LlmTerminalRunRow> = if let Some(tid) = task_scoped_id {
        cx.db
            .prepare_cached(
                "SELECT id, state, started_at, COALESCE(ended_at, updated_at) AS ended_at, rowid \
                 FROM runs \
                 WHERE origin = 'managed' \
                   AND device = ?1 AND runner = ?2 AND kind = ?3 AND task_id = ?4 \
                   AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                 ORDER BY COALESCE(ended_at, updated_at) DESC, created_at DESC, rowid DESC \
                 LIMIT 8",
            )?
            .query_map(
                params![device.as_str(), runner, &kind_str, tid.as_str()],
                |r| {
                    Ok(LlmTerminalRunRow {
                        id: r.get(0)?,
                        state: r.get(1)?,
                        started_at_ms: r.get(2)?,
                        ended_at_ms: r.get(3)?,
                        rowid: r.get(4)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<_>>()?
    } else {
        cx.db
            .prepare_cached(
                "SELECT id, state, started_at, COALESCE(ended_at, updated_at) AS ended_at, rowid \
                 FROM runs \
                 WHERE origin = 'managed' \
                   AND device = ?1 AND runner = ?2 AND kind = ?3 AND board = ?4 \
                   AND state IN ('succeeded', 'failed', 'preempted', 'orphaned', 'cancelled') \
                 ORDER BY COALESCE(ended_at, updated_at) DESC, created_at DESC, rowid DESC \
                 LIMIT 8",
            )?
            .query_map(
                params![device.as_str(), runner, &kind_str, cand.board.as_str()],
                |r| {
                    Ok(LlmTerminalRunRow {
                        id: r.get(0)?,
                        state: r.get(1)?,
                        started_at_ms: r.get(2)?,
                        ended_at_ms: r.get(3)?,
                        rowid: r.get(4)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<_>>()?
    };

    let Some(latest) = rows.first() else {
        return Ok(None);
    };
    if !is_fast_spawn_fail_row(latest) {
        return Ok(None);
    }
    let max_backoff_ms = LLM_SPAWN_FAIL_BACKOFF_MS[LLM_SPAWN_FAIL_BACKOFF_MS.len() - 1];
    if cx.now_ms() >= latest.ended_at_ms.saturating_add(max_backoff_ms) {
        return Ok(None);
    }

    let latest_fail_seq = run_latest_event_seq(cx, Some(&cand.board), task_scoped_id, &latest.id)?;
    let latest_act = latest_clearing_activity(cx, cand, task_scoped_id)?;
    if let Some((act_seq, act_at)) = latest_act {
        let cleared = match latest_fail_seq {
            Some(fail_seq) => act_seq > fail_seq,
            None => act_at > latest.ended_at_ms,
        };
        if cleared {
            return Ok(None);
        }
    }

    let latest_runner_succ = load_latest_succeeded_run(
        cx,
        "SELECT id, board, task_id, COALESCE(ended_at, updated_at) AS ended_at, rowid \
         FROM runs \
         WHERE origin = 'managed' AND device = ?1 AND runner = ?2 AND state = 'succeeded' \
         ORDER BY COALESCE(ended_at, updated_at) DESC, rowid DESC LIMIT 1",
        device.as_str(),
        runner,
    )?;
    let mut runner_succ_seq: Option<Option<i64>> = None;
    if let Some(ref succ) = latest_runner_succ
        && succeeded_is_after_fail(cx, succ, &mut runner_succ_seq, latest, latest_fail_seq)?
    {
        return Ok(None);
    }

    let latest_subject_succ = if let Some(tid) = task_scoped_id {
        load_latest_succeeded_run(
            cx,
            "SELECT id, board, task_id, COALESCE(ended_at, updated_at) AS ended_at, rowid \
             FROM runs \
             WHERE origin = 'managed' AND task_id = ?1 AND kind = ?2 AND state = 'succeeded' \
             ORDER BY COALESCE(ended_at, updated_at) DESC, rowid DESC LIMIT 1",
            tid.as_str(),
            &kind_str,
        )?
    } else {
        load_latest_succeeded_run(
            cx,
            LATEST_BOARD_SUCCEEDED_RUN_SQL,
            cand.board.as_str(),
            &kind_str,
        )?
    };
    let mut subject_succ_seq: Option<Option<i64>> = None;
    if let Some(ref succ) = latest_subject_succ
        && succeeded_is_after_fail(cx, succ, &mut subject_succ_seq, latest, latest_fail_seq)?
    {
        return Ok(None);
    }

    let mut streak: usize = 1;
    let mut prev_ended_ms = latest.ended_at_ms;
    for row in rows.iter().skip(1) {
        if streak >= LLM_SPAWN_FAIL_BACKOFF_MS.len() {
            break;
        }
        if !is_fast_spawn_fail_row(row) {
            break;
        }
        if prev_ended_ms.saturating_sub(row.ended_at_ms) > LLM_SPAWN_FAIL_STREAK_GAP_MS {
            break;
        }
        let mut row_seq_cache: Option<Option<i64>> = None;
        let mut get_row_seq = || -> Result<Option<i64>> {
            match row_seq_cache {
                Some(v) => Ok(v),
                None => {
                    let v = run_latest_event_seq(cx, Some(&cand.board), task_scoped_id, &row.id)?;
                    row_seq_cache = Some(v);
                    Ok(v)
                }
            }
        };
        if let Some((act_seq, act_at)) = latest_act {
            let before_act = if row.ended_at_ms < act_at {
                true
            } else if row.ended_at_ms == act_at {
                get_row_seq()?.is_some_and(|rs| rs < act_seq)
            } else {
                false
            };
            if before_act {
                break;
            }
        }
        if let Some(ref succ) = latest_runner_succ {
            let r_seq = if succ.ended_at_ms == row.ended_at_ms {
                get_row_seq()?
            } else {
                None
            };
            if succeeded_is_after_fail(cx, succ, &mut runner_succ_seq, row, r_seq)? {
                break;
            }
        }
        if let Some(ref succ) = latest_subject_succ {
            let r_seq = if succ.ended_at_ms == row.ended_at_ms {
                get_row_seq()?
            } else {
                None
            };
            if succeeded_is_after_fail(cx, succ, &mut subject_succ_seq, row, r_seq)? {
                break;
            }
        }
        streak += 1;
        prev_ended_ms = row.ended_at_ms;
    }

    let idx = streak
        .saturating_sub(1)
        .min(LLM_SPAWN_FAIL_BACKOFF_MS.len() - 1);
    let backoff_ms = LLM_SPAWN_FAIL_BACKOFF_MS[idx];
    let until_ms = latest.ended_at_ms.saturating_add(backoff_ms);
    let now_ms = cx.now_ms();
    if now_ms < until_ms {
        let remaining_secs = (until_ms - now_ms + 999) / 1000;
        return Ok(Some((streak, backoff_ms, remaining_secs)));
    }
    Ok(None)
}

fn is_expedite_soft_bypass(cand: &Candidate, board: &Board) -> bool {
    cand.expedited
        && board.autopilot
        && matches!(
            cand.kind,
            RunKind::Triage | RunKind::Verdict | RunKind::Worker | RunKind::Review
        )
}

/// Stage 2 — Kueue-style global admission gate.
fn admit_candidate(
    cx: &Ctx<'_>,
    cand: &Candidate,
    board: &Board,
    state: &SchedulerState,
    first_lease_overlap_hold_at: Option<i64>,
    reserved_hot_paths: &ReservedHotPaths,
) -> std::result::Result<Option<LeaseOverlapAgedOut>, (DispatchHoldReason, String, Option<String>)>
{
    // LLM quota & pace gate (zero-LLM deterministic runs are exempt).
    let mut pace_limit = board.parallel_tasks;
    let expedite_soft_bypass = is_expedite_soft_bypass(cand, board);
    if !cand.zero_llm
        && let Some(ref usage) = state.usage
    {
        if let Some((win_kind, win)) = usage.over(board.usage_stop_at, cx.now) {
            return Err((
                DispatchHoldReason::Quota,
                format!(
                    "board {} over usage_stop_at ({} {:.1}% >= {}%)",
                    board.slug,
                    win_kind.label(),
                    win.percent,
                    board.usage_stop_at
                ),
                None,
            ));
        }
        if !board.reserve_exempt {
            pace_limit = usage.pace_limit(board.parallel_tasks, cx.now);
            // Review judges skip the soft daily pace hold (ask #203 / agent-board-618), and
            // user-expedited triage/verdict/worker/review candidates on active autopilot boards
            // bypass soft daily pace with 1 worker slot (`board.parallel_tasks.min(1)`);
            // `usage_stop_at` (above) and the weekly hard reserve line still hold everything.
            let hard_held = usage.hard_line_reached(cx.now);
            if pace_limit == 0 {
                if hard_held || (cand.kind != RunKind::Review && !expedite_soft_bypass) {
                    let detail = if hard_held {
                        format!(
                            "board {} held by weekly usage hard reserve pace limit (0)",
                            board.slug
                        )
                    } else {
                        format!("board {} held by weekly usage pace limit (0)", board.slug)
                    };
                    return Err((DispatchHoldReason::Quota, detail, None));
                }
                if expedite_soft_bypass {
                    pace_limit = board.parallel_tasks.min(1);
                }
            }
        }
    }

    // Worker-only `parallel_tasks` cap, daily-pace soft concurrency throttle, and
    // review-backlog backpressure. Never blocks review/merge/verdict/triage/goal/housekeeping!
    let mut aged_out: Option<LeaseOverlapAgedOut> = None;
    if cand.kind == RunKind::Worker {
        let doing_count = state
            .doing_tasks_by_board
            .get(&board.slug)
            .map_or(0, HashSet::len);
        let unclaimed = state
            .unclaimed_worker_runs_by_board
            .get(&board.slug)
            .copied()
            .unwrap_or(0);
        let in_flight = doing_count + unclaimed;
        // Soft concurrency throttle once daily burn reaches 80% of today's share (or within
        // `PACE_NEAR_POINTS` of today's line): cap active workers to 1 across boards sharing
        // this quota bucket and record a Trail Rule `quota` hold so in-flight bursts do not
        // overshoot the daily cap. Boards with `reserve_exempt` bypass weekly pace throttling,
        // and `expedite_soft_bypass` workers bypass the fleet-wide hold while capping their
        // own board to `board.parallel_tasks.min(1)` (matching over-line expedite admission).
        if !cand.zero_llm
            && !board.reserve_exempt
            && let Some(ref usage) = state.usage
            && usage.soft_throttled(cx.now)
        {
            if expedite_soft_bypass {
                pace_limit = pace_limit.min(board.parallel_tasks.min(1));
            } else {
                let fleet_in_flight = state.total_in_flight_autopilot_workers();
                if fleet_in_flight >= 1 {
                    let (week_pct, anchor, line, projected, throttle_at) =
                        match (usage.seven_day, usage.pace_at(cx.now)) {
                            (Some(w), Some(p)) => (
                                w.percent,
                                p.anchor,
                                p.line,
                                p.projected,
                                p.soft_throttle_line(),
                            ),
                            _ => (0.0, 0.0, 0.0, 0.0, 0.0),
                        };
                    return Err((
                        DispatchHoldReason::Quota,
                        format!(
                            "board {} held by daily pace soft throttle (worker cap 1): \
                             fleet_in_flight={fleet_in_flight}, board_in_flight={in_flight}, \
                             week={week_pct:.1}%, projected={projected:.1}%, \
                             anchor={anchor:.1}%, line={line:.1}%, throttle_at={throttle_at:.1}%",
                            board.slug,
                        ),
                        None,
                    ));
                }
            }
        }
        let cap = board.parallel_tasks.min(pace_limit) as usize;
        if in_flight >= cap {
            return Err((
                DispatchHoldReason::ParallelTasks,
                format!(
                    "board {} at parallel_tasks limit ({in_flight}/{cap})",
                    board.slug
                ),
                None,
            ));
        }
        let review_count = state
            .review_count_by_board
            .get(&board.slug)
            .copied()
            .unwrap_or(0);
        let review_backlog_limit = review_backlog_limit(board.parallel_tasks);
        if review_count >= review_backlog_limit {
            return Err((
                DispatchHoldReason::Capacity,
                format!(
                    "board {} paused new workers while {review_count} tasks wait in review (limit {review_backlog_limit})",
                    board.slug
                ),
                None,
            ));
        }
        let deploy_count = state
            .deploy_backlog_by_board
            .get(&board.slug)
            .copied()
            .unwrap_or(0);
        let deploy_limit =
            deploy_backlog_limit(board.parallel_tasks, cx.s.deploy_batch_max_size_clamped());
        if deploy_count >= deploy_limit {
            return Err((
                DispatchHoldReason::Capacity,
                format!(
                    "board {} paused new workers while {deploy_count} merged tasks wait for deploy (limit {deploy_limit})",
                    board.slug
                ),
                None,
            ));
        }
        if let Some(ref sup) = cand.yield_suppression {
            // Check active leases across ALL repos (not just `cand.repo`) so multi-repo boards
            // where a task inherits the board's primary repo but edits a secondary repo still
            // suppress tight-loop re-dispatches while the conflicting peer lease remains live.
            let mut matched: Option<(&str, &ActiveTaskLease)> = None;
            let mut repos: Vec<&String> = state.active_task_leases.keys().collect();
            repos.sort();
            if let Some(ref own_repo) = cand.repo
                && let Some(pos) = repos.iter().position(|r| *r == own_repo)
            {
                let own = repos.remove(pos);
                repos.insert(0, own);
            }
            'lease_scan: for lease_repo in repos {
                let Some(active_leases) = state.active_task_leases.get(lease_repo) else {
                    continue;
                };
                for lease in active_leases {
                    if lease.claimed_this_call
                        || (lease.task_id.as_ref().is_some() && lease.task_id == cand.task_id)
                    {
                        continue;
                    }
                    let matched_by_id = lease
                        .lease_id
                        .is_some_and(|id| sup.conflict_lease_ids.contains(&id));
                    let matched_by_task = lease
                        .task_id
                        .as_ref()
                        .is_some_and(|tid| sup.conflict_tasks.contains(tid))
                        && lease.created_at_ms <= sup.yield_at_ms;
                    if matched_by_id || matched_by_task {
                        matched = Some((lease_repo.as_str(), lease));
                        break 'lease_scan;
                    }
                }
            }
            if let Some((lease_repo, lease)) = matched {
                let holder = lease
                    .task_id
                    .as_ref()
                    .map_or_else(|| "active task".to_owned(), ToString::to_string);
                let lease_label = lease
                    .lease_id
                    .map_or_else(String::new, |id| format!(" #{id}"));
                let repo_suffix = if cand.repo.as_deref() == Some(lease_repo) {
                    String::new()
                } else {
                    format!(" on {lease_repo}")
                };
                return Err((
                    DispatchHoldReason::LeaseOverlap,
                    format!(
                        "{LEASE_OVERLAP_YIELD_SUPPRESSED_MARKER} while active lease{lease_label} {:?}{repo_suffix} held by {holder} remains live",
                        lease.glob
                    ),
                    None,
                ));
            }
            if sup.conflict_lease_ids.is_empty()
                && sup.conflict_tasks.is_empty()
                && let Some(cooldown_until_ms) = sup.zero_commit_cooldown_until_ms
                && cx.now_ms() < cooldown_until_ms
            {
                let remaining_secs = ((cooldown_until_ms - cx.now_ms()) + 999) / 1000;
                let remaining_secs = remaining_secs.max(1);
                let window_secs = WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MS / 1000;
                return Err((
                    DispatchHoldReason::LeaseOverlap,
                    format!(
                        "{WORKER_ZERO_COMMIT_YIELD_COOLDOWN_MARKER} ({remaining_secs}s remaining of {window_secs}s cooldown)"
                    ),
                    None,
                ));
            }
        }
        if let Some(ref repo) = cand.repo
            && !cand.likely_paths.is_empty()
        {
            if let Some(active_leases) = state.active_task_leases.get(repo) {
                let mut active_overlap: Option<(&str, &str, String)> = None;
                for cand_path in &cand.likely_paths {
                    for lease in active_leases {
                        if lease.task_id.as_ref().is_some() && lease.task_id == cand.task_id {
                            continue;
                        }
                        if crate::ops::leases::globs_overlap(cand_path, &lease.glob) {
                            let holder = lease.task_id.as_ref().map_or_else(
                                || "active doing/review task".to_owned(),
                                ToString::to_string,
                            );
                            if lease.claimed_this_call {
                                return Err((
                                    DispatchHoldReason::LeaseOverlap,
                                    format!(
                                        "path {cand_path:?} overlaps active lease {:?} held by {holder}",
                                        lease.glob
                                    ),
                                    None,
                                ));
                            }
                            if active_overlap.is_none() {
                                active_overlap =
                                    Some((cand_path.as_str(), lease.glob.as_str(), holder));
                            }
                        }
                    }
                }
                if let Some((cand_path, active_glob, holder)) = active_overlap {
                    let waited_ms = first_lease_overlap_hold_at
                        .map(|first_at| cx.now_ms().saturating_sub(first_at));
                    if is_hot_file_priority(cand)
                        && let Some(waited) = waited_ms
                        && waited >= LEASE_OVERLAP_AGE_OUT_MS
                    {
                        aged_out = Some(LeaseOverlapAgedOut {
                            waited_ms: waited,
                            path: cand_path.to_owned(),
                            active_glob: active_glob.to_owned(),
                            holder,
                        });
                    } else {
                        return Err((
                            DispatchHoldReason::LeaseOverlap,
                            format!(
                                "path {cand_path:?} overlaps active lease {active_glob:?} held by {holder}"
                            ),
                            None,
                        ));
                    }
                }
            }
            if let Some(reserved) = reserved_hot_paths.get(repo) {
                for cand_path in &cand.likely_paths {
                    for (reserved_glob, waiter_task) in reserved {
                        if waiter_task.as_ref().is_some() && waiter_task == &cand.task_id {
                            continue;
                        }
                        if crate::ops::leases::globs_overlap(cand_path, reserved_glob) {
                            let waiter = waiter_task.as_ref().map_or_else(
                                || "higher-ranked waiting task".to_owned(),
                                ToString::to_string,
                            );
                            return Err((
                                DispatchHoldReason::LeaseOverlap,
                                format!(
                                    "path {cand_path:?} {LEASE_OVERLAP_RESERVED_MARKER} {waiter} (reserved path {reserved_glob:?})"
                                ),
                                None,
                            ));
                        }
                    }
                }
            }
        }
    }

    // Judge concurrency caps (`JUDGES_AT_ONCE = 2` per board; `HOME_VERDICTS_AT_ONCE = 2`
    // across all off-autopilot boards).
    if is_judge_kind(cand.kind) {
        let board_judges = state
            .active_judges_by_board
            .get(&board.slug)
            .copied()
            .unwrap_or(0);
        if board_judges >= JUDGES_AT_ONCE {
            return Err((
                DispatchHoldReason::JudgeCap,
                format!(
                    "board {} at judge cap ({board_judges}/{JUDGES_AT_ONCE})",
                    board.slug
                ),
                None,
            ));
        }
        if cand.kind == RunKind::Verdict
            && !board.autopilot
            && state.off_autopilot_verdicts >= HOME_VERDICTS_AT_ONCE
        {
            return Err((
                DispatchHoldReason::JudgeCap,
                format!(
                    "off-autopilot verdict cap reached ({}/{HOME_VERDICTS_AT_ONCE})",
                    state.off_autopilot_verdicts
                ),
                None,
            ));
        }
    }

    // Fleet-wide `conflict_keys` capacity (exact match first, then glob overlap against
    // active derived path keys of other running workers in the same repo).
    for spec in &cand.conflict_keys {
        if let Some(&(holders, existing_max)) = state.conflict_locks.get(&spec.key) {
            let effective_max = existing_max.min(spec.max);
            if holders >= effective_max {
                return Err((
                    DispatchHoldReason::ConflictKey,
                    format!(
                        "conflict key {:?} at capacity ({holders}/{effective_max})",
                        spec.key
                    ),
                    Some(spec.key.clone()),
                ));
            }
        }
    }
    if cand.kind == RunKind::Worker
        && let Some(ref repo) = cand.repo
        && !cand.likely_paths.is_empty()
    {
        let mut best_overlap: Option<(&str, &str, u32, u32)> = None;
        for (active_key, &(holders, existing_max)) in &state.conflict_locks {
            if holders < existing_max {
                continue;
            }
            let Some((lock_repo, lock_path)) = parse_derived_path_conflict_key(active_key) else {
                continue;
            };
            if lock_repo != repo.as_str() {
                continue;
            }
            for cand_path in &cand.likely_paths {
                if is_scoped_glob_for_scheduling(cand_path)
                    && crate::ops::leases::globs_overlap(cand_path, lock_path)
                {
                    let replace = best_overlap
                        .is_none_or(|(prev_key, _, _, _)| active_key.as_str() < prev_key);
                    if replace {
                        best_overlap = Some((
                            active_key.as_str(),
                            cand_path.as_str(),
                            holders,
                            existing_max,
                        ));
                    }
                    break;
                }
            }
        }
        if let Some((active_key, cand_path, holders, existing_max)) = best_overlap {
            return Err((
                DispatchHoldReason::ConflictKey,
                format!(
                    "path {cand_path:?} overlaps active worker conflict key {active_key:?} ({holders}/{existing_max})"
                ),
                Some(active_key.to_owned()),
            ));
        }
    }

    Ok(aged_out)
}

fn toleration_matches(tol: &TaintToleration, taint: &Taint) -> bool {
    if tol.key != taint.key {
        return false;
    }
    if let Some(effect) = tol.effect
        && effect != taint.effect
    {
        return false;
    }
    if let Some(ref val) = tol.value
        && taint.value.as_deref() != Some(val.as_str())
    {
        return false;
    }
    true
}

pub(crate) fn is_tolerated(taint: &Taint, tolerations: &[TaintToleration]) -> bool {
    tolerations.iter().any(|tol| toleration_matches(tol, taint))
}

/// Whether a device can run a `needs_local_repo` candidate without already having its repo
/// warm in `repos`: requires BOTH the opt-in `"git:cloneable"` capability AND the explicit
/// `"git-clone-on-demand-v1"` protocol feature proving the daemon implements on-demand cloning.
pub(crate) fn supports_on_demand_clone(
    capabilities: &[String],
    protocol_features: &[String],
) -> bool {
    capabilities.iter().any(|c| c == GIT_CLONE_CAPABILITY)
        && protocol_features
            .iter()
            .any(|f| f == GIT_CLONE_ON_DEMAND_FEATURE)
}

/// Stage 3 — Kubernetes-style predicates (taints, capabilities, runner, repo).
/// Returns the selected runner name on match.
fn filter_candidate(
    cand: &Candidate,
    device_name: &DeviceName,
    taints: &[Taint],
    capabilities: &[String],
    runners: &[String],
    repos: &[String],
    protocol_features: &[String],
) -> std::result::Result<String, (DispatchHoldReason, String)> {
    // 1. Hard `NoSchedule` taints.
    for taint in taints {
        if taint.effect == TaintEffect::NoSchedule && !is_tolerated(taint, &cand.tolerations) {
            let label = match &taint.value {
                Some(v) => format!("{}={v}:NoSchedule", taint.key),
                None => format!("{}:NoSchedule", taint.key),
            };
            return Err((
                DispatchHoldReason::Taint,
                format!("device taint {label} not tolerated"),
            ));
        }
    }

    // 2. Hard capability predicates (`requires`).
    for req_cap in &cand.requires {
        if !board_proto::device_has_capability(device_name, capabilities, req_cap) {
            return Err((
                DispatchHoldReason::Requires,
                format!("device lacks required capability {req_cap:?}"),
            ));
        }
    }

    // 3. Runner match.
    let chosen_runner = match cand.kind {
        RunKind::Merge | RunKind::Housekeeping => {
            if runners.iter().any(|r| r == "deterministic") {
                "deterministic".to_owned()
            } else {
                return Err((
                    DispatchHoldReason::Runner,
                    "candidate requires runner \"deterministic\"".to_owned(),
                ));
            }
        }
        RunKind::Command => {
            let want = cand.preferred_runner.as_deref().unwrap_or("deterministic");
            if runners.iter().any(|r| r == want) {
                want.to_owned()
            } else {
                return Err((
                    DispatchHoldReason::Runner,
                    format!("command run requires runner {want:?}"),
                ));
            }
        }
        RunKind::Worker
        | RunKind::Review
        | RunKind::Verdict
        | RunKind::Triage
        | RunKind::Goal
        | RunKind::Curate => {
            if let Some(ref pref) = cand.preferred_runner
                && runners.iter().any(|r| r == pref)
            {
                pref.clone()
            } else if let Some(runner) = runners
                .iter()
                .find(|r| board_proto::is_llm_runner(r, capabilities))
            {
                runner.clone()
            } else {
                return Err((
                    DispatchHoldReason::Runner,
                    "LLM run requires an LLM-capable runner".to_owned(),
                ));
            }
        }
        RunKind::Interactive | RunKind::Unknown => {
            return Err((
                DispatchHoldReason::Runner,
                "unsupported run kind".to_owned(),
            ));
        }
    };

    // 4. Repo availability for runs needing a local checkout.
    if cand.needs_local_repo
        && let Some(ref repo) = cand.repo
    {
        let has_warm = repos.iter().any(|r| r == repo);
        let can_clone = supports_on_demand_clone(capabilities, protocol_features);
        if !has_warm && !can_clone {
            let detail = if capabilities.iter().any(|c| c == GIT_CLONE_CAPABILITY) {
                format!(
                    "device lacks repo {repo:?} (advertises {GIT_CLONE_CAPABILITY:?} without protocol feature {GIT_CLONE_ON_DEMAND_FEATURE:?})"
                )
            } else {
                format!("device lacks repo {repo:?} and on-demand clone support")
            };
            return Err((DispatchHoldReason::Repo, detail));
        }
    }

    Ok(chosen_runner)
}

pub(crate) fn kind_factor(kind: RunKind) -> f64 {
    match kind {
        RunKind::Merge => 1.00,
        RunKind::Housekeeping => 0.95,
        RunKind::Review => 0.80,
        RunKind::Verdict => 0.65,
        RunKind::Triage => 0.60,
        RunKind::Command => 0.55,
        RunKind::Worker => 0.40,
        RunKind::Curate => 0.35,
        RunKind::Goal => 0.20,
        RunKind::Interactive | RunKind::Unknown => 0.0,
    }
}

pub(crate) fn weight_label(weight: ResourceWeight) -> &'static str {
    match weight {
        ResourceWeight::Light => "light",
        ResourceWeight::Standard => "standard",
        ResourceWeight::Heavy => "heavy",
        ResourceWeight::Unknown => "standard",
    }
}

/// Pure inputs for [`score_candidate_base`], shared between live dispatch and offline replay.
pub(crate) struct ScoreInputs<'a> {
    pub now_ms: i64,
    pub kind: RunKind,
    pub expedited: bool,
    pub priority: Priority,
    pub rank: Option<u32>,
    pub ready_at_ms: i64,
    pub size: Option<TaskSize>,
    pub report_count: u32,
    pub blocker_fanout: u32,
    pub weight_tier: ResourceWeight,
    pub repo: Option<&'a str>,
    pub tolerations: &'a [TaintToleration],
    pub affinity: Option<&'a TaskAffinity>,
    pub board_home_devices: &'a [DeviceName],
    pub board_recent_units: u64,
    pub total_recent_units: u64,
    pub device_name: &'a DeviceName,
    pub device_preference: i32,
    pub device_taints: &'a [Taint],
    pub device_repos: &'a [String],
}

/// Pure strict-economic scoring function (before backfill), shared by live dispatch and the
/// deterministic offline replay simulator so both evaluate identical bands, WSJF, and caps.
///
/// Strict non-overlapping hierarchy:
/// 1. `kind` band (`Merge > Housekeeping > Review > Verdict > Triage > Command > Worker > Curate > Goal`)
/// 2. `priority` band (`P1 = 10_000 > P2 = 5_000 > P3 = 0`, using `effective_priority`)
/// 3. Frontier `rank` (`1..=20 => 2_500 - 100*r`, `>20 => 300 + 200/(1+0.1*(r-20))`) strictly above
///    unranked WSJF (`[0..=100]` from `impact / size_weight`, `report_count`, `blocker_fanout`)
/// 4. Tie-breakers within the same band: `age` strictly capped at `<= 8.0` (from `ready_at`),
///    `fair_share`, `locality`, `device_pref`, and `backfill`.
pub(crate) fn score_candidate_base(
    input: &ScoreInputs<'_>,
    w: &SchedulerWeights,
) -> ScoreBreakdown {
    // 1. Kind band (finish WIP before starting new work).
    let kind = w.w_kind * 5_000.0 * kind_factor(input.kind);

    // 2. Strict non-overlapping priority band (`expedited P1..P3 > P1 > P2 > P3`, never inverted
    //    by age/fair-share and strictly inside the inter-kind band gap). `Worker` uses uniform
    //    5_000-point priority bands across both normal and expedited levels (still strictly
    //    inside the 75_000-point `Worker -> Command` gap, 37_500 even at `w_kind = 50`) so
    //    `rank` (`0..=2_500`) + `WORKER_REWORK_BOOST` (`2_450`) can never invert any priority
    //    or expedited band.
    let priority = if input.expedited {
        if input.kind == RunKind::Worker {
            match input.priority {
                Priority::P1 => 25_000.0,
                Priority::P2 => 20_000.0,
                Priority::P3 => 15_000.0,
            }
        } else {
            match input.priority {
                Priority::P1 => 20_000.0,
                Priority::P2 => 17_000.0,
                Priority::P3 => 14_000.0,
            }
        }
    } else {
        match input.priority {
            Priority::P1 => 10_000.0,
            Priority::P2 => 5_000.0,
            Priority::P3 => 0.0,
        }
    };

    // 3. Explicit Frontier rank primary inside each priority band; deterministic WSJF among
    //    unranked tasks (`<= 100.0`, strictly below any ranked task `> 300.0`).
    let rank = match input.rank {
        Some(0) => 2_500.0,
        Some(r) if r <= 20 => 2_500.0 - 100.0 * f64::from(r),
        Some(r) => 300.0 + 200.0 / (1.0 + 0.1 * f64::from(r - 20)),
        None => match input.kind {
            RunKind::Worker => {
                let size_weight = input.size.map_or(3.0, TaskSize::weight);
                let report_bonus = (6.0 * (1.0 + f64::from(input.report_count)).ln()).min(30.0);
                let fanout_bonus = 5.0 * f64::from(input.blocker_fanout.min(8));
                let impact = 10.0 + report_bonus + fanout_bonus;
                (3.0 * impact / size_weight).min(100.0)
            }
            RunKind::Verdict | RunKind::Triage => {
                (10.0 * (1.0 + f64::from(input.report_count)).ln()).min(100.0)
            }
            _ => 0.0,
        },
    };

    // 4. Anti-starvation age tie-breaker from `ready_at`, strictly capped at `<= W_AGE_MAX` (8.0)
    //    so age can never invert priority OR explicit Frontier rank.
    let age_ms = input.now_ms.saturating_sub(input.ready_at_ms).max(0);
    let age_hours = (age_ms as f64) / 3_600_000.0;
    let age_norm = ((1.0 + age_hours).ln() / (1.0 + 168.0_f64).ln()).min(1.0);
    let age = (w.w_age.min(W_AGE_MAX) * age_norm).min(W_AGE_MAX);

    // 5. Fair-share penalty proportional to board's share of recent 24h consumption.
    let fair_share = if input.total_recent_units == 0 {
        0.0
    } else {
        let share = (input.board_recent_units as f64) / (input.total_recent_units as f64);
        -w.w_fair * share
    };

    // 6. Warm-repo locality bonus.
    let locality = match input.repo {
        Some(repo) if input.device_repos.iter().any(|r| r == repo) => {
            let mult = if input.affinity.is_some_and(|a| a.prefer_warm_repo) {
                1.25
            } else {
                1.0
            };
            w.w_loc * mult
        }
        _ => 0.0,
    };

    // 7. Device preference, task affinity, ordered `board.home_devices`, and
    //    `PreferNoSchedule` soft taint penalty.
    let mut pref = (f64::from(input.device_preference) * 0.05).clamp(-10.0, 10.0);
    if let Some(aff) = input.affinity {
        if aff.prefer_device.as_ref() == Some(input.device_name) {
            pref += 6.0;
        } else if let Some(idx) = aff
            .preferred_devices
            .iter()
            .position(|d| d == input.device_name)
        {
            pref += 4.0 / (1.0 + idx as f64);
        }
    }
    if let Some(idx) = input
        .board_home_devices
        .iter()
        .position(|d| d == input.device_name)
    {
        pref += 3.0 / (1.0 + idx as f64);
    }
    let cand_weight = weight_label(input.weight_tier);
    for taint in input.device_taints {
        if taint.effect != TaintEffect::PreferNoSchedule {
            continue;
        }
        if is_tolerated(taint, input.tolerations) {
            continue;
        }
        // `weight=<tier>:PreferNoSchedule` applies only when the candidate matches `<tier>`.
        if taint.key == "weight"
            && let Some(ref val) = taint.value
            && val != cand_weight
        {
            continue;
        }
        pref -= 10.0;
    }
    let device_pref = w.w_pref * pref;

    ScoreBreakdown {
        kind,
        priority,
        rank,
        age,
        fair_share,
        locality,
        device_pref,
        backfill: 0.0,
    }
}

/// Stage 4 — Multifactor scoring (before backfill).
#[allow(clippy::too_many_arguments)]
fn compute_base_score(
    cx: &Ctx<'_>,
    cand: &Candidate,
    board: &Board,
    device: &DeviceEntry,
    taints: &[Taint],
    repos: &[String],
    state: &SchedulerState,
    w: &SchedulerWeights,
) -> ScoreBreakdown {
    let board_recent_units = state
        .recent_board_units
        .get(&cand.board)
        .copied()
        .unwrap_or(0);
    let mut breakdown = score_candidate_base(
        &ScoreInputs {
            now_ms: cx.now_ms(),
            kind: cand.kind,
            expedited: cand.expedited,
            priority: cand.priority,
            rank: cand.rank,
            ready_at_ms: cand.ready_at.timestamp_millis(),
            size: cand.size,
            report_count: cand.report_count,
            blocker_fanout: cand.blocker_fanout,
            weight_tier: cand.weight_tier,
            repo: cand.repo.as_deref(),
            tolerations: &cand.tolerations,
            affinity: cand.affinity.as_ref(),
            board_home_devices: &board.home_devices,
            board_recent_units,
            total_recent_units: state.total_recent_units,
            device_name: &device.name,
            device_preference: device.preference,
            device_taints: taints,
            device_repos: repos,
        },
        w,
    );
    if cand.kind == RunKind::Worker && cand.rework {
        breakdown.rank += WORKER_REWORK_BOOST;
    }
    breakdown
}

/// Computes the eligibility timestamp (`runs.ready_at`) persisted at lease time for
/// `ready_to_leased_secs` telemetry.
fn persisted_ready_at_ms(cx: &Ctx<'_>, cand: &Candidate, now: i64) -> Result<Option<i64>> {
    let cand_ready_ms = cand.ready_at.timestamp_millis().min(now);
    let ready_ms = match cand.kind {
        // Board-level `Curate` runs carry `task_id = None` and use `last_succeeded_ms` as an
        // age tie-breaker rather than a queue-eligibility timestamp.
        RunKind::Curate => return Ok(None),
        RunKind::Worker => {
            let derived = cand
                .task_id
                .as_ref()
                .map(|tid| {
                    crate::ops::runs::last_ready_ms_for_run(cx, tid, RunKind::Worker, now, None)
                })
                .transpose()?
                .flatten();
            if cand.rework {
                derived.unwrap_or(cand_ready_ms)
            } else {
                derived.map_or(cand_ready_ms, |d| d.max(cand_ready_ms))
            }
        }
        RunKind::Review | RunKind::Merge if !cand.is_after_merge => cand
            .task_id
            .as_ref()
            .map(|tid| crate::ops::runs::last_ready_ms_for_run(cx, tid, cand.kind, now, None))
            .transpose()?
            .flatten()
            .unwrap_or(cand_ready_ms),
        RunKind::Review
        | RunKind::Merge
        | RunKind::Verdict
        | RunKind::Triage
        | RunKind::Goal
        | RunKind::Housekeeping
        | RunKind::Command
        | RunKind::Interactive
        | RunKind::Unknown => cand_ready_ms,
    };
    Ok(Some(ready_ms.min(now)))
}

/// Stage 5 — Atomic Grant: inserts or updates the `Run` in `leased` state, acquires all
/// `conflict_locks`, and emits a Trail Rule event with score breakdown and cause.
#[allow(clippy::too_many_arguments)]
fn grant_candidate(
    cx: &mut Ctx<'_>,
    actor: &str,
    device: &DeviceName,
    cand: &Candidate,
    chosen_runner: &str,
    breakdown: ScoreBreakdown,
    policy: &SchedulerPolicy,
    aged_out: Option<&LeaseOverlapAgedOut>,
    spillover: Option<&[TierSpilloverPeer]>,
) -> Result<(ClaimedRun, i64)> {
    let now = cx.now_ms();
    let lease_expires_at = expires(cx, crate::ops::policy::effective_lease_ms(cx, policy));
    let score = breakdown.total();
    let policy_version = policy.version.as_str();
    let run_ready_at = persisted_ready_at_ms(cx, cand, now)?;

    let (run_id, event_type, cleared_agent) =
        if let Some((ref existing_id, expected_state)) = cand.existing_run {
            let expected_str = enum_str(&expected_state);
            // Clear any cross-device `dispatch:<other>` agent_id before reassigning device so the
            // run never violates the device/dispatch-agent invariant.
            let existing_agent: Option<String> = cx
                .db
                .prepare_cached("SELECT agent_id FROM runs WHERE id = ?1 AND state = ?2")?
                .query_row(params![existing_id.as_str(), &expected_str], |r| r.get(0))
                .optional()?
                .flatten();
            let clear_agent = existing_agent
                .as_deref()
                .and_then(|s| s.parse::<AgentId>().ok())
                .and_then(|a| a.dispatch_device())
                .is_some_and(|d| d != *device);
            let updated = cx.db.execute(
                "UPDATE runs SET state = 'leased', device = ?2, runner = ?3, \
             agent_id = CASE WHEN ?4 THEN NULL ELSE agent_id END, \
             lease_expires_at = ?5, policy_version = ?6, title = ?7, \
             task_id = COALESCE(?8, task_id), reason = NULL, \
             ready_at = COALESCE(ready_at, ?11), updated_at = ?9 \
             WHERE id = ?1 AND state = ?10",
                params![
                    existing_id.as_str(),
                    device.as_str(),
                    chosen_runner,
                    clear_agent,
                    lease_expires_at,
                    policy_version,
                    cand.title,
                    cand.task_id.as_ref().map(TaskId::as_str),
                    now,
                    &expected_str,
                    run_ready_at,
                ],
            )?;
            if updated == 0 {
                return Err(crate::error::refused(
                    format!("run {existing_id} (expected {expected_str}) was already claimed"),
                    "retry POST /v1/dispatch/claim",
                ));
            }
            if !clear_agent
                && let Some(ref agent_raw) = existing_agent
                && let Ok(agent_id) = agent_raw.parse::<AgentId>()
            {
                crate::ops::runs::absorb_auto_interactive_runs(cx, existing_id, &agent_id)?;
            }
            (existing_id.clone(), EventType::RunUpdated, clear_agent)
        } else {
            let id = new_run_id(cx)?;
            cx.db.execute(
                "INSERT INTO runs ( \
                 id, task_id, board, kind, origin, device, runner, agent_id, state, \
                 lease_expires_at, worktree_branch, cwd, title, attach_hint, cost_units, \
                 policy_version, ready_at, created_at, started_at, ended_at, updated_at \
             ) VALUES ( \
                 ?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, 'leased', \
                 ?8, NULL, NULL, ?9, NULL, ?10, \
                 ?11, ?13, ?12, NULL, NULL, ?12 \
             )",
                params![
                    id.as_str(),
                    cand.task_id.as_ref().map(TaskId::as_str),
                    cand.board.as_str(),
                    enum_str(&cand.kind),
                    enum_str(&RunOrigin::Managed),
                    device.as_str(),
                    chosen_runner,
                    lease_expires_at,
                    cand.title,
                    cand.cost_units,
                    policy_version,
                    now,
                    run_ready_at,
                ],
            )?;
            (id, EventType::RunCreated, false)
        };

    let acquired = acquire_conflict_locks(cx, &run_id, &cand.conflict_keys)?;
    if cand.kind == RunKind::Merge && cand.tasks.len() > 1 {
        crate::ops::runs::cancel_superseded_waiting_merge_runs(cx, &run_id, &cand.tasks, actor)?;
    }

    let mut payload = serde_json::json!({
        "run_id": run_id,
        "kind": cand.kind,
        "origin": RunOrigin::Managed,
        "device": device,
        "runner": chosen_runner,
        "state": RunState::Leased,
        "cost_units": cand.cost_units,
        "lease_expires_at": ts(lease_expires_at),
        "policy_version": policy_version,
        "cause": "dispatch_claim",
        "score": score,
        "score_breakdown": breakdown,
    });
    if let Some((_, expected_state)) = cand.existing_run {
        payload["from"] = serde_json::json!(expected_state);
        payload["to"] = serde_json::json!(RunState::Leased);
        let mut fields = vec!["state", "device", "runner"];
        if cleared_agent {
            fields.push("agent_id");
        }
        payload["fields"] = serde_json::json!(fields);
    }
    if !acquired.is_empty() {
        payload["conflict_keys"] = serde_json::json!(acquired);
    }
    if !cand.tasks.is_empty() {
        payload["tasks"] = serde_json::json!(cand.tasks);
    }
    if cand.expedited {
        payload["expedited"] = serde_json::json!(true);
    }
    if cand.rework {
        payload["rework"] = serde_json::json!(true);
    }
    if let Some(promo) = cand.wip_age_promotion {
        payload["wip_age_promotion"] = serde_json::json!({
            "from": promo.from,
            "to": promo.to,
            "wip_since": ts(promo.wip_since_ms),
            "wip_age_ms": promo.wip_age_ms,
        });
    }
    if let Some(ref action) = cand.housekeeping_action {
        payload["housekeeping_action"] = serde_json::json!(action);
    }
    if let Some(aged) = aged_out {
        payload["lease_overlap_aged_out"] = serde_json::json!({
            "waited_ms": aged.waited_ms,
            "path": aged.path,
            "active_glob": aged.active_glob,
            "holder": aged.holder,
        });
    }
    if let Some(peers) = spillover {
        let entries: Vec<serde_json::Value> = peers
            .iter()
            .map(|p| {
                let mut obj = serde_json::json!({
                    "device": p.device,
                    "tier": p.tier.to_string(),
                    "reason": p.reason,
                    "effective_free": p.effective_free,
                });
                if let Some(ref mem) = p.memory {
                    obj["free_pct"] = serde_json::json!(mem.free_pct);
                    obj["avail_gib"] = serde_json::json!(mem.avail_gib);
                    obj["pressure_level"] = serde_json::json!(mem.pressure_level);
                    obj["gate_tripped"] = serde_json::json!(mem.gate_tripped);
                    if let Some(some) = mem.psi_some_avg10 {
                        obj["psi_some_avg10"] = serde_json::json!(some);
                    }
                    if let Some(full) = mem.psi_full_avg10 {
                        obj["psi_full_avg10"] = serde_json::json!(full);
                    }
                }
                obj
            })
            .collect();
        payload["tier_spillover"] = serde_json::json!(entries);
    }
    let event_seq = cx.emit(
        Some(&cand.board),
        actor,
        event_type,
        cand.task_id.as_ref(),
        payload,
    )?;

    let run = get_run(cx, &run_id)?;
    Ok((
        ClaimedRun {
            run,
            board: cand.board.clone(),
            task_id: cand.task_id.clone(),
            tasks: cand.tasks.clone(),
            score,
            score_breakdown: breakdown,
            conflict_keys: cand.conflict_keys.clone(),
            housekeeping_action: cand.housekeeping_action.clone(),
            repo: cand.repo.clone(),
        },
        event_seq,
    ))
}

#[cfg(test)]
mod path_token_tests {
    use super::{
        ConflictKeySpec, DeviceName, MAX_DERIVED_PATH_CONFLICT_KEYS, Priority, ResourceWeight,
        Taint, TaintEffect, TaskAffinity, TaskId, WIP_AGE_PROMOTE_P1_MS, WIP_AGE_PROMOTE_P2_MS,
        WipAgePromotion, apply_wip_age_promotion, candidate_tier, derive_worker_path_conflict_keys,
        extract_referenced_task_ids_and_lease_ids, extract_task_text_paths, is_lease_yield_note,
        is_plausible_path_token, is_scoped_glob_for_scheduling, static_dir_depth,
    };

    #[test]
    fn rejects_broad_dirs_leading_wildcards_and_markdown_bold() {
        for bad in [
            "infra/",
            "`infra/`",
            "crates/",
            "docs/",
            "gemini/",
            "infra/**",
            "infra/*",
            "crates/**",
            "crates/*.rs",
            "**/models--*",
            "*/Cargo.toml",
            "**1.55/day**",
            "(**1.55/day**),",
            "**1.55/day",
            "1.55/day**",
            "infra/ansible/foo**",
            "infra/ansible/a**b.yml",
            "infra/ansible/a**b/",
            "infra/ansible/foo**/",
            "infra/test_?.py",
            "infra//ansible/",
            "a/b//c.rs",
            "*infra/ansible/foo.yml",
        ] {
            assert_eq!(
                is_plausible_path_token(bad),
                None,
                "token {bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn accepts_exact_files_and_scoped_multi_segment_globs() {
        for (raw, expected) in [
            ("docs/networking.md", "docs/networking.md"),
            (
                "./crates/board-server/src/ops/dispatch.rs:42-50",
                "crates/board-server/src/ops/dispatch.rs",
            ),
            (
                "**`crates/board/src/daemon.rs`**",
                "crates/board/src/daemon.rs",
            ),
            ("crates/board/src/daemon.rs**", "crates/board/src/daemon.rs"),
            ("infra/ansible/site.yml?", "infra/ansible/site.yml"),
            (
                "`infra/github-runners/image/job-started.sh`.",
                "infra/github-runners/image/job-started.sh",
            ),
            (
                "`infra/github-runners/image/job-started.sh`?",
                "infra/github-runners/image/job-started.sh",
            ),
            (
                "(infra/github-runners/image/job-started.sh).",
                "infra/github-runners/image/job-started.sh",
            ),
            ("infra/ansible/", "infra/ansible/**"),
            ("crates/board-server/", "crates/board-server/**"),
            ("infra/ansible/*.yml", "infra/ansible/*.yml"),
            ("infra/ansible/**/*.yml", "infra/ansible/**/*.yml"),
            ("infra/ansible/test_?.py", "infra/ansible/test_?.py"),
        ] {
            assert_eq!(
                is_plausible_path_token(raw).as_deref(),
                Some(expected),
                "token {raw:?} should extract {expected:?}"
            );
        }
    }

    #[test]
    fn static_dir_depth_and_scheduling_scope() {
        assert_eq!(static_dir_depth("**"), 0);
        assert_eq!(static_dir_depth("**/models--*"), 0);
        assert_eq!(static_dir_depth("infra/**"), 1);
        assert_eq!(static_dir_depth("crates/*.rs"), 1);
        assert_eq!(static_dir_depth("infra/ansible/**"), 2);
        assert_eq!(static_dir_depth("crates/board-server/src/*.rs"), 3);

        assert!(is_scoped_glob_for_scheduling("AGENTS.md"));
        assert!(is_scoped_glob_for_scheduling("docs/networking.md"));
        assert!(is_scoped_glob_for_scheduling("infra/ansible/**"));
        assert!(!is_scoped_glob_for_scheduling("**"));
        assert!(!is_scoped_glob_for_scheduling("**/models--*"));
        assert!(!is_scoped_glob_for_scheduling("infra/**"));
        assert!(!is_scoped_glob_for_scheduling("crates/*"));
    }

    #[test]
    fn wip_age_promotion_escalates_at_24h_and_48h_without_demoting() {
        let opened = 1_700_000_000_000_i64;
        // Unstarted / no WIP timestamp -> never promoted.
        assert_eq!(
            apply_wip_age_promotion(Priority::P3, None, opened + WIP_AGE_PROMOTE_P1_MS * 3),
            (Priority::P3, None)
        );
        // Under 24h -> stays at base priority.
        assert_eq!(
            apply_wip_age_promotion(
                Priority::P3,
                Some(opened),
                opened + WIP_AGE_PROMOTE_P2_MS - 1
            ),
            (Priority::P3, None)
        );
        // At 24h -> P3 promotes to P2; P2 and P1 stay unchanged.
        assert_eq!(
            apply_wip_age_promotion(Priority::P3, Some(opened), opened + WIP_AGE_PROMOTE_P2_MS),
            (
                Priority::P2,
                Some(WipAgePromotion {
                    from: Priority::P3,
                    to: Priority::P2,
                    wip_since_ms: opened,
                    wip_age_ms: WIP_AGE_PROMOTE_P2_MS,
                })
            )
        );
        assert_eq!(
            apply_wip_age_promotion(Priority::P2, Some(opened), opened + WIP_AGE_PROMOTE_P2_MS),
            (Priority::P2, None)
        );
        assert_eq!(
            apply_wip_age_promotion(Priority::P1, Some(opened), opened + WIP_AGE_PROMOTE_P2_MS),
            (Priority::P1, None)
        );
        // At 48h -> P3 and P2 both promote to P1; P1 stays P1 with no redundant promotion record.
        assert_eq!(
            apply_wip_age_promotion(Priority::P3, Some(opened), opened + WIP_AGE_PROMOTE_P1_MS),
            (
                Priority::P1,
                Some(WipAgePromotion {
                    from: Priority::P3,
                    to: Priority::P1,
                    wip_since_ms: opened,
                    wip_age_ms: WIP_AGE_PROMOTE_P1_MS,
                })
            )
        );
        assert_eq!(
            apply_wip_age_promotion(Priority::P2, Some(opened), opened + WIP_AGE_PROMOTE_P1_MS),
            (
                Priority::P1,
                Some(WipAgePromotion {
                    from: Priority::P2,
                    to: Priority::P1,
                    wip_since_ms: opened,
                    wip_age_ms: WIP_AGE_PROMOTE_P1_MS,
                })
            )
        );
        assert_eq!(
            apply_wip_age_promotion(Priority::P1, Some(opened), opened + WIP_AGE_PROMOTE_P1_MS),
            (Priority::P1, None)
        );
    }

    #[test]
    fn extracts_paths_from_title_body_acceptance_with_markdown_links_and_cap() {
        let paths = extract_task_text_paths(
            "Fix `crates/board-server/src/ops/dispatch.rs`:42 overlap",
            "See [daemon.rs](crates/board/src/daemon.rs#L10-L20), \
             `infra/vault/config.hcl`,`deploy/ci/Dockerfile`, --file=web/src/app.ts, \
             ignore https://github.com/syz51/agent-board/blob/main/crates/ignored.rs \
             and [PR](https://github.com/syz51/agent-board/pull/99) and `infra/**`.",
            "Ensure `crates/board-server/src/tests/dispatch.rs` and \
             `crates/board-server/src/ops/dispatch.rs` pass.",
            MAX_DERIVED_PATH_CONFLICT_KEYS,
        );
        assert_eq!(
            paths,
            vec![
                "crates/board-server/src/ops/dispatch.rs",
                "crates/board/src/daemon.rs",
                "infra/vault/config.hcl",
                "deploy/ci/Dockerfile",
                "web/src/app.ts",
                "crates/board-server/src/tests/dispatch.rs",
            ]
        );

        // Derived path conflict keys respect explicit_conflict_keys and cap at 16.
        let many_paths = (0..25)
            .map(|i| format!("crates/mod_{i}/src/file_{i}.rs"))
            .collect::<Vec<_>>()
            .join(" ");
        let derived = derive_worker_path_conflict_keys(
            Some("github.com/example/app"),
            &[],
            "Title crates/top/src/a.rs",
            &many_paths,
            "Accept crates/top/src/a.rs",
        );
        assert_eq!(derived.len(), MAX_DERIVED_PATH_CONFLICT_KEYS);
        assert_eq!(
            derived[0],
            ConflictKeySpec {
                key: "repo:github.com/example/app:path:crates/top/src/a.rs".to_owned(),
                max: 1,
            }
        );

        // Non-empty explicit conflict_keys disables auto-derivation.
        let explicit = vec![ConflictKeySpec {
            key: "deploy:lock".to_owned(),
            max: 1,
        }];
        assert!(
            derive_worker_path_conflict_keys(
                Some("github.com/example/app"),
                &explicit,
                "Fix crates/board-server/src/ops/dispatch.rs",
                "",
                "",
            )
            .is_empty()
        );
    }

    #[test]
    fn lease_yield_note_detection_and_reference_extraction() {
        assert!(is_lease_yield_note(
            "Yielding back to open: earlier lease #42 held by agent-board-1030 overlaps."
        ));
        assert!(is_lease_yield_note("Hit lease_overlap with vps-456"));
        assert!(is_lease_yield_note(
            "Returning to open due to active lease #142 for demo-697."
        ));
        assert!(is_lease_yield_note(
            "Blocked by lease #142 on github.com/example/papers src/main.rs."
        ));
        assert!(is_lease_yield_note(
            "Releasing task: demo-697's lease on src/main.rs."
        ));
        assert!(!is_lease_yield_note(
            "Opened draft PR #42 after running cargo test."
        ));
        assert!(!is_lease_yield_note(
            "Document lease TTL defaults in README.md"
        ));

        let self_id: TaskId = "agent-board-1035".parse().unwrap();
        let (tasks, leases) = extract_referenced_task_ids_and_lease_ids(
            "Reopening agent-board-1035: yielding to `agent-board-1030` (lease #42, PR #99) and vps-456.",
            &self_id,
        );
        assert_eq!(
            tasks,
            vec![
                "agent-board-1030".parse::<TaskId>().unwrap(),
                "vps-456".parse::<TaskId>().unwrap(),
            ]
        );
        assert_eq!(leases, vec![42]);

        let self_demo: TaskId = "demo-543".parse().unwrap();
        let (demo_tasks, demo_leases) = extract_referenced_task_ids_and_lease_ids(
            "Returning to open: demo-697's leases #142, #143 on papers/src/main.rs.",
            &self_demo,
        );
        assert_eq!(demo_tasks, vec!["demo-697".parse::<TaskId>().unwrap()]);
        assert_eq!(demo_leases, vec![142, 143]);

        // Slash-separated lists, bounded ranges, and `and` conjunctions from real worker notes.
        let self_fh: TaskId = "fleet-hub-12".parse().unwrap();
        let (fh_tasks, fh_leases) = extract_referenced_task_ids_and_lease_ids(
            "Yielding to earlier leases held by fleet-hub-24 (doing, leases #300/#302/#303/#306/#309 on src/main.blood, README.md).",
            &self_fh,
        );
        assert_eq!(fh_tasks, vec!["fleet-hub-24".parse::<TaskId>().unwrap()]);
        assert_eq!(fh_leases, vec![300, 302, 303, 306, 309]);

        let (range_tasks, range_leases) = extract_referenced_task_ids_and_lease_ids(
            "Yielding back to open due to fleet-hub-16 leases #480-#484 and #490 (not PR #999).",
            &self_fh,
        );
        assert_eq!(range_tasks, vec!["fleet-hub-16".parse::<TaskId>().unwrap()]);
        assert_eq!(range_leases, vec![480, 481, 482, 483, 484, 490]);

        // Non-Rust extensions (.blood, .lean, .ctmpl, .jsonl) and root files (README.md, Cargo.toml).
        let extracted = extract_task_text_paths(
            "Update src/main.blood and README.md",
            "Also touch lean/ExampleProof.lean, infra/board-server/env.ctmpl, research/trial.jsonl, Cargo.toml, and ignore random.txt-like words.",
            "package.blood builds",
            32,
        );
        assert!(
            extracted.contains(&"src/main.blood".to_owned()),
            "{extracted:?}"
        );
        assert!(extracted.contains(&"README.md".to_owned()), "{extracted:?}");
        assert!(
            extracted.contains(&"lean/ExampleProof.lean".to_owned()),
            "{extracted:?}"
        );
        assert!(
            extracted.contains(&"infra/board-server/env.ctmpl".to_owned()),
            "{extracted:?}"
        );
        assert!(
            extracted.contains(&"research/trial.jsonl".to_owned()),
            "{extracted:?}"
        );
        assert!(
            extracted.contains(&"Cargo.toml".to_owned()),
            "{extracted:?}"
        );
        assert!(
            extracted.contains(&"package.blood".to_owned()),
            "{extracted:?}"
        );
    }

    #[test]
    fn candidate_tier_orders_prefer_device_soft_taints_home_devices_and_preference() {
        let air: DeviceName = "laptop-air".parse().unwrap();
        let mbp: DeviceName = "laptop-mbp".parse().unwrap();
        let pro: DeviceName = "laptop-pro".parse().unwrap();
        let heavy_taint = vec![Taint {
            key: "weight".to_owned(),
            value: Some("heavy".to_owned()),
            effect: TaintEffect::PreferNoSchedule,
        }];

        // 1. Generic board, standard task: primary tier (Air == laptop-mbp, pref=20) > Pro (pref=5).
        let air_std = candidate_tier(
            &air,
            20,
            &heavy_taint,
            &[],
            ResourceWeight::Standard,
            &[],
            None,
        );
        let mbp_std = candidate_tier(&mbp, 20, &[], &[], ResourceWeight::Standard, &[], None);
        let pro_std = candidate_tier(&pro, 5, &[], &[], ResourceWeight::Standard, &[], None);
        assert_eq!(air_std, mbp_std);
        assert!(air_std > pro_std);
        assert_eq!(format!("{pro_std}"), "tier(home=false, pref=5)");

        // 2. Pro-pinned board (`home_devices = [pro]`): Pro outranks Air/laptop-mbp.
        let home_pro = vec![pro.clone()];
        let air_home = candidate_tier(
            &air,
            20,
            &heavy_taint,
            &home_pro,
            ResourceWeight::Standard,
            &[],
            None,
        );
        let pro_home = candidate_tier(&pro, 5, &[], &home_pro, ResourceWeight::Standard, &[], None);
        assert!(pro_home > air_home);
        assert_eq!(format!("{pro_home}"), "tier(home=true, pref=5)");

        // 3. Heavy task: untainted Pro outranks heavy-soft-tainted Air even when Air is a home device.
        let home_air = vec![air.clone()];
        let air_heavy = candidate_tier(
            &air,
            20,
            &heavy_taint,
            &home_air,
            ResourceWeight::Heavy,
            &[],
            None,
        );
        let pro_heavy = candidate_tier(&pro, 5, &[], &home_air, ResourceWeight::Heavy, &[], None);
        assert!(pro_heavy > air_heavy);
        assert!(format!("{air_heavy}").contains("soft_taints=1"));

        // 4. Explicit `affinity.prefer_device` beats soft taints and higher preference.
        let aff_air = TaskAffinity {
            prefer_device: Some(air.clone()),
            preferred_devices: vec![],
            prefer_warm_repo: false,
        };
        let air_pinned = candidate_tier(
            &air,
            20,
            &heavy_taint,
            &home_pro,
            ResourceWeight::Heavy,
            &[],
            Some(&aff_air),
        );
        let pro_unpinned = candidate_tier(
            &pro,
            5,
            &[],
            &home_pro,
            ResourceWeight::Heavy,
            &[],
            Some(&aff_air),
        );
        assert!(air_pinned > pro_unpinned);
        assert!(format!("{air_pinned}").contains("prefer_device=true"));
    }
}
