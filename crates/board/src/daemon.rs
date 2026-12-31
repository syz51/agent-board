//! `board watch`: the device daemon.
//!
//! It follows the server's event stream and, on this device:
//! - dispatches each autopilot board that lists this device in `home_devices`: it holds the
//!   board's coordinator lease as `dispatch:<device>` and starts a worker thread for each
//!   next ready task while one of the board's `parallel_tasks` slots is free (see
//!   [`Worker`]). No long-lived coordinator thread holds work;
//! - starts the board's judges (review, verdict, goal and triage), merges the pull request
//!   of a task whose review passed and finishes that task (see [`judges`]);
//! - on an active board that lists this device in `home_devices` and is not on autopilot,
//!   starts verdict judges for its pending proposals, and nothing else: no lease, no
//!   worker and no other judge;
//! - wakes the owner of a blocked task when its last blocker is done, the owner of a task
//!   in `doing` when the server announces it has been away from it (`idle_doing`), and the
//!   asker when its ask is answered;
//! - does itself what an agent no device can wake would be woken for (an answer to a gone
//!   asker, an owner still away at the repeat idle notice; see [`Owed`]);
//! - never wakes a paused agent before its `paused_until`;
//! - wakes no Claude agent while a window of a fresh usage reading is at 100 percent: their
//!   wake-ups are kept and sent once at that window's reset;
//! - wakes an ended agent like an idle one while T3 still has its thread: T3 closes a
//!   session left idle, which marks its agent ended, and a message resumes the thread. One
//!   whose session closed while it waited for a usage-limit reset keeps that reset, and
//!   waits for it like a paused agent.
//!
//! Wake-ups are queued as what they are about (a task, an ask), not as text. Each flush
//! checks them again before sending: one that no longer holds drops its line. Lines
//! for a running agent are held until its `agent_state_changed` event says it stopped, at
//! most [`WAKE_HOLD_MAX`]; a paused agent's are kept until its reset. A failed send backs
//! off, and a gone thread drops its lines. A send that timed out may have been delivered:
//! a flush looks for its message in the thread a minute later, by the marker it ends with,
//! and queues its lines again, once, only when the thread never got it.
//!
//! Wake-up messages contain only board-generated text and the user's own answers.
//!
//! A board where a worker cannot be started here is retried with a growing delay until its
//! repos, home devices, autopilot switch or status change.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result};
use board_proto::{
    AddNote, Agent, AgentId, AgentRole, AgentSource, AgentState, Board, BoardSlug, BoardStatus,
    ClaimCoordinator, ClaimedRun, DeviceHeartbeat, DeviceMemorySnapshot, DeviceName,
    DispatchClaimRequest, ErrorCode, Event, EventType, JudgeKind, NewRunEvent, NoteKind,
    PushRunEvents, RUN_EVENTS_BATCH_MAX, RUN_LEASE_TTL_SECS_DEFAULT, RegisterAgent,
    RunEventKind as ProtoRunEventKind, RunId, RunKind, RunState, Runtime, StickyWake, T3ListHold,
    Task, TaskId, TaskStatus, Timestamp, UpdateRun, UpdateTask, Usage, normalize_repo,
};
use chrono::{TimeDelta, Utc};
use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::acp_runner::AcpRunner;
use crate::client::{
    Client, RelayFailure, ServerError, TaskQuery, error_code, is_transient_unavailable,
    is_unreachable,
};
use crate::config::{ArchiveConfig, Config, DispatchMode, Home};
use crate::deterministic_runner::{
    DETERMINISTIC_RUNNER_KIND, DeterministicRunner, HousekeepingOutcome, MergeOutcome,
    RealUpgradeDeployer, UpgradeDeployer, UpgradeRunOutput,
};
use crate::gh::{Gh, GhCli, PrState};
use crate::interactive_host::InteractiveHost;
use crate::local_db::{
    LocalDb, LocalRunRecord, LocalRunState, ResourceEntry, ResourceOrigin, SqliteWorktreeStore,
};
use crate::ops::Ctx;
use crate::runner::{
    CancelUnsupported, Clock, RunEvent, RunEventKind, RunHandle, RunSpec, RunTokenUsage, Runner,
    RunnerRegistry, RunnerState, RunnerStatus, SteerMessage, T3Runner, UnconfiguredRunner,
    clip_event_summary, runner_agent_source, system_clock,
};
use crate::sse::Eventsource as _;
use crate::state;
use crate::t3::{SendMode, T3, TimedOut, folder_gone};
use crate::usage::UsageSource;
use crate::worktree::WorktreeManager;

pub mod device;
pub mod device_rpc;
pub mod judges;
pub mod memory_gate;
pub mod prepack;
pub mod reachability;

mod backoffs;
mod cleanup;
mod drain;
mod llm_spawn;
mod pause;
mod pull_dispatch;
mod reconcile;
mod review_effort;
mod telemetry;
mod usage;
mod wakes;
mod watch_state;
mod workers;

use backoffs::*;
use drain::*;
use pull_dispatch::*;
use wakes::*;
use watch_state::*;
use workers::*;

pub use backoffs::{board_missing_project, missing_project_warning};
pub use drain::{RealSelfRestarter, SelfRestarter};
pub(crate) use review_effort::{
    classify_review_effort, is_security_sensitive_review, is_tier0_doc_path, is_tier0_excluded_path,
};
pub use wakes::{wake_digest, wake_marker};
pub use watch_state::{
    IdleNotice, ManagedRun, Owed, PauseInterruptState, PendingEmptyWorktreeCleanup,
    SEND_CHECK_AFTER, StoppedThread, TELEMETRY_KIND_TRANSCRIPT_ARCHIVE, TranscriptArchiveJob,
    UnsureMessage, UnsureWakes, Wake, WakeAbout, WakeQueue, WatchState, Worker, load_watch_state,
    thread_agent,
};

use reachability::{ReachabilityLoop, ServerReachability};

pub use judges::{
    JUDGE_REGISTER_WAIT, JUDGE_RETRY, JUDGE_START_RETRY, JUDGE_TASKS_AT_ONCE, JUDGES_AT_ONCE,
    JudgeRetry, JudgeRun, Merge, MergeHold, MergeHoldKind, PR_HOLD_WAIT, PR_READ_EVERY,
    REVIEW_PR_WAIT,
};

/// Wake-ups for an agent shown running are held at most this long, then sent anyway: T3
/// gives a busy thread the message as its next turn, and a thread left marked running (a
/// turn ended on an API error, an interrupt, a Codex error) must still be woken.
pub const WAKE_HOLD_MAX: TimeDelta = TimeDelta::minutes(3);
/// A wake-up not delivered this long after it was queued, or after the reset its paused
/// agent waits for, is dropped.
pub const WAKE_TTL: TimeDelta = TimeDelta::hours(1);
/// Delay before sending again after a failed send, doubled per failure up to the cap.
pub const WAKE_RETRY_FIRST: TimeDelta = TimeDelta::seconds(30);
pub const WAKE_RETRY_MAX: TimeDelta = TimeDelta::minutes(10);
/// How long one wake-up send may take; one that runs out may have been delivered, so it is
/// sent again only when a later check finds the thread lacks it (see [`UnsureWakes`]).
const WAKE_SEND_TIMEOUT: Duration = Duration::from_secs(20);
/// How many agents' wake-ups a flush checks at once.
const FLUSH_CHECKS_AT_ONCE: usize = 8;
/// How many of the tasks that waited on a finished task are read at once. The client speaks
/// HTTP/1.1, so each read at once holds a connection of its own.
const BLOCKED_CHECKS_AT_ONCE: usize = 4;
/// Renew the 45-minute coordinator lease of a dispatched board this often.
pub const RENEW_EVERY: chrono::TimeDelta = chrono::TimeDelta::minutes(10);
/// The daemon reads the usage endpoint at most this often; between its own readings, each
/// reconcile takes the newest reading any device reported.
pub const USAGE_POLL_EVERY: TimeDelta = TimeDelta::minutes(5);
/// ... and this often while the weekly pace is near a line ([`Usage::near_line`]).
pub const USAGE_POLL_NEAR: TimeDelta = TimeDelta::minutes(1);
/// After the usage endpoint refuses a reading for its rate limit, the daemon reads it only
/// every [`USAGE_POLL_EVERY`] for this long.
pub const USAGE_REFUSED_BACKOFF: TimeDelta = TimeDelta::minutes(30);
/// The longest wait the endpoint may ask for with a refusal (`Retry-After`); the shortest
/// is [`USAGE_POLL_NEAR`].
pub const USAGE_RETRY_MAX: TimeDelta = TimeDelta::minutes(10);
/// T3 Code's reading stands in for the daemon's own while it is at most this much older
/// than the time between two readings: T3 Code takes one every 5 minutes.
pub const USAGE_SNAPSHOT_SLACK: TimeDelta = TimeDelta::minutes(1);
/// While T3 Code's readings stand in, the daemon still reads the endpoint this often, to
/// catch a reading T3 Code dated anew without reading it anew.
pub const USAGE_CHECK_EVERY: TimeDelta = TimeDelta::minutes(15);
/// How many thread reads of a flush run at once. Each `t3` process needs about half a
/// second of CPU to start; nine at once on a busy device took 4-5 seconds each, and longer
/// than [`Timing::thread_check`] under a build, so every check timed out together.
pub const THREAD_CHECKS_AT_ONCE: usize = 2;
/// How long a worker thread may take to claim its task: one that has not by then, or whose
/// session ended first, no longer holds a slot.
pub const WORKER_CLAIM_WAIT: TimeDelta = TimeDelta::minutes(20);
/// Brief startup grace before an idle session with zero completed turns is considered failed.
const RUN_START_GRACE: TimeDelta = TimeDelta::seconds(60);
/// How long a task whose worker never claimed it, whose start failed, or that its worker
/// gave back to `open` while no other task was in `doing` or `review`, waits before the
/// dispatcher starts another worker for it, so a worker that stops at once (a failing
/// session) is not started again on every reconcile. One given back while other tasks were
/// in `doing` or `review`, as a lease overlap does, waits instead until one of those leaves
/// `doing` and `review` ([`WatchState::worker_skips`]).
pub const WORKER_RETRY: TimeDelta = TimeDelta::minutes(30);
/// How long a usage-limit stop is remembered: it holds a further worker back only while a
/// task in progress started before it.
pub const USAGE_STOP_KEPT: TimeDelta = TimeDelta::days(7);

/// How long the daemon remembers that it recorded a hold by the device limit. A hold that
/// lasts longer gets a new line in the trail file, and its task a new note.
pub const HOLD_KEPT: TimeDelta = TimeDelta::days(7);

/// How long after the server's repeat idle notice the dispatcher waits before it sets the
/// task of an owner still away `open`: the notice also wakes the owner, which may come
/// back.
pub const RELEASE_GRACE: TimeDelta = TimeDelta::minutes(5);
/// Twice the server's default `doing_idle_secs` (30 minutes): used only by legacy
/// board-lease dispatch (against older servers that lack pull dispatch) to recognize a
/// late first `idle_doing` notice for which the server sends no separate repeat. Pull
/// dispatch on current servers uses the server's configured `2 * doing_idle_secs` directly.
pub const DOING_IDLE_TWICE: TimeDelta = TimeDelta::minutes(60);
/// How many tasks in `doing` the dispatcher reads per board to count its slots.
const DOING_READ: u32 = 100;
const STATE_NAME: &str = "watch";
/// Delay before starting workers on a board again after one failed to start, doubled per failure up to the cap.
pub const START_RETRY_FIRST: TimeDelta = TimeDelta::minutes(1);
pub const START_RETRY_MAX: TimeDelta = TimeDelta::minutes(30);
/// Initial backoff for a repository/project path after a macOS TCC privacy refusal on this
/// device, doubled per consecutive refusal up to [`TCC_REPO_BACKOFF_MAX`] so peer runners
/// handle its work cleanly instead of stalling reconcile (`agent-board-778`).
pub const TCC_REPO_BACKOFF_FIRST: TimeDelta = TimeDelta::minutes(5);
pub const TCC_REPO_BACKOFF_MAX: TimeDelta = TimeDelta::minutes(30);
/// Initial local hold for a board/repo whose local checkout or `[projects]`/`[board_projects]`
/// mapping is missing on this device, doubled per consecutive miss up to
/// [`MISSING_PROJECT_BACKOFF_MAX`] (`agent-board-889`).
pub const MISSING_PROJECT_BACKOFF_FIRST: TimeDelta = TimeDelta::minutes(5);
pub const MISSING_PROJECT_BACKOFF_MAX: TimeDelta = TimeDelta::minutes(30);
/// Initial device-wide backoff for a runner (e.g. `acp`) after a runner-wide authentication
/// error (`-32000: Authentication required` / `auth_required`), scaling across
/// [`RUNNER_AUTH_BACKOFF_SECS`] up to [`RUNNER_AUTH_BACKOFF_MAX`] so healthy peer devices
/// claim runs while this device waits for credentials to recover (`agent-board-825`).
pub const RUNNER_AUTH_BACKOFF_FIRST: TimeDelta = TimeDelta::seconds(60);
pub const RUNNER_AUTH_BACKOFF_MAX: TimeDelta = TimeDelta::seconds(300);
const RUNNER_AUTH_BACKOFF_SECS: [i64; 3] = [60, 120, 300];
/// Elapsed time after a previous runner auth backoff window expired before resetting the streak.
const RUNNER_AUTH_BACKOFF_STREAK_RESET: TimeDelta = TimeDelta::minutes(30);
/// Maximum exponential backoff for failing or unauthenticated `antigravity -p /usage` CLI probes
/// (`5m -> 10m -> 20m -> 30m`) so unauthenticated hosts do not burn 20s per reconcile tick
/// (`agent-board-825`).
pub const ANTIGRAVITY_USAGE_BACKOFF_MAX: TimeDelta = TimeDelta::minutes(30);
/// Events whose handling failed on a transient error are retried for this long.
pub const RETRY_EVENTS_FOR: TimeDelta = TimeDelta::minutes(30);
const RETRY_EVENTS_MAX: usize = 500;
/// The cap of the event stream's reconnect delay, which doubles per failed or short-lived
/// connection from [`Timing::reconnect_first`].
const RECONNECT_MAX: Duration = Duration::from_secs(60);
/// A connection that stayed open this long resets the reconnect delay.
const STREAM_HEALTHY: Duration = Duration::from_secs(60);

/// How often `board watch` sends `PUT /v1/devices/{name}/heartbeat`.
pub const HEARTBEAT_EVERY: Duration = Duration::from_secs(30);

/// How often active managed runs renew their server-side 3-minute lease.
pub const RUN_LEASE_RENEW_EVERY: TimeDelta = TimeDelta::seconds(30);

/// Safety cap on how many pull claims a single reconcile pass may perform.
const PULL_CLAIMS_PER_TICK_MAX: usize = 16;
/// Minimum remaining [`Timing::reconcile_budget`] required before `reconcile_pull` issues a
/// new `POST /v1/dispatch/claim` call, leaving headroom for the claim round-trip, `local_runs`
/// intent write, and runner spawn so `reconcile_logged` does not cancel an in-flight claim
/// mid-response (`agent-board-822`).
const PULL_CLAIM_BUDGET_MARGIN: Duration = Duration::from_secs(15);
/// Exponential backoff schedule (seconds) for daemon-side fallback when talking to an older
/// server that lacks server-side fast spawn-failure backoff (`agent-board-818`).
const LLM_SPAWN_BACKOFF_SECS: [i64; 4] = [30, 60, 120, 300];
/// Maximum elapsed time since a previous local spawn failure's expiry before resetting streak.
const LLM_SPAWN_BACKOFF_STREAK_RESET: TimeDelta = TimeDelta::hours(1);

/// How often the daemon acts, and how long each step may take, so a server or `t3` that
/// stops answering holds up only that step. Tests shorten them.
#[derive(Debug, Clone)]
pub struct Timing {
    /// The boards are reconciled this often.
    pub reconcile_every: Duration,
    /// Local interactive agents marked `running` are synced against their host's live session
    /// status this often so interrupted or archived sessions flip to `idle`/`ended` within
    /// seconds instead of waiting for `reconcile_every`.
    pub local_interactive_sync_every: Duration,
    /// Queued wake-ups are sent this often.
    pub flush_every: Duration,
    /// Device heartbeats (`PUT /v1/devices/{name}/heartbeat`) are sent this often.
    pub heartbeat_every: Duration,
    /// An event stream with no bytes for this long (the server sends a keep-alive every 15
    /// seconds) is taken as dead and opened again after `last_seq`.
    pub stream_idle: Duration,
    /// A reconcile still running after this long is stopped and runs again on its next tick.
    pub reconcile_budget: Duration,
    /// Checking the queued wake-ups before a flush sends them stops after this long; the
    /// queues not checked by then back off.
    pub flush_budget: Duration,
    /// The last flush before exiting gets this long; what it does not send stays saved.
    pub stop_budget: Duration,
    /// Each `t3 thread show` gets this long.
    pub thread_check: Duration,
    /// The first delay before reopening the event stream.
    pub reconnect_first: Duration,
    /// While draining in-flight ACP runs before a restart, how often the daemon checks
    /// in-memory ACP status so restart proceeds within seconds of the last run completing.
    pub drain_poll_every: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            reconcile_every: Duration::from_secs(60),
            local_interactive_sync_every: Duration::from_secs(5),
            flush_every: Duration::from_secs(3),
            heartbeat_every: HEARTBEAT_EVERY,
            stream_idle: Duration::from_secs(45),
            reconcile_budget: Duration::from_secs(90),
            flush_budget: Duration::from_secs(30),
            stop_budget: Duration::from_secs(10),
            thread_check: Duration::from_secs(10),
            reconnect_first: Duration::from_secs(1),
            drain_poll_every: Duration::from_secs(2),
        }
    }
}

use tracing::instrument::WithSubscriber as _;

/// Snapshot shared between `Daemon::send_heartbeat` and the background heartbeat keepalive
/// task spawned by `Daemon::follow` so long reconcile/flush steps cannot let `heartbeat_at`
/// age past the server's 90s stale threshold (`agent-board-1170`).
struct HeartbeatKeepaliveState {
    last_sent: tokio::time::Instant,
    payload: Option<DeviceHeartbeat>,
    weight_units: u32,
    reserve_units: u32,
    mem_free_cap: Option<u32>,
    unsupported: bool,
}

impl Default for HeartbeatKeepaliveState {
    fn default() -> Self {
        Self {
            last_sent: tokio::time::Instant::now(),
            payload: None,
            weight_units: 0,
            reserve_units: 0,
            mem_free_cap: None,
            unsupported: false,
        }
    }
}

/// RAII guard that stops background `Daemon::follow` tasks on any exit or drop.
struct StopOnDrop(Stopper);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Spawns a lightweight background heartbeat keepalive task while `Daemon::follow` is active.
/// In normal operation `Step::Heartbeat` runs every `heartbeat_every` (30s) and resets
/// `last_sent`, so this task stays completely idle. Only when the main loop is occupied for
/// `>= 1.5 * heartbeat_every` (45s, half the 90s server stale window) does it emit a keepalive
/// heartbeat with fresh `free_units` from `daemon.db`, preventing false `asleep`/`stale` flaps.
#[allow(clippy::too_many_arguments)]
fn spawn_heartbeat_keepalive(
    state: Arc<std::sync::Mutex<HeartbeatKeepaliveState>>,
    client: Client,
    device: DeviceName,
    db: LocalDb,
    reachability: Arc<ServerReachability>,
    clock: Clock,
    heartbeat_every: Duration,
    mut shutdown: Shutdown,
) -> tokio::task::JoinHandle<()> {
    let keepalive_after = heartbeat_every
        .saturating_add(heartbeat_every / 2)
        .max(Duration::from_millis(20));
    tokio::spawn(
        async move {
            loop {
                let wait = {
                    let guard = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.unsupported {
                        break;
                    }
                    keepalive_after.saturating_sub(guard.last_sent.elapsed())
                };
                if !wait.is_zero() {
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = tokio::time::sleep(wait) => {}
                    }
                }
                let maybe_body = {
                    let guard = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.unsupported {
                        break;
                    }
                    if guard.last_sent.elapsed() < keepalive_after {
                        continue;
                    }
                    guard.payload.as_ref().map(|p| {
                        let mut body = p.clone();
                        if body.memory.as_ref().is_some_and(|m| m.gate_tripped) {
                            body.free_units = Some(0);
                        } else if guard.weight_units > 0
                            && let Ok(free) = db.free_units(guard.weight_units, guard.reserve_units)
                        {
                            let capped = match guard.mem_free_cap {
                                Some(cap) => free.min(cap),
                                None => free,
                            };
                            body.free_units = Some(capped);
                        }
                        body
                    })
                };
                let Some(body) = maybe_body else {
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = tokio::time::sleep(keepalive_after) => {}
                    }
                    continue;
                };
                let now = (clock)();
                if !reachability.should_attempt(ReachabilityLoop::Heartbeat, now) {
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = tokio::time::sleep(keepalive_after) => {}
                    }
                    continue;
                }
                let res = tokio::select! {
                    res = client.device_heartbeat(&device, &body) => res,
                    () = shutdown.wait() => break,
                };
                match res {
                    Ok(_) => {
                        reachability.record_reachable(ReachabilityLoop::Heartbeat, (clock)());
                        let mut guard = state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.last_sent = tokio::time::Instant::now();
                    }
                    Err(err) if is_heartbeat_unsupported(&err) => {
                        let mut guard = state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.unsupported = true;
                        break;
                    }
                    Err(err) if is_transient_unavailable(&err) => {
                        reachability.record_unreachable_and_log(
                            ReachabilityLoop::Heartbeat,
                            &err,
                            (clock)(),
                            heartbeat_every.saturating_mul(2),
                        );
                        let mut guard = state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.last_sent = tokio::time::Instant::now();
                    }
                    Err(err) => {
                        reachability.clear_loop_backoff(ReachabilityLoop::Heartbeat);
                        tracing::warn!("background device heartbeat keepalive: {err:#}");
                        let mut guard = state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.last_sent = tokio::time::Instant::now();
                    }
                }
            }
        }
        .with_current_subscriber(),
    )
}

pub struct Daemon {
    ctx: Ctx,
    /// Optional primary interactive agent host plugin (such as T3 Code, Orca, Herder, Pi, or
    /// OpenCode). When `None`, `board watch` runs without a primary interactive host plugin.
    interactive_host: Option<Arc<dyn InteractiveHost>>,
    /// Additional locally installed/reachable interactive host backends (such as local T3 when
    /// Orca is primary, or local Orca when T3 is primary) used strictly for local interactive
    /// agent state reconciliation so settled/exited sessions on secondary hosts close promptly
    /// without requiring them to be the primary `[interactive_host]`.
    extra_interactive_hosts: Vec<Arc<dyn InteractiveHost>>,
    /// Local SQLite WAL database (`$BOARD_HOME/state/daemon.db`) holding write-ahead intent,
    /// resource ledger, sticky wakes, unsure sends, worktrees, cursor, and outbox.
    db: LocalDb,
    /// Non-`None` when opening `$BOARD_HOME/state/daemon.db` failed and we fell back to an
    /// in-memory DB so `Daemon::new` never panics while `save()` surfaces the failure.
    db_open_error: Option<String>,
    /// Default runtime-agnostic execution boundary for legacy dispatch and wake delivery.
    runner: Arc<dyn Runner>,
    /// Multi-runner registry (`"t3"`, `"acp"`, `"fake"`, ...) used by capability-matched
    /// pull dispatch.
    runners: RunnerRegistry,
    /// Zero-LLM native Rust executor for `RunKind::Merge` and `RunKind::Housekeeping`.
    deterministic: DeterministicRunner,
    /// Daemon-owned git worktree lifecycle manager (`$BOARD_HOME/worktrees/<repo-slug>/<id>`).
    worktrees: WorktreeManager,
    /// Whether this daemon creates worktrees directly via `worktrees` (true for all non-T3
    /// runners; false for `T3Runner`, because `t3 thread start` requires a path inside a
    /// registered T3 project and exposes only `--worktree <base> --branch <branch>`).
    daemon_worktrees: bool,
    /// How the dispatcher reads, updates and merges pull requests.
    gh: Arc<dyn Gh>,
    /// Injectable executor for `deploy/upgrade.sh --yes --no-restart-local <sha>`.
    upgrade_deployer: Arc<dyn UpgradeDeployer>,
    /// Injectable local binary probe + detached graceful self-restart trigger.
    self_restarter: Arc<dyn SelfRestarter>,
    /// Long-running deterministic `after-merge-deploy` tasks spawned off the reconcile loop so
    /// multi-minute `deploy/upgrade.sh --yes --no-restart-local <sha>` runs never exceed
    /// `reconcile_budget` (90s) or stall heartbeats and lease renewals.
    bg_merges: BTreeMap<RunId, BgMergeEntry>,
    /// Set once a deterministic after-merge deploy or LLM review/after-merge run finishes so
    /// the daemon checks whether the installed binary commit changed and triggers a detached
    /// graceful self-restart once background deploys and active ACP runs drain.
    self_restart_needed: bool,
    /// When pre-restart ACP drain started (`agent-board-844`); pauses new pull claims until
    /// in-flight ACP runs complete or [`SELF_RESTART_ACP_DRAIN_SECS`] elapses.
    self_restart_drain_started_at: Option<Timestamp>,
    /// When a detached self-restart was triggered; pauses new pull claims briefly while
    /// waiting for launchd/systemd to send `SIGTERM`.
    self_restart_triggered_at: Option<Timestamp>,
    /// Shared drain control handle exposed on `hook.sock` (`POST/GET /relay/drain`) so
    /// `deploy/upgrade.sh` can gracefully drain in-flight ACP runs before restarting `board watch`.
    drain: Arc<crate::relay::DrainControl>,
    /// Injectable clock for periodic ticks, lease renewals, and Trail Rule records.
    clock: Clock,
    /// Whether the connected server supports `POST /v1/dispatch/claim` (`dispatch-claim-v1`):
    /// `None` until detected via `/healthz` or the first claim call.
    dispatch_claim_supported: Option<bool>,
    /// Set once the server answers 404/405 to `GET /v1/devices/{name}/wakes`.
    wakes_unsupported: bool,
    /// Set once the server answers 404/405 to `POST /v1/runs/{id}/events`.
    run_events_unsupported: bool,
    /// Set once the server answers 404/405 to per-provider usage bucket endpoints.
    usage_buckets_unsupported: bool,
    /// True when `self.usage` currently holds a legacy `anthropic/default` fallback reading
    /// rather than a reading from this daemon's own `quota_bucket()` (so `follows()` must
    /// never reject genuine local snapshots from another provider).
    usage_from_fallback: bool,
    /// True once startup/reconnect reconciliation of orphaned local transcript files has run.
    orphaned_transcripts_checked: bool,
    /// Run ids already archived (or confirmed not needing archival) in this daemon process.
    archived_transcripts: Arc<std::sync::Mutex<BTreeSet<String>>>,
    /// Run ids whose transcript archive retries have been exhausted (persisted in `daemon.db`
    /// `kv_state[exhausted_transcript_archives]`) so reconnects/restarts do not re-enqueue them.
    exhausted_transcripts: Arc<std::sync::Mutex<BTreeSet<String>>>,
    /// Rate-limits archive failure `WARN` logs so prolonged storage slowness cannot storm `watch.log`.
    archive_warn_limiter: Arc<std::sync::Mutex<telemetry::ArchiveWarnLimiter>>,
    /// Wakeup signal for the background transcript archive worker spawned by `Daemon::follow`.
    archive_notify: Arc<tokio::sync::Notify>,
    /// Live `[archive]` config channel read by the background transcript archive worker.
    archive_config_tx: tokio::sync::watch::Sender<Option<ArchiveConfig>>,
    /// Shared heartbeat keepalive state updated by `send_heartbeat` and watched during `follow`.
    heartbeat_keepalive: Arc<std::sync::Mutex<HeartbeatKeepaliveState>>,
    /// Local directories holding Antigravity conversation `.db` files for read-only token
    /// backfill on standalone Antigravity interactive runs. Overridable in tests.
    antigravity_conversation_dirs: Vec<PathBuf>,
    /// Terminal run ids already inspected for token backfill in this daemon lifetime.
    token_backfill_checked: BTreeSet<String>,
    /// Last timestamp when periodic `backfill_missing_run_tokens` ran.
    last_token_backfill: Option<Timestamp>,
    /// Last timestamp when periodic local `daemon.db` + transcript pruning ran.
    last_local_prune: Option<Timestamp>,
    /// Per-task fallback merge backoff when talking to an older server that lacks
    /// server-side per-task merge cooldowns. Only populated when the same deferred/unclear/
    /// failed merge task is re-offered within a single reconcile tick.
    merge_backoffs: MergeBackoff,
    /// Per-task review-wait deadlines (`parked_at + REVIEW_PR_WAIT`) preventing tight
    /// spin-claim-cancel loops when talking to an older server without server-side per-task
    /// review deferral cooldowns.
    review_waits: ReviewWaitBackoff,
    /// Per-tick map of tasks whose pre-merge `Review` run was already deferred at $0 during
    /// the current `reconcile_pull` tick (`task -> (defer_until, observed_at)`), used solely
    /// as a fallback guard if an older server immediately re-offers the exact same unchanged
    /// task inside the same tick.
    review_deferred_this_tick: BTreeMap<TaskId, (Timestamp, Timestamp)>,
    /// Per-(kind, subject, runner) fast spawn-failure fallback backoff for talking to older
    /// servers that lack server-side `SpawnBackoff` (`agent-board-818`).
    llm_spawn_backoffs: LlmSpawnBackoff,
    /// Per-repo and per-project-path backoff after macOS TCC privacy refusals (`EINTR`,
    /// `EPERM`, timeout, or unreadable `.git` on protected folders) so peer devices handle
    /// the repo cleanly instead of stalling reconcile (`agent-board-778`).
    tcc_repo_backoffs: TccRepoBackoff,
    /// Per-board, per-repo, and per-project-path hold when a claimed run has no local
    /// `[projects]`/`[board_projects]` entry or its configured folder is missing on disk
    /// (`agent-board-889`). Cleared on config reload or when the checkout becomes available.
    missing_project_backoffs: MissingProjectBackoff,
    /// Active per-board dispatcher warnings persisted to `$BOARD_HOME/state/dispatcher-warnings.json`
    /// alongside their Trail Rule records so `board status --board <slug>` surfaces why dispatch
    /// is held on this device (`agent-board-594`).
    dispatcher_warnings: state::DispatcherWarnings,
    /// Last `t3_list_holds` list accepted by the server via `PUT /v1/devices/{name}/heartbeat`,
    /// used to trigger an immediate heartbeat refresh when a T3 list hold starts, changes, or
    /// clears (`agent-board-582`).
    last_reported_t3_holds: Option<Vec<T3ListHold>>,
    /// Per-runner device-wide backoff after runner-wide authentication failures (such as ACP
    /// `-32000: Authentication required`) so this device omits the affected runner from
    /// `dispatch/claim` and heartbeats until credentials recover (`agent-board-825`).
    runner_auth_backoffs: RunnerAuthBackoff,
    /// Sticky wake ids that timed out once, were verified missing from the runner, and are
    /// allowed at most one resend before being held/dropped with a Trail Rule record.
    sticky_resent: BTreeSet<i64>,
    /// Sticky wake ids already resent once after a timeout or expired unconfirmed past
    /// [`WAKE_TTL`] so they are not sent again.
    sticky_exhausted: BTreeSet<i64>,
    pub state: WatchState,
    boards: BTreeMap<BoardSlug, Board>,
    /// Boards where a worker failed to start here, by board.
    failures: BTreeMap<BoardSlug, StartFailure>,
    /// Agents with queued wake-ups, as last read or reported.
    agents: BTreeMap<AgentId, Seen>,
    /// Agents whose wake-up message is being sent. A flush cut short while sending leaves
    /// them here: their lines count as maybe delivered, never sent twice.
    sending: Vec<AgentId>,
    /// The text of `config.toml` as last read, so a reconcile re-reads it only after an edit.
    config_text: Option<String>,
    /// Optional channel publishing reloaded `Config` snapshots to background tasks (e.g. device RPC).
    config_tx: Option<tokio::sync::watch::Sender<Config>>,
    pub timing: Timing,
    /// Where the account's usage is read. [`UsageSource::Server`] unless set: `board
    /// watch` sets Claude Code's endpoint.
    pub usage_source: UsageSource,
    /// The newest usage reading, as last read or reported.
    pub usage: Option<Usage>,
    /// When this daemon last read the usage endpoint itself.
    usage_polled: Option<Timestamp>,
    /// When the usage endpoint last refused a reading for its rate limit.
    usage_refused: Option<Timestamp>,
    /// When the endpoint may be read again, after a refusal that said how long to wait.
    usage_retry_at: Option<Timestamp>,
    /// Consecutive `antigravity -p /usage` CLI auth/timeout/command failures for exponential
    /// backoff (`USAGE_POLL_EVERY` -> `ANTIGRAVITY_USAGE_BACKOFF_MAX`), reset on success.
    antigravity_usage_failures: u32,
    /// Subprocess timeout for `antigravity -p /usage` probes (overridable in tests).
    antigravity_cli_timeout: Duration,
    /// The date of the newest reading taken from T3 Code's file.
    usage_snapshot_at: Option<Timestamp>,
    /// Tracks usage window rollovers to nudge rate-limited interactive sessions via
    /// [`InteractiveHost::wake`] (`usage_pace` quota-reset auto-resume).
    quota_watcher: crate::quota_resume::QuotaResetWatcher,
    /// Whether this device's dispatch agent is registered since the daemon started.
    dispatch_registered: bool,
    /// When this daemon last claimed or renewed each board's lease as its dispatch agent.
    dispatch_renewed: BTreeMap<BoardSlug, Timestamp>,
    /// The runs this device may have at once when `runs_at_once` is not set; `None`
    /// leaves the device without a limit of its own.
    default_run_limit: Option<usize>,
    /// Host memory in bytes (read once at startup in `run`, or injected in tests).
    host_memory: Option<u64>,
    /// Injectable async OS memory probe (`OsMemoryProbe` in `watch()`, `None` in tests unless
    /// configured via [`Daemon::with_memory_probe`]).
    memory_probe: Option<Arc<dyn memory_gate::MemoryProbe>>,
    /// Live OS memory pressure gate with hysteresis and dwell tracking (`agent-board-1212`).
    memory_gate: memory_gate::MemoryGate,
    /// Optional test override for auto-detected `deploy:upgrade-conf` capability (`None` probes
    /// `${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf` on disk).
    upgrade_conf_override: Option<bool>,
    /// Set once the server answers 404/405 to `PUT /v1/devices/{name}/heartbeat`, so older
    /// servers are never spammed.
    heartbeat_unsupported: bool,
    /// Whether the server currently reports this device as draining (`device.drain = true`),
    /// synced from `PUT /v1/devices/{name}/heartbeat`, `POST /v1/dispatch/claim`, and
    /// `EventType::DeviceUpdated` events (`agent-board-1112`).
    server_device_draining: bool,
    /// The boards that wait for one of the device's worker slots, and for a judge slot.
    worker_turns: device::Turns,
    judge_turns: device::Turns,
    /// The boards off autopilot that wait for one of their verdict judges' slots
    /// ([`judges::HOME_VERDICTS_AT_ONCE`]): a queue of their own, so that their backlog
    /// never puts a dispatched board's judge behind them.
    verdict_turns: device::Turns,
    /// Shared server-reachability state for backoff and WARN deduplication across all
    /// `board watch` background loops (`agent-board-981`).
    reachability: Arc<ServerReachability>,
    /// The time of the last reconcile.
    last_pass: Option<Timestamp>,
    /// Last time [`Self::evict_closed_task_build_caches`] polled the server for closed tasks.
    last_build_cache_closed_evict: Option<Timestamp>,
    /// The threads with a run in progress on this device, read from T3 at most once in a
    /// reconcile, when a board first wants a slot; `None` before that.
    running: Option<device::Running>,
    /// Last non-owner idle local interactive agent checked by
    /// [`Self::reconcile_local_interactive_agents_budgeted`], used to rotate across passes so
    /// live interactive idle sessions cannot starve older finished sessions (`agent-board-1023`).
    local_interactive_idle_non_owner_cursor: Option<AgentId>,
    /// Open ask ids evaluated/dispatched for `[interactive_host] auto_surface_ask_reasons`
    /// in this daemon process: deduplicates replays while allowing bounded retries on transient
    /// failures.
    auto_surfaced_asks: Arc<std::sync::Mutex<BTreeMap<i64, AutoSurfaceAskState>>>,
    /// Unregistered `config.runners` names already logged with `WARN` in this daemon instance
    /// so misconfiguration warns once instead of on every heartbeat or claim poll.
    warned_unregistered_runners: std::sync::Mutex<BTreeSet<String>>,
}

impl Daemon {
    /// A daemon acting as the device of `ctx` (whose client must carry no agent id), backed
    /// by a T3 interactive host adapter and (unless `config.runners` explicitly excludes `"t3"`
    /// with `[acp_runner]` configured) a [`T3Runner`].
    pub fn new(ctx: Ctx, t3: impl T3 + 'static) -> Self {
        let t3 = Arc::new(t3);
        let host: Arc<dyn InteractiveHost> =
            Arc::new(crate::interactive_host::t3::T3Host::new(Arc::clone(&t3)));
        let t3_runner: Arc<dyn Runner> = Arc::new(T3Runner::new(t3, ctx.home.clone()));
        Self::new_with_interactive_host(ctx, Some(host), Some(t3_runner))
    }

    /// A daemon running with `InteractiveHost = None` (pure ACP / headless mode, zero T3
    /// installation or config required).
    pub fn new_headless(ctx: Ctx) -> Self {
        Self::new_with_interactive_host(ctx, None, None)
    }

    /// A daemon constructed with an optional [`InteractiveHost`] plugin and optional
    /// host-backed managed [`Runner`] (such as [`T3Runner`]).
    pub fn new_with_interactive_host(
        ctx: Ctx,
        interactive_host: Option<Arc<dyn InteractiveHost>>,
        interactive_runner: Option<Arc<dyn Runner>>,
    ) -> Self {
        let (db, db_open_error) = match LocalDb::open_for_home(&ctx.home) {
            Ok(db) => (db, None),
            Err(err) => {
                let msg = format!("opening daemon.db: {err:#}");
                tracing::warn!("{msg}; falling back to in-memory daemon state");
                (
                    LocalDb::open_in_memory().expect("opening in-memory SQLite database"),
                    Some(msg),
                )
            }
        };
        let state = match db.load_watch_state() {
            Ok(state) => state,
            Err(err) => {
                tracing::warn!("loading state from daemon.db ({err:#}); starting fresh");
                WatchState::default()
            }
        };
        let config_text = std::fs::read_to_string(ctx.home.config_path()).ok();
        let dispatcher_warnings = state::load_dispatcher_warnings(&ctx.home);
        let acp_runner: Option<Arc<dyn Runner>> = ctx
            .config
            .acp_runner
            .as_ref()
            .filter(|acp_cfg| acp_cfg.resolved_bin().is_some())
            .map(|acp_cfg| {
                Arc::new(AcpRunner::new(
                    acp_cfg.clone(),
                    ctx.home.clone(),
                    db.clone(),
                )) as Arc<dyn Runner>
            });
        let interactive_runner_kind = interactive_runner.as_ref().map(|r| r.kind());
        let explicit_excludes_interactive = interactive_runner_kind.is_some_and(|kind| {
            !ctx.config.runners.is_empty() && !ctx.config.runners.iter().any(|r| r.trim() == kind)
        });
        let (default_runner, runners, daemon_worktrees) = match (
            interactive_runner,
            explicit_excludes_interactive,
            acp_runner,
        ) {
            (Some(ir), false, acp) => {
                let daemon_wt = ir.kind() != "t3";
                let mut registry = RunnerRegistry::new().with_runner(Arc::clone(&ir));
                if let Some(acp) = acp {
                    registry.register(acp);
                }
                (ir, registry, daemon_wt)
            }
            (_, _, Some(acp)) => {
                let registry = RunnerRegistry::new().with_runner(Arc::clone(&acp));
                (acp, registry, true)
            }
            (Some(ir), true, None) => {
                let daemon_wt = ir.kind() != "t3";
                let registry = RunnerRegistry::new().with_runner(Arc::clone(&ir));
                (ir, registry, daemon_wt)
            }
            (None, _, None) => {
                let placeholder: Arc<dyn Runner> = Arc::new(UnconfiguredRunner);
                (placeholder, RunnerRegistry::new(), true)
            }
        };
        let exhausted_transcripts: BTreeSet<String> = db
            .load_kv_json(KV_EXHAUSTED_TRANSCRIPT_ARCHIVES)
            .ok()
            .flatten()
            .unwrap_or_default();
        let (archive_config_tx, _) = tokio::sync::watch::channel(ctx.config.archive.clone());
        let worktrees = WorktreeManager::with_store(
            ctx.home.clone(),
            Arc::new(SqliteWorktreeStore::new(db.clone())),
        )
        .with_build_cache_policy(ctx.config.build_cache_policy())
        .with_orca_setup_policy(ctx.config.orca_setup_policy());
        Self {
            ctx,
            interactive_host,
            extra_interactive_hosts: Vec::new(),
            db,
            db_open_error,
            runner: default_runner,
            runners,
            deterministic: DeterministicRunner::new(),
            worktrees,
            daemon_worktrees,
            gh: Arc::new(GhCli::locate()),
            upgrade_deployer: Arc::new(RealUpgradeDeployer),
            self_restarter: Arc::new(RealSelfRestarter),
            bg_merges: BTreeMap::new(),
            self_restart_needed: false,
            self_restart_drain_started_at: None,
            self_restart_triggered_at: None,
            drain: Arc::new(crate::relay::DrainControl::new()),
            clock: system_clock(),
            dispatch_claim_supported: None,
            wakes_unsupported: false,
            run_events_unsupported: false,
            usage_buckets_unsupported: false,
            usage_from_fallback: false,
            orphaned_transcripts_checked: false,
            archived_transcripts: Arc::new(std::sync::Mutex::new(BTreeSet::new())),
            exhausted_transcripts: Arc::new(std::sync::Mutex::new(exhausted_transcripts)),
            archive_warn_limiter: Arc::new(std::sync::Mutex::new(
                telemetry::ArchiveWarnLimiter::default(),
            )),
            archive_notify: Arc::new(tokio::sync::Notify::new()),
            archive_config_tx,
            heartbeat_keepalive: Arc::new(
                std::sync::Mutex::new(HeartbeatKeepaliveState::default()),
            ),
            antigravity_conversation_dirs: crate::runner::default_antigravity_conversation_dirs(),
            token_backfill_checked: BTreeSet::new(),
            last_token_backfill: None,
            last_local_prune: None,
            last_build_cache_closed_evict: None,
            merge_backoffs: MergeBackoff::default(),
            review_waits: ReviewWaitBackoff::default(),
            review_deferred_this_tick: BTreeMap::new(),
            llm_spawn_backoffs: LlmSpawnBackoff::default(),
            tcc_repo_backoffs: TccRepoBackoff::default(),
            missing_project_backoffs: MissingProjectBackoff::default(),
            dispatcher_warnings,
            last_reported_t3_holds: None,
            runner_auth_backoffs: RunnerAuthBackoff::default(),
            sticky_resent: BTreeSet::new(),
            sticky_exhausted: BTreeSet::new(),
            state,
            boards: BTreeMap::new(),
            failures: BTreeMap::new(),
            agents: BTreeMap::new(),
            sending: Vec::new(),
            config_text,
            config_tx: None,
            timing: Timing::default(),
            usage_source: UsageSource::Server,
            usage: None,
            usage_polled: None,
            usage_refused: None,
            usage_retry_at: None,
            antigravity_usage_failures: 0,
            antigravity_cli_timeout: crate::usage::ANTIGRAVITY_CLI_TIMEOUT,
            usage_snapshot_at: None,
            quota_watcher: crate::quota_resume::QuotaResetWatcher::new(),
            dispatch_registered: false,
            dispatch_renewed: BTreeMap::new(),
            default_run_limit: None,
            host_memory: None,
            memory_probe: None,
            memory_gate: memory_gate::MemoryGate::default(),
            upgrade_conf_override: None,
            heartbeat_unsupported: false,
            server_device_draining: false,
            worker_turns: device::Turns::default(),
            judge_turns: device::Turns::default(),
            verdict_turns: device::Turns::default(),
            reachability: Arc::new(ServerReachability::new()),
            last_pass: None,
            running: None,
            local_interactive_idle_non_owner_cursor: None,
            auto_surfaced_asks: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            warned_unregistered_runners: std::sync::Mutex::new(BTreeSet::new()),
        }
    }

    /// Logs a one-time `WARN` per unregistered runner listed in `config.runners` for this
    /// daemon instance.
    pub(crate) fn warn_unregistered_runners_once(&self) {
        let registered = self.runners.kinds();
        let unregistered = device::unregistered_runners(&self.ctx.config, &registered);
        if unregistered.is_empty() {
            return;
        }
        let mut warned = self
            .warned_unregistered_runners
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for runner in unregistered {
            if warned.insert(runner.clone()) {
                tracing::warn!(
                    "config.toml lists runner {runner:?}, which is not configured/registered in this daemon; omitting from heartbeats and dispatch/claim"
                );
            }
        }
    }

    /// The local SQLite WAL database (`$BOARD_HOME/state/daemon.db`).
    pub fn db(&self) -> &LocalDb {
        &self.db
    }

    /// Supplies the host's physical memory in bytes for capacity reporting in device
    /// heartbeats.
    #[must_use]
    pub fn with_host_memory(mut self, bytes: Option<u64>) -> Self {
        self.host_memory = bytes;
        self
    }

    /// Supplies the async live OS memory probe used for memory-pressure gating and startup
    /// reservation (in production `watch()` wires [`memory_gate::OsMemoryProbe`]).
    #[must_use]
    pub fn with_memory_probe(mut self, probe: Arc<dyn memory_gate::MemoryProbe>) -> Self {
        self.memory_probe = Some(probe);
        self
    }

    /// Overrides local `upgrade.conf` auto-detection for `"deploy:upgrade-conf"` capability
    /// advertisement (for deterministic tests independent of the host's `$HOME`).
    #[must_use]
    pub fn with_upgrade_conf(mut self, has_upgrade_conf: bool) -> Self {
        self.upgrade_conf_override = Some(has_upgrade_conf);
        self
    }

    /// Replaces the deterministic after-merge [`UpgradeDeployer`] (for testing).
    #[must_use]
    pub fn with_upgrade_deployer(mut self, deployer: impl UpgradeDeployer + 'static) -> Self {
        self.upgrade_deployer = Arc::new(deployer);
        self
    }

    /// Replaces the local binary probe + graceful [`SelfRestarter`] (for testing).
    #[must_use]
    pub fn with_self_restarter(mut self, restarter: impl SelfRestarter + 'static) -> Self {
        self.self_restarter = Arc::new(restarter);
        self
    }

    fn advertised_capabilities(&self) -> Vec<String> {
        let has_upgrade_conf = self
            .upgrade_conf_override
            .unwrap_or_else(device::has_upgrade_conf);
        device::effective_capabilities_with_upgrade_conf(&self.ctx.config, has_upgrade_conf)
    }

    /// Replaces the daemon's execution [`Runner`]. Non-T3 runners automatically use
    /// daemon-owned git worktrees created by [`WorktreeManager`].
    #[must_use]
    pub fn with_runner(mut self, runner: impl Runner + 'static) -> Self {
        let runner: Arc<dyn Runner> = Arc::new(runner);
        self.daemon_worktrees = runner.kind() != "t3";
        self.runners = RunnerRegistry::new().with_runner(Arc::clone(&runner));
        self.runner = runner;
        self
    }

    /// Replaces the daemon's [`RunnerRegistry`] (for multi-runner setups or pull-dispatch
    /// integration tests). The registry's default runner also becomes the fallback runner.
    #[must_use]
    pub fn with_runner_registry(mut self, registry: RunnerRegistry) -> Self {
        if let Some(default) = registry.default_runner() {
            self.daemon_worktrees = default.kind() != "t3";
            self.runner = default;
        }
        self.runners = registry;
        self
    }

    /// Overrides the configured [`DispatchMode`] (`auto`, `pull`, or `legacy`).
    #[must_use]
    pub fn with_dispatch_mode(mut self, mode: DispatchMode) -> Self {
        self.ctx.config.dispatch_mode = mode;
        self
    }

    /// Overrides the configured `[archive]` transcript archival settings.
    #[must_use]
    pub fn with_archive_config(mut self, archive: Option<ArchiveConfig>) -> Self {
        self.ctx.config.archive = archive.clone();
        self.archive_config_tx.send_replace(archive);
        self.archive_notify.notify_one();
        self
    }

    /// Replaces the daemon's optional primary [`InteractiveHost`] plugin (`None` for pure ACP /
    /// headless mode).
    #[must_use]
    pub fn with_interactive_host(mut self, host: Option<Arc<dyn InteractiveHost>>) -> Self {
        self.interactive_host = host;
        self
    }

    /// The daemon's optional primary [`InteractiveHost`] plugin, when attached.
    pub fn interactive_host(&self) -> Option<&Arc<dyn InteractiveHost>> {
        self.interactive_host.as_ref()
    }

    /// Sets additional locally installed/reachable [`InteractiveHost`] backends used for local
    /// interactive agent reconciliation alongside the primary [`Self::interactive_host`].
    #[must_use]
    pub fn with_extra_interactive_hosts(mut self, hosts: Vec<Arc<dyn InteractiveHost>>) -> Self {
        self.extra_interactive_hosts = hosts;
        self
    }

    /// Additional locally installed/reachable [`InteractiveHost`] backends attached for local
    /// interactive agent reconciliation.
    pub fn extra_interactive_hosts(&self) -> &[Arc<dyn InteractiveHost>] {
        &self.extra_interactive_hosts
    }

    /// All attached interactive hosts eligible for local session reconciliation, keyed by
    /// [`AgentSource::as_str`]. The primary host takes precedence when both lists include the
    /// same source; no-op `"none"` hosts are excluded.
    pub(super) fn reconcile_interactive_hosts_map(
        &self,
    ) -> BTreeMap<&'static str, Arc<dyn InteractiveHost>> {
        let mut by_source = BTreeMap::new();
        if let Some(host) = self
            .interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none")
        {
            by_source.insert(host.agent_source().as_str(), Arc::clone(host));
        }
        for host in &self.extra_interactive_hosts {
            if host.kind() != "none" {
                by_source
                    .entry(host.agent_source().as_str())
                    .or_insert_with(|| Arc::clone(host));
            }
        }
        by_source
    }

    /// True when at least one non-noop interactive host (primary or secondary) is attached for
    /// local interactive session reconciliation.
    pub(super) fn has_reconcile_interactive_hosts(&self) -> bool {
        self.interactive_host
            .as_ref()
            .is_some_and(|h| h.kind() != "none")
            || self
                .extra_interactive_hosts
                .iter()
                .any(|h| h.kind() != "none")
    }

    /// Overrides the local read-only state DB path on the attached [`InteractiveHost`] (for tests).
    #[must_use]
    pub fn with_t3_state_db_path(self, path: Option<PathBuf>) -> Self {
        if let Some(host) = &self.interactive_host {
            host.set_state_db_path(path);
        }
        self
    }

    /// Returns the attached non-noop [`InteractiveHost`] matching `source`, searching the
    /// primary [`Self::interactive_host`] first and then [`Self::extra_interactive_hosts`].
    pub(super) fn interactive_host_for_source(
        &self,
        source: AgentSource,
    ) -> Option<&Arc<dyn InteractiveHost>> {
        self.interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none" && h.agent_source() == source)
            .or_else(|| {
                self.extra_interactive_hosts
                    .iter()
                    .find(|h| h.kind() != "none" && h.agent_source() == source)
            })
    }

    /// Returns the attached non-noop [`InteractiveHost`] matching `kind`, searching the
    /// primary [`Self::interactive_host`] first and then [`Self::extra_interactive_hosts`].
    pub(super) fn interactive_host_for_kind(
        &self,
        kind: &str,
    ) -> Option<&Arc<dyn InteractiveHost>> {
        if kind == "none" {
            return None;
        }
        self.interactive_host
            .as_ref()
            .filter(|h| h.kind() == kind)
            .or_else(|| {
                self.extra_interactive_hosts
                    .iter()
                    .find(|h| h.kind() == kind)
            })
    }

    pub(super) fn interactive_source(&self) -> Option<AgentSource> {
        self.interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none")
            .map(|h| h.agent_source())
    }

    pub(super) fn interactive_kind(&self) -> Option<&'static str> {
        self.interactive_host.as_ref().map(|h| h.kind())
    }

    pub(super) fn matches_interactive_host_source(&self, source: AgentSource) -> bool {
        self.interactive_host_for_source(source).is_some()
    }

    pub(super) fn invalidate_interactive_running_cache(&self) {
        if let Some(host) = self
            .interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none")
        {
            host.invalidate_running_cache();
        }
        for host in &self.extra_interactive_hosts {
            if host.kind() != "none" {
                host.invalidate_running_cache();
            }
        }
    }

    /// Overrides the local Antigravity conversation DB search directories used for read-only
    /// token backfill (for tests).
    #[must_use]
    pub fn with_antigravity_conversation_dirs(mut self, dirs: Vec<PathBuf>) -> Self {
        self.antigravity_conversation_dirs = dirs;
        self
    }

    /// Replaces the clock used by `follow()`, `step()`, `save()`, and Trail Rule records.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Attaches a shared [`crate::relay::DrainControl`] coordinated with the `hook.sock`
    /// relay (`POST/GET /relay/drain`).
    #[must_use]
    pub fn with_drain_control(mut self, drain: Arc<crate::relay::DrainControl>) -> Self {
        self.drain = drain;
        self
    }

    /// Returns the shared [`crate::relay::DrainControl`] handle for this daemon.
    pub fn drain_control(&self) -> Arc<crate::relay::DrainControl> {
        Arc::clone(&self.drain)
    }

    /// Attaches a shared [`ServerReachability`] tracker coordinated across `board watch`'s
    /// background loops.
    #[must_use]
    pub fn with_reachability(mut self, reachability: Arc<ServerReachability>) -> Self {
        self.reachability = reachability;
        self
    }

    /// Returns the shared [`ServerReachability`] tracker for this daemon.
    pub fn reachability(&self) -> Arc<ServerReachability> {
        Arc::clone(&self.reachability)
    }

    /// Pre-populates whether the server advertises `dispatch-claim-v1` (e.g. from `/healthz`).
    pub fn set_dispatch_claim_supported(&mut self, supported: bool) {
        self.dispatch_claim_supported = Some(supported);
    }

    /// Whether this daemon currently uses capability-matched pull dispatch rather than legacy
    /// 45-minute board coordinator leases.
    pub fn is_pull_mode(&self) -> bool {
        match self.ctx.config.dispatch_mode {
            DispatchMode::Pull => true,
            DispatchMode::Legacy => false,
            DispatchMode::Auto => self.dispatch_claim_supported != Some(false),
        }
    }

    /// Replaces the daemon's [`WorktreeManager`] (for custom persistence backends such as
    /// Slice 1.3 `daemon.db` or isolated tests).
    #[must_use]
    pub fn with_worktree_manager(mut self, worktrees: WorktreeManager) -> Self {
        self.worktrees = worktrees;
        self
    }

    /// The kind identifier of the active [`Runner`] (`"t3"`, `"acp"`, `"fake"`, ...).
    pub fn runner_kind(&self) -> &'static str {
        self.runner.kind()
    }

    /// The [`AgentSource`] owned by this daemon's active [`Runner`], or `None` when no
    /// LLM runner is configured ([`UnconfiguredRunner`], `kind() == "none"`).
    pub(super) fn runner_source(&self) -> Option<AgentSource> {
        match self.runner.kind() {
            "none" => None,
            kind => Some(runner_agent_source(kind)),
        }
    }

    /// Whether `source` belongs to this daemon's active [`Runner`] or attached
    /// [`InteractiveHost`].
    pub(super) fn owns_agent_source(&self, source: AgentSource) -> bool {
        self.runner_source() == Some(source) || self.matches_interactive_host_source(source)
    }

    /// The daemon's [`WorktreeManager`].
    pub fn worktrees(&self) -> &WorktreeManager {
        &self.worktrees
    }

    /// Cancels an active run through the active [`Runner`], recording a Trail Rule entry.
    pub async fn cancel_run(&self, handle: &RunHandle, reason: &str) -> Result<()> {
        let res = self.runner.cancel(handle, reason).await;
        self.invalidate_interactive_running_cache();
        res
    }

    /// Polls normalized [`RunEvent`]s for `handle` after sequence number `after_seq`.
    pub async fn poll_run_events(
        &self,
        handle: &RunHandle,
        after_seq: u64,
    ) -> Result<Vec<RunEvent>> {
        self.runner.poll_events(handle, after_seq).await
    }

    /// Limits the runs of a device that sets no `runs_at_once` to `limit`.
    #[must_use]
    pub fn with_default_run_limit(mut self, limit: usize) -> Self {
        self.default_run_limit = Some(limit);
        self
    }

    /// How many runs, workers and judges together, this device may have at once across
    /// its boards: `runs_at_once`, or the default from the host's memory.
    fn run_limit(&self) -> usize {
        device::run_limit(&self.ctx.config, self.default_run_limit)
    }

    /// How many turns this device leaves free for launches from threads the daemon did
    /// not start.
    fn reserve(&self) -> usize {
        device::reserve(&self.ctx.config)
    }

    /// How many total runs on the device may be active while the daemon still starts a
    /// new worker or judge: `run_limit` minus the owner-thread reserve.
    fn daemon_run_limit(&self) -> usize {
        device::daemon_limit(self.run_limit(), self.reserve())
    }

    /// Whether the runs recorded for `slug` take slots of this device: it hosts the board.
    /// A paused board counts, since its threads still run. A run
    /// recorded for a board that left this device takes no slot: nothing here follows it
    /// to its end.
    fn counts_runs(&self, slug: &BoardSlug) -> bool {
        self.boards.get(slug).is_some_and(|b| self.hosts(b))
    }

    /// Whether the judges recorded for `slug` take slots of this device: it hosts the
    /// board, or follows the board's verdict judges ([`Self::judges_proposals`]).
    fn counts_judges(&self, slug: &BoardSlug) -> bool {
        let board = self.boards.get(slug);
        board.is_some_and(|b| self.hosts(b) || self.judges_proposals(b))
    }

    /// The workers this device has now, on every board.
    fn worker_runs(&self) -> usize {
        let workers = self.state.workers.keys();
        workers.filter(|t| self.counts_runs(&t.board())).count()
    }

    /// The runs of the dispatcher on this device now, workers and judges, on every board.
    fn own_runs(&self) -> usize {
        let judges = self.state.judges.iter();
        self.worker_runs() + judges.filter(|r| self.counts_judges(&r.board)).count()
    }

    /// The threads with a run in progress that are no run of the dispatcher counted in
    /// [`Self::own_runs`]: the user's threads, the threads agents launched, and the
    /// dispatcher's runs for a board this device no longer hosts. Empty until
    /// [`Self::read_running`] read them in this reconcile.
    fn other_turns(&self) -> Vec<&str> {
        let interactive_kind = self.interactive_kind();
        let workers = self.state.workers.iter().filter(|(task, worker)| {
            self.counts_runs(&task.board())
                && interactive_kind.is_some_and(|k| worker.runner.as_deref().unwrap_or("t3") == k)
        });
        let judges = self.state.judges.iter().filter(|run| {
            self.counts_judges(&run.board)
                && interactive_kind.is_some_and(|k| run.runner.as_deref().unwrap_or("t3") == k)
        });
        let own: BTreeSet<&str> = workers
            .filter_map(|(_, worker)| worker.thread.as_deref())
            .chain(judges.filter_map(|run| run.thread.as_deref()))
            .chain(
                self.state
                    .managed_runs
                    .values()
                    .filter(|run| interactive_kind.is_some_and(|k| run.runner == k))
                    .filter_map(|run| run.native_id.as_deref()),
            )
            .collect();
        let running = self.running.iter().flat_map(|r| &r.threads);
        let running = running.map(String::as_str);
        running.filter(|thread| !own.contains(thread)).collect()
    }

    /// Whether the attached [`InteractiveHost`] is also the active managed [`Runner`] on
    /// this device (e.g. a T3-runner daemon with `T3Host`).
    ///
    /// Runner-backed hosts fail closed (`load_unknown()` holds) when their live sessions
    /// cannot be read; non-runner desktop hosts (e.g. `OrcaHost` or a non-runner `T3Host` on
    /// an ACP device) clear stale scraped rows without stalling ACP dispatch when closed or
    /// unreachable.
    pub(super) fn interactive_host_is_managed_runner(&self, host: &dyn InteractiveHost) -> bool {
        self.runner.kind() == host.kind() && self.runners.get(host.kind()).is_some()
    }

    /// Queries live sessions on `host`, applying fail-closed hold semantics only for
    /// runner-backed hosts. For non-runner desktop hosts (such as `OrcaHost` on an ACP
    /// device), an unavailable/closed host returns an empty snapshot so stale scraped rows
    /// are cleared without triggering `load_unknown()` holds, and transient listing errors
    /// are logged without stalling ACP dispatch.
    pub(super) async fn query_interactive_running(
        &self,
        host: &dyn InteractiveHost,
    ) -> device::Running {
        if self.interactive_host_is_managed_runner(host) {
            return device::running_sessions(host, &self.ctx.config).await;
        }
        if !host.is_available().await {
            return device::Running::default();
        }
        let mut running = device::running_sessions(host, &self.ctx.config).await;
        if let Some(unknown) = running.unknown() {
            tracing::warn!(
                "non-runner interactive host `{}` session listing incomplete ({unknown}); ignoring hold so {} dispatch continues",
                host.kind(),
                self.runner.kind(),
            );
            running.unread.clear();
            running.holds.clear();
        }
        running
    }

    /// What takes the device's slots now: the dispatcher's runs, and the turns of every
    /// other thread that runs on the device.
    fn runs(&self) -> usize {
        self.own_runs() + self.other_turns().len()
    }

    /// Reads the active sessions that run on this device's attached interactive host, once in
    /// a reconcile: before the first start it decides on. A device without a limit or without
    /// an attached interactive host reads none.
    async fn read_running(&mut self) {
        if self.running.is_none()
            && (self.run_limit() != usize::MAX || self.ctx.config.weight_units.is_some())
        {
            let Some(host) = self
                .interactive_host
                .as_ref()
                .filter(|h| h.kind() != "none")
                .cloned()
            else {
                self.running = Some(device::Running::default());
                return;
            };
            let running = self.query_interactive_running(host.as_ref()).await;
            if let Some(unknown) = running.unknown() {
                tracing::warn!("{unknown}; the dispatcher starts nothing in this pass");
            }
            self.running = Some(running);
            self.sync_t3_hold_warning((self.clock)());
        }
    }

    /// Why the device's load is unknown in this reconcile: T3 could not list the threads
    /// of a project. The limit protects the device's memory, so the dispatcher starts
    /// nothing while it cannot count (`docs/DESIGN.md`, "Daemon dispatch", Device limit).
    fn load_unknown(&self) -> Option<String> {
        self.running.as_ref().and_then(device::Running::unknown)
    }

    /// What takes the device's slots now, in words: for the log and for the note on a task
    /// the limit holds.
    fn load(&self) -> String {
        let others = self.other_turns();
        let limit = self.run_limit();
        let reserve = self.reserve();
        let daemon_limit = self.daemon_run_limit();
        let reserved = if limit != usize::MAX && reserve > 0 {
            format!(" (daemon limit {daemon_limit}, {reserve} reserved)")
        } else {
            String::new()
        };
        let mut text = format!(
            "device {} has {} of {} runs{reserved}: {} of the dispatcher, {} turns of other threads",
            self.ctx.device,
            self.runs(),
            limit,
            self.own_runs(),
            others.len()
        );
        if !others.is_empty() {
            let shown = others.iter().take(device::THREADS_SHOWN);
            let shown = shown.copied().collect::<Vec<_>>().join(", ");
            text.push_str(&format!(" ({shown}"));
            match others.len().saturating_sub(device::THREADS_SHOWN) {
                0 => {}
                more => text.push_str(&format!(" and {more} more")),
            }
            text.push(')');
        }
        if let Some(unknown) = self.load_unknown() {
            text.push_str(&format!(
                "; {unknown}, so the turns of other threads are not known and nothing starts"
            ));
        }
        text
    }

    /// Reads, updates and merges pull requests through `gh` instead of the `gh` CLI.
    #[must_use]
    pub fn with_gh(mut self, gh: impl Gh + 'static) -> Self {
        self.gh = Arc::new(gh);
        self
    }

    /// Applies an edited `config.toml`: its `[projects]`, `[board_projects]` and
    /// `feedback_board` take effect at once, and boards whose start failed are tried again,
    /// since a missing project may be what failed. `runs_at_once`, `[telemetry]` and
    /// `[schedules]` take effect at once too. `server`, `device`, `t3_bin`,
    /// `[thread_model]`, `[judge_model]` and `[judge_models]` are fixed while the daemon
    /// runs, so changing them asks for a restart. A file gone or unreadable keeps the
    /// settings in use, with one warning per edit.
    fn reload_config(&mut self) {
        let path = self.ctx.home.config_path();
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) => {
                if self.config_text.take().is_some() {
                    tracing::warn!(
                        "reading {}: {err}; keeping the configuration in use",
                        path.display()
                    );
                }
                return;
            }
        };
        if self.config_text.as_deref() == Some(text.as_str()) {
            return;
        }
        let parsed = toml::from_str::<Config>(&text);
        self.config_text = Some(text);
        let new = match parsed {
            Ok(new) => new,
            Err(err) => {
                tracing::warn!(
                    "invalid {}: {err}; keeping the configuration in use until it is fixed",
                    path.display()
                );
                return;
            }
        };
        let current = &mut self.ctx.config;
        if (
            &new.server,
            &new.device,
            &new.t3_bin,
            &new.interactive_host,
            &new.thread_model,
            &new.judge_model,
            &new.judge_models,
        ) != (
            &current.server,
            &current.device,
            &current.t3_bin,
            &current.interactive_host,
            &current.thread_model,
            &current.judge_model,
            &current.judge_models,
        ) {
            tracing::warn!(
                "{} changes server, device, t3_bin, interactive_host, thread_model, judge_model or judge_models: restart board watch to apply them",
                path.display()
            );
        }
        if new.runs_at_once != current.runs_at_once {
            current.runs_at_once = new.runs_at_once;
            tracing::info!("re-read {}: runs_at_once updated", path.display());
        }
        if new.reserve_runs != current.reserve_runs {
            current.reserve_runs = new.reserve_runs;
            tracing::info!("re-read {}: reserve_runs updated", path.display());
        }
        if new.adaptive_review_effort != current.adaptive_review_effort {
            current.adaptive_review_effort = new.adaptive_review_effort;
            tracing::info!("re-read {}: adaptive_review_effort updated", path.display());
        }
        let mut runners_changed = false;
        if (
            new.weight_units,
            &new.capabilities,
            &new.runners,
            &new.protocol_features,
        ) != (
            current.weight_units,
            &current.capabilities,
            &current.runners,
            &current.protocol_features,
        ) {
            runners_changed = new.runners != current.runners;
            current.weight_units = new.weight_units;
            current.capabilities = new.capabilities;
            current.runners = new.runners;
            current.protocol_features = new.protocol_features;
            tracing::info!(
                "re-read {}: device capacity/capabilities updated",
                path.display()
            );
        }
        if new.dispatch_mode != current.dispatch_mode {
            current.dispatch_mode = new.dispatch_mode;
            self.dispatch_claim_supported = None;
            tracing::info!(
                "re-read {}: dispatch_mode updated to {:?}",
                path.display(),
                current.dispatch_mode
            );
        }
        if new.archive != current.archive {
            current.archive = new.archive;
            self.orphaned_transcripts_checked = false;
            {
                let mut exhausted = self
                    .exhausted_transcripts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !exhausted.is_empty() {
                    exhausted.clear();
                    let _ = self.db.save_kv_json(
                        KV_EXHAUSTED_TRANSCRIPT_ARCHIVES,
                        &*exhausted,
                        (self.clock)(),
                    );
                }
            }
            self.archive_config_tx.send_replace(current.archive.clone());
            self.archive_notify.notify_one();
            tracing::info!("re-read {}: archive settings updated", path.display());
        }
        if new.build_cache != current.build_cache {
            current.build_cache = new.build_cache;
            self.worktrees
                .set_build_cache_policy(current.build_cache_policy());
            tracing::info!("re-read {}: build_cache settings updated", path.display());
        }
        if new.orca_setup != current.orca_setup {
            current.orca_setup = new.orca_setup;
            self.worktrees
                .set_orca_setup_policy(current.orca_setup_policy());
            tracing::info!("re-read {}: orca_setup settings updated", path.display());
        }
        if new.telemetry != current.telemetry {
            current.telemetry = new.telemetry;
            tracing::info!("re-read {}: telemetry settings updated", path.display());
        }
        if new.schedules != current.schedules {
            current.schedules = new.schedules;
            tracing::info!("re-read {}: schedules settings updated", path.display());
        }
        if (
            &new.projects,
            &new.board_projects,
            &new.project_base_branches,
            &new.feedback_board,
        ) != (
            &current.projects,
            &current.board_projects,
            &current.project_base_branches,
            &current.feedback_board,
        ) {
            current.projects = new.projects;
            current.board_projects = new.board_projects;
            current.project_base_branches = new.project_base_branches;
            current.feedback_board = new.feedback_board;
            self.failures.clear();
            self.tcc_repo_backoffs.clear();
            self.missing_project_backoffs.clear();
            self.clear_resolved_missing_project_warnings();
            tracing::info!(
                "re-read {}: projects, base branches, and feedback board updated",
                path.display()
            );
        }
        if let Some(tx) = &self.config_tx {
            tx.send_replace(self.ctx.config.clone());
        }
        if runners_changed {
            self.warn_unregistered_runners_once();
        }
    }

    pub fn save(&self) -> Result<()> {
        self.save_at((self.clock)())
    }

    pub(super) fn save_at(&self, now: Timestamp) -> Result<()> {
        if let Some(err) = &self.db_open_error {
            anyhow::bail!("{err}");
        }
        self.db.save_watch_state(&self.state, now)
    }

    /// Synchronizes live managed runs (workers, judges, `managed_runs`, and active
    /// `bg_merges`) and detected interactive turns into `daemon.db`'s `resource_ledger` table
    /// so `free_units` stays accurate for weighted capacity enforcement and device heartbeats.
    pub(super) fn sync_resource_ledger(&self, now: Timestamp) {
        let mut managed = Vec::new();
        for (task, worker) in &self.state.workers {
            if !self.counts_runs(&task.board()) {
                continue;
            }
            let agent_id = worker
                .agent_id
                .as_ref()
                .map(ToString::to_string)
                .or_else(|| {
                    worker.thread.as_deref().and_then(|thread| {
                        RunHandle::new(worker.runner.as_deref().unwrap_or("t3"), thread)
                            .resolve_agent_id()
                            .ok()
                            .map(|id| id.to_string())
                    })
                });
            managed.push(ResourceEntry {
                entry_id: format!("worker:{task}"),
                origin: ResourceOrigin::Managed,
                agent_id,
                run_id: worker.run_id.clone(),
                cost_units: worker.cost_units.unwrap_or(device::STANDARD_RUN_UNITS),
                updated_at: now,
            });
        }
        for judge in &self.state.judges {
            if !self.counts_judges(&judge.board) {
                continue;
            }
            let agent_id = judge
                .agent_id
                .as_ref()
                .map(ToString::to_string)
                .or_else(|| {
                    judge.thread.as_deref().and_then(|thread| {
                        RunHandle::new(judge.runner.as_deref().unwrap_or("t3"), thread)
                            .resolve_agent_id()
                            .ok()
                            .map(|id| id.to_string())
                    })
                });
            managed.push(ResourceEntry {
                entry_id: format!(
                    "judge:{}:{}:{}",
                    judge.board,
                    judge.title,
                    judge.started_at.timestamp_millis()
                ),
                origin: ResourceOrigin::Managed,
                agent_id,
                run_id: judge.run_id.clone(),
                cost_units: device::cost_units_for_judge(judge.kind),
                updated_at: now,
            });
        }
        for run in self.state.managed_runs.values() {
            managed.push(ResourceEntry {
                entry_id: format!("run:{}", run.run_id),
                origin: ResourceOrigin::Managed,
                agent_id: run.agent_id.as_ref().map(ToString::to_string),
                run_id: Some(run.run_id.to_string()),
                cost_units: run.cost_units,
                updated_at: now,
            });
        }
        for (run_id, bg) in &self.bg_merges {
            if self.state.managed_runs.contains_key(run_id) {
                continue;
            }
            managed.push(ResourceEntry {
                entry_id: format!("run:{run_id}"),
                origin: ResourceOrigin::Managed,
                agent_id: None,
                run_id: Some(run_id.to_string()),
                cost_units: bg.cost_units,
                updated_at: now,
            });
        }
        if let Err(err) = self
            .db
            .replace_resources_by_origin(ResourceOrigin::Managed, &managed)
        {
            tracing::warn!("syncing managed resource_ledger entries: {err:#}");
        }
        // Remove any interactive:<agent> row for an agent now tracked as managed so a
        // managed run is never double-counted alongside an earlier passive hook.sock entry.
        for entry in &managed {
            if let Some(ref aid) = entry.agent_id {
                let _ = self.db.remove_resource(&format!("interactive:{aid}"));
            }
        }
        // Reconcile scraped interactive turns for any attached `InteractiveHost` (whether
        // managed-runner-backed like `T3Host` or a non-runner desktop host like `OrcaHost`
        // on an ACP device), using canonical `interactive:<source>:<session>` ids so passive
        // `hook.sock` rows for all other runtimes (`claude:`, `codex:`, `opencode:`,
        // `antigravity:`) are preserved (`agent-board-689`, `agent-board-1084`).
        if let Some(host) = self
            .interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none")
            && self.running.is_some()
            && self.load_unknown().is_none()
        {
            let source = host.agent_source();
            let src = source.as_str();
            let interactive: Vec<ResourceEntry> = self
                .other_turns()
                .into_iter()
                .map(|thread| ResourceEntry {
                    entry_id: format!("interactive:{src}:{thread}"),
                    origin: ResourceOrigin::Interactive,
                    agent_id: Some(format!("{src}:{thread}")),
                    run_id: None,
                    cost_units: device::STANDARD_RUN_UNITS,
                    updated_at: now,
                })
                .collect();
            if let Err(err) = self
                .db
                .replace_interactive_host_resources(source, &interactive)
            {
                tracing::warn!("syncing interactive resource_ledger entries: {err:#}");
            }
        }
    }

    /// Maximum weighted capacity units when this device has a bounded limit (`weight_units`,
    /// `runs_at_once`, or `default_run_limit`), or `None` when unlimited.
    fn bounded_weight_units(&self) -> Option<u32> {
        if self.ctx.config.weight_units.is_some() || self.run_limit() != usize::MAX {
            Some(device::effective_weight_units(
                &self.ctx.config,
                self.default_run_limit,
                self.host_memory,
            ))
        } else {
            None
        }
    }

    /// Effective `[memory_gate]` settings resolved for the active probe platform (or current
    /// host OS before the first probe).
    pub(super) fn resolved_memory_gate_config(&self) -> memory_gate::ResolvedMemoryGateConfig {
        let platform = self
            .memory_gate
            .last_reading()
            .map_or_else(memory_gate::MemoryGatePlatform::current, |r| r.platform);
        memory_gate::ResolvedMemoryGateConfig::resolve(
            self.ctx.config.memory_gate.as_ref(),
            platform,
        )
    }

    /// Whether the hard OS memory pressure gate is currently enabled and tripped.
    pub(super) fn memory_gate_tripped(&self) -> bool {
        self.resolved_memory_gate_config().enabled && self.memory_gate.is_tripped()
    }

    /// Samples the live OS memory probe (non-blocking), updates the hysteresis/dwell gate
    /// state machine, and emits a durable Trail Rule record whenever the gate trips or clears.
    /// Returns `true` when the gate transitioned state so callers can refresh heartbeats.
    pub async fn refresh_memory_gate(&mut self, now: Timestamp) -> bool {
        let Some(probe) = self.memory_probe.clone() else {
            return false;
        };
        let Some(reading) = probe.probe().await else {
            return false;
        };
        let cfg = memory_gate::ResolvedMemoryGateConfig::resolve(
            self.ctx.config.memory_gate.as_ref(),
            reading.platform,
        );
        let Some(transition) = self.memory_gate.evaluate(reading, &cfg, now) else {
            return false;
        };
        let cause = transition.cause(self.ctx.device.as_str());
        let trail_path = self.record_drop(
            transition.kind(),
            None,
            None,
            None,
            &cause,
            transition.subject_json(),
            now,
        );
        let trail_display = trail_path
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "write failed".to_owned());
        match transition {
            memory_gate::MemoryGateTransition::Tripped { .. } => {
                tracing::warn!("{cause} (trail: {trail_display})");
            }
            memory_gate::MemoryGateTransition::Cleared { .. } => {
                tracing::info!("{cause} (trail: {trail_display})");
            }
        }
        true
    }

    /// Computes `(effective_free_units, mem_free_cap, memory_snapshot)` combining unit-ledger
    /// headroom (`compute_free_units`), hard OS pressure gating, and in-flight startup memory
    /// reservation for recently started managed runs.
    pub(super) fn effective_free_units_and_memory(
        &self,
        now: Timestamp,
    ) -> (u32, Option<u32>, Option<DeviceMemorySnapshot>) {
        let capacity =
            device::device_capacity(&self.ctx.config, self.default_run_limit, self.host_memory);
        let reserve = device::reserve_units(&self.ctx.config);
        let compute_free = self
            .db
            .free_units(capacity.weight_units, reserve)
            .unwrap_or(0);
        let cfg = self.resolved_memory_gate_config();
        let startup_reserved =
            memory_gate::startup_reserved_gib(&self.state.managed_runs, &cfg, now);
        let avail_gib = self.memory_gate.last_reading().and_then(|r| r.avail_gib);
        let (effective_free, mem_free_cap) = memory_gate::compute_effective_free_units(
            compute_free,
            self.memory_gate.is_tripped(),
            avail_gib,
            startup_reserved,
            &cfg,
        );
        let snapshot = self.memory_gate.snapshot(startup_reserved, cfg.enabled);
        (effective_free, mem_free_cap, snapshot)
    }

    /// Whether a run costing `needed_units` exceeds the weighted budget in `resource_ledger`
    /// or the live OS memory gate/headroom.
    /// Always checked on any bounded device (`weight_units`, `runs_at_once`, or
    /// `default_run_limit`) so an active heavy run's 4 units cannot be over-committed by
    /// subsequent default-weight workers or judges.
    pub(super) fn weighted_full(&self, needed_units: u32) -> bool {
        self.weighted_full_at(needed_units, (self.clock)())
    }

    /// Like [`Daemon::weighted_full`], evaluated at an explicit `now` timestamp so startup
    /// memory reservations match the current reconcile tick.
    pub(super) fn weighted_full_at(&self, needed_units: u32, now: Timestamp) -> bool {
        if needed_units > 0 && self.memory_gate_tripped() {
            return true;
        }
        let Some(max_units) = self.bounded_weight_units() else {
            return false;
        };
        let reserve = device::reserve_units(&self.ctx.config);
        match self.db.free_units(max_units, reserve) {
            Ok(free) => {
                let cfg = self.resolved_memory_gate_config();
                let startup_reserved =
                    memory_gate::startup_reserved_gib(&self.state.managed_runs, &cfg, now);
                let avail_gib = self.memory_gate.last_reading().and_then(|r| r.avail_gib);
                let (effective, _) = memory_gate::compute_effective_free_units(
                    free,
                    self.memory_gate.is_tripped(),
                    avail_gib,
                    startup_reserved,
                    &cfg,
                );
                needed_units > effective
            }
            Err(err) => {
                tracing::warn!("reading free_units from resource_ledger: {err:#}");
                false
            }
        }
    }

    /// Whether live OS memory-gate tripping or `mem_free_cap` headroom capping currently
    /// limits effective free weight units below what `needed_units` requires.
    pub(super) fn memory_limits_units(&self, needed_units: u32, now: Timestamp) -> bool {
        if needed_units == 0 {
            return false;
        }
        let cfg = self.resolved_memory_gate_config();
        if !cfg.enabled {
            return false;
        }
        if self.memory_gate.is_tripped() {
            return true;
        }
        let Some(max_units) = self.bounded_weight_units() else {
            return false;
        };
        let reserve = device::reserve_units(&self.ctx.config);
        let Ok(free) = self.db.free_units(max_units, reserve) else {
            return false;
        };
        let startup_reserved =
            memory_gate::startup_reserved_gib(&self.state.managed_runs, &cfg, now);
        let avail_gib = self.memory_gate.last_reading().and_then(|r| r.avail_gib);
        let (effective, _) = memory_gate::compute_effective_free_units(
            free,
            false,
            avail_gib,
            startup_reserved,
            &cfg,
        );
        effective < free && needed_units > effective
    }

    /// Describes active OS memory-gate tripping or `mem_free_cap` headroom capping when it
    /// reduces effective free weight units below `compute_free`, for wait logs, Trail Rule
    /// hold records (`state/device-holds.jsonl`), and board hold notes.
    pub(super) fn memory_cap_detail(&self, compute_free: u32, now: Timestamp) -> Option<String> {
        let cfg = self.resolved_memory_gate_config();
        if !cfg.enabled {
            return None;
        }
        let startup_reserved =
            memory_gate::startup_reserved_gib(&self.state.managed_runs, &cfg, now);
        let reading = self.memory_gate.last_reading();
        let avail_gib = reading.and_then(|r| r.avail_gib);
        let gate_tripped = self.memory_gate.is_tripped();
        let (effective, mem_free_cap) = memory_gate::compute_effective_free_units(
            compute_free,
            gate_tripped,
            avail_gib,
            startup_reserved,
            &cfg,
        );
        if gate_tripped {
            let mut details = vec![format!("effective_free={effective}, mem_free_cap=0")];
            if let Some(r) = reading {
                if let Some(avail) = r.avail_gib {
                    details.push(format!("avail={avail:.2}GiB"));
                }
                if let Some(free_pct) = r.free_pct {
                    details.push(format!("free_pct={free_pct:.1}%"));
                }
                if let Some(pressure) = r.pressure_level {
                    details.push(format!("pressure_level={pressure}"));
                }
                if let Some(psi) = r.psi_full_avg10 {
                    details.push(format!("psi_full={psi:.1}%"));
                } else if let Some(psi) = r.psi_some_avg10 {
                    details.push(format!("psi_some={psi:.1}%"));
                }
            }
            Some(format!("memory_gate tripped ({})", details.join(", ")))
        } else if let Some(cap) = mem_free_cap
            && effective < compute_free
        {
            let mut details = vec![format!("effective_free={effective}, mem_free_cap={cap}")];
            if let Some(avail) = avail_gib {
                details.push(format!("avail={avail:.2}GiB"));
            }
            details.push(format!("floor={:.2}GiB", cfg.floor_gib));
            if startup_reserved > 0.0 {
                details.push(format!("startup_reserved={startup_reserved:.2}GiB"));
            }
            Some(format!("capped by memory_gate ({})", details.join(", ")))
        } else {
            None
        }
    }

    /// Weighted device load description with exact unit numbers (`active`, `max`, `managed`,
    /// `interactive`, `reserve`, `free`, `needed`) and any active memory-gate capping for
    /// Trail Rule hold records and board notes whenever a weighted limit is configured or
    /// triggers a hold.
    pub(super) fn weighted_load(&self, needed_units: u32) -> (usize, String) {
        self.weighted_load_at(needed_units, (self.clock)())
    }

    /// Like [`Daemon::weighted_load`], evaluated at an explicit `now` timestamp.
    pub(super) fn weighted_load_at(&self, needed_units: u32, now: Timestamp) -> (usize, String) {
        let max_units = self.bounded_weight_units().unwrap_or(0);
        let reserve = device::reserve_units(&self.ctx.config);
        let (managed, interactive) = self.db.active_units_by_origin().unwrap_or((0, 0));
        let active = managed.saturating_add(interactive);
        let free = crate::local_db::compute_free_units(max_units, reserve, managed, interactive);
        let others = self.other_turns();
        let mut text = format!(
            "device {} has {active} of {max_units} weight units active ({managed} managed, \
             {interactive} interactive, {reserve} reserved interactive floor, {free} free, \
             need {needed_units}): {} managed runs, {} turns of other threads",
            self.ctx.device,
            self.own_runs(),
            others.len()
        );
        if !others.is_empty() {
            let shown = others.iter().take(device::THREADS_SHOWN);
            let shown = shown.copied().collect::<Vec<_>>().join(", ");
            text.push_str(&format!(" ({shown}"));
            match others.len().saturating_sub(device::THREADS_SHOWN) {
                0 => {}
                more => text.push_str(&format!(" and {more} more")),
            }
            text.push(')');
        }
        if let Some(memory_cap) = self.memory_cap_detail(free, now) {
            text.push_str(&format!("; {memory_cap}"));
        }
        if let Some(unknown) = self.load_unknown() {
            text.push_str(&format!(
                "; {unknown}, so the turns of other threads are not known and nothing starts"
            ));
        }
        (max_units as usize, text)
    }

    /// Builds the [`DeviceHeartbeat`] payload for `PUT /v1/devices/{name}/heartbeat` from
    /// host metadata, `[projects]`, config, and `daemon.db`'s live `resource_ledger`.
    pub fn build_heartbeat(&self) -> DeviceHeartbeat {
        self.build_heartbeat_at((self.clock)())
    }

    /// Like [`Daemon::build_heartbeat`], evaluated at an explicit `now` timestamp so repos
    /// currently in macOS TCC privacy backoff are excluded deterministically.
    pub(crate) fn build_heartbeat_at(&self, now: Timestamp) -> DeviceHeartbeat {
        let capacity =
            device::device_capacity(&self.ctx.config, self.default_run_limit, self.host_memory);
        let (free_units, _, memory) = self.effective_free_units_and_memory(now);
        DeviceHeartbeat {
            os: Some(device::host_os().to_owned()),
            arch: Some(device::host_arch().to_owned()),
            capacity: Some(capacity),
            free_units: Some(free_units),
            memory,
            capabilities: self.advertised_capabilities(),
            runners: self.available_advertised_runners(now),
            repos: self.available_repos(now),
            protocol_features: device::effective_protocol_features(&self.ctx.config),
            t3_list_holds: self.current_t3_list_holds(),
            harness_list_holds: None,
        }
    }

    /// Sends one `PUT /v1/devices/{name}/heartbeat` update, renewing active managed run
    /// leases first. Refreshes live interactive thread load for T3 runners before computing
    /// `free_units` so ended or newly started interactive turns never leave stale entries in
    /// `resource_ledger`. Returns `Ok(true)` when accepted, `Ok(false)` when gracefully
    /// disabled after a 404/405 from an older server, or `Err` on transient/auth failures
    /// (callers in the daemon loop log and continue without blocking dispatch).
    pub async fn send_heartbeat(&mut self, now: Timestamp) -> Result<bool> {
        if (!self.state.managed_runs.is_empty() || !self.bg_merges.is_empty())
            && let Err(err) = self.renew_runs(now).await
        {
            if is_transient_unavailable(&err) && !self.heartbeat_unsupported {
                tracing::debug!("renewing managed run leases during heartbeat: {err:#}");
            } else {
                tracing::warn!("renewing managed run leases during heartbeat: {err:#}");
            }
        }
        if self.heartbeat_unsupported {
            return Ok(false);
        }
        if let Some(host) = self
            .interactive_host
            .as_ref()
            .filter(|h| h.kind() != "none")
            .cloned()
        {
            let running = self.query_interactive_running(host.as_ref()).await;
            self.running = Some(running);
            self.sync_t3_hold_warning(now);
        }
        self.sync_resource_ledger(now);
        self.refresh_memory_gate(now).await;
        let (_, mem_free_cap, _) = self.effective_free_units_and_memory(now);
        let body = self.build_heartbeat_at(now);
        let weight_units = body.capacity.as_ref().map_or(0, |c| c.weight_units);
        let reserve_units = device::reserve_units(&self.ctx.config);
        match self
            .client()
            .device_heartbeat(&self.ctx.device, &body)
            .await
        {
            Ok(entry) => {
                self.set_server_device_draining(entry.drain);
                if let Some(holds) = body.t3_list_holds.clone() {
                    self.last_reported_t3_holds = Some(holds);
                }
                {
                    let mut keepalive = self
                        .heartbeat_keepalive
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    keepalive.last_sent = tokio::time::Instant::now();
                    keepalive.payload = Some(body);
                    keepalive.weight_units = weight_units;
                    keepalive.reserve_units = reserve_units;
                    keepalive.mem_free_cap = mem_free_cap;
                    keepalive.unsupported = false;
                }
                Ok(true)
            }
            Err(err) if is_heartbeat_unsupported(&err) => {
                self.heartbeat_unsupported = true;
                self.heartbeat_keepalive
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .unsupported = true;
                tracing::warn!(
                    "device heartbeat endpoint unsupported by server ({err:#}); disabling periodic heartbeats until restart"
                );
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }

    /// Records the server-reported `drain` flag for this device, logging transitions.
    pub(super) fn set_server_device_draining(&mut self, draining: bool) {
        if self.server_device_draining != draining {
            if draining {
                tracing::info!(
                    "device {} is draining on server; pausing local Antigravity usage CLI probes",
                    self.ctx.device
                );
            } else {
                tracing::info!(
                    "device {} is no longer draining on server; resuming local Antigravity usage CLI probes",
                    self.ctx.device
                );
            }
            self.server_device_draining = draining;
        }
    }

    /// Whether this device is currently draining either on the server (`device.drain = true`)
    /// or locally for a graceful self-restart / external deploy drain.
    pub(super) fn device_draining(&mut self, now: Timestamp) -> bool {
        self.server_device_draining || self.self_restart_draining(now)
    }

    fn client(&self) -> &Client {
        &self.ctx.client
    }

    fn is_home(&self, board: &Board) -> bool {
        self.hosts(board) && board.status == BoardStatus::Active
    }

    /// An autopilot board with this device among its homes, whatever its status.
    fn hosts(&self, board: &Board) -> bool {
        board.autopilot && board.home_devices.contains(&self.ctx.device)
    }

    /// An active board with this device among its homes that is not on autopilot and has
    /// automatic verdict judges enabled: its pending proposals get verdict judges, and the
    /// board gets nothing else from this daemon (`docs/DESIGN.md`, "Daemon dispatch", Boards
    /// off autopilot).
    fn judges_proposals(&self, board: &Board) -> bool {
        !board.autopilot
            && board.status == BoardStatus::Active
            && board.verdict_judges
            && board.home_devices.contains(&self.ctx.device)
    }

    /// Dispatches the boards this device runs: in pull mode (default when the server supports
    /// `dispatch-claim-v1`), renews active managed run leases, pulls capability-matched work
    /// via `POST /v1/dispatch/claim`, executes zero-LLM merges/housekeeping via
    /// [`DeterministicRunner`], and delivers device sticky wakes. Falls back cleanly to
    /// legacy 45-minute board-lease dispatch against older servers returning 404/405 (or when
    /// `dispatch_mode = "legacy"`).
    pub async fn reconcile(&mut self, now: Timestamp) -> Result<()> {
        let reconcile_deadline = tokio::time::Instant::now() + self.timing.reconcile_budget;
        // A board that did not ask for a slot again in the last pass lost its place.
        if let Some(last) = self.last_pass.replace(now) {
            self.worker_turns.keep_asked_since(last);
            self.judge_turns.keep_asked_since(last);
            self.verdict_turns.keep_asked_since(last);
        }
        self.running = None;
        // Before the boards are dispatched, so that a hold past this age is written anew
        // in this pass.
        self.state.holds.retain(|_, at| now - *at < HOLD_KEPT);
        self.state.hold_notes.retain(|_, at| now - *at < HOLD_KEPT);
        self.reload_config();
        let boards = self.client().boards().await?;
        self.boards = boards.iter().map(|b| (b.slug.clone(), b.clone())).collect();
        self.reconcile_paused_boards(&boards, now).await;
        self.refresh_usage(now).await;
        if let Err(err) = self.check_quota_auto_resume(now).await {
            tracing::warn!("quota auto-resume check: {err:#}");
        }

        if self.is_pull_mode()
            && Box::pin(self.reconcile_pull(&boards, now, reconcile_deadline)).await?
        {
            return Ok(());
        }

        if self.self_restart_draining(now) {
            return Ok(());
        }

        // Legacy board-lease dispatch path (used when `dispatch_mode = "legacy"` or when an
        // older server returns 404/405 for `POST /v1/dispatch/claim`).
        // The boards off autopilot come after the dispatched ones, which so get the
        // device's free runs first.
        let mut off_autopilot = Vec::new();
        for board in &boards {
            if !self.is_home(board) {
                self.failures.remove(&board.slug);
                self.dispatch_renewed.remove(&board.slug);
                // A paused board keeps its dispatcher named and starts no worker.
                if self.hosts(board) && board.status == BoardStatus::Paused {
                    self.clear_board_missing_project_hold(&board.slug);
                    continue;
                }
                if board.coordinator.as_ref() == Some(&self.dispatch_agent()) {
                    self.release(&board.slug).await;
                }
                if self.judges_proposals(board) {
                    off_autopilot.push(board);
                } else {
                    self.clear_board_missing_project_hold(&board.slug);
                    if !board.autopilot && !board.verdict_judges {
                        // Turning verdict judges off ends lease-less judge rights on the
                        // server; drop tracked runs so they neither leak in daemon.db nor
                        // trigger a spurious JUDGE_RETRY delay if re-enabled later.
                        let dropped: Vec<JudgeRun> = self
                            .state
                            .judges
                            .iter()
                            .filter(|r| r.board == board.slug)
                            .cloned()
                            .collect();
                        for run in &dropped {
                            self.record_drop(
                                "reconcile_dropped_judge",
                                Some(&board.slug),
                                run.tasks.first(),
                                None,
                                "autopilot and verdict_judges are both disabled on this board",
                                serde_json::to_value(run).unwrap_or_default(),
                                now,
                            );
                            if let Some(run_id) = run.run_id.as_deref() {
                                let _ = self.db.update_local_run_state(
                                    run_id,
                                    LocalRunState::Cancelled,
                                    None,
                                    now,
                                );
                            } else if let Some(thread) = run.thread.as_deref() {
                                let _ = self.db.finish_local_run_by_session(
                                    thread,
                                    LocalRunState::Cancelled,
                                    now,
                                );
                            }
                        }
                        self.state.judges.retain(|r| r.board != board.slug);
                        for run in dropped {
                            if let Some(wt_id) = run.worktree_id.as_deref() {
                                self.cleanup_worktree(wt_id, now).await;
                            }
                        }
                    }
                }
                continue;
            }
            if let Err(err) = Box::pin(self.dispatch(board, now)).await {
                tracing::warn!("dispatcher of {}: {err:#}", board.slug);
            }
        }
        for board in off_autopilot {
            // What keeps a board's proposals from their verdicts is written to the
            // device's trail, once until it is over.
            let subject = format!("the verdict judges of {}", board.slug);
            match self.judge_proposals(board, now).await {
                Ok(()) => self.hold_ended("verdicts", &subject),
                Err(err) => {
                    tracing::warn!("{subject}: {err:#}");
                    let cause = format!("{err:#}");
                    self.record_hold("verdicts", &board.slug, &subject, 0, &cause, now);
                }
            }
        }
        let boards = &self.boards;
        self.failures.retain(|slug, _| boards.contains_key(slug));
        let dropped_workers: Vec<(TaskId, Worker)> = self
            .state
            .workers
            .iter()
            .filter(|(task, _)| !boards.contains_key(&task.board()))
            .map(|(task, w)| (task.clone(), w.clone()))
            .collect();
        let dropped_judges: Vec<JudgeRun> = self
            .state
            .judges
            .iter()
            .filter(|r| !boards.contains_key(&r.board))
            .cloned()
            .collect();
        let dropped_owed: Vec<(Owed, &'static str)> = self
            .state
            .owed
            .iter()
            .filter_map(|step| {
                if !boards.contains_key(step.board()) {
                    Some((step.clone(), "board no longer present on server"))
                } else if now - step.at() >= WAKE_TTL {
                    Some((step.clone(), "owed step exceeded WAKE_TTL before reconcile"))
                } else {
                    None
                }
            })
            .collect();
        let mut dropped_worktrees: Vec<String> = Vec::new();
        for (task, worker) in &dropped_workers {
            let board_slug = task.board();
            self.record_drop(
                "reconcile_dropped_worker",
                Some(&board_slug),
                Some(task),
                None,
                "board no longer present on server",
                serde_json::to_value(worker).unwrap_or_default(),
                now,
            );
            let _ =
                self.db
                    .finish_local_runs_for_task("worker", task, LocalRunState::Cancelled, now);
            if let Some(wt_id) = worker.worktree_id.clone() {
                dropped_worktrees.push(wt_id);
            }
        }
        for run in &dropped_judges {
            self.record_drop(
                "reconcile_dropped_judge",
                Some(&run.board),
                run.tasks.first(),
                None,
                "board no longer present on server",
                serde_json::to_value(run).unwrap_or_default(),
                now,
            );
            if let Some(run_id) = run.run_id.as_deref() {
                let _ = self
                    .db
                    .update_local_run_state(run_id, LocalRunState::Cancelled, None, now);
            } else if let Some(thread) = run.thread.as_deref() {
                let _ = self
                    .db
                    .finish_local_run_by_session(thread, LocalRunState::Cancelled, now);
            }
            if let Some(wt_id) = run.worktree_id.clone() {
                dropped_worktrees.push(wt_id);
            }
        }
        for (step, cause) in &dropped_owed {
            self.record_drop(
                "reconcile_dropped_owed",
                Some(step.board()),
                match step {
                    Owed::Release { task, .. } => Some(task),
                    Owed::Answer { .. } => None,
                },
                None,
                cause,
                serde_json::to_value(step).unwrap_or_default(),
                now,
            );
        }
        let boards = &self.boards;
        self.state
            .workers
            .retain(|task, _| boards.contains_key(&task.board()));
        self.state.judges.retain(|r| boards.contains_key(&r.board));
        for wt_id in dropped_worktrees {
            self.cleanup_worktree(&wt_id, now).await;
        }
        self.cleanup_ended_worktrees(now).await;
        let boards = &self.boards;
        self.state
            .worker_retry
            .retain(|task, at| *at > now && boards.contains_key(&task.board()));
        self.state
            .worker_skips
            .retain(|task, _| boards.contains_key(&task.board()));
        self.state.idle_notices.retain(|task, n| {
            boards.contains_key(&task.board()) && now - n.noticed < USAGE_STOP_KEPT
        });
        self.state
            .owed
            .retain(|step| boards.contains_key(step.board()) && now - step.at() < WAKE_TTL);
        self.state
            .usage_stops
            .retain(|_, at| now - *at < USAGE_STOP_KEPT);
        self.dispatch_renewed
            .retain(|slug, _| boards.contains_key(slug));
        self.retain_board_warnings();
        self.reconcile_stale_local_runs(now).await;
        self.reconcile_local_interactive_agents_budgeted(now, reconcile_deadline, true)
            .await;
        self.reconcile_local_antigravity_agents(now).await;
        if let Err(err) = self.poll_pr_watches(now).await {
            tracing::warn!("polling PR watches: {err:#}");
        }
        self.sync_resource_ledger(now);
        self.save_at(now)
    }

    fn project_for_run_target(
        &self,
        board: &Board,
        explicit_repo: Option<&str>,
        task: Option<&Task>,
        lease_repos: &[String],
    ) -> Option<(Option<String>, PathBuf)> {
        project_for_target_repo_config(&self.ctx.config, board, explicit_repo, task, lease_repos)
    }

    /// Resolves the [`Runner`] and [`RunHandle`] responsible for `agent`, checking active
    /// `managed_runs` first and then falling back to `AgentSource` in `self.runners`.
    fn resolve_runner_for_agent(&self, agent: &AgentId) -> (Arc<dyn Runner>, RunHandle) {
        if let Some(run) = self
            .state
            .managed_runs
            .values()
            .find(|r| r.agent_id.as_ref() == Some(agent))
            && let Some(native_id) = &run.native_id
            && let Ok(runner) = self.runners.resolve(Some(&run.runner))
        {
            let mut handle = RunHandle::new(&run.runner, native_id).with_agent_id(agent.clone());
            if let Some(wd) = &run.worktree_path {
                handle = handle.with_workdir(wd);
            }
            return (runner, handle);
        }
        let kind = if let Some(host) = self.interactive_host_for_source(agent.source()) {
            host.kind()
        } else {
            match agent.source() {
                AgentSource::T3 => "t3",
                AgentSource::Orca => "orca",
                AgentSource::Antigravity => "acp",
                _ => self.runner.kind(),
            }
        };
        let runner = self
            .runners
            .resolve(Some(kind))
            .unwrap_or_else(|_| Arc::clone(&self.runner));
        let handle = RunHandle::new(runner.kind(), agent.native()).with_agent_id(agent.clone());
        (runner, handle)
    }

    fn check_host_project(
        &self,
        board: &Board,
    ) -> std::result::Result<(Option<String>, PathBuf), MissingLocalProject> {
        check_host_project_config(&self.ctx.config, &self.ctx.home, board)
    }

    fn host_project_for_run_with_leases(
        &self,
        board: &Board,
        task: Option<&Task>,
        lease_repos: &[String],
    ) -> std::result::Result<(Option<String>, PathBuf), MissingLocalProject> {
        self.host_project_for_run_target(board, None, task, lease_repos)
    }

    fn host_project_for_run_target(
        &self,
        board: &Board,
        explicit_repo: Option<&str>,
        task: Option<&Task>,
        lease_repos: &[String],
    ) -> std::result::Result<(Option<String>, PathBuf), MissingLocalProject> {
        let config_path = self.ctx.home.config_path();
        let Some((repo, project)) =
            self.project_for_run_target(board, explicit_repo, task, lease_repos)
        else {
            return Err(MissingLocalProject::Unconfigured {
                detail: no_project_for_run_at(
                    board,
                    explicit_repo,
                    task,
                    lease_repos,
                    &config_path,
                ),
            });
        };
        if folder_gone(&project) {
            return Err(MissingLocalProject::FolderGone {
                detail: folder_gone_at(board, &project, &config_path),
                path: project,
            });
        }
        Ok((repo, project))
    }

    /// The active [`Runner`]'s live status for `thread` (whether it is runnable and whether a
    /// turn is currently active or queued), read within [`Timing::thread_check`].
    async fn thread_status(&self, thread: &str, project: Option<&Path>) -> Result<RunnerStatus> {
        let limit = self.timing.thread_check;
        let mut handle = RunHandle::new(self.runner.kind(), thread);
        if let Some(project) = project {
            handle = handle.with_workdir(project);
        }
        match tokio::time::timeout(limit, self.runner.status(&handle)).await {
            Ok(status) => status,
            Err(_) => Err(TimedOut(format!("{} status {thread}", self.runner.kind())).into()),
        }
    }

    async fn agent_thread_status(
        &self,
        agent: &AgentId,
        project: Option<&Path>,
    ) -> Result<RunnerStatus> {
        if let Some(host) = self.interactive_host_for_source(agent.source())
            && self.runner.kind() != host.kind()
        {
            let session_id = agent.native();
            return match tokio::time::timeout(
                self.timing.thread_check,
                host.session_info(session_id),
            )
            .await
            {
                Ok(Ok(Some(info))) => Ok(RunnerStatus {
                    state: if info.archived {
                        crate::runner::RunnerState::Gone
                    } else if info.busy {
                        crate::runner::RunnerState::Running
                    } else {
                        crate::runner::RunnerState::Idle
                    },
                    runnable: info.runnable(project),
                    busy: info.busy,
                    runtime: Some(info.runtime),
                    workdir: info.worktree,
                    runs: info.runs,
                    reason: None,
                }),
                Ok(Ok(None)) => Ok(RunnerStatus {
                    state: crate::runner::RunnerState::Gone,
                    runnable: false,
                    busy: false,
                    runtime: None,
                    workdir: None,
                    runs: None,
                    reason: None,
                }),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(TimedOut(format!("{} status {session_id}", host.kind())).into()),
            };
        }
        self.thread_status(agent.native(), project).await
    }

    /// Handles one event: queues its wake-ups and advances `last_seq`. Returns true when the
    /// boards should be reconciled. On an error nothing is queued and `last_seq` stays.
    pub async fn on_event(&mut self, event: &Event, now: Timestamp) -> Result<bool> {
        if event.event_type == EventType::AgentStateChanged {
            self.note_state(event, now);
            if event.payload["to"] == "paused"
                && let Ok(agent) = event.actor.parse::<AgentId>()
            {
                let at = self.state.usage_stops.entry(agent).or_insert(event.at);
                *at = (*at).max(event.at);
            }
            // Track local T3 threads halted by hooks while a board is paused so `board resume`
            // wakes them too (`agent-board-619`).
            if let Some(stop) = event.payload.get("stop").filter(|v| v.is_object())
                && let Ok(agent) = event.actor.parse::<AgentId>()
                && self.matches_interactive_host_source(agent.source())
            {
                let same_device = stop
                    .get("device")
                    .and_then(|v| v.as_str())
                    .map(|d| d == self.ctx.device.as_str())
                    .unwrap_or_else(|| {
                        self.agents
                            .get(&agent)
                            .is_some_and(|s| s.agent.device == self.ctx.device)
                    });
                if same_device {
                    let stopped_at = stop
                        .get("at")
                        .and_then(|v| serde_json::from_value::<Timestamp>(v.clone()).ok())
                        .unwrap_or(event.at);
                    let cause = stop
                        .get("cause")
                        .and_then(|v| v.as_str())
                        .unwrap_or("board paused")
                        .to_owned();
                    let closing_step_ran = stop
                        .get("closing_step_ran")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let mut dirty = false;
                    if let Some(boards) = stop.get("boards").and_then(|v| v.as_array()) {
                        for slug in boards
                            .iter()
                            .filter_map(|v| v.as_str())
                            .filter_map(|s| s.parse::<BoardSlug>().ok())
                        {
                            let paused_at = match self.boards.get(&slug) {
                                Some(b) if b.status == BoardStatus::Paused => b.paused_at,
                                _ => continue,
                            };
                            let entry =
                                self.state.pause_interrupts.entry(slug).or_insert_with(|| {
                                    PauseInterruptState {
                                        paused_at,
                                        ..Default::default()
                                    }
                                });
                            if entry.cancelled_run_threads.contains(agent.native()) {
                                continue;
                            }
                            entry
                                .stopped_threads
                                .entry(agent.clone())
                                .and_modify(|existing| {
                                    existing.stopped_at = existing.stopped_at.max(stopped_at);
                                    existing.closing_step_ran |= closing_step_ran;
                                })
                                .or_insert_with(|| StoppedThread {
                                    stopped_at,
                                    cause: cause.clone(),
                                    closing_step_ran,
                                });
                            dirty = true;
                        }
                    }
                    if dirty {
                        let _ = self.db.save_kv_json(
                            "pause_interrupts",
                            &self.state.pause_interrupts,
                            now,
                        );
                    }
                }
            }
            // Back at work: a notice that it was away no longer holds.
            if event.payload["to"] == "running"
                && let Ok(agent) = event.actor.parse::<AgentId>()
            {
                for queue in self.state.wakes.values_mut() {
                    queue.wakes.retain(
                        |w| !matches!(&w.about, WakeAbout::Idle { away, .. } if *away == agent),
                    );
                }
                self.state.wakes.retain(|_, queue| !queue.wakes.is_empty());
                self.state.idle_notices.retain(|_, n| n.away != agent);
                self.state
                    .owed
                    .retain(|o| !matches!(o, Owed::Release { away, .. } if *away == agent));
            }
        }
        let cleared_merge_backoff = self.merge_backoffs.on_event(event);
        let cleared_review_wait = self.review_waits.on_event(event);
        let cleared_llm_spawn_backoff = self.llm_spawn_backoffs.on_event(event);
        if event.event_type == EventType::DeviceUpdated
            && event.payload.get("device").and_then(|v| v.as_str())
                == Some(self.ctx.device.as_str())
            && let Some(drain) = event.payload.get("drain").and_then(|v| v.as_bool())
        {
            self.set_server_device_draining(drain);
        }
        if event.event_type == EventType::BoardUpdated
            && let Some(slug) = event.board.as_ref()
            && let Some(status_str) = event.payload.get("status").and_then(|v| v.as_str())
        {
            if status_str == "paused" {
                if let Some(board) = self.boards.get_mut(slug) {
                    board.status = BoardStatus::Paused;
                    board.paused_at = Some(event.at);
                }
                self.interrupt_for_paused_board(slug, Some(event.at), true, now)
                    .await;
            } else {
                if let Some(board) = self.boards.get_mut(slug) {
                    if let Ok(parsed) =
                        serde_json::from_value::<BoardStatus>(serde_json::json!(status_str))
                    {
                        board.status = parsed;
                    }
                    board.paused_at = None;
                }
                if status_str == "active" {
                    self.resume_stopped_threads(slug, now);
                } else if self.state.pause_interrupts.remove(slug).is_some() {
                    let _ =
                        self.db
                            .save_kv_json("pause_interrupts", &self.state.pause_interrupts, now);
                }
            }
        }
        let (mut reconcile, wakes) = self.examine(event).await?;
        reconcile |= cleared_merge_backoff;
        reconcile |= cleared_review_wait;
        reconcile |= cleared_llm_spawn_backoff;
        reconcile |= self.note_for_dispatch(event, now);
        for (board, agent, about) in wakes {
            let wake = Wake {
                board,
                about,
                queued_at: now,
                forwarded: false,
                resent: false,
            };
            self.queue(agent, wake);
        }
        if event.event_type == EventType::AskCreated
            && let Some(host) = self.interactive_host.as_ref()
            && !self.ctx.config.auto_surface_ask_reasons().is_empty()
            && let Some(ask_id) = event.payload["id"].as_i64()
            && let Some(task_id) = event.task.clone()
            && let Some((attempt, guard)) =
                begin_auto_surface_attempt(&self.auto_surfaced_asks, ask_id)
        {
            let dispatch_agent = self.dispatch_agent();
            let dispatch_runtime = self.dispatch_runtime();
            let client = self.client().with_agent(Some(dispatch_agent.clone()));
            let device = self.ctx.device.clone();
            let config = self.ctx.config.clone();
            let host_source = host.agent_source();
            tokio::spawn(async move {
                match run_auto_surface_ask(
                    &client,
                    &dispatch_agent,
                    dispatch_runtime,
                    &device,
                    &config,
                    host_source,
                    ask_id,
                    &task_id,
                    attempt,
                    guard,
                    Some(now),
                )
                .await
                {
                    Ok(true) => {
                        tracing::info!(
                            "auto-surfaced {task_id} (ask #{ask_id}) into local interactive host on {device}"
                        );
                    }
                    Ok(false) => {}
                    Err(err) => {
                        tracing::warn!(
                            "auto-surfacing {task_id} (ask #{ask_id}) on {device} failed (attempt {attempt}/{AUTO_SURFACE_MAX_ATTEMPTS}): {err:#}"
                        );
                    }
                }
            });
        }
        self.state.last_seq = Some(self.state.last_seq.unwrap_or(0).max(event.seq));
        Ok(reconcile)
    }

    /// Evaluates `[interactive_host] auto_surface_ask_reasons` for one newly created ask and,
    /// when eligible on this device, surfaces `task_id` into the local interactive host via
    /// `POST /v1/tasks/{id}/surface`. Returns `Ok(true)` when surfacing was triggered, or
    /// `Ok(false)` when ineligible, already handled, or another device already surfaced the task.
    pub async fn try_auto_surface_ask(&mut self, ask_id: i64, task_id: &TaskId) -> Result<bool> {
        let Some(host) = self.interactive_host.as_ref() else {
            return Ok(false);
        };
        if self.ctx.config.auto_surface_ask_reasons().is_empty() {
            return Ok(false);
        }
        let Some((attempt, guard)) = begin_auto_surface_attempt(&self.auto_surfaced_asks, ask_id)
        else {
            return Ok(false);
        };
        let dispatch_agent = self.dispatch_agent();
        let dispatch_runtime = self.dispatch_runtime();
        let client = self.client().with_agent(Some(dispatch_agent.clone()));
        run_auto_surface_ask(
            &client,
            &dispatch_agent,
            dispatch_runtime,
            &self.ctx.device,
            &self.ctx.config,
            host.agent_source(),
            ask_id,
            task_id,
            attempt,
            guard,
            None,
        )
        .await
    }

    /// What the dispatcher of the event's board, when this device runs it now, takes from it:
    /// an answer to an asker that is no T3 thread, which no daemon can wake, and the
    /// server's idle notices, whose repeat for an owner still away releases the task.
    /// Returns true when a step is owed.
    fn note_for_dispatch(&mut self, event: &Event, now: Timestamp) -> bool {
        // In pull mode, server-scheduled Housekeeping & Goal runs replace local owed steps
        // and idle_notices tracking so state.owed/idle_notices never leak on home devices.
        if self.dispatch_claim_supported == Some(true)
            || self.ctx.config.dispatch_mode == DispatchMode::Pull
        {
            return false;
        }
        let Some(slug) = event.board.as_ref().filter(|s| self.dispatching(s)) else {
            return false;
        };
        let dispatcher = self.dispatch_agent();
        match event.event_type {
            EventType::AskAnswered => {
                let asker = event.payload["agent"]
                    .as_str()
                    .and_then(|a| a.parse::<AgentId>().ok());
                let (Some(ask), Some(asker)) = (event.payload["id"].as_i64(), asker) else {
                    return false;
                };
                if self.owns_agent_source(asker.source()) {
                    return false;
                }
                let check_gone = asker.source() != AgentSource::Dispatch;
                self.owe(Owed::Answer {
                    board: slug.clone(),
                    ask,
                    asker,
                    check_gone,
                    noted: false,
                    at: now,
                })
            }
            EventType::TaskUpdated if event.payload.get("idle_doing").is_some() => {
                let away = event.payload["away"]
                    .as_str()
                    .and_then(|a| a.parse::<AgentId>().ok());
                let since =
                    serde_json::from_value::<Timestamp>(event.payload["idle_doing"].clone());
                let (Some(task), Some(away), Ok(since)) = (&event.task, away, since) else {
                    return false;
                };
                if away == dispatcher {
                    return false;
                }
                let repeat = self
                    .state
                    .idle_notices
                    .get(task)
                    .is_some_and(|n| n.away == away && n.since == since);
                let late_first = event.at - since >= DOING_IDLE_TWICE;
                if !repeat && !late_first {
                    let notice = IdleNotice {
                        away,
                        since,
                        noticed: event.at,
                    };
                    self.state.idle_notices.insert(task.clone(), notice);
                    return false;
                }
                self.state.idle_notices.remove(task);
                self.owe(Owed::Release {
                    board: slug.clone(),
                    task: task.clone(),
                    away,
                    since,
                    noticed: event.at,
                    noted: false,
                    at: now,
                })
            }
            // A finished task may complete the goal: its review is due once the board rests.
            EventType::TaskDone => {
                self.state.goal_due.insert(slug.clone(), event.task.clone());
                false
            }
            _ => false,
        }
    }

    /// Handles every event after `last_seq` through the paged events endpoint.
    pub async fn catch_up(&mut self, now: Timestamp) -> Result<bool> {
        let mut reconcile = false;
        loop {
            let since = self.state.last_seq;
            let page = self.client().events(since, None, Some(200)).await?;
            for event in &page.events {
                reconcile |= self.handle(event, now).await;
            }
            if page.events.is_empty() || Some(page.next_since) == since {
                break;
            }
            self.state.last_seq = Some(page.next_since);
        }
        Ok(reconcile)
    }

    /// Handles an event from the feed. One that fails on a transient error (the server
    /// restarting, the network down) is kept for [`Self::retry_failed`]; either way the feed
    /// moves past it, so one bad event cannot stall the daemon.
    async fn handle(&mut self, event: &Event, now: Timestamp) -> bool {
        match self.on_event(event, now).await {
            Ok(reconcile) => reconcile,
            Err(err) => {
                if is_transient(&err) {
                    tracing::warn!("event #{}: {err:#}; retrying later", event.seq);
                    if !self.state.retry.iter().any(|e| e.seq == event.seq) {
                        self.state.retry.push(event.clone());
                    }
                    if self.state.retry.len() > RETRY_EVENTS_MAX {
                        let dropped = self.state.retry.remove(0);
                        tracing::warn!("event #{}: too many to retry; dropped", dropped.seq);
                        self.record_drop(
                            "event_retry_dropped",
                            dropped.board.as_ref(),
                            dropped.task.as_ref(),
                            None,
                            &format!(
                                "event retry queue exceeded RETRY_EVENTS_MAX ({RETRY_EVENTS_MAX})"
                            ),
                            serde_json::to_value(&dropped).unwrap_or_default(),
                            now,
                        );
                    }
                } else {
                    tracing::warn!("event #{}: {err:#}", event.seq);
                    self.record_drop(
                        "event_non_transient",
                        event.board.as_ref(),
                        event.task.as_ref(),
                        None,
                        &format!("non-transient event handling error: {err:#}"),
                        serde_json::to_value(event).unwrap_or_default(),
                        now,
                    );
                }
                self.state.last_seq = Some(self.state.last_seq.unwrap_or(0).max(event.seq));
                false
            }
        }
    }

    /// Handles again the events that failed on a transient error, dropping those older than
    /// [`RETRY_EVENTS_FOR`] or failing for good. Returns true when the boards should be
    /// reconciled. An event leaves the list only once settled, so a retry cut short keeps
    /// it. A server that does not answer at all stops the round: the rest wait for the next
    /// tick untried, so an outage costs one request timeout, not one per event. An event
    /// the server answers with an error does not hold up the others.
    pub async fn retry_failed(&mut self, now: Timestamp) -> bool {
        let mut expired = Vec::new();
        self.state.retry.retain(|event| {
            let keep = now - event.at <= RETRY_EVENTS_FOR;
            if !keep {
                tracing::warn!("event #{}: still failing; dropped", event.seq);
                expired.push(event.clone());
            }
            keep
        });
        for ev in expired {
            self.record_drop(
                "event_retry_dropped",
                ev.board.as_ref(),
                ev.task.as_ref(),
                None,
                &format!(
                    "event exceeded RETRY_EVENTS_FOR ({}s)",
                    RETRY_EVENTS_FOR.num_seconds()
                ),
                serde_json::to_value(&ev).unwrap_or_default(),
                now,
            );
        }
        let mut reconcile = false;
        for event in self.state.retry.clone() {
            let settled = match self.on_event(&event, now).await {
                Ok(again) => {
                    reconcile |= again;
                    true
                }
                Err(err) if is_transient(&err) => {
                    if is_unreachable(&err) {
                        tracing::warn!("event #{}: {err:#}; retrying the rest later", event.seq);
                        break;
                    }
                    false
                }
                Err(err) => {
                    tracing::warn!("event #{}: {err:#}; dropped", event.seq);
                    self.record_drop(
                        "event_non_transient",
                        event.board.as_ref(),
                        event.task.as_ref(),
                        None,
                        &format!("non-transient event retry error: {err:#}"),
                        serde_json::to_value(&event).unwrap_or_default(),
                        now,
                    );
                    true
                }
            };
            if settled {
                self.state.retry.retain(|e| e.seq != event.seq);
            }
        }
        reconcile
    }
}

/// `text` cut to the server's note limit, ending in an ellipsis when cut.
pub(crate) fn clip_note(text: String) -> String {
    let max = crate::ops::limits().note_chars;
    if text.chars().count() <= max {
        return text;
    }
    let mut cut: String = text.chars().take(max - 1).collect();
    cut.push('…');
    cut
}

pub(crate) async fn add_note(
    client: &Client,
    task: &TaskId,
    agent: &AgentId,
    kind: NoteKind,
    text: String,
) -> Result<()> {
    client
        .add_note(
            task,
            &AddNote {
                agent: agent.clone(),
                kind,
                text,
            },
        )
        .await?;
    Ok(())
}

/// Sets a held task (`doing`, `blocked`, or `review`) back to `open`.
///
/// Uses `POST /v1/tasks/{id}/release` when the task has an owner, and `PATCH /v1/tasks/{id}`
/// with `status: open` when it has no owner (which clears `blocked_reason`, whereas `/release`
/// refuses ownerless tasks with `403 forbidden`).
pub(crate) async fn reopen_held_task(client: &Client, agent: &AgentId, task: &Task) -> Result<()> {
    if task.owner.is_some() {
        client.task_action(&task.id, "release").await?;
    } else {
        client
            .update_task(
                &task.id,
                &UpdateTask {
                    agent: Some(agent.clone().into()),
                    version: task.version,
                    status: Some(TaskStatus::Open),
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
            )
            .await?;
    }
    Ok(())
}

/// Is this a failure that may pass on its own: an unreachable/timed-out transport, a 5xx
/// (or 408/429) server/proxy error, or a transient OS I/O error? Local parse/decode/logic
/// errors and 4xx client errors are NOT transient and are never retried for 30 minutes
/// (`agent-board-539`).
pub fn is_transient(err: &anyhow::Error) -> bool {
    if let Some(server) = err.chain().find_map(|c| c.downcast_ref::<ServerError>()) {
        return !server.status.is_client_error()
            || matches!(
                server.status,
                reqwest::StatusCode::REQUEST_TIMEOUT | reqwest::StatusCode::TOO_MANY_REQUESTS
            );
    }
    for cause in err.chain() {
        if let Some(req) = cause.downcast_ref::<reqwest::Error>() {
            return req.is_connect() || req.is_timeout() || req.is_request() || req.is_body();
        }
        if let Some(relay) = cause.downcast_ref::<RelayFailure>() {
            return matches!(relay, RelayFailure::Unreachable | RelayFailure::Slow);
        }
        if cause.downcast_ref::<TimedOut>().is_some() {
            return true;
        }
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>() {
            return matches!(
                io_err.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::UnexpectedEof
            );
        }
        let msg = cause.to_string();
        if msg.starts_with("the board server may be restarting")
            || msg.starts_with("server answered 5")
            || msg.starts_with("server answered 429")
            || msg.starts_with("server answered 408")
        {
            return true;
        }
    }
    false
}

/// Whether a `PUT /v1/devices/{name}/heartbeat` error indicates an older server that does not
/// implement the endpoint (`404 Not Found` or `405 Method Not Allowed`, whether structured JSON
/// or plain Axum fallback response).
fn is_heartbeat_unsupported(err: &anyhow::Error) -> bool {
    crate::client::is_endpoint_unsupported(err)
}

/// Proof that this process is the only `board watch` for its `$BOARD_HOME`: an exclusive
/// lock on `state/watch.lock`, which holds the owner's pid. The system releases it when
/// the process exits, however it exits, so a restart under launchd or systemd takes it.
#[derive(Debug)]
pub struct WatchLock {
    _file: std::fs::File,
}

/// Takes the [`WatchLock`] of `home`, or says which process holds it.
pub fn lock_watch(home: &Home) -> Result<WatchLock> {
    use std::io::{Read as _, Seek as _, Write as _};
    let dir = home.state_dir();
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = dir.join("watch.lock");
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let mut holder = String::new();
            // Best effort: the pid only names the holder in the message.
            let _ = file.read_to_string(&mut holder);
            let holder = match holder.trim().parse::<u32>() {
                Ok(pid) => format!("pid {pid}"),
                Err(_) => "another process".to_owned(),
            };
            anyhow::bail!(
                "board watch is already running for {} ({holder} holds {}); stop it before starting another, or set BOARD_HOME to another device's home",
                home.root().display(),
                path.display()
            );
        }
        Err(std::fs::TryLockError::Error(err)) => {
            return Err(err).with_context(|| format!("locking {}", path.display()));
        }
    }
    file.set_len(0)?;
    file.rewind()?;
    writeln!(file, "{}", std::process::id())?;
    Ok(WatchLock { _file: file })
}

/// Runs the daemon until interrupted or stopped (or one pass with `once`). Refuses to
/// start while another daemon runs for the same `$BOARD_HOME`.
#[allow(clippy::disallowed_methods)] // top-level daemon loop wall-clock boundary
pub async fn run(home: Home, once: bool) -> Result<()> {
    let _lock = lock_watch(&home)?;
    // Listen first, so a stop during start-up is handled once the loop runs.
    let mut shutdown = Shutdown::listen()?;
    let ctx = Ctx::load(home, None, Some(crate::client::REQUEST_TIMEOUT))?;
    let attached_t3 = crate::interactive_host::t3::resolve_t3_for_watch(&ctx.config);
    let interactive_host: Option<Arc<dyn InteractiveHost>> = attached_t3
        .as_ref()
        .map(|(_, host)| Arc::clone(host))
        .or_else(|| crate::interactive_host::orca::resolve_orca_for_watch(&ctx.config));
    let secondary_interactive_hosts = crate::interactive_host::resolve_secondary_hosts_for_watch(
        &ctx.config,
        interactive_host.as_deref(),
    );
    let interactive_runner: Option<Arc<dyn Runner>> = attached_t3.as_ref().map(|(t3, _)| {
        Arc::new(T3Runner::new(Arc::new(t3.clone()), ctx.home.clone())) as Arc<dyn Runner>
    });
    if let Some(host) = &interactive_host {
        tracing::info!(
            "watching as device {} with interactive host `{}`",
            ctx.device,
            host.kind()
        );
    } else {
        tracing::info!(
            "watching as device {} without interactive host (pure ACP / headless mode)",
            ctx.device
        );
    }
    if !secondary_interactive_hosts.is_empty() {
        let kinds: Vec<&str> = secondary_interactive_hosts
            .iter()
            .map(|h| h.kind())
            .collect();
        tracing::info!(
            "reconciling secondary local interactive host(s) on {}: {}",
            ctx.device,
            kinds.join(", ")
        );
    }
    // Hooks of this home reach the server through the relay while the daemon runs; without
    // it they call the server directly, so a relay that cannot start costs only speed.
    let drain = Arc::new(crate::relay::DrainControl::new());
    let _relay = if once {
        None
    } else {
        start_relay(&ctx, Arc::clone(&drain))
    };
    let reachability = Arc::new(ServerReachability::new());
    let (config_tx, rpc_task, report_task) = if once {
        (None, None, None)
    } else {
        let (tx, rx) = tokio::sync::watch::channel(ctx.config.clone());
        let task = device_rpc::spawn_with_reachability_and_home(
            ctx.client.clone(),
            ctx.device.clone(),
            rx.clone(),
            interactive_host.clone(),
            secondary_interactive_hosts.clone(),
            ctx.home.clone(),
            shutdown.clone(),
            Arc::clone(&reachability),
        );
        let reporter = crate::host_report::spawn_periodic_with_reachability(
            ctx.client.clone(),
            ctx.device.clone(),
            rx,
            shutdown.clone(),
            Arc::clone(&reachability),
        );
        (Some(tx), Some(task), Some(reporter))
    };
    let quota_provider = ctx.config.quota_bucket().provider;
    let acp_bin = ctx
        .config
        .acp_runner
        .as_ref()
        .and_then(|c| c.resolved_bin());
    let usage_source = UsageSource::for_provider(
        ctx.config
            .usage_provider()
            .or_else(|| (quota_provider == "antigravity").then_some("antigravity")),
        acp_bin,
    );
    let host_memory = device::host_memory();
    if host_memory.is_none() {
        tracing::warn!(
            "the memory of this host could not be read; without `runs_at_once` in config.toml the device runs {} agents at once",
            device::FALLBACK_RUNS
        );
    }
    let mut daemon =
        Daemon::new_with_interactive_host(ctx, interactive_host.clone(), interactive_runner)
            .with_extra_interactive_hosts(secondary_interactive_hosts.clone())
            .with_default_run_limit(device::default_run_limit(host_memory))
            .with_host_memory(host_memory)
            .with_memory_probe(Arc::new(memory_gate::OsMemoryProbe))
            .with_drain_control(drain)
            .with_reachability(reachability);
    daemon.config_tx = config_tx;
    daemon.usage_source = usage_source;
    daemon.warn_unregistered_runners_once();
    // Probe `/healthz` for initial cursor (when missing) and `dispatch-claim-v1` capability.
    match daemon.client().health().await {
        Ok(health) => {
            if daemon.state.last_seq.is_none() {
                daemon.state.last_seq = health["seq"].as_i64();
            }
            if daemon.ctx.config.dispatch_mode == DispatchMode::Auto {
                daemon.set_dispatch_claim_supported(health_supports_dispatch_claim(&health));
            }
        }
        Err(err) if daemon.state.last_seq.is_none() => {
            shutdown_interactive_hosts(&interactive_host, &secondary_interactive_hosts).await;
            return Err(err);
        }
        Err(err) => {
            tracing::debug!("probing /healthz on startup: {err:#}");
        }
    }
    if once {
        let once_res: Result<()> = async {
            if let Err(err) = daemon.send_heartbeat(Utc::now()).await {
                tracing::warn!("device heartbeat: {err:#}");
            }
            daemon.reconcile(Utc::now()).await?;
            let mut reconcile = daemon.retry_failed(Utc::now()).await;
            reconcile |= daemon.catch_up(Utc::now()).await?;
            if reconcile {
                daemon.reconcile(Utc::now()).await?;
            }
            daemon.flush(Utc::now()).await;
            if let Err(err) = daemon.flush_telemetry_outbox(Utc::now()).await {
                tracing::warn!("flushing telemetry outbox: {err:#}");
            }
            if let Err(err) = daemon.send_heartbeat(Utc::now()).await {
                tracing::warn!("device heartbeat: {err:#}");
            }
            daemon.save()
        }
        .await;
        shutdown_interactive_hosts(&interactive_host, &secondary_interactive_hosts).await;
        return once_res;
    }
    let result = daemon.follow(&mut shutdown).await;
    if let Some(rpc_task) = rpc_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), rpc_task).await;
    }
    if let Some(report_task) = report_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), report_task).await;
    }
    shutdown_interactive_hosts(&interactive_host, &secondary_interactive_hosts).await;
    result
}

async fn shutdown_interactive_hosts(
    primary: &Option<Arc<dyn InteractiveHost>>,
    secondary: &[Arc<dyn InteractiveHost>],
) {
    if let Some(host) = primary {
        host.shutdown().await;
    }
    for host in secondary {
        host.shutdown().await;
    }
}

/// Starts the hook relay for `ctx`'s home with the server and token `ctx` loaded, or says
/// why not and carries on without it.
fn start_relay(ctx: &Ctx, drain: Arc<crate::relay::DrainControl>) -> Option<crate::relay::Relay> {
    let started = ctx.config.require_login().and_then(|(server, _)| {
        let token = ctx.client.token().context("no device token")?;
        crate::relay::start_with_drain(&ctx.home, server, token.to_owned(), drain)
    });
    match started {
        Ok(relay) => {
            tracing::info!("serving hooks on {}", relay.path().display());
            Some(relay)
        }
        Err(err) => {
            tracing::warn!("hooks will call the server directly: {err:#}");
            None
        }
    }
}

/// A request to stop: Ctrl-C, SIGTERM from launchd or systemd stopping the service, or a
/// [`Stopper`]. Once asked, it stays asked.
#[derive(Clone)]
pub struct Shutdown {
    asked: tokio::sync::watch::Receiver<bool>,
}

/// Asks the daemon following a [`Shutdown`] to stop.
pub struct Stopper(tokio::sync::watch::Sender<bool>);

impl Stopper {
    pub fn stop(&self) {
        self.0.send_replace(true);
    }
}

impl Shutdown {
    /// Stops on Ctrl-C or SIGTERM.
    pub fn listen() -> Result<Self> {
        let (stopper, shutdown) = Self::manual();
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let mut interrupt = signal(SignalKind::interrupt()).context("listening for SIGINT")?;
            let mut terminate = signal(SignalKind::terminate()).context("listening for SIGTERM")?;
            tokio::spawn(async move {
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                }
                stopper.stop();
            });
        }
        #[cfg(not(unix))]
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                stopper.stop();
            }
        });
        Ok(shutdown)
    }

    /// Stops when the returned [`Stopper`] says so.
    pub fn manual() -> (Stopper, Self) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (Stopper(tx), Self { asked: rx })
    }

    /// Resolves when the daemon is asked to stop.
    pub async fn wait(&mut self) {
        // Every stopper gone without asking: never.
        if self.asked.wait_for(|asked| *asked).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// What the follow loop does next.
enum Step {
    Event(String),
    Flush,
    LocalInteractiveSync,
    Reconcile,
    Heartbeat,
    DrainCheck,
    DrainPoll,
}

/// RAII guard marking `DrainControl` attached while `Daemon::follow` is actively polling it.
struct DrainAttachedGuard(Arc<crate::relay::DrainControl>);

impl DrainAttachedGuard {
    fn attach(drain: Arc<crate::relay::DrainControl>) -> Self {
        drain.set_attached(true);
        Self(drain)
    }
}

impl Drop for DrainAttachedGuard {
    fn drop(&mut self) {
        self.0.set_attached(false);
    }
}

impl Daemon {
    /// Reconciles at once, then follows the event stream, flushing, heartbeating and
    /// reconciling on their ticks, also while the stream is down, until `shutdown` asks it
    /// to stop. Each step races the request to stop, so a step that waits on a server or
    /// `t3` never delays the exit; every step is safe to cut short.
    pub async fn follow(&mut self, shutdown: &mut Shutdown) -> Result<()> {
        let (bg_stopper, bg_shutdown) = Shutdown::manual();
        let bg_guard = StopOnDrop(bg_stopper);
        let archive_task = telemetry::spawn_archive_worker(
            self.telemetry_archive_context(),
            self.clock.clone(),
            self.archive_config_tx.subscribe(),
            Arc::clone(&self.archive_notify),
            bg_shutdown.clone(),
        );
        let keepalive_task = spawn_heartbeat_keepalive(
            Arc::clone(&self.heartbeat_keepalive),
            self.client().clone(),
            self.ctx.device.clone(),
            self.db.clone(),
            Arc::clone(&self.reachability),
            self.clock.clone(),
            self.timing.heartbeat_every,
            bg_shutdown,
        );
        let res = self.follow_loop(shutdown).await;
        drop(bg_guard);
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            let _ = archive_task.await;
            let _ = keepalive_task.await;
        })
        .await;
        res
    }

    async fn follow_loop(&mut self, shutdown: &mut Shutdown) -> Result<()> {
        let _drain_guard = DrainAttachedGuard::attach(Arc::clone(&self.drain));
        let drain_notify = self.drain.notify_handle();
        let first = self.timing.reconnect_first;
        let mut delay = first;
        let mut reconcile_tick = tokio::time::interval(self.timing.reconcile_every);
        reconcile_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut local_interactive_sync_tick =
            tokio::time::interval(self.timing.local_interactive_sync_every);
        local_interactive_sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut flush_tick = tokio::time::interval(self.timing.flush_every);
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut heartbeat_tick = tokio::time::interval(self.timing.heartbeat_every);
        heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut drain_poll_tick = tokio::time::interval(self.timing.drain_poll_every);
        drain_poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut was_draining = false;
        let mut reconcile_needed = false;
        if self
            .run_step(Step::Heartbeat, &mut reconcile_needed, shutdown)
            .await?
        {
            return self.stop().await;
        }
        if self
            .run_step(Step::Reconcile, &mut reconcile_needed, shutdown)
            .await?
        {
            return self.stop().await;
        }
        reconcile_tick.reset();
        local_interactive_sync_tick.reset();
        heartbeat_tick.reset();
        drain_poll_tick.reset();
        loop {
            let client = self.client().clone();
            let connected = tokio::select! {
                connected = client.event_stream(self.state.last_seq) => connected,
                () = shutdown.wait() => return self.stop().await,
            };
            let (sleep_delay, next_delay, unreachable_recovery_gen) = match connected {
                Ok(resp) => {
                    if self
                        .reachability
                        .record_reachable(ReachabilityLoop::EventStream, (self.clock)())
                    {
                        delay = first;
                        reconcile_needed = true;
                    }
                    tracing::info!(
                        "event stream open after #{}",
                        self.state.last_seq.unwrap_or(0)
                    );
                    // Re-scan local transcripts on stream (re)connect in case any run was
                    // orphaned server-side while this daemon was offline.
                    self.orphaned_transcripts_checked = false;
                    // The daemon runs for days: log each server build that differs from
                    // this one.
                    if let Some(warning) =
                        crate::client::take_skew_warning(crate::client::Reporter::Daemon)
                    {
                        tracing::warn!("{warning}");
                    }
                    let opened = tokio::time::Instant::now();
                    let mut stream = idle_limited(resp, self.timing.stream_idle).eventsource();
                    loop {
                        let draining = self.any_acp_drain_waiting();
                        if draining && !was_draining {
                            drain_poll_tick.reset();
                        }
                        was_draining = draining;
                        let has_interactive_hosts = self.has_reconcile_interactive_hosts();
                        let step = tokio::select! {
                            item = stream.next() => match item {
                                // The delay resets only after a stable connection (below),
                                // so a stream that drops after each event still backs off.
                                Some(Ok(message)) => Step::Event(message.data),
                                Some(Err(err)) => {
                                    if matches!(err, crate::sse::EventStreamError::Transport(_))
                                        && self.reachability.is_unreachable()
                                    {
                                        tracing::debug!("event stream: {err}");
                                    } else {
                                        tracing::warn!("event stream: {err}");
                                    }
                                    break;
                                }
                                None => break,
                            },
                            () = drain_notify.notified() => Step::DrainCheck,
                            _ = drain_poll_tick.tick(), if draining => Step::DrainPoll,
                            _ = flush_tick.tick() => Step::Flush,
                            _ = local_interactive_sync_tick.tick(), if has_interactive_hosts => Step::LocalInteractiveSync,
                            _ = reconcile_tick.tick() => Step::Reconcile,
                            _ = heartbeat_tick.tick() => Step::Heartbeat,
                            () = shutdown.wait() => return self.stop().await,
                        };
                        if self.run_step(step, &mut reconcile_needed, shutdown).await? {
                            return self.stop().await;
                        }
                    }
                    if opened.elapsed() >= STREAM_HEALTHY {
                        delay = first;
                    }
                    tracing::info!(
                        "event stream ended; reconnecting in {:.1}s",
                        delay.as_secs_f32()
                    );
                    (delay, (delay * 2).min(RECONNECT_MAX), None)
                }
                Err(err) if is_transient_unavailable(&err) => {
                    let decision = self.reachability.record_unreachable_and_log(
                        ReachabilityLoop::EventStream,
                        &err,
                        (self.clock)(),
                        delay.max(first),
                    );
                    (decision.wait, delay, Some(decision.recovery_gen))
                }
                Err(err) => {
                    self.reachability
                        .clear_loop_backoff(ReachabilityLoop::EventStream);
                    tracing::warn!(
                        "event stream: {err:#}; retrying in {:.1}s",
                        delay.as_secs_f32()
                    );
                    (delay, (delay * 2).min(RECONNECT_MAX), None)
                }
            };
            // Until the stream is back, leases are still renewed and wake-ups still sent.
            let reopen = tokio::time::sleep(sleep_delay);
            tokio::pin!(reopen);
            let reachability = Arc::clone(&self.reachability);
            let recovery_wait = async move {
                match unreachable_recovery_gen {
                    Some(seen) => reachability.wait_recovery_after(seen).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(recovery_wait);
            let mut woke_on_recovery = false;
            loop {
                let draining = self.any_acp_drain_waiting();
                if draining && !was_draining {
                    drain_poll_tick.reset();
                }
                was_draining = draining;
                let has_interactive_hosts = self.has_reconcile_interactive_hosts();
                let step = tokio::select! {
                    () = &mut reopen => break,
                    () = &mut recovery_wait => {
                        woke_on_recovery = true;
                        break;
                    }
                    () = drain_notify.notified() => Step::DrainCheck,
                    _ = drain_poll_tick.tick(), if draining => Step::DrainPoll,
                    _ = flush_tick.tick() => Step::Flush,
                    _ = local_interactive_sync_tick.tick(), if has_interactive_hosts => Step::LocalInteractiveSync,
                    _ = reconcile_tick.tick() => Step::Reconcile,
                    _ = heartbeat_tick.tick() => Step::Heartbeat,
                    () = shutdown.wait() => return self.stop().await,
                };
                if self.run_step(step, &mut reconcile_needed, shutdown).await? {
                    return self.stop().await;
                }
            }
            delay = if woke_on_recovery { first } else { next_delay };
        }
    }

    /// Runs `step` unless asked to stop first; true when asked.
    async fn run_step(
        &mut self,
        step: Step,
        reconcile_needed: &mut bool,
        shutdown: &mut Shutdown,
    ) -> Result<bool> {
        tokio::select! {
            done = self.step(step, reconcile_needed) => done.map(|()| false),
            () = shutdown.wait() => Ok(true),
        }
    }

    async fn step(&mut self, step: Step, reconcile_needed: &mut bool) -> Result<()> {
        let now = (self.clock)();
        match step {
            Step::Event(data) => match serde_json::from_str::<Event>(&data) {
                Ok(event) => *reconcile_needed |= self.handle(&event, now).await,
                Err(err) => tracing::warn!("unreadable event: {err}"),
            },
            Step::Flush => {
                if std::mem::take(reconcile_needed) {
                    self.reconcile_logged().await;
                }
                self.flush((self.clock)()).await;
                self.save()?;
            }
            Step::LocalInteractiveSync => {
                self.reconcile_local_interactive_running_agents(now).await;
            }
            Step::Reconcile => {
                *reconcile_needed |= self.retry_failed(now).await;
                self.reconcile_logged().await;
            }
            Step::Heartbeat => {
                self.heartbeat_logged(now).await;
            }
            Step::DrainCheck => {
                if self.any_acp_run_finished(now).await
                    && let Err(err) = self.renew_runs(now).await
                {
                    tracing::warn!("renewing runs during drain check: {err:#}");
                }
                self.check_external_drain(now).await;
                self.maybe_trigger_self_restart(now).await;
            }
            Step::DrainPoll => {
                let due_timeout = self.drain.is_timeout_due(now)
                    || self
                        .self_restart_drain_started_at
                        .is_some_and(|s| (now - s).num_seconds() >= SELF_RESTART_ACP_DRAIN_SECS);
                if (due_timeout || self.any_acp_run_finished(now).await)
                    && let Err(err) = self.renew_runs(now).await
                {
                    tracing::warn!("renewing runs during drain poll: {err:#}");
                }
                self.check_external_drain(now).await;
                self.maybe_trigger_self_restart(now).await;
            }
        }
        Ok(())
    }

    pub(crate) async fn heartbeat_logged(&mut self, now: Timestamp) {
        if !self
            .reachability
            .should_attempt(ReachabilityLoop::Heartbeat, now)
        {
            return;
        }
        let was_unsupported = self.heartbeat_unsupported;
        match self.send_heartbeat(now).await {
            Ok(true) => {
                self.reachability
                    .record_reachable(ReachabilityLoop::Heartbeat, now);
            }
            Ok(false) => {
                if !was_unsupported {
                    self.reachability
                        .record_reachable(ReachabilityLoop::Heartbeat, now);
                }
            }
            Err(err) if is_transient_unavailable(&err) => {
                self.reachability.record_unreachable_and_log(
                    ReachabilityLoop::Heartbeat,
                    &err,
                    now,
                    self.timing.heartbeat_every.saturating_mul(2),
                );
            }
            Err(err) => {
                self.reachability
                    .clear_loop_backoff(ReachabilityLoop::Heartbeat);
                tracing::warn!("device heartbeat: {err:#}");
            }
        }
    }

    pub(crate) async fn reconcile_logged(&mut self) {
        let now = (self.clock)();
        if !self
            .reachability
            .should_attempt(ReachabilityLoop::Reconcile, now)
        {
            return;
        }
        let budget = self.timing.reconcile_budget;
        match tokio::time::timeout(budget, self.reconcile(now)).await {
            Ok(Ok(())) => {
                self.reachability
                    .record_reachable(ReachabilityLoop::Reconcile, (self.clock)());
            }
            Ok(Err(err)) if is_transient_unavailable(&err) => {
                self.reachability.record_unreachable_and_log(
                    ReachabilityLoop::Reconcile,
                    &err,
                    (self.clock)(),
                    self.timing.reconcile_every.saturating_mul(2),
                );
            }
            Ok(Err(err)) => {
                self.reachability
                    .clear_loop_backoff(ReachabilityLoop::Reconcile);
                tracing::warn!("reconcile: {err:#}");
            }
            Err(_) => tracing::warn!(
                "reconcile: still running after {}s; stopped until the next tick",
                budget.as_secs()
            ),
        }
    }
}

fn health_supports_dispatch_claim(health: &serde_json::Value) -> bool {
    health["features"]
        .as_array()
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("dispatch-claim-v1")))
}

fn lookup_project_repo(config: &Config, repo: &str) -> Option<(Option<String>, PathBuf)> {
    if let Some(path) = config.projects.get(repo) {
        return Some((Some(repo.to_owned()), path.clone()));
    }
    let target = normalize_repo(repo)?;
    config.projects.iter().find_map(|(key, path)| {
        normalize_repo(key)
            .filter(|norm| norm == &target)
            .map(|norm| (Some(norm), path.clone()))
    })
}

/// The body of an event stream, ending in an error once no bytes (events or keep-alives)
/// came for `idle`: a half-open connection then reconnects instead of waiting forever.
fn idle_limited(
    resp: reqwest::Response,
    idle: Duration,
) -> impl futures_util::Stream<Item = std::io::Result<impl AsRef<[u8]>>> {
    let body = Box::pin(resp.bytes_stream());
    futures_util::stream::unfold(Some(body), move |body| async move {
        let mut body = body?;
        match tokio::time::timeout(idle, body.next()).await {
            Ok(Some(Ok(bytes))) => Some((Ok(bytes), Some(body))),
            Ok(Some(Err(err))) => Some((Err(std::io::Error::other(err)), Some(body))),
            Ok(None) => None,
            Err(_) => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("nothing received for {}s", idle.as_secs_f32()),
                )),
                None,
            )),
        }
    })
}

/// Maximum automatic surfacing attempts per ask id on retryable failures before giving up.
const AUTO_SURFACE_MAX_ATTEMPTS: u8 = 3;
/// Cap on completed ask ids retained in memory for replay deduplication.
const AUTO_SURFACE_TRACKER_LIMIT: usize = 4096;

#[derive(Debug, Clone, Copy, Default)]
struct AutoSurfaceAskState {
    in_flight: bool,
    done: bool,
    attempts: u8,
}

struct AutoSurfaceGuard {
    tracker: Arc<std::sync::Mutex<BTreeMap<i64, AutoSurfaceAskState>>>,
    ask_id: i64,
    finished: bool,
}

impl AutoSurfaceGuard {
    fn finish(mut self, done: bool) {
        self.finished = true;
        let mut map = self
            .tracker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = map.get_mut(&self.ask_id) {
            entry.in_flight = false;
            if done {
                entry.done = true;
            }
        }
    }
}

impl Drop for AutoSurfaceGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut map = self
                .tracker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = map.get_mut(&self.ask_id) {
                entry.in_flight = false;
            }
        }
    }
}

fn begin_auto_surface_attempt(
    tracker: &Arc<std::sync::Mutex<BTreeMap<i64, AutoSurfaceAskState>>>,
    ask_id: i64,
) -> Option<(u8, AutoSurfaceGuard)> {
    let mut map = tracker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if map.len() > AUTO_SURFACE_TRACKER_LIMIT {
        let excess = map.len().saturating_sub(AUTO_SURFACE_TRACKER_LIMIT / 2);
        let stale_keys: Vec<i64> = map
            .iter()
            .filter(|(k, v)| **k != ask_id && v.done && !v.in_flight)
            .take(excess)
            .map(|(k, _)| *k)
            .collect();
        for key in stale_keys {
            map.remove(&key);
        }
    }
    let entry = map.entry(ask_id).or_default();
    if entry.in_flight || entry.done || entry.attempts >= AUTO_SURFACE_MAX_ATTEMPTS {
        return None;
    }
    entry.in_flight = true;
    entry.attempts = entry.attempts.saturating_add(1);
    let attempt = entry.attempts;
    Some((
        attempt,
        AutoSurfaceGuard {
            tracker: Arc::clone(tracker),
            ask_id,
            finished: false,
        },
    ))
}

/// Returns true when `POST /v1/tasks/{id}/surface` returned `409 version_conflict`, indicating
/// another device/caller already has an in-flight or active surfaced interactive session for the
/// task (not a failure). Distinguishes this from `409 claim_refused` (real RPC/host failure).
fn is_surface_already_active_conflict(err: &anyhow::Error) -> bool {
    err.chain()
        .find_map(|c| c.downcast_ref::<crate::client::ServerError>())
        .is_some_and(|s| {
            s.status == reqwest::StatusCode::CONFLICT && s.code() == ErrorCode::VersionConflict
        })
}

fn is_retryable_auto_surface_error(err: &anyhow::Error) -> bool {
    match err
        .chain()
        .find_map(|c| c.downcast_ref::<crate::client::ServerError>())
    {
        Some(server) => {
            server.status.is_server_error()
                || matches!(
                    server.status,
                    reqwest::StatusCode::REQUEST_TIMEOUT | reqwest::StatusCode::TOO_MANY_REQUESTS
                )
                || server.code() == ErrorCode::ClaimRefused
        }
        // Network/transport/timeout error without a structured 4xx rejection: retryable.
        None => true,
    }
}

enum AutoSurfaceOutcome {
    Surfaced,
    Skipped,
}

#[allow(clippy::too_many_arguments)]
async fn run_auto_surface_ask(
    client: &Client,
    dispatch_agent: &AgentId,
    dispatch_runtime: Runtime,
    device: &DeviceName,
    config: &Config,
    host_source: AgentSource,
    ask_id: i64,
    task_id: &TaskId,
    attempt: u8,
    guard: AutoSurfaceGuard,
    at: Option<Timestamp>,
) -> Result<bool> {
    match auto_surface_ask_if_eligible(client, device, config, host_source, ask_id, task_id).await {
        Ok(AutoSurfaceOutcome::Surfaced) => {
            guard.finish(true);
            Ok(true)
        }
        Ok(AutoSurfaceOutcome::Skipped) => {
            guard.finish(true);
            Ok(false)
        }
        Err((surface_attempted, err)) => {
            let retryable = is_retryable_auto_surface_error(&err);
            let will_retry = retryable && attempt < AUTO_SURFACE_MAX_ATTEMPTS;
            guard.finish(!will_retry);
            if surface_attempted {
                record_auto_surface_failure_note(
                    client,
                    dispatch_agent,
                    dispatch_runtime,
                    device,
                    task_id,
                    ask_id,
                    attempt,
                    will_retry,
                    &err,
                    at,
                )
                .await;
            }
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn record_auto_surface_failure_note(
    client: &Client,
    dispatch_agent: &AgentId,
    dispatch_runtime: Runtime,
    device: &DeviceName,
    task_id: &TaskId,
    ask_id: i64,
    attempt: u8,
    will_retry: bool,
    err: &anyhow::Error,
    at: Option<Timestamp>,
) {
    let retry_clause = if will_retry {
        format!("retryable; attempt {attempt}/{AUTO_SURFACE_MAX_ATTEMPTS}, eligible to retry")
    } else {
        format!("non-retryable or max attempts reached ({attempt}/{AUTO_SURFACE_MAX_ATTEMPTS})")
    };
    let when = at
        .map(|t| format!(" at {}", t.to_rfc3339()))
        .unwrap_or_default();
    let text = clip_note(format!(
        "Auto-surface failed{when} for {task_id} (ask #{ask_id}) on {device} by {dispatch_agent} ({retry_clause}): {err:#}"
    ));

    let first = add_note(
        client,
        task_id,
        dispatch_agent,
        NoteKind::Note,
        text.clone(),
    )
    .await;
    let Err(note_err) = first else {
        return;
    };
    // Fresh daemons that have not yet dispatched a board may not have registered `dispatch:<device>`.
    let unregistered_agent = note_err
        .chain()
        .find_map(|c| c.downcast_ref::<crate::client::ServerError>())
        .is_some_and(|s| s.code() == ErrorCode::NotFound);
    if unregistered_agent {
        let reg = RegisterAgent {
            id: dispatch_agent.clone(),
            runtime: dispatch_runtime,
            device: device.clone(),
            role: AgentRole::Coordinator,
            title: Some(format!("dispatcher on {device}")),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: None,
        };
        if let Err(reg_err) = client.register(&reg).await {
            tracing::warn!(
                "registering {dispatch_agent} before recording auto-surface failure note on {task_id}: {reg_err:#}"
            );
            return;
        }
        if let Err(retry_err) =
            add_note(client, task_id, dispatch_agent, NoteKind::Note, text).await
        {
            tracing::warn!(
                "recording Trail Rule note for failed auto-surface of {task_id} (ask #{ask_id}) on {device}: {retry_err:#}"
            );
        }
    } else {
        tracing::warn!(
            "recording Trail Rule note for failed auto-surface of {task_id} (ask #{ask_id}) on {device}: {note_err:#}"
        );
    }
}

async fn auto_surface_ask_if_eligible(
    client: &Client,
    device: &DeviceName,
    config: &Config,
    host_source: AgentSource,
    ask_id: i64,
    task_id: &TaskId,
) -> std::result::Result<AutoSurfaceOutcome, (bool, anyhow::Error)> {
    let reasons = config.auto_surface_ask_reasons();
    if reasons.is_empty() {
        return Ok(AutoSurfaceOutcome::Skipped);
    }
    let ask = client.ask(ask_id).await.map_err(|e| (false, e))?;
    if crate::task_surface::should_auto_surface_ask(&ask, host_source, reasons).is_none() {
        return Ok(AutoSurfaceOutcome::Skipped);
    }
    let detail = client.task(task_id).await.map_err(|e| (false, e))?;
    if detail.task.status.is_closed() {
        return Ok(AutoSurfaceOutcome::Skipped);
    }
    if detail
        .task
        .owner
        .as_ref()
        .is_some_and(|owner| owner.source() == host_source)
    {
        return Ok(AutoSurfaceOutcome::Skipped);
    }
    let board = client
        .board(&detail.task.board)
        .await
        .map_err(|e| (false, e))?;
    let has_local_project = detail
        .task
        .repo
        .as_deref()
        .and_then(|r| lookup_project_repo(config, r))
        .is_some_and(|(_, p)| p.is_dir())
        || board
            .repos
            .iter()
            .any(|r| lookup_project_repo(config, r).is_some_and(|(_, p)| p.is_dir()))
        || config
            .board_projects
            .get(&detail.task.board)
            .is_some_and(|p| p.is_dir());
    if !has_local_project {
        return Ok(AutoSurfaceOutcome::Skipped);
    }
    match client
        .surface_task(
            task_id,
            &board_proto::SurfaceTaskRequest {
                device: Some(device.clone()),
                ask_id: Some(ask_id),
            },
        )
        .await
    {
        Ok(_) => Ok(AutoSurfaceOutcome::Surfaced),
        Err(err) if is_surface_already_active_conflict(&err) => {
            tracing::debug!(
                "auto-surface skipped for {task_id} (ask #{ask_id}) on {device}: already surfaced or in flight ({err:#})"
            );
            Ok(AutoSurfaceOutcome::Skipped)
        }
        Err(err) if crate::client::error_code(&err) == Some(ErrorCode::InvalidTransition) => {
            tracing::debug!(
                "auto-surface skipped for {task_id} (ask #{ask_id}) on {device}: task or ask closed before surfacing ({err:#})"
            );
            Ok(AutoSurfaceOutcome::Skipped)
        }
        Err(err) => Err((true, err)),
    }
}

#[cfg(test)]
mod tests;
