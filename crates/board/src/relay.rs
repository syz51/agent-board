//! The device daemon's relay for hooks: `board watch` serves the hooks of its `$BOARD_HOME`
//! on a Unix socket and forwards their requests to the server over kept-alive connections,
//! so a hook that calls the server pays for no TLS handshake and no token lookup.
//!
//! - The socket is `$BOARD_HOME/run/hook.sock`, in a directory only its user may enter
//!   (0700), with mode 0600. The relay serves only peers with its own user id.
//! - Each request names its agent in `x-board-agent`, which the relay forwards unchanged
//!   with the device token; it never adds an identity of its own. It forwards only the
//!   routes hooks call, and a route with an agent in its path only for that same agent, so a
//!   hook can do through the relay only what it could do with the token itself.
//! - A hook asks the relay first (`GET /relay`, answered by the relay itself) and uses it
//!   only when it answers at once with the hook's own build and server; otherwise the hook
//!   calls the server directly. The relay reloads the server and token when `config.toml`
//!   changes (`board login` rewrites it).
//! - When the relay gets no answer from the server, or refuses a request itself, it says so
//!   in [`RELAY_HEADER`], so the hook judges the server as it would have directly and never
//!   blames it for the relay.
//! - A hook whose probe gets no answer within [`PROBE`] closes its connection, often before
//!   the relay accepts it, and calls the server directly. The relay counts these and says
//!   how many in one line every [`EARLY_REPORT`], not one warning each.

use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt as _, FileTypeExt as _, MetadataExt as _, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use anyhow::{Context as _, Result};
use axum::body::{Body, Bytes};
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use board_proto::{
    AGENT_HEADER, AgentId, AgentSource, AgentState, AgentStateUpdate, BUILT_HEADER, COMMIT_HEADER,
    Timestamp, VERSION_HEADER,
};
use chrono::{TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, watch};

use crate::client::Client;
use crate::config::{Config, Home, load_token};
use crate::local_db::{LocalDb, ResourceEntry, ResourceOrigin};

/// Set by the relay on an answer it made itself: `unreachable` (no connection to the
/// server), `slow` (no answer in time) or `refused` (not forwarded).
pub const RELAY_HEADER: &str = "x-board-relay";
/// The relay's own route, answered with its [`Status`].
pub const STATUS_PATH: &str = "/relay";
/// Control route for bounded graceful ACP drain before restarting `board watch`
/// (`POST /relay/drain` to start/query drain, `GET /relay/drain` to poll status).
pub const DRAIN_PATH: &str = "/relay/drain";
/// Default bounded timeout (seconds) for graceful ACP drain before restarting `board watch`.
pub const DEFAULT_DRAIN_TIMEOUT_SECS: i64 = 300;
/// Maximum allowed bounded drain timeout (seconds).
pub const MAX_DRAIN_TIMEOUT_SECS: i64 = 600;
/// Brief grace window after an external drain finishes while waiting for launchd/systemd to
/// stop `board watch`; prevents new pull claims from sneaking in before `SIGTERM`.
pub const POST_DRAIN_GRACE_SECS: i64 = 15;
/// Largest request body accepted on [`DRAIN_PATH`].
const DRAIN_BODY_MAX: usize = 4096;
/// How long `POST /relay/drain` waits for the attached daemon loop to acknowledge the drain
/// request before returning its initial [`DrainStatus`].
const DRAIN_ACK_WAIT: Duration = Duration::from_secs(3);
/// The relay's directory in `$BOARD_HOME`, and the socket in it.
const DIR: &str = "run";
const SOCKET: &str = "hook.sock";
/// Largest request body the relay forwards: a batch of touches is well under it.
const BODY_MAX: usize = 1 << 20;
/// Time for opening a connection to the server, TLS included; past it the server counts as
/// unreachable, as for a hook calling it directly.
const UPSTREAM_CONNECT: Duration = Duration::from_millis(500);
/// Short bounded backoff before retrying a fast transient upstream connect error or
/// retryable reverse-proxy `502`/`503` (and `504` on non-cursor GETs).
const RETRY_BACKOFF: Duration = Duration::from_millis(50);
/// Bounds one forwarded request. Longer than any hook's budget, so the hook gives up first
/// and judges the server slow, but short enough that a connection that died silently (a
/// Mac waking from sleep) leaves the pool soon.
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(2);
/// How long an idle connection to the server is kept for the next hook.
const UPSTREAM_IDLE: Duration = Duration::from_secs(300);
/// How often the relay asks the server for its health on two connections at once, so the
/// pool keeps the two a hook's heartbeat and snapshot use, and drops dead ones.
const KEEP_WARM: Duration = Duration::from_secs(30);
/// How long a hook waits for the relay's status; past it, the hook calls the server.
const PROBE: Duration = Duration::from_millis(100);
/// Debug builds only: how many milliseconds a hook waits for the relay's [`STATUS_PATH`]
/// probe before passing it by, instead of [`PROBE`]. Tests set it so busy CI runners do
/// not spuriously trip the 100 ms probe timeout; release builds ignore it.
pub const PROBE_ENV: &str = "BOARD_RELAY_PROBE_MS";
/// Upper bound on a debug [`PROBE_ENV`] override so a misconfigured test cannot hang.
const PROBE_OVERRIDE_MAX: Duration = Duration::from_secs(10);
/// How often the relay says how many hooks closed their connection before it accepted it.
const EARLY_REPORT: Duration = Duration::from_secs(600);
/// Default weighted cost units accounted in `daemon.db`'s `resource_ledger` for an active
/// interactive session.
const INTERACTIVE_COST_UNITS: u32 = 2;
/// How long an interactive `resource_ledger` entry may go without a hook refresh before the
/// relay prunes it as crashed/abandoned (well above `PostToolUse`'s 60s heartbeat).
pub const INTERACTIVE_STALE: Duration = Duration::from_secs(600);

/// The relay's socket for `home`.
pub fn socket_path(home: &Home) -> PathBuf {
    home.root().join(DIR).join(SOCKET)
}

/// This process's effective user id.
fn own_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

/// What the relay says about itself at [`STATUS_PATH`]: a hook uses it only when all three
/// match its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub version: String,
    pub commit: String,
    pub server: String,
}

impl Status {
    fn of(server: &str) -> Self {
        Self {
            version: board_proto::VERSION.to_owned(),
            commit: crate::COMMIT.to_owned(),
            server: server.to_owned(),
        }
    }
}

/// Optional JSON body sent to `POST /relay/drain`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainRequest {
    /// Bounded seconds to wait for active ACP runs to finish (`0..=600`, default `300`).
    #[serde(default)]
    pub timeout_secs: Option<i64>,
    /// Target binary commit being deployed/restarted to, for Trail Rule records.
    #[serde(default)]
    pub target_commit: Option<String>,
    /// Short caller-supplied reason (default `"upgrade"`), for Trail Rule records.
    #[serde(default)]
    pub reason: Option<String>,
}

/// JSON response returned by `POST /relay/drain` and `GET /relay/drain`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainStatus {
    /// Whether the daemon is currently holding new pull claims for this drain.
    pub draining: bool,
    /// Whether the daemon loop has processed the current drain request (after finishing any
    /// in-flight reconcile pass and refreshing active ACP runs).
    pub acknowledged: bool,
    /// Whether it is safe to stop and restart `board watch` now.
    pub ready_to_restart: bool,
    /// `true` when drain finished because no active ACP runs remain.
    pub drained: bool,
    /// `true` when drain hit its bounded timeout with active ACP runs remaining.
    pub timed_out: bool,
    /// Active ACP run ids currently tracked by the daemon.
    pub active_acp_runs: Vec<String>,
    /// Number of active ACP runs (`active_acp_runs.len()`).
    pub active_acp_count: usize,
    /// Seconds elapsed since this drain started (`0` when idle).
    pub waited_secs: i64,
    /// Bounded timeout in seconds for this drain (`0` when idle).
    pub timeout_secs: i64,
}

/// Terminal outcome recorded by the daemon when an external drain completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainOutcome {
    Drained,
    TimedOut,
    RecordFailed,
}

/// Point-in-time snapshot of an active drain cycle inspected by the daemon loop.
#[derive(Debug, Clone)]
pub struct DrainSnapshot {
    pub epoch: u64,
    pub started_at: Timestamp,
    pub timeout_secs: i64,
    pub target_commit: Option<String>,
    pub reason: String,
    pub started_recorded: bool,
    pub drained_at: Option<Timestamp>,
    pub timed_out_at: Option<Timestamp>,
}

#[derive(Debug, Default)]
struct DrainState {
    epoch: u64,
    acked_epoch: u64,
    active: bool,
    ready_to_restart: bool,
    started_at: Option<Timestamp>,
    timeout_secs: i64,
    target_commit: Option<String>,
    reason: String,
    started_recorded: bool,
    drained_at: Option<Timestamp>,
    timed_out_at: Option<Timestamp>,
    active_acp_runs: Vec<String>,
}

/// Shared coordination handle between the `hook.sock` relay and `Daemon` for bounded
/// external deploy drain (`POST/GET /relay/drain`).
#[derive(Debug)]
pub struct DrainControl {
    state: Mutex<DrainState>,
    daemon_notify: Arc<Notify>,
    ack_tx: watch::Sender<u64>,
    daemon_attached: AtomicBool,
}

impl Default for DrainControl {
    fn default() -> Self {
        Self::new()
    }
}

impl DrainControl {
    pub fn new() -> Self {
        let (ack_tx, _) = watch::channel(0);
        Self {
            state: Mutex::new(DrainState::default()),
            daemon_notify: Arc::new(Notify::new()),
            ack_tx,
            daemon_attached: AtomicBool::new(false),
        }
    }

    /// Marks whether a `Daemon::follow` loop is actively servicing drain notifications.
    pub fn set_attached(&self, attached: bool) {
        self.daemon_attached.store(attached, Ordering::Release);
    }

    /// Notification woken whenever `POST /relay/drain` requests a drain.
    pub fn notify_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.daemon_notify)
    }

    /// Starts (or joins an in-progress) bounded external drain cycle. Returns `(epoch, wait)`
    /// where `wait` is `true` when an attached daemon loop has not yet acknowledged `epoch`.
    pub fn request(
        &self,
        req: DrainRequest,
        now: Timestamp,
        post_finish_grace_secs: i64,
    ) -> (u64, bool) {
        let timeout_secs = req
            .timeout_secs
            .unwrap_or(DEFAULT_DRAIN_TIMEOUT_SECS)
            .clamp(0, MAX_DRAIN_TIMEOUT_SECS);
        let target_commit = req
            .target_commit
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let reason = req
            .reason
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "upgrade".to_owned());

        let (epoch, need_ack) = {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            // If a prior completed cycle's grace window has elapsed, reset before starting fresh.
            if st.active
                && let Some(finished_at) = st.drained_at.or(st.timed_out_at)
                && now - finished_at >= TimeDelta::seconds(post_finish_grace_secs)
            {
                st.active = false;
                st.ready_to_restart = false;
            }
            if !st.active {
                st.epoch = st.epoch.saturating_add(1);
                st.active = true;
                st.ready_to_restart = false;
                st.started_at = Some(now);
                st.timeout_secs = timeout_secs;
                st.target_commit = target_commit;
                st.reason = reason;
                st.started_recorded = false;
                st.drained_at = None;
                st.timed_out_at = None;
                st.active_acp_runs.clear();
            } else {
                if st.target_commit.is_none() {
                    st.target_commit = target_commit;
                }
                // Never extend an active drain past its original bound; allow tightening it.
                if req.timeout_secs.is_some() && timeout_secs < st.timeout_secs {
                    st.timeout_secs = timeout_secs;
                }
            }
            (st.epoch, st.acked_epoch < st.epoch)
        };
        self.daemon_notify.notify_one();
        let should_wait = need_ack && self.daemon_attached.load(Ordering::Acquire);
        (epoch, should_wait)
    }

    /// Waits up to `timeout` for the daemon loop to acknowledge `epoch`.
    pub async fn wait_for_ack(&self, epoch: u64, timeout: Duration) {
        let mut rx = self.ack_tx.subscribe();
        if *rx.borrow() >= epoch {
            return;
        }
        let _ = tokio::time::timeout(timeout, rx.wait_for(|seen| *seen >= epoch)).await;
    }

    /// Current drain status for `GET/POST /relay/drain`.
    pub fn status(&self, now: Timestamp) -> DrainStatus {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let acknowledged = st.epoch > 0 && st.acked_epoch >= st.epoch;
        let waited_secs = if let Some(started) = st.started_at {
            let end = st.drained_at.or(st.timed_out_at).unwrap_or(now);
            (end - started).num_seconds().max(0)
        } else {
            0
        };
        DrainStatus {
            draining: st.active,
            acknowledged,
            ready_to_restart: st.ready_to_restart,
            drained: st.drained_at.is_some(),
            timed_out: st.timed_out_at.is_some(),
            active_acp_count: st.active_acp_runs.len(),
            active_acp_runs: st.active_acp_runs.clone(),
            waited_secs,
            timeout_secs: if st.started_at.is_some() {
                st.timeout_secs
            } else {
                0
            },
        }
    }

    /// Returns `true` while an external drain is actively holding new pull claims (including
    /// the brief `post_finish_grace_secs` window after drain completes while waiting for
    /// launchd/systemd to stop the daemon). Automatically clears an expired post-finish grace
    /// window so the daemon resumes normal dispatch if no restart arrives.
    pub fn is_holding_claims(&self, now: Timestamp, post_finish_grace_secs: i64) -> bool {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !st.active {
            return false;
        }
        if let Some(finished_at) = st.drained_at.or(st.timed_out_at) {
            if now - finished_at < TimeDelta::seconds(post_finish_grace_secs) {
                return true;
            }
            tracing::warn!(
                "external deploy drain completed {post_finish_grace_secs}s ago without stopping board watch; resuming dispatch"
            );
            st.active = false;
            st.ready_to_restart = false;
            return false;
        }
        if let Some(started_at) = st.started_at {
            let hard_cap = st.timeout_secs.saturating_add(post_finish_grace_secs);
            if now - started_at >= TimeDelta::seconds(hard_cap) {
                tracing::warn!(
                    "external deploy drain exceeded {hard_cap}s hard bound without completing; resuming dispatch"
                );
                st.active = false;
                st.ready_to_restart = false;
                return false;
            }
        }
        true
    }

    /// Returns `true` when an external drain is actively waiting for in-flight ACP runs to
    /// finish (not yet drained or timed out).
    pub fn is_waiting_for_acp(&self) -> bool {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.active && st.drained_at.is_none() && st.timed_out_at.is_none()
    }

    /// Returns `true` when an active external drain has reached or passed its bounded timeout.
    pub fn is_timeout_due(&self, now: Timestamp) -> bool {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !st.active || st.drained_at.is_some() || st.timed_out_at.is_some() {
            return false;
        }
        st.started_at
            .is_some_and(|s| (now - s).num_seconds() >= st.timeout_secs)
    }

    /// Returns the active drain cycle for the daemon to evaluate, if any.
    pub fn snapshot(&self) -> Option<DrainSnapshot> {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !st.active {
            return None;
        }
        Some(DrainSnapshot {
            epoch: st.epoch,
            started_at: st.started_at?,
            timeout_secs: st.timeout_secs,
            target_commit: st.target_commit.clone(),
            reason: st.reason.clone(),
            started_recorded: st.started_recorded,
            drained_at: st.drained_at,
            timed_out_at: st.timed_out_at,
        })
    }

    /// Updates an in-progress drain cycle after the daemon checks active ACP runs.
    pub fn record_progress(
        &self,
        epoch: u64,
        started_recorded: bool,
        active_acp_runs: Vec<String>,
    ) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if st.epoch != epoch {
            return;
        }
        st.acked_epoch = epoch;
        st.started_recorded = started_recorded;
        st.active_acp_runs = active_acp_runs;
        st.ready_to_restart = false;
        let _ = self.ack_tx.send(epoch);
    }

    /// Marks the drain cycle finished (`Drained`, `TimedOut`, or `RecordFailed`).
    pub fn finish(
        &self,
        epoch: u64,
        outcome: DrainOutcome,
        active_acp_runs: Vec<String>,
        keep_holding: bool,
        now: Timestamp,
    ) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if st.epoch != epoch {
            return;
        }
        st.acked_epoch = epoch;
        st.active = keep_holding;
        st.ready_to_restart = true;
        st.active_acp_runs = active_acp_runs;
        match outcome {
            DrainOutcome::Drained => {
                st.drained_at = Some(now);
                st.timed_out_at = None;
            }
            DrainOutcome::TimedOut => {
                st.timed_out_at = Some(now);
                st.drained_at = None;
            }
            DrainOutcome::RecordFailed => {
                st.active = false;
            }
        }
        let _ = self.ack_tx.send(epoch);
    }
}

/// The routes hooks call. One that names an agent in its path is allowed only for the
/// agent the request names in [`AGENT_HEADER`], in the client's encoding of its id.
fn hook_route(method: &Method, path: &str, agent: &AgentId) -> bool {
    let Some(rest) = path.strip_prefix("/v1/") else {
        return false;
    };
    let own = crate::client::enc(agent.as_str());
    let segments: Vec<&str> = rest.split('/').collect();
    match segments.as_slice() {
        ["agents"] | ["touches"] => method == Method::POST,
        ["snapshot"] | ["boards"] | ["tasks"] | ["runs"] => method == Method::GET,
        ["agents", id] => method == Method::GET && *id == own,
        ["agents", id, "state"] => method == Method::POST && *id == own,
        ["agents", id, "handoff"] => method == Method::GET && *id == own,
        // The record of a launch the device limit refused (`hook/launch.rs`).
        ["tasks", id, "notes"] => {
            method == Method::POST && id.parse::<board_proto::TaskId>().is_ok()
        }
        _ => false,
    }
}

/// The relay serving on its socket; dropping it stops serving and removes the socket.
#[derive(Debug)]
pub struct Relay {
    path: PathBuf,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    early: Arc<AtomicU64>,
}

impl Relay {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Connections closed before the relay accepted them, not yet reported.
    pub fn early_closes(&self) -> u64 {
        self.early.load(Ordering::Relaxed)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        // A socket left behind refuses connections, and hooks then call the server directly
        // until the next daemon replaces it.
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => tracing::warn!("removing {}: {err}", self.path.display()),
        }
    }
}

/// Starts serving hooks of `home`, forwarding to `server` with `token` (as the daemon
/// loaded them from the home) until `config.toml` changes. The caller must hold the home's
/// watch lock, so a socket already there is a stale one and is replaced.
pub fn start(home: &Home, server: &str, token: String) -> Result<Relay> {
    start_with_drain(home, server, token, Arc::new(DrainControl::new()))
}

/// Like [`start`], attaching `drain` so `POST/GET /relay/drain` coordinates bounded ACP
/// drain directly with the running `Daemon` loop.
pub fn start_with_drain(
    home: &Home,
    server: &str,
    token: String,
    drain: Arc<DrainControl>,
) -> Result<Relay> {
    let path = socket_path(home);
    let uid = own_uid();
    let dir = path.parent().context("the relay socket has a directory")?;
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err).with_context(|| format!("creating {}", dir.display())),
    }
    let meta =
        std::fs::symlink_metadata(dir).with_context(|| format!("reading {}", dir.display()))?;
    anyhow::ensure!(
        meta.is_dir() && meta.uid() == uid,
        "{} is not a directory owned by this user; remove it and restart board watch",
        dir.display()
    );
    if meta.mode() & 0o777 != 0o700 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("making {} private", dir.display()))?;
    }
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("removing {}", path.display())),
    }
    let listener =
        UnixListener::bind(&path).with_context(|| format!("binding {}", path.display()))?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("restricting {}", path.display()))?;
    let login = Login {
        stamp: config_stamp(home),
        base: server.trim_end_matches('/').to_owned(),
        token,
    };
    let upstream = Arc::new(Upstream::new(home.clone(), login, drain)?);
    let warm = upstream.clone();
    let keep_warm = tokio::spawn(async move {
        let mut tick = tokio::time::interval(KEEP_WARM);
        loop {
            tick.tick().await;
            warm.warm().await;
        }
    });
    let app = axum::Router::new()
        .route(STATUS_PATH, axum::routing::get(status))
        .route(
            DRAIN_PATH,
            axum::routing::get(drain_status)
                .post(request_drain)
                .layer(DefaultBodyLimit::max(DRAIN_BODY_MAX)),
        )
        .fallback(relay)
        .with_state(upstream);
    let early = Arc::new(AtomicU64::new(0));
    let listener = SameUser {
        inner: listener,
        uid,
        early: early.clone(),
    };
    let serve = tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            tracing::warn!("the hook relay stopped: {err:#}");
        }
    });
    let count = early.clone();
    let report = tokio::spawn(async move {
        let mut tick = tokio::time::interval(EARLY_REPORT);
        // The first tick is at once.
        tick.tick().await;
        loop {
            tick.tick().await;
            report_early_closes(&count);
        }
    });
    Ok(Relay {
        path,
        tasks: vec![serve, keep_warm, report],
        early,
    })
}

/// Says how many hooks closed their connection before the relay accepted it since the last
/// report, if any. Each of them called the server directly instead.
fn report_early_closes(count: &AtomicU64) {
    let closed = count.swap(0, Ordering::Relaxed);
    if closed > 0 {
        tracing::info!(
            "hook relay: {closed} hooks closed their connection before it was accepted in the last {} minutes and called the server directly: the relay did not answer within their {} ms probe, as when this device is busy",
            EARLY_REPORT.as_secs() / 60,
            PROBE.as_millis(),
        );
    }
}

/// Accepts only connections from processes of `uid`, and counts in `early` those closed
/// before they were accepted.
struct SameUser {
    inner: UnixListener,
    uid: u32,
    early: Arc<AtomicU64>,
}

impl axum::serve::Listener for SameUser {
    type Io = UnixStream;
    type Addr = tokio::net::unix::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok((stream, addr)) => match stream.peer_cred() {
                    Ok(cred) if cred.uid() == self.uid => return (stream, addr),
                    Ok(cred) => tracing::warn!(
                        "hook relay: refused a connection from user id {}",
                        cred.uid()
                    ),
                    // macOS has no credentials for a connection its client already closed: a
                    // hook whose probe gave up and called the server directly.
                    Err(err) if err.kind() == ErrorKind::NotConnected => {
                        tracing::debug!("hook relay: closed before it was accepted: {err}");
                        self.early.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) => tracing::warn!("hook relay: no peer credentials: {err}"),
                },
                Err(err) => {
                    // Out of file descriptors, say: wait instead of spinning.
                    tracing::debug!("hook relay: accept failed: {err}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

/// When `config.toml` was last written, to notice a `board login`.
type Stamp = Option<(SystemTime, u64)>;

fn config_stamp(home: &Home) -> Stamp {
    let meta = std::fs::metadata(home.config_path()).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

/// The server and device token the relay forwards with, and the config they came from.
#[derive(Clone)]
struct Login {
    stamp: Stamp,
    base: String,
    token: String,
}

impl Login {
    /// Reads the home's server and token, as `board login` left them.
    fn load(home: &Home) -> Result<Self> {
        // First, so a change while loading is noticed next time.
        let stamp = config_stamp(home);
        let config = Config::load(home)?;
        let (server, _) = config.require_login()?;
        let token = load_token(home)?.context("no device token")?;
        Ok(Self {
            stamp,
            base: server.trim_end_matches('/').to_owned(),
            token,
        })
    }
}

/// The server the relay forwards to, with the device token and a pool of connections.
struct Upstream {
    http: reqwest::Client,
    home: Home,
    login: Mutex<Arc<Login>>,
    /// Local daemon SQLite database for passive interactive `resource_ledger` accounting.
    db: Option<LocalDb>,
    /// Shared drain control handle coordinated with `Daemon::follow`.
    drain: Arc<DrainControl>,
}

impl Upstream {
    fn new(home: Home, login: Login, drain: Arc<DrainControl>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(UPSTREAM_CONNECT)
            .timeout(UPSTREAM_TIMEOUT)
            .pool_idle_timeout(UPSTREAM_IDLE)
            .tcp_keepalive(Duration::from_secs(30))
            .user_agent(concat!("agent-board/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("building the relay's HTTP client")?;
        let db = match LocalDb::open_path(&LocalDb::path_for(&home)) {
            Ok(db) => Some(db),
            Err(err) => {
                tracing::warn!("hook relay: opening daemon.db for resource_ledger: {err:#}");
                None
            }
        };
        Ok(Self {
            http,
            home,
            login: Mutex::new(Arc::new(login)),
            db,
            drain,
        })
    }

    /// The current login, reloaded when `config.toml` changed since it was read.
    async fn login(&self) -> Result<Arc<Login>> {
        let current = self
            .login
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if current.stamp == config_stamp(&self.home) {
            return Ok(current);
        }
        let home = self.home.clone();
        // The Keychain lookup runs a process.
        let fresh = Arc::new(tokio::task::spawn_blocking(move || Login::load(&home)).await??);
        tracing::info!("hook relay: reloaded the server and token after a config change");
        *self.login.lock().unwrap_or_else(PoisonError::into_inner) = fresh.clone();
        Ok(fresh)
    }

    /// Asks for the server's health on two connections at once, opening or keeping them, and
    /// prunes stale interactive `resource_ledger` entries left by crashed sessions.
    #[allow(clippy::disallowed_methods)] // relay warm-up wall-clock boundary
    async fn warm(&self) {
        if let Some(db) = self.db.clone() {
            let now = Utc::now();
            let _ = tokio::task::spawn_blocking(move || prune_stale_interactive(&db, now)).await;
        }
        let Ok(login) = self.login().await else {
            return;
        };
        let health = || self.http.get(format!("{}/healthz", login.base)).send();
        let (a, b) = tokio::join!(health(), health());
        for result in [a, b] {
            if let Err(err) = result {
                tracing::debug!("hook relay: warming connections: {err}");
            }
        }
    }
}

/// `GET /relay`: the relay's build and server, after reloading a changed config. A relay
/// that cannot load its login answers 503, and hooks call the server directly.
async fn status(State(up): State<Arc<Upstream>>) -> Response {
    match up.login().await {
        Ok(login) => axum::Json(Status::of(&login.base)).into_response(),
        Err(err) => {
            tracing::warn!("hook relay: {err:#}");
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the hook relay cannot load this device's login; hooks call the server directly until the login can be loaded again",
            )
        }
    }
}

/// Validates a [`DrainRequest`] at the Unix socket boundary before entering drain mode.
fn validate_drain_request(req: &DrainRequest) -> std::result::Result<(), &'static str> {
    if let Some(secs) = req.timeout_secs
        && !(0..=MAX_DRAIN_TIMEOUT_SECS).contains(&secs)
    {
        return Err("timeout_secs must be between 0 and 600 seconds");
    }
    if let Some(commit) = req.target_commit.as_deref()
        && (commit.chars().count() > 64 || commit.chars().any(char::is_control))
    {
        return Err("target_commit must be at most 64 non-control characters");
    }
    if let Some(reason) = req.reason.as_deref()
        && (reason.chars().count() > 120 || reason.chars().any(char::is_control))
    {
        return Err("reason must be at most 120 non-control characters");
    }
    Ok(())
}

/// `GET /relay/drain`: returns the daemon's current external drain status.
#[allow(clippy::disallowed_methods)] // HTTP relay drain status wall-clock boundary
async fn drain_status(State(up): State<Arc<Upstream>>) -> Response {
    axum::Json(up.drain.status(Utc::now())).into_response()
}

/// `POST /relay/drain`: requests bounded graceful ACP drain before restarting `board watch`.
/// Pauses new pull claims immediately, wakes the daemon loop to evaluate active ACP runs and
/// write Trail Rule records, waits briefly for acknowledgement, and returns [`DrainStatus`].
#[allow(clippy::disallowed_methods)] // HTTP relay drain request wall-clock boundary
async fn request_drain(
    State(up): State<Arc<Upstream>>,
    payload: std::result::Result<axum::Json<DrainRequest>, JsonRejection>,
) -> Response {
    let axum::Json(req) = match payload {
        Ok(json) => json,
        Err(err) if err.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                "drain request body must be at most 4 KiB",
            );
        }
        Err(_) => {
            return refuse(
                StatusCode::BAD_REQUEST,
                "drain request must be JSON with optional timeout_secs, target_commit, and reason",
            );
        }
    };
    if let Err(msg) = validate_drain_request(&req) {
        return refuse(StatusCode::BAD_REQUEST, msg);
    }
    let (epoch, should_wait) = up.drain.request(req, Utc::now(), POST_DRAIN_GRACE_SECS);
    if should_wait {
        up.drain.wait_for_ack(epoch, DRAIN_ACK_WAIT).await;
    }
    axum::Json(up.drain.status(Utc::now())).into_response()
}

/// Passive `daemon.db` `resource_ledger` update derived from a hook request traversing
/// `hook.sock`, without any extra network or socket round-trips.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LedgerAction {
    /// Active interactive session (`POST /v1/agents` or `state = running`).
    UpsertRunning,
    /// Inactive or finished interactive session (`state = idle | paused | ended`).
    Remove,
}

fn classify_ledger_action(
    method: &Method,
    path: &str,
    agent: &AgentId,
    body: &[u8],
) -> Option<LedgerAction> {
    if !agent.source().tracks_interactive_run() || *method != Method::POST {
        return None;
    }
    let rest = path.strip_prefix("/v1/")?;
    let segments: Vec<&str> = rest.split('/').collect();
    match segments.as_slice() {
        ["agents"] => Some(LedgerAction::UpsertRunning),
        ["agents", _, "state"] => {
            let update: AgentStateUpdate = serde_json::from_slice(body).ok()?;
            Some(match update.state {
                AgentState::Running => LedgerAction::UpsertRunning,
                AgentState::Idle | AgentState::Paused | AgentState::Ended => LedgerAction::Remove,
            })
        }
        _ => None,
    }
}

/// Whether `agent` is already accounted for as a managed run in `daemon.db` (either in
/// active `local_runs` or in `resource_ledger` with `origin = 'managed'`).
fn is_managed_in_local_db(db: &LocalDb, agent: &AgentId) -> Result<bool> {
    let full = agent.as_str();
    let native = agent.native();
    for run in db.list_active_local_runs()? {
        if run
            .session_id
            .as_deref()
            .is_some_and(|sid| sid == full || sid == native)
        {
            return Ok(true);
        }
        let matches_alias = run
            .meta_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|v| {
                v.get("previous_session_ids")
                    .and_then(|arr| arr.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|item| item.as_str())
                            .any(|sid| sid == full || sid == native)
                    })
            })
            .unwrap_or(false);
        if matches_alias {
            return Ok(true);
        }
    }
    for entry in db.list_resources()? {
        if entry.origin == ResourceOrigin::Managed && entry.agent_id.as_deref() == Some(full) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Prunes `origin = 'interactive'` rows in `resource_ledger` whose `updated_at` is older
/// than [`INTERACTIVE_STALE`], preventing crashed sessions without `Stop`/`SessionEnd` from
/// permanently leaking weighted capacity.
fn prune_stale_interactive(db: &LocalDb, now: Timestamp) -> Result<usize> {
    let stale = chrono::Duration::from_std(INTERACTIVE_STALE).unwrap_or(chrono::Duration::MAX);
    let cutoff = now - stale;
    let mut removed = 0;
    for entry in db.list_resources()? {
        if entry.origin == ResourceOrigin::Interactive && entry.updated_at <= cutoff {
            db.remove_resource(&entry.entry_id)?;
            removed += 1;
        }
    }
    Ok(removed)
}

fn apply_ledger_action(
    db: &LocalDb,
    agent: &AgentId,
    action: LedgerAction,
    now: Timestamp,
) -> Result<()> {
    let _ = prune_stale_interactive(db, now);
    let entry_id = format!("interactive:{agent}");
    // Legacy daemon T3 scraping writes `interactive:<thread>` without the `t3:` prefix;
    // remove it when updating or removing `interactive:t3:<thread>` so a single T3 session
    // is never double-counted at 4 units or left behind after `Stop`/`SessionEnd`.
    let legacy_t3_id =
        (agent.source() == AgentSource::T3).then(|| format!("interactive:{}", agent.native()));
    match action {
        LedgerAction::UpsertRunning => {
            if let Some(ref legacy) = legacy_t3_id {
                db.remove_resource(legacy)?;
            }
            if is_managed_in_local_db(db, agent)? {
                // Never double-count a daemon-managed run as an interactive session.
                db.remove_resource(&entry_id)?;
            } else {
                db.upsert_resource(&ResourceEntry {
                    entry_id,
                    origin: ResourceOrigin::Interactive,
                    agent_id: Some(agent.as_str().to_owned()),
                    run_id: None,
                    cost_units: INTERACTIVE_COST_UNITS,
                    updated_at: now,
                })?;
            }
        }
        LedgerAction::Remove => {
            db.remove_resource(&entry_id)?;
            if let Some(ref legacy) = legacy_t3_id {
                db.remove_resource(legacy)?;
            }
        }
    }
    Ok(())
}

/// Whether a reverse-proxy failure status on an idempotent `GET` to `path` is safe to
/// retry once inside the hook relay. Mirrors [`crate::client::Retry`]: `GET /v1/snapshot`
/// advances an alert cursor so only `502`/`503` (where the proxy did not reach the server)
/// are retried, never `504`.
fn is_retryable_get_status(path: &str, status: StatusCode) -> bool {
    if path == "/v1/snapshot" {
        matches!(
            status,
            StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE
        )
    } else {
        matches!(
            status,
            StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
        )
    }
}

/// Forwards one hook request: the route and query, the caller's agent and the JSON body,
/// with the device token; nothing else the caller sent.
#[allow(clippy::disallowed_methods)] // HTTP relay request wall-clock boundary
async fn relay(State(up): State<Arc<Upstream>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let agent = parts
        .headers
        .get(AGENT_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<AgentId>().ok());
    let Some(agent) = agent else {
        return refuse(
            StatusCode::BAD_REQUEST,
            "send the calling agent's id in x-board-agent",
        );
    };
    let path = parts.uri.path();
    if !hook_route(&parts.method, path, &agent) {
        return refuse(
            StatusCode::FORBIDDEN,
            "the hook relay forwards only the requests hooks make for their own agent; call the server directly",
        );
    }
    let Ok(body) = axum::body::to_bytes(body, BODY_MAX).await else {
        return refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "send at most 1 MiB through the hook relay, or call the server directly",
        );
    };
    let ledger_action = classify_ledger_action(&parts.method, path, &agent, &body);
    let login = match up.login().await {
        Ok(login) => login,
        Err(err) => {
            tracing::warn!("hook relay: {err:#}");
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the hook relay cannot load this device's login; call the server directly",
            );
        }
    };
    let mut url = format!("{}{path}", login.base);
    if let Some(query) = parts.uri.query() {
        url.push('?');
        url.push_str(query);
    }
    let send = || {
        let mut out = up
            .http
            .request(parts.method.clone(), &url)
            .bearer_auth(&login.token)
            .header(AGENT_HEADER, agent.as_str())
            .body(body.clone());
        if let Some(kind) = parts.headers.get(header::CONTENT_TYPE) {
            out = out.header(header::CONTENT_TYPE, kind.clone());
        }
        forward(out)
    };
    // Retry once on transient upstream failures so a single Tailscale/DERP TLS EOF, fast
    // connect reset, stale kept-alive socket, or reverse-proxy restart blip does not trip
    // the device-wide 60s offline breaker and inject PreInvocation warnings:
    // - Stale kept-alive connection closed on reuse / early EOF (`!is_timeout && !is_connect`):
    //   immediate, ONLY for idempotent GETs — never for POST/writes, because a lost answer
    //   after sending bytes may have applied the write.
    // - Fast connect error (`is_connect() && !is_timeout()`, safe for all methods because no
    //   HTTP request bytes were sent): bounded `RETRY_BACKOFF` then one retry on a fresh
    //   connection. Connect timeouts (`is_connect() && is_timeout()`) are NOT retried so a
    //   blackholed server still fails within 500ms (`SERVER_SHARE_FAIR`) as `unreachable`.
    // - Transient reverse-proxy 502/503 (and 504 on non-cursor GETs) on idempotent GETs:
    //   bounded `RETRY_BACKOFF` then one retry.
    let answer = match send().await {
        Err(err) if parts.method == Method::GET && !err.is_timeout() && !err.is_connect() => {
            tracing::debug!("hook relay: retrying GET {path} immediately after {err}");
            send().await
        }
        Err(err) if err.is_connect() && !err.is_timeout() => {
            tracing::debug!(
                "hook relay: retrying after transient connect error ({RETRY_BACKOFF:?}): {err}"
            );
            tokio::time::sleep(RETRY_BACKOFF).await;
            send().await
        }
        Ok((status, _, _))
            if parts.method == Method::GET && is_retryable_get_status(path, status) =>
        {
            tracing::debug!(
                "hook relay: retrying GET {path} after transient {status} ({RETRY_BACKOFF:?})"
            );
            tokio::time::sleep(RETRY_BACKOFF).await;
            send().await
        }
        answer => answer,
    };
    match answer {
        Ok((status, headers, bytes)) => {
            if status.is_success()
                && let (Some(db), Some(action)) = (up.db.clone(), ledger_action)
            {
                let agent_for_db = agent.clone();
                let now = Utc::now();
                match tokio::task::spawn_blocking(move || {
                    apply_ledger_action(&db, &agent_for_db, action, now)
                })
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        tracing::debug!(
                            "hook relay: updating resource_ledger for {agent}: {err:#}"
                        );
                    }
                    Err(err) => {
                        tracing::debug!("hook relay: resource_ledger task failed: {err}");
                    }
                }
            }
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = status;
            for name in [
                header::CONTENT_TYPE.as_str(),
                VERSION_HEADER,
                COMMIT_HEADER,
                BUILT_HEADER,
            ] {
                if let Some(value) = headers.get(name) {
                    resp.headers_mut().insert(name, value.clone());
                }
            }
            resp
        }
        Err(err) => {
            // Even when the server is unreachable or slow, a local idle/paused/ended
            // transition still frees interactive capacity on this machine.
            if ledger_action == Some(LedgerAction::Remove)
                && let Some(db) = up.db.clone()
            {
                let agent_for_db = agent.clone();
                let now = Utc::now();
                let _ = tokio::task::spawn_blocking(move || {
                    apply_ledger_action(&db, &agent_for_db, LedgerAction::Remove, now)
                })
                .await;
            }
            let slow = err.is_timeout() && !err.is_connect();
            tracing::debug!("hook relay: no answer from the server: {err}");
            let (status, kind) = if slow {
                (StatusCode::GATEWAY_TIMEOUT, "slow")
            } else {
                (StatusCode::BAD_GATEWAY, "unreachable")
            };
            let mut resp = (status, format!("board server {kind}")).into_response();
            resp.headers_mut()
                .insert(RELAY_HEADER, HeaderValue::from_static(kind));
            resp
        }
    }
}

async fn forward(
    req: reqwest::RequestBuilder,
) -> reqwest::Result<(StatusCode, reqwest::header::HeaderMap, Bytes)> {
    let resp = req.send().await?;
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.bytes().await?;
    Ok((status, headers, bytes))
}

/// An answer the relay makes without forwarding: plain text, marked `refused`.
fn refuse(status: StatusCode, message: &'static str) -> Response {
    let mut resp = (status, message).into_response();
    resp.headers_mut()
        .insert(RELAY_HEADER, HeaderValue::from_static("refused"));
    resp
}

/// The relay's socket for a hook of `home`, from file metadata alone: a socket owned by
/// this user, in a directory owned by this user that no one else may enter, in a home that
/// belongs to this user and that no one else may write. Cheap enough for every hook.
pub fn safe_socket(home: &Home) -> Option<PathBuf> {
    let path = socket_path(home);
    let uid = own_uid();
    let root = std::fs::metadata(home.root()).ok()?;
    if root.uid() != uid || root.mode() & 0o022 != 0 {
        return None;
    }
    let dir = std::fs::symlink_metadata(path.parent()?).ok()?;
    if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o077 != 0 {
        return None;
    }
    let socket = std::fs::symlink_metadata(&path).ok()?;
    (socket.file_type().is_socket() && socket.uid() == uid).then_some(path)
}

/// Parses an optional debug [`PROBE_ENV`] override in whole milliseconds, clamped to
/// [`PROBE_OVERRIDE_MAX`]. Panics on invalid input so tests never silently run with [`PROBE`].
fn parse_probe_override(raw: Option<&str>) -> Duration {
    let Some(ms) = raw else {
        return PROBE;
    };
    let ms: u64 = ms
        .parse()
        .unwrap_or_else(|_| panic!("{PROBE_ENV}={ms:?}: give whole milliseconds"));
    Duration::from_millis(ms).min(PROBE_OVERRIDE_MAX)
}

/// How long a hook waits for [`STATUS_PATH`]: [`PROBE`], or [`PROBE_ENV`] in debug builds.
fn probe_timeout() -> Duration {
    if !cfg!(debug_assertions) {
        return PROBE;
    }
    parse_probe_override(std::env::var(PROBE_ENV).ok().as_deref())
}

/// A client through the relay on `socket`, when the relay answers within [`PROBE`] (or
/// [`PROBE_ENV`] in debug builds) with this build and `server`: a socket left by a daemon
/// that died refuses at once, and a daemon of another build (the binary was upgraded under
/// it) or one still on an earlier login is passed by. The probe's connection stays open for
/// the hook's requests.
pub async fn connect(socket: &Path, server: &str) -> Option<Client> {
    let client = match Client::relayed(socket, probe_timeout()) {
        Ok(client) => client,
        Err(err) => {
            tracing::debug!("hook relay: {err:#}");
            return None;
        }
    };
    match client.relay_status().await {
        Ok(status) if status == Status::of(server.trim_end_matches('/')) => Some(client),
        Ok(status) => {
            tracing::debug!("hook relay: passed by: {status:?}");
            None
        }
        Err(err) => {
            tracing::debug!("hook relay at {}: {err:#}", socket.display());
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn early_closes_are_reported_once() {
        let count = AtomicU64::new(3);
        report_early_closes(&count);
        assert_eq!(
            count.load(Ordering::Relaxed),
            0,
            "each report starts a new count"
        );
    }

    #[test]
    fn only_hook_routes_for_the_calling_agent_pass() {
        let me: AgentId = "t3:thread:a%3Ab".parse().unwrap();
        let mine = crate::client::enc(me.as_str());
        let other = crate::client::enc("claude:someone-else");
        let ok = [
            (Method::POST, "/v1/agents".to_owned()),
            (Method::GET, format!("/v1/agents/{mine}")),
            (Method::POST, format!("/v1/agents/{mine}/state")),
            (Method::GET, format!("/v1/agents/{mine}/handoff")),
            (Method::GET, "/v1/snapshot".to_owned()),
            (Method::GET, "/v1/boards".to_owned()),
            (Method::GET, "/v1/tasks".to_owned()),
            (Method::GET, "/v1/runs".to_owned()),
            (Method::POST, "/v1/touches".to_owned()),
            (Method::POST, "/v1/tasks/factory-1/notes".to_owned()),
        ];
        for (method, path) in &ok {
            assert!(hook_route(method, path, &me), "{method} {path}");
        }
        let refused = [
            (Method::GET, format!("/v1/agents/{other}")),
            (Method::POST, format!("/v1/agents/{other}/state")),
            (Method::GET, format!("/v1/agents/{other}/handoff")),
            (Method::PUT, format!("/v1/agents/{mine}/handoff")),
            (
                Method::POST,
                format!("/v1/agents/{mine}/../../tasks/x-1/done"),
            ),
            (Method::POST, "/v1/agents/../tasks".to_owned()),
            (Method::POST, "/v1/tasks".to_owned()),
            (Method::POST, "/v1/tasks/factory-1/claim".to_owned()),
            (Method::GET, "/v1/tasks/factory-1/notes".to_owned()),
            (Method::POST, "/v1/tasks/../notes".to_owned()),
            (Method::POST, "/v1/tasks/factory-1/notes/2".to_owned()),
            (Method::POST, "/v1/asks".to_owned()),
            (Method::POST, "/v1/runs".to_owned()),
            (Method::PATCH, "/v1/runs/run-1".to_owned()),
            (Method::GET, "/v1/runs/run-1".to_owned()),
            (Method::GET, "/v1/admin/devices".to_owned()),
            (Method::GET, "/v1/events".to_owned()),
            (Method::GET, "/healthz".to_owned()),
            (Method::GET, "/v1/snapshot/".to_owned()),
        ];
        for (method, path) in &refused {
            assert!(!hook_route(method, path, &me), "{method} {path}");
        }
    }

    #[test]
    fn ledger_actions_classify_interactive_hook_transitions() {
        let me: AgentId = "claude:sess-1".parse().unwrap();
        let dispatch: AgentId = "dispatch:mac".parse().unwrap();
        let script: AgentId = "script:config-sync".parse().unwrap();
        let state_path = format!("/v1/agents/{}/state", crate::client::enc(me.as_str()));
        let script_state_path = format!("/v1/agents/{}/state", crate::client::enc(script.as_str()));

        assert_eq!(
            classify_ledger_action(&Method::POST, "/v1/agents", &me, b"{}"),
            Some(LedgerAction::UpsertRunning)
        );
        assert_eq!(
            classify_ledger_action(&Method::POST, &state_path, &me, br#"{"state":"running"}"#),
            Some(LedgerAction::UpsertRunning)
        );
        for inactive in ["idle", "paused", "ended"] {
            let body = format!(r#"{{"state":"{inactive}"}}"#);
            assert_eq!(
                classify_ledger_action(&Method::POST, &state_path, &me, body.as_bytes()),
                Some(LedgerAction::Remove),
                "{inactive}"
            );
        }
        assert_eq!(
            classify_ledger_action(&Method::POST, "/v1/agents", &dispatch, b"{}"),
            None,
            "dispatch agents are never counted as interactive sessions"
        );
        assert_eq!(
            classify_ledger_action(&Method::POST, "/v1/agents", &script, b"{}"),
            None,
            "script agents are never counted as interactive sessions"
        );
        assert_eq!(
            classify_ledger_action(
                &Method::POST,
                &script_state_path,
                &script,
                br#"{"state":"running"}"#
            ),
            None,
            "script state transitions are never counted as interactive sessions"
        );
        assert_eq!(
            classify_ledger_action(&Method::GET, "/v1/runs", &me, b""),
            None
        );
    }

    #[test]
    fn ledger_prunes_crashed_interactive_entries_and_deduplicates_legacy_t3_keys() {
        let db = LocalDb::open_in_memory().unwrap();
        let t0 = Utc::now();
        let stale_at = t0 - chrono::Duration::seconds(601);
        let fresh_at = t0 - chrono::Duration::seconds(60);

        // Seed a stale interactive entry (crashed session), a fresh interactive entry,
        // a legacy T3 entry (`interactive:<thread>`), and a stale-looking managed entry.
        for entry in [
            ResourceEntry {
                entry_id: "interactive:claude:crashed".to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: Some("claude:crashed".to_owned()),
                run_id: None,
                cost_units: 2,
                updated_at: stale_at,
            },
            ResourceEntry {
                entry_id: "interactive:codex:alive".to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: Some("codex:alive".to_owned()),
                run_id: None,
                cost_units: 2,
                updated_at: fresh_at,
            },
            ResourceEntry {
                entry_id: "interactive:thread-7".to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: Some("t3:thread-7".to_owned()),
                run_id: None,
                cost_units: 2,
                updated_at: fresh_at,
            },
            ResourceEntry {
                entry_id: "worker:factory-1".to_owned(),
                origin: ResourceOrigin::Managed,
                agent_id: Some("t3:managed-1".to_owned()),
                run_id: Some("run-1".to_owned()),
                cost_units: 2,
                updated_at: stale_at,
            },
        ] {
            db.upsert_resource(&entry).unwrap();
        }

        // Upserting `t3:thread-7` prunes `claude:crashed` and removes legacy `interactive:thread-7`
        // while preserving `codex:alive` and `worker:factory-1`.
        let t3_agent: AgentId = "t3:thread-7".parse().unwrap();
        apply_ledger_action(&db, &t3_agent, LedgerAction::UpsertRunning, t0).unwrap();
        let ids: Vec<String> = db
            .list_resources()
            .unwrap()
            .into_iter()
            .map(|e| e.entry_id)
            .collect();
        assert_eq!(
            ids,
            [
                "interactive:codex:alive",
                "interactive:t3:thread-7",
                "worker:factory-1"
            ]
        );
        assert_eq!(db.active_units().unwrap(), 6);

        // Removing `t3:thread-7` removes both canonical and any re-inserted legacy key.
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:thread-7".to_owned(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:thread-7".to_owned()),
            run_id: None,
            cost_units: 2,
            updated_at: t0,
        })
        .unwrap();
        apply_ledger_action(&db, &t3_agent, LedgerAction::Remove, t0).unwrap();
        let ids: Vec<String> = db
            .list_resources()
            .unwrap()
            .into_iter()
            .map(|e| e.entry_id)
            .collect();
        assert_eq!(ids, ["interactive:codex:alive", "worker:factory-1"]);
    }

    #[test]
    fn probe_override_parses_and_clamps_in_debug_builds() {
        assert_eq!(parse_probe_override(None), PROBE);
        assert_eq!(
            parse_probe_override(Some("2500")),
            Duration::from_millis(2500)
        );
        assert_eq!(parse_probe_override(Some("999999")), PROBE_OVERRIDE_MAX);
    }

    #[test]
    #[should_panic(expected = "BOARD_RELAY_PROBE_MS")]
    fn probe_override_rejects_non_numeric_values() {
        let _ = parse_probe_override(Some("abc"));
    }

    #[test]
    fn retryable_get_status_preserves_snapshot_cursor_safety() {
        assert!(is_retryable_get_status(
            "/v1/snapshot",
            StatusCode::BAD_GATEWAY
        ));
        assert!(is_retryable_get_status(
            "/v1/snapshot",
            StatusCode::SERVICE_UNAVAILABLE
        ));
        assert!(
            !is_retryable_get_status("/v1/snapshot", StatusCode::GATEWAY_TIMEOUT),
            "504 on /v1/snapshot must never retry because the server may have moved the alert cursor"
        );
        assert!(is_retryable_get_status(
            "/v1/boards",
            StatusCode::GATEWAY_TIMEOUT
        ));
        assert!(!is_retryable_get_status("/v1/boards", StatusCode::OK));
        assert!(!is_retryable_get_status(
            "/v1/boards",
            StatusCode::INTERNAL_SERVER_ERROR
        ));
    }
}
