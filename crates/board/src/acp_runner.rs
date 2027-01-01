//! Headless ACP (`Agent Client Protocol`) runner implementing [`crate::runner::Runner`].
//!
//! Invokes **only** an official, unmodified ACP-compliant vendor binary configured via
//! `[acp_runner]` in `config.toml` (or `BOARD_ACP_BIN`) over standard newline-delimited
//! JSON-RPC 2.0 stdio:
//! - `initialize` -> `session/new` -> `session/prompt` on [`Runner::spawn`],
//! - live `session/prompt` (with queueing while busy) or respawn + `session/load` (recording a
//!   Trail Rule entry before falling back to `session/new` when unsupported) on [`Runner::send`],
//! - `session/cancel` + process-group `SIGTERM` -> `SIGKILL` teardown on [`Runner::cancel`],
//!   stream-inactivity watchdog timeouts, optional explicit wall-clock turn timeouts, and
//!   conservative infinite-loop guard trips, always writing a Trail Rule record to
//!   `$BOARD_HOME/state/runner-cancels.jsonl` before acting,
//! - optional Linux `systemd-run --user --scope` cgroup isolation (`MemoryMax`, `CPUQuota`,
//!   `TasksMax`, `Slice`),
//! - durable `session_id` + `pid` persistence in `$BOARD_HOME/state/daemon.db` (`local_runs`)
//!   and raw JSONL transcript logging in `$BOARD_HOME/state/transcripts/<run-id>.jsonl`.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ffi::OsString;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{AgentId, BoardSlug, Runtime, Timestamp};
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};

use crate::config::{AcpPermissionPolicy, AcpRunnerConfig, CgroupConfig, Home, ThreadModel};
use crate::identity::{
    ANTIGRAVITY_CONVERSATION_ENV, CLAUDE_SESSION_ENV, OPENCODE_SESSION_ENV, ORCA_SESSION_ENV,
    T3_THREAD_ENV,
};
use crate::local_db::{LocalDb, LocalRunRecord, LocalRunState};
use crate::process_identity::{
    ProcessGuardContext, ProcessIdentity, ProcessVerification, capture_process_identity,
    pgid_has_non_zombie_member, raw_process_group_exists, record_process_identity_mismatch,
    verify_process_group,
};
use crate::runner::{
    Clock, RunEvent, RunEventKind, RunHandle, RunSpec, RunTokenUsage, Runner, RunnerState,
    RunnerStatus, SteerMessage, clip_event_summary, extract_wake_digest, record_cancel_trail,
    system_clock,
};
use crate::state;

/// Default handshake timeout for `initialize` and `session/new` / `session/load`.
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default consecutive identical failing tool-call threshold for the conservative
/// infinite-loop guard.
pub const DEFAULT_ACP_LOOP_GUARD_THRESHOLD: usize = 12;

/// Maximum tracked in-flight / recently-finalized `toolCallId` entries in [`LoopGuard`]
/// so long-running (24h+) sessions keep strictly bounded memory.
const MAX_TRACKED_TOOL_CALLS: usize = 256;

/// Maximum per-phase grace wait during [`Runner::close`] process-group teardown (stdin EOF wait
/// and `SIGTERM` wait before `SIGKILL`), kept well below `Daemon::stop`'s per-run close budget so
/// closing a busy ACP child under the default 15s `cancel_grace_secs` never times out and strands
/// its process group.
const CLOSE_TEARDOWN_GRACE: Duration = Duration::from_millis(250);

/// Maximum normalized [`RunEvent`]s kept in memory per session (full raw traffic is always
/// appended to `$BOARD_HOME/state/transcripts/<run-id>.jsonl`).
const MAX_IN_MEMORY_EVENTS: usize = 10_000;

/// Maximum recent stderr lines kept for error diagnostics.
const MAX_STDERR_TAIL: usize = 16;

/// Environment variable injected into ACP child processes so `board` CLI and `board mcp`
/// immediately know the run's registered board agent identity.
pub use crate::identity::BOARD_AGENT_ENV;
/// Environment variable injected into managed ACP child processes to suppress board hooks
/// (`SessionStart`, `PreInvocation`, `PostToolUse`, `Stop`) when the daemon already
/// pre-packs the brief.
pub const AGENT_BOARD_HOOKS_ENV: &str = "AGENT_BOARD_HOOKS";
/// Environment variable marking a daemon-managed child process.
pub const BOARD_MANAGED_ENV: &str = "BOARD_MANAGED";
/// Environment variable naming the assigned board task for a daemon-managed child process.
pub const BOARD_TASK_ENV: &str = "BOARD_TASK";

/// Whether `BOARD_MANAGED` in the current process environment marks a daemon-managed worker.
pub fn is_managed_env() -> bool {
    std::env::var(BOARD_MANAGED_ENV).ok().is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        )
    })
}

/// Metadata keys checked in priority order when resolving an assigned board task id.
const BOARD_TASK_METADATA_KEYS: [&str; 3] = [BOARD_TASK_ENV, "task", "task_id"];

/// Resolves an assigned board task id from `spec.metadata` (`BOARD_TASK`, `task`, `task_id`).
fn resolve_spec_metadata_board_task(spec: &RunSpec) -> Option<String> {
    BOARD_TASK_METADATA_KEYS.iter().find_map(|key| {
        spec.metadata
            .get(*key)
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
    })
}

/// Resolves a per-run explicit `BOARD_AGENT` value from `spec.metadata` (`BOARD_AGENT`,
/// `board_agent`, `agent_id`).
fn resolve_spec_metadata_board_agent(spec: &RunSpec) -> Option<String> {
    ["BOARD_AGENT", "board_agent", "agent_id"]
        .iter()
        .find_map(|key| {
            spec.metadata
                .get(*key)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        })
}

/// Resolves the `BOARD_AGENT` value to inject for `spec` from `spec.metadata` (`BOARD_AGENT`,
/// `board_agent`, `agent_id`) or `config_env` (`BOARD_AGENT`).
pub fn resolve_spec_board_agent(
    spec: &RunSpec,
    config_env: &BTreeMap<String, String>,
) -> Option<String> {
    resolve_spec_metadata_board_agent(spec).or_else(|| {
        config_env
            .get(BOARD_AGENT_ENV)
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
    })
}

/// Builds the environment overrides passed to a spawned ACP child process.
///
/// Always defaults `AGENT_BOARD_HOOKS=off` and `BOARD_MANAGED=1` (unless explicitly
/// overridden in `config_env`) so daemon-managed runs that already receive pre-packed
/// briefs do not fire redundant board snapshot hooks.
pub fn build_child_env(
    config_env: &BTreeMap<String, String>,
    board_agent: Option<&str>,
) -> BTreeMap<String, String> {
    let mut env = config_env.clone();
    env.entry(AGENT_BOARD_HOOKS_ENV.to_owned())
        .or_insert_with(|| "off".to_owned());
    env.entry(BOARD_MANAGED_ENV.to_owned())
        .or_insert_with(|| "1".to_owned());
    if let Some(agent) = board_agent.map(str::trim).filter(|s| !s.is_empty()) {
        env.insert(BOARD_AGENT_ENV.to_owned(), agent.to_owned());
    }
    env
}

/// Resolved program and arguments used to spawn an official ACP binary (directly or wrapped
/// inside `systemd-run --user --scope` on Linux when cgroup isolation is enabled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchSpec {
    pub program: OsString,
    pub args: Vec<OsString>,
}

/// Builds the exact command line for launching `bin` with `args`, optionally wrapping it in
/// `systemd-run --user --scope --quiet` with the configured cgroup properties when
/// `use_systemd && cgroup.enabled`.
pub fn build_launch_command(
    bin: &Path,
    args: &[String],
    cgroup: &CgroupConfig,
    use_systemd: bool,
) -> LaunchSpec {
    if use_systemd && cgroup.enabled {
        let mut wrapped = vec![
            OsString::from("--user"),
            OsString::from("--scope"),
            OsString::from("--quiet"),
        ];
        if let Some(memory_max) = &cgroup.memory_max {
            wrapped.push(OsString::from("-p"));
            wrapped.push(OsString::from(format!("MemoryMax={memory_max}")));
        }
        if let Some(cpu_quota) = &cgroup.cpu_quota {
            wrapped.push(OsString::from("-p"));
            wrapped.push(OsString::from(format!("CPUQuota={cpu_quota}")));
        }
        if let Some(tasks_max) = cgroup.tasks_max {
            wrapped.push(OsString::from("-p"));
            wrapped.push(OsString::from(format!("TasksMax={tasks_max}")));
        }
        if let Some(slice) = &cgroup.slice {
            wrapped.push(OsString::from("-p"));
            wrapped.push(OsString::from(format!("Slice={slice}")));
        }
        wrapped.push(OsString::from("--"));
        wrapped.push(bin.as_os_str().to_os_string());
        wrapped.extend(args.iter().map(OsString::from));
        LaunchSpec {
            program: OsString::from("systemd-run"),
            args: wrapped,
        }
    } else {
        LaunchSpec {
            program: bin.as_os_str().to_os_string(),
            args: args.iter().map(OsString::from).collect(),
        }
    }
}

/// Buffer capacity for per-run buffered JSONL transcript writers.
const TRANSCRIPT_BUF_CAPACITY: usize = 16 * 1024;

#[derive(Default)]
struct TranscriptRun {
    leases: usize,
    writer: Option<BufWriter<std::fs::File>>,
}

/// RAII lease keeping a run's buffered transcript writer eligible for reuse while its child
/// process or stderr reader task is alive; dropping the last lease flushes, closes the file
/// descriptor, and removes the map entry.
struct TranscriptLease {
    transcripts: Arc<TranscriptWriter>,
    run_id: String,
}

impl Drop for TranscriptLease {
    fn drop(&mut self) {
        self.transcripts.release(&self.run_id);
    }
}

/// Buffered per-run writer for `$BOARD_HOME/state/transcripts/<run-id>.jsonl`, avoiding
/// per-line `create_dir_all` + `OpenOptions::open` + `close` syscalls during streaming.
struct TranscriptWriter {
    home: Home,
    runs: Mutex<BTreeMap<String, TranscriptRun>>,
}

impl TranscriptWriter {
    fn new(home: Home) -> Self {
        Self {
            home,
            runs: Mutex::new(BTreeMap::new()),
        }
    }

    fn open(self: &Arc<Self>, run_id: &str) -> TranscriptLease {
        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.entry(run_id.to_owned()).or_default();
        entry.leases += 1;
        TranscriptLease {
            transcripts: Arc::clone(self),
            run_id: run_id.to_owned(),
        }
    }

    fn release(&self, run_id: &str) {
        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        let remove = if let Some(entry) = guard.get_mut(run_id) {
            entry.leases = entry.leases.saturating_sub(1);
            if entry.leases == 0 {
                if let Some(mut writer) = entry.writer.take() {
                    let _ = writer.flush();
                }
                true
            } else {
                false
            }
        } else {
            false
        };
        if remove {
            guard.remove(run_id);
        }
    }

    fn append(
        &self,
        run_id: &str,
        at: Timestamp,
        dir: &str,
        session_id: Option<&str>,
        payload: Value,
        flush: bool,
    ) -> Result<PathBuf> {
        let path = state::transcript_path(&self.home, run_id);
        let record = json!({
            "at": at,
            "dir": dir,
            "run_id": run_id,
            "session_id": session_id,
            "payload": payload,
        });
        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');

        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(run_id) {
            let writer = match entry.writer.as_mut() {
                Some(writer) => writer,
                None => {
                    if let Some(parent) = path.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&path)?;
                    entry
                        .writer
                        .insert(BufWriter::with_capacity(TRANSCRIPT_BUF_CAPACITY, file))
                }
            };
            writer.write_all(&line)?;
            if flush {
                writer.flush()?;
            }
            return Ok(path);
        }

        // No active transcript lease (e.g. a late/post-close record): write directly and close
        // the file immediately so closed runs never leak persistent FDs or map entries.
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        file.write_all(&line)?;
        Ok(path)
    }

    fn flush(&self, run_id: &str) {
        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(writer) = guard.get_mut(run_id).and_then(|e| e.writer.as_mut()) {
            let _ = writer.flush();
        }
    }

    fn close(&self, run_id: &str) {
        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        let remove = if let Some(entry) = guard.get_mut(run_id) {
            if let Some(mut writer) = entry.writer.take() {
                let _ = writer.flush();
            }
            entry.leases == 0
        } else {
            false
        };
        if remove {
            guard.remove(run_id);
        }
    }

    #[cfg(test)]
    fn open_entry_count(&self) -> usize {
        self.runs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    #[cfg(test)]
    fn open_file_count(&self) -> usize {
        self.runs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|entry| entry.writer.is_some())
            .count()
    }
}

impl Drop for TranscriptWriter {
    fn drop(&mut self) {
        let mut guard = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        for entry in guard.values_mut() {
            if let Some(writer) = entry.writer.as_mut() {
                let _ = writer.flush();
            }
        }
    }
}

/// Boxed async stdin sink for an ACP leaf stdio transport.
pub type AcpStdin = Box<dyn AsyncWrite + Unpin + Send>;
/// Boxed async stdout/stderr stream for an ACP leaf stdio transport.
pub type AcpStdout = Box<dyn AsyncRead + Unpin + Send>;

/// Exit status returned by an [`AcpProcessControl`] when an ACP transport terminates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpExitStatus {
    success: bool,
    detail: String,
}

impl AcpExitStatus {
    /// Wraps a real OS child [`std::process::ExitStatus`].
    pub fn from_std(status: std::process::ExitStatus) -> Self {
        Self {
            success: status.success(),
            detail: status.to_string(),
        }
    }

    /// Creates an exit status from a synthetic numeric exit code (for leaf replay transports).
    pub fn from_code(code: i32) -> Self {
        Self {
            success: code == 0,
            detail: format!("exit status: {code}"),
        }
    }

    /// Returns `true` if the underlying process/transport exited cleanly.
    pub fn success(&self) -> bool {
        self.success
    }
}

impl std::fmt::Display for AcpExitStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

/// Parameters passed to an [`AcpTransport`] at the leaf spawn boundary.
pub struct AcpSpawnRequest<'a> {
    pub workdir: &'a Path,
    pub run_id: &'a str,
    pub env: &'a BTreeMap<String, String>,
    pub board_agent: Option<&'a str>,
    pub board_task: Option<&'a str>,
    pub config: &'a AcpRunnerConfig,
}

/// Lifecycle control for a spawned ACP process (or deterministic leaf replay session).
pub trait AcpProcessControl: Send + Sync {
    /// OS PID, if backed by a real child process.
    fn pid(&self) -> Option<u32> {
        None
    }

    /// Unix process-group ID, if backed by a real detached child process group.
    fn pgid(&self) -> Option<u32> {
        None
    }

    /// Waits for the underlying process or replay session to exit.
    fn wait(&mut self) -> BoxFuture<'_, std::io::Result<AcpExitStatus>>;

    /// Gracefully waits up to `grace`, then escalates teardown and returns a short teardown
    /// mode label (`"graceful"`, `"sigterm"`, `"sigkill"`, or `"replay_closed"`).
    fn teardown(&mut self, grace: Duration) -> BoxFuture<'_, &'static str>;
}

/// Leaf stdio streams and lifecycle control returned by [`AcpTransport::spawn`].
pub struct AcpTransportStreams {
    pub stdin: AcpStdin,
    pub stdout: AcpStdout,
    pub stderr: Option<AcpStdout>,
    pub control: Box<dyn AcpProcessControl>,
}

/// Leaf stdio transport boundary for [`AcpRunner`].
///
/// Production runs use [`ProcessAcpTransport`], which spawns the configured official ACP
/// binary in its own Unix process group. Deterministic integration tests can inject
/// [`crate::acp_replay::ReplayAcpTransport`] at this leaf boundary to replay sanitized
/// recorded JSONL transcripts through the unmodified `AcpRunner`, SQLite persistence,
/// usage accounting, and daemon stack.
pub trait AcpTransport: Send + Sync {
    fn spawn(&self, req: AcpSpawnRequest<'_>) -> Result<AcpTransportStreams>;
}

struct ChildProcessControl {
    child: Child,
    pid: Option<u32>,
    pgid: Option<u32>,
}

impl Drop for ChildProcessControl {
    fn drop(&mut self) {
        // If this handle is dropped without going through `teardown_process_group` (e.g. a
        // `reconcile_budget` timeout drops `AcpRunner::spawn()` mid-handshake), `Child`'s
        // `kill_on_drop(true)` only signals the direct child PID. While `child` is still unreaped
        // (`child.id().is_some()`), its detached process group cannot have been reused by the OS,
        // so signaling `-pgid` tears down any grandchildren spawned during the handshake too.
        #[cfg(unix)]
        if self.child.id().is_some()
            && let Some(pg) = self.pgid.take()
        {
            let _ = signal_process_group(pg, rustix::process::Signal::KILL);
        }
    }
}

impl AcpProcessControl for ChildProcessControl {
    fn pid(&self) -> Option<u32> {
        self.pid
    }

    fn pgid(&self) -> Option<u32> {
        self.pgid
    }

    fn wait(&mut self) -> BoxFuture<'_, std::io::Result<AcpExitStatus>> {
        Box::pin(async move { self.child.wait().await.map(AcpExitStatus::from_std) })
    }

    fn teardown(&mut self, grace: Duration) -> BoxFuture<'_, &'static str> {
        Box::pin(async move {
            let outcome = teardown_process_group(&mut self.child, self.pgid, grace).await;
            self.pgid = None;
            outcome
        })
    }
}

/// Default production [`AcpTransport`] spawning the configured official ACP binary over stdio.
#[derive(Debug, Default)]
pub struct ProcessAcpTransport;

impl AcpTransport for ProcessAcpTransport {
    fn spawn(&self, req: AcpSpawnRequest<'_>) -> Result<AcpTransportStreams> {
        let bin = req.config.resolved_bin().ok_or_else(|| {
            anyhow::anyhow!(
                "no official ACP binary configured: set `[acp_runner] bin = \"...\"` in \
                 config.toml or set `BOARD_ACP_BIN`"
            )
        })?;
        let use_systemd = cfg!(target_os = "linux") && req.config.cgroup.enabled;
        let launch = build_launch_command(&bin, &req.config.args, &req.config.cgroup, use_systemd);

        let mut cmd = Command::new(&launch.program);
        // Scrub ambient parent session identity vars before applying `req.env` so a daemon
        // launched from a T3/Claude/Antigravity shell never leaks its own session identity
        // into managed ACP children (or their `board mcp` grandchildren).
        cmd.args(&launch.args)
            .current_dir(req.workdir)
            .env_remove(T3_THREAD_ENV)
            .env_remove(ORCA_SESSION_ENV)
            .env_remove(CLAUDE_SESSION_ENV)
            .env_remove(OPENCODE_SESSION_ENV)
            .env_remove(ANTIGRAVITY_CONVERSATION_ENV)
            .env_remove(BOARD_AGENT_ENV)
            .env_remove(BOARD_TASK_ENV)
            .envs(req.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().with_context(|| {
            format!(
                "spawning official ACP binary {:?} in {}",
                launch.program,
                req.workdir.display()
            )
        })?;
        let pid = child.id();
        #[cfg(unix)]
        let pgid = pid;
        #[cfg(not(unix))]
        let pgid = None;

        let stdin = child.stdin.take().context("ACP child stdin not piped")?;
        let stdout = child.stdout.take().context("ACP child stdout not piped")?;
        let stderr = child.stderr.take().map(|s| Box::new(s) as AcpStdout);

        Ok(AcpTransportStreams {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            stderr,
            control: Box::new(ChildProcessControl { child, pid, pgid }),
        })
    }
}

/// Headless ACP [`Runner`] speaking standard ACP JSON-RPC 2.0 over stdio to an official,
/// unmodified vendor binary.
#[derive(Clone)]
pub struct AcpRunner {
    inner: Arc<AcpRunnerInner>,
}

struct AcpRunnerInner {
    config: AcpRunnerConfig,
    home: Home,
    local_db: LocalDb,
    clock: Clock,
    transport: Arc<dyn AcpTransport>,
    idle_timeout: Duration,
    turn_timeout: Option<Duration>,
    loop_guard_threshold: usize,
    cancel_grace: Duration,
    handshake_timeout: Duration,
    transcripts: Arc<TranscriptWriter>,
    /// Map from handle `native_id` (and any replacement `session_id` after `session/load`
    /// fallback) to its shared session slot. Never referenced by `run_supervisor`, preventing
    /// `Arc` reference cycles so [`Drop`] always runs when the last [`AcpRunner`] is dropped.
    sessions: Mutex<BTreeMap<String, Arc<SessionSlot>>>,
}

/// Detached context owned by each background [`run_supervisor`] task (holding no reference to
/// [`AcpRunnerInner`] so dropping the last [`AcpRunner`] tears down live child processes).
#[derive(Clone)]
struct SupervisorContext {
    home: Home,
    local_db: LocalDb,
    clock: Clock,
    idle_timeout: Duration,
    turn_timeout: Option<Duration>,
    loop_guard_threshold: usize,
    cancel_grace: Duration,
    permission_policy: AcpPermissionPolicy,
    transcripts: Arc<TranscriptWriter>,
}

impl Drop for AcpRunnerInner {
    fn drop(&mut self) {
        let slots: Vec<Arc<SessionSlot>> = {
            let guard = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
            guard.values().cloned().collect()
        };
        for slot in slots {
            let (run_id, pgid, process_identity, detached_from_db) = {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    shared.run_id.clone(),
                    shared.pgid,
                    shared.process_identity.clone(),
                    shared.detached_from_db,
                )
            };
            #[cfg(unix)]
            if let Some(pg) = pgid {
                if detached_from_db {
                    let ctx = ProcessGuardContext {
                        home: &self.home,
                        now: (self.clock)(),
                        run_id: &run_id,
                        action: "drop",
                    };
                    if process_group_alive(Some(pg), process_identity.as_ref(), &ctx) {
                        let _ = signal_process_group(pg, rustix::process::Signal::KILL);
                    }
                } else {
                    let _ = signal_process_group(pg, rustix::process::Signal::KILL);
                }
            }
            if let Ok(mut control) = slot.control.try_lock() {
                control.cmd_tx = None;
                if let Some(task) = control.supervisor.take() {
                    task.abort();
                }
            }
        }
    }
}

impl AcpRunner {
    /// Creates a new headless [`AcpRunner`] backed by `config`, `$BOARD_HOME` (`home`), and
    /// `local_db` (`daemon.db`).
    pub fn new(config: AcpRunnerConfig, home: Home, local_db: LocalDb) -> Self {
        let idle_timeout = Duration::from_secs(config.idle_timeout_secs.max(1));
        let turn_timeout =
            (config.turn_timeout_secs > 0).then(|| Duration::from_secs(config.turn_timeout_secs));
        let cancel_grace = Duration::from_secs(config.cancel_grace_secs);
        let mut handshake_timeout = DEFAULT_HANDSHAKE_TIMEOUT.min(idle_timeout);
        if let Some(turn_cap) = turn_timeout {
            handshake_timeout = handshake_timeout.min(turn_cap);
        }
        let transcripts = Arc::new(TranscriptWriter::new(home.clone()));
        Self {
            inner: Arc::new(AcpRunnerInner {
                config,
                home,
                local_db,
                clock: system_clock(),
                transport: Arc::new(ProcessAcpTransport),
                idle_timeout,
                turn_timeout,
                loop_guard_threshold: DEFAULT_ACP_LOOP_GUARD_THRESHOLD,
                cancel_grace,
                handshake_timeout,
                transcripts,
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Replaces the leaf stdio [`AcpTransport`] used when spawning ACP sessions (for
    /// deterministic recorded-transcript replay tests).
    #[must_use]
    pub fn with_transport(self, transport: Arc<dyn AcpTransport>) -> Self {
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport,
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Replaces the clock used for [`RunEvent`] timestamps, `LocalDb` updates, transcripts,
    /// and Trail Rule records.
    #[must_use]
    pub fn with_clock(self, clock: Clock) -> Self {
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock,
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Overrides the per-turn stdout inactivity watchdog timeout (primarily for sub-second
    /// integration tests).
    #[must_use]
    pub fn with_idle_timeout(self, timeout: Duration) -> Self {
        let timeout = timeout.max(Duration::from_millis(10));
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Overrides the optional hard wall-clock per-turn timeout (primarily for sub-second
    /// integration tests or explicit wall-clock caps).
    #[must_use]
    pub fn with_turn_timeout(self, timeout: Duration) -> Self {
        let timeout = timeout.max(Duration::from_millis(10));
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: Some(timeout),
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Overrides the consecutive identical failing tool-call threshold for the conservative
    /// infinite-loop guard (`0` disables the guard).
    #[must_use]
    pub fn with_loop_guard_threshold(self, threshold: usize) -> Self {
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Overrides the graceful cancel wait before `SIGTERM` / `SIGKILL` escalation (primarily
    /// for sub-second integration tests).
    #[must_use]
    pub fn with_cancel_grace(self, grace: Duration) -> Self {
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: grace,
                handshake_timeout: self.inner.handshake_timeout,
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Overrides the handshake timeout for `initialize` and `session/new` / `session/load`.
    #[must_use]
    pub fn with_handshake_timeout(self, timeout: Duration) -> Self {
        Self {
            inner: Arc::new(AcpRunnerInner {
                config: self.inner.config.clone(),
                home: self.inner.home.clone(),
                local_db: self.inner.local_db.clone(),
                clock: Arc::clone(&self.inner.clock),
                transport: Arc::clone(&self.inner.transport),
                idle_timeout: self.inner.idle_timeout,
                turn_timeout: self.inner.turn_timeout,
                loop_guard_threshold: self.inner.loop_guard_threshold,
                cancel_grace: self.inner.cancel_grace,
                handshake_timeout: timeout.max(Duration::from_millis(50)),
                transcripts: Arc::clone(&self.inner.transcripts),
                sessions: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    /// Returns the configured [`AcpRunnerConfig`].
    pub fn config(&self) -> &AcpRunnerConfig {
        &self.inner.config
    }

    /// Returns cumulative token usage observed for `handle`, when non-zero.
    pub fn token_usage(&self, handle: &RunHandle) -> Option<RunTokenUsage> {
        let slot = self.lookup_slot(&handle.native_id)?;
        let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
        shared.token_usage()
    }

    fn supervisor_ctx(&self) -> SupervisorContext {
        SupervisorContext {
            home: self.inner.home.clone(),
            local_db: self.inner.local_db.clone(),
            clock: Arc::clone(&self.inner.clock),
            idle_timeout: self.inner.idle_timeout,
            turn_timeout: self.inner.turn_timeout,
            loop_guard_threshold: self.inner.loop_guard_threshold,
            cancel_grace: self.inner.cancel_grace,
            permission_policy: self.inner.config.permission_policy,
            transcripts: Arc::clone(&self.inner.transcripts),
        }
    }

    fn lookup_slot(&self, native_id: &str) -> Option<Arc<SessionSlot>> {
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(native_id)
            .cloned()
    }

    fn insert_slot(&self, key: String, slot: Arc<SessionSlot>) {
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, slot);
    }

    fn recover_slot_from_db(&self, handle: &RunHandle) -> Result<Option<Arc<SessionSlot>>> {
        let Some(rec) = self
            .inner
            .local_db
            .get_local_run_by_session(&handle.native_id)?
        else {
            return Ok(None);
        };
        if rec.runner != self.kind() {
            return Ok(None);
        }
        let workdir = handle
            .workdir
            .clone()
            .or(rec.worktree_path.clone())
            .unwrap_or_else(|| PathBuf::from("."));
        let guard_ctx = ProcessGuardContext {
            home: &self.inner.home,
            now: (self.inner.clock)(),
            run_id: &rec.run_id,
            action: "recover_slot_from_db",
        };
        let live_pre_restart = rec.pid.filter(|&pid| {
            process_group_alive(Some(pid), rec.process_identity.as_ref(), &guard_ctx)
        });
        let (state, runnable, busy, runs, pid, pgid, process_identity, detached_from_db) = match rec
            .state
        {
            LocalRunState::Cancelled => (
                RunnerState::Cancelled,
                false,
                false,
                0,
                None,
                None,
                None,
                false,
            ),
            LocalRunState::Failed => (
                RunnerState::Failed,
                false,
                false,
                0,
                None,
                None,
                None,
                false,
            ),
            LocalRunState::Orphaned => {
                (RunnerState::Gone, false, false, 0, None, None, None, false)
            }
            LocalRunState::Finished => (RunnerState::Idle, true, false, 1, None, None, None, false),
            LocalRunState::Running | LocalRunState::Starting | LocalRunState::Intent
                if live_pre_restart.is_some() =>
            {
                // A verified process from before restart is still running in its own process
                // group. Keep its pgid + identity so cancel()/close() terminate it cleanly,
                // and refuse concurrent respawn in send() until it finishes or is cancelled.
                // Keep `runs = 0` because the pre-restart turn never reached
                // `LocalRunState::Finished`.
                (
                    RunnerState::Running,
                    false,
                    true,
                    0,
                    live_pre_restart,
                    live_pre_restart,
                    rec.process_identity,
                    true,
                )
            }
            LocalRunState::Running | LocalRunState::Starting | LocalRunState::Intent => {
                // Pre-restart process is dead or failed identity verification without reaching
                // `LocalRunState::Finished`: never map an interrupted run to `Idle(runs=1)`
                // (which `renew_runs` would misclassify as `Succeeded`).
                (RunnerState::Gone, false, false, 0, None, None, None, false)
            }
        };
        let active_session_id = rec.session_id.unwrap_or_else(|| handle.native_id.clone());
        // Preserve strictly monotonic event sequence numbers across daemon restarts so
        // post-restart events are never filtered out by `ManagedRun::last_event_seq` or
        // dropped by `ON CONFLICT(run_id, seq) DO NOTHING` on the server.
        let persisted_seq = self
            .inner
            .local_db
            .load_watch_state()
            .ok()
            .and_then(|ws| {
                rec.run_id
                    .parse::<board_proto::RunId>()
                    .ok()
                    .and_then(|rid| ws.managed_runs.get(&rid).map(|m| m.last_event_seq))
            })
            .unwrap_or(0);
        let meta_value = rec
            .meta_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let board_agent = handle
            .agent_id
            .as_ref()
            .map(ToString::to_string)
            .or_else(|| {
                meta_value.as_ref().and_then(|v| {
                    ["agent_id", "BOARD_AGENT", "board_agent"]
                        .iter()
                        .find_map(|key| {
                            v.get(*key)
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                        })
                })
            })
            .or_else(|| handle.resolve_agent_id().ok().map(|id| id.to_string()));
        let board_task = rec
            .task_id
            .as_ref()
            .map(|id| id.as_str().to_owned())
            .or_else(|| {
                meta_value.as_ref().and_then(|v| {
                    BOARD_TASK_METADATA_KEYS.iter().find_map(|key| {
                        v.get(*key)
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                    })
                })
            });
        let slot = Arc::new(SessionSlot {
            shared: Mutex::new(SessionShared {
                run_id: rec.run_id,
                handle_native_id: handle.native_id.clone(),
                active_session_id: active_session_id.clone(),
                board_agent,
                board_task,
                workdir,
                model: None,
                state,
                runnable,
                busy,
                runs,
                reason: None,
                pid,
                pgid,
                process_identity,
                detached_from_db,
                next_seq: persisted_seq.saturating_add(1).max(1),
                events: VecDeque::new(),
                prompt_usage: RunTokenUsage::default(),
                update_usage: RunTokenUsage::default(),
            }),
            control: AsyncMutex::new(SessionControl::default()),
            respawn_lock: AsyncMutex::new(()),
            cancel_tx: watch::channel(None).0,
        });
        let mut guard = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = guard
            .entry(handle.native_id.clone())
            .or_insert_with(|| Arc::clone(&slot));
        let chosen = Arc::clone(entry);
        if active_session_id != handle.native_id {
            guard
                .entry(active_session_id)
                .or_insert_with(|| Arc::clone(&chosen));
        }
        Ok(Some(chosen))
    }
}

struct SessionSlot {
    shared: Mutex<SessionShared>,
    control: AsyncMutex<SessionControl>,
    /// Serializes concurrent `send()` respawns without holding `control` across spawn/handshake
    /// so `cancel()` and `close()` never block behind a slow or hung handshake.
    respawn_lock: AsyncMutex<()>,
    /// Set to `Some(reason)` on `cancel()` or `close()` to abort any in-flight respawn handshake.
    cancel_tx: watch::Sender<Option<String>>,
}

struct SessionShared {
    run_id: String,
    handle_native_id: String,
    active_session_id: String,
    board_agent: Option<String>,
    board_task: Option<String>,
    workdir: PathBuf,
    model: Option<ThreadModel>,
    state: RunnerState,
    runnable: bool,
    busy: bool,
    runs: u64,
    reason: Option<String>,
    pid: Option<u32>,
    pgid: Option<u32>,
    process_identity: Option<ProcessIdentity>,
    detached_from_db: bool,
    next_seq: u64,
    events: VecDeque<RunEvent>,
    /// Cumulative token usage summed from authoritative `session/prompt` results.
    prompt_usage: RunTokenUsage,
    /// Fallback token usage observed from `session/update` notifications (used only if no
    /// `session/prompt` usage was reported, avoiding double-counting).
    update_usage: RunTokenUsage,
}

impl SessionShared {
    fn token_usage(&self) -> Option<RunTokenUsage> {
        if self.prompt_usage.is_non_zero() {
            Some(self.prompt_usage)
        } else if self.update_usage.is_non_zero() {
            Some(self.update_usage)
        } else {
            None
        }
    }

    fn record_update_usage(&mut self, params: &Value) {
        if let Some(parsed) = extract_session_update_usage(params) {
            self.update_usage.tokens_in = self.update_usage.tokens_in.max(parsed.tokens_in);
            self.update_usage.cached_tokens =
                self.update_usage.cached_tokens.max(parsed.cached_tokens);
            self.update_usage.tokens_out = self.update_usage.tokens_out.max(parsed.tokens_out);
            self.update_usage.reasoning_tokens = self
                .update_usage
                .reasoning_tokens
                .max(parsed.reasoning_tokens);
        }
    }
    fn push_event(
        &mut self,
        at: Timestamp,
        kind: RunEventKind,
        summary: impl AsRef<str>,
        mut metadata: BTreeMap<String, String>,
    ) -> RunEvent {
        let seq = self.next_seq;
        self.next_seq += 1;
        metadata
            .entry("run_id".to_owned())
            .or_insert_with(|| self.run_id.clone());
        metadata
            .entry("session_id".to_owned())
            .or_insert_with(|| self.active_session_id.clone());
        let event = RunEvent {
            seq,
            at,
            kind,
            summary: clip_event_summary(summary.as_ref()),
            metadata,
        };
        if self.events.len() >= MAX_IN_MEMORY_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(event.clone());
        event
    }

    fn push_user_message(&mut self, at: Timestamp, msg: &SteerMessage) -> RunEvent {
        let mut meta = BTreeMap::new();
        meta.insert("role".to_owned(), "user".to_owned());
        if let Some(digest) = msg
            .digest
            .as_deref()
            .or_else(|| extract_wake_digest(&msg.text))
        {
            meta.insert("wake_digest".to_owned(), digest.to_owned());
        }
        self.push_event(at, RunEventKind::Message, &msg.text, meta)
    }

    fn status(&self) -> RunnerStatus {
        RunnerStatus {
            state: self.state,
            runnable: self.runnable,
            busy: self.busy,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(self.workdir.clone()),
            runs: Some(self.runs),
            reason: self.reason.clone(),
        }
    }
}

fn non_empty_reason(reason: &str) -> Option<String> {
    let trimmed = reason.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[derive(Default)]
struct SessionControl {
    cmd_tx: Option<mpsc::UnboundedSender<SupervisorCommand>>,
    supervisor: Option<tokio::task::JoinHandle<()>>,
}

enum SendAttempt {
    Delivered,
    ProcessGone,
    Rejected(String),
}

enum SupervisorCommand {
    SendPrompt {
        msg: SteerMessage,
        ack: oneshot::Sender<SendAttempt>,
    },
    Cancel {
        reason: String,
        done: oneshot::Sender<()>,
    },
}

struct SpawnedProcess {
    control: Box<dyn AcpProcessControl>,
    stdin: AcpStdin,
    stdout: BufReader<AcpStdout>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
    _transcript_lease: TranscriptLease,
    pid: Option<u32>,
    pgid: Option<u32>,
    process_identity: Option<ProcessIdentity>,
}

impl Drop for SpawnedProcess {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

/// Waits boundedly for a child's stderr reader task to reach EOF and flush its final lines
/// after process teardown, aborting and awaiting it if a lingering FD still holds the pipe open.
async fn finish_stderr_task(task: &mut Option<tokio::task::JoinHandle<()>>, timeout: Duration) {
    let Some(mut handle) = task.take() else {
        return;
    };
    if tokio::time::timeout(timeout, &mut handle).await.is_err() {
        handle.abort();
        let _ = handle.await;
    }
}

/// Tears down a spawned child's process group, joins its stderr reader task, releases its
/// transcript lease, and closes the buffered transcript handle.
async fn teardown_spawned_process(
    mut proc: SpawnedProcess,
    transcripts: &TranscriptWriter,
    run_id: &str,
    grace: Duration,
) {
    let _ = proc.control.teardown(grace).await;
    proc.pgid = None;
    finish_stderr_task(&mut proc.stderr_task, Duration::from_millis(500)).await;
    drop(proc);
    transcripts.close(run_id);
}

impl AcpRunner {
    fn spawn_child(
        &self,
        workdir: &Path,
        run_id: &str,
        board_agent: Option<&str>,
        board_task: Option<&str>,
    ) -> Result<SpawnedProcess> {
        crate::worktree::verify_workdir_exists(workdir)
            .with_context(|| format!("cannot spawn ACP child for {run_id}"))?;
        crate::rlimit::ensure_nofile_soft_limit_for_watch();
        let mut child_env = build_child_env(&self.inner.config.env, board_agent);
        if let Some(task) = board_task.map(str::trim).filter(|s| !s.is_empty()) {
            child_env.insert(BOARD_TASK_ENV.to_owned(), task.to_owned());
        }

        let streams = self.inner.transport.spawn(AcpSpawnRequest {
            workdir,
            run_id,
            env: &child_env,
            board_agent,
            board_task,
            config: &self.inner.config,
        })?;
        let pid = streams.control.pid();
        let pgid = streams.control.pgid();

        let stdin = streams.stdin;
        let stdout = BufReader::new(streams.stdout);
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(MAX_STDERR_TAIL)));

        let transcript_lease = self.inner.transcripts.open(run_id);
        let stderr_task = streams.stderr.map(|stderr| {
            let tail = Arc::clone(&stderr_tail);
            let transcripts = Arc::clone(&self.inner.transcripts);
            let stderr_lease = self.inner.transcripts.open(run_id);
            let clock = Arc::clone(&self.inner.clock);
            let run_id = run_id.to_owned();
            tokio::spawn(async move {
                let _lease = stderr_lease;
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    {
                        let mut guard = tail.lock().unwrap_or_else(PoisonError::into_inner);
                        if guard.len() >= MAX_STDERR_TAIL {
                            guard.pop_front();
                        }
                        guard.push_back(trimmed.to_owned());
                    }
                    let _ = transcripts.append(
                        &run_id,
                        (clock)(),
                        "stderr",
                        None,
                        json!({ "line": trimmed }),
                        false,
                    );
                }
                transcripts.flush(&run_id);
            })
        });

        Ok(SpawnedProcess {
            control: streams.control,
            stdin,
            stdout,
            stderr_tail,
            stderr_task,
            _transcript_lease: transcript_lease,
            pid,
            pgid,
            process_identity: None,
        })
    }

    async fn rpc_initialize(
        &self,
        proc: &mut SpawnedProcess,
        run_id: &str,
        rpc_id: u64,
        handshake_events: &mut Vec<PendingRunEvent>,
    ) -> Result<bool> {
        let req = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": {
                    "name": "agent-board",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }
        });
        write_json_line(&mut proc.stdin, &req).await?;
        let _ =
            self.inner
                .transcripts
                .append(run_id, (self.inner.clock)(), "client", None, req, false);
        let resp = read_rpc_response(
            &mut proc.stdout,
            &mut proc.stdin,
            rpc_id,
            self.inner.handshake_timeout,
            &self.inner.transcripts,
            run_id,
            &self.inner.clock,
            None,
            &proc.stderr_tail,
            self.inner.config.permission_policy,
            handshake_events,
        )
        .await
        .context("ACP initialize handshake failed")?;
        let result = extract_rpc_result(&resp, "initialize")?;
        let supports_load = result
            .get("agentCapabilities")
            .and_then(|c| c.get("loadSession"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        Ok(supports_load)
    }

    async fn rpc_session_new(
        &self,
        proc: &mut SpawnedProcess,
        run_id: &str,
        workdir: &Path,
        spec_model: Option<&ThreadModel>,
        next_rpc_id: &mut u64,
        handshake_events: &mut Vec<PendingRunEvent>,
    ) -> Result<String> {
        let rpc_id = *next_rpc_id;
        *next_rpc_id += 1;

        let mut params = Map::new();
        params.insert("cwd".to_owned(), json!(workdir.to_string_lossy()));
        params.insert("mcpServers".to_owned(), json!([]));

        let model = spec_model
            .map(|m| m.model.as_str())
            .or(self.inner.config.model.as_deref());
        if let Some(model) = model {
            params.insert("model".to_owned(), json!(model));
        }

        let options = merge_acp_options(&self.inner.config.options, spec_model);
        if !options.is_empty() {
            params.insert("options".to_owned(), json!(options));
        }

        let req = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "session/new",
            "params": Value::Object(params),
        });
        write_json_line(&mut proc.stdin, &req).await?;
        let _ =
            self.inner
                .transcripts
                .append(run_id, (self.inner.clock)(), "client", None, req, false);
        let resp = read_rpc_response(
            &mut proc.stdout,
            &mut proc.stdin,
            rpc_id,
            self.inner.handshake_timeout,
            &self.inner.transcripts,
            run_id,
            &self.inner.clock,
            None,
            &proc.stderr_tail,
            self.inner.config.permission_policy,
            handshake_events,
        )
        .await
        .context("ACP session/new failed")?;
        let result = extract_rpc_result(&resp, "session/new")?;
        let session_id = result
            .get("sessionId")
            .or_else(|| result.get("session_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .context("ACP session/new response missing non-empty sessionId")?
            .to_owned();
        self.rpc_apply_session_config(
            proc,
            run_id,
            &session_id,
            result,
            model,
            &options,
            next_rpc_id,
            handshake_events,
        )
        .await?;
        Ok(session_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn rpc_session_load(
        &self,
        proc: &mut SpawnedProcess,
        run_id: &str,
        session_id: &str,
        workdir: &Path,
        spec_model: Option<&ThreadModel>,
        next_rpc_id: &mut u64,
        handshake_events: &mut Vec<PendingRunEvent>,
    ) -> Result<()> {
        let rpc_id = *next_rpc_id;
        *next_rpc_id += 1;

        let req = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "session/load",
            "params": {
                "sessionId": session_id,
                "cwd": workdir.to_string_lossy(),
                "mcpServers": [],
            }
        });
        write_json_line(&mut proc.stdin, &req).await?;
        let _ = self.inner.transcripts.append(
            run_id,
            (self.inner.clock)(),
            "client",
            Some(session_id),
            req,
            false,
        );
        let resp = read_rpc_response(
            &mut proc.stdout,
            &mut proc.stdin,
            rpc_id,
            self.inner.handshake_timeout,
            &self.inner.transcripts,
            run_id,
            &self.inner.clock,
            Some(session_id),
            &proc.stderr_tail,
            self.inner.config.permission_policy,
            handshake_events,
        )
        .await
        .context("ACP session/load failed")?;
        let result = extract_rpc_result(&resp, "session/load")?;
        let model = spec_model
            .map(|m| m.model.as_str())
            .or(self.inner.config.model.as_deref());
        let options = merge_acp_options(&self.inner.config.options, spec_model);
        self.rpc_apply_session_config(
            proc,
            run_id,
            session_id,
            result,
            model,
            &options,
            next_rpc_id,
            handshake_events,
        )
        .await?;
        Ok(())
    }

    /// Applies requested `model` and `options` (such as `thought_level` / `effort`) via
    /// standard ACP `session/set_config_option` / `session/set_model` calls when the
    /// `session/new` or `session/load` result advertises `configOptions` or `models`.
    ///
    /// Agents like Antigravity ACP ignore non-standard `model`/`options` fields in
    /// `session/new` and start every session at their default (`gemini-4-neon-high`); sending
    /// `session/set_config_option` (or `session/set_model`) ensures tiered judge models and
    /// thinking levels actually take effect before the first `session/prompt`.
    ///
    /// Agent JSON-RPC rejections (e.g. an unsupported option) are logged as warnings without
    /// aborting the session; fatal transport I/O errors and handshake timeouts propagate so
    /// the caller tears down a dead or desynchronized child process.
    #[allow(clippy::too_many_arguments)]
    async fn rpc_apply_session_config(
        &self,
        proc: &mut SpawnedProcess,
        run_id: &str,
        session_id: &str,
        session_result: &Value,
        requested_model: Option<&str>,
        requested_options: &BTreeMap<String, String>,
        next_rpc_id: &mut u64,
        handshake_events: &mut Vec<PendingRunEvent>,
    ) -> Result<()> {
        let mut config_options: Vec<Value> = session_result
            .get("configOptions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let models = session_result.get("models");
        if config_options.is_empty() && models.is_none() {
            return Ok(());
        }
        let mut current_model_id = models
            .and_then(|m| m.get("currentModelId"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        // 1. Apply requested model first (switching models can refresh configOptions).
        if let Some(model) = requested_model
            && let Some(call) =
                resolve_model_call(&config_options, models, current_model_id.as_deref(), model)
        {
            match self
                .send_session_config_call(
                    proc,
                    run_id,
                    session_id,
                    &call,
                    next_rpc_id,
                    handshake_events,
                )
                .await?
            {
                Ok(result) => {
                    if let Some(updated) = result.get("configOptions").and_then(Value::as_array) {
                        config_options = updated.clone();
                    }
                    if let SessionConfigCall::SetModel { model_id } = call {
                        current_model_id = Some(model_id);
                    }
                }
                Err(rpc_err) => {
                    tracing::warn!(
                        "ACP run {run_id}: agent rejected session model {model:?}: {rpc_err}"
                    );
                }
            }
        }

        // 2. Apply requested options (`thought_level`, `effort`, etc.).
        for (key, value) in requested_options {
            let Some(call) = resolve_option_call(
                &config_options,
                models,
                current_model_id.as_deref(),
                requested_model,
                key,
                value,
            ) else {
                continue;
            };
            match self
                .send_session_config_call(
                    proc,
                    run_id,
                    session_id,
                    &call,
                    next_rpc_id,
                    handshake_events,
                )
                .await?
            {
                Ok(result) => {
                    if let Some(updated) = result.get("configOptions").and_then(Value::as_array) {
                        config_options = updated.clone();
                    }
                    if let SessionConfigCall::SetModel { model_id } = call {
                        current_model_id = Some(model_id);
                    }
                }
                Err(rpc_err) => {
                    tracing::warn!(
                        "ACP run {run_id}: agent rejected session option {key}={value:?}: {rpc_err}"
                    );
                }
            }
        }
        Ok(())
    }

    async fn send_session_config_call(
        &self,
        proc: &mut SpawnedProcess,
        run_id: &str,
        session_id: &str,
        call: &SessionConfigCall,
        next_rpc_id: &mut u64,
        handshake_events: &mut Vec<PendingRunEvent>,
    ) -> Result<std::result::Result<Value, String>> {
        let rpc_id = *next_rpc_id;
        *next_rpc_id += 1;
        let (method, params) = match call {
            SessionConfigCall::SetConfigOption { config_id, value } => (
                "session/set_config_option",
                json!({
                    "sessionId": session_id,
                    "configId": config_id,
                    "value": value,
                }),
            ),
            SessionConfigCall::SetModel { model_id } => (
                "session/set_model",
                json!({
                    "sessionId": session_id,
                    "modelId": model_id,
                }),
            ),
        };
        let req = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": method,
            "params": params,
        });
        write_json_line(&mut proc.stdin, &req).await?;
        let _ = self.inner.transcripts.append(
            run_id,
            (self.inner.clock)(),
            "client",
            Some(session_id),
            req,
            false,
        );
        let resp = read_rpc_response(
            &mut proc.stdout,
            &mut proc.stdin,
            rpc_id,
            self.inner.handshake_timeout,
            &self.inner.transcripts,
            run_id,
            &self.inner.clock,
            Some(session_id),
            &proc.stderr_tail,
            self.inner.config.permission_policy,
            handshake_events,
        )
        .await
        .with_context(|| format!("ACP {method} failed"))?;
        Ok(extract_rpc_result(&resp, method)
            .cloned()
            .map_err(|err| format!("{err:#}")))
    }

    fn persist_spawn_in_db(
        &self,
        spec: &RunSpec,
        workdir: &Path,
        session_id: &str,
        pid: Option<u32>,
        process_identity: Option<&ProcessIdentity>,
        now: Timestamp,
    ) -> Result<()> {
        if self.inner.local_db.get_local_run(&spec.run_id)?.is_some() {
            self.inner.local_db.update_local_run_runtime(
                &spec.run_id,
                LocalRunState::Running,
                Some(session_id),
                pid,
                process_identity,
                false,
                now,
            )?;
            return Ok(());
        }
        let board = spec
            .metadata
            .get("board")
            .and_then(|raw| raw.parse::<BoardSlug>().ok())
            .unwrap_or_else(|| "local".parse().expect("valid fallback board slug"));
        let task_id = resolve_spec_metadata_board_task(spec).and_then(|raw| raw.parse().ok());
        let kind = spec
            .metadata
            .get("kind")
            .cloned()
            .unwrap_or_else(|| "worker".to_owned());
        let branch = spec.metadata.get("branch").cloned();
        let cost_units = spec
            .metadata
            .get("cost_units")
            .and_then(|raw| raw.parse::<u32>().ok())
            .unwrap_or(2);
        let meta_json = (!spec.metadata.is_empty())
            .then(|| serde_json::to_string(&spec.metadata).ok())
            .flatten();
        let record = LocalRunRecord {
            run_id: spec.run_id.clone(),
            task_id,
            board,
            kind,
            runner: self.kind().to_owned(),
            session_id: Some(session_id.to_owned()),
            worktree_path: Some(workdir.to_path_buf()),
            branch,
            cost_units,
            pid,
            process_identity: process_identity.cloned(),
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json,
        };
        self.inner.local_db.upsert_local_run(&record)
    }

    fn launch_supervisor(
        &self,
        slot: Arc<SessionSlot>,
        proc: SpawnedProcess,
        initial_prompt_id: u64,
        next_rpc_id: u64,
    ) -> (
        mpsc::UnboundedSender<SupervisorCommand>,
        tokio::task::JoinHandle<()>,
    ) {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let ctx = self.supervisor_ctx();
        let task = tokio::spawn(async move {
            run_supervisor(ctx, slot, proc, initial_prompt_id, next_rpc_id, cmd_rx).await;
        });
        (cmd_tx, task)
    }
}

impl Runner for AcpRunner {
    fn kind(&self) -> &'static str {
        "acp"
    }

    fn spawn<'a>(
        &'a self,
        spec: &'a RunSpec,
        workdir: &'a Path,
    ) -> BoxFuture<'a, Result<RunHandle>> {
        Box::pin(async move {
            let spec_metadata_agent = resolve_spec_metadata_board_agent(spec);
            let spec_board_agent = resolve_spec_board_agent(spec, &self.inner.config.env);
            let spec_board_task = resolve_spec_metadata_board_task(spec);
            let mut proc = self.spawn_child(
                workdir,
                &spec.run_id,
                spec_board_agent.as_deref(),
                spec_board_task.as_deref(),
            )?;
            let mut handshake_events = Vec::new();
            let mut persisted_in_db = false;
            let setup = async {
                let _supports_load = self
                    .rpc_initialize(&mut proc, &spec.run_id, 1, &mut handshake_events)
                    .await?;
                crate::worktree::verify_workdir_exists(workdir).with_context(|| {
                    format!(
                        "cannot start ACP session/new for {}: workdir disappeared during initialize",
                        spec.run_id
                    )
                })?;
                let mut next_id = 2u64;
                let session_id = self
                    .rpc_session_new(
                        &mut proc,
                        &spec.run_id,
                        workdir,
                        spec.model.as_ref(),
                        &mut next_id,
                        &mut handshake_events,
                    )
                    .await?;
                let now = (self.inner.clock)();
                proc.process_identity = proc.pid.and_then(capture_process_identity);
                crate::worktree::verify_workdir_exists(workdir).with_context(|| {
                    format!(
                        "cannot send initial ACP prompt for {}: workdir disappeared before prompt launch",
                        spec.run_id
                    )
                })?;
                self.persist_spawn_in_db(
                    spec,
                    workdir,
                    &session_id,
                    proc.pid,
                    proc.process_identity.as_ref(),
                    now,
                )?;
                persisted_in_db = true;
                let prompt_id = next_id;
                send_session_prompt(
                    &mut proc.stdin,
                    &self.inner.transcripts,
                    &spec.run_id,
                    &session_id,
                    prompt_id,
                    &spec.prompt,
                    &self.inner.clock,
                )
                .await?;
                self.inner.transcripts.flush(&spec.run_id);
                Ok::<(String, Timestamp, u64), anyhow::Error>((session_id, now, prompt_id))
            }
            .await;

            let (session_id, now, prompt_id) = match setup {
                Ok(pair) => pair,
                Err(err) => {
                    teardown_spawned_process(
                        proc,
                        &self.inner.transcripts,
                        &spec.run_id,
                        self.inner.cancel_grace.min(Duration::from_secs(2)),
                    )
                    .await;
                    if persisted_in_db {
                        let fail_now = (self.inner.clock)();
                        if let Err(db_err) = self.inner.local_db.update_local_run_runtime(
                            &spec.run_id,
                            LocalRunState::Failed,
                            None,
                            None,
                            None,
                            true,
                            fail_now,
                        ) {
                            tracing::warn!(
                                "failed to mark ACP local_run {} Failed after spawn error: {db_err:#}",
                                spec.run_id
                            );
                        }
                    }
                    return Err(err);
                }
            };

            let mut handle = RunHandle::new(self.kind(), &session_id).with_workdir(workdir);
            // Only bind a per-run explicit agent_id from `spec.metadata`; never bind a
            // static `config.env["BOARD_AGENT"]` onto the RunHandle or concurrent runs
            // would collide on one server AgentId.
            if let Some(explicit) = spec_metadata_agent
                .as_deref()
                .and_then(|raw| raw.parse::<AgentId>().ok())
            {
                handle = handle.with_agent_id(explicit);
            } else if let Ok(agent_id) = handle.resolve_agent_id() {
                handle = handle.with_agent_id(agent_id);
            }
            let resolved_board_agent =
                spec_metadata_agent.or_else(|| handle.agent_id.as_ref().map(ToString::to_string));

            let slot = Arc::new(SessionSlot {
                shared: Mutex::new(SessionShared {
                    run_id: spec.run_id.clone(),
                    handle_native_id: session_id.clone(),
                    active_session_id: session_id.clone(),
                    board_agent: resolved_board_agent,
                    board_task: spec_board_task,
                    workdir: workdir.to_path_buf(),
                    model: spec.model.clone(),
                    state: RunnerState::Running,
                    runnable: true,
                    busy: true,
                    runs: 1,
                    reason: None,
                    pid: proc.pid,
                    pgid: proc.pgid,
                    process_identity: proc.process_identity.clone(),
                    detached_from_db: false,
                    next_seq: 1,
                    events: VecDeque::new(),
                    prompt_usage: RunTokenUsage::default(),
                    update_usage: RunTokenUsage::default(),
                }),
                control: AsyncMutex::new(SessionControl::default()),
                respawn_lock: AsyncMutex::new(()),
                cancel_tx: watch::channel(None).0,
            });

            {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.push_event(
                    now,
                    RunEventKind::Phase,
                    format!("started {}", spec.title),
                    BTreeMap::new(),
                );
                for ev in handshake_events {
                    shared.push_event(ev.at, ev.kind, ev.summary, ev.metadata);
                }
                shared.push_user_message(now, &SteerMessage::new(&spec.prompt));
            }

            let (cmd_tx, supervisor) =
                self.launch_supervisor(Arc::clone(&slot), proc, prompt_id, prompt_id + 1);
            {
                let mut control = slot.control.lock().await;
                control.cmd_tx = Some(cmd_tx);
                control.supervisor = Some(supervisor);
            }
            self.insert_slot(session_id, slot);

            Ok(handle)
        })
    }

    fn send<'a>(
        &'a self,
        handle: &'a RunHandle,
        msg: &'a SteerMessage,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let slot = match self.lookup_slot(&handle.native_id) {
                Some(slot) => slot,
                None => self.recover_slot_from_db(handle)?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "ACP session {:?} is not known locally or in daemon.db",
                        handle.native_id
                    )
                })?,
            };

            // Fast path: deliver to a live supervisor without holding `slot.control` across
            // the `ack_rx.await` or any respawn handshake, so `cancel()` and `close()` never
            // block behind slow I/O or handshakes.
            let live_tx = {
                let control = slot.control.lock().await;
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                if slot.cancel_tx.borrow().is_some()
                    || matches!(shared.state, RunnerState::Cancelled | RunnerState::Failed)
                    || (!shared.runnable && control.cmd_tx.is_none())
                {
                    bail!(
                        "ACP session {} is not runnable (state: {:?})",
                        handle.native_id,
                        shared.state
                    );
                }
                control.cmd_tx.clone()
            };

            if let Some(tx) = live_tx {
                let (ack_tx, ack_rx) = oneshot::channel();
                if tx
                    .send(SupervisorCommand::SendPrompt {
                        msg: msg.clone(),
                        ack: ack_tx,
                    })
                    .is_ok()
                {
                    match ack_rx.await {
                        Ok(SendAttempt::Delivered) => return Ok(()),
                        Ok(SendAttempt::Rejected(reason)) => bail!("{reason}"),
                        Ok(SendAttempt::ProcessGone) | Err(_) => {
                            // Fall through to reap supervisor exit and respawn if idle.
                        }
                    }
                }
            }

            // Serialize respawns with `respawn_lock` (never acquired by `cancel()`/`close()`),
            // waking immediately if cancellation is signaled while waiting.
            let mut cancel_rx = slot.cancel_tx.subscribe();
            let _respawn_guard = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|r| r.is_some()) => {
                    bail!("ACP session {} is cancelled", handle.native_id);
                }
                guard = slot.respawn_lock.lock() => guard,
            };

            // Re-check fast path in case an earlier `send()` respawned while we waited,
            // and reap any finished supervisor handle without holding `control` across respawn.
            let (retry_ack_rx, exited_supervisor) = {
                let mut control = slot.control.lock().await;
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                if slot.cancel_tx.borrow().is_some()
                    || matches!(shared.state, RunnerState::Cancelled | RunnerState::Failed)
                    || (!shared.runnable && control.cmd_tx.is_none())
                {
                    bail!(
                        "ACP session {} is not runnable (state: {:?})",
                        handle.native_id,
                        shared.state
                    );
                }
                if let Some(tx) = control.cmd_tx.as_ref() {
                    let (ack_tx, ack_rx) = oneshot::channel();
                    if tx
                        .send(SupervisorCommand::SendPrompt {
                            msg: msg.clone(),
                            ack: ack_tx,
                        })
                        .is_ok()
                    {
                        (Some(ack_rx), None)
                    } else {
                        control.cmd_tx = None;
                        (None, control.supervisor.take())
                    }
                } else {
                    (None, control.supervisor.take())
                }
            };

            if let Some(ack_rx) = retry_ack_rx {
                match ack_rx.await {
                    Ok(SendAttempt::Delivered) => return Ok(()),
                    Ok(SendAttempt::Rejected(reason)) => bail!("{reason}"),
                    Ok(SendAttempt::ProcessGone) | Err(_) => {
                        // Keep `cmd_tx` alive while reaping the exiting supervisor so a
                        // supervisor waiting for child exit after stdout EOF does not see a
                        // spurious `channel_closed` (`runner_dropped`) before inspecting the
                        // child's real exit status, and `cancel()` can still reach it.
                        let task = {
                            let mut control = slot.control.lock().await;
                            control.supervisor.take()
                        };
                        if let Some(task) = task {
                            let _ = task.await;
                        }
                        let mut control = slot.control.lock().await;
                        if control.supervisor.is_none() {
                            control.cmd_tx = None;
                        }
                    }
                }
            } else if let Some(task) = exited_supervisor {
                let _ = task.await;
            }

            if slot.cancel_tx.borrow().is_some() {
                bail!("ACP session {} is cancelled", handle.native_id);
            }

            let (
                run_id,
                prev_session_id,
                board_agent,
                board_task,
                workdir,
                model,
                state,
                runnable,
                existing_pgid,
                existing_identity,
            ) = {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    shared.run_id.clone(),
                    shared.active_session_id.clone(),
                    shared
                        .board_agent
                        .clone()
                        .or_else(|| handle.resolve_agent_id().ok().map(|id| id.to_string())),
                    shared.board_task.clone(),
                    handle
                        .workdir
                        .clone()
                        .unwrap_or_else(|| shared.workdir.clone()),
                    shared.model.clone(),
                    shared.state,
                    shared.runnable,
                    shared.pgid,
                    shared.process_identity.clone(),
                )
            };

            let guard_ctx = ProcessGuardContext {
                home: &self.inner.home,
                now: (self.inner.clock)(),
                run_id: &run_id,
                action: "send",
            };
            if process_group_alive(existing_pgid, existing_identity.as_ref(), &guard_ctx) {
                bail!(
                    "ACP session {} still has a live pre-restart process group ({:?}); cancel it \
                     or wait for it to exit before resuming",
                    handle.native_id,
                    existing_pgid
                );
            }
            if existing_pgid.is_some() {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
            }
            if !runnable || matches!(state, RunnerState::Cancelled | RunnerState::Failed) {
                bail!(
                    "ACP session {} is not runnable (state: {:?})",
                    handle.native_id,
                    state
                );
            }
            crate::worktree::verify_workdir_exists(&workdir)
                .with_context(|| format!("cannot resume ACP session {}", handle.native_id))?;

            // Respawn official binary and resume via session/load WITHOUT holding `slot.control`,
            // racing against `cancel_rx` so `cancel()`/`close()` abort a stalled handshake at once.
            let mut proc = self.spawn_child(
                &workdir,
                &run_id,
                board_agent.as_deref(),
                board_task.as_deref(),
            )?;
            let mut handshake_events = Vec::new();
            let resume_fut = async {
                let supports_load = self
                    .rpc_initialize(&mut proc, &run_id, 1, &mut handshake_events)
                    .await?;
                let mut next_id = 2u64;
                let (active_session_id, fallback_info) = if supports_load {
                    match self
                        .rpc_session_load(
                            &mut proc,
                            &run_id,
                            &prev_session_id,
                            &workdir,
                            model.as_ref(),
                            &mut next_id,
                            &mut handshake_events,
                        )
                        .await
                    {
                        Ok(()) => (prev_session_id.clone(), None),
                        Err(err) => {
                            let err_text = format!("{err:#}");
                            let trail_now = (self.inner.clock)();
                            // Trail Rule: write fallback record BEFORE acting on session/new.
                            let pre_record = json!({
                                "at": trail_now,
                                "runner": self.kind(),
                                "run_id": run_id,
                                "previous_session_id": prev_session_id,
                                "workdir": workdir,
                                "reason": "session_load_unsupported",
                                "error": err_text,
                            });
                            let trail_path =
                                state::append_acp_fallback(&self.inner.home, &pre_record)
                                    .context("recording ACP session/load fallback trail entry")?;
                            let new_id = self
                                .rpc_session_new(
                                    &mut proc,
                                    &run_id,
                                    &workdir,
                                    model.as_ref(),
                                    &mut next_id,
                                    &mut handshake_events,
                                )
                                .await?;
                            (new_id, Some((err_text, trail_path, trail_now)))
                        }
                    }
                } else {
                    let err_text =
                        "agent declared agentCapabilities.loadSession = false".to_owned();
                    let trail_now = (self.inner.clock)();
                    let pre_record = json!({
                        "at": trail_now,
                        "runner": self.kind(),
                        "run_id": run_id,
                        "previous_session_id": prev_session_id,
                        "workdir": workdir,
                        "reason": "session_load_unsupported",
                        "error": err_text,
                    });
                    let trail_path = state::append_acp_fallback(&self.inner.home, &pre_record)
                        .context("recording ACP session/load fallback trail entry")?;
                    let new_id = self
                        .rpc_session_new(
                            &mut proc,
                            &run_id,
                            &workdir,
                            model.as_ref(),
                            &mut next_id,
                            &mut handshake_events,
                        )
                        .await?;
                    (new_id, Some((err_text, trail_path, trail_now)))
                };

                proc.process_identity = proc.pid.and_then(capture_process_identity);
                let prompt_id = next_id;
                Ok::<(String, Option<(String, PathBuf, Timestamp)>, u64, u64), anyhow::Error>((
                    active_session_id,
                    fallback_info,
                    prompt_id,
                    prompt_id + 1,
                ))
            };

            let resume_result = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|r| r.is_some()) => {
                    Err(anyhow::anyhow!(
                        "ACP session {} cancelled during resume",
                        handle.native_id
                    ))
                }
                res = resume_fut => res,
            };

            let (active_session_id, fallback_info, prompt_id, next_rpc_id) = match resume_result {
                Ok(res) => res,
                Err(err) => {
                    if !handshake_events.is_empty() {
                        let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                        for ev in handshake_events {
                            shared.push_event(ev.at, ev.kind, ev.summary, ev.metadata);
                        }
                    }
                    teardown_spawned_process(
                        proc,
                        &self.inner.transcripts,
                        &run_id,
                        self.inner.cancel_grace.min(Duration::from_secs(2)),
                    )
                    .await;
                    return Err(err);
                }
            };

            // Re-acquire `slot.control` to serialize prompt delivery, the `local_runs` Running
            // update, and supervisor registration against `cancel()`/`close()`.
            let mut control = slot.control.lock().await;
            if slot.cancel_tx.borrow().is_some() {
                drop(control);
                teardown_spawned_process(
                    proc,
                    &self.inner.transcripts,
                    &run_id,
                    self.inner.cancel_grace.min(Duration::from_secs(2)),
                )
                .await;
                bail!("ACP session {} cancelled during resume", handle.native_id);
            }

            if let Err(err) = crate::worktree::verify_workdir_exists(&workdir).with_context(|| {
                format!(
                    "cannot send resume ACP prompt for {}: workdir disappeared during handshake",
                    handle.native_id
                )
            }) {
                drop(control);
                teardown_spawned_process(
                    proc,
                    &self.inner.transcripts,
                    &run_id,
                    self.inner.cancel_grace.min(Duration::from_secs(2)),
                )
                .await;
                return Err(err);
            }

            let prompt_res = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|r| r.is_some()) => {
                    Err(anyhow::anyhow!(
                        "ACP session {} cancelled during resume",
                        handle.native_id
                    ))
                }
                res = send_session_prompt(
                    &mut proc.stdin,
                    &self.inner.transcripts,
                    &run_id,
                    &active_session_id,
                    prompt_id,
                    &msg.text,
                    &self.inner.clock,
                ) => res,
            };
            if let Err(err) = prompt_res {
                if !handshake_events.is_empty() {
                    let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                    for ev in handshake_events {
                        shared.push_event(ev.at, ev.kind, ev.summary, ev.metadata);
                    }
                }
                drop(control);
                teardown_spawned_process(
                    proc,
                    &self.inner.transcripts,
                    &run_id,
                    self.inner.cancel_grace.min(Duration::from_secs(2)),
                )
                .await;
                return Err(err);
            }
            if slot.cancel_tx.borrow().is_some() {
                drop(control);
                teardown_spawned_process(
                    proc,
                    &self.inner.transcripts,
                    &run_id,
                    self.inner.cancel_grace.min(Duration::from_secs(2)),
                )
                .await;
                bail!("ACP session {} cancelled during resume", handle.native_id);
            }
            self.inner.transcripts.flush(&run_id);

            let now = (self.inner.clock)();
            let db_res: Result<()> = (|| {
                if active_session_id != prev_session_id {
                    self.inner.local_db.record_local_run_session_alias(
                        &run_id,
                        &prev_session_id,
                        now,
                    )?;
                }
                self.inner.local_db.update_local_run_runtime(
                    &run_id,
                    LocalRunState::Running,
                    Some(&active_session_id),
                    proc.pid,
                    proc.process_identity.as_ref(),
                    false,
                    now,
                )?;
                Ok(())
            })();
            if let Err(err) = db_res {
                drop(control);
                teardown_spawned_process(
                    proc,
                    &self.inner.transcripts,
                    &run_id,
                    self.inner.cancel_grace.min(Duration::from_secs(2)),
                )
                .await;
                return Err(err);
            }

            if let Some((reason, trail_path, trail_now)) = fallback_info {
                let transcript_record = json!({
                    "at": trail_now,
                    "runner": self.kind(),
                    "run_id": run_id,
                    "previous_session_id": prev_session_id,
                    "new_session_id": active_session_id,
                    "workdir": workdir,
                    "reason": "session_load_unsupported",
                    "error": reason,
                    "trail_path": trail_path,
                });
                let _ = self.inner.transcripts.append(
                    &run_id,
                    now,
                    "runner",
                    Some(&active_session_id),
                    transcript_record,
                    true,
                );
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.active_session_id = active_session_id.clone();
                let mut meta = BTreeMap::new();
                meta.insert("fallback".to_owned(), "session_load_unsupported".to_owned());
                meta.insert("previous_session_id".to_owned(), prev_session_id.clone());
                meta.insert("trail_path".to_owned(), trail_path.display().to_string());
                shared.push_event(
                    now,
                    RunEventKind::Note,
                    format!(
                        "session/load unsupported for {prev_session_id}; started replacement session {active_session_id}: {reason}"
                    ),
                    meta,
                );
            } else {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                let mut meta = BTreeMap::new();
                meta.insert("resumed".to_owned(), "session_load".to_owned());
                shared.push_event(
                    now,
                    RunEventKind::Phase,
                    format!("resumed session {active_session_id}"),
                    meta,
                );
            }

            {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.active_session_id = active_session_id.clone();
                shared.state = RunnerState::Running;
                shared.runnable = true;
                shared.busy = true;
                shared.runs += 1;
                shared.reason = None;
                shared.pid = proc.pid;
                shared.pgid = proc.pgid;
                shared.process_identity = proc.process_identity.clone();
                shared.detached_from_db = false;
                for ev in handshake_events {
                    shared.push_event(ev.at, ev.kind, ev.summary, ev.metadata);
                }
                shared.push_user_message(now, msg);
            }

            if active_session_id != handle.native_id {
                self.insert_slot(active_session_id, Arc::clone(&slot));
            }

            let (cmd_tx, supervisor) =
                self.launch_supervisor(Arc::clone(&slot), proc, prompt_id, next_rpc_id);
            control.cmd_tx = Some(cmd_tx);
            control.supervisor = Some(supervisor);
            Ok(())
        })
    }

    fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
        Box::pin(async move {
            if let Some(slot) = self.lookup_slot(&handle.native_id) {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                return Ok(shared.status());
            }
            if let Some(slot) = self.recover_slot_from_db(handle)? {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                return Ok(shared.status());
            }
            Ok(RunnerStatus {
                state: RunnerState::Gone,
                runnable: false,
                busy: false,
                runtime: None,
                workdir: None,
                runs: None,
                reason: None,
            })
        })
    }

    fn cancel<'a>(&'a self, handle: &'a RunHandle, reason: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let now = (self.inner.clock)();
            let slot = match self.lookup_slot(&handle.native_id) {
                Some(slot) => Some(slot),
                None => self.recover_slot_from_db(handle)?,
            };

            let Some(slot) = slot else {
                record_cancel_trail(
                    &self.inner.home,
                    now,
                    self.kind(),
                    handle,
                    reason,
                    "already_ended",
                    true,
                )?;
                return Ok(());
            };

            // Trail Rule: persist cancellation record BEFORE sending session/cancel or signals.
            record_cancel_trail(
                &self.inner.home,
                now,
                self.kind(),
                handle,
                reason,
                "cancelled",
                true,
            )?;

            // Signal any in-flight `send()` spawn/handshake (and any concurrent
            // `stopReason="cancelled"` handling in `run_supervisor`) immediately before acquiring
            // `control`. Use `send_replace` so the reason is stored even when no `watch::Receiver`
            // is currently subscribed.
            slot.cancel_tx.send_replace(Some(reason.to_owned()));

            let mut control = slot.control.lock().await;
            if let Some(tx) = control.cmd_tx.take() {
                let (done_tx, done_rx) = oneshot::channel();
                if tx
                    .send(SupervisorCommand::Cancel {
                        reason: reason.to_owned(),
                        done: done_tx,
                    })
                    .is_ok()
                {
                    let _ = done_rx.await;
                }
            }
            if let Some(task) = control.supervisor.take() {
                let _ = task.await;
            }

            // If this session was recovered from LocalDb with a still-live pre-restart pgid,
            // verify its process identity before signaling.
            let (orphan_run_id, orphan_pgid, orphan_identity) = {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    shared.run_id.clone(),
                    shared.pgid,
                    shared.process_identity.clone(),
                )
            };
            if orphan_pgid.is_some() {
                let guard_ctx = ProcessGuardContext {
                    home: &self.inner.home,
                    now,
                    run_id: &orphan_run_id,
                    action: "cancel",
                };
                let _ = terminate_detached_process_group(
                    orphan_pgid,
                    orphan_identity.as_ref(),
                    self.inner.cancel_grace,
                    &guard_ctx,
                )
                .await;
            }

            // Ensure state + LocalDb reflect cancellation even if process had already exited idle.
            let run_id = {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                let already_cancelled = shared.state == RunnerState::Cancelled;
                shared.state = RunnerState::Cancelled;
                shared.runnable = false;
                shared.busy = false;
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
                if !already_cancelled {
                    shared.reason = non_empty_reason(reason);
                    let mut meta = BTreeMap::new();
                    meta.insert("reason".to_owned(), reason.to_owned());
                    shared.push_event(now, RunEventKind::Cancelled, reason, meta);
                } else if shared.reason.is_none() {
                    shared.reason = non_empty_reason(reason);
                }
                shared.run_id.clone()
            };
            self.inner.local_db.update_local_run_runtime(
                &run_id,
                LocalRunState::Cancelled,
                None,
                None,
                None,
                true,
                (self.inner.clock)(),
            )?;
            self.inner.transcripts.close(&run_id);
            Ok(())
        })
    }

    fn poll_events<'a>(
        &'a self,
        handle: &'a RunHandle,
        after_seq: u64,
    ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
        Box::pin(async move {
            let Some(slot) = self.lookup_slot(&handle.native_id) else {
                return Ok(Vec::new());
            };
            let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(shared
                .events
                .iter()
                .filter(|ev| ev.seq > after_seq)
                .cloned()
                .collect())
        })
    }

    fn collect_token_usage<'a>(
        &'a self,
        handle: &'a RunHandle,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        Box::pin(async move { self.token_usage(handle) })
    }

    fn close<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Keep `slot` in `self.inner.sessions` (and `supervisor` / `pgid` intact) until
            // teardown completes so cancelling or timing out `close()` never detaches a live
            // process group from `AcpRunnerInner::drop` or a retry.
            let slot = match self.lookup_slot(&handle.native_id) {
                Some(slot) => Some(slot),
                None => self.recover_slot_from_db(handle).ok().flatten(),
            };
            let Some(slot) = slot else {
                if let Ok(Some(rec)) = self
                    .inner
                    .local_db
                    .get_local_run_by_session(&handle.native_id)
                    && rec.runner == self.kind()
                    && rec.pid.is_some()
                {
                    let guard_ctx = ProcessGuardContext {
                        home: &self.inner.home,
                        now: (self.inner.clock)(),
                        run_id: &rec.run_id,
                        action: "close",
                    };
                    let _ = terminate_detached_process_group(
                        rec.pid,
                        rec.process_identity.as_ref(),
                        self.inner.cancel_grace.min(CLOSE_TEARDOWN_GRACE),
                        &guard_ctx,
                    )
                    .await;
                }
                return;
            };
            let close_grace = self.inner.cancel_grace.min(CLOSE_TEARDOWN_GRACE);
            // Store `"closed"` even when no `watch::Receiver` is currently subscribed (unlike
            // `watch::Sender::send`, which is a no-op with zero receivers), while preserving any
            // prior cancel reason (e.g. from `cancel()` or a racing `stopReason="cancelled"`).
            slot.cancel_tx.send_if_modified(|current| {
                if current.is_none() {
                    *current = Some("closed".to_owned());
                    true
                } else {
                    false
                }
            });
            let mut control = slot.control.lock().await;
            control.cmd_tx = None;
            if let Some(task) = control.supervisor.as_mut() {
                let wait = close_grace.saturating_mul(2) + Duration::from_millis(800);
                if tokio::time::timeout(wait, task).await.is_ok() {
                    control.supervisor = None;
                } else if let Some(task) = control.supervisor.take() {
                    task.abort();
                    let _ = task.await;
                }
            }
            let (orphan_run_id, orphan_pgid, orphan_identity) = {
                let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    shared.run_id.clone(),
                    shared.pgid,
                    shared.process_identity.clone(),
                )
            };
            if orphan_pgid.is_some() {
                let guard_ctx = ProcessGuardContext {
                    home: &self.inner.home,
                    now: (self.inner.clock)(),
                    run_id: &orphan_run_id,
                    action: "close",
                };
                let _ = terminate_detached_process_group(
                    orphan_pgid,
                    orphan_identity.as_ref(),
                    close_grace,
                    &guard_ctx,
                )
                .await;
            }
            {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
            }
            drop(control);
            self.inner.transcripts.close(&orphan_run_id);
            let mut guard = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.remove(&handle.native_id);
            guard.retain(|_, v| !Arc::ptr_eq(v, &slot));
        })
    }
}

/// Cause of a watchdog timeout trip during an active ACP turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchdogTrip {
    /// No stdout JSON-RPC activity arrived for `idle_timeout`.
    IdleTimeout {
        idle_elapsed: Duration,
        idle_timeout: Duration,
    },
    /// Optional explicit wall-clock `turn_timeout` elapsed.
    TurnTimeout {
        elapsed: Duration,
        turn_timeout: Duration,
    },
}

/// Tracks per-turn stdout inactivity (`idle_timeout`) and optional hard wall-clock cap
/// (`turn_timeout`) against an injectable [`Timestamp`] clock.
#[derive(Debug, Clone)]
pub struct TurnWatchdog {
    idle_timeout: Duration,
    turn_timeout: Option<Duration>,
    turn_started_at: Option<Timestamp>,
    last_activity_at: Option<Timestamp>,
}

impl TurnWatchdog {
    /// Creates a watchdog with an inactivity timeout and an optional wall-clock cap.
    pub fn new(idle_timeout: Duration, turn_timeout: Option<Duration>) -> Self {
        Self {
            idle_timeout,
            turn_timeout,
            turn_started_at: None,
            last_activity_at: None,
        }
    }

    /// Arms the watchdog for a new turn starting at `now`.
    pub fn start_turn(&mut self, now: Timestamp) {
        self.turn_started_at = Some(now);
        self.last_activity_at = Some(now);
    }

    /// Resets the inactivity timer upon receiving stdout JSON-RPC activity at `now`.
    pub fn record_activity(&mut self, now: Timestamp) {
        if self.turn_started_at.is_some() {
            self.last_activity_at = Some(now);
        }
    }

    /// Disarms the watchdog when a turn completes.
    pub fn finish_turn(&mut self) {
        self.turn_started_at = None;
        self.last_activity_at = None;
    }

    /// Returns whether a turn is currently in flight.
    pub fn is_active(&self) -> bool {
        self.turn_started_at.is_some()
    }

    /// Returns elapsed inactivity duration since the last stdout JSON-RPC event (or turn start).
    pub fn idle_elapsed(&self, now: Timestamp) -> Option<Duration> {
        self.last_activity_at
            .map(|last| non_negative_elapsed(now, last))
    }

    /// Returns total wall-clock elapsed duration since turn start.
    pub fn turn_elapsed(&self, now: Timestamp) -> Option<Duration> {
        self.turn_started_at
            .map(|start| non_negative_elapsed(now, start))
    }

    /// Evaluates whether the watchdog has tripped at `now`.
    pub fn check(&self, now: Timestamp) -> Option<WatchdogTrip> {
        if let (Some(cap), Some(elapsed)) = (self.turn_timeout, self.turn_elapsed(now))
            && elapsed >= cap
        {
            return Some(WatchdogTrip::TurnTimeout {
                elapsed,
                turn_timeout: cap,
            });
        }
        if let Some(idle_elapsed) = self.idle_elapsed(now)
            && idle_elapsed >= self.idle_timeout
        {
            return Some(WatchdogTrip::IdleTimeout {
                idle_elapsed,
                idle_timeout: self.idle_timeout,
            });
        }
        None
    }
}

fn non_negative_elapsed(now: Timestamp, since: Timestamp) -> Duration {
    (now - since).to_std().unwrap_or(Duration::ZERO)
}

/// Details emitted when [`LoopGuard`] detects an unmistakable runaway failing tool loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoopGuardTrip {
    pub consecutive_failures: usize,
    pub threshold: usize,
    pub tool_name: String,
    pub signature_summary: String,
    pub signature_hash: String,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct PendingToolMeta {
    tool_name: Option<String>,
    tool_kind: Option<String>,
    title: Option<String>,
    input_canonical: Option<String>,
    input_display: Option<String>,
}

impl PendingToolMeta {
    fn merge(
        &mut self,
        name: Option<&str>,
        kind: Option<&str>,
        title: Option<&str>,
        input_canonical: Option<String>,
        input_display: Option<String>,
    ) {
        if let Some(n) = name {
            self.tool_name = Some(n.to_owned());
        }
        if let Some(k) = kind {
            self.tool_kind = Some(k.to_owned());
        }
        if let Some(t) = title {
            self.title = Some(t.to_owned());
        }
        if let Some(c) = input_canonical {
            self.input_canonical = Some(c);
        }
        if let Some(d) = input_display {
            self.input_display = Some(d);
        }
    }
}

/// Conservative runaway-loop guard over ACP `session/update` tool events.
///
/// Trips **only** after `threshold` (default [`DEFAULT_ACP_LOOP_GUARD_THRESHOLD`] = 12)
/// consecutive identical failing tool-call signatures with zero intervening successful tool
/// calls (such as file edits, writes, reads, or passing commands). Non-tool streaming updates
/// (`agent_thought_chunk`, `agent_message_chunk`, `usage_update`, `plan`) do not reset the
/// consecutive failure counter.
#[derive(Debug, Clone)]
pub struct LoopGuard {
    threshold: usize,
    pending: HashMap<String, PendingToolMeta>,
    pending_order: VecDeque<String>,
    finalized: HashSet<String>,
    finalized_order: VecDeque<String>,
    last_failure_hash: Option<String>,
    consecutive_failures: usize,
}

impl LoopGuard {
    /// Creates a new [`LoopGuard`] (`threshold == 0` disables the guard).
    pub fn new(threshold: usize) -> Self {
        Self {
            threshold,
            pending: HashMap::new(),
            pending_order: VecDeque::new(),
            finalized: HashSet::new(),
            finalized_order: VecDeque::new(),
            last_failure_hash: None,
            consecutive_failures: 0,
        }
    }

    /// Clears all state for a fresh turn.
    pub fn reset(&mut self) {
        self.pending.clear();
        self.pending_order.clear();
        self.finalized.clear();
        self.finalized_order.clear();
        self.last_failure_hash = None;
        self.consecutive_failures = 0;
    }

    /// Current consecutive identical failure count (for diagnostics/tests).
    pub fn consecutive_failures(&self) -> usize {
        self.consecutive_failures
    }

    /// Observes one ACP `session/update` params object and returns `Some(LoopGuardTrip)` only
    /// when consecutive identical failing tool calls reach `threshold`.
    pub fn observe_session_update(&mut self, params: &Value) -> Option<LoopGuardTrip> {
        if self.threshold == 0 {
            return None;
        }
        let update = params.get("update").unwrap_or(params);
        let update_type = update
            .get("sessionUpdate")
            .or_else(|| update.get("type"))
            .or_else(|| update.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !matches!(
            update_type,
            "tool_call" | "tool_call_update" | "tool_result"
        ) {
            return None;
        }

        let tool_call_id = first_non_empty_str(update, &["toolCallId", "tool_call_id"]);
        if let Some(id) = tool_call_id
            && self.finalized.contains(id)
        {
            return None;
        }

        let name = first_non_empty_str(update, &["name", "toolName", "tool_name"]);
        let kind = first_non_empty_str(update, &["kind"]);
        let title = first_non_empty_str(update, &["title"]);
        let args_val = update
            .get("args")
            .or_else(|| update.get("rawInput"))
            .filter(|v| !v.is_null());
        let input_canonical = args_val.map(canonical_tool_args);
        let input_display = args_val.and_then(display_tool_args);

        let status_raw = first_non_empty_str(update, &["status"]);
        let status_lower = status_raw.map(str::to_ascii_lowercase);
        let output_text = extract_tool_output_for_guard(update);
        let exit_code = update
            .get("exitCode")
            .or_else(|| update.get("exit_code"))
            .and_then(Value::as_i64)
            .or_else(|| {
                update
                    .get("rawOutput")
                    .and_then(|v| v.get("exitCode").or_else(|| v.get("exit_code")))
                    .and_then(Value::as_i64)
            })
            .or_else(|| {
                output_text
                    .as_deref()
                    .and_then(parse_guard_command_exit_code)
                    .map(i64::from)
            });

        let status_is_fail = matches!(status_lower.as_deref(), Some("failed" | "error" | "denied"));
        let status_is_success = matches!(
            status_lower.as_deref(),
            Some("completed" | "done" | "succeeded" | "success" | "ok")
        );
        let status_is_cancelled = matches!(status_lower.as_deref(), Some("cancelled" | "canceled"));
        let status_is_in_progress = matches!(
            status_lower.as_deref(),
            Some("in_progress" | "pending" | "running" | "started" | "queued")
        );

        let is_terminal = status_is_fail
            || status_is_success
            || status_is_cancelled
            || (update_type == "tool_result" && !status_is_in_progress)
            || (exit_code.is_some() && !status_is_in_progress);

        let meta = if let Some(id) = tool_call_id {
            if !is_terminal {
                if !self.pending.contains_key(id) {
                    while self.pending.len() >= MAX_TRACKED_TOOL_CALLS
                        && let Some(oldest) = self.pending_order.pop_front()
                    {
                        self.pending.remove(&oldest);
                    }
                    self.pending_order.push_back(id.to_owned());
                }
                let entry = self.pending.entry(id.to_owned()).or_default();
                entry.merge(name, kind, title, input_canonical, input_display);
                return None;
            }
            let mut removed = if let Some(existing) = self.pending.remove(id) {
                if let Some(pos) = self.pending_order.iter().rposition(|queued| queued == id) {
                    self.pending_order.remove(pos);
                }
                existing
            } else {
                PendingToolMeta::default()
            };
            removed.merge(name, kind, title, input_canonical, input_display);
            while self.finalized.len() >= MAX_TRACKED_TOOL_CALLS
                && let Some(oldest) = self.finalized_order.pop_front()
            {
                self.finalized.remove(&oldest);
            }
            if self.finalized.insert(id.to_owned()) {
                self.finalized_order.push_back(id.to_owned());
            }
            removed
        } else {
            if !is_terminal {
                return None;
            }
            PendingToolMeta {
                tool_name: name.map(str::to_owned),
                tool_kind: kind.map(str::to_owned),
                title: title.map(str::to_owned),
                input_canonical,
                input_display,
            }
        };

        let is_failure = status_is_fail || exit_code.is_some_and(|c| c != 0);
        if !is_failure {
            // Any successful (or non-failing) completed tool call represents progress (file
            // edits, writes, reads, passing commands) and resets the failure streak.
            if !status_is_cancelled {
                self.last_failure_hash = None;
                self.consecutive_failures = 0;
            }
            return None;
        }

        let tool_name = meta
            .tool_name
            .or_else(|| meta.tool_kind.clone())
            .or_else(|| meta.title.clone())
            .unwrap_or_else(|| "unknown_tool".to_owned());
        let tool_kind = meta.tool_kind.unwrap_or_default();
        let input_part = meta
            .input_canonical
            .or_else(|| meta.title.clone())
            .unwrap_or_default();
        let failure_marker = if let Some(code) = exit_code {
            format!("exit={code}")
        } else if let Some(st) = status_lower.as_deref() {
            format!("status={st}")
        } else {
            "failed".to_owned()
        };

        let mut hasher = Sha256::new();
        hasher.update(tool_name.as_bytes());
        hasher.update([0u8]);
        hasher.update(tool_kind.as_bytes());
        hasher.update([0u8]);
        hasher.update(input_part.as_bytes());
        hasher.update([0u8]);
        hasher.update(failure_marker.as_bytes());
        let sig_hash = crate::config::hex(&hasher.finalize());

        if self.last_failure_hash.as_deref() == Some(sig_hash.as_str()) {
            self.consecutive_failures += 1;
        } else {
            self.last_failure_hash = Some(sig_hash.clone());
            self.consecutive_failures = 1;
        }

        if self.consecutive_failures >= self.threshold {
            let display_input = meta
                .input_display
                .or(meta.title)
                .map(|s| clip_guard_str(&s, 140));
            let signature_summary = match display_input {
                Some(inp) if !inp.is_empty() => format!("{tool_name}({inp}) [{failure_marker}]"),
                _ => format!("{tool_name} [{failure_marker}]"),
            };
            let last_error = output_text
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(|s| clip_guard_str(&s, 240));
            return Some(LoopGuardTrip {
                consecutive_failures: self.consecutive_failures,
                threshold: self.threshold,
                tool_name,
                signature_summary,
                signature_hash: sig_hash[..16].to_owned(),
                last_error,
            });
        }
        None
    }
}

/// Canonicalizes tool arguments for loop-signature comparison, stripping UI-only fields like
/// `toolSummary` so cosmetic wording tweaks on identical retries do not evade detection.
fn canonical_tool_args(val: &Value) -> String {
    match val {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map
                .iter()
                .filter(|(k, _)| k.as_str() != "toolSummary")
                .collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut out = String::from("{");
            for (idx, (k, v)) in entries.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap_or_default());
                out.push(':');
                out.push_str(&canonical_json_value(v));
            }
            out.push('}');
            out
        }
        other => canonical_json_value(other),
    }
}

fn canonical_json_value(val: &Value) -> String {
    match val {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut out = String::from("{");
            for (idx, (k, v)) in entries.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap_or_default());
                out.push(':');
                out.push_str(&canonical_json_value(v));
            }
            out.push('}');
            out
        }
        Value::Array(arr) => {
            let mut out = String::from("[");
            for (idx, v) in arr.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&canonical_json_value(v));
            }
            out.push(']');
            out
        }
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn display_tool_args(val: &Value) -> Option<String> {
    if let Some(cmd) = val
        .get("CommandLine")
        .or_else(|| val.get("command"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(cmd.to_owned());
    }
    if let Some(path) = val
        .get("Path")
        .or_else(|| val.get("path"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(path.to_owned());
    }
    let canon = canonical_tool_args(val);
    (canon != "{}" && !canon.is_empty()).then_some(canon)
}

fn extract_tool_output_for_guard(update: &Value) -> Option<String> {
    if let Some(text) = extract_content_text(update)
        && !text.trim().is_empty()
    {
        return Some(text);
    }
    if let Some(text) = update.get("content").and_then(Value::as_str)
        && !text.trim().is_empty()
    {
        return Some(text.to_owned());
    }
    if let Some(raw_out) = update.get("rawOutput") {
        if let Some(s) = raw_out.as_str()
            && !s.trim().is_empty()
        {
            return Some(s.to_owned());
        }
        if !raw_out.is_null() {
            return Some(serde_json::to_string(raw_out).unwrap_or_default());
        }
    }
    update
        .get("error")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn parse_guard_command_exit_code(output: &str) -> Option<i32> {
    const PREFIX: &str = "Command exited with code ";
    for line in output.lines().take(5) {
        if let Some(rest) = line.trim().strip_prefix(PREFIX) {
            let digits: String = rest
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '-')
                .collect();
            if let Ok(code) = digits.parse::<i32>() {
                return Some(code);
            }
        }
    }
    None
}

fn clip_guard_str(s: &str, max_chars: usize) -> String {
    let single_line = s.replace(['\r', '\n'], " ");
    let trimmed = single_line.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else {
        let clipped: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{clipped}…")
    }
}

#[allow(clippy::too_many_arguments)]
async fn terminate_turn_on_guard(
    ctx: &SupervisorContext,
    slot: &SessionSlot,
    proc: &mut SpawnedProcess,
    run_id: &str,
    session_id: &str,
    handle: &RunHandle,
    pending_prompts: &mut VecDeque<SteerMessage>,
    now: Timestamp,
    outcome: &str,
    reason: &str,
    extra_transcript: Map<String, Value>,
    mut extra_meta: BTreeMap<String, String>,
) {
    // Trail Rule record BEFORE cancelling/killing on watchdog or loop guard trip.
    let _ = record_cancel_trail(&ctx.home, now, "acp", handle, reason, outcome, true);
    record_dropped_prompts(ctx, slot, run_id, session_id, outcome, pending_prompts);
    let cancel_notif = json!({
        "jsonrpc": "2.0",
        "method": "session/cancel",
        "params": {
            "sessionId": session_id,
        }
    });
    let _ = write_json_line(&mut proc.stdin, &cancel_notif).await;
    let _ = proc.stdin.shutdown().await;
    let teardown = proc.control.teardown(ctx.cancel_grace).await;
    let mut transcript_record = extra_transcript;
    transcript_record.insert("event".to_owned(), json!(outcome));
    transcript_record.insert("reason".to_owned(), json!(reason));
    transcript_record.insert("teardown".to_owned(), json!(teardown));
    let _ = ctx.transcripts.append(
        run_id,
        now,
        "runner",
        Some(session_id),
        Value::Object(transcript_record),
        true,
    );
    {
        let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
        extra_meta.insert("cause".to_owned(), outcome.to_owned());
        extra_meta.insert("teardown".to_owned(), teardown.to_owned());
        shared.push_event(now, RunEventKind::Error, reason, extra_meta);
        shared.state = RunnerState::Failed;
        shared.runnable = false;
        shared.busy = false;
        shared.reason = non_empty_reason(reason);
        shared.pid = None;
        shared.pgid = None;
        shared.process_identity = None;
        shared.detached_from_db = false;
    }
    let _ = ctx.local_db.update_local_run_runtime(
        run_id,
        LocalRunState::Failed,
        None,
        None,
        None,
        true,
        now,
    );
}

async fn run_supervisor(
    ctx: SupervisorContext,
    slot: Arc<SessionSlot>,
    mut proc: SpawnedProcess,
    initial_prompt_id: u64,
    mut next_rpc_id: u64,
    mut cmd_rx: mpsc::UnboundedReceiver<SupervisorCommand>,
) {
    let (run_id, session_id, handle) = {
        let shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (
            shared.run_id.clone(),
            shared.active_session_id.clone(),
            RunHandle::new("acp", &shared.handle_native_id).with_workdir(&shared.workdir),
        )
    };

    let mut in_flight_prompt_id: Option<u64> = Some(initial_prompt_id);
    let mut pending_prompts: VecDeque<SteerMessage> = VecDeque::new();
    let mut watchdog = TurnWatchdog::new(ctx.idle_timeout, ctx.turn_timeout);
    watchdog.start_turn((ctx.clock)());
    let mut loop_guard = LoopGuard::new(ctx.loop_guard_threshold);
    let mut idle_deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> =
        Some(Box::pin(tokio::time::sleep(ctx.idle_timeout)));
    let mut turn_deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = ctx
        .turn_timeout
        .map(|cap| Box::pin(tokio::time::sleep(cap)));
    let mut line_buf = String::new();
    let mut wait_for_exit = false;

    loop {
        tokio::select! {
            read_res = proc.stdout.read_line(&mut line_buf) => {
                match read_res {
                    Ok(0) => {
                        wait_for_exit = true;
                        break;
                    }
                    Ok(_) => {
                        let raw = line_buf.trim().to_owned();
                        line_buf.clear();
                        if raw.is_empty() {
                            continue;
                        }
                        let now = (ctx.clock)();
                        let parsed: Value = match serde_json::from_str(&raw) {
                            Ok(val) => val,
                            Err(_) => {
                                let _ = ctx.transcripts.append(
                                    &run_id,
                                    now,
                                    "stdout_raw",
                                    Some(&session_id),
                                    json!({ "line": raw }),
                                    false,
                                );
                                continue;
                            }
                        };
                        let _ = ctx.transcripts.append(
                            &run_id,
                            now,
                            "agent",
                            Some(&session_id),
                            parsed.clone(),
                            false,
                        );

                        // Reset the inactivity watchdog on every valid JSON-RPC object received
                        // from the ACP child so active long-running sessions never time out.
                        if in_flight_prompt_id.is_some() && parsed.is_object() {
                            watchdog.record_activity(now);
                            if let Some(sleep) = idle_deadline.as_mut() {
                                sleep
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + ctx.idle_timeout);
                            }
                        }

                        let method = parsed.get("method").and_then(Value::as_str);
                        let rpc_id = parsed.get("id").and_then(Value::as_u64);

                        if let Some(method) = method {
                            if let Some(req_id) = parsed.get("id") {
                                if method == "session/request_permission" {
                                    let ev = handle_permission_request(
                                        &mut proc.stdin,
                                        &ctx.transcripts,
                                        &run_id,
                                        Some(&session_id),
                                        req_id,
                                        parsed.get("params"),
                                        ctx.permission_policy,
                                        now,
                                    )
                                    .await;
                                    let mut shared =
                                        slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                    shared.push_event(ev.at, ev.kind, ev.summary, ev.metadata);
                                } else {
                                    // Agent-to-client JSON-RPC request: answer cleanly so the agent
                                    // never deadlocks waiting for an interactive UI prompt.
                                    let _ = decline_client_request(
                                        &mut proc.stdin,
                                        &ctx.transcripts,
                                        &run_id,
                                        Some(&session_id),
                                        req_id,
                                        method,
                                        now,
                                    )
                                    .await;
                                    let mut shared =
                                        slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                    let mut meta = BTreeMap::new();
                                    meta.insert("client_method".to_owned(), method.to_owned());
                                    shared.push_event(
                                        now,
                                        RunEventKind::Note,
                                        format!(
                                            "declined unsupported agent client request `{method}`"
                                        ),
                                        meta,
                                    );
                                }
                            } else if method == "session/update"
                                && let Some(params) = parsed.get("params")
                            {
                                let (kind, summary, meta) = normalize_session_update(params);
                                {
                                    let mut shared =
                                        slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                    shared.record_update_usage(params);
                                    shared.push_event(now, kind, summary, meta);
                                }
                                if in_flight_prompt_id.is_some()
                                    && let Some(trip) = loop_guard.observe_session_update(params)
                                {
                                    let reason = format!(
                                        "ACP loop guard tripped after {}/{} identical consecutive failing tool calls: {}",
                                        trip.consecutive_failures,
                                        trip.threshold,
                                        trip.signature_summary
                                    );
                                    let mut extra = Map::new();
                                    extra.insert(
                                        "consecutive_failures".to_owned(),
                                        json!(trip.consecutive_failures),
                                    );
                                    extra.insert("threshold".to_owned(), json!(trip.threshold));
                                    extra.insert("tool_name".to_owned(), json!(trip.tool_name));
                                    extra.insert(
                                        "signature".to_owned(),
                                        json!(trip.signature_summary),
                                    );
                                    extra.insert(
                                        "signature_hash".to_owned(),
                                        json!(trip.signature_hash),
                                    );
                                    if let Some(ref err_text) = trip.last_error {
                                        extra.insert("last_error".to_owned(), json!(err_text));
                                    }
                                    let mut ev_meta = BTreeMap::new();
                                    ev_meta.insert(
                                        "consecutive_failures".to_owned(),
                                        trip.consecutive_failures.to_string(),
                                    );
                                    ev_meta.insert(
                                        "threshold".to_owned(),
                                        trip.threshold.to_string(),
                                    );
                                    ev_meta.insert(
                                        "signature_hash".to_owned(),
                                        trip.signature_hash,
                                    );
                                    terminate_turn_on_guard(
                                        &ctx,
                                        &slot,
                                        &mut proc,
                                        &run_id,
                                        &session_id,
                                        &handle,
                                        &mut pending_prompts,
                                        now,
                                        "loop_guard",
                                        &reason,
                                        extra,
                                        ev_meta,
                                    )
                                    .await;
                                    break;
                                }
                            }
                        } else if let Some(resp_id) = rpc_id
                            && in_flight_prompt_id == Some(resp_id)
                        {
                            in_flight_prompt_id = None;
                            idle_deadline = None;
                            turn_deadline = None;
                            watchdog.finish_turn();
                            loop_guard.reset();
                            if let Some(err_obj) = parsed.get("error") {
                                let code =
                                    err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
                                let msg = err_obj
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("ACP session/prompt error");
                                let reason = format!("ACP prompt error ({code}): {msg}");
                                {
                                    let mut shared =
                                        slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                    let mut meta = BTreeMap::new();
                                    meta.insert("rpc_error_code".to_owned(), code.to_string());
                                    shared.push_event(
                                        now,
                                        RunEventKind::Error,
                                        &reason,
                                        meta,
                                    );
                                    shared.state = RunnerState::Failed;
                                    shared.runnable = false;
                                    shared.busy = false;
                                    shared.reason = Some(reason);
                                    shared.pid = None;
                                    shared.pgid = None;
                                }
                                record_dropped_prompts(
                                    &ctx,
                                    &slot,
                                    &run_id,
                                    &session_id,
                                    "rpc_error",
                                    &mut pending_prompts,
                                );
                                let _ = proc.stdin.shutdown().await;
                                let _ = proc
                                    .control
                                    .teardown(ctx.cancel_grace.min(Duration::from_secs(2)))
                                    .await;
                                let _ = ctx.local_db.update_local_run_runtime(
                                    &run_id,
                                    LocalRunState::Failed,
                                    None,
                                    None,
                                    None,
                                    true,
                                    now,
                                );
                                break;
                            }

                            let stop_reason = parsed
                                .get("result")
                                .and_then(|r| {
                                    r.get("stopReason").or_else(|| r.get("stop_reason"))
                                })
                                .and_then(Value::as_str)
                                .unwrap_or("end_turn");
                            let prompt_usage = parsed
                                .get("result")
                                .and_then(|r| r.get("usage"))
                                .and_then(extract_acp_usage);

                            if stop_reason == "cancelled" {
                                let cancel_signal_reason = slot
                                    .cancel_tx
                                    .borrow()
                                    .as_deref()
                                    .and_then(non_empty_reason);
                                let reason = {
                                    let mut shared = slot
                                        .shared
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner);
                                    if let Some(usage) = prompt_usage {
                                        shared.prompt_usage.add(usage);
                                    }
                                    shared
                                        .reason
                                        .as_deref()
                                        .and_then(non_empty_reason)
                                        .or_else(|| cancel_signal_reason.clone())
                                        .unwrap_or_else(|| {
                                            "ACP turn cancelled (stopReason=cancelled)".to_owned()
                                        })
                                };
                                // Trail Rule: record cancellation and any dropped queued prompts
                                // before tearing down the process group or closing the session.
                                if cancel_signal_reason.is_none() {
                                    let _ = record_cancel_trail(
                                        &ctx.home,
                                        now,
                                        "acp",
                                        &handle,
                                        &reason,
                                        "stop_reason_cancelled",
                                        true,
                                    );
                                }
                                record_dropped_prompts(
                                    &ctx,
                                    &slot,
                                    &run_id,
                                    &session_id,
                                    "stop_reason_cancelled",
                                    &mut pending_prompts,
                                );
                                let _ = proc.stdin.shutdown().await;
                                let outcome = proc
                                    .control
                                    .teardown(ctx.cancel_grace.min(Duration::from_secs(2)))
                                    .await;
                                let done_at = (ctx.clock)();
                                let _ = ctx.transcripts.append(
                                    &run_id,
                                    done_at,
                                    "runner",
                                    Some(&session_id),
                                    json!({
                                        "event": "cancelled",
                                        "stop_reason": "cancelled",
                                        "reason": reason,
                                        "teardown": outcome,
                                    }),
                                    true,
                                );
                                let _ = ctx.local_db.update_local_run_runtime(
                                    &run_id,
                                    LocalRunState::Cancelled,
                                    None,
                                    None,
                                    None,
                                    true,
                                    done_at,
                                );
                                {
                                    let mut shared = slot
                                        .shared
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner);
                                    let mut meta = BTreeMap::new();
                                    meta.insert("stop_reason".to_owned(), "cancelled".to_owned());
                                    meta.insert("reason".to_owned(), reason.clone());
                                    meta.insert("teardown".to_owned(), outcome.to_owned());
                                    shared.push_event(
                                        done_at,
                                        RunEventKind::Cancelled,
                                        &reason,
                                        meta,
                                    );
                                    shared.state = RunnerState::Cancelled;
                                    shared.runnable = false;
                                    shared.busy = false;
                                    shared.reason = Some(reason);
                                    shared.pid = None;
                                    shared.pgid = None;
                                    shared.process_identity = None;
                                    shared.detached_from_db = false;
                                }
                                break;
                            }

                            {
                                let mut shared =
                                    slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                if let Some(usage) = prompt_usage {
                                    shared.prompt_usage.add(usage);
                                }
                                let mut meta = BTreeMap::new();
                                meta.insert("stop_reason".to_owned(), stop_reason.to_owned());
                                shared.push_event(
                                    now,
                                    RunEventKind::Done,
                                    format!("turn completed ({stop_reason})"),
                                    meta,
                                );
                            }

                            if let Some(next_msg) = pending_prompts.pop_front() {
                                let id = next_rpc_id;
                                next_rpc_id += 1;
                                if send_session_prompt(
                                    &mut proc.stdin,
                                    &ctx.transcripts,
                                    &run_id,
                                    &session_id,
                                    id,
                                    &next_msg.text,
                                    &ctx.clock,
                                )
                                .await
                                .is_ok()
                                {
                                    ctx.transcripts.flush(&run_id);
                                    let sent_at = (ctx.clock)();
                                    in_flight_prompt_id = Some(id);
                                    watchdog.start_turn(sent_at);
                                    loop_guard.reset();
                                    idle_deadline =
                                        Some(Box::pin(tokio::time::sleep(ctx.idle_timeout)));
                                    turn_deadline = ctx
                                        .turn_timeout
                                        .map(|cap| Box::pin(tokio::time::sleep(cap)));
                                    let mut shared = slot
                                        .shared
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner);
                                    shared.state = RunnerState::Running;
                                    shared.runnable = true;
                                    shared.busy = true;
                                    shared.runs += 1;
                                    shared.reason = None;
                                    shared.push_user_message(sent_at, &next_msg);
                                } else {
                                    // Write failed (e.g., process exited right after turn 1):
                                    // record Trail Rule drops for this and any remaining prompts.
                                    pending_prompts.push_front(next_msg);
                                    record_dropped_prompts(
                                        &ctx,
                                        &slot,
                                        &run_id,
                                        &session_id,
                                        "stdin_closed_before_queued_prompt",
                                        &mut pending_prompts,
                                    );
                                    let mut shared = slot
                                        .shared
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner);
                                    shared.state = RunnerState::Idle;
                                    shared.busy = false;
                                }
                            } else {
                                ctx.transcripts.flush(&run_id);
                                let mut shared =
                                    slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                                shared.state = RunnerState::Idle;
                                shared.runnable = true;
                                shared.busy = false;
                            }
                        }
                    }
                    Err(err) => {
                        let now = (ctx.clock)();
                        let reason = format!("reading ACP stdout failed: {err}");
                        {
                            let mut shared =
                                slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                            shared.push_event(
                                now,
                                RunEventKind::Error,
                                &reason,
                                BTreeMap::new(),
                            );
                            shared.state = RunnerState::Failed;
                            shared.runnable = false;
                            shared.busy = false;
                            shared.reason = Some(reason);
                            shared.pid = None;
                            shared.pgid = None;
                            shared.process_identity = None;
                            shared.detached_from_db = false;
                        }
                        record_dropped_prompts(
                            &ctx,
                            &slot,
                            &run_id,
                            &session_id,
                            "stdout_read_error",
                            &mut pending_prompts,
                        );
                        let _ = proc
                            .control
                            .teardown(ctx.cancel_grace.min(Duration::from_secs(2)))
                            .await;
                        let _ = ctx.local_db.update_local_run_runtime(
                            &run_id,
                            LocalRunState::Failed,
                            None,
                            None,
                            None,
                            true,
                            now,
                        );
                        break;
                    }
                }
            }

            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(SupervisorCommand::SendPrompt { msg, ack }) => {
                        let not_runnable = {
                            let shared =
                                slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                            matches!(shared.state, RunnerState::Cancelled | RunnerState::Failed)
                                || !shared.runnable
                        };
                        if not_runnable {
                            let _ = ack.send(SendAttempt::Rejected(format!(
                                "ACP session {session_id} is not runnable"
                            )));
                            continue;
                        }
                        if in_flight_prompt_id.is_some() {
                            pending_prompts.push_back(msg);
                            let _ = ack.send(SendAttempt::Delivered);
                            continue;
                        }
                        let id = next_rpc_id;
                        next_rpc_id += 1;
                        match send_session_prompt(
                            &mut proc.stdin,
                            &ctx.transcripts,
                            &run_id,
                            &session_id,
                            id,
                            &msg.text,
                            &ctx.clock,
                        )
                        .await
                        {
                            Ok(()) => {
                                ctx.transcripts.flush(&run_id);
                                let now = (ctx.clock)();
                                in_flight_prompt_id = Some(id);
                                watchdog.start_turn(now);
                                loop_guard.reset();
                                idle_deadline =
                                    Some(Box::pin(tokio::time::sleep(ctx.idle_timeout)));
                                turn_deadline = ctx
                                    .turn_timeout
                                    .map(|cap| Box::pin(tokio::time::sleep(cap)));
                                {
                                    let mut shared = slot
                                        .shared
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner);
                                    shared.state = RunnerState::Running;
                                    shared.runnable = true;
                                    shared.busy = true;
                                    shared.runs += 1;
                                    shared.reason = None;
                                    shared.push_user_message(now, &msg);
                                }
                                let _ = ctx.local_db.update_local_run_runtime(
                                    &run_id,
                                    LocalRunState::Running,
                                    None,
                                    proc.pid,
                                    proc.process_identity.as_ref(),
                                    false,
                                    now,
                                );
                                let _ = ack.send(SendAttempt::Delivered);
                            }
                            Err(_) => {
                                let _ = ack.send(SendAttempt::ProcessGone);
                                wait_for_exit = true;
                                break;
                            }
                        }
                    }
                    Some(SupervisorCommand::Cancel { reason, done }) => {
                        record_dropped_prompts(
                            &ctx,
                            &slot,
                            &run_id,
                            &session_id,
                            "cancelled",
                            &mut pending_prompts,
                        );

                        let cancel_notif = json!({
                            "jsonrpc": "2.0",
                            "method": "session/cancel",
                            "params": {
                                "sessionId": session_id,
                            }
                        });
                        let _ = write_json_line(&mut proc.stdin, &cancel_notif).await;
                        let _ = ctx.transcripts.append(
                            &run_id,
                            (ctx.clock)(),
                            "client",
                            Some(&session_id),
                            cancel_notif,
                            true,
                        );
                        let _ = proc.stdin.shutdown().await;

                        let outcome = proc.control.teardown(ctx.cancel_grace).await;
                        let now = (ctx.clock)();
                        let _ = ctx.transcripts.append(
                            &run_id,
                            now,
                            "runner",
                            Some(&session_id),
                            json!({
                                "event": "cancelled",
                                "reason": reason,
                                "teardown": outcome,
                            }),
                            true,
                        );
                        {
                            let mut shared =
                                slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                            shared.state = RunnerState::Cancelled;
                            shared.runnable = false;
                            shared.busy = false;
                            shared.reason = non_empty_reason(&reason);
                            shared.pid = None;
                            shared.pgid = None;
                            shared.process_identity = None;
                            shared.detached_from_db = false;
                            let mut meta = BTreeMap::new();
                            meta.insert("reason".to_owned(), reason.clone());
                            meta.insert("teardown".to_owned(), outcome.to_owned());
                            shared.push_event(now, RunEventKind::Cancelled, &reason, meta);
                        }
                        let _ = ctx.local_db.update_local_run_runtime(
                            &run_id,
                            LocalRunState::Cancelled,
                            None,
                            None,
                            None,
                            true,
                            now,
                        );
                        let _ = done.send(());
                        break;
                    }
                    None => {
                        // Control channel closed (runner dropped or run closed); clean up process group.
                        record_dropped_prompts(
                            &ctx,
                            &slot,
                            &run_id,
                            &session_id,
                            "runner_dropped",
                            &mut pending_prompts,
                        );
                        let _ = proc.stdin.shutdown().await;
                        let _ = proc
                            .control
                            .teardown(ctx.cancel_grace.min(CLOSE_TEARDOWN_GRACE))
                            .await;
                        {
                            let mut shared =
                                slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                            shared.pid = None;
                            shared.pgid = None;
                            shared.process_identity = None;
                            shared.detached_from_db = false;
                        }
                        break;
                    }
                }
            }

            () = async {
                if let Some(sleep) = idle_deadline.as_mut() {
                    sleep.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let now = (ctx.clock)();
                let timeout_ms = ctx.idle_timeout.as_millis();
                let idle_elapsed_ms = watchdog
                    .idle_elapsed(now)
                    .map(|d| d.as_millis())
                    .unwrap_or(timeout_ms)
                    .max(timeout_ms);
                let reason = format!(
                    "ACP stream idle for {idle_elapsed_ms}ms (exceeded {timeout_ms}ms idle timeout)"
                );
                let mut extra = Map::new();
                extra.insert("idle_timeout_ms".to_owned(), json!(timeout_ms));
                extra.insert("idle_elapsed_ms".to_owned(), json!(idle_elapsed_ms));
                let mut ev_meta = BTreeMap::new();
                ev_meta.insert("idle_timeout_ms".to_owned(), timeout_ms.to_string());
                terminate_turn_on_guard(
                    &ctx,
                    &slot,
                    &mut proc,
                    &run_id,
                    &session_id,
                    &handle,
                    &mut pending_prompts,
                    now,
                    "idle_timeout",
                    &reason,
                    extra,
                    ev_meta,
                )
                .await;
                break;
            }

            () = async {
                if let Some(sleep) = turn_deadline.as_mut() {
                    sleep.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let now = (ctx.clock)();
                let timeout_ms = ctx
                    .turn_timeout
                    .map(|d| d.as_millis())
                    .unwrap_or(0);
                let reason = format!("ACP turn exceeded {timeout_ms}ms timeout");
                let mut extra = Map::new();
                extra.insert("turn_timeout_ms".to_owned(), json!(timeout_ms));
                let mut ev_meta = BTreeMap::new();
                ev_meta.insert("turn_timeout_ms".to_owned(), timeout_ms.to_string());
                terminate_turn_on_guard(
                    &ctx,
                    &slot,
                    &mut proc,
                    &run_id,
                    &session_id,
                    &handle,
                    &mut pending_prompts,
                    now,
                    "turn_timeout",
                    &reason,
                    extra,
                    ev_meta,
                )
                .await;
                break;
            }
        }
    }

    if wait_for_exit {
        // Stdout hit EOF (or stdin broke while idle): wait boundedly for the child to exit,
        // replying `ProcessGone` and continuing to await exit if follow-up `SendPrompt`
        // commands arrive, while still breaking early on `Cancel` or channel close, and
        // ensuring any surviving grandchildren in `proc.pgid` are torn down so nothing leaks.
        let wait_limit = ctx
            .cancel_grace
            .clamp(Duration::from_millis(200), Duration::from_secs(2));
        let wait_deadline = tokio::time::Instant::now() + wait_limit;
        let mut cancel_req: Option<(String, oneshot::Sender<()>)> = None;
        let mut channel_closed = false;
        let exit_status = {
            let wait_fut = proc.control.wait();
            tokio::pin!(wait_fut);
            let wait_timeout = tokio::time::sleep_until(wait_deadline);
            tokio::pin!(wait_timeout);
            loop {
                tokio::select! {
                    res = &mut wait_fut => break res.ok(),
                    () = &mut wait_timeout => break None,
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(SupervisorCommand::Cancel { reason, done }) => {
                                cancel_req = Some((reason, done));
                                break None;
                            }
                            Some(SupervisorCommand::SendPrompt { ack, .. }) => {
                                let _ = ack.send(SendAttempt::ProcessGone);
                            }
                            None => {
                                channel_closed = true;
                                break None;
                            }
                        }
                    }
                }
            }
        };

        if channel_closed {
            record_dropped_prompts(
                &ctx,
                &slot,
                &run_id,
                &session_id,
                "runner_dropped",
                &mut pending_prompts,
            );
            let _ = proc.stdin.shutdown().await;
            let _ = proc
                .control
                .teardown(ctx.cancel_grace.min(CLOSE_TEARDOWN_GRACE))
                .await;
            {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
            }
        } else if let Some((reason, done)) = cancel_req {
            record_dropped_prompts(
                &ctx,
                &slot,
                &run_id,
                &session_id,
                "cancelled",
                &mut pending_prompts,
            );
            let outcome = proc.control.teardown(ctx.cancel_grace).await;
            let now = (ctx.clock)();
            {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.state = RunnerState::Cancelled;
                shared.runnable = false;
                shared.busy = false;
                shared.reason = non_empty_reason(&reason);
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
                let mut meta = BTreeMap::new();
                meta.insert("reason".to_owned(), reason.clone());
                meta.insert("teardown".to_owned(), outcome.to_owned());
                shared.push_event(now, RunEventKind::Cancelled, &reason, meta);
            }
            let _ = ctx.local_db.update_local_run_runtime(
                &run_id,
                LocalRunState::Cancelled,
                None,
                None,
                None,
                true,
                now,
            );
            let _ = done.send(());
        } else {
            // Tear down any lingering child or surviving grandchildren in the group.
            let had_lingering = exit_status.is_none() || raw_process_group_alive(proc.pgid);
            if had_lingering {
                let _ = proc
                    .control
                    .teardown(ctx.cancel_grace.min(Duration::from_secs(2)))
                    .await;
            }

            if !pending_prompts.is_empty() {
                record_dropped_prompts(
                    &ctx,
                    &slot,
                    &run_id,
                    &session_id,
                    "process_exited_with_queued_prompts",
                    &mut pending_prompts,
                );
            }

            let now = (ctx.clock)();
            let final_db_state = {
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.pid = None;
                shared.pgid = None;
                shared.process_identity = None;
                shared.detached_from_db = false;
                if in_flight_prompt_id.is_some() {
                    let detail = format_exit_detail(exit_status, &proc.stderr_tail);
                    let reason = format!("ACP process exited mid-turn ({detail})");
                    shared.push_event(now, RunEventKind::Error, &reason, BTreeMap::new());
                    shared.state = RunnerState::Failed;
                    shared.runnable = false;
                    shared.busy = false;
                    shared.reason = Some(reason);
                    LocalRunState::Failed
                } else if exit_status.as_ref().is_some_and(AcpExitStatus::success) {
                    // Clean idle exit: session remains resumable via session/load.
                    shared.state = RunnerState::Idle;
                    shared.runnable = true;
                    shared.busy = false;
                    LocalRunState::Finished
                } else {
                    let detail = format_exit_detail(exit_status, &proc.stderr_tail);
                    let reason = format!("ACP process exited unexpectedly ({detail})");
                    shared.push_event(now, RunEventKind::Error, &reason, BTreeMap::new());
                    shared.state = RunnerState::Failed;
                    shared.runnable = false;
                    shared.busy = false;
                    shared.reason = Some(reason);
                    LocalRunState::Failed
                }
            };
            let _ = ctx.local_db.update_local_run_runtime(
                &run_id,
                final_db_state,
                None,
                None,
                None,
                true,
                now,
            );
        }
    }

    finish_stderr_task(&mut proc.stderr_task, Duration::from_millis(500)).await;
    drop(proc);
    ctx.transcripts.close(&run_id);
}

fn record_dropped_prompts(
    ctx: &SupervisorContext,
    slot: &SessionSlot,
    run_id: &str,
    session_id: &str,
    reason: &str,
    pending_prompts: &mut VecDeque<SteerMessage>,
) {
    while let Some(dropped) = pending_prompts.pop_front() {
        let now = (ctx.clock)();
        let record = json!({
            "at": now,
            "runner": "acp",
            "run_id": run_id,
            "session_id": session_id,
            "reason": reason,
            "digest": dropped.digest,
            "prompt": dropped.text,
        });
        let trail_path = state::append_acp_drop(&ctx.home, &record).ok();
        let _ = ctx
            .transcripts
            .append(run_id, now, "runner", Some(session_id), record, true);
        let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
        let mut meta = BTreeMap::new();
        meta.insert("dropped_reason".to_owned(), reason.to_owned());
        if let Some(digest) = dropped.digest {
            meta.insert("wake_digest".to_owned(), digest);
        }
        if let Some(path) = trail_path {
            meta.insert("trail_path".to_owned(), path.display().to_string());
        }
        shared.push_event(
            now,
            RunEventKind::Error,
            format!("dropped queued ACP prompt ({reason})"),
            meta,
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SessionConfigCall {
    SetConfigOption { config_id: String, value: String },
    SetModel { model_id: String },
}

fn select_option_supports_value(opt: &Value, target: &str) -> bool {
    let Some(options) = opt.get("options").and_then(Value::as_array) else {
        return true;
    };
    if options.is_empty() {
        return true;
    }
    options.iter().any(|item| {
        if item.get("value").and_then(Value::as_str) == Some(target) {
            return true;
        }
        item.get("options")
            .and_then(Value::as_array)
            .is_some_and(|group| {
                group
                    .iter()
                    .any(|choice| choice.get("value").and_then(Value::as_str) == Some(target))
            })
    })
}

fn find_matching_config_option<'a>(config_options: &'a [Value], key: &str) -> Option<&'a Value> {
    let is_select = |opt: &Value| {
        opt.get("type")
            .and_then(Value::as_str)
            .is_none_or(|t| t == "select")
    };
    let find_by_id = |needle: &str| {
        config_options
            .iter()
            .find(|opt| is_select(opt) && opt.get("id").and_then(Value::as_str) == Some(needle))
    };
    let find_by_category = |needle: &str| {
        config_options.iter().find(|opt| {
            is_select(opt) && opt.get("category").and_then(Value::as_str) == Some(needle)
        })
    };
    find_by_id(key)
        .or_else(|| find_by_category(key))
        .or_else(|| match key {
            "effort" => find_by_category("thought_level").or_else(|| find_by_id("thought_level")),
            "thought_level" => find_by_category("effort").or_else(|| find_by_id("effort")),
            _ => None,
        })
}

fn models_contains(models: Option<&Value>, model_id: &str) -> bool {
    models
        .and_then(|m| m.get("availableModels"))
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|entry| entry.get("modelId").and_then(Value::as_str) == Some(model_id))
        })
}

/// Merges `[acp_runner].options` with per-run `spec_model.options`, dropping an inherited
/// runner-default reasoning alias (`thought_level` vs `effort`) when `spec_model` overrides
/// the other alias so alphabetical iteration cannot overwrite the per-run override.
fn merge_acp_options(
    runner_defaults: &BTreeMap<String, String>,
    spec_model: Option<&ThreadModel>,
) -> BTreeMap<String, String> {
    let mut options = runner_defaults.clone();
    if let Some(tm) = spec_model {
        let spec_sets_effort = tm.options.contains_key("effort");
        let spec_sets_thought = tm.options.contains_key("thought_level");
        if spec_sets_effort && !spec_sets_thought {
            options.remove("thought_level");
        } else if spec_sets_thought && !spec_sets_effort {
            options.remove("effort");
        }
        for (k, v) in &tm.options {
            options.insert(k.clone(), v.clone());
        }
    }
    options
}

fn resolve_model_call(
    config_options: &[Value],
    models: Option<&Value>,
    current_model_id: Option<&str>,
    requested_model: &str,
) -> Option<SessionConfigCall> {
    if let Some(opt) = find_matching_config_option(config_options, "model")
        && let Some(opt_id) = opt.get("id").and_then(Value::as_str)
        && select_option_supports_value(opt, requested_model)
    {
        if opt.get("currentValue").and_then(Value::as_str) == Some(requested_model) {
            return None;
        }
        return Some(SessionConfigCall::SetConfigOption {
            config_id: opt_id.to_owned(),
            value: requested_model.to_owned(),
        });
    }
    if models_contains(models, requested_model) && current_model_id != Some(requested_model) {
        return Some(SessionConfigCall::SetModel {
            model_id: requested_model.to_owned(),
        });
    }
    None
}

fn resolve_option_call(
    config_options: &[Value],
    models: Option<&Value>,
    current_model_id: Option<&str>,
    requested_model: Option<&str>,
    key: &str,
    value: &str,
) -> Option<SessionConfigCall> {
    if let Some(opt) = find_matching_config_option(config_options, key)
        && let Some(opt_id) = opt.get("id").and_then(Value::as_str)
        && select_option_supports_value(opt, value)
    {
        if opt.get("currentValue").and_then(Value::as_str) == Some(value) {
            return None;
        }
        return Some(SessionConfigCall::SetConfigOption {
            config_id: opt_id.to_owned(),
            value: value.to_owned(),
        });
    }
    if matches!(key, "thought_level" | "effort")
        && let Some(base_model) = requested_model
    {
        let combined = format!("{base_model}-{value}");
        if models_contains(models, &combined) && current_model_id != Some(combined.as_str()) {
            return Some(SessionConfigCall::SetModel { model_id: combined });
        }
    }
    None
}

async fn send_session_prompt(
    stdin: &mut AcpStdin,
    transcripts: &TranscriptWriter,
    run_id: &str,
    session_id: &str,
    rpc_id: u64,
    prompt_text: &str,
    clock: &Clock,
) -> Result<()> {
    let req = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id,
            "prompt": [
                {
                    "type": "text",
                    "text": prompt_text,
                }
            ]
        }
    });
    write_json_line(stdin, &req).await?;
    let _ = transcripts.append(run_id, (clock)(), "client", Some(session_id), req, false);
    Ok(())
}

struct PendingRunEvent {
    at: Timestamp,
    kind: RunEventKind,
    summary: String,
    metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PermissionOutcome {
    Selected {
        option_id: String,
        option_kind: &'static str,
    },
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PermissionDecision {
    tool: String,
    tool_call_id: Option<String>,
    tool_kind: Option<String>,
    options_count: usize,
    outcome: PermissionOutcome,
}

fn first_non_empty_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| {
        val.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    })
}

fn decide_permission(policy: AcpPermissionPolicy, params: Option<&Value>) -> PermissionDecision {
    let tool_call = params.and_then(|p| {
        p.get("toolCall")
            .filter(|v| v.is_object())
            .or_else(|| p.get("tool_call").filter(|v| v.is_object()))
    });
    let tool_keys = ["title", "toolName", "tool_name", "name"];
    let tool = tool_call
        .and_then(|tc| first_non_empty_str(tc, &tool_keys))
        .or_else(|| params.and_then(|p| first_non_empty_str(p, &tool_keys)))
        .unwrap_or("unknown tool")
        .to_owned();

    let id_keys = ["toolCallId", "tool_call_id"];
    let tool_call_id = tool_call
        .and_then(|tc| first_non_empty_str(tc, &id_keys))
        .or_else(|| params.and_then(|p| first_non_empty_str(p, &id_keys)))
        .map(str::to_owned);

    let tool_kind = tool_call
        .and_then(|tc| first_non_empty_str(tc, &["kind"]))
        .map(str::to_owned);

    let raw_options = params
        .and_then(|p| p.get("options"))
        .and_then(Value::as_array);
    let options_count = raw_options.map_or(0, Vec::len);

    let parsed_options: Vec<(&str, &str)> = raw_options
        .into_iter()
        .flatten()
        .filter_map(|opt| {
            let option_id = first_non_empty_str(opt, &["optionId", "option_id"])?;
            let kind = first_non_empty_str(opt, &["kind"])?;
            Some((option_id, kind))
        })
        .collect();

    let preferred_kinds: &[&str] = match policy {
        AcpPermissionPolicy::Allow => &["allow_always", "allow_once"],
        AcpPermissionPolicy::Deny => &["reject_once", "reject_always"],
    };

    let outcome = preferred_kinds
        .iter()
        .find_map(|&want| {
            parsed_options
                .iter()
                .find(|(_, kind)| *kind == want)
                .map(|(option_id, _)| PermissionOutcome::Selected {
                    option_id: (*option_id).to_owned(),
                    option_kind: want,
                })
        })
        .unwrap_or(PermissionOutcome::Cancelled);

    PermissionDecision {
        tool,
        tool_call_id,
        tool_kind,
        options_count,
        outcome,
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_permission_request(
    stdin: &mut AcpStdin,
    transcripts: &TranscriptWriter,
    run_id: &str,
    session_id: Option<&str>,
    req_id: &Value,
    params: Option<&Value>,
    policy: AcpPermissionPolicy,
    at: Timestamp,
) -> PendingRunEvent {
    let decision = decide_permission(policy, params);
    let (outcome_label, option_id, option_kind, rpc_outcome) = match &decision.outcome {
        PermissionOutcome::Selected {
            option_id,
            option_kind,
        } => (
            "selected",
            Some(option_id.as_str()),
            Some(*option_kind),
            json!({
                "outcome": "selected",
                "optionId": option_id,
            }),
        ),
        PermissionOutcome::Cancelled => (
            "cancelled",
            None,
            None,
            json!({
                "outcome": "cancelled",
            }),
        ),
    };

    // Trail Rule: record every permission decision in the raw JSONL transcript BEFORE acting.
    let trail_record = json!({
        "event": "permission_decision",
        "method": "session/request_permission",
        "request_id": req_id,
        "policy": policy.as_str(),
        "tool": decision.tool,
        "tool_call_id": decision.tool_call_id,
        "tool_kind": decision.tool_kind,
        "outcome": outcome_label,
        "option_id": option_id,
        "option_kind": option_kind,
        "options_count": decision.options_count,
    });
    let _ = transcripts.append(run_id, at, "runner", session_id, trail_record, true);

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "outcome": rpc_outcome,
        },
    });
    let write_err = match write_json_line(stdin, &resp).await {
        Ok(()) => {
            let _ = transcripts.append(run_id, at, "client", session_id, resp, true);
            None
        }
        Err(err) => {
            tracing::warn!("writing ACP session/request_permission response for {run_id}: {err:#}");
            Some(format!("{err:#}"))
        }
    };

    let mut meta = BTreeMap::new();
    meta.insert(
        "client_method".to_owned(),
        "session/request_permission".to_owned(),
    );
    meta.insert("policy".to_owned(), policy.as_str().to_owned());
    meta.insert("tool".to_owned(), decision.tool.clone());
    meta.insert("outcome".to_owned(), outcome_label.to_owned());
    if let Some(id) = option_id {
        meta.insert("option_id".to_owned(), id.to_owned());
    }
    if let Some(kind) = option_kind {
        meta.insert("option_kind".to_owned(), kind.to_owned());
    }
    if let Some(tc_id) = &decision.tool_call_id {
        meta.insert("tool_call_id".to_owned(), tc_id.clone());
    }
    if let Some(tc_kind) = &decision.tool_kind {
        meta.insert("tool_kind".to_owned(), tc_kind.clone());
    }
    if let Some(err) = write_err {
        meta.insert("write_error".to_owned(), err);
    }

    let summary = match (option_id, option_kind) {
        (Some(id), Some(kind)) => format!(
            "permission {} for {}: selected {} ({})",
            policy.as_str(),
            decision.tool,
            id,
            kind
        ),
        _ => format!(
            "permission {} for {}: cancelled",
            policy.as_str(),
            decision.tool
        ),
    };

    PendingRunEvent {
        at,
        kind: RunEventKind::Note,
        summary,
        metadata: meta,
    }
}

async fn decline_client_request(
    stdin: &mut AcpStdin,
    transcripts: &TranscriptWriter,
    run_id: &str,
    session_id: Option<&str>,
    req_id: &Value,
    method: &str,
    at: Timestamp,
) -> Result<()> {
    let err_resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32601,
            "message": format!("client method `{method}` is not supported by headless AcpRunner"),
        }
    });
    write_json_line(stdin, &err_resp).await?;
    let _ = transcripts.append(run_id, at, "client", session_id, err_resp, false);
    Ok(())
}

async fn write_json_line(stdin: &mut AcpStdin, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value).context("serializing ACP JSON-RPC message")?;
    bytes.push(b'\n');
    stdin
        .write_all(&bytes)
        .await
        .context("writing ACP JSON-RPC message to stdin")?;
    stdin.flush().await.context("flushing ACP JSON-RPC stdin")?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn read_rpc_response(
    stdout: &mut BufReader<AcpStdout>,
    stdin: &mut AcpStdin,
    expected_id: u64,
    timeout: Duration,
    transcripts: &TranscriptWriter,
    run_id: &str,
    clock: &Clock,
    session_id: Option<&str>,
    stderr_tail: &Mutex<VecDeque<String>>,
    permission_policy: AcpPermissionPolicy,
    handshake_events: &mut Vec<PendingRunEvent>,
) -> Result<Value> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut line = String::new();
    loop {
        line.clear();
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            bail!(
                "timed out after {}ms waiting for ACP response id={expected_id}{}",
                timeout.as_millis(),
                stderr_suffix(stderr_tail)
            );
        }
        let read = tokio::time::timeout(remaining, stdout.read_line(&mut line))
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "timed out after {}ms waiting for ACP response id={expected_id}{}",
                    timeout.as_millis(),
                    stderr_suffix(stderr_tail)
                )
            })?
            .context("reading ACP stdout during handshake")?;
        if read == 0 {
            bail!(
                "ACP process closed stdout before answering id={expected_id}{}",
                stderr_suffix(stderr_tail)
            );
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let now = (clock)();
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            let _ = transcripts.append(
                run_id,
                now,
                "stdout_raw",
                session_id,
                json!({ "line": trimmed }),
                false,
            );
            continue;
        };
        let _ = transcripts.append(run_id, now, "agent", session_id, value.clone(), false);
        if let Some(method) = value.get("method").and_then(Value::as_str) {
            if let Some(req_id) = value.get("id") {
                if method == "session/request_permission" {
                    let ev = handle_permission_request(
                        stdin,
                        transcripts,
                        run_id,
                        session_id,
                        req_id,
                        value.get("params"),
                        permission_policy,
                        now,
                    )
                    .await;
                    handshake_events.push(ev);
                } else {
                    // Decline unsupported agent-to-client requests during handshake so the agent
                    // never deadlocks.
                    let _ = decline_client_request(
                        stdin,
                        transcripts,
                        run_id,
                        session_id,
                        req_id,
                        method,
                        now,
                    )
                    .await;
                }
            }
            continue;
        }
        if value.get("id").and_then(Value::as_u64) == Some(expected_id) {
            return Ok(value);
        }
    }
}

fn extract_rpc_result<'a>(resp: &'a Value, method: &str) -> Result<&'a Value> {
    if let Some(err) = resp.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(-1);
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown JSON-RPC error");
        bail!("ACP {method} returned error {code}: {msg}");
    }
    resp.get("result")
        .with_context(|| format!("ACP {method} response missing `result`"))
}

/// Extracts normalized [`RunTokenUsage`] from an ACP `result.usage` or `session/update`
/// usage object.
///
/// Normalizes `tokens_in` to **total** input tokens (including cached tokens) regardless of
/// whether the ACP provider reports `inputTokens` excluding `cachedReadTokens` (ACP /
/// Antigravity / Anthropic style, where `inputTokens + cachedReadTokens + cachedWriteTokens +
/// outputTokens == totalTokens`) or including `cachedInputTokens` (T3 / OpenAI style).
pub fn extract_acp_usage(usage: &Value) -> Option<RunTokenUsage> {
    let obj = usage.as_object()?;
    let read_u64 = |keys: &[&str]| -> Option<u64> {
        keys.iter()
            .find_map(|k| obj.get(*k).and_then(Value::as_u64))
    };

    let input_raw = read_u64(&[
        "inputTokens",
        "input_tokens",
        "promptTokens",
        "prompt_tokens",
    ])
    .unwrap_or(0);
    let cached_read_acp = read_u64(&[
        "cachedReadTokens",
        "cached_read_tokens",
        "cacheReadInputTokens",
        "cache_read_input_tokens",
    ]);
    let cached_input = read_u64(&["cachedInputTokens", "cached_input_tokens"]);
    let cached_tokens = cached_read_acp.or(cached_input).unwrap_or(0);
    let cached_write = read_u64(&[
        "cachedWriteTokens",
        "cached_write_tokens",
        "cacheCreationTokens",
        "cache_creation_tokens",
        "cacheCreationInputTokens",
        "cache_creation_input_tokens",
    ])
    .unwrap_or(0);
    let tokens_out = read_u64(&[
        "outputTokens",
        "output_tokens",
        "completionTokens",
        "completion_tokens",
    ])
    .unwrap_or(0);
    let reasoning_tokens = read_u64(&[
        "thoughtTokens",
        "thought_tokens",
        "reasoningTokens",
        "reasoning_tokens",
        "reasoningOutputTokens",
        "reasoning_output_tokens",
    ])
    .unwrap_or(0);
    let total = read_u64(&["totalTokens", "total_tokens"]);

    let separate_cached_sum = input_raw
        .saturating_add(cached_tokens)
        .saturating_add(cached_write);
    let acp_separate_fields = cached_read_acp.is_some() || cached_write > 0;
    let tokens_in = if let Some(t) = total.filter(|&t| t > 0) {
        if input_raw.saturating_add(tokens_out) == t
            && cached_tokens <= input_raw
            && cached_write == 0
        {
            input_raw
        } else if acp_separate_fields
            || cached_tokens > input_raw
            || separate_cached_sum.saturating_add(tokens_out) == t
            || separate_cached_sum
                .saturating_add(tokens_out)
                .saturating_add(reasoning_tokens)
                == t
        {
            separate_cached_sum
        } else {
            input_raw
        }
    } else if acp_separate_fields || cached_tokens > input_raw {
        separate_cached_sum
    } else {
        input_raw.max(cached_tokens)
    };

    let parsed = RunTokenUsage {
        tokens_in,
        cached_tokens,
        tokens_out,
        reasoning_tokens,
    };
    parsed.is_non_zero().then_some(parsed)
}

/// Extracts structured token usage from a `session/update` notification payload.
///
/// Supports `update.usage`, `params.usage`, and Antigravity ACP's
/// `update._meta.antigravity.turnUsage` (emitted on `usage_update` notifications before
/// `session/prompt` completes). Ignores bare context-window occupancy watermarks
/// (`{used, size}`), which omit cache and output counts and would skew `warm_cache_hit`.
fn extract_session_update_usage(params: &Value) -> Option<RunTokenUsage> {
    let update = params.get("update").unwrap_or(params);
    let usage_obj = update
        .get("usage")
        .or_else(|| params.get("usage"))
        .or_else(|| update.pointer("/_meta/antigravity/turnUsage"))?;
    extract_acp_usage(usage_obj)
}

/// Maximum bytes scanned from a local ACP JSONL transcript when backfilling token usage,
/// keeping orphan recovery strictly bounded on large transcripts.
const MAX_ACP_TRANSCRIPT_SCAN_BYTES: u64 = 16 * 1024 * 1024;

/// Best-effort bounded extraction of cumulative [`RunTokenUsage`] from a local ACP JSONL
/// transcript (`$BOARD_HOME/state/transcripts/<run_id>.jsonl`).
///
/// Mirrors [`SessionShared::token_usage`]: sums authoritative `session/prompt` `result.usage`
/// objects and falls back to the high-water mark of `session/update` usage notifications when
/// no prompt result usage was recorded (avoiding double-counting). Returns `None` on missing,
/// unreadable, or zero-token transcripts without erroring.
pub fn read_acp_transcript_token_usage(path: &Path) -> Option<RunTokenUsage> {
    use std::io::{BufRead as _, Read as _, Seek as _, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let skip_first_partial = len > MAX_ACP_TRANSCRIPT_SCAN_BYTES;
    if skip_first_partial {
        file.seek(SeekFrom::Start(len - MAX_ACP_TRANSCRIPT_SCAN_BYTES))
            .ok()?;
    }
    let mut reader = std::io::BufReader::new(file.take(MAX_ACP_TRANSCRIPT_SCAN_BYTES));
    if skip_first_partial {
        let mut discard = String::new();
        let _ = reader.read_line(&mut discard);
    }
    let mut prompt_usage = RunTokenUsage::default();
    let mut update_usage = RunTokenUsage::default();
    for line in reader.lines() {
        let Ok(line) = line else {
            break;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(rec) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if rec.get("dir").and_then(Value::as_str) != Some("agent") {
            continue;
        }
        let Some(payload) = rec.get("payload") else {
            continue;
        };
        if let Some(usage_obj) = payload.get("result").and_then(|r| r.get("usage"))
            && let Some(parsed) = extract_acp_usage(usage_obj)
        {
            prompt_usage.add(parsed);
            continue;
        }
        if payload.get("method").and_then(Value::as_str) == Some("session/update")
            && let Some(params) = payload.get("params")
            && let Some(parsed) = extract_session_update_usage(params)
        {
            update_usage.tokens_in = update_usage.tokens_in.max(parsed.tokens_in);
            update_usage.cached_tokens = update_usage.cached_tokens.max(parsed.cached_tokens);
            update_usage.tokens_out = update_usage.tokens_out.max(parsed.tokens_out);
            update_usage.reasoning_tokens =
                update_usage.reasoning_tokens.max(parsed.reasoning_tokens);
        }
    }
    if prompt_usage.is_non_zero() {
        Some(prompt_usage)
    } else if update_usage.is_non_zero() {
        Some(update_usage)
    } else {
        None
    }
}

fn normalize_session_update(params: &Value) -> (RunEventKind, String, BTreeMap<String, String>) {
    let update = params.get("update").unwrap_or(params);
    let update_type = update
        .get("sessionUpdate")
        .or_else(|| update.get("type"))
        .or_else(|| update.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("update");

    let mut meta = BTreeMap::new();
    meta.insert("update_type".to_owned(), update_type.to_owned());
    if let Some(tool_call_id) = update
        .get("toolCallId")
        .or_else(|| update.get("tool_call_id"))
        .and_then(Value::as_str)
    {
        meta.insert("tool_call_id".to_owned(), tool_call_id.to_owned());
    }
    if let Some(status) = update.get("status").and_then(Value::as_str) {
        meta.insert("status".to_owned(), status.to_owned());
    }
    if let Some(kind) = update.get("kind").and_then(Value::as_str)
        && matches!(
            update_type,
            "tool_call" | "tool_call_update" | "tool_result"
        )
    {
        meta.insert("tool_kind".to_owned(), kind.to_owned());
    }

    let kind = match update_type {
        "agent_thought_chunk" | "thought" | "plan" | "current_mode_update" | "phase" | "status" => {
            RunEventKind::Phase
        }
        "tool_call" | "tool_call_update" | "tool_result" => RunEventKind::Tool,
        "error" => RunEventKind::Error,
        "done" | "completed" | "turn_complete" => RunEventKind::Done,
        "agent_message_chunk" | "user_message_chunk" | "message" | "note" => RunEventKind::Note,
        _ => RunEventKind::Note,
    };

    let summary = extract_update_summary(update_type, update);
    (kind, summary, meta)
}

fn extract_update_summary(update_type: &str, update: &Value) -> String {
    if matches!(
        update_type,
        "tool_call" | "tool_call_update" | "tool_result"
    ) {
        let title = update
            .get("title")
            .or_else(|| update.get("toolName"))
            .or_else(|| update.get("name"))
            .and_then(Value::as_str);
        let status = update.get("status").and_then(Value::as_str);
        let content_text = extract_content_text(update);
        return match (title, status, content_text) {
            (Some(t), Some(s), Some(c)) if !c.is_empty() => format!("{t} ({s}): {c}"),
            (Some(t), Some(s), _) => format!("{t} ({s})"),
            (Some(t), None, Some(c)) if !c.is_empty() => format!("{t}: {c}"),
            (Some(t), None, _) => t.to_owned(),
            (None, Some(s), Some(c)) if !c.is_empty() => format!("{update_type} ({s}): {c}"),
            (None, Some(s), _) => format!("{update_type} ({s})"),
            (None, None, Some(c)) if !c.is_empty() => c,
            _ => update_type.to_owned(),
        };
    }

    if let Some(text) = extract_content_text(update)
        && !text.is_empty()
    {
        return text;
    }
    if let Some(entries) = update.get("entries").and_then(Value::as_array) {
        let joined: Vec<&str> = entries
            .iter()
            .filter_map(|entry| entry.get("content").and_then(Value::as_str))
            .collect();
        if !joined.is_empty() {
            return joined.join("; ");
        }
    }
    if let Some(title) = update.get("title").and_then(Value::as_str)
        && !title.is_empty()
    {
        return title.to_owned();
    }
    if let Some(mode) = update.get("currentModeId").and_then(Value::as_str) {
        return format!("mode: {mode}");
    }
    if let Some(status) = update.get("status").and_then(Value::as_str) {
        return status.to_owned();
    }
    update_type.to_owned()
}

fn extract_content_text(update: &Value) -> Option<String> {
    if let Some(text) = update
        .get("content")
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)
    {
        return Some(text.to_owned());
    }
    if let Some(arr) = update.get("content").and_then(Value::as_array) {
        let parts: Vec<&str> = arr
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .or_else(|| item.get("content").and_then(|c| c.get("text")))
                    .and_then(Value::as_str)
            })
            .collect();
        if !parts.is_empty() {
            return Some(parts.join(" "));
        }
    }
    for key in ["text", "message", "summary", "output"] {
        if let Some(text) = update.get(key).and_then(Value::as_str) {
            return Some(text.to_owned());
        }
    }
    None
}

fn stderr_suffix(stderr_tail: &Mutex<VecDeque<String>>) -> String {
    let guard = stderr_tail.lock().unwrap_or_else(PoisonError::into_inner);
    if guard.is_empty() {
        String::new()
    } else {
        let lines: Vec<&str> = guard.iter().map(String::as_str).collect();
        format!("; stderr: {}", lines.join(" | "))
    }
}

fn format_exit_detail(
    status: Option<AcpExitStatus>,
    stderr_tail: &Mutex<VecDeque<String>>,
) -> String {
    let base = match status {
        Some(s) => s.to_string(),
        None => "unknown exit status".to_owned(),
    };
    format!("{base}{}", stderr_suffix(stderr_tail))
}

/// Gracefully waits up to `grace` for `child` (and its Unix process group `pgid`) to exit,
/// then escalates to `SIGTERM` across the process group, and finally `SIGKILL` across the
/// process group so no orphan grandchild processes remain.
async fn teardown_process_group(
    child: &mut Child,
    pgid: Option<u32>,
    grace: Duration,
) -> &'static str {
    let mut child_reaped = child.try_wait().ok().flatten().is_some();

    // 1. Wait up to `grace` for clean exit after session/cancel.
    if !grace.is_zero() {
        let deadline = tokio::time::Instant::now() + grace;
        if !child_reaped {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Ok(Ok(_)) = tokio::time::timeout(rem, child.wait()).await {
                child_reaped = true;
            }
        }
        if child_reaped {
            while raw_process_group_alive(pgid) && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            if !raw_process_group_alive(pgid) {
                return "graceful";
            }
        }
    } else if child_reaped && !raw_process_group_alive(pgid) {
        return "graceful";
    }

    // 2. Escalate to SIGTERM on the entire process group.
    #[cfg(unix)]
    if let Some(pg) = pgid {
        let _ = signal_process_group(pg, rustix::process::Signal::TERM);
    }
    let sigterm_wait = grace.clamp(Duration::from_millis(80), Duration::from_secs(2));
    let term_deadline = tokio::time::Instant::now() + sigterm_wait;
    if !child_reaped {
        let rem = term_deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Ok(_)) = tokio::time::timeout(rem, child.wait()).await {
            child_reaped = true;
        }
    }
    if child_reaped {
        while raw_process_group_alive(pgid) && tokio::time::Instant::now() < term_deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        if !raw_process_group_alive(pgid) {
            return "sigterm";
        }
    }

    // 3. Final escalation: SIGKILL on the entire process group + reap direct child.
    #[cfg(unix)]
    if let Some(pg) = pgid {
        let _ = signal_process_group(pg, rustix::process::Signal::KILL);
    }
    if !child_reaped {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
    let kill_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while raw_process_group_alive(pgid) && tokio::time::Instant::now() < kill_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    "sigkill"
}

/// Outcome of attempting to terminate a detached PGID recovered from `daemon.db`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminateDetachedOutcome {
    /// PGID was verified against its persisted boot session and process identity, then signaled.
    Signaled,
    /// No live process group existed for this PGID.
    NotRunning,
    /// Identity mismatch or missing identity metadata: refused to signal and recorded a Trail
    /// Rule entry.
    RefusedMismatch,
}

/// Verifies a persisted PGID against `expected`, writing a Trail Rule record to
/// `$BOARD_HOME/state/acp-process-mismatches.jsonl` whenever verification fails.
pub fn verify_persisted_process_group(
    pgid: Option<u32>,
    expected: Option<&ProcessIdentity>,
    ctx: &ProcessGuardContext<'_>,
) -> ProcessVerification {
    let result = verify_process_group(pgid, expected);
    if let ProcessVerification::Mismatch(ref mismatch) = result {
        let _ = record_process_identity_mismatch(ctx, mismatch);
    }
    result
}

/// Terminates a detached process group recovered from `daemon.db` after a restart (`SIGTERM`,
/// grace wait, then `SIGKILL`) only after verifying its current boot session and live process
/// identity match `expected`. Refuses to signal and writes a Trail Rule record on mismatch.
pub async fn terminate_detached_process_group(
    pgid: Option<u32>,
    expected: Option<&ProcessIdentity>,
    grace: Duration,
    ctx: &ProcessGuardContext<'_>,
) -> TerminateDetachedOutcome {
    #[cfg(unix)]
    {
        let Some(pg) = pgid else {
            return TerminateDetachedOutcome::NotRunning;
        };
        match verify_persisted_process_group(Some(pg), expected, ctx) {
            ProcessVerification::NotRunning => return TerminateDetachedOutcome::NotRunning,
            ProcessVerification::Mismatch(_) => return TerminateDetachedOutcome::RefusedMismatch,
            ProcessVerification::Verified(_) => {}
        }
        let _ = signal_process_group(pg, rustix::process::Signal::TERM);
        let sigterm_wait = grace.clamp(Duration::from_millis(80), Duration::from_secs(2));
        let deadline = tokio::time::Instant::now() + sigterm_wait;
        while pgid_has_non_zombie_member(pg) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        if pgid_has_non_zombie_member(pg) {
            // Re-verify if the leader PID is still live (non-zombie) before escalating to
            // SIGKILL, closing any PID-reuse race during the SIGTERM grace window. If the
            // leader already exited/became zombie while surviving grandchildren remain in our
            // just-verified PGID, escalate to SIGKILL to clean them up.
            if let Some(obs) = crate::process_identity::inspect_process(pg)
                && !obs.is_zombie
                && !process_group_alive(Some(pg), expected, ctx)
            {
                return TerminateDetachedOutcome::RefusedMismatch;
            }
            let _ = signal_process_group(pg, rustix::process::Signal::KILL);
            let kill_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
            while pgid_has_non_zombie_member(pg) && tokio::time::Instant::now() < kill_deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        TerminateDetachedOutcome::Signaled
    }
    #[cfg(not(unix))]
    {
        let _ = (pgid, expected, grace, ctx);
        TerminateDetachedOutcome::NotRunning
    }
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: rustix::process::Signal) -> bool {
    let Some(raw) = i32::try_from(pgid).ok().filter(|&p| p > 0) else {
        return false;
    };
    let Some(pid) = rustix::process::Pid::from_raw(raw) else {
        return false;
    };
    rustix::process::kill_process_group(pid, signal).is_ok()
}

fn raw_process_group_alive(pgid: Option<u32>) -> bool {
    pgid.is_some_and(raw_process_group_exists)
}

/// Returns `true` only when persisted `pgid` is live and matches `expected` on the current boot
/// session. When a live PGID fails verification (or lacks legacy identity metadata), writes a
/// Trail Rule record and returns `false` so callers treat the persisted run process as gone.
pub fn process_group_alive(
    pgid: Option<u32>,
    expected: Option<&ProcessIdentity>,
    ctx: &ProcessGuardContext<'_>,
) -> bool {
    matches!(
        verify_persisted_process_group(pgid, expected, ctx),
        ProcessVerification::Verified(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn systemd_run_command_wraps_official_binary_with_exact_cgroup_flags() {
        let bin = Path::new("/usr/local/bin/official-acp-agent");
        let args = vec!["acp".to_owned(), "--stdio".to_owned()];
        let cgroup = CgroupConfig {
            enabled: true,
            memory_max: Some("4G".to_owned()),
            cpu_quota: Some("200%".to_owned()),
            tasks_max: Some(256),
            slice: Some("agent-board-runs.slice".to_owned()),
        };

        let wrapped = build_launch_command(bin, &args, &cgroup, true);
        assert_eq!(wrapped.program, OsString::from("systemd-run"));
        let str_args: Vec<String> = wrapped
            .args
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            str_args,
            vec![
                "--user",
                "--scope",
                "--quiet",
                "-p",
                "MemoryMax=4G",
                "-p",
                "CPUQuota=200%",
                "-p",
                "TasksMax=256",
                "-p",
                "Slice=agent-board-runs.slice",
                "--",
                "/usr/local/bin/official-acp-agent",
                "acp",
                "--stdio",
            ]
        );

        // Disabled cgroup or non-Linux target launches the official binary directly.
        let direct_non_linux = build_launch_command(bin, &args, &cgroup, false);
        assert_eq!(
            direct_non_linux.program,
            OsString::from("/usr/local/bin/official-acp-agent")
        );
        assert_eq!(
            direct_non_linux.args,
            vec![OsString::from("acp"), OsString::from("--stdio")]
        );

        let disabled = CgroupConfig {
            enabled: false,
            ..cgroup
        };
        let direct_disabled = build_launch_command(bin, &args, &disabled, true);
        assert_eq!(direct_disabled, direct_non_linux);
    }

    #[test]
    fn normalizes_standard_acp_session_update_variants() {
        let (kind, summary, meta) = normalize_session_update(&json!({
            "sessionId": "s-1",
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": "Inspecting Cargo.toml" }
            }
        }));
        assert_eq!(kind, RunEventKind::Phase);
        assert_eq!(summary, "Inspecting Cargo.toml");
        assert_eq!(
            meta.get("update_type").map(String::as_str),
            Some("agent_thought_chunk")
        );

        let (kind, summary, meta) = normalize_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-1",
                "title": "cargo test",
                "kind": "execute",
                "status": "in_progress"
            }
        }));
        assert_eq!(kind, RunEventKind::Tool);
        assert_eq!(summary, "cargo test (in_progress)");
        assert_eq!(meta.get("tool_call_id").map(String::as_str), Some("tc-1"));
        assert_eq!(meta.get("tool_kind").map(String::as_str), Some("execute"));

        let (kind, summary, _) = normalize_session_update(&json!({
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "Implemented the parser." }
            }
        }));
        assert_eq!(kind, RunEventKind::Note);
        assert_eq!(summary, "Implemented the parser.");

        let (kind, summary, _) = normalize_session_update(&json!({
            "update": {
                "sessionUpdate": "error",
                "message": "rate limit exceeded"
            }
        }));
        assert_eq!(kind, RunEventKind::Error);
        assert_eq!(summary, "rate limit exceeded");
    }

    #[test]
    fn decide_permission_honors_allow_and_deny_policies_and_fallbacks() {
        let full_params = json!({
            "sessionId": "sess-1",
            "toolCall": {
                "toolCallId": "tc-9",
                "title": "Run cargo test",
                "kind": "execute"
            },
            "options": [
                { "optionId": "opt-once", "kind": "allow_once", "name": "Allow once" },
                { "optionId": "opt-always", "kind": "allow_always", "name": "Always allow" },
                { "optionId": "opt-reject-always", "kind": "reject_always", "name": "Always deny" },
                { "optionId": "opt-reject-once", "kind": "reject_once", "name": "Deny once" }
            ]
        });

        // Allow prefers allow_always over allow_once regardless of input order.
        let allow_pref = decide_permission(AcpPermissionPolicy::Allow, Some(&full_params));
        assert_eq!(allow_pref.tool, "Run cargo test");
        assert_eq!(allow_pref.tool_call_id.as_deref(), Some("tc-9"));
        assert_eq!(allow_pref.tool_kind.as_deref(), Some("execute"));
        assert_eq!(allow_pref.options_count, 4);
        assert_eq!(
            allow_pref.outcome,
            PermissionOutcome::Selected {
                option_id: "opt-always".to_owned(),
                option_kind: "allow_always",
            }
        );

        // Allow falls back to allow_once when allow_always is absent.
        let once_only = json!({
            "toolCall": { "name": "bash" },
            "options": [
                { "optionId": "opt-reject", "kind": "reject_once" },
                { "optionId": "opt-once", "kind": "allow_once" }
            ]
        });
        let allow_once = decide_permission(AcpPermissionPolicy::Allow, Some(&once_only));
        assert_eq!(allow_once.tool, "bash");
        assert_eq!(
            allow_once.outcome,
            PermissionOutcome::Selected {
                option_id: "opt-once".to_owned(),
                option_kind: "allow_once",
            }
        );

        // Allow returns Cancelled when no allow option is offered.
        let reject_only = json!({
            "toolCall": { "title": "Dangerous write" },
            "options": [
                { "optionId": "opt-reject-once", "kind": "reject_once" },
                { "optionId": "opt-reject-always", "kind": "reject_always" }
            ]
        });
        assert_eq!(
            decide_permission(AcpPermissionPolicy::Allow, Some(&reject_only)).outcome,
            PermissionOutcome::Cancelled
        );

        // Deny prefers reject_once over reject_always, falls back to reject_always, else Cancelled.
        let deny_pref = decide_permission(AcpPermissionPolicy::Deny, Some(&full_params));
        assert_eq!(
            deny_pref.outcome,
            PermissionOutcome::Selected {
                option_id: "opt-reject-once".to_owned(),
                option_kind: "reject_once",
            }
        );

        let reject_always_only = json!({
            "options": [
                { "optionId": "opt-allow", "kind": "allow_always" },
                { "option_id": "opt-ra", "kind": "reject_always" }
            ]
        });
        let deny_fallback = decide_permission(AcpPermissionPolicy::Deny, Some(&reject_always_only));
        assert_eq!(deny_fallback.tool, "unknown tool");
        assert_eq!(
            deny_fallback.outcome,
            PermissionOutcome::Selected {
                option_id: "opt-ra".to_owned(),
                option_kind: "reject_always",
            }
        );

        let allow_only = json!({
            "options": [{ "optionId": "opt-allow", "kind": "allow_once" }]
        });
        assert_eq!(
            decide_permission(AcpPermissionPolicy::Deny, Some(&allow_only)).outcome,
            PermissionOutcome::Cancelled
        );
        assert_eq!(
            decide_permission(AcpPermissionPolicy::Allow, None).outcome,
            PermissionOutcome::Cancelled
        );

        // Explicit JSON null or empty fields must NOT shadow snake_case/fallback keys.
        let null_shadow = json!({
            "toolCall": { "title": null, "name": "bash", "toolCallId": "", "tool_call_id": "tc-42" },
            "options": [
                { "optionId": null, "option_id": "opt-snake", "kind": "allow_always" }
            ]
        });
        let parsed = decide_permission(AcpPermissionPolicy::Allow, Some(&null_shadow));
        assert_eq!(parsed.tool, "bash");
        assert_eq!(parsed.tool_call_id.as_deref(), Some("tc-42"));
        assert_eq!(
            parsed.outcome,
            PermissionOutcome::Selected {
                option_id: "opt-snake".to_owned(),
                option_kind: "allow_always",
            }
        );
    }

    #[test]
    fn resolves_board_agent_from_spec_metadata_and_config_env() {
        let mut config_env = BTreeMap::new();
        config_env.insert("FOO".to_owned(), "bar".to_owned());
        let mut spec = RunSpec {
            run_id: "run-1".to_owned(),
            title: "triage".to_owned(),
            prompt: "hi".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::new(),
        };
        assert_eq!(resolve_spec_board_agent(&spec, &config_env), None);

        config_env.insert(
            BOARD_AGENT_ENV.to_owned(),
            "antigravity:from-cfg".to_owned(),
        );
        assert_eq!(
            resolve_spec_board_agent(&spec, &config_env).as_deref(),
            Some("antigravity:from-cfg")
        );

        spec.metadata
            .insert("agent_id".to_owned(), "antigravity:from-spec".to_owned());
        assert_eq!(
            resolve_spec_board_agent(&spec, &config_env).as_deref(),
            Some("antigravity:from-spec")
        );

        let child_env = build_child_env(&config_env, Some("antigravity:from-spec"));
        assert_eq!(
            child_env.get(BOARD_AGENT_ENV).map(String::as_str),
            Some("antigravity:from-spec")
        );
        assert_eq!(
            child_env.get(AGENT_BOARD_HOOKS_ENV).map(String::as_str),
            Some("off")
        );
        assert_eq!(
            child_env.get(BOARD_MANAGED_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(child_env.get("FOO").map(String::as_str), Some("bar"));

        // Explicit config_env override is preserved if an operator opts hooks back in.
        config_env.insert(AGENT_BOARD_HOOKS_ENV.to_owned(), "on".to_owned());
        let overridden = build_child_env(&config_env, None);
        assert_eq!(
            overridden.get(AGENT_BOARD_HOOKS_ENV).map(String::as_str),
            Some("on")
        );

        // Task metadata extraction for BOARD_TASK injection.
        assert_eq!(resolve_spec_metadata_board_task(&spec), None);
        spec.metadata
            .insert("task".to_owned(), "agent-board-1149".to_owned());
        assert_eq!(
            resolve_spec_metadata_board_task(&spec).as_deref(),
            Some("agent-board-1149")
        );
    }

    #[test]
    fn extract_acp_usage_normalizes_antigravity_and_openai_shapes() {
        // Real Antigravity ACP shape: inputTokens is uncached, totalTokens = input + cachedRead + output.
        let antigravity = extract_acp_usage(&json!({
            "cachedReadTokens": 571198,
            "cachedWriteTokens": 0,
            "inputTokens": 81141,
            "outputTokens": 15253,
            "thoughtTokens": 10512,
            "totalTokens": 667592,
        }))
        .unwrap();
        assert_eq!(
            antigravity,
            RunTokenUsage {
                tokens_in: 652_339,
                cached_tokens: 571_198,
                tokens_out: 15_253,
                reasoning_tokens: 10_512,
            }
        );
        assert!(antigravity.warm_cache_hit());

        // OpenAI / T3 style: inputTokens already includes cachedInputTokens.
        let inclusive = extract_acp_usage(&json!({
            "inputTokens": 100000,
            "cachedInputTokens": 60000,
            "outputTokens": 2000,
            "reasoningTokens": 500,
            "totalTokens": 102000,
        }))
        .unwrap();
        assert_eq!(
            inclusive,
            RunTokenUsage {
                tokens_in: 100_000,
                cached_tokens: 60_000,
                tokens_out: 2_000,
                reasoning_tokens: 500,
            }
        );
        // ACP separate cachedReadTokens + cachedWriteTokens with extra tokens in totalTokens
        // (and cold-turn cachedWriteTokens without totalTokens) must still be included in tokens_in.
        let with_extra_total = extract_acp_usage(&json!({
            "cachedReadTokens": 5000,
            "cachedWriteTokens": 1000,
            "inputTokens": 10000,
            "outputTokens": 500,
            "totalTokens": 18000,
        }))
        .unwrap();
        assert_eq!(with_extra_total.tokens_in, 16_000);
        assert_eq!(with_extra_total.cached_tokens, 5_000);

        let write_only_no_total = extract_acp_usage(&json!({
            "cachedWriteTokens": 4000,
            "inputTokens": 10000,
            "outputTokens": 300,
        }))
        .unwrap();
        assert_eq!(write_only_no_total.tokens_in, 14_000);
        assert_eq!(write_only_no_total.cached_tokens, 0);

        assert_eq!(extract_acp_usage(&json!({})), None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_propagates_board_agent_env_and_accumulates_token_usage() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("mock-acp.sh");
        let env_dump = dir.path().join("board-agent.txt");
        let script = format!(
            r#"#!/bin/sh
printf '%s' "$BOARD_AGENT" > "{env_dump}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-env-1"}}}}'
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-env-1","update":{{"sessionUpdate":"usage_update","size":1048576,"used":99999}}}}}}'
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":${{id}},\"result\":{{\"stopReason\":\"end_turn\",\"usage\":{{\"cachedReadTokens\":40000,\"cachedWriteTokens\":0,\"inputTokens\":10000,\"outputTokens\":500,\"thoughtTokens\":120,\"totalTokens\":50500}}}}}}"
      ;;
  esac
done
"#,
            env_dump = env_dump.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let cfg = AcpRunnerConfig {
            bin: Some(script_path),
            ..AcpRunnerConfig::default()
        };
        let runner = AcpRunner::new(cfg, home, db);
        let spec = RunSpec {
            run_id: "run-env-1".to_owned(),
            title: "triage test".to_owned(),
            prompt: "hello".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("agent_id".to_owned(), "antigravity:judge-42".to_owned())]),
        };
        let handle = runner.spawn(&spec, dir.path()).await.unwrap();
        assert_eq!(
            handle.resolve_agent_id().unwrap().as_str(),
            "antigravity:judge-42"
        );

        // Wait briefly for turn 1 to finish and report idle.
        for _ in 0..50 {
            if !runner.status(&handle).await.unwrap().busy {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            std::fs::read_to_string(&env_dump).unwrap(),
            "antigravity:judge-42"
        );
        // Authoritative prompt_usage (50_000 in) must NOT be double-counted with usage_update (99_999).
        assert_eq!(
            runner.collect_token_usage(&handle).await,
            Some(RunTokenUsage {
                tokens_in: 50_000,
                cached_tokens: 40_000,
                tokens_out: 500,
                reasoning_tokens: 120,
            })
        );

        // Second turn accumulates cleanly.
        runner
            .send(&handle, &SteerMessage::new("turn 2"))
            .await
            .unwrap();
        for _ in 0..50 {
            let st = runner.status(&handle).await.unwrap();
            if !st.busy && st.runs == Some(2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            runner.collect_token_usage(&handle).await,
            Some(RunTokenUsage {
                tokens_in: 100_000,
                cached_tokens: 80_000,
                tokens_out: 1_000,
                reasoning_tokens: 240,
            })
        );
    }

    #[test]
    fn read_acp_transcript_token_usage_extracts_prompt_and_update_usage_safely() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.jsonl");
        assert_eq!(read_acp_transcript_token_usage(&missing), None);

        // Transcript with authoritative prompt result usage + noisy session/update usage + corrupt line.
        let path = dir.path().join("run-orphan-1.jsonl");
        std::fs::write(
            &path,
            concat!(
                "not json at all\n",
                r#"{"dir":"client","payload":{"method":"session/prompt"}}"#, "\n",
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"sessionUpdate":"usage_update","used":12000,"size":200000,"usage":{"inputTokens":99999,"outputTokens":999}}}}}"#, "\n",
                r#"{"dir":"agent","payload":{"id":3,"result":{"stopReason":"end_turn","usage":{"inputTokens":10000,"cachedReadTokens":40000,"outputTokens":600,"thoughtTokens":150,"totalTokens":50750}}}}"#, "\n",
                r#"{"dir":"agent","payload":{"id":4,"result":{"stopReason":"end_turn","usage":{"inputTokens":5000,"cachedReadTokens":20000,"outputTokens":400,"thoughtTokens":50,"totalTokens":25450}}}}"#, "\n",
            ),
        )
        .unwrap();
        assert_eq!(
            read_acp_transcript_token_usage(&path),
            Some(RunTokenUsage {
                tokens_in: 75_000,
                cached_tokens: 60_000,
                tokens_out: 1_000,
                reasoning_tokens: 200,
            })
        );

        // Orphaned mid-turn transcript with only session/update usage (no prompt result yet).
        let mid_turn = dir.path().join("run-orphan-2.jsonl");
        std::fs::write(
            &mid_turn,
            concat!(
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":5000,"cachedReadTokens":15000,"outputTokens":200}}}}}"#, "\n",
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"update":{"usage":{"inputTokens":8000,"cachedReadTokens":22000,"outputTokens":350,"thoughtTokens":80}}}}}"#, "\n",
            ),
        )
        .unwrap();
        assert_eq!(
            read_acp_transcript_token_usage(&mid_turn),
            Some(RunTokenUsage {
                tokens_in: 30_000,
                cached_tokens: 22_000,
                tokens_out: 350,
                reasoning_tokens: 80,
            })
        );

        // Antigravity ACP emits cumulative turnUsage under `update._meta.antigravity.turnUsage`
        // on `usage_update` notifications; bare `{used, size}` watermarks must still be ignored.
        let ag_mid_turn = dir.path().join("run-ag-mid-turn.jsonl");
        std::fs::write(
            &ag_mid_turn,
            concat!(
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"sessionId":"s-1","update":{"sessionUpdate":"usage_update","size":1048576,"used":0}}}}"#, "\n",
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"sessionId":"s-1","update":{"_meta":{"antigravity":{"turnUsage":{"cachedReadTokens":21071,"cachedWriteTokens":0,"inputTokens":30665,"outputTokens":900,"thoughtTokens":496,"totalTokens":52636}}},"sessionUpdate":"usage_update","size":1048576,"used":30930}}}}"#, "\n",
                r#"{"dir":"agent","payload":{"method":"session/update","params":{"sessionId":"s-1","update":{"_meta":{"antigravity":{"turnUsage":{"cachedReadTokens":350017,"cachedWriteTokens":0,"inputTokens":103501,"outputTokens":7679,"thoughtTokens":5948,"totalTokens":461197}}},"sessionUpdate":"usage_update","size":1048576,"used":47080}}}}"#, "\n",
            ),
        )
        .unwrap();
        assert_eq!(
            read_acp_transcript_token_usage(&ag_mid_turn),
            Some(RunTokenUsage {
                tokens_in: 453_518,
                cached_tokens: 350_017,
                tokens_out: 7_679,
                reasoning_tokens: 5_948,
            })
        );

        // Live SessionShared::record_update_usage extracts the same `_meta.antigravity.turnUsage`
        // while ignoring bare `{used, size}` notifications.
        let bare_update = serde_json::json!({
            "sessionId": "s-1",
            "update": {"sessionUpdate": "usage_update", "size": 1048576, "used": 12345}
        });
        assert_eq!(extract_session_update_usage(&bare_update), None);
        let ag_update = serde_json::json!({
            "sessionId": "s-1",
            "update": {
                "sessionUpdate": "usage_update",
                "size": 1048576,
                "used": 47080,
                "_meta": {
                    "antigravity": {
                        "turnUsage": {
                            "cachedReadTokens": 350017,
                            "cachedWriteTokens": 0,
                            "inputTokens": 103501,
                            "outputTokens": 7679,
                            "thoughtTokens": 5948,
                            "totalTokens": 461197
                        }
                    }
                }
            }
        });
        assert_eq!(
            extract_session_update_usage(&ag_update),
            Some(RunTokenUsage {
                tokens_in: 453_518,
                cached_tokens: 350_017,
                tokens_out: 7_679,
                reasoning_tokens: 5_948,
            })
        );
    }

    #[tokio::test]
    async fn recover_slot_from_db_maps_dead_in_flight_rows_to_gone_not_idle() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let now: Timestamp = "2026-11-30T12:00:00Z".parse().unwrap();
        let board: BoardSlug = "agent-board".parse().unwrap();

        for (run_id, case_id, state) in [
            ("run-dead-intent", "sess-dead-intent", LocalRunState::Intent),
            (
                "run-dead-starting",
                "sess-dead-starting",
                LocalRunState::Starting,
            ),
            (
                "run-dead-running",
                "sess-dead-running",
                LocalRunState::Running,
            ),
            (
                "run-dead-orphaned",
                "sess-dead-orphaned",
                LocalRunState::Orphaned,
            ),
            ("run-clean-done", "sess-clean-done", LocalRunState::Finished),
        ] {
            db.upsert_local_run(&LocalRunRecord {
                run_id: run_id.to_owned(),
                task_id: None,
                board: board.clone(),
                kind: "review".to_owned(),
                runner: "acp".to_owned(),
                session_id: Some(case_id.to_owned()),
                worktree_path: Some(dir.path().to_path_buf()),
                branch: None,
                cost_units: 2,
                // Dead PID (never alive in test).
                pid: if state == LocalRunState::Finished {
                    None
                } else {
                    Some(999_999)
                },
                process_identity: None,
                state,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
                meta_json: None,
            })
            .unwrap();
        }

        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db);
        for case_id in [
            "sess-dead-intent",
            "sess-dead-starting",
            "sess-dead-running",
            "sess-dead-orphaned",
        ] {
            let handle = RunHandle::new("acp", case_id);
            let status = runner.status(&handle).await.unwrap();
            assert_eq!(
                status.state,
                RunnerState::Gone,
                "dead pre-restart {case_id} must map to Gone, not Idle: {status:?}"
            );
            assert!(!status.runnable, "{case_id} must not be runnable");
            assert!(!status.busy, "{case_id} must not be busy");
            assert_eq!(
                status.runs,
                Some(0),
                "dead pre-restart {case_id} must report runs=Some(0): {status:?}"
            );
            assert!(
                runner
                    .send(&handle, &SteerMessage::new("should fail"))
                    .await
                    .is_err(),
                "dead pre-restart {case_id} must reject send()"
            );
        }

        let clean = runner
            .status(&RunHandle::new("acp", "sess-clean-done"))
            .await
            .unwrap();
        assert_eq!(clean.state, RunnerState::Idle);
        assert!(clean.runnable);
        assert!(!clean.busy);
        assert_eq!(clean.runs, Some(1));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn close_keeps_slot_when_timed_out_so_drop_kills_live_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("stubborn-acp.sh");
        let ready_file = dir.path().join("ready");
        let script = format!(
            r#"#!/bin/sh
trap '' TERM
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-stubborn"}}}}'
      ;;
    *'"method":"session/prompt"'*)
      printf 'ready' > "{ready}"
      sleep 30
      ;;
  esac
done
"#,
            ready = ready_file.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let runner = AcpRunner::new(
            AcpRunnerConfig {
                bin: Some(script_path),
                ..AcpRunnerConfig::default()
            },
            home.clone(),
            db.clone(),
        );
        let spec = RunSpec {
            run_id: "run-stubborn-close".to_owned(),
            title: "stubborn close test".to_owned(),
            prompt: "work".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([
                ("board".to_owned(), "agent-board".to_owned()),
                ("kind".to_owned(), "review".to_owned()),
            ]),
        };
        let handle = runner.spawn(&spec, dir.path()).await.unwrap();
        for _ in 0..100 {
            if ready_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(ready_file.exists(), "expected stubborn ACP child to start");
        let child_rec = db.get_local_run("run-stubborn-close").unwrap().unwrap();
        let child_pid = child_rec.pid;
        let check_ctx = ProcessGuardContext {
            home: &home,
            now: "2026-11-30T12:00:00Z".parse().unwrap(),
            run_id: "run-stubborn-close",
            action: "test_check",
        };
        assert!(process_group_alive(
            child_pid,
            child_rec.process_identity.as_ref(),
            &check_ctx,
        ));

        // Cancel `close()` well before teardown can finish.
        let timed_out =
            tokio::time::timeout(Duration::from_millis(20), runner.close(&handle)).await;
        assert!(timed_out.is_err(), "expected 20ms close timeout to fire");
        assert!(
            runner.lookup_slot(&handle.native_id).is_some(),
            "slot must remain registered until teardown completes"
        );

        // Dropping the runner must still SIGKILL the still-registered process group.
        drop(runner);
        for _ in 0..50 {
            if !raw_process_group_alive(child_pid) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            !raw_process_group_alive(child_pid),
            "expected AcpRunnerInner::drop to kill live process group after timed-out close"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transcript_writer_does_not_leak_entries_on_late_stderr_after_close() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let now: Timestamp = "2026-12-22T20:00:00Z".parse().unwrap();

        // Direct post-close append must still persist the line without leaking a map entry.
        let writer = TranscriptWriter::new(home.clone());
        let path = writer
            .append(
                "run-direct-close",
                now,
                "runner",
                None,
                json!({"n": 1}),
                true,
            )
            .unwrap();
        writer.close("run-direct-close");
        assert_eq!(writer.open_entry_count(), 0);
        writer
            .append(
                "run-direct-close",
                now,
                "stderr",
                None,
                json!({"line": "late-after-close"}),
                false,
            )
            .unwrap();
        assert_eq!(
            writer.open_entry_count(),
            0,
            "post-close append must not re-insert a persistent handle into TranscriptWriter"
        );
        assert_eq!(writer.open_file_count(), 0);
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("late-after-close"));

        // Real ACP child that emits stderr on SIGTERM when spawn() fails on session/new.
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("late-stderr-acp.sh");
        let script = r#"#!/bin/sh
trap 'printf "late-stderr-on-term\n" >&2; exit 0' TERM
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"boom"}}'
      sleep 5
      ;;
  esac
done
"#;
        crate::test_script::write_script(&script_path, script);

        let runner = AcpRunner::new(
            AcpRunnerConfig {
                bin: Some(script_path),
                cancel_grace_secs: 1,
                ..AcpRunnerConfig::default()
            },
            home.clone(),
            db,
        );
        let spec = RunSpec {
            run_id: "run-late-stderr".to_owned(),
            title: "late stderr leak test".to_owned(),
            prompt: "hello".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
        };
        let err = runner.spawn(&spec, dir.path()).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("boom"),
            "expected session/new boom error, got: {err:#}"
        );
        // Give any detached stderr task a moment to run if it was not joined before close.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            runner.inner.transcripts.open_entry_count(),
            0,
            "spawn error teardown must join stderr reader before closing and leak 0 transcript entries"
        );
        assert_eq!(runner.inner.transcripts.open_file_count(), 0);
        let transcript_text =
            std::fs::read_to_string(state::transcript_path(&home, "run-late-stderr")).unwrap();
        assert!(
            transcript_text.contains("late-stderr-on-term"),
            "expected late stderr line to be flushed into transcript: {transcript_text}"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn cancel_during_send_respawn_preserves_local_runs_cancelled_state() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // Match `DEFAULT_HANDSHAKE_TIMEOUT` so loaded CI runners running the full workspace
        // test suite in parallel do not spuriously time out on shell spawn + handshake, while
        // `tokio::select!` below still fails fast if `send()` exits early.
        const SYNC_TIMEOUT: Duration = Duration::from_secs(30);

        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let state_dir = dir.path().join("fake-state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let load_replied_flag = state_dir.join("load_replied.flag");
        let spawn_count_file = state_dir.join("spawns");
        let script_path = dir.path().join("race-acp.sh");
        let script = format!(
            r#"#!/bin/sh
count=0
if [ -f "{spawns}" ]; then count=$(cat "{spawns}"); fi
count=$((count + 1))
printf '%s' "$count" > "{spawns}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-race-1"}}}}'
      ;;
    *'"method":"session/load"'*)
      printf '1' > "{flag}"
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{}}}}'
      sleep 60
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":${{id}},\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      exit 0
      ;;
  esac
done
"#,
            spawns = spawn_count_file.display(),
            flag = load_replied_flag.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let (hit_tx, hit_rx) = oneshot::channel::<()>();
        let hit_tx = Arc::new(Mutex::new(Some(hit_tx)));
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let done_rx = Arc::new(Mutex::new(done_rx));
        let triggered = Arc::new(AtomicBool::new(false));
        let flag_for_clock = load_replied_flag.clone();
        let fixed_ts: Timestamp = "2026-12-22T20:00:00Z".parse().unwrap();

        let clock: Clock = Arc::new(move || {
            if flag_for_clock.exists()
                && triggered
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                if let Some(tx) = hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _ = done_rx.lock().unwrap().recv_timeout(SYNC_TIMEOUT);
            }
            fixed_ts
        });

        let runner = AcpRunner::new(
            AcpRunnerConfig {
                bin: Some(script_path),
                cancel_grace_secs: 1,
                ..AcpRunnerConfig::default()
            },
            home,
            db.clone(),
        )
        .with_clock(clock);

        let spec = RunSpec {
            run_id: "run-cancel-race".to_owned(),
            title: "cancel vs resume race".to_owned(),
            prompt: "turn 1".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
        };
        let handle = runner.spawn(&spec, dir.path()).await.unwrap();

        // Wait for turn 1 to finish AND for supervisor #1 to observe EOF, persist
        // `LocalRunState::Finished`, and exit so `send()` is guaranteed to take the respawn
        // (`session/load`) path instead of racing onto process #1's still-open stdin pipe.
        let idle_deadline = tokio::time::Instant::now() + SYNC_TIMEOUT;
        loop {
            let st = runner.status(&handle).await.unwrap();
            let db_finished = db
                .get_local_run("run-cancel-race")
                .unwrap()
                .is_some_and(|r| r.state == LocalRunState::Finished && r.pid.is_none());
            let supervisor_finished = match runner.lookup_slot(&handle.native_id) {
                Some(slot) => {
                    let control = slot.control.lock().await;
                    control.supervisor.as_ref().is_none_or(|t| t.is_finished())
                }
                None => false,
            };
            if st.state == RunnerState::Idle && !st.busy && db_finished && supervisor_finished {
                break;
            }
            assert!(
                tokio::time::Instant::now() < idle_deadline,
                "turn 1 never reached idle with exited supervisor (state={:?}, busy={}, db_finished={db_finished}, supervisor_finished={supervisor_finished})",
                st.state,
                st.busy,
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            runner.status(&handle).await.unwrap().state,
            RunnerState::Idle
        );

        let runner_send = runner.clone();
        let handle_send = handle.clone();
        let mut send_task = tokio::spawn(async move {
            runner_send
                .send(&handle_send, &SteerMessage::new("turn 2"))
                .await
        });

        // Wait until `send()` has just read the `session/load` response (outside `slot.control`),
        // failing immediately if `send()` exits early instead of waiting out the full timeout.
        tokio::select! {
            res = tokio::time::timeout(SYNC_TIMEOUT, hit_rx) => {
                res.expect("send() never reached session/load completion")
                    .unwrap();
            }
            early = &mut send_task => {
                panic!("send() exited before reaching session/load completion: {early:?}");
            }
        }

        // Run `cancel()` to completion while `send()` is paused right after `session/load`.
        runner
            .cancel(&handle, "cancel raced with respawn")
            .await
            .unwrap();
        let _ = done_tx.send(());

        let send_res = tokio::time::timeout(SYNC_TIMEOUT, send_task)
            .await
            .expect("send() must finish promptly after cancel")
            .unwrap();
        assert!(
            send_res.is_err(),
            "expected cancelled send() to return Err, got: {send_res:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&spawn_count_file).unwrap(),
            "2",
            "send() must have spawned a second ACP process via respawn"
        );
        assert_eq!(
            runner.status(&handle).await.unwrap().state,
            RunnerState::Cancelled
        );
        let rec = db.get_local_run("run-cancel-race").unwrap().unwrap();
        assert_eq!(
            rec.state,
            LocalRunState::Cancelled,
            "send() respawn must never overwrite LocalRunState::Cancelled back to Running"
        );
        assert_eq!(rec.pid, None, "cancelled local_run must keep pid=None");
        assert_eq!(runner.inner.transcripts.open_entry_count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn send_respawn_prompt_write_error_does_not_leave_local_runs_running() {
        // Match `DEFAULT_HANDSHAKE_TIMEOUT` so loaded CI runners running the full workspace
        // test suite in parallel do not spuriously time out on shell spawn + exit.
        const SYNC_TIMEOUT: Duration = Duration::from_secs(30);

        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("epipe-acp.sh");
        let script = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-epipe-1"}}'
      ;;
    *'"method":"session/load"'*)
      exec 0<&-
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{}}'
      sleep 5
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"end_turn\"}}"
      exit 0
      ;;
  esac
done
"#;
        crate::test_script::write_script(&script_path, script);

        let runner = AcpRunner::new(
            AcpRunnerConfig {
                bin: Some(script_path),
                cancel_grace_secs: 1,
                ..AcpRunnerConfig::default()
            },
            home,
            db.clone(),
        );
        let spec = RunSpec {
            run_id: "run-epipe".to_owned(),
            title: "prompt write error on respawn".to_owned(),
            prompt: "turn 1".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
        };
        let handle = runner.spawn(&spec, dir.path()).await.unwrap();

        // Wait for turn 1 to finish AND for supervisor #1 to observe EOF, persist
        // `LocalRunState::Finished` with `pid == None`, and exit so `send()` is guaranteed to
        // take the respawn (`session/load`) path instead of racing onto process #1's stdin pipe.
        let idle_deadline = tokio::time::Instant::now() + SYNC_TIMEOUT;
        loop {
            let st = runner.status(&handle).await.unwrap();
            let db_finished = db
                .get_local_run("run-epipe")
                .unwrap()
                .is_some_and(|r| r.state == LocalRunState::Finished && r.pid.is_none());
            let supervisor_finished = match runner.lookup_slot(&handle.native_id) {
                Some(slot) => {
                    let control = slot.control.lock().await;
                    control.supervisor.as_ref().is_none_or(|t| t.is_finished())
                }
                None => false,
            };
            if st.state == RunnerState::Idle && !st.busy && db_finished && supervisor_finished {
                break;
            }
            assert!(
                tokio::time::Instant::now() < idle_deadline,
                "turn 1 never reached idle with exited supervisor (state={:?}, busy={}, db_finished={db_finished}, supervisor_finished={supervisor_finished})",
                st.state,
                st.busy,
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let rec_before = db.get_local_run("run-epipe").unwrap().unwrap();
        assert_eq!(rec_before.state, LocalRunState::Finished);
        assert_eq!(rec_before.pid, None);

        let err = runner
            .send(&handle, &SteerMessage::new("turn 2"))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").to_lowercase().contains("pipe")
                || format!("{err:#}").to_lowercase().contains("writing"),
            "expected prompt write failure, got: {err:#}"
        );

        let rec = db.get_local_run("run-epipe").unwrap().unwrap();
        assert_eq!(
            rec.state,
            LocalRunState::Finished,
            "failed prompt write on respawn must not leave local_runs Running with a dead PID"
        );
        assert_eq!(
            rec.pid, None,
            "failed respawn must not leave a dead PID in local_runs"
        );
        assert_eq!(runner.inner.transcripts.open_entry_count(), 0);
        assert_eq!(runner.inner.transcripts.open_file_count(), 0);
    }

    #[tokio::test]
    async fn send_reaps_exited_supervisor_before_inspecting_shared_state() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db);

        let slot = Arc::new(SessionSlot {
            shared: Mutex::new(SessionShared {
                run_id: "run-reap-retry".to_owned(),
                handle_native_id: "sess-reap-retry".to_owned(),
                active_session_id: "sess-reap-retry".to_owned(),
                board_agent: None,
                board_task: None,
                workdir: dir.path().to_path_buf(),
                model: None,
                state: RunnerState::Idle,
                runnable: true,
                busy: false,
                runs: 1,
                reason: None,
                pid: None,
                pgid: None,
                process_identity: None,
                detached_from_db: false,
                next_seq: 1,
                events: VecDeque::new(),
                prompt_usage: RunTokenUsage::default(),
                update_usage: RunTokenUsage::default(),
            }),
            control: AsyncMutex::new(SessionControl::default()),
            respawn_lock: AsyncMutex::new(()),
            cancel_tx: watch::channel(None).0,
        });

        // Simulate a supervisor whose `cmd_rx` closes right after rejecting the fast-path send
        // with `ProcessGone`, while the supervisor task still needs a tick to finish marking
        // `slot.shared` as `Failed`.
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<SupervisorCommand>();
        let slot_for_sup = Arc::clone(&slot);
        let sup_task = tokio::spawn(async move {
            if let Some(SupervisorCommand::SendPrompt { ack, .. }) = cmd_rx.recv().await {
                let _ = ack.send(SendAttempt::ProcessGone);
            }
            drop(cmd_rx);
            tokio::time::sleep(Duration::from_millis(40)).await;
            let mut shared = slot_for_sup
                .shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            shared.state = RunnerState::Failed;
            shared.runnable = false;
            shared.busy = false;
        });
        {
            let mut control = slot.control.lock().await;
            control.cmd_tx = Some(cmd_tx);
            control.supervisor = Some(sup_task);
        }
        runner.insert_slot("sess-reap-retry".to_owned(), Arc::clone(&slot));

        let handle = RunHandle::new("acp", "sess-reap-retry").with_workdir(dir.path());
        let err = runner
            .send(&handle, &SteerMessage::new("follow-up"))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("not runnable (state: Failed)"),
            "send() must reap the exiting supervisor and observe Failed state before respawning; got: {err:#}"
        );
        let control = slot.control.lock().await;
        assert!(control.cmd_tx.is_none());
        assert!(control.supervisor.is_none());
    }

    #[test]
    fn resolve_session_config_calls_applies_model_and_thought_level_variants() {
        let agy_config = vec![
            json!({
                "id": "model",
                "category": "model",
                "type": "select",
                "currentValue": "gemini-4-neon",
                "options": [
                    { "name": "Gemini Neon", "value": "gemini-4-neon" },
                    { "name": "Gemini Carbon", "value": "gemini-4-carbon" }
                ]
            }),
            json!({
                "id": "thought_level",
                "category": "thought_level",
                "type": "select",
                "currentValue": "high",
                "options": [
                    { "name": "Low", "value": "low" },
                    { "name": "Medium", "value": "medium" },
                    { "name": "High", "value": "high" }
                ]
            }),
        ];
        let agy_models = json!({
            "currentModelId": "gemini-4-neon-high",
            "availableModels": [
                { "modelId": "gemini-4-neon-high" },
                { "modelId": "gemini-4-neon-medium" },
                { "modelId": "gemini-4-neon-low" }
            ]
        });

        // Already on gemini-4-neon -> no model call needed; switching to gemini-4-carbon sends
        // session/set_config_option.
        assert_eq!(
            resolve_model_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                "gemini-4-neon"
            ),
            None
        );
        assert_eq!(
            resolve_model_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                "gemini-4-carbon"
            ),
            Some(SessionConfigCall::SetConfigOption {
                config_id: "model".to_owned(),
                value: "gemini-4-carbon".to_owned(),
            })
        );

        // thought_level = "low" (and alias effort = "medium") emit session/set_config_option.
        assert_eq!(
            resolve_option_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                Some("gemini-4-neon"),
                "thought_level",
                "low"
            ),
            Some(SessionConfigCall::SetConfigOption {
                config_id: "thought_level".to_owned(),
                value: "low".to_owned(),
            })
        );
        assert_eq!(
            resolve_option_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                Some("gemini-4-neon"),
                "effort",
                "medium"
            ),
            Some(SessionConfigCall::SetConfigOption {
                config_id: "thought_level".to_owned(),
                value: "medium".to_owned(),
            })
        );
        // No-op when already at "high" or value not in choices.
        assert_eq!(
            resolve_option_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                Some("gemini-4-neon"),
                "thought_level",
                "high"
            ),
            None
        );
        assert_eq!(
            resolve_option_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                Some("gemini-4-neon"),
                "thought_level",
                "nonexistent"
            ),
            None
        );

        // Combined model-effort id (not listed in configOptions.model) falls through to
        // session/set_model when advertised in models.availableModels.
        assert_eq!(
            resolve_model_call(
                &agy_config,
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                "gemini-4-neon-low"
            ),
            Some(SessionConfigCall::SetModel {
                model_id: "gemini-4-neon-low".to_owned(),
            })
        );

        // Merging runner defaults with a per-run alias drops the conflicting runner default
        // alias so alphabetical iteration cannot overwrite the per-run override.
        let runner_defaults = BTreeMap::from([
            ("thought_level".to_owned(), "high".to_owned()),
            ("verbosity".to_owned(), "low".to_owned()),
        ]);
        let per_run = ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::from([("effort".to_owned(), "low".to_owned())]),
        };
        let merged = merge_acp_options(&runner_defaults, Some(&per_run));
        assert_eq!(merged.get("effort").map(String::as_str), Some("low"));
        assert_eq!(merged.get("thought_level"), None);
        assert_eq!(merged.get("verbosity").map(String::as_str), Some("low"));

        // When configOptions is empty, models.availableModels supports combined model-effort
        // ids via session/set_model.
        assert_eq!(
            resolve_option_call(
                &[],
                Some(&agy_models),
                Some("gemini-4-neon-high"),
                Some("gemini-4-neon"),
                "thought_level",
                "low"
            ),
            Some(SessionConfigCall::SetModel {
                model_id: "gemini-4-neon-low".to_owned(),
            })
        );
    }

    #[test]
    fn turn_watchdog_with_injectable_clock_allows_unbounded_active_sessions_and_trips_on_silence() {
        let base: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let clock_state = Arc::new(Mutex::new(base));
        let clock_reader = Arc::clone(&clock_state);
        let clock: Clock = Arc::new(move || *clock_reader.lock().unwrap());
        let advance = |secs: i64| {
            let mut guard = clock_state.lock().unwrap();
            *guard += chrono::TimeDelta::seconds(secs);
        };

        // Default mode: idle_timeout = 1800s (30m), turn_timeout = None (unbounded).
        let mut wd = TurnWatchdog::new(Duration::from_secs(1800), None);
        wd.start_turn((clock)());

        // Simulate a 25-hour active session emitting stdout session/update activity every 10 minutes.
        for _ in 0..(25 * 6) {
            advance(600);
            assert_eq!(
                wd.check((clock)()),
                None,
                "active session with periodic activity must never time out"
            );
            wd.record_activity((clock)());
        }
        assert!(
            wd.turn_elapsed((clock)()).unwrap() >= Duration::from_secs(25 * 3600),
            "turn ran for 25h+"
        );

        // 29m59s of silence: still alive.
        advance(1799);
        assert_eq!(wd.check((clock)()), None);

        // 30m00s of silence: trips IdleTimeout.
        advance(1);
        assert_eq!(
            wd.check((clock)()),
            Some(WatchdogTrip::IdleTimeout {
                idle_elapsed: Duration::from_secs(1800),
                idle_timeout: Duration::from_secs(1800),
            })
        );

        // Finishing the turn disarms the watchdog.
        wd.finish_turn();
        advance(86_400);
        assert_eq!(wd.check((clock)()), None);

        // Explicit wall-clock override still trips TurnTimeout even under continuous activity.
        let mut capped =
            TurnWatchdog::new(Duration::from_secs(1800), Some(Duration::from_secs(900)));
        capped.start_turn((clock)());
        for _ in 0..8 {
            advance(100);
            capped.record_activity((clock)());
            assert_eq!(capped.check((clock)()), None);
        }
        advance(100);
        assert_eq!(
            capped.check((clock)()),
            Some(WatchdogTrip::TurnTimeout {
                elapsed: Duration::from_secs(900),
                turn_timeout: Duration::from_secs(900),
            })
        );
    }

    #[test]
    fn loop_guard_trips_on_identical_failing_loop_and_ignores_non_tool_chatter() {
        let mut guard = LoopGuard::new(DEFAULT_ACP_LOOP_GUARD_THRESHOLD);

        for i in 1..=DEFAULT_ACP_LOOP_GUARD_THRESHOLD {
            // Intervening thoughts and usage updates must not reset the failure streak.
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": { "type": "text", "text": format!("Retrying attempt {i}") }
                    }
                })),
                None
            );
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "usage_update",
                        "used": i * 1000,
                        "size": 1048576
                    }
                })),
                None
            );

            // Start of failing tool call (cosmetic toolSummary changes every time).
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("tc-{i}"),
                        "name": "run_command",
                        "kind": "execute",
                        "status": "in_progress",
                        "args": {
                            "CommandLine": "cargo test -p board",
                            "toolSummary": format!("Run tests attempt {i}")
                        }
                    }
                })),
                None
            );

            // Antigravity-style failing command (status=completed with non-zero exit code).
            let res = guard.observe_session_update(&json!({
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": format!("tc-{i}"),
                    "status": "completed",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "Command exited with code 101\nerror[E0308]: mismatched types" }
                    }]
                }
            }));

            // Duplicate trailing update for the same toolCallId must never double-count.
            if i < DEFAULT_ACP_LOOP_GUARD_THRESHOLD {
                assert_eq!(res, None, "must not trip at attempt {i}");
                assert_eq!(guard.consecutive_failures(), i);
                assert_eq!(
                    guard.observe_session_update(&json!({
                        "update": {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": format!("tc-{i}"),
                            "status": "completed",
                            "content": [{ "type": "text", "text": "Command exited with code 101" }]
                        }
                    })),
                    None
                );
                assert_eq!(guard.consecutive_failures(), i);
            } else {
                let trip = res.expect("must trip on 12th identical consecutive failure");
                assert_eq!(trip.consecutive_failures, DEFAULT_ACP_LOOP_GUARD_THRESHOLD);
                assert_eq!(trip.threshold, DEFAULT_ACP_LOOP_GUARD_THRESHOLD);
                assert_eq!(trip.tool_name, "run_command");
                assert!(trip.signature_summary.contains("cargo test -p board"));
                assert!(trip.signature_summary.contains("exit=101"));
                assert!(
                    trip.last_error
                        .as_deref()
                        .is_some_and(|e| e.contains("mismatched types"))
                );
            }
        }
    }

    #[test]
    fn loop_guard_never_false_triggers_on_edit_test_cycles_or_varied_failures() {
        let mut guard = LoopGuard::new(DEFAULT_ACP_LOOP_GUARD_THRESHOLD);

        // 30 normal edit -> failing test cycles: intervening successful edit resets streak every time.
        for i in 1..=30 {
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("edit-{i}"),
                        "name": "edit_file",
                        "kind": "edit",
                        "status": "in_progress",
                        "args": { "Path": "src/lib.rs", "Target": "a", "Replacement": "b" }
                    }
                })),
                None
            );
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": format!("edit-{i}"),
                        "status": "completed",
                        "content": [{ "type": "diff", "path": "src/lib.rs", "oldText": "a", "newText": "b" }]
                    }
                })),
                None
            );
            assert_eq!(guard.consecutive_failures(), 0);

            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("test-{i}"),
                        "name": "run_command",
                        "kind": "execute",
                        "status": "in_progress",
                        "args": { "CommandLine": "cargo test -p board" }
                    }
                })),
                None
            );
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": format!("test-{i}"),
                        "status": "failed",
                        "content": [{ "type": "text", "text": "test failed" }]
                    }
                })),
                None
            );
            assert_eq!(guard.consecutive_failures(), 1);
        }

        // 20 consecutive failures with DIFFERENT commands/args must not trip either.
        for i in 1..=20 {
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("diff-{i}"),
                        "name": "run_command",
                        "kind": "execute",
                        "status": "failed",
                        "args": { "CommandLine": format!("cargo test case_{i}") }
                    }
                })),
                None
            );
            assert_eq!(guard.consecutive_failures(), 1);
        }

        // Disabled guard (threshold = 0) never trips.
        let mut disabled = LoopGuard::new(0);
        for i in 1..=25 {
            assert_eq!(
                disabled.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("dis-{i}"),
                        "name": "run_command",
                        "status": "failed",
                        "args": { "CommandLine": "false" }
                    }
                })),
                None
            );
        }
    }

    #[test]
    fn loop_guard_bounds_pending_and_finalized_tracking_across_sequential_and_leaked_calls() {
        let mut guard = LoopGuard::new(DEFAULT_ACP_LOOP_GUARD_THRESHOLD);

        // 600 sequential tool calls (start -> finalize): pending and pending_order must stay
        // empty after each finalization instead of retaining stale ids in pending_order.
        for i in 0..600 {
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("seq-{i}"),
                        "name": "read_file",
                        "status": "in_progress",
                        "args": { "Path": format!("file-{i}.rs") }
                    }
                })),
                None
            );
            assert_eq!(guard.pending.len(), 1);
            assert_eq!(guard.pending_order.len(), 1);

            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": format!("seq-{i}"),
                        "status": "completed"
                    }
                })),
                None
            );
            assert_eq!(guard.pending.len(), 0);
            assert_eq!(guard.pending_order.len(), 0);
            assert!(guard.finalized.len() <= MAX_TRACKED_TOOL_CALLS);
            assert_eq!(guard.finalized.len(), guard.finalized_order.len());
        }
        assert_eq!(guard.finalized.len(), MAX_TRACKED_TOOL_CALLS);
        assert_eq!(guard.finalized_order.len(), MAX_TRACKED_TOOL_CALLS);

        // 300 leaked in-progress tool calls (never finalized): both pending and pending_order
        // must stay strictly bounded to MAX_TRACKED_TOOL_CALLS, evicting the oldest leaked ids.
        let leaked_count = MAX_TRACKED_TOOL_CALLS + 44;
        for i in 0..leaked_count {
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": format!("leak-{i}"),
                        "name": "run_command",
                        "status": "in_progress",
                        "args": { "CommandLine": format!("echo {i}") }
                    }
                })),
                None
            );
            assert!(guard.pending.len() <= MAX_TRACKED_TOOL_CALLS);
            assert!(guard.pending_order.len() <= MAX_TRACKED_TOOL_CALLS);
            assert_eq!(guard.pending.len(), guard.pending_order.len());
        }
        assert_eq!(guard.pending.len(), MAX_TRACKED_TOOL_CALLS);
        assert_eq!(guard.pending_order.len(), MAX_TRACKED_TOOL_CALLS);
        assert!(!guard.pending.contains_key("leak-0"));
        assert!(guard.pending.contains_key("leak-44"));
        assert!(
            guard
                .pending
                .contains_key(&format!("leak-{}", leaked_count - 1))
        );

        // Single-shot terminal updates arriving while pending is full must not grow pending or
        // evict live in-flight entries.
        for i in 0..20 {
            assert_eq!(
                guard.observe_session_update(&json!({
                    "update": {
                        "sessionUpdate": "tool_result",
                        "toolCallId": format!("oneshot-{i}"),
                        "name": "read_file",
                        "status": "completed"
                    }
                })),
                None
            );
        }
        assert_eq!(guard.pending.len(), MAX_TRACKED_TOOL_CALLS);
        assert_eq!(guard.pending_order.len(), MAX_TRACKED_TOOL_CALLS);
        assert!(guard.pending.contains_key("leak-44"));
        assert_eq!(guard.finalized.len(), MAX_TRACKED_TOOL_CALLS);
        assert_eq!(guard.finalized_order.len(), MAX_TRACKED_TOOL_CALLS);

        // Finalizing a live pending entry removes it from both pending and pending_order.
        assert_eq!(
            guard.observe_session_update(&json!({
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "leak-44",
                    "status": "completed"
                }
            })),
            None
        );
        assert_eq!(guard.pending.len(), MAX_TRACKED_TOOL_CALLS - 1);
        assert_eq!(guard.pending_order.len(), MAX_TRACKED_TOOL_CALLS - 1);
        assert!(!guard.pending.contains_key("leak-44"));
        assert!(!guard.pending_order.iter().any(|id| id == "leak-44"));
    }

    #[cfg(unix)]
    async fn wait_for_runner_state(
        runner: &AcpRunner,
        handle: &RunHandle,
        expected: RunnerState,
    ) -> RunnerStatus {
        for _ in 0..100 {
            let st = runner.status(handle).await.unwrap();
            if st.state == expected {
                return st;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let st = runner.status(handle).await.unwrap();
        panic!("timed out waiting for {expected:?}, last status: {st:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_populates_status_reason_for_guards_exit_rpc_stdout_and_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("mock-acp-reasons.sh");
        let script = r#"#!/bin/sh
mode="$1"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"sess-${mode}\"}}"
      ;;
    *'"method":"session/load"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      case "$mode" in
        idle_timeout|cancel_live)
          sleep 30
          ;;
        turn_timeout)
          i=0
          while [ "$i" -lt 40 ]; do
            printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-turn_timeout","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"working"}}}}'
            sleep 0.03
            i=$((i + 1))
          done
          ;;
        loop_guard)
          printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-loop_guard","update":{"sessionUpdate":"tool_call","toolCallId":"c1","name":"run_command","rawInput":{"cmd":"false"}}}}'
          printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-loop_guard","update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"failed","content":"exit 1"}}}'
          printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-loop_guard","update":{"sessionUpdate":"tool_call","toolCallId":"c2","name":"run_command","rawInput":{"cmd":"false"}}}}'
          printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-loop_guard","update":{"sessionUpdate":"tool_call_update","toolCallId":"c2","status":"failed","content":"exit 1"}}}'
          sleep 30
          ;;
        mid_turn_exit)
          printf 'boom on stderr\n' >&2
          exit 17
          ;;
        post_turn_exit)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"end_turn\"}}"
          sleep 0.03
          printf 'post-turn crash\n' >&2
          exit 23
          ;;
        rpc_error)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"error\":{\"code\":-32001,\"message\":\"quota exceeded\"}}"
          ;;
        stdout_err)
          printf '\377\376\n'
          sleep 1
          ;;
        clean_exit)
          printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"end_turn\"}}"
          exit 0
          ;;
      esac
      ;;
  esac
done
"#;
        crate::test_script::write_script(&script_path, script);

        let make_runner = |mode: &str| {
            let cfg = AcpRunnerConfig {
                bin: Some(script_path.clone()),
                args: vec![mode.to_owned()],
                cancel_grace_secs: 0,
                ..AcpRunnerConfig::default()
            };
            AcpRunner::new(cfg, home.clone(), db.clone())
        };
        let make_spec = |run_id: &str| RunSpec {
            run_id: run_id.to_owned(),
            title: format!("test {run_id}"),
            prompt: "hello".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::new(),
        };

        // 1. Idle timeout watchdog -> Failed with idle timeout diagnostic.
        {
            let runner = make_runner("idle_timeout").with_idle_timeout(Duration::from_millis(120));
            let handle = runner
                .spawn(&make_spec("run-reason-idle-timeout"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("exceeded 120ms idle timeout"),
                "unexpected idle_timeout reason: {st:?}"
            );
        }

        // 2. Turn timeout watchdog -> Failed with turn timeout diagnostic.
        {
            let runner = make_runner("turn_timeout")
                .with_idle_timeout(Duration::from_secs(5))
                .with_turn_timeout(Duration::from_millis(150));
            let handle = runner
                .spawn(&make_spec("run-reason-turn-timeout"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("ACP turn exceeded 150ms timeout"),
                "unexpected turn_timeout reason: {st:?}"
            );
        }

        // 3. Loop guard trip -> Failed with loop guard diagnostic.
        {
            let runner = make_runner("loop_guard").with_loop_guard_threshold(2);
            let handle = runner
                .spawn(&make_spec("run-reason-loop-guard"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("loop guard"),
                "unexpected loop_guard reason: {st:?}"
            );
        }

        // 4. Mid-turn non-zero exit -> Failed with exit status + stderr tail.
        {
            let runner = make_runner("mid_turn_exit");
            let handle = runner
                .spawn(&make_spec("run-reason-mid-turn-exit"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("ACP process exited mid-turn")
                    && reason.contains("17")
                    && reason.contains("boom on stderr"),
                "unexpected mid_turn_exit reason: {st:?}"
            );
        }

        // 5. Unexpected post-turn non-zero exit -> Failed with exit status + stderr tail.
        {
            let runner = make_runner("post_turn_exit");
            let handle = runner
                .spawn(&make_spec("run-reason-post-turn-exit"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("ACP process exited unexpectedly")
                    && reason.contains("23")
                    && reason.contains("post-turn crash"),
                "unexpected post_turn_exit reason: {st:?}"
            );
        }

        // 6. JSON-RPC prompt error -> Failed with code + message.
        {
            let runner = make_runner("rpc_error");
            let handle = runner
                .spawn(&make_spec("run-reason-rpc-error"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            assert_eq!(
                st.reason.as_deref(),
                Some("ACP prompt error (-32001): quota exceeded")
            );
        }

        // 7. Stdout read error (invalid UTF-8) -> Failed with stdout read diagnostic.
        {
            let runner = make_runner("stdout_err");
            let handle = runner
                .spawn(&make_spec("run-reason-stdout-err"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Failed).await;
            let reason = st.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("reading ACP stdout failed:"),
                "unexpected stdout_err reason: {st:?}"
            );
        }

        // 8. Live turn cancel -> Cancelled with cancel reason.
        {
            let runner = make_runner("cancel_live");
            let handle = runner
                .spawn(&make_spec("run-reason-cancel-live"), dir.path())
                .await
                .unwrap();
            runner
                .cancel(&handle, "operator requested stop")
                .await
                .unwrap();
            let st = runner.status(&handle).await.unwrap();
            assert_eq!(st.state, RunnerState::Cancelled);
            assert_eq!(st.reason.as_deref(), Some("operator requested stop"));
        }

        // 9. Clean idle exit has reason=None; resuming clears stale reason; idle cancel sets reason.
        {
            let runner = make_runner("clean_exit");
            let handle = runner
                .spawn(&make_spec("run-reason-clean-exit"), dir.path())
                .await
                .unwrap();
            let st = wait_for_runner_state(&runner, &handle, RunnerState::Idle).await;
            assert_eq!(st.reason, None);

            // Seed a stale reason on the idle slot, then resume with send() and verify it clears.
            {
                let slot = runner.lookup_slot(&handle.native_id).unwrap();
                let mut shared = slot.shared.lock().unwrap_or_else(PoisonError::into_inner);
                shared.reason = Some("stale previous reason".to_owned());
            }
            runner
                .send(&handle, &SteerMessage::new("turn 2"))
                .await
                .unwrap();
            let resumed = wait_for_runner_state(&runner, &handle, RunnerState::Idle).await;
            assert_eq!(resumed.runs, Some(2));
            assert_eq!(resumed.reason, None);

            // Cancelling the now-idle (exited) session records the cancel reason on RunnerStatus.
            runner
                .cancel(&handle, "cancelled after idle")
                .await
                .unwrap();
            let cancelled = runner.status(&handle).await.unwrap();
            assert_eq!(cancelled.state, RunnerState::Cancelled);
            assert_eq!(cancelled.reason.as_deref(), Some("cancelled after idle"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_maps_stop_reason_cancelled_to_cancelled_with_reason_and_drops_queued_prompts()
     {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let trigger_a = dir.path().join("trigger-a.flag");
        let second_prompt_a = dir.path().join("second-prompt-a.flag");
        let trigger_b = dir.path().join("trigger-b.flag");
        let script_path = dir.path().join("mock-acp-stop-cancelled.sh");
        let script = r#"#!/bin/sh
mode="$1"
trigger="$2"
second_flag="$3"
prompts=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"sess-${mode}\"}}"
      ;;
    *'"method":"session/prompt"'*)
      prompts=$((prompts + 1))
      if [ "$prompts" -gt 1 ] && [ -n "$second_flag" ]; then
        printf '1' > "$second_flag"
      fi
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      while [ ! -f "$trigger" ]; do
        sleep 0.01
      done
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"cancelled\",\"usage\":{\"inputTokens\":1200,\"cachedReadTokens\":300,\"outputTokens\":40,\"thoughtTokens\":10,\"totalTokens\":1550}}}"
      sleep 30
      ;;
  esac
done
"#;
        crate::test_script::write_script(&script_path, script);

        // Scenario A: spontaneous stopReason="cancelled" while a follow-up prompt is queued.
        {
            let runner = AcpRunner::new(
                AcpRunnerConfig {
                    bin: Some(script_path.clone()),
                    args: vec![
                        "spontaneous".to_owned(),
                        trigger_a.display().to_string(),
                        second_prompt_a.display().to_string(),
                    ],
                    cancel_grace_secs: 0,
                    ..AcpRunnerConfig::default()
                },
                home.clone(),
                db.clone(),
            );
            let spec = RunSpec {
                run_id: "run-stop-reason-cancelled".to_owned(),
                title: "stopReason cancelled".to_owned(),
                prompt: "initial turn".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
            };
            let handle = runner.spawn(&spec, dir.path()).await.unwrap();

            // Queue a follow-up prompt while turn 1 is still in flight.
            runner
                .send(
                    &handle,
                    &SteerMessage::new("queued follow-up prompt\n(wake-up deadbeef12345678)")
                        .with_digest("deadbeef12345678"),
                )
                .await
                .unwrap();

            // Release the mock ACP response with stopReason="cancelled".
            std::fs::write(&trigger_a, "go").unwrap();

            let st = wait_for_runner_state(&runner, &handle, RunnerState::Cancelled).await;
            assert!(
                !st.runnable,
                "cancelled session must not be runnable: {st:?}"
            );
            assert!(!st.busy, "cancelled session must not be busy: {st:?}");
            assert_eq!(st.runs, Some(1), "queued prompt must not start turn 2");
            assert_eq!(
                st.reason.as_deref(),
                Some("ACP turn cancelled (stopReason=cancelled)")
            );
            assert!(
                !second_prompt_a.exists(),
                "queued follow-up prompt must never be dispatched after stopReason=cancelled"
            );

            // Token usage reported on the cancelled turn is preserved (tokens_in includes cached_tokens).
            assert_eq!(
                runner.token_usage(&handle),
                Some(RunTokenUsage {
                    tokens_in: 1500,
                    cached_tokens: 300,
                    tokens_out: 40,
                    reasoning_tokens: 10,
                })
            );

            // LocalDb reflects LocalRunState::Cancelled with cleared pid.
            let rec = db
                .get_local_run("run-stop-reason-cancelled")
                .unwrap()
                .expect("local_run exists");
            assert_eq!(rec.state, LocalRunState::Cancelled);
            assert_eq!(rec.pid, None);

            // Trail Rule drop record was persisted for the queued prompt.
            let drops_path = home.state_dir().join("acp-dropped-prompts.jsonl");
            let drops_raw = std::fs::read_to_string(&drops_path)
                .expect("acp-dropped-prompts.jsonl must exist for dropped queued prompt");
            let drops: Vec<Value> = drops_raw
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            assert!(
                drops.iter().any(|entry| {
                    entry["run_id"] == "run-stop-reason-cancelled"
                        && entry["session_id"] == "sess-spontaneous"
                        && entry["reason"] == "stop_reason_cancelled"
                        && entry["digest"] == "deadbeef12345678"
                        && entry["prompt"]
                            .as_str()
                            .is_some_and(|p| p.contains("queued follow-up prompt"))
                }),
                "expected Trail Rule drop record for queued prompt, got: {drops:?}"
            );

            // Trail Rule cancel record was persisted before tearing down the process.
            let cancels_path = home.state_dir().join("runner-cancels.jsonl");
            let cancels_raw = std::fs::read_to_string(&cancels_path)
                .expect("runner-cancels.jsonl must exist for stopReason=cancelled teardown");
            let cancels: Vec<Value> = cancels_raw
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            assert!(
                cancels.iter().any(|entry| {
                    entry["outcome"] == "stop_reason_cancelled"
                        && entry["reason"] == "ACP turn cancelled (stopReason=cancelled)"
                }),
                "expected runner-cancels.jsonl record, got: {cancels:?}"
            );

            // Live events include both the dropped-prompt Error event and Cancelled event.
            let events = runner.poll_events(&handle, 0).await.unwrap();
            assert!(
                events.iter().any(|ev| {
                    ev.kind == RunEventKind::Error
                        && ev.metadata.get("dropped_reason").map(String::as_str)
                            == Some("stop_reason_cancelled")
                }),
                "expected dropped-prompt event, got: {events:?}"
            );
            assert!(
                events.iter().any(|ev| {
                    ev.kind == RunEventKind::Cancelled
                        && ev.metadata.get("stop_reason").map(String::as_str) == Some("cancelled")
                }),
                "expected cancelled event, got: {events:?}"
            );

            // Further send() attempts are rejected.
            assert!(
                runner
                    .send(&handle, &SteerMessage::new("after cancel"))
                    .await
                    .is_err(),
                "send() must reject prompts after stopReason=cancelled"
            );
        }

        // Scenario B: preserves an existing cancel reason (e.g. from a racing cancel()).
        {
            let runner = AcpRunner::new(
                AcpRunnerConfig {
                    bin: Some(script_path),
                    args: vec![
                        "preserve-reason".to_owned(),
                        trigger_b.display().to_string(),
                    ],
                    cancel_grace_secs: 0,
                    ..AcpRunnerConfig::default()
                },
                home,
                db.clone(),
            );
            let spec = RunSpec {
                run_id: "run-stop-reason-preserve".to_owned(),
                title: "stopReason cancelled preserves reason".to_owned(),
                prompt: "initial turn".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
            };
            let handle = runner.spawn(&spec, dir.path()).await.unwrap();
            {
                let slot = runner.lookup_slot(&handle.native_id).unwrap();
                slot.cancel_tx
                    .send_replace(Some("upstream operator cancel".to_owned()));
            }
            std::fs::write(&trigger_b, "go").unwrap();

            let st = wait_for_runner_state(&runner, &handle, RunnerState::Cancelled).await;
            assert!(!st.runnable);
            assert!(!st.busy);
            assert_eq!(st.reason.as_deref(), Some("upstream operator cancel"));
            let rec = db
                .get_local_run("run-stop-reason-preserve")
                .unwrap()
                .expect("local_run exists");
            assert_eq!(rec.state, LocalRunState::Cancelled);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn close_stores_signal_with_zero_receivers_and_rejects_racing_send() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("canary-acp.sh");
        let respawn_marker = dir.path().join("respawned");
        let script = format!(
            r#"#!/bin/sh
printf 'respawned' > "{marker}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/load"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{}}}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":3,"result":{{"stopReason":"end_turn"}}}}'
      exit 0
      ;;
  esac
done
"#,
            marker = respawn_marker.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let runner = AcpRunner::new(
            AcpRunnerConfig {
                bin: Some(script_path),
                ..AcpRunnerConfig::default()
            },
            home,
            db,
        );
        let slot = Arc::new(SessionSlot {
            shared: Mutex::new(SessionShared {
                run_id: "run-close-race".to_owned(),
                handle_native_id: "sess-close-race".to_owned(),
                active_session_id: "sess-close-race".to_owned(),
                board_agent: None,
                board_task: None,
                workdir: dir.path().to_path_buf(),
                model: None,
                state: RunnerState::Idle,
                runnable: true,
                busy: false,
                runs: 1,
                reason: None,
                pid: None,
                pgid: None,
                process_identity: None,
                detached_from_db: false,
                next_seq: 1,
                events: VecDeque::new(),
                prompt_usage: RunTokenUsage::default(),
                update_usage: RunTokenUsage::default(),
            }),
            control: AsyncMutex::new(SessionControl::default()),
            respawn_lock: AsyncMutex::new(()),
            cancel_tx: watch::channel(None).0,
        });

        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<SupervisorCommand>();
        {
            let mut control = slot.control.lock().await;
            control.cmd_tx = Some(cmd_tx);
        }
        runner.insert_slot("sess-close-race".to_owned(), Arc::clone(&slot));

        let handle = RunHandle::new("acp", "sess-close-race").with_workdir(dir.path());
        let runner_for_send = runner.clone();
        let handle_for_send = handle.clone();
        let send_task = tokio::spawn(async move {
            runner_for_send
                .send(&handle_for_send, &SteerMessage::new("racing follow-up"))
                .await
        });

        // Wait until `send()` has cloned `Arc<SessionSlot>` and entered the fast-path `ack_rx`
        // wait, before it reaches `slot.cancel_tx.subscribe()`.
        let ack = match cmd_rx.recv().await {
            Some(SupervisorCommand::SendPrompt { ack, .. }) => ack,
            other => panic!("expected SendPrompt command, got {:?}", other.is_some()),
        };
        assert_eq!(
            slot.cancel_tx.receiver_count(),
            0,
            "racing send() must not have subscribed to cancel_tx yet"
        );

        // `close()` runs to completion with zero active watch subscribers.
        runner.close(&handle).await;
        assert_eq!(
            slot.cancel_tx.borrow().as_deref(),
            Some("closed"),
            "close() must persist \"closed\" in cancel_tx even with zero watch receivers"
        );
        assert!(runner.lookup_slot(&handle.native_id).is_none());

        // Release `send()` with `ProcessGone` so it falls through to the respawn path.
        let _ = ack.send(SendAttempt::ProcessGone);
        drop(cmd_rx);

        let err = send_task
            .await
            .unwrap()
            .expect_err("concurrent send() racing with close() must be rejected");
        assert!(
            format!("{err:#}").contains("cancelled"),
            "expected cancellation rejection after close(), got: {err:#}"
        );
        assert!(
            !respawn_marker.exists(),
            "send() must not attempt a respawn after close()"
        );
    }

    #[tokio::test]
    async fn close_preserves_existing_cancel_reason_and_notifies_active_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db);

        // Scenario A: existing cancel reason is preserved when close() runs with zero receivers.
        let slot_a = Arc::new(SessionSlot {
            shared: Mutex::new(SessionShared {
                run_id: "run-close-preserve".to_owned(),
                handle_native_id: "sess-close-preserve".to_owned(),
                active_session_id: "sess-close-preserve".to_owned(),
                board_agent: None,
                board_task: None,
                workdir: dir.path().to_path_buf(),
                model: None,
                state: RunnerState::Cancelled,
                runnable: false,
                busy: false,
                runs: 1,
                reason: Some("upstream operator cancel".to_owned()),
                pid: None,
                pgid: None,
                process_identity: None,
                detached_from_db: false,
                next_seq: 1,
                events: VecDeque::new(),
                prompt_usage: RunTokenUsage::default(),
                update_usage: RunTokenUsage::default(),
            }),
            control: AsyncMutex::new(SessionControl::default()),
            respawn_lock: AsyncMutex::new(()),
            cancel_tx: watch::channel(None).0,
        });
        slot_a
            .cancel_tx
            .send_replace(Some("upstream operator cancel".to_owned()));
        assert_eq!(slot_a.cancel_tx.receiver_count(), 0);
        runner.insert_slot("sess-close-preserve".to_owned(), Arc::clone(&slot_a));

        let handle_a = RunHandle::new("acp", "sess-close-preserve").with_workdir(dir.path());
        runner.close(&handle_a).await;
        assert_eq!(
            slot_a.cancel_tx.borrow().as_deref(),
            Some("upstream operator cancel"),
            "close() must not overwrite an existing cancel reason"
        );
        assert!(runner.lookup_slot(&handle_a.native_id).is_none());

        // Scenario B: active watch subscriber waiting on None -> Some("closed") is notified.
        let slot_b = Arc::new(SessionSlot {
            shared: Mutex::new(SessionShared {
                run_id: "run-close-notify".to_owned(),
                handle_native_id: "sess-close-notify".to_owned(),
                active_session_id: "sess-close-notify".to_owned(),
                board_agent: None,
                board_task: None,
                workdir: dir.path().to_path_buf(),
                model: None,
                state: RunnerState::Idle,
                runnable: true,
                busy: false,
                runs: 1,
                reason: None,
                pid: None,
                pgid: None,
                process_identity: None,
                detached_from_db: false,
                next_seq: 1,
                events: VecDeque::new(),
                prompt_usage: RunTokenUsage::default(),
                update_usage: RunTokenUsage::default(),
            }),
            control: AsyncMutex::new(SessionControl::default()),
            respawn_lock: AsyncMutex::new(()),
            cancel_tx: watch::channel(None).0,
        });
        let mut cancel_rx = slot_b.cancel_tx.subscribe();
        runner.insert_slot("sess-close-notify".to_owned(), Arc::clone(&slot_b));

        let waiter =
            tokio::spawn(async move { cancel_rx.wait_for(|r| r.is_some()).await.unwrap().clone() });
        tokio::task::yield_now().await;

        let handle_b = RunHandle::new("acp", "sess-close-notify").with_workdir(dir.path());
        runner.close(&handle_b).await;

        let observed = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("close() must notify active cancel_tx waiters")
            .unwrap();
        assert_eq!(observed.as_deref(), Some("closed"));
    }

    #[test]
    fn recover_slot_from_db_restores_board_task_from_task_id_or_meta_json() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let board: BoardSlug = "agent-board".parse().unwrap();
        let now: Timestamp = "2026-12-29T20:00:00Z".parse().unwrap();

        struct Case<'a> {
            run_id: &'a str,
            session_id: &'a str,
            task_id: Option<&'a str>,
            meta_json: Option<&'a str>,
            expected: Option<&'a str>,
        }

        let cases = [
            Case {
                run_id: "run-rec-task-id",
                session_id: "sess-rec-task-id",
                task_id: Some("agent-board-101"),
                meta_json: Some(r#"{"BOARD_TASK":"agent-board-999","task":"agent-board-888"}"#),
                expected: Some("agent-board-101"),
            },
            Case {
                run_id: "run-rec-meta-env",
                session_id: "sess-rec-meta-env",
                task_id: None,
                meta_json: Some(
                    r#"{"BOARD_TASK":" agent-board-102 ","task":"agent-board-103","task_id":"agent-board-104"}"#,
                ),
                expected: Some("agent-board-102"),
            },
            Case {
                run_id: "run-rec-meta-task",
                session_id: "sess-rec-meta-task",
                task_id: None,
                meta_json: Some(
                    r#"{"BOARD_TASK":"   ","task":"agent-board-103","task_id":"agent-board-104"}"#,
                ),
                expected: Some("agent-board-103"),
            },
            Case {
                run_id: "run-rec-meta-task-id",
                session_id: "sess-rec-meta-task-id",
                task_id: None,
                meta_json: Some(r#"{"task":"","task_id":"agent-board-104"}"#),
                expected: Some("agent-board-104"),
            },
            Case {
                run_id: "run-rec-none",
                session_id: "sess-rec-none",
                task_id: None,
                meta_json: None,
                expected: None,
            },
        ];

        for case in &cases {
            db.upsert_local_run(&LocalRunRecord {
                run_id: case.run_id.to_owned(),
                task_id: case.task_id.map(|s| s.parse().unwrap()),
                board: board.clone(),
                kind: "worker".to_owned(),
                runner: "acp".to_owned(),
                session_id: Some(case.session_id.to_owned()),
                worktree_path: Some(dir.path().to_path_buf()),
                branch: None,
                cost_units: 2,
                pid: None,
                process_identity: None,
                state: LocalRunState::Finished,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
                meta_json: case.meta_json.map(str::to_owned),
            })
            .unwrap();
        }

        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db);
        for case in &cases {
            let handle = RunHandle::new("acp", case.session_id).with_workdir(dir.path());
            let slot = runner
                .recover_slot_from_db(&handle)
                .unwrap()
                .expect("slot should recover from local_runs");
            let actual = slot.shared.lock().unwrap().board_task.clone();
            assert_eq!(
                actual.as_deref(),
                case.expected,
                "recovered board_task mismatch for {}",
                case.run_id
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_propagates_board_task_across_idle_respawn_and_restart_and_persists_task_meta()
     {
        const SYNC_TIMEOUT: Duration = Duration::from_secs(30);

        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let spawn_count_file = dir.path().join("spawns");
        let env_log_file = dir.path().join("board-task.log");
        let script_path = dir.path().join("mock-acp-task.sh");
        let script = format!(
            r#"#!/bin/sh
count=0
if [ -f "{spawns}" ]; then count=$(cat "{spawns}"); fi
count=$((count + 1))
printf '%s' "$count" > "{spawns}"
printf '%s:%s\n' "$count" "$BOARD_TASK" >> "{env_log}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-task-1"}}}}'
      ;;
    *'"method":"session/load"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{}}}}'
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":${{id}},\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      exit 0
      ;;
  esac
done
"#,
            spawns = spawn_count_file.display(),
            env_log = env_log_file.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let cfg = AcpRunnerConfig {
            bin: Some(script_path),
            cancel_grace_secs: 1,
            ..AcpRunnerConfig::default()
        };
        let runner = AcpRunner::new(cfg.clone(), home.clone(), db.clone());

        let spec = RunSpec {
            run_id: "run-board-task-1".to_owned(),
            title: "board task propagation".to_owned(),
            prompt: "turn 1".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([
                ("board".to_owned(), "agent-board".to_owned()),
                ("task".to_owned(), "agent-board-1154".to_owned()),
            ]),
        };
        let handle = runner.spawn(&spec, dir.path()).await.unwrap();

        let wait_idle_finished =
            |runner: &AcpRunner, db: &LocalDb, run_id: &str, handle: &RunHandle, min_runs: u64| {
                let runner = runner.clone();
                let db = db.clone();
                let run_id = run_id.to_owned();
                let handle = handle.clone();
                async move {
                    let deadline = tokio::time::Instant::now() + SYNC_TIMEOUT;
                    loop {
                        let st = runner.status(&handle).await.unwrap();
                        let db_finished = db
                            .get_local_run(&run_id)
                            .unwrap()
                            .is_some_and(|r| r.state == LocalRunState::Finished && r.pid.is_none());
                        let supervisor_finished = match runner.lookup_slot(&handle.native_id) {
                            Some(slot) => {
                                let control = slot.control.lock().await;
                                control.supervisor.as_ref().is_none_or(|t| t.is_finished())
                            }
                            None => false,
                        };
                        if st.state == RunnerState::Idle
                            && !st.busy
                            && st.runs.unwrap_or(0) >= min_runs
                            && db_finished
                            && supervisor_finished
                        {
                            return;
                        }
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "timed out waiting for idle finished state on {run_id}: {st:?}"
                        );
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            };

        // Turn 1: initial spawn persists `task_id` from metadata key `"task"` and injects BOARD_TASK.
        wait_idle_finished(&runner, &db, "run-board-task-1", &handle, 1).await;
        let persisted = db
            .get_local_run("run-board-task-1")
            .unwrap()
            .expect("local_runs row must be persisted on spawn");
        assert_eq!(
            persisted.task_id.as_ref().map(|t| t.as_str()),
            Some("agent-board-1154"),
            "persist_spawn_in_db must resolve task_id from metadata key \"task\""
        );

        // Turn 2: in-memory idle respawn via send() -> session/load preserves BOARD_TASK.
        runner
            .send(&handle, &SteerMessage::new("turn 2 idle respawn"))
            .await
            .unwrap();
        wait_idle_finished(&runner, &db, "run-board-task-1", &handle, 2).await;

        // Turn 3: fresh AcpRunner (simulating daemon restart) rehydrates from LocalRunRecord.task_id
        // and injects BOARD_TASK on send() -> session/load.
        let restarted = AcpRunner::new(cfg.clone(), home.clone(), db.clone());
        restarted
            .send(&handle, &SteerMessage::new("turn 3 post-restart"))
            .await
            .unwrap();
        wait_idle_finished(&restarted, &db, "run-board-task-1", &handle, 2).await;

        // Turn 4: fresh AcpRunner rehydrates BOARD_TASK from meta_json fallback when task_id is None.
        let now: Timestamp = "2026-12-29T20:05:00Z".parse().unwrap();
        db.upsert_local_run(&LocalRunRecord {
            run_id: "run-board-task-meta-fallback".to_owned(),
            task_id: None,
            board: "agent-board".parse().unwrap(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-task-meta-fallback".to_owned()),
            worktree_path: Some(dir.path().to_path_buf()),
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: Some(r#"{"task":"agent-board-2222"}"#.to_owned()),
        })
        .unwrap();
        let fallback_handle =
            RunHandle::new("acp", "sess-task-meta-fallback").with_workdir(dir.path());
        restarted
            .send(
                &fallback_handle,
                &SteerMessage::new("turn 4 meta_json fallback"),
            )
            .await
            .unwrap();
        wait_idle_finished(
            &restarted,
            &db,
            "run-board-task-meta-fallback",
            &fallback_handle,
            2,
        )
        .await;

        let log = std::fs::read_to_string(&env_log_file).unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(
            lines,
            vec![
                "1:agent-board-1154",
                "2:agent-board-1154",
                "3:agent-board-1154",
                "4:agent-board-2222",
            ],
            "BOARD_TASK must be injected on spawn, idle respawn, post-restart task_id rehydrate, and meta_json fallback"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_spawn_rejects_missing_empty_or_mid_handshake_deleted_workdir() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let spawned_marker = dir.path().join("spawned.log");
        let prompt_marker = dir.path().join("prompted.log");
        let delete_on_method = dir.path().join("delete_on_method");
        let delete_target = dir.path().join("delete_target");
        let script_path = dir.path().join("mock-acp-workdir-guard.sh");
        let script = format!(
            r#"#!/bin/sh
printf 'spawned\n' >> "{spawned}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      if [ -f "{mode}" ] && [ "$(cat "{mode}")" = "initialize" ]; then
        rm -rf "$(cat "{target}")"
      fi
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      if [ -f "{mode}" ] && [ "$(cat "{mode}")" = "session_new" ]; then
        rm -rf "$(cat "{target}")"
      fi
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"sess-wd-guard"}}}}'
      ;;
    *'"method":"session/prompt"'*)
      printf 'prompted\n' >> "{prompted}"
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":${{id}},\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      exit 0
      ;;
  esac
done
"#,
            spawned = spawned_marker.display(),
            prompted = prompt_marker.display(),
            mode = delete_on_method.display(),
            target = delete_target.display(),
        );
        crate::test_script::write_script(&script_path, &script);

        let cfg = AcpRunnerConfig {
            bin: Some(script_path),
            cancel_grace_secs: 1,
            ..AcpRunnerConfig::default()
        };
        let runner = AcpRunner::new(cfg, home, db.clone());
        let make_spec = |run_id: &str| RunSpec {
            run_id: run_id.to_owned(),
            title: "workdir guard test".to_owned(),
            prompt: "hello".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), "agent-board".to_owned())]),
        };

        // 1. Missing directory, empty path, and regular file must fail BEFORE invoking binary.
        let err = runner
            .spawn(&make_spec("run-missing"), &dir.path().join("nope"))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("does not exist"), "{err:#}");

        let err = runner
            .spawn(&make_spec("run-empty"), Path::new(""))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("empty"), "{err:#}");

        let not_a_dir = dir.path().join("plain-file");
        std::fs::write(&not_a_dir, "x").unwrap();
        let err = runner
            .spawn(&make_spec("run-file"), &not_a_dir)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("not a directory"), "{err:#}");
        assert!(
            !spawned_marker.exists(),
            "ACP binary must never be spawned when workdir is missing, empty, or a file"
        );

        // 2. Workdir deleted during `initialize` aborts before `session/new` and `session/prompt`.
        let wt_init = dir.path().join("wt-del-init");
        std::fs::create_dir_all(&wt_init).unwrap();
        std::fs::write(&delete_on_method, "initialize").unwrap();
        std::fs::write(&delete_target, wt_init.to_string_lossy().as_bytes()).unwrap();
        let err = runner
            .spawn(&make_spec("run-del-init"), &wt_init)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("disappeared during initialize"),
            "{err:#}"
        );
        assert!(
            !prompt_marker.exists(),
            "session/prompt must never be sent after workdir disappears during initialize"
        );

        // 3. Workdir deleted during `session/new` aborts before `session/prompt` and DB Running.
        let wt_sess = dir.path().join("wt-del-session-new");
        std::fs::create_dir_all(&wt_sess).unwrap();
        std::fs::write(&delete_on_method, "session_new").unwrap();
        std::fs::write(&delete_target, wt_sess.to_string_lossy().as_bytes()).unwrap();
        let err = runner
            .spawn(&make_spec("run-del-sess"), &wt_sess)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("disappeared before prompt launch"),
            "{err:#}"
        );
        assert!(
            !prompt_marker.exists(),
            "session/prompt must never be sent after workdir disappears during session/new"
        );
        assert!(
            db.get_local_run("run-del-sess").unwrap().is_none(),
            "local_runs must not record Running when workdir vanishes before prompt launch"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn acp_runner_waits_for_child_exit_when_send_arrives_during_stdout_eof() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let script_path = dir.path().join("mock-acp-eof-send-race.sh");
        let script = r#"#!/bin/sh
mode="$1"
eof_flag="$2"
release_flag="$3"
exited_flag="$4"
is_resumed=0
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"sessionId\":\"sess-${mode}\"}}"
      ;;
    *'"method":"session/load"'*)
      is_resumed=1
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{}}"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '%s\n' "{\"jsonrpc\":\"2.0\",\"id\":${id},\"result\":{\"stopReason\":\"end_turn\"}}"
      if [ "$is_resumed" -eq 1 ]; then
        exit 0
      fi
      # Close stdin and stdout so the supervisor hits stdout EOF while this process
      # is still alive awaiting the release gate.
      exec 0<&- 1>&-
      if [ "$mode" != "clean_exit" ]; then
        printf 'post-turn crash during eof wait\n' >&2
      fi
      printf '1' > "$eof_flag"
      waited=0
      while [ ! -f "$release_flag" ] && [ "$waited" -lt 200 ]; do
        sleep 0.01
        waited=$((waited + 1))
      done
      if [ "$mode" = "clean_exit" ]; then
        printf '0' > "$exited_flag"
        exit 0
      else
        printf '23' > "$exited_flag"
        exit 23
      fi
      ;;
  esac
done
"#;
        crate::test_script::write_script(&script_path, script);

        let wait_for_file = |path: &Path| {
            let path = path.to_path_buf();
            async move {
                for _ in 0..200 {
                    if path.exists() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                panic!("timed out waiting for {}", path.display());
            }
        };

        // 1. Clean exit 0: follow-up send() arriving during stdout-EOF wait must keep waiting
        //    for exit 0, transition to Idle, and respawn cleanly via session/load.
        {
            let eof_flag = dir.path().join("clean-eof.flag");
            let release_flag = dir.path().join("clean-release.flag");
            let exited_flag = dir.path().join("clean-exited.flag");
            let runner = AcpRunner::new(
                AcpRunnerConfig {
                    bin: Some(script_path.clone()),
                    args: vec![
                        "clean_exit".to_owned(),
                        eof_flag.display().to_string(),
                        release_flag.display().to_string(),
                        exited_flag.display().to_string(),
                    ],
                    cancel_grace_secs: 2,
                    ..AcpRunnerConfig::default()
                },
                home.clone(),
                db.clone(),
            );
            let spec = RunSpec {
                run_id: "run-eof-send-clean".to_owned(),
                title: "eof send clean".to_owned(),
                prompt: "turn 1".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::new(),
            };
            let handle = runner.spawn(&spec, dir.path()).await.unwrap();
            wait_for_file(&eof_flag).await;
            let idle = wait_for_runner_state(&runner, &handle, RunnerState::Idle).await;
            assert_eq!(idle.reason, None);
            // Allow the supervisor to observe stdout EOF and enter its child-exit wait loop.
            tokio::time::sleep(Duration::from_millis(40)).await;

            let runner_for_send = runner.clone();
            let handle_for_send = handle.clone();
            let send_task = tokio::spawn(async move {
                runner_for_send
                    .send(&handle_for_send, &SteerMessage::new("turn 2"))
                    .await
            });

            // Wait long enough for both fast-path and retry-path SendPrompt commands to reach
            // the EOF wait loop while the child is still gated on release_flag.
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert!(
                !send_task.is_finished(),
                "send() must wait for the exiting supervisor instead of failing or prematurely closing cmd_tx"
            );
            assert!(
                !exited_flag.exists(),
                "child must still be waiting on release_flag"
            );

            std::fs::write(&release_flag, "go").unwrap();
            send_task
                .await
                .unwrap()
                .expect("follow-up send() during clean stdout EOF must respawn cleanly");
            assert!(
                exited_flag.exists(),
                "child must finish exiting cleanly instead of being killed on SendPrompt"
            );

            let resumed = wait_for_runner_state(&runner, &handle, RunnerState::Idle).await;
            assert_eq!(resumed.runs, Some(2));
            assert_eq!(resumed.reason, None);
        }

        // 2. Non-zero exit 23: follow-up send() arriving during stdout-EOF wait must still
        //    observe the real non-zero exit status (not trigger `channel_closed`/`runner_dropped`)
        //    and fail with RunnerState::Failed.
        {
            let eof_flag = dir.path().join("fail-eof.flag");
            let release_flag = dir.path().join("fail-release.flag");
            let exited_flag = dir.path().join("fail-exited.flag");
            let runner = AcpRunner::new(
                AcpRunnerConfig {
                    bin: Some(script_path.clone()),
                    args: vec![
                        "fail_exit".to_owned(),
                        eof_flag.display().to_string(),
                        release_flag.display().to_string(),
                        exited_flag.display().to_string(),
                    ],
                    cancel_grace_secs: 2,
                    ..AcpRunnerConfig::default()
                },
                home.clone(),
                db.clone(),
            );
            let spec = RunSpec {
                run_id: "run-eof-send-fail".to_owned(),
                title: "eof send fail".to_owned(),
                prompt: "turn 1".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::new(),
            };
            let handle = runner.spawn(&spec, dir.path()).await.unwrap();
            wait_for_file(&eof_flag).await;
            let _ = wait_for_runner_state(&runner, &handle, RunnerState::Idle).await;
            tokio::time::sleep(Duration::from_millis(40)).await;

            let runner_for_send = runner.clone();
            let handle_for_send = handle.clone();
            let send_task = tokio::spawn(async move {
                runner_for_send
                    .send(&handle_for_send, &SteerMessage::new("turn 2"))
                    .await
            });

            tokio::time::sleep(Duration::from_millis(80)).await;
            assert!(
                !send_task.is_finished(),
                "send() must wait for the child's actual exit status before deciding to respawn"
            );

            std::fs::write(&release_flag, "go").unwrap();
            let err = send_task
                .await
                .unwrap()
                .expect_err("non-zero exit during EOF wait must mark session Failed");
            assert!(
                format!("{err:#}").contains("not runnable (state: Failed)"),
                "unexpected send() error after non-zero exit: {err:#}"
            );
            assert!(
                exited_flag.exists(),
                "child must reach exit 23 rather than being torn down by channel_closed"
            );

            let failed = runner.status(&handle).await.unwrap();
            assert_eq!(failed.state, RunnerState::Failed);
            let reason = failed.reason.as_deref().unwrap_or("");
            assert!(
                reason.contains("23") && reason.contains("post-turn crash during eof wait"),
                "unexpected failure reason: {failed:?}"
            );
        }
    }
}
