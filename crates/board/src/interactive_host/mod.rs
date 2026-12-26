//! Optional interactive agent host plugin boundary (`InteractiveHost`).
//!
//! Decouples `board watch` reconciliation, wake delivery, pause-spell interruption,
//! `daemon/device_rpc`, and `mcp_http/tools` from any concrete interactive host (such as T3
//! Code), allowing `board watch` to run with `InteractiveHost = None` (pure ACP / headless)
//! or plug in alternative interactive hosts (`t3`, `herder`, `pi`, `opencode`, `board-web`).

pub mod orca;
pub mod remote;
pub mod t3;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use board_proto::{AgentSource, Runtime, T3ListHold, Timestamp};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::config::{Config, InteractiveHostKind, ThreadModel};
use crate::runner::RunTokenUsage;
use crate::t3::{
    ListedThread, RecentMessages as T3RecentMessages, RunningBatch as T3RunningBatch, SendMode,
    ThreadInfo, UserMessage as T3UserMessage, folder_gone,
};

/// Substring present in device-RPC errors when the target device runs without an interactive
/// host plugin (`InteractiveHost = None`). Used by [`remote::RemoteInteractiveHost`] to fall
/// back cleanly to another online device in mixed pure-ACP / interactive fleets.
pub const NO_INTERACTIVE_HOST_MARKER: &str = "no interactive host";

/// Actionable device-RPC error returned when an interactive-host RPC hits a device running
/// with `InteractiveHost = None`.
pub const NO_INTERACTIVE_HOST_ERROR: &str = "no interactive host is configured on this device; enable [interactive_host] or target a device with an interactive host";

/// Feature flags reported by an [`InteractiveHost`] (`board host info`, `host.info`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostCapabilities {
    #[serde(default)]
    pub supports_steer: bool,
    #[serde(default)]
    pub supports_interrupt: bool,
    #[serde(default)]
    pub supports_pr_link: bool,
    #[serde(default)]
    pub supports_worktree_create: bool,
}

/// Capability and availability snapshot for an interactive host (`board host info`, `host.info`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostInfo {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    pub available: bool,
    #[serde(default)]
    pub capabilities: HostCapabilities,
}

/// Project registered directly in an [`InteractiveHost`] (such as an Orca repository/folder),
/// merged with `config.toml`'s `[projects]` and `[board_projects]` for `board host projects`,
/// `host.projects.list`, and project resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostProject {
    /// Stable canonical key when known (e.g. `github.com/owner/repo`), else the host's id.
    pub id: String,
    /// Human-facing display name (e.g. `orca-plugins`).
    pub name: String,
    /// Concrete local filesystem root path.
    pub path: PathBuf,
}

/// Point-in-time state of one interactive host session (such as a T3 thread).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    pub archived: bool,
    pub settled: bool,
    pub pending_requests: u64,
    pub has_open_pr: bool,
    pub has_watched_pr: bool,
    pub runtime: Runtime,
    pub worktree: Option<PathBuf>,
    pub runs: Option<u64>,
    pub busy: bool,
}

impl SessionInfo {
    /// The folder the host runs the session in: its worktree, else `project`.
    pub fn folder<'a>(&'a self, project: Option<&'a Path>) -> Option<&'a Path> {
        self.worktree.as_deref().or(project)
    }

    /// Whether the host can still run the session: not archived and its folder still exists.
    pub fn runnable(&self, project: Option<&Path>) -> bool {
        !self.archived && !self.folder(project).is_some_and(folder_gone)
    }
}

impl From<ThreadInfo> for SessionInfo {
    fn from(t: ThreadInfo) -> Self {
        Self {
            archived: t.archived,
            settled: t.settled,
            pending_requests: t.pending_requests,
            has_open_pr: t.has_open_pr,
            has_watched_pr: t.has_watched_pr,
            runtime: t.runtime,
            worktree: t.worktree,
            runs: t.runs,
            busy: t.busy,
        }
    }
}

/// Latest user messages of an interactive session (used to verify timed-out wake-up sends).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecentMessages {
    pub busy: bool,
    pub user: Vec<UserMessage>,
}

/// One user message in [`RecentMessages`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserMessage {
    pub text: String,
    pub run: Option<String>,
}

impl From<T3RecentMessages> for RecentMessages {
    fn from(r: T3RecentMessages) -> Self {
        Self {
            busy: r.busy,
            user: r.user.into_iter().map(UserMessage::from).collect(),
        }
    }
}

impl From<T3UserMessage> for UserMessage {
    fn from(m: T3UserMessage) -> Self {
        Self {
            text: m.text,
            run: m.run,
        }
    }
}

/// Active session entry returned by [`InteractiveHost::sessions_titled`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedSession {
    pub id: String,
    pub created_at: Timestamp,
    pub ran: bool,
}

impl From<ListedThread> for ListedSession {
    fn from(t: ListedThread) -> Self {
        Self {
            id: t.id,
            created_at: t.created_at,
            ran: t.ran,
        }
    }
}

/// Result of listing running sessions across a set of projects in a single operation.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunningBatch {
    pub sessions: BTreeSet<String>,
    pub unread: Vec<String>,
    pub holds: Vec<T3ListHold>,
}

impl From<T3RunningBatch> for RunningBatch {
    fn from(b: T3RunningBatch) -> Self {
        Self {
            sessions: b.threads,
            unread: b.unread,
            holds: b.holds,
        }
    }
}

/// Compact summary of one interactive session returned by
/// [`InteractiveHost::list_project_sessions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSummary {
    pub session_id: String,
    pub title: String,
    pub status: String,
    pub busy: bool,
    pub updated_at: String,
    pub settled: bool,
    pub open_prs: u64,
    pub parent_session_id: Option<String>,
    pub cwd: Option<String>,
    pub deep_link: Option<String>,
}

/// Per-project session summaries returned by [`InteractiveHost::list_all_project_sessions`].
pub type ProjectSessionsBatch = Vec<(String, PathBuf, Vec<SessionSummary>)>;

/// One unwrapped, display-ready message returned by [`InteractiveHost::read_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionMessage {
    pub role: String,
    pub text: String,
    pub run_id: Option<String>,
}

/// Detailed session snapshot returned by [`InteractiveHost::read_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionDetail {
    pub session_id: String,
    pub title: String,
    pub status: String,
    pub busy: bool,
    pub archived: bool,
    pub settled: bool,
    pub run_count: Option<u64>,
    pub runtime: Option<Runtime>,
    pub worktree: Option<String>,
    pub worktree_id: Option<String>,
    pub branch: Option<String>,
    pub updated_at: Option<String>,
    pub deep_link: Option<String>,
    pub messages: Vec<SessionMessage>,
}

/// Options for [`InteractiveHost::launch_session`].
#[derive(Debug, Clone, Default)]
pub struct LaunchOptions<'a> {
    pub title: Option<&'a str>,
    pub worktree_base: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub local: bool,
    pub model: Option<&'a ThreadModel>,
    /// Whether to reveal/focus the newly launched session in the interactive host UI
    /// (for example `--activate` on `orca worktree create` or `--focus` on `orca agent launch`).
    /// Defaults to `false` so background `launch_session` calls never hijack focus;
    /// set to `true` by `task.surface`.
    pub reveal: bool,
}

/// Object-safe boundary for an optional interactive agent host attached to `board watch`
/// (such as T3 Code, Herder, Pi, OpenCode, or board-web).
///
/// When `None`, `board watch` runs in pure ACP / headless mode with zero interactive-host
/// subprocesses, SQLite reads, or polling overhead.
pub trait InteractiveHost: Send + Sync {
    /// Short plugin identifier (e.g. `"t3"`, `"herder"`, `"pi"`, `"opencode"`).
    fn kind(&self) -> &'static str;

    /// Board [`AgentSource`] corresponding to interactive agents owned by this host.
    fn agent_source(&self) -> AgentSource;

    /// Key in `Agent.native_ids` proving the agent is backed by a host session (e.g.
    /// `"t3_thread"`), used when detecting deleted sessions during reconciliation.
    fn native_id_key(&self) -> &'static str;

    /// Feature capabilities supported by this host.
    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities::default()
    }

    /// Whether the underlying host runtime/binary is currently reachable/available.
    fn is_available(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { true })
    }

    /// Point-in-time session state, or `None` when the host does not know `session_id`.
    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>>;

    /// Sends `message` to `session_id` with delivery `mode`.
    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<()>>;

    /// Wakes `session_id` with `message` on behalf of a Layer-4 reactor (such as `board pr watch`
    /// or `usage_pace` quota-reset auto-resume).
    ///
    /// Uses `SendMode::Auto` when `urgent` is true and [`Self::capabilities`] reports
    /// `supports_steer`, otherwise `SendMode::Queue`, and invalidates any cached
    /// running-session snapshot after delivery.
    fn wake<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        urgent: bool,
    ) -> BoxFuture<'a, Result<()>> {
        let mode = if urgent && self.capabilities().supports_steer {
            SendMode::Auto
        } else {
            SendMode::Queue
        };
        Box::pin(async move {
            self.send(session_id, message, mode).await?;
            self.invalidate_running_cache();
            Ok(())
        })
    }

    /// Interrupts `session_id`'s active turn, treating idle, terminal, or unknown sessions
    /// idempotently as success.
    fn interrupt<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Latest user messages of `session_id` for wake delivery verification, or `None` when
    /// the host does not know `session_id`.
    fn recent_messages<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>>;

    /// Optional human-facing deep link for `session_id`.
    fn session_link<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async { Ok(None) })
    }

    /// Links a pull request URL to `session_id` (or its workspace) when supported.
    fn link_pr<'a>(&'a self, _session_id: &'a str, _pr_url: &'a str) -> BoxFuture<'a, Result<()>> {
        let kind = self.kind();
        Box::pin(async move {
            anyhow::bail!("interactive host `{kind}` does not support linking pull requests")
        })
    }

    /// Active sessions titled `title` in `project` (used for legacy unfinished-start adoption).
    fn sessions_titled<'a>(
        &'a self,
        _project: &'a Path,
        _title: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ListedSession>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Ids of sessions with an active run in `project`.
    fn running_sessions<'a>(&'a self, _project: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Lists running sessions across `projects` in one O(1) batch when supported.
    /// Returns `None` when only per-project [`Self::running_sessions`] is available.
    fn running_sessions_batch<'a>(
        &'a self,
        _projects: &'a [&'a Path],
    ) -> BoxFuture<'a, Option<RunningBatch>> {
        Box::pin(async { None })
    }

    /// Invalidates any cached running-session snapshot so the next check queries fresh state.
    fn invalidate_running_cache(&self) {}

    /// Whether `session_id` (or an ancestor) belongs to a host-scheduled task and must not be
    /// interrupted on board pause.
    fn is_scheduled_session(&self, _session_id: &str) -> bool {
        false
    }

    /// Best-effort read-only token usage for `session_id` overlapping `[since, until]`.
    fn read_session_token_usage<'a>(
        &'a self,
        _session_id: &'a str,
        _since: Option<Timestamp>,
        _until: Option<Timestamp>,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        Box::pin(async { None })
    }

    /// Overrides the host's local read-only state DB path (used by tests).
    fn set_state_db_path(&self, _path: Option<PathBuf>) {}

    /// Lists projects registered directly in this interactive host (such as Orca repos/folders).
    /// Defaults to an empty list for hosts without a project catalog; callers merge these with
    /// `config.toml`'s `[projects]` and `[board_projects]`.
    fn list_host_projects(&self) -> BoxFuture<'_, Result<Vec<HostProject>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Lists active sessions in `project` as normalized summaries, or `None` when the host
    /// has no project registered for `project` (used by `daemon/device_rpc`).
    fn list_project_sessions<'a>(
        &'a self,
        _project: &'a Path,
    ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
        let kind = self.kind();
        Box::pin(async move {
            anyhow::bail!("interactive host `{kind}` does not support listing project sessions")
        })
    }

    /// Lists active sessions across `projects` in one O(1) batch when supported.
    /// Returns `None` when only per-project [`Self::list_project_sessions`] is available.
    fn list_all_project_sessions<'a>(
        &'a self,
        _projects: &'a [(String, PathBuf)],
    ) -> BoxFuture<'a, Option<Result<ProjectSessionsBatch>>> {
        Box::pin(async { None })
    }

    /// Reads normalized state and latest `messages` for `session_id`, or `None` when unknown
    /// (used by `daemon/device_rpc`).
    fn read_session<'a>(
        &'a self,
        _session_id: &'a str,
        _messages: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        let kind = self.kind();
        Box::pin(async move {
            anyhow::bail!("interactive host `{kind}` does not support reading sessions")
        })
    }

    /// Launches a new interactive session in `project` with `options` and initial `prompt`,
    /// returning its session id (used by `daemon/device_rpc`).
    fn launch_session<'a>(
        &'a self,
        _project: &'a Path,
        _prompt: &'a str,
        _options: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        let kind = self.kind();
        Box::pin(async move {
            anyhow::bail!("interactive host `{kind}` does not support launching sessions")
        })
    }

    /// Delivers a remote-RPC message to `session_id`, returning `Ok(true)` when delivered or
    /// `Ok(false)` when `session_id` does not exist on this host.
    fn send_remote_message<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            self.send(session_id, message, SendMode::Queue).await?;
            Ok(true)
        })
    }

    /// Delivers a message to `session_id` using an explicit [`SendMode`], returning `Ok(true)`
    /// when delivered or `Ok(false)` when `session_id` does not exist on this host.
    fn send_remote_message_with_mode<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            match mode {
                SendMode::Queue => self.send_remote_message(session_id, message).await,
                other => {
                    self.send(session_id, message, other).await?;
                    Ok(true)
                }
            }
        })
    }

    /// Graceful shutdown hook called when `board watch` exits.
    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// No-op [`InteractiveHost`] used when `[interactive_host] kind = "none"` or no interactive
/// host plugin is attached. Reports `kind = "none"`, `available = false`, and fails session
/// operations with [`NO_INTERACTIVE_HOST_ERROR`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHost;

impl InteractiveHost for NoopHost {
    fn kind(&self) -> &'static str {
        "none"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::Acp
    }

    fn native_id_key(&self) -> &'static str {
        "none"
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities::default()
    }

    fn is_available(&self) -> BoxFuture<'_, bool> {
        Box::pin(async { false })
    }

    fn session_info<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn send<'a>(
        &'a self,
        _session_id: &'a str,
        _message: &'a str,
        _mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn interrupt<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn recent_messages<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn list_host_projects(&self) -> BoxFuture<'_, Result<Vec<HostProject>>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn list_project_sessions<'a>(
        &'a self,
        _project: &'a Path,
    ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn read_session<'a>(
        &'a self,
        _session_id: &'a str,
        _messages: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn launch_session<'a>(
        &'a self,
        _project: &'a Path,
        _prompt: &'a str,
        _options: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn send_remote_message<'a>(
        &'a self,
        _session_id: &'a str,
        _message: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }

    fn send_remote_message_with_mode<'a>(
        &'a self,
        _session_id: &'a str,
        _message: &'a str,
        _mode: SendMode,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { anyhow::bail!(NO_INTERACTIVE_HOST_ERROR) })
    }
}

/// Formats the canonical board `agent_id` (`<source>:<session_id>`) for a host session.
pub fn format_agent_id(host: &dyn InteractiveHost, session_id: &str) -> String {
    format!("{}:{session_id}", host.agent_source().as_str())
}

/// Builds a normalized [`HostInfo`] snapshot for an optional active [`InteractiveHost`] and
/// local [`Config`].
pub async fn host_info(host: Option<&dyn InteractiveHost>, config: &Config) -> HostInfo {
    let device = config.device.as_ref().map(ToString::to_string);
    match host {
        Some(h) => HostInfo {
            kind: h.kind().to_owned(),
            device,
            available: h.is_available().await,
            capabilities: h.capabilities(),
        },
        None => {
            let kind = match config.interactive_host_kind() {
                InteractiveHostKind::Auto | InteractiveHostKind::None => "none",
                other => other.as_str(),
            };
            HostInfo {
                kind: kind.to_owned(),
                device,
                available: false,
                capabilities: HostCapabilities::default(),
            }
        }
    }
}

/// Resolves the local one-shot [`InteractiveHost`] for `board host` CLI commands from `config`,
/// or `None` when `[interactive_host]` is `"none"`, an unattached adapter (`"herdr"`),
/// or `"auto"` with no installed/active host.
pub fn resolve_local_host(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    match config.interactive_host_kind() {
        InteractiveHostKind::Orca => Some(Arc::new(orca::OrcaHost::locate(config))),
        InteractiveHostKind::T3 => t3::resolve_t3_cli_host(config),
        InteractiveHostKind::Auto => {
            t3::resolve_t3_cli_host(config).or_else(|| orca::resolve_orca_cli_host(config))
        }
        InteractiveHostKind::None | InteractiveHostKind::Herdr => None,
    }
}

/// Resolves any additional locally installed/reachable [`InteractiveHost`] backends for
/// `board watch` local-session reconciliation (for example, local T3 when Orca is the
/// configured primary `[interactive_host]`, or local Orca when T3 is primary).
///
/// Always returns an empty list when `[interactive_host] kind = "none"` (explicit pure ACP /
/// headless opt-out). Any backend whose [`InteractiveHost::agent_source`] matches `primary` is
/// omitted so each `AgentSource` is reconciled by a single host instance.
pub fn resolve_secondary_hosts_for_watch(
    config: &Config,
    primary: Option<&dyn InteractiveHost>,
) -> Vec<Arc<dyn InteractiveHost>> {
    resolve_secondary_hosts_with(
        config,
        primary,
        t3::resolve_t3_reconcile_host,
        orca::resolve_orca_reconcile_host,
    )
}

fn resolve_secondary_hosts_with(
    config: &Config,
    primary: Option<&dyn InteractiveHost>,
    resolve_t3: impl Fn(&Config) -> Option<Arc<dyn InteractiveHost>>,
    resolve_orca: impl Fn(&Config) -> Option<Arc<dyn InteractiveHost>>,
) -> Vec<Arc<dyn InteractiveHost>> {
    if config.interactive_host_kind() == InteractiveHostKind::None {
        return Vec::new();
    }
    let primary_source = primary.map(InteractiveHost::agent_source);
    let mut secondary = Vec::new();
    if primary_source != Some(AgentSource::T3)
        && let Some(host) = resolve_t3(config)
    {
        secondary.push(host);
    }
    if primary_source != Some(AgentSource::Orca)
        && let Some(host) = resolve_orca(config)
    {
        secondary.push(host);
    }
    secondary
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::InteractiveHostConfig;

    struct StubHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
    }

    impl InteractiveHost for StubHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            Box::pin(async { Ok(None) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
    }

    #[test]
    fn resolve_secondary_hosts_covers_dual_host_and_none_opt_out() {
        let mk_t3 = |_: &Config| -> Option<Arc<dyn InteractiveHost>> {
            Some(Arc::new(StubHost {
                kind: "t3",
                source: AgentSource::T3,
                native_key: "t3_thread",
            }))
        };
        let mk_orca = |_: &Config| -> Option<Arc<dyn InteractiveHost>> {
            Some(Arc::new(StubHost {
                kind: "orca",
                source: AgentSource::Orca,
                native_key: "orca_session_id",
            }))
        };
        let primary_orca = StubHost {
            kind: "orca",
            source: AgentSource::Orca,
            native_key: "orca_session_id",
        };
        let primary_t3 = StubHost {
            kind: "t3",
            source: AgentSource::T3,
            native_key: "t3_thread",
        };

        // Primary = Orca -> secondary includes local T3 only (no duplicate Orca).
        let orca_cfg = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::Orca,
                ..Default::default()
            }),
            ..Config::default()
        };
        let sec = resolve_secondary_hosts_with(&orca_cfg, Some(&primary_orca), mk_t3, mk_orca);
        assert_eq!(sec.len(), 1);
        assert_eq!(sec[0].agent_source(), AgentSource::T3);

        // Primary = T3 -> secondary includes local Orca only (no duplicate T3).
        let t3_cfg = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::T3,
                ..Default::default()
            }),
            ..Config::default()
        };
        let sec = resolve_secondary_hosts_with(&t3_cfg, Some(&primary_t3), mk_t3, mk_orca);
        assert_eq!(sec.len(), 1);
        assert_eq!(sec[0].agent_source(), AgentSource::Orca);

        // Primary = None under `auto` -> any locally installed host is attached for reconciliation.
        let auto_cfg = Config::default();
        let sec = resolve_secondary_hosts_with(&auto_cfg, None, mk_t3, mk_orca);
        let sources: Vec<AgentSource> = sec.iter().map(|h| h.agent_source()).collect();
        assert_eq!(sources, vec![AgentSource::T3, AgentSource::Orca]);

        // Explicit `kind = "none"` disables secondary reconciliation hosts too.
        let none_cfg = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::None,
                ..Default::default()
            }),
            ..Config::default()
        };
        let sec = resolve_secondary_hosts_with(&none_cfg, None, mk_t3, mk_orca);
        assert!(sec.is_empty());
    }
}
