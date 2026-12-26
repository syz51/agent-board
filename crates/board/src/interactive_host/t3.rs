//! Optional T3 Code adapter implementing [`InteractiveHost`] plus the 3 read-only
//! `statev2.sqlite` projection readers moved out of `runner.rs`.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Result;
use board_proto::{AgentSource, Runtime, Timestamp};
use futures_util::future::BoxFuture;
use rusqlite::{Connection, OpenFlags};

use crate::config::{Config, InteractiveHostKind};
use crate::interactive_host::{
    HostCapabilities, InteractiveHost, LaunchOptions, ListedSession, RecentMessages, RunningBatch,
    SessionDetail, SessionInfo, SessionMessage, SessionSummary,
};
use crate::runner::{
    RunTokenUsage, find_antigravity_conversation_db, read_antigravity_conversation_token_usage,
};
use crate::t3::{self, SendMode, T3, T3Cli, T3Rpc};
use crate::t3_mcp::{self, T3Mcp};

/// Wraps any [`T3`] implementation behind [`InteractiveHost`] for daemon reconciliation,
/// wake delivery, pause-spell interrupts, and token backfill.
pub struct T3Host<T: T3 + 'static> {
    t3: Arc<T>,
    state_db_path: Mutex<Option<PathBuf>>,
}

impl<T: T3 + 'static> T3Host<T> {
    pub fn new(t3: Arc<T>) -> Self {
        Self {
            t3,
            state_db_path: Mutex::new(default_t3_state_db_path()),
        }
    }

    #[must_use]
    pub fn with_state_db_path(self, path: Option<PathBuf>) -> Self {
        *self
            .state_db_path
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = path;
        self
    }

    pub fn inner(&self) -> &Arc<T> {
        &self.t3
    }

    fn current_state_db_path(&self) -> Option<PathBuf> {
        self.state_db_path
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl<T: T3 + 'static> InteractiveHost for T3Host<T> {
    fn kind(&self) -> &'static str {
        "t3"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::T3
    }

    fn native_id_key(&self) -> &'static str {
        "t3_thread"
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities {
            supports_steer: true,
            supports_interrupt: true,
            supports_pr_link: true,
            supports_worktree_create: true,
        }
    }

    fn is_available(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move { self.t3.is_available().await })
    }

    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async move {
            Ok(self
                .t3
                .thread_info(session_id)
                .await?
                .map(SessionInfo::from))
        })
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.t3.send_with_mode(session_id, message, mode).await })
    }

    fn interrupt<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.t3.interrupt(session_id).await })
    }

    fn recent_messages<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async move {
            Ok(self
                .t3
                .recent_messages(session_id)
                .await?
                .map(RecentMessages::from))
        })
    }

    fn session_link<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move { self.t3.thread_link(session_id).await })
    }

    fn sessions_titled<'a>(
        &'a self,
        project: &'a Path,
        title: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ListedSession>>> {
        Box::pin(async move {
            Ok(self
                .t3
                .threads_titled(project, title)
                .await?
                .into_iter()
                .map(ListedSession::from)
                .collect())
        })
    }

    fn running_sessions<'a>(&'a self, project: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move { self.t3.running_threads(project).await })
    }

    fn running_sessions_batch<'a>(
        &'a self,
        projects: &'a [&'a Path],
    ) -> BoxFuture<'a, Option<RunningBatch>> {
        Box::pin(async move {
            self.t3
                .running_threads_batch(projects)
                .await
                .map(RunningBatch::from)
        })
    }

    fn invalidate_running_cache(&self) {
        self.t3.invalidate_running_cache();
    }

    fn is_scheduled_session(&self, session_id: &str) -> bool {
        self.current_state_db_path()
            .as_deref()
            .is_some_and(|db| is_t3_scheduled_thread(db, session_id))
    }

    fn read_session_token_usage<'a>(
        &'a self,
        session_id: &'a str,
        since: Option<Timestamp>,
        until: Option<Timestamp>,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        let db_path = self.current_state_db_path();
        let tid = session_id.to_owned();
        Box::pin(async move {
            let db_path = db_path?;
            tokio::task::spawn_blocking(move || {
                read_t3_thread_token_usage_window(&db_path, &tid, since, until)
            })
            .await
            .ok()
            .flatten()
        })
    }

    fn set_state_db_path(&self, path: Option<PathBuf>) {
        *self
            .state_db_path
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = path;
    }
}

/// Wraps any [`T3Rpc`] implementation (such as [`T3Mcp`] or [`T3Cli`]) behind
/// [`InteractiveHost`] with full remote device-RPC support (`list_project_sessions`,
/// `read_session`, `launch_session`, `send_remote_message`).
pub struct T3RpcHost<T: T3Rpc + 'static> {
    inner: T3Host<T>,
    on_shutdown: Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
}

impl<T: T3Rpc + 'static> T3RpcHost<T> {
    pub fn new(t3: Arc<T>) -> Self {
        Self {
            inner: T3Host::new(t3),
            on_shutdown: None,
        }
    }

    #[must_use]
    pub fn with_state_db_path(mut self, path: Option<PathBuf>) -> Self {
        self.inner = self.inner.with_state_db_path(path);
        self
    }

    pub fn inner(&self) -> &Arc<T> {
        self.inner.inner()
    }
}

impl T3RpcHost<T3Mcp> {
    /// Wraps a [`T3Mcp`] client and wires [`InteractiveHost::shutdown`] to [`T3Mcp::shutdown`].
    pub fn from_mcp(t3: T3Mcp) -> Self {
        let for_shutdown = t3.clone();
        Self {
            inner: T3Host::new(Arc::new(t3)),
            on_shutdown: Some(Arc::new(move || {
                let client = for_shutdown.clone();
                Box::pin(async move {
                    client.shutdown().await;
                })
            })),
        }
    }
}

/// Convenience helper wrapping any [`T3Rpc`] implementation as `Arc<dyn InteractiveHost>`.
pub fn rpc_host<T: T3Rpc + 'static>(t3: T) -> Arc<dyn InteractiveHost> {
    Arc::new(T3RpcHost::new(Arc::new(t3)))
}

impl<T: T3Rpc + 'static> InteractiveHost for T3RpcHost<T> {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    fn agent_source(&self) -> AgentSource {
        self.inner.agent_source()
    }

    fn native_id_key(&self) -> &'static str {
        self.inner.native_id_key()
    }

    fn capabilities(&self) -> HostCapabilities {
        self.inner.capabilities()
    }

    fn is_available(&self) -> BoxFuture<'_, bool> {
        self.inner.is_available()
    }

    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        self.inner.session_info(session_id)
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        self.inner.send(session_id, message, mode)
    }

    fn interrupt<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.inner.interrupt(session_id)
    }

    fn recent_messages<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        self.inner.recent_messages(session_id)
    }

    fn session_link<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        self.inner.session_link(session_id)
    }

    fn sessions_titled<'a>(
        &'a self,
        project: &'a Path,
        title: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ListedSession>>> {
        self.inner.sessions_titled(project, title)
    }

    fn running_sessions<'a>(&'a self, project: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        self.inner.running_sessions(project)
    }

    fn running_sessions_batch<'a>(
        &'a self,
        projects: &'a [&'a Path],
    ) -> BoxFuture<'a, Option<RunningBatch>> {
        self.inner.running_sessions_batch(projects)
    }

    fn invalidate_running_cache(&self) {
        self.inner.invalidate_running_cache();
    }

    fn is_scheduled_session(&self, session_id: &str) -> bool {
        self.inner.is_scheduled_session(session_id)
    }

    fn read_session_token_usage<'a>(
        &'a self,
        session_id: &'a str,
        since: Option<Timestamp>,
        until: Option<Timestamp>,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        self.inner
            .read_session_token_usage(session_id, since, until)
    }

    fn set_state_db_path(&self, path: Option<PathBuf>) {
        self.inner.set_state_db_path(path);
    }

    fn list_project_sessions<'a>(
        &'a self,
        project: &'a Path,
    ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
        Box::pin(async move {
            let Some(val) = self.inner.t3.list_project_threads_raw(project).await? else {
                return Ok(None);
            };
            let mut out = Vec::new();
            for item in val.as_array().into_iter().flatten() {
                let Some(id) = item["threadId"].as_str() else {
                    continue;
                };
                let status = item["status"].as_str().unwrap_or("idle").to_owned();
                let busy = t3::is_busy_status(&status);
                let updated_at = item["updatedAt"]
                    .as_str()
                    .or_else(|| item["createdAt"].as_str())
                    .unwrap_or("")
                    .to_owned();
                let title = item["title"].as_str().unwrap_or("").to_owned();
                let settled = item["settled"].as_bool() == Some(true);
                let open_prs = item["openPullRequestCount"].as_u64().unwrap_or(0);
                let parent_session_id = item["parentThreadId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let cwd = item["worktreePath"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let deep_link = item["link"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                out.push(SessionSummary {
                    session_id: id.to_owned(),
                    title,
                    status,
                    busy,
                    updated_at,
                    settled,
                    open_prs,
                    parent_session_id,
                    cwd,
                    deep_link,
                });
            }
            Ok(Some(out))
        })
    }

    fn read_session<'a>(
        &'a self,
        session_id: &'a str,
        messages: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        Box::pin(async move {
            let Some(raw) = self.inner.t3.show_thread_raw(session_id, messages).await? else {
                return Ok(None);
            };
            let thread = &raw["thread"];
            let status = thread["status"].as_str().unwrap_or("unknown").to_owned();
            let busy = t3::is_busy_status(&status) || !thread["activeRunId"].is_null();
            let title = thread["title"].as_str().unwrap_or("").to_owned();
            let messages = raw["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|m| {
                    let role = m["role"].as_str()?.to_owned();
                    let text = t3::clean_t3_message_text(m["text"].as_str()?);
                    (!text.is_empty()).then_some(SessionMessage {
                        role,
                        text,
                        run_id: m["runId"].as_str().map(str::to_owned),
                    })
                })
                .collect();
            Ok(Some(SessionDetail {
                session_id: thread["threadId"].as_str().unwrap_or(session_id).to_owned(),
                title,
                status,
                busy,
                archived: thread["archived"].as_bool() == Some(true),
                settled: thread["settled"].as_bool() == Some(true),
                run_count: thread["runCount"].as_u64(),
                runtime: Some(t3::parse_thread_info(&raw).runtime),
                worktree: thread["worktreePath"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                worktree_id: None,
                branch: thread["branch"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                updated_at: thread["updatedAt"].as_str().map(str::to_owned),
                deep_link: thread["link"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                messages,
            }))
        })
    }

    fn launch_session<'a>(
        &'a self,
        project: &'a Path,
        prompt: &'a str,
        options: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            self.inner
                .t3
                .start_thread_with_options(
                    project,
                    options.title,
                    prompt,
                    options.worktree_base,
                    options.branch,
                    options.local,
                    options.model,
                )
                .await
        })
    }

    fn send_remote_message<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        self.send_remote_message_with_mode(session_id, message, SendMode::Queue)
    }

    fn send_remote_message_with_mode<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            match self
                .inner
                .t3
                .send_with_mode(session_id, message, mode)
                .await
            {
                Ok(()) => Ok(true),
                Err(err) => {
                    let msg = format!("{err:#}");
                    if t3::is_unknown_thread(&msg, session_id) {
                        Ok(false)
                    } else {
                        Err(err)
                    }
                }
            }
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        match &self.on_shutdown {
            Some(cb) => cb(),
            None => Box::pin(async {}),
        }
    }
}

/// Decides whether `board watch` should attach the optional local T3 Code interactive host
/// plugin for `config`.
///
/// - `[interactive_host] kind = "none"`: always `false` (pure ACP / headless).
/// - `[interactive_host] kind = "t3"`: always `true`.
/// - `[interactive_host] kind = "auto"` (or omitted): `true` when T3 is explicitly
///   configured (`t3_bin` or `runners` containing `"t3"`), active (`T3CODE_CLI_PATH` /
///   `T3CODE_THREAD_ID` or live `~/.t3/server-runtime.json`), or installed (`~/.t3/bin/t3`
///   or `t3` on `PATH`); otherwise `false` so pure-ACP hosts run cleanly with
///   `InteractiveHost = None`.
pub fn should_attach_t3(config: &Config) -> bool {
    let cli_env = std::env::var_os("T3CODE_CLI_PATH");
    let thread_env = std::env::var_os("T3CODE_THREAD_ID");
    let home_dir = dirs::home_dir();
    let base_dir = t3_mcp::default_t3_base_dir();
    let path_env = std::env::var_os("PATH");
    should_attach_t3_with(
        config,
        cli_env.as_deref(),
        thread_env.as_deref(),
        home_dir.as_deref(),
        base_dir.as_deref(),
        path_env.as_deref(),
        &t3_mcp::is_process_alive,
    )
}

fn bin_on_path(path_env: Option<&OsStr>, name: &str) -> bool {
    let Some(paths) = path_env else {
        return false;
    };
    std::env::split_paths(paths).any(|dir| dir.join(name).is_file())
}

pub(crate) fn is_t3_locally_available_with(
    config: &Config,
    t3_cli_env: Option<&OsStr>,
    t3_thread_env: Option<&OsStr>,
    home_dir: Option<&Path>,
    t3_base_dir: Option<&Path>,
    path_env: Option<&OsStr>,
    pid_alive: &(dyn Fn(u32) -> bool + Send + Sync),
) -> bool {
    if config.t3_bin.is_some() || config.runners.iter().any(|r| r.trim() == "t3") {
        return true;
    }
    if t3_cli_env.is_some_and(|v| !v.is_empty()) || t3_thread_env.is_some_and(|v| !v.is_empty()) {
        return true;
    }
    if home_dir.is_some_and(|h| h.join(".t3/bin/t3").is_file()) {
        return true;
    }
    if t3_base_dir.is_some_and(|base| {
        t3_mcp::read_live_runtime_state(&t3_mcp::runtime_state_path_for(base), pid_alive).is_ok()
    }) {
        return true;
    }
    bin_on_path(path_env, "t3")
}

/// Returns `true` when T3 Code is locally configured, installed, or running on this machine,
/// regardless of which primary `[interactive_host].kind` is selected.
pub fn is_t3_locally_available(config: &Config) -> bool {
    let cli_env = std::env::var_os("T3CODE_CLI_PATH");
    let thread_env = std::env::var_os("T3CODE_THREAD_ID");
    let home_dir = dirs::home_dir();
    let base_dir = t3_mcp::default_t3_base_dir();
    let path_env = std::env::var_os("PATH");
    is_t3_locally_available_with(
        config,
        cli_env.as_deref(),
        thread_env.as_deref(),
        home_dir.as_deref(),
        base_dir.as_deref(),
        path_env.as_deref(),
        &t3_mcp::is_process_alive,
    )
}

pub(crate) fn should_attach_t3_with(
    config: &Config,
    t3_cli_env: Option<&OsStr>,
    t3_thread_env: Option<&OsStr>,
    home_dir: Option<&Path>,
    t3_base_dir: Option<&Path>,
    path_env: Option<&OsStr>,
    pid_alive: &(dyn Fn(u32) -> bool + Send + Sync),
) -> bool {
    match config.interactive_host_kind() {
        InteractiveHostKind::None | InteractiveHostKind::Orca | InteractiveHostKind::Herdr => {
            return false;
        }
        InteractiveHostKind::T3 => return true,
        InteractiveHostKind::Auto => {}
    }
    is_t3_locally_available_with(
        config,
        t3_cli_env,
        t3_thread_env,
        home_dir,
        t3_base_dir,
        path_env,
        pid_alive,
    )
}

/// Builds the optional T3 [`T3Mcp`] client and [`InteractiveHost`] pair for `board watch`
/// when [`should_attach_t3`] is true, or returns `None` for pure ACP / headless hosts.
pub fn resolve_t3_for_watch(config: &Config) -> Option<(T3Mcp, Arc<dyn InteractiveHost>)> {
    if !should_attach_t3(config) {
        return None;
    }
    let t3_cli = T3Cli::locate(config.t3_bin.as_deref());
    let bin_display = t3_cli.bin.display().to_string();
    let t3 = T3Mcp::new(t3_cli);
    tracing::info!(
        "attached T3 interactive host ({bin_display}; persistent local /mcp client with CLI fallback)"
    );
    let host: Arc<dyn InteractiveHost> = Arc::new(T3RpcHost::from_mcp(t3.clone()));
    Some((t3, host))
}

/// Builds a lazy secondary T3 [`InteractiveHost`] for `board watch` local-agent reconciliation
/// when T3 is installed or active locally while another host (such as Orca) is primary.
///
/// Performs zero subprocesses or network/MCP I/O until a local `t3:` agent actually needs
/// reconciliation. Returns `None` when `[interactive_host] kind = "none"` or T3 is absent.
pub fn resolve_t3_reconcile_host(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    if config.interactive_host_kind() == InteractiveHostKind::None
        || !is_t3_locally_available(config)
    {
        return None;
    }
    let t3_cli = T3Cli::locate(config.t3_bin.as_deref());
    let bin_display = t3_cli.bin.display().to_string();
    let t3 = T3Mcp::new(t3_cli);
    tracing::info!(
        "attached secondary T3 interactive host for local reconciliation ({bin_display}; lazy local /mcp client with CLI fallback)"
    );
    Some(Arc::new(T3RpcHost::from_mcp(t3)))
}

/// Builds a lightweight one-shot [`T3RpcHost<T3Cli>`] for `board host` CLI commands when
/// [`should_attach_t3`] is true, without spawning a persistent `/mcp` background session.
pub fn resolve_t3_cli_host(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    if !should_attach_t3(config) {
        return None;
    }
    let t3_cli = T3Cli::locate(config.t3_bin.as_deref());
    Some(Arc::new(T3RpcHost::new(Arc::new(t3_cli))))
}

// -----------------------------------------------------------------------------
// Read-only `statev2.sqlite` projection readers (moved out of `runner.rs`)
// -----------------------------------------------------------------------------

/// Default path of T3 Code's SQLite state database (`~/.t3/userdata/statev2.sqlite`).
pub fn default_t3_state_db_path() -> Option<PathBuf> {
    dirs::home_dir().map(|home| home.join(".t3").join("userdata").join("statev2.sqlite"))
}

/// Maximum ancestor hops walked when checking whether a T3 child thread descends from a
/// scheduled-task thread.
const T3_SCHEDULED_ANCESTOR_MAX_VISITS: usize = 8;

/// Strictly read-only lookup checking whether `thread_id` (or an ancestor via T3's
/// `lineage.rootThreadId`, `lineage.parentThreadId`, or `delegatedFrom.threadId`) belongs
/// to a T3 Code scheduled task in `statev2.sqlite`:
/// - a thread bound in `scheduled_tasks.thread_id` or `scheduled_tasks.pending_outcome_thread_id`,
/// - a thread containing a `user_message` turn item dispatched by a scheduled task
///   (`scheduledTaskId` in `payload_json` or `scheduled-task-message` `turn_item_id`,
///   covering `new_thread` runs as well as bound threads), or
/// - a delegated/subagent descendant whose ancestor chain matches either check.
///
/// Fails closed (`false`) if the database is absent, unreadable, or lacks those tables.
pub fn is_t3_scheduled_thread(db_path: &Path, thread_id: &str) -> bool {
    let tid = thread_id.trim();
    if tid.is_empty() || !db_path.is_file() {
        return false;
    }
    let Ok(conn) = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return false;
    };
    let _ = conn.busy_timeout(Duration::from_millis(50));
    let _ = conn.execute_batch("PRAGMA query_only = ON;");

    let mut queue = std::collections::VecDeque::from([tid.to_owned()]);
    let mut visited = std::collections::HashSet::from([tid.to_owned()]);
    let mut checks = 0usize;

    while let Some(current) = queue.pop_front() {
        checks += 1;
        if checks > T3_SCHEDULED_ANCESTOR_MAX_VISITS {
            break;
        }
        if thread_has_scheduled_origin(&conn, &current) {
            return true;
        }
        let ancestors: Option<(Option<String>, Option<String>, Option<String>)> = conn
            .prepare(
                "SELECT json_extract(payload_json, '$.lineage.rootThreadId'), \
                        json_extract(payload_json, '$.lineage.parentThreadId'), \
                        json_extract(payload_json, '$.delegatedFrom.threadId') \
                 FROM orchestration_v2_projection_threads \
                 WHERE thread_id = ?1 AND json_valid(payload_json) LIMIT 1",
            )
            .ok()
            .and_then(|mut stmt| {
                stmt.query_row([current.as_str()], |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })
                .ok()
            });
        if let Some((root, parent, delegated_from)) = ancestors {
            for next in [root, parent, delegated_from].into_iter().flatten() {
                let next = next.trim();
                if !next.is_empty() && visited.insert(next.to_owned()) {
                    queue.push_back(next.to_owned());
                }
            }
        }
    }
    false
}

fn thread_has_scheduled_origin(conn: &Connection, thread_id: &str) -> bool {
    let bound = conn
        .prepare("SELECT 1 FROM scheduled_tasks WHERE thread_id = ?1 LIMIT 1")
        .ok()
        .and_then(|mut stmt| stmt.query_row([thread_id], |_| Ok(true)).ok())
        .unwrap_or(false);
    if bound {
        return true;
    }
    let pending = conn
        .prepare("SELECT 1 FROM scheduled_tasks WHERE pending_outcome_thread_id = ?1 LIMIT 1")
        .ok()
        .and_then(|mut stmt| stmt.query_row([thread_id], |_| Ok(true)).ok())
        .unwrap_or(false);
    if pending {
        return true;
    }
    conn.prepare(
        "SELECT 1 FROM orchestration_v2_projection_turn_items \
         WHERE thread_id = ?1 AND type = 'user_message' \
           AND (turn_item_id LIKE 'turn-item:message:scheduled-task-message:%' \
                OR turn_item_id LIKE 'turn-item:message:scheduled-task-message%3A%' \
                OR (json_valid(payload_json) \
                    AND json_extract(payload_json, '$.scheduledTaskId') IS NOT NULL)) \
         LIMIT 1",
    )
    .ok()
    .and_then(|mut stmt| stmt.query_row([thread_id], |_| Ok(true)).ok())
    .unwrap_or(false)
}

/// Result of a strictly read-only lookup of a T3 thread's status in `statev2.sqlite`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum T3DbThreadLookup {
    /// The thread row exists and is not deleted.
    Found(crate::t3::ThreadInfo),
    /// The thread row exists and has `deleted_at IS NOT NULL`.
    Deleted,
    /// The database is absent/unreadable, lacks the tables, or does not contain this thread.
    Unavailable,
}

/// Strictly read-only lookup of a T3 thread's live projection status (`archived`, `worktree`,
/// `runs`, `busy`) from T3 Code's `statev2.sqlite`.
///
/// Opens strictly read-only with a short busy timeout so hooks can verify a local thread is
/// not busy in <2ms without spawning the `t3` CLI. Returns [`T3DbThreadLookup::Unavailable`]
/// if the database is absent, unreadable, lacks the projection tables, or does not contain
/// `thread_id`.
pub fn read_t3_thread_status(db_path: &Path, thread_id: &str) -> T3DbThreadLookup {
    let tid = thread_id.trim();
    if tid.is_empty() || !db_path.is_file() {
        return T3DbThreadLookup::Unavailable;
    }
    let Ok(conn) = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return T3DbThreadLookup::Unavailable;
    };
    let _ = conn.busy_timeout(Duration::from_millis(50));
    let _ = conn.execute_batch("PRAGMA query_only = ON;");

    struct ThreadRow {
        archived_at: Option<String>,
        deleted_at: Option<String>,
        provider_instance_id: Option<String>,
        default_provider: Option<String>,
        worktree_path: Option<String>,
    }

    let row = conn
        .prepare(
            "SELECT archived_at, deleted_at, provider_instance_id, default_provider, \
                    CASE WHEN json_valid(payload_json) \
                         THEN json_extract(payload_json, '$.worktreePath') END \
             FROM orchestration_v2_projection_threads \
             WHERE thread_id = ?1 LIMIT 1",
        )
        .ok()
        .and_then(|mut stmt| {
            stmt.query_row([tid], |r| {
                Ok(ThreadRow {
                    archived_at: r.get(0)?,
                    deleted_at: r.get(1)?,
                    provider_instance_id: r.get(2)?,
                    default_provider: r.get(3)?,
                    worktree_path: r.get(4)?,
                })
            })
            .ok()
        });
    let Some(ThreadRow {
        archived_at,
        deleted_at,
        provider_instance_id,
        default_provider,
        worktree_path,
    }) = row
    else {
        return T3DbThreadLookup::Unavailable;
    };
    if deleted_at.is_some() {
        return T3DbThreadLookup::Deleted;
    }
    let Some((total_runs, active_runs)): Option<(i64, i64)> = conn
        .prepare(
            "SELECT COUNT(*), \
                    COALESCE(SUM(CASE WHEN status IN ('queued','preparing','starting','running','waiting') \
                                      THEN 1 ELSE 0 END), 0) \
             FROM orchestration_v2_projection_runs \
             WHERE thread_id = ?1",
        )
        .ok()
        .and_then(|mut stmt| stmt.query_row([tid], |r| Ok((r.get(0)?, r.get(1)?))).ok())
    else {
        return T3DbThreadLookup::Unavailable;
    };
    let provider = provider_instance_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(default_provider.as_deref())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let runtime = if provider.contains("codex") {
        Runtime::Codex
    } else if provider.contains("antigravity") {
        Runtime::Antigravity
    } else if provider.contains("opencode") {
        Runtime::Opencode
    } else {
        Runtime::Claude
    };
    T3DbThreadLookup::Found(crate::t3::ThreadInfo {
        archived: archived_at.is_some(),
        settled: false,
        pending_requests: 0,
        has_open_pr: false,
        has_watched_pr: false,
        runtime,
        worktree: worktree_path.filter(|p| !p.is_empty()).map(PathBuf::from),
        runs: u64::try_from(total_runs).ok(),
        busy: active_runs > 0,
    })
}

/// Slack applied to `[since, until]` when matching T3 provider turn timestamps to a run window.
const T3_TURN_WINDOW_SLACK_SECS: i64 = 60;

/// Best-effort read-only lookup summing `turnTokenUsage.{inputTokens, cachedInputTokens,
/// outputTokens, reasoningTokens}` across all provider turns for `thread_id` in T3 Code's
/// `orchestration_v2_projection_provider_turns` table.
///
/// Opens strictly read-only with a short busy timeout so it never creates a database,
/// mutates T3 state, or blocks run completion when T3's DB is absent or locked.
pub fn read_t3_thread_token_usage(db_path: &Path, thread_id: &str) -> Option<RunTokenUsage> {
    read_t3_thread_token_usage_window(db_path, thread_id, None, None)
}

/// Like [`read_t3_thread_token_usage`], optionally scoping summed turns to those overlapping
/// `[since - 60s, until + 60s]` when the T3 projection table records `started_at` /
/// `completed_at` timestamps (preventing sequential runs on one resumed thread from
/// double-counting earlier runs). Falls back gracefully if timestamp columns are absent.
pub fn read_t3_thread_token_usage_window(
    db_path: &Path,
    thread_id: &str,
    since: Option<Timestamp>,
    until: Option<Timestamp>,
) -> Option<RunTokenUsage> {
    if thread_id.trim().is_empty() || !db_path.is_file() {
        return None;
    }
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(250));
    let _ = conn.execute_batch("PRAGMA query_only = ON;");

    let rows_data: Vec<(String, Option<String>, Option<String>)> = if since.is_some()
        || until.is_some()
    {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT payload_json, started_at, completed_at \
             FROM orchestration_v2_projection_provider_turns WHERE thread_id = ?1",
        ) {
            stmt.query_map([thread_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .ok()?
            .flatten()
            .collect()
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT payload_json FROM orchestration_v2_projection_provider_turns WHERE thread_id = ?1",
                )
                .ok()?;
            stmt.query_map([thread_id], |row| {
                Ok((row.get::<_, String>(0)?, None, None))
            })
            .ok()?
            .flatten()
            .collect()
        }
    } else {
        let mut stmt = conn
            .prepare(
                "SELECT payload_json FROM orchestration_v2_projection_provider_turns WHERE thread_id = ?1",
            )
            .ok()?;
        stmt.query_map([thread_id], |row| {
            Ok((row.get::<_, String>(0)?, None, None))
        })
        .ok()?
        .flatten()
        .collect()
    };

    let slack = chrono::TimeDelta::seconds(T3_TURN_WINDOW_SLACK_SECS);
    let mut other_total = RunTokenUsage::default();
    let mut antigravity_convs: BTreeMap<String, (RunTokenUsage, bool)> = BTreeMap::new();
    for (payload, started_at, completed_at) in rows_data {
        if since.is_some() || until.is_some() {
            let started_ts = started_at
                .as_deref()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.to_utc());
            let completed_ts = completed_at
                .as_deref()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.to_utc());
            let turn_start = started_ts.or(completed_ts);
            let turn_end = completed_ts.or(started_ts);
            if let Some(s) = since
                && turn_end.is_some_and(|e| e < s - slack)
            {
                continue;
            }
            if let Some(u) = until
                && turn_start.is_some_and(|st| st > u + slack)
            {
                continue;
            }
        }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&payload) else {
            continue;
        };
        let turn_usage = val
            .get("turnTokenUsage")
            .map(|usage| RunTokenUsage {
                tokens_in: usage
                    .get("inputTokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                cached_tokens: usage
                    .get("cachedInputTokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                tokens_out: usage
                    .get("outputTokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                reasoning_tokens: usage
                    .get("reasoningTokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
            })
            .filter(RunTokenUsage::is_non_zero);

        if let Some(conv_id) = antigravity_conv_id_from_turn_payload(&val) {
            let entry = antigravity_convs
                .entry(conv_id)
                .or_insert_with(|| (RunTokenUsage::default(), false));
            if let Some(u) = turn_usage {
                entry.0.add(u);
            } else {
                entry.1 = true;
            }
        } else if let Some(u) = turn_usage {
            other_total.add(u);
        }
    }

    let mut total = other_total;
    if !antigravity_convs.is_empty() {
        let needs_fallback = antigravity_convs.values().any(|(_, missing)| *missing);
        let search_dirs = if needs_fallback {
            t3_antigravity_conversation_dirs(db_path)
        } else {
            Vec::new()
        };
        for (conv_id, (t3_usage, missing)) in antigravity_convs {
            if missing
                && let Some(conv_db) = find_antigravity_conversation_db(&search_dirs, &conv_id)
                && let Some(db_usage) =
                    read_antigravity_conversation_token_usage(&conv_db, since, until)
            {
                total.add(db_usage);
            } else {
                total.add(t3_usage);
            }
        }
    }
    total.is_non_zero().then_some(total)
}

fn is_safe_conversation_id(conv_id: &str) -> bool {
    !conv_id.is_empty()
        && conv_id.len() <= 128
        && conv_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Extracts the Antigravity conversation UUID from a T3 provider turn's `nativeTurnRef`
/// (`{"driver":"antigravity","nativeId":"<conv_id>:turn:<n>"}`).
fn antigravity_conv_id_from_turn_payload(val: &serde_json::Value) -> Option<String> {
    let turn_ref = val.get("nativeTurnRef")?;
    if turn_ref.get("driver").and_then(serde_json::Value::as_str) != Some("antigravity") {
        return None;
    }
    let native_id = turn_ref
        .get("nativeId")
        .and_then(serde_json::Value::as_str)?;
    let conv_id = native_id.split(':').next()?;
    is_safe_conversation_id(conv_id).then(|| conv_id.to_owned())
}

/// Returns the Antigravity ACP conversation directories stored alongside a T3 Code
/// `statev2.sqlite` (`<t3_userdata>/providers/antigravity/*/antigravity-acp/conversations`).
pub fn t3_antigravity_conversation_dirs(t3_db_path: &Path) -> Vec<PathBuf> {
    let Some(userdata_dir) = t3_db_path.parent() else {
        return Vec::new();
    };
    let providers_dir = userdata_dir.join("providers").join("antigravity");
    let Ok(entries) = std::fs::read_dir(&providers_dir) else {
        return Vec::new();
    };
    let mut dirs = Vec::new();
    for entry in entries.flatten() {
        let candidate = entry.path().join("antigravity-acp").join("conversations");
        if candidate.is_dir() {
            dirs.push(candidate);
        }
    }
    dirs.sort();
    dirs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Home, InteractiveHostConfig};
    use crate::runner::{RunHandle, Runner as _, T3Runner};
    use crate::t3::{ListedThread, NewWorktree, RecentMessages, ThreadInfo};

    #[derive(Default)]
    struct StubT3;

    impl T3 for StubT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&crate::config::ThreadModel>,
        ) -> Result<String> {
            Ok("thr-stub".to_owned())
        }

        async fn send(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }

        async fn interrupt(&self, _: &str) -> Result<()> {
            Ok(())
        }

        async fn thread_info(&self, _: &str) -> Result<Option<ThreadInfo>> {
            Ok(None)
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(None)
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn should_attach_t3_respects_explicit_kind_and_auto_probes() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let base = dir.path().join("t3-base");
        let empty_path = dir.path().join("empty-bin");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&base).unwrap();
        std::fs::create_dir_all(&empty_path).unwrap();
        let dead_pid = |_: u32| false;
        let live_pid = |pid: u32| pid == 4242;

        // Zero T3 installation/config -> Auto returns false (InteractiveHost = None).
        let cfg = Config::default();
        assert!(!should_attach_t3_with(
            &cfg,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));

        // Explicit [interactive_host] kind = "t3" attaches even with zero installation.
        let force_t3 = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::T3,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(should_attach_t3_with(
            &force_t3,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));

        // Explicit t3_bin or runners = ["t3"] attaches in Auto mode.
        let with_bin = Config {
            t3_bin: Some(PathBuf::from("/opt/t3")),
            ..Default::default()
        };
        assert!(should_attach_t3_with(
            &with_bin,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));
        let with_runner = Config {
            runners: vec!["t3".into()],
            ..Default::default()
        };
        assert!(should_attach_t3_with(
            &with_runner,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));

        // Live server-runtime.json attaches in Auto mode.
        let runtime_path = t3_mcp::runtime_state_path_for(&base);
        std::fs::create_dir_all(runtime_path.parent().unwrap()).unwrap();
        std::fs::write(
            &runtime_path,
            r#"{"version":1,"pid":4242,"port":3773,"origin":"http://127.0.0.1:3773"}"#,
        )
        .unwrap();
        assert!(should_attach_t3_with(
            &cfg,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &live_pid,
        ));

        // Explicit [interactive_host] kind = "none" disables T3 even when live & installed.
        let t3_home_bin = home.join(".t3/bin/t3");
        std::fs::create_dir_all(t3_home_bin.parent().unwrap()).unwrap();
        std::fs::write(&t3_home_bin, "#!/bin/sh\n").unwrap();
        let force_none = Config {
            t3_bin: Some(t3_home_bin.clone()),
            runners: vec!["t3".into()],
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::None,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!should_attach_t3_with(
            &force_none,
            Some(OsStr::new("/usr/bin/t3")),
            Some(OsStr::new("thr-1")),
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &live_pid,
        ));

        // Installed ~/.t3/bin/t3 attaches in Auto mode even when runners = ["acp"].
        let acp_with_t3_installed = Config {
            runners: vec!["acp".into()],
            ..Default::default()
        };
        assert!(should_attach_t3_with(
            &acp_with_t3_installed,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));

        // Even when primary interactive_host is Orca, local T3 detection still sees
        // installed/running T3 so secondary reconciliation attaches it.
        let orca_primary = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::Orca,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!should_attach_t3_with(
            &orca_primary,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &live_pid,
        ));
        assert!(is_t3_locally_available_with(
            &orca_primary,
            None,
            None,
            Some(&home),
            Some(&base),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));
        assert!(!is_t3_locally_available_with(
            &orca_primary,
            None,
            None,
            Some(&dir.path().join("no-home")),
            Some(&dir.path().join("no-base")),
            Some(empty_path.as_os_str()),
            &dead_pid,
        ));
    }

    #[tokio::test]
    async fn read_t3_thread_token_usage_sums_provider_turns_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist.sqlite");
        assert_eq!(read_t3_thread_token_usage(&missing, "t-1"), None);
        assert!(!missing.exists(), "must never create missing DB file");

        let db_path = dir.path().join("statev2.sqlite");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orchestration_v2_projection_provider_turns (
                    provider_turn_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    provider_thread_id TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    run_attempt_id TEXT,
                    ordinal INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    payload_json TEXT NOT NULL
                );",
            )
            .unwrap();
            let insert = "INSERT INTO orchestration_v2_projection_provider_turns
                (provider_turn_id, thread_id, provider_thread_id, node_id, ordinal, status, payload_json)
                VALUES (?1, ?2, 'pt-1', 'n-1', ?3, 'completed', ?4)";
            conn.execute(
                insert,
                (
                    "turn-1",
                    "thread-alpha",
                    1,
                    r#"{"turnTokenUsage":{"inputTokens":20000,"cachedInputTokens":5000,"outputTokens":500,"reasoningTokens":100}}"#,
                ),
            )
            .unwrap();
            conn.execute(
                insert,
                (
                    "turn-2",
                    "thread-alpha",
                    2,
                    r#"{"turnTokenUsage":{"inputTokens":80000,"cachedInputTokens":60000,"outputTokens":1500,"reasoningTokens":400}}"#,
                ),
            )
            .unwrap();
            conn.execute(
                insert,
                ("turn-3", "thread-alpha", 3, r#"{"status":"completed"}"#),
            )
            .unwrap();
            conn.execute(
                insert,
                (
                    "turn-4",
                    "thread-other",
                    1,
                    r#"{"turnTokenUsage":{"inputTokens":999999,"cachedInputTokens":999999,"outputTokens":999,"reasoningTokens":99}}"#,
                ),
            )
            .unwrap();
        }

        let usage = read_t3_thread_token_usage(&db_path, "thread-alpha").unwrap();
        assert_eq!(
            usage,
            RunTokenUsage {
                tokens_in: 100_000,
                cached_tokens: 65_000,
                tokens_out: 2_000,
                reasoning_tokens: 500,
            }
        );
        assert!(usage.warm_cache_hit());
        assert_eq!(read_t3_thread_token_usage(&db_path, "thread-unknown"), None);

        // Verify both T3Runner and T3Host wire through to the configured DB path.
        let home = Home::at(dir.path().join("home"));
        let stub = Arc::new(StubT3);
        let runner = T3Runner::new(Arc::clone(&stub), home).with_t3_db_path(db_path.clone());
        let collected = runner
            .collect_token_usage(&RunHandle::t3("thread-alpha"))
            .await;
        assert_eq!(collected, Some(usage));

        let host = T3Host::new(stub).with_state_db_path(Some(db_path));
        assert_eq!(
            host.read_session_token_usage("thread-alpha", None, None)
                .await,
            Some(usage)
        );
    }

    #[test]
    fn read_t3_thread_token_usage_window_isolates_sequential_runs() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("statev2.sqlite");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orchestration_v2_projection_provider_turns (
                    provider_turn_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    payload_json TEXT NOT NULL
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-1', ?2, ?3, ?4)",
                (
                    "t1",
                    "2026-11-28T01:00:00Z",
                    "2026-11-28T01:05:00Z",
                    r#"{"turnTokenUsage":{"inputTokens":10000,"cachedInputTokens":6000,"outputTokens":300,"reasoningTokens":50}}"#,
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-1', ?2, ?3, ?4)",
                (
                    "t2",
                    "2026-11-28T05:00:00Z",
                    "2026-11-28T05:10:00Z",
                    r#"{"turnTokenUsage":{"inputTokens":40000,"cachedInputTokens":30000,"outputTokens":900,"reasoningTokens":200}}"#,
                ),
            )
            .unwrap();
        }
        let since: Timestamp = "2026-11-28T04:55:00Z".parse().unwrap();
        let until: Timestamp = "2026-11-28T05:15:00Z".parse().unwrap();
        let scoped =
            read_t3_thread_token_usage_window(&db_path, "thr-1", Some(since), Some(until)).unwrap();
        assert_eq!(
            scoped,
            RunTokenUsage {
                tokens_in: 40_000,
                cached_tokens: 30_000,
                tokens_out: 900,
                reasoning_tokens: 200,
            }
        );

        let orphan_until: Timestamp = "2026-11-28T05:05:00Z".parse().unwrap();
        let orphan_scoped =
            read_t3_thread_token_usage_window(&db_path, "thr-1", Some(since), Some(orphan_until))
                .unwrap();
        assert_eq!(orphan_scoped, scoped);
    }

    fn pb_varint(buf: &mut Vec<u8>, mut val: u64) {
        loop {
            let mut byte = (val & 0x7f) as u8;
            val >>= 7;
            if val != 0 {
                byte |= 0x80;
            }
            buf.push(byte);
            if val == 0 {
                break;
            }
        }
    }

    fn pb_field_varint(buf: &mut Vec<u8>, field: u32, val: u64) {
        pb_varint(buf, u64::from(field) << 3);
        pb_varint(buf, val);
    }

    fn pb_field_bytes(buf: &mut Vec<u8>, field: u32, payload: &[u8]) {
        pb_varint(buf, (u64::from(field) << 3) | 2);
        pb_varint(buf, payload.len() as u64);
        buf.extend_from_slice(payload);
    }

    fn pb_timestamp(secs: u64) -> Vec<u8> {
        let mut out = Vec::new();
        pb_field_varint(&mut out, 1, secs);
        out
    }

    fn pb_usage(
        uncached: u64,
        cached_read: u64,
        cache_write: u64,
        output: u64,
        reasoning: u64,
        key11: Option<&str>,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        if uncached > 0 {
            pb_field_varint(&mut out, 2, uncached);
        }
        if output > 0 {
            pb_field_varint(&mut out, 3, output);
        }
        if cache_write > 0 {
            pb_field_varint(&mut out, 4, cache_write);
        }
        if cached_read > 0 {
            pb_field_varint(&mut out, 5, cached_read);
        }
        if reasoning > 0 {
            pb_field_varint(&mut out, 9, reasoning);
        }
        if let Some(k) = key11 {
            pb_field_bytes(&mut out, 11, k.as_bytes());
        }
        out
    }

    fn pb_step_meta(ts_secs: u64, usage: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        pb_field_bytes(&mut out, 8, &pb_timestamp(ts_secs));
        pb_field_bytes(&mut out, 9, usage);
        out
    }

    #[test]
    fn read_t3_thread_token_usage_falls_back_to_antigravity_db_on_unavailable_turns() {
        let dir = tempfile::tempdir().unwrap();
        let userdata = dir.path().join("userdata");
        let conv_dir = userdata
            .join("providers")
            .join("antigravity")
            .join("profile-default")
            .join("antigravity-acp")
            .join("conversations");
        std::fs::create_dir_all(&conv_dir).unwrap();

        let t3_db = userdata.join("statev2.sqlite");
        let conv_id = "b01677de-c5b3-4753-8862-008b198c5969";
        let conv_db = conv_dir.join(format!("{conv_id}.db"));

        let ts1: Timestamp = "2026-12-23T00:50:00Z".parse().unwrap();
        let ts2: Timestamp = "2026-12-23T00:59:00Z".parse().unwrap();
        {
            let conn = Connection::open(&conv_db).unwrap();
            conn.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB);")
                .unwrap();
            let u1 = pb_usage(100_000, 900_000, 0, 4_000, 2_000, Some("g-1"));
            let u2 = pb_usage(120_000, 1_080_000, 0, 6_000, 3_000, Some("g-2"));
            conn.execute(
                "INSERT INTO steps (idx, metadata) VALUES (0, ?1), (1, ?2)",
                (
                    pb_step_meta(ts1.timestamp() as u64, &u1),
                    pb_step_meta(ts2.timestamp() as u64, &u2),
                ),
            )
            .unwrap();
        }

        {
            let conn = Connection::open(&t3_db).unwrap();
            conn.execute_batch(
                "CREATE TABLE orchestration_v2_projection_provider_turns (
                    provider_turn_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    payload_json TEXT NOT NULL
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-unavail', ?2, ?3, ?4)",
                (
                    "t1",
                    "2026-12-23T00:49:47Z",
                    "2026-12-23T00:57:51Z",
                    format!(
                        r#"{{"nativeTurnRef":{{"driver":"antigravity","nativeId":"{conv_id}:turn:1"}},"turnTokenUsage":{{"usageStatus":"unavailable"}}}}"#
                    ),
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-unavail', ?2, ?3, ?4)",
                (
                    "t2",
                    "2026-12-23T00:58:05Z",
                    "2026-12-23T01:06:08Z",
                    format!(
                        r#"{{"nativeTurnRef":{{"driver":"antigravity","nativeId":"{conv_id}:turn:2"}},"turnTokenUsage":{{"usageStatus":"unavailable"}}}}"#
                    ),
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-mixed', ?2, ?3, ?4)",
                (
                    "m1",
                    "2026-12-23T00:49:47Z",
                    "2026-12-23T00:57:51Z",
                    format!(
                        r#"{{"nativeTurnRef":{{"driver":"antigravity","nativeId":"{conv_id}:turn:1"}},"turnTokenUsage":{{"usageStatus":"complete","inputTokens":1000000,"cachedInputTokens":900000,"outputTokens":4000,"reasoningTokens":2000}}}}"#
                    ),
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-mixed', ?2, ?3, ?4)",
                (
                    "m2",
                    "2026-12-23T00:58:05Z",
                    "2026-12-23T01:06:08Z",
                    format!(
                        r#"{{"nativeTurnRef":{{"driver":"antigravity","nativeId":"{conv_id}:turn:2"}},"turnTokenUsage":{{"usageStatus":"unavailable"}}}}"#
                    ),
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_provider_turns
                 (provider_turn_id, thread_id, started_at, completed_at, payload_json)
                 VALUES (?1, 'thr-mixed', ?2, ?3, ?4)",
                (
                    "m3",
                    "2026-12-23T01:07:00Z",
                    "2026-12-23T01:08:00Z",
                    r#"{"nativeTurnRef":{"driver":"claude","nativeId":"sess-9:turn:1"},"turnTokenUsage":{"usageStatus":"complete","inputTokens":50000,"cachedInputTokens":30000,"outputTokens":500,"reasoningTokens":100}}"#,
                ),
            )
            .unwrap();
        }

        assert_eq!(
            read_t3_thread_token_usage(&t3_db, "thr-unavail"),
            Some(RunTokenUsage {
                tokens_in: 2_200_000,
                cached_tokens: 1_980_000,
                tokens_out: 10_000,
                reasoning_tokens: 5_000,
            })
        );
        assert_eq!(
            read_t3_thread_token_usage(&t3_db, "thr-mixed"),
            Some(RunTokenUsage {
                tokens_in: 2_250_000,
                cached_tokens: 2_010_000,
                tokens_out: 10_500,
                reasoning_tokens: 5_100,
            })
        );
    }

    #[test]
    fn is_t3_scheduled_thread_detects_bound_new_thread_and_delegated_children() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("statev2.sqlite");
        assert!(!is_t3_scheduled_thread(&db_path, "thr-any"));

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE scheduled_tasks (
                    task_id TEXT PRIMARY KEY,
                    thread_id TEXT,
                    pending_outcome_thread_id TEXT
                );
                CREATE TABLE orchestration_v2_projection_turn_items (
                    turn_item_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    type TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE orchestration_v2_projection_threads (
                    thread_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO scheduled_tasks VALUES ('sched-bound', 'thr-bound', 'thr-pending')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_turn_items VALUES (
                    'turn-item:message:scheduled-task-message%3Asched-sync%3A1796000400%3Ascheduled',
                    'thr-new-sync',
                    'user_message',
                    '{\"scheduledTaskId\":\"sched-sync\"}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_turn_items VALUES (
                    'turn-item:message:user-1',
                    'thr-interactive',
                    'user_message',
                    '{\"messageId\":\"user-1\"}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-subagent-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-new-sync\",\"parentThreadId\":\"thr-new-sync\"}}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-delegate-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-delegate-of-sync\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-new-sync\"}}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-grandchild-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-grandchild-of-sync\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-delegate-of-sync\"}}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-child-of-interactive',
                    '{\"lineage\":{\"rootThreadId\":\"thr-child-of-interactive\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-interactive\"}}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-cycle-a',
                    '{\"delegatedFrom\":{\"threadId\":\"thr-cycle-b\"}}'
                )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-cycle-b',
                    '{\"delegatedFrom\":{\"threadId\":\"thr-cycle-a\"}}'
                )",
                [],
            )
            .unwrap();
        }

        assert!(is_t3_scheduled_thread(&db_path, "thr-bound"));
        assert!(is_t3_scheduled_thread(&db_path, "thr-pending"));
        assert!(is_t3_scheduled_thread(&db_path, "thr-new-sync"));
        assert!(is_t3_scheduled_thread(&db_path, "thr-subagent-of-sync"));
        assert!(is_t3_scheduled_thread(&db_path, "thr-delegate-of-sync"));
        assert!(is_t3_scheduled_thread(&db_path, "thr-grandchild-of-sync"));
        assert!(!is_t3_scheduled_thread(&db_path, "thr-interactive"));
        assert!(!is_t3_scheduled_thread(
            &db_path,
            "thr-child-of-interactive"
        ));
        assert!(!is_t3_scheduled_thread(&db_path, "thr-cycle-a"));
        assert!(!is_t3_scheduled_thread(&db_path, "thr-missing"));
        assert!(!is_t3_scheduled_thread(&db_path, ""));

        let host = T3Host::new(Arc::new(StubT3)).with_state_db_path(Some(db_path));
        assert!(host.is_scheduled_session("thr-bound"));
        assert!(!host.is_scheduled_session("thr-interactive"));
    }

    #[test]
    fn read_t3_thread_status_reads_busy_idle_archived_deleted_and_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("statev2.sqlite");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orchestration_v2_projection_threads (
                     thread_id TEXT PRIMARY KEY,
                     default_provider TEXT NOT NULL,
                     provider_instance_id TEXT,
                     archived_at TEXT,
                     deleted_at TEXT,
                     payload_json TEXT NOT NULL
                 );
                 CREATE TABLE orchestration_v2_projection_runs (
                     run_id TEXT PRIMARY KEY,
                     thread_id TEXT NOT NULL,
                     status TEXT NOT NULL
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES \
                 ('thr-busy', 'antigravity', 'antigravity', NULL, NULL, '{\"worktreePath\":\"/tmp/wt-1\"}')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_runs VALUES ('r1', 'thr-busy', 'completed'), ('r2', 'thr-busy', 'running')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES \
                 ('thr-idle', 'claude', 'claudeAgent', NULL, NULL, '{}')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_runs VALUES ('r3', 'thr-idle', 'interrupted')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES \
                 ('thr-arch', 'codex', 'codex', '2026-12-22T12:00:00Z', NULL, '{}')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_runs VALUES ('r4', 'thr-arch', 'completed')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES \
                 ('thr-del', 'claude', NULL, NULL, '2026-12-22T12:01:00Z', '{}')",
                [],
            )
            .unwrap();
        }

        assert_eq!(
            read_t3_thread_status(&db_path, "thr-busy"),
            T3DbThreadLookup::Found(crate::t3::ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: Some(PathBuf::from("/tmp/wt-1")),
                runs: Some(2),
                busy: true,
            })
        );
        assert_eq!(
            read_t3_thread_status(&db_path, "thr-idle"),
            T3DbThreadLookup::Found(crate::t3::ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: None,
                runs: Some(1),
                busy: false,
            })
        );
        assert_eq!(
            read_t3_thread_status(&db_path, "thr-arch"),
            T3DbThreadLookup::Found(crate::t3::ThreadInfo {
                archived: true,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Codex,
                worktree: None,
                runs: Some(1),
                busy: false,
            })
        );
        assert_eq!(
            read_t3_thread_status(&db_path, "thr-del"),
            T3DbThreadLookup::Deleted
        );
        assert_eq!(
            read_t3_thread_status(&db_path, "thr-missing"),
            T3DbThreadLookup::Unavailable
        );
        assert_eq!(
            read_t3_thread_status(&dir.path().join("nope.sqlite"), "thr-idle"),
            T3DbThreadLookup::Unavailable
        );
    }
}
