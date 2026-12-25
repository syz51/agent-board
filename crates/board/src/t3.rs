//! The T3 Code commands the device daemon runs, behind a trait so tests use a fake.
//!
//! Commands (checked against `t3` v0.1.8 help):
//! - `t3 thread start --json --title <title> [--worktree <base> --branch <branch>]
//!   <project path> -` with the message on stdin; prints the new thread. With `--worktree`,
//!   T3 creates the branch from the base and checks it out in a new worktree after it
//!   created the thread, so a branch that already exists fails the thread's first run, not
//!   the command.
//! - `t3 thread send [--mode <queue|auto|steer|restart>] <thread> -` with the message on
//!   stdin; `queue` (the default) gives a busy thread the message as its next turn, while
//!   `auto` steers a running turn mid-flight when supported (falling back to default `queue`
//!   delivery on older `t3` binaries that lack `--mode`).
//! - `t3 thread interrupt --json <thread>`: interrupts the thread's active turn, treating
//!   `no_active_run`, already-terminal runs, and unknown threads idempotently as success.
//! - `t3 thread show --json --messages 1 <thread>`: the thread's state, with its own worktree
//!   (`worktreePath`, null for a thread in its project folder) and how many runs it had
//!   (`runCount`); with `--messages 0` the hooks read a thread's title, link and, for a
//!   delegated thread, its parent (`parentThreadId`); with `--messages 100` the daemon
//!   reads whether a re-brief whose send timed out reached the thread, and whether the user
//!   wrote to a coordinator lately (`messages`: `{role, text, runId}`, oldest first, with no
//!   time, and `thread.status`, the active run's state, else the latest run's, or `idle`).
//! - `t3 thread list --json --project <project path>`: the project's active (unarchived)
//!   threads.

use std::collections::BTreeSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{
    AGENT_TITLE_CHARS_MAX as TITLE_CHARS_MAX, NATIVE_ID_CHARS_MAX, Runtime, T3_LINK_PREFIX,
    Timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncWriteExt as _;

use crate::config::ThreadModel;

/// How T3 starts the message that wakes a thread for a pull request it watches
/// (`Update on pull request #7 (<url>), which T3 Code is watching for you: …`).
pub const PULL_REQUEST_UPDATE: &str = "Update on pull request";
/// How T3 starts the message when it gives up watching a pull request after repeated read
/// failures or an unavailable host.
pub const PULL_REQUEST_WATCH_STOPPED: &str = "T3 Code stopped watching pull request #";
/// How T3 starts a single delegated task completion, terminal-state or question wake
/// (`Delegated task <id> …`).
pub const DELEGATED_TASK_UPDATE: &str = "Delegated task ";
/// How T3 starts a batched delegated tasks completion wake (`Delegated tasks <ids> …`).
pub const DELEGATED_TASKS_UPDATE: &str = "Delegated tasks ";
/// Exact text of T3's background task continuation wake (`Background task completed.`).
pub const BACKGROUND_TASK_COMPLETED: &str = "Background task completed.";

const PULL_REQUEST_END_PREFIX: &str = "Pull request #";
const PULL_REQUEST_END_MARKER: &str = ", so T3 Code stopped watching it.";
const DELEGATED_TASK_MARKERS: &[&str] = &[
    " [completed]",
    " [failed]",
    " [cancelled]",
    " [interrupted]",
    " reached a terminal state",
    " asked a question and is still working.",
    " is blocked on a question and cannot continue until it is answered.",
];
const DELEGATED_TASKS_MARKER: &str = " reached terminal states.";
const RESTART_CONTINUE_CUT_SHORT: &str =
    "Continue where you left off. Your last turn was cut short,";
const RESTART_CONTINUE_RATE_LIMIT: &str =
    "Continue where you left off. Your last turn stopped because the provider hit a rate limit.";
const RESTART_BACKGROUND_CANCELLED_SERVER: &str =
    "Note: the T3 server restarted, and this background work was cancelled before it finished.";
const RESTART_BACKGROUND_CANCELLED_EXIT: &str = "Note: the agent runtime process exited, and this background work was cancelled before it finished.";

/// Unwraps T3's ACP or orchestration-instruction prompt envelope (`<t3_code_instructions>…
/// <user_request>\n<prompt>\n</user_request>`) when present at the start of `prompt`.
pub fn unwrap_t3_prompt(prompt: &str) -> &str {
    for (open, close) in [
        (
            "<t3_code_instructions>\n",
            "\n</t3_code_instructions>\n\n<user_request>\n",
        ),
        (
            "<t3_code_orchestration_instructions>",
            "</t3_code_orchestration_instructions>\n\n<user_request>\n",
        ),
    ] {
        if let Some(rest) = prompt.strip_prefix(open)
            && let Some((_, inner)) = rest.split_once(close)
        {
            return inner
                .rsplit_once("\n</user_request>")
                .map_or(inner, |(body, _)| body);
        }
    }
    prompt
}

/// Cleans a T3 thread message for compact remote display: unwraps T3 system/orchestration
/// prompt envelopes and strips trailing `<runtime_info>…</runtime_info>` boilerplate.
pub fn clean_t3_message_text(text: &str) -> String {
    let mut body = unwrap_t3_prompt(text).trim();
    if let Some((before, rest)) = body.rsplit_once("<runtime_info>")
        && rest.trim_end().ends_with("</runtime_info>")
    {
        body = before.trim();
    }
    if let Some(stripped) = body.strip_prefix("<user_request>")
        && let Some((inner, _)) = stripped.rsplit_once("</user_request>")
    {
        body = inner.trim();
    }
    body.to_owned()
}

/// Whether `status` from T3 (`thread.status`) indicates an active or queued run.
pub fn is_busy_status(status: &str) -> bool {
    BUSY_STATUSES.contains(&status)
}

/// Whether `prompt` is an automatic T3 Code notification or continuation wake rather than a
/// message typed by the user.
pub fn is_notification_prompt(prompt: &str) -> bool {
    let body = unwrap_t3_prompt(prompt);
    const PREFIXES: &[&str] = &[
        PULL_REQUEST_UPDATE,
        PULL_REQUEST_WATCH_STOPPED,
        RESTART_CONTINUE_CUT_SHORT,
        RESTART_CONTINUE_RATE_LIMIT,
        RESTART_BACKGROUND_CANCELLED_SERVER,
        RESTART_BACKGROUND_CANCELLED_EXIT,
    ];
    if PREFIXES.iter().any(|prefix| body.starts_with(prefix)) {
        return true;
    }
    if body.trim_end() == BACKGROUND_TASK_COMPLETED {
        return true;
    }
    body.lines().next().is_some_and(|line| {
        (line.starts_with(PULL_REQUEST_END_PREFIX) && line.contains(PULL_REQUEST_END_MARKER))
            || (line.starts_with(DELEGATED_TASK_UPDATE)
                && DELEGATED_TASK_MARKERS
                    .iter()
                    .any(|marker| line.contains(marker)))
            || (line.starts_with(DELEGATED_TASKS_UPDATE) && line.contains(DELEGATED_TASKS_MARKER))
    })
}

/// What the daemon needs to know about a thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadInfo {
    pub archived: bool,
    /// Whether the thread has been explicitly settled (`t3_thread_organize action="settle"`
    /// or settled in T3).
    pub settled: bool,
    /// Pending user approval / input requests on the thread (`pendingRequestCount`).
    pub pending_requests: u64,
    /// Whether the thread's snapshot reports any open or watched pull request
    /// (`openPullRequestCount > 0` or an open/watched `linkedPullRequest` / `pullRequests` entry).
    /// T3 does not refresh unwatched (`watching: false`) PR snapshots after merge, so
    /// settled-thread cleanup gates on [`Self::has_watched_pr`] instead.
    pub has_open_pr: bool,
    /// Whether the thread is actively watching a pull request (`watching: true` on
    /// `linkedPullRequest` or any `pullRequests` entry, or a legacy payload omitting `watching`
    /// with an open PR).
    pub has_watched_pr: bool,
    pub runtime: Runtime,
    /// The thread's own git worktree, for one that runs in a worktree, not its project folder.
    pub worktree: Option<PathBuf>,
    /// How many runs (turns) the thread has had, when T3 says (`runCount`).
    pub runs: Option<u64>,
    /// Whether a run of the thread is currently active or queued (`thread.status` in
    /// [`BUSY_STATUSES`] or non-null `activeRunId`).
    pub busy: bool,
}

impl ThreadInfo {
    /// The folder T3 runs the thread in: its worktree, else `project`, its project folder
    /// when the caller knows it.
    pub fn folder<'a>(&'a self, project: Option<&'a Path>) -> Option<&'a Path> {
        self.worktree.as_deref().or(project)
    }

    /// Whether T3 can run the thread: it is not archived and its [`Self::folder`] is not
    /// gone. T3 fails every run of a thread whose folder is gone, before the agent starts.
    pub fn runnable(&self, project: Option<&Path>) -> bool {
        !self.archived && !self.folder(project).is_some_and(folder_gone)
    }
}

/// Whether `folder` no longer exists. One that cannot be read for another reason, such as a
/// permission, may still be there for T3, so it does not count as gone.
pub fn folder_gone(folder: &Path) -> bool {
    std::fs::metadata(folder).is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
}

/// A thread's latest messages, as far as the daemon reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecentMessages {
    /// Whether a run is active or queued: a message sent meanwhile may wait in T3's queue,
    /// out of the messages until its run starts.
    pub busy: bool,
    /// Each user message, oldest first.
    pub user: Vec<UserMessage>,
}

/// A user message of a thread: anything sent to it, by the user, the daemon or T3.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserMessage {
    pub text: String,
    /// The run it started (`runId`), which names the message; none while it waits in T3's
    /// queue.
    pub run: Option<String>,
}

/// How many of a thread's latest messages [`T3::recent_messages`] reads: enough that a
/// re-brief stays among them for a few reconciles of a busy coordinator, few enough that
/// `t3 thread show` answers within [`crate::daemon::Timing::thread_check`].
pub const RECENT_MESSAGES: usize = 100;

/// What the hooks read about their own thread from `t3 thread show`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadFacts {
    /// The thread that delegated it, for a thread with a relationship to a parent or a
    /// `delegatedFrom` link.
    pub parent: Option<String>,
    /// Whether `parent` came from `delegatedFrom.threadId` (a cross-environment
    /// `t3_thread_launch` child), which identifies delegation even when the thread id is not
    /// `thread:delegated-task:…`.
    pub delegated_from: bool,
    /// Its title, as one line of at most [`TITLE_CHARS_MAX`] characters.
    pub title: Option<String>,
    /// Its `https://` link in the T3 app, exactly as T3 printed it.
    pub link: Option<String>,
}

/// A thread from a project's listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedThread {
    pub id: String,
    pub created_at: Timestamp,
    /// Whether it has a run or any item, so its first message reached it.
    pub ran: bool,
}

/// A new git worktree for a thread: the `branch` T3 creates from `base` and checks out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewWorktree {
    pub base: String,
    pub branch: String,
}

/// Delivery mode for `t3 thread send --mode <mode>` (`t3code` PR #82).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendMode {
    /// Start an idle thread or queue as the next turn (the default when `--mode` is omitted).
    #[default]
    Queue,
    /// Start an idle thread, steer a running turn mid-flight, or queue if unsteerable.
    Auto,
    /// Steer a running turn mid-flight (errors when the thread is idle).
    Steer,
    /// Interrupt and restart a running turn.
    Restart,
}

impl SendMode {
    /// The CLI argument passed to `t3 thread send --mode <value>`.
    pub fn as_cli_arg(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Auto => "auto",
            Self::Steer => "steer",
            Self::Restart => "restart",
        }
    }
}

/// Result of listing running threads across a set of projects in a single operation.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunningBatch {
    /// The threads with a run in progress, across the listed projects.
    pub threads: BTreeSet<String>,
    /// Projects (or T3 server error) that could not be listed; non-empty means unknown load.
    pub unread: Vec<String>,
    /// Structured `(project, error)` hold entries corresponding to [`Self::unread`].
    pub holds: Vec<board_proto::T3ListHold>,
}

impl RunningBatch {
    /// Records one project (or the T3 server batch endpoint) that T3 could not list.
    pub fn push_unread(&mut self, project: impl Into<String>, error: impl Into<String>) {
        let project = project.into();
        let error = error.into();
        self.unread.push(format!("{project} ({error})"));
        self.holds.push(board_proto::T3ListHold { project, error });
    }
}

pub trait T3: Send + Sync {
    /// Whether this T3 implementation is currently reachable/available on the host.
    fn is_available(&self) -> impl Future<Output = bool> + Send {
        async { true }
    }

    /// Starts a thread in the project containing `project`, in a new `worktree` when one is
    /// given, else in the project folder, with `model` when one is given, else the project's
    /// defaults, and returns its id.
    fn start_thread(
        &self,
        project: &Path,
        title: &str,
        message: &str,
        worktree: Option<&NewWorktree>,
        model: Option<&ThreadModel>,
    ) -> impl Future<Output = Result<String>> + Send;

    /// Sends a message to a thread using the default delivery mode ([`SendMode::Queue`]).
    fn send(&self, thread: &str, message: &str) -> impl Future<Output = Result<()>> + Send;

    /// Sends a message to a thread with an explicit delivery [`SendMode`].
    ///
    /// Implementations that do not distinguish delivery modes fall back to [`Self::send`].
    fn send_with_mode(
        &self,
        thread: &str,
        message: &str,
        _mode: SendMode,
    ) -> impl Future<Output = Result<()>> + Send {
        self.send(thread, message)
    }

    /// Interrupts a thread's active running turn (`t3 thread interrupt --json <thread>` or
    /// `t3_thread_interrupt`), treating `no_active_run`, already-terminal runs, and unknown
    /// threads idempotently as success.
    fn interrupt(&self, thread: &str) -> impl Future<Output = Result<()>> + Send;

    /// The thread's state, or `None` when T3 does not know it.
    fn thread_info(&self, thread: &str) -> impl Future<Output = Result<Option<ThreadInfo>>> + Send;

    /// The thread's [`RECENT_MESSAGES`] latest messages, or `None` when T3 does not know it.
    fn recent_messages(
        &self,
        thread: &str,
    ) -> impl Future<Output = Result<Option<RecentMessages>>> + Send;

    /// The thread's `https://` link in the T3 app, or `None` when T3 gives none or does not
    /// know the thread.
    fn thread_link(&self, thread: &str) -> impl Future<Output = Result<Option<String>>> + Send;

    /// The active threads titled `title` in the project containing `project`.
    fn threads_titled(
        &self,
        project: &Path,
        title: &str,
    ) -> impl Future<Output = Result<Vec<ListedThread>>> + Send;

    /// The ids of the threads with a run in progress in the project containing `project`,
    /// whoever started them.
    fn running_threads(&self, project: &Path) -> impl Future<Output = Result<Vec<String>>> + Send;

    /// Lists running threads across `projects` in one O(1) operation when supported, avoiding
    /// per-project fanout. Returns `None` when the implementation only supports per-project
    /// [`Self::running_threads`].
    fn running_threads_batch(
        &self,
        _projects: &[&Path],
    ) -> impl Future<Output = Option<RunningBatch>> + Send {
        async { None }
    }

    /// Invalidates any cached running-thread snapshot so the next check queries T3 fresh.
    fn invalidate_running_cache(&self) {}
}

/// Raw T3 thread operations used by the device-RPC bridge (`board watch`).
pub trait T3Rpc: T3 {
    /// Raw thread detail and latest `messages` (`{"thread": …, "messages": […]}`), or `None`
    /// when T3 does not know the thread.
    fn show_thread_raw(
        &self,
        thread: &str,
        messages: usize,
    ) -> impl Future<Output = Result<Option<Value>>> + Send;

    /// Raw array of active threads in `project`, or `None` when T3 has no project for the
    /// folder.
    fn list_project_threads_raw(
        &self,
        project: &Path,
    ) -> impl Future<Output = Result<Option<Value>>> + Send;

    /// Starts a T3 thread with optional title, worktree/branch or `--local`, and model,
    /// returning the new thread id.
    #[allow(clippy::too_many_arguments)]
    fn start_thread_with_options(
        &self,
        project: &Path,
        title: Option<&str>,
        message: &str,
        worktree_base: Option<&str>,
        branch: Option<&str>,
        local: bool,
        model: Option<&ThreadModel>,
    ) -> impl Future<Output = Result<String>> + Send;
}

impl<T: T3> T3 for Arc<T> {
    fn is_available(&self) -> impl Future<Output = bool> + Send {
        (**self).is_available()
    }

    fn start_thread(
        &self,
        project: &Path,
        title: &str,
        message: &str,
        worktree: Option<&NewWorktree>,
        model: Option<&ThreadModel>,
    ) -> impl Future<Output = Result<String>> + Send {
        (**self).start_thread(project, title, message, worktree, model)
    }

    fn send(&self, thread: &str, message: &str) -> impl Future<Output = Result<()>> + Send {
        (**self).send(thread, message)
    }

    fn send_with_mode(
        &self,
        thread: &str,
        message: &str,
        mode: SendMode,
    ) -> impl Future<Output = Result<()>> + Send {
        (**self).send_with_mode(thread, message, mode)
    }

    fn interrupt(&self, thread: &str) -> impl Future<Output = Result<()>> + Send {
        (**self).interrupt(thread)
    }

    fn thread_info(&self, thread: &str) -> impl Future<Output = Result<Option<ThreadInfo>>> + Send {
        (**self).thread_info(thread)
    }

    fn recent_messages(
        &self,
        thread: &str,
    ) -> impl Future<Output = Result<Option<RecentMessages>>> + Send {
        (**self).recent_messages(thread)
    }

    fn thread_link(&self, thread: &str) -> impl Future<Output = Result<Option<String>>> + Send {
        (**self).thread_link(thread)
    }

    fn threads_titled(
        &self,
        project: &Path,
        title: &str,
    ) -> impl Future<Output = Result<Vec<ListedThread>>> + Send {
        (**self).threads_titled(project, title)
    }

    fn running_threads(&self, project: &Path) -> impl Future<Output = Result<Vec<String>>> + Send {
        (**self).running_threads(project)
    }

    fn running_threads_batch(
        &self,
        projects: &[&Path],
    ) -> impl Future<Output = Option<RunningBatch>> + Send {
        (**self).running_threads_batch(projects)
    }

    fn invalidate_running_cache(&self) {
        (**self).invalidate_running_cache();
    }
}

impl<T: T3Rpc> T3Rpc for Arc<T> {
    fn show_thread_raw(
        &self,
        thread: &str,
        messages: usize,
    ) -> impl Future<Output = Result<Option<Value>>> + Send {
        (**self).show_thread_raw(thread, messages)
    }

    fn list_project_threads_raw(
        &self,
        project: &Path,
    ) -> impl Future<Output = Result<Option<Value>>> + Send {
        (**self).list_project_threads_raw(project)
    }

    fn start_thread_with_options(
        &self,
        project: &Path,
        title: Option<&str>,
        message: &str,
        worktree_base: Option<&str>,
        branch: Option<&str>,
        local: bool,
        model: Option<&ThreadModel>,
    ) -> impl Future<Output = Result<String>> + Send {
        (**self).start_thread_with_options(
            project,
            title,
            message,
            worktree_base,
            branch,
            local,
            model,
        )
    }
}

/// The real `t3` binary.
#[derive(Debug, Clone)]
pub struct T3Cli {
    pub bin: PathBuf,
    /// Set once `t3 thread send --mode` fails with an unrecognized-flag error, so later
    /// `SendMode::Auto` calls fall back directly to legacy `t3 thread send <thread> -`.
    mode_flag_unsupported: Arc<AtomicBool>,
}

const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// A `t3` command stopped after its time ran out. It may have done its work first, so a
/// caller does not repeat what must happen at most once.
#[derive(Debug)]
pub struct TimedOut(pub String);

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} timed out", self.0)
    }
}

impl std::error::Error for TimedOut {}

impl T3Cli {
    /// `t3` from the configuration, else `~/.t3/bin/t3` when it exists, else from `PATH`.
    pub fn locate(configured: Option<&Path>) -> Self {
        let bin = configured.map(Path::to_path_buf).unwrap_or_else(|| {
            dirs::home_dir()
                .map(|h| h.join(".t3/bin/t3"))
                .filter(|p| p.exists())
                .unwrap_or_else(|| PathBuf::from("t3"))
        });
        Self {
            bin,
            mode_flag_unsupported: Arc::new(AtomicBool::new(false)),
        }
    }

    /// What T3 says of `thread`: its parent, title and link; `None` when T3 does not know
    /// the thread.
    pub async fn thread_facts(&self, thread: &str) -> Result<Option<ThreadFacts>> {
        Ok(self
            .thread_show(thread, "0")
            .await?
            .map(|value| parse_thread_facts(&value)))
    }

    /// `t3 thread show --json --messages <messages> <thread>`, parsed; `None` when T3 does
    /// not know the thread.
    pub async fn show_thread_raw(&self, thread: &str, messages: usize) -> Result<Option<Value>> {
        self.thread_show(thread, &messages.to_string()).await
    }

    /// `t3 thread list --json --project <project>`, parsed; `None` when T3 has no project
    /// for the folder.
    pub async fn list_project_threads_raw(&self, project: &Path) -> Result<Option<Value>> {
        self.thread_list(project).await
    }

    /// Starts a T3 thread with optional title, worktree/branch or `--local`, and model,
    /// returning the new thread id.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_thread_with_options(
        &self,
        project: &Path,
        title: Option<&str>,
        message: &str,
        worktree_base: Option<&str>,
        branch: Option<&str>,
        local: bool,
        model: Option<&ThreadModel>,
    ) -> Result<String> {
        let project = project.to_string_lossy();
        let mut args = vec!["thread", "start", "--json"];
        if let Some(title) = title.map(str::trim).filter(|t| !t.is_empty()) {
            args.extend(["--title", title]);
        }
        if local {
            args.push("--local");
        } else if let Some(base) = worktree_base {
            args.extend(["--worktree", base]);
            if let Some(branch) = branch {
                args.extend(["--branch", branch]);
            }
        }
        let option_args: Vec<String> = model
            .map(|m| m.options.iter().map(|(k, v)| format!("{k}={v}")).collect())
            .unwrap_or_default();
        if let Some(ThreadModel {
            provider, model, ..
        }) = model
        {
            args.extend(["--provider", provider, "--model", model]);
            for option in &option_args {
                args.extend(["--option", option.as_str()]);
            }
        }
        args.extend([&*project, "-"]);
        let (ok, stdout, stderr) = self.run(&args, Some(message)).await?;
        if !ok {
            bail!("t3 thread start failed: {}", stderr.trim());
        }
        parse_thread_id(&stdout).context("t3 thread start printed no thread id")
    }

    /// `t3 thread show --json --messages <messages> <thread>`, parsed; `None` when T3 does
    /// not know the thread.
    async fn thread_show(&self, thread: &str, messages: &str) -> Result<Option<Value>> {
        let (ok, stdout, stderr) = self
            .run(
                &["thread", "show", "--json", "--messages", messages, thread],
                None,
            )
            .await?;
        if !ok {
            if is_unknown_thread(&stderr, thread) {
                return Ok(None);
            }
            bail!("t3 thread show failed: {}", stderr.trim());
        }
        Ok(Some(
            serde_json::from_str(&stdout).context("t3 thread show --json")?,
        ))
    }

    /// `t3 thread list --json --project <project>`, parsed; `None` when T3 has no project
    /// for the folder.
    async fn thread_list(&self, project: &Path) -> Result<Option<Value>> {
        let project = project.to_string_lossy();
        let args = ["thread", "list", "--json", "--project", &project];
        let (ok, stdout, stderr) = self.run(&args, None).await?;
        if !ok {
            if is_unknown_project(&stderr) {
                return Ok(None);
            }
            bail!("t3 thread list failed: {}", stderr.trim());
        }
        serde_json::from_str(&stdout)
            .map(Some)
            .context("t3 thread list --json")
    }

    /// Runs `t3 <args>`, feeding `stdin`, and returns (exit success, stdout, stderr).
    pub(crate) async fn run(
        &self,
        args: &[&str],
        stdin: Option<&str>,
    ) -> Result<(bool, String, String)> {
        let mut command = tokio::process::Command::new(&self.bin);
        command
            .args(args)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .with_context(|| format!("running {}", self.bin.display()))?;
        if let Some(text) = stdin {
            let mut pipe = child.stdin.take().expect("stdin is piped");
            pipe.write_all(text.as_bytes()).await?;
            drop(pipe);
        }
        let out = tokio::time::timeout(COMMAND_TIMEOUT, child.wait_with_output())
            .await
            .map_err(|_| TimedOut(format!("t3 {}", args.join(" "))))??;
        Ok((
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ))
    }
}

impl T3 for T3Cli {
    async fn is_available(&self) -> bool {
        if self.bin.components().count() > 1 {
            self.bin.is_file()
        } else {
            let name = self.bin.to_string_lossy();
            std::env::var_os("PATH").is_some_and(|paths| {
                std::env::split_paths(&paths).any(|dir| dir.join(&*name).is_file())
            })
        }
    }

    async fn start_thread(
        &self,
        project: &Path,
        title: &str,
        message: &str,
        worktree: Option<&NewWorktree>,
        model: Option<&ThreadModel>,
    ) -> Result<String> {
        self.start_thread_with_options(
            project,
            Some(title),
            message,
            worktree.map(|w| w.base.as_str()),
            worktree.map(|w| w.branch.as_str()),
            false,
            model,
        )
        .await
    }

    async fn send(&self, thread: &str, message: &str) -> Result<()> {
        let (ok, stdout, stderr) = self
            .run(&["thread", "send", thread, "-"], Some(message))
            .await?;
        if !ok {
            let detail = if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            };
            bail!("t3 thread send failed: {detail}");
        }
        Ok(())
    }

    async fn send_with_mode(&self, thread: &str, message: &str, mode: SendMode) -> Result<()> {
        if mode == SendMode::Queue {
            return self.send(thread, message).await;
        }
        if self.mode_flag_unsupported.load(Ordering::Relaxed) {
            return match mode {
                SendMode::Auto => self.send(thread, message).await,
                SendMode::Steer | SendMode::Restart => bail!(
                    "t3 thread send does not support --mode {}; upgrade t3 or use queue/auto mode",
                    mode.as_cli_arg()
                ),
                SendMode::Queue => unreachable!(),
            };
        }
        let (ok, stdout, stderr) = self
            .run(
                &["thread", "send", "--mode", mode.as_cli_arg(), thread, "-"],
                Some(message),
            )
            .await?;
        if !ok {
            if is_unsupported_send_mode_flag(&stdout, &stderr) {
                if !self.mode_flag_unsupported.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        "t3 thread send does not support --mode; falling back to default queue \
                         delivery for auto wakes until t3 is upgraded"
                    );
                }
                return match mode {
                    SendMode::Auto => self.send(thread, message).await,
                    SendMode::Steer | SendMode::Restart => bail!(
                        "t3 thread send does not support --mode {}; upgrade t3 or use queue/auto mode",
                        mode.as_cli_arg()
                    ),
                    SendMode::Queue => unreachable!(),
                };
            }
            let detail = if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            };
            bail!("t3 thread send failed: {detail}");
        }
        Ok(())
    }

    async fn interrupt(&self, thread: &str) -> Result<()> {
        let (ok, stdout, stderr) = self
            .run(&["thread", "interrupt", "--json", thread], None)
            .await?;
        if !ok {
            if is_interrupt_idempotent_error(&stdout, &stderr, thread) {
                return Ok(());
            }
            let detail = if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            };
            bail!("t3 thread interrupt failed: {detail}");
        }
        Ok(())
    }

    async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
        Ok(self
            .thread_show(thread, "1")
            .await?
            .map(|value| parse_thread_info(&value)))
    }

    async fn recent_messages(&self, thread: &str) -> Result<Option<RecentMessages>> {
        self.thread_show(thread, &RECENT_MESSAGES.to_string())
            .await?
            .map(|value| parse_recent_messages(&value))
            .transpose()
    }

    async fn thread_link(&self, thread: &str) -> Result<Option<String>> {
        Ok(self
            .thread_facts(thread)
            .await?
            .and_then(|facts| facts.link))
    }

    async fn threads_titled(&self, project: &Path, title: &str) -> Result<Vec<ListedThread>> {
        // A start in a folder without a T3 project cannot be followed: that stays an error,
        // so the caller holds the run instead of taking the thread for one never made.
        let Some(list) = self.thread_list(project).await? else {
            bail!(
                "t3 thread list failed: T3 has no project for {}",
                project.display()
            );
        };
        Ok(parse_threads_titled(&list, title))
    }

    async fn running_threads(&self, project: &Path) -> Result<Vec<String>> {
        // A folder T3 has no project for has no T3 thread: that is a count of none, not a
        // count T3 could not give. The entry may be stale all the same (a repository that
        // moved), so the log names it, once for a process.
        let Some(list) = self.thread_list(project).await? else {
            static NAMED: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());
            let mut named = NAMED.lock().unwrap_or_else(PoisonError::into_inner);
            if named.insert(project.to_owned()) {
                tracing::warn!(
                    "T3 has no project for {}, a folder of config.toml: its running threads \
                     count as none. Add the folder as a T3 project, or correct or remove the \
                     entry",
                    project.display()
                );
            }
            return Ok(Vec::new());
        };
        Ok(parse_running_threads(&list))
    }
}

impl T3Rpc for T3Cli {
    async fn show_thread_raw(&self, thread: &str, messages: usize) -> Result<Option<Value>> {
        T3Cli::show_thread_raw(self, thread, messages).await
    }

    async fn list_project_threads_raw(&self, project: &Path) -> Result<Option<Value>> {
        T3Cli::list_project_threads_raw(self, project).await
    }

    async fn start_thread_with_options(
        &self,
        project: &Path,
        title: Option<&str>,
        message: &str,
        worktree_base: Option<&str>,
        branch: Option<&str>,
        local: bool,
        model: Option<&ThreadModel>,
    ) -> Result<String> {
        T3Cli::start_thread_with_options(
            self,
            project,
            title,
            message,
            worktree_base,
            branch,
            local,
            model,
        )
        .await
    }
}

/// The thread id from `t3 thread start --json` (`{"threadId": …}` or
/// `{"thread": {"threadId": …}}`), or from its first line of plain text.
pub fn parse_thread_id(stdout: &str) -> Option<String> {
    let id = match serde_json::from_str::<Value>(stdout.trim()) {
        Ok(value) => value["threadId"]
            .as_str()
            .or_else(|| value["thread"]["threadId"].as_str())
            .or_else(|| value["id"].as_str())
            .map(str::to_owned),
        Err(_) => stdout.lines().next().map(|l| l.trim().to_owned()),
    }?;
    (!id.is_empty() && !id.contains(char::is_whitespace)).then_some(id)
}

/// The threads titled `title` in `t3 thread list --json` output: an array of `{"threadId",
/// "title", "createdAt", "latestRunId", "itemCount", …}` (archived threads are not listed).
/// A thread missing any of these fields is left out.
pub fn parse_threads_titled(value: &Value, title: &str) -> Vec<ListedThread> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["title"].as_str() == Some(title))
        .filter_map(|t| {
            let id = t["threadId"].as_str()?.to_owned();
            let created_at = t["createdAt"].as_str()?.parse::<Timestamp>().ok()?;
            let run = t.get("latestRunId")?;
            let items = t["itemCount"].as_u64()?;
            Some(ListedThread {
                id,
                created_at,
                ran: !run.is_null() || items > 0,
            })
        })
        .collect()
}

/// The ids of the threads in `t3 thread list --json` output with a run that has not ended:
/// `status` is one of [`BUSY_STATUSES`]. A run that prepares, waits in T3's queue or waits
/// for a child or a background job still holds its agent process, so it counts as one that
/// runs. A status this list does not name counts as ended.
pub fn parse_running_threads(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["relationshipToParent"].as_str() != Some("subagent"))
        .filter(|t| {
            t["status"]
                .as_str()
                .is_some_and(|s| BUSY_STATUSES.contains(&s))
        })
        .filter_map(|t| t["threadId"].as_str().map(str::to_owned))
        .collect()
}

/// Whether `t3 thread show` failed because T3 does not know the thread: older versions say
/// "not found" or "unknown thread", 0.1.8 says "Thread <id> is no longer available." T3
/// says "no longer available" of environments and connections too, so that wording counts
/// only with the thread's id.
pub fn is_unknown_thread(stderr: &str, thread: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("not found")
        || lower.contains("unknown thread")
        || lower.contains(&format!(
            "thread {} is no longer available",
            thread.to_ascii_lowercase()
        ))
}

/// Whether a `t3 thread interrupt` or `t3_thread_interrupt` failure indicates an idempotent
/// already-idle, already-terminal, or unknown-thread outcome rather than an operational error.
pub fn is_interrupt_idempotent_error(stdout: &str, stderr: &str, thread: &str) -> bool {
    let combined = format!("{stdout}\n{stderr}");
    if is_unknown_thread(&combined, thread) {
        return true;
    }
    let lower = combined.to_ascii_lowercase();
    const IDEMPOTENT_MARKERS: &[&str] = &[
        "thread_not_found",
        "no_active_run",
        "no active run",
        "no active turn",
        "no running turn",
        "run_not_active",
        "thread is idle",
        "thread has no active",
        "nothing to interrupt",
        "already_terminal",
        "already terminal",
        "run_already_terminal",
        "already ended",
        "already finished",
        "already completed",
        "already cancelled",
        "already canceled",
        "already interrupted",
        "already stopped",
        "already failed",
        "already archived",
        "is archived",
        "terminal state",
    ];
    IDEMPOTENT_MARKERS.iter().any(|m| lower.contains(m))
}

/// Whether `t3 thread send --mode …` failed because the installed `t3` binary predates the
/// `--mode` flag (`t3code` PR #82).
pub fn is_unsupported_send_mode_flag(stdout: &str, stderr: &str) -> bool {
    let combined = format!("{stdout}\n{stderr}").to_ascii_lowercase();
    combined.contains("--mode")
        && (combined.contains("unrecognized flag")
            || combined.contains("unknown flag")
            || combined.contains("unknown option")
            || combined.contains("unexpected argument"))
}

/// Whether `t3 thread list --project` failed because T3 has no project for the folder
/// (0.1.8: "No T3 Code project matches '<folder>'. Pass a project id or a path inside a
/// project."). T3 answered, so the folder has no T3 thread; any other failure leaves that
/// unknown.
pub fn is_unknown_project(stderr: &str) -> bool {
    stderr
        .to_ascii_lowercase()
        .contains("no t3 code project matches")
}

/// Reads `{"thread": {"archived": …, "settled": …, "pendingRequestCount": …, "openPullRequestCount": …, "linkedPullRequest": …, "pullRequests": …, "providerInstanceId": …, "worktreePath": …, "runCount": …}}` from
/// `t3 thread show --json`.
pub fn parse_thread_info(value: &Value) -> ThreadInfo {
    let thread = &value["thread"];
    let provider = thread["providerInstanceId"].as_str().unwrap_or_default();
    let pr_is_open = |pr: &Value| {
        pr["watching"].as_bool().unwrap_or(false)
            || pr["state"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case("open"))
    };
    let pr_is_watched = |pr: &Value| {
        pr.is_object()
            && match pr["watching"].as_bool() {
                Some(watching) => watching,
                None => pr["state"]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case("open")),
            }
    };
    let open_pr_count = thread["openPullRequestCount"]
        .as_u64()
        .is_some_and(|n| n > 0);
    let linked_pr = &thread["linkedPullRequest"];
    let pull_requests = thread["pullRequests"].as_array();
    let has_pr_details = linked_pr.as_object().is_some_and(|o| !o.is_empty())
        || pull_requests.is_some_and(|prs| {
            prs.iter()
                .any(|pr| pr.as_object().is_some_and(|o| !o.is_empty()))
        });
    let has_open_pr = open_pr_count
        || pr_is_open(linked_pr)
        || pull_requests.is_some_and(|prs| prs.iter().any(pr_is_open));
    let has_watched_pr = if has_pr_details {
        pr_is_watched(linked_pr) || pull_requests.is_some_and(|prs| prs.iter().any(pr_is_watched))
    } else {
        open_pr_count
    };
    ThreadInfo {
        archived: thread["archived"].as_bool().unwrap_or(false),
        settled: thread["settled"].as_bool().unwrap_or(false),
        pending_requests: thread["pendingRequestCount"].as_u64().unwrap_or(0),
        has_open_pr,
        has_watched_pr,
        runtime: {
            let p = provider.to_ascii_lowercase();
            if p.contains("codex") {
                Runtime::Codex
            } else if p.contains("antigravity") {
                Runtime::Antigravity
            } else if p.contains("opencode") {
                Runtime::Opencode
            } else {
                Runtime::Claude
            }
        },
        worktree: thread["worktreePath"]
            .as_str()
            .filter(|p| !p.is_empty())
            .map(PathBuf::from),
        runs: thread["runCount"].as_u64(),
        busy: thread["status"]
            .as_str()
            .is_some_and(|s| BUSY_STATUSES.contains(&s))
            || !thread["activeRunId"].is_null(),
    }
}

/// Run states in which T3 may still deliver a queued message: `thread.status` is the
/// active run's state, else the latest run's (`queued` while its queue is held).
pub const BUSY_STATUSES: [&str; 5] = ["preparing", "queued", "starting", "running", "waiting"];

/// Reads `{"thread": {"status": …, "activeRunId": …}, "messages": [{"role", "text", "runId"}]}`
/// from `t3 thread show --json`. Output without `thread.status` or the `messages` array is
/// an error, so a changed format never makes a delivered message look missing.
pub fn parse_recent_messages(value: &Value) -> Result<RecentMessages> {
    let thread = &value["thread"];
    let status = thread["status"]
        .as_str()
        .context("t3 thread show --json printed no thread.status")?;
    let messages = value["messages"]
        .as_array()
        .context("t3 thread show --json printed no messages")?;
    Ok(RecentMessages {
        busy: BUSY_STATUSES.contains(&status) || !thread["activeRunId"].is_null(),
        user: messages
            .iter()
            .filter(|m| m["role"].as_str() == Some("user"))
            .filter_map(|m| {
                Some(UserMessage {
                    text: m["text"].as_str()?.to_owned(),
                    run: m["runId"].as_str().map(str::to_owned),
                })
            })
            .collect(),
    })
}

fn non_empty_trimmed(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Reads a thread's parent and whether it came from `delegatedFrom.threadId` rather than
/// `parentThreadId`. Ignores null, empty, and self-referencing values.
fn parse_thread_parent_with_source(value: &Value) -> (Option<String>, bool) {
    let thread = &value["thread"];
    let self_id = non_empty_trimmed(&thread["threadId"]);
    let valid = |p: String| (self_id.as_deref() != Some(p.as_str())).then_some(p);
    if thread["relationshipToParent"].as_str().is_some()
        && let Some(parent) = non_empty_trimmed(&thread["parentThreadId"]).and_then(valid)
    {
        return (Some(parent), false);
    }
    if let Some(parent) = non_empty_trimmed(&thread["delegatedFrom"]["threadId"]).and_then(valid) {
        return (Some(parent), true);
    }
    (None, false)
}

/// Reads `{"thread": {"parentThreadId": …, "relationshipToParent": …}}`: the parent of a
/// thread that has a relationship to one, or `{"thread": {"delegatedFrom": {"threadId": …}}}`
/// for cross-environment `t3_thread_launch` threads.
pub fn parse_thread_parent(value: &Value) -> Option<String> {
    parse_thread_parent_with_source(value).0
}

/// Reads the parent, title and link from `t3 thread show --json`
/// (`{"thread": {"parentThreadId", "relationshipToParent", "delegatedFrom", "title", "link", …}}`).
/// A title becomes one line: control characters and runs of white space turn into one space, and
/// one longer than [`TITLE_CHARS_MAX`] is cut, ending with `…`; an empty one is left out. A
/// link is kept only when it is one `https://` URL the server takes as a native id.
pub fn parse_thread_facts(value: &Value) -> ThreadFacts {
    let thread = &value["thread"];
    let title = thread["title"]
        .as_str()
        .map(|t| {
            t.split(|c: char| c.is_whitespace() || c.is_control())
                .filter(|w| !w.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|t| !t.is_empty())
        .map(|t| {
            if t.chars().count() <= TITLE_CHARS_MAX {
                t
            } else {
                let mut cut: String = t.chars().take(TITLE_CHARS_MAX - 1).collect();
                cut.push('…');
                cut
            }
        });
    let link = thread["link"]
        .as_str()
        .filter(|l| {
            l.starts_with(T3_LINK_PREFIX)
                && l.len() > T3_LINK_PREFIX.len()
                && l.chars().count() <= NATIVE_ID_CHARS_MAX
                && !l.chars().any(|c| c.is_whitespace() || c.is_control())
        })
        .map(str::to_owned);
    let (parent, delegated_from) = parse_thread_parent_with_source(value);
    ThreadFacts {
        parent,
        delegated_from,
        title,
        link,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A `t3` that records its arguments and prints a started thread.
    #[cfg(unix)]
    fn recording_t3(dir: &Path) -> (T3Cli, PathBuf) {
        let log = dir.join("args");
        let bin = dir.join("t3");
        crate::test_script::write_script(
            &bin,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncat > /dev/null\necho '{{\"threadId\":\"t-1\"}}'\n",
                log.display()
            ),
        );
        (T3Cli::locate(Some(&bin)), log)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn threads_start_in_a_new_worktree_only_when_given_one() {
        let dir = tempfile::tempdir().unwrap();
        let (t3, log) = recording_t3(dir.path());
        let args = || std::fs::read_to_string(&log).unwrap();

        let worktree = NewWorktree {
            base: "origin/main".into(),
            branch: "coordinator/factory".into(),
        };
        let id = t3
            .start_thread(
                Path::new("/src/p"),
                "factory coordinator",
                "hi",
                Some(&worktree),
                None,
            )
            .await
            .unwrap();
        assert_eq!(id, "t-1");
        assert_eq!(
            args(),
            "thread\nstart\n--json\n--title\nfactory coordinator\n--worktree\norigin/main\n\
             --branch\ncoordinator/factory\n/src/p\n-\n"
        );

        t3.start_thread(Path::new("/src/p"), "factory coordinator", "hi", None, None)
            .await
            .unwrap();
        assert_eq!(
            args(),
            "thread\nstart\n--json\n--title\nfactory coordinator\n/src/p\n-\n"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn threads_start_on_the_configured_provider_instance_model_and_options() {
        let dir = tempfile::tempdir().unwrap();
        let (t3, log) = recording_t3(dir.path());
        let plain = ThreadModel {
            provider: "claude-agents".into(),
            model: "a-model".into(),
            options: Default::default(),
        };

        t3.start_thread(
            Path::new("/src/p"),
            "factory coordinator",
            "hi",
            None,
            Some(&plain),
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "thread\nstart\n--json\n--title\nfactory coordinator\n--provider\nclaude-agents\n\
             --model\na-model\n/src/p\n-\n"
        );

        let with_options = ThreadModel {
            provider: "antigravity".into(),
            model: "gemini-4-neon".into(),
            options: [
                ("thought_level".into(), "medium".into()),
                ("effort".into(), "low".into()),
            ]
            .into(),
        };
        t3.start_thread(
            Path::new("/src/p"),
            "verdict judge",
            "hi",
            None,
            Some(&with_options),
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "thread\nstart\n--json\n--title\nverdict judge\n--provider\nantigravity\n\
             --model\ngemini-4-neon\n--option\neffort=low\n--option\nthought_level=medium\n\
             /src/p\n-\n"
        );
    }

    #[test]
    fn thread_ids_parse_from_json_or_text() {
        assert_eq!(
            parse_thread_id(r#"{"threadId":"thread:p:1"}"#).as_deref(),
            Some("thread:p:1")
        );
        assert_eq!(
            parse_thread_id(r#"{"thread":{"threadId":"t-2","title":"x"}}"#).as_deref(),
            Some("t-2")
        );
        assert_eq!(parse_thread_id("t-3\n").as_deref(), Some("t-3"));
        assert_eq!(parse_thread_id("{}"), None);
        assert_eq!(parse_thread_id(""), None);
    }

    #[test]
    fn listed_threads_carry_their_creation_and_whether_they_ran() {
        let thread = |id: &str, title: &str, run: Value, items: u64| {
            json!({"threadId": id, "title": title, "createdAt": "2026-11-07T02:03:08.602Z",
                   "latestRunId": run, "itemCount": items, "settled": false})
        };
        let list = json!([
            thread("empty", "f coordinator", Value::Null, 0),
            thread("ran", "f coordinator", json!("run:1"), 3),
            thread("items", "f coordinator", Value::Null, 1),
            thread("other", "g coordinator", Value::Null, 0),
            {"threadId": "no-run-field", "title": "f coordinator",
             "createdAt": "2026-11-07T02:03:08.602Z", "itemCount": 0},
            {"threadId": "no-created", "title": "f coordinator", "latestRunId": null, "itemCount": 0},
        ]);
        let created_at = "2026-11-07T02:03:08.602Z".parse().unwrap();
        let listed = |id: &str, ran| ListedThread {
            id: id.into(),
            created_at,
            ran,
        };
        assert_eq!(
            parse_threads_titled(&list, "f coordinator"),
            [
                listed("empty", false),
                listed("ran", true),
                listed("items", true)
            ]
        );
        assert!(parse_threads_titled(&json!({}), "f coordinator").is_empty());
    }

    #[test]
    fn a_folder_without_a_t3_project_is_told_from_a_t3_that_cannot_answer() {
        assert!(is_unknown_project(
            "No T3 Code project matches '/projects/gone'. Pass a project id or a path inside a project."
        ));
        assert!(!is_unknown_project("connection refused"));
        assert!(!is_unknown_project("Project /projects/gone timed out"));
        assert!(!is_unknown_project(""));
    }

    #[test]
    fn running_threads_are_those_with_a_run_in_progress() {
        let value = json!([
            {"threadId": "a", "status": "running", "createdBy": "user"},
            {"threadId": "b", "status": "waiting", "createdBy": "agent"},
            {"threadId": "c", "status": "completed"},
            {"threadId": "mcp:d", "status": "running", "createdBy": "agent"},
            {"status": "running"},
            {"threadId": "e", "status": "preparing"},
            {"threadId": "f", "status": "queued"},
            {"threadId": "g", "status": "starting"},
            {"threadId": "h", "status": "interrupted"},
            {"threadId": "i", "status": "failed"},
            {"threadId": "j", "status": "cancelled"},
            {"threadId": "k", "status": "new-status"},
            {"threadId": "l"},
        ]);
        assert_eq!(
            parse_running_threads(&value),
            ["a", "b", "mcp:d", "e", "f", "g"]
        );
        assert!(parse_running_threads(&json!({"error": "x"})).is_empty());
    }

    #[test]
    fn unknown_threads_are_recognised_in_every_wording() {
        assert!(is_unknown_thread(
            "Thread mcp:X is no longer available.\n",
            "mcp:X"
        ));
        assert!(is_unknown_thread("error: thread not found", "x"));
        assert!(is_unknown_thread("Unknown thread x", "x"));
        assert!(!is_unknown_thread("connection refused", "x"));
        // A transient failure elsewhere in T3 does not make the thread unknown.
        assert!(!is_unknown_thread(
            "This environment is no longer available.",
            "x"
        ));
        assert!(!is_unknown_thread("Thread y is no longer available.", "x"));
    }

    #[test]
    fn thread_parents_come_from_the_relationship_or_delegated_from() {
        let child = json!({"thread": {
            "threadId": "thread:delegated-task:command%3Amcp%3Ac1%3Adelegate-task%3At1",
            "parentThreadId": "b8745db9-8b9a-4047-8e1d-15b7ac1b2f40",
            "relationshipToParent": "subagent",
        }});
        assert_eq!(
            parse_thread_parent(&child).as_deref(),
            Some("b8745db9-8b9a-4047-8e1d-15b7ac1b2f40")
        );
        let child_facts = parse_thread_facts(&child);
        assert_eq!(
            child_facts.parent.as_deref(),
            Some("b8745db9-8b9a-4047-8e1d-15b7ac1b2f40")
        );
        assert!(!child_facts.delegated_from);

        let top = json!({"thread": {"threadId": "t-1", "parentThreadId": null}});
        assert_eq!(parse_thread_parent(&top), None);
        let unrelated = json!({"thread": {"parentThreadId": "p", "relationshipToParent": null}});
        assert_eq!(parse_thread_parent(&unrelated), None);

        // Cross-environment `t3_thread_launch`: parentThreadId/relationshipToParent are null,
        // while `delegatedFrom.threadId` names the launching parent.
        let remote_launch = json!({"thread": {
            "threadId": "mcp:launch:abc123",
            "parentThreadId": null,
            "relationshipToParent": null,
            "delegatedFrom": {
                "environmentId": "env-origin",
                "threadId": " 6564a580-803f-4f86-81da-de9addfb7384 ",
                "title": "Parent"
            }
        }});
        assert_eq!(
            parse_thread_parent(&remote_launch).as_deref(),
            Some("6564a580-803f-4f86-81da-de9addfb7384")
        );
        let remote_facts = parse_thread_facts(&remote_launch);
        assert_eq!(
            remote_facts.parent.as_deref(),
            Some("6564a580-803f-4f86-81da-de9addfb7384")
        );
        assert!(remote_facts.delegated_from);

        // Null, blank, or self-referencing `delegatedFrom` values are ignored.
        for ignored in [
            json!({"thread": {"threadId": "t-2", "delegatedFrom": null}}),
            json!({"thread": {"threadId": "t-2", "delegatedFrom": {}}}),
            json!({"thread": {"threadId": "t-2", "delegatedFrom": {"threadId": null}}}),
            json!({"thread": {"threadId": "t-2", "delegatedFrom": {"threadId": "   "}}}),
            json!({"thread": {"threadId": "t-2", "delegatedFrom": {"threadId": "t-2"}}}),
        ] {
            assert_eq!(parse_thread_parent(&ignored), None, "{ignored}");
            assert!(!parse_thread_facts(&ignored).delegated_from, "{ignored}");
        }
    }

    #[test]
    fn thread_facts_read_the_title_and_https_link() {
        let link = "https://app.example.test/threads/env-1/thread-1";
        let facts = parse_thread_facts(&json!({"thread": {
            "threadId": "thread-1", "title": "  Fix the\tparser\n ", "link": link,
            "parentThreadId": null,
        }}));
        assert_eq!(
            facts,
            ThreadFacts {
                parent: None,
                delegated_from: false,
                title: Some("Fix the parser".into()),
                link: Some(link.into()),
            }
        );
        // Missing fields and a missing thread read as nothing.
        assert_eq!(
            parse_thread_facts(&json!({"thread": {"threadId": "t"}})),
            ThreadFacts::default()
        );
        assert_eq!(parse_thread_facts(&json!({})), ThreadFacts::default());
        // Empty titles and links that are not one https URL are left out.
        for link in [
            json!("http://app.example.test/threads/e/t"),
            json!("javascript:alert(1)"),
            json!("https://"),
            json!("https://app.example.test/a b"),
            json!(format!("https://app.example.test/{}", "x".repeat(300))),
            json!(7),
        ] {
            let facts = parse_thread_facts(&json!({"thread": {"title": " \n ", "link": link}}));
            assert_eq!(facts, ThreadFacts::default(), "{link}");
        }
        // A title the server would refuse as too long is cut.
        let long = parse_thread_facts(&json!({"thread": {"title": "y".repeat(500)}}));
        let title = long.title.unwrap();
        assert_eq!(title.chars().count(), TITLE_CHARS_MAX);
        assert!(title.ends_with('…'));
        // A delegated thread's parent comes along.
        let child = parse_thread_facts(&json!({"thread": {
            "title": "Child", "parentThreadId": "parent-1", "relationshipToParent": "subagent",
        }}));
        assert_eq!(child.parent.as_deref(), Some("parent-1"));
    }

    #[test]
    fn thread_info_reads_archived_provider_worktree_and_runs() {
        let info = parse_thread_info(&json!({"thread": {
            "archived": true, "providerInstanceId": "codex", "worktreePath": "/w/factory",
            "runCount": 543, "status": "running",
        }}));
        assert_eq!(
            info,
            ThreadInfo {
                archived: true,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Codex,
                worktree: Some(PathBuf::from("/w/factory")),
                runs: Some(543),
                busy: true,
            }
        );
        let info = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "claudeAgent", "worktreePath": null, "status": "idle",
        }}));
        assert_eq!(
            info,
            ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: None,
                runs: None,
                busy: false,
            }
        );
        // Settled Antigravity thread with a merged unwatched PR and no pending requests.
        let settled = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "status": "completed",
            "activeRunId": null,
            "runCount": 4,
            "archived": false,
            "settled": true,
            "pendingRequestCount": 0,
            "pullRequests": [{ "state": "merged", "watching": false }],
        }}));
        assert_eq!(
            settled,
            ThreadInfo {
                archived: false,
                settled: true,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(4),
                busy: false,
            }
        );
        // Unwatched stale open PR snapshots (with or without stale openPullRequestCount) still
        // register has_open_pr but do NOT register has_watched_pr.
        let stale_unwatched = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "pendingRequestCount": 2,
            "openPullRequestCount": 1,
            "pullRequests": [{ "number": 525, "state": "open", "watching": false }],
        }}));
        assert!(stale_unwatched.settled);
        assert_eq!(stale_unwatched.pending_requests, 2);
        assert!(stale_unwatched.has_open_pr);
        assert!(!stale_unwatched.has_watched_pr);

        let linked_unwatched = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "openPullRequestCount": 1,
            "linkedPullRequest": { "state": "OPEN", "watching": false },
        }}));
        assert!(linked_unwatched.has_open_pr);
        assert!(!linked_unwatched.has_watched_pr);

        // Actively watched PRs (even in draft state, or mixed with unwatched PRs) register
        // both has_open_pr and has_watched_pr.
        let watched_pr = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "pullRequests": [
                { "state": "open", "watching": false },
                { "state": "draft", "watching": true },
            ],
        }}));
        assert!(watched_pr.has_open_pr);
        assert!(watched_pr.has_watched_pr);

        let linked_watched = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "linkedPullRequest": { "state": "open", "watching": true },
        }}));
        assert!(linked_watched.has_open_pr);
        assert!(linked_watched.has_watched_pr);

        // Legacy payloads omitting `watching` preserve the guard when an open PR is reported.
        let count_only = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "openPullRequestCount": 1,
        }}));
        assert!(count_only.has_open_pr);
        assert!(count_only.has_watched_pr);

        let legacy_open = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "pullRequests": [{ "state": "open" }],
        }}));
        assert!(legacy_open.has_open_pr);
        assert!(legacy_open.has_watched_pr);

        let legacy_linked_open = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "linkedPullRequest": { "state": "OPEN" },
        }}));
        assert!(legacy_linked_open.has_open_pr);
        assert!(legacy_linked_open.has_watched_pr);

        let legacy_merged = parse_thread_info(&json!({"thread": {
            "providerInstanceId": "antigravity",
            "settled": true,
            "pullRequests": [{ "state": "merged" }],
        }}));
        assert!(!legacy_merged.has_open_pr);
        assert!(!legacy_merged.has_watched_pr);
    }

    #[test]
    fn a_thread_is_runnable_only_while_its_folder_exists() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("gone");
        let info = |archived, worktree: Option<&Path>| ThreadInfo {
            archived,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Claude,
            worktree: worktree.map(Path::to_path_buf),
            runs: None,
            busy: false,
        };
        // In its project folder: that folder decides, when known.
        assert!(info(false, None).runnable(None));
        assert!(info(false, None).runnable(Some(dir.path())));
        assert!(!info(false, None).runnable(Some(&gone)));
        // In its own worktree: the worktree decides, whatever the project folder.
        assert!(info(false, Some(dir.path())).runnable(Some(&gone)));
        assert!(!info(false, Some(&gone)).runnable(Some(dir.path())));
        assert!(!info(false, Some(&gone)).runnable(None));
        // Archived: never.
        assert!(!info(true, None).runnable(Some(dir.path())));
    }

    #[cfg(unix)]
    #[test]
    fn a_folder_that_cannot_be_read_is_not_gone() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let locked = dir.path().join("locked");
        let inside = locked.join("project");
        std::fs::create_dir_all(&inside).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        // stat fails with a permission error, not NotFound.
        let gone = folder_gone(&inside);
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(!gone);
        assert!(folder_gone(&dir.path().join("gone")));
    }

    #[test]
    fn recent_messages_read_the_user_texts_and_whether_a_run_may_take_a_message() {
        let recent = parse_recent_messages(&json!({
            "thread": {"status": "running", "activeRunId": "run:1"},
            "messages": [
                {"role": "user", "runId": "run:0", "text": "first"},
                {"role": "assistant", "runId": "run:0", "text": "reply"},
                {"role": "user", "runId": "run:1"},
                {"role": "user", "runId": null, "text": "second"},
            ],
        }))
        .unwrap();
        assert_eq!(
            recent,
            RecentMessages {
                busy: true,
                user: vec![
                    UserMessage {
                        text: "first".to_owned(),
                        run: Some("run:0".to_owned()),
                    },
                    UserMessage {
                        text: "second".to_owned(),
                        run: None,
                    },
                ],
            }
        );
        // A queued or waiting run has no active run id, but may still take a message.
        for status in ["queued", "waiting", "preparing", "starting"] {
            let value = json!({"thread": {"status": status, "activeRunId": null}, "messages": []});
            assert!(parse_recent_messages(&value).unwrap().busy, "{status}");
        }
        for status in ["idle", "completed", "failed", "interrupted", "cancelled"] {
            let value = json!({"thread": {"status": status, "activeRunId": null}, "messages": []});
            assert_eq!(
                parse_recent_messages(&value).unwrap(),
                RecentMessages::default(),
                "{status}"
            );
        }
        // Another format is an error, never an empty thread.
        assert!(parse_recent_messages(&json!({"thread": {"status": "idle"}})).is_err());
        assert!(parse_recent_messages(&json!({"messages": []})).is_err());
    }

    #[test]
    fn notification_prompts_match_t3_wakes_and_ignore_user_messages() {
        for prompt in [
            "Update on pull request #7 (https://example.com/pull/7), which T3 Code is watching for you:\n- Checks passed",
            "Pull request #7 (https://example.com/pull/7) was merged into main as abc1234, so T3 Code stopped watching it.",
            "Pull request #7 (https://example.com/pull/7) was closed without merging, so T3 Code stopped watching it. If it is reopened, call watch_pull_request to watch it again.",
            "T3 Code stopped watching pull request #7 (https://example.com/pull/7) because it failed to read it from the host 5 times in a row.",
            "Delegated task node:delegated-task:1 (Fix bug) in child thread thread:delegated-task:1 [completed]:\ndone",
            "Delegated task task-1 reached a terminal state. Use task_status with taskId task-1 to read the result.",
            "Delegated task task-1 asked a question and is still working. Read it with t3_pending_request",
            "Delegated task task-1 is blocked on a question and cannot continue until it is answered.",
            "Delegated tasks task-1, task-2 reached terminal states. Use task_status with each taskId to read the results.",
            "Background task completed.",
            "Continue where you left off. Your last turn was cut short, so a command or other action it started may have finished or may still be running.",
            "Continue where you left off. Your last turn stopped because the provider hit a rate limit. Before you repeat an action that changes state, confirm it did not already take effect.",
            "Note: the T3 server restarted, and this background work was cancelled before it finished. It will not report back on its own",
            "Note: the agent runtime process exited, and this background work was cancelled before it finished. It will not report back on its own",
            "<t3_code_instructions>\n## T3 Code interaction mode: Default\n</t3_code_instructions>\n\n<user_request>\nDelegated task task-1 [completed]:\nok\n</user_request>",
            "<t3_code_orchestration_instructions>rules</t3_code_orchestration_instructions>\n\n<user_request>\nBackground task completed.\n</user_request><runtime_info>info</runtime_info>",
        ] {
            assert!(is_notification_prompt(prompt), "expected match: {prompt:?}");
        }

        for prompt in [
            "",
            "fix the typo anyway",
            "check PR 7",
            "Pull request #7 needs a rebase before merging",
            "Check the delegated task status",
            "Delegated task 123 failed, please check why",
            "Delegated tasks",
            "Delegated tasks are stuck on CI",
            "Background task completed, please verify the output",
            "Continue where you left off.",
            "Note: please check the logs",
            "<t3_code_instructions>\n## T3 Code interaction mode: Default\n</t3_code_instructions>\n\n<user_request>\nfix the typo anyway\n</user_request>",
            "Please handle:\nDelegated task task-1 [completed]:\nok",
        ] {
            assert!(
                !is_notification_prompt(prompt),
                "unexpected match: {prompt:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn send_with_mode_passes_flag_and_omits_it_for_default_queue() {
        let dir = tempfile::tempdir().unwrap();
        let (t3, log) = recording_t3(dir.path());
        let args = || std::fs::read_to_string(&log).unwrap();

        t3.send_with_mode("t-1", "hi", SendMode::Queue)
            .await
            .unwrap();
        assert_eq!(args(), "thread\nsend\nt-1\n-\n");

        for (mode, flag) in [
            (SendMode::Auto, "auto"),
            (SendMode::Steer, "steer"),
            (SendMode::Restart, "restart"),
        ] {
            t3.send_with_mode("t-1", "hi", mode).await.unwrap();
            assert_eq!(args(), format!("thread\nsend\n--mode\n{flag}\nt-1\n-\n"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn send_with_mode_auto_falls_back_when_t3_lacks_mode_flag() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls");
        let bin = dir.path().join("t3");
        crate::test_script::write_script(
            &bin,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\ncat > /dev/null\n\
                 case \"$*\" in\n\
                   *--mode*) echo 'ERROR\n  Unrecognized flag: --mode in command t3 thread send' >&2; exit 1 ;;\n\
                   *) echo 'Sent.' ;;\n\
                 esac\n",
                log.display()
            ),
        );
        let t3 = T3Cli::locate(Some(&bin));

        // First auto send probes --mode, sees Unrecognized flag, and falls back to queue.
        t3.send_with_mode("t-1", "urgent", SendMode::Auto)
            .await
            .unwrap();
        // Second auto send uses the cached fallback directly without probing --mode again.
        t3.send_with_mode("t-2", "urgent 2", SendMode::Auto)
            .await
            .unwrap();
        // Explicit steer/restart does not silently downgrade to queue on an older t3 binary.
        let err = t3
            .send_with_mode("t-1", "steer only", SendMode::Steer)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("--mode steer"), "{err:#}");

        let recorded = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            recorded.lines().collect::<Vec<_>>(),
            [
                "thread send --mode auto t-1 -",
                "thread send t-1 -",
                "thread send t-2 -",
            ]
        );
    }

    #[test]
    fn unsupported_send_mode_flag_matches_cli_errors_only() {
        assert!(is_unsupported_send_mode_flag(
            "",
            "ERROR\n  Unrecognized flag: --mode in command t3 thread send\n"
        ));
        assert!(is_unsupported_send_mode_flag("Unknown option: --mode", ""));
        assert!(is_unsupported_send_mode_flag(
            "",
            "error: unexpected argument '--mode' found"
        ));
        assert!(!is_unsupported_send_mode_flag("", "Thread t-1 is archived"));
        assert!(!is_unsupported_send_mode_flag(
            "",
            "Invalid value for --mode: bogus"
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn interrupt_calls_t3_thread_interrupt_and_handles_idempotent_and_cli_errors() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls");
        let bin = dir.path().join("t3");
        crate::test_script::write_script(
            &bin,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n\
                 case \"$*\" in\n\
                   *t-ok*) echo '{{\"status\":\"interrupted\",\"threadId\":\"t-ok\"}}'; exit 0 ;;\n\
                   *t-idle*) echo '{{\"error\":{{\"code\":\"no_active_run\",\"message\":\"no active run\"}}}}' >&2; exit 1 ;;\n\
                   *t-terminal*) echo 'Run is already_terminal' >&2; exit 1 ;;\n\
                   *t-unknown*) echo 'Thread t-unknown was not found.' >&2; exit 1 ;;\n\
                   *t-down*) echo 'T3 Code server is not running' >&2; exit 1 ;;\n\
                   *t-old*) echo 'Unknown command: interrupt' >&2; exit 1 ;;\n\
                   *) echo 'unexpected' >&2; exit 1 ;;\n\
                 esac\n",
                log.display()
            ),
        );
        let t3 = T3Cli::locate(Some(&bin));

        // Active turn interrupted cleanly.
        t3.interrupt("t-ok").await.unwrap();
        // Idempotent outcomes succeed cleanly.
        t3.interrupt("t-idle").await.unwrap();
        t3.interrupt("t-terminal").await.unwrap();
        t3.interrupt("t-unknown").await.unwrap();

        // Operational / CLI failures surface cleanly as errors.
        let down = t3.interrupt("t-down").await.unwrap_err();
        assert!(
            down.to_string().contains("t3 thread interrupt failed")
                && down.to_string().contains("T3 Code server is not running"),
            "{down:#}"
        );
        let old = t3.interrupt("t-old").await.unwrap_err();
        assert!(
            old.to_string().contains("t3 thread interrupt failed")
                && old.to_string().contains("Unknown command: interrupt"),
            "{old:#}"
        );

        let recorded = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            recorded.lines().collect::<Vec<_>>(),
            [
                "thread interrupt --json t-ok",
                "thread interrupt --json t-idle",
                "thread interrupt --json t-terminal",
                "thread interrupt --json t-unknown",
                "thread interrupt --json t-down",
                "thread interrupt --json t-old",
            ]
        );
    }

    #[test]
    fn interrupt_idempotent_error_distinguishes_terminal_states_from_server_outages() {
        assert!(is_interrupt_idempotent_error("", "no_active_run", "t-1"));
        assert!(is_interrupt_idempotent_error(
            r#"{"code":"already_terminal"}"#,
            "",
            "t-1"
        ));
        assert!(is_interrupt_idempotent_error(
            "",
            "Run is in a terminal state",
            "t-1"
        ));
        assert!(is_interrupt_idempotent_error(
            "",
            "Thread t-1 was not found.",
            "t-1"
        ));
        assert!(is_interrupt_idempotent_error(
            "",
            "Thread t-1 is no longer available.",
            "t-1"
        ));
        // Operational failures must never match as idempotent success.
        assert!(!is_interrupt_idempotent_error(
            "",
            "T3 Code server is not running",
            "t-1"
        ));
        assert!(!is_interrupt_idempotent_error(
            "",
            "connection refused",
            "t-1"
        ));
        assert!(!is_interrupt_idempotent_error(
            "",
            "Unknown command: interrupt",
            "t-1"
        ));
    }
}
