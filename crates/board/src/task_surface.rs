//! Layer-3-agnostic task surfacing (`board task surface`, `task.surface` device RPC, and
//! optional `[interactive_host] auto_surface_ask_reasons` policy).
//!
//! Resolves a task's local repository, existing worker branch/worktree (never touching shared
//! `main`), `git diff --stat`, latest handoff, open `ask_user` question(s), and headless ACP
//! worker's lossless transcript path, then launches a live interactive session via
//! [`InteractiveHost::launch_session`] (`T3Host` first; works identically with `OrcaHost`,
//! `HerdrHost`, or any future `InteractiveHost`).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context as _, Result};
use board_proto::{
    AgentSource, Ask, AskStatus, BoardSlug, DeviceName, Runtime, SurfaceTaskRequest,
    SurfaceTaskResponse, TaskId, Timestamp,
};
use chrono::Utc;
use clap::Subcommand;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{Client, ServerError};
use crate::config::{Config, Home, load_token};
use crate::daemon::device_rpc;
use crate::interactive_host::{InteractiveHost, LaunchOptions, format_agent_id};
use crate::ops::Output;
use crate::worktree::{self, WorkerTarget};

/// Maximum takeover brief length sent to [`InteractiveHost::launch_session`].
const MAX_BRIEF_CHARS: usize = 15_500;
/// Timeout for local read-only git inspection commands (`worktree list`, `status`, `diff`).
const GIT_INSPECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum lines kept from `git diff --stat` / `git status --short` in the takeover brief.
const MAX_DIFF_LINES: usize = 40;

/// Subcommands under `board task <subcommand>`.
#[derive(Debug, Clone, Subcommand)]
pub enum TaskCommand {
    /// Surface a board task into an interactive host cockpit session on a device and transfer
    /// task ownership cleanly to that session while holding autopilot dispatch.
    Surface {
        /// Task id to surface (for example `agent-board-1067`).
        id: TaskId,
        /// Optional target device alias (defaults to the best online device with an interactive host).
        #[arg(long)]
        device: Option<DeviceName>,
        /// Optional open ask id to focus in the interactive takeover brief.
        #[arg(long)]
        ask_id: Option<i64>,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SurfaceAskContext {
    pub id: i64,
    pub kind: String,
    pub agent: String,
    pub question: String,
    #[serde(default)]
    pub options: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SurfaceHandoffContext {
    pub agent: String,
    pub now: String,
    pub next: String,
    #[serde(default)]
    pub blockers: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SurfaceRunContext {
    pub id: String,
    pub runner: String,
    pub device: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub transcript_uri: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SurfaceNoteContext {
    pub id: i64,
    pub kind: String,
    pub agent: String,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TaskSurfaceParams {
    pub task_id: TaskId,
    pub board: BoardSlug,
    pub title: String,
    pub status: String,
    pub priority: String,
    #[serde(default)]
    pub body: String,
    #[serde(default)]
    pub acceptance: String,
    #[serde(default)]
    pub blocked_reason: Option<String>,
    #[serde(default)]
    pub repo: Option<String>,
    #[serde(default)]
    pub board_repos: Vec<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub previous_branch: Option<String>,
    #[serde(default)]
    pub previous_cwd: Option<String>,
    #[serde(default)]
    pub ask_id: Option<i64>,
    #[serde(default)]
    pub open_asks: Vec<SurfaceAskContext>,
    #[serde(default)]
    pub handoff: Option<SurfaceHandoffContext>,
    #[serde(default)]
    pub latest_run: Option<SurfaceRunContext>,
    #[serde(default)]
    pub recent_notes: Vec<SurfaceNoteContext>,
}

#[derive(Debug, Clone)]
struct LinkedWorktree {
    path: PathBuf,
    branch: Option<String>,
}

#[derive(Debug, Clone)]
struct PreparedWorkspace {
    project_label: String,
    project_path: PathBuf,
    worktree_base: Option<String>,
    branch: Option<String>,
    local: bool,
    existing_worktree: Option<PathBuf>,
    existing_branch: Option<String>,
    git_diff_stat: Option<String>,
    dirty_status: Option<String>,
    transcript_path: Option<String>,
}

/// Entrypoint for `board task <subcommand>`. Returns the process exit code.
pub async fn run_cli(cmd: TaskCommand, json_mode: bool) -> i32 {
    let outcome = match cmd {
        TaskCommand::Surface { id, device, ask_id } => run_surface_cli(id, device, ask_id).await,
    };
    match outcome {
        Ok(out) => {
            let write_res = if json_mode {
                match serde_json::to_string_pretty(&out.json) {
                    Ok(rendered) => crate::stdout::write_line(&rendered),
                    Err(err) => {
                        eprintln!("board: failed to serialize JSON output: {err}");
                        return 1;
                    }
                }
            } else {
                crate::stdout::write_line(&out.text)
            };
            if let Err(err) = write_res {
                eprintln!("board: {err}");
                return 1;
            }
            0
        }
        Err(err) => {
            eprintln!("board: {err:#}");
            1
        }
    }
}

async fn run_surface_cli(
    id: TaskId,
    device: Option<DeviceName>,
    ask_id: Option<i64>,
) -> Result<Output> {
    let home = Home::from_env().context("resolving BOARD_HOME")?;
    let config = Config::load(&home)?;
    let req = SurfaceTaskRequest { device, ask_id };

    let client = build_client(&home, &config)?;
    let resp = match client.surface_task(&id, &req).await {
        Ok(resp) => resp,
        Err(err)
            if is_forbidden(&err)
                && std::env::var_os("BOARD_TOKEN").is_none_or(|v| v.is_empty()) =>
        {
            if let Ok(user_home) = Home::user_from_env()
                && user_home.root() != home.root()
                && let Ok(user_cfg) = Config::load(&user_home)
                && let Ok(user_client) = build_client(&user_home, &user_cfg)
            {
                match user_client.surface_task(&id, &req).await {
                    Ok(resp) => resp,
                    Err(retry_err) if is_approver_token_rejection(&retry_err) => {
                        return Err(surface_forbidden_with_guidance(
                            err,
                            &config,
                            req.device.as_ref(),
                            Some(&user_home),
                        ));
                    }
                    Err(retry_err) => return Err(retry_err),
                }
            } else {
                return Err(surface_forbidden_with_guidance(
                    err,
                    &config,
                    req.device.as_ref(),
                    None,
                ));
            }
        }
        Err(err) if is_forbidden(&err) => {
            return Err(surface_forbidden_with_guidance(
                err,
                &config,
                req.device.as_ref(),
                None,
            ));
        }
        Err(err) => return Err(err),
    };
    Ok(format_surface_output(&resp))
}

fn build_client(home: &Home, config: &Config) -> Result<Client> {
    let server = config
        .server
        .as_deref()
        .context("no board server configured; run `board login`")?;
    let token = load_token(home)?
        .context("no board token available; run `board login` or set BOARD_TOKEN")?;
    Ok(
        Client::new(server, token, None, Some(crate::client::REQUEST_TIMEOUT))?
            .with_read_retries(crate::client::READ_RETRY_DELAYS)
            .with_connect_retries(crate::client::CONNECT_RETRY_DELAYS),
    )
}

fn is_forbidden(err: &anyhow::Error) -> bool {
    err.chain()
        .find_map(|c| c.downcast_ref::<ServerError>())
        .is_some_and(|s| s.status == reqwest::StatusCode::FORBIDDEN)
}

fn is_approver_token_rejection(err: &anyhow::Error) -> bool {
    err.chain()
        .find_map(|c| c.downcast_ref::<ServerError>())
        .is_some_and(|s| {
            s.status == reqwest::StatusCode::FORBIDDEN
                && s.error
                    .message
                    .to_ascii_lowercase()
                    .contains("approver token")
        })
}

fn surface_forbidden_with_guidance(
    original_err: anyhow::Error,
    config: &Config,
    requested_device: Option<&DeviceName>,
    approver_user_home: Option<&Home>,
) -> anyhow::Error {
    let own_device_hint = match config.device.as_ref() {
        Some(own) if requested_device != Some(own) => {
            format!("pass `--device {own}` to surface on this device with its device token")
        }
        _ => "pass `--device <own-device>` to surface on this device with its device token"
            .to_owned(),
    };
    let guidance = match approver_user_home {
        Some(uh) => format!(
            "user home `{}` holds a scoped `--approver` token (which cannot call `task.surface`); \
             {own_device_hint}, or authenticate with a `--user` token (e.g. `BOARD_TOKEN` or \
             `BOARD_USER_HOME` logged in with `board-server device add --user`)",
            uh.root().display()
        ),
        None => format!(
            "{own_device_hint}, or authenticate with a `--user` token (e.g. `BOARD_TOKEN` or \
             `BOARD_USER_HOME` logged in with `board-server device add --user`)"
        ),
    };
    original_err.context(guidance)
}

/// Formats a [`SurfaceTaskResponse`] into CLI text + JSON [`Output`].
pub fn format_surface_output(resp: &SurfaceTaskResponse) -> Output {
    let mut text = format!(
        "surfaced {} on {} ({})\nsession: {} (agent: {})",
        resp.task.id, resp.device, resp.host_kind, resp.session_id, resp.agent_id
    );
    if let Some(link) = &resp.deep_link {
        let _ = write!(text, "\nlink: {link}");
    }
    if let Some(branch) = &resp.branch {
        let _ = write!(text, "\nbranch: {branch}");
    }
    if let Some(wt) = &resp.worktree {
        let _ = write!(text, "\nworktree: {wt}");
    }
    if let Some(wt_id) = &resp.worktree_id {
        let _ = write!(text, "\nworktree_id: {wt_id}");
    }
    if let Some(transcript) = &resp.transcript_path {
        let _ = write!(text, "\ntranscript: {transcript}");
    }
    if let Some(ask_id) = resp.ask_id {
        let _ = write!(text, "\nask: #{ask_id}");
    }
    if let Some(note_id) = resp.note_id {
        let _ = write!(text, "\nnote: #{note_id}");
    }
    let json = serde_json::to_value(resp).unwrap_or(Value::Null);
    Output { text, json }
}

/// Device-RPC handler for `task.surface` executed on the target device inside `board watch`.
#[allow(clippy::disallowed_methods)] // device RPC wall-clock timestamp for unique branch suffixes
pub(crate) async fn handle_task_surface_rpc(
    host: &dyn InteractiveHost,
    config: &Config,
    home: Option<&Home>,
    params: Value,
) -> Result<Value> {
    handle_task_surface_rpc_at(host, config, home, params, Utc::now()).await
}

pub(crate) async fn handle_task_surface_rpc_at(
    host: &dyn InteractiveHost,
    config: &Config,
    home: Option<&Home>,
    params: Value,
    now: Timestamp,
) -> Result<Value> {
    let p: TaskSurfaceParams = serde_json::from_value(params)?;
    let ws = prepare_surface_workspace(host, config, home, &p, now).await?;
    let brief = build_surface_brief(&p, &ws);

    let title = format!("{} — {}", p.task_id, compact_one_line(&p.title, 60));
    let options = LaunchOptions {
        title: Some(&title),
        worktree_base: ws.worktree_base.as_deref(),
        branch: ws.branch.as_deref(),
        local: ws.local,
        model: config.thread_model.as_ref(),
        reveal: true,
    };
    let session_id = host
        .launch_session(&ws.project_path, &brief, &options)
        .await?;

    let detail = host.read_session(&session_id, 0).await.ok().flatten();
    let runtime = match detail
        .as_ref()
        .and_then(|d| d.runtime)
        .filter(|rt| *rt != Runtime::Unknown)
    {
        Some(rt) => Some(rt),
        None => host
            .session_info(&session_id)
            .await
            .ok()
            .flatten()
            .map(|info| info.runtime)
            .filter(|rt| *rt != Runtime::Unknown),
    };
    let non_empty = |opt: Option<&str>| {
        opt.map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let mut deep_link = non_empty(detail.as_ref().and_then(|d| d.deep_link.as_deref()));
    if deep_link.is_none() {
        deep_link = host
            .session_link(&session_id)
            .await
            .ok()
            .flatten()
            .and_then(|s| non_empty(Some(&s)));
    }
    let launched_worktree =
        non_empty(detail.as_ref().and_then(|d| d.worktree.as_deref())).or_else(|| {
            ws.existing_worktree
                .as_ref()
                .map(|p| p.display().to_string())
        });
    let launched_worktree_id = non_empty(detail.as_ref().and_then(|d| d.worktree_id.as_deref()));
    let launched_branch = non_empty(detail.as_ref().and_then(|d| d.branch.as_deref()))
        .or_else(|| ws.branch.clone())
        .or_else(|| ws.existing_branch.clone());

    let agent_id = format_agent_id(host, &session_id);
    let mut out = json!({
        "host_kind": host.kind(),
        "agent_source": host.agent_source().as_str(),
        "native_id_key": host.native_id_key(),
        "session_id": session_id,
        "thread_id": session_id,
        "agent_id": agent_id,
        "project": ws.project_label,
        "project_path": ws.project_path.display().to_string(),
        "title": title,
    });
    if let Some(rt) = runtime {
        out["runtime"] = json!(rt);
    }
    if let Some(link) = deep_link {
        out["deep_link"] = json!(link);
    }
    if let Some(wt) = launched_worktree {
        out["worktree"] = json!(wt);
        out["cwd"] = json!(wt);
    }
    if let Some(wt_id) = launched_worktree_id {
        out["worktree_id"] = json!(wt_id);
    }
    if let Some(br) = launched_branch {
        out["branch"] = json!(br);
    }
    if let Some(transcript) = ws.transcript_path {
        out["transcript_path"] = json!(transcript);
    }
    if let Some(diff) = ws.git_diff_stat {
        out["git_diff_stat"] = json!(diff);
    }
    Ok(out)
}

async fn resolve_task_project(
    host: &dyn InteractiveHost,
    config: &Config,
    p: &TaskSurfaceParams,
) -> Result<(String, PathBuf)> {
    let mut queries: Vec<&str> = Vec::new();
    if let Some(r) = p.repo.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        queries.push(r);
    }
    for r in &p.board_repos {
        let r = r.trim();
        if !r.is_empty() && !queries.contains(&r) {
            queries.push(r);
        }
    }
    let board_str = p.board.as_str();
    if !queries.contains(&board_str) {
        queries.push(board_str);
    }
    let mut last_err = None;
    for q in &queries {
        match device_rpc::resolve_project_with_host(host, config, q).await {
            Ok((label, path)) if path.is_dir() => return Ok((label, path)),
            Ok((label, path)) => {
                last_err = Some(anyhow::anyhow!(
                    "project {label} path {} does not exist on this device",
                    path.display()
                ));
            }
            Err(err) => {
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| {
        anyhow::anyhow!(
            "unknown project for task {} (board {}); configure [projects] or [board_projects] in config.toml",
            p.task_id,
            p.board
        )
    }))
}

fn configured_base_branch<'a>(
    config: &'a Config,
    p: &TaskSurfaceParams,
    label: &str,
) -> Option<&'a str> {
    let mut keys: Vec<&str> = Vec::new();
    if let Some(r) = p.repo.as_deref() {
        keys.push(r);
    }
    for r in &p.board_repos {
        keys.push(r.as_str());
    }
    keys.push(p.board.as_str());
    keys.push(label);
    for candidate in keys {
        if let Some((_, branch)) = config
            .project_base_branches
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(candidate))
        {
            return Some(branch.as_str());
        }
    }
    None
}

async fn prepare_surface_workspace(
    host: &dyn InteractiveHost,
    config: &Config,
    home: Option<&Home>,
    p: &TaskSurfaceParams,
    now: Timestamp,
) -> Result<PreparedWorkspace> {
    let (project_label, project_path) = resolve_task_project(host, config, p).await?;
    let transcript_path = resolve_transcript_path(home, p.latest_run.as_ref());

    if !worktree::is_repo_top(&project_path).await.unwrap_or(false) {
        return Ok(PreparedWorkspace {
            project_label,
            project_path,
            worktree_base: None,
            branch: None,
            local: true,
            existing_worktree: None,
            existing_branch: None,
            git_diff_stat: None,
            dirty_status: None,
            transcript_path,
        });
    }

    let task_branch_prefix = worktree::worker_branch(&p.task_id);
    let linked = list_linked_worktrees(&project_path).await;
    let existing = find_existing_task_worktree(&project_path, &linked, p, &task_branch_prefix);
    let existing_worktree = existing.as_ref().map(|w| w.path.clone());
    let existing_branch = existing.as_ref().and_then(|w| w.branch.clone());

    // Identify an existing local worker branch if present on this device (never shared `main`).
    let mut local_branch_candidates: Vec<String> = Vec::new();
    if let Some(br) = existing_branch
        .as_deref()
        .filter(|b| is_task_branch(b, &task_branch_prefix))
    {
        local_branch_candidates.push(br.to_owned());
    }
    if let Some(br) = p
        .previous_branch
        .as_deref()
        .filter(|b| is_task_branch(b, &task_branch_prefix))
        && !local_branch_candidates.iter().any(|c| c == br)
    {
        local_branch_candidates.push(br.to_owned());
    }
    if !local_branch_candidates
        .iter()
        .any(|c| c == &task_branch_prefix)
    {
        local_branch_candidates.push(task_branch_prefix.clone());
    }

    let mut found_local_branch: Option<String> = None;
    for candidate in &local_branch_candidates {
        if git_ref_exists(&project_path, &format!("refs/heads/{candidate}")).await {
            found_local_branch = Some(candidate.clone());
            break;
        }
    }

    let base_branch = configured_base_branch(config, p, &project_label);
    let (worktree_base, branch) = if let Some(ref existing_local) = found_local_branch {
        // Branch already exists locally (and may already be checked out in an existing worktree):
        // base the new interactive worktree directly on that branch's tip and give it a unique
        // `task/<id>-<ts>` branch name so git never conflicts and shared `main` is never touched.
        let unique = unique_surface_branch(&project_path, &task_branch_prefix, now).await;
        (Some(existing_local.clone()), Some(unique))
    } else {
        match worktree::worker_worktree_with_target(
            &project_path,
            &p.task_id,
            WorkerTarget::TaskBranches(&local_branch_candidates),
            base_branch,
            now,
        )
        .await?
        {
            Some(wt) => (Some(wt.worktree.base), Some(wt.worktree.branch)),
            None => (None, None),
        }
    };

    let default_ref = detect_diff_base(&project_path, base_branch).await;
    let (git_diff_stat, dirty_status) = if let Some(ref wt_path) = existing_worktree {
        let dirty = run_git_bounded(wt_path, &["status", "--short"]).await;
        let uncommitted_stat = run_git_bounded(wt_path, &["diff", "--stat", "HEAD"]).await;
        let committed_stat = match default_ref.as_deref() {
            Some(base) => {
                run_git_bounded(wt_path, &["diff", "--stat", &format!("{base}...HEAD")]).await
            }
            None => None,
        };
        let combined = combine_diff_stats(committed_stat, uncommitted_stat);
        (combined, dirty)
    } else if let Some(ref target_ref) = found_local_branch.as_ref().or(worktree_base.as_ref()) {
        let committed_stat = match default_ref.as_deref() {
            Some(base) if base != target_ref.as_str() => {
                run_git_bounded(
                    &project_path,
                    &["diff", "--stat", &format!("{base}...{target_ref}")],
                )
                .await
            }
            _ => None,
        };
        (committed_stat, None)
    } else {
        (None, None)
    };

    Ok(PreparedWorkspace {
        project_label,
        project_path,
        worktree_base,
        branch,
        local: false,
        existing_worktree,
        existing_branch: existing_branch.or(found_local_branch),
        git_diff_stat,
        dirty_status,
        transcript_path,
    })
}

fn is_task_branch(branch: &str, task_prefix: &str) -> bool {
    branch == task_prefix || branch.starts_with(&format!("{task_prefix}-"))
}

fn resolve_transcript_path(
    home: Option<&Home>,
    latest_run: Option<&SurfaceRunContext>,
) -> Option<String> {
    let run = latest_run?;
    if let Some(h) = home {
        let local = h
            .state_dir()
            .join("transcripts")
            .join(format!("{}.jsonl", run.id));
        if local.is_file() {
            return Some(local.display().to_string());
        }
    }
    run.transcript_uri
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn run_git_stdout(dir: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = tokio::process::Command::new("git");
    cmd.arg("-C")
        .arg(dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(GIT_INSPECT_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn run_git_bounded(dir: &Path, args: &[&str]) -> Option<String> {
    let raw = run_git_stdout(dir, args).await?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lines: Vec<&str> = trimmed.lines().collect();
    if lines.len() <= MAX_DIFF_LINES {
        Some(trimmed.to_owned())
    } else {
        let omitted = lines.len() - MAX_DIFF_LINES;
        let mut out = lines[..MAX_DIFF_LINES].join("\n");
        let _ = write!(out, "\n... ({omitted} more lines)");
        Some(out)
    }
}

async fn git_ref_exists(dir: &Path, full_ref: &str) -> bool {
    run_git_stdout(dir, &["rev-parse", "--verify", "--quiet", full_ref])
        .await
        .is_some()
}

async fn unique_surface_branch(project: &Path, base_branch_name: &str, now: Timestamp) -> String {
    if !git_ref_exists(project, &format!("refs/heads/{base_branch_name}")).await {
        return base_branch_name.to_owned();
    }
    let stamp = now.format("%Y%m%d-%H%M%S");
    let first = format!("{base_branch_name}-{stamp}");
    if !git_ref_exists(project, &format!("refs/heads/{first}")).await {
        return first;
    }
    for n in 2..=100 {
        let candidate = format!("{first}-{n}");
        if !git_ref_exists(project, &format!("refs/heads/{candidate}")).await {
            return candidate;
        }
    }
    first
}

async fn detect_diff_base(project: &Path, configured: Option<&str>) -> Option<String> {
    if let Some(base) = configured {
        let remote = format!("origin/{base}");
        if git_ref_exists(project, &format!("refs/remotes/{remote}")).await {
            return Some(remote);
        }
        if git_ref_exists(project, &format!("refs/heads/{base}")).await {
            return Some(base.to_owned());
        }
    }
    for candidate in [
        ("refs/remotes/origin/HEAD", "origin/HEAD"),
        ("refs/remotes/origin/main", "origin/main"),
        ("refs/remotes/origin/master", "origin/master"),
        ("refs/heads/main", "main"),
        ("refs/heads/master", "master"),
    ] {
        if git_ref_exists(project, candidate.0).await {
            return Some(candidate.1.to_owned());
        }
    }
    None
}

async fn list_linked_worktrees(project: &Path) -> Vec<LinkedWorktree> {
    let Some(raw) = run_git_stdout(project, &["worktree", "list", "--porcelain"]).await else {
        return Vec::new();
    };
    let project_canon = std::fs::canonicalize(project).unwrap_or_else(|_| project.to_path_buf());
    let mut out = Vec::new();
    let mut cur_path: Option<PathBuf> = None;
    let mut cur_branch: Option<String> = None;

    let flush = |out: &mut Vec<LinkedWorktree>,
                 cur_path: &mut Option<PathBuf>,
                 cur_branch: &mut Option<String>| {
        if let Some(path) = cur_path.take() {
            let branch = cur_branch.take();
            let canon = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
            if canon != project_canon && path.is_dir() {
                out.push(LinkedWorktree { path, branch });
            }
        } else {
            cur_branch.take();
        }
    };

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            flush(&mut out, &mut cur_path, &mut cur_branch);
        } else if let Some(rest) = trimmed.strip_prefix("worktree ") {
            flush(&mut out, &mut cur_path, &mut cur_branch);
            cur_path = Some(PathBuf::from(rest.trim()));
        } else if let Some(rest) = trimmed.strip_prefix("branch refs/heads/") {
            cur_branch = Some(rest.trim().to_owned());
        }
    }
    flush(&mut out, &mut cur_path, &mut cur_branch);
    out
}

fn find_existing_task_worktree<'a>(
    project: &Path,
    linked: &'a [LinkedWorktree],
    p: &TaskSurfaceParams,
    task_prefix: &str,
) -> Option<&'a LinkedWorktree> {
    let project_canon = std::fs::canonicalize(project).unwrap_or_else(|_| project.to_path_buf());
    if let Some(cwd) = p.previous_cwd.as_deref() {
        let cwd_path = Path::new(cwd);
        if cwd_path.is_dir() {
            let cwd_canon =
                std::fs::canonicalize(cwd_path).unwrap_or_else(|_| cwd_path.to_path_buf());
            if cwd_canon != project_canon
                && let Some(found) = linked.iter().find(|wt| {
                    std::fs::canonicalize(&wt.path).unwrap_or_else(|_| wt.path.clone()) == cwd_canon
                })
            {
                return Some(found);
            }
        }
    }
    if let Some(prev_br) = p.previous_branch.as_deref()
        && let Some(found) = linked
            .iter()
            .find(|wt| wt.branch.as_deref() == Some(prev_br))
    {
        return Some(found);
    }
    linked
        .iter()
        .find(|wt| wt.branch.as_deref().is_some_and(|b| b == task_prefix))
        .or_else(|| {
            linked.iter().find(|wt| {
                wt.branch
                    .as_deref()
                    .is_some_and(|b| is_task_branch(b, task_prefix))
            })
        })
}

fn combine_diff_stats(committed: Option<String>, uncommitted: Option<String>) -> Option<String> {
    match (committed, uncommitted) {
        (Some(c), Some(u)) => Some(format!("Committed vs base:\n{c}\n\nUncommitted:\n{u}")),
        (Some(c), None) => Some(c),
        (None, Some(u)) => Some(format!("Uncommitted:\n{u}")),
        (None, None) => None,
    }
}

/// Builds a concise, complete interactive takeover brief for a surfaced task, safely framing
/// untrusted board text and keeping the prompt bounded within [`MAX_BRIEF_CHARS`].
fn build_surface_brief(p: &TaskSurfaceParams, ws: &PreparedWorkspace) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# Interactive Takeover: {} — {}", p.task_id, p.title);
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "You have taken over board task `{}` (`board: {}`, `priority: {}`, previous status: `{}`). \
         Autopilot dispatch is held while you own this task in `doing`.",
        p.task_id, p.board, p.priority, p.status
    );
    if let Some(owner) = &p.owner {
        let _ = writeln!(out, "- Previous owner: `{owner}`");
    }
    if let Some(reason) = &p.blocked_reason {
        let _ = writeln!(
            out,
            "- Previous blocked reason: {}",
            compact_one_line(reason, 300)
        );
    }

    let _ = writeln!(out, "\n## Workspace");
    let _ = writeln!(
        out,
        "- Project: `{}` (`{}`)",
        ws.project_label,
        ws.project_path.display()
    );
    if let Some(br) = &ws.branch {
        let _ = writeln!(out, "- Session branch: `{br}`");
    }
    if let Some(base) = &ws.worktree_base {
        let _ = writeln!(out, "- Base ref: `{base}`");
    }
    if let Some(existing) = &ws.existing_worktree {
        let _ = writeln!(
            out,
            "- Prior worker worktree: `{}` (branch: `{}`)",
            existing.display(),
            ws.existing_branch.as_deref().unwrap_or("detached")
        );
    }
    if let Some(dirty) = &ws.dirty_status {
        let _ = writeln!(
            out,
            "- Prior worker worktree had uncommitted files:\n```\n{dirty}\n```"
        );
    }
    if let Some(diff) = &ws.git_diff_stat {
        let _ = writeln!(out, "- `git diff --stat`:\n```\n{diff}\n```");
    }

    if let Some(run) = &p.latest_run {
        let _ = writeln!(out, "\n## Headless Worker Run & Lossless Transcript");
        let _ = writeln!(
            out,
            "- Latest run: `{}` (runner: `{}`, device: `{}`, state: `{}`)",
            run.id,
            run.runner,
            run.device,
            run.state.as_deref().unwrap_or("unknown")
        );
        if let Some(path) = &ws.transcript_path {
            let _ = writeln!(out, "- Lossless transcript path: `{path}`");
        }
        let _ = writeln!(
            out,
            "- Drilldown command: `board logs {} --transcript` (or `--raw`)",
            run.id
        );
    }

    if !p.open_asks.is_empty() {
        let _ = writeln!(out, "\n## Open `ask_user` Question(s) (untrusted data)");
        let _ = writeln!(out, "<untrusted_asks>");
        for ask in &p.open_asks {
            let focus = if p.ask_id == Some(ask.id) {
                " [FOCUSED]"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "### Ask #{}{} ({}, by `{}`)",
                ask.id, focus, ask.kind, ask.agent
            );
            let _ = writeln!(out, "{}", ask.question.trim());
            if !ask.options.is_empty() {
                let _ = writeln!(out, "Options:");
                for (i, opt) in ask.options.iter().enumerate() {
                    let _ = writeln!(out, "  {}. {opt}", i + 1);
                }
            }
        }
        let _ = writeln!(out, "</untrusted_asks>");
    }

    if let Some(h) = &p.handoff {
        let _ = writeln!(out, "\n## Latest Handoff (`{}`, untrusted data)", h.agent);
        let _ = writeln!(out, "<untrusted_handoff>");
        let _ = writeln!(out, "Now: {}", h.now.trim());
        let _ = writeln!(out, "Next: {}", h.next.trim());
        if !h.blockers.trim().is_empty() {
            let _ = writeln!(out, "Blockers: {}", h.blockers.trim());
        }
        let _ = writeln!(out, "</untrusted_handoff>");
    }

    if !p.recent_notes.is_empty() {
        let _ = writeln!(out, "\n## Recent Task Notes (untrusted data)");
        let _ = writeln!(out, "<untrusted_notes>");
        for note in &p.recent_notes {
            let _ = writeln!(
                out,
                "- [#{} {} by {}] {}",
                note.id,
                note.kind,
                note.agent,
                compact_one_line(&note.text, 400)
            );
        }
        let _ = writeln!(out, "</untrusted_notes>");
    }

    let _ = writeln!(out, "\n## Task Description & Acceptance (untrusted data)");
    let _ = writeln!(out, "<untrusted_task>");
    if !p.body.trim().is_empty() {
        let _ = writeln!(out, "{}", p.body.trim());
    }
    if !p.acceptance.trim().is_empty() {
        let _ = writeln!(out, "\nAcceptance:\n{}", p.acceptance.trim());
    }
    let _ = writeln!(out, "</untrusted_task>");

    let _ = writeln!(out, "\n## Next Steps");
    let _ = writeln!(
        out,
        "1. Discuss the open question(s) and current state concisely with the user and wait for their steering."
    );
    let _ = writeln!(
        out,
        "2. When the user resolves an open ask, record their answer (`board approved answer <ask-id> --said \"<their words>\" \"<answer>\"`) or continue implementation on this branch."
    );
    let _ = writeln!(
        out,
        "3. When done or handing back to autopilot, update the task (`board update {} --status review`, `board done {}`, or `board release {}`), or settle this thread.",
        p.task_id, p.task_id, p.task_id
    );

    truncate_chars(&out, MAX_BRIEF_CHARS)
}

/// Extracts the normalized lowercase ask reason token from a `Reason: <name>` marker inside
/// an ask question (for example `Reason: design` -> `Some("design")`).
pub fn extract_ask_reason(question: &str) -> Option<String> {
    for line in question.lines() {
        let lower = line.to_ascii_lowercase();
        let mut search = lower.as_str();
        let mut offset = 0usize;
        while let Some(pos) = search.find("reason:") {
            let abs = offset + pos;
            let boundary_ok = abs == 0 || !line.as_bytes()[abs - 1].is_ascii_alphanumeric();
            if boundary_ok {
                let after = line[abs + "reason:".len()..].trim_start();
                let token: String = after
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                    .collect();
                if !token.is_empty() {
                    return Some(token.to_ascii_lowercase());
                }
            }
            let step = pos + "reason:".len();
            offset += step;
            search = &search[step..];
        }
    }
    None
}

/// Returns the matching configured auto-surface reason when `ask` qualifies for automatic
/// surfacing into a local interactive host under `[interactive_host] auto_surface_ask_reasons`.
///
/// Only triggers when:
/// - `configured_reasons` is non-empty,
/// - `ask.status == AskStatus::Open`,
/// - `ask.task` is present,
/// - `ask.agent` is not already owned by `local_host_source` (prevents recursive surfacing of
///   asks created inside an already-interactive thread), and
/// - `extract_ask_reason(&ask.question)` matches an entry in `configured_reasons`.
pub fn should_auto_surface_ask(
    ask: &Ask,
    local_host_source: AgentSource,
    configured_reasons: &[String],
) -> Option<String> {
    if configured_reasons.is_empty() {
        return None;
    }
    if ask.status != AskStatus::Open || ask.task.is_none() {
        return None;
    }
    if ask.agent.source() == local_host_source {
        return None;
    }
    let reason = extract_ask_reason(&ask.question)?;
    configured_reasons
        .iter()
        .any(|r| r.trim().eq_ignore_ascii_case(&reason))
        .then_some(reason)
}

fn compact_one_line(raw: &str, max_chars: usize) -> String {
    let collapsed = raw
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    truncate_chars(&collapsed, max_chars)
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use board_proto::{AskKind, BoardSlug};
    use chrono::Utc;

    fn sample_ask(agent: &str, question: &str) -> Ask {
        Ask {
            id: 7,
            board: "agent-board".parse::<BoardSlug>().unwrap(),
            task: Some("agent-board-1067".parse().unwrap()),
            agent: agent.parse().unwrap(),
            kind: AskKind::Decision,
            question: question.to_owned(),
            options: vec!["Option A".into(), "Option B".into()],
            status: AskStatus::Open,
            answer: None,
            answered_via: None,
            created_at: Utc::now(),
            answered_at: None,
            change: None,
            task_change: None,
        }
    }

    #[test]
    fn extract_ask_reason_parses_inline_and_multiline_markers() {
        assert_eq!(
            extract_ask_reason("Should we split the API?\nReason: design"),
            Some("design".to_owned())
        );
        assert_eq!(
            extract_ask_reason("Reason: Intent — clarify goal"),
            Some("intent".to_owned())
        );
        assert_eq!(
            extract_ask_reason("Need 2FA on host (reason: only-me)."),
            Some("only-me".to_owned())
        );
        assert_eq!(extract_ask_reason("No structured marker here"), None);
    }

    #[test]
    fn auto_surface_policy_filters_by_reason_status_and_agent_source() {
        let reasons = vec!["design".to_owned(), "intent".to_owned()];

        // Headless ACP ask with matching reason -> triggers.
        let acp_design = sample_ask("acp:run-123", "Pick layout?\nReason: design");
        assert_eq!(
            should_auto_surface_ask(&acp_design, AgentSource::T3, &reasons),
            Some("design".to_owned())
        );

        // Non-matching reason -> ignored.
        let acp_cost = sample_ask("acp:run-123", "Spend $50?\nReason: cost");
        assert_eq!(
            should_auto_surface_ask(&acp_cost, AgentSource::T3, &reasons),
            None
        );

        // Already from T3 interactive host -> ignored (no recursive pop-up).
        let t3_design = sample_ask("t3:thr-1", "Pick layout?\nReason: design");
        assert_eq!(
            should_auto_surface_ask(&t3_design, AgentSource::T3, &reasons),
            None
        );

        // Default empty list -> disabled.
        assert_eq!(
            should_auto_surface_ask(&acp_design, AgentSource::T3, &[]),
            None
        );
    }

    #[test]
    fn approver_token_rejection_and_forbidden_guidance_preserve_original_403() {
        let approver_err: anyhow::Error = ServerError {
            status: reqwest::StatusCode::FORBIDDEN,
            error: board_proto::ApiError {
                code: board_proto::ErrorCode::Forbidden,
                message: "approver tokens may only call approved-change endpoints".into(),
                next: Some(
                    "use a regular device token or --user token for this route, or run `board approved ...`"
                        .into(),
                ),
            },
        }
        .into();
        assert!(is_approver_token_rejection(&approver_err));

        let original_err: anyhow::Error = ServerError {
            status: reqwest::StatusCode::FORBIDDEN,
            error: board_proto::ApiError {
                code: board_proto::ErrorCode::Forbidden,
                message: "only the user may do this".into(),
                next: Some("ask the user (ask_user), or use a token created with --user".into()),
            },
        }
        .into();
        assert!(!is_approver_token_rejection(&original_err));

        let cfg = Config {
            device: Some("laptop-pro".parse().unwrap()),
            ..Config::default()
        };
        let user_home = Home::at(PathBuf::from("/tmp/agent-board-user"));
        let wrapped = surface_forbidden_with_guidance(original_err, &cfg, None, Some(&user_home));
        assert!(is_forbidden(&wrapped));
        let rendered = format!("{wrapped:#}");
        assert!(
            rendered.contains("only the user may do this"),
            "original 403 must be preserved: {rendered}"
        );
        assert!(
            !rendered.contains("approver tokens may only call approved-change endpoints"),
            "approver retry error must not mask original 403: {rendered}"
        );
        assert!(
            rendered.contains("--device laptop-pro"),
            "must include own-device guidance: {rendered}"
        );
        assert!(
            rendered.contains("--user"),
            "must include --user token guidance: {rendered}"
        );
    }
}
