//! Background device-RPC bridge for `board watch`.
//!
//! Long-polls `GET /v1/devices/{device}/rpc/poll` and executes interactive-host operations
//! locally through an optional [`InteractiveHost`] plugin (plus host health reports via
//! `host.report_now`), posting compact, unwrapped, bounded results back to
//! `POST /v1/devices/{device}/rpc/{id}/reply`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use board_proto::{
    DEVICE_RPC_ERROR_CHARS_MAX, DEVICE_RPC_POLL_WAIT_SECS_DEFAULT, DeviceName, DeviceRpcCall,
    DeviceRpcReply,
};
use futures_util::stream::{self, StreamExt as _};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::instrument::WithSubscriber as _;

use crate::client::{Client, is_endpoint_unsupported, is_unreachable};
use crate::config::Config;
use crate::daemon::Shutdown;
use crate::daemon::reachability::{ReachabilityLoop, ServerReachability};
use crate::interactive_host::{
    InteractiveHost, LaunchOptions, NO_INTERACTIVE_HOST_ERROR, SessionDetail, SessionSummary,
};

/// Maximum concurrent RPC handlers running on one device so bursts do not spawn excessive
/// `t3` subprocesses.
const MAX_CONCURRENT_RPCS: usize = 4;
/// Maximum concurrent `t3 thread list` calls when listing threads across all projects.
const LIST_CONCURRENCY: usize = 4;
/// Backoff when talking to an older server that returns 404/405 for `/rpc/poll`.
const UNSUPPORTED_BACKOFF: Duration = Duration::from_secs(60);
/// Initial and maximum backoff on transient poll failures.
const ERROR_BACKOFF_FIRST: Duration = Duration::from_secs(1);
const ERROR_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Maximum prompt/message length accepted by `t3.thread.launch` and `t3.thread.send`.
const MAX_PROMPT_CHARS: usize = 16_000;
/// Maximum `wait_secs` for synchronous reply polling on launch/send.
const MAX_WAIT_SECS: u64 = 25;
/// Maximum assistant reply length returned inline from launch/send `wait_secs`.
const MAX_INLINE_REPLY_CHARS: usize = 4_000;

/// Spawns the background device-RPC long-poll loop until `shutdown` resolves.
/// Reads live `Config` snapshots from `config_rx` so `config.toml` reloads take effect
/// immediately without restarting `board watch`.
pub fn spawn(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    host: Option<Arc<dyn InteractiveHost>>,
    shutdown: Shutdown,
) -> JoinHandle<()> {
    spawn_with_reachability(
        client,
        device,
        config_rx,
        host,
        shutdown,
        Arc::new(ServerReachability::new()),
    )
}

/// Like [`spawn`], sharing `reachability` with the rest of `board watch` so unreachable
/// failures deduplicate `WARN` logs and recover immediately when any loop reconnects.
pub(crate) fn spawn_with_reachability(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    host: Option<Arc<dyn InteractiveHost>>,
    shutdown: Shutdown,
    reachability: Arc<ServerReachability>,
) -> JoinHandle<()> {
    spawn_with_options(
        client,
        device,
        config_rx,
        host,
        shutdown,
        reachability,
        DEVICE_RPC_POLL_WAIT_SECS_DEFAULT,
        ERROR_BACKOFF_FIRST,
        ERROR_BACKOFF_MAX,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_with_options(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    host: Option<Arc<dyn InteractiveHost>>,
    mut shutdown: Shutdown,
    reachability: Arc<ServerReachability>,
    poll_wait_secs: u64,
    error_backoff_first: Duration,
    error_backoff_max: Duration,
) -> JoinHandle<()> {
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_RPCS));
    tokio::spawn(
        async move {
        let mut backoff = error_backoff_first;
        let mut logged_unsupported = false;
        loop {
            let polled = tokio::select! {
                () = shutdown.wait() => break,
                res = client.poll_device_rpc(&device, poll_wait_secs) => res,
            };
            match polled {
                Ok(calls) => {
                    backoff = error_backoff_first;
                    logged_unsupported = false;
                    reachability.record_reachable(ReachabilityLoop::DeviceRpc, reachability.now());
                    for call in calls {
                        let client = client.clone();
                        let device = device.clone();
                        let config_rx = config_rx.clone();
                        let host = host.clone();
                        let permits = Arc::clone(&permits);
                        // Start the per-RPC deadline immediately when polled so queued
                        // mutating RPCs cannot run after the server has already timed out.
                        let deadline =
                            Instant::now() + Duration::from_secs(call.timeout_secs.max(1));
                        tokio::spawn(async move {
                            let permit = match tokio::time::timeout_at(deadline, permits.acquire())
                                .await
                            {
                                Ok(Ok(p)) => p,
                                Ok(Err(_)) => return,
                                Err(_) => {
                                    let reply = error_reply(format!(
                                        "rpc {} timed out waiting for local concurrency slot after {}s",
                                        call.method, call.timeout_secs
                                    ));
                                    let _ =
                                        client.reply_device_rpc(&device, &call.id, &reply).await;
                                    return;
                                }
                            };
                            let cfg = config_rx.borrow().clone();
                            let reply = match tokio::time::timeout_at(
                                deadline,
                                handle_call_with_client(
                                    host.as_deref(),
                                    &cfg,
                                    &call,
                                    Some((&client, &device)),
                                ),
                            )
                            .await
                            {
                                Ok(reply) => reply,
                                Err(_) => error_reply(format!(
                                    "rpc {} timed out locally after {}s",
                                    call.method, call.timeout_secs
                                )),
                            };
                            drop(permit);
                            if let Err(err) =
                                client.reply_device_rpc(&device, &call.id, &reply).await
                            {
                                tracing::debug!(
                                    call_id = %call.id,
                                    method = %call.method,
                                    "posting device RPC reply: {err:#}"
                                );
                            }
                        });
                    }
                }
                Err(err) if is_endpoint_unsupported(&err) => {
                    backoff = error_backoff_first;
                    reachability.record_reachable(ReachabilityLoop::DeviceRpc, reachability.now());
                    if !logged_unsupported {
                        tracing::info!(
                            "board server does not expose /v1/devices/{device}/rpc/poll yet; \
                             device RPC bridge idle"
                        );
                        logged_unsupported = true;
                    }
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = tokio::time::sleep(UNSUPPORTED_BACKOFF) => {}
                    }
                }
                Err(err) if is_unreachable(&err) => {
                    let decision = reachability.record_unreachable_and_log(
                        ReachabilityLoop::DeviceRpc,
                        &err,
                        reachability.now(),
                        error_backoff_first,
                    );
                    backoff = error_backoff_first;
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = reachability.wait_recovery_after(decision.recovery_gen) => {}
                        () = tokio::time::sleep(decision.wait) => {}
                    }
                }
                Err(err) => {
                    reachability.clear_loop_backoff(ReachabilityLoop::DeviceRpc);
                    tracing::warn!("device RPC poll failed: {err:#}; retrying in {backoff:?}");
                    tokio::select! {
                        () = shutdown.wait() => break,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(error_backoff_max);
                }
            }
        }
    }
    .with_current_subscriber())
}

/// Dispatches one polled [`DeviceRpcCall`] locally using optional `host` and `config`.
pub async fn handle_call(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    call: &DeviceRpcCall,
) -> DeviceRpcReply {
    handle_call_with_client(host, config, call, None).await
}

fn require_host(host: Option<&dyn InteractiveHost>) -> Result<&dyn InteractiveHost> {
    host.ok_or_else(|| anyhow::anyhow!(NO_INTERACTIVE_HOST_ERROR))
}

async fn handle_call_with_client(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    call: &DeviceRpcCall,
    report_target: Option<(&Client, &DeviceName)>,
) -> DeviceRpcReply {
    let outcome = match call.method.as_str() {
        "t3.projects.list" => require_host(host).and_then(|_| handle_projects_list(config)),
        "t3.threads.list" => match require_host(host) {
            Ok(h) => handle_threads_list(h, config, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "t3.thread.read" => match require_host(host) {
            Ok(h) => handle_thread_read(h, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "t3.thread.launch" => match require_host(host) {
            Ok(h) => handle_thread_launch(h, config, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "t3.thread.send" => match require_host(host) {
            Ok(h) => handle_thread_send(h, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "host.report_now" => handle_host_report_now(config, report_target).await,
        other => Err(anyhow::anyhow!("unknown device RPC method {other:?}")),
    };
    match outcome {
        Ok(result) => DeviceRpcReply {
            ok: true,
            result: Some(result),
            error: None,
        },
        Err(err) => error_reply(format!("{err:#}")),
    }
}

async fn handle_host_report_now(
    config: &Config,
    report_target: Option<(&Client, &DeviceName)>,
) -> Result<Value> {
    let Some((client, device)) = report_target else {
        bail!("host.report_now requires an active board client");
    };
    let summary = crate::host_report::collect_and_push(
        client,
        device,
        config.telemetry.as_ref(),
        config.schedules.as_ref(),
    )
    .await?;
    Ok(serde_json::to_value(summary)?)
}

fn error_reply(msg: String) -> DeviceRpcReply {
    let trimmed = msg.trim();
    let bounded = if trimmed.is_empty() {
        "device RPC failed".to_owned()
    } else {
        truncate_chars(trimmed, DEVICE_RPC_ERROR_CHARS_MAX)
    };
    DeviceRpcReply {
        ok: false,
        result: None,
        error: Some(bounded),
    }
}

/// Validates a CLI argument token that must not be empty, contain whitespace/control chars,
/// or begin with `-` (which prevents CLI flag injection when passed to `t3`).
fn validate_cli_token<'a>(field: &str, raw: &'a str) -> Result<&'a str> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('-')
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        bail!("invalid {field}");
    }
    Ok(trimmed)
}

#[derive(Debug, Clone)]
struct ProjectEntry {
    name: String,
    key: String,
    path: PathBuf,
    kind: &'static str,
    exists: bool,
}

fn configured_projects(config: &Config) -> Vec<ProjectEntry> {
    let mut by_path: BTreeMap<PathBuf, ProjectEntry> = BTreeMap::new();
    for (repo_key, path) in &config.projects {
        let name = short_project_name(repo_key, path);
        by_path.entry(path.clone()).or_insert_with(|| ProjectEntry {
            name,
            key: repo_key.clone(),
            path: path.clone(),
            kind: "repo",
            exists: path.is_dir(),
        });
    }
    for (slug, path) in &config.board_projects {
        by_path.entry(path.clone()).or_insert_with(|| ProjectEntry {
            name: slug.to_string(),
            key: slug.to_string(),
            path: path.clone(),
            kind: "board",
            exists: path.is_dir(),
        });
    }
    let mut list: Vec<ProjectEntry> = by_path.into_values().collect();
    list.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.path.cmp(&b.path)));
    list
}

fn short_project_name(key: &str, path: &Path) -> String {
    key.rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .or_else(|| path.file_name().and_then(|n| n.to_str()))
        .unwrap_or(key)
        .to_owned()
}

fn resolve_project(config: &Config, query: &str) -> Result<(String, PathBuf)> {
    let q = query.trim();
    if q.is_empty() || q.starts_with('-') {
        bail!("invalid project {q:?}");
    }
    let q_lower = q.to_ascii_lowercase();
    let projects = configured_projects(config);

    // 1. Exact path match.
    if let Some(p) = projects.iter().find(|p| p.path == Path::new(q)) {
        return Ok((p.name.clone(), p.path.clone()));
    }
    // 2. Exact repo key or board slug match (case-insensitive).
    if let Some((k, path)) = config
        .projects
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(q))
    {
        return Ok((short_project_name(k, path), path.clone()));
    }
    if let Some((slug, path)) = config
        .board_projects
        .iter()
        .find(|(s, _)| s.as_str().eq_ignore_ascii_case(q))
    {
        return Ok((slug.to_string(), path.clone()));
    }
    // 3. Exact short name match (e.g. "agent-board" for "github.com/syz51/agent-board").
    let short_matches: Vec<&ProjectEntry> = projects
        .iter()
        .filter(|p| p.name.eq_ignore_ascii_case(&q_lower))
        .collect();
    if short_matches.len() == 1 {
        let p = short_matches[0];
        return Ok((p.name.clone(), p.path.clone()));
    }
    // 4. Direct existing absolute path fallback (user-authorized).
    let as_path = Path::new(q);
    if as_path.is_absolute() && as_path.is_dir() {
        let label = as_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(q)
            .to_owned();
        return Ok((label, as_path.to_path_buf()));
    }

    let known: Vec<&str> = projects.iter().map(|p| p.name.as_str()).collect();
    if known.is_empty() {
        bail!("unknown project {q:?} (no projects configured in config.toml)");
    }
    bail!(
        "unknown project {q:?}; available on this device: {}",
        known.join(", ")
    )
}

fn handle_projects_list(config: &Config) -> Result<Value> {
    let projects: Vec<Value> = configured_projects(config)
        .into_iter()
        .map(|p| {
            let mut obj = json!({
                "name": p.name,
                "key": p.key,
                "path": p.path.display().to_string(),
                "kind": p.kind,
            });
            if !p.exists {
                obj["exists"] = json!(false);
            }
            obj
        })
        .collect();
    Ok(json!({ "projects": projects }))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ThreadsListParams {
    project: Option<String>,
    status: Option<String>,
    limit: Option<u32>,
}

async fn handle_threads_list(
    host: &dyn InteractiveHost,
    config: &Config,
    params: Value,
) -> Result<Value> {
    let p: ThreadsListParams = if params.is_null() {
        ThreadsListParams::default()
    } else {
        serde_json::from_value(params)?
    };
    let status_filter = p.status.as_deref().unwrap_or("all");
    if !matches!(status_filter, "all" | "running" | "idle") {
        bail!("invalid status filter {status_filter:?}; use all, running, or idle");
    }
    let limit = p.limit.unwrap_or(15).clamp(1, 50) as usize;

    let targets: Vec<(String, PathBuf)> = match p.project.as_deref() {
        Some(proj) => vec![resolve_project(config, proj)?],
        None => configured_projects(config)
            .into_iter()
            .filter(|e| e.exists)
            .map(|e| (e.name, e.path))
            .collect(),
    };

    let results: Vec<(String, Result<Option<Vec<SessionSummary>>>)> = stream::iter(targets)
        .map(|(label, path)| async move {
            let res = host.list_project_sessions(&path).await;
            (label, res)
        })
        .buffer_unordered(LIST_CONCURRENCY)
        .collect()
        .await;

    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut rows: Vec<(String, Value)> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    let mut listed_ok = 0usize;

    for (label, res) in results {
        match res {
            Ok(Some(sessions)) => {
                listed_ok += 1;
                for item in sessions {
                    if !seen.insert(item.session_id.clone()) {
                        continue;
                    }
                    if (status_filter == "running" && !item.busy)
                        || (status_filter == "idle" && item.busy)
                    {
                        continue;
                    }
                    let title = compact_one_line(&item.title, 80);
                    let mut entry = json!({
                        "thread_id": item.session_id,
                        "title": title,
                        "status": item.status,
                        "project": label,
                        "updated_at": item.updated_at,
                    });
                    if item.settled {
                        entry["settled"] = json!(true);
                    }
                    if item.open_prs > 0 {
                        entry["open_prs"] = json!(item.open_prs);
                    }
                    if let Some(parent) = item.parent_session_id {
                        entry["parent_thread_id"] = json!(parent);
                    }
                    rows.push((item.updated_at, entry));
                }
            }
            Ok(None) => {
                listed_ok += 1;
            }
            Err(err) => errors.push(format!("{label}: {err:#}")),
        }
    }

    if listed_ok == 0 && !errors.is_empty() {
        bail!("{}", errors.join("; "));
    }

    rows.sort_by(|a, b| b.0.cmp(&a.0));
    let total = rows.len();
    let threads: Vec<Value> = rows.into_iter().take(limit).map(|(_, v)| v).collect();
    let mut out = json!({
        "threads": threads,
        "total": total,
    });
    if !errors.is_empty() {
        out["unread_projects"] = json!(errors.len());
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadReadParams {
    thread_id: String,
    messages: Option<u32>,
    max_chars: Option<u32>,
}

async fn handle_thread_read(host: &dyn InteractiveHost, params: Value) -> Result<Value> {
    let p: ThreadReadParams = serde_json::from_value(params)?;
    let thread_id = validate_cli_token("thread_id", &p.thread_id)?;
    let msg_count = p.messages.unwrap_or(6).clamp(1, 30) as usize;
    let max_chars = p.max_chars.unwrap_or(6_000).clamp(500, 20_000) as usize;

    let Some(detail) = host.read_session(thread_id, msg_count).await? else {
        bail!("thread {thread_id} not found");
    };

    let title = compact_one_line(&detail.title, 100);
    let cleaned: Vec<(String, String)> = detail
        .messages
        .into_iter()
        .filter(|m| !m.text.is_empty())
        .map(|m| (m.role, m.text))
        .collect();

    // Keep a contiguous suffix of newest messages within `max_chars` so the latest reply
    // is never dropped and no middle message is silently skipped.
    let total_cleaned = cleaned.len();
    let mut kept_rev: Vec<Value> = Vec::new();
    let mut remaining = max_chars;
    for (idx, (role, text)) in cleaned.into_iter().rev().enumerate() {
        let len = text.chars().count();
        if len <= remaining {
            remaining = remaining.saturating_sub(len);
            kept_rev.push(json!({ "role": role, "text": text }));
        } else if idx == 0 {
            let cut = truncate_chars(&text, remaining.max(64));
            kept_rev.push(json!({ "role": role, "text": cut, "truncated": true }));
            break;
        } else if remaining >= 200 {
            let cut = truncate_chars(&text, remaining);
            kept_rev.push(json!({ "role": role, "text": cut, "truncated": true }));
            break;
        } else {
            break;
        }
    }
    let omitted = total_cleaned.saturating_sub(kept_rev.len());
    kept_rev.reverse();

    let mut out = json!({
        "thread_id": detail.session_id,
        "title": title,
        "status": detail.status,
        "busy": detail.busy,
        "messages": kept_rev,
    });
    if detail.archived {
        out["archived"] = json!(true);
    }
    if detail.settled {
        out["settled"] = json!(true);
    }
    if let Some(runs) = detail.run_count {
        out["run_count"] = json!(runs);
    }
    if let Some(wt) = detail.worktree {
        out["worktree"] = json!(wt);
    }
    if let Some(br) = detail.branch {
        out["branch"] = json!(br);
    }
    if let Some(updated) = detail.updated_at {
        out["updated_at"] = json!(updated);
    }
    if omitted > 0 {
        out["omitted_messages"] = json!(omitted);
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadLaunchParams {
    project: String,
    prompt: String,
    title: Option<String>,
    worktree_base: Option<String>,
    branch: Option<String>,
    #[serde(default)]
    local: bool,
    wait_secs: Option<u64>,
}

async fn handle_thread_launch(
    host: &dyn InteractiveHost,
    config: &Config,
    params: Value,
) -> Result<Value> {
    let p: ThreadLaunchParams = serde_json::from_value(params)?;
    let prompt = p.prompt.trim();
    if prompt.is_empty() {
        bail!("prompt must not be empty");
    }
    if prompt.chars().count() > MAX_PROMPT_CHARS {
        bail!("prompt exceeds {MAX_PROMPT_CHARS} characters");
    }
    if p.local && (p.worktree_base.is_some() || p.branch.is_some()) {
        bail!("local=true cannot be combined with worktree_base or branch");
    }
    if p.branch.is_some() && p.worktree_base.is_none() {
        bail!("worktree_base is required when branch is set");
    }
    let worktree_base = p
        .worktree_base
        .as_deref()
        .map(|v| validate_cli_token("worktree_base", v))
        .transpose()?;
    let branch = p
        .branch
        .as_deref()
        .map(|v| validate_cli_token("branch", v))
        .transpose()?;
    let title = p
        .title
        .as_deref()
        .map(|t| compact_one_line(t, 80))
        .filter(|t| !t.is_empty());
    if title.as_deref().is_some_and(|t| t.starts_with('-')) {
        bail!("invalid title: must not start with '-'");
    }

    let (label, path) = resolve_project(config, &p.project)?;
    let options = LaunchOptions {
        title: title.as_deref(),
        worktree_base,
        branch,
        local: p.local,
        model: config.thread_model.as_ref(),
    };
    let thread_id = host.launch_session(&path, prompt, &options).await?;

    let wait_secs = p.wait_secs.unwrap_or(0).min(MAX_WAIT_SECS);
    let mut out = json!({
        "thread_id": thread_id,
        "project": label,
        "status": "starting",
        "busy": true,
    });
    if wait_secs > 0
        && let Some(snap) = wait_for_reply(host, &thread_id, 0, 0, None, wait_secs).await
    {
        out["status"] = json!(snap.status);
        out["busy"] = json!(snap.busy);
        if let Some(reply) = snap.reply {
            out["reply"] = json!(reply);
        }
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadSendParams {
    thread_id: String,
    message: String,
    wait_secs: Option<u64>,
}

async fn handle_thread_send(host: &dyn InteractiveHost, params: Value) -> Result<Value> {
    let p: ThreadSendParams = serde_json::from_value(params)?;
    let thread_id = validate_cli_token("thread_id", &p.thread_id)?;
    let message = p.message.trim();
    if message.is_empty() {
        bail!("message must not be empty");
    }
    if message.chars().count() > MAX_PROMPT_CHARS {
        bail!("message exceeds {MAX_PROMPT_CHARS} characters");
    }

    let wait_secs = p.wait_secs.unwrap_or(0).min(MAX_WAIT_SECS);
    let (before_runs, before_asst_count, before_asst_run) = if wait_secs > 0 {
        let Some(before) = host.read_session(thread_id, 8).await? else {
            bail!("thread {thread_id} not found");
        };
        let runs = before.run_count.unwrap_or(0);
        let (asst_count, latest_asst) = assistant_message_state(&before);
        let asst_run = latest_asst.and_then(|(run_id, _)| run_id);
        (runs, asst_count, asst_run)
    } else {
        (0, 0, None)
    };

    if !host.send_remote_message(thread_id, message).await? {
        bail!("thread {thread_id} not found");
    }

    let mut out = json!({
        "thread_id": thread_id,
        "sent": true,
        "status": "queued",
        "busy": true,
    });
    if wait_secs > 0
        && let Some(snap) = wait_for_reply(
            host,
            thread_id,
            before_runs,
            before_asst_count,
            before_asst_run.as_deref(),
            wait_secs,
        )
        .await
    {
        out["status"] = json!(snap.status);
        out["busy"] = json!(snap.busy);
        if let Some(reply) = snap.reply {
            out["reply"] = json!(reply);
        }
    }
    Ok(out)
}

struct WaitSnapshot {
    status: String,
    busy: bool,
    reply: Option<String>,
}

async fn wait_for_reply(
    host: &dyn InteractiveHost,
    thread_id: &str,
    before_runs: u64,
    before_asst_count: usize,
    before_asst_run: Option<&str>,
    wait_secs: u64,
) -> Option<WaitSnapshot> {
    let deadline = Instant::now() + Duration::from_secs(wait_secs);
    let mut last: Option<WaitSnapshot> = None;
    loop {
        if let Ok(Some(detail)) = host.read_session(thread_id, 8).await {
            let status = detail.status.clone();
            let busy = detail.busy;
            let runs = detail.run_count.unwrap_or(0);
            let (asst_count, latest_asst) = assistant_message_state(&detail);
            // Only count an assistant message as a new reply when its runId changed from the
            // prior assistant message's runId, or when a new assistant message appeared where
            // none existed before. Never mistake a bumped `runCount` with the previous turn's
            // assistant message for a new reply.
            let has_new_reply = latest_asst.as_ref().is_some_and(|(run_id, _)| {
                match (before_asst_run, run_id.as_deref()) {
                    (Some(prev), Some(curr)) => curr != prev,
                    (None, _) => before_asst_count == 0 || asst_count > before_asst_count,
                    (Some(_), None) => asst_count > before_asst_count,
                }
            });
            let reply = if has_new_reply {
                latest_asst.map(|(_, text)| truncate_chars(&text, MAX_INLINE_REPLY_CHARS))
            } else {
                None
            };
            let done = !busy && (has_new_reply || runs > before_runs);
            last = Some(WaitSnapshot {
                status,
                busy,
                reply,
            });
            if done {
                return last;
            }
        }
        let now = Instant::now();
        if now >= deadline {
            return last;
        }
        tokio::time::sleep(Duration::from_secs(1).min(deadline - now)).await;
    }
}

fn assistant_message_state(detail: &SessionDetail) -> (usize, Option<(Option<String>, String)>) {
    let mut count = 0usize;
    let mut latest = None;
    for m in &detail.messages {
        if m.role == "assistant" && !m.text.is_empty() {
            count += 1;
            latest = Some((m.run_id.clone(), m.text.clone()));
        }
    }
    (count, latest)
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
    use crate::interactive_host::t3::rpc_host;
    use crate::t3::T3Cli;

    #[cfg(unix)]
    fn fake_t3(dir: &Path, script: &str) -> Arc<dyn InteractiveHost> {
        let bin = dir.join("t3");
        crate::test_script::write_script(&bin, script);
        rpc_host(T3Cli::locate(Some(&bin)))
    }

    #[test]
    fn projects_list_deduplicates_and_resolves_short_names() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("agent-board");
        std::fs::create_dir_all(&repo).unwrap();
        let mut config = Config::default();
        config
            .projects
            .insert("github.com/syz51/agent-board".into(), repo.clone());
        config
            .board_projects
            .insert("board-feedback".parse().unwrap(), repo.clone());

        let listed = handle_projects_list(&config).unwrap();
        assert_eq!(listed["projects"].as_array().unwrap().len(), 1);
        assert_eq!(listed["projects"][0]["name"], "agent-board");

        let (label, resolved) = resolve_project(&config, "agent-board").unwrap();
        assert_eq!(label, "agent-board");
        assert_eq!(resolved, repo);

        let (board_label, board_resolved) = resolve_project(&config, "board-feedback").unwrap();
        assert_eq!(board_label, "board-feedback");
        assert_eq!(board_resolved, repo);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn thread_read_unwraps_t3_prompt_and_keeps_contiguous_newest_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let wrapped = "<t3_code_instructions>\nHUGE SYSTEM PROMPT\n</t3_code_instructions>\n\n<user_request>\nCheck disk space\n</user_request>\n<runtime_info>info</runtime_info>";
        // M0 is tiny (2 chars), M1 is 300 chars, M2 is 400 chars: with max_chars=500,
        // M2 fits (remaining=100 < 200), so M1 AND M0 must both be omitted (no middle gap!).
        let payload = json!({
            "thread": {
                "threadId": "thr-1",
                "title": "Disk Check",
                "status": "idle",
                "activeRunId": null,
                "runCount": 2,
                "archived": false,
                "settled": false,
                "updatedAt": "2026-11-25T10:00:00Z"
            },
            "messages": [
                { "role": "user", "runId": "r0", "text": "ok" },
                { "role": "user", "runId": "r1", "text": "m".repeat(300) },
                { "role": "user", "runId": "r2", "text": wrapped },
                { "role": "assistant", "runId": "r2", "text": "a".repeat(400) }
            ]
        });
        let json_path = dir.path().join("show.json");
        std::fs::write(&json_path, payload.to_string()).unwrap();
        let script = format!("#!/bin/sh\ncat '{}'\n", json_path.display());
        let t3 = fake_t3(dir.path(), &script);
        let call = DeviceRpcCall {
            id: "rpc-1".into(),
            method: "t3.thread.read".into(),
            params: json!({ "thread_id": "thr-1", "messages": 6, "max_chars": 500 }),
            timeout_secs: 10,
        };
        let reply = handle_call(Some(t3.as_ref()), &Config::default(), &call).await;
        assert!(reply.ok, "{reply:?}");
        let res = reply.result.unwrap();
        let msgs = res["messages"].as_array().unwrap();
        // Contiguous newest suffix: unwrapped user message + 400-char assistant reply fit (416 <= 500);
        // remaining is 84 (< 200), so BOTH the 300-char middle message AND the 2-char "ok" are omitted!
        assert_eq!(msgs.len(), 2, "{res}");
        assert_eq!(msgs[0]["text"], "Check disk space");
        assert_eq!(msgs[1]["text"].as_str().unwrap().len(), 400);
        assert_eq!(res["omitted_messages"], 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_rejects_leading_hyphen_flag_injection_before_spawning_t3() {
        let dir = tempfile::tempdir().unwrap();
        let t3 = fake_t3(dir.path(), "#!/bin/sh\necho SHOULD_NOT_RUN >&2; exit 0\n");

        for (method, params) in [
            ("t3.thread.read", json!({ "thread_id": "--help" })),
            (
                "t3.thread.send",
                json!({ "thread_id": "--help", "message": "hi" }),
            ),
            (
                "t3.thread.launch",
                json!({ "project": "--base-dir", "prompt": "hi" }),
            ),
            (
                "t3.thread.launch",
                json!({ "project": "p", "prompt": "hi", "worktree_base": "--local" }),
            ),
            (
                "t3.thread.launch",
                json!({ "project": "p", "prompt": "hi", "worktree_base": "main", "branch": "--json" }),
            ),
            (
                "t3.thread.launch",
                json!({ "project": "p", "prompt": "hi", "title": "--output-schema" }),
            ),
        ] {
            let call = DeviceRpcCall {
                id: "rpc-flag".into(),
                method: method.into(),
                params,
                timeout_secs: 5,
            };
            let reply = handle_call(Some(t3.as_ref()), &Config::default(), &call).await;
            assert!(
                !reply.ok,
                "{method} should reject flag injection: {reply:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn thread_send_wait_does_not_return_previous_turns_assistant_reply() {
        let dir = tempfile::tempdir().unwrap();
        // Simulates r2 starting (runCount increments from 1 -> 2) and finishing without a new
        // assistant message while r1's old assistant message is still in `messages`.
        let count_file = dir.path().join("calls");
        let script = format!(
            r#"#!/bin/sh
cmd="$1 $2"
if [ "$cmd" = "thread send" ]; then
  cat > /dev/null
  exit 0
fi
n=0
if [ -f '{cf}' ]; then n=$(cat '{cf}'); fi
n=$((n + 1))
echo "$n" > '{cf}'
if [ "$n" -eq 1 ]; then
  printf '%s\n' '{{"thread":{{"threadId":"thr-1","status":"idle","activeRunId":null,"runCount":1}},"messages":[{{"role":"assistant","runId":"r1","text":"OLD REPLY FROM TURN 1"}}]}}'
else
  printf '%s\n' '{{"thread":{{"threadId":"thr-1","status":"failed","activeRunId":null,"runCount":2}},"messages":[{{"role":"assistant","runId":"r1","text":"OLD REPLY FROM TURN 1"}}]}}'
fi
"#,
            cf = count_file.display()
        );
        let t3 = fake_t3(dir.path(), &script);
        let call = DeviceRpcCall {
            id: "rpc-send".into(),
            method: "t3.thread.send".into(),
            params: json!({
                "thread_id": "thr-1",
                "message": "Second turn",
                "wait_secs": 2
            }),
            timeout_secs: 5,
        };
        let reply = handle_call(Some(t3.as_ref()), &Config::default(), &call).await;
        assert!(reply.ok, "{reply:?}");
        let res = reply.result.unwrap();
        assert_eq!(res["status"], "failed");
        assert!(
            res.get("reply").is_none(),
            "must not return stale r1 reply for r2: {res}"
        );
    }

    #[tokio::test]
    async fn device_rpc_deduplicates_unreachable_warns_and_keeps_server_error_warns() {
        use crate::daemon::reachability::{ReachabilityPolicy, test_capture::LogCapture};
        use axum::{Router, http::StatusCode, routing::get};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing::Level;

        let dir = tempfile::tempdir().unwrap();
        let t3 = fake_t3(dir.path(), "#!/bin/sh\nexit 0\n");
        let device: DeviceName = "test-mac".parse().unwrap();
        let (_cfg_tx, cfg_rx) = watch::channel(Config::default());

        // 1. Unreachable closed port: burst emits 1 initial WARN, suppresses repeats to DEBUG,
        //    and wakes immediately on shared recovery notification.
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_url = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);

        let policy = ReachabilityPolicy {
            summary_every: Duration::from_secs(600),
            max_backoff: Duration::from_secs(10),
            event_stream_max_backoff: Duration::from_secs(10),
        };
        let reach = Arc::new(ServerReachability::with_policy(policy));
        let (capture, subscriber) = LogCapture::new();
        let (stopper, shutdown) = Shutdown::manual();
        let client = Client::new(
            &closed_url,
            "tok".into(),
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();

        let handle = tracing::subscriber::with_default(subscriber, || {
            spawn_with_options(
                client,
                device.clone(),
                cfg_rx.clone(),
                Some(Arc::clone(&t3)),
                shutdown,
                Arc::clone(&reach),
                1,
                Duration::from_millis(10),
                Duration::from_millis(20),
            )
        });

        // Wait until at least 3 suppressed DEBUG events have accumulated (exponential backoff:
        // 10ms + 20ms + 40ms = ~70ms; next wait will be 80ms/160ms).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::DEBUG) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed device_rpc unreachable failures: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "unreachable burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );
        assert!(reach.is_unreachable());

        // Signal recovery from another loop: must emit INFO and wake the sleeping poll loop.
        let debug_before_recovery = capture.count_level(Level::DEBUG);
        let (rec_capture, rec_subscriber) = LogCapture::new();
        tracing::subscriber::with_default(rec_subscriber, || {
            assert!(reach.record_reachable(ReachabilityLoop::EventStream, reach.now()));
        });
        assert_eq!(rec_capture.count_level(Level::INFO), 1);

        // Because the closed port is still closed, waking immediately causes a fresh initial
        // WARN within well under the multi-second backoff!
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "device_rpc did not wake promptly after recovery (debug before={debug_before_recovery}, events={:?})",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
        let _ = handle.await;

        // 2. Non-unreachable HTTP 500 ServerError: every poll failure logs WARN without suppression.
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let app = Router::new().route(
            "/v1/devices/{device}/rpc/poll",
            get(move || {
                let hits_srv = Arc::clone(&hits_srv);
                async move {
                    hits_srv.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        axum::Json(serde_json::json!({
                            "code": "internal",
                            "message": "db offline"
                        })),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let reach500 = Arc::new(ServerReachability::with_policy(policy));
        let (capture500, subscriber500) = LogCapture::new();
        let (stopper500, shutdown500) = Shutdown::manual();
        let client500 = Client::new(
            &format!("http://{addr}"),
            "tok".into(),
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();
        let handle500 = tracing::subscriber::with_default(subscriber500, || {
            spawn_with_options(
                client500,
                device,
                cfg_rx,
                Some(t3),
                shutdown500,
                Arc::clone(&reach500),
                1,
                Duration::from_millis(10),
                Duration::from_millis(10),
            )
        });
        let deadline500 = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture500.count_level(Level::WARN) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline500,
                "HTTP 500 errors must continue logging WARN without suppression: hits={}, warns={:?}",
                hits.load(Ordering::SeqCst),
                capture500.messages_at(Level::WARN)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!reach500.is_unreachable());
        stopper500.stop();
        let _ = handle500.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn device_rpc_handles_none_interactive_host_and_custom_mock_host() {
        use crate::interactive_host::{
            NO_INTERACTIVE_HOST_MARKER, RecentMessages, SessionInfo, SessionMessage,
        };
        use board_proto::AgentSource;
        use futures_util::future::BoxFuture;
        use std::sync::Mutex;

        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("demo-repo");
        std::fs::create_dir_all(&repo).unwrap();
        let mut cfg = Config::default();
        cfg.projects
            .insert("github.com/acme/demo-repo".into(), repo.clone());

        // 1. With `InteractiveHost = None` (pure ACP host), all 5 interactive thread RPCs
        //    return a clear, actionable error containing NO_INTERACTIVE_HOST_MARKER.
        for (method, params) in [
            ("t3.projects.list", json!({})),
            ("t3.threads.list", json!({})),
            ("t3.thread.read", json!({"thread_id": "s-1"})),
            (
                "t3.thread.launch",
                json!({"project": "demo-repo", "prompt": "hello"}),
            ),
            (
                "t3.thread.send",
                json!({"thread_id": "s-1", "message": "ping"}),
            ),
        ] {
            let reply = handle_call(
                None,
                &cfg,
                &DeviceRpcCall {
                    id: "rpc-none".into(),
                    method: method.into(),
                    params,
                    timeout_secs: 5,
                },
            )
            .await;
            assert!(!reply.ok, "{method} should fail when InteractiveHost=None");
            let err = reply.error.unwrap_or_default().to_ascii_lowercase();
            assert!(
                err.contains(NO_INTERACTIVE_HOST_MARKER),
                "{method} error should mention {NO_INTERACTIVE_HOST_MARKER:?}: {err}"
            );
        }

        // 2. A non-T3 InteractiveHost plugin (`herder`) works end-to-end through device_rpc
        //    with zero T3 binaries or T3 JSON formats involved.
        #[derive(Default)]
        struct MockHerderHost {
            launched: Mutex<Vec<String>>,
            sent: Mutex<Vec<(String, String)>>,
        }

        impl InteractiveHost for MockHerderHost {
            fn kind(&self) -> &'static str {
                "herder"
            }
            fn agent_source(&self) -> AgentSource {
                AgentSource::Herder
            }
            fn native_id_key(&self) -> &'static str {
                "herder_session"
            }
            fn session_info<'a>(
                &'a self,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
                Box::pin(async { Ok(None) })
            }
            fn send<'a>(
                &'a self,
                sid: &'a str,
                msg: &'a str,
                _: crate::t3::SendMode,
            ) -> BoxFuture<'a, Result<()>> {
                self.sent
                    .lock()
                    .unwrap()
                    .push((sid.to_owned(), msg.to_owned()));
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
            fn list_project_sessions<'a>(
                &'a self,
                _: &'a Path,
            ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
                Box::pin(async {
                    Ok(Some(vec![SessionSummary {
                        session_id: "hs-1".into(),
                        title: "Herder session".into(),
                        status: "idle".into(),
                        busy: false,
                        updated_at: "2026-12-25T10:00:00Z".into(),
                        settled: false,
                        open_prs: 0,
                        parent_session_id: None,
                    }]))
                })
            }
            fn read_session<'a>(
                &'a self,
                sid: &'a str,
                _: usize,
            ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
                let sid = sid.to_owned();
                Box::pin(async move {
                    if sid != "hs-1" {
                        return Ok(None);
                    }
                    Ok(Some(SessionDetail {
                        session_id: sid,
                        title: "Herder session".into(),
                        status: "idle".into(),
                        busy: false,
                        archived: false,
                        settled: false,
                        run_count: Some(1),
                        worktree: None,
                        branch: Some("main".into()),
                        updated_at: Some("2026-12-25T10:00:00Z".into()),
                        messages: vec![SessionMessage {
                            role: "assistant".into(),
                            text: "Herder ready.".into(),
                            run_id: Some("r1".into()),
                        }],
                    }))
                })
            }
            fn launch_session<'a>(
                &'a self,
                _: &'a Path,
                prompt: &'a str,
                _: &'a LaunchOptions<'a>,
            ) -> BoxFuture<'a, Result<String>> {
                self.launched.lock().unwrap().push(prompt.to_owned());
                Box::pin(async { Ok("hs-2".to_owned()) })
            }
            fn send_remote_message<'a>(
                &'a self,
                sid: &'a str,
                msg: &'a str,
            ) -> BoxFuture<'a, Result<bool>> {
                if sid != "hs-1" {
                    return Box::pin(async { Ok(false) });
                }
                self.sent
                    .lock()
                    .unwrap()
                    .push((sid.to_owned(), msg.to_owned()));
                Box::pin(async { Ok(true) })
            }
        }

        let host = MockHerderHost::default();
        let listed = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-list".into(),
                method: "t3.threads.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(listed.ok, "{listed:?}");
        assert_eq!(listed.result.unwrap()["threads"][0]["thread_id"], "hs-1");

        let read = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-read".into(),
                method: "t3.thread.read".into(),
                params: json!({"thread_id": "hs-1"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(read.ok, "{read:?}");
        assert_eq!(read.result.unwrap()["messages"][0]["text"], "Herder ready.");

        let launched = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-launch".into(),
                method: "t3.thread.launch".into(),
                params: json!({"project": "demo-repo", "prompt": "Start work"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(launched.ok, "{launched:?}");
        assert_eq!(launched.result.unwrap()["thread_id"], "hs-2");
        assert_eq!(host.launched.lock().unwrap().as_slice(), &["Start work"]);

        let sent = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-send".into(),
                method: "t3.thread.send".into(),
                params: json!({"thread_id": "hs-1", "message": "Continue"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(sent.ok, "{sent:?}");
        assert_eq!(
            host.sent.lock().unwrap().as_slice(),
            &[("hs-1".to_owned(), "Continue".to_owned())]
        );

        let missing_send = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-miss".into(),
                method: "t3.thread.send".into(),
                params: json!({"thread_id": "hs-nope", "message": "Hi"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(!missing_send.ok);
        assert!(missing_send.error.unwrap().contains("not found"));
    }
}
