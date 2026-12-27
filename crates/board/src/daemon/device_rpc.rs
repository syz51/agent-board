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

use crate::client::{Client, is_endpoint_unsupported, is_transient_unavailable};
use crate::config::{Config, Home};
use crate::daemon::Shutdown;
use crate::daemon::reachability::{ReachabilityLoop, ServerReachability};
use crate::gh::GhCli;
use crate::interactive_host::{
    HostProject, InteractiveHost, LaunchOptions, NO_INTERACTIVE_HOST_ERROR, SessionDetail,
    format_agent_id, host_info,
};
use crate::local_db::LocalDb;
use crate::pr_cli::{PrCommand, execute_local_with_hosts as execute_pr_local_with_hosts};
use crate::pr_watch::PrWatchHosts;
use crate::t3::SendMode;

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

/// Like [`spawn`] with an explicit `$BOARD_HOME` for local `pr.*` and `task.surface` state.
pub fn spawn_with_home(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    host: Option<Arc<dyn InteractiveHost>>,
    home: Home,
    shutdown: Shutdown,
) -> JoinHandle<()> {
    spawn_with_reachability_and_home(
        client,
        device,
        config_rx,
        host,
        Vec::new(),
        home,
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
        Vec::new(),
        Home::from_env().ok(),
        shutdown,
        reachability,
        DEVICE_RPC_POLL_WAIT_SECS_DEFAULT,
        ERROR_BACKOFF_FIRST,
        ERROR_BACKOFF_MAX,
    )
}

/// Like [`spawn_with_reachability`] with an explicit `$BOARD_HOME` and secondary interactive hosts
/// for local `pr.*` RPC state and multi-host webhook routing.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_with_reachability_and_home(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    host: Option<Arc<dyn InteractiveHost>>,
    extra_hosts: Vec<Arc<dyn InteractiveHost>>,
    home: Home,
    shutdown: Shutdown,
    reachability: Arc<ServerReachability>,
) -> JoinHandle<()> {
    spawn_with_options(
        client,
        device,
        config_rx,
        host,
        extra_hosts,
        Some(home),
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
    extra_hosts: Vec<Arc<dyn InteractiveHost>>,
    home: Option<Home>,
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
                        let extra_hosts = extra_hosts.clone();
                        let home = home.clone();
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
                            let extra_refs: Vec<&dyn InteractiveHost> =
                                extra_hosts.iter().map(Arc::as_ref).collect();
                            let reply = match tokio::time::timeout_at(
                                deadline,
                                handle_call_with_client(
                                    host.as_deref(),
                                    &extra_refs,
                                    &cfg,
                                    &call,
                                    Some((&client, &device)),
                                    home.as_ref(),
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
                Err(err) if is_transient_unavailable(&err) => {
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
    handle_call_with_client(host, &[], config, call, None, None).await
}

/// Dispatches one polled [`DeviceRpcCall`] locally with an explicit `$BOARD_HOME` (used by
/// `pr.*` RPCs in tests and the daemon).
pub async fn handle_call_with_home(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    call: &DeviceRpcCall,
    home: &Home,
) -> DeviceRpcReply {
    handle_call_with_client(host, &[], config, call, None, Some(home)).await
}

/// Dispatches one polled [`DeviceRpcCall`] locally with an explicit `$BOARD_HOME` and secondary
/// interactive hosts (used for multi-host `pr.*` RPC routing in tests and the daemon).
pub async fn handle_call_with_home_and_hosts(
    host: Option<&dyn InteractiveHost>,
    extra_hosts: &[&dyn InteractiveHost],
    config: &Config,
    call: &DeviceRpcCall,
    home: &Home,
) -> DeviceRpcReply {
    handle_call_with_client(host, extra_hosts, config, call, None, Some(home)).await
}

fn require_host(host: Option<&dyn InteractiveHost>) -> Result<&dyn InteractiveHost> {
    host.filter(|h| h.kind() != "none")
        .ok_or_else(|| anyhow::anyhow!(NO_INTERACTIVE_HOST_ERROR))
}

async fn handle_call_with_client(
    host: Option<&dyn InteractiveHost>,
    extra_hosts: &[&dyn InteractiveHost],
    config: &Config,
    call: &DeviceRpcCall,
    report_target: Option<(&Client, &DeviceName)>,
    home: Option<&Home>,
) -> DeviceRpcReply {
    let outcome = match call.method.as_str() {
        "host.info" => handle_host_info(host, config).await,
        "host.projects.list" | "t3.projects.list" => match require_host(host) {
            Ok(h) => handle_projects_list(h, config).await,
            Err(err) => Err(err),
        },
        "host.sessions.list" => match require_host(host) {
            Ok(h) => handle_sessions_list(h, config, call.params.clone(), true).await,
            Err(err) => Err(err),
        },
        "t3.threads.list" => match require_host(host) {
            Ok(h) => handle_sessions_list(h, config, call.params.clone(), false).await,
            Err(err) => Err(err),
        },
        "host.session.read" | "t3.thread.read" => match require_host(host) {
            Ok(h) => handle_session_read(h, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "host.session.launch" | "t3.thread.launch" => match require_host(host) {
            Ok(h) => handle_session_launch(h, config, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "host.session.send" | "t3.thread.send" => match require_host(host) {
            Ok(h) => handle_session_send(h, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "host.session.interrupt" => match require_host(host) {
            Ok(h) => handle_session_interrupt(h, call.params.clone()).await,
            Err(err) => Err(err),
        },
        "task.surface" => match require_host(host) {
            Ok(h) => {
                crate::task_surface::handle_task_surface_rpc(h, config, home, call.params.clone())
                    .await
            }
            Err(err) => Err(err),
        },
        "host.report_now" => handle_host_report_now(config, report_target).await,
        "pr.watch" | "pr.unwatch" | "pr.list" | "pr.poll" | "pr.webhook" => {
            handle_pr_rpc(
                host,
                extra_hosts,
                config,
                home,
                &call.method,
                call.params.clone(),
            )
            .await
        }
        "secret.deliver" => handle_secret_deliver(host, config, call.params.clone()).await,
        "secret.cancel" => handle_secret_cancel(host, config, call.params.clone()).await,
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

async fn handle_host_info(host: Option<&dyn InteractiveHost>, config: &Config) -> Result<Value> {
    let info = host_info(host, config).await;
    Ok(serde_json::to_value(info)?)
}

#[derive(Deserialize)]
struct SecretDeliverParams {
    request_id: String,
    session: String,
    #[serde(default)]
    agent: Option<board_proto::AgentId>,
    label: String,
    #[serde(default)]
    fields_count: usize,
    values: BTreeMap<String, String>,
    ttl_secs: u64,
    #[serde(default)]
    sudo_scope: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    wake: bool,
}

async fn handle_secret_deliver(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    params: Value,
) -> Result<Value> {
    let vault = crate::secret::SecretVault::from_env()?;
    handle_secret_deliver_with_vault(host, config, params, &vault).await
}

#[allow(clippy::disallowed_methods)]
pub async fn handle_secret_deliver_with_vault(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    params: Value,
    vault: &crate::secret::SecretVault,
) -> Result<Value> {
    let mut p: SecretDeliverParams = serde_json::from_value(params)?;
    let now = chrono::Utc::now();
    let saved = match vault.write_secret(
        &p.session,
        &p.request_id,
        &p.label,
        p.fields_count,
        &mut p.values,
        p.ttl_secs,
        p.sudo_scope,
        p.idempotency_key,
        now,
    ) {
        Ok(s) => s,
        Err(err) => {
            crate::secret::zeroize_values(&mut p.values);
            return Err(err);
        }
    };
    if let Some(sock) = crate::secret::default_desktop_socket_path() {
        crate::secret::desktop_cancel_secret_prompt(&sock, &p.request_id).await;
    }
    let file_str = saved.file.display().to_string();
    let woken = if p.wake {
        let msg = crate::secret::format_secret_wake_message(
            &p.label,
            &p.request_id,
            board_proto::SecretPromptStatus::Saved,
            Some(&file_str),
            Some(saved.expires_at),
        );
        crate::secret::wake_session(host, config, p.agent.as_ref(), &msg).await
    } else {
        false
    };
    Ok(json!({
        "status": "saved",
        "file": file_str,
        "expires_at": saved.expires_at,
        "woken": woken,
    }))
}

#[derive(Deserialize)]
struct SecretCancelParams {
    request_id: String,
    #[serde(default)]
    agent: Option<board_proto::AgentId>,
    #[serde(default)]
    label: String,
    #[serde(default)]
    status: Option<board_proto::SecretPromptStatus>,
    #[serde(default)]
    wake: bool,
}

async fn handle_secret_cancel(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    params: Value,
) -> Result<Value> {
    let p: SecretCancelParams = serde_json::from_value(params)?;
    if let Some(sock) = crate::secret::default_desktop_socket_path() {
        crate::secret::desktop_cancel_secret_prompt(&sock, &p.request_id).await;
    }
    let woken = if p.wake {
        let status = p
            .status
            .unwrap_or(board_proto::SecretPromptStatus::Cancelled);
        let msg =
            crate::secret::format_secret_wake_message(&p.label, &p.request_id, status, None, None);
        crate::secret::wake_session(host, config, p.agent.as_ref(), &msg).await
    } else {
        false
    };
    Ok(json!({ "ok": true, "woken": woken }))
}

#[allow(clippy::disallowed_methods)] // device RPC boundary timestamp
async fn handle_pr_rpc(
    host: Option<&dyn InteractiveHost>,
    extra_hosts: &[&dyn InteractiveHost],
    config: &Config,
    explicit_home: Option<&Home>,
    method: &str,
    params: Value,
) -> Result<Value> {
    let owned_home;
    let home = match explicit_home {
        Some(h) => h,
        None => {
            owned_home = Home::from_env()?;
            &owned_home
        }
    };
    let db = LocalDb::open_for_home(home)?;
    let gh = GhCli::locate();
    let now = chrono::Utc::now();
    let cmd = match method {
        "pr.watch" => {
            let pr_url = params["pr_url"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("pr.watch requires pr_url"))?
                .to_owned();
            let session = params["session_id"]
                .as_str()
                .or_else(|| params["session"].as_str())
                .map(str::to_owned);
            let project = params["project"].as_str().map(PathBuf::from);
            let task = params["task"]
                .as_str()
                .map(|s| s.parse::<board_proto::TaskId>())
                .transpose()?;
            let max_cycles = params["max_cycles"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok());
            let ignore_bots = params["ignore_bots"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect();
            let resume = params["resume"].as_bool().unwrap_or(false);
            let no_initial_fetch = params["no_initial_fetch"].as_bool().unwrap_or(false);
            PrCommand::Watch {
                pr_url,
                session,
                project,
                task,
                max_cycles,
                ignore_bots,
                resume,
                no_initial_fetch,
            }
        }
        "pr.unwatch" => {
            let pr_url = params["pr_url"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("pr.unwatch requires pr_url"))?
                .to_owned();
            let session = params["session_id"]
                .as_str()
                .or_else(|| params["session"].as_str())
                .map(str::to_owned);
            PrCommand::Unwatch { pr_url, session }
        }
        "pr.list" => PrCommand::List {
            all: params["all"].as_bool().unwrap_or(false),
            session: params["session_id"]
                .as_str()
                .or_else(|| params["session"].as_str())
                .map(str::to_owned),
        },
        "pr.poll" => PrCommand::Poll {
            pr_url: params["pr_url"].as_str().map(str::to_owned),
        },
        "pr.webhook" => {
            let payload_val = params.get("payload").unwrap_or(&params);
            let payload = Some(serde_json::to_string(payload_val)?);
            let event = params["event"].as_str().map(str::to_owned);
            PrCommand::Notify { payload, event }
        }
        other => bail!("unsupported pr RPC method {other:?}"),
    };
    let hosts = PrWatchHosts::new(host, extra_hosts);
    let out = execute_pr_local_with_hosts(home, &db, hosts, &gh, config, cmd, now)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let mut val = out.json;
    if let Some(obj) = val.as_object_mut() {
        obj.entry("summary".to_owned())
            .or_insert_with(|| Value::String(out.text));
    }
    Ok(val)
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
pub(crate) struct ProjectEntry {
    pub(crate) name: String,
    pub(crate) key: String,
    pub(crate) path: PathBuf,
    pub(crate) kind: &'static str,
    pub(crate) exists: bool,
    pub(crate) default_branch: Option<String>,
}

fn normalized_path_key(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.components().collect())
}

pub(crate) fn configured_projects(config: &Config) -> Vec<ProjectEntry> {
    let mut by_path: BTreeMap<PathBuf, ProjectEntry> = BTreeMap::new();
    for (repo_key, path) in &config.projects {
        let name = short_project_name(repo_key, path);
        let default_branch = detect_default_branch(config, repo_key, &name, path);
        by_path
            .entry(normalized_path_key(path))
            .or_insert_with(|| ProjectEntry {
                name,
                key: repo_key.clone(),
                path: path.clone(),
                kind: "repo",
                exists: path.is_dir(),
                default_branch,
            });
    }
    for (slug, path) in &config.board_projects {
        let slug_str = slug.to_string();
        let default_branch = detect_default_branch(config, &slug_str, &slug_str, path);
        by_path
            .entry(normalized_path_key(path))
            .or_insert_with(|| ProjectEntry {
                name: slug_str.clone(),
                key: slug_str,
                path: path.clone(),
                kind: "board",
                exists: path.is_dir(),
                default_branch,
            });
    }
    let mut list: Vec<ProjectEntry> = by_path.into_values().collect();
    list.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.path.cmp(&b.path)));
    list
}

fn merge_projects(
    config: &Config,
    host_kind: &'static str,
    host_projects: Vec<HostProject>,
) -> Vec<ProjectEntry> {
    let mut by_path: BTreeMap<PathBuf, ProjectEntry> = configured_projects(config)
        .into_iter()
        .map(|entry| (normalized_path_key(&entry.path), entry))
        .collect();

    for hp in host_projects {
        if hp.path.as_os_str().is_empty() {
            continue;
        }
        let norm = normalized_path_key(&hp.path);
        by_path.entry(norm).or_insert_with(|| {
            let key = {
                let trimmed = hp.id.trim();
                if trimmed.is_empty() {
                    hp.path.display().to_string()
                } else {
                    trimmed.to_owned()
                }
            };
            let name = {
                let trimmed = hp.name.trim();
                if trimmed.is_empty() {
                    short_project_name(&key, &hp.path)
                } else {
                    trimmed.to_owned()
                }
            };
            let exists = hp.path.is_dir();
            let default_branch = detect_default_branch(config, &key, &name, &hp.path);
            ProjectEntry {
                name,
                key,
                path: hp.path,
                kind: host_kind,
                exists,
                default_branch,
            }
        });
    }

    let mut list: Vec<ProjectEntry> = by_path.into_values().collect();
    list.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.path.cmp(&b.path)));
    list
}

pub(crate) async fn effective_projects(
    host: &dyn InteractiveHost,
    config: &Config,
) -> Result<Vec<ProjectEntry>> {
    let host_projects = host.list_host_projects().await?;
    Ok(merge_projects(config, host.kind(), host_projects))
}

fn detect_default_branch(config: &Config, key: &str, name: &str, path: &Path) -> Option<String> {
    for candidate in [key, name] {
        if let Some((_, branch)) = config
            .project_base_branches
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(candidate))
        {
            return Some(branch.clone());
        }
    }
    let git_dir = resolve_git_dir(path)?;
    if let Ok(raw) = std::fs::read_to_string(git_dir.join("refs/remotes/origin/HEAD"))
        && let Some(branch) = raw
            .trim()
            .strip_prefix("ref: refs/remotes/origin/")
            .filter(|s| !s.is_empty())
    {
        return Some(branch.to_owned());
    }
    if let Ok(raw) = std::fs::read_to_string(git_dir.join("HEAD"))
        && let Some(branch) = raw
            .trim()
            .strip_prefix("ref: refs/heads/")
            .filter(|s| !s.is_empty())
    {
        return Some(branch.to_owned());
    }
    None
}

fn resolve_git_dir(path: &Path) -> Option<PathBuf> {
    let dot_git = path.join(".git");
    if dot_git.is_dir() {
        return Some(dot_git);
    }
    if dot_git.is_file() {
        let raw = std::fs::read_to_string(&dot_git).ok()?;
        let rel = raw.trim().strip_prefix("gitdir:")?.trim();
        if rel.is_empty() {
            return None;
        }
        let target = PathBuf::from(rel);
        return Some(if target.is_absolute() {
            target
        } else {
            path.join(target)
        });
    }
    None
}

fn short_project_name(key: &str, path: &Path) -> String {
    key.rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .or_else(|| path.file_name().and_then(|n| n.to_str()))
        .unwrap_or(key)
        .to_owned()
}

fn match_project_entry(
    config: &Config,
    projects: &[ProjectEntry],
    q: &str,
) -> Option<(String, PathBuf)> {
    // 1. Exact path match (absolute paths only — never canonicalize a relative project name
    //    against the process CWD).
    let q_as_path = Path::new(q);
    if q_as_path.is_absolute() {
        let q_path = normalized_path_key(q_as_path);
        if let Some(p) = projects
            .iter()
            .find(|p| p.path == q_as_path || normalized_path_key(&p.path) == q_path)
        {
            return Some((p.name.clone(), p.path.clone()));
        }
    }
    // 2. Exact repo key or board slug match (case-insensitive).
    if let Some((k, path)) = config
        .projects
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(q))
    {
        return Some((short_project_name(k, path), path.clone()));
    }
    if let Some((slug, path)) = config
        .board_projects
        .iter()
        .find(|(s, _)| s.as_str().eq_ignore_ascii_case(q))
    {
        return Some((slug.to_string(), path.clone()));
    }
    let key_matches: Vec<&ProjectEntry> = projects
        .iter()
        .filter(|p| p.key.eq_ignore_ascii_case(q))
        .collect();
    if key_matches.len() == 1 {
        let p = key_matches[0];
        return Some((p.name.clone(), p.path.clone()));
    }
    if key_matches.len() > 1 {
        return None;
    }
    // 3. Exact display/short name match (e.g. "agent-board" or "orca-plugins").
    let q_lower = q.to_ascii_lowercase();
    let short_matches: Vec<&ProjectEntry> = projects
        .iter()
        .filter(|p| p.name.eq_ignore_ascii_case(&q_lower))
        .collect();
    if short_matches.len() == 1 {
        let p = short_matches[0];
        return Some((p.name.clone(), p.path.clone()));
    }
    if short_matches.is_empty() {
        let key_short_matches: Vec<&ProjectEntry> = projects
            .iter()
            .filter(|p| short_project_name(&p.key, &p.path).eq_ignore_ascii_case(&q_lower))
            .collect();
        if key_short_matches.len() == 1 {
            let p = key_short_matches[0];
            return Some((p.name.clone(), p.path.clone()));
        }
    }
    None
}

fn resolve_direct_abs_path(q: &str) -> Option<(String, PathBuf)> {
    let as_path = Path::new(q);
    if as_path.is_absolute() && as_path.is_dir() {
        let label = as_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(q)
            .to_owned();
        return Some((label, as_path.to_path_buf()));
    }
    None
}

#[cfg(test)]
pub(crate) fn resolve_project(config: &Config, query: &str) -> Result<(String, PathBuf)> {
    let q = query.trim();
    if q.is_empty() || q.starts_with('-') {
        bail!("invalid project {q:?}");
    }
    let projects = configured_projects(config);
    if let Some(matched) = match_project_entry(config, &projects, q) {
        return Ok(matched);
    }
    if let Some(direct) = resolve_direct_abs_path(q) {
        return Ok(direct);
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

pub(crate) async fn resolve_project_with_host(
    host: &dyn InteractiveHost,
    config: &Config,
    query: &str,
) -> Result<(String, PathBuf)> {
    let q = query.trim();
    if q.is_empty() || q.starts_with('-') {
        bail!("invalid project {q:?}");
    }
    let configured = configured_projects(config);
    if let Some(matched) = match_project_entry(config, &configured, q) {
        return Ok(matched);
    }

    let projects = match host.list_host_projects().await {
        Ok(host_projects) => merge_projects(config, host.kind(), host_projects),
        Err(err) => {
            if let Some(direct) = resolve_direct_abs_path(q) {
                return Ok(direct);
            }
            return Err(err);
        }
    };
    if let Some(matched) = match_project_entry(config, &projects, q) {
        return Ok(matched);
    }
    if let Some(direct) = resolve_direct_abs_path(q) {
        return Ok(direct);
    }

    let known: Vec<&str> = projects.iter().map(|p| p.name.as_str()).collect();
    if known.is_empty() {
        bail!(
            "unknown project {q:?} (no projects configured in config.toml or registered in {})",
            host.kind()
        );
    }
    bail!(
        "unknown project {q:?}; available on this device: {}",
        known.join(", ")
    )
}

pub(crate) async fn handle_projects_list(
    host: &dyn InteractiveHost,
    config: &Config,
) -> Result<Value> {
    let projects: Vec<Value> = effective_projects(host, config)
        .await?
        .into_iter()
        .map(|p| {
            let path_str = p.path.display().to_string();
            let mut obj = json!({
                "id": p.key,
                "name": p.name,
                "key": p.key,
                "path": path_str,
                "root_path": path_str,
                "kind": p.kind,
            });
            if let Some(branch) = p.default_branch {
                obj["default_branch"] = json!(branch);
            }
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
struct SessionsListParams {
    project: Option<String>,
    status: Option<String>,
    #[serde(default)]
    active: bool,
    limit: Option<u32>,
}

pub(crate) async fn handle_sessions_list(
    host: &dyn InteractiveHost,
    config: &Config,
    params: Value,
    host_envelope: bool,
) -> Result<Value> {
    let p: SessionsListParams = if params.is_null() {
        SessionsListParams::default()
    } else {
        serde_json::from_value(params)?
    };
    let status_filter = match p.status.as_deref() {
        Some(s) => s,
        None if p.active => "running",
        None => "all",
    };
    if !matches!(status_filter, "all" | "running" | "idle") {
        bail!("invalid status filter {status_filter:?}; use all, running, or idle");
    }
    let limit = p.limit.unwrap_or(15).clamp(1, 50) as usize;

    let targets: Vec<(String, PathBuf)> = match p.project.as_deref() {
        Some(proj) => vec![resolve_project_with_host(host, config, proj).await?],
        None => effective_projects(host, config)
            .await?
            .into_iter()
            .filter(|e| e.exists)
            .map(|e| (e.name, e.path))
            .collect(),
    };

    let batch_results = if p.project.is_none() && !targets.is_empty() {
        match host.list_all_project_sessions(&targets).await {
            Some(Ok(batch)) => Some(
                batch
                    .into_iter()
                    .map(|(label, path, sessions)| (label, path, Ok(Some(sessions))))
                    .collect::<Vec<_>>(),
            ),
            Some(Err(err)) => return Err(err),
            None => None,
        }
    } else {
        None
    };

    let results = match batch_results {
        Some(results) => results,
        None => {
            stream::iter(targets)
                .map(|(label, path)| async move {
                    let res = host.list_project_sessions(&path).await;
                    (label, path, res)
                })
                .buffer_unordered(LIST_CONCURRENCY)
                .collect()
                .await
        }
    };

    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut rows: Vec<(String, Value)> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    let mut listed_ok = 0usize;
    let host_kind = host.kind();

    for (label, path, res) in results {
        match res {
            Ok(Some(sessions)) => {
                listed_ok += 1;
                let project_path = path.display().to_string();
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
                    let agent_id = format_agent_id(host, &item.session_id);
                    let cwd = item.cwd.unwrap_or_else(|| project_path.clone());
                    let mut entry = json!({
                        "session_id": item.session_id,
                        "thread_id": item.session_id,
                        "agent_id": agent_id,
                        "host_kind": host_kind,
                        "title": title,
                        "status": item.status,
                        "project": label,
                        "cwd": cwd,
                        "updated_at": item.updated_at,
                    });
                    if let Some(link) = item.deep_link {
                        entry["deep_link"] = json!(link);
                    }
                    if item.settled {
                        entry["settled"] = json!(true);
                    }
                    if item.open_prs > 0 {
                        entry["open_prs"] = json!(item.open_prs);
                    }
                    if let Some(parent) = item.parent_session_id {
                        entry["parent_session_id"] = json!(parent);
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
    let items: Vec<Value> = rows.into_iter().take(limit).map(|(_, v)| v).collect();
    let mut out = if host_envelope {
        json!({
            "sessions": items,
            "total": total,
        })
    } else {
        json!({
            "threads": items,
            "total": total,
        })
    };
    if !errors.is_empty() {
        out["unread_projects"] = json!(errors.len());
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionReadParams {
    #[serde(alias = "thread_id")]
    session_id: String,
    messages: Option<u32>,
    max_chars: Option<u32>,
}

pub(crate) async fn handle_session_read(
    host: &dyn InteractiveHost,
    params: Value,
) -> Result<Value> {
    let p: SessionReadParams = serde_json::from_value(params)?;
    let session_id = validate_cli_token("session_id", &p.session_id)?;
    let msg_count = p.messages.unwrap_or(6).clamp(1, 30) as usize;
    let max_chars = p.max_chars.unwrap_or(6_000).clamp(500, 20_000) as usize;

    let Some(detail) = host.read_session(session_id, msg_count).await? else {
        bail!("session_not_found: session {session_id} not found");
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
    let last_message = kept_rev
        .last()
        .and_then(|m| m["text"].as_str())
        .map(str::to_owned);

    let agent_id = format_agent_id(host, &detail.session_id);
    let mut out = json!({
        "session_id": detail.session_id,
        "thread_id": detail.session_id,
        "agent_id": agent_id,
        "host_kind": host.kind(),
        "title": title,
        "status": detail.status,
        "busy": detail.busy,
        "messages": kept_rev,
    });
    if let Some(last) = last_message {
        out["last_message"] = json!(last);
    }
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
        out["cwd"] = json!(wt);
        out["worktree"] = json!(wt);
    }
    if let Some(br) = detail.branch {
        out["branch"] = json!(br);
    }
    if let Some(link) = detail.deep_link {
        out["deep_link"] = json!(link);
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
struct SessionLaunchParams {
    project: String,
    prompt: String,
    title: Option<String>,
    worktree: Option<String>,
    worktree_base: Option<String>,
    branch: Option<String>,
    #[serde(default)]
    local: bool,
    wait_secs: Option<u64>,
}

/// Parses `--worktree <mode>` into `(local, worktree_base)`.
/// - `"none" | "local" | "false"` -> `(true, None)`
/// - `"auto" | "new" | "true"` -> `(false, None)`
/// - `<base-ref>` -> `(false, Some(base_ref))`
pub(crate) fn parse_worktree_mode(raw: &str) -> Result<(bool, Option<&str>)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("invalid worktree mode: must not be empty");
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "none" | "local" | "false" => Ok((true, None)),
        "auto" | "new" | "true" => Ok((false, None)),
        _ => {
            let base = validate_cli_token("worktree", trimmed)?;
            Ok((false, Some(base)))
        }
    }
}

pub(crate) async fn handle_session_launch(
    host: &dyn InteractiveHost,
    config: &Config,
    params: Value,
) -> Result<Value> {
    let p: SessionLaunchParams = serde_json::from_value(params)?;
    let prompt = p.prompt.trim();
    if prompt.is_empty() {
        bail!("prompt must not be empty");
    }
    if prompt.chars().count() > MAX_PROMPT_CHARS {
        bail!("prompt exceeds {MAX_PROMPT_CHARS} characters");
    }
    let (mut local, mut worktree_base_owned) = (p.local, p.worktree_base);
    if let Some(mode) = p.worktree.as_deref() {
        if worktree_base_owned.is_some() {
            bail!("worktree cannot be combined with worktree_base");
        }
        let (mode_local, mode_base) = parse_worktree_mode(mode)?;
        if mode_local {
            local = true;
        }
        if let Some(base) = mode_base {
            worktree_base_owned = Some(base.to_owned());
        }
    }
    if local && (worktree_base_owned.is_some() || p.branch.is_some()) {
        bail!("local=true cannot be combined with worktree_base or branch");
    }
    if p.branch.is_some() && worktree_base_owned.is_none() {
        bail!("worktree_base is required when branch is set");
    }
    let worktree_base = worktree_base_owned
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

    let (label, path) = resolve_project_with_host(host, config, &p.project).await?;
    let options = LaunchOptions {
        title: title.as_deref(),
        worktree_base,
        branch,
        local,
        model: config.thread_model.as_ref(),
        reveal: false,
    };
    let session_id = host.launch_session(&path, prompt, &options).await?;

    let wait_secs = p.wait_secs.unwrap_or(0).min(MAX_WAIT_SECS);
    let agent_id = format_agent_id(host, &session_id);
    let mut out = json!({
        "session_id": session_id,
        "thread_id": session_id,
        "agent_id": agent_id,
        "host_kind": host.kind(),
        "project": label,
        "cwd": path.display().to_string(),
        "status": "starting",
        "busy": true,
    });
    if let Some(t) = title {
        out["title"] = json!(t);
    }
    if wait_secs > 0
        && let Some(snap) = wait_for_reply(host, &session_id, 0, 0, None, wait_secs).await
    {
        out["status"] = json!(snap.status);
        out["busy"] = json!(snap.busy);
        if let Some(reply) = snap.reply {
            out["reply"] = json!(reply);
        }
        if let Some(link) = snap.deep_link {
            out["deep_link"] = json!(link);
        }
    }
    if out.get("deep_link").is_none()
        && let Ok(Some(link)) = host.session_link(&session_id).await
    {
        out["deep_link"] = json!(link);
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSendParams {
    #[serde(alias = "thread_id")]
    session_id: String,
    message: String,
    #[serde(default)]
    steer: bool,
    wait_secs: Option<u64>,
}

pub(crate) async fn handle_session_send(
    host: &dyn InteractiveHost,
    params: Value,
) -> Result<Value> {
    let p: SessionSendParams = serde_json::from_value(params)?;
    let session_id = validate_cli_token("session_id", &p.session_id)?;
    let message = p.message.trim();
    if message.is_empty() {
        bail!("message must not be empty");
    }
    if message.chars().count() > MAX_PROMPT_CHARS {
        bail!("message exceeds {MAX_PROMPT_CHARS} characters");
    }

    let mode = if p.steer {
        SendMode::Steer
    } else {
        SendMode::Queue
    };

    let wait_secs = p.wait_secs.unwrap_or(0).min(MAX_WAIT_SECS);
    let (before_runs, before_asst_count, before_asst_run) = if wait_secs > 0 {
        let Some(before) = host.read_session(session_id, 8).await? else {
            bail!("session_not_found: session {session_id} not found");
        };
        let runs = before.run_count.unwrap_or(0);
        let (asst_count, latest_asst) = assistant_message_state(&before);
        let asst_run = latest_asst.and_then(|(run_id, _)| run_id);
        (runs, asst_count, asst_run)
    } else {
        (0, 0, None)
    };

    if !host
        .send_remote_message_with_mode(session_id, message, mode)
        .await?
    {
        bail!("session_not_found: session {session_id} not found");
    }

    let initial_status = if p.steer { "steered" } else { "queued" };
    let mut out = json!({
        "session_id": session_id,
        "thread_id": session_id,
        "host_kind": host.kind(),
        "delivered": true,
        "sent": true,
        "status": initial_status,
        "busy": true,
    });
    if wait_secs > 0
        && let Some(snap) = wait_for_reply(
            host,
            session_id,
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
            out["last_message"] = json!(reply);
            out["reply"] = json!(reply);
        }
        if let Some(title) = snap.title {
            out["title"] = json!(title);
        }
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionInterruptParams {
    #[serde(alias = "thread_id")]
    session_id: String,
}

pub(crate) async fn handle_session_interrupt(
    host: &dyn InteractiveHost,
    params: Value,
) -> Result<Value> {
    let p: SessionInterruptParams = serde_json::from_value(params)?;
    let session_id = validate_cli_token("session_id", &p.session_id)?;

    let title = match host.read_session(session_id, 1).await {
        Ok(Some(detail)) => {
            let t = compact_one_line(&detail.title, 100);
            (!t.is_empty()).then_some(t)
        }
        Ok(None) => bail!("session_not_found: session {session_id} not found"),
        Err(err) if format!("{err:#}").contains("does not support reading sessions") => None,
        Err(err) => return Err(err),
    };

    host.interrupt(session_id).await?;
    let mut out = json!({
        "session_id": session_id,
        "host_kind": host.kind(),
        "interrupted": true,
        "status": "interrupted",
    });
    if let Some(t) = title {
        out["title"] = json!(t);
    }
    Ok(out)
}

struct WaitSnapshot {
    status: String,
    busy: bool,
    reply: Option<String>,
    title: Option<String>,
    deep_link: Option<String>,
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
            let title = {
                let t = compact_one_line(&detail.title, 100);
                (!t.is_empty()).then_some(t)
            };
            last = Some(WaitSnapshot {
                status,
                busy,
                reply,
                title,
                deep_link: detail.deep_link,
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

    #[tokio::test]
    async fn projects_list_deduplicates_and_resolves_short_names() {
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

        let host = StubEmptyProjectsHost;
        let listed = handle_projects_list(&host, &config).await.unwrap();
        assert_eq!(listed["projects"].as_array().unwrap().len(), 1);
        assert_eq!(listed["projects"][0]["name"], "agent-board");

        let (label, resolved) = resolve_project(&config, "agent-board").unwrap();
        assert_eq!(label, "agent-board");
        assert_eq!(resolved, repo);

        let (board_label, board_resolved) = resolve_project(&config, "board-feedback").unwrap();
        assert_eq!(board_label, "board-feedback");
        assert_eq!(board_resolved, repo);
    }

    struct StubEmptyProjectsHost;

    impl InteractiveHost for StubEmptyProjectsHost {
        fn kind(&self) -> &'static str {
            "orca"
        }

        fn agent_source(&self) -> board_proto::AgentSource {
            board_proto::AgentSource::Orca
        }

        fn native_id_key(&self) -> &'static str {
            "orca_session_id"
        }

        fn session_info<'a>(
            &'a self,
            _session_id: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<Option<crate::interactive_host::SessionInfo>>>
        {
            Box::pin(async { Ok(None) })
        }

        fn send<'a>(
            &'a self,
            _session_id: &'a str,
            _message: &'a str,
            _mode: SendMode,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn interrupt<'a>(
            &'a self,
            _session_id: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn recent_messages<'a>(
            &'a self,
            _session_id: &'a str,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<Option<crate::interactive_host::RecentMessages>>,
        > {
            Box::pin(async { Ok(None) })
        }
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
                Vec::new(),
                None,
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
                Vec::new(),
                None,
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
    async fn device_rpc_deduplicates_502_503_504_and_wakes_on_recovery() {
        use crate::daemon::reachability::{ReachabilityPolicy, test_capture::LogCapture};
        use axum::{Router, http::StatusCode, routing::get};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing::Level;

        let dir = tempfile::tempdir().unwrap();
        let t3 = fake_t3(dir.path(), "#!/bin/sh\nexit 0\n");
        let device: DeviceName = "test-mac".parse().unwrap();
        let (_cfg_tx, cfg_rx) = watch::channel(Config::default());

        let seq = Arc::new(AtomicUsize::new(0));
        let seq_srv = Arc::clone(&seq);
        let app = Router::new().route(
            "/v1/devices/{device}/rpc/poll",
            get(move || {
                let s = Arc::clone(&seq_srv);
                async move {
                    let status = match s.fetch_add(1, Ordering::SeqCst) % 3 {
                        0 => StatusCode::BAD_GATEWAY,
                        1 => StatusCode::SERVICE_UNAVAILABLE,
                        _ => StatusCode::GATEWAY_TIMEOUT,
                    };
                    (status, "proxy restarting")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let policy = ReachabilityPolicy {
            summary_every: Duration::from_secs(600),
            max_backoff: Duration::from_secs(10),
            event_stream_max_backoff: Duration::from_secs(10),
        };
        let reach = Arc::new(ServerReachability::with_policy(policy));
        let (capture, subscriber) = LogCapture::new();
        let (stopper, shutdown) = Shutdown::manual();
        let client = Client::new(&url, "tok".into(), None, Some(Duration::from_secs(2))).unwrap();

        let handle = tracing::subscriber::with_default(subscriber, || {
            spawn_with_options(
                client,
                device,
                cfg_rx,
                Some(t3),
                Vec::new(),
                None,
                shutdown,
                Arc::clone(&reach),
                1,
                Duration::from_millis(10),
                Duration::from_millis(20),
            )
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::DEBUG) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed device_rpc 502/503/504 failures: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "502/503/504 burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );
        assert!(reach.is_unreachable());

        assert!(reach.record_reachable(ReachabilityLoop::EventStream, reach.now()));
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "device_rpc did not wake promptly after recovery from 502/503/504: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
        let _ = handle.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn device_rpc_handles_none_interactive_host_and_custom_mock_host() {
        use crate::interactive_host::{
            NO_INTERACTIVE_HOST_MARKER, RecentMessages, SessionInfo, SessionMessage, SessionSummary,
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
                        cwd: Some("/tmp/demo-repo".into()),
                        deep_link: Some("herdr://session/hs-1".into()),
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
                        runtime: None,
                        worktree: None,
                        worktree_id: None,
                        branch: Some("main".into()),
                        updated_at: Some("2026-12-25T10:00:00Z".into()),
                        deep_link: Some("herdr://session/hs-1".into()),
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

        // 3. Generic `host.*` device_rpc methods route to the same InteractiveHost with
        //    normalized Contract A fields (info, projects.list, sessions.list, session.read,
        //    session.launch, session.send, session.interrupt).
        let info = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-info".into(),
                method: "host.info".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(info.ok, "{info:?}");
        let info_val = info.result.unwrap();
        assert_eq!(info_val["kind"], "herder");
        assert_eq!(info_val["available"], true);

        let none_info = handle_call(
            None,
            &cfg,
            &DeviceRpcCall {
                id: "h-none-info".into(),
                method: "host.info".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(none_info.ok, "{none_info:?}");
        let none_val = none_info.result.unwrap();
        assert_eq!(none_val["kind"], "none");
        assert_eq!(none_val["available"], false);

        let noop = crate::interactive_host::NoopHost;
        let noop_info = handle_call(
            Some(&noop),
            &cfg,
            &DeviceRpcCall {
                id: "h-noop-info".into(),
                method: "host.info".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(noop_info.ok, "{noop_info:?}");
        assert_eq!(noop_info.result.unwrap()["available"], false);

        let noop_sessions = handle_call(
            Some(&noop),
            &cfg,
            &DeviceRpcCall {
                id: "h-noop-sessions".into(),
                method: "host.sessions.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(!noop_sessions.ok);
        assert!(
            noop_sessions
                .error
                .unwrap()
                .to_ascii_lowercase()
                .contains(NO_INTERACTIVE_HOST_MARKER)
        );

        let host_projects = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-projs".into(),
                method: "host.projects.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_projects.ok, "{host_projects:?}");
        let proj = &host_projects.result.unwrap()["projects"][0];
        assert_eq!(proj["id"], "github.com/acme/demo-repo");
        assert_eq!(proj["name"], "demo-repo");
        assert_eq!(proj["root_path"], repo.display().to_string());

        let host_sessions = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-sessions".into(),
                method: "host.sessions.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_sessions.ok, "{host_sessions:?}");
        let s0 = &host_sessions.result.unwrap()["sessions"][0];
        assert_eq!(s0["session_id"], "hs-1");
        assert_eq!(s0["agent_id"], "herder:hs-1");
        assert_eq!(s0["host_kind"], "herder");
        assert_eq!(s0["cwd"], "/tmp/demo-repo");
        assert_eq!(s0["deep_link"], "herdr://session/hs-1");

        let host_read = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-sread".into(),
                method: "host.session.read".into(),
                params: json!({"session_id": "hs-1"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_read.ok, "{host_read:?}");
        let rval = host_read.result.unwrap();
        assert_eq!(rval["session_id"], "hs-1");
        assert_eq!(rval["agent_id"], "herder:hs-1");
        assert_eq!(rval["host_kind"], "herder");
        assert_eq!(rval["last_message"], "Herder ready.");

        let host_launch = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-slaunch".into(),
                method: "host.session.launch".into(),
                params: json!({"project": "demo-repo", "prompt": "Start via host.*", "worktree": "none"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_launch.ok, "{host_launch:?}");
        let lval = host_launch.result.unwrap();
        assert_eq!(lval["session_id"], "hs-2");
        assert_eq!(lval["agent_id"], "herder:hs-2");
        assert_eq!(lval["host_kind"], "herder");

        let host_send = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-ssend".into(),
                method: "host.session.send".into(),
                params: json!({"session_id": "hs-1", "message": "Steer this", "steer": true}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_send.ok, "{host_send:?}");
        let sval = host_send.result.unwrap();
        assert_eq!(sval["session_id"], "hs-1");
        assert_eq!(sval["delivered"], true);
        assert_eq!(sval["status"], "steered");

        let host_int = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-sint".into(),
                method: "host.session.interrupt".into(),
                params: json!({"session_id": "hs-1"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(host_int.ok, "{host_int:?}");
        let ival = host_int.result.unwrap();
        assert_eq!(ival["session_id"], "hs-1");
        assert_eq!(ival["interrupted"], true);
        assert_eq!(ival["status"], "interrupted");
        assert_eq!(ival["title"], "Herder session");

        let missing_int = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "h-sint-miss".into(),
                method: "host.session.interrupt".into(),
                params: json!({"session_id": "hs-missing"}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(!missing_int.ok);
        assert!(missing_int.error.unwrap().contains("session_not_found"));
    }

    #[tokio::test]
    async fn host_projects_merge_dedup_and_resolve_for_sessions_and_launch() {
        struct CatalogHost {
            projects: Vec<HostProject>,
            fail_projects: bool,
            launched: std::sync::Mutex<Vec<PathBuf>>,
        }

        impl InteractiveHost for CatalogHost {
            fn kind(&self) -> &'static str {
                "orca"
            }

            fn agent_source(&self) -> board_proto::AgentSource {
                board_proto::AgentSource::Orca
            }

            fn native_id_key(&self) -> &'static str {
                "orca_session_id"
            }

            fn session_info<'a>(
                &'a self,
                _session_id: &'a str,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<crate::interactive_host::SessionInfo>>,
            > {
                Box::pin(async { Ok(None) })
            }

            fn send<'a>(
                &'a self,
                _session_id: &'a str,
                _message: &'a str,
                _mode: SendMode,
            ) -> futures_util::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn interrupt<'a>(
                &'a self,
                _session_id: &'a str,
            ) -> futures_util::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn recent_messages<'a>(
                &'a self,
                _session_id: &'a str,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<crate::interactive_host::RecentMessages>>,
            > {
                Box::pin(async { Ok(None) })
            }

            fn list_host_projects(
                &self,
            ) -> futures_util::future::BoxFuture<'_, Result<Vec<HostProject>>> {
                let fail = self.fail_projects;
                let projects = self.projects.clone();
                Box::pin(async move {
                    if fail {
                        bail!("orca runtime unreachable");
                    }
                    Ok(projects)
                })
            }

            fn list_project_sessions<'a>(
                &'a self,
                project: &'a Path,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<Vec<crate::interactive_host::SessionSummary>>>,
            > {
                let is_plugins = project
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n == "orca-plugins");
                Box::pin(async move {
                    if !is_plugins {
                        return Ok(Some(Vec::new()));
                    }
                    Ok(Some(vec![crate::interactive_host::SessionSummary {
                        session_id: "plugins-sess-1".into(),
                        title: "Plugin sidebar work".into(),
                        status: "running".into(),
                        busy: true,
                        updated_at: "2026-12-27T00:00:00Z".into(),
                        settled: false,
                        open_prs: 0,
                        parent_session_id: None,
                        cwd: Some(project.display().to_string()),
                        deep_link: None,
                    }]))
                })
            }

            fn launch_session<'a>(
                &'a self,
                project: &'a Path,
                _prompt: &'a str,
                _options: &'a LaunchOptions<'a>,
            ) -> futures_util::future::BoxFuture<'a, Result<String>> {
                self.launched.lock().unwrap().push(project.to_path_buf());
                Box::pin(async { Ok("plugins-sess-2".into()) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let configured_repo = dir.path().join("haishitown");
        let orca_only_repo = dir.path().join("orca-plugins");
        std::fs::create_dir_all(configured_repo.join(".git")).unwrap();
        std::fs::write(
            configured_repo.join(".git/HEAD"),
            "ref: refs/heads/develop\n",
        )
        .unwrap();
        std::fs::create_dir_all(orca_only_repo.join(".git")).unwrap();
        std::fs::write(orca_only_repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();

        let mut cfg = Config::default();
        cfg.projects
            .insert("github.com/acme/haishitown".into(), configured_repo.clone());
        cfg.project_base_branches
            .insert("github.com/acme/haishitown".into(), "fork".into());

        // Host reports both `haishitown` (with a trailing slash / non-canonical path) and
        // `orca-plugins` (not present in `config.toml`).
        let host = CatalogHost {
            projects: vec![
                HostProject {
                    id: "orca-dup-id".into(),
                    name: "haishitown".into(),
                    path: configured_repo.join("."),
                },
                HostProject {
                    id: "github.com/acme/orca-plugins".into(),
                    name: "orca-plugins".into(),
                    path: orca_only_repo.clone(),
                },
            ],
            fail_projects: false,
            launched: std::sync::Mutex::new(Vec::new()),
        };

        // 1. `host.projects.list` merges both, deduplicates `haishitown` preserving config.toml
        //    key + base branch, and includes `orca-plugins` with detected default branch.
        let listed = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "m-projs".into(),
                method: "host.projects.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(listed.ok, "{listed:?}");
        let projs = listed.result.unwrap()["projects"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(projs.len(), 2, "{projs:?}");
        assert_eq!(projs[0]["name"], "haishitown");
        assert_eq!(projs[0]["id"], "github.com/acme/haishitown");
        assert_eq!(projs[0]["default_branch"], "fork");
        assert_eq!(projs[1]["name"], "orca-plugins");
        assert_eq!(projs[1]["id"], "github.com/acme/orca-plugins");
        assert_eq!(projs[1]["root_path"], orca_only_repo.display().to_string());
        assert_eq!(projs[1]["default_branch"], "main");
        assert_eq!(projs[1]["kind"], "orca");

        // 2. `host.sessions.list` with no project filter includes sessions in `orca-plugins`.
        let all_sessions = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "m-sess-all".into(),
                method: "host.sessions.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(all_sessions.ok, "{all_sessions:?}");
        let s_arr = all_sessions.result.unwrap()["sessions"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(s_arr.len(), 1);
        assert_eq!(s_arr[0]["session_id"], "plugins-sess-1");
        assert_eq!(s_arr[0]["project"], "orca-plugins");

        // 3. `host.sessions.list` with `project: "orca-plugins"` and canonical key resolves it.
        for query in ["orca-plugins", "github.com/acme/orca-plugins"] {
            let filtered = handle_call(
                Some(&host),
                &cfg,
                &DeviceRpcCall {
                    id: "m-sess-one".into(),
                    method: "host.sessions.list".into(),
                    params: json!({ "project": query }),
                    timeout_secs: 5,
                },
            )
            .await;
            assert!(filtered.ok, "query={query}: {filtered:?}");
            assert_eq!(
                filtered.result.unwrap()["sessions"][0]["session_id"],
                "plugins-sess-1"
            );
        }

        // 4. `host.session.launch` resolves `orca-plugins` by name and launches in its path.
        let launched = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "m-launch".into(),
                method: "host.session.launch".into(),
                params: json!({ "project": "orca-plugins", "prompt": "Build plugin" }),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(launched.ok, "{launched:?}");
        assert_eq!(launched.result.unwrap()["session_id"], "plugins-sess-2");
        assert_eq!(
            host.launched.lock().unwrap().as_slice(),
            std::slice::from_ref(&orca_only_repo)
        );

        // 5. When `list_host_projects` fails: `host.projects.list` surfaces the error, while
        //    `resolve_project_with_host` still resolves configured projects and existing abs paths.
        let offline = CatalogHost {
            projects: Vec::new(),
            fail_projects: true,
            launched: std::sync::Mutex::new(Vec::new()),
        };
        let offline_projs = handle_projects_list(&offline, &cfg).await;
        assert!(offline_projs.is_err());
        let (cfg_label, cfg_path) = resolve_project_with_host(&offline, &cfg, "haishitown")
            .await
            .unwrap();
        assert_eq!(cfg_label, "haishitown");
        assert_eq!(cfg_path, configured_repo);
        let (abs_label, abs_path) =
            resolve_project_with_host(&offline, &cfg, orca_only_repo.to_str().unwrap())
                .await
                .unwrap();
        assert_eq!(abs_label, "orca-plugins");
        assert_eq!(abs_path, orca_only_repo);
        let unknown_err = resolve_project_with_host(&offline, &cfg, "orca-plugins")
            .await
            .unwrap_err();
        assert!(
            format!("{unknown_err:#}").contains("orca runtime unreachable"),
            "{unknown_err:#}"
        );

        // 6. Duplicate canonical keys across two host-only clones must not silently pick one
        //    checkout, while exact absolute paths still resolve unambiguously.
        let clone_a = dir.path().join("clone-a/orca-plugins");
        let clone_b = dir.path().join("clone-b/orca-plugins");
        std::fs::create_dir_all(&clone_a).unwrap();
        std::fs::create_dir_all(&clone_b).unwrap();
        let dup_host = CatalogHost {
            projects: vec![
                HostProject {
                    id: "github.com/acme/orca-plugins".into(),
                    name: "orca-plugins-a".into(),
                    path: clone_a.clone(),
                },
                HostProject {
                    id: "github.com/acme/orca-plugins".into(),
                    name: "orca-plugins-b".into(),
                    path: clone_b.clone(),
                },
            ],
            fail_projects: false,
            launched: std::sync::Mutex::new(Vec::new()),
        };
        assert!(
            resolve_project_with_host(
                &dup_host,
                &Config::default(),
                "github.com/acme/orca-plugins"
            )
            .await
            .is_err()
        );
        let (b_label, b_path) =
            resolve_project_with_host(&dup_host, &Config::default(), clone_b.to_str().unwrap())
                .await
                .unwrap();
        assert_eq!(b_label, "orca-plugins-b");
        assert_eq!(b_path, clone_b);

        // 7. Relative query names must not match a project path via process CWD canonicalization.
        let cwd_dir = std::env::current_dir().unwrap();
        let mut cwd_cfg = Config::default();
        cwd_cfg
            .projects
            .insert("github.com/acme/legacy".into(), cwd_dir.clone());
        let other_dot = dir.path().join("dot-project");
        std::fs::create_dir_all(&other_dot).unwrap();
        cwd_cfg
            .board_projects
            .insert("dot-project".parse().unwrap(), other_dot.clone());
        assert!(
            resolve_project(&cwd_cfg, ".").is_err(),
            "relative '.' must not resolve to CWD project"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn handle_sessions_list_batches_across_projects_on_orca_host() {
        let dir = tempfile::tempdir().unwrap();
        let repo_a = dir.path().join("alpha");
        let wt_a = dir.path().join("alpha-wt");
        let repo_b = dir.path().join("beta");
        let repo_c = dir.path().join("gamma");
        for p in [&repo_a, &wt_a, &repo_b, &repo_c] {
            std::fs::create_dir_all(p).unwrap();
        }
        let log = dir.path().join("orca-rpc-sessions.log");
        let bin = dir.path().join("mock-orca-rpc");
        let script = format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "repo list")
    printf '%s\n' '{{"id":"r1","ok":true,"result":{{"repos":[{{"id":"ra","path":"{ra}","displayName":"alpha","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/alpha"}}}},{{"id":"rb","path":"{rb}","displayName":"beta","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/beta"}}}},{{"id":"rc","path":"{rc}","displayName":"gamma","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/gamma"}}}}]}}}}'
    ;;
  "agent list")
    printf '%s\n' '{{"id":"a1","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:aaaa1111-1111-1111-1111-111111111111","kind":"chat","agent":"antigravity","state":"working","worktreeId":"ra::{wta}","workspace":"feat","title":"Alpha active","updatedAt":1798235331000}},{{"orcaSessionId":"bbbb2222-2222-2222-2222-222222222222","kind":"chat","agent":"claude","state":"done","worktreeId":"rb::{rb}","workspace":"main","title":"Beta done","updatedAt":1798235200000}}],"truncated":false}}}}'
    ;;
  *)
    echo "unexpected orca invocation: $@" >&2
    exit 1
    ;;
esac
"#,
            log = log.display(),
            ra = repo_a.display(),
            wta = wt_a.display(),
            rb = repo_b.display(),
            rc = repo_c.display(),
        );
        crate::test_script::write_script(&bin, &script);

        let host = crate::interactive_host::orca::OrcaHost::new(&bin);
        let cfg = Config::default();

        // `project=None`: `effective_projects` (1x `repo list`) + `list_all_project_sessions`
        // (1x `repo list` + 1x `agent list`) = 3 calls instead of 1 + 2*3 = 7.
        let reply = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "orca-batch-all".into(),
                method: "host.sessions.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(reply.ok, "{reply:?}");
        let res = reply.result.unwrap();
        assert_eq!(res["total"], 2);
        let sessions = res["sessions"].as_array().unwrap();
        assert_eq!(
            sessions[0]["session_id"],
            "aaaa1111-1111-1111-1111-111111111111"
        );
        assert_eq!(sessions[0]["project"], "alpha");
        assert_eq!(sessions[0]["status"], "running");
        assert_eq!(
            sessions[1]["session_id"],
            "bbbb2222-2222-2222-2222-222222222222"
        );
        assert_eq!(sessions[1]["project"], "beta");
        assert_eq!(sessions[1]["status"], "idle");

        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            calls,
            vec!["repo list --json", "repo list --json", "agent list --json"],
            "expected 3 orca CLI calls across 3 repos instead of 1+2N=7, got: {calls:?}"
        );

        // `project=Some("beta")` filters to beta only.
        let filtered = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "orca-batch-one".into(),
                method: "host.sessions.list".into(),
                params: json!({ "project": "beta" }),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(filtered.ok, "{filtered:?}");
        let f_res = filtered.result.unwrap();
        assert_eq!(f_res["total"], 1);
        assert_eq!(
            f_res["sessions"][0]["session_id"],
            "bbbb2222-2222-2222-2222-222222222222"
        );
    }

    #[tokio::test]
    async fn handle_sessions_list_propagates_batch_error_without_per_project_fallback() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct FailingBatchHost {
            per_project_calls: AtomicUsize,
        }

        impl InteractiveHost for FailingBatchHost {
            fn kind(&self) -> &'static str {
                "orca"
            }
            fn agent_source(&self) -> board_proto::AgentSource {
                board_proto::AgentSource::Orca
            }
            fn native_id_key(&self) -> &'static str {
                "orca_session_id"
            }
            fn session_info<'a>(
                &'a self,
                _: &'a str,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<crate::interactive_host::SessionInfo>>,
            > {
                Box::pin(async { Ok(None) })
            }
            fn send<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: SendMode,
            ) -> futures_util::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn interrupt<'a>(
                &'a self,
                _: &'a str,
            ) -> futures_util::future::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn recent_messages<'a>(
                &'a self,
                _: &'a str,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<crate::interactive_host::RecentMessages>>,
            > {
                Box::pin(async { Ok(None) })
            }
            fn list_project_sessions<'a>(
                &'a self,
                _: &'a Path,
            ) -> futures_util::future::BoxFuture<
                'a,
                Result<Option<Vec<crate::interactive_host::SessionSummary>>>,
            > {
                self.per_project_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(Some(Vec::new())) })
            }
            fn list_all_project_sessions<'a>(
                &'a self,
                _: &'a [(String, PathBuf)],
            ) -> futures_util::future::BoxFuture<
                'a,
                Option<Result<crate::interactive_host::ProjectSessionsBatch>>,
            > {
                Box::pin(async { Some(Err(anyhow::anyhow!("batch list failed"))) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.projects
            .insert("github.com/acme/demo".into(), dir.path().to_path_buf());
        let host = FailingBatchHost {
            per_project_calls: AtomicUsize::new(0),
        };
        let reply = handle_call(
            Some(&host),
            &cfg,
            &DeviceRpcCall {
                id: "batch-err".into(),
                method: "host.sessions.list".into(),
                params: json!({}),
                timeout_secs: 5,
            },
        )
        .await;
        assert!(!reply.ok, "{reply:?}");
        assert!(
            reply
                .error
                .unwrap_or_default()
                .contains("batch list failed"),
            "expected batch error to propagate"
        );
        assert_eq!(
            host.per_project_calls.load(Ordering::SeqCst),
            0,
            "batch error must not fall back to per-project fanout"
        );
    }
}
