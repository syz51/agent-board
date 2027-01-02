//! Layer-3-agnostic `board host` CLI facade (Contract A).
//!
//! Executes interactive-host commands (`info`, `projects`, `sessions`, `launch`, `send`,
//! `read`, `interrupt`) either locally against the active [`InteractiveHost`] plugin
//! configured in `config.toml`, or remotely over `device_rpc` (`host.*`) when `--device`
//! is specified.

use std::fmt::Write as _;

use board_proto::DeviceName;
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::client::{Client, ServerError, is_unreachable};
use crate::config::{Config, Home, InteractiveHostKind, load_token};
use crate::daemon::device_rpc;
use crate::interactive_host::remote::{
    RemoteInteractiveHost, RemoteSessionInterruptRequest, RemoteSessionLaunchRequest,
    RemoteSessionReadRequest, RemoteSessionSendRequest, RemoteSessionsRequest,
};
use crate::interactive_host::{
    HostInfo, InteractiveHost, NO_INTERACTIVE_HOST_MARKER, host_info, resolve_local_host,
};
use crate::ops::Output;

/// Arguments for `board host <subcommand>`.
#[derive(Debug, Args)]
pub struct HostArgs {
    /// Route the host command to a remote device over `device_rpc` (`POST /v1/devices/{alias}/rpc`).
    #[arg(long, global = true)]
    pub device: Option<DeviceName>,
    #[command(subcommand)]
    pub command: HostCommand,
}

#[derive(Debug, Clone, Subcommand)]
pub enum HostCommand {
    /// Show interactive host kind, availability, and capability flags.
    Info,
    /// List projects registered for the interactive host.
    Projects,
    /// List interactive sessions, optionally filtered by project or active status.
    Sessions {
        /// Filter to sessions for this project (name, repo key, board slug, or path).
        #[arg(long)]
        project: Option<String>,
        /// Only return currently active/running sessions.
        #[arg(long)]
        active: bool,
        /// Maximum number of sessions to return (1-50, default 15).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=50))]
        limit: Option<u32>,
    },
    /// Launch a new interactive session in a project.
    Launch {
        /// Project name, repo key, board slug, or absolute directory path.
        #[arg(long)]
        project: String,
        /// Initial prompt for the session.
        #[arg(long, allow_hyphen_values = true)]
        prompt: String,
        /// Optional session title.
        #[arg(long, allow_hyphen_values = true)]
        title: Option<String>,
        /// Worktree mode: `auto` / `new`, `none` / `local`, or a git base ref (e.g. `origin/main`).
        #[arg(long)]
        worktree: Option<String>,
        /// Optional branch name to create (requires `--worktree <base-ref>`).
        #[arg(long)]
        branch: Option<String>,
        /// Wait up to N seconds (0-25) for the first reply.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=25))]
        wait_secs: Option<u64>,
    },
    /// Send a message to wake or steer an existing interactive session.
    Send {
        /// Target session id.
        session_id: String,
        /// Message text to deliver.
        #[arg(long, allow_hyphen_values = true)]
        message: String,
        /// Steer a running turn mid-flight when supported by the host.
        #[arg(long)]
        steer: bool,
        /// Wait up to N seconds (0-25) for a reply.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=25))]
        wait_secs: Option<u64>,
    },
    /// Read normalized state and recent messages of an interactive session.
    Read {
        /// Target session id.
        session_id: String,
        /// Maximum number of recent messages to return (1-30, default 6).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=30))]
        messages: Option<u32>,
        /// Maximum total message characters (500-20000, default 6000).
        #[arg(long, value_parser = clap::value_parser!(u32).range(500..=20_000))]
        max_chars: Option<u32>,
    },
    /// Interrupt an active turn in an interactive session.
    Interrupt {
        /// Target session id.
        session_id: String,
    },
}

/// Structured error returned by `board host` with an actionable `next` hint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)?;
        if let Some(next) = &self.next {
            write!(f, "\nnext: {next}")?;
        }
        Ok(())
    }
}

impl std::error::Error for HostError {}

impl HostError {
    pub fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        next: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            next: Some(next.into()),
        }
    }

    pub fn to_json_envelope(&self) -> Value {
        json!({ "error": self })
    }
}

/// Entrypoint called from [`crate::cli::run`]. Returns the process exit code.
pub async fn run_cli(args: HostArgs, json_mode: bool) -> i32 {
    let outcome = async {
        let home = Home::from_env().map_err(|err| {
            HostError::new(
                "config_error",
                format!("{err:#}"),
                "set BOARD_HOME or ensure a home directory is available",
            )
        })?;
        let config = Config::load(&home).map_err(|err| {
            HostError::new(
                "config_error",
                format!("{err:#}"),
                format!("fix {} and retry", home.config_path().display()),
            )
        })?;
        if let Some(device) = args.device {
            execute_remote(&home, &config, device, args.command).await
        } else {
            let host = resolve_local_host(&config);
            execute_local(host.as_deref(), &config, args.command).await
        }
    }
    .await;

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
            if json_mode
                && let Ok(rendered) = serde_json::to_string_pretty(&err.to_json_envelope())
                && let Err(write_err) = crate::stdout::write_line(&rendered)
            {
                eprintln!("board: {write_err}");
            }
            eprintln!("board: {err}");
            1
        }
    }
}

/// Executes a `board host` command locally against an explicit `host` and `config`.
/// Exposed for direct testing against `T3Host`, `MockHost`, and `NoopHost`.
pub async fn execute_local(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    command: HostCommand,
) -> std::result::Result<Output, HostError> {
    match command {
        HostCommand::Info => {
            let info = host_info(host, config).await;
            Ok(Output {
                text: render_info(&info),
                json: serde_json::to_value(&info).unwrap_or(Value::Null),
            })
        }
        HostCommand::Projects => {
            let active = require_local_host(host, config)?;
            let raw = device_rpc::handle_projects_list(active, config)
                .await
                .map_err(classify_error)?;
            let projects: Vec<Value> = raw["projects"]
                .as_array()
                .into_iter()
                .flatten()
                .map(normalize_project_json)
                .collect();
            let text = render_projects(&projects, config.device.as_ref());
            Ok(Output {
                text,
                json: Value::Array(projects),
            })
        }
        HostCommand::Sessions {
            project,
            active,
            limit,
        } => {
            let active_host = require_local_host(host, config)?;
            let mut params = json!({});
            if let Some(p) = project {
                params["project"] = json!(p);
            }
            if active {
                params["active"] = json!(true);
            }
            if let Some(l) = limit {
                params["limit"] = json!(l);
            }
            let raw = device_rpc::handle_sessions_list(active_host, config, params, true)
                .await
                .map_err(classify_error)?;
            let sessions: Vec<Value> = raw["sessions"]
                .as_array()
                .into_iter()
                .flatten()
                .map(normalize_session_json)
                .collect();
            let text = render_sessions(&sessions, config.device.as_ref());
            Ok(Output {
                text,
                json: Value::Array(sessions),
            })
        }
        HostCommand::Launch {
            project,
            prompt,
            title,
            worktree,
            branch,
            wait_secs,
        } => {
            let active_host = require_local_host(host, config)?;
            let mut params = json!({
                "project": project,
                "prompt": prompt,
            });
            if let Some(t) = title {
                params["title"] = json!(t);
            }
            if let Some(w) = worktree {
                params["worktree"] = json!(w);
            }
            if let Some(b) = branch {
                params["branch"] = json!(b);
            }
            if let Some(w) = wait_secs {
                params["wait_secs"] = json!(w);
            }
            let raw = device_rpc::handle_session_launch(active_host, config, params)
                .await
                .map_err(classify_error)?;
            let normalized = normalize_launch_json(&raw, config.device.as_ref());
            Ok(Output {
                text: render_launch(&normalized),
                json: normalized,
            })
        }
        HostCommand::Send {
            session_id,
            message,
            steer,
            wait_secs,
        } => {
            let active_host = require_local_host(host, config)?;
            let mut params = json!({
                "session_id": session_id,
                "message": message,
            });
            if steer {
                params["steer"] = json!(true);
            }
            if let Some(w) = wait_secs {
                params["wait_secs"] = json!(w);
            }
            let raw = device_rpc::handle_session_send(active_host, params)
                .await
                .map_err(classify_error)?;
            let normalized = normalize_send_json(&raw, config.device.as_ref());
            Ok(Output {
                text: render_send(&normalized),
                json: normalized,
            })
        }
        HostCommand::Read {
            session_id,
            messages,
            max_chars,
        } => {
            let active_host = require_local_host(host, config)?;
            let mut params = json!({ "session_id": session_id });
            if let Some(m) = messages {
                params["messages"] = json!(m);
            }
            if let Some(c) = max_chars {
                params["max_chars"] = json!(c);
            }
            let raw = device_rpc::handle_session_read(active_host, params)
                .await
                .map_err(classify_error)?;
            let normalized = normalize_read_json(&raw, config.device.as_ref());
            Ok(Output {
                text: render_read(&normalized),
                json: normalized,
            })
        }
        HostCommand::Interrupt { session_id } => {
            let active_host = require_local_host(host, config)?;
            let raw = device_rpc::handle_session_interrupt(
                active_host,
                json!({ "session_id": session_id }),
            )
            .await
            .map_err(classify_error)?;
            let normalized = normalize_interrupt_json(&raw, config.device.as_ref());
            Ok(Output {
                text: render_interrupt(&normalized),
                json: normalized,
            })
        }
    }
}

/// Executes a `board host` command remotely over `POST /v1/devices/{device}/rpc`.
async fn execute_remote(
    home: &Home,
    config: &Config,
    device: DeviceName,
    command: HostCommand,
) -> std::result::Result<Output, HostError> {
    let client = build_rpc_client(home, config)?;
    let remote = RemoteInteractiveHost::new(client);
    match execute_remote_with_host(&remote, device.clone(), command.clone()).await {
        Ok(out) => Ok(out),
        Err(err)
            if err.code == "forbidden"
                && std::env::var_os("BOARD_TOKEN").is_none_or(|v| v.is_empty()) =>
        {
            if let Ok(user_home) = Home::user_from_env()
                && user_home.root() != home.root()
                && let Ok(user_cfg) = Config::load(&user_home)
                && let Ok(user_client) = build_rpc_client(&user_home, &user_cfg)
            {
                let user_remote = RemoteInteractiveHost::new(user_client);
                match execute_remote_with_host(&user_remote, device, command).await {
                    Ok(out) => return Ok(out),
                    Err(retry_err) if is_approver_token_rejection(&retry_err) => {}
                    Err(retry_err) => return Err(retry_err),
                }
            }
            Err(err)
        }
        Err(err) => Err(err),
    }
}

fn is_approver_token_rejection(err: &HostError) -> bool {
    err.code == "forbidden" && err.message.to_ascii_lowercase().contains("approver token")
}

/// Executes a `board host` command against an explicit [`RemoteInteractiveHost`].
/// Exposed for integration testing against an in-process `board_server`.
pub async fn execute_remote_with_host(
    remote: &RemoteInteractiveHost,
    device: DeviceName,
    command: HostCommand,
) -> std::result::Result<Output, HostError> {
    match command {
        HostCommand::Info => {
            let (_dev, info) = remote.info(Some(device)).await.map_err(classify_error)?;
            Ok(Output {
                text: render_info(&info),
                json: serde_json::to_value(&info).unwrap_or(Value::Null),
            })
        }
        HostCommand::Projects => {
            let listed = remote
                .list_projects(Some(device))
                .await
                .map_err(classify_error)?;
            let projects: Vec<Value> = listed
                .projects
                .into_iter()
                .map(|p| {
                    let mut obj = json!({
                        "id": p.id,
                        "name": p.name,
                        "root_path": p.path,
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
            let text = render_projects(&projects, Some(&listed.device));
            Ok(Output {
                text,
                json: Value::Array(projects),
            })
        }
        HostCommand::Sessions {
            project,
            active,
            limit,
        } => {
            let listed = remote
                .list_sessions(RemoteSessionsRequest {
                    device: Some(device),
                    project,
                    status: None,
                    active,
                    limit,
                })
                .await
                .map_err(classify_error)?;
            let sessions: Vec<Value> = listed
                .sessions
                .into_iter()
                .map(|s| {
                    let mut obj = json!({
                        "session_id": s.session_id,
                        "project": s.project,
                        "title": s.title,
                        "status": s.status,
                        "updated_at": s.updated_at,
                    });
                    if let Some(aid) = s.agent_id {
                        obj["agent_id"] = json!(aid);
                    }
                    if let Some(kind) = s.host_kind {
                        obj["host_kind"] = json!(kind);
                    }
                    if let Some(cwd) = s.cwd {
                        obj["cwd"] = json!(cwd);
                    }
                    if let Some(link) = s.deep_link {
                        obj["deep_link"] = json!(link);
                    }
                    if let Some(last) = s.last_message {
                        obj["last_message"] = json!(last);
                    }
                    if s.settled {
                        obj["settled"] = json!(true);
                    }
                    if s.open_prs > 0 {
                        obj["open_prs"] = json!(s.open_prs);
                    }
                    obj
                })
                .collect();
            let text = render_sessions(&sessions, Some(&listed.device));
            Ok(Output {
                text,
                json: Value::Array(sessions),
            })
        }
        HostCommand::Launch {
            project,
            prompt,
            title,
            worktree,
            branch,
            wait_secs,
        } => {
            let launched = remote
                .launch_session(RemoteSessionLaunchRequest {
                    project,
                    prompt,
                    device: Some(device),
                    title,
                    worktree,
                    worktree_base: None,
                    branch,
                    local: false,
                    wait_secs,
                })
                .await
                .map_err(classify_error)?;
            let mut obj = json!({
                "session_id": launched.session_id,
                "project": launched.project,
                "status": launched.status,
                "device": launched.device.as_str(),
            });
            if let Some(aid) = launched.agent_id {
                obj["agent_id"] = json!(aid);
            }
            if let Some(kind) = launched.host_kind {
                obj["host_kind"] = json!(kind);
            }
            if let Some(cwd) = launched.cwd {
                obj["cwd"] = json!(cwd);
            }
            if let Some(t) = launched.title {
                obj["title"] = json!(t);
            }
            if let Some(link) = launched.deep_link {
                obj["deep_link"] = json!(link);
            }
            if let Some(updated) = launched.updated_at {
                obj["updated_at"] = json!(updated);
            }
            if let Some(reply) = launched.reply {
                obj["reply"] = json!(reply);
            }
            Ok(Output {
                text: render_launch(&obj),
                json: obj,
            })
        }
        HostCommand::Send {
            session_id,
            message,
            steer,
            wait_secs,
        } => {
            let sent = remote
                .send_message(RemoteSessionSendRequest {
                    session_id,
                    message,
                    device: Some(device),
                    steer,
                    wait_secs,
                })
                .await
                .map_err(classify_error)?;
            let mut obj = json!({
                "session_id": sent.session_id,
                "delivered": sent.delivered,
                "status": sent.status,
                "device": sent.device.as_str(),
            });
            if let Some(kind) = sent.host_kind {
                obj["host_kind"] = json!(kind);
            }
            if let Some(t) = sent.title {
                obj["title"] = json!(t);
            }
            if let Some(last) = sent.last_message {
                obj["last_message"] = json!(last);
            }
            if let Some(reply) = sent.reply {
                obj["reply"] = json!(reply);
            }
            Ok(Output {
                text: render_send(&obj),
                json: obj,
            })
        }
        HostCommand::Read {
            session_id,
            messages,
            max_chars,
        } => {
            let read = remote
                .read_session(RemoteSessionReadRequest {
                    session_id,
                    device: Some(device),
                    messages,
                    max_chars,
                })
                .await
                .map_err(classify_error)?;
            let mut obj = json!({
                "session_id": read.session_id,
                "status": read.status,
                "title": read.title,
                "device": read.device.as_str(),
                "messages": read.messages,
            });
            if let Some(aid) = read.agent_id {
                obj["agent_id"] = json!(aid);
            }
            if let Some(kind) = read.host_kind {
                obj["host_kind"] = json!(kind);
            }
            if let Some(proj) = read.project {
                obj["project"] = json!(proj);
            }
            if let Some(cwd) = read.cwd {
                obj["cwd"] = json!(cwd);
            }
            if let Some(link) = read.deep_link {
                obj["deep_link"] = json!(link);
            }
            if let Some(updated) = read.updated_at {
                obj["updated_at"] = json!(updated);
            }
            if let Some(last) = read.last_message {
                obj["last_message"] = json!(last);
            }
            if let Some(runs) = read.run_count {
                obj["run_count"] = json!(runs);
            }
            if let Some(br) = read.branch {
                obj["branch"] = json!(br);
            }
            if read.settled {
                obj["settled"] = json!(true);
            }
            if read.archived {
                obj["archived"] = json!(true);
            }
            if read.omitted_messages > 0 {
                obj["omitted_messages"] = json!(read.omitted_messages);
            }
            Ok(Output {
                text: render_read(&obj),
                json: obj,
            })
        }
        HostCommand::Interrupt { session_id } => {
            let interrupted = remote
                .interrupt_session(RemoteSessionInterruptRequest {
                    session_id,
                    device: Some(device),
                })
                .await
                .map_err(classify_error)?;
            let mut obj = json!({
                "session_id": interrupted.session_id,
                "interrupted": interrupted.interrupted,
                "status": interrupted.status,
                "device": interrupted.device.as_str(),
            });
            if let Some(kind) = interrupted.host_kind {
                obj["host_kind"] = json!(kind);
            }
            if let Some(t) = interrupted.title {
                obj["title"] = json!(t);
            }
            Ok(Output {
                text: render_interrupt(&obj),
                json: obj,
            })
        }
    }
}

pub(crate) fn build_rpc_client(
    home: &Home,
    config: &Config,
) -> std::result::Result<Client, HostError> {
    let server = config.server.as_deref().ok_or_else(|| {
        HostError::new(
            "not_logged_in",
            "no board server configured for remote --device routing",
            "run `board login --server <url> --device <name>` with a --user token",
        )
    })?;
    let token = load_token(home)
        .map_err(|err| {
            HostError::new(
                "auth_error",
                format!("reading board token failed: {err:#}"),
                "run `board login` or set BOARD_TOKEN",
            )
        })?
        .ok_or_else(|| {
            HostError::new(
                "not_logged_in",
                "no board token available for remote --device routing",
                "run `board login` with a --user token or set BOARD_TOKEN",
            )
        })?;
    Client::new(server, token, None, Some(crate::client::REQUEST_TIMEOUT))
        .map(|client| {
            client
                .with_read_retries(crate::client::READ_RETRY_DELAYS)
                .with_connect_retries(crate::client::CONNECT_RETRY_DELAYS)
        })
        .map_err(|err| {
            HostError::new(
                "client_error",
                format!("{err:#}"),
                "check `server` in config.toml and retry",
            )
        })
}

pub(crate) fn require_local_host<'a>(
    host: Option<&'a dyn InteractiveHost>,
    config: &Config,
) -> std::result::Result<&'a dyn InteractiveHost, HostError> {
    if let Some(h) = host.filter(|h| h.kind() != "none") {
        return Ok(h);
    }
    match config.interactive_host_kind() {
        InteractiveHostKind::None => Err(HostError::new(
            "no_interactive_host",
            "interactive host is disabled on this device ([interactive_host] kind = \"none\")",
            "set `[interactive_host] kind = \"t3\"` in config.toml or pass `--device <alias>` to target a device with an interactive host",
        )),
        InteractiveHostKind::Herdr => {
            let kind = config.interactive_host_kind().as_str();
            Err(HostError::new(
                "host_unavailable",
                format!(
                    "interactive host `{kind}` is configured in config.toml, but no local `{kind}` adapter is attached"
                ),
                format!(
                    "install/configure the `{kind}` host adapter, switch `[interactive_host] kind = \"orca\"` or `\"t3\"`, or pass `--device <alias>`"
                ),
            ))
        }
        InteractiveHostKind::Auto | InteractiveHostKind::T3 | InteractiveHostKind::Orca => {
            Err(HostError::new(
                "no_interactive_host",
                "no interactive host is configured or detected on this device",
                "install/start an interactive host and set `[interactive_host] kind = \"orca\"` or `\"t3\"` in config.toml, or pass `--device <alias>`",
            ))
        }
    }
}

/// Maps any underlying host/RPC/HTTP error into a structured [`HostError`] with an
/// actionable `next` hint.
pub fn classify_error(err: anyhow::Error) -> HostError {
    if let Some(server) = err.chain().find_map(|c| c.downcast_ref::<ServerError>()) {
        let code = serde_json::to_value(server.error.code)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("http_{}", server.status.as_u16()));
        let next = server.error.next.clone().or_else(|| {
            if server.status == reqwest::StatusCode::FORBIDDEN {
                Some(
                    "device RPC requires a --user token; log in with a --user token or set BOARD_TOKEN"
                        .to_owned(),
                )
            } else if server.status == reqwest::StatusCode::NOT_FOUND {
                Some("run `board devices` to verify the target device name is registered and online".to_owned())
            } else {
                Some("check `board devices` and `board host info` then retry".to_owned())
            }
        });
        return HostError {
            code,
            message: server.error.message.clone(),
            next,
        };
    }

    let raw = format!("{err:#}");
    let lower = raw.to_ascii_lowercase();

    if lower.contains(NO_INTERACTIVE_HOST_MARKER) {
        return HostError::new(
            "no_interactive_host",
            raw,
            "enable `[interactive_host]` on the target device or pass `--device <alias>` for a device with an interactive host",
        );
    }
    if lower.contains("unsupported:")
        || lower.contains("does not support")
        || lower.contains("does not provide")
    {
        return HostError::new(
            "unsupported",
            raw,
            "check `board host info` for supported capabilities on this interactive host",
        );
    }
    if lower.contains("session_not_found")
        || lower.contains("agent_unknown")
        || lower.contains("no such session")
        || lower.contains("unknown session")
        || lower.contains("unknown thread")
        || (lower.contains("not found") && (lower.contains("session") || lower.contains("thread")))
    {
        return HostError::new(
            "session_not_found",
            raw,
            "run `board host sessions` to list active sessions and verify the session id",
        );
    }
    if lower.contains("unknown project") {
        return HostError::new(
            "project_not_found",
            raw,
            "run `board host projects` to list configured projects or pass an existing absolute directory path",
        );
    }
    if lower.contains("unknown device rpc method") {
        return HostError::new(
            "unsupported_remote_host",
            raw,
            "upgrade `board` / `board watch` on the target device so it supports `host.*` device RPC methods",
        );
    }
    if is_unreachable(&err)
        || lower.contains("no such file or directory")
        || lower.contains("connection refused")
        || lower.contains("failed to run t3")
        || lower.contains("failed to run orca")
        || lower.contains("orca runtime")
        || lower.contains("timed out")
        || lower.contains("did not answer rpc")
        || lower.contains("no online device")
    {
        return HostError::new(
            "host_offline",
            raw,
            "ensure the interactive host and target device are online, or check `board host info`",
        );
    }
    if lower.contains("invalid ")
        || lower.contains("must not be empty")
        || lower.contains("exceeds ")
        || lower.contains("cannot be combined")
        || lower.contains("required when")
        || lower.contains("unknown field")
    {
        return HostError::new(
            "invalid",
            raw,
            "check `board host --help` for valid flags and values",
        );
    }
    HostError::new(
        "host_error",
        raw,
        "run `board host info` to inspect interactive host status and retry",
    )
}

fn normalize_project_json(p: &Value) -> Value {
    let name = p["name"].as_str().unwrap_or("?");
    let id = p["id"]
        .as_str()
        .or_else(|| p["key"].as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(name);
    let root_path = p["root_path"]
        .as_str()
        .or_else(|| p["path"].as_str())
        .unwrap_or("?");
    let mut obj = json!({
        "id": id,
        "name": name,
        "root_path": root_path,
    });
    if let Some(branch) = p["default_branch"].as_str().filter(|s| !s.is_empty()) {
        obj["default_branch"] = json!(branch);
    }
    if p["exists"].as_bool() == Some(false) {
        obj["exists"] = json!(false);
    }
    obj
}

fn normalize_session_json(s: &Value) -> Value {
    let session_id = s["session_id"]
        .as_str()
        .or_else(|| s["thread_id"].as_str())
        .unwrap_or("?");
    let mut obj = json!({
        "session_id": session_id,
        "title": s["title"].as_str().unwrap_or(""),
        "status": s["status"].as_str().unwrap_or("unknown"),
        "project": s["project"].as_str().unwrap_or("?"),
        "updated_at": s["updated_at"].as_str().unwrap_or(""),
    });
    for key in [
        "agent_id",
        "host_kind",
        "cwd",
        "deep_link",
        "last_message",
        "parent_session_id",
    ] {
        if let Some(val) = s[key].as_str().filter(|v| !v.is_empty()) {
            obj[key] = json!(val);
        }
    }
    if s["settled"].as_bool() == Some(true) {
        obj["settled"] = json!(true);
    }
    if let Some(prs) = s["open_prs"].as_u64().filter(|&n| n > 0) {
        obj["open_prs"] = json!(prs);
    }
    obj
}

fn normalize_launch_json(raw: &Value, device: Option<&DeviceName>) -> Value {
    let session_id = raw["session_id"]
        .as_str()
        .or_else(|| raw["thread_id"].as_str())
        .unwrap_or("?");
    let mut obj = json!({
        "session_id": session_id,
        "status": raw["status"].as_str().unwrap_or("starting"),
    });
    for key in [
        "agent_id",
        "host_kind",
        "project",
        "cwd",
        "title",
        "deep_link",
        "updated_at",
        "reply",
    ] {
        if let Some(val) = raw[key].as_str().filter(|v| !v.is_empty()) {
            obj[key] = json!(val);
        }
    }
    if let Some(dev) = device {
        obj["device"] = json!(dev.as_str());
    }
    obj
}

fn normalize_send_json(raw: &Value, device: Option<&DeviceName>) -> Value {
    let session_id = raw["session_id"]
        .as_str()
        .or_else(|| raw["thread_id"].as_str())
        .unwrap_or("?");
    let delivered = raw["delivered"]
        .as_bool()
        .or_else(|| raw["sent"].as_bool())
        .unwrap_or(true);
    let mut obj = json!({
        "session_id": session_id,
        "delivered": delivered,
        "status": raw["status"].as_str().unwrap_or("queued"),
    });
    for key in ["host_kind", "title", "last_message", "reply", "request_id"] {
        if let Some(val) = raw[key].as_str().filter(|v| !v.is_empty()) {
            obj[key] = json!(val);
        }
    }
    if let Some(dev) = device {
        obj["device"] = json!(dev.as_str());
    }
    obj
}

fn normalize_read_json(raw: &Value, device: Option<&DeviceName>) -> Value {
    let session_id = raw["session_id"]
        .as_str()
        .or_else(|| raw["thread_id"].as_str())
        .unwrap_or("?");
    let mut obj = json!({
        "session_id": session_id,
        "status": raw["status"].as_str().unwrap_or("unknown"),
        "title": raw["title"].as_str().unwrap_or(""),
        "messages": raw["messages"].as_array().cloned().unwrap_or_default(),
    });
    for key in [
        "agent_id",
        "host_kind",
        "project",
        "cwd",
        "branch",
        "deep_link",
        "updated_at",
        "last_message",
    ] {
        if let Some(val) = raw[key].as_str().filter(|v| !v.is_empty()) {
            obj[key] = json!(val);
        }
    }
    if obj.get("cwd").is_none()
        && let Some(wt) = raw["worktree"].as_str().filter(|v| !v.is_empty())
    {
        obj["cwd"] = json!(wt);
    }
    if let Some(runs) = raw["run_count"].as_u64() {
        obj["run_count"] = json!(runs);
    }
    if raw["archived"].as_bool() == Some(true) {
        obj["archived"] = json!(true);
    }
    if raw["settled"].as_bool() == Some(true) {
        obj["settled"] = json!(true);
    }
    if let Some(omitted) = raw["omitted_messages"].as_u64().filter(|&n| n > 0) {
        obj["omitted_messages"] = json!(omitted);
    }
    if let Some(dev) = device {
        obj["device"] = json!(dev.as_str());
    }
    obj
}

fn normalize_interrupt_json(raw: &Value, device: Option<&DeviceName>) -> Value {
    let session_id = raw["session_id"]
        .as_str()
        .or_else(|| raw["thread_id"].as_str())
        .unwrap_or("?");
    let mut obj = json!({
        "session_id": session_id,
        "interrupted": raw["interrupted"].as_bool().unwrap_or(true),
        "status": raw["status"].as_str().unwrap_or("interrupted"),
    });
    for key in ["host_kind", "title"] {
        if let Some(val) = raw[key].as_str().filter(|v| !v.is_empty()) {
            obj[key] = json!(val);
        }
    }
    if let Some(dev) = device {
        obj["device"] = json!(dev.as_str());
    }
    obj
}

fn render_info(info: &HostInfo) -> String {
    let avail = if info.available {
        "available"
    } else {
        "unavailable"
    };
    let mut header = format!("host: {} ({avail})", info.kind);
    if let Some(dev) = &info.device {
        let _ = write!(header, " · device {dev}");
    }
    let caps = info.capabilities;
    format!(
        "{header}\ncapabilities: steer={} interrupt={} pr_link={} worktree_create={}",
        caps.supports_steer,
        caps.supports_interrupt,
        caps.supports_pr_link,
        caps.supports_worktree_create
    )
}

fn render_projects(projects: &[Value], device: Option<&DeviceName>) -> String {
    let prefix = device.map(|d| format!("device {d}: ")).unwrap_or_default();
    if projects.is_empty() {
        return format!("{prefix}no projects configured");
    }
    let mut lines = vec![format!("{prefix}{} project(s)", projects.len())];
    for p in projects {
        let name = p["name"].as_str().unwrap_or("?");
        let root = p["root_path"].as_str().unwrap_or("?");
        let mut line = format!("{name} · {root}");
        if let Some(br) = p["default_branch"].as_str() {
            let _ = write!(line, " ({br})");
        }
        if p["exists"].as_bool() == Some(false) {
            line.push_str(" [missing]");
        }
        lines.push(line);
    }
    lines.join("\n")
}

fn render_sessions(sessions: &[Value], device: Option<&DeviceName>) -> String {
    let prefix = device.map(|d| format!("device {d}: ")).unwrap_or_default();
    if sessions.is_empty() {
        return format!("{prefix}no sessions");
    }
    let mut lines = vec![format!("{prefix}{} session(s)", sessions.len())];
    for s in sessions {
        let id = s["session_id"].as_str().unwrap_or("?");
        let status = s["status"].as_str().unwrap_or("?");
        let project = s["project"].as_str().unwrap_or("?");
        let title = s["title"].as_str().unwrap_or("");
        let mut line = format!("{id} · {status} · {project}");
        if !title.is_empty() {
            let _ = write!(line, " · {title}");
        }
        lines.push(line);
    }
    lines.join("\n")
}

fn render_launch(obj: &Value) -> String {
    let id = obj["session_id"].as_str().unwrap_or("?");
    let status = obj["status"].as_str().unwrap_or("starting");
    let project = obj["project"].as_str().unwrap_or("?");
    let mut out = format!("launched {id} ({project}) · {status}");
    if let Some(dev) = obj["device"].as_str() {
        let _ = write!(out, " · device {dev}");
    }
    if let Some(reply) = obj["reply"].as_str() {
        let _ = write!(out, "\n{reply}");
    }
    out
}

fn render_send(obj: &Value) -> String {
    let id = obj["session_id"].as_str().unwrap_or("?");
    let status = obj["status"].as_str().unwrap_or("queued");
    let mut out = format!("sent to {id} · {status}");
    if let Some(dev) = obj["device"].as_str() {
        let _ = write!(out, " · device {dev}");
    }
    if let Some(reply) = obj["reply"].as_str() {
        let _ = write!(out, "\n{reply}");
    }
    out
}

fn render_read(obj: &Value) -> String {
    let id = obj["session_id"].as_str().unwrap_or("?");
    let status = obj["status"].as_str().unwrap_or("unknown");
    let title = obj["title"].as_str().unwrap_or("");
    let mut out = format!("session {id} · {status}");
    if let Some(dev) = obj["device"].as_str() {
        let _ = write!(out, " · device {dev}");
    }
    if !title.is_empty() {
        let _ = write!(out, " · {title}");
    }
    if let Some(msgs) = obj["messages"].as_array() {
        for m in msgs {
            let role = m["role"].as_str().unwrap_or("?");
            let text = m["text"].as_str().unwrap_or("");
            let _ = write!(out, "\n[{role}] {text}");
        }
    }
    out
}

fn render_interrupt(obj: &Value) -> String {
    let id = obj["session_id"].as_str().unwrap_or("?");
    let status = obj["status"].as_str().unwrap_or("interrupted");
    let mut out = format!("interrupted {id} · {status}");
    if let Some(dev) = obj["device"].as_str() {
        let _ = write!(out, " · device {dev}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approver_token_rejection_matches_only_forbidden_approver_errors() {
        let approver_err = HostError::new(
            "forbidden",
            "approver tokens may only call approved-change endpoints",
            "use a regular device token or --user token",
        );
        assert!(is_approver_token_rejection(&approver_err));

        let regular_forbidden = HostError::new(
            "forbidden",
            "only the user may do this",
            "use a --user token",
        );
        assert!(!is_approver_token_rejection(&regular_forbidden));

        let session_missing = HostError::new(
            "session_not_found",
            "session approver token test missing",
            "run `board host sessions`",
        );
        assert!(!is_approver_token_rejection(&session_missing));
    }
}
