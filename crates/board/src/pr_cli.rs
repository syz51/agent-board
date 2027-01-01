//! Layer-4 `board pr` CLI facade (`watch`, `unwatch`, `list`, `poll`, `notify`).
//!
//! Works locally against `$BOARD_HOME/state/daemon.db`, the active [`InteractiveHost`], and
//! `gh`, or remotely over `device_rpc` (`pr.*`) when `--device <alias>` is passed.

use std::fmt::Write as _;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::Arc;

use board_proto::{DeviceName, DeviceRpcRequest, TaskId, Timestamp};
use chrono::Utc;
use clap::{Args, Subcommand};
use serde_json::{Value, json};

use crate::client::Client;
use crate::config::{Config, Home, load_token};
use crate::gh::{Gh, GhCli};
use crate::host_cli::HostError;
use crate::interactive_host::{
    InteractiveHost, resolve_local_host, resolve_secondary_hosts_for_watch,
};
use crate::local_db::LocalDb;
use crate::ops::Output;
use crate::pr_watch::{
    MAX_PR_WATCH_CYCLES_LIMIT, PrWatch, PrWatchHosts, PrWatchStatus, append_trail, dir_if_exists,
    normalize_pr_url, parse_prefixed_session_id, poll_due_watches_with_hosts,
    process_webhook_with_hosts, resolve_project_dir, validate_session_id,
};

/// Arguments for `board pr <subcommand>`.
#[derive(Debug, Args)]
pub struct PrArgs {
    /// Route the PR watch command to a remote device over `device_rpc` (`POST /v1/devices/{alias}/rpc`).
    #[arg(long, global = true)]
    pub device: Option<DeviceName>,
    #[command(subcommand)]
    pub command: PrCommand,
}

#[derive(Debug, Clone, Subcommand)]
pub enum PrCommand {
    /// Start (or resume) watching a pull request and wake an interactive session on CI/review/conflict/merge/close.
    Watch {
        /// Full GitHub pull request URL (`https://github.com/owner/repo/pull/123`).
        pr_url: String,
        /// Owning interactive session id (defaults to the current session from environment).
        #[arg(long)]
        session: Option<String>,
        /// Local repository checkout directory for `gh` calls (auto-detected from config/cwd if omitted).
        #[arg(long)]
        project: Option<PathBuf>,
        /// Optional board task id linked to this pull request.
        #[arg(long)]
        task: Option<TaskId>,
        /// Maximum CI-failure / merge-conflict wake cycles before auto-pausing (1-10, default 3).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(MAX_PR_WATCH_CYCLES_LIMIT)))]
        max_cycles: Option<u32>,
        /// Additional GitHub bot login to ignore (repeatable).
        #[arg(long = "ignore-bot")]
        ignore_bots: Vec<String>,
        /// Resume a paused/stopped watch and reset its CI/conflict cycle counter.
        #[arg(long)]
        resume: bool,
        /// Skip fetching an initial `gh` baseline snapshot at registration time.
        #[arg(long)]
        no_initial_fetch: bool,
    },
    /// Stop watching a pull request.
    Unwatch {
        /// Full GitHub pull request URL.
        pr_url: String,
        /// Owning interactive session id (defaults to current session, or stops all sessions for this PR if omitted outside a session).
        #[arg(long)]
        session: Option<String>,
    },
    /// List PR watches tracked on this device.
    List {
        /// Include paused and stopped watches in addition to active ones.
        #[arg(long)]
        all: bool,
        /// Filter to watches belonging to this interactive session id.
        #[arg(long)]
        session: Option<String>,
    },
    /// Immediately run one `gh` poll pass across due active PR watches (or one specific PR URL).
    Poll {
        /// Optional single PR URL to poll right now.
        pr_url: Option<String>,
    },
    /// Ingest a server-forwarded GitHub webhook payload (from `--payload` or stdin) and wake matching sessions immediately.
    Notify {
        /// Raw JSON payload string, or `@<path>` to read from a file (defaults to stdin when omitted).
        #[arg(long, allow_hyphen_values = true)]
        payload: Option<String>,
        /// Optional GitHub webhook event header (`X-GitHub-Event`, e.g. `pull_request_review`, `check_suite`, `pull_request`).
        #[arg(long)]
        event: Option<String>,
    },
}

/// Resolves the current interactive session id from explicit argument or standard environment
/// variables (`BOARD_SESSION_ID`, `ORCA_AGENT_SESSION_ID`, `ORCA_SESSION_ID`,
/// `HERDR_SESSION_ID`, `T3CODE_THREAD_ID`, or `BOARD_AGENT`).
pub fn resolve_session_id(explicit: Option<&str>) -> std::result::Result<String, HostError> {
    resolve_session_and_host(explicit).map(|(session_id, _)| session_id)
}

/// Resolves the current interactive session id together with an optional inferred host kind/source
/// when the identifier comes from a host-specific prefix (`t3:<id>`, `orca:<id>`,
/// `orca_session_id:<id>`, etc.) or host-specific environment variable.
pub fn resolve_session_and_host(
    explicit: Option<&str>,
) -> std::result::Result<(String, Option<String>), HostError> {
    if let Some(raw) = explicit.filter(|s| !s.trim().is_empty()) {
        if let Some((source, native)) = parse_prefixed_session_id(raw) {
            let sid = validate_session_id(native).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    "pass a valid --session <session-id>",
                )
            })?;
            return Ok((sid, Some(source.to_owned())));
        }
        let normalized = crate::identity::normalize_orca_session_id(raw);
        let sid = validate_session_id(normalized).map_err(|e| {
            HostError::new(
                "invalid",
                format!("{e:#}"),
                "pass a valid --session <session-id>",
            )
        })?;
        return Ok((sid, None));
    }
    for (key, env_host) in [
        ("BOARD_SESSION_ID", None),
        (crate::identity::ORCA_SESSION_ENV, Some("orca")),
        ("ORCA_SESSION_ID", Some("orca")),
        ("HERDR_SESSION_ID", Some("herdr")),
        (crate::identity::T3_THREAD_ENV, Some("t3")),
    ] {
        if let Ok(val) = std::env::var(key)
            && !val.trim().is_empty()
        {
            if let Some((source, native)) = parse_prefixed_session_id(&val) {
                let sid = validate_session_id(native).map_err(|e| {
                    HostError::new(
                        "invalid",
                        format!("{e:#}"),
                        format!("fix {key} or pass --session <session-id>"),
                    )
                })?;
                return Ok((sid, Some(source.to_owned())));
            }
            let normalized = if key == crate::identity::ORCA_SESSION_ENV || key == "ORCA_SESSION_ID"
            {
                crate::identity::normalize_orca_session_id(&val)
            } else {
                val.trim()
            };
            let sid = validate_session_id(normalized).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    format!("fix {key} or pass --session <session-id>"),
                )
            })?;
            return Ok((sid, env_host.map(str::to_owned)));
        }
    }
    if let Ok(agent_raw) = std::env::var("BOARD_AGENT") {
        if let Some((source, native)) = parse_prefixed_session_id(&agent_raw) {
            let sid = validate_session_id(native).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    "pass a valid --session <session-id>",
                )
            })?;
            return Ok((sid, Some(source.to_owned())));
        }
        if let Some((_, native)) = agent_raw.trim().split_once(':')
            && !native.trim().is_empty()
        {
            let sid = validate_session_id(native).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    "pass a valid --session <session-id>",
                )
            })?;
            return Ok((sid, None));
        }
    }
    Err(HostError::new(
        "missing_session",
        "could not infer interactive session id from environment",
        "pass --session <session-id> or run inside an interactive host session",
    ))
}

/// Entrypoint called from [`crate::cli::run`]. Returns the process exit code.
#[allow(clippy::disallowed_methods)] // top-level CLI wall-clock boundary
pub async fn run_cli(args: PrArgs, json_mode: bool) -> i32 {
    let now = Utc::now();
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
            let db = LocalDb::open_for_home(&home).map_err(|err| {
                HostError::new(
                    "db_error",
                    format!("{err:#}"),
                    format!("check permissions on {}", home.state_dir().display()),
                )
            })?;
            let host = resolve_local_host(&config);
            let extra_hosts = resolve_secondary_hosts_for_watch(&config, host.as_deref());
            let extra_refs: Vec<&dyn InteractiveHost> =
                extra_hosts.iter().map(Arc::as_ref).collect();
            let hosts = PrWatchHosts::new(host.as_deref(), &extra_refs);
            let gh = GhCli::locate();
            execute_local_with_hosts(&home, &db, hosts, &gh, &config, args.command, now).await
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

/// Executes a `board pr` command locally against an explicit `db`, optional `host`, `gh`, and
/// `config` at timestamp `now`. Exposed for deterministic integration tests with `T3Host`,
/// `MockHost`, and `NoopHost`.
pub async fn execute_local(
    home: &Home,
    db: &LocalDb,
    host: Option<&dyn InteractiveHost>,
    gh: &dyn Gh,
    config: &Config,
    command: PrCommand,
    now: Timestamp,
) -> std::result::Result<Output, HostError> {
    execute_local_with_hosts(
        home,
        db,
        PrWatchHosts::new(host, &[]),
        gh,
        config,
        command,
        now,
    )
    .await
}

/// Executes a `board pr` command locally against primary and extra attached [`InteractiveHost`]s.
pub async fn execute_local_with_hosts(
    home: &Home,
    db: &LocalDb,
    hosts: PrWatchHosts<'_>,
    gh: &dyn Gh,
    config: &Config,
    command: PrCommand,
    now: Timestamp,
) -> std::result::Result<Output, HostError> {
    match command {
        PrCommand::Watch {
            pr_url,
            session,
            project,
            task,
            max_cycles,
            ignore_bots,
            resume,
            no_initial_fetch,
        } => {
            let canonical_url = normalize_pr_url(&pr_url).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    "pass a full PR URL such as https://github.com/owner/repo/pull/123",
                )
            })?;
            let (session_id, inferred_host_kind) = resolve_session_and_host(session.as_deref())?;
            let resolved_inferred_host = inferred_host_kind.map(|inferred| {
                hosts
                    .find_by_kind_or_source(&inferred)
                    .map(|h| h.kind().to_owned())
                    .unwrap_or(inferred)
            });
            let default_host_kind = hosts.active_primary().map(|h| h.kind().to_owned());
            let effective_max_cycles = max_cycles.unwrap_or_else(|| config.pr_watch_max_cycles());

            let mut watch = match db
                .get_pr_watch(&canonical_url, &session_id)
                .map_err(db_err)?
            {
                Some(mut existing) => {
                    if resume || existing.status != PrWatchStatus::Active {
                        existing.resume(max_cycles, now);
                    } else {
                        if let Some(cap) = max_cycles {
                            existing.max_cycles = cap.clamp(1, MAX_PR_WATCH_CYCLES_LIMIT);
                        }
                        existing.updated_at = now;
                    }
                    if let Some(p) = dir_if_exists(project.as_deref()) {
                        existing.project_dir = Some(p);
                    }
                    if task.is_some() {
                        existing.task_id = task;
                    }
                    if !ignore_bots.is_empty() {
                        for b in ignore_bots {
                            if !existing
                                .bot_logins_extra
                                .iter()
                                .any(|x| x.eq_ignore_ascii_case(&b))
                            {
                                existing.bot_logins_extra.push(b);
                            }
                        }
                    }
                    if let Some(host_kind) = resolved_inferred_host {
                        existing.host_kind = Some(host_kind);
                    } else if existing.host_kind.is_none() {
                        existing.host_kind = default_host_kind;
                    }
                    existing
                }
                None => PrWatch::new(
                    &canonical_url,
                    &session_id,
                    resolved_inferred_host.or(default_host_kind),
                    dir_if_exists(project.as_deref())
                        .or_else(|| std::env::current_dir().ok().filter(|p| p.is_dir())),
                    task,
                    effective_max_cycles,
                    ignore_bots,
                    now,
                )
                .map_err(|e| HostError::new("invalid", format!("{e:#}"), "check arguments"))?,
            };

            if !no_initial_fetch {
                let project_dir = resolve_project_dir(&watch, config);
                if let Ok(snap) = gh.watch_snapshot(&project_dir, &watch.pr_url).await {
                    let sinfo = match hosts.resolve_for_watch(&watch) {
                        Some((h, wake_sid)) => h.session_info(wake_sid).await.ok().flatten(),
                        None => None,
                    };
                    watch.seed_baseline(&snap, sinfo.as_ref());
                }
            }

            db.upsert_pr_watch(&watch).map_err(db_err)?;
            append_trail(
                home,
                now,
                if resume {
                    "pr_watch_resumed"
                } else {
                    "pr_watch_registered"
                },
                &watch,
                if resume {
                    "resumed PR watch"
                } else {
                    "registered PR watch"
                },
                json!({ "no_initial_fetch": no_initial_fetch }),
            );
            let json_val = serde_json::to_value(&watch).unwrap_or(Value::Null);
            let text = format!(
                "watching {} for session {} (max_cycles={}, status={})",
                watch.pr_url,
                watch.session_id,
                watch.max_cycles,
                watch.status.as_str()
            );
            Ok(Output {
                text,
                json: json_val,
            })
        }
        PrCommand::Unwatch { pr_url, session } => {
            let canonical_url = normalize_pr_url(&pr_url).map_err(|e| {
                HostError::new(
                    "invalid",
                    format!("{e:#}"),
                    "pass a full PR URL such as https://github.com/owner/repo/pull/123",
                )
            })?;
            let target_session = match session {
                Some(s) => Some(resolve_session_id(Some(&s))?),
                None => resolve_session_id(None).ok(),
            };
            let existing = db.list_pr_watches(true).map_err(db_err)?;
            let mut stopped = Vec::new();
            for mut w in existing {
                if w.pr_url != canonical_url {
                    continue;
                }
                if let Some(ref sid) = target_session
                    && &w.session_id != sid
                {
                    continue;
                }
                if w.status == PrWatchStatus::Stopped {
                    continue;
                }
                w.status = PrWatchStatus::Stopped;
                w.pause_reason = Some("unwatched".to_owned());
                w.next_poll_at = None;
                w.updated_at = now;
                db.upsert_pr_watch(&w).map_err(db_err)?;
                append_trail(
                    home,
                    now,
                    "pr_watch_unwatched",
                    &w,
                    "unwatched by caller",
                    json!({}),
                );
                stopped.push(w);
            }
            let text = if stopped.is_empty() {
                format!("no active PR watch found for {canonical_url}")
            } else {
                format!("stopped {} PR watch(es) for {canonical_url}", stopped.len())
            };
            Ok(Output {
                text,
                json: json!({
                    "pr_url": canonical_url,
                    "stopped": stopped.len(),
                    "watches": stopped,
                }),
            })
        }
        PrCommand::List { all, session } => {
            let mut watches = db.list_pr_watches(all).map_err(db_err)?;
            if let Some(sid) = session.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let normalized = parse_prefixed_session_id(sid).map(|(_, native)| native);
                watches
                    .retain(|w| w.session_id == sid || normalized == Some(w.session_id.as_str()));
            }
            let text = render_watches(&watches);
            let json_val = serde_json::to_value(&watches).unwrap_or(Value::Array(Vec::new()));
            Ok(Output {
                text,
                json: json_val,
            })
        }
        PrCommand::Poll { pr_url } => {
            require_any_active_host(hosts)?;
            let report =
                poll_due_watches_with_hosts(home, db, config, hosts, gh, pr_url.as_deref(), now)
                    .await
                    .map_err(|e| {
                        HostError::new(
                            "poll_error",
                            format!("{e:#}"),
                            "check gh authentication and PR URL, then retry",
                        )
                    })?;
            let text = format!(
                "polled {} PR watch(es): woken={}, paused={}, stopped={}, filtered_bots={}, errors={}",
                report.checked,
                report.woken,
                report.paused,
                report.stopped,
                report.filtered_bots,
                report.errors
            );
            Ok(Output {
                text,
                json: serde_json::to_value(&report).unwrap_or(Value::Null),
            })
        }
        PrCommand::Notify { payload, event } => {
            require_any_active_host(hosts)?;
            let raw_text = load_payload_text(payload.as_deref())?;
            let raw_json: Value = serde_json::from_str(&raw_text).map_err(|err| {
                HostError::new(
                    "invalid",
                    format!("invalid webhook JSON payload: {err}"),
                    "pass valid GitHub webhook JSON via --payload or stdin",
                )
            })?;
            let report = process_webhook_with_hosts(
                home,
                db,
                config,
                hosts,
                gh,
                &raw_json,
                event.as_deref(),
                now,
            )
            .await
            .map_err(|e| {
                HostError::new(
                    "webhook_error",
                    format!("{e:#}"),
                    "verify webhook payload schema and active PR watches",
                )
            })?;
            let text = format!(
                "processed webhook against {} watch(es): woken={}, paused={}, stopped={}, filtered_bots={}, errors={}",
                report.checked,
                report.woken,
                report.paused,
                report.stopped,
                report.filtered_bots,
                report.errors
            );
            Ok(Output {
                text,
                json: serde_json::to_value(&report).unwrap_or(Value::Null),
            })
        }
    }
}

async fn execute_remote(
    home: &Home,
    config: &Config,
    device: DeviceName,
    command: PrCommand,
) -> std::result::Result<Output, HostError> {
    let (server, _) = config.require_login().map_err(|err| {
        HostError::new(
            "not_logged_in",
            format!("{err:#}"),
            "run `board login` first before targeting a remote --device",
        )
    })?;
    let token = load_token(home)
        .map_err(|err| {
            HostError::new(
                "token_error",
                format!("{err:#}"),
                "run `board login` to store a valid device token",
            )
        })?
        .ok_or_else(|| {
            HostError::new(
                "not_logged_in",
                "no device token found for this board home",
                "run `board login` to store a valid device token",
            )
        })?;
    let client = Client::new(server, token, None, Some(crate::client::REQUEST_TIMEOUT))
        .map(|client| {
            client
                .with_read_retries(crate::client::READ_RETRY_DELAYS)
                .with_connect_retries(crate::client::CONNECT_RETRY_DELAYS)
        })
        .map_err(|err| HostError::new("client_error", format!("{err:#}"), "check board config"))?;

    let (method, params) = match command {
        PrCommand::Watch {
            pr_url,
            session,
            project,
            task,
            max_cycles,
            ignore_bots,
            resume,
            no_initial_fetch,
        } => {
            let mut p = json!({
                "pr_url": pr_url,
                "resume": resume,
                "no_initial_fetch": no_initial_fetch,
            });
            if let Some(s) = session {
                p["session_id"] = json!(s);
            }
            if let Some(dir) = project {
                p["project"] = json!(dir);
            }
            if let Some(t) = task {
                p["task"] = json!(t);
            }
            if let Some(m) = max_cycles {
                p["max_cycles"] = json!(m);
            }
            if !ignore_bots.is_empty() {
                p["ignore_bots"] = json!(ignore_bots);
            }
            ("pr.watch", p)
        }
        PrCommand::Unwatch { pr_url, session } => {
            let mut p = json!({ "pr_url": pr_url });
            if let Some(s) = session {
                p["session_id"] = json!(s);
            }
            ("pr.unwatch", p)
        }
        PrCommand::List { all, session } => {
            let mut p = json!({ "all": all });
            if let Some(s) = session {
                p["session_id"] = json!(s);
            }
            ("pr.list", p)
        }
        PrCommand::Poll { pr_url } => {
            let mut p = json!({});
            if let Some(u) = pr_url {
                p["pr_url"] = json!(u);
            }
            ("pr.poll", p)
        }
        PrCommand::Notify { payload, event } => {
            let raw_text = load_payload_text(payload.as_deref())?;
            let raw_json: Value = serde_json::from_str(&raw_text).map_err(|err| {
                HostError::new(
                    "invalid",
                    format!("invalid webhook JSON payload: {err}"),
                    "pass valid GitHub webhook JSON via --payload or stdin",
                )
            })?;
            let mut p = json!({ "payload": raw_json });
            if let Some(ev) = event {
                p["event"] = json!(ev);
            }
            ("pr.webhook", p)
        }
    };

    let resp = client
        .device_rpc(
            &device,
            &DeviceRpcRequest {
                method: method.to_owned(),
                params,
                timeout_secs: Some(30),
            },
        )
        .await
        .map_err(|err| {
            HostError::new(
                "rpc_error",
                format!("{err:#}"),
                format!("ensure `board watch` is running on {device} and retry"),
            )
        })?;
    if !resp.ok {
        return Err(HostError::new(
            "remote_error",
            resp.error
                .unwrap_or_else(|| format!("remote {method} failed on {device}")),
            format!("check {device} logs and retry"),
        ));
    }
    let val = resp.result.unwrap_or(Value::Null);
    let text = val["summary"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| serde_json::to_string_pretty(&val).unwrap_or_default());
    Ok(Output { text, json: val })
}

fn require_any_active_host(hosts: PrWatchHosts<'_>) -> std::result::Result<(), HostError> {
    if hosts.has_any() {
        Ok(())
    } else {
        Err(HostError::new(
            "no_interactive_host",
            crate::interactive_host::NO_INTERACTIVE_HOST_ERROR,
            "configure [interactive_host] kind = \"t3\" (or another host) or pass --device <alias>",
        ))
    }
}

fn db_err(err: anyhow::Error) -> HostError {
    HostError::new(
        "db_error",
        format!("{err:#}"),
        "check local daemon.db permissions and disk space",
    )
}

fn load_payload_text(arg: Option<&str>) -> std::result::Result<String, HostError> {
    if let Some(raw) = arg {
        if let Some(path) = raw.strip_prefix('@') {
            return std::fs::read_to_string(path).map_err(|err| {
                HostError::new(
                    "io_error",
                    format!("reading webhook payload file {path}: {err}"),
                    "check the file path after '@' and retry",
                )
            });
        }
        return Ok(raw.to_owned());
    }
    let mut buf = String::new();
    std::io::stdin().read_to_string(&mut buf).map_err(|err| {
        HostError::new(
            "io_error",
            format!("reading webhook payload from stdin: {err}"),
            "pipe JSON to stdin or pass --payload <json>",
        )
    })?;
    if buf.trim().is_empty() {
        return Err(HostError::new(
            "invalid",
            "empty webhook payload",
            "pass --payload <json> (or @path) or pipe GitHub webhook JSON on stdin",
        ));
    }
    Ok(buf)
}

fn render_watches(watches: &[PrWatch]) -> String {
    if watches.is_empty() {
        return "no PR watches".to_owned();
    }
    let mut out = String::new();
    for (i, w) in watches.iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        let reason = w
            .pause_reason
            .as_deref()
            .map(|r| format!(" · {r}"))
            .unwrap_or_default();
        let host = w.host_kind.as_deref().unwrap_or("auto");
        let _ = write!(
            out,
            "{} · {} ({}) · {} · cycles {}/{} · wakes {}{reason}",
            w.pr_url,
            w.session_id,
            host,
            w.status.as_str(),
            w.cycle_count,
            w.max_cycles,
            w.wake_count
        );
    }
    out
}
