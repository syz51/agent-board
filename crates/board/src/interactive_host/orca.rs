//! Thin Orca adapter implementing [`InteractiveHost`] over the stock signed `orca` CLI
//! (verified against Orca v1.4.323).
//!
//! Drives local or paired (`--environment <selector>`) Orca runtimes with zero app forks:
//! - `orca status --json` for availability probes
//! - `orca repo list --json`, `orca project list --json`, `orca project setups --json`
//! - `orca agent list [--state working] --json`, `orca agent show orca_session_id:<uuid> --json`,
//!   `orca agent read orca_session_id:<uuid> [--limit <n>] --json`,
//!   `orca agent wait <request-id> [--timeout <secs>] --json`
//! - `orca agent launch --agent <agent> --surface chat --worktree path:<dir> [--focus] [--model <id> --effort <lvl>] --prompt=<text> [--retry-launch <opId>] --json`
//!   and `orca worktree create --repo path:<dir> --name <name> --no-parent --agent <agent> --surface chat [--activate] [--base-branch <ref>] [--branch <name>] [--model <id> --effort <lvl>] --prompt=<text> [--retry-launch <opId>] --json`
//! - `orca agent send orca_session_id:<uuid> --text=<text> [--now] [--retry-request <reqId>] --json`
//! - `orca reference add <url> --worktree <selector> --json` for PR linking
//!
//! Reports `supports_interrupt = false` because Orca v1.4.323 exposes no general
//! `orca agent interrupt` CLI; [`InteractiveHost::interrupt`] returns an actionable
//! unsupported error.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use board_proto::{AgentSource, Runtime, Timestamp};
use chrono::DateTime;
use futures_util::future::BoxFuture;
use serde_json::Value;

use crate::config::{Config, InteractiveHostKind, ThreadModel};
use crate::identity::{ORCA_SESSION_ENV, ORCA_SESSION_ID_PREFIX, normalize_orca_session_id};
use crate::interactive_host::{
    HostCapabilities, HostProject, InteractiveHost, LaunchOptions, ProjectSessionsBatch,
    RecentMessages, RunningBatch, SessionDetail, SessionInfo, SessionMessage, SessionSummary,
    UserMessage,
};
use crate::t3::SendMode;

/// Stock macOS app-bundle path for the signed Orca CLI.
pub const DEFAULT_ORCA_APP_BIN: &str = "/Applications/Orca.app/Contents/Resources/bin/orca";
/// Environment variable Orca injects inside its sessions naming the active CLI binary.
pub const ORCA_CLI_COMMAND_ENV: &str = "ORCA_CLI_COMMAND";
/// Environment variable selecting a paired Orca runtime (e.g. `laptop-air` or `local`).
pub const ORCA_ENVIRONMENT_ENV: &str = "ORCA_ENVIRONMENT";
/// Default agent id passed to `orca agent launch --agent` / `orca worktree create --agent`.
pub const DEFAULT_ORCA_AGENT: &str = "antigravity";

const STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_CLI_TIMEOUT: Duration = Duration::from_secs(30);
const LAUNCH_CLI_TIMEOUT: Duration = Duration::from_secs(60);

static WORKTREE_NAME_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Typed error returned by the `orca` CLI JSON envelope (`{ ok: false, error: { code, message, data } }`).
#[derive(Debug, Clone)]
pub struct OrcaCliError {
    pub code: String,
    pub message: String,
    pub data: Value,
}

impl OrcaCliError {
    /// True when Orca reports that the referenced session id does not exist on the target host.
    pub fn is_unknown_agent(&self) -> bool {
        matches!(self.code.as_str(), "agent_unknown" | "agent_invalid_id")
    }

    /// True when `orca agent read` reports the agent has no readable transcript yet.
    pub fn is_no_transcript(&self) -> bool {
        self.code == "agent_no_transcript"
    }

    /// Returns the durable `requestId` attached to a retryable ambiguous send error
    /// (`agent_session_operation_unknown`, `operation_unknown`, `runtime_timeout`, or any error
    /// explicitly marked `data.retrySafe == true`) so the caller can replay safely via
    /// `--retry-request <requestId>`. Returns `None` when `data.retrySafe == false`.
    pub fn retry_request_id(&self) -> Option<&str> {
        let retry_safe = self.data["retrySafe"].as_bool();
        if retry_safe == Some(false) {
            return None;
        }
        let retryable = retry_safe == Some(true)
            || matches!(
                self.code.as_str(),
                "operation_unknown" | "agent_session_operation_unknown" | "runtime_timeout"
            );
        retryable
            .then(|| self.data["requestId"].as_str())
            .flatten()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Returns the durable `operationId` attached to an ambiguous launch error so the caller can
    /// replay safely via `--retry-launch <operationId>`. Returns `None` when
    /// `data.retrySafe == false`.
    pub fn retry_launch_id(&self) -> Option<&str> {
        if self.data["retrySafe"].as_bool() == Some(false) {
            return None;
        }
        self.data["operationId"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
}

impl std::fmt::Display for OrcaCliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "orca {}: {}", self.code, self.message)
    }
}

impl std::error::Error for OrcaCliError {}

/// Registered Orca repository returned by `orca repo list --json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrcaRepo {
    pub id: String,
    pub path: PathBuf,
    pub display_name: String,
    pub canonical_key: Option<String>,
    pub execution_host_id: Option<String>,
    pub hidden: bool,
}

impl OrcaRepo {
    /// True when this repo lives on the Orca runtime itself (`executionHostId` absent or
    /// `"local"`), as opposed to an attached remote SSH target (`"ssh:..."`, etc.).
    pub fn is_local_host(&self) -> bool {
        self.execution_host_id
            .as_deref()
            .is_none_or(|h| h.eq_ignore_ascii_case("local"))
    }
}

/// Registered Orca project returned by `orca project list --json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrcaProject {
    pub id: String,
    pub display_name: String,
    pub canonical_key: Option<String>,
    pub source_repo_ids: Vec<String>,
}

/// Host-local project setup returned by `orca project setups --json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrcaProjectSetup {
    pub id: String,
    pub project_id: String,
    pub host_id: String,
    pub repo_id: Option<String>,
    pub path: PathBuf,
    pub display_name: String,
    pub setup_state: String,
}

/// Turn completion verdict returned by `orca agent wait <request-id> --json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrcaWaitResult {
    pub request_id: String,
    pub session_id: Option<String>,
    pub status: String,
    pub turn: Option<String>,
    pub outcome: Option<String>,
    pub reason: Option<String>,
}

/// Thin [`InteractiveHost`] driver backed by the stock signed `orca` CLI.
#[derive(Debug, Clone)]
pub struct OrcaHost {
    pub bin: PathBuf,
    pub environment: Option<String>,
    pub agent: String,
    pub timeout: Duration,
}

impl OrcaHost {
    /// Constructs an [`OrcaHost`] invoking `bin` against the local Orca runtime.
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: bin.into(),
            environment: None,
            agent: DEFAULT_ORCA_AGENT.to_owned(),
            timeout: DEFAULT_CLI_TIMEOUT,
        }
    }

    /// Resolves the `orca` binary, optional `--environment` selector, and default launch agent
    /// from `config` and standard Orca environment variables (`ORCA_CLI_COMMAND`, `PATH`,
    /// `/Applications/Orca.app/Contents/Resources/bin/orca`, `ORCA_ENVIRONMENT`).
    pub fn locate(config: &Config) -> Self {
        let cli_env = std::env::var_os(ORCA_CLI_COMMAND_ENV);
        let path_env = std::env::var_os("PATH");
        let env_selector = config
            .interactive_host_environment()
            .map(str::to_owned)
            .or_else(|| {
                std::env::var(ORCA_ENVIRONMENT_ENV)
                    .ok()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
            });
        let bin = locate_orca_bin_with(
            config.interactive_host_orca_bin(),
            cli_env.as_deref(),
            path_env.as_deref(),
            Path::new(DEFAULT_ORCA_APP_BIN),
        );
        Self {
            bin,
            environment: env_selector,
            agent: config
                .interactive_host_agent()
                .unwrap_or(DEFAULT_ORCA_AGENT)
                .to_owned(),
            timeout: DEFAULT_CLI_TIMEOUT,
        }
    }

    #[must_use]
    pub fn with_environment(mut self, environment: Option<String>) -> Self {
        self.environment = environment
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        self
    }

    #[must_use]
    pub fn with_agent(mut self, agent: impl Into<String>) -> Self {
        let a = agent.into();
        if !a.trim().is_empty() {
            self.agent = a.trim().to_owned();
        }
        self
    }

    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Formats a board session id into Orca's canonical `orca_session_id:<uuid>` selector.
    pub fn session_selector(session_id: &str) -> Result<String> {
        let bare = normalize_orca_session_id(session_id);
        validate_orca_token("session_id", bare)?;
        Ok(format!("{ORCA_SESSION_ID_PREFIX}{bare}"))
    }

    /// Executes `orca <args...> [--environment <selector>] --json` and unwraps the JSON
    /// `{ ok, result, error }` envelope. When `allow_nonzero_json` is true (used by
    /// `orca agent wait`, which exits 2 on `timed_out` while emitting valid JSON), a valid
    /// `ok: true` envelope is returned regardless of exit status.
    async fn run_json(
        &self,
        args: &[String],
        timeout: Duration,
        allow_nonzero_json: bool,
    ) -> Result<Value> {
        let mut full_args: Vec<String> = args.to_vec();
        if let Some(env) = &self.environment {
            validate_orca_token("environment", env)?;
            full_args.push("--environment".to_owned());
            full_args.push(env.clone());
        }
        full_args.push("--json".to_owned());

        let mut cmd = tokio::process::Command::new(&self.bin);
        cmd.args(&full_args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let output = tokio::time::timeout(timeout, cmd.output())
            .await
            .map_err(|_| {
                anyhow!(
                    "failed to run orca {}: timed out after {}s",
                    args.first().map_or("", String::as_str),
                    timeout.as_secs()
                )
            })?
            .with_context(|| format!("failed to run orca binary {:?}", self.bin))?;

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if let Some(envelope) = parse_json_envelope(&stdout) {
            if envelope["ok"].as_bool() == Some(true) {
                if output.status.success() || allow_nonzero_json {
                    return Ok(envelope["result"].clone());
                }
            } else if envelope["ok"].as_bool() == Some(false) {
                let err = &envelope["error"];
                let code = err["code"].as_str().unwrap_or("orca_error").to_owned();
                let message = err["message"]
                    .as_str()
                    .unwrap_or("orca command failed")
                    .to_owned();
                return Err(anyhow::Error::new(OrcaCliError {
                    code,
                    message,
                    data: err["data"].clone(),
                }));
            }
        }
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        if output.status.success() {
            bail!(
                "orca {} returned non-JSON output: {detail}",
                args.first().map_or("", String::as_str)
            );
        }
        bail!(
            "failed to run orca {} (exit {}): {detail}",
            args.first().map_or("", String::as_str),
            output.status
        )
    }

    /// Lists registered repositories (`orca repo list --json`).
    pub async fn list_repos(&self) -> Result<Vec<OrcaRepo>> {
        let res = self
            .run_json(&["repo".into(), "list".into()], self.timeout, false)
            .await?;
        let repos = res["repos"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|r| {
                let id = r["id"].as_str()?.trim();
                let path = r["path"].as_str()?.trim();
                if id.is_empty() || path.is_empty() {
                    return None;
                }
                let path_buf = PathBuf::from(path);
                let display_name = r["displayName"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| path_buf.file_name().and_then(|n| n.to_str()))
                    .unwrap_or(id)
                    .to_owned();
                Some(OrcaRepo {
                    id: id.to_owned(),
                    path: path_buf,
                    display_name,
                    canonical_key: r["gitRemoteIdentity"]["canonicalKey"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    execution_host_id: r["executionHostId"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    hidden: !r["hiddenAt"].is_null(),
                })
            })
            .collect();
        Ok(repos)
    }

    /// Lists registered projects (`orca project list --json`).
    pub async fn list_projects(&self) -> Result<Vec<OrcaProject>> {
        let res = self
            .run_json(&["project".into(), "list".into()], self.timeout, false)
            .await?;
        let projects = res["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| {
                let id = p["id"].as_str()?.trim();
                if id.is_empty() {
                    return None;
                }
                Some(OrcaProject {
                    id: id.to_owned(),
                    display_name: p["displayName"].as_str().unwrap_or(id).to_owned(),
                    canonical_key: p["gitRemoteIdentity"]["canonicalKey"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    source_repo_ids: p["sourceRepoIds"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect(),
                })
            })
            .collect();
        Ok(projects)
    }

    /// Lists host project setups (`orca project setups [--project <id>] --json`).
    pub async fn list_project_setups(
        &self,
        project: Option<&str>,
    ) -> Result<Vec<OrcaProjectSetup>> {
        let mut args = vec!["project".into(), "setups".into()];
        if let Some(proj) = project.map(str::trim).filter(|s| !s.is_empty()) {
            validate_orca_token("project", proj)?;
            args.push("--project".into());
            args.push(proj.to_owned());
        }
        let res = self.run_json(&args, self.timeout, false).await?;
        let setups = res["setups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|s| {
                let id = s["id"].as_str()?.trim();
                let path = s["path"].as_str()?.trim();
                if id.is_empty() || path.is_empty() {
                    return None;
                }
                Some(OrcaProjectSetup {
                    id: id.to_owned(),
                    project_id: s["projectId"].as_str().unwrap_or("").to_owned(),
                    host_id: s["hostId"].as_str().unwrap_or("local").to_owned(),
                    repo_id: s["repoId"]
                        .as_str()
                        .filter(|v| !v.is_empty())
                        .map(str::to_owned),
                    path: PathBuf::from(path),
                    display_name: s["displayName"].as_str().unwrap_or(id).to_owned(),
                    setup_state: s["setupState"].as_str().unwrap_or("unknown").to_owned(),
                })
            })
            .collect();
        Ok(setups)
    }

    /// Waits for a sent prompt request (`orca agent wait <request-id> --timeout <secs> --json`).
    pub async fn wait_request(
        &self,
        request_id: &str,
        timeout_secs: u64,
    ) -> Result<OrcaWaitResult> {
        validate_orca_token("request_id", request_id)?;
        let secs = timeout_secs.clamp(1, 600);
        let args = vec![
            "agent".into(),
            "wait".into(),
            request_id.to_owned(),
            "--timeout".into(),
            secs.to_string(),
        ];
        let cli_timeout = Duration::from_secs(secs.saturating_add(15));
        let res = self.run_json(&args, cli_timeout, true).await?;
        Ok(OrcaWaitResult {
            request_id: res["requestId"].as_str().unwrap_or(request_id).to_owned(),
            session_id: res["orcaSessionId"]
                .as_str()
                .map(normalize_orca_session_id)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            status: res["status"].as_str().unwrap_or("unproven").to_owned(),
            turn: res["turn"].as_str().map(str::to_owned),
            outcome: res["outcome"].as_str().map(str::to_owned),
            reason: res["reason"].as_str().map(str::to_owned),
        })
    }

    /// Links a PR or issue URL to a workspace (`orca reference add <url> --worktree <selector> --json`).
    pub async fn add_reference(&self, worktree_selector: &str, url: &str) -> Result<()> {
        let url = url.trim();
        let selector = worktree_selector.trim();
        if url.is_empty() || url.starts_with('-') || url.chars().any(char::is_whitespace) {
            bail!("invalid reference url {url:?}");
        }
        if selector.is_empty() || selector.starts_with('-') {
            bail!("invalid worktree selector {selector:?}");
        }
        let args = vec![
            "reference".into(),
            "add".into(),
            url.to_owned(),
            "--worktree".into(),
            selector.to_owned(),
        ];
        self.run_json(&args, self.timeout, false).await?;
        Ok(())
    }

    /// Sends a prompt via `orca agent send <id> --text=<text> [--now] [--retry-request <reqId>] --json`,
    /// automatically replaying once with `--retry-request <requestId>` if Orca returns a
    /// retry-safe ambiguous error (such as `agent_session_operation_unknown`,
    /// `operation_unknown`, or `runtime_timeout`) carrying a durable `requestId`. Returns the
    /// accepted `requestId` when present.
    pub async fn send_prompt(
        &self,
        session_id: &str,
        message: &str,
        mode: SendMode,
        retry_request_id: Option<&str>,
    ) -> Result<Option<String>> {
        let selector = Self::session_selector(session_id)?;
        let res = match self
            .run_send_once(&selector, message, mode, retry_request_id)
            .await
        {
            Ok(val) => val,
            Err(err) if retry_request_id.is_none() => {
                if let Some(req_id) = err
                    .downcast_ref::<OrcaCliError>()
                    .and_then(OrcaCliError::retry_request_id)
                {
                    let req_id = req_id.to_owned();
                    self.run_send_once(&selector, message, mode, Some(&req_id))
                        .await?
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        };
        if res["status"].as_str() == Some("refused") {
            let code = res["code"].as_str().unwrap_or("refused");
            let msg = res["message"]
                .as_str()
                .unwrap_or("orca agent send refused the prompt");
            bail!("orca agent send refused ({code}): {msg}");
        }
        let req_id = res["receipt"]["requestId"]
            .as_str()
            .or_else(|| res["requestId"].as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(req_id)
    }

    async fn run_send_once(
        &self,
        selector: &str,
        message: &str,
        mode: SendMode,
        retry_request_id: Option<&str>,
    ) -> Result<Value> {
        let mut args = vec![
            "agent".into(),
            "send".into(),
            selector.to_owned(),
            format!("--text={message}"),
        ];
        if matches!(mode, SendMode::Steer | SendMode::Auto | SendMode::Restart) {
            args.push("--now".into());
        }
        if let Some(req_id) = retry_request_id {
            validate_orca_token("retry_request_id", req_id)?;
            args.push("--retry-request".into());
            args.push(req_id.to_owned());
        }
        self.run_json(&args, self.timeout, false).await
    }

    /// Launches a new Orca chat session in an existing directory (`orca agent launch`) or a
    /// new worktree (`orca worktree create --agent`), replaying once with `--retry-launch <opId>`
    /// when Orca returns an ambiguous error carrying `data.operationId`.
    pub async fn launch_with_retry(
        &self,
        project: &Path,
        prompt: &str,
        options: &LaunchOptions<'_>,
        retry_launch_id: Option<&str>,
    ) -> Result<String> {
        let res = match self
            .run_launch_once(project, prompt, options, retry_launch_id)
            .await
        {
            Ok(val) => val,
            Err(err) if retry_launch_id.is_none() => {
                if let Some(op_id) = err
                    .downcast_ref::<OrcaCliError>()
                    .and_then(OrcaCliError::retry_launch_id)
                {
                    let op_id = op_id.to_owned();
                    self.run_launch_once(project, prompt, options, Some(&op_id))
                        .await?
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        };
        extract_launched_session_id(&res)
    }

    async fn run_launch_once(
        &self,
        project: &Path,
        prompt: &str,
        options: &LaunchOptions<'_>,
        retry_launch_id: Option<&str>,
    ) -> Result<Value> {
        let project_str = project.display().to_string();
        let mut args: Vec<String> = if options.local {
            let mut v = vec![
                "agent".into(),
                "launch".into(),
                "--agent".into(),
                self.agent.clone(),
                "--surface".into(),
                "chat".into(),
                "--worktree".into(),
                format!("path:{project_str}"),
            ];
            if options.reveal {
                v.push("--focus".into());
            }
            v
        } else {
            let wt_name = derive_worktree_name(options.branch, options.title);
            let mut v = vec![
                "worktree".into(),
                "create".into(),
                "--repo".into(),
                format!("path:{project_str}"),
                "--name".into(),
                wt_name,
                "--no-parent".into(),
                "--agent".into(),
                self.agent.clone(),
                "--surface".into(),
                "chat".into(),
            ];
            if options.reveal {
                v.push("--activate".into());
            }
            if let Some(base) = options.worktree_base {
                v.push("--base-branch".into());
                v.push(base.to_owned());
            }
            if let Some(branch) = options.branch {
                v.push("--branch".into());
                v.push(branch.to_owned());
            }
            v
        };
        append_model_args(&mut args, options.model);
        args.push(format!("--prompt={prompt}"));
        if let Some(op_id) = retry_launch_id {
            validate_orca_token("retry_launch_id", op_id)?;
            args.push("--retry-launch".into());
            args.push(op_id.to_owned());
        }
        self.run_json(&args, LAUNCH_CLI_TIMEOUT, false).await
    }

    async fn show_agent_raw(&self, session_id: &str) -> Result<Option<Value>> {
        let selector = Self::session_selector(session_id)?;
        match self
            .run_json(
                &["agent".into(), "show".into(), selector],
                self.timeout,
                false,
            )
            .await
        {
            Ok(val) => Ok(Some(val)),
            Err(err)
                if err
                    .downcast_ref::<OrcaCliError>()
                    .is_some_and(OrcaCliError::is_unknown_agent) =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    async fn read_agent_raw(&self, session_id: &str, limit: usize) -> Result<Option<Value>> {
        let selector = Self::session_selector(session_id)?;
        let limit = limit.clamp(1, 100);
        let args = vec![
            "agent".into(),
            "read".into(),
            selector,
            "--limit".into(),
            limit.to_string(),
        ];
        match self.run_json(&args, self.timeout, false).await {
            Ok(val) => Ok(Some(val)),
            Err(err)
                if err
                    .downcast_ref::<OrcaCliError>()
                    .is_some_and(OrcaCliError::is_unknown_agent) =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    async fn list_agents_raw(&self, state: Option<&str>) -> Result<Vec<Value>> {
        let mut args = vec!["agent".into(), "list".into()];
        if let Some(st) = state {
            args.push("--state".into());
            args.push(st.to_owned());
        }
        let res = self.run_json(&args, self.timeout, false).await?;
        Ok(res["agents"].as_array().cloned().unwrap_or_default())
    }
}

impl InteractiveHost for OrcaHost {
    fn kind(&self) -> &'static str {
        "orca"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::Orca
    }

    fn native_id_key(&self) -> &'static str {
        "orca_session_id"
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities {
            supports_steer: true,
            supports_interrupt: false,
            supports_pr_link: true,
            supports_worktree_create: true,
        }
    }

    fn is_available(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            match self
                .run_json(&["status".into()], STATUS_TIMEOUT, false)
                .await
            {
                Ok(res) => {
                    let reachable = res["runtime"]["reachable"].as_bool() != Some(false);
                    let graph_ok = res["graph"]["state"].as_str() != Some("error");
                    reachable && graph_ok
                }
                Err(_) => false,
            }
        })
    }

    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async move {
            let Some(raw) = self.show_agent_raw(session_id).await? else {
                return Ok(None);
            };
            Ok(Some(parse_session_info(&raw)))
        })
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.send_prompt(session_id, message, mode, None).await?;
            Ok(())
        })
    }

    fn interrupt<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            bail!(
                "unsupported: interactive host `orca` (Orca v1.4.323) does not provide a general \
                 `orca agent interrupt` CLI; cannot interrupt session {session_id} — stop the turn \
                 in Orca or steer it with `board host send --steer {session_id}`"
            )
        })
    }

    fn recent_messages<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async move {
            let raw = match self.read_agent_raw(session_id, 40).await {
                Ok(Some(val)) => val,
                Ok(None) => return Ok(None),
                Err(err)
                    if err
                        .downcast_ref::<OrcaCliError>()
                        .is_some_and(OrcaCliError::is_no_transcript) =>
                {
                    return Ok(Some(RecentMessages::default()));
                }
                Err(err) => return Err(err),
            };
            let busy = raw["state"].as_str() == Some("working");
            let user = raw["entries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| {
                    if entry["role"].as_str() != Some("user") {
                        return None;
                    }
                    let text = entry["text"].as_str()?.trim();
                    (!text.is_empty()).then(|| UserMessage {
                        text: text.to_owned(),
                        run: None,
                    })
                })
                .collect();
            Ok(Some(RecentMessages { busy, user }))
        })
    }

    fn link_pr<'a>(&'a self, session_id: &'a str, pr_url: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Some(raw) = self.show_agent_raw(session_id).await? else {
                bail!("session_not_found: session {session_id} not found");
            };
            let selector = select_primary_place(&raw)
                .and_then(|place| {
                    place["worktreeId"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(|id| format!("id:{id}"))
                        .or_else(|| {
                            worktree_path_from_place(place)
                                .map(|p| format!("path:{}", p.display()))
                        })
                })
                .ok_or_else(|| {
                    anyhow!(
                        "orca session {session_id} has no open workspace to attach reference {pr_url}"
                    )
                })?;
            self.add_reference(&selector, pr_url).await
        })
    }

    fn running_sessions<'a>(&'a self, project: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let repos = self.list_repos().await?;
            let agents = self.list_agents_raw(Some("working")).await?;
            let matched = filter_agents_for_project(project, &repos, &agents);
            Ok(matched
                .into_iter()
                .filter_map(|a| {
                    a["orcaSessionId"]
                        .as_str()
                        .map(normalize_orca_session_id)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
                .collect())
        })
    }

    fn running_sessions_batch<'a>(
        &'a self,
        projects: &'a [&'a Path],
    ) -> BoxFuture<'a, Option<RunningBatch>> {
        Box::pin(async move {
            let repos = self.list_repos().await.ok()?;
            let agents = self.list_agents_raw(Some("working")).await.ok()?;
            let mut sessions = BTreeSet::new();
            for project in projects {
                for item in filter_agents_for_project(project, &repos, &agents) {
                    if let Some(id) = item["orcaSessionId"]
                        .as_str()
                        .map(normalize_orca_session_id)
                        .filter(|s| !s.is_empty())
                    {
                        sessions.insert(id.to_owned());
                    }
                }
            }
            Some(RunningBatch {
                sessions,
                unread: Vec::new(),
                holds: Vec::new(),
            })
        })
    }

    fn list_host_projects(&self) -> BoxFuture<'_, Result<Vec<HostProject>>> {
        Box::pin(async move {
            let repos = self.list_repos().await?;
            Ok(repos
                .into_iter()
                .filter(|r| !r.hidden && r.is_local_host())
                .map(|r| {
                    let id = r.canonical_key.unwrap_or_else(|| r.id.clone());
                    HostProject {
                        id,
                        name: r.display_name,
                        path: r.path,
                    }
                })
                .collect())
        })
    }

    fn list_project_sessions<'a>(
        &'a self,
        project: &'a Path,
    ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
        Box::pin(async move {
            let repos = self.list_repos().await?;
            let agents = self.list_agents_raw(None).await?;
            let repo_matches = matching_repo_ids(project, &repos);
            let matched = filter_agents_for_project(project, &repos, &agents);
            if repo_matches.is_empty() && matched.is_empty() {
                return Ok(None);
            }
            let summaries = matched
                .into_iter()
                .filter_map(parse_session_summary)
                .collect();
            Ok(Some(summaries))
        })
    }

    fn list_all_project_sessions<'a>(
        &'a self,
        projects: &'a [(String, PathBuf)],
    ) -> BoxFuture<'a, Option<Result<ProjectSessionsBatch>>> {
        Box::pin(async move {
            if projects.is_empty() {
                return Some(Ok(Vec::new()));
            }
            let repos = match self.list_repos().await {
                Ok(r) => r,
                Err(err) => return Some(Err(err)),
            };
            let agents = match self.list_agents_raw(None).await {
                Ok(a) => a,
                Err(err) => return Some(Err(err)),
            };
            let mut out = Vec::with_capacity(projects.len());
            for (label, path) in projects {
                let matched = filter_agents_for_project(path, &repos, &agents);
                let summaries = matched
                    .into_iter()
                    .filter_map(parse_session_summary)
                    .collect();
                out.push((label.clone(), path.clone(), summaries));
            }
            Some(Ok(out))
        })
    }

    fn read_session<'a>(
        &'a self,
        session_id: &'a str,
        messages: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        Box::pin(async move {
            let Some(show_raw) = self.show_agent_raw(session_id).await? else {
                return Ok(None);
            };
            let read_raw = if messages == 0 {
                None
            } else {
                match self.read_agent_raw(session_id, messages).await {
                    Ok(Some(val)) => Some(val),
                    Ok(None) => None,
                    Err(err)
                        if err
                            .downcast_ref::<OrcaCliError>()
                            .is_some_and(OrcaCliError::is_no_transcript) =>
                    {
                        None
                    }
                    Err(err) => return Err(err),
                }
            };
            Ok(Some(parse_session_detail(
                session_id,
                &show_raw,
                read_raw.as_ref(),
            )))
        })
    }

    fn launch_session<'a>(
        &'a self,
        project: &'a Path,
        prompt: &'a str,
        options: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move { self.launch_with_retry(project, prompt, options, None).await })
    }

    fn send_remote_message_with_mode<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            match self.send_prompt(session_id, message, mode, None).await {
                Ok(_) => Ok(true),
                Err(err)
                    if err
                        .downcast_ref::<OrcaCliError>()
                        .is_some_and(OrcaCliError::is_unknown_agent) =>
                {
                    Ok(false)
                }
                Err(err) => Err(err),
            }
        })
    }
}

/// Decides whether `board watch` or `board host` should attach [`OrcaHost`] for `config`.
///
/// - `[interactive_host] kind = "orca"`: always `true`.
/// - `[interactive_host] kind = "none" | "t3" | "herdr"`: always `false`.
/// - `[interactive_host] kind = "auto"`: `true` only when Orca is explicitly configured
///   (`interactive_host.orca_bin`) or active in the session environment (`ORCA_AGENT_SESSION_ID`
///   or `ORCA_CLI_COMMAND`), so headless/pure-ACP tests and hosts never silently attach an
///   ambient `/Applications/Orca.app` installation.
pub fn should_attach_orca(config: &Config) -> bool {
    let cli_env = std::env::var_os(ORCA_CLI_COMMAND_ENV);
    let session_env = std::env::var_os(ORCA_SESSION_ENV);
    should_attach_orca_with(config, cli_env.as_deref(), session_env.as_deref())
}

pub(crate) fn should_attach_orca_with(
    config: &Config,
    orca_cli_env: Option<&OsStr>,
    orca_session_env: Option<&OsStr>,
) -> bool {
    match config.interactive_host_kind() {
        InteractiveHostKind::Orca => true,
        InteractiveHostKind::None | InteractiveHostKind::T3 | InteractiveHostKind::Herdr => false,
        InteractiveHostKind::Auto => {
            config.interactive_host_orca_bin().is_some()
                || orca_cli_env.is_some_and(|v| !v.is_empty())
                || orca_session_env.is_some_and(|v| !v.is_empty())
        }
    }
}

/// Returns `true` when Orca is locally configured, active in the environment, or installed
/// on `PATH` / `/Applications/Orca.app`, regardless of which primary `[interactive_host].kind`
/// is selected.
pub fn is_orca_locally_available(config: &Config) -> bool {
    let cli_env = std::env::var_os(ORCA_CLI_COMMAND_ENV);
    let session_env = std::env::var_os(ORCA_SESSION_ENV);
    let path_env = std::env::var_os("PATH");
    is_orca_locally_available_with(
        config,
        cli_env.as_deref(),
        session_env.as_deref(),
        path_env.as_deref(),
        Path::new(DEFAULT_ORCA_APP_BIN),
    )
}

pub(crate) fn is_orca_locally_available_with(
    config: &Config,
    orca_cli_env: Option<&OsStr>,
    orca_session_env: Option<&OsStr>,
    path_env: Option<&OsStr>,
    app_bundle_bin: &Path,
) -> bool {
    if config
        .interactive_host_orca_bin()
        .is_some_and(|p| !p.as_os_str().is_empty())
    {
        return true;
    }
    if orca_cli_env.is_some_and(|v| !v.to_string_lossy().trim().is_empty())
        || orca_session_env.is_some_and(|v| !v.to_string_lossy().trim().is_empty())
    {
        return true;
    }
    if let Some(paths) = path_env
        && std::env::split_paths(paths).any(|dir| dir.join("orca").is_file())
    {
        return true;
    }
    app_bundle_bin.is_file()
}

/// Resolves an [`OrcaHost`] for `board watch` when [`should_attach_orca`] is true.
pub fn resolve_orca_for_watch(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    if !should_attach_orca(config) {
        return None;
    }
    let host = OrcaHost::locate(config);
    tracing::info!(
        "attached Orca interactive host ({}{})",
        host.bin.display(),
        host.environment
            .as_deref()
            .map_or_else(String::new, |e| format!("; --environment {e}"))
    );
    Some(Arc::new(host))
}

/// Builds a lazy secondary local [`OrcaHost`] for `board watch` local-agent reconciliation
/// when Orca is installed or active locally while another host (such as T3) is primary.
///
/// Clears any paired `--environment` override so secondary reconciliation always probes the
/// local Orca runtime on this device, and performs zero subprocesses until a local `orca:`
/// agent actually needs reconciliation. Returns `None` when `[interactive_host] kind = "none"`
/// or Orca is absent locally.
pub fn resolve_orca_reconcile_host(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    if config.interactive_host_kind() == InteractiveHostKind::None
        || !is_orca_locally_available(config)
    {
        return None;
    }
    let host = OrcaHost::locate(config).with_environment(None);
    tracing::info!(
        "attached secondary Orca interactive host for local reconciliation ({})",
        host.bin.display()
    );
    Some(Arc::new(host))
}

/// Resolves a one-shot [`OrcaHost`] for `board host` / `board pr` CLI commands when
/// [`should_attach_orca`] is true.
pub fn resolve_orca_cli_host(config: &Config) -> Option<Arc<dyn InteractiveHost>> {
    if !should_attach_orca(config) {
        return None;
    }
    Some(Arc::new(OrcaHost::locate(config)))
}

pub(crate) fn locate_orca_bin_with(
    configured: Option<&Path>,
    cli_env: Option<&OsStr>,
    path_env: Option<&OsStr>,
    app_bundle_bin: &Path,
) -> PathBuf {
    if let Some(p) = configured.filter(|p| !p.as_os_str().is_empty()) {
        return p.to_path_buf();
    }
    if let Some(raw) = cli_env
        && !raw.to_string_lossy().trim().is_empty()
    {
        return PathBuf::from(raw);
    }
    if let Some(paths) = path_env {
        for dir in std::env::split_paths(paths) {
            let candidate = dir.join("orca");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    if app_bundle_bin.is_file() {
        return app_bundle_bin.to_path_buf();
    }
    PathBuf::from("orca")
}

fn validate_orca_token(field: &str, raw: &str) -> Result<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('-')
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        bail!("invalid {field} {raw:?}");
    }
    Ok(())
}

fn parse_json_envelope(stdout: &str) -> Option<Value> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return None;
    }
    serde_json::from_str::<Value>(trimmed).ok().or_else(|| {
        trimmed
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<Value>(line.trim()).ok())
    })
}

fn append_model_args(args: &mut Vec<String>, model: Option<&ThreadModel>) {
    let Some(m) = model else {
        return;
    };
    let model_id = m.model.trim();
    if model_id.is_empty() || model_id.starts_with('-') {
        return;
    }
    args.push("--model".into());
    args.push(model_id.to_owned());
    // Orca v1.4.323 requires `--model` whenever `--effort` is passed.
    let effort = m
        .options
        .get("effort")
        .or_else(|| m.options.get("thought_level"))
        .or_else(|| m.options.get("reasoningEffort"))
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('-'));
    if let Some(lvl) = effort {
        args.push("--effort".into());
        args.push(lvl.to_owned());
    }
}

fn derive_worktree_name(branch: Option<&str>, title: Option<&str>) -> String {
    let raw = branch.or(title).unwrap_or("");
    let slug: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>()
        .split('-')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("-");
    let trimmed: String = slug.chars().take(48).collect();
    let trimmed = trimmed.trim_matches('-');
    if !trimmed.is_empty() {
        trimmed.to_owned()
    } else {
        let seq = WORKTREE_NAME_COUNTER.fetch_add(1, Ordering::Relaxed);
        format!("session-{seq}")
    }
}

fn terminal_fallback_error(handle: Option<&str>, receipt_detail: Option<&str>) -> anyhow::Error {
    let mut context_parts = Vec::new();
    if let Some(h) = handle {
        context_parts.push(format!("handle: {h}"));
    }
    if let Some(detail) = receipt_detail {
        context_parts.push(format!("detail: {detail}"));
    }
    let context = if context_parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", context_parts.join("; "))
    };
    anyhow!(
        "orca launch fell back to a terminal session{context} instead of a chat session; \
         OrcaHost requires a structured chat `orcaSessionId` because `orca agent show`/`read`/`send` \
         reject terminal handles — check Orca's Chat | CLI setting for this agent or message the \
         terminal handle via `orca orchestration send`"
    )
}

fn extract_launched_session_id(result: &Value) -> Result<String> {
    let outcome = result["launch"]
        .get("outcome")
        .filter(|v| v.is_object())
        .or_else(|| result.get("outcome").filter(|v| v.is_object()));
    let receipt_detail = result["launch"]["receipt"]["detail"]
        .as_str()
        .or_else(|| result["receipt"]["detail"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let outcome_kind = outcome
        .and_then(|o| o["kind"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let outcome_handle = outcome
        .and_then(|o| o["handle"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if outcome_kind == Some("terminal") {
        let handle = outcome_handle.or_else(|| {
            result["agentTerminalHandle"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
        return Err(terminal_fallback_error(handle, receipt_detail));
    }

    let handle_candidate = outcome_handle.filter(|h| {
        !h.starts_with("term_")
            && (matches!(outcome_kind, Some("structured" | "chat"))
                || h.starts_with(ORCA_SESSION_ID_PREFIX))
    });

    let candidates = [
        outcome.and_then(|o| o["orcaSessionId"].as_str()),
        outcome.and_then(|o| o["sessionId"].as_str()),
        handle_candidate,
        result["orcaSessionId"].as_str(),
        result["sessionId"].as_str(),
    ];
    if let Some(id) = candidates
        .into_iter()
        .flatten()
        .map(normalize_orca_session_id)
        .find(|s| !s.is_empty() && !s.starts_with("term_"))
    {
        return Ok(id.to_owned());
    }

    if let Some(term_handle) = outcome_handle
        .filter(|h| h.starts_with("term_"))
        .or_else(|| {
            result["agentTerminalHandle"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
    {
        return Err(terminal_fallback_error(Some(term_handle), receipt_detail));
    }

    bail!("orca launch succeeded but returned no chat session id in JSON result: {result}")
}

fn select_primary_place(show_raw: &Value) -> Option<&Value> {
    let places = show_raw["places"].as_array()?;
    places
        .iter()
        .find(|p| p["state"].as_str() == Some("working"))
        .or_else(|| places.first())
}

fn worktree_path_from_id(worktree_id: &str) -> Option<PathBuf> {
    let (_, path) = worktree_id.split_once("::")?;
    let trimmed = path.trim();
    (!trimmed.is_empty()).then(|| PathBuf::from(trimmed))
}

fn worktree_path_from_place(place: &Value) -> Option<PathBuf> {
    place["worktreeId"]
        .as_str()
        .and_then(worktree_path_from_id)
        .or_else(|| {
            place["worktreePath"]
                .as_str()
                .or_else(|| place["cwd"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
}

fn map_orca_runtime(agent: Option<&str>) -> Runtime {
    match agent
        .map(str::trim)
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "claude" | "claude-code" => Runtime::Claude,
        "codex" => Runtime::Codex,
        "opencode" => Runtime::Opencode,
        "pi" => Runtime::Pi,
        "herder" | "herdr" => Runtime::Herder,
        "acp" => Runtime::Acp,
        _ => Runtime::Antigravity,
    }
}

fn normalize_orca_status(state: Option<&str>) -> (String, bool) {
    match state.unwrap_or("unknown") {
        "working" => ("running".to_owned(), true),
        "done" => ("idle".to_owned(), false),
        "blocked" => ("blocked".to_owned(), false),
        "waiting" => ("waiting".to_owned(), false),
        "closed" => ("closed".to_owned(), false),
        other => (other.to_owned(), false),
    }
}

fn format_orca_timestamp(val: &Value) -> Option<String> {
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        return Some(s.to_owned());
    }
    let ms = val.as_i64()?;
    let dt: Timestamp = DateTime::from_timestamp_millis(ms)?;
    Some(dt.to_rfc3339())
}

fn parse_session_info(show_raw: &Value) -> SessionInfo {
    let Some(place) = select_primary_place(show_raw) else {
        return SessionInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: map_orca_runtime(show_raw["agent"].as_str()),
            worktree: None,
            runs: Some(1),
            busy: false,
        };
    };
    let state = place["state"].as_str();
    let (_, busy) = normalize_orca_status(state);
    let pending_requests = u64::from(matches!(state, Some("blocked" | "waiting")));
    let has_run = busy
        || matches!(state, Some("done" | "blocked" | "waiting"))
        || place["lastAssistantMessage"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty());
    SessionInfo {
        archived: false,
        settled: false,
        pending_requests,
        has_open_pr: false,
        has_watched_pr: false,
        runtime: map_orca_runtime(place["agent"].as_str()),
        worktree: worktree_path_from_place(place),
        runs: has_run.then_some(1),
        busy,
    }
}

fn parse_session_summary(item: &Value) -> Option<SessionSummary> {
    let session_id = normalize_orca_session_id(item["orcaSessionId"].as_str()?).to_owned();
    if session_id.is_empty() {
        return None;
    }
    let (status, busy) = normalize_orca_status(item["state"].as_str());
    let title = item["title"]
        .as_str()
        .or_else(|| item["workspace"].as_str())
        .unwrap_or("")
        .to_owned();
    let updated_at = format_orca_timestamp(&item["updatedAt"]).unwrap_or_default();
    let cwd = worktree_path_from_place(item).map(|p| p.display().to_string());
    Some(SessionSummary {
        session_id,
        title,
        status,
        busy,
        updated_at,
        settled: false,
        open_prs: 0,
        parent_session_id: None,
        cwd,
        deep_link: None,
    })
}

fn parse_session_detail(
    requested_id: &str,
    show_raw: &Value,
    read_raw: Option<&Value>,
) -> SessionDetail {
    let session_id = show_raw["orcaSessionId"]
        .as_str()
        .map(normalize_orca_session_id)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| normalize_orca_session_id(requested_id))
        .to_owned();
    let place = select_primary_place(show_raw);
    let archived = place.is_none();
    let raw_state = place
        .and_then(|p| p["state"].as_str())
        .or_else(|| read_raw.and_then(|r| r["state"].as_str()))
        .or(if archived { Some("closed") } else { None });
    let (status, busy) = normalize_orca_status(raw_state);
    let title = place
        .and_then(|p| p["title"].as_str().or_else(|| p["workspace"].as_str()))
        .unwrap_or("")
        .to_owned();
    let worktree = place
        .and_then(worktree_path_from_place)
        .map(|p| p.display().to_string());
    let worktree_id = place
        .and_then(|p| p["worktreeId"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let updated_at = place.and_then(|p| format_orca_timestamp(&p["updatedAt"]));
    let messages: Vec<SessionMessage> = read_raw
        .and_then(|r| r["entries"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let role = entry["role"].as_str()?.to_owned();
            let text = entry["text"].as_str()?.trim();
            (!text.is_empty()).then(|| SessionMessage {
                role,
                text: text.to_owned(),
                run_id: None,
            })
        })
        .collect();
    let assistant_turns = messages.iter().filter(|m| m.role == "assistant").count() as u64;
    let run_count = if assistant_turns > 0 {
        Some(assistant_turns)
    } else if busy || matches!(raw_state, Some("done" | "blocked" | "waiting")) {
        Some(1)
    } else {
        None
    };
    let runtime = Some(map_orca_runtime(
        place
            .and_then(|p| p["agent"].as_str())
            .or_else(|| show_raw["agent"].as_str()),
    ));
    SessionDetail {
        session_id,
        title,
        status,
        busy,
        archived,
        settled: false,
        run_count,
        runtime,
        worktree,
        worktree_id,
        branch: None,
        updated_at,
        deep_link: None,
        messages,
    }
}

fn paths_match(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

fn matching_repo_ids(project: &Path, repos: &[OrcaRepo]) -> BTreeMap<String, PathBuf> {
    repos
        .iter()
        .filter(|r| paths_match(&r.path, project))
        .map(|r| (r.id.clone(), r.path.clone()))
        .collect()
}

fn filter_agents_for_project<'a>(
    project: &Path,
    repos: &[OrcaRepo],
    agents: &'a [Value],
) -> Vec<&'a Value> {
    let repo_ids = matching_repo_ids(project, repos);
    agents
        .iter()
        .filter(|item| {
            let wt_id = item["worktreeId"].as_str().unwrap_or("");
            if let Some((repo_id, path_str)) = wt_id.split_once("::") {
                if repo_ids.contains_key(repo_id) {
                    return true;
                }
                if !path_str.is_empty() && paths_match(Path::new(path_str), project) {
                    return true;
                }
            }
            worktree_path_from_place(item).is_some_and(|p| paths_match(&p, project))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::InteractiveHostConfig;

    #[test]
    fn locate_orca_bin_respects_precedence() {
        let dir = tempfile::tempdir().unwrap();
        let path_dir = dir.path().join("bin");
        let app_dir = dir.path().join("app");
        std::fs::create_dir_all(&path_dir).unwrap();
        std::fs::create_dir_all(&app_dir).unwrap();
        let path_orca = path_dir.join("orca");
        let app_orca = app_dir.join("orca");
        std::fs::write(&path_orca, "#!/bin/sh\n").unwrap();
        std::fs::write(&app_orca, "#!/bin/sh\n").unwrap();

        let explicit = PathBuf::from("/custom/orca");
        assert_eq!(
            locate_orca_bin_with(
                Some(&explicit),
                Some(OsStr::new("/env/orca")),
                Some(path_dir.as_os_str()),
                &app_orca,
            ),
            explicit
        );
        assert_eq!(
            locate_orca_bin_with(
                None,
                Some(OsStr::new("/env/orca")),
                Some(path_dir.as_os_str()),
                &app_orca,
            ),
            PathBuf::from("/env/orca")
        );
        assert_eq!(
            locate_orca_bin_with(None, None, Some(path_dir.as_os_str()), &app_orca),
            path_orca
        );
        let empty_path = dir.path().join("empty");
        std::fs::create_dir_all(&empty_path).unwrap();
        assert_eq!(
            locate_orca_bin_with(None, None, Some(empty_path.as_os_str()), &app_orca),
            app_orca
        );
        assert_eq!(
            locate_orca_bin_with(
                None,
                None,
                Some(empty_path.as_os_str()),
                &dir.path().join("missing-orca"),
            ),
            PathBuf::from("orca")
        );
    }

    #[test]
    fn should_attach_orca_respects_kind_and_active_env() {
        let auto_cfg = Config::default();
        assert!(!should_attach_orca_with(&auto_cfg, None, None));
        assert!(should_attach_orca_with(
            &auto_cfg,
            None,
            Some(OsStr::new("3540ecf3-47c3-4876-b825-81bf5d6b3595"))
        ));
        assert!(should_attach_orca_with(
            &auto_cfg,
            Some(OsStr::new("/usr/local/bin/orca")),
            None
        ));

        let orca_cfg = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::Orca,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(should_attach_orca_with(&orca_cfg, None, None));

        for disabled_kind in [
            InteractiveHostKind::None,
            InteractiveHostKind::T3,
            InteractiveHostKind::Herdr,
        ] {
            let cfg = Config {
                interactive_host: Some(InteractiveHostConfig {
                    kind: disabled_kind,
                    orca_bin: Some(PathBuf::from("/usr/local/bin/orca")),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                !should_attach_orca_with(
                    &cfg,
                    Some(OsStr::new("/usr/local/bin/orca")),
                    Some(OsStr::new("sess-1")),
                ),
                "{disabled_kind:?}"
            );
        }
    }

    #[test]
    fn is_orca_locally_available_detects_installed_binary_even_when_t3_is_primary() {
        let dir = tempfile::tempdir().unwrap();
        let empty_path = dir.path().join("empty");
        let path_dir = dir.path().join("bin");
        let app_dir = dir.path().join("app");
        std::fs::create_dir_all(&empty_path).unwrap();
        std::fs::create_dir_all(&path_dir).unwrap();
        std::fs::create_dir_all(&app_dir).unwrap();
        let missing_app = app_dir.join("missing-orca");

        let t3_primary = Config {
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::T3,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!is_orca_locally_available_with(
            &t3_primary,
            None,
            None,
            Some(empty_path.as_os_str()),
            &missing_app,
        ));

        let app_orca = app_dir.join("orca");
        std::fs::write(&app_orca, "#!/bin/sh\n").unwrap();
        assert!(is_orca_locally_available_with(
            &t3_primary,
            None,
            None,
            Some(empty_path.as_os_str()),
            &app_orca,
        ));

        let path_orca = path_dir.join("orca");
        std::fs::write(&path_orca, "#!/bin/sh\n").unwrap();
        assert!(is_orca_locally_available_with(
            &t3_primary,
            None,
            None,
            Some(path_dir.as_os_str()),
            &missing_app,
        ));
    }

    #[cfg(unix)]
    fn write_mock_orca(
        dir: &Path,
        repo: &Path,
        wt: &Path,
        log: &Path,
        state_dir: &Path,
    ) -> PathBuf {
        let bin = dir.join("mock-orca");
        let script = format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "status --json"|"status --environment")
    printf '%s\n' '{{"id":"s1","ok":true,"result":{{"runtime":{{"reachable":true,"state":"ready"}},"graph":{{"state":"ready"}}}}}}'
    ;;
  "repo list")
    printf '%s\n' '{{"id":"r1","ok":true,"result":{{"repos":[{{"id":"repo-1","path":"{repo}","displayName":"agent-board","gitRemoteIdentity":{{"canonicalKey":"github.com/syz51/agent-board"}}}}]}}}}'
    ;;
  "project list")
    printf '%s\n' '{{"id":"p1","ok":true,"result":{{"projects":[{{"id":"github:syz51/agent-board","displayName":"agent-board","gitRemoteIdentity":{{"canonicalKey":"github.com/syz51/agent-board"}},"sourceRepoIds":["repo-1"]}}]}}}}'
    ;;
  "project setups")
    printf '%s\n' '{{"id":"ps1","ok":true,"result":{{"setups":[{{"id":"setup-1","projectId":"github:syz51/agent-board","hostId":"local","repoId":"repo-1","path":"{repo}","displayName":"agent-board","setupState":"ready"}}]}}}}'
    ;;
  "agent list")
    if echo "$@" | grep -q -- "--state working"; then
      printf '%s\n' '{{"id":"al1","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-1::{wt}","workspace":"feat-orca","title":"Orca adapter","updatedAt":1798235331423}}],"truncated":false}}}}'
    else
      printf '%s\n' '{{"id":"al2","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-1::{wt}","workspace":"feat-orca","title":"Orca adapter","updatedAt":1798235331423}},{{"orcaSessionId":"22222222-3333-4444-5555-666666666666","kind":"chat","agent":"claude","state":"done","worktreeId":"repo-1::{repo}","workspace":"main","title":"Finished audit","updatedAt":1798235000000}}],"truncated":false}}}}'
    fi
    ;;
  "agent show")
    case "$3" in
      "orca_session_id:11111111-2222-3333-4444-555555555555")
        printf '%s\n' '{{"id":"as1","ok":true,"result":{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","places":[{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-1::{wt}","workspace":"feat-orca","hostId":"local","title":"Orca adapter","lastAssistantMessage":"Working on driver","updatedAt":1798235331423}}]}}}}'
        ;;
      "orca_session_id:closed-1")
        printf '%s\n' '{{"id":"as2","ok":true,"result":{{"orcaSessionId":"orca_session_id:closed-1","kind":"chat","places":[]}}}}'
        ;;
      "orca_session_id:notranscript-1")
        printf '%s\n' '{{"id":"as3","ok":true,"result":{{"orcaSessionId":"orca_session_id:notranscript-1","kind":"chat","places":[{{"orcaSessionId":"orca_session_id:notranscript-1","kind":"chat","agent":"antigravity","state":"done","worktreeId":"repo-1::{repo}","workspace":"main","hostId":"local","title":"No transcript yet","updatedAt":1798235331423}}]}}}}'
        ;;
      *)
        printf '%s\n' '{{"id":"as4","ok":false,"error":{{"code":"agent_unknown","message":"No agent on this Orca","data":{{"effectsApplied":false}}}}}}'
        exit 1
        ;;
    esac
    ;;
  "agent read")
    case "$3" in
      "orca_session_id:11111111-2222-3333-4444-555555555555")
        printf '%s\n' '{{"id":"ar1","ok":true,"result":{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","source":"chat","state":"working","entries":[{{"kind":"message","role":"user","text":"Implement OrcaHost"}},{{"kind":"message","role":"assistant","text":"Working on driver"}}],"limited":false}}}}'
        ;;
      "orca_session_id:notranscript-1")
        printf '%s\n' '{{"id":"ar2","ok":false,"error":{{"code":"agent_no_transcript","message":"No transcript yet","data":{{}}}}}}'
        exit 1
        ;;
      *)
        printf '%s\n' '{{"id":"ar3","ok":false,"error":{{"code":"agent_unknown","message":"No agent on this Orca","data":{{"effectsApplied":false}}}}}}'
        exit 1
        ;;
    esac
    ;;
  "agent launch")
    if ! echo "$@" | grep -q -- "--retry-launch" && [ ! -f '{state}/launch-retried' ]; then
      touch '{state}/launch-retried'
      printf '%s\n' '{{"id":"alx","ok":false,"error":{{"code":"operation_unknown","message":"Launch reply lost","data":{{"operationId":"op-launch-77"}}}}}}'
      exit 1
    fi
    printf '%s\n' '{{"id":"alok","ok":true,"result":{{"outcome":{{"kind":"structured","sessionId":"aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee","handle":"orca_session_id:aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee"}}}}}}'
    ;;
  "worktree create")
    printf '%s\n' '{{"id":"wc1","ok":true,"result":{{"launch":{{"outcome":{{"kind":"structured","orcaSessionId":"orca_session_id:bbbb2222-cccc-dddd-eeee-ffffffffffff"}}}}}}}}'
    ;;
  "agent send")
    if [ "$3" = "orca_session_id:missing-1" ]; then
      printf '%s\n' '{{"id":"sn0","ok":false,"error":{{"code":"agent_unknown","message":"No agent","data":{{"effectsApplied":false}}}}}}'
      exit 1
    fi
    if ! echo "$@" | grep -q -- "--retry-request" && echo "$4" | grep -q "trigger-retry"; then
      printf '%s\n' '{{"id":"sn1","ok":false,"error":{{"code":"operation_unknown","message":"Send may have reached chat","data":{{"requestId":"req-retry-99"}}}}}}'
      exit 1
    fi
    printf '%s\n' '{{"id":"sn2","ok":true,"result":{{"status":"accepted","receipt":{{"v":1,"kind":"chat","orcaSessionId":"$3","requestId":"req-ok-42","delivery":"admitted_submitted"}}}}}}'
    ;;
  "agent wait")
    if [ "$3" = "req-timeout" ]; then
      printf '%s\n' '{{"id":"aw1","ok":true,"result":{{"requestId":"req-timeout","orcaSessionId":"11111111-2222-3333-4444-555555555555","status":"timed_out"}}}}'
      exit 2
    fi
    printf '%s\n' '{{"id":"aw2","ok":true,"result":{{"requestId":"$3","orcaSessionId":"11111111-2222-3333-4444-555555555555","status":"done","turn":"own","outcome":"success"}}}}'
    ;;
  "reference add")
    printf '%s\n' '{{"id":"ref1","ok":true,"result":{{"added":1}}}}'
    ;;
  *)
    echo "unexpected orca invocation: $@" >&2
    exit 1
    ;;
esac
"#,
            log = log.display(),
            repo = repo.display(),
            wt = wt.display(),
            state = state_dir.display(),
        );
        crate::test_script::write_script(&bin, &script);
        bin
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orca_host_drives_local_and_paired_environment_cli_flags_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("agent-board");
        let wt = dir.path().join("wt-orca");
        let state = dir.path().join("state");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(&state).unwrap();
        let log = dir.path().join("orca.log");
        let bin = write_mock_orca(dir.path(), &repo, &wt, &log, &state);

        let local_host = OrcaHost::new(&bin);
        assert_eq!(local_host.kind(), "orca");
        assert_eq!(local_host.agent_source(), AgentSource::Orca);
        assert_eq!(local_host.native_id_key(), "orca_session_id");
        assert_eq!(
            local_host.capabilities(),
            HostCapabilities {
                supports_steer: true,
                supports_interrupt: false,
                supports_pr_link: true,
                supports_worktree_create: true,
            }
        );
        assert!(local_host.is_available().await);

        // Discovery: repo list, project list, project setups.
        let repos = local_host.list_repos().await.unwrap();
        assert_eq!(repos.len(), 1);
        assert_eq!(repos[0].id, "repo-1");
        let projects = local_host.list_projects().await.unwrap();
        assert_eq!(projects[0].id, "github:syz51/agent-board");
        let setups = local_host
            .list_project_setups(Some("github:syz51/agent-board"))
            .await
            .unwrap();
        assert_eq!(setups[0].setup_state, "ready");

        // Project sessions + running sessions batch.
        let sessions = local_host
            .list_project_sessions(&repo)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sessions.len(), 2);
        assert_eq!(
            sessions[0].session_id,
            "11111111-2222-3333-4444-555555555555"
        );
        assert!(sessions[0].busy);
        assert_eq!(sessions[0].status, "running");
        assert_eq!(sessions[1].status, "idle");
        assert!(
            local_host
                .list_project_sessions(&dir.path().join("unregistered"))
                .await
                .unwrap()
                .is_none()
        );
        let running = local_host.running_sessions(&repo).await.unwrap();
        assert_eq!(running, vec!["11111111-2222-3333-4444-555555555555"]);
        let batch = local_host
            .running_sessions_batch(&[repo.as_path()])
            .await
            .unwrap();
        assert!(
            batch
                .sessions
                .contains("11111111-2222-3333-4444-555555555555")
        );

        // Session info: active, closed (places: []), unknown -> None.
        let active_info = local_host
            .session_info("11111111-2222-3333-4444-555555555555")
            .await
            .unwrap()
            .unwrap();
        assert!(active_info.busy);
        assert!(!active_info.archived);
        assert_eq!(active_info.runtime, Runtime::Antigravity);
        assert_eq!(active_info.worktree.as_deref(), Some(wt.as_path()));
        let closed_info = local_host.session_info("closed-1").await.unwrap().unwrap();
        assert!(closed_info.archived);
        assert!(!closed_info.busy);
        assert!(
            local_host
                .session_info("missing-1")
                .await
                .unwrap()
                .is_none()
        );

        // Read session + recent messages + graceful `agent_no_transcript`.
        let detail = local_host
            .read_session("11111111-2222-3333-4444-555555555555", 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.messages.len(), 2);
        assert_eq!(detail.messages[1].text, "Working on driver");
        assert_eq!(
            detail.worktree_id.as_deref(),
            Some(format!("repo-1::{}", wt.display()).as_str())
        );
        let recent = local_host
            .recent_messages("11111111-2222-3333-4444-555555555555")
            .await
            .unwrap()
            .unwrap();
        assert!(recent.busy);
        assert_eq!(recent.user.len(), 1);
        assert_eq!(recent.user[0].text, "Implement OrcaHost");
        let no_tx = local_host
            .read_session("notranscript-1", 5)
            .await
            .unwrap()
            .unwrap();
        assert!(no_tx.messages.is_empty());

        // Launch local (exercises automatic `--retry-launch <opId>` replay + `--model`/`--effort`).
        let model = ThreadModel {
            provider: "antigravity".into(),
            model: "gemini-4-neon".into(),
            options: BTreeMap::from([("effort".into(), "high".into())]),
        };
        let launched_local = local_host
            .launch_session(
                &repo,
                "Audit Orca",
                &LaunchOptions {
                    title: Some("Orca audit"),
                    worktree_base: None,
                    branch: None,
                    local: true,
                    model: Some(&model),
                    reveal: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(launched_local, "aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee");

        // Launch new worktree (`orca worktree create --agent`).
        let launched_wt = local_host
            .launch_session(
                &repo,
                "Build feature",
                &LaunchOptions {
                    title: Some("Feature work"),
                    worktree_base: Some("origin/main"),
                    branch: Some("feat/orca-wt"),
                    local: false,
                    model: None,
                    reveal: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(launched_wt, "bbbb2222-cccc-dddd-eeee-ffffffffffff");

        // Send: queue, steer (`--now`), automatic `--retry-request`, and unknown -> Ok(false).
        local_host
            .send(
                "11111111-2222-3333-4444-555555555555",
                "Queued note",
                SendMode::Queue,
            )
            .await
            .unwrap();
        local_host
            .send(
                "11111111-2222-3333-4444-555555555555",
                "Urgent steer trigger-retry",
                SendMode::Steer,
            )
            .await
            .unwrap();
        assert!(
            !local_host
                .send_remote_message_with_mode("missing-1", "hi", SendMode::Queue)
                .await
                .unwrap()
        );

        // Wait request: exit 0 (`done`) and exit 2 (`timed_out`).
        let done_wait = local_host.wait_request("req-ok-42", 30).await.unwrap();
        assert_eq!(done_wait.status, "done");
        assert_eq!(done_wait.outcome.as_deref(), Some("success"));
        let timed_out_wait = local_host.wait_request("req-timeout", 5).await.unwrap();
        assert_eq!(timed_out_wait.status, "timed_out");

        // PR linking via `orca reference add`.
        local_host
            .link_pr(
                "11111111-2222-3333-4444-555555555555",
                "https://github.com/syz51/agent-board/pull/592",
            )
            .await
            .unwrap();

        // Interrupt is explicitly unsupported with an actionable message.
        let int_err = local_host
            .interrupt("11111111-2222-3333-4444-555555555555")
            .await
            .unwrap_err();
        assert!(
            format!("{int_err:#}").contains("unsupported:"),
            "{int_err:#}"
        );

        // Paired host (`--environment laptop-air`): verify `--environment laptop-air`
        // is passed across commands.
        let paired_host = OrcaHost::new(&bin).with_environment(Some("laptop-air".into()));
        assert!(paired_host.is_available().await);
        let _ = paired_host.list_repos().await.unwrap();
        let _ = paired_host
            .send_prompt(
                "11111111-2222-3333-4444-555555555555",
                "Paired hello",
                SendMode::Auto,
                None,
            )
            .await
            .unwrap();
        paired_host
            .add_reference(
                "name:agent-board",
                "https://github.com/syz51/agent-board/pull/592",
            )
            .await
            .unwrap();

        let recorded = std::fs::read_to_string(&log).unwrap();
        assert!(
            recorded.contains("agent launch --agent antigravity --surface chat --worktree path:")
                && recorded.contains("--model gemini-4-neon --effort high")
                && recorded.contains("--prompt=Audit Orca")
                && recorded.contains("--retry-launch op-launch-77"),
            "launch args missing:\n{recorded}"
        );
        assert!(
            recorded.contains("worktree create --repo path:")
                && recorded.contains("--base-branch origin/main --branch feat/orca-wt")
                && recorded.contains("--agent antigravity --surface chat")
                && recorded.contains("--prompt=Build feature"),
            "worktree create args missing:\n{recorded}"
        );
        assert!(
            recorded.contains(
                "--text=Urgent steer trigger-retry --now --retry-request req-retry-99 --json"
            ),
            "send --text/--now/--retry-request missing:\n{recorded}"
        );
        assert!(
            recorded.contains(
                "reference add https://github.com/syz51/agent-board/pull/592 --worktree id:repo-1::"
            ),
            "reference add missing:\n{recorded}"
        );
        assert!(
            recorded.contains("status --environment laptop-air --json")
                && recorded.contains("repo list --environment laptop-air --json")
                && recorded.contains("--text=Paired hello --now --environment laptop-air --json")
                && recorded.contains("--worktree name:agent-board --environment laptop-air --json"),
            "--environment laptop-air missing:\n{recorded}"
        );
    }

    #[test]
    fn retry_request_id_and_retry_launch_id_respect_codes_and_retry_safe() {
        use serde_json::json;

        let mk = |code: &str, data: Value| OrcaCliError {
            code: code.to_owned(),
            message: "test".to_owned(),
            data,
        };

        // Orca v1.4.323 real retryable codes & retrySafe flag.
        assert_eq!(
            mk(
                "agent_session_operation_unknown",
                json!({ "requestId": "req-1", "retrySafe": true })
            )
            .retry_request_id(),
            Some("req-1")
        );
        assert_eq!(
            mk("operation_unknown", json!({ "requestId": "req-2" })).retry_request_id(),
            Some("req-2")
        );
        assert_eq!(
            mk("runtime_timeout", json!({ "requestId": "req-3" })).retry_request_id(),
            Some("req-3")
        );
        assert_eq!(
            mk(
                "transient_transport_error",
                json!({ "requestId": "req-4", "retrySafe": true })
            )
            .retry_request_id(),
            Some("req-4")
        );

        // Explicit retrySafe: false disables replay even for ambiguous codes.
        assert_eq!(
            mk(
                "agent_session_operation_unknown",
                json!({ "requestId": "req-5", "retrySafe": false })
            )
            .retry_request_id(),
            None
        );
        assert_eq!(
            mk(
                "operation_unknown",
                json!({ "requestId": "req-6", "retrySafe": false })
            )
            .retry_request_id(),
            None
        );
        assert_eq!(
            mk(
                "runtime_timeout",
                json!({ "requestId": "req-7", "retrySafe": false })
            )
            .retry_request_id(),
            None
        );
        // Non-retryable error without retrySafe: true does not replay.
        assert_eq!(
            mk("retry_not_replayable", json!({ "requestId": "req-8" })).retry_request_id(),
            None
        );

        // Launch retry id respects retrySafe != Some(false).
        assert_eq!(
            mk(
                "runtime_timeout",
                json!({ "operationId": "op-1", "retrySafe": true })
            )
            .retry_launch_id(),
            Some("op-1")
        );
        assert_eq!(
            mk("operation_unknown", json!({ "operationId": "op-2" })).retry_launch_id(),
            Some("op-2")
        );
        assert_eq!(
            mk(
                "operation_unknown",
                json!({ "operationId": "op-3", "retrySafe": false })
            )
            .retry_launch_id(),
            None
        );
    }

    #[test]
    fn extract_launched_session_id_accepts_chat_and_rejects_terminal_fallbacks() {
        use serde_json::json;

        assert_eq!(
            extract_launched_session_id(&json!({
                "outcome": {
                    "kind": "structured",
                    "handle": "orca_session_id:aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee"
                }
            }))
            .unwrap(),
            "aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee"
        );
        assert_eq!(
            extract_launched_session_id(&json!({
                "launch": {
                    "outcome": {
                        "kind": "structured",
                        "handle": "orca_session_id:bbbb2222-cccc-dddd-eeee-ffffffffffff"
                    }
                }
            }))
            .unwrap(),
            "bbbb2222-cccc-dddd-eeee-ffffffffffff"
        );
        assert_eq!(
            extract_launched_session_id(&json!({
                "outcome": {
                    "kind": "chat",
                    "handle": "cccc3333-dddd-eeee-ffff-000000000000"
                }
            }))
            .unwrap(),
            "cccc3333-dddd-eeee-ffff-000000000000"
        );

        // Terminal fallback from `orca agent launch` must error with receipt.detail.
        let err = extract_launched_session_id(&json!({
            "outcome": {
                "kind": "terminal",
                "handle": "term_abc123"
            },
            "receipt": {
                "detail": "Chat surface unavailable for antigravity on this host"
            }
        }))
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("terminal"), "{msg}");
        assert!(msg.contains("term_abc123"), "{msg}");
        assert!(
            msg.contains("Chat surface unavailable for antigravity on this host"),
            "{msg}"
        );

        // Terminal fallback from `orca worktree create --agent` must error with launch.receipt.detail.
        let wt_err = extract_launched_session_id(&json!({
            "launch": {
                "outcome": {
                    "kind": "terminal",
                    "handle": "term_wt999"
                },
                "receipt": {
                    "detail": "Chat became unavailable after creating workspace"
                }
            }
        }))
        .unwrap_err();
        let wt_msg = format!("{wt_err:#}");
        assert!(wt_msg.contains("term_wt999"), "{wt_msg}");
        assert!(
            wt_msg.contains("Chat became unavailable after creating workspace"),
            "{wt_msg}"
        );

        // Legacy Orca host returning only `agentTerminalHandle` must error.
        let legacy_err = extract_launched_session_id(&json!({
            "agentTerminalHandle": "term_legacy_1"
        }))
        .unwrap_err();
        assert!(format!("{legacy_err:#}").contains("term_legacy_1"));

        // Untyped terminal handle without `outcome.kind` must also be rejected.
        let untyped_err = extract_launched_session_id(&json!({
            "outcome": {
                "handle": "term_untyped_2"
            }
        }))
        .unwrap_err();
        assert!(format!("{untyped_err:#}").contains("term_untyped_2"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orca_host_handles_leading_dash_payloads_retry_codes_and_terminal_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let capture = dir.path().join("captured-payload.txt");
        let calls_file = dir.path().join("calls.log");
        std::fs::create_dir_all(&repo).unwrap();
        let bin = dir.path().join("strict-orca");

        // Strict mock that rejects bare leading-dash positional args or separated `--prompt`/`--text`
        // flags when followed by a leading-dash value (matching Orca v1.4.323 CLI parsing).
        let script = format!(
            r#"#!/bin/sh
cmd="$1 $2"
printf '%s\n' "$cmd" >> '{calls}'
shift 2

payload=""
has_retry_req=0
has_retry_launch=0
prev=""
for arg in "$@"; do
  if [ "$prev" = "--prompt" ] || [ "$prev" = "--text" ]; then
    case "$arg" in
      -*)
        printf '%s\n' '{{"ok":false,"error":{{"code":"invalid_argument","message":"Unknown flag '"$arg"'"}}}}'
        exit 1
        ;;
    esac
    payload="$arg"
    prev=""
    continue
  fi
  case "$arg" in
    --prompt=*)
      payload="${{arg#--prompt=}}"
      ;;
    --text=*)
      payload="${{arg#--text=}}"
      ;;
    --prompt|--text)
      prev="$arg"
      ;;
    --retry-request)
      has_retry_req=1
      prev="$arg"
      ;;
    --retry-launch)
      has_retry_launch=1
      prev="$arg"
      ;;
    --now|--json|--no-parent)
      ;;
    --agent|--surface|--worktree|--repo|--name|--base-branch|--branch|--model|--effort|--environment)
      prev="$arg"
      ;;
    -*)
      printf '%s\n' '{{"ok":false,"error":{{"code":"invalid_argument","message":"Unknown flag '"$arg"'"}}}}'
      exit 1
      ;;
    *)
      prev=""
      ;;
  esac
done

printf '%s' "$payload" > '{capture}'

case "$cmd" in
  "agent send")
    case "$payload" in
      "retry-agent-session-unknown")
        if [ "$has_retry_req" -eq 0 ]; then
          printf '%s\n' '{{"ok":false,"error":{{"code":"agent_session_operation_unknown","message":"Lost reply","data":{{"requestId":"req-v14323","retrySafe":true}}}}}}'
          exit 1
        fi
        ;;
      "retry-runtime-timeout")
        if [ "$has_retry_req" -eq 0 ]; then
          printf '%s\n' '{{"ok":false,"error":{{"code":"runtime_timeout","message":"Timed out","data":{{"requestId":"req-timeout-1"}}}}}}'
          exit 1
        fi
        ;;
      "no-retry-unsafe")
        printf '%s\n' '{{"ok":false,"error":{{"code":"agent_session_operation_unknown","message":"Not safe to replay","data":{{"requestId":"req-unsafe","retrySafe":false}}}}}}'
        exit 1
        ;;
    esac
    printf '%s\n' '{{"ok":true,"result":{{"status":"accepted","receipt":{{"requestId":"req-ok"}}}}}}'
    ;;
  "agent launch")
    case "$payload" in
      "launch-unsafe")
        printf '%s\n' '{{"ok":false,"error":{{"code":"operation_unknown","message":"Unsafe replay","data":{{"operationId":"op-unsafe","retrySafe":false}}}}}}'
        exit 1
        ;;
      "launch-terminal-fallback")
        printf '%s\n' '{{"ok":true,"result":{{"outcome":{{"kind":"terminal","handle":"term_fallback_1"}},"receipt":{{"detail":"Agent does not support chat surface on this host"}}}}}}'
        exit 0
        ;;
    esac
    printf '%s\n' '{{"ok":true,"result":{{"outcome":{{"kind":"structured","handle":"orca_session_id:11111111-2222-3333-4444-555555555555"}}}}}}'
    ;;
  "worktree create")
    printf '%s\n' '{{"ok":true,"result":{{"launch":{{"outcome":{{"kind":"structured","handle":"orca_session_id:22222222-3333-4444-5555-666666666666"}}}}}}}}'
    ;;
  *)
    exit 1
    ;;
esac
"#,
            calls = calls_file.display(),
            capture = capture.display(),
        );
        crate::test_script::write_script(&bin, &script);
        let host = OrcaHost::new(&bin);

        // 1. Leading `--` payloads (including `---`, `--json`, spaces, `=`, newlines) work cleanly.
        for payload in ["---", "--json", "---\ntitle: a=b\n--now --help"] {
            host.send(
                "11111111-2222-3333-4444-555555555555",
                payload,
                SendMode::Queue,
            )
            .await
            .unwrap();
            assert_eq!(std::fs::read_to_string(&capture).unwrap(), payload);

            let sid_local = host
                .launch_session(
                    &repo,
                    payload,
                    &LaunchOptions {
                        title: Some("Dash test"),
                        worktree_base: None,
                        branch: None,
                        local: true,
                        model: None,
                        reveal: false,
                    },
                )
                .await
                .unwrap();
            assert_eq!(sid_local, "11111111-2222-3333-4444-555555555555");
            assert_eq!(std::fs::read_to_string(&capture).unwrap(), payload);

            let sid_wt = host
                .launch_session(
                    &repo,
                    payload,
                    &LaunchOptions {
                        title: Some("Dash wt"),
                        worktree_base: Some("origin/main"),
                        branch: Some("feat/dash"),
                        local: false,
                        model: None,
                        reveal: false,
                    },
                )
                .await
                .unwrap();
            assert_eq!(sid_wt, "22222222-3333-4444-5555-666666666666");
            assert_eq!(std::fs::read_to_string(&capture).unwrap(), payload);
        }

        // 2. Real Orca v1.4.323 retry codes (`agent_session_operation_unknown` with `retrySafe: true`
        //    and `runtime_timeout`) replay automatically with `--retry-request`.
        host.send(
            "11111111-2222-3333-4444-555555555555",
            "retry-agent-session-unknown",
            SendMode::Queue,
        )
        .await
        .unwrap();
        host.send(
            "11111111-2222-3333-4444-555555555555",
            "retry-runtime-timeout",
            SendMode::Steer,
        )
        .await
        .unwrap();

        // 3. `retrySafe: false` prevents replay on both send and launch (only 1 CLI invocation each).
        let before_send = std::fs::read_to_string(&calls_file)
            .unwrap()
            .lines()
            .count();
        let unsafe_send = host
            .send(
                "11111111-2222-3333-4444-555555555555",
                "no-retry-unsafe",
                SendMode::Queue,
            )
            .await
            .unwrap_err();
        assert!(
            format!("{unsafe_send:#}").contains("agent_session_operation_unknown"),
            "{unsafe_send:#}"
        );
        let after_send = std::fs::read_to_string(&calls_file)
            .unwrap()
            .lines()
            .count();
        assert_eq!(after_send, before_send + 1);

        let before_launch = after_send;
        let unsafe_launch = host
            .launch_session(
                &repo,
                "launch-unsafe",
                &LaunchOptions {
                    title: None,
                    worktree_base: None,
                    branch: None,
                    local: true,
                    model: None,
                    reveal: false,
                },
            )
            .await
            .unwrap_err();
        assert!(
            format!("{unsafe_launch:#}").contains("operation_unknown"),
            "{unsafe_launch:#}"
        );
        let after_launch = std::fs::read_to_string(&calls_file)
            .unwrap()
            .lines()
            .count();
        assert_eq!(after_launch, before_launch + 1);

        // 4. Terminal fallback from `launch_session` returns an actionable error citing `receipt.detail`.
        let fallback_err = host
            .launch_session(
                &repo,
                "launch-terminal-fallback",
                &LaunchOptions {
                    title: None,
                    worktree_base: None,
                    branch: None,
                    local: true,
                    model: None,
                    reveal: false,
                },
            )
            .await
            .unwrap_err();
        let fallback_msg = format!("{fallback_err:#}");
        assert!(fallback_msg.contains("term_fallback_1"), "{fallback_msg}");
        assert!(
            fallback_msg.contains("Agent does not support chat surface on this host"),
            "{fallback_msg}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orca_host_list_host_projects_filters_hidden_and_remote_ssh_repos() {
        let dir = tempfile::tempdir().unwrap();
        let plugins_repo = dir.path().join("orca-plugins");
        let home_folder = dir.path().join("Home");
        let hidden_repo = dir.path().join("hidden-repo");
        std::fs::create_dir_all(&plugins_repo).unwrap();
        std::fs::create_dir_all(&home_folder).unwrap();
        std::fs::create_dir_all(&hidden_repo).unwrap();

        let bin = dir.path().join("orca-projects-mock");
        let script = format!(
            r#"#!/bin/sh
case "$1 $2" in
  "repo list")
    printf '%s\n' '{{"id":"r1","ok":true,"result":{{"repos":[{{"id":"repo-plugins","path":"{plugins}","displayName":"orca-plugins","executionHostId":null,"kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/orca-plugins"}}}},{{"id":"repo-home","path":"{home}","displayName":"Home","executionHostId":"local","kind":"folder"}},{{"id":"repo-hidden","path":"{hidden}","displayName":"archived-tool","hiddenAt":1798299999999,"kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/archived-tool"}}}},{{"id":"repo-ssh","path":"/srv/remote-app","displayName":"remote-app","executionHostId":"ssh:box-1","kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/remote-app"}}}}]}}}}'
    ;;
  *)
    echo "unexpected orca invocation: $@" >&2
    exit 1
    ;;
esac
"#,
            plugins = plugins_repo.display(),
            home = home_folder.display(),
            hidden = hidden_repo.display(),
        );
        crate::test_script::write_script(&bin, &script);

        let host = OrcaHost::new(&bin);
        let listed = host.list_host_projects().await.unwrap();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert_eq!(
            listed[0],
            HostProject {
                id: "github.com/acme/orca-plugins".to_owned(),
                name: "orca-plugins".to_owned(),
                path: plugins_repo,
            }
        );
        assert_eq!(
            listed[1],
            HostProject {
                id: "repo-home".to_owned(),
                name: "Home".to_owned(),
                path: home_folder,
            }
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orca_host_list_all_project_sessions_spawns_at_most_two_cli_calls() {
        let dir = tempfile::tempdir().unwrap();
        let repo_a = dir.path().join("repo-alpha");
        let wt_a = dir.path().join("wt-alpha");
        let repo_b = dir.path().join("repo-beta");
        let repo_c = dir.path().join("repo-gamma");
        let repo_d = dir.path().join("repo-unregistered");
        for p in [&repo_a, &wt_a, &repo_b, &repo_c, &repo_d] {
            std::fs::create_dir_all(p).unwrap();
        }
        let log = dir.path().join("orca-batch.log");
        let fail_flag = dir.path().join("fail-agent-list");
        let bin = dir.path().join("mock-orca-batch");
        let script = format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "repo list")
    printf '%s\n' '{{"id":"r1","ok":true,"result":{{"repos":[{{"id":"repo-a","path":"{ra}","displayName":"repo-alpha"}},{{"id":"repo-b","path":"{rb}","displayName":"repo-beta"}},{{"id":"repo-c","path":"{rc}","displayName":"repo-gamma"}}]}} }}'
    ;;
  "agent list")
    if [ -f '{fail}' ]; then
      printf '%s\n' '{{"id":"al-err","ok":false,"error":{{"code":"runtime_unavailable","message":"orca daemon offline"}}}}'
      exit 1
    fi
    printf '%s\n' '{{"id":"al1","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:11111111-1111-1111-1111-111111111111","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-a::{wta}","workspace":"feat-a","title":"Alpha work","updatedAt":1798235331000}},{{"orcaSessionId":"22222222-2222-2222-2222-222222222222","kind":"chat","agent":"claude","state":"done","worktreeId":"repo-b::{rb}","workspace":"main","title":"Beta audit","updatedAt":1798235000000}}],"truncated":false}}}}'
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
            fail = fail_flag.display(),
        );
        crate::test_script::write_script(&bin, &script);

        let host = OrcaHost::new(&bin);

        // Empty projects list spawns 0 CLI calls.
        let empty = host.list_all_project_sessions(&[]).await.unwrap().unwrap();
        assert!(empty.is_empty());
        assert!(
            !log.exists(),
            "empty project slice should spawn 0 orca calls"
        );

        // Four projects (2 with sessions, 1 registered with 0 sessions, 1 unregistered)
        // must spawn exactly 2 CLI calls (1x `repo list` + 1x `agent list`), not 2*4 = 8.
        let projects = vec![
            ("repo-alpha".to_owned(), repo_a.clone()),
            ("repo-beta".to_owned(), repo_b.clone()),
            ("repo-gamma".to_owned(), repo_c.clone()),
            ("repo-unregistered".to_owned(), repo_d.clone()),
        ];
        let batch = host
            .list_all_project_sessions(&projects)
            .await
            .expect("OrcaHost implements batch session listing")
            .unwrap();
        assert_eq!(batch.len(), 4);
        assert_eq!(batch[0].0, "repo-alpha");
        assert_eq!(batch[0].2.len(), 1);
        assert_eq!(
            batch[0].2[0].session_id,
            "11111111-1111-1111-1111-111111111111"
        );
        assert!(batch[0].2[0].busy);
        assert_eq!(batch[1].0, "repo-beta");
        assert_eq!(batch[1].2.len(), 1);
        assert_eq!(
            batch[1].2[0].session_id,
            "22222222-2222-2222-2222-222222222222"
        );
        assert!(!batch[1].2[0].busy);
        assert!(batch[2].2.is_empty());
        assert!(batch[3].2.is_empty());

        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            calls,
            vec!["repo list --json", "agent list --json"],
            "expected exactly 2 orca CLI calls across 4 projects, got: {calls:?}"
        );

        // Error from `orca agent list` returns `Some(Err(..))` instead of falling back (`None`).
        std::fs::write(&fail_flag, "1").unwrap();
        let err = host
            .list_all_project_sessions(&projects)
            .await
            .expect("errors must return Some(Err), not None")
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("orca daemon offline"),
            "{err:#}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orca_host_reveal_flag_passes_focus_and_activate_only_when_requested() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("agent-board");
        let wt = dir.path().join("wt-orca");
        let state = dir.path().join("state");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(&state).unwrap();
        // Pre-seed launch-retried so `agent launch` succeeds on first invocation.
        std::fs::write(state.join("launch-retried"), "1").unwrap();
        let log = dir.path().join("orca.log");
        let bin = write_mock_orca(dir.path(), &repo, &wt, &log, &state);
        let host = OrcaHost::new(&bin);

        // 1. reveal=false omits --focus and --activate (background launch_session calls).
        host.launch_session(
            &repo,
            "bg local",
            &LaunchOptions {
                local: true,
                reveal: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        host.launch_session(
            &repo,
            "bg wt",
            &LaunchOptions {
                branch: Some("task/bg-1"),
                local: false,
                reveal: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // 2. reveal=true passes --focus on `agent launch` and --activate on `worktree create`.
        host.launch_session(
            &repo,
            "surface local",
            &LaunchOptions {
                local: true,
                reveal: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        host.launch_session(
            &repo,
            "surface wt",
            &LaunchOptions {
                branch: Some("task/surface-1"),
                local: false,
                reveal: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // 3. `read_session(..., 0)` skips `agent read` and still returns `worktree_id`.
        let detail = host
            .read_session("11111111-2222-3333-4444-555555555555", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            detail.worktree_id.as_deref(),
            Some(format!("repo-1::{}", wt.display()).as_str())
        );
        assert!(detail.messages.is_empty());

        let lines: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 5, "unexpected orca invocations: {lines:?}");
        assert!(lines[0].starts_with("agent launch ") && !lines[0].contains("--focus"));
        assert!(lines[1].starts_with("worktree create ") && !lines[1].contains("--activate"));
        assert!(lines[2].starts_with("agent launch ") && lines[2].contains("--focus"));
        assert!(lines[3].starts_with("worktree create ") && lines[3].contains("--activate"));
        assert!(
            lines[4].starts_with("agent show "),
            "read_session(..., 0) must call agent show only (no agent read): {lines:?}"
        );
    }
}
