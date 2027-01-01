//! Deterministic leaf-layer ACP JSON-RPC transcript replay transport and sanitizer.
//!
//! Replays sanitized recordings captured in production [`crate::acp_runner`] JSONL format
//! (`$BOARD_HOME/state/transcripts/<run-id>.jsonl`) directly at the leaf [`AcpTransport`]
//! stdio boundary using in-memory `tokio::io::duplex` pipes. This lets integration tests
//! exercise the entire production [`crate::acp_runner::AcpRunner`], [`crate::local_db::LocalDb`],
//! [`crate::transcript`], usage accounting, hook env suppression, and [`crate::daemon::Daemon`]
//! reconciliation stack unmodified without network or LLM calls.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream};
use tokio::sync::{Notify, watch};

use crate::acp_runner::{
    AcpExitStatus, AcpProcessControl, AcpSpawnRequest, AcpStdin, AcpStdout, AcpTransport,
    AcpTransportStreams,
};

/// Default in-memory stdio pipe buffer capacity for [`ReplayAcpTransport`].
const DEFAULT_DUPLEX_BUFFER_BYTES: usize = 256 * 1024;

/// A single step emitted (or awaited) by the leaf replay driver within one RPC exchange.
#[derive(Debug, Clone, PartialEq)]
pub enum ReplayStep {
    /// JSON-RPC notification written to stdout (e.g. `session/update`).
    AgentNotification(Value),
    /// Agent-to-client JSON-RPC request written to stdout (`method` + `id`, e.g.
    /// `session/request_permission`), awaiting the client's response on stdin before continuing.
    AgentRequest(Value),
    /// Raw non-JSON line written to stdout (recorded as `dir = "stdout_raw"`).
    StdoutRawLine(String),
    /// Line written to stderr (recorded as `dir = "stderr"`).
    StderrLine(String),
    /// Pause point recorded when the original transcript contained a client `session/cancel`
    /// notification; waits for live `AcpRunner` to send `session/cancel` (or close stdin).
    WaitForCancel,
}

/// One client-initiated JSON-RPC request/response exchange recorded in a transcript.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedExchange {
    pub method: String,
    pub original_id: Option<Value>,
    pub steps: Vec<ReplayStep>,
    pub response: Option<Value>,
    pub waits_for_cancel: bool,
}

/// One ACP child process lifecycle segmented from a recorded JSONL transcript.
///
/// Multi-spawn transcripts (e.g. clean idle exit followed by respawn + `session/load`) are
/// split whenever a subsequent `client` `initialize` request appears.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedSpawn {
    pub exchanges: Vec<RecordedExchange>,
    pub exit_code: i32,
}

/// Parsed sequence of ACP spawns and JSON-RPC exchanges from a recorded JSONL transcript.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedTranscript {
    pub spawns: Vec<RecordedSpawn>,
}

impl RecordedTranscript {
    /// Loads and parses a recorded ACP JSONL transcript from disk.
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading ACP transcript fixture {}", path.display()))?;
        Self::parse_jsonl(&raw)
            .with_context(|| format!("parsing ACP transcript fixture {}", path.display()))
    }

    /// Parses production `$BOARD_HOME/state/transcripts/<run-id>.jsonl` content into
    /// replayable spawn segments and exchanges.
    pub fn parse_jsonl(raw: &str) -> Result<Self> {
        let mut spawns: Vec<RecordedSpawn> = Vec::new();
        let mut explicit_exit_codes: Vec<Option<i32>> = Vec::new();

        for (idx, line) in raw.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: Value = serde_json::from_str(trimmed)
                .with_context(|| format!("invalid JSON on transcript line {}", idx + 1))?;
            let dir = rec
                .get("dir")
                .and_then(Value::as_str)
                .with_context(|| format!("missing string `dir` on transcript line {}", idx + 1))?;
            let payload = rec
                .get("payload")
                .with_context(|| format!("missing `payload` on transcript line {}", idx + 1))?;

            match dir {
                "client" => {
                    let method = payload.get("method").and_then(Value::as_str);
                    let id = payload.get("id").cloned();
                    match (method, id) {
                        (Some("initialize"), Some(req_id)) => {
                            spawns.push(RecordedSpawn {
                                exchanges: vec![RecordedExchange {
                                    method: "initialize".to_owned(),
                                    original_id: Some(req_id),
                                    steps: Vec::new(),
                                    response: None,
                                    waits_for_cancel: false,
                                }],
                                exit_code: 0,
                            });
                            explicit_exit_codes.push(None);
                        }
                        (Some("session/cancel"), None) => {
                            if let Some(exchange) =
                                spawns.last_mut().and_then(|s| s.exchanges.last_mut())
                            {
                                exchange.steps.push(ReplayStep::WaitForCancel);
                                exchange.waits_for_cancel = true;
                            }
                        }
                        (Some(m), Some(req_id)) => {
                            let spawn = spawns.last_mut().with_context(|| {
                                format!(
                                    "client request `{m}` on line {} appeared before `initialize`",
                                    idx + 1
                                )
                            })?;
                            spawn.exchanges.push(RecordedExchange {
                                method: m.to_owned(),
                                original_id: Some(req_id),
                                steps: Vec::new(),
                                response: None,
                                waits_for_cancel: false,
                            });
                        }
                        // Client JSON-RPC response to an agent-to-client request (e.g.
                        // `session/request_permission`): live `AcpRunner` supplies its own answer.
                        (None, Some(_)) => {}
                        _ => {}
                    }
                }
                "agent" => {
                    let Some(exchange) = spawns.last_mut().and_then(|s| s.exchanges.last_mut())
                    else {
                        bail!(
                            "agent record on transcript line {} appeared before any client request",
                            idx + 1
                        );
                    };
                    let has_method = payload.get("method").and_then(Value::as_str).is_some();
                    let payload_id = payload.get("id");
                    if !has_method
                        && payload_id.is_some()
                        && payload_id == exchange.original_id.as_ref()
                    {
                        exchange.response = Some(payload.clone());
                    } else if has_method && payload_id.is_some() {
                        exchange
                            .steps
                            .push(ReplayStep::AgentRequest(payload.clone()));
                    } else {
                        exchange
                            .steps
                            .push(ReplayStep::AgentNotification(payload.clone()));
                    }
                }
                "stderr" => {
                    if let Some(line_str) = payload.get("line").and_then(Value::as_str)
                        && let Some(exchange) =
                            spawns.last_mut().and_then(|s| s.exchanges.last_mut())
                    {
                        exchange
                            .steps
                            .push(ReplayStep::StderrLine(line_str.to_owned()));
                    }
                }
                "stdout_raw" => {
                    if let Some(line_str) = payload.get("line").and_then(Value::as_str)
                        && let Some(exchange) =
                            spawns.last_mut().and_then(|s| s.exchanges.last_mut())
                    {
                        exchange
                            .steps
                            .push(ReplayStep::StdoutRawLine(line_str.to_owned()));
                    }
                }
                "runner" => {
                    if payload.get("event").and_then(Value::as_str) == Some("replay_exit")
                        && let Some(code) = payload.get("code").and_then(Value::as_i64)
                        && let Some(slot) = explicit_exit_codes.last_mut()
                    {
                        *slot = Some(i32::try_from(code).unwrap_or(1));
                    }
                }
                _ => {}
            }
        }

        if spawns.is_empty() {
            bail!("recorded ACP transcript contains no `initialize` exchanges");
        }

        for (spawn, explicit_code) in spawns.iter_mut().zip(explicit_exit_codes) {
            if let Some(code) = explicit_code {
                spawn.exit_code = code;
            } else if spawn.exchanges.last().is_some_and(|ex| {
                ex.method == "session/prompt" && ex.response.is_none() && !ex.waits_for_cancel
            }) {
                // Mid-turn crash transcript with no prompt response or cancel.
                spawn.exit_code = 1;
            } else {
                spawn.exit_code = 0;
            }
        }

        Ok(Self { spawns })
    }
}

/// Configuration for [`ReplayAcpTransport`].
#[derive(Clone)]
pub struct ReplayOptions {
    /// When `true`, the final recorded spawn closes stdout and exits immediately after
    /// finishing its last exchange (simulating a process that exits cleanly when idle).
    /// Non-final spawns in a multi-spawn transcript always exit cleanly so `session/load`
    /// resume can proceed.
    pub exit_after_last_turn: bool,
    /// Optional explicit exit code overriding the recorded spawn's exit code.
    pub exit_code_override: Option<i32>,
    /// Optional notifier signaled via [`Notify::notify_one`] when a `WaitForCancel` pause point
    /// is reached and all preceding updates have been flushed to stdout/stderr (storing a permit
    /// so waiters polled after `WaitForCancel` still wake deterministically).
    pub cancel_ready: Option<Arc<Notify>>,
    /// Capacity in bytes for each `tokio::io::duplex` stdio pipe.
    pub duplex_buffer_bytes: usize,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            exit_after_last_turn: false,
            exit_code_override: None,
            cancel_ready: None,
            duplex_buffer_bytes: DEFAULT_DUPLEX_BUFFER_BYTES,
        }
    }
}

/// Observed wire traffic and launch context captured for one replayed ACP spawn.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedSpawnObservation {
    pub spawn_index: usize,
    pub run_id: String,
    pub workdir: PathBuf,
    pub env: BTreeMap<String, String>,
    pub board_agent: Option<String>,
    pub board_task: Option<String>,
    pub client_messages: Vec<Value>,
    pub cancel_received: bool,
    pub teardown_called: bool,
}

/// Deterministic leaf stdio [`AcpTransport`] that replays a [`RecordedTranscript`] over
/// in-memory async pipes without spawning an external binary or touching the network.
#[derive(Clone)]
pub struct ReplayAcpTransport {
    transcript: Arc<RecordedTranscript>,
    options: ReplayOptions,
    observations: Arc<Mutex<Vec<RecordedSpawnObservation>>>,
}

impl ReplayAcpTransport {
    /// Builds a leaf replay transport from a parsed [`RecordedTranscript`].
    pub fn from_transcript(transcript: RecordedTranscript) -> Self {
        Self {
            transcript: Arc::new(transcript),
            options: ReplayOptions::default(),
            observations: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Parses raw JSONL transcript text into a [`ReplayAcpTransport`].
    pub fn from_jsonl(raw: &str) -> Result<Self> {
        Ok(Self::from_transcript(RecordedTranscript::parse_jsonl(raw)?))
    }

    /// Loads a recorded JSONL fixture file into a [`ReplayAcpTransport`].
    pub fn from_file(path: &Path) -> Result<Self> {
        Ok(Self::from_transcript(RecordedTranscript::from_file(path)?))
    }

    /// Applies custom [`ReplayOptions`].
    #[must_use]
    pub fn with_options(mut self, options: ReplayOptions) -> Self {
        self.options = options;
        self
    }

    /// Controls whether the final spawn exits cleanly after its last recorded exchange.
    #[must_use]
    pub fn with_exit_after_last_turn(mut self, exit_after_last_turn: bool) -> Self {
        self.options.exit_after_last_turn = exit_after_last_turn;
        self
    }

    /// Registers a [`Notify`] triggered via [`Notify::notify_one`] when a `WaitForCancel` step
    /// has flushed all prior pre-cancel updates to stdout/stderr.
    #[must_use]
    pub fn with_cancel_ready(mut self, notify: Arc<Notify>) -> Self {
        self.options.cancel_ready = Some(notify);
        self
    }

    /// Overrides the numeric exit code reported when a replayed spawn exits.
    #[must_use]
    pub fn with_exit_code(mut self, code: i32) -> Self {
        self.options.exit_code_override = Some(code);
        self
    }

    /// Number of spawns invoked by [`crate::acp_runner::AcpRunner`] so far.
    pub fn spawn_count(&self) -> usize {
        self.observations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Snapshot of all recorded spawn observations (env, workdir, and JSON-RPC messages).
    pub fn observations(&self) -> Vec<RecordedSpawnObservation> {
        self.observations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// All JSON-RPC client messages sent by [`crate::acp_runner::AcpRunner`] across all spawns.
    pub fn client_messages(&self) -> Vec<Value> {
        self.observations()
            .into_iter()
            .flat_map(|o| o.client_messages)
            .collect()
    }

    /// Returns `true` if `AcpRunner` sent at least one JSON-RPC message with `method`.
    pub fn saw_method(&self, method: &str) -> bool {
        self.client_messages()
            .iter()
            .any(|msg| msg.get("method").and_then(Value::as_str) == Some(method))
    }
}

struct ReplayProcessControl {
    spawn_index: usize,
    observations: Arc<Mutex<Vec<RecordedSpawnObservation>>>,
    shutdown_tx: watch::Sender<bool>,
    exit_rx: watch::Receiver<Option<AcpExitStatus>>,
    driver: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for ReplayProcessControl {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.driver.take() {
            handle.abort();
        }
    }
}

impl AcpProcessControl for ReplayProcessControl {
    fn wait(&mut self) -> BoxFuture<'_, std::io::Result<AcpExitStatus>> {
        Box::pin(async move {
            loop {
                if let Some(status) = self.exit_rx.borrow().clone() {
                    return Ok(status);
                }
                if self.exit_rx.changed().await.is_err() {
                    return Ok(self
                        .exit_rx
                        .borrow()
                        .clone()
                        .unwrap_or_else(|| AcpExitStatus::from_code(0)));
                }
            }
        })
    }

    fn teardown(&mut self, grace: Duration) -> BoxFuture<'_, &'static str> {
        Box::pin(async move {
            {
                let mut guard = self
                    .observations
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(obs) = guard.get_mut(self.spawn_index) {
                    obs.teardown_called = true;
                }
            }

            if self.exit_rx.borrow().is_some() {
                if let Some(handle) = self.driver.take() {
                    let _ = handle.await;
                }
                return "graceful";
            }

            // Give the replay driver a short bounded slice to observe any `session/cancel`
            // or stdin EOF written immediately before `teardown()` was called.
            let graceful_slice = grace.min(Duration::from_millis(50));
            if !graceful_slice.is_zero() {
                let wait_res = tokio::time::timeout(graceful_slice, async {
                    let _ = self.exit_rx.wait_for(Option::is_some).await;
                })
                .await;
                if wait_res.is_ok() {
                    if let Some(handle) = self.driver.take() {
                        let _ = handle.await;
                    }
                    return "graceful";
                }
            }

            let _ = self.shutdown_tx.send(true);
            if let Some(mut handle) = self.driver.take()
                && tokio::time::timeout(Duration::from_millis(250), &mut handle)
                    .await
                    .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
            "replay_closed"
        })
    }
}

impl AcpTransport for ReplayAcpTransport {
    fn spawn(&self, req: AcpSpawnRequest<'_>) -> Result<AcpTransportStreams> {
        let (spawn_index, spawn_plan) = {
            let mut guard = self
                .observations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let spawn_index = guard.len();
            let Some(spawn_plan) = self.transcript.spawns.get(spawn_index).cloned() else {
                bail!(
                    "ACP replay transcript exhausted: requested spawn #{}, but transcript only has {} spawn(s)",
                    spawn_index + 1,
                    self.transcript.spawns.len()
                );
            };
            guard.push(RecordedSpawnObservation {
                spawn_index,
                run_id: req.run_id.to_owned(),
                workdir: req.workdir.to_path_buf(),
                env: req.env.clone(),
                board_agent: req.board_agent.map(str::to_owned),
                board_task: req.board_task.map(str::to_owned),
                client_messages: Vec::new(),
                cancel_received: false,
                teardown_called: false,
            });
            (spawn_index, spawn_plan)
        };
        let has_next_spawn = spawn_index + 1 < self.transcript.spawns.len();
        let exit_code = self
            .options
            .exit_code_override
            .unwrap_or(spawn_plan.exit_code);
        let exit_after_plan = has_next_spawn || self.options.exit_after_last_turn;

        let buf = self.options.duplex_buffer_bytes.max(8 * 1024);
        let (stdin_client, stdin_server) = tokio::io::duplex(buf);
        let (stdout_server, stdout_client) = tokio::io::duplex(buf);
        let (stderr_server, stderr_client) = tokio::io::duplex(buf);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (exit_tx, exit_rx) = watch::channel(None);

        let observations = Arc::clone(&self.observations);
        let cancel_ready = self.options.cancel_ready.clone();
        let driver = tokio::spawn(drive_replay_spawn(ReplaySpawnDriver {
            spawn_index,
            plan: spawn_plan,
            exit_after_plan,
            exit_code,
            stdin_server,
            stdout_server,
            stderr_server,
            observations,
            cancel_ready,
            shutdown_rx,
            exit_tx,
        }));

        Ok(AcpTransportStreams {
            stdin: Box::new(stdin_client) as AcpStdin,
            stdout: Box::new(stdout_client) as AcpStdout,
            stderr: Some(Box::new(stderr_client) as AcpStdout),
            control: Box::new(ReplayProcessControl {
                spawn_index,
                observations: Arc::clone(&self.observations),
                shutdown_tx,
                exit_rx,
                driver: Some(driver),
            }),
        })
    }
}

fn record_client_msg(
    observations: &Mutex<Vec<RecordedSpawnObservation>>,
    spawn_index: usize,
    msg: Value,
) -> bool {
    let is_cancel = msg.get("method").and_then(Value::as_str) == Some("session/cancel");
    let mut guard = observations.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(obs) = guard.get_mut(spawn_index) {
        if is_cancel {
            obs.cancel_received = true;
        }
        obs.client_messages.push(msg);
    }
    is_cancel
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|&s| s).await;
}

async fn write_line_cancelable(
    stream: &mut DuplexStream,
    line: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let mut bytes = Vec::with_capacity(line.len() + 1);
    bytes.extend_from_slice(line.as_bytes());
    bytes.push(b'\n');
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => false,
        res = async {
            stream.write_all(&bytes).await?;
            stream.flush().await
        } => res.is_ok(),
    }
}

async fn write_json_cancelable(
    stream: &mut DuplexStream,
    val: &Value,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let Ok(line) = serde_json::to_string(val) else {
        return false;
    };
    write_line_cancelable(stream, &line, shutdown_rx).await
}

async fn drain_buffered_stdin(
    stdin_lines: &mut tokio::io::Lines<BufReader<DuplexStream>>,
    observations: &Mutex<Vec<RecordedSpawnObservation>>,
    spawn_index: usize,
) {
    // Best-effort bounded drain so a `session/cancel` written immediately before `stdin.shutdown()`
    // and `teardown()` is always recorded in observations.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(5), stdin_lines.next_line()).await {
            Ok(Ok(Some(line))) => {
                let trimmed = line.trim();
                if let Ok(msg) = serde_json::from_str::<Value>(trimmed) {
                    record_client_msg(observations, spawn_index, msg);
                }
            }
            _ => break,
        }
    }
}

struct ReplaySpawnDriver {
    spawn_index: usize,
    plan: RecordedSpawn,
    exit_after_plan: bool,
    exit_code: i32,
    stdin_server: DuplexStream,
    stdout_server: DuplexStream,
    stderr_server: DuplexStream,
    observations: Arc<Mutex<Vec<RecordedSpawnObservation>>>,
    cancel_ready: Option<Arc<Notify>>,
    shutdown_rx: watch::Receiver<bool>,
    exit_tx: watch::Sender<Option<AcpExitStatus>>,
}

async fn drive_replay_spawn(driver: ReplaySpawnDriver) {
    let ReplaySpawnDriver {
        spawn_index,
        plan,
        exit_after_plan,
        exit_code,
        stdin_server,
        mut stdout_server,
        mut stderr_server,
        observations,
        cancel_ready,
        mut shutdown_rx,
        exit_tx,
    } = driver;
    let mut stdin_lines = BufReader::new(stdin_server).lines();
    let mut cursor = 0usize;
    let mut final_exit_code = exit_code;

    'outer: loop {
        let next_line = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                break 'outer;
            }
            res = stdin_lines.next_line() => match res {
                Ok(Some(line)) => line,
                Ok(None) | Err(_) => break 'outer,
            }
        };

        let trimmed = next_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let is_cancel = record_client_msg(&observations, spawn_index, msg.clone());
        if is_cancel {
            final_exit_code = 0;
            break 'outer;
        }

        let Some(method) = msg.get("method").and_then(Value::as_str) else {
            // Unexpected stray client response outside an AgentRequest wait; ignore.
            continue;
        };
        let Some(incoming_id) = msg.get("id").cloned() else {
            // Notification other than `session/cancel`.
            continue;
        };

        // Allow flexible model/option configuration calls even when replaying a fixture under a
        // different `RunSpec.model`:
        // - If `AcpRunner` sends `session/set_config_option` / `session/set_model` and the
        //   recorded transcript did not include one at this point, acknowledge `{}`.
        // - If `AcpRunner` sends `session/prompt` and the recorded transcript had optional
        //   `session/set_config_option` / `session/set_model` exchanges ahead of it, skip them.
        let is_config_method = matches!(method, "session/set_config_option" | "session/set_model");
        if method == "session/prompt" {
            while let Some(ex) = plan.exchanges.get(cursor) {
                if matches!(
                    ex.method.as_str(),
                    "session/set_config_option" | "session/set_model"
                ) {
                    cursor += 1;
                } else {
                    break;
                }
            }
        }

        let matched_exchange = match plan.exchanges.get(cursor) {
            Some(ex) if ex.method == method => {
                cursor += 1;
                Some(ex.clone())
            }
            _ if is_config_method => {
                let ack = json!({
                    "jsonrpc": "2.0",
                    "id": incoming_id,
                    "result": {},
                });
                if !write_json_cancelable(&mut stdout_server, &ack, &mut shutdown_rx).await {
                    drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                    break 'outer;
                }
                continue;
            }
            other => {
                let expected = other.map_or("<end of recorded exchanges>", |e| e.method.as_str());
                let err_resp = json!({
                    "jsonrpc": "2.0",
                    "id": incoming_id,
                    "error": {
                        "code": -32601,
                        "message": format!(
                            "replay transcript expected `{expected}` at exchange #{cursor}, got `{method}`"
                        ),
                    }
                });
                let _ =
                    write_json_cancelable(&mut stdout_server, &err_resp, &mut shutdown_rx).await;
                final_exit_code = 1;
                break 'outer;
            }
        };

        let Some(exchange) = matched_exchange else {
            continue;
        };

        for step in &exchange.steps {
            match step {
                ReplayStep::AgentNotification(val) => {
                    if !write_json_cancelable(&mut stdout_server, val, &mut shutdown_rx).await {
                        drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                        break 'outer;
                    }
                }
                ReplayStep::StdoutRawLine(line) => {
                    if !write_line_cancelable(&mut stdout_server, line, &mut shutdown_rx).await {
                        drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                        break 'outer;
                    }
                }
                ReplayStep::StderrLine(line) => {
                    if !write_line_cancelable(&mut stderr_server, line, &mut shutdown_rx).await {
                        drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                        break 'outer;
                    }
                }
                ReplayStep::AgentRequest(req_val) => {
                    let expected_req_id = req_val.get("id").cloned();
                    if !write_json_cancelable(&mut stdout_server, req_val, &mut shutdown_rx).await {
                        drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                        break 'outer;
                    }
                    // Wait for live `AcpRunner` to answer the agent-to-client request.
                    loop {
                        let resp_line = tokio::select! {
                            biased;
                            () = wait_for_shutdown(&mut shutdown_rx) => {
                                drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                                break 'outer;
                            }
                            res = stdin_lines.next_line() => match res {
                                Ok(Some(line)) => line,
                                Ok(None) | Err(_) => break 'outer,
                            }
                        };
                        let trimmed = resp_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(client_msg) = serde_json::from_str::<Value>(trimmed) else {
                            continue;
                        };
                        if record_client_msg(&observations, spawn_index, client_msg.clone()) {
                            final_exit_code = 0;
                            break 'outer;
                        }
                        if client_msg.get("method").is_none()
                            && client_msg.get("id") == expected_req_id.as_ref()
                        {
                            break;
                        }
                    }
                }
                ReplayStep::WaitForCancel => {
                    if let Some(notify) = &cancel_ready {
                        notify.notify_one();
                    }
                    loop {
                        let cancel_line = tokio::select! {
                            biased;
                            () = wait_for_shutdown(&mut shutdown_rx) => {
                                drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                                break 'outer;
                            }
                            res = stdin_lines.next_line() => match res {
                                Ok(Some(line)) => line,
                                Ok(None) | Err(_) => break 'outer,
                            }
                        };
                        let trimmed = cancel_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(client_msg) = serde_json::from_str::<Value>(trimmed) else {
                            continue;
                        };
                        if record_client_msg(&observations, spawn_index, client_msg) {
                            break;
                        }
                    }
                }
            }
        }

        if let Some(mut resp) = exchange.response {
            if let Some(obj) = resp.as_object_mut() {
                obj.insert("id".to_owned(), incoming_id);
            }
            if !write_json_cancelable(&mut stdout_server, &resp, &mut shutdown_rx).await {
                drain_buffered_stdin(&mut stdin_lines, &observations, spawn_index).await;
                break 'outer;
            }
        } else {
            // Recorded turn ended without a final response (mid-turn crash or live cancel).
            if exchange.waits_for_cancel {
                final_exit_code = 0;
            }
            break 'outer;
        }

        if cursor >= plan.exchanges.len() && exit_after_plan {
            break 'outer;
        }
    }

    let _ = stdout_server.flush().await;
    let _ = stderr_server.flush().await;
    drop(stdout_server);
    drop(stderr_server);
    let _ = exit_tx.send(Some(AcpExitStatus::from_code(final_exit_code)));
}

/// Options controlling [`sanitize_transcript_jsonl`].
#[derive(Debug, Clone)]
pub struct SanitizeOptions {
    /// Deterministic replacement `run_id` written on every JSONL record.
    pub run_id: String,
    /// Prefix for deterministic replacement `session_id` values (`<prefix>-1`, `<prefix>-2`, ...).
    pub session_id_prefix: String,
    /// Placeholder replacing `/Users/<name>` or `/home/<name>` paths.
    pub home_placeholder: String,
    /// Placeholder replacing agent-board worktree paths (`.../.local/share/agent-board/worktrees/<repo>/<run>`).
    pub worktree_placeholder: String,
    /// Additional literal `(needle, replacement)` pairs scrubbed from every string value.
    pub extra_redactions: Vec<(String, String)>,
}

impl Default for SanitizeOptions {
    fn default() -> Self {
        Self {
            run_id: "run-sanitized-1".to_owned(),
            session_id_prefix: "sess-sanitized".to_owned(),
            home_placeholder: "/workspace/home".to_owned(),
            worktree_placeholder: "/workspace/repo".to_owned(),
            extra_redactions: Vec::new(),
        }
    }
}

/// JSON keys containing `"token"` that represent ACP usage telemetry counts (never secrets).
fn is_safe_telemetry_key(lower_key: &str) -> bool {
    matches!(
        lower_key,
        "inputtokens"
            | "input_tokens"
            | "outputtokens"
            | "output_tokens"
            | "cachedreadtokens"
            | "cached_read_tokens"
            | "cachedwritetokens"
            | "cached_write_tokens"
            | "cachedinputtokens"
            | "cached_input_tokens"
            | "cachereadinputtokens"
            | "cache_read_input_tokens"
            | "cachecreationtokens"
            | "cache_creation_tokens"
            | "cachecreationinputtokens"
            | "cache_creation_input_tokens"
            | "thoughttokens"
            | "thought_tokens"
            | "reasoningtokens"
            | "reasoning_tokens"
            | "reasoningoutputtokens"
            | "reasoning_output_tokens"
            | "prompttokens"
            | "prompt_tokens"
            | "completiontokens"
            | "completion_tokens"
            | "totaltokens"
            | "total_tokens"
            | "maxtokens"
            | "max_tokens"
            | "tokencount"
            | "token_count"
    )
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    if is_safe_telemetry_key(&lower) {
        return false;
    }
    [
        "authorization",
        "api_key",
        "apikey",
        "secret",
        "password",
        "passwd",
        "cookie",
        "credential",
        "private_key",
        "access_token",
        "refresh_token",
        "bearer",
        "token",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'+' | b'/' | b'=')
}

fn redact_prefixed_tokens(input: &str) -> String {
    const PREFIXES: &[&str] = &[
        "github_pat_",
        "board_tok_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghr_",
        "xoxb-",
        "xoxp-",
        "AIza",
        "ya29.",
        "sk-",
    ];

    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        // Case-insensitive "Bearer <token>".
        if bytes[i..].len() >= 7 && bytes[i..i + 7].eq_ignore_ascii_case(b"bearer ") {
            let mut j = i + 7;
            while j < bytes.len() && bytes[j] == b' ' {
                j += 1;
            }
            let start_tok = j;
            while j < bytes.len() && is_token_char(bytes[j]) {
                j += 1;
            }
            if j > start_tok {
                out.push_str("Bearer [REDACTED]");
                i = j;
                continue;
            }
        }

        // Known token prefixes (must start at a non-alphanumeric boundary).
        let boundary_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if boundary_ok && let Some(prefix) = PREFIXES.iter().find(|p| input[i..].starts_with(**p)) {
            let mut j = i + prefix.len();
            while j < bytes.len() && is_token_char(bytes[j]) {
                j += 1;
            }
            if j - (i + prefix.len()) >= 8 {
                out.push_str("[REDACTED_TOKEN]");
                i = j;
                continue;
            }
        }

        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn redact_paths_and_emails(input: &str, opts: &SanitizeOptions) -> String {
    let mut text = input.to_owned();

    // Single left-to-right pass replacing absolute `/Users/<user>` and `/home/<user>` paths
    // (promoting `.../.local/share/agent-board/worktrees/<repo>/<run>` to `worktree_placeholder`).
    // Advancing `search_from` past each replacement prevents re-matching placeholders such as
    // `/workspace/home` or `/home/sandbox`.
    let mut search_from = 0usize;
    while search_from < text.len() {
        let next_match = ["/Users/", "/home/"]
            .into_iter()
            .filter_map(|root| {
                text[search_from..]
                    .find(root)
                    .map(|off| (search_from + off, root))
            })
            .min_by_key(|(pos, _)| *pos);
        let Some((pos, root)) = next_match else {
            break;
        };
        let prev_ok = pos == 0
            || matches!(
                text.as_bytes()[pos - 1],
                b' ' | b'\t'
                    | b'\n'
                    | b'\r'
                    | b'"'
                    | b'\''
                    | b'('
                    | b'['
                    | b'{'
                    | b'='
                    | b':'
                    | b','
            );
        let after_root = pos + root.len();
        if !prev_ok {
            search_from = after_root;
            continue;
        }
        let user_end = text[after_root..]
            .find(|c: char| c == '/' || c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ','))
            .map_or(text.len(), |off| after_root + off);
        if user_end == after_root {
            search_from = after_root;
            continue;
        }
        let rest = &text[user_end..];
        let wt_marker = "/.local/share/agent-board/worktrees/";
        let (replace_end, replacement) = if let Some(after_wt) = rest.strip_prefix(wt_marker) {
            // Consume `<repo>/<run>` (2 path segments).
            let mut segs = 0usize;
            let mut rel_end = 0usize;
            for (off, ch) in after_wt.char_indices() {
                if ch == '/' {
                    segs += 1;
                    if segs == 2 {
                        rel_end = off;
                        break;
                    }
                } else if ch.is_whitespace() || matches!(ch, '"' | '\'' | ')' | ',') {
                    rel_end = off;
                    break;
                }
                rel_end = off + ch.len_utf8();
            }
            (
                user_end + wt_marker.len() + rel_end,
                opts.worktree_placeholder.as_str(),
            )
        } else {
            (user_end, opts.home_placeholder.as_str())
        };
        text.replace_range(pos..replace_end, replacement);
        search_from = pos + replacement.len();
    }

    // Replace email addresses with `user@example.com`.
    let mut out = String::with_capacity(text.len());
    let mut pos = 0usize;
    while pos < text.len() {
        let Some(at_rel) = text[pos..].find('@') else {
            out.push_str(&text[pos..]);
            break;
        };
        let at_idx = pos + at_rel;
        // Scan backward for local-part.
        let mut local_start = at_idx;
        for (idx, ch) in text[pos..at_idx].char_indices().rev() {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '%' | '+' | '-') {
                local_start = pos + idx;
            } else {
                break;
            }
        }
        // Scan forward for domain.
        let mut dom_end = at_idx + 1;
        for (idx, ch) in text[at_idx + 1..].char_indices() {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-') {
                dom_end = at_idx + 1 + idx + ch.len_utf8();
            } else {
                break;
            }
        }
        let local = &text[local_start..at_idx];
        let domain = &text[at_idx + 1..dom_end];
        let looks_like_email = !local.is_empty()
            && domain.contains('.')
            && !domain.starts_with('.')
            && !domain.ends_with('.');
        if looks_like_email {
            out.push_str(&text[pos..local_start]);
            out.push_str("user@example.com");
            pos = dom_end;
        } else {
            out.push_str(&text[pos..=at_idx]);
            pos = at_idx + 1;
        }
    }

    for (needle, replacement) in &opts.extra_redactions {
        if !needle.is_empty() {
            out = out.replace(needle, replacement);
        }
    }
    out
}

fn sanitize_string(
    raw: &str,
    opts: &SanitizeOptions,
    session_map: &HashMap<String, String>,
) -> String {
    let mut s = redact_prefixed_tokens(raw);
    s = redact_paths_and_emails(&s, opts);
    for (orig, mapped) in session_map {
        if !orig.is_empty() {
            s = s.replace(orig, mapped);
        }
    }
    s
}

fn map_session_id(
    orig: &str,
    opts: &SanitizeOptions,
    session_map: &mut HashMap<String, String>,
) -> String {
    if let Some(existing) = session_map.get(orig) {
        return existing.clone();
    }
    let next = format!("{}-{}", opts.session_id_prefix, session_map.len() + 1);
    session_map.insert(orig.to_owned(), next.clone());
    next
}

fn sanitize_value(
    val: &mut Value,
    opts: &SanitizeOptions,
    session_map: &mut HashMap<String, String>,
) {
    match val {
        Value::String(s) => {
            *s = sanitize_string(s, opts, session_map);
        }
        Value::Array(arr) => {
            for item in arr {
                sanitize_value(item, opts, session_map);
            }
        }
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if matches!(k.as_str(), "sessionId" | "session_id")
                    && let Some(orig) = v.as_str().filter(|s| !s.trim().is_empty())
                {
                    let mapped = map_session_id(orig, opts, session_map);
                    *v = Value::String(mapped);
                    continue;
                }
                if is_sensitive_key(k) && v.is_string() {
                    *v = Value::String("[REDACTED]".to_owned());
                    continue;
                }
                sanitize_value(v, opts, session_map);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// Deterministically sanitizes a raw production ACP JSONL transcript so it can be safely
/// committed as a replay fixture without leaking secrets, tokens, emails, or local paths.
pub fn sanitize_transcript_jsonl(raw: &str, opts: &SanitizeOptions) -> Result<String> {
    let mut records: Vec<Value> = Vec::new();
    let mut session_map: HashMap<String, String> = HashMap::new();

    // Pass 1: parse all lines and register every session_id in encounter order so even
    // strings mentioning a session ID earlier or later map consistently.
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: Value = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid JSON on line {} while sanitizing", idx + 1))?;
        if let Some(sid) = rec
            .get("session_id")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            map_session_id(sid, opts, &mut session_map);
        }
        if let Some(sid) = rec
            .pointer("/payload/result/sessionId")
            .or_else(|| rec.pointer("/payload/result/session_id"))
            .or_else(|| rec.pointer("/payload/params/sessionId"))
            .or_else(|| rec.pointer("/payload/params/session_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            map_session_id(sid, opts, &mut session_map);
        }
        records.push(rec);
    }

    // Pass 2: sanitize every record deterministically.
    let mut out = String::new();
    for mut rec in records {
        if let Some(obj) = rec.as_object_mut() {
            if obj.contains_key("run_id") {
                obj.insert("run_id".to_owned(), Value::String(opts.run_id.clone()));
            }
            if let Some(sid) = obj
                .get("session_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
            {
                let mapped = map_session_id(&sid, opts, &mut session_map);
                obj.insert("session_id".to_owned(), Value::String(mapped));
            }
            if let Some(payload) = obj.get_mut("payload") {
                sanitize_value(payload, opts, &mut session_map);
            }
        }
        out.push_str(&serde_json::to_string(&rec)?);
        out.push('\n');
    }
    Ok(out)
}
