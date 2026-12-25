//! Runtime-agnostic execution boundary for `board watch` (`docs/SCHEDULER_DESIGN.md`,
//! Section 4.3).
//!
//! Replaces direct coupling to T3-specific CLI types in the daemon's dispatch, wake, and
//! cancellation paths with a 6-method [`Runner`] trait (`kind` plus 5 async lifecycle
//! methods: `spawn`, `send`, `status`, `cancel`, `poll_events`).
//!
//! Concrete implementations in this module:
//! - [`T3Runner`]: wraps any [`crate::t3::T3`] (including the official unmodified `t3` CLI
//!   via [`crate::t3::T3Cli`]) behind [`Runner`].
//! - [`FakeRunner`]: in-memory runner with injectable clock and Trail Rule cancel recording,
//!   for daemon and scheduler tests across Slices 2 and 3.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{AgentId, AgentSource, Runtime, Timestamp};
use chrono::Utc;
use futures_util::future::BoxFuture;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::config::{Home, ThreadModel};
use crate::state;
use crate::t3::{NewWorktree, SendMode, T3, TimedOut};

pub use crate::acp_runner::AcpRunner;

/// Injectable clock for timestamping runner events and Trail Rule records.
pub type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// Default wall-clock implementation (`Utc::now`).
#[allow(clippy::disallowed_methods)] // default wall-clock implementation for Runner
pub fn system_clock() -> Clock {
    Arc::new(Utc::now)
}

/// Maximum summary length in characters for a [`RunEvent`] (`docs/SCHEDULER_DESIGN.md`,
/// Section 5.2).
pub const RUN_EVENT_SUMMARY_MAX: usize = 300;

/// Everything a [`Runner`] needs to start one execution attempt in `workdir`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    /// Stable identifier for this run attempt (used for worktree paths, logs, and Trail Rule
    /// records).
    pub run_id: String,
    /// Human-readable title (for example `<task-id> <title>` or a judge's title).
    pub title: String,
    /// Initial prompt / brief delivered to the agent on start.
    pub prompt: String,
    /// Optional provider/model selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ThreadModel>,
    /// Optional git worktree specification for runners that create their own worktree inside
    /// a registered project (specifically [`T3Runner`], because `t3 thread start` requires a
    /// path inside a registered T3 project and exposes only `--worktree <base> --branch <branch>`).
    /// Non-T3 runners receive a daemon-owned worktree path directly as `workdir` and leave
    /// this `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<NewWorktree>,
    /// Optional structured metadata (board, task ids, run kind, etc.) for telemetry and Trail
    /// Rule records.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// Handle identifying one runner-managed execution attempt across `send`, `status`,
/// `cancel`, and `poll_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHandle {
    /// Runner kind that owns this handle (`"t3"`, `"acp"`, `"deterministic"`, `"fake"`, ...).
    pub runner: String,
    /// Runner-native session or thread identifier (for T3, the thread id).
    pub native_id: String,
    /// Working directory associated with the run, when known (worktree or project folder).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<PathBuf>,
    /// Optional human-facing URL (for example a T3 thread `https://` link).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    /// Explicit board [`AgentId`] when it cannot be derived directly from `runner` and
    /// `native_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
}

/// Maps a [`Runner::kind`] identifier to the board [`AgentSource`] prefix used for its
/// handles (`"t3"` -> `T3`, `"acp"` / `"antigravity"` -> `Antigravity`, etc.).
pub fn runner_agent_source(runner_kind: &str) -> AgentSource {
    match runner_kind {
        "t3" => AgentSource::T3,
        "claude" => AgentSource::Claude,
        "codex" => AgentSource::Codex,
        "opencode" => AgentSource::Opencode,
        "antigravity" | "acp" => AgentSource::Antigravity,
        _ => AgentSource::T3,
    }
}

fn runner_source_prefix(runner_kind: &str) -> &'static str {
    match runner_agent_source(runner_kind) {
        AgentSource::T3 => "t3",
        AgentSource::Claude => "claude",
        AgentSource::Codex => "codex",
        AgentSource::Opencode => "opencode",
        AgentSource::Antigravity => "antigravity",
        AgentSource::Dispatch => "dispatch",
        AgentSource::Script => "script",
    }
}

impl RunHandle {
    /// Constructs a handle for `runner` and `native_id`.
    pub fn new(runner: impl Into<String>, native_id: impl Into<String>) -> Self {
        Self {
            runner: runner.into(),
            native_id: native_id.into(),
            workdir: None,
            link: None,
            agent_id: None,
        }
    }

    /// Constructs a handle for a T3 thread id.
    pub fn t3(thread_id: impl Into<String>) -> Self {
        Self::new("t3", thread_id)
    }

    /// Attaches a working directory to the handle.
    #[must_use]
    pub fn with_workdir(mut self, workdir: impl Into<PathBuf>) -> Self {
        self.workdir = Some(workdir.into());
        self
    }

    /// Attaches an explicit board [`AgentId`].
    #[must_use]
    pub fn with_agent_id(mut self, agent_id: AgentId) -> Self {
        self.agent_id = Some(agent_id);
        self
    }

    /// Resolves the board [`AgentId`] corresponding to this handle.
    ///
    /// Uses [`Self::agent_id`] when explicitly set, else ALWAYS qualifies `native_id` with
    /// the source prefix for `runner` (`t3` -> `t3:`, `acp` -> `antigravity:`, etc.) so a
    /// colon-containing `native_id` (such as `dispatch:...` or `claude:...`) can never spoof
    /// another [`AgentSource`].
    pub fn resolve_agent_id(&self) -> Result<AgentId> {
        if let Some(agent_id) = &self.agent_id {
            return Ok(agent_id.clone());
        }
        let source = runner_source_prefix(&self.runner);
        format!("{source}:{}", self.native_id)
            .parse::<AgentId>()
            .with_context(|| {
                format!(
                    "runner {:?} handle {:?} makes no valid agent id",
                    self.runner, self.native_id
                )
            })
    }
}

/// A follow-up message (wake-up, re-brief, or human steer) sent to a running or resumable
/// execution via [`Runner::send`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SteerMessage {
    pub text: String,
    /// Optional caller-assigned digest or correlation identifier (for example a wake-up
    /// digest).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// Delivery mode for runners that distinguish queueing from mid-turn steering
    /// (`t3 thread send --mode <queue|auto|steer|restart>`). Defaults to [`SendMode::Queue`].
    #[serde(default)]
    pub mode: SendMode,
}

impl SteerMessage {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            digest: None,
            mode: SendMode::Queue,
        }
    }

    #[must_use]
    pub fn with_digest(mut self, digest: impl Into<String>) -> Self {
        self.digest = Some(digest.into());
        self
    }

    #[must_use]
    pub fn with_mode(mut self, mode: SendMode) -> Self {
        self.mode = mode;
        self
    }
}

impl From<String> for SteerMessage {
    fn from(text: String) -> Self {
        Self::new(text)
    }
}

impl From<&str> for SteerMessage {
    fn from(text: &str) -> Self {
        Self::new(text)
    }
}

/// High-level lifecycle state reported by [`Runner::status`]. Declared as an open enum
/// (`#[serde(other)] Unknown`) for forward compatibility (`docs/SCHEDULER_DESIGN.md`,
/// Section 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerState {
    Starting,
    Running,
    Idle,
    WaitingExternal,
    Succeeded,
    Failed,
    Cancelled,
    Gone,
    #[serde(other)]
    Unknown,
}

/// Point-in-time status of a run reported by [`Runner::status`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerStatus {
    pub state: RunnerState,
    /// Whether the runner can still accept a [`Runner::send`] turn (not archived, cancelled,
    /// gone, or missing its working directory).
    pub runnable: bool,
    /// Whether a turn is currently active or queued.
    pub busy: bool,
    /// Agent runtime reported by the runner, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<Runtime>,
    /// Working directory reported by the runner, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workdir: Option<PathBuf>,
    /// Total turns/runs executed so far, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs: Option<u64>,
}

/// Cumulative token usage collected for a single runner-managed execution attempt.
///
/// `tokens_in` is total input tokens including cached tokens (matching T3's
/// `turnTokenUsage.inputTokens`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTokenUsage {
    pub tokens_in: u64,
    pub cached_tokens: u64,
    pub tokens_out: u64,
    pub reasoning_tokens: u64,
}

impl RunTokenUsage {
    /// True when at least one input or output token was recorded.
    pub fn is_non_zero(&self) -> bool {
        self.tokens_in > 0 || self.tokens_out > 0
    }

    /// True when at least half of all input tokens were served from cache.
    pub fn warm_cache_hit(&self) -> bool {
        self.tokens_in > 0 && self.cached_tokens.saturating_mul(2) >= self.tokens_in
    }

    /// Saturating accumulation of another turn's usage into this total.
    pub fn add(&mut self, other: Self) {
        self.tokens_in = self.tokens_in.saturating_add(other.tokens_in);
        self.cached_tokens = self.cached_tokens.saturating_add(other.cached_tokens);
        self.tokens_out = self.tokens_out.saturating_add(other.tokens_out);
        self.reasoning_tokens = self.reasoning_tokens.saturating_add(other.reasoning_tokens);
    }

    /// Formats the telemetry payload attached to `UpdateRun.outcome` on run completion.
    pub fn to_outcome_json(&self) -> serde_json::Value {
        board_proto::TokenUsage::from(*self).to_outcome_json()
    }

    /// Merges this token usage into an optional existing `outcome` JSON object, preserving
    /// non-token keys and taking the maximum of each token counter so existing values never
    /// regress.
    pub fn merge_into_outcome_json(
        &self,
        existing: Option<&serde_json::Value>,
    ) -> serde_json::Value {
        board_proto::TokenUsage::from(*self).merge_into_outcome_json(existing)
    }
}

impl From<RunTokenUsage> for board_proto::TokenUsage {
    fn from(u: RunTokenUsage) -> Self {
        Self {
            tokens_in: u.tokens_in,
            cached_tokens: u.cached_tokens,
            tokens_out: u.tokens_out,
            reasoning_tokens: u.reasoning_tokens,
        }
    }
}

impl From<board_proto::TokenUsage> for RunTokenUsage {
    fn from(u: board_proto::TokenUsage) -> Self {
        Self {
            tokens_in: u.tokens_in,
            cached_tokens: u.cached_tokens,
            tokens_out: u.tokens_out,
            reasoning_tokens: u.reasoning_tokens,
        }
    }
}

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
            // Interval overlap: include turns that started before the run ended and
            // completed after the run started (even if a turn finished after orphaning).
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

/// Returns `true` when `conv_id` is a safe single path component (no slashes, `..`, or NUL).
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

/// Default local directories where Antigravity persists per-conversation SQLite databases
/// (`<conv_id>.db`) for standalone CLI/IDE sessions and T3 Code Antigravity profiles.
pub fn default_antigravity_conversation_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = dirs::home_dir() {
        for rel in [
            [".gemini", "antigravity-cli", "conversations"],
            [".gemini", "antigravity", "conversations"],
        ] {
            let candidate = home.join(rel[0]).join(rel[1]).join(rel[2]);
            if candidate.is_dir() {
                dirs.push(candidate);
            }
        }
    }
    if let Some(t3_db) = default_t3_state_db_path() {
        dirs.extend(t3_antigravity_conversation_dirs(&t3_db));
    }
    dirs
}

/// Locates `<conv_id>.db` in `search_dirs` after validating that `conv_id` is a safe filename stem.
pub fn find_antigravity_conversation_db(search_dirs: &[PathBuf], conv_id: &str) -> Option<PathBuf> {
    if !is_safe_conversation_id(conv_id) {
        return None;
    }
    let filename = format!("{conv_id}.db");
    search_dirs
        .iter()
        .map(|dir| dir.join(&filename))
        .find(|p| p.is_file())
}

enum ProtoVal<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

fn read_proto_varint(bytes: &[u8], offset: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..70u32).step_by(7) {
        let byte = *bytes.get(*offset)?;
        *offset += 1;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

fn parse_proto_fields<'a>(bytes: &'a [u8], wanted: &[u32]) -> Option<Vec<(u32, ProtoVal<'a>)>> {
    let mut offset = 0usize;
    let mut out = Vec::new();
    while offset < bytes.len() {
        let tag = read_proto_varint(bytes, &mut offset)?;
        let field_num = u32::try_from(tag >> 3).ok()?;
        let wire = tag & 0x07;
        if field_num == 0 {
            return None;
        }
        match wire {
            0 => {
                let v = read_proto_varint(bytes, &mut offset)?;
                if wanted.contains(&field_num) {
                    out.push((field_num, ProtoVal::Varint(v)));
                }
            }
            1 => {
                offset = offset.checked_add(8)?;
                if offset > bytes.len() {
                    return None;
                }
            }
            5 => {
                offset = offset.checked_add(4)?;
                if offset > bytes.len() {
                    return None;
                }
            }
            2 => {
                let len = usize::try_from(read_proto_varint(bytes, &mut offset)?).ok()?;
                let end = offset.checked_add(len)?;
                if end > bytes.len() {
                    return None;
                }
                if wanted.contains(&field_num) {
                    out.push((field_num, ProtoVal::Bytes(&bytes[offset..end])));
                }
                offset = end;
            }
            _ => return None,
        }
    }
    Some(out)
}

fn proto_u64(fields: &[(u32, ProtoVal<'_>)], num: u32) -> u64 {
    fields
        .iter()
        .find_map(|(k, v)| match (*k == num, v) {
            (true, ProtoVal::Varint(n)) => Some(*n),
            _ => None,
        })
        .unwrap_or(0)
}

fn proto_bytes<'a>(fields: &[(u32, ProtoVal<'a>)], num: u32) -> Option<&'a [u8]> {
    fields.iter().find_map(|(k, v)| match (*k == num, v) {
        (true, ProtoVal::Bytes(b)) => Some(*b),
        _ => None,
    })
}

fn proto_str(fields: &[(u32, ProtoVal<'_>)], num: u32) -> Option<String> {
    let raw = proto_bytes(fields, num)?;
    let trimmed = std::str::from_utf8(raw).ok()?.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn proto_timestamp_ms(bytes: &[u8]) -> Option<i64> {
    let fields = parse_proto_fields(bytes, &[1, 2])?;
    let secs = proto_u64(&fields, 1);
    if secs == 0 {
        return None;
    }
    let nanos = proto_u64(&fields, 2);
    i64::try_from(secs)
        .ok()?
        .checked_mul(1_000)?
        .checked_add(i64::try_from(nanos / 1_000_000).ok()?)
}

struct AntigravityUsageGroup {
    parent: usize,
    usage: RunTokenUsage,
    timestamp_ms: Option<i64>,
    timestamp_quality: u8,
}

fn extract_antigravity_usage_entry(
    usage_bytes: &[u8],
    timestamp_ms: Option<i64>,
    timestamp_quality: u8,
    groups: &mut Vec<AntigravityUsageGroup>,
    key_index: &mut BTreeMap<String, usize>,
) {
    let Some(fields) = parse_proto_fields(usage_bytes, &[2, 3, 4, 5, 7, 9, 10, 11, 12]) else {
        return;
    };
    let uncached = proto_u64(&fields, 2);
    let cache_write = proto_u64(&fields, 4);
    let cached_read = proto_u64(&fields, 5);
    let out_raw = proto_u64(&fields, 3);
    let reasoning_raw = proto_u64(&fields, 9);
    let non_reasoning_out = proto_u64(&fields, 10);
    let tokens_out = out_raw.max(reasoning_raw.saturating_add(non_reasoning_out));
    let reasoning_tokens = reasoning_raw.min(tokens_out);
    let tokens_in = uncached
        .saturating_add(cached_read)
        .saturating_add(cache_write);
    let usage = RunTokenUsage {
        tokens_in,
        cached_tokens: cached_read,
        tokens_out,
        reasoning_tokens,
    };
    if !usage.is_non_zero() {
        return;
    }
    let mut keys = Vec::new();
    for tag in [11u32, 12, 7] {
        if let Some(id) = proto_str(&fields, tag) {
            keys.push(format!("{tag}:{id}"));
        }
    }

    let find_root = |groups: &mut [AntigravityUsageGroup], mut idx: usize| -> usize {
        let mut root = idx;
        while groups[root].parent != root {
            root = groups[root].parent;
        }
        while idx != root {
            let next = groups[idx].parent;
            groups[idx].parent = root;
            idx = next;
        }
        root
    };

    let idx = groups.len();
    groups.push(AntigravityUsageGroup {
        parent: idx,
        usage,
        timestamp_ms,
        timestamp_quality,
    });

    let mut root = idx;
    for key in keys {
        if let Some(&existing) = key_index.get(&key) {
            let a = find_root(groups, root);
            let b = find_root(groups, existing);
            if a != b {
                let (keep, drop) = if a < b { (a, b) } else { (b, a) };
                let drop_ts = groups[drop].timestamp_ms;
                let drop_q = groups[drop].timestamp_quality;
                let keep_ts = groups[keep].timestamp_ms;
                let keep_q = groups[keep].timestamp_quality;
                if drop_q > keep_q
                    || (drop_q == keep_q
                        && matches!((drop_ts, keep_ts), (Some(dt), Some(kt)) if dt < kt))
                {
                    groups[keep].timestamp_ms = drop_ts;
                    groups[keep].timestamp_quality = drop_q;
                }
                groups[drop].parent = keep;
                root = keep;
            }
        } else {
            key_index.insert(key, root);
        }
    }
}

/// Strictly read-only reader summing deduplicated per-step and per-generation protobuf token
/// usage from an Antigravity conversation SQLite database (`<conv_id>.db`).
///
/// When `since` or `until` is given, usage entries carrying a timestamp are filtered to
/// `[since - 60s, until + 60s]` so sequential runs sharing a conversation are not
/// double-counted. Fails closed (`None`) on missing, locked, or malformed databases.
pub fn read_antigravity_conversation_token_usage(
    db_path: &Path,
    since: Option<Timestamp>,
    until: Option<Timestamp>,
) -> Option<RunTokenUsage> {
    if !db_path.is_file() {
        return None;
    }
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(250));
    let _ = conn.execute_batch("PRAGMA query_only = ON;");

    let mut tables = std::collections::HashSet::new();
    if let Ok(mut stmt) = conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        && let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0))
    {
        for name in rows.flatten() {
            tables.insert(name);
        }
    }
    if !tables.contains("steps") && !tables.contains("gen_metadata") {
        return None;
    }

    let mut trajectory_ts_ms: Option<i64> = None;
    if tables.contains("trajectory_metadata_blob")
        && let Ok(mut stmt) = conn.prepare("SELECT data FROM trajectory_metadata_blob")
        && let Ok(rows) = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))
    {
        for blob in rows.flatten() {
            if let Some(root) = parse_proto_fields(&blob, &[2])
                && let Some(ts_bytes) = proto_bytes(&root, 2)
                && let Some(ts) = proto_timestamp_ms(ts_bytes)
            {
                trajectory_ts_ms = Some(ts);
                break;
            }
        }
    }

    let mut groups = Vec::new();
    let mut key_index = BTreeMap::new();

    if tables.contains("steps")
        && let Ok(mut stmt) =
            conn.prepare("SELECT metadata FROM steps WHERE metadata IS NOT NULL ORDER BY idx ASC")
        && let Ok(mut rows) = stmt.query([])
    {
        while let Ok(Some(row)) = rows.next() {
            let Ok(blob) = row.get::<_, Vec<u8>>(0) else {
                continue;
            };
            let Some(data) = parse_proto_fields(&blob, &[1, 8, 9, 28]) else {
                continue;
            };
            let own_ts = proto_bytes(&data, 8)
                .and_then(proto_timestamp_ms)
                .or_else(|| proto_bytes(&data, 1).and_then(proto_timestamp_ms));
            let (ts_ms, ts_q) = match own_ts {
                Some(ts) => (Some(ts), 2u8),
                None => (trajectory_ts_ms, u8::from(trajectory_ts_ms.is_some())),
            };
            if let Some(primary) = proto_bytes(&data, 9) {
                extract_antigravity_usage_entry(primary, ts_ms, ts_q, &mut groups, &mut key_index);
            }
            for (field_num, val) in &data {
                if *field_num == 28
                    && let ProtoVal::Bytes(retry_bytes) = val
                    && let Some(retry_fields) = parse_proto_fields(retry_bytes, &[2])
                    && let Some(retry_usage) = proto_bytes(&retry_fields, 2)
                {
                    extract_antigravity_usage_entry(
                        retry_usage,
                        ts_ms,
                        ts_q,
                        &mut groups,
                        &mut key_index,
                    );
                }
            }
        }
    }

    if tables.contains("gen_metadata")
        && let Ok(mut stmt) =
            conn.prepare("SELECT data FROM gen_metadata WHERE data IS NOT NULL ORDER BY idx ASC")
        && let Ok(mut rows) = stmt.query([])
    {
        while let Ok(Some(row)) = rows.next() {
            let Ok(blob) = row.get::<_, Vec<u8>>(0) else {
                continue;
            };
            let Some(root) = parse_proto_fields(&blob, &[1]) else {
                continue;
            };
            let Some(gen_bytes) = proto_bytes(&root, 1) else {
                continue;
            };
            let Some(data) = parse_proto_fields(gen_bytes, &[4, 9, 17]) else {
                continue;
            };
            let own_ts = proto_bytes(&data, 9)
                .and_then(|tw| parse_proto_fields(tw, &[4]))
                .and_then(|tw_fields| proto_bytes(&tw_fields, 4).and_then(proto_timestamp_ms));
            let (ts_ms, ts_q) = match own_ts {
                Some(ts) => (Some(ts), 2u8),
                None => (trajectory_ts_ms, u8::from(trajectory_ts_ms.is_some())),
            };
            if let Some(primary) = proto_bytes(&data, 4) {
                extract_antigravity_usage_entry(primary, ts_ms, ts_q, &mut groups, &mut key_index);
            }
            for (field_num, val) in &data {
                if *field_num == 17
                    && let ProtoVal::Bytes(retry_bytes) = val
                    && let Some(retry_fields) = parse_proto_fields(retry_bytes, &[2])
                    && let Some(retry_usage) = proto_bytes(&retry_fields, 2)
                {
                    extract_antigravity_usage_entry(
                        retry_usage,
                        ts_ms,
                        ts_q,
                        &mut groups,
                        &mut key_index,
                    );
                }
            }
        }
    }

    let slack = chrono::TimeDelta::seconds(T3_TURN_WINDOW_SLACK_SECS);
    let since_ms = since.map(|s| (s - slack).timestamp_millis());
    let until_ms = until.map(|u| (u + slack).timestamp_millis());

    let mut total = RunTokenUsage::default();
    for (idx, group) in groups.iter().enumerate() {
        if group.parent != idx {
            continue;
        }
        if let Some(ts) = group.timestamp_ms
            && (since_ms.is_some_and(|s| ts < s) || until_ms.is_some_and(|u| ts > u))
        {
            continue;
        }
        total.add(group.usage);
    }
    total.is_non_zero().then_some(total)
}

/// Maximum bytes scanned from a local interactive session JSONL transcript when extracting
/// token usage inside hooks or backfill.
const MAX_SESSION_TRANSCRIPT_SCAN_BYTES: u64 = 16 * 1024 * 1024;

/// Best-effort bounded extraction of cumulative [`RunTokenUsage`] from a local interactive
/// runtime JSONL transcript (`transcript_path` from Claude Code, Codex, or Antigravity hooks).
///
/// Supports:
/// - Claude Code JSONL (`message.usage` deduplicated by `message.id` / `requestId` so
///   streaming chunks are never double-counted)
/// - Codex JSONL (`type == "event_msg"`, `payload.type == "token_count"`,
///   `payload.info.total_token_usage`)
/// - Generic / Antigravity JSONL lines carrying `turnTokenUsage`, `tokenUsage`, or `usage`.
///
/// Returns `None` on missing, unreadable, malformed, or zero-token transcripts without erroring.
pub fn read_session_transcript_token_usage(path: &Path) -> Option<RunTokenUsage> {
    use std::io::{BufRead as _, Read as _, Seek as _, SeekFrom};
    if !path.is_file() {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let skip_first_partial = len > MAX_SESSION_TRANSCRIPT_SCAN_BYTES;
    if skip_first_partial {
        file.seek(SeekFrom::Start(len - MAX_SESSION_TRANSCRIPT_SCAN_BYTES))
            .ok()?;
    }
    let mut reader = std::io::BufReader::new(file.take(MAX_SESSION_TRANSCRIPT_SCAN_BYTES));
    if skip_first_partial {
        let mut discard = String::new();
        let _ = reader.read_line(&mut discard);
    }

    let mut claude_by_msg: BTreeMap<String, RunTokenUsage> = BTreeMap::new();
    let mut codex_total = RunTokenUsage::default();
    let mut generic_total = RunTokenUsage::default();

    for (line_idx, line) in reader.lines().enumerate() {
        let Ok(line) = line else {
            break;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(rec) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };

        // 1. Claude Code JSONL: `message.usage` (deduplicate streaming chunks by message.id / requestId).
        if let Some(msg) = rec.get("message")
            && let Some(usage_obj) = msg.get("usage")
            && let Some(parsed) = crate::acp_runner::extract_acp_usage(usage_obj)
        {
            let dedup_key = msg
                .get("id")
                .and_then(serde_json::Value::as_str)
                .or_else(|| rec.get("requestId").and_then(serde_json::Value::as_str))
                .map(str::to_owned)
                .unwrap_or_else(|| format!("line:{line_idx}"));
            let entry = claude_by_msg.entry(dedup_key).or_default();
            entry.tokens_in = entry.tokens_in.max(parsed.tokens_in);
            entry.cached_tokens = entry.cached_tokens.max(parsed.cached_tokens);
            entry.tokens_out = entry.tokens_out.max(parsed.tokens_out);
            entry.reasoning_tokens = entry.reasoning_tokens.max(parsed.reasoning_tokens);
            continue;
        }

        // 2. Codex JSONL: cumulative `payload.info.total_token_usage` on `token_count` events.
        if rec.get("type").and_then(serde_json::Value::as_str) == Some("event_msg")
            && let Some(payload) = rec.get("payload")
            && payload.get("type").and_then(serde_json::Value::as_str) == Some("token_count")
            && let Some(usage_obj) = payload
                .get("info")
                .and_then(|info| info.get("total_token_usage"))
            && let Some(parsed) = crate::acp_runner::extract_acp_usage(usage_obj)
        {
            codex_total.tokens_in = codex_total.tokens_in.max(parsed.tokens_in);
            codex_total.cached_tokens = codex_total.cached_tokens.max(parsed.cached_tokens);
            codex_total.tokens_out = codex_total.tokens_out.max(parsed.tokens_out);
            codex_total.reasoning_tokens =
                codex_total.reasoning_tokens.max(parsed.reasoning_tokens);
            continue;
        }

        // 3. Generic / Antigravity JSONL records with `turnTokenUsage`, `tokenUsage`, or `usage`.
        if let Some(usage_obj) = rec
            .get("turnTokenUsage")
            .or_else(|| rec.get("tokenUsage"))
            .or_else(|| rec.get("usage"))
            && let Some(parsed) = crate::acp_runner::extract_acp_usage(usage_obj)
        {
            generic_total.add(parsed);
        }
    }

    if !claude_by_msg.is_empty() {
        let mut total = RunTokenUsage::default();
        for u in claude_by_msg.into_values() {
            total.add(u);
        }
        return total.is_non_zero().then_some(total);
    }
    if codex_total.is_non_zero() {
        return Some(codex_total);
    }
    generic_total.is_non_zero().then_some(generic_total)
}

/// Open/extensible kind for [`RunEvent`] (`docs/SCHEDULER_DESIGN.md`, Sections 5.2 & 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunEventKind {
    Phase,
    Tool,
    Note,
    Message,
    Pr,
    Error,
    Cancelled,
    Done,
    #[serde(other)]
    Unknown,
}

/// Compact structured progress event returned by [`Runner::poll_events`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunEvent {
    pub seq: u64,
    pub at: Timestamp,
    pub kind: RunEventKind,
    pub summary: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// Returned when a runner (such as [`T3Runner`], whose official `t3` CLI has no cancel or
/// interrupt subcommand) cannot forcefully terminate a live run after recording the Trail
/// Rule entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelUnsupported {
    pub runner: String,
    pub native_id: String,
    pub reason: String,
    pub trail_path: PathBuf,
}

impl fmt::Display for CancelUnsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "runner `{}` cannot cancel live run `{}` (the official CLI has no cancel/interrupt \
             subcommand; reason: {}); cancel request recorded in {}. Stop or archive the session \
             directly in the runner UI.",
            self.runner,
            self.native_id,
            self.reason,
            self.trail_path.display()
        )
    }
}

impl std::error::Error for CancelUnsupported {}

/// Runtime-agnostic 6-method execution boundary (`docs/SCHEDULER_DESIGN.md`, Section 4.3).
///
/// Uses `BoxFuture` (matching [`crate::gh::Gh`]) so heterogeneous runners can be stored
/// behind `Box<dyn Runner>` or `Arc<dyn Runner>`.
pub trait Runner: Send + Sync {
    /// Runner kind identifier (`"t3"`, `"acp"`, `"deterministic"`, `"tmux"`, `"fake"`, ...).
    fn kind(&self) -> &'static str;

    /// Starts a new run for `spec` inside `workdir` and returns its [`RunHandle`].
    fn spawn<'a>(
        &'a self,
        spec: &'a RunSpec,
        workdir: &'a Path,
    ) -> BoxFuture<'a, Result<RunHandle>>;

    /// Delivers a follow-up or steering message to an existing run.
    fn send<'a>(
        &'a self,
        handle: &'a RunHandle,
        msg: &'a SteerMessage,
    ) -> BoxFuture<'a, Result<()>>;

    /// Reads the run's current lifecycle state and runnability.
    fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>>;

    /// Cancels or aborts an active run, recording a Trail Rule entry with `reason` first.
    fn cancel<'a>(&'a self, handle: &'a RunHandle, reason: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Returns normalized [`RunEvent`]s with `seq > after_seq`, oldest first.
    fn poll_events<'a>(
        &'a self,
        handle: &'a RunHandle,
        after_seq: u64,
    ) -> BoxFuture<'a, Result<Vec<RunEvent>>>;

    /// Best-effort cumulative token usage for `handle`, when supported by the runner.
    fn collect_token_usage<'a>(
        &'a self,
        _handle: &'a RunHandle,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        Box::pin(async { None })
    }

    /// Best-effort graceful release of runner-local resources (such as shutting down an idle
    /// ACP child process and evicting its in-memory session slot) once a run reaches a
    /// terminal state.
    fn close<'a>(&'a self, _handle: &'a RunHandle) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Clips `text` to [`RUN_EVENT_SUMMARY_MAX`] characters, collapsing whitespace into single
/// spaces so event summaries remain single-line and bounded.
pub fn clip_event_summary(text: &str) -> String {
    let flat = text
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if flat.chars().count() <= RUN_EVENT_SUMMARY_MAX {
        return flat;
    }
    let mut cut: String = flat.chars().take(RUN_EVENT_SUMMARY_MAX - 1).collect();
    cut.push('…');
    cut
}

/// Extracts the 16-hex wake-up digest from a trailing `(wake-up <digest>)` line, if present.
pub fn extract_wake_digest(text: &str) -> Option<&str> {
    let last = text.lines().last()?.trim();
    let digest = last.strip_prefix("(wake-up ")?.strip_suffix(')')?;
    (!digest.is_empty() && !digest.chars().any(char::is_whitespace)).then_some(digest)
}

/// Writes a durable Trail Rule entry to `$BOARD_HOME/state/runner-cancels.jsonl`.
pub(crate) fn record_cancel_trail(
    home: &Home,
    at: Timestamp,
    runner: &str,
    handle: &RunHandle,
    reason: &str,
    outcome: &str,
    supported: bool,
) -> Result<PathBuf> {
    let record = serde_json::json!({
        "at": at,
        "runner": runner,
        "native_id": handle.native_id,
        "workdir": handle.workdir,
        "reason": reason,
        "supported": supported,
        "outcome": outcome,
    });
    state::append_runner_cancel(home, &record).context("recording runner cancellation trail entry")
}

/// Wraps any [`crate::t3::T3`] (typically [`crate::t3::T3Cli`]) behind the 6-method
/// [`Runner`] trait.
///
/// ## Worktree compatibility with the official `t3` CLI
///
/// Verified against `t3 thread start --help`: `t3 thread start` accepts `<project>` (a
/// registered T3 project id or a path inside a registered T3 project) and has no flag to
/// attach an external pre-created git worktree outside that project root (`t3 thread list
/// --project <project>` also scopes threads to the registered project). Therefore:
/// - When [`RunSpec::worktree`] is `Some(NewWorktree { base, branch })`, `T3Runner::spawn`
///   passes `--worktree <base> --branch <branch>` with `workdir` as the registered T3
///   project folder so T3 project registration and `t3 thread list --project` stay intact.
/// - When [`RunSpec::worktree`] is `None`, `T3Runner::spawn` starts directly in `workdir`
///   (for non-git folders or workdirs already registered in T3).
/// - Non-T3 runners (such as `AcpRunner`, `TmuxRunner`, and [`FakeRunner`]) always receive
///   daemon-owned worktree paths from [`crate::worktree::WorktreeManager`] with
///   `RunSpec::worktree = None`.
///
/// ## Cancellation
///
/// [`T3Runner::cancel`] checks whether the thread is already gone/archived, writes a Trail
/// Rule record to `$BOARD_HOME/state/runner-cancels.jsonl` before acting, succeeds directly
/// if the thread has already ended, and otherwise invokes [`crate::t3::T3::interrupt`]
/// (`t3 thread interrupt --json <thread>` / `t3_thread_interrupt`) to interrupt any active
/// turn.
/// Per-thread monotonic sequence cursor aligning T3's sliding [`crate::t3::RECENT_MESSAGES`]
/// window across polls so `after_seq` never stalls when older messages roll off the front.
#[derive(Debug, Default)]
struct PollCursor {
    next_seq: u64,
    /// `(fingerprint, event)` for the user messages seen in the previous poll window.
    window: Vec<(String, RunEvent)>,
}

fn message_fingerprint(msg: &crate::t3::UserMessage) -> String {
    let mut hash = Sha256::new();
    if let Some(run) = &msg.run {
        hash.update(run.as_bytes());
    }
    hash.update([0]);
    hash.update(msg.text.as_bytes());
    crate::config::hex(&hash.finalize())
}

/// Computes the largest `k` such that the last `k` fingerprints of `prev` match the first
/// `k` fingerprints of `curr`, aligning a sliding window without dropping or duplicating
/// entries.
fn window_overlap(prev: &[(String, RunEvent)], curr: &[String]) -> usize {
    let max = prev.len().min(curr.len());
    for k in (1..=max).rev() {
        let prev_tail = &prev[prev.len() - k..];
        let curr_head = &curr[..k];
        if prev_tail.iter().zip(curr_head).all(|((p, _), c)| p == c) {
            return k;
        }
    }
    0
}

pub struct T3Runner<T: T3 + 'static> {
    t3: Arc<T>,
    home: Home,
    clock: Clock,
    t3_db_path: Option<PathBuf>,
    cursors: Mutex<BTreeMap<String, PollCursor>>,
}

impl<T: T3 + 'static> T3Runner<T> {
    pub fn new(t3: Arc<T>, home: Home) -> Self {
        Self {
            t3,
            home,
            clock: system_clock(),
            t3_db_path: default_t3_state_db_path(),
            cursors: Mutex::new(BTreeMap::new()),
        }
    }

    /// Replaces the clock used for [`RunEvent`] timestamps and Trail Rule records.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Overrides the T3 SQLite database path used for read-only token telemetry lookup.
    #[must_use]
    pub fn with_t3_db_path(mut self, path: PathBuf) -> Self {
        self.t3_db_path = Some(path);
        self
    }

    pub fn inner(&self) -> &Arc<T> {
        &self.t3
    }
}

impl<T: T3 + 'static> Runner for T3Runner<T> {
    fn kind(&self) -> &'static str {
        "t3"
    }

    fn spawn<'a>(
        &'a self,
        spec: &'a RunSpec,
        workdir: &'a Path,
    ) -> BoxFuture<'a, Result<RunHandle>> {
        Box::pin(async move {
            let thread_id = self
                .t3
                .start_thread(
                    workdir,
                    &spec.title,
                    &spec.prompt,
                    spec.worktree.as_ref(),
                    spec.model.as_ref(),
                )
                .await?;
            Ok(RunHandle {
                runner: self.kind().to_owned(),
                native_id: thread_id,
                workdir: Some(workdir.to_path_buf()),
                link: None,
                agent_id: None,
            })
        })
    }

    fn send<'a>(
        &'a self,
        handle: &'a RunHandle,
        msg: &'a SteerMessage,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.t3
                .send_with_mode(&handle.native_id, &msg.text, msg.mode)
                .await
        })
    }

    fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
        Box::pin(async move {
            let Some(info) = self.t3.thread_info(&handle.native_id).await? else {
                return Ok(RunnerStatus {
                    state: RunnerState::Gone,
                    runnable: false,
                    busy: false,
                    runtime: None,
                    workdir: None,
                    runs: None,
                });
            };
            let runnable = info.runnable(handle.workdir.as_deref());
            let busy = runnable && info.busy;
            let state = if !runnable {
                RunnerState::Gone
            } else if busy {
                RunnerState::Running
            } else {
                RunnerState::Idle
            };
            Ok(RunnerStatus {
                state,
                runnable,
                busy,
                runtime: Some(info.runtime),
                workdir: info.worktree,
                runs: info.runs,
            })
        })
    }

    fn cancel<'a>(&'a self, handle: &'a RunHandle, reason: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.t3.invalidate_running_cache();
            let now = (self.clock)();
            let already_ended = match self.t3.thread_info(&handle.native_id).await {
                Ok(None) => true,
                Ok(Some(info)) => !info.runnable(handle.workdir.as_deref()),
                Err(_) => false,
            };
            if already_ended {
                record_cancel_trail(
                    &self.home,
                    now,
                    self.kind(),
                    handle,
                    reason,
                    "already_ended",
                    true,
                )?;
                return Ok(());
            }
            // Trail Rule ("Record before you act"): persist cancellation record BEFORE
            // invoking `T3::interrupt` on the live thread.
            record_cancel_trail(
                &self.home,
                now,
                self.kind(),
                handle,
                reason,
                "interrupted",
                true,
            )?;
            self.t3.interrupt(&handle.native_id).await?;
            self.t3.invalidate_running_cache();
            Ok(())
        })
    }

    fn poll_events<'a>(
        &'a self,
        handle: &'a RunHandle,
        after_seq: u64,
    ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
        Box::pin(async move {
            let Some(recent) = self.t3.recent_messages(&handle.native_id).await? else {
                return Ok(Vec::new());
            };
            let now = (self.clock)();
            let busy = if recent.busy { "true" } else { "false" };
            let fps: Vec<String> = recent.user.iter().map(message_fingerprint).collect();

            let mut cursors = self.cursors.lock().unwrap_or_else(PoisonError::into_inner);
            let cursor = cursors.entry(handle.native_id.clone()).or_default();
            if cursor.next_seq == 0 {
                // Start strictly after any persisted `after_seq` across daemon restarts so
                // post-restart T3 messages are never masked or dropped on seq collision.
                cursor.next_seq = after_seq.saturating_add(1).max(1);
            }
            let overlap = window_overlap(&cursor.window, &fps);
            let mut next_window = Vec::with_capacity(recent.user.len());
            if overlap > 0 {
                let start = cursor.window.len() - overlap;
                for (fp, mut ev) in cursor.window[start..].iter().cloned() {
                    ev.metadata.insert("busy".to_owned(), busy.to_owned());
                    next_window.push((fp, ev));
                }
            }
            for (fp, msg) in fps.into_iter().zip(recent.user).skip(overlap) {
                let seq = cursor.next_seq;
                cursor.next_seq += 1;
                let mut metadata = BTreeMap::new();
                metadata.insert("role".to_owned(), "user".to_owned());
                metadata.insert("busy".to_owned(), busy.to_owned());
                if let Some(run_id) = msg.run {
                    metadata.insert("run_id".to_owned(), run_id);
                }
                if let Some(digest) = extract_wake_digest(&msg.text) {
                    metadata.insert("wake_digest".to_owned(), digest.to_owned());
                }
                let event = RunEvent {
                    seq,
                    at: now,
                    kind: RunEventKind::Message,
                    summary: clip_event_summary(&msg.text),
                    metadata,
                };
                next_window.push((fp, event));
            }
            cursor.window = next_window;
            Ok(cursor
                .window
                .iter()
                .filter(|(_, ev)| ev.seq > after_seq)
                .map(|(_, ev)| ev.clone())
                .collect())
        })
    }

    fn collect_token_usage<'a>(
        &'a self,
        handle: &'a RunHandle,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        let db_path = self.t3_db_path.clone();
        let thread_id = handle.native_id.clone();
        Box::pin(async move {
            let db_path = db_path?;
            tokio::task::spawn_blocking(move || read_t3_thread_token_usage(&db_path, &thread_id))
                .await
                .ok()
                .flatten()
        })
    }
}

/// Recorded `Runner::spawn` invocation on [`FakeRunner`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeSpawn {
    pub spec: RunSpec,
    pub workdir: PathBuf,
    pub handle: RunHandle,
}

/// Recorded `Runner::send` invocation on [`FakeRunner`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeSend {
    pub handle: RunHandle,
    pub message: SteerMessage,
}

/// Recorded `Runner::cancel` invocation on [`FakeRunner`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeCancel {
    pub handle: RunHandle,
    pub reason: String,
    pub at: Timestamp,
}

struct FakeRunnerState {
    next_id: u64,
    queued_ids: VecDeque<String>,
    fail_spawn: Option<String>,
    fail_send: Option<String>,
    /// When `Some(delivered)`, `send` returns [`TimedOut`] (after recording the event when
    /// `delivered` is true).
    time_out_send: Option<bool>,
    spawns: Vec<FakeSpawn>,
    sends: Vec<FakeSend>,
    cancels: Vec<FakeCancel>,
    statuses: BTreeMap<String, RunnerStatus>,
    events: BTreeMap<String, Vec<RunEvent>>,
    token_usage: BTreeMap<String, RunTokenUsage>,
}

impl Default for FakeRunnerState {
    fn default() -> Self {
        Self {
            next_id: 1,
            queued_ids: VecDeque::new(),
            fail_spawn: None,
            fail_send: None,
            time_out_send: None,
            spawns: Vec::new(),
            sends: Vec::new(),
            cancels: Vec::new(),
            statuses: BTreeMap::new(),
            events: BTreeMap::new(),
            token_usage: BTreeMap::new(),
        }
    }
}

/// Full in-memory [`Runner`] implementation for Slice 2 and Slice 3 daemon/scheduler tests.
///
/// Supports spawning into daemon-owned worktrees, steering messages, customizable status
/// transitions, clean cancellation with Trail Rule persistence (when configured with a
/// [`Home`]), and event polling with `after_seq`.
#[derive(Clone)]
pub struct FakeRunner {
    kind: &'static str,
    home: Option<Home>,
    clock: Clock,
    inner: Arc<Mutex<FakeRunnerState>>,
}

impl Default for FakeRunner {
    fn default() -> Self {
        Self::new("fake")
    }
}

impl FakeRunner {
    pub fn new(kind: &'static str) -> Self {
        Self {
            kind,
            home: None,
            clock: system_clock(),
            inner: Arc::new(Mutex::new(FakeRunnerState::default())),
        }
    }

    /// Configures a `$BOARD_HOME` so [`Runner::cancel`] writes Trail Rule entries to
    /// `$BOARD_HOME/state/runner-cancels.jsonl`.
    #[must_use]
    pub fn with_home(mut self, home: Home) -> Self {
        self.home = Some(home);
        self
    }

    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Queues specific native ids to return from successive [`Runner::spawn`] calls.
    pub fn queue_ids<I, S>(&self, ids: I)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.queued_ids.extend(ids.into_iter().map(Into::into));
    }

    /// Causes [`Runner::spawn`] to fail with `msg` while `Some`.
    pub fn set_fail_spawn(&self, msg: Option<&str>) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.fail_spawn = msg.map(str::to_owned);
    }

    /// Causes [`Runner::send`] to fail with `msg` while `Some`.
    pub fn set_fail_send(&self, msg: Option<&str>) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.fail_send = msg.map(str::to_owned);
    }

    /// Causes [`Runner::send`] to return [`TimedOut`] while `Some(delivered)` (`true` records
    /// the message event first as if delivery succeeded before the timeout).
    pub fn set_time_out_send(&self, mode: Option<bool>) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.time_out_send = mode;
    }

    /// Sets the [`RunnerStatus`] reported for `native_id`.
    pub fn set_status(&self, native_id: &str, status: RunnerStatus) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.statuses.insert(native_id.to_owned(), status);
    }

    /// Sets the [`RunTokenUsage`] reported by [`Runner::collect_token_usage`] for `native_id`.
    pub fn set_token_usage(&self, native_id: &str, usage: RunTokenUsage) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.token_usage.insert(native_id.to_owned(), usage);
    }

    /// Appends a [`RunEvent`] for `native_id` with the next monotonic sequence number.
    pub fn push_event(
        &self,
        native_id: &str,
        kind: RunEventKind,
        summary: impl Into<String>,
        metadata: BTreeMap<String, String>,
    ) -> RunEvent {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let list = guard.events.entry(native_id.to_owned()).or_default();
        let seq = (list.len() + 1) as u64;
        let event = RunEvent {
            seq,
            at: (self.clock)(),
            kind,
            summary: clip_event_summary(&summary.into()),
            metadata,
        };
        list.push(event.clone());
        event
    }

    pub fn spawns(&self) -> Vec<FakeSpawn> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawns
            .clone()
    }

    pub fn sends(&self) -> Vec<FakeSend> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .sends
            .clone()
    }

    pub fn cancels(&self) -> Vec<FakeCancel> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancels
            .clone()
    }
}

impl Runner for FakeRunner {
    fn kind(&self) -> &'static str {
        self.kind
    }

    fn spawn<'a>(
        &'a self,
        spec: &'a RunSpec,
        workdir: &'a Path,
    ) -> BoxFuture<'a, Result<RunHandle>> {
        Box::pin(async move {
            let now = (self.clock)();
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(err) = &guard.fail_spawn {
                bail!("{err}");
            }
            let native_id = guard.queued_ids.pop_front().unwrap_or_else(|| {
                let n = guard.next_id;
                guard.next_id += 1;
                format!("{}-run-{n}", self.kind)
            });
            let agent_id = ["BOARD_AGENT", "board_agent", "agent_id"]
                .iter()
                .find_map(|key| spec.metadata.get(*key))
                .map(|raw| raw.trim())
                .filter(|raw| !raw.is_empty())
                .and_then(|raw| raw.parse::<AgentId>().ok());
            let handle = RunHandle {
                runner: self.kind.to_owned(),
                native_id: native_id.clone(),
                workdir: Some(workdir.to_path_buf()),
                link: None,
                agent_id,
            };
            guard.statuses.insert(
                native_id.clone(),
                RunnerStatus {
                    state: RunnerState::Running,
                    runnable: true,
                    busy: true,
                    runtime: Some(Runtime::Antigravity),
                    workdir: Some(workdir.to_path_buf()),
                    runs: Some(1),
                },
            );
            guard.events.entry(native_id).or_default().push(RunEvent {
                seq: 1,
                at: now,
                kind: RunEventKind::Phase,
                summary: clip_event_summary(&format!("spawned {}", spec.title)),
                metadata: BTreeMap::from([("run_id".to_owned(), spec.run_id.clone())]),
            });
            guard.spawns.push(FakeSpawn {
                spec: spec.clone(),
                workdir: workdir.to_path_buf(),
                handle: handle.clone(),
            });
            Ok(handle)
        })
    }

    fn send<'a>(
        &'a self,
        handle: &'a RunHandle,
        msg: &'a SteerMessage,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let now = (self.clock)();
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(err) = &guard.fail_send {
                bail!("{err}");
            }
            if let Some(status) = guard.statuses.get(&handle.native_id)
                && !status.runnable
            {
                bail!(
                    "run {} is not runnable ({:?})",
                    handle.native_id,
                    status.state
                );
            }
            guard.sends.push(FakeSend {
                handle: handle.clone(),
                message: msg.clone(),
            });
            let timed_out = guard.time_out_send;
            if timed_out != Some(false) {
                let list = guard.events.entry(handle.native_id.clone()).or_default();
                let seq = (list.len() + 1) as u64;
                let mut metadata = BTreeMap::new();
                if let Some(digest) = msg
                    .digest
                    .as_deref()
                    .or_else(|| extract_wake_digest(&msg.text))
                {
                    metadata.insert("wake_digest".to_owned(), digest.to_owned());
                }
                list.push(RunEvent {
                    seq,
                    at: now,
                    kind: RunEventKind::Message,
                    summary: clip_event_summary(&msg.text),
                    metadata,
                });
            }
            if timed_out.is_some() {
                return Err(TimedOut(format!("{} send {}", self.kind, handle.native_id)).into());
            }
            Ok(())
        })
    }

    fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
        Box::pin(async move {
            let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(guard
                .statuses
                .get(&handle.native_id)
                .cloned()
                .unwrap_or(RunnerStatus {
                    state: RunnerState::Gone,
                    runnable: false,
                    busy: false,
                    runtime: None,
                    workdir: None,
                    runs: None,
                }))
        })
    }

    fn cancel<'a>(&'a self, handle: &'a RunHandle, reason: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let now = (self.clock)();
            if let Some(home) = &self.home {
                record_cancel_trail(home, now, self.kind, handle, reason, "cancelled", true)?;
            }
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            guard.cancels.push(FakeCancel {
                handle: handle.clone(),
                reason: reason.to_owned(),
                at: now,
            });
            let entry = guard
                .statuses
                .entry(handle.native_id.clone())
                .or_insert(RunnerStatus {
                    state: RunnerState::Cancelled,
                    runnable: false,
                    busy: false,
                    runtime: None,
                    workdir: handle.workdir.clone(),
                    runs: None,
                });
            entry.state = RunnerState::Cancelled;
            entry.runnable = false;
            entry.busy = false;
            let list = guard.events.entry(handle.native_id.clone()).or_default();
            let seq = (list.len() + 1) as u64;
            list.push(RunEvent {
                seq,
                at: now,
                kind: RunEventKind::Cancelled,
                summary: clip_event_summary(reason),
                metadata: BTreeMap::from([("reason".to_owned(), reason.to_owned())]),
            });
            Ok(())
        })
    }

    fn poll_events<'a>(
        &'a self,
        handle: &'a RunHandle,
        after_seq: u64,
    ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
        Box::pin(async move {
            let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(guard
                .events
                .get(&handle.native_id)
                .map(|list| list.iter().filter(|e| e.seq > after_seq).cloned().collect())
                .unwrap_or_default())
        })
    }

    fn collect_token_usage<'a>(
        &'a self,
        handle: &'a RunHandle,
    ) -> BoxFuture<'a, Option<RunTokenUsage>> {
        Box::pin(async move {
            let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            guard
                .token_usage
                .get(&handle.native_id)
                .copied()
                .filter(RunTokenUsage::is_non_zero)
        })
    }
}

/// Dispatches execution dynamically by runner kind (`"acp"`, `"t3"`, `"fake"`, ...) with a
/// clean fallback default so the pull scheduler can select runners per run (`docs/SCHEDULER_DESIGN.md`,
/// Section 4.3).
#[derive(Clone, Default)]
pub struct RunnerRegistry {
    runners: BTreeMap<String, Arc<dyn Runner>>,
    default_kind: Option<String>,
}

impl fmt::Debug for RunnerRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunnerRegistry")
            .field("runners", &self.runners.keys().collect::<Vec<_>>())
            .field("default_kind", &self.default_kind)
            .finish()
    }
}

impl RunnerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `runner` under its [`Runner::kind`]. The first registered runner becomes the
    /// default unless overridden via [`Self::set_default`] / [`Self::with_default`].
    pub fn register(&mut self, runner: Arc<dyn Runner>) -> &mut Self {
        let kind = runner.kind().to_owned();
        if self.default_kind.is_none() {
            self.default_kind = Some(kind.clone());
        }
        self.runners.insert(kind, runner);
        self
    }

    /// Builder-style variant of [`Self::register`].
    #[must_use]
    pub fn with_runner(mut self, runner: Arc<dyn Runner>) -> Self {
        self.register(runner);
        self
    }

    /// Sets the default runner kind; returns an error if `kind` is not registered.
    pub fn set_default(&mut self, kind: &str) -> Result<()> {
        if !self.runners.contains_key(kind) {
            bail!(
                "cannot set default runner to {:?}: not registered (available: {})",
                kind,
                self.available_summary()
            );
        }
        self.default_kind = Some(kind.to_owned());
        Ok(())
    }

    /// Builder-style variant of [`Self::set_default`].
    pub fn with_default(mut self, kind: &str) -> Result<Self> {
        self.set_default(kind)?;
        Ok(self)
    }

    /// Returns the runner registered for `kind`, if present.
    pub fn get(&self, kind: &str) -> Option<Arc<dyn Runner>> {
        self.runners.get(kind).cloned()
    }

    /// Returns the configured default runner, if any.
    pub fn default_runner(&self) -> Option<Arc<dyn Runner>> {
        self.default_kind
            .as_deref()
            .and_then(|kind| self.runners.get(kind))
            .cloned()
    }

    /// Name of the default runner kind, when set.
    pub fn default_kind(&self) -> Option<&str> {
        self.default_kind.as_deref()
    }

    /// Resolves `preferred` if `Some`, otherwise returns the default runner. Returns an
    /// actionable error when a requested runner is missing or the registry is empty.
    pub fn resolve(&self, preferred: Option<&str>) -> Result<Arc<dyn Runner>> {
        match preferred.map(str::trim).filter(|s| !s.is_empty()) {
            Some(kind) => self.get(kind).ok_or_else(|| {
                anyhow::anyhow!(
                    "runner {:?} is not registered on this device (available: {})",
                    kind,
                    self.available_summary()
                )
            }),
            None => self
                .default_runner()
                .ok_or_else(|| anyhow::anyhow!("no runners are registered on this device")),
        }
    }

    /// Resolves the runner that owns `handle`.
    pub fn resolve_for_handle(&self, handle: &RunHandle) -> Result<Arc<dyn Runner>> {
        self.resolve(Some(&handle.runner))
    }

    /// Sorted list of registered runner kinds (suitable for device heartbeats).
    pub fn kinds(&self) -> Vec<String> {
        self.runners.keys().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.runners.len()
    }

    pub fn is_empty(&self) -> bool {
        self.runners.is_empty()
    }

    fn available_summary(&self) -> String {
        if self.runners.is_empty() {
            "none".to_owned()
        } else {
            self.runners.keys().cloned().collect::<Vec<_>>().join(", ")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::t3::{ListedThread, RecentMessages, ThreadInfo, UserMessage};

    fn fixed_clock(ts: &str) -> Clock {
        let parsed: Timestamp = ts.parse().unwrap();
        Arc::new(move || parsed)
    }

    struct StubStart {
        _project: PathBuf,
        _title: String,
        _message: String,
        _worktree: Option<NewWorktree>,
        _model: Option<ThreadModel>,
    }

    #[derive(Default)]
    struct StubT3 {
        started: Mutex<Vec<StubStart>>,
        sent: Mutex<Vec<(String, String, SendMode)>>,
        interrupted: Mutex<Vec<String>>,
        fail_interrupt: Mutex<Option<String>>,
        /// Optional path checked inside `interrupt()` to verify the Trail Rule file was
        /// already written before `T3::interrupt` was invoked.
        verify_trail_path: Mutex<Option<PathBuf>>,
        trail_seen_during_interrupt: Mutex<Vec<usize>>,
        info: Mutex<BTreeMap<String, ThreadInfo>>,
        recent: Mutex<BTreeMap<String, RecentMessages>>,
    }

    impl T3 for StubT3 {
        async fn start_thread(
            &self,
            project: &Path,
            title: &str,
            message: &str,
            worktree: Option<&NewWorktree>,
            model: Option<&ThreadModel>,
        ) -> Result<String> {
            self.started.lock().unwrap().push(StubStart {
                _project: project.to_path_buf(),
                _title: title.to_owned(),
                _message: message.to_owned(),
                _worktree: worktree.cloned(),
                _model: model.cloned(),
            });
            Ok("thread:demo:1".to_owned())
        }

        async fn send(&self, thread: &str, message: &str) -> Result<()> {
            self.send_with_mode(thread, message, SendMode::Queue).await
        }

        async fn send_with_mode(&self, thread: &str, message: &str, mode: SendMode) -> Result<()> {
            self.sent
                .lock()
                .unwrap()
                .push((thread.to_owned(), message.to_owned(), mode));
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            if let Some(path) = self.verify_trail_path.lock().unwrap().clone() {
                let count = std::fs::read_to_string(&path)
                    .map(|s| s.lines().count())
                    .unwrap_or(0);
                self.trail_seen_during_interrupt.lock().unwrap().push(count);
            }
            self.interrupted.lock().unwrap().push(thread.to_owned());
            if let Some(err) = self.fail_interrupt.lock().unwrap().clone() {
                bail!("{err}");
            }
            if let Some(info) = self.info.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.info.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, thread: &str) -> Result<Option<RecentMessages>> {
            Ok(self.recent.lock().unwrap().get(thread).cloned())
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

    #[tokio::test]
    async fn t3_runner_adapts_spawn_send_status_poll_and_cancel_with_trail_record() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let project = dir.path().join("project");
        std::fs::create_dir_all(&project).unwrap();

        let stub = Arc::new(StubT3::default());
        stub.info.lock().unwrap().insert(
            "thread:demo:1".to_owned(),
            ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(2),
                busy: true,
            },
        );
        stub.recent.lock().unwrap().insert(
            "thread:demo:1".to_owned(),
            RecentMessages {
                busy: true,
                user: vec![
                    UserMessage {
                        text: "first prompt".to_owned(),
                        run: Some("r-1".to_owned()),
                    },
                    UserMessage {
                        text: "wake line\n(wake-up deadbeef01234567)".to_owned(),
                        run: None,
                    },
                ],
            },
        );

        let runner = T3Runner::new(Arc::clone(&stub), home.clone())
            .with_clock(fixed_clock("2026-11-24T10:00:00Z"));
        assert_eq!(runner.kind(), "t3");

        let spec = RunSpec {
            run_id: "run-1".to_owned(),
            title: "factory-1 Fix parser".to_owned(),
            prompt: "Do the task".to_owned(),
            model: None,
            worktree: Some(NewWorktree {
                base: "origin/main".to_owned(),
                branch: "task/factory-1".to_owned(),
            }),
            metadata: BTreeMap::new(),
        };
        let handle = runner.spawn(&spec, &project).await.unwrap();
        assert_eq!(handle.runner, "t3");
        assert_eq!(handle.native_id, "thread:demo:1");
        assert_eq!(
            handle.resolve_agent_id().unwrap().as_str(),
            "t3:thread:demo:1"
        );

        runner
            .send(&handle, &SteerMessage::new("continue please"))
            .await
            .unwrap();
        runner
            .send(
                &handle,
                &SteerMessage::new("urgent answer").with_mode(SendMode::Auto),
            )
            .await
            .unwrap();
        assert_eq!(
            stub.sent.lock().unwrap().as_slice(),
            &[
                (
                    "thread:demo:1".to_owned(),
                    "continue please".to_owned(),
                    SendMode::Queue,
                ),
                (
                    "thread:demo:1".to_owned(),
                    "urgent answer".to_owned(),
                    SendMode::Auto,
                ),
            ]
        );

        let status = runner.status(&handle).await.unwrap();
        assert!(status.runnable);
        assert!(status.busy);
        assert_eq!(status.state, RunnerState::Running);
        assert_eq!(status.runtime, Some(Runtime::Antigravity));
        assert_eq!(status.runs, Some(2));
        stub.info
            .lock()
            .unwrap()
            .get_mut("thread:demo:1")
            .unwrap()
            .busy = false;
        let idle_status = runner.status(&handle).await.unwrap();
        assert!(idle_status.runnable);
        assert!(!idle_status.busy);
        assert_eq!(idle_status.state, RunnerState::Idle);

        let events = runner.poll_events(&handle, 0).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, 1);
        assert_eq!(events[0].kind, RunEventKind::Message);
        assert_eq!(
            events[0].metadata.get("run_id").map(String::as_str),
            Some("r-1")
        );
        assert_eq!(
            events[0].metadata.get("busy").map(String::as_str),
            Some("true")
        );
        assert_eq!(events[1].seq, 2);
        assert_eq!(
            events[1].metadata.get("wake_digest").map(String::as_str),
            Some("deadbeef01234567")
        );
        // Pagination via `after_seq`.
        let tail = runner.poll_events(&handle, 1).await.unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].seq, 2);

        // Cancel on a live thread writes the Trail Rule record BEFORE invoking T3::interrupt
        // and succeeds once interrupted.
        let trail_path = home.state_dir().join("runner-cancels.jsonl");
        *stub.verify_trail_path.lock().unwrap() = Some(trail_path.clone());
        runner.cancel(&handle, "preempted by p1").await.unwrap();
        assert_eq!(
            stub.interrupted.lock().unwrap().as_slice(),
            &["thread:demo:1".to_owned()]
        );
        assert_eq!(
            stub.trail_seen_during_interrupt.lock().unwrap().as_slice(),
            &[1],
            "Trail Rule entry must be written BEFORE invoking T3::interrupt"
        );
        assert!(trail_path.exists());
        let trail = std::fs::read_to_string(&trail_path).unwrap();
        let lines: Vec<serde_json::Value> = trail
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["at"], "2026-11-24T10:00:00Z");
        assert_eq!(lines[0]["runner"], "t3");
        assert_eq!(lines[0]["native_id"], "thread:demo:1");
        assert_eq!(lines[0]["reason"], "preempted by p1");
        assert_eq!(lines[0]["supported"], true);
        assert_eq!(lines[0]["outcome"], "interrupted");

        // Cancel surfaces T3::interrupt failures cleanly while still having written the
        // Trail Rule record first.
        *stub.fail_interrupt.lock().unwrap() =
            Some("t3 thread interrupt failed: server down".into());
        let err = runner.cancel(&handle, "board paused").await.unwrap_err();
        assert!(err.to_string().contains("server down"), "{err:#}");
        assert_eq!(
            stub.trail_seen_during_interrupt.lock().unwrap().as_slice(),
            &[1, 2],
            "Trail Rule entry must be written even before a failing T3::interrupt"
        );
        *stub.fail_interrupt.lock().unwrap() = None;

        // Cancel on an already-archived thread succeeds without calling T3::interrupt and
        // still writes a Trail Rule record.
        stub.info
            .lock()
            .unwrap()
            .get_mut("thread:demo:1")
            .unwrap()
            .archived = true;
        runner
            .cancel(&handle, "cleanup after archive")
            .await
            .unwrap();
        assert_eq!(stub.interrupted.lock().unwrap().len(), 2);
        let trail = std::fs::read_to_string(&trail_path).unwrap();
        let lines: Vec<serde_json::Value> = trail
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[2]["supported"], true);
        assert_eq!(lines[2]["outcome"], "already_ended");
    }

    #[tokio::test]
    async fn fake_runner_supports_full_lifecycle_and_cancel_trail() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let runner = FakeRunner::new("acp")
            .with_home(home.clone())
            .with_clock(fixed_clock("2026-11-24T11:30:00Z"));
        assert_eq!(runner.kind(), "acp");

        let spec = RunSpec {
            run_id: "run-9".to_owned(),
            title: "factory-9 Build runner".to_owned(),
            prompt: "Implement it".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::new(),
        };
        let workdir = dir.path().join("wt");
        let handle = runner.spawn(&spec, &workdir).await.unwrap();
        assert_eq!(handle.native_id, "acp-run-1");
        assert_eq!(
            handle.resolve_agent_id().unwrap().as_str(),
            "antigravity:acp-run-1"
        );

        let status = runner.status(&handle).await.unwrap();
        assert_eq!(status.state, RunnerState::Running);
        assert!(status.runnable);

        runner
            .send(
                &handle,
                &SteerMessage::new("focus on tests").with_digest("abc"),
            )
            .await
            .unwrap();
        runner.cancel(&handle, "user requested stop").await.unwrap();

        let status = runner.status(&handle).await.unwrap();
        assert_eq!(status.state, RunnerState::Cancelled);
        assert!(!status.runnable);
        assert!(
            runner
                .send(&handle, &SteerMessage::new("too late"))
                .await
                .is_err()
        );

        let events = runner.poll_events(&handle, 0).await.unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].kind, RunEventKind::Phase);
        assert_eq!(events[1].kind, RunEventKind::Message);
        assert_eq!(events[2].kind, RunEventKind::Cancelled);
        assert_eq!(events[2].summary, "user requested stop");

        let trail_path = home.state_dir().join("runner-cancels.jsonl");
        let line: serde_json::Value =
            serde_json::from_str(std::fs::read_to_string(&trail_path).unwrap().trim()).unwrap();
        assert_eq!(line["runner"], "acp");
        assert_eq!(line["native_id"], "acp-run-1");
        assert_eq!(line["outcome"], "cancelled");
        assert_eq!(line["supported"], true);
    }

    #[test]
    fn open_enums_deserialize_future_variants_as_unknown() {
        let state: RunnerState = serde_json::from_str("\"hibernated\"").unwrap();
        assert_eq!(state, RunnerState::Unknown);
        let kind: RunEventKind = serde_json::from_str("\"artifact_uploaded\"").unwrap();
        assert_eq!(kind, RunEventKind::Unknown);
    }

    #[test]
    fn event_summaries_collapse_whitespace_and_bound_length() {
        assert_eq!(clip_event_summary("  hello\n\tworld  "), "hello world");
        let long = "x".repeat(RUN_EVENT_SUMMARY_MAX + 50);
        let clipped = clip_event_summary(&long);
        assert_eq!(clipped.chars().count(), RUN_EVENT_SUMMARY_MAX);
        assert!(clipped.ends_with('…'));
    }

    #[test]
    fn resolve_agent_id_always_prefixes_runner_source_for_colon_native_ids() {
        let t3_colon = RunHandle::t3("dispatch:mac-air")
            .resolve_agent_id()
            .unwrap();
        assert_eq!(t3_colon.source(), AgentSource::T3);
        assert_eq!(t3_colon.as_str(), "t3:dispatch:mac-air");

        let acp_colon = RunHandle::new("acp", "claude:s1")
            .resolve_agent_id()
            .unwrap();
        assert_eq!(acp_colon.source(), AgentSource::Antigravity);
        assert_eq!(acp_colon.as_str(), "antigravity:claude:s1");
    }

    #[tokio::test]
    async fn t3_runner_poll_events_keeps_monotonic_seq_across_sliding_and_shrinking_windows() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let stub = Arc::new(StubT3::default());
        let runner =
            T3Runner::new(Arc::clone(&stub), home).with_clock(fixed_clock("2026-11-24T12:00:00Z"));
        let handle = RunHandle::t3("thread:slide:1");

        let msg = |text: &str, run: &str| UserMessage {
            text: text.to_owned(),
            run: Some(run.to_owned()),
        };
        // Window 1: [m1, m2, m3] -> seq 1, 2, 3.
        stub.recent.lock().unwrap().insert(
            "thread:slide:1".to_owned(),
            RecentMessages {
                busy: false,
                user: vec![msg("m1", "r1"), msg("m2", "r2"), msg("m3", "r3")],
            },
        );
        let first = runner.poll_events(&handle, 0).await.unwrap();
        assert_eq!(
            first
                .iter()
                .map(|e| (e.seq, e.summary.as_str()))
                .collect::<Vec<_>>(),
            vec![(1, "m1"), (2, "m2"), (3, "m3")]
        );

        // Window 2 slides forward: [m2, m3, m4] -> only m4 is new, with seq 4!
        stub.recent.lock().unwrap().insert(
            "thread:slide:1".to_owned(),
            RecentMessages {
                busy: false,
                user: vec![msg("m2", "r2"), msg("m3", "r3"), msg("m4", "r4")],
            },
        );
        let second = runner.poll_events(&handle, 3).await.unwrap();
        assert_eq!(
            second
                .iter()
                .map(|e| (e.seq, e.summary.as_str()))
                .collect::<Vec<_>>(),
            vec![(4, "m4")]
        );

        // Window 3 shrinks due to assistant messages: [m4, m5] -> only m5 is new, with seq 5!
        stub.recent.lock().unwrap().insert(
            "thread:slide:1".to_owned(),
            RecentMessages {
                busy: true,
                user: vec![msg("m4", "r4"), msg("m5", "r5")],
            },
        );
        let third = runner.poll_events(&handle, 4).await.unwrap();
        assert_eq!(
            third
                .iter()
                .map(|e| (e.seq, e.summary.as_str()))
                .collect::<Vec<_>>(),
            vec![(5, "m5")]
        );
    }

    #[test]
    fn runner_registry_dispatches_by_kind_and_defaults_cleanly() {
        let empty = RunnerRegistry::new();
        assert!(empty.is_empty());
        assert!(empty.resolve(None).is_err());
        assert!(empty.resolve(Some("acp")).is_err());

        let acp: Arc<dyn Runner> = Arc::new(FakeRunner::new("acp"));
        let t3: Arc<dyn Runner> = Arc::new(FakeRunner::new("t3"));
        let registry = RunnerRegistry::new()
            .with_runner(Arc::clone(&acp))
            .with_runner(Arc::clone(&t3));
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.kinds(), vec!["acp", "t3"]);
        assert_eq!(registry.default_kind(), Some("acp"));
        assert_eq!(registry.resolve(None).unwrap().kind(), "acp");
        assert_eq!(registry.resolve(Some("t3")).unwrap().kind(), "t3");
        assert_eq!(registry.resolve(Some("acp")).unwrap().kind(), "acp");
        assert_eq!(
            registry
                .resolve_for_handle(&RunHandle::t3("thread-1"))
                .unwrap()
                .kind(),
            "t3"
        );

        let registry = registry.with_default("t3").unwrap();
        assert_eq!(registry.resolve(None).unwrap().kind(), "t3");
        assert!(registry.with_default("missing").is_err());
    }

    #[test]
    fn run_token_usage_to_outcome_json_computes_warm_cache_hit() {
        let warm = RunTokenUsage {
            tokens_in: 100_000,
            cached_tokens: 50_000,
            tokens_out: 1_200,
            reasoning_tokens: 300,
        };
        assert_eq!(
            warm.to_outcome_json(),
            serde_json::json!({
                "tokens_in": 100_000,
                "cached_tokens": 50_000,
                "tokens_out": 1_200,
                "reasoning_tokens": 300,
                "warm_cache_hit": true,
            })
        );

        let cold = RunTokenUsage {
            tokens_in: 100_000,
            cached_tokens: 49_999,
            tokens_out: 1_200,
            reasoning_tokens: 0,
        };
        assert!(!cold.warm_cache_hit());
        assert_eq!(cold.to_outcome_json()["warm_cache_hit"], false);

        let empty = RunTokenUsage::default();
        assert!(!empty.is_non_zero());
        assert!(!empty.warm_cache_hit());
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
            // Turn without token usage is skipped gracefully.
            conn.execute(
                insert,
                ("turn-3", "thread-alpha", 3, r#"{"status":"completed"}"#),
            )
            .unwrap();
            // Different thread must not leak into thread-alpha's sum.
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

        // Verify T3Runner::collect_token_usage wires through to the configured DB path.
        let home = Home::at(dir.path().join("home"));
        let stub = Arc::new(StubT3::default());
        let runner = T3Runner::new(stub, home).with_t3_db_path(db_path);
        let collected = runner
            .collect_token_usage(&RunHandle::t3("thread-alpha"))
            .await;
        assert_eq!(collected, Some(usage));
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

        // Orphaned-mid-turn interval overlap: run orphaned at 05:05:00Z while turn t2 started
        // at 05:00:00Z and finished at 05:10:00Z must still include t2!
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
        key12: Option<&str>,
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
        if let Some(k) = key12 {
            pb_field_bytes(&mut out, 12, k.as_bytes());
        }
        out
    }

    fn pb_step_meta(ts_secs: u64, usage: &[u8], retries: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        pb_field_bytes(&mut out, 8, &pb_timestamp(ts_secs));
        pb_field_bytes(&mut out, 9, usage);
        for retry in retries {
            let mut retry_msg = Vec::new();
            pb_field_bytes(&mut retry_msg, 2, retry);
            pb_field_bytes(&mut out, 28, &retry_msg);
        }
        out
    }

    fn pb_gen_meta(ts_secs: u64, usage: &[u8]) -> Vec<u8> {
        let mut tw = Vec::new();
        pb_field_bytes(&mut tw, 4, &pb_timestamp(ts_secs));
        let mut inner = Vec::new();
        pb_field_bytes(&mut inner, 4, usage);
        pb_field_bytes(&mut inner, 9, &tw);
        let mut root = Vec::new();
        pb_field_bytes(&mut root, 1, &inner);
        root
    }

    #[test]
    fn read_antigravity_conversation_token_usage_decodes_dedups_and_windows_protobuf_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let conv_dir = dir.path().join("conversations");
        std::fs::create_dir_all(&conv_dir).unwrap();
        let db_path = conv_dir.join("conv-alpha-1.db");

        // Reject path-traversal conversation ids cleanly.
        assert_eq!(
            find_antigravity_conversation_db(std::slice::from_ref(&conv_dir), "../conv-alpha-1"),
            None
        );
        assert_eq!(
            find_antigravity_conversation_db(std::slice::from_ref(&conv_dir), "sub/conv"),
            None
        );

        let ts1: Timestamp = "2026-12-23T00:10:00Z".parse().unwrap();
        let ts2: Timestamp = "2026-12-23T01:10:00Z".parse().unwrap();
        let u1 = pb_usage(10_000, 90_000, 0, 500, 200, Some("req-1"), Some("resp-1"));
        let u1_retry = pb_usage(2_000, 8_000, 0, 100, 40, Some("req-1r"), None);
        // Same API call duplicated in gen_metadata sharing only key 12 -> must deduplicate.
        let u1_gen_dup = pb_usage(10_000, 90_000, 0, 500, 200, None, Some("resp-1"));
        let u2 = pb_usage(5_000, 45_000, 1_000, 300, 120, Some("req-2"), None);

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB);
                 CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO steps (idx, metadata) VALUES (0, ?1), (1, ?2)",
                (
                    pb_step_meta(ts1.timestamp() as u64, &u1, &[&u1_retry]),
                    &[0xffu8, 0xff, 0xff][..], // corrupt blob ignored gracefully
                ),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (0, ?1), (1, ?2)",
                (
                    pb_gen_meta(ts1.timestamp() as u64, &u1_gen_dup),
                    pb_gen_meta(ts2.timestamp() as u64, &u2),
                ),
            )
            .unwrap();
        }

        assert_eq!(
            find_antigravity_conversation_db(std::slice::from_ref(&conv_dir), "conv-alpha-1"),
            Some(db_path.clone())
        );

        // Full conversation sums u1 (100k) + u1_retry (10k) + u2 (51k) without duplicating u1_gen_dup.
        assert_eq!(
            read_antigravity_conversation_token_usage(&db_path, None, None),
            Some(RunTokenUsage {
                tokens_in: 161_000,
                cached_tokens: 143_000,
                tokens_out: 900,
                reasoning_tokens: 360,
            })
        );

        // Windowing isolates only the second run around ts2.
        let since: Timestamp = "2026-12-23T01:05:00Z".parse().unwrap();
        let until: Timestamp = "2026-12-23T01:15:00Z".parse().unwrap();
        assert_eq!(
            read_antigravity_conversation_token_usage(&db_path, Some(since), Some(until)),
            Some(RunTokenUsage {
                tokens_in: 51_000,
                cached_tokens: 45_000,
                tokens_out: 300,
                reasoning_tokens: 120,
            })
        );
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
            let u1 = pb_usage(100_000, 900_000, 0, 4_000, 2_000, Some("g-1"), None);
            let u2 = pb_usage(120_000, 1_080_000, 0, 6_000, 3_000, Some("g-2"), None);
            conn.execute(
                "INSERT INTO steps (idx, metadata) VALUES (0, ?1), (1, ?2)",
                (
                    pb_step_meta(ts1.timestamp() as u64, &u1, &[]),
                    pb_step_meta(ts2.timestamp() as u64, &u2, &[]),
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
            // Thread 1: two turns, both marked usageStatus: unavailable (the real 75% worker gap).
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

            // Thread 2: mixed conversation where turn 1 had complete T3 usage and turn 2 was
            // unavailable -> reading the conversation DB replaces (not adds to) turn 1, plus a
            // separate non-Antigravity turn is still added.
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
    fn read_session_transcript_token_usage_parses_claude_codex_and_handles_missing() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            read_session_transcript_token_usage(&dir.path().join("nope.jsonl")),
            None
        );

        // Claude Code JSONL with duplicate streaming chunks for msg_1 plus msg_2.
        let claude = dir.path().join("claude.jsonl");
        std::fs::write(
            &claude,
            concat!(
                "corrupt line\n",
                r#"{"message":{"id":"msg_1","usage":{"input_tokens":100,"cache_creation_input_tokens":500,"cache_read_input_tokens":2000,"output_tokens":50}}}"#, "\n",
                r#"{"message":{"id":"msg_1","usage":{"input_tokens":100,"cache_creation_input_tokens":500,"cache_read_input_tokens":2000,"output_tokens":120}}}"#, "\n",
                r#"{"message":{"id":"msg_2","usage":{"input_tokens":200,"cache_creation_input_tokens":0,"cache_read_input_tokens":3000,"output_tokens":80}}}"#, "\n",
            ),
        )
        .unwrap();
        assert_eq!(
            read_session_transcript_token_usage(&claude),
            Some(RunTokenUsage {
                tokens_in: 5_800,
                cached_tokens: 5_000,
                tokens_out: 200,
                reasoning_tokens: 0,
            })
        );

        // Codex JSONL cumulative `token_count` events.
        let codex = dir.path().join("codex.jsonl");
        std::fs::write(
            &codex,
            concat!(
                r#"{"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":12000,"cached_input_tokens":8000,"output_tokens":400,"reasoning_output_tokens":150}}}}"#, "\n",
                r#"{"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":25000,"cached_input_tokens":18000,"output_tokens":900,"reasoning_output_tokens":320}}}}"#, "\n",
            ),
        )
        .unwrap();
        assert_eq!(
            read_session_transcript_token_usage(&codex),
            Some(RunTokenUsage {
                tokens_in: 25_000,
                cached_tokens: 18_000,
                tokens_out: 900,
                reasoning_tokens: 320,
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
            // Bound scheduled thread (fresh_session / continue) and a pending_outcome thread.
            conn.execute(
                "INSERT INTO scheduled_tasks VALUES ('sched-bound', 'thr-bound', 'thr-pending')",
                [],
            )
            .unwrap();
            // New-thread scheduled run (like daily fork sync), URL-encoded item id + scheduledTaskId.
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
            // Ordinary interactive thread.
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
            // Subagent child whose lineage.rootThreadId is the scheduled new-thread run.
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-subagent-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-new-sync\",\"parentThreadId\":\"thr-new-sync\"}}'
                )",
                [],
            )
            .unwrap();
            // Delegated child (matching T3 Code's schema: lineage.rootThreadId is self,
            // parent is in delegatedFrom.threadId).
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-delegate-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-delegate-of-sync\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-new-sync\"}}'
                )",
                [],
            )
            .unwrap();
            // Grandchild delegated from the delegated child.
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-grandchild-of-sync',
                    '{\"lineage\":{\"rootThreadId\":\"thr-grandchild-of-sync\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-delegate-of-sync\"}}'
                )",
                [],
            )
            .unwrap();
            // Delegated child of an interactive thread.
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (
                    'thr-child-of-interactive',
                    '{\"lineage\":{\"rootThreadId\":\"thr-child-of-interactive\",\"parentThreadId\":null},\"delegatedFrom\":{\"threadId\":\"thr-interactive\"}}'
                )",
                [],
            )
            .unwrap();
            // Cycle guard: two non-scheduled threads pointing at each other must terminate.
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
