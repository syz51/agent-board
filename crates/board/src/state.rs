//! Small JSON files in `$BOARD_HOME/state` and `$BOARD_HOME/cache`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::Result;
use board_proto::{AgentId, BoardSlug, DeviceName, Overlap, Runtime, Snapshot, Timestamp};
use chrono::TimeDelta;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::config::{Home, write_atomic};

/// What the hooks remember about one agent between invocations.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentLocal {
    /// Event sequence of the last snapshot or delta injected.
    pub seq: Option<i64>,
    /// Last heartbeat and alert check from `PostToolUse`.
    pub last_heartbeat: Option<Timestamp>,
    /// Last successful `UserPromptSubmit` / `PreInvocation` delta snapshot fetch on
    /// Antigravity, used together with `last_heartbeat` to throttle redundant mid-turn
    /// `PreInvocation` RPCs within `HEARTBEAT_EVERY`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_delta_at: Option<Timestamp>,
    /// Set when `Stop` transitions the agent to `Idle` and cleared only after a `Running`
    /// state update or registration succeeds on the server, so mid-turn `PreInvocation`
    /// throttling never leaves a resumed turn stuck `Idle` on the server.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped_idle: bool,
    /// When the current turn started (`UserPromptSubmit`).
    pub turn_started: Option<Timestamp>,
    /// When the current interactive session started (`SessionStart`), used to bound
    /// read-only T3 provider-turn token lookups so resumed threads do not double-count
    /// turns from earlier closed runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_started_at: Option<Timestamp>,
    /// What the last handoff reminder (`PostToolUse`) was for: the change it reported (or the turn,
    /// against a server that does not date changes), so each is reminded about once.
    pub reminded_for: Option<Timestamp>,
    /// Set while the server is unreachable and the cached snapshot was already injected.
    pub offline_notified: bool,
    /// The last snapshot said a paused board holds the agent (`Snapshot::held_by`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub held: bool,
    /// Board slugs holding the agent on the latest snapshot (excluding coordinator
    /// stand-downs, i.e. `paused_boards(snap)`). Matched against live paused boards by
    /// `hook/launch.rs` so usage or stand-down holds on active boards never trigger a
    /// refusal for an unrelated paused board.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_by: Vec<BoardSlug>,
    /// When the latest board that holds the agent was paused (`Snapshot::held_since`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_since: Option<Timestamp>,
    /// The server's time of the current turn's prompt snapshot, to compare with
    /// `held_since` on one clock. Cleared at each prompt and when the turn ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_seen_at: Option<Timestamp>,
    /// Local wall-clock time of the most recent hook activity in the current turn (refreshed
    /// on fresh and mid-turn `UserPromptSubmit`/`PreInvocation` and parent `PostToolUse`,
    /// cleared on `Stop` and fresh `SessionStart`), so long turns (>15 min) or offline turn
    /// starts still recognize mid-turn `invoke_subagent` starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_active_at: Option<Timestamp>,
    /// The current turn began held: its prompt's snapshot told the agent. Used to decide a
    /// halt only without `held_since` and `turn_seen_at`. Cleared as `turn_seen_at` is.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hold_told: bool,
    /// Overlap alerts shown after tool calls, newest last: see [`AgentLocal::first_sight`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlaps_shown: Vec<ShownOverlap>,
    /// Last heartbeat from a subagent's `PostToolUse`, apart from the agent's own
    /// (`last_heartbeat`), so a subagent the hold lets work on never takes the heartbeat
    /// that halts the agent's own held turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_heartbeat: Option<Timestamp>,
    /// Event sequence of the last alerts a subagent's `PostToolUse` fetched: the subagents'
    /// cursor, apart from the agent's own (`seq`), so the alerts a subagent's tool call
    /// fetched still reach the agent. A subagent asks from the later of the two.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_seq: Option<i64>,
    /// Mid-turn context queued by `PostToolUse` for runtimes whose `PostToolUse` hook cannot
    /// inject context directly (Antigravity): flushed on the next `UserPromptSubmit` /
    /// `PreInvocation` hook.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_context: Vec<String>,
    /// Halt reason queued by `PostToolUse` for runtimes whose `PostToolUse` hook cannot stop
    /// a turn directly (Antigravity): enforced on the next `PreToolUse` (`decision: "deny"`)
    /// and `UserPromptSubmit` / `PreInvocation` (`terminationBehavior: "terminate"`).
    /// Cleared at turn boundaries ([`AgentLocal::end_turn_hold`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_halt: Option<String>,
    /// One-step closing window active before a mid-turn hook halt ends the turn
    /// (`agent-board-619`). While set, `PreToolUse` allows only `handoff_set`, `task_note`,
    /// and `task_add` and refuses every other tool; cleared at turn boundaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closing_step: Option<ClosingStep>,
    /// Active primary Antigravity `conversationId` recorded at `SessionStart`, used to
    /// distinguish mid-turn `invoke_subagent` conversations sharing the parent's `T3CODE_THREAD_ID`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub antigravity_session_id: Option<String>,
    /// Primary Antigravity `conversationId` last confirmed on the server via `POST /v1/agents`
    /// (`native_ids.antigravity_session`), tracked separately from `antigravity_session_id` so
    /// an offline, halted, or failed takeover keeps retrying registration without breaking
    /// mid-turn or subagent heuristics during the turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_antigravity_session_id: Option<String>,
    /// When the primary Antigravity session last finished an `invoke_subagent` tool call,
    /// so a delayed subagent `SessionStart` arriving shortly after `Stop` (when `turn_seen_at`
    /// is already cleared and `PostToolUse` omitted `tool_response`) is still treated as a
    /// subagent rather than a primary session takeover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_subagent_launch_at: Option<Timestamp>,
    /// Antigravity `step_index` values of `t3_thread_launch` / `create_threads` tool calls
    /// whose result had not flushed to `transcript.jsonl` yet when `PostToolUse` ran, scoped
    /// to the recording Antigravity `session_id` so a following parent hook in the same
    /// session can still record `$BOARD_HOME/state/launched-threads/<child>.json` without
    /// ever flushing stale steps against a new session's transcript.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_pending_launch_steps"
    )]
    pub pending_launch_steps: Vec<PendingLaunchStep>,
    /// Pause-comparison anchor preserved across `Stop` (`turn_seen_at` / `hold_told`) so a
    /// background command's `PostToolUse` heartbeat arriving after Antigravity's pre-wait
    /// `Stop` still knows when this turn began and whether it was already told of a hold.
    /// Cleared on every new prompt and `SessionStart` ([`AgentLocal::end_turn_hold`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_seen_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last_turn_hold_told: bool,
    /// Cached positive result of checking T3 Code's `statev2.sqlite` for whether this
    /// thread (or an ancestor thread) belongs to a T3 scheduled task, which is exempt from
    /// board pause and usage-reserve holds.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scheduled_thread: bool,
    /// Whether hooks have registered this agent with the server, so non-`SessionStart`
    /// hooks register proactively before posting state, fetching a snapshot, or reporting
    /// file touches instead of triggering a server-logged `404 not_found`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub registered: bool,
}

/// An unflushed Antigravity `t3_thread_launch` / `create_threads` transcript step queued
/// for retry on a following parent hook in the same Antigravity session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingLaunchStep {
    pub session_id: String,
    pub step_idx: u64,
}

fn deserialize_pending_launch_steps<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<PendingLaunchStep>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Entry {
        Scoped(PendingLaunchStep),
        Legacy(#[allow(dead_code)] u64),
    }

    let entries = Vec::<Entry>::deserialize(deserializer)?;
    Ok(entries
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::Scoped(step) if !step.session_id.is_empty() => Some(step),
            Entry::Scoped(_) | Entry::Legacy(_) => None,
        })
        .collect())
}

/// One-step closing window before a mid-turn hook halt ends the turn (`agent-board-619`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosingStep {
    /// Human-readable cause of the hold (e.g. `factory paused`).
    pub cause: String,
    /// Halt reason shown when the closing step finishes and the turn stops.
    pub halt_reason: String,
    /// When the hold that triggered this closing step started (`held_since`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_since: Option<Timestamp>,
    /// Paused board slugs that triggered this hold (empty for stand-down/usage-only holds).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub boards: Vec<BoardSlug>,
    /// Whether the closing-step hold message has been delivered to the model.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prompt_delivered: bool,
    /// Whether at least one closing-step board write tool has passed `PreToolUse`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub used: bool,
    /// Whether the server stop record has already been sent for this halt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stop_recorded: bool,
}

/// An overlap alert the hooks showed: a peer's lease or edit of a path in a repo, as of `at`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShownOverlap {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    pub path: String,
    pub agent: AgentId,
    pub via: String,
    /// The peer's lease or edit time the alert reported.
    pub at: Timestamp,
    pub shown_at: Timestamp,
}

/// An overlap alert repeats at most this often for one path, peer and kind.
pub const OVERLAP_REPEAT: TimeDelta = TimeDelta::hours(1);
/// Shown alerts are remembered this long, and at most this many.
const OVERLAP_MEMORY: TimeDelta = TimeDelta::days(1);
const OVERLAPS_KEPT: usize = 200;
/// Maximum queued `PostToolUse` context messages retained before a `PreInvocation` flush.
const PENDING_CONTEXT_MAX: usize = 20;

impl AgentLocal {
    /// Forgets what the current turn knew of the hold: its prompt's time, whether the
    /// prompt showed the hold, any post-`Stop` background anchor, and any pending
    /// Antigravity halt. For a new prompt, a new session, or a halted notification.
    pub fn end_turn_hold(&mut self) {
        self.turn_seen_at = None;
        self.turn_active_at = None;
        self.hold_told = false;
        self.last_turn_seen_at = None;
        self.last_turn_hold_told = false;
        self.pending_halt = None;
        self.closing_step = None;
    }

    /// Ends the active turn at `Stop`, clearing `turn_seen_at`, `hold_told`, and
    /// `pending_halt` so the next prompt starts clean, while preserving the turn's
    /// pause-comparison anchor for background tool `PostToolUse` heartbeats (and any
    /// resumed mid-turn `PreInvocation`) that arrive after Antigravity's pre-wait `Stop`.
    pub fn stop_turn_hold(&mut self) {
        if self.turn_seen_at.is_some() || self.hold_told {
            self.last_turn_seen_at = self.turn_seen_at;
            self.last_turn_hold_told = self.hold_told;
        }
        self.turn_seen_at = None;
        self.turn_active_at = None;
        self.hold_told = false;
        self.pending_halt = None;
        self.closing_step = None;
    }

    /// Queues mid-turn context for delivery on the next `UserPromptSubmit` / `PreInvocation`
    /// hook, skipping empty or already-queued entries and bounding the queue.
    pub fn queue_context(&mut self, text: String) {
        if text.is_empty()
            || self
                .pending_context
                .iter()
                .any(|existing| existing == &text)
        {
            return;
        }
        self.pending_context.push(text);
        let excess = self
            .pending_context
            .len()
            .saturating_sub(PENDING_CONTEXT_MAX);
        self.pending_context.drain(..excess);
    }

    /// Drains all queued mid-turn context messages so they are delivered once.
    pub fn take_pending_context(&mut self) -> Vec<String> {
        std::mem::take(&mut self.pending_context)
    }

    /// The agent is held, as of the last heartbeat, by a pause that came after its turn
    /// began, both as the server dates them: the heartbeat halts the turn. A turn begun
    /// while the board was already paused goes on, also once it claims the board's work
    /// mid-turn. Without either time (an older server, a prompt the server did not
    /// answer, a turn with no prompt), a turn not told of the hold at its prompt is halted.
    pub fn halted(&self) -> bool {
        if !self.held {
            return false;
        }
        let seen = self.turn_seen_at.or(self.last_turn_seen_at);
        let told = self.hold_told || self.last_turn_hold_told;
        match (self.held_since, seen) {
            (Some(paused), Some(turn)) => paused > turn,
            _ => !told,
        }
    }

    /// What the hold judges a foreground subagent by: the current turn, which runs it.
    pub fn turn_launch(&self) -> Launched {
        Launched {
            turn_seen_at: self.turn_seen_at.or(self.last_turn_seen_at),
        }
    }

    /// Whether to show `overlap` in `repo` now, recording it when so. The same repo, path,
    /// peer and kind show once an hour at most, and after that only for a newer lease or edit
    /// than the one shown, so an agent re-reads a file once per peer change instead of on
    /// every call.
    pub fn first_sight(&mut self, repo: &str, overlap: &Overlap, now: Timestamp) -> bool {
        self.overlaps_shown
            .retain(|s| now - s.shown_at < OVERLAP_MEMORY);
        let same = |s: &ShownOverlap| {
            s.repo.as_deref() == Some(repo)
                && s.path == overlap.path
                && s.agent == overlap.agent
                && s.via == overlap.via
        };
        if let Some(shown) = self.overlaps_shown.iter().find(|s| same(s))
            && (now - shown.shown_at < OVERLAP_REPEAT || overlap.at <= shown.at)
        {
            return false;
        }
        self.overlaps_shown.retain(|s| !same(s));
        self.overlaps_shown.push(ShownOverlap {
            repo: Some(repo.to_owned()),
            path: overlap.path.clone(),
            agent: overlap.agent.clone(),
            via: overlap.via.clone(),
            at: overlap.at,
            shown_at: now,
        });
        let excess = self.overlaps_shown.len().saturating_sub(OVERLAPS_KEPT);
        self.overlaps_shown.drain(..excess);
        true
    }
}

/// A file-system-safe name for an agent id.
pub fn file_stem(agent: &AgentId) -> String {
    safe_stem(agent.as_str())
}

fn safe_stem(text: &str) -> String {
    text.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b == b'-' || b == b'.' {
                (b as char).to_string()
            } else {
                format!("_{b:02x}")
            }
        })
        .collect()
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    write_atomic(path, &serde_json::to_vec(value)?)
}

fn agent_state_path(home: &Home, agent: &AgentId) -> PathBuf {
    home.state_dir().join(format!("{}.json", file_stem(agent)))
}

fn cache_path(home: &Home, agent: &AgentId) -> PathBuf {
    home.cache_dir().join(format!("{}.json", file_stem(agent)))
}

/// The agent's hook state; missing or unreadable state starts fresh.
pub fn load_agent(home: &Home, agent: &AgentId) -> AgentLocal {
    read_json(&agent_state_path(home, agent)).unwrap_or_default()
}

pub fn save_agent(home: &Home, agent: &AgentId, state: &AgentLocal) -> Result<()> {
    write_json(&agent_state_path(home, agent), state)
}

/// The last full snapshot fetched for the agent.
pub fn load_cached_snapshot(home: &Home, agent: &AgentId) -> Option<Snapshot> {
    read_json(&cache_path(home, agent))
}

pub fn save_cached_snapshot(home: &Home, agent: &AgentId, snapshot: &Snapshot) -> Result<()> {
    write_json(&cache_path(home, agent), snapshot)
}

fn system_time_parts(time: std::time::SystemTime) -> (i64, u32) {
    match time.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => (
            i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
            d.subsec_nanos(),
        ),
        Err(err) => {
            let d = err.duration();
            let secs = i64::try_from(d.as_secs()).unwrap_or(i64::MAX);
            if d.subsec_nanos() == 0 {
                (-secs, 0)
            } else {
                (-secs - 1, 1_000_000_000 - d.subsec_nanos())
            }
        }
    }
}

/// Stat fingerprint of one SQLite database file (`daemon.db` or `daemon.db-wal`), used to
/// detect writes, checkpoints, truncations, and replacements without opening the database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStatStamp {
    pub len: u64,
    pub modified_secs: i64,
    pub modified_nanos: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ino: Option<u64>,
}

impl FileStatStamp {
    /// Builds a stat fingerprint from filesystem metadata; returns `None` if `mtime` is
    /// unavailable on this platform.
    pub fn from_metadata(meta: &std::fs::Metadata) -> Option<Self> {
        let modified = meta.modified().ok()?;
        let (modified_secs, modified_nanos) = system_time_parts(modified);
        #[cfg(unix)]
        let ino = {
            use std::os::unix::fs::MetadataExt as _;
            Some(meta.ino())
        };
        #[cfg(not(unix))]
        let ino = None;
        Some(Self {
            len: meta.len(),
            modified_secs,
            modified_nanos,
            ino,
        })
    }
}

/// WAL-aware fingerprint of `$BOARD_HOME/state/daemon.db`, its `-wal` sidecar, and the
/// committed SQLite `WalIndexHdr` from `-shm` when `-wal` is non-empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonDbStamp {
    pub db: FileStatStamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal: Option<FileStatStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shm_hdr: Option<String>,
}

/// Cached snapshot of active managed identifiers from `$BOARD_HOME/state/daemon.db`
/// (`local_runs` active `session_id` + `previous_session_ids` aliases, and managed
/// `resource_ledger.agent_id`), keyed by [`DaemonDbStamp`] and a bounded TTL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedRunsCache {
    pub stamp: DaemonDbStamp,
    pub checked_at: Timestamp,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub local_run_sessions: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub managed_ledger_agents: BTreeSet<String>,
}

impl ManagedRunsCache {
    /// True when this cached snapshot still matches `stamp` and has not exceeded `ttl`
    /// (also returning `false` on backward clock jumps).
    pub fn is_fresh(&self, stamp: &DaemonDbStamp, now: Timestamp, ttl: TimeDelta) -> bool {
        self.stamp == *stamp && now >= self.checked_at && now - self.checked_at < ttl
    }

    /// True when `agent` matches an active managed `local_runs` session/alias or a managed
    /// `resource_ledger` entry in this snapshot.
    pub fn is_managed(&self, agent: &AgentId) -> bool {
        let full = agent.as_str();
        let native = agent.native();
        self.local_run_sessions.contains(full)
            || self.local_run_sessions.contains(native)
            || self.managed_ledger_agents.contains(full)
    }
}

fn managed_runs_cache_path(home: &Home) -> PathBuf {
    home.cache_dir().join("managed-runs.json")
}

/// Loads the cached snapshot of active managed runs from `$BOARD_HOME/cache/managed-runs.json`.
pub fn load_managed_runs_cache(home: &Home) -> Option<ManagedRunsCache> {
    read_json(&managed_runs_cache_path(home))
}

/// Saves the cached snapshot of active managed runs atomically to
/// `$BOARD_HOME/cache/managed-runs.json`.
pub fn save_managed_runs_cache(home: &Home, cache: &ManagedRunsCache) -> Result<()> {
    write_json(&managed_runs_cache_path(home), cache)
}

/// Cached provenance of an Antigravity conversation once its first non-`SYSTEM_SDK`
/// transcript entry has been classified (`USER_INPUT` vs inter-agent `SYSTEM_MESSAGE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AntigravityTranscriptProvenance {
    /// Started by a `USER_INPUT` step (primary conversation).
    Primary,
    /// Started by an inter-agent `SYSTEM` `SYSTEM_MESSAGE` (`[Message] ... sender=<id>`).
    Subagent,
}

/// What the hooks decided once per runtime session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionLocal {
    /// The session runs inside another agent session, so it does not take the T3 thread
    /// id it inherited (`identity::is_nested`).
    pub nested: bool,
    /// True when this session cache file was created before `nested_session()` ran (e.g.
    /// to cache Antigravity subagent provenance), so a later `nested_session()` call still
    /// runs `nested_here()` instead of trusting the default `nested: false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nested_unknown: bool,
    /// Marked when a standalone Antigravity conversation was classified as an implicit
    /// subagent via the parent's `antigravity-pids/<pid>.json` record so subsequent
    /// `PostToolUse`/`Stop`/`SessionEnd`/mid-turn hooks stay silent without re-scanning `ps`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub antigravity_subagent: bool,
    /// Cached Antigravity transcript provenance (`Primary` vs `Subagent`) once step 0 has
    /// been classified, so subsequent `PostToolUse`, `PreInvocation`, and `Stop` hooks do
    /// not re-open/re-read `transcript.jsonl`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub antigravity_transcript: Option<AntigravityTranscriptProvenance>,
    /// The T3 thread that delegated this session's thread, once T3 or local launch state named it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_parent: Option<String>,
    /// The T3 thread id `t3_parent` was registered for when recorded before T3 answered for
    /// `t3_thread` (e.g., from local `launched-threads/` state while `t3 thread show` was slow).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_parent_thread: Option<String>,
    /// The T3 thread the facts below were read for; they hold only for that thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_thread: Option<String>,
    /// The thread's title as T3 last gave it and the hook registered it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_title: Option<String>,
    /// The thread's `https://` link in the T3 app.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_link: Option<String>,
    /// When a `Stop` last asked T3 for the thread's title; `None` before the session's
    /// first `Stop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_checked_at: Option<Timestamp>,
    /// When T3 gave the registered thread facts above, so a background read that asked
    /// before then is older news.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_facts_at: Option<Timestamp>,
    /// When a hook last started a background read of the thread ([`ThreadRead`]), because
    /// T3 answered too slowly for the hook itself; `None` before the session's first one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_read_at: Option<Timestamp>,
}

/// What a background read found of a session's T3 thread, kept until a hook registered it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRead {
    /// The thread read; the facts hold only for it.
    pub thread: String,
    /// When the read asked T3.
    pub at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Whether `parent` came from `delegatedFrom.threadId` rather than `parentThreadId`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delegated_from: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

/// The runtime as its state file names and `board hook --runtime` spell it.
pub fn runtime_name(runtime: Runtime) -> &'static str {
    runtime.as_str()
}

fn session_path(home: &Home, runtime: Runtime, session: &str) -> PathBuf {
    home.state_dir().join("sessions").join(format!(
        "{}-{}.json",
        runtime_name(runtime),
        safe_stem(session)
    ))
}

fn thread_read_path(home: &Home, runtime: Runtime, session: &str) -> PathBuf {
    home.state_dir().join("thread-reads").join(format!(
        "{}-{}.json",
        runtime_name(runtime),
        safe_stem(session)
    ))
}

/// The session's finished background read, until a hook registered it.
pub fn load_thread_read(home: &Home, runtime: Runtime, session: &str) -> Option<ThreadRead> {
    read_json(&thread_read_path(home, runtime, session))
}

pub fn save_thread_read(
    home: &Home,
    runtime: Runtime,
    session: &str,
    read: &ThreadRead,
) -> Result<()> {
    write_json(&thread_read_path(home, runtime, session), read)
}

/// Forgets the session's background read; a missing file is fine.
pub fn remove_thread_read(home: &Home, runtime: Runtime, session: &str) -> Result<()> {
    remove_if_exists(&thread_read_path(home, runtime, session))
}

/// The session's cached decisions; `None` when none were saved.
pub fn load_session(home: &Home, runtime: Runtime, session: &str) -> Option<SessionLocal> {
    read_json(&session_path(home, runtime, session))
}

pub fn save_session(
    home: &Home,
    runtime: Runtime,
    session: &str,
    state: &SessionLocal,
) -> Result<()> {
    write_json(&session_path(home, runtime, session), state)
}

/// Forgets an ended session, its background read included; a missing file is fine. Both
/// are tried; the first failure is returned.
pub fn remove_session(home: &Home, runtime: Runtime, session: &str) -> Result<()> {
    let cache = remove_if_exists(&session_path(home, runtime, session));
    let read = remove_thread_read(home, runtime, session);
    cache.and(read)
}

/// Removes a file; a missing one is fine.
fn remove_if_exists(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}

/// Removes the cached decisions and background reads of sessions not written for `age`:
/// sessions that ended without a SessionEnd hook. A session that comes back decides again.
pub fn prune_sessions(home: &Home, age: std::time::Duration) -> Result<()> {
    let caches = prune_dir(&home.state_dir().join("sessions"), age);
    let reads = prune_dir(&home.state_dir().join("thread-reads"), age);
    caches.and(reads)
}

fn tool_start_path(home: &Home, runtime: Runtime, tool_use: &str) -> PathBuf {
    home.state_dir().join("tool-starts").join(format!(
        "{}-{}.json",
        runtime_name(runtime),
        safe_stem(tool_use)
    ))
}

/// Keeps the record of a launch the device limit refused, as `refused-launches/<name>.json`
/// in the state directory, and gives its path. These records are the trail of what an
/// agent asked for and did not get, so nothing prunes them.
pub fn save_refused_launch<T: Serialize>(home: &Home, name: &str, record: &T) -> Result<PathBuf> {
    let path = home
        .state_dir()
        .join("refused-launches")
        .join(format!("{}.json", safe_stem(name)));
    write_json(&path, record)?;
    Ok(path)
}

/// Records that the launch kept as `name` was refused again: adds `refusal` (its time and
/// cause) to the record's `again` list and gives the record's path. `None` when no such
/// record is kept, so the caller keeps the call first. One call that an agent repeats so
/// leaves one record with every refusal, not a copy of the call per attempt.
pub fn repeat_refused_launch<T: Serialize>(
    home: &Home,
    name: &str,
    refusal: &T,
) -> Result<Option<PathBuf>> {
    let path = home
        .state_dir()
        .join("refused-launches")
        .join(format!("{}.json", safe_stem(name)));
    let Some(mut record) = read_json::<serde_json::Value>(&path) else {
        return Ok(None);
    };
    let Some(fields) = record.as_object_mut() else {
        return Ok(None);
    };
    let again = fields
        .entry("again")
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    if let Some(again) = again.as_array_mut() {
        again.push(serde_json::to_value(refusal)?);
    }
    write_json(&path, &record)?;
    Ok(Some(path))
}

/// Adds `record` as one line to `device-holds.jsonl` in the state directory: the trail of
/// the tasks and judges the device limit held. Nothing prunes it.
pub fn append_hold<T: Serialize>(home: &Home, record: &T) -> Result<()> {
    append_line(home, "device-holds.jsonl", record).map(drop)
}

/// Adds `record` as one line to `unchecked-launches.jsonl` in the state directory, and
/// gives its path: the trail of the launches that ran while T3 could not count the
/// device's turns. Nothing prunes it.
pub fn append_unchecked_launch<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "unchecked-launches.jsonl", record)
}

/// Adds `record` as one line to `worktree-events.jsonl` in the state directory, and gives
/// its path: the trail of daemon-managed git worktree cleanups and dirty-worktree skips.
/// Nothing prunes it.
pub fn append_worktree_event<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "worktree-events.jsonl", record)
}

/// Adds `record` as one line to `runner-cancels.jsonl` in the state directory, and gives
/// its path: the trail of `Runner::cancel` requests and outcomes. Nothing prunes it.
pub fn append_runner_cancel<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "runner-cancels.jsonl", record)
}

/// Adds `record` as one line to `acp-fallbacks.jsonl` in the state directory, and gives its
/// path: the Trail Rule record when `AcpRunner` falls back (for example when `session/load`
/// is unsupported by the official binary and a fresh session is created). Nothing prunes it.
pub fn append_acp_fallback<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "acp-fallbacks.jsonl", record)
}

/// Adds `record` as one line to `acp-dropped-prompts.jsonl` in the state directory, and gives
/// its path: the Trail Rule record when queued ACP prompts cannot be delivered (cancellation,
/// RPC error, timeout, or process exit). Nothing prunes it.
pub fn append_acp_drop<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "acp-dropped-prompts.jsonl", record)
}

/// Adds `record` as one line to `acp-process-mismatches.jsonl` in the state directory, and gives
/// its path: the Trail Rule record when a persisted ACP PGID fails boot-session or live-process
/// identity verification and signaling is refused. Nothing prunes it.
pub fn append_acp_process_mismatch<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "acp-process-mismatches.jsonl", record)
}

/// Path to the local raw JSONL transcript for `run_id` under
/// `$BOARD_HOME/state/transcripts/<run-id>.jsonl`.
pub fn transcript_path(home: &Home, run_id: &str) -> PathBuf {
    let stem = safe_run_stem(run_id);
    home.state_dir()
        .join("transcripts")
        .join(format!("{stem}.jsonl"))
}

/// Appends one JSON record line to `$BOARD_HOME/state/transcripts/<run-id>.jsonl`.
pub fn append_transcript_line<T: Serialize>(
    home: &Home,
    run_id: &str,
    record: &T,
) -> Result<PathBuf> {
    use std::io::Write as _;
    let path = transcript_path(home, run_id);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)?
        .write_all(&line)?;
    Ok(path)
}

fn safe_run_stem(run_id: &str) -> String {
    if !run_id.is_empty()
        && run_id != "."
        && run_id != ".."
        && run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return run_id.to_owned();
    }
    let encoded = safe_stem(run_id);
    if encoded.is_empty() || encoded == "." || encoded == ".." {
        "run".to_owned()
    } else {
        encoded
    }
}

/// Adds `record` as one line to `daemon-drops.jsonl` in the state directory, and gives its
/// path: the Trail Rule record of every wake-up, owed step, worker, judge, event, refusal,
/// give-back or usage hold that the device daemon dropped, held, or gave back. Nothing
/// prunes it.
pub fn append_daemon_drop<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "daemon-drops.jsonl", record)
}

/// Adds `record` as one line to `halted-notifications.jsonl` in the state directory, and
/// gives its path: the Trail Rule record of every automatic T3 notification turn a
/// `UserPromptSubmit` hook halted while a paused board or usage reserve held the agent.
/// Nothing prunes it.
pub fn append_halted_notification<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "halted-notifications.jsonl", record)
}

/// Adds `record` as one line to `relay-refusals.jsonl` in the state directory, and gives
/// its path: the Trail Rule record of any hook request the local relay refused that could
/// not be delivered directly to the server. Nothing prunes it.
pub fn append_relay_refusal<T: Serialize>(home: &Home, record: &T) -> Result<PathBuf> {
    append_line(home, "relay-refusals.jsonl", record)
}

/// Whether `unchecked-launches.jsonl` has a launch of `session` at or after `since`.
pub fn unchecked_launch_since(home: &Home, session: &str, since: Timestamp) -> bool {
    let path = home.state_dir().join("unchecked-launches.jsonl");
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    text.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .any(|record| {
            record["session"].as_str() == Some(session)
                && serde_json::from_value::<Timestamp>(record["at"].clone())
                    .is_ok_and(|at| at >= since)
        })
}

fn append_line<T: Serialize>(home: &Home, file: &str, record: &T) -> Result<PathBuf> {
    use std::io::Write as _;
    let dir = home.state_dir();
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(file);
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)?
        .write_all(&line)?;
    Ok(path)
}

/// When a shell tool call started, from its `PreToolUse` hook.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolStart {
    pub at: Timestamp,
    /// The git directory of the call's work tree then, so `head` is compared with the same
    /// work tree after the call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_dir: Option<PathBuf>,
    /// The commit checked out in the call's work tree then; `None` outside a repo, before
    /// the first commit, or when `git` did not answer in time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
}

/// Records when the tool call `tool_use` started. One file per call, so parallel calls
/// never write the same file.
pub fn save_tool_start(
    home: &Home,
    runtime: Runtime,
    tool_use: &str,
    start: &ToolStart,
) -> Result<()> {
    write_json(&tool_start_path(home, runtime, tool_use), start)
}

/// When the tool call `tool_use` started, forgetting it; `None` when no `PreToolUse` hook
/// recorded it.
pub fn take_tool_start(home: &Home, runtime: Runtime, tool_use: &str) -> Result<Option<ToolStart>> {
    let path = tool_start_path(home, runtime, tool_use);
    let start = read_json::<ToolStart>(&path);
    remove_if_exists(&path)?;
    Ok(start)
}

/// Removes start marks of tool calls that never reached `PostToolUse` (failed or
/// interrupted) after `age`.
pub fn prune_tool_starts(home: &Home, age: std::time::Duration) -> Result<()> {
    prune_dir(&home.state_dir().join("tool-starts"), age)
}

/// A subagent the agent launched in the background (Claude Code's `Agent` tool), which
/// outlives the launching turn and so what the agent's state knows of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Launched {
    /// The server's time of the launching turn's prompt snapshot (`AgentLocal::turn_seen_at`).
    pub turn_seen_at: Option<Timestamp>,
}

impl Launched {
    /// Whether a hold paused at `held_since` lets the subagent work on: the pause came
    /// before its launching turn began, so that turn's prompt showed the hold and the turn
    /// went on, which the hold allows only for the user's own request. Without either time
    /// it is held, since the turn's prompt may predate a later pause.
    pub fn passes(&self, held_since: Option<Timestamp>) -> bool {
        matches!((held_since, self.turn_seen_at), (Some(paused), Some(turn)) if paused <= turn)
    }
}

fn launched_path(home: &Home, agent: &AgentId, subagent: &str) -> PathBuf {
    home.state_dir().join("subagents").join(format!(
        "{}.{}.json",
        file_stem(agent),
        safe_stem(subagent)
    ))
}

/// Records subagent `subagent` of `agent`, in a file of its own: parallel launches each
/// run a hook, and the agent's state file is written whole by every hook.
pub fn save_launched(
    home: &Home,
    agent: &AgentId,
    subagent: &str,
    launched: &Launched,
) -> Result<()> {
    write_json(&launched_path(home, agent, subagent), launched)
}

/// The record of subagent `subagent`; `None` for a foreground subagent, never recorded.
pub fn load_launched(home: &Home, agent: &AgentId, subagent: &str) -> Option<Launched> {
    read_json(&launched_path(home, agent, subagent))
}

/// Removes records of subagents launched more than `age` ago.
pub fn prune_launched(home: &Home, age: std::time::Duration) -> Result<()> {
    prune_dir(&home.state_dir().join("subagents"), age)
}

/// Parent linkage saved locally when an agent launches a top-level child session/thread
/// via `t3_thread_launch`, `create_threads`, or `host_session_launch` (local launches carry
/// neither `parentThreadId` nor `delegatedFrom` in `t3 thread show`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchedThread {
    /// The launching parent's native session/thread id (legacy `t3_parent` value).
    pub parent: String,
    /// Full canonical parent `AgentId` (`<source>:<native id>`) when recorded by
    /// harness-agnostic launchers such as `host_session_launch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent: Option<AgentId>,
    /// When the parent launched the child thread.
    pub at: Timestamp,
}

fn launched_thread_path(home: &Home, child: &str) -> PathBuf {
    let stem = safe_stem(child);
    let name = if stem.len() <= 180 {
        stem
    } else {
        let digest = Sha256::digest(child.as_bytes());
        let mut hex = String::with_capacity(2 + digest.len() * 2);
        hex.push_str("h-");
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{byte:02x}");
        }
        hex
    };
    home.state_dir()
        .join("launched-threads")
        .join(format!("{name}.json"))
}

/// Records the launching parent of a locally launched T3 child thread.
pub fn save_launched_thread(home: &Home, child: &str, launched: &LaunchedThread) -> Result<()> {
    write_json(&launched_thread_path(home, child), launched)
}

/// The local launch record for `child`, if a parent on this device launched it.
pub fn load_launched_thread(home: &Home, child: &str) -> Option<LaunchedThread> {
    read_json(&launched_thread_path(home, child))
}

/// Removes local launched-thread parent records older than `age`.
pub fn prune_launched_threads(home: &Home, age: std::time::Duration) -> Result<()> {
    prune_dir(&home.state_dir().join("launched-threads"), age)
}

/// Active standalone Antigravity agent id recorded for an ancestor `agy` / `antigravity`
/// process id (`$BOARD_HOME/state/antigravity-pids/<pid>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AntigravityPidAgent {
    pub agent: AgentId,
    pub at: Timestamp,
    /// Kernel-backed identity of the ancestor `agy` process, verified by `board mcp` and
    /// `board hook` so stale files left across PID reuse or reboot fail closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<crate::process_identity::ProcessIdentity>,
}

impl AntigravityPidAgent {
    /// True when this record's persisted process identity matches the live ancestor `agy`
    /// process identity (fail closed if one side has an identity and the other lacks or
    /// mismatches it).
    pub fn matches_process(&self, live: Option<&crate::process_identity::ProcessIdentity>) -> bool {
        match (live, self.process.as_ref()) {
            (Some(live), Some(saved)) => live == saved,
            (None, None) => true,
            _ => false,
        }
    }
}

fn antigravity_pid_path(home: &Home, pid: u32) -> PathBuf {
    home.state_dir()
        .join("antigravity-pids")
        .join(format!("{pid}.json"))
}

/// Records the active standalone Antigravity agent id for an ancestor `agy`/`antigravity`
/// process id.
pub fn save_antigravity_pid_agent(
    home: &Home,
    pid: u32,
    record: &AntigravityPidAgent,
) -> Result<()> {
    write_json(&antigravity_pid_path(home, pid), record)
}

/// Loads the recorded standalone Antigravity agent id for `pid`, if present and readable.
pub fn load_antigravity_pid_agent(home: &Home, pid: u32) -> Option<AntigravityPidAgent> {
    read_json(&antigravity_pid_path(home, pid))
}

/// Lists all readable standalone Antigravity PID handoff records in
/// `$BOARD_HOME/state/antigravity-pids/`, sorted by PID.
pub fn list_antigravity_pid_agents(home: &Home) -> Vec<(u32, AntigravityPidAgent)> {
    let dir = home.state_dir().join("antigravity-pids");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(pid) = path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&p| p > 0)
        else {
            continue;
        };
        if let Some(rec) = read_json::<AntigravityPidAgent>(&path) {
            out.push((pid, rec));
        }
    }
    out.sort_by_key(|(pid, _)| *pid);
    out
}

/// Removes the PID mapping for `pid` when it still names `agent` and matches `process`;
/// a missing file, a mapping updated for a newer conversation, or one belonging to a
/// different live process is left alone.
pub fn remove_antigravity_pid_agent_if_matches(
    home: &Home,
    pid: u32,
    agent: &AgentId,
    process: Option<&crate::process_identity::ProcessIdentity>,
) -> Result<()> {
    let path = antigravity_pid_path(home, pid);
    if read_json::<AntigravityPidAgent>(&path)
        .is_some_and(|rec| &rec.agent == agent && rec.matches_process(process))
    {
        remove_if_exists(&path)?;
    }
    Ok(())
}

/// Removes ancestor Antigravity PID mappings not written for `age`.
pub fn prune_antigravity_pids(home: &Home, age: std::time::Duration) -> Result<()> {
    prune_dir(&home.state_dir().join("antigravity-pids"), age)
}

/// The file stems of agent ids begin with their source and an encoded `:` ([`file_stem`]);
/// the named state files (the daemon's, the hooks' breaker) never do.
const AGENT_STEMS: [&str; 5] = [
    "t3_3a",
    "claude_3a",
    "codex_3a",
    "opencode_3a",
    "antigravity_3a",
];

/// How long an abandoned `write_atomic` temporary file (`*.tmp<pid>` or `*.tmp<pid>.<seq>`)
/// must sit untouched before [`prune_agents`] removes it; no atomic write lasts a day.
const STALE_TMP_AGE: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

fn is_agent_state_file(name: &str) -> bool {
    name.ends_with(".json") && AGENT_STEMS.iter().any(|s| name.starts_with(s))
}

/// True for temporary filenames created by `config::write_atomic` — both the current
/// `<name>.tmp<pid>.<seq>` shape and the legacy `<name>.tmp<pid>` shape.
fn is_atomic_tmp_file(name: &str) -> bool {
    let Some((stem, suffix)) = name.rsplit_once(".tmp") else {
        return false;
    };
    if stem.is_empty() || suffix.is_empty() {
        return false;
    }
    match suffix.split_once('.') {
        Some((pid, seq)) => {
            !pid.is_empty()
                && pid.bytes().all(|b| b.is_ascii_digit())
                && !seq.is_empty()
                && seq.bytes().all(|b| b.is_ascii_digit())
        }
        None => suffix.bytes().all(|b| b.is_ascii_digit()),
    }
}

/// Removes the hook state (`state/<agent>.json`) and cached snapshots (`cache/<agent>.json`)
/// not written for `age`: agents whose sessions ended long ago. An agent that comes back
/// starts fresh, with a full snapshot. Named state files are left alone.
///
/// Also removes abandoned `write_atomic` temporary files (`*.tmp<pid>` and `*.tmp<pid>.<seq>`)
/// in `state/` and `cache/` older than [`STALE_TMP_AGE`] (one day), while keeping fresher
/// temporary files from writes in progress.
pub fn prune_agents(home: &Home, age: std::time::Duration) -> Result<()> {
    for dir in [home.state_dir(), home.cache_dir()] {
        let Some(entries) = read_dir_if_exists(&dir)? else {
            continue;
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let threshold = if is_agent_state_file(name) {
                age
            } else if is_atomic_tmp_file(name) {
                STALE_TMP_AGE
            } else {
                continue;
            };
            let is_file = match entry.file_type() {
                Ok(ft) => ft.is_file(),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            if is_file && older_than(&entry.path(), threshold)? {
                remove_if_exists(&entry.path())?;
            }
        }
    }
    Ok(())
}

/// Removes the files in `dir` not written for `age`; a missing `dir` is fine.
fn prune_dir(dir: &Path, age: std::time::Duration) -> Result<()> {
    let Some(entries) = read_dir_if_exists(dir)? else {
        return Ok(());
    };
    for entry in entries {
        let path = entry?.path();
        // `false` when another hook removed it since the listing.
        if older_than(&path, age)? {
            remove_if_exists(&path)?;
        }
    }
    Ok(())
}

/// The entries of `dir`; `None` when it does not exist.
fn read_dir_if_exists(dir: &Path) -> Result<Option<std::fs::ReadDir>> {
    match std::fs::read_dir(dir) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        entries => Ok(Some(entries?)),
    }
}

/// True when `path` was last modified more than `age` ago; false when it is gone.
#[allow(clippy::disallowed_methods)] // filesystem mtime wall-clock boundary
fn older_than(path: &Path, age: std::time::Duration) -> Result<bool> {
    let modified = match std::fs::metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        metadata => metadata?.modified()?,
    };
    Ok(std::time::SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|elapsed| elapsed > age))
}

/// Generic named state file, for the daemon and the hooks' breaker.
pub fn load_named<T: DeserializeOwned + Default>(home: &Home, name: &str) -> T {
    read_json(&home.state_dir().join(format!("{name}.json"))).unwrap_or_default()
}

/// Like [`load_named`], for state that must not vanish unnoticed: a file that exists but
/// cannot be read is copied to `<name>.json.unreadable-<time>`, recorded in
/// `$BOARD_HOME/state/daemon-drops.jsonl` naming the copy (Trail Rule), and the state
/// starts fresh.
#[allow(clippy::disallowed_methods)] // unreadable-file backup timestamp wall-clock boundary
pub fn load_named_keeping_unreadable<T: DeserializeOwned + Default>(home: &Home, name: &str) -> T {
    load_named_keeping_unreadable_at(home, name, chrono::Utc::now())
}

/// Testable implementation of [`load_named_keeping_unreadable`] using an injected `now`
/// timestamp for both the backup filename and the Trail Rule record.
pub fn load_named_keeping_unreadable_at<T: DeserializeOwned + Default>(
    home: &Home,
    name: &str,
    now: Timestamp,
) -> T {
    let path = home.state_dir().join(format!("{name}.json"));
    let raw = std::fs::read(&path);
    let bytes_len = match &raw {
        Ok(bytes) => Some(bytes.len() as u64),
        Err(_) => std::fs::metadata(&path).ok().map(|m| m.len()),
    };
    let read = raw
        .map_err(anyhow::Error::from)
        .and_then(|bytes| Ok(serde_json::from_slice(&bytes)?));
    match read {
        Ok(value) => value,
        Err(err)
            if err
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            T::default()
        }
        Err(err) => {
            let stamp = now.format("%Y%m%dT%H%M%SZ");
            let copy = path.with_extension(format!("json.unreadable-{stamp}"));
            let (copied, copy_error) = match std::fs::copy(&path, &copy) {
                Ok(_) => {
                    tracing::warn!(
                        "{}: cannot read it ({err:#}); starting fresh, with a copy in {}",
                        path.display(),
                        copy.display()
                    );
                    (Some(copy.clone()), None)
                }
                Err(copy_err) => {
                    tracing::warn!(
                        "{}: cannot read it ({err:#}) or copy it ({copy_err}); starting fresh",
                        path.display()
                    );
                    (None, Some(copy_err.to_string()))
                }
            };
            let cause = match (&copied, &copy_error) {
                (Some(saved), _) => format!(
                    "{}: unreadable state file ({err:#}); set aside copy at {} and restarted from default",
                    path.display(),
                    saved.display()
                ),
                (None, Some(copy_err)) => format!(
                    "{}: unreadable state file ({err:#}); copying to {} failed ({copy_err}); restarted from default",
                    path.display(),
                    copy.display()
                ),
                (None, None) => format!(
                    "{}: unreadable state file ({err:#}); restarted from default",
                    path.display()
                ),
            };
            let record = serde_json::json!({
                "at": now,
                "kind": "unreadable_state_file",
                "cause": cause,
                "subject": {
                    "name": name,
                    "path": path,
                    "copy": copied,
                    "bytes": bytes_len,
                    "error": format!("{err:#}"),
                    "copy_error": copy_error,
                },
            });
            if let Err(rec_err) = append_daemon_drop(home, &record) {
                tracing::warn!("recording unreadable state file trail for {name}: {rec_err:#}");
            }
            T::default()
        }
    }
}

/// Name of the active per-board dispatcher warnings file (`$BOARD_HOME/state/dispatcher-warnings.json`).
pub const DISPATCHER_WARNINGS_STATE: &str = "dispatcher-warnings";

/// An active dispatcher warning held for a board on this device, persisted by `board watch`
/// alongside its append-only Trail Rule record and cleared once the condition resolves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatcherWarning {
    pub at: Timestamp,
    pub device: DeviceName,
    pub kind: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail_file: Option<String>,
}

/// Active per-board and device-wide dispatcher warnings on this device.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatcherWarnings {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub boards: BTreeMap<BoardSlug, DispatcherWarning>,
    /// Active device-wide dispatcher hold (such as a T3 list failure holding all LLM
    /// dispatch on this device; `agent-board-582` / `agent-board-588`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_hold: Option<DispatcherWarning>,
}

/// Loads the active per-board dispatcher warnings for this device (`$BOARD_HOME/state/dispatcher-warnings.json`).
pub fn load_dispatcher_warnings(home: &Home) -> DispatcherWarnings {
    load_named(home, DISPATCHER_WARNINGS_STATE)
}

/// Saves the active per-board dispatcher warnings atomically (`$BOARD_HOME/state/dispatcher-warnings.json`).
pub fn save_dispatcher_warnings(home: &Home, warnings: &DispatcherWarnings) -> Result<()> {
    save_named(home, DISPATCHER_WARNINGS_STATE, warnings)
}

pub fn save_named<T: Serialize>(home: &Home, name: &str, value: &T) -> Result<()> {
    write_json(&home.state_dir().join(format!("{name}.json")), value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_subagent_passes_only_a_pause_older_than_its_launching_turn() {
        let at = |s: &str| Some(s.parse::<Timestamp>().unwrap());
        let launched = Launched {
            turn_seen_at: at("2030-01-01T10:00:00Z"),
        };
        assert!(launched.passes(at("2030-01-01T09:00:00Z")));
        assert!(launched.passes(at("2030-01-01T10:00:00Z")));
        assert!(
            !launched.passes(at("2030-01-01T10:05:00Z")),
            "a later pause"
        );
        assert!(
            !launched.passes(None),
            "an older server: no time to compare"
        );
        let untimed = Launched { turn_seen_at: None };
        assert!(
            !untimed.passes(at("2030-01-01T09:00:00Z")),
            "a turn without a prompt"
        );
    }

    #[test]
    fn subagent_records_are_kept_apart_per_agent_and_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let parent: AgentId = "t3:parent".parse().unwrap();
        let other: AgentId = "t3:other".parse().unwrap();
        let launched = Launched {
            turn_seen_at: Some("2030-01-01T10:00:00Z".parse().unwrap()),
        };
        save_launched(&home, &parent, "a1", &launched).unwrap();
        assert_eq!(load_launched(&home, &parent, "a1"), Some(launched));
        assert_eq!(load_launched(&home, &other, "a1"), None);
        assert_eq!(
            load_launched(&home, &parent, "a2"),
            None,
            "a foreground subagent"
        );
        prune_launched(&home, std::time::Duration::ZERO).unwrap();
        assert_eq!(load_launched(&home, &parent, "a1"), None);
    }

    #[test]
    fn launched_threads_save_load_hash_long_ids_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let at: Timestamp = "2030-01-01T10:00:00Z".parse().unwrap();
        let rec = LaunchedThread {
            parent: "parent-thread-1".into(),
            parent_agent: None,
            at,
        };
        let child = "mcp:launch:846b30e21bd540f85257e41cd620356146c40fcf0679cd595deac9a5c42377e9";
        let long_child = format!("mcp:launch:{}", "a:b".repeat(80));
        save_launched_thread(&home, child, &rec).unwrap();
        save_launched_thread(&home, &long_child, &rec).unwrap();
        assert_eq!(load_launched_thread(&home, child), Some(rec.clone()));
        assert_eq!(load_launched_thread(&home, &long_child), Some(rec));
        assert_eq!(load_launched_thread(&home, "other-thread"), None);
        prune_launched_threads(&home, std::time::Duration::ZERO).unwrap();
        assert_eq!(load_launched_thread(&home, child), None);
        assert_eq!(load_launched_thread(&home, &long_child), None);
    }

    #[test]
    fn antigravity_pid_agents_save_load_conditional_remove_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let at: Timestamp = "2030-01-01T10:00:00Z".parse().unwrap();
        let a1: AgentId = "antigravity:conv-1".parse().unwrap();
        let a2: AgentId = "antigravity:conv-2".parse().unwrap();
        let proc1 = crate::process_identity::ProcessIdentity {
            boot_session: "boot-1".into(),
            start_time: "2030-01-01T09:00:00Z".into(),
            executable: Some("/usr/local/bin/agy".into()),
            argv_fingerprint: Some("fp-1".into()),
        };
        let proc_other = crate::process_identity::ProcessIdentity {
            boot_session: "boot-2".into(),
            start_time: "2030-01-01T09:00:00Z".into(),
            executable: Some("/usr/local/bin/agy".into()),
            argv_fingerprint: Some("fp-1".into()),
        };
        let rec1 = AntigravityPidAgent {
            agent: a1.clone(),
            at,
            process: Some(proc1.clone()),
        };
        let rec2 = AntigravityPidAgent {
            agent: a2.clone(),
            at,
            process: Some(proc1.clone()),
        };

        assert_eq!(load_antigravity_pid_agent(&home, 4242), None);
        save_antigravity_pid_agent(&home, 4242, &rec1).unwrap();
        assert_eq!(load_antigravity_pid_agent(&home, 4242), Some(rec1));
        assert!(rec2.matches_process(Some(&proc1)));
        assert!(!rec2.matches_process(Some(&proc_other)));
        assert!(!rec2.matches_process(None));

        // Removing with a different agent id or different process identity leaves a newer
        // conversation's mapping intact.
        save_antigravity_pid_agent(&home, 4242, &rec2).unwrap();
        remove_antigravity_pid_agent_if_matches(&home, 4242, &a1, Some(&proc1)).unwrap();
        assert_eq!(load_antigravity_pid_agent(&home, 4242), Some(rec2.clone()));
        remove_antigravity_pid_agent_if_matches(&home, 4242, &a2, Some(&proc_other)).unwrap();
        assert_eq!(load_antigravity_pid_agent(&home, 4242), Some(rec2.clone()));

        // Removing with the matching agent id and process identity deletes it.
        remove_antigravity_pid_agent_if_matches(&home, 4242, &a2, Some(&proc1)).unwrap();
        assert_eq!(load_antigravity_pid_agent(&home, 4242), None);

        // Pruning drops stale entries and keeps fresh ones.
        save_antigravity_pid_agent(&home, 1001, &rec2).unwrap();
        save_antigravity_pid_agent(&home, 1002, &rec2).unwrap();
        assert_eq!(
            list_antigravity_pid_agents(&home),
            vec![(1001, rec2.clone()), (1002, rec2.clone())]
        );
        let old = antigravity_pid_path(&home, 1001);
        std::fs::File::options()
            .write(true)
            .open(&old)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(120))
            .unwrap();
        prune_antigravity_pids(&home, std::time::Duration::from_secs(60)).unwrap();
        assert_eq!(load_antigravity_pid_agent(&home, 1001), None);
        assert_eq!(load_antigravity_pid_agent(&home, 1002), Some(rec2));
    }

    #[test]
    fn an_overlap_shows_once_an_hour_and_then_only_for_a_newer_change() {
        let start: Timestamp = "2026-11-08T10:00:00Z".parse().unwrap();
        let mins = TimeDelta::minutes;
        let overlap = |path: &str, agent: &str, via: &str, at: Timestamp| Overlap {
            path: path.to_owned(),
            agent: agent.parse().unwrap(),
            handle: agent.to_owned(),
            via: via.to_owned(),
            at,
            task: None,
            your_lease_earlier: None,
            other_checkout: false,
            branch: None,
        };
        let mut local = AgentLocal::default();
        let edit = overlap("src/lib.rs", "t3:peer", "touch", start - mins(3));
        let repo = "github.com/acme/web";
        assert!(local.first_sight(repo, &edit, start));
        assert!(
            !local.first_sight(repo, &edit, start + mins(1)),
            "same alert"
        );
        // The peer edits again within the hour: still quiet.
        let again = overlap("src/lib.rs", "t3:peer", "touch", start + mins(10));
        assert!(!local.first_sight(repo, &again, start + mins(11)));
        // Another repo, path, peer or kind is its own alert.
        assert!(local.first_sight("github.com/acme/other", &edit, start));
        assert!(local.first_sight(repo, &overlap("src/a.rs", "t3:peer", "touch", start), start));
        assert!(local.first_sight(
            repo,
            &overlap("src/lib.rs", "t3:other", "touch", start),
            start
        ));
        assert!(local.first_sight(
            repo,
            &overlap("src/lib.rs", "t3:peer", "lease", start),
            start
        ));
        // Past the hour: the newer edit shows; the same one again does not.
        assert!(local.first_sight(repo, &again, start + mins(61)));
        assert!(!local.first_sight(repo, &again, start + mins(130)));
        // A day later it is forgotten.
        assert!(local.first_sight(repo, &again, start + TimeDelta::days(2)));
        // The memory stays bounded.
        for i in 0..(OVERLAPS_KEPT + 20) {
            let path = format!("src/{i}.rs");
            local.first_sight(repo, &overlap(&path, "t3:peer", "touch", start), start);
        }
        assert_eq!(local.overlaps_shown.len(), OVERLAPS_KEPT);
    }

    /// An earlier build kept the `Stop` reminders' tasks in the agent's state; a file with
    /// them still loads whole, so the handoff reminder's record and the hold survive.
    #[test]
    fn agent_state_from_the_build_with_stop_reminders_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let me: AgentId = "t3:thread-1".parse().unwrap();
        let at = "2026-11-13T01:02:03Z";
        write_json(
            &agent_state_path(&home, &me),
            &serde_json::json!({
                "turn_started": at, "reminded_for": at, "offline_notified": false,
                "held": true, "done_reminded": ["factory-12"],
                "release_reminded": ["factory-13"], "filed_about": ["factory-14"],
            }),
        )
        .unwrap();
        let local = load_agent(&home, &me);
        let at: Timestamp = at.parse().unwrap();
        assert_eq!(local.turn_started, Some(at));
        assert_eq!(local.reminded_for, Some(at));
        assert!(local.held);
    }

    #[test]
    fn file_stems_are_safe_and_distinct() {
        let a: AgentId = "t3:thread:x%3Ay".parse().unwrap();
        let b: AgentId = "t3:thread_x%3Ay".parse().unwrap();
        let stem = file_stem(&a);
        assert!(
            stem.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-._".contains(&c))
        );
        assert_ne!(stem, file_stem(&b));
    }

    #[test]
    fn managed_runs_cache_round_trips_and_enforces_stamp_and_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let t0: Timestamp = "2030-01-01T10:00:00Z".parse().unwrap();
        let stamp = DaemonDbStamp {
            db: FileStatStamp {
                len: 4096,
                modified_secs: 1_900_000_000,
                modified_nanos: 123,
                ino: Some(42),
            },
            wal: Some(FileStatStamp {
                len: 8192,
                modified_secs: 1_900_000_001,
                modified_nanos: 456,
                ino: Some(43),
            }),
            shm_hdr: Some("01".repeat(48)),
        };
        let cache = ManagedRunsCache {
            stamp: stamp.clone(),
            checked_at: t0,
            local_run_sessions: ["conv-1".into(), "t3:run-2".into()].into_iter().collect(),
            managed_ledger_agents: ["t3:ledger-1".into()].into_iter().collect(),
        };

        assert_eq!(load_managed_runs_cache(&home), None);
        save_managed_runs_cache(&home, &cache).unwrap();
        let loaded = load_managed_runs_cache(&home).unwrap();
        assert_eq!(loaded, cache);

        let ttl = TimeDelta::seconds(60);
        assert!(loaded.is_fresh(&stamp, t0, ttl));
        assert!(loaded.is_fresh(&stamp, t0 + TimeDelta::seconds(59), ttl));
        assert!(!loaded.is_fresh(&stamp, t0 + TimeDelta::seconds(60), ttl));
        assert!(
            !loaded.is_fresh(&stamp, t0 - TimeDelta::seconds(1), ttl),
            "backward clock jump invalidates cache"
        );
        let mut changed_wal = stamp.clone();
        changed_wal.wal.as_mut().unwrap().len += 4096;
        assert!(!loaded.is_fresh(&changed_wal, t0, ttl));
        let mut changed_shm = stamp.clone();
        changed_shm.shm_hdr = Some("02".repeat(48));
        assert!(!loaded.is_fresh(&changed_shm, t0, ttl));

        assert!(loaded.is_managed(&"antigravity:conv-1".parse().unwrap()));
        assert!(loaded.is_managed(&"t3:run-2".parse().unwrap()));
        assert!(loaded.is_managed(&"t3:ledger-1".parse().unwrap()));
        assert!(
            !loaded.is_managed(&"claude:ledger-1".parse().unwrap()),
            "resource_ledger matches full agent_id only"
        );
        assert!(!loaded.is_managed(&"antigravity:unrelated".parse().unwrap()));
    }

    #[test]
    fn agent_state_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let agent: AgentId = "claude:s1".parse().unwrap();
        assert_eq!(load_agent(&home, &agent), AgentLocal::default());
        let state = AgentLocal {
            seq: Some(4),
            offline_notified: true,
            registered: true,
            ..AgentLocal::default()
        };
        save_agent(&home, &agent, &state).unwrap();
        assert_eq!(load_agent(&home, &agent), state);
        // Legacy state files without `registered` default to false.
        let legacy: AgentLocal =
            serde_json::from_str(r#"{"seq":4,"offline_notified":false}"#).unwrap();
        assert!(!legacy.registered);
    }

    #[test]
    fn pending_context_deduplicates_bounds_and_drains_once() {
        let mut local = AgentLocal::default();
        local.queue_context(String::new());
        assert!(local.pending_context.is_empty());
        local.queue_context("first".into());
        local.queue_context("first".into());
        local.queue_context("second".into());
        assert_eq!(local.pending_context, vec!["first", "second"]);
        assert_eq!(local.take_pending_context(), vec!["first", "second"]);
        assert!(local.take_pending_context().is_empty());

        for i in 0..(PENDING_CONTEXT_MAX + 5) {
            local.queue_context(format!("msg-{i}"));
        }
        assert_eq!(local.pending_context.len(), PENDING_CONTEXT_MAX);
        assert_eq!(local.pending_context.first().unwrap(), "msg-5");
        assert_eq!(
            local.pending_context.last().unwrap(),
            &format!("msg-{}", PENDING_CONTEXT_MAX + 4)
        );

        local.turn_seen_at = Some("2030-01-01T10:00:00Z".parse().unwrap());
        local.hold_told = true;
        local.pending_halt = Some("paused".into());
        local.stop_turn_hold();
        assert_eq!(local.turn_seen_at, None);
        assert!(!local.hold_told);
        assert_eq!(local.pending_halt, None);
        assert_eq!(
            local.last_turn_seen_at,
            Some("2030-01-01T10:00:00Z".parse().unwrap())
        );
        assert!(local.last_turn_hold_told);
        // A second Stop keeps the preserved anchor intact.
        local.stop_turn_hold();
        assert_eq!(
            local.last_turn_seen_at,
            Some("2030-01-01T10:00:00Z".parse().unwrap())
        );
        assert!(local.last_turn_hold_told);
        // Fresh prompt / SessionStart clears both active and post-Stop anchors.
        local.end_turn_hold();
        assert_eq!(local.turn_seen_at, None);
        assert!(!local.hold_told);
        assert_eq!(local.last_turn_seen_at, None);
        assert!(!local.last_turn_hold_told);
        assert_eq!(local.pending_halt, None);

        // Legacy state files that persisted `turn_initial_steps` deserialize cleanly.
        let legacy: AgentLocal =
            serde_json::from_str(r#"{"seq":42,"offline_notified":false,"turn_initial_steps":49}"#)
                .unwrap();
        assert_eq!(legacy.seq, Some(42));
    }

    #[test]
    fn session_state_is_per_runtime_and_removable() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        assert_eq!(load_session(&home, Runtime::Claude, "s/1"), None);
        let nested = SessionLocal {
            nested: true,
            nested_unknown: false,
            antigravity_subagent: false,
            antigravity_transcript: Some(AntigravityTranscriptProvenance::Primary),
            t3_parent: Some("parent-1".into()),
            t3_parent_thread: None,
            t3_thread: Some("thread-1".into()),
            t3_title: Some("Fix the parser".into()),
            t3_link: Some("https://app.example.test/threads/env-1/thread-1".into()),
            title_checked_at: Some(chrono::Utc::now()),
            t3_facts_at: Some(chrono::Utc::now()),
            thread_read_at: Some(chrono::Utc::now()),
        };
        save_session(&home, Runtime::Claude, "s/1", &nested).unwrap();
        let read = ThreadRead {
            thread: "thread-1".into(),
            at: chrono::Utc::now(),
            parent: None,
            delegated_from: false,
            title: Some("Fix the parser".into()),
            link: None,
        };
        save_thread_read(&home, Runtime::Claude, "s/1", &read).unwrap();
        assert_eq!(
            load_thread_read(&home, Runtime::Claude, "s/1"),
            Some(read.clone())
        );
        assert_eq!(load_thread_read(&home, Runtime::Codex, "s/1"), None);
        assert_eq!(
            load_session(&home, Runtime::Claude, "s/1"),
            Some(nested.clone())
        );
        assert_eq!(load_session(&home, Runtime::Codex, "s/1"), None);
        remove_session(&home, Runtime::Claude, "s/1").unwrap();
        remove_session(&home, Runtime::Claude, "s/1").unwrap();
        assert_eq!(load_session(&home, Runtime::Claude, "s/1"), None);
        assert_eq!(load_thread_read(&home, Runtime::Claude, "s/1"), None);

        // Pruning keeps recent sessions and removes those older than the age.
        prune_sessions(&home, std::time::Duration::from_secs(60)).unwrap();
        save_session(&home, Runtime::Claude, "old", &nested).unwrap();
        save_session(&home, Runtime::Codex, "new", &nested).unwrap();
        let old = session_path(&home, Runtime::Claude, "old");
        let file = std::fs::File::options().write(true).open(&old).unwrap();
        file.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(120))
            .unwrap();
        save_thread_read(&home, Runtime::Claude, "old", &read).unwrap();
        let old_read = thread_read_path(&home, Runtime::Claude, "old");
        let file = std::fs::File::options()
            .write(true)
            .open(&old_read)
            .unwrap();
        file.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(120))
            .unwrap();
        save_thread_read(&home, Runtime::Codex, "new", &read).unwrap();
        prune_sessions(&home, std::time::Duration::from_secs(60)).unwrap();
        assert_eq!(load_session(&home, Runtime::Claude, "old"), None);
        assert_eq!(load_session(&home, Runtime::Codex, "new"), Some(nested));
        assert_eq!(load_thread_read(&home, Runtime::Claude, "old"), None);
        assert_eq!(load_thread_read(&home, Runtime::Codex, "new"), Some(read));
    }

    #[test]
    fn agent_files_are_pruned_and_named_files_kept() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let age = std::time::Duration::from_secs(60);
        // Nothing to prune before the first hook.
        prune_agents(&home, age).unwrap();

        let snap: Snapshot = serde_json::from_value(serde_json::json!({
            "kind": "full", "seq": 3, "at": chrono::Utc::now(), "text": "x"
        }))
        .unwrap();
        let expired = [
            "t3:old",
            "claude:old",
            "codex:old",
            "opencode:old",
            "antigravity:old",
        ]
        .map(|id| id.parse().unwrap());
        let fresh = ["t3:new", "opencode:new", "antigravity:new"].map(|id| id.parse().unwrap());
        for agent in expired.iter().chain(&fresh) {
            save_agent(&home, agent, &AgentLocal::default()).unwrap();
            save_cached_snapshot(&home, agent, &snap).unwrap();
        }
        save_named(&home, "watch", &1).unwrap();
        save_named(&home, "offline", &1).unwrap();
        let tmp = home.state_dir().join("t3_3aold.json.tmp42");
        std::fs::write(&tmp, "{").unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(120);
        let backdate = |path: &Path| {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(old)
                .unwrap();
        };
        for agent in &expired {
            backdate(&agent_state_path(&home, agent));
            backdate(&cache_path(&home, agent));
        }
        for name in ["watch", "offline"] {
            backdate(&home.state_dir().join(format!("{name}.json")));
        }
        backdate(&tmp);

        prune_agents(&home, age).unwrap();
        for agent in &expired {
            assert!(!agent_state_path(&home, agent).exists(), "{agent}");
            assert!(!cache_path(&home, agent).exists(), "{agent}");
        }
        for agent in &fresh {
            assert!(agent_state_path(&home, agent).exists(), "{agent}");
            assert!(load_cached_snapshot(&home, agent).is_some(), "{agent}");
        }
        assert!(home.state_dir().join("watch.json").exists());
        assert!(home.state_dir().join("offline.json").exists());
        assert!(tmp.exists(), "a write in progress is left alone");
    }

    #[test]
    fn stale_tmp_files_are_pruned_after_a_day_and_fresh_ones_kept() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        std::fs::create_dir_all(home.state_dir()).unwrap();
        std::fs::create_dir_all(home.cache_dir()).unwrap();

        let now = std::time::SystemTime::now();
        let stale_mtime = now - (STALE_TMP_AGE + std::time::Duration::from_secs(3600));
        let recent_mtime = now - (STALE_TMP_AGE - std::time::Duration::from_secs(3600));
        let very_old_mtime = now - std::time::Duration::from_secs(10 * 24 * 3600);
        let backdate = |path: &Path, mtime: std::time::SystemTime| {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(mtime)
                .unwrap();
        };

        // Both legacy `.tmp<pid>` and current `.tmp<pid>.<seq>` files for agent and named
        // state/cache files are pruned once older than a day, even when agent retention is 7d.
        let stale_tmps = [
            home.state_dir().join("t3_3aold.json.tmp45951"),
            home.state_dir().join("watch.json.tmp5746"),
            home.state_dir().join("watch.json.tmp5746.0"),
            home.cache_dir().join("t3_3aold.json.tmp45951"),
            home.cache_dir().join("managed-runs.json.tmp999.12"),
        ];
        for path in &stale_tmps {
            std::fs::write(path, "{").unwrap();
            backdate(path, stale_mtime);
        }

        // Fresh `.tmp` files (brand new or younger than a day) are kept.
        let fresh_tmps = [
            home.state_dir().join("t3_3afresh.json.tmp100"),
            home.state_dir().join("watch.json.tmp101.0"),
            home.cache_dir().join("t3_3afresh.json.tmp102.3"),
        ];
        for path in &fresh_tmps {
            std::fs::write(path, "{").unwrap();
        }
        let under_a_day_tmp = home.state_dir().join("t3_3arecent.json.tmp200");
        std::fs::write(&under_a_day_tmp, "{").unwrap();
        backdate(&under_a_day_tmp, recent_mtime);

        // Non-atomic files (including named state, malformed `.tmp*` names, and an agent file
        // whose id contains `.tmp<n>`) are left alone by tmp pruning.
        let kept_other = [
            home.state_dir().join("watch.json"),
            home.state_dir().join("watch.json.tmp"),
            home.state_dir().join("watch.json.tmpabc"),
            home.state_dir().join("watch.json.tmp42."),
            home.state_dir().join("watch.json.tmp42.abc"),
            home.state_dir().join("watch.json.tmp42.0.bak"),
            home.state_dir().join(".tmp42"),
            home.cache_dir().join("managed-runs.json"),
        ];
        for path in &kept_other {
            std::fs::write(path, "{}").unwrap();
            backdate(path, very_old_mtime);
        }
        let agent_with_tmp_in_id = home.state_dir().join("t3_3afoo.tmp42.json");
        std::fs::write(&agent_with_tmp_in_id, "{}").unwrap();
        backdate(&agent_with_tmp_in_id, stale_mtime);

        let tmp_dir = home.state_dir().join("dir.json.tmp42");
        std::fs::create_dir(&tmp_dir).unwrap();

        let week = std::time::Duration::from_secs(7 * 24 * 3600);
        prune_agents(&home, week).unwrap();

        for path in &stale_tmps {
            assert!(
                !path.exists(),
                "expected stale tmp pruned: {}",
                path.display()
            );
        }
        for path in &fresh_tmps {
            assert!(path.exists(), "expected fresh tmp kept: {}", path.display());
        }
        assert!(under_a_day_tmp.exists(), "tmp younger than a day is kept");
        for path in &kept_other {
            assert!(
                path.exists(),
                "expected non-tmp file kept: {}",
                path.display()
            );
        }
        assert!(
            agent_with_tmp_in_id.exists(),
            "agent file < 7d old with .tmp in id must not be pruned as a tmp file"
        );
        assert!(tmp_dir.exists(), "directories are not pruned");
    }

    #[test]
    fn tool_starts_are_taken_once_and_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let at = chrono::Utc::now();
        let mark = ToolStart {
            at,
            git_dir: Some("/src/r/.git".into()),
            head: Some("4e1c2ab".into()),
        };
        // Nothing to prune or take before the first mark.
        prune_tool_starts(&home, std::time::Duration::from_secs(60)).unwrap();
        assert_eq!(
            take_tool_start(&home, Runtime::Claude, "toolu_1").unwrap(),
            None
        );

        save_tool_start(&home, Runtime::Claude, "toolu_1", &mark).unwrap();
        assert_eq!(
            take_tool_start(&home, Runtime::Codex, "toolu_1").unwrap(),
            None
        );
        assert_eq!(
            take_tool_start(&home, Runtime::Claude, "toolu_1").unwrap(),
            Some(mark.clone())
        );
        assert_eq!(
            take_tool_start(&home, Runtime::Claude, "toolu_1").unwrap(),
            None
        );

        let bare = ToolStart {
            at,
            git_dir: None,
            head: None,
        };
        save_tool_start(&home, Runtime::Claude, "old/1", &bare).unwrap();
        save_tool_start(&home, Runtime::Codex, "new", &bare).unwrap();
        let file = std::fs::File::options()
            .write(true)
            .open(tool_start_path(&home, Runtime::Claude, "old/1"))
            .unwrap();
        file.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(120))
            .unwrap();
        prune_tool_starts(&home, std::time::Duration::from_secs(60)).unwrap();
        assert_eq!(
            take_tool_start(&home, Runtime::Claude, "old/1").unwrap(),
            None
        );
        assert_eq!(
            take_tool_start(&home, Runtime::Codex, "new").unwrap(),
            Some(bare)
        );
        // A mark saved before marks carried HEAD still reads.
        let path = tool_start_path(&home, Runtime::Claude, "older");
        std::fs::write(
            &path,
            format!("{{\"at\":{}}}", serde_json::to_string(&at).unwrap()),
        )
        .unwrap();
        assert_eq!(
            take_tool_start(&home, Runtime::Claude, "older").unwrap(),
            Some(ToolStart {
                at,
                git_dir: None,
                head: None,
            })
        );
    }

    #[test]
    fn worktree_and_runner_cancel_trails_append_jsonl_lines() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());

        let wt_path =
            append_worktree_event(&home, &serde_json::json!({"action": "removed", "id": "w1"}))
                .unwrap();
        let wt_path2 = append_worktree_event(
            &home,
            &serde_json::json!({"action": "cleanup_skipped_dirty", "id": "w2"}),
        )
        .unwrap();
        assert_eq!(wt_path, wt_path2);
        let wt_lines: Vec<serde_json::Value> = std::fs::read_to_string(&wt_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(wt_lines.len(), 2);
        assert_eq!(wt_lines[0]["id"], "w1");
        assert_eq!(wt_lines[1]["id"], "w2");

        let cancel_path = append_runner_cancel(
            &home,
            &serde_json::json!({"runner": "t3", "native_id": "t-1"}),
        )
        .unwrap();
        let cancel_lines: Vec<serde_json::Value> = std::fs::read_to_string(&cancel_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(cancel_lines.len(), 1);
        assert_eq!(cancel_lines[0]["native_id"], "t-1");
    }

    #[test]
    fn pending_launch_steps_round_trip_and_drop_legacy_unscoped_entries() {
        let scoped = AgentLocal {
            seq: Some(42),
            antigravity_session_id: Some("conv-1".into()),
            pending_launch_steps: vec![PendingLaunchStep {
                session_id: "conv-1".into(),
                step_idx: 13,
            }],
            ..AgentLocal::default()
        };
        let encoded = serde_json::to_string(&scoped).unwrap();
        let decoded: AgentLocal = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, scoped);

        // Legacy on-disk state files with bare u64 step indices deserialize cleanly without
        // losing other AgentLocal fields, and drop unscoped or empty-session entries.
        let legacy = serde_json::json!({
            "seq": 99,
            "last_heartbeat": null,
            "turn_started": null,
            "reminded_for": null,
            "offline_notified": false,
            "antigravity_session_id": "conv-old",
            "pending_launch_steps": [
                12,
                {"session_id": "", "step_idx": 14},
                {"session_id": "conv-keep", "step_idx": 15}
            ]
        });
        let migrated: AgentLocal = serde_json::from_value(legacy).unwrap();
        assert_eq!(migrated.seq, Some(99));
        assert_eq!(migrated.antigravity_session_id.as_deref(), Some("conv-old"));
        assert_eq!(
            migrated.pending_launch_steps,
            vec![PendingLaunchStep {
                session_id: "conv-keep".into(),
                step_idx: 15,
            }]
        );
    }

    #[test]
    fn an_unreadable_state_file_is_copied_aside_and_recorded_in_daemon_drops() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        std::fs::create_dir_all(home.state_dir()).unwrap();
        let original = home.state_dir().join("worktrees.json");
        let corrupt = "{not valid json";
        std::fs::write(&original, corrupt).unwrap();

        let at: Timestamp = "2030-06-15T12:34:56Z".parse().unwrap();
        let loaded: BTreeMap<String, String> =
            load_named_keeping_unreadable_at(&home, "worktrees", at);
        assert!(loaded.is_empty());

        let expected_copy = home
            .state_dir()
            .join("worktrees.json.unreadable-20300615T123456Z");
        assert!(expected_copy.exists(), "unreadable copy must be saved");
        assert_eq!(std::fs::read_to_string(&expected_copy).unwrap(), corrupt);

        let trail_path = home.state_dir().join("daemon-drops.jsonl");
        let lines: Vec<serde_json::Value> = std::fs::read_to_string(&trail_path)
            .expect("daemon-drops.jsonl trail record must be written")
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let rec = &lines[0];
        assert_eq!(rec["at"], "2030-06-15T12:34:56Z");
        assert_eq!(rec["kind"], "unreadable_state_file");
        assert_eq!(rec["subject"]["name"], "worktrees");
        assert_eq!(
            rec["subject"]["path"].as_str(),
            Some(original.to_string_lossy().as_ref())
        );
        assert_eq!(
            rec["subject"]["copy"].as_str(),
            Some(expected_copy.to_string_lossy().as_ref())
        );
        assert_eq!(rec["subject"]["bytes"], corrupt.len() as u64);
        assert!(
            rec["cause"]
                .as_str()
                .unwrap()
                .contains(expected_copy.to_string_lossy().as_ref()),
            "cause must name the copy: {rec}"
        );
    }
}
