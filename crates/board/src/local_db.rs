//! Local SQLite WAL database (`$BOARD_HOME/state/daemon.db`) for the device daemon
//! (`docs/SCHEDULER_DESIGN.md`, Section 4.1).
//!
//! Replaces the monolithic JSON `state/watch.json` and `state/worktrees.json` files with
//! transactional SQLite WAL storage (`PRAGMA synchronous=FULL`) so write-before-act intent
//! commits survive hard kills without losing or duplicating wake-ups, owed steps, or
//! worktree/worker records (`agent-board-679`, incorporating `agent-board-539`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result};
use board_proto::{AgentId, AgentSource, BoardSlug, TaskId, Timestamp};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::config::Home;
use crate::daemon::{UnsureMessage, UnsureWakes, Wake, WakeQueue, WatchState};
pub use crate::process_identity::ProcessIdentity;
use crate::worktree::{WORKTREES_STATE_NAME, WorktreeRecord, WorktreeStatus, WorktreeStore};

/// Filename of the local daemon SQLite database inside `$BOARD_HOME/state/`.
pub const DAEMON_DB_NAME: &str = "daemon.db";

/// Current `PRAGMA user_version` of `daemon.db`.
pub const SCHEMA_VERSION: u32 = 5;

/// Default retention window (days) for terminal rows in `local_runs`.
pub const LOCAL_RUNS_RETENTION_DAYS: i64 = 30;

/// Maximum rows deleted in one [`LocalDb::prune_local_runs`] transaction.
const LOCAL_RUNS_PRUNE_BATCH: i64 = 1_000;

const LEGACY_WATCH_NAME: &str = "watch";
const KV_MIGRATED_WATCH: &str = "migrated_watch_json";
const KV_MIGRATED_WORKTREES: &str = "migrated_worktrees_json";

/// Execution lifecycle state of a row in `local_runs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalRunState {
    /// Committed write-ahead intent before creating a worktree or spawning a runner.
    Intent,
    Starting,
    Running,
    Finished,
    Failed,
    Cancelled,
    /// Reconciled as terminal after the server orphaned/removed the run or the local handle
    /// disappeared across a daemon restart.
    Orphaned,
}

impl LocalRunState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Intent => "intent",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Finished => "finished",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Orphaned => "orphaned",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "intent" => Self::Intent,
            "starting" => Self::Starting,
            "running" => Self::Running,
            "finished" => Self::Finished,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            "orphaned" => Self::Orphaned,
            _ => Self::Failed,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Finished | Self::Failed | Self::Cancelled | Self::Orphaned
        )
    }
}

/// Write-ahead intent and runtime tracking row in `daemon.db`'s `local_runs` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalRunRecord {
    pub run_id: String,
    pub task_id: Option<TaskId>,
    pub board: BoardSlug,
    pub kind: String,
    pub runner: String,
    pub session_id: Option<String>,
    pub worktree_path: Option<PathBuf>,
    pub branch: Option<String>,
    pub cost_units: u32,
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_identity: Option<ProcessIdentity>,
    pub state: LocalRunState,
    pub lease_expires_at: Option<Timestamp>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub meta_json: Option<String>,
}

/// Computes available weighted units for managed dispatch, treating `reserve_units` as a
/// floor for interactive headroom rather than subtracting `reserve_units` on top of
/// already-counted interactive sessions:
/// `max_units - managed_units - max(interactive_units, reserve_units)` (saturating at 0).
pub fn compute_free_units(
    max_units: u32,
    reserve_units: u32,
    managed_units: u32,
    interactive_units: u32,
) -> u32 {
    max_units
        .saturating_sub(managed_units)
        .saturating_sub(interactive_units.max(reserve_units))
}

/// Origin of a live entry in `resource_ledger`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceOrigin {
    Managed,
    Interactive,
}

impl ResourceOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Managed => "managed",
            Self::Interactive => "interactive",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "interactive" => Self::Interactive,
            _ => Self::Managed,
        }
    }
}

/// One live weighted capacity entry in `daemon.db`'s `resource_ledger` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceEntry {
    pub entry_id: String,
    pub origin: ResourceOrigin,
    pub agent_id: Option<String>,
    pub run_id: Option<String>,
    pub cost_units: u32,
    pub updated_at: Timestamp,
}

/// Outcome of a read-only active-run query against `$BOARD_HOME/state/daemon.db`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalActiveRuns {
    /// `daemon.db` does not exist on disk yet.
    Missing,
    /// `daemon.db` was read cleanly; contains the deduplicated identifiers of every live
    /// run/turn currently active on this device (`resource_ledger` + active `local_runs`).
    Present(BTreeSet<String>),
    /// `daemon.db` exists on disk (or could not be stat'd), but could not be opened or
    /// queried cleanly.
    Unavailable(String),
}

/// Strictly read-only, non-creating query of `$BOARD_HOME/state/daemon.db` returning all
/// live active runs (`resource_ledger` + uncovered non-terminal `local_runs`) at `now`.
pub fn read_active_runs_readonly(home: &Home, now: Timestamp) -> LocalActiveRuns {
    read_active_runs_from_path(&LocalDb::path_for(home), now)
}

/// Strictly read-only, non-creating query of `daemon.db` at `path` returning all live active
/// runs (`resource_ledger` + uncovered non-terminal `local_runs`) at `now`.
///
/// Interactive `resource_ledger` entries whose `updated_at` is older than
/// [`crate::relay::INTERACTIVE_STALE`] are ignored so crashed sessions never permanently
/// block launches or `board device wait`. Managed rows are never expired by
/// `INTERACTIVE_STALE`, active `local_runs` rows with `meta_json.pending_terminal_sync`
/// set (already-exited runs awaiting server PATCH retry) are ignored, and remaining
/// active `local_runs` rows are deduplicated against `resource_ledger` by `run_id`,
/// `session_id`, and `meta_json.previous_session_ids`.
pub fn read_active_runs_from_path(path: &Path, now: Timestamp) -> LocalActiveRuns {
    match std::fs::metadata(path) {
        Ok(meta) if !meta.is_file() => {
            return LocalActiveRuns::Unavailable(format!(
                "{} is not a regular file",
                path.display()
            ));
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return LocalActiveRuns::Missing;
        }
        Err(err) => {
            return LocalActiveRuns::Unavailable(format!("stat {}: {err}", path.display()));
        }
    }

    match query_active_runs_readonly(path, now) {
        Ok(active) => LocalActiveRuns::Present(active),
        Err(err) => LocalActiveRuns::Unavailable(format!("{err:#}")),
    }
}

fn record_agent_keys(set: &mut BTreeSet<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    set.insert(trimmed.to_owned());
    if let Ok(agent) = trimmed.parse::<AgentId>() {
        set.insert(agent.native().to_owned());
    }
}

fn matches_agent_keys(set: &BTreeSet<String>, raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    if set.contains(trimmed) {
        return true;
    }
    trimmed
        .parse::<AgentId>()
        .is_ok_and(|agent| set.contains(agent.native()))
}

fn query_active_runs_readonly(path: &Path, now: Timestamp) -> Result<BTreeSet<String>> {
    let conn = Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("opening {}", path.display()))?;
    conn.busy_timeout(Duration::from_millis(250))
        .context("setting busy_timeout on daemon.db")?;
    conn.execute_batch("PRAGMA query_only = ON; BEGIN DEFERRED;")
        .with_context(|| format!("starting read snapshot on {}", path.display()))?;

    struct LedgerRow {
        entry_id: String,
        origin: ResourceOrigin,
        agent_id: Option<String>,
        run_id: Option<String>,
        updated_at: Timestamp,
    }

    struct ActiveLocalRunRow {
        run_id: String,
        session_id: Option<String>,
        aliases: Vec<String>,
    }

    let read_result = (|| -> Result<BTreeSet<String>> {
        let ledger_rows: Vec<LedgerRow> = {
            let mut stmt = conn
                .prepare(
                    "SELECT entry_id, origin, agent_id, run_id, updated_at \
                       FROM resource_ledger \
                      ORDER BY entry_id ASC",
                )
                .context("preparing resource_ledger query")?;
            let rows = stmt.query_map([], |r| {
                Ok(LedgerRow {
                    entry_id: r.get::<_, String>(0)?,
                    origin: ResourceOrigin::parse(&r.get::<_, String>(1)?),
                    agent_id: r.get::<_, Option<String>>(2)?,
                    run_id: r.get::<_, Option<String>>(3)?,
                    updated_at: ms_ts(r.get::<_, i64>(4)?),
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .context("reading resource_ledger rows")?
        };

        let local_runs: Vec<ActiveLocalRunRow> = {
            let mut stmt = conn
                .prepare(
                    "SELECT run_id, session_id, meta_json \
                       FROM local_runs \
                      WHERE state IN ('intent', 'starting', 'running') \
                        AND (meta_json IS NULL \
                             OR CASE \
                                    WHEN json_valid(meta_json) \
                                    THEN json_extract(meta_json, '$.pending_terminal_sync') \
                                END IS NULL) \
                      ORDER BY created_at ASC, run_id ASC",
                )
                .context("preparing local_runs query")?;
            let rows = stmt.query_map([], |r| {
                let run_id: String = r.get(0)?;
                let session_id: Option<String> = r.get(1)?;
                let meta_json: Option<String> = r.get(2)?;
                let aliases = meta_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .and_then(|v| {
                        v.get("previous_session_ids")
                            .and_then(serde_json::Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(serde_json::Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_owned)
                                    .collect::<Vec<_>>()
                            })
                    })
                    .unwrap_or_default();
                Ok(ActiveLocalRunRow {
                    run_id,
                    session_id,
                    aliases,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .context("reading active local_runs rows")?
        };

        let stale_window = chrono::Duration::from_std(crate::relay::INTERACTIVE_STALE)
            .unwrap_or(chrono::Duration::MAX);
        let stale_cutoff = now - stale_window;

        let mut active = BTreeSet::new();
        let mut managed_run_ids = BTreeSet::new();
        let mut managed_agents = BTreeSet::new();

        // 1. Managed resource_ledger entries (never expired by INTERACTIVE_STALE).
        for row in &ledger_rows {
            if row.origin != ResourceOrigin::Managed {
                continue;
            }
            let rid = row
                .run_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(rid) = rid
                && !managed_run_ids.insert(rid.to_owned())
            {
                continue;
            }
            if let Some(aid) = row.agent_id.as_deref() {
                record_agent_keys(&mut managed_agents, aid);
            }
            let label = row
                .agent_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| rid.map(|r| format!("run:{r}")))
                .unwrap_or_else(|| row.entry_id.clone());
            active.insert(label);
        }

        // 2. Active local_runs not yet reflected in resource_ledger (e.g. write-ahead
        //    Intent/Starting rows committed before sync_resource_ledger ran).
        for run in &local_runs {
            let sid = run
                .session_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let already_counted = managed_run_ids.contains(&run.run_id)
                || sid.is_some_and(|s| matches_agent_keys(&managed_agents, s))
                || run
                    .aliases
                    .iter()
                    .any(|a| matches_agent_keys(&managed_agents, a));
            managed_run_ids.insert(run.run_id.clone());
            if let Some(s) = sid {
                record_agent_keys(&mut managed_agents, s);
            }
            for alias in &run.aliases {
                record_agent_keys(&mut managed_agents, alias);
            }
            if !already_counted {
                let label = sid.map_or_else(|| format!("run:{}", run.run_id), str::to_owned);
                active.insert(label);
            }
        }

        // 3. Fresh interactive resource_ledger entries not already accounted as managed.
        for row in &ledger_rows {
            if row.origin != ResourceOrigin::Interactive || row.updated_at <= stale_cutoff {
                continue;
            }
            let raw_agent = row
                .agent_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let stripped_entry = row
                .entry_id
                .strip_prefix("interactive:")
                .unwrap_or(&row.entry_id)
                .trim();
            if raw_agent.is_some_and(|a| matches_agent_keys(&managed_agents, a))
                || (!stripped_entry.is_empty()
                    && matches_agent_keys(&managed_agents, stripped_entry))
            {
                continue;
            }
            let label = if let Some(a) = raw_agent {
                a.to_owned()
            } else if !stripped_entry.is_empty() && !stripped_entry.contains(':') {
                // Legacy unprefixed `interactive:<thread>` deduplicates with `t3:<thread>`.
                format!("t3:{stripped_entry}")
            } else if !stripped_entry.is_empty() {
                stripped_entry.to_owned()
            } else {
                row.entry_id.clone()
            };
            active.insert(label);
        }

        Ok(active)
    })();

    let _ = conn.execute_batch("COMMIT;");
    read_result
}

/// Queued item in `daemon.db`'s `telemetry_outbox` table for crash-safe archival/flushing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelemetryOutboxItem {
    pub id: i64,
    pub kind: String,
    pub payload_json: String,
    pub attempts: u32,
    pub next_retry_at: Timestamp,
    pub created_at: Timestamp,
}

/// Cloneable handle to `$BOARD_HOME/state/daemon.db`.
#[derive(Clone)]
pub struct LocalDb {
    path: Option<PathBuf>,
    conn: Arc<Mutex<Connection>>,
}

impl std::fmt::Debug for LocalDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDb").field("path", &self.path).finish()
    }
}

impl LocalDb {
    /// Path of `daemon.db` under `home`.
    pub fn path_for(home: &Home) -> PathBuf {
        home.state_dir().join(DAEMON_DB_NAME)
    }

    /// Opens (or creates) `$BOARD_HOME/state/daemon.db`, configures WAL + `synchronous=FULL`,
    /// runs schema migrations, and performs one-time atomic migration from `watch.json` and
    /// `worktrees.json` if present.
    pub fn open_for_home(home: &Home) -> Result<Self> {
        let dir = home.state_dir();
        std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = Self::path_for(home);
        let db = Self::open_path(&path)?;
        db.migrate_legacy_files(home)?;
        Ok(db)
    }

    /// Opens `daemon.db` at `path` without running legacy JSON migration.
    pub fn open_path(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening SQLite database {}", path.display()))?;
        configure_and_init(&conn, true)?;
        Ok(Self {
            path: Some(path.to_path_buf()),
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Opens an isolated in-memory database (for tests or fallback).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().context("opening in-memory daemon.db")?;
        configure_and_init(&conn, false)?;
        Ok(Self {
            path: None,
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Returns the configured SQLite `journal_mode` and `user_version` (for verification).
    pub fn pragmas(&self) -> Result<(String, u32)> {
        let conn = self.lock();
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        let version: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        Ok((mode, version))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Performs one-time atomic migration of legacy `watch.json` and `worktrees.json` into
    /// `daemon.db`. Corrupt legacy files are preserved as `*.unreadable-<stamp>` with a
    /// warning matching the existing contract.
    fn migrate_legacy_files(&self, home: &Home) -> Result<()> {
        self.migrate_watch_json(home)?;
        self.migrate_worktrees_json(home)?;
        Ok(())
    }

    #[allow(clippy::disallowed_methods)] // one-time migration wall-clock timestamp
    fn migrate_watch_json(&self, home: &Home) -> Result<()> {
        let path = home.state_dir().join(format!("{LEGACY_WATCH_NAME}.json"));
        if !path.exists() {
            return Ok(());
        }
        let already = {
            let conn = self.lock();
            get_kv_raw(&conn, KV_MIGRATED_WATCH)?.is_some()
        };
        if already {
            return Ok(());
        }
        let read = std::fs::read(&path)
            .map_err(anyhow::Error::from)
            .and_then(|bytes| Ok(serde_json::from_slice::<WatchState>(&bytes)?));
        let now = Utc::now();
        match read {
            Ok(mut watch_state) => {
                let migrated_now = {
                    let mut conn = self.lock();
                    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    if get_kv_raw(&tx, KV_MIGRATED_WATCH)?.is_some() {
                        false
                    } else {
                        seed_local_runs_from_watch_tx(&tx, &mut watch_state, now)?;
                        write_watch_state_tx(&tx, &watch_state, now)?;
                        set_kv_raw(&tx, KV_MIGRATED_WATCH, "1", ts_ms(now))?;
                        tx.commit()?;
                        true
                    }
                };
                if migrated_now {
                    let migrated = path.with_extension("json.migrated");
                    if let Err(err) = std::fs::rename(&path, &migrated) {
                        tracing::warn!(
                            "imported {} into daemon.db, but renaming it to {} failed: {err}",
                            path.display(),
                            migrated.display()
                        );
                    } else {
                        tracing::info!(
                            "migrated {} into {} (kept backup at {})",
                            path.display(),
                            Self::path_for(home).display(),
                            migrated.display()
                        );
                    }
                }
            }
            Err(err) => {
                let mark_unreadable = {
                    let mut conn = self.lock();
                    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    if get_kv_raw(&tx, KV_MIGRATED_WATCH)?.is_some() {
                        false
                    } else {
                        set_kv_raw(&tx, KV_MIGRATED_WATCH, "unreadable", ts_ms(now))?;
                        tx.commit()?;
                        true
                    }
                };
                if mark_unreadable {
                    let stamp = now.format("%Y%m%dT%H%M%SZ");
                    let copy = path.with_extension(format!("json.unreadable-{stamp}"));
                    match std::fs::rename(&path, &copy) {
                        Ok(()) => tracing::warn!(
                            "{}: cannot read it ({err:#}); starting fresh, with a copy in {}",
                            path.display(),
                            copy.display()
                        ),
                        Err(rename_err) => match std::fs::copy(&path, &copy) {
                            Ok(_) => tracing::warn!(
                                "{}: cannot read it ({err:#}); starting fresh, with a copy in {}",
                                path.display(),
                                copy.display()
                            ),
                            Err(copy_err) => tracing::warn!(
                                "{}: cannot read it ({err:#}) or copy it ({rename_err}; {copy_err}); starting fresh",
                                path.display()
                            ),
                        },
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::disallowed_methods)] // one-time migration wall-clock timestamp
    fn migrate_worktrees_json(&self, home: &Home) -> Result<()> {
        let path = home
            .state_dir()
            .join(format!("{WORKTREES_STATE_NAME}.json"));
        if !path.exists() {
            return Ok(());
        }
        let already = {
            let conn = self.lock();
            get_kv_raw(&conn, KV_MIGRATED_WORKTREES)?.is_some()
        };
        if already {
            return Ok(());
        }
        let now = Utc::now();
        let read = std::fs::read(&path)
            .map_err(anyhow::Error::from)
            .and_then(|bytes| parse_legacy_worktrees_json(&bytes));
        match read {
            Ok(records) => {
                let migrated_now = {
                    let mut conn = self.lock();
                    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    if get_kv_raw(&tx, KV_MIGRATED_WORKTREES)?.is_some() {
                        false
                    } else {
                        for record in &records {
                            upsert_worktree_tx(&tx, record)?;
                        }
                        set_kv_raw(&tx, KV_MIGRATED_WORKTREES, "1", ts_ms(now))?;
                        tx.commit()?;
                        true
                    }
                };
                if migrated_now {
                    let migrated = path.with_extension("json.migrated");
                    if let Err(err) = std::fs::rename(&path, &migrated) {
                        tracing::warn!(
                            "imported {} into daemon.db, but renaming it to {} failed: {err}",
                            path.display(),
                            migrated.display()
                        );
                    } else {
                        tracing::info!(
                            "migrated {} ({} records) into {} (kept backup at {})",
                            path.display(),
                            records.len(),
                            Self::path_for(home).display(),
                            migrated.display()
                        );
                    }
                }
            }
            Err(err) => {
                let mark_unreadable = {
                    let mut conn = self.lock();
                    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    if get_kv_raw(&tx, KV_MIGRATED_WORKTREES)?.is_some() {
                        false
                    } else {
                        set_kv_raw(&tx, KV_MIGRATED_WORKTREES, "unreadable", ts_ms(now))?;
                        tx.commit()?;
                        true
                    }
                };
                if mark_unreadable {
                    let stamp = now.format("%Y%m%dT%H%M%SZ");
                    let copy = path.with_extension(format!("json.unreadable-{stamp}"));
                    let _ = std::fs::rename(&path, &copy)
                        .or_else(|_| std::fs::copy(&path, &copy).map(|_| ()));
                    tracing::warn!(
                        "{}: cannot read it ({err:#}); starting fresh, with a copy in {}",
                        path.display(),
                        copy.display()
                    );
                }
            }
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // WatchState transactional load / save
    // -------------------------------------------------------------------------

    /// Loads the daemon's [`WatchState`] from `event_cursor`, `sticky_wakes`, `unsure_sends`,
    /// and `kv_state`. Malformed individual entries are skipped leniently (matching legacy
    /// `watch.json` forward-compatibility guarantees).
    pub fn load_watch_state(&self) -> Result<WatchState> {
        let conn = self.lock();
        let last_seq: Option<i64> = conn
            .query_row("SELECT last_seq FROM event_cursor WHERE id = 1", [], |r| {
                r.get(0)
            })
            .optional()?
            .flatten();

        // sticky_wakes -> WatchState::wakes
        let mut wakes = BTreeMap::new();
        {
            let mut stmt = conn.prepare("SELECT agent_id, queue_json FROM sticky_wakes")?;
            let rows =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            for row in rows {
                let (agent_raw, json) = row?;
                match (
                    agent_raw.parse::<AgentId>(),
                    serde_json::from_str::<WakeQueue>(&json),
                ) {
                    (Ok(agent), Ok(queue)) if !queue.wakes.is_empty() => {
                        wakes.insert(agent, queue);
                    }
                    (Ok(_), Ok(_)) => {}
                    _ => tracing::warn!(
                        "daemon.db sticky_wakes: skipped unreadable entry for {agent_raw}"
                    ),
                }
            }
        }

        // unsure_sends -> WatchState::unsure_wakes
        let mut unsure_wakes: BTreeMap<AgentId, UnsureWakes> = BTreeMap::new();
        {
            let mut stmt = conn.prepare(
                "SELECT agent_id, digest, wakes_json, since_ms, read_after_ms, failed_delay_secs \
                 FROM unsure_sends ORDER BY agent_id, since_ms, digest",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<i64>>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                ))
            })?;
            for row in rows {
                let (agent_raw, digest, wakes_json, since_ms, read_after_ms, failed_delay_secs) =
                    row?;
                let Ok(agent) = agent_raw.parse::<AgentId>() else {
                    tracing::warn!(
                        "daemon.db unsure_sends: skipped invalid agent id {agent_raw:?}"
                    );
                    continue;
                };
                let parsed_wakes: Vec<Wake> =
                    serde_json::from_str::<Vec<serde_json::Value>>(&wakes_json)
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|v| serde_json::from_value(v).ok())
                        .collect();
                if parsed_wakes.is_empty() {
                    continue;
                }
                let entry = unsure_wakes.entry(agent).or_default();
                entry.messages.push(UnsureMessage {
                    digest,
                    wakes: parsed_wakes,
                    since: ms_ts(since_ms),
                });
                if let Some(after) = read_after_ms.map(ms_ts) {
                    entry.read_after = Some(entry.read_after.map_or(after, |cur| cur.max(after)));
                }
                if let Some(delay) = failed_delay_secs {
                    entry.failed_delay_secs = Some(delay);
                }
            }
        }

        // Remaining structured fields in kv_state: decode each key independently so a single
        // malformed or future-version row never wipes unrelated workers, judges, or holds.
        let mut state = WatchState {
            last_seq,
            wakes,
            unsure_wakes,
            ..WatchState::default()
        };
        if let Some(raw) = get_kv_raw(&conn, "retry")? {
            match serde_json::from_str::<Vec<serde_json::Value>>(&raw) {
                Ok(items) => {
                    for item in items {
                        match serde_json::from_value(item) {
                            Ok(ev) => state.retry.push(ev),
                            Err(err) => tracing::warn!(
                                "daemon.db kv_state[retry]: skipped unreadable event: {err}"
                            ),
                        }
                    }
                }
                Err(err) => tracing::warn!("daemon.db kv_state[retry]: unreadable ({err})"),
            }
        }
        if let Some(raw) = get_kv_raw(&conn, "usage_full_until")? {
            match serde_json::from_str(&raw) {
                Ok(val) => state.usage_full_until = val,
                Err(err) => {
                    tracing::warn!("daemon.db kv_state[usage_full_until]: unreadable ({err})")
                }
            }
        }
        if let Some(raw) = get_kv_raw(&conn, "goal_due")? {
            match serde_json::from_str::<serde_json::Value>(&raw) {
                Ok(serde_json::Value::Object(entries)) => {
                    for (key, val) in entries {
                        match key.parse::<BoardSlug>() {
                            Ok(slug) => match serde_json::from_value::<Option<TaskId>>(val) {
                                Ok(task) => {
                                    state.goal_due.insert(slug, task);
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        "daemon.db kv_state[goal_due]: unreadable task for {slug}: {err}"
                                    );
                                    state.goal_due.insert(slug, None);
                                }
                            },
                            Err(err) => tracing::warn!(
                                "daemon.db kv_state[goal_due]: skipped unreadable board {key}: {err}"
                            ),
                        }
                    }
                }
                Ok(serde_json::Value::Array(items)) => {
                    for item in items {
                        match serde_json::from_value::<BoardSlug>(item) {
                            Ok(slug) => {
                                state.goal_due.insert(slug, None);
                            }
                            Err(err) => tracing::warn!(
                                "daemon.db kv_state[goal_due]: skipped unreadable board: {err}"
                            ),
                        }
                    }
                }
                Ok(_) => tracing::warn!("daemon.db kv_state[goal_due]: unexpected JSON type"),
                Err(err) => tracing::warn!("daemon.db kv_state[goal_due]: unreadable ({err})"),
            }
        }
        for key in [
            "workers",
            "worker_retry",
            "worker_skips",
            "pending_empty_worktrees",
            "usage_stops",
            "holds",
            "hold_notes",
            "idle_notices",
            "owed",
            "judges",
            "judge_retry",
            "merges",
            "managed_runs",
            "pause_interrupts",
        ] {
            let Some(raw) = get_kv_raw(&conn, key)? else {
                continue;
            };
            let val = match serde_json::from_str::<serde_json::Value>(&raw) {
                Ok(val) => val,
                Err(err) => {
                    tracing::warn!("daemon.db kv_state[{key}]: unreadable JSON ({err})");
                    continue;
                }
            };
            let mut single = serde_json::Map::new();
            single.insert(key.to_owned(), val);
            let partial =
                match serde_json::from_value::<WatchState>(serde_json::Value::Object(single)) {
                    Ok(partial) => partial,
                    Err(err) => {
                        tracing::warn!("daemon.db kv_state[{key}]: skipped ({err})");
                        continue;
                    }
                };
            match key {
                "workers" => state.workers = partial.workers,
                "worker_retry" => state.worker_retry = partial.worker_retry,
                "worker_skips" => state.worker_skips = partial.worker_skips,
                "pending_empty_worktrees" => {
                    state.pending_empty_worktrees = partial.pending_empty_worktrees;
                }
                "usage_stops" => state.usage_stops = partial.usage_stops,
                "holds" => state.holds = partial.holds,
                "hold_notes" => state.hold_notes = partial.hold_notes,
                "idle_notices" => state.idle_notices = partial.idle_notices,
                "owed" => state.owed = partial.owed,
                "judges" => state.judges = partial.judges,
                "judge_retry" => state.judge_retry = partial.judge_retry,
                "merges" => state.merges = partial.merges,
                "managed_runs" => state.managed_runs = partial.managed_runs,
                "pause_interrupts" => state.pause_interrupts = partial.pause_interrupts,
                _ => {}
            }
        }
        Ok(state)
    }

    /// Atomically persists the entire [`WatchState`] into `event_cursor`, `sticky_wakes`,
    /// `unsure_sends`, and `kv_state` inside one `BEGIN IMMEDIATE` transaction.
    ///
    /// Unchanged rows are skipped so no-op saves avoid dirtying WAL pages and fsyncs.
    pub fn save_watch_state(&self, state: &WatchState, now: Timestamp) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        write_watch_state_tx(&tx, state, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Targeted upsert of one `(agent_id, digest)` row in `unsure_sends`, avoiding a full
    /// `save_watch_state` rewrite inside hot wake loops.
    pub fn upsert_unsure_send(
        &self,
        agent: &AgentId,
        msg: &UnsureMessage,
        read_after: Option<Timestamp>,
        failed_delay_secs: Option<i64>,
    ) -> Result<()> {
        if msg.wakes.is_empty() {
            return Ok(());
        }
        let wakes_json = serde_json::to_string(&msg.wakes)?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        upsert_unsure_send_tx(
            &tx,
            agent.as_str(),
            &msg.digest,
            &wakes_json,
            ts_ms(msg.since),
            read_after.map(ts_ms),
            failed_delay_secs,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Targeted delete of one `(agent_id, digest)` row from `unsure_sends`.
    pub fn delete_unsure_send(&self, agent: &AgentId, digest: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM unsure_sends WHERE agent_id = ?1 AND digest = ?2",
            params![agent.as_str(), digest],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Replaces `unsure_sends` rows for a single `agent` (upserting live digests and removing
    /// settled ones) without rewriting unrelated agents or `kv_state`.
    pub fn replace_unsure_sends_for_agent(
        &self,
        agent: &AgentId,
        unsure: Option<&UnsureWakes>,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(unsure) = unsure.filter(|u| u.messages.iter().any(|m| !m.wakes.is_empty())) else {
            tx.execute(
                "DELETE FROM unsure_sends WHERE agent_id = ?1",
                [agent.as_str()],
            )?;
            tx.commit()?;
            return Ok(());
        };
        let existing: Vec<String> = {
            let mut stmt = tx.prepare("SELECT digest FROM unsure_sends WHERE agent_id = ?1")?;
            let rows = stmt.query_map([agent.as_str()], |r| r.get(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut keep = std::collections::BTreeSet::new();
        let read_after = unsure.read_after.map(ts_ms);
        for msg in &unsure.messages {
            if msg.wakes.is_empty() {
                continue;
            }
            keep.insert(msg.digest.as_str());
            let wakes_json = serde_json::to_string(&msg.wakes)?;
            upsert_unsure_send_tx(
                &tx,
                agent.as_str(),
                &msg.digest,
                &wakes_json,
                ts_ms(msg.since),
                read_after,
                unsure.failed_delay_secs,
            )?;
        }
        for digest in existing {
            if !keep.contains(digest.as_str()) {
                tx.execute(
                    "DELETE FROM unsure_sends WHERE agent_id = ?1 AND digest = ?2",
                    params![agent.as_str(), digest],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Targeted read of a single `kv_state` key as JSON.
    pub fn load_kv_json<T: serde::de::DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let conn = self.lock();
        let Some(raw) = get_kv_raw(&conn, key)? else {
            return Ok(None);
        };
        serde_json::from_str(&raw)
            .map(Some)
            .with_context(|| format!("decoding daemon.db kv_state[{key}]"))
    }

    /// Targeted upsert of a single `kv_state` key, skipping the write when the serialized JSON
    /// is unchanged.
    pub fn save_kv_json<T: Serialize>(&self, key: &str, value: &T, now: Timestamp) -> Result<()> {
        let json = serde_json::to_string(value)?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        set_kv_raw(&tx, key, &json, ts_ms(now))?;
        tx.commit()?;
        Ok(())
    }

    /// Deletes terminal `local_runs` rows older than `retention_days` (in bounded batches),
    /// preserving active runs and any row with an unresolved `pending_terminal_sync`.
    /// Cascading foreign keys remove matching `local_run_session_aliases` rows automatically.
    pub fn prune_local_runs(&self, retention_days: i64, now: Timestamp) -> Result<usize> {
        let cutoff = ts_ms(now) - retention_days.max(1).saturating_mul(86_400_000);
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute(
            "DELETE FROM local_runs
              WHERE run_id IN (
                  SELECT run_id FROM local_runs
                   WHERE state IN ('finished', 'failed', 'cancelled', 'orphaned')
                     AND updated_at < ?1
                     AND (meta_json IS NULL OR json_extract(meta_json, '$.pending_terminal_sync') IS NULL)
                   ORDER BY updated_at ASC, run_id ASC
                   LIMIT ?2
              )",
            params![cutoff, LOCAL_RUNS_PRUNE_BATCH],
        )?;
        tx.commit()?;
        Ok(removed)
    }

    // -------------------------------------------------------------------------
    // local_runs (write-before-act intent log)
    // -------------------------------------------------------------------------

    /// Inserts or updates a [`LocalRunRecord`] durably in `local_runs`.
    pub fn upsert_local_run(&self, run: &LocalRunRecord) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        upsert_local_run_tx(&tx, run)?;
        tx.commit()?;
        Ok(())
    }

    /// Updates the state (and optional `session_id`, `worktree_path`, `branch`, `pid`) of an
    /// existing `local_runs` row.
    pub fn update_local_run_state(
        &self,
        run_id: &str,
        state: LocalRunState,
        session_id: Option<&str>,
        updated_at: Timestamp,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE local_runs
                SET state = ?1,
                    session_id = COALESCE(?2, session_id),
                    updated_at = ?3
              WHERE run_id = ?4",
            params![state.as_str(), session_id, ts_ms(updated_at), run_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Updates a `local_runs` row's runtime state, optional `session_id`, `pid`, and
    /// `process_identity` (`Some(pid)` sets the OS pid and replaces `process_identity_json`
    /// atomically; `clear_pid = true` clears both `pid` and `process_identity_json`).
    #[allow(clippy::too_many_arguments)]
    pub fn update_local_run_runtime(
        &self,
        run_id: &str,
        state: LocalRunState,
        session_id: Option<&str>,
        pid: Option<u32>,
        process_identity: Option<&ProcessIdentity>,
        clear_pid: bool,
        updated_at: Timestamp,
    ) -> Result<()> {
        let identity_json = process_identity
            .map(serde_json::to_string)
            .transpose()
            .context("serializing process_identity")?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE local_runs
                SET state = ?1,
                    session_id = COALESCE(?2, session_id),
                    pid = CASE WHEN ?3 THEN ?4 ELSE COALESCE(?4, pid) END,
                    process_identity_json = CASE
                        WHEN ?3 THEN ?5
                        WHEN ?4 IS NOT NULL THEN ?5
                        ELSE COALESCE(?5, process_identity_json)
                    END,
                    updated_at = ?6
              WHERE run_id = ?7",
            params![
                state.as_str(),
                session_id,
                clear_pid,
                pid.map(i64::from),
                identity_json,
                ts_ms(updated_at),
                run_id,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records a previous `session_id` alias inside `local_runs.meta_json`
    /// (`previous_session_ids`) so [`Self::get_local_run_by_session`] can still locate the run
    /// using an earlier handle `native_id` after a `session/load` fallback replaces `session_id`.
    pub fn record_local_run_session_alias(
        &self,
        run_id: &str,
        alias_session_id: &str,
        updated_at: Timestamp,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<Option<String>> = tx
            .query_row(
                "SELECT meta_json FROM local_runs WHERE run_id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(meta_raw) = existing else {
            tx.commit()?;
            return Ok(());
        };
        let mut obj = meta_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        let mut aliases: Vec<String> = obj
            .get("previous_session_ids")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if !aliases.iter().any(|s| s == alias_session_id) {
            aliases.push(alias_session_id.to_owned());
        }
        obj.insert(
            "previous_session_ids".to_owned(),
            serde_json::Value::Array(aliases.into_iter().map(serde_json::Value::String).collect()),
        );
        let next_meta = serde_json::to_string(&serde_json::Value::Object(obj))?;
        let now_ms = ts_ms(updated_at);
        tx.execute(
            "UPDATE local_runs SET meta_json = ?1, updated_at = ?2 WHERE run_id = ?3",
            params![next_meta, now_ms, run_id],
        )?;
        tx.execute(
            "INSERT INTO local_run_session_aliases (session_id, run_id, created_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(session_id, run_id) DO NOTHING",
            params![alias_session_id, run_id, now_ms],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records a `pending_terminal_sync` payload inside `local_runs.meta_json` while keeping
    /// the row's `state` non-terminal so the next `reconcile_stale_local_runs` pass retries the
    /// server `PATCH /v1/runs/{id}` once a transient failure (e.g. 502) recovers.
    ///
    /// When `clear_pid` is true, clears `pid` because the local process has already exited or
    /// been closed. Returns `Ok(true)` if an existing row was updated, or `Ok(false)` if no
    /// row exists for `run_id`.
    pub fn record_local_run_pending_terminal_sync(
        &self,
        run_id: &str,
        pending: &serde_json::Value,
        clear_pid: bool,
        updated_at: Timestamp,
    ) -> Result<bool> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<Option<String>> = tx
            .query_row(
                "SELECT meta_json FROM local_runs WHERE run_id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(meta_raw) = existing else {
            tx.commit()?;
            return Ok(false);
        };
        let mut obj = meta_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        obj.insert("pending_terminal_sync".to_owned(), pending.clone());
        let next_meta = serde_json::to_string(&serde_json::Value::Object(obj))?;
        tx.execute(
            "UPDATE local_runs
                SET meta_json = ?1,
                    pid = CASE WHEN ?2 THEN NULL ELSE pid END,
                    process_identity_json = CASE WHEN ?2 THEN NULL ELSE process_identity_json END,
                    updated_at = ?3
              WHERE run_id = ?4",
            params![next_meta, clear_pid, ts_ms(updated_at), run_id],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Reads the newest `local_runs` row matching `session_id` (or having `session_id` recorded
    /// in `local_run_session_aliases` after a `session/load` fallback), for runner resume and
    /// status recovery after restarts.
    pub fn get_local_run_by_session(&self, session_id: &str) -> Result<Option<LocalRunRecord>> {
        let conn = self.lock();
        if let Some(direct) = conn
            .query_row(
                "SELECT run_id, task_id, board, kind, runner, session_id, worktree_path, branch, \
                        cost_units, pid, state, lease_expires_at, created_at, updated_at, \
                        meta_json, process_identity_json \
                   FROM local_runs WHERE session_id = ?1 \
                  ORDER BY updated_at DESC, run_id DESC LIMIT 1",
                [session_id],
                local_run_from_row,
            )
            .optional()?
        {
            return Ok(Some(direct));
        }

        conn.query_row(
            "SELECT r.run_id, r.task_id, r.board, r.kind, r.runner, r.session_id, \
                    r.worktree_path, r.branch, r.cost_units, r.pid, r.state, \
                    r.lease_expires_at, r.created_at, r.updated_at, r.meta_json, \
                    r.process_identity_json \
               FROM local_run_session_aliases a \
               JOIN local_runs r ON r.run_id = a.run_id \
              WHERE a.session_id = ?1 \
              ORDER BY r.updated_at DESC, r.run_id DESC \
              LIMIT 1",
            [session_id],
            local_run_from_row,
        )
        .optional()
        .map_err(Into::into)
    }

    /// Marks every non-terminal `local_runs` row matching `(kind, task_id)` as `state`.
    pub fn finish_local_runs_for_task(
        &self,
        kind: &str,
        task_id: &TaskId,
        state: LocalRunState,
        updated_at: Timestamp,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE local_runs
                SET state = ?1, updated_at = ?2
              WHERE kind = ?3 AND task_id = ?4
                AND state NOT IN ('finished', 'failed', 'cancelled', 'orphaned')",
            params![state.as_str(), ts_ms(updated_at), kind, task_id.as_str()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Marks non-terminal `local_runs` rows matching `session_id` (or `board` + `kind`) as `state`.
    pub fn finish_local_run_by_session(
        &self,
        session_id: &str,
        state: LocalRunState,
        updated_at: Timestamp,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE local_runs
                SET state = ?1, updated_at = ?2
              WHERE session_id = ?3
                AND state NOT IN ('finished', 'failed', 'cancelled', 'orphaned')",
            params![state.as_str(), ts_ms(updated_at), session_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Updates a `local_runs` row's renewable `lease_expires_at` and `updated_at` timestamp.
    pub fn update_local_run_lease(
        &self,
        run_id: &str,
        lease_expires_at: Option<Timestamp>,
        updated_at: Timestamp,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE local_runs
                SET lease_expires_at = ?1, updated_at = ?2
              WHERE run_id = ?3",
            params![lease_expires_at.map(ts_ms), ts_ms(updated_at), run_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reads one `local_runs` row by `run_id`.
    pub fn get_local_run(&self, run_id: &str) -> Result<Option<LocalRunRecord>> {
        let conn = self.lock();
        conn.query_row(
            "SELECT run_id, task_id, board, kind, runner, session_id, worktree_path, branch, \
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, \
                    meta_json, process_identity_json \
               FROM local_runs WHERE run_id = ?1",
            [run_id],
            local_run_from_row,
        )
        .optional()
        .map_err(Into::into)
    }

    /// Lists all non-terminal `local_runs` rows (oldest first), for crash reconciliation and
    /// tests.
    pub fn list_active_local_runs(&self) -> Result<Vec<LocalRunRecord>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT run_id, task_id, board, kind, runner, session_id, worktree_path, branch, \
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, \
                    meta_json, process_identity_json \
               FROM local_runs \
              WHERE state NOT IN ('finished', 'failed', 'cancelled', 'orphaned') \
              ORDER BY created_at ASC, run_id ASC",
        )?;
        let rows = stmt.query_map([], local_run_from_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Lists all `local_runs` rows (oldest first).
    pub fn list_local_runs(&self) -> Result<Vec<LocalRunRecord>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT run_id, task_id, board, kind, runner, session_id, worktree_path, branch, \
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, \
                    meta_json, process_identity_json \
               FROM local_runs \
              ORDER BY created_at ASC, run_id ASC",
        )?;
        let rows = stmt.query_map([], local_run_from_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Lists `local_runs` rows for `task_id`, newest first (by `updated_at`, then
    /// `created_at`, then `run_id`), for locating the most recent worker or review build
    /// output on this device.
    pub fn list_local_runs_for_task(&self, task_id: &TaskId) -> Result<Vec<LocalRunRecord>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT run_id, task_id, board, kind, runner, session_id, worktree_path, branch, \
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, \
                    meta_json, process_identity_json \
               FROM local_runs \
              WHERE task_id = ?1 \
              ORDER BY updated_at DESC, created_at DESC, run_id DESC",
        )?;
        let rows = stmt.query_map([task_id.as_str()], local_run_from_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    // -------------------------------------------------------------------------
    // resource_ledger (live weighted capacity accounting)
    // -------------------------------------------------------------------------

    /// Inserts or replaces one entry in `resource_ledger`.
    pub fn upsert_resource(&self, entry: &ResourceEntry) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO resource_ledger (entry_id, origin, agent_id, run_id, cost_units, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(entry_id) DO UPDATE SET
               origin = excluded.origin,
               agent_id = excluded.agent_id,
               run_id = excluded.run_id,
               cost_units = excluded.cost_units,
               updated_at = excluded.updated_at",
            params![
                entry.entry_id,
                entry.origin.as_str(),
                entry.agent_id,
                entry.run_id,
                i64::from(entry.cost_units),
                ts_ms(entry.updated_at),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Removes one entry from `resource_ledger`.
    pub fn remove_resource(&self, entry_id: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM resource_ledger WHERE entry_id = ?1",
            [entry_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Replaces all entries of `origin` (`Managed` or `Interactive`) atomically inside one
    /// transaction.
    pub fn replace_resources_by_origin(
        &self,
        origin: ResourceOrigin,
        entries: &[ResourceEntry],
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM resource_ledger WHERE origin = ?1",
            [origin.as_str()],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO resource_ledger \
                 (entry_id, origin, agent_id, run_id, cost_units, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for entry in entries {
                stmt.execute(params![
                    entry.entry_id,
                    origin.as_str(),
                    entry.agent_id,
                    entry.run_id,
                    i64::from(entry.cost_units),
                    ts_ms(entry.updated_at),
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Replaces scraped interactive `resource_ledger` rows for `source`
    /// (`interactive:<source>:*`, `agent_id` starting with `<source>:`, and for
    /// [`AgentSource::T3`] legacy unprefixed `interactive:<thread>` without a second colon)
    /// atomically while preserving passive `hook.sock` rows for all other runtimes
    /// (`interactive:claude:*`, `interactive:codex:*`, `interactive:opencode:*`,
    /// `interactive:antigravity:*`, etc.) and all `managed` rows.
    pub fn replace_interactive_host_resources(
        &self,
        source: AgentSource,
        entries: &[ResourceEntry],
    ) -> Result<()> {
        let src = source.as_str();
        let entry_prefix = format!("interactive:{src}:");
        let agent_prefix = format!("{src}:");
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if source == AgentSource::T3 {
            tx.execute(
                "DELETE FROM resource_ledger \
                 WHERE origin = 'interactive' \
                   AND ( \
                       substr(entry_id, 1, length(?1)) = ?1 \
                       OR substr(agent_id, 1, length(?2)) = ?2 \
                       OR (substr(entry_id, 1, 12) = 'interactive:' AND instr(substr(entry_id, 13), ':') = 0) \
                   )",
                params![entry_prefix, agent_prefix],
            )?;
        } else {
            tx.execute(
                "DELETE FROM resource_ledger \
                 WHERE origin = 'interactive' \
                   AND ( \
                       substr(entry_id, 1, length(?1)) = ?1 \
                       OR substr(agent_id, 1, length(?2)) = ?2 \
                   )",
                params![entry_prefix, agent_prefix],
            )?;
        }
        {
            let mut stmt = tx.prepare(
                "INSERT INTO resource_ledger \
                 (entry_id, origin, agent_id, run_id, cost_units, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(entry_id) DO UPDATE SET \
                   origin = excluded.origin, \
                   agent_id = excluded.agent_id, \
                   run_id = excluded.run_id, \
                   cost_units = excluded.cost_units, \
                   updated_at = excluded.updated_at",
            )?;
            for entry in entries {
                stmt.execute(params![
                    entry.entry_id,
                    ResourceOrigin::Interactive.as_str(),
                    entry.agent_id,
                    entry.run_id,
                    i64::from(entry.cost_units),
                    ts_ms(entry.updated_at),
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Replaces only T3-scraped interactive `resource_ledger` rows (`interactive:t3:*`,
    /// `agent_id` starting with `t3:`, or legacy unprefixed `interactive:<thread>` without a
    /// second colon) atomically while preserving passive `hook.sock` rows for non-T3 runtimes
    /// (`interactive:claude:*`, `interactive:codex:*`, `interactive:opencode:*`,
    /// `interactive:antigravity:*`).
    pub fn replace_t3_interactive_resources(&self, entries: &[ResourceEntry]) -> Result<()> {
        self.replace_interactive_host_resources(AgentSource::T3, entries)
    }

    /// Lists all live rows in `resource_ledger`.
    pub fn list_resources(&self) -> Result<Vec<ResourceEntry>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT entry_id, origin, agent_id, run_id, cost_units, updated_at \
               FROM resource_ledger ORDER BY entry_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(ResourceEntry {
                entry_id: r.get(0)?,
                origin: ResourceOrigin::parse(&r.get::<_, String>(1)?),
                agent_id: r.get(2)?,
                run_id: r.get(3)?,
                cost_units: u32::try_from(r.get::<_, i64>(4)?.max(0)).unwrap_or(u32::MAX),
                updated_at: ms_ts(r.get(5)?),
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Total weighted units currently active in `resource_ledger` (managed + interactive).
    pub fn active_units(&self) -> Result<u32> {
        let conn = self.lock();
        let sum: i64 = conn.query_row(
            "SELECT COALESCE(SUM(cost_units), 0) FROM resource_ledger",
            [],
            |r| r.get(0),
        )?;
        Ok(u32::try_from(sum.max(0)).unwrap_or(u32::MAX))
    }

    /// Weighted units currently active in `resource_ledger`, split into
    /// `(managed_units, interactive_units)`.
    pub fn active_units_by_origin(&self) -> Result<(u32, u32)> {
        let conn = self.lock();
        let (managed, interactive): (i64, i64) = conn.query_row(
            "SELECT \
                 COALESCE(SUM(CASE WHEN origin = 'interactive' THEN 0 ELSE cost_units END), 0), \
                 COALESCE(SUM(CASE WHEN origin = 'interactive' THEN cost_units ELSE 0 END), 0) \
             FROM resource_ledger",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok((
            u32::try_from(managed.max(0)).unwrap_or(u32::MAX),
            u32::try_from(interactive.max(0)).unwrap_or(u32::MAX),
        ))
    }

    /// Computes available weighted units for managed dispatch, treating `reserve_units` as an
    /// interactive headroom floor rather than double-charging already-active interactive turns:
    /// `max_units.saturating_sub(managed_units).saturating_sub(interactive_units.max(reserve_units))`.
    pub fn free_units(&self, max_units: u32, reserve_units: u32) -> Result<u32> {
        let (managed, interactive) = self.active_units_by_origin()?;
        Ok(compute_free_units(
            max_units,
            reserve_units,
            managed,
            interactive,
        ))
    }

    // -------------------------------------------------------------------------
    // telemetry_outbox (crash-safe outbox for Slice 4.2 archival/events)
    // -------------------------------------------------------------------------

    /// Appends an entry to `telemetry_outbox` and returns its row id.
    pub fn enqueue_telemetry(&self, kind: &str, payload_json: &str, now: Timestamp) -> Result<i64> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ms = ts_ms(now);
        tx.execute(
            "INSERT INTO telemetry_outbox (kind, payload_json, attempts, next_retry_at, created_at)
             VALUES (?1, ?2, 0, ?3, ?4)",
            params![kind, payload_json, ms, ms],
        )?;
        let id = tx.last_insert_rowid();
        tx.commit()?;
        Ok(id)
    }

    /// Returns up to `limit` due outbox entries (`next_retry_at <= now`), oldest first.
    pub fn due_telemetry(&self, now: Timestamp, limit: u32) -> Result<Vec<TelemetryOutboxItem>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, kind, payload_json, attempts, next_retry_at, created_at \
               FROM telemetry_outbox \
              WHERE next_retry_at <= ?1 \
              ORDER BY created_at ASC, id ASC \
              LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![ts_ms(now), i64::from(limit)], |r| {
            Ok(TelemetryOutboxItem {
                id: r.get(0)?,
                kind: r.get(1)?,
                payload_json: r.get(2)?,
                attempts: u32::try_from(r.get::<_, i64>(3)?.max(0)).unwrap_or(u32::MAX),
                next_retry_at: ms_ts(r.get(4)?),
                created_at: ms_ts(r.get(5)?),
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Lists all queued `telemetry_outbox` entries of `kind` regardless of `next_retry_at`,
    /// oldest first (used for deduplication and tests).
    pub fn list_telemetry_by_kind(&self, kind: &str) -> Result<Vec<TelemetryOutboxItem>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, kind, payload_json, attempts, next_retry_at, created_at \
               FROM telemetry_outbox \
              WHERE kind = ?1 \
              ORDER BY created_at ASC, id ASC",
        )?;
        let rows = stmt.query_map([kind], |r| {
            Ok(TelemetryOutboxItem {
                id: r.get(0)?,
                kind: r.get(1)?,
                payload_json: r.get(2)?,
                attempts: u32::try_from(r.get::<_, i64>(3)?.max(0)).unwrap_or(u32::MAX),
                next_retry_at: ms_ts(r.get(4)?),
                created_at: ms_ts(r.get(5)?),
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Returns the earliest `next_retry_at` timestamp among queued `telemetry_outbox` rows of
    /// `kind`, or `None` when no entries of `kind` are queued.
    pub fn next_telemetry_retry_at(&self, kind: &str) -> Result<Option<Timestamp>> {
        let conn = self.lock();
        let next: Option<i64> = conn.query_row(
            "SELECT MIN(next_retry_at) FROM telemetry_outbox WHERE kind = ?1",
            [kind],
            |r| r.get(0),
        )?;
        Ok(next.map(ms_ts))
    }

    /// Updates `payload_json` on an existing `telemetry_outbox` row (for example, caching an
    /// uploaded URI before retrying a failed server metadata patch).
    pub fn update_telemetry_payload(&self, id: i64, payload_json: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE telemetry_outbox SET payload_json = ?1 WHERE id = ?2",
            params![payload_json, id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Removes a flushed outbox entry.
    pub fn mark_telemetry_sent(&self, id: i64) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM telemetry_outbox WHERE id = ?1", [id])?;
        tx.commit()?;
        Ok(())
    }

    /// Increments `attempts` and pushes `next_retry_at` forward after a transient upload failure.
    pub fn mark_telemetry_retry(&self, id: i64, next_retry_at: Timestamp) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE telemetry_outbox
                SET attempts = attempts + 1, next_retry_at = ?1
              WHERE id = ?2",
            params![ts_ms(next_retry_at), id],
        )?;
        tx.commit()?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // pr_watches (Layer-4 PR watch reactor state)
    // -------------------------------------------------------------------------

    /// Inserts or updates a [`crate::pr_watch::PrWatch`] row durably in `pr_watches`.
    pub fn upsert_pr_watch(&self, watch: &crate::pr_watch::PrWatch) -> Result<()> {
        let json = serde_json::to_string(watch)?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO pr_watches (pr_url, session_id, status, state_json, next_poll_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(pr_url, session_id) DO UPDATE SET
               status = excluded.status,
               state_json = excluded.state_json,
               next_poll_at = excluded.next_poll_at,
               updated_at = excluded.updated_at",
            params![
                watch.pr_url,
                watch.session_id,
                watch.status.as_str(),
                json,
                watch.next_poll_at.map(ts_ms),
                ts_ms(watch.updated_at),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reads one [`crate::pr_watch::PrWatch`] by `(pr_url, session_id)`.
    pub fn get_pr_watch(
        &self,
        pr_url: &str,
        session_id: &str,
    ) -> Result<Option<crate::pr_watch::PrWatch>> {
        let conn = self.lock();
        let raw: Option<String> = conn
            .query_row(
                "SELECT state_json FROM pr_watches WHERE pr_url = ?1 AND session_id = ?2",
                params![pr_url, session_id],
                |r| r.get(0),
            )
            .optional()?;
        raw.map(|s| serde_json::from_str(&s).context("parsing pr_watches.state_json"))
            .transpose()
    }

    /// Lists PR watches (`include_inactive = false` returns only `active` watches).
    pub fn list_pr_watches(&self, include_inactive: bool) -> Result<Vec<crate::pr_watch::PrWatch>> {
        let conn = self.lock();
        let sql = if include_inactive {
            "SELECT state_json FROM pr_watches ORDER BY updated_at DESC, pr_url ASC"
        } else {
            "SELECT state_json FROM pr_watches WHERE status = 'active' ORDER BY updated_at DESC, pr_url ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for raw in rows {
            let raw = raw?;
            match serde_json::from_str::<crate::pr_watch::PrWatch>(&raw) {
                Ok(w) => out.push(w),
                Err(err) => tracing::warn!("daemon.db pr_watches: skipping unreadable row ({err})"),
            }
        }
        Ok(out)
    }

    /// Lists active PR watches whose `next_poll_at` is due at or before `now`.
    pub fn list_due_pr_watches(&self, now: Timestamp) -> Result<Vec<crate::pr_watch::PrWatch>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT state_json FROM pr_watches
              WHERE status = 'active'
                AND (next_poll_at IS NULL OR next_poll_at <= ?1)
              ORDER BY COALESCE(next_poll_at, 0) ASC, pr_url ASC",
        )?;
        let rows = stmt.query_map([ts_ms(now)], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for raw in rows {
            let raw = raw?;
            match serde_json::from_str::<crate::pr_watch::PrWatch>(&raw) {
                Ok(w) => out.push(w),
                Err(err) => tracing::warn!("daemon.db pr_watches: skipping unreadable row ({err})"),
            }
        }
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // quota_resumes (usage_pace quota-reset auto-resume state)
    // -------------------------------------------------------------------------

    /// Inserts or updates a [`crate::quota_resume::QuotaResumeRecord`] for `agent_id`.
    pub fn upsert_quota_resume(
        &self,
        record: &crate::quota_resume::QuotaResumeRecord,
    ) -> Result<()> {
        let json = serde_json::to_string(record)?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO quota_resumes (agent_id, state_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(agent_id) DO UPDATE SET
               state_json = excluded.state_json,
               updated_at = excluded.updated_at",
            params![record.agent_id.as_str(), json, ts_ms(record.resumed_at)],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reads the latest [`crate::quota_resume::QuotaResumeRecord`] for `agent_id`, if any.
    pub fn get_quota_resume(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<crate::quota_resume::QuotaResumeRecord>> {
        let conn = self.lock();
        let raw: Option<String> = conn
            .query_row(
                "SELECT state_json FROM quota_resumes WHERE agent_id = ?1",
                [agent_id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        raw.map(|s| serde_json::from_str(&s).context("parsing quota_resumes.state_json"))
            .transpose()
    }

    /// Lists all persisted [`crate::quota_resume::QuotaResumeRecord`] rows.
    pub fn list_quota_resumes(&self) -> Result<Vec<crate::quota_resume::QuotaResumeRecord>> {
        let conn = self.lock();
        let mut stmt =
            conn.prepare("SELECT state_json FROM quota_resumes ORDER BY updated_at DESC")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for raw in rows {
            let raw = raw?;
            if let Ok(rec) = serde_json::from_str::<crate::quota_resume::QuotaResumeRecord>(&raw) {
                out.push(rec);
            }
        }
        Ok(out)
    }
}

/// SQLite-backed [`WorktreeStore`] persisting [`WorktreeRecord`] rows in `daemon.db`'s
/// `worktrees` table.
#[derive(Clone)]
pub struct SqliteWorktreeStore {
    db: LocalDb,
}

impl SqliteWorktreeStore {
    pub fn new(db: LocalDb) -> Self {
        Self { db }
    }

    pub fn open_for_home(home: &Home) -> Result<Self> {
        Ok(Self {
            db: LocalDb::open_for_home(home)?,
        })
    }
}

impl WorktreeStore for SqliteWorktreeStore {
    fn list(&self) -> Result<Vec<WorktreeRecord>> {
        let conn = self.db.lock();
        let mut stmt = conn.prepare(
            "SELECT id, repo_slug, repo_root, path, branch, base, status, \
                    created_at, last_used_at, cleanup_note, \
                    cleanup_attempts, next_cleanup_retry_at, last_cleanup_error \
               FROM worktrees ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], worktree_from_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    fn get(&self, id: &str) -> Result<Option<WorktreeRecord>> {
        let conn = self.db.lock();
        conn.query_row(
            "SELECT id, repo_slug, repo_root, path, branch, base, status, \
                    created_at, last_used_at, cleanup_note, \
                    cleanup_attempts, next_cleanup_retry_at, last_cleanup_error \
               FROM worktrees WHERE id = ?1",
            [id],
            worktree_from_row,
        )
        .optional()
        .map_err(Into::into)
    }

    fn upsert(&self, record: WorktreeRecord) -> Result<()> {
        let mut conn = self.db.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        upsert_worktree_tx(&tx, &record)?;
        tx.commit()?;
        Ok(())
    }

    fn remove(&self, id: &str) -> Result<()> {
        let mut conn = self.db.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM worktrees WHERE id = ?1", [id])?;
        tx.commit()?;
        Ok(())
    }
}

// -----------------------------------------------------------------------------
// Schema & internal helpers
// -----------------------------------------------------------------------------

fn configure_and_init(conn: &Connection, disk: bool) -> Result<()> {
    if disk {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )
        .context("configuring daemon.db SQLite pragmas")?;
    } else {
        conn.execute_batch(
            "PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )
        .context("configuring in-memory daemon.db SQLite pragmas")?;
    }

    let version: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version < 1 {
        conn.execute_batch(SCHEMA_V1)
            .context("initializing daemon.db schema v1")?;
    }
    if version < 2 {
        migrate_v1_to_v2(conn).context("migrating daemon.db schema v1 -> v2")?;
    }
    if version < 3 {
        migrate_v2_to_v3(conn).context("migrating daemon.db schema v2 -> v3")?;
    }
    if version < 4 {
        migrate_v3_to_v4(conn).context("migrating daemon.db schema v3 -> v4")?;
    }
    if version < 5 {
        migrate_v4_to_v5(conn).context("migrating daemon.db schema v4 -> v5")?;
    }
    if version < SCHEMA_VERSION {
        conn.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION};"))?;
    }
    Ok(())
}

fn migrate_v4_to_v5(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pr_watches (
             pr_url       TEXT NOT NULL,
             session_id   TEXT NOT NULL,
             status       TEXT NOT NULL,
             state_json   TEXT NOT NULL,
             next_poll_at INTEGER,
             updated_at   INTEGER NOT NULL,
             PRIMARY KEY (pr_url, session_id)
         );
         CREATE INDEX IF NOT EXISTS idx_pr_watches_status_poll
             ON pr_watches (status, next_poll_at);

         CREATE TABLE IF NOT EXISTS quota_resumes (
             agent_id   TEXT PRIMARY KEY,
             state_json TEXT NOT NULL,
             updated_at INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

fn migrate_v3_to_v4(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS local_run_session_aliases (
             session_id TEXT NOT NULL,
             run_id     TEXT NOT NULL REFERENCES local_runs(run_id) ON DELETE CASCADE,
             created_at INTEGER NOT NULL,
             PRIMARY KEY (session_id, run_id)
         );
         CREATE INDEX IF NOT EXISTS idx_local_run_session_aliases_run
             ON local_run_session_aliases (run_id);
         CREATE INDEX IF NOT EXISTS idx_local_runs_state_updated
             ON local_runs (state, updated_at);",
    )?;
    // One-time backfill of any historical `previous_session_ids` stored in `meta_json`.
    let existing: Vec<(String, i64, String)> = {
        let mut stmt = conn.prepare(
            "SELECT run_id, updated_at, meta_json FROM local_runs WHERE meta_json IS NOT NULL",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut insert = conn.prepare(
        "INSERT INTO local_run_session_aliases (session_id, run_id, created_at)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(session_id, run_id) DO NOTHING",
    )?;
    for (run_id, updated_at, meta_raw) in existing {
        for alias in extract_meta_session_aliases(&meta_raw) {
            insert.execute(params![alias, run_id, updated_at])?;
        }
    }
    Ok(())
}

fn extract_meta_session_aliases(meta_raw: &str) -> Vec<String> {
    serde_json::from_str::<serde_json::Value>(meta_raw)
        .ok()
        .and_then(|v| {
            v.get("previous_session_ids")
                .and_then(|arr| arr.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|item| item.as_str().map(str::to_owned))
                        .collect()
                })
        })
        .unwrap_or_default()
}

fn migrate_v1_to_v2(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(local_runs)")?;
    let has_col = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(std::result::Result::ok)
        .any(|name| name == "process_identity_json");
    if !has_col {
        conn.execute_batch("ALTER TABLE local_runs ADD COLUMN process_identity_json TEXT;")?;
    }
    Ok(())
}

fn migrate_v2_to_v3(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(worktrees)")?;
    let cols: std::collections::BTreeSet<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(std::result::Result::ok)
        .collect();
    if !cols.contains("cleanup_attempts") {
        conn.execute_batch(
            "ALTER TABLE worktrees ADD COLUMN cleanup_attempts INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    if !cols.contains("next_cleanup_retry_at") {
        conn.execute_batch("ALTER TABLE worktrees ADD COLUMN next_cleanup_retry_at INTEGER;")?;
    }
    if !cols.contains("last_cleanup_error") {
        conn.execute_batch("ALTER TABLE worktrees ADD COLUMN last_cleanup_error TEXT;")?;
    }
    Ok(())
}

const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS local_runs (
    run_id           TEXT PRIMARY KEY,
    task_id          TEXT,
    board            TEXT NOT NULL,
    kind             TEXT NOT NULL,
    runner           TEXT NOT NULL,
    session_id       TEXT,
    worktree_path    TEXT,
    branch           TEXT,
    cost_units       INTEGER NOT NULL DEFAULT 2,
    pid              INTEGER,
    state            TEXT NOT NULL,
    lease_expires_at INTEGER,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    meta_json        TEXT
);
CREATE INDEX IF NOT EXISTS idx_local_runs_state ON local_runs (state);
CREATE INDEX IF NOT EXISTS idx_local_runs_task ON local_runs (task_id);
CREATE INDEX IF NOT EXISTS idx_local_runs_session ON local_runs (session_id);

CREATE TABLE IF NOT EXISTS resource_ledger (
    entry_id   TEXT PRIMARY KEY,
    origin     TEXT NOT NULL CHECK (origin IN ('managed', 'interactive')),
    agent_id   TEXT,
    run_id     TEXT,
    cost_units INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_resource_ledger_origin ON resource_ledger (origin);

CREATE TABLE IF NOT EXISTS sticky_wakes (
    agent_id   TEXT PRIMARY KEY,
    queue_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS unsure_sends (
    agent_id          TEXT NOT NULL,
    digest            TEXT NOT NULL,
    wakes_json        TEXT NOT NULL,
    since_ms          INTEGER NOT NULL,
    read_after_ms     INTEGER,
    failed_delay_secs INTEGER,
    PRIMARY KEY (agent_id, digest)
);

CREATE TABLE IF NOT EXISTS worktrees (
    id           TEXT PRIMARY KEY,
    repo_slug    TEXT NOT NULL,
    repo_root    TEXT NOT NULL,
    path         TEXT NOT NULL,
    branch       TEXT NOT NULL,
    base         TEXT NOT NULL,
    status       TEXT NOT NULL,
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER NOT NULL,
    cleanup_note TEXT
);

CREATE TABLE IF NOT EXISTS event_cursor (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    last_seq   INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_state (
    key        TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS telemetry_outbox (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    kind          TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 0,
    next_retry_at INTEGER NOT NULL,
    created_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_telemetry_outbox_due ON telemetry_outbox (next_retry_at);
";

fn upsert_unsure_send_tx(
    tx: &rusqlite::Transaction<'_>,
    agent_id: &str,
    digest: &str,
    wakes_json: &str,
    since_ms: i64,
    read_after_ms: Option<i64>,
    failed_delay_secs: Option<i64>,
) -> Result<()> {
    tx.execute(
        "INSERT INTO unsure_sends \
         (agent_id, digest, wakes_json, since_ms, read_after_ms, failed_delay_secs) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT(agent_id, digest) DO UPDATE SET \
           wakes_json = excluded.wakes_json, \
           since_ms = excluded.since_ms, \
           read_after_ms = excluded.read_after_ms, \
           failed_delay_secs = excluded.failed_delay_secs \
         WHERE unsure_sends.wakes_json IS NOT excluded.wakes_json \
            OR unsure_sends.since_ms IS NOT excluded.since_ms \
            OR unsure_sends.read_after_ms IS NOT excluded.read_after_ms \
            OR unsure_sends.failed_delay_secs IS NOT excluded.failed_delay_secs",
        params![
            agent_id,
            digest,
            wakes_json,
            since_ms,
            read_after_ms,
            failed_delay_secs,
        ],
    )?;
    Ok(())
}

fn write_watch_state_tx(
    tx: &rusqlite::Transaction<'_>,
    state: &WatchState,
    now: Timestamp,
) -> Result<()> {
    let now_ms = ts_ms(now);

    // 1. event_cursor (skip update when unchanged)
    tx.execute(
        "INSERT INTO event_cursor (id, last_seq, updated_at) VALUES (1, ?1, ?2)
         ON CONFLICT(id) DO UPDATE SET last_seq = excluded.last_seq, updated_at = excluded.updated_at
         WHERE event_cursor.last_seq IS NOT excluded.last_seq",
        params![state.last_seq, now_ms],
    )?;

    // 2. sticky_wakes (diff-based upsert + targeted deletes instead of full-table wipe)
    let existing_wakes: Vec<String> = {
        let mut stmt = tx.prepare("SELECT agent_id FROM sticky_wakes")?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut active_wake_agents = std::collections::BTreeSet::new();
    {
        let mut stmt = tx.prepare(
            "INSERT INTO sticky_wakes (agent_id, queue_json, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(agent_id) DO UPDATE SET
               queue_json = excluded.queue_json,
               updated_at = excluded.updated_at
             WHERE sticky_wakes.queue_json IS NOT excluded.queue_json",
        )?;
        for (agent, queue) in &state.wakes {
            if queue.wakes.is_empty() {
                continue;
            }
            active_wake_agents.insert(agent.as_str());
            let json = serde_json::to_string(queue)?;
            stmt.execute(params![agent.as_str(), json, now_ms])?;
        }
    }
    for agent_id in existing_wakes {
        if !active_wake_agents.contains(agent_id.as_str()) {
            tx.execute("DELETE FROM sticky_wakes WHERE agent_id = ?1", [agent_id])?;
        }
    }

    // 3. unsure_sends (diff-based upsert + targeted deletes instead of full-table wipe)
    let existing_unsure: Vec<(String, String)> = {
        let mut stmt = tx.prepare("SELECT agent_id, digest FROM unsure_sends")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut active_unsure = std::collections::BTreeSet::new();
    for (agent, unsure) in &state.unsure_wakes {
        let read_after = unsure.read_after.map(ts_ms);
        for msg in &unsure.messages {
            if msg.wakes.is_empty() {
                continue;
            }
            active_unsure.insert((agent.as_str(), msg.digest.as_str()));
            let wakes_json = serde_json::to_string(&msg.wakes)?;
            upsert_unsure_send_tx(
                tx,
                agent.as_str(),
                &msg.digest,
                &wakes_json,
                ts_ms(msg.since),
                read_after,
                unsure.failed_delay_secs,
            )?;
        }
    }
    for (agent_id, digest) in existing_unsure {
        if !active_unsure.contains(&(agent_id.as_str(), digest.as_str())) {
            tx.execute(
                "DELETE FROM unsure_sends WHERE agent_id = ?1 AND digest = ?2",
                params![agent_id, digest],
            )?;
        }
    }

    // 4. Structured KV keys (each skips writing when value_json is unchanged)
    set_kv_json(tx, "retry", &state.retry, now_ms)?;
    set_kv_json(tx, "usage_full_until", &state.usage_full_until, now_ms)?;
    set_kv_json(tx, "workers", &state.workers, now_ms)?;
    set_kv_json(tx, "worker_retry", &state.worker_retry, now_ms)?;
    set_kv_json(tx, "worker_skips", &state.worker_skips, now_ms)?;
    set_kv_json(
        tx,
        "pending_empty_worktrees",
        &state.pending_empty_worktrees,
        now_ms,
    )?;
    set_kv_json(tx, "usage_stops", &state.usage_stops, now_ms)?;
    set_kv_json(tx, "holds", &state.holds, now_ms)?;
    set_kv_json(tx, "hold_notes", &state.hold_notes, now_ms)?;
    set_kv_json(tx, "idle_notices", &state.idle_notices, now_ms)?;
    set_kv_json(tx, "owed", &state.owed, now_ms)?;
    set_kv_json(tx, "judges", &state.judges, now_ms)?;
    set_kv_json(tx, "judge_retry", &state.judge_retry, now_ms)?;
    set_kv_json(tx, "merges", &state.merges, now_ms)?;
    set_kv_json(tx, "managed_runs", &state.managed_runs, now_ms)?;
    set_kv_json(tx, "goal_due", &state.goal_due, now_ms)?;
    set_kv_json(tx, "pause_interrupts", &state.pause_interrupts, now_ms)?;
    Ok(())
}

/// Seeds `local_runs` rows for any in-flight workers/judges imported during one-time
/// migration from `watch.json`, and stamps their generated `run_id` onto `state` so later
/// lifecycle transitions update the matching `local_runs` rows cleanly.
fn seed_local_runs_from_watch_tx(
    tx: &rusqlite::Transaction<'_>,
    state: &mut WatchState,
    now: Timestamp,
) -> Result<()> {
    for (task_id, worker) in &mut state.workers {
        let run_id = worker.run_id.clone().unwrap_or_else(|| {
            format!(
                "migrated-worker-{task_id}-{}",
                worker.started_at.timestamp_millis()
            )
        });
        worker.run_id = Some(run_id.clone());
        let run = LocalRunRecord {
            run_id,
            task_id: Some(task_id.clone()),
            board: task_id.board(),
            kind: "worker".to_owned(),
            runner: worker.runner.clone().unwrap_or_else(|| "t3".to_owned()),
            session_id: worker.thread.clone(),
            worktree_path: worker.worktree_path.clone(),
            branch: worker.branch.clone(),
            cost_units: worker
                .cost_units
                .unwrap_or(crate::daemon::device::STANDARD_RUN_UNITS),
            pid: None,
            process_identity: None,
            state: if worker.thread.is_some() {
                LocalRunState::Running
            } else {
                LocalRunState::Intent
            },
            lease_expires_at: None,
            created_at: worker.started_at,
            updated_at: now,
            meta_json: serde_json::to_string(worker).ok(),
        };
        upsert_local_run_tx(tx, &run)?;
    }
    for (idx, judge) in state.judges.iter_mut().enumerate() {
        let run_id = judge.run_id.clone().unwrap_or_else(|| {
            format!(
                "migrated-judge-{}-{}-{idx}",
                judge.board,
                judge.started_at.timestamp_millis()
            )
        });
        judge.run_id = Some(run_id.clone());
        let run = LocalRunRecord {
            run_id,
            task_id: judge.tasks.first().cloned(),
            board: judge.board.clone(),
            kind: judge_kind_str(judge.kind).to_owned(),
            runner: judge.runner.clone().unwrap_or_else(|| "t3".to_owned()),
            session_id: judge.thread.clone(),
            worktree_path: judge.worktree_path.clone(),
            branch: None,
            cost_units: crate::daemon::device::cost_units_for_judge(judge.kind),
            pid: None,
            process_identity: None,
            state: if judge.thread.is_some() {
                LocalRunState::Running
            } else {
                LocalRunState::Intent
            },
            lease_expires_at: None,
            created_at: judge.started_at,
            updated_at: now,
            meta_json: serde_json::to_string(judge).ok(),
        };
        upsert_local_run_tx(tx, &run)?;
    }
    Ok(())
}

fn judge_kind_str(kind: board_proto::JudgeKind) -> &'static str {
    match kind {
        board_proto::JudgeKind::Review => "review",
        board_proto::JudgeKind::Verdict => "verdict",
        board_proto::JudgeKind::Triage => "triage",
        board_proto::JudgeKind::Goal => "goal",
    }
}

fn upsert_local_run_tx(tx: &rusqlite::Transaction<'_>, run: &LocalRunRecord) -> Result<()> {
    let process_identity_json = run
        .process_identity
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .context("serializing process_identity")?;
    tx.execute(
        "INSERT INTO local_runs (
            run_id, task_id, board, kind, runner, session_id, worktree_path, branch,
            cost_units, pid, state, lease_expires_at, created_at, updated_at, meta_json,
            process_identity_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
         ON CONFLICT(run_id) DO UPDATE SET
            task_id = excluded.task_id,
            board = excluded.board,
            kind = excluded.kind,
            runner = excluded.runner,
            session_id = excluded.session_id,
            worktree_path = excluded.worktree_path,
            branch = excluded.branch,
            cost_units = excluded.cost_units,
            pid = excluded.pid,
            state = excluded.state,
            lease_expires_at = excluded.lease_expires_at,
            updated_at = excluded.updated_at,
            meta_json = excluded.meta_json,
            process_identity_json = excluded.process_identity_json",
        params![
            run.run_id,
            run.task_id.as_ref().map(TaskId::as_str),
            run.board.as_str(),
            run.kind,
            run.runner,
            run.session_id,
            run.worktree_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            run.branch,
            i64::from(run.cost_units),
            run.pid.map(i64::from),
            run.state.as_str(),
            run.lease_expires_at.map(ts_ms),
            ts_ms(run.created_at),
            ts_ms(run.updated_at),
            run.meta_json,
            process_identity_json,
        ],
    )?;
    if let Some(meta_raw) = run.meta_json.as_deref() {
        let aliases = extract_meta_session_aliases(meta_raw);
        if !aliases.is_empty() {
            let mut stmt = tx.prepare(
                "INSERT INTO local_run_session_aliases (session_id, run_id, created_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(session_id, run_id) DO NOTHING",
            )?;
            let updated = ts_ms(run.updated_at);
            for alias in aliases {
                stmt.execute(params![alias, run.run_id, updated])?;
            }
        }
    }
    Ok(())
}

fn local_run_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalRunRecord> {
    let task_id_raw: Option<String> = r.get(1)?;
    let board_raw: String = r.get(2)?;
    let worktree_raw: Option<String> = r.get(6)?;
    let cost_raw: i64 = r.get(8)?;
    let pid_raw: Option<i64> = r.get(9)?;
    let state_raw: String = r.get(10)?;
    let lease_raw: Option<i64> = r.get(11)?;
    let created_raw: i64 = r.get(12)?;
    let updated_raw: i64 = r.get(13)?;
    let process_identity_raw: Option<String> = r.get(15)?;
    let process_identity = process_identity_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<ProcessIdentity>(raw).ok());

    let board = board_raw.parse::<BoardSlug>().map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, Box::new(err))
    })?;
    let task_id = match task_id_raw {
        Some(raw) => Some(raw.parse::<TaskId>().map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(err))
        })?),
        None => None,
    };
    Ok(LocalRunRecord {
        run_id: r.get(0)?,
        task_id,
        board,
        kind: r.get(3)?,
        runner: r.get(4)?,
        session_id: r.get(5)?,
        worktree_path: worktree_raw.map(PathBuf::from),
        branch: r.get(7)?,
        cost_units: u32::try_from(cost_raw.max(0)).unwrap_or(u32::MAX),
        pid: pid_raw.and_then(|p| u32::try_from(p).ok()),
        process_identity,
        state: LocalRunState::parse(&state_raw),
        lease_expires_at: lease_raw.map(ms_ts),
        created_at: ms_ts(created_raw),
        updated_at: ms_ts(updated_raw),
        meta_json: r.get(14)?,
    })
}

fn upsert_worktree_tx(tx: &rusqlite::Transaction<'_>, record: &WorktreeRecord) -> Result<()> {
    tx.execute(
        "INSERT INTO worktrees (
            id, repo_slug, repo_root, path, branch, base, status,
            created_at, last_used_at, cleanup_note,
            cleanup_attempts, next_cleanup_retry_at, last_cleanup_error
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(id) DO UPDATE SET
            repo_slug = excluded.repo_slug,
            repo_root = excluded.repo_root,
            path = excluded.path,
            branch = excluded.branch,
            base = excluded.base,
            status = excluded.status,
            created_at = excluded.created_at,
            last_used_at = excluded.last_used_at,
            cleanup_note = excluded.cleanup_note,
            cleanup_attempts = excluded.cleanup_attempts,
            next_cleanup_retry_at = excluded.next_cleanup_retry_at,
            last_cleanup_error = excluded.last_cleanup_error",
        params![
            record.id,
            record.repo_slug,
            record.repo_root.to_string_lossy().into_owned(),
            record.path.to_string_lossy().into_owned(),
            record.branch,
            record.base,
            worktree_status_str(record.status),
            ts_ms(record.created_at),
            ts_ms(record.last_used_at),
            record.cleanup_note,
            i64::from(record.cleanup_attempts),
            record.next_cleanup_retry_at.map(ts_ms),
            record.last_cleanup_error,
        ],
    )?;
    Ok(())
}

fn worktree_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<WorktreeRecord> {
    let attempts_raw: i64 = r.get(10)?;
    let next_retry_raw: Option<i64> = r.get(11)?;
    Ok(WorktreeRecord {
        id: r.get(0)?,
        repo_slug: r.get(1)?,
        repo_root: PathBuf::from(r.get::<_, String>(2)?),
        path: PathBuf::from(r.get::<_, String>(3)?),
        branch: r.get(4)?,
        base: r.get(5)?,
        status: parse_worktree_status(&r.get::<_, String>(6)?),
        created_at: ms_ts(r.get(7)?),
        last_used_at: ms_ts(r.get(8)?),
        cleanup_note: r.get(9)?,
        cleanup_attempts: u32::try_from(attempts_raw.max(0)).unwrap_or(u32::MAX),
        next_cleanup_retry_at: next_retry_raw.map(ms_ts),
        last_cleanup_error: r.get(12)?,
    })
}

fn worktree_status_str(status: WorktreeStatus) -> &'static str {
    match status {
        WorktreeStatus::Active => "active",
        WorktreeStatus::Released => "released",
        WorktreeStatus::DirtySkipped => "dirty_skipped",
        WorktreeStatus::Kept => "kept",
        WorktreeStatus::CleanupError => "cleanup_error",
        WorktreeStatus::CleanupParked => "cleanup_parked",
        WorktreeStatus::Unknown => "unknown",
    }
}

fn parse_worktree_status(raw: &str) -> WorktreeStatus {
    match raw {
        "active" => WorktreeStatus::Active,
        "released" => WorktreeStatus::Released,
        "dirty_skipped" => WorktreeStatus::DirtySkipped,
        "kept" => WorktreeStatus::Kept,
        "cleanup_error" => WorktreeStatus::CleanupError,
        "cleanup_parked" => WorktreeStatus::CleanupParked,
        _ => WorktreeStatus::Unknown,
    }
}

fn parse_legacy_worktrees_json(bytes: &[u8]) -> Result<Vec<WorktreeRecord>> {
    let root: serde_json::Value = serde_json::from_slice(bytes)?;
    let Some(records) = root.get("records").and_then(|v| v.as_object()) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for (key, value) in records {
        match serde_json::from_value::<WorktreeRecord>(value.clone()) {
            Ok(rec) => out.push(rec),
            Err(err) => {
                tracing::warn!("worktree migration: skipped unreadable entry {key:?}: {err}");
            }
        }
    }
    Ok(out)
}

fn get_kv_raw(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT value_json FROM kv_state WHERE key = ?1",
        [key],
        |r| r.get(0),
    )
    .optional()
    .map_err(Into::into)
}

fn set_kv_raw(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    value_json: &str,
    now_ms: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO kv_state (key, value_json, updated_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(key) DO UPDATE SET
           value_json = excluded.value_json,
           updated_at = excluded.updated_at
         WHERE kv_state.value_json IS NOT excluded.value_json",
        params![key, value_json, now_ms],
    )?;
    Ok(())
}

fn set_kv_json<T: Serialize>(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    value: &T,
    now_ms: i64,
) -> Result<()> {
    let json = serde_json::to_string(value)?;
    set_kv_raw(tx, key, &json, now_ms)
}

fn ts_ms(ts: Timestamp) -> i64 {
    ts.timestamp_millis()
}

#[allow(clippy::disallowed_methods)] // fallback when stored ms is out of range
fn ms_ts(ms: i64) -> Timestamp {
    Timestamp::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::{IdleNotice, JudgeRetry, JudgeRun, Merge, Owed, WakeAbout, Worker};
    use board_proto::JudgeKind;
    use chrono::TimeDelta;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_timestamp(1_800_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn opens_with_wal_mode_and_schema_version() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let db = LocalDb::open_for_home(&home).unwrap();
        let (mode, version) = db.pragmas().unwrap();
        assert_eq!(mode.to_lowercase(), "wal");
        assert_eq!(version, SCHEMA_VERSION);
        assert!(LocalDb::path_for(&home).exists());
    }

    #[test]
    fn migrates_watch_json_and_worktrees_json_once_and_renames_backups() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        std::fs::create_dir_all(home.state_dir()).unwrap();

        let agent: AgentId = "t3:worker-1".parse().unwrap();
        let task: TaskId = "factory-42".parse().unwrap();
        let board: BoardSlug = "factory".parse().unwrap();

        let mut legacy_watch = WatchState {
            last_seq: Some(123),
            usage_full_until: Some(at(3600)),
            ..WatchState::default()
        };
        legacy_watch.wakes.insert(
            agent.clone(),
            WakeQueue {
                wakes: vec![Wake {
                    board: board.clone(),
                    about: WakeAbout::Unblocked {
                        done: "factory-1".parse().unwrap(),
                        task: task.clone(),
                    },
                    queued_at: at(10),
                    forwarded: false,
                    resent: false,
                }],
                backoff: None,
            },
        );
        legacy_watch.unsure_wakes.insert(
            agent.clone(),
            UnsureWakes {
                messages: vec![UnsureMessage {
                    digest: "0123456789abcdef".to_owned(),
                    wakes: vec![Wake {
                        board: board.clone(),
                        about: WakeAbout::Answered {
                            ask: 7,
                            asker: agent.clone(),
                        },
                        queued_at: at(20),
                        forwarded: false,
                        resent: false,
                    }],
                    since: at(25),
                }],
                read_after: Some(at(85)),
                failed_delay_secs: Some(30),
            },
        );
        legacy_watch.workers.insert(
            task.clone(),
            Worker {
                thread: Some("thread-1".to_owned()),
                title: "factory-42 Migrate".to_owned(),
                branch: Some("task/factory-42".to_owned()),
                repo: None,
                project: None,
                runner: Some("t3".to_owned()),
                agent_id: None,
                worktree_id: Some("org-repo/run-1".to_owned()),
                worktree_path: Some(PathBuf::from("/tmp/wt/run-1")),
                run_id: None,
                cost_units: None,
                started_at: at(5),
                claimed: true,
                noted: true,
            },
        );
        legacy_watch.judges.push(JudgeRun {
            board: board.clone(),
            kind: JudgeKind::Review,
            tasks: vec![task.clone()],
            thread: Some("judge-1".to_owned()),
            runner: Some("t3".to_owned()),
            agent_id: None,
            worktree_id: None,
            worktree_path: None,
            run_id: None,
            title: "review factory-42".to_owned(),
            started_at: at(15),
            registered: true,
            noted: true,
            worktree_note: Some("custom note".to_owned()),
            after_merge: false,
        });
        legacy_watch.owed.push(Owed::Answer {
            board: board.clone(),
            ask: 9,
            asker: "claude:old".parse().unwrap(),
            check_gone: true,
            noted: false,
            at: at(30),
        });
        legacy_watch
            .holds
            .insert("worker factory-42".into(), at(35));
        legacy_watch.hold_notes.insert(task.clone(), at(36));
        legacy_watch.idle_notices.insert(
            task.clone(),
            IdleNotice {
                away: agent.clone(),
                since: at(1),
                noticed: at(40),
            },
        );
        legacy_watch.judge_retry.insert(
            "review:factory-42".into(),
            JudgeRetry::timed(at(900), Some(at(12))),
        );
        legacy_watch.merges.insert(
            task.clone(),
            Merge {
                read_at: at(50),
                failed_head: Some("abc123".into()),
                hold: None,
            },
        );
        legacy_watch
            .goal_due
            .insert(board.clone(), Some(task.clone()));
        legacy_watch.worker_retry.insert(task.clone(), at(500));
        legacy_watch.usage_stops.insert(agent.clone(), at(60));

        crate::state::save_named(&home, LEGACY_WATCH_NAME, &legacy_watch).unwrap();

        let wt_record = WorktreeRecord {
            id: "org-repo/run-1".to_owned(),
            repo_slug: "org-repo".to_owned(),
            repo_root: PathBuf::from("/src/repo"),
            path: PathBuf::from("/tmp/wt/run-1"),
            branch: "task/factory-42".to_owned(),
            base: "origin/main".to_owned(),
            status: WorktreeStatus::Active,
            created_at: at(5),
            last_used_at: at(5),
            cleanup_note: None,
            cleanup_attempts: 0,
            next_cleanup_retry_at: None,
            last_cleanup_error: None,
        };
        crate::state::save_named(
            &home,
            WORKTREES_STATE_NAME,
            &serde_json::json!({
                "records": {
                    "org-repo/run-1": wt_record,
                }
            }),
        )
        .unwrap();

        let db = LocalDb::open_for_home(&home).unwrap();
        assert!(!home.state_dir().join("watch.json").exists());
        assert!(home.state_dir().join("watch.json.migrated").exists());
        assert!(!home.state_dir().join("worktrees.json").exists());
        assert!(home.state_dir().join("worktrees.json.migrated").exists());

        let loaded = db.load_watch_state().unwrap();
        // Migration stamps generated `run_id` onto migrated workers & judges so later
        // lifecycle transitions cleanly close their `local_runs` rows.
        assert!(loaded.workers[&task].run_id.is_some());
        assert!(loaded.judges[0].run_id.is_some());
        let mut expected = legacy_watch;
        expected.workers.get_mut(&task).unwrap().run_id = loaded.workers[&task].run_id.clone();
        expected.judges[0].run_id = loaded.judges[0].run_id.clone();
        assert_eq!(loaded, expected);

        // Migrated in-flight workers and judges are seeded into local_runs.
        let runs = db.list_active_local_runs().unwrap();
        assert_eq!(runs.len(), 2);
        assert!(
            runs.iter()
                .any(|r| r.kind == "worker" && r.branch.as_deref() == Some("task/factory-42"))
        );
        assert!(
            runs.iter()
                .any(|r| r.kind == "review" && r.session_id.as_deref() == Some("judge-1"))
        );

        // Worktrees were imported into the SQLite worktrees table.
        let store = SqliteWorktreeStore::new(db);
        let worktrees = store.list().unwrap();
        assert_eq!(worktrees, vec![wt_record]);

        // Legacy array-format `goal_due` (from pre-task-id daemons) still loads cleanly
        // into both `WatchState` JSON deserialization and `daemon.db` kv_state.
        let legacy_watch_state: WatchState =
            serde_json::from_value(serde_json::json!({ "goal_due": ["factory", "docs"] })).unwrap();
        assert_eq!(
            legacy_watch_state.goal_due.get(&"factory".parse().unwrap()),
            Some(&None)
        );
        assert_eq!(
            legacy_watch_state.goal_due.get(&"docs".parse().unwrap()),
            Some(&None)
        );
        let db2 = LocalDb::open_in_memory().unwrap();
        {
            let conn = db2.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO kv_state (key, value_json, updated_at) VALUES ('goal_due', ?1, 0)",
                ["[\"factory\"]"],
            )
            .unwrap();
        }
        let loaded_legacy = db2.load_watch_state().unwrap();
        assert_eq!(
            loaded_legacy.goal_due.get(&"factory".parse().unwrap()),
            Some(&None)
        );
    }

    #[test]
    fn resource_ledger_tracks_weighted_managed_and_interactive_units() {
        let db = LocalDb::open_in_memory().unwrap();
        assert_eq!(db.active_units().unwrap(), 0);
        assert_eq!(db.free_units(12, 2).unwrap(), 10);

        // Managed heavy worker (4) + managed light verdict judge (1) + interactive standard (2).
        db.upsert_resource(&ResourceEntry {
            entry_id: "worker:factory-1".into(),
            origin: ResourceOrigin::Managed,
            agent_id: Some("t3:w1".into()),
            run_id: Some("run-1".into()),
            cost_units: 4,
            updated_at: at(1),
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "judge:verdict-1".into(),
            origin: ResourceOrigin::Managed,
            agent_id: Some("t3:j1".into()),
            run_id: Some("run-2".into()),
            cost_units: 1,
            updated_at: at(2),
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:t3:user-1".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:user-1".into()),
            run_id: None,
            cost_units: 2,
            updated_at: at(3),
        })
        .unwrap();

        assert_eq!(db.active_units().unwrap(), 7);
        assert_eq!(db.active_units_by_origin().unwrap(), (5, 2));
        // Interactive 2u consumes the 2u interactive headroom floor without double-charging:
        // 12 - 5 managed - max(2 interactive, 2 reserve) = 5.
        assert_eq!(db.free_units(12, 2).unwrap(), 5);
        // Saturates cleanly at 0 when over capacity (6 - 5 - max(2, 2) = 0).
        assert_eq!(db.free_units(6, 2).unwrap(), 0);

        // Adding a second interactive session (total 4u interactive > 2u reserve) reduces free:
        // 12 - 5 managed - max(4 interactive, 2 reserve) = 3.
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:t3:user-2".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:user-2".into()),
            run_id: None,
            cost_units: 2,
            updated_at: at(4),
        })
        .unwrap();
        assert_eq!(db.active_units().unwrap(), 9);
        assert_eq!(db.active_units_by_origin().unwrap(), (5, 4));
        assert_eq!(db.free_units(12, 2).unwrap(), 3);

        // Replacing interactive entries leaves managed entries untouched; the 2u reserve floor
        // still keeps 12 - 5 - max(0, 2) = 5 free.
        db.replace_resources_by_origin(ResourceOrigin::Interactive, &[])
            .unwrap();
        assert_eq!(db.active_units().unwrap(), 5);
        assert_eq!(db.active_units_by_origin().unwrap(), (5, 0));
        assert_eq!(db.free_units(12, 2).unwrap(), 5);
    }

    #[test]
    fn free_units_treats_reserve_as_interactive_headroom_floor() {
        let db = LocalDb::open_in_memory().unwrap();
        let insert = |entry_id: &str, origin: ResourceOrigin, cost_units: u32| {
            db.upsert_resource(&ResourceEntry {
                entry_id: entry_id.into(),
                origin,
                agent_id: None,
                run_id: None,
                cost_units,
                updated_at: at(1),
            })
            .unwrap();
        };

        // Baseline runner: max_units = 8, reserve_units = 2 (reserve_runs = 1).
        // 0 managed, 0 interactive => 8 - 0 - max(0, 2) = 6.
        assert_eq!(db.free_units(8, 2).unwrap(), 6);

        // 1u interactive stays under the 2u floor => still 6 free (remaining 1u held as headroom).
        insert("interactive:t3:light", ResourceOrigin::Interactive, 1);
        assert_eq!(db.free_units(8, 2).unwrap(), 6);

        // 2u interactive fills the 2u floor without double-charging => still 6 free.
        db.replace_resources_by_origin(ResourceOrigin::Interactive, &[])
            .unwrap();
        insert("interactive:t3:u1", ResourceOrigin::Interactive, 2);
        assert_eq!(db.free_units(8, 2).unwrap(), 6);

        // 3 interactive sessions (6u) => 8 - 0 - max(6, 2) = 2 free (NOT 0).
        insert("interactive:t3:u2", ResourceOrigin::Interactive, 2);
        insert("interactive:t3:u3", ResourceOrigin::Interactive, 2);
        assert_eq!(db.free_units(8, 2).unwrap(), 2);

        // 4 interactive sessions (8u) => 0 free.
        insert("interactive:t3:u4", ResourceOrigin::Interactive, 2);
        assert_eq!(db.free_units(8, 2).unwrap(), 0);

        // 4u managed + 2u interactive => 8 - 4 - max(2, 2) = 2 free.
        db.replace_resources_by_origin(ResourceOrigin::Interactive, &[])
            .unwrap();
        insert("interactive:t3:u1", ResourceOrigin::Interactive, 2);
        insert("run:m1", ResourceOrigin::Managed, 4);
        assert_eq!(db.free_units(8, 2).unwrap(), 2);

        // 6u managed + 0 interactive => 8 - 6 - max(0, 2) = 0 free (interactive floor preserved).
        db.replace_resources_by_origin(ResourceOrigin::Interactive, &[])
            .unwrap();
        insert("run:m2", ResourceOrigin::Managed, 2);
        assert_eq!(db.free_units(8, 2).unwrap(), 0);

        // reserve_units = 0 disables the floor => 8 - 6 - 0 = 2 free.
        assert_eq!(db.free_units(8, 0).unwrap(), 2);

        // reserve_units > max_units saturates cleanly at 0.
        db.replace_resources_by_origin(ResourceOrigin::Managed, &[])
            .unwrap();
        assert_eq!(db.free_units(2, 4).unwrap(), 0);
    }

    #[test]
    fn telemetry_outbox_enqueues_retries_and_removes() {
        let db = LocalDb::open_in_memory().unwrap();
        let id = db
            .enqueue_telemetry("run_archive", r#"{"run_id":"r1"}"#, at(10))
            .unwrap();
        let due = db.due_telemetry(at(10), 10).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, id);
        assert_eq!(due[0].attempts, 0);

        db.mark_telemetry_retry(id, at(10) + TimeDelta::seconds(60))
            .unwrap();
        assert!(db.due_telemetry(at(30), 10).unwrap().is_empty());
        let due_later = db.due_telemetry(at(70), 10).unwrap();
        assert_eq!(due_later.len(), 1);
        assert_eq!(due_later[0].attempts, 1);

        db.mark_telemetry_sent(id).unwrap();
        assert!(db.due_telemetry(at(100), 10).unwrap().is_empty());
    }

    #[test]
    fn corrupt_single_kv_key_and_duplicate_unsure_digest_never_wipe_or_break_state() {
        let db = LocalDb::open_in_memory().unwrap();
        let agent: AgentId = "t3:worker-dup".parse().unwrap();
        let task: TaskId = "factory-99".parse().unwrap();
        let board: BoardSlug = "factory".parse().unwrap();
        let wake = Wake {
            board,
            about: WakeAbout::Answered {
                ask: 1,
                asker: agent.clone(),
            },
            queued_at: at(10),
            forwarded: false,
            resent: false,
        };
        let mut state = WatchState {
            last_seq: Some(50),
            ..WatchState::default()
        };
        state.workers.insert(
            task.clone(),
            Worker {
                thread: Some("t1".into()),
                title: "factory-99 keep".into(),
                branch: Some("task/factory-99".into()),
                repo: None,
                project: None,
                runner: Some("t3".into()),
                agent_id: None,
                worktree_id: None,
                worktree_path: None,
                run_id: Some("run-99".into()),
                cost_units: Some(2),
                started_at: at(1),
                claimed: true,
                noted: true,
            },
        );
        // Duplicate digest in unsure_wakes must not fail save with UNIQUE constraint violation.
        state.unsure_wakes.insert(
            agent.clone(),
            UnsureWakes {
                messages: vec![
                    UnsureMessage {
                        digest: "deadbeef00000001".into(),
                        wakes: vec![wake.clone()],
                        since: at(10),
                    },
                    UnsureMessage {
                        digest: "deadbeef00000001".into(),
                        wakes: vec![wake],
                        since: at(11),
                    },
                ],
                read_after: None,
                failed_delay_secs: None,
            },
        );
        db.save_watch_state(&state, at(20)).unwrap();

        // Corrupt the `retry` kv_state row directly: workers and last_seq MUST still load!
        {
            let conn = db.lock();
            conn.execute(
                "UPDATE kv_state SET value_json = ?1 WHERE key = 'retry'",
                ["[{\"bad\":\"future-event\"}, \"not-an-event\"]"],
            )
            .unwrap();
        }
        let reloaded = db.load_watch_state().unwrap();
        assert_eq!(reloaded.last_seq, Some(50));
        assert!(reloaded.retry.is_empty());
        assert_eq!(reloaded.workers.len(), 1);
        assert!(reloaded.workers.contains_key(&task));
        assert_eq!(reloaded.unsure_wakes[&agent].messages.len(), 1);
    }

    #[test]
    fn replace_t3_interactive_resources_preserves_passive_hook_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_path(&dir.path().join("daemon.db")).unwrap();
        let now = at(100);
        for (entry_id, agent_id) in [
            ("interactive:claude:sess-1", Some("claude:sess-1")),
            ("interactive:codex:sess-2", Some("codex:sess-2")),
            ("interactive:opencode:sess-3", Some("opencode:sess-3")),
            ("interactive:antigravity:sess-4", Some("antigravity:sess-4")),
            ("interactive:t3:stale-t3", Some("t3:stale-t3")),
            ("interactive:legacy-unprefixed", None),
        ] {
            db.upsert_resource(&ResourceEntry {
                entry_id: entry_id.to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: agent_id.map(str::to_owned),
                run_id: None,
                cost_units: 2,
                updated_at: now,
            })
            .unwrap();
        }
        db.upsert_resource(&ResourceEntry {
            entry_id: "run:run-managed-1".to_owned(),
            origin: ResourceOrigin::Managed,
            agent_id: Some("t3:managed-1".to_owned()),
            run_id: Some("run-managed-1".to_owned()),
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();

        db.replace_t3_interactive_resources(&[ResourceEntry {
            entry_id: "interactive:t3:live-t3".to_owned(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:live-t3".to_owned()),
            run_id: None,
            cost_units: 2,
            updated_at: at(105),
        }])
        .unwrap();

        let ids: Vec<String> = db
            .list_resources()
            .unwrap()
            .into_iter()
            .map(|r| r.entry_id)
            .collect();
        assert_eq!(
            ids,
            vec![
                "interactive:antigravity:sess-4",
                "interactive:claude:sess-1",
                "interactive:codex:sess-2",
                "interactive:opencode:sess-3",
                "interactive:t3:live-t3",
                "run:run-managed-1",
            ]
        );
    }

    #[test]
    fn replace_interactive_host_resources_scopes_by_host_source_and_clears_stale_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_path(&dir.path().join("daemon.db")).unwrap();
        let now = at(200);
        for (entry_id, agent_id) in [
            ("interactive:claude:sess-1", Some("claude:sess-1")),
            ("interactive:codex:sess-2", Some("codex:sess-2")),
            ("interactive:opencode:sess-3", Some("opencode:sess-3")),
            ("interactive:antigravity:sess-4", Some("antigravity:sess-4")),
            ("interactive:t3:live-t3", Some("t3:live-t3")),
            ("interactive:legacy-unprefixed", None),
            ("interactive:orca:stale-1", Some("orca:stale-1")),
            ("interactive:orca:stale-2", Some("orca:stale-2")),
        ] {
            db.upsert_resource(&ResourceEntry {
                entry_id: entry_id.to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: agent_id.map(str::to_owned),
                run_id: None,
                cost_units: 2,
                updated_at: now,
            })
            .unwrap();
        }
        db.upsert_resource(&ResourceEntry {
            entry_id: "run:run-managed-acp".to_owned(),
            origin: ResourceOrigin::Managed,
            agent_id: Some("antigravity:managed-1".to_owned()),
            run_id: Some("run-managed-acp".to_owned()),
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();

        db.replace_interactive_host_resources(
            AgentSource::Orca,
            &[ResourceEntry {
                entry_id: "interactive:orca:live-orca".to_owned(),
                origin: ResourceOrigin::Interactive,
                agent_id: Some("orca:live-orca".to_owned()),
                run_id: None,
                cost_units: 2,
                updated_at: at(205),
            }],
        )
        .unwrap();

        let ids: Vec<String> = db
            .list_resources()
            .unwrap()
            .into_iter()
            .map(|r| r.entry_id)
            .collect();
        assert_eq!(
            ids,
            vec![
                "interactive:antigravity:sess-4",
                "interactive:claude:sess-1",
                "interactive:codex:sess-2",
                "interactive:legacy-unprefixed",
                "interactive:opencode:sess-3",
                "interactive:orca:live-orca",
                "interactive:t3:live-t3",
                "run:run-managed-acp",
            ]
        );

        // Clearing Orca rows (e.g. when Orca desktop app closes) removes only `interactive:orca:*`.
        db.replace_interactive_host_resources(AgentSource::Orca, &[])
            .unwrap();
        let ids_after_clear: Vec<String> = db
            .list_resources()
            .unwrap()
            .into_iter()
            .map(|r| r.entry_id)
            .collect();
        assert_eq!(
            ids_after_clear,
            vec![
                "interactive:antigravity:sess-4",
                "interactive:claude:sess-1",
                "interactive:codex:sess-2",
                "interactive:legacy-unprefixed",
                "interactive:opencode:sess-3",
                "interactive:t3:live-t3",
                "run:run-managed-acp",
            ]
        );
    }

    #[test]
    fn telemetry_outbox_list_and_update_payload_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_path(&dir.path().join("daemon.db")).unwrap();
        let id = db
            .enqueue_telemetry("transcript_archive", r#"{"run_id":"run-1"}"#, at(10))
            .unwrap();
        let _other = db
            .enqueue_telemetry("other_kind", r#"{"x":1}"#, at(11))
            .unwrap();

        let listed = db.list_telemetry_by_kind("transcript_archive").unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, id);

        db.update_telemetry_payload(
            id,
            r#"{"run_id":"run-1","uploaded_uri":"s3://archive-bucket/runs/b/run-1.jsonl"}"#,
        )
        .unwrap();
        let due = db.due_telemetry(at(20), 10).unwrap();
        let updated = due.iter().find(|i| i.id == id).unwrap();
        assert!(
            updated
                .payload_json
                .contains("s3://archive-bucket/runs/b/run-1.jsonl")
        );
    }

    #[test]
    fn migrates_v1_daemon_db_to_v2_and_persists_process_identity_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("daemon.db");

        // Build a legacy schema v1 database without `process_identity_json`.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            conn.execute_batch("PRAGMA user_version = 1;").unwrap();
            conn.execute(
                "INSERT INTO local_runs (
                    run_id, task_id, board, kind, runner, session_id, worktree_path, branch,
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, meta_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    "legacy-run-1",
                    "factory-1",
                    "factory",
                    "worker",
                    "acp",
                    "acp-legacy-sess",
                    "/tmp/wt",
                    "task/factory-1",
                    2i64,
                    4242i64,
                    "running",
                    Option::<i64>::None,
                    ts_ms(at(10)),
                    ts_ms(at(11)),
                    Option::<String>::None,
                ],
            )
            .unwrap();
        }

        // Opening through LocalDb migrates v1 -> v2 cleanly and preserves legacy rows with
        // `process_identity: None`.
        let db = LocalDb::open_path(&db_path).unwrap();
        let (_, version) = db.pragmas().unwrap();
        assert_eq!(version, SCHEMA_VERSION);

        let legacy = db
            .get_local_run("legacy-run-1")
            .unwrap()
            .expect("legacy row preserved");
        assert_eq!(legacy.pid, Some(4242));
        assert_eq!(legacy.process_identity, None);

        // Persisting a new process identity alongside pid round-trips cleanly.
        let id1 = ProcessIdentity {
            boot_session: "boot-1".to_owned(),
            start_time: "12345".to_owned(),
            executable: Some("/usr/local/bin/acp".to_owned()),
            argv_fingerprint: Some("deadbeef".to_owned()),
        };
        db.update_local_run_runtime(
            "legacy-run-1",
            LocalRunState::Running,
            None,
            Some(5000),
            Some(&id1),
            false,
            at(20),
        )
        .unwrap();
        let updated = db.get_local_run("legacy-run-1").unwrap().unwrap();
        assert_eq!(updated.pid, Some(5000));
        assert_eq!(updated.process_identity.as_ref(), Some(&id1));

        // Replacing pid with None identity does NOT keep stale identity from previous pid.
        db.update_local_run_runtime(
            "legacy-run-1",
            LocalRunState::Running,
            None,
            Some(5001),
            None,
            false,
            at(25),
        )
        .unwrap();
        let replaced = db.get_local_run("legacy-run-1").unwrap().unwrap();
        assert_eq!(replaced.pid, Some(5001));
        assert_eq!(replaced.process_identity, None);

        // Clearing pid also clears process_identity atomically.
        db.update_local_run_runtime(
            "legacy-run-1",
            LocalRunState::Running,
            None,
            Some(5002),
            Some(&id1),
            false,
            at(30),
        )
        .unwrap();
        db.update_local_run_runtime(
            "legacy-run-1",
            LocalRunState::Finished,
            None,
            None,
            None,
            true,
            at(35),
        )
        .unwrap();
        let cleared = db.get_local_run("legacy-run-1").unwrap().unwrap();
        assert_eq!(cleared.pid, None);
        assert_eq!(cleared.process_identity, None);

        // record_local_run_pending_terminal_sync with clear_pid=true clears process_identity too.
        db.update_local_run_runtime(
            "legacy-run-1",
            LocalRunState::Running,
            None,
            Some(5003),
            Some(&id1),
            false,
            at(40),
        )
        .unwrap();
        assert!(
            db.record_local_run_pending_terminal_sync(
                "legacy-run-1",
                &serde_json::json!({"server_state": "failed"}),
                true,
                at(45),
            )
            .unwrap()
        );
        let synced = db.get_local_run("legacy-run-1").unwrap().unwrap();
        assert_eq!(synced.pid, None);
        assert_eq!(synced.process_identity, None);
    }

    #[test]
    fn migrates_v2_daemon_db_to_v3_and_persists_worktree_cleanup_retry_state() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("daemon.db");

        // Build a legacy schema v2 database without the v3 cleanup retry columns.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            migrate_v1_to_v2(&conn).unwrap();
            conn.execute_batch("PRAGMA user_version = 2;").unwrap();
            conn.execute(
                "INSERT INTO worktrees (
                    id, repo_slug, repo_root, path, branch, base, status,
                    created_at, last_used_at, cleanup_note
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    "org-repo/run-legacy",
                    "org-repo",
                    "/src/repo",
                    "/tmp/wt/run-legacy",
                    "review/agent-board-872",
                    "origin/main",
                    "cleanup_error",
                    ts_ms(at(10)),
                    ts_ms(at(20)),
                    Some("legacy failure"),
                ],
            )
            .unwrap();
        }

        // Opening through LocalDb migrates v2 -> v3 and defaults retry columns cleanly.
        let db = LocalDb::open_path(&db_path).unwrap();
        let (_, version) = db.pragmas().unwrap();
        assert_eq!(version, SCHEMA_VERSION);

        let store = SqliteWorktreeStore::new(db);
        let legacy = store
            .get("org-repo/run-legacy")
            .unwrap()
            .expect("legacy worktree row preserved");
        assert_eq!(legacy.status, WorktreeStatus::CleanupError);
        assert_eq!(legacy.cleanup_attempts, 0);
        assert_eq!(legacy.next_cleanup_retry_at, None);
        assert_eq!(legacy.last_cleanup_error, None);

        // Round-trip transient backoff metadata and terminal CleanupParked status.
        let mut retrying = legacy.clone();
        retrying.cleanup_attempts = 2;
        retrying.next_cleanup_retry_at = Some(at(120));
        retrying.last_cleanup_error = Some("index.lock busy".to_owned());
        store.upsert(retrying.clone()).unwrap();
        assert_eq!(store.get(&retrying.id).unwrap(), Some(retrying.clone()));

        let mut parked = retrying;
        parked.status = WorktreeStatus::CleanupParked;
        parked.cleanup_attempts = 5;
        parked.next_cleanup_retry_at = None;
        store.upsert(parked.clone()).unwrap();
        assert_eq!(store.get(&parked.id).unwrap(), Some(parked));
    }

    #[test]
    fn list_local_runs_for_task_returns_newest_first_for_matching_task() {
        let db = LocalDb::open_in_memory().unwrap();
        let board: BoardSlug = "agent-board".parse().unwrap();
        let task_a: TaskId = "agent-board-506".parse().unwrap();
        let task_b: TaskId = "agent-board-999".parse().unwrap();

        let make =
            |run_id: &str, task: &TaskId, kind: &str, created: i64, updated: i64| LocalRunRecord {
                run_id: run_id.to_owned(),
                task_id: Some(task.clone()),
                board: board.clone(),
                kind: kind.to_owned(),
                runner: "acp".to_owned(),
                session_id: None,
                worktree_path: Some(PathBuf::from(format!("/wt/{run_id}"))),
                branch: None,
                cost_units: 2,
                pid: None,
                process_identity: None,
                state: LocalRunState::Finished,
                lease_expires_at: None,
                created_at: at(created),
                updated_at: at(updated),
                meta_json: None,
            };

        db.upsert_local_run(&make("run-w1", &task_a, "worker", 10, 20))
            .unwrap();
        db.upsert_local_run(&make("run-other", &task_b, "worker", 15, 99))
            .unwrap();
        db.upsert_local_run(&make("run-r1", &task_a, "review", 25, 40))
            .unwrap();
        db.upsert_local_run(&make("run-w2", &task_a, "worker", 45, 60))
            .unwrap();

        let rows = db.list_local_runs_for_task(&task_a).unwrap();
        let ids: Vec<&str> = rows.iter().map(|r| r.run_id.as_str()).collect();
        assert_eq!(ids, vec!["run-w2", "run-r1", "run-w1"]);
    }

    #[test]
    fn migrates_v3_aliases_and_uses_index_without_meta_json_table_scan() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("daemon.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(SCHEMA_V1).unwrap();
            migrate_v1_to_v2(&conn).unwrap();
            migrate_v2_to_v3(&conn).unwrap();
            conn.execute_batch("PRAGMA user_version = 3;").unwrap();
            conn.execute(
                "INSERT INTO local_runs (
                    run_id, task_id, board, kind, runner, session_id, worktree_path, branch,
                    cost_units, pid, state, lease_expires_at, created_at, updated_at, meta_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, 2, NULL, 'running', NULL, ?7, ?8, ?9)",
                params![
                    "run-legacy-alias",
                    "agent-board-794",
                    "agent-board",
                    "worker",
                    "acp",
                    "sess-current",
                    ts_ms(at(10)),
                    ts_ms(at(20)),
                    r#"{"previous_session_ids":["sess-old-1","sess-old-2"]}"#,
                ],
            )
            .unwrap();
        }

        let db = LocalDb::open_path(&db_path).unwrap();
        let (_, version) = db.pragmas().unwrap();
        assert_eq!(version, SCHEMA_VERSION);

        // Migrated aliases resolve without scanning `local_runs`.
        let found = db
            .get_local_run_by_session("sess-old-2")
            .unwrap()
            .expect("legacy alias backfilled");
        assert_eq!(found.run_id, "run-legacy-alias");

        // Newly recorded aliases also populate the indexed table.
        db.record_local_run_session_alias("run-legacy-alias", "sess-old-3", at(30))
            .unwrap();
        let found3 = db
            .get_local_run_by_session("sess-old-3")
            .unwrap()
            .expect("new alias indexed");
        assert_eq!(found3.run_id, "run-legacy-alias");

        // Verify EXPLAIN QUERY PLAN uses the alias PK instead of scanning local_runs.
        let plan: Vec<String> = {
            let conn = db.lock();
            let mut stmt = conn
                .prepare(
                    "EXPLAIN QUERY PLAN \
                     SELECT r.run_id FROM local_run_session_aliases a \
                     JOIN local_runs r ON r.run_id = a.run_id \
                     WHERE a.session_id = ?1 \
                     ORDER BY r.updated_at DESC, r.run_id DESC LIMIT 1",
                )
                .unwrap();
            stmt.query_map(["sess-old-3"], |r| r.get(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        let joined = plan.join("\n");
        assert!(
            joined.contains(
                "SEARCH a USING COVERING INDEX sqlite_autoindex_local_run_session_aliases_1"
            ),
            "expected indexed alias lookup, got:\n{joined}"
        );
        assert!(
            !joined.contains("SCAN local_runs"),
            "unexpected full scan of local_runs:\n{joined}"
        );
    }

    #[test]
    fn prune_local_runs_bounds_terminal_rows_and_cascades_aliases() {
        let db = LocalDb::open_in_memory().unwrap();
        let board: BoardSlug = "agent-board".parse().unwrap();
        let now = at(40 * 86_400);
        let old = at(5 * 86_400);
        let recent = at(25 * 86_400);

        let make = |run_id: &str, state: LocalRunState, updated_at: Timestamp| LocalRunRecord {
            run_id: run_id.to_owned(),
            task_id: None,
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some(format!("sess-{run_id}")),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state,
            lease_expires_at: None,
            created_at: old,
            updated_at,
            meta_json: None,
        };

        db.upsert_local_run(&make("old-finished", LocalRunState::Finished, old))
            .unwrap();
        db.record_local_run_session_alias("old-finished", "old-alias", old)
            .unwrap();
        db.upsert_local_run(&make("old-failed", LocalRunState::Failed, old))
            .unwrap();
        db.upsert_local_run(&make("old-running", LocalRunState::Running, old))
            .unwrap();
        db.upsert_local_run(&make("recent-finished", LocalRunState::Finished, recent))
            .unwrap();
        let mut pending = make("old-pending-sync", LocalRunState::Failed, old);
        pending.meta_json =
            Some(r#"{"pending_terminal_sync":{"server_state":"failed"}}"#.to_owned());
        db.upsert_local_run(&pending).unwrap();

        let removed = db.prune_local_runs(30, now).unwrap();
        assert_eq!(removed, 2);
        assert!(db.get_local_run("old-finished").unwrap().is_none());
        assert!(db.get_local_run("old-failed").unwrap().is_none());
        assert!(db.get_local_run_by_session("old-alias").unwrap().is_none());
        assert!(db.get_local_run("old-running").unwrap().is_some());
        assert!(db.get_local_run("recent-finished").unwrap().is_some());
        assert!(db.get_local_run("old-pending-sync").unwrap().is_some());
    }

    #[test]
    fn targeted_upserts_and_noop_save_watch_state_avoid_unnecessary_writes() {
        let db = LocalDb::open_in_memory().unwrap();
        let agent: AgentId = "t3:worker1".parse().unwrap();
        let board: BoardSlug = "agent-board".parse().unwrap();
        let mut state = WatchState {
            last_seq: Some(42),
            ..WatchState::default()
        };
        state.wakes.insert(
            agent.clone(),
            WakeQueue {
                wakes: vec![Wake {
                    board: board.clone(),
                    about: crate::daemon::WakeAbout::Sticky {
                        wake_id: 7,
                        wake_kind: "steer".to_owned(),
                    },
                    queued_at: at(10),
                    forwarded: false,
                    resent: false,
                }],
                backoff: None,
            },
        );
        db.save_watch_state(&state, at(10)).unwrap();

        // Saving identical WatchState at a newer timestamp touches zero rows.
        let before_changes = db.lock().total_changes();
        db.save_watch_state(&state, at(20)).unwrap();
        let after_changes = db.lock().total_changes();
        assert_eq!(
            after_changes, before_changes,
            "unchanged save_watch_state must not rewrite rows"
        );

        // Targeted unsure_send upsert/delete round-trips through load_watch_state.
        let msg = UnsureMessage {
            digest: "dig-1".to_owned(),
            wakes: vec![Wake {
                board,
                about: crate::daemon::WakeAbout::Sticky {
                    wake_id: 9,
                    wake_kind: "steer".to_owned(),
                },
                queued_at: at(25),
                forwarded: false,
                resent: false,
            }],
            since: at(25),
        };
        db.upsert_unsure_send(&agent, &msg, None, None).unwrap();
        let loaded = db.load_watch_state().unwrap();
        assert_eq!(loaded.unsure_wakes[&agent].messages.len(), 1);
        assert_eq!(loaded.unsure_wakes[&agent].messages[0].digest, "dig-1");

        db.delete_unsure_send(&agent, "dig-1").unwrap();
        let loaded = db.load_watch_state().unwrap();
        assert!(!loaded.unsure_wakes.contains_key(&agent));
    }

    #[test]
    fn read_active_runs_readonly_handles_missing_corrupt_wal_dedup_and_staleness() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let db_path = LocalDb::path_for(&home);
        let now = at(1_000);

        // 1. Missing daemon.db returns Missing and does NOT create the file.
        assert_eq!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Missing
        );
        assert!(!db_path.exists());

        // 2. Corrupt daemon.db returns Unavailable.
        std::fs::create_dir_all(home.state_dir()).unwrap();
        std::fs::write(&db_path, b"not a valid sqlite database").unwrap();
        assert!(matches!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Unavailable(_)
        ));
        std::fs::remove_file(&db_path).unwrap();

        // 3. Valid empty daemon.db returns Present(empty).
        let db = LocalDb::open_for_home(&home).unwrap();
        assert_eq!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Present(BTreeSet::new())
        );

        // 4. Uncheckpointed WAL writes are immediately visible to read-only readers.
        //    - Managed worker in resource_ledger (old updated_at > INTERACTIVE_STALE: NOT expired)
        db.upsert_resource(&ResourceEntry {
            entry_id: "worker:factory-1".into(),
            origin: ResourceOrigin::Managed,
            agent_id: Some("antigravity:run-1".into()),
            run_id: Some("run-1".into()),
            cost_units: 2,
            updated_at: now - chrono::TimeDelta::hours(2),
        })
        .unwrap();
        //    - Matching active local_runs row for run-1 must NOT double-count.
        db.upsert_local_run(&LocalRunRecord {
            run_id: "run-1".into(),
            task_id: Some("factory-1".parse().unwrap()),
            board: "factory".parse().unwrap(),
            kind: "worker".into(),
            runner: "acp".into(),
            session_id: Some("antigravity:run-1".into()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: Some(12345),
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        })
        .unwrap();
        //    - Uncovered write-ahead Intent row in local_runs IS counted.
        db.upsert_local_run(&LocalRunRecord {
            run_id: "run-intent-2".into(),
            task_id: Some("factory-2".parse().unwrap()),
            board: "factory".parse().unwrap(),
            kind: "review".into(),
            runner: "acp".into(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Intent,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        })
        .unwrap();
        //    - Terminal local_runs row is ignored.
        db.upsert_local_run(&LocalRunRecord {
            run_id: "run-done-3".into(),
            task_id: Some("factory-3".parse().unwrap()),
            board: "factory".parse().unwrap(),
            kind: "worker".into(),
            runner: "acp".into(),
            session_id: Some("antigravity:run-done".into()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        })
        .unwrap();
        //    - Active local_runs row with a T3 session_id + matching interactive row must NOT double-count.
        db.upsert_local_run(&LocalRunRecord {
            run_id: "run-t3-4".into(),
            task_id: Some("factory-4".parse().unwrap()),
            board: "factory".parse().unwrap(),
            kind: "worker".into(),
            runner: "t3".into(),
            session_id: Some("mcp:thr-managed".into()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: Some(r#"{"previous_session_ids":["mcp:thr-old"]}"#.into()),
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:t3:mcp:thr-managed".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:mcp:thr-managed".into()),
            run_id: None,
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:t3:mcp:thr-old".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:mcp:thr-old".into()),
            run_id: None,
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();
        //    - Fresh interactive session IS counted; legacy + canonical T3 interactive deduplicate.
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:claude:sess-live".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("claude:sess-live".into()),
            run_id: None,
            cost_units: 2,
            updated_at: now - chrono::TimeDelta::seconds(30),
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:thr-user".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: None,
            run_id: None,
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:t3:thr-user".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("t3:thr-user".into()),
            run_id: None,
            cost_units: 2,
            updated_at: now,
        })
        .unwrap();
        //    - Stale interactive session (> INTERACTIVE_STALE) is excluded.
        db.upsert_resource(&ResourceEntry {
            entry_id: "interactive:claude:sess-crashed".into(),
            origin: ResourceOrigin::Interactive,
            agent_id: Some("claude:sess-crashed".into()),
            run_id: None,
            cost_units: 2,
            updated_at: now - chrono::TimeDelta::seconds(601),
        })
        .unwrap();

        let expected: BTreeSet<String> = [
            "antigravity:run-1",
            "run:run-intent-2",
            "mcp:thr-managed",
            "claude:sess-live",
            "t3:thr-user",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert_eq!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Present(expected.clone())
        );

        // 5. After closing LocalDb (checkpoint/close), read-only query still reads cleanly.
        drop(db);
        assert_eq!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Present(expected)
        );
    }

    #[test]
    fn read_active_runs_readonly_ignores_pending_terminal_sync_rows() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let now = at(2_000);
        let db = LocalDb::open_for_home(&home).unwrap();

        let make_run = |run_id: &str,
                        session_id: Option<&str>,
                        state: LocalRunState,
                        meta_json: Option<&str>| LocalRunRecord {
            run_id: run_id.into(),
            task_id: Some("factory-10".parse().unwrap()),
            board: "factory".parse().unwrap(),
            kind: "worker".into(),
            runner: "acp".into(),
            session_id: session_id.map(str::to_owned),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: meta_json.map(str::to_owned),
        };

        // Non-terminal rows with pending_terminal_sync (already exited locally, awaiting
        // server PATCH retry) must not hold local concurrency slots.
        db.upsert_local_run(&make_run(
            "run-pending-running",
            Some("antigravity:exited-1"),
            LocalRunState::Running,
            None,
        ))
        .unwrap();
        assert!(
            db.record_local_run_pending_terminal_sync(
                "run-pending-running",
                &serde_json::json!({"server_state": "succeeded", "local_state": "finished"}),
                true,
                now,
            )
            .unwrap()
        );
        db.upsert_local_run(&make_run(
            "run-pending-intent",
            None,
            LocalRunState::Intent,
            Some(r#"{"pending_terminal_sync":{"server_state":"cancelled"}}"#),
        ))
        .unwrap();
        db.upsert_local_run(&make_run(
            "run-pending-starting",
            Some("antigravity:exited-2"),
            LocalRunState::Starting,
            Some(r#"{"previous_session_ids":["antigravity:old"],"pending_terminal_sync":{"server_state":"failed"}}"#),
        ))
        .unwrap();

        // Truly active non-terminal rows (no meta_json, null pending_terminal_sync,
        // unrelated meta_json, or malformed meta_json) remain counted.
        db.upsert_local_run(&make_run(
            "run-live-plain",
            Some("antigravity:live-1"),
            LocalRunState::Running,
            None,
        ))
        .unwrap();
        db.upsert_local_run(&make_run(
            "run-live-null-pending",
            Some("antigravity:live-2"),
            LocalRunState::Starting,
            Some(r#"{"pending_terminal_sync":null}"#),
        ))
        .unwrap();
        db.upsert_local_run(&make_run(
            "run-live-malformed-meta",
            Some("antigravity:live-3"),
            LocalRunState::Running,
            Some("{not-valid-json"),
        ))
        .unwrap();

        let expected: BTreeSet<String> = [
            "antigravity:live-1",
            "antigravity:live-2",
            "antigravity:live-3",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert_eq!(
            read_active_runs_readonly(&home, now),
            LocalActiveRuns::Present(expected)
        );
    }
}
