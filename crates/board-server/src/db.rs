use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use board_proto::{BoardSlug, DeviceName, Event, EventType, RunEventRecord, TaskId, Timestamp};
use chrono::DateTime;
use rusqlite::functions::FunctionFlags;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::broadcast;

use crate::config::Settings;
use crate::error::{Error, Result};

/// Numbered schema migrations; `PRAGMA user_version` records how many have run.
pub(crate) const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/0001_init.sql"),
    include_str!("../migrations/0002_lowercase_repo_keys.sql"),
    include_str!("../migrations/0003_telegram_pairing.sql"),
    include_str!("../migrations/0004_events_actor.sql"),
    include_str!("../migrations/0005_telegram_chat_of_message.sql"),
    include_str!("../migrations/0006_task_not_before.sql"),
    include_str!("../migrations/0007_board_temporary.sql"),
    include_str!("../migrations/0008_touch_modified.sql"),
    include_str!("../migrations/0009_feedback.sql"),
    include_str!("../migrations/0010_user_updates.sql"),
    include_str!("../migrations/0011_query_indexes.sql"),
    include_str!("../migrations/0012_telegram_alerts.sql"),
    include_str!("../migrations/0013_telegram_stalled.sql"),
    include_str!("../migrations/0014_board_parallel_tasks.sql"),
    include_str!("../migrations/0015_api_errors_source.sql"),
    include_str!("../migrations/0016_feedback_resolved_report.sql"),
    include_str!("../migrations/0017_asks_telegram_message.sql"),
    include_str!("../migrations/0018_feedback_duplicates.sql"),
    include_str!("../migrations/0019_agents_device.sql"),
    include_str!("../migrations/0020_daemon_dispatch.sql"),
    include_str!("../migrations/0021_usage.sql"),
    include_str!("../migrations/0022_board_paused_at.sql"),
    include_str!("../migrations/0023_usage_pace.sql"),
    include_str!("../migrations/0024_task_search.sql"),
    include_str!("../migrations/0025_server_runs.sql"),
    include_str!("../migrations/0026_stood_down.sql"),
    include_str!("../migrations/0027_daemon_dispatch_only.sql"),
    include_str!("../migrations/0028_task_rank.sql"),
    include_str!("../migrations/0029_ask_change.sql"),
    include_str!("../migrations/0030_board_verdict_judges.sql"),
    include_str!("../migrations/0031_device_capabilities_and_usage.sql"),
    include_str!("../migrations/0032_runs_and_coordination.sql"),
    include_str!("../migrations/0033_scheduler_policy.sql"),
    include_str!("../migrations/0034_scheduler_autotune.sql"),
    include_str!("../migrations/0035_judge_workflow_and_tokens.sql"),
    include_str!("../migrations/0036_timed_limits.sql"),
    include_str!("../migrations/0037_backlog_v2.sql"),
    include_str!("../migrations/0038_health_and_schedules.sql"),
    include_str!("../migrations/0039_schedule_run_observation.sql"),
    include_str!("../migrations/0040_drop_audit_indexes.sql"),
    include_str!("../migrations/0041_device_sleepable.sql"),
    include_str!("../migrations/0042_task_expedited.sql"),
    include_str!("../migrations/0043_board_reserve_exempt.sql"),
    include_str!("../migrations/0044_api_errors_task.sql"),
    include_str!("../migrations/0045_dispatch_query_indexes.sql"),
    include_str!("../migrations/0046_goal_review_indexes.sql"),
    include_str!("../migrations/0047_device_free_units_updated_at.sql"),
    include_str!("../migrations/0048_health_feedback_state.sql"),
    include_str!("../migrations/0049_task_search_cjk.sql"),
    include_str!("../migrations/0050_telegram_schedule_alerts.sql"),
    include_str!("../migrations/0051_telegram_t3_holds.sql"),
    include_str!("../migrations/0052_device_approver.sql"),
    include_str!("../migrations/0053_claim_refusals_detail.sql"),
    include_str!("../migrations/0054_task_wait_for_device.sql"),
    include_str!("../migrations/0055_usage_pace_stability.sql"),
    include_str!("../migrations/0056_withdraw_asks_on_closed_tasks.sql"),
    include_str!("../migrations/0057_task_is_proposal.sql"),
    include_str!("../migrations/0058_board_deploy_mode.sql"),
    include_str!("../migrations/0059_agent_parent_wakeable_and_harness_holds.sql"),
    include_str!("../migrations/0060_agents_paused_until_index.sql"),
    include_str!("../migrations/0061_run_ready_at.sql"),
    include_str!("../migrations/0062_run_reason.sql"),
    include_str!("../migrations/0063_board_requires.sql"),
    include_str!("../migrations/0064_ask_task_change.sql"),
    include_str!("../migrations/0065_device_memory.sql"),
    include_str!("../migrations/0066_schedule_stale_since.sql"),
];

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Prepared statements kept per connection. The server caches more than 40 distinct
/// statements; rusqlite's default of 16 would evict and reparse them on every snapshot.
const STATEMENT_CACHE: usize = 128;

/// Read-only connections kept open beside the writer.
const READERS: usize = 4;

/// Default SQLite page cache size for the writer connection, in KiB (32 MiB).
pub const DEFAULT_WRITER_CACHE_KIB: u32 = 32_768;

/// Default SQLite page cache size per read-only connection, in KiB (8 MiB).
pub const DEFAULT_READER_CACHE_KIB: u32 = 8_192;

/// The board database. One writer connection serializes writes, each in a `BEGIN IMMEDIATE`
/// transaction. Reads run on a small pool of read-only connections, which WAL lets read
/// while a write is in progress. Committed events are broadcast to subscribers (SSE
/// streams, the notifier).
#[derive(Clone)]
pub struct Db {
    // Fields drop in order: the readers close before the writer, so the writer is the last
    // connection and checkpoints the WAL into the database file as it closes.
    readers: Arc<Readers>,
    writer: Arc<Mutex<Connection>>,
    events: broadcast::Sender<Event>,
    run_events: broadcast::Sender<RunEventRecord>,
    /// Read and write transactions begun, so tests can tell what a request cost.
    #[cfg(test)]
    transactions: Arc<[std::sync::atomic::AtomicUsize; 2]>,
    /// The SQL of each statement run while a test records them; `None` when none does.
    #[cfg(test)]
    statements: Arc<Mutex<Option<Vec<String>>>>,
}

impl Db {
    /// Opens (creating if needed) and migrates a database file, in WAL mode, using the
    /// default writer and reader SQLite page cache sizes.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_cache(path, DEFAULT_WRITER_CACHE_KIB, DEFAULT_READER_CACHE_KIB)
    }

    /// Opens (creating if needed) and migrates a database file, in WAL mode, with explicit
    /// `PRAGMA cache_size` limits (in KiB) for the writer and each read-only connection.
    pub fn open_with_cache(
        path: &Path,
        writer_cache_kib: u32,
        reader_cache_kib: u32,
    ) -> Result<Self> {
        // The writer migrates and turns on WAL before any reader opens.
        let writer = open_file_with_cache(path, writer_cache_kib)?;
        let readers = Readers::open(path, reader_cache_kib)?;
        let (events, _) = broadcast::channel(1024);
        let (run_events, _) = broadcast::channel(2048);
        Ok(Self {
            readers: Arc::new(readers),
            writer: Arc::new(Mutex::new(writer)),
            events,
            run_events,
            #[cfg(test)]
            transactions: Arc::default(),
            #[cfg(test)]
            statements: Arc::default(),
        })
    }

    /// Starts recording the SQL of every statement run from here on.
    #[cfg(test)]
    pub(crate) fn record_statements(&self) {
        *lock(&self.statements) = Some(Vec::new());
    }

    /// The statements run since [`Db::record_statements`], in order; stops recording.
    #[cfg(test)]
    pub(crate) fn recorded_statements(&self) -> Vec<String> {
        lock(&self.statements).take().expect("recording")
    }

    /// While a test records statements, has `conn` report each one it starts.
    #[cfg(test)]
    fn trace(&self, conn: &mut Connection) {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        if lock(&self.statements).is_none() {
            return;
        }
        let log = Arc::clone(&self.statements);
        conn.trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Stmt(_, sql) = event
                    && let Some(log) = lock(&log).as_mut()
                {
                    log.push(sql.to_owned());
                }
            }),
        )
        .expect("traces statements");
    }

    /// Read and write transactions begun since the database opened.
    #[cfg(test)]
    pub(crate) fn transactions(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::SeqCst;
        let [reads, writes] = &*self.transactions;
        (reads.load(SeqCst), writes.load(SeqCst))
    }

    #[cfg(test)]
    fn count_transaction(&self, write: bool) {
        self.transactions[usize::from(write)].fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Creates a device (a user device when `user`) and returns its token, shown once.
    pub fn create_device(&self, name: &DeviceName, user: bool, now: Timestamp) -> Result<String> {
        let kind = if user {
            crate::auth::DeviceTokenKind::User
        } else {
            crate::auth::DeviceTokenKind::Device
        };
        self.create_device_with_kind(name, kind, now)
    }

    /// Creates a device with an explicit [`DeviceTokenKind`](crate::auth::DeviceTokenKind)
    /// and returns its token, shown once.
    pub fn create_device_with_kind(
        &self,
        name: &DeviceName,
        kind: crate::auth::DeviceTokenKind,
        now: Timestamp,
    ) -> Result<String> {
        let now = crate::clock::truncate(now);
        self.write(
            || now,
            &Settings::default(),
            |cx| crate::ops::devices::create(cx, name, kind),
        )
        .map(|t| t.token)
    }

    /// Creates a one-time Telegram pairing code and returns it, shown once.
    pub fn create_telegram_pairing(&self, replace: bool, now: Timestamp) -> Result<String> {
        let now = crate::clock::truncate(now);
        self.write(
            || now,
            &Settings::default(),
            |cx| crate::ops::telegram::create_code(cx, replace),
        )
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    pub(crate) fn subscribe_run_events(&self) -> broadcast::Receiver<RunEventRecord> {
        self.run_events.subscribe()
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        lock(&self.writer)
    }

    /// Runs `f` in an immediate (write) transaction, commits, then broadcasts the events it
    /// appended. Any error rolls everything back. `now` is read once the writer lock is
    /// held, so writes are stamped in the order they commit (the seen cursor relies on it).
    pub(crate) fn write<T>(
        &self,
        now: impl FnOnce() -> Timestamp,
        settings: &Settings,
        f: impl FnOnce(&mut Ctx<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.lock();
        self.write_locked(&mut conn, now, settings, f)
    }

    /// Like [`Db::write`], but checks `cancelled` both before and immediately after acquiring
    /// the writer mutex so an HTTP request dropped while queued never runs `f`. Sets
    /// `started` to `true` right before opening the transaction.
    pub(crate) fn write_if_not_cancelled<T>(
        &self,
        cancelled: &AtomicBool,
        started: &AtomicBool,
        now: impl FnOnce() -> Timestamp,
        settings: &Settings,
        f: impl FnOnce(&mut Ctx<'_>) -> Result<T>,
    ) -> Result<T> {
        if cancelled.load(Ordering::Acquire) {
            return Err(Error::Internal(
                "write request cancelled before acquiring writer".into(),
            ));
        }
        let mut conn = self.lock();
        if cancelled.load(Ordering::Acquire) {
            return Err(Error::Internal(
                "write request cancelled before starting transaction".into(),
            ));
        }
        started.store(true, Ordering::Release);
        self.write_locked(&mut conn, now, settings, f)
    }

    fn write_locked<T>(
        &self,
        conn: &mut Connection,
        now: impl FnOnce() -> Timestamp,
        settings: &Settings,
        f: impl FnOnce(&mut Ctx<'_>) -> Result<T>,
    ) -> Result<T> {
        #[cfg(test)]
        self.count_transaction(true);
        #[cfg(test)]
        self.trace(conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut cx = Ctx {
            db: &tx,
            now: now(),
            s: settings,
            events: Vec::new(),
            run_events: Vec::new(),
        };
        let out = f(&mut cx)?;
        let events = std::mem::take(&mut cx.events);
        let run_events = std::mem::take(&mut cx.run_events);
        tx.commit()?;
        for event in events {
            // No subscribers is fine.
            let _ = self.events.send(event);
        }
        for run_event in run_events {
            let _ = self.run_events.send(run_event);
        }
        Ok(out)
    }

    /// Runs `f` in a read transaction, so it sees one consistent state: the last commit
    /// before it began. It runs on a read connection and never waits for the writer.
    pub(crate) fn read<T>(
        &self,
        now: Timestamp,
        settings: &Settings,
        f: impl FnOnce(&Ctx<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.readers.lend();
        #[cfg(test)]
        self.count_transaction(false);
        #[cfg(test)]
        self.trace(&mut conn);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let cx = Ctx {
            db: &tx,
            now,
            s: settings,
            events: Vec::new(),
            run_events: Vec::new(),
        };
        let out = f(&cx)?;
        drop(cx);
        tx.finish()?;
        Ok(out)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic mid-transaction rolls the transaction back when it unwinds, so the
    // connection is still usable.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A fixed set of read-only connections, each lent to one read at a time.
struct Readers {
    path: PathBuf,
    reader_cache_kib: u32,
    idle: Mutex<Vec<Connection>>,
    returned: Condvar,
}

impl Readers {
    fn open(path: &Path, reader_cache_kib: u32) -> Result<Self> {
        let idle = (0..READERS)
            .map(|_| open_reader_with_cache(path, reader_cache_kib))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            path: path.to_owned(),
            reader_cache_kib,
            idle: Mutex::new(idle),
            returned: Condvar::new(),
        })
    }

    /// Takes back a lent connection. One still in a transaction (its rollback failed) would
    /// fail every later read, so it is rolled back again, or else replaced.
    fn give_back(&self, mut conn: Connection) {
        if !conn.is_autocommit() && conn.execute_batch("ROLLBACK").is_err() {
            match open_reader_with_cache(&self.path, self.reader_cache_kib) {
                Ok(fresh) => conn = fresh,
                Err(error) => {
                    // Keep the connection: a pool one short would leave reads waiting.
                    tracing::error!(%error, "replacing a read connection stuck in a transaction failed");
                }
            }
        }
        lock(&self.idle).push(conn);
        self.returned.notify_one();
    }

    /// Lends an idle connection, waiting for one when every one is in use.
    fn lend(&self) -> Lent<'_> {
        let mut idle = self
            .returned
            .wait_while(lock(&self.idle), |idle| idle.is_empty())
            .unwrap_or_else(PoisonError::into_inner);
        let conn = idle.pop().expect("waited for an idle connection");
        Lent {
            conn: Some(conn),
            readers: self,
        }
    }
}

/// A read connection on loan; it goes back to the pool when dropped.
struct Lent<'a> {
    conn: Option<Connection>,
    readers: &'a Readers,
}

impl std::ops::Deref for Lent<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("lent until dropped")
    }
}

impl std::ops::DerefMut for Lent<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().expect("lent until dropped")
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.readers.give_back(conn);
        }
    }
}

pub(crate) fn open_file(path: &Path) -> Result<Connection> {
    open_file_with_cache(path, DEFAULT_WRITER_CACHE_KIB)
}

pub(crate) fn open_file_with_cache(path: &Path, cache_kib: u32) -> Result<Connection> {
    let conn = Connection::open(path)?;
    configure(&conn, cache_kib)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    migrate(&conn)?;
    Ok(conn)
}

/// A read-only connection to a database the writer has opened and migrated, set up as the
/// writer is, so reads can call the same SQL functions.
pub(crate) fn open_reader_with_cache(path: &Path, cache_kib: u32) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        // As `Connection::open` does for the writer, so both read a `file:` URI path alike.
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    configure(&conn, cache_kib)?;
    Ok(conn)
}

/// Opens an existing SQLite database strictly read-only (`PRAGMA query_only = ON`) without
/// running migrations or taking a write lock. Used by offline replay tools.
pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.pragma_update(None, "cache_size", -i64::from(DEFAULT_READER_CACHE_KIB))?;
    conn.pragma_update(None, "query_only", "ON")?;
    Ok(conn)
}

pub(crate) fn configure(conn: &Connection, cache_kib: u32) -> Result<()> {
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
    if cache_kib > 0 {
        conn.pragma_update(None, "cache_size", -i64::from(cache_kib))?;
    }
    conn.pragma_update(None, "foreign_keys", "ON")?;
    // SQL uses board-proto's rule, so a proposal is defined once.
    conn.create_scalar_function(
        "is_proposal_body",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |f| {
            // Borrowed: bodies run to 6,000 characters, and only the prefix is read.
            let body = f
                .get_raw(0)
                .as_str()
                .map_err(|e| rusqlite::Error::UserFunctionError(e.into()))?;
            Ok(board_proto::is_proposal_body(body))
        },
    )?;
    // Deterministic Han/CJK tokenizer and Traditional/Simplified folder for `task_search`
    // triggers and migration 0049.
    conn.create_scalar_function(
        "han_index",
        1,
        FunctionFlags::SQLITE_UTF8
            | FunctionFlags::SQLITE_DETERMINISTIC
            | FunctionFlags::SQLITE_INNOCUOUS,
        |f| match f.get_raw(0) {
            rusqlite::types::ValueRef::Null => Ok(String::new()),
            val => {
                let text = val
                    .as_str()
                    .map_err(|e| rusqlite::Error::UserFunctionError(e.into()))?;
                Ok(crate::search::han_index(text))
            }
        },
    )?;
    Ok(())
}

fn migrate(conn: &Connection) -> Result<()> {
    let current: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let known = MIGRATIONS.len() as i64;
    if current > known {
        return Err(Error::Config(format!(
            "database schema version {current} is newer than this server ({known}); upgrade the server"
        )));
    }
    for (index, sql) in MIGRATIONS.iter().enumerate().skip(current as usize) {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", index as i64 + 1)?;
        tx.commit()?;
    }
    Ok(())
}

/// One transaction's view of the database, with the request time and settings.
pub(crate) struct Ctx<'a> {
    pub db: &'a Connection,
    pub now: Timestamp,
    pub s: &'a Settings,
    events: Vec<Event>,
    run_events: Vec<RunEventRecord>,
}

impl Ctx<'_> {
    pub fn now_ms(&self) -> i64 {
        self.now.timestamp_millis()
    }

    /// Owners and peers last seen before this are stale.
    pub fn stale_cutoff(&self) -> i64 {
        self.now_ms() - self.s.stale_ms()
    }

    /// Appends an event, to be broadcast once the transaction commits.
    pub fn emit(
        &mut self,
        board: Option<&BoardSlug>,
        actor: &str,
        event_type: EventType,
        task: Option<&TaskId>,
        payload: serde_json::Value,
    ) -> Result<i64> {
        self.db.execute(
            "INSERT INTO events (at, board, actor, type, task, payload) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                self.now_ms(),
                board.map(BoardSlug::as_str),
                actor,
                enum_str(&event_type),
                task.map(TaskId::as_str),
                payload.to_string(),
            ],
        )?;
        let seq = self.db.last_insert_rowid();
        self.events.push(Event {
            seq,
            at: self.now,
            board: board.cloned(),
            actor: actor.to_owned(),
            event_type,
            task: task.cloned(),
            payload,
        });
        Ok(seq)
    }

    /// Queues committed live run events to be broadcast once the transaction commits.
    pub fn broadcast_run_events(&mut self, records: Vec<RunEventRecord>) {
        self.run_events.extend(records);
    }

    pub fn max_seq(&self) -> Result<i64> {
        Ok(self
            .db
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?)
    }

    pub fn exists(&self, sql: &str, params: impl rusqlite::Params) -> Result<bool> {
        Ok(self
            .db
            .query_row(sql, params, |_| Ok(()))
            .optional()?
            .is_some())
    }
}

/// The `snake_case` wire name of a unit enum value.
pub(crate) fn enum_str<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        _ => unreachable!("unit enums serialize as strings"),
    }
}

/// Parses a stored enum value; a bad value means a corrupt row.
pub(crate) fn parse_enum<T: DeserializeOwned>(text: &str) -> rusqlite::Result<T> {
    serde_json::from_value(serde_json::Value::String(text.to_owned())).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}

pub(crate) fn parse_json<T: DeserializeOwned>(text: &str) -> rusqlite::Result<T> {
    serde_json::from_str(text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}

/// Parses a stored id; a bad value means a corrupt row.
pub(crate) fn parse_id<T: std::str::FromStr>(text: &str) -> rusqlite::Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    text.parse().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}

pub(crate) fn ts(ms: i64) -> Timestamp {
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

/// SQL that is true when the agent in column `col` is live: its device is not revoked
/// (nor recreated after the agent ended), and it was seen within the stale period,
/// paused/ended while waiting for a usage-limit reset still ahead, or linked to an active
/// live managed run whose renewable lease has not expired. Expects the named parameters
/// `:now` and `:cutoff`.
pub(crate) fn live_sql(col: &str) -> String {
    let live_run = crate::ops::runs::LIVE_MANAGED_RUN.replace("r.", "lr.");
    format!(
        "EXISTS (SELECT 1 FROM agents la WHERE la.id = {col} \
         AND NOT EXISTS (SELECT 1 FROM devices ld WHERE ld.name = la.device \
                         AND (ld.revoked_at IS NOT NULL \
                              OR (la.state = 'ended' AND la.paused_until IS NULL \
                                  AND la.last_seen < ld.created_at))) \
         AND (la.last_seen > :cutoff \
              OR (la.state IN ('paused', 'ended') AND la.paused_until > :now) \
              OR EXISTS (SELECT 1 FROM runs lr WHERE lr.agent_id = la.id AND {live_run})))"
    )
}

/// SQL that is true when task `t` is a pending proposal (`t.status = 'open'`, `t.auto = 0`,
/// `t.is_proposal = 1`, and not a feedback item).
pub(crate) fn proposal_sql(t: &str) -> String {
    format!(
        "({t}.status = 'open' AND {t}.auto = 0 AND {t}.is_proposal = 1 \
         AND NOT EXISTS (SELECT 1 FROM feedback pf WHERE pf.task = {t}.id))"
    )
}

/// SQL that is true when task `t` is ready: open, not cooled in Icebox, not waiting on an
/// offline device, every blocker done, no live owner, `not_before` (if any) passed, and not
/// a pending proposal. Expects the named parameters `:now` and `:cutoff`.
pub(crate) fn ready_sql(t: &str) -> String {
    format!(
        "({t}.status = 'open' \
         AND {t}.cooled_at IS NULL \
         AND {t}.wait_for_device IS NULL \
         AND NOT EXISTS (SELECT 1 FROM task_blockers rb JOIN tasks rt ON rt.id = rb.blocker \
                         WHERE rb.task = {t}.id AND rt.status != 'done') \
         AND ({t}.owner IS NULL OR NOT {live}) \
         AND ({t}.not_before IS NULL OR {t}.not_before <= :now) \
         AND NOT {proposal})",
        live = live_sql(&format!("{t}.owner")),
        proposal = proposal_sql(t),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An in-memory database with the first `n` migrations, to test the next one.
    fn migrated_to(n: usize) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        configure(&conn, DEFAULT_WRITER_CACHE_KIB).unwrap();
        for (index, migration) in MIGRATIONS[..n].iter().enumerate() {
            conn.execute_batch(migration).unwrap();
            conn.pragma_update(None, "user_version", index as i64 + 1)
                .unwrap();
        }
        conn
    }

    #[test]
    fn migration_records_the_run_before_it_from_the_newest_event() {
        let runs = |conn: &Connection| -> Vec<(i64, i64)> {
            conn.prepare("SELECT started_at, alive_at FROM server_runs")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        // A database without events has no run before this one.
        let conn = migrated_to(24);
        migrate(&conn).unwrap();
        assert_eq!(runs(&conn), []);

        let conn = migrated_to(24);
        conn.execute_batch(
            "INSERT INTO events (at, actor, type, payload) VALUES \
             (1000, 'user', 'board_created', '{}'), (3000, 'user', 'board_updated', '{}'), \
             (2000, 'user', 'board_updated', '{}');",
        )
        .unwrap();
        migrate(&conn).unwrap();
        assert_eq!(runs(&conn), [(3000, 3000)]);
    }

    #[test]
    fn migration_stands_down_the_last_coordinator_of_boards_that_no_longer_run_it() {
        let conn = migrated_to(25);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
                 coordinator, coordinator_device, coordinator_expires_at, created_at, updated_at) \
             VALUES ('off', 'Off', '', 'active', '[]', 0, '[]', NULL, NULL, NULL, 1, 5000), \
                    ('on', 'On', '', 'active', '[]', 1, '[]', 't3:b', 'mac', 9000, 1, 5000), \
                    ('daemon', 'D', '', 'active', '[]', 1, '[]', 'dispatch:mac', 'mac', 9000, 1, 7000), \
                    ('never', 'N', '', 'active', '[]', 0, '[]', NULL, NULL, NULL, 1, 5000); \
             UPDATE boards SET dispatch = 'daemon' WHERE slug = 'daemon'; \
             INSERT INTO events (at, actor, type, board, payload) VALUES \
             (1000, 'mac', 'board_updated', 'off', \
              '{\"fields\":[\"coordinator\"],\"coordinator\":\"t3:old\",\"device\":\"air\"}'), \
             (1500, 'mac', 'board_updated', 'off', \
              '{\"fields\":[\"coordinator\"],\"coordinator\":\"t3:a\",\"device\":\"mac\"}'), \
             (2000, 'user', 'board_updated', 'off', '{\"fields\":[\"autopilot\"],\"autopilot\":false}'), \
             (2001, 'mac', 'board_updated', 'off', \
              '{\"fields\":[\"coordinator\"],\"coordinator\":null,\"device\":\"mac\"}'), \
             (3000, 'mac', 'board_updated', 'daemon', \
              '{\"fields\":[\"coordinator\"],\"coordinator\":\"t3:c\",\"device\":\"mac\"}'), \
             (4000, 'mac', 'board_updated', 'daemon', \
              '{\"fields\":[\"coordinator\"],\"coordinator\":\"dispatch:mac\",\"device\":\"mac\"}');",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let last: Vec<(String, Option<String>, Option<String>)> = conn
            .prepare(
                "SELECT slug, last_coordinator, last_coordinator_device FROM boards ORDER BY slug",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(
            last,
            [
                ("daemon".to_owned(), some("t3:c"), some("mac")),
                ("never".to_owned(), None, None),
                ("off".to_owned(), some("t3:a"), some("mac")),
                ("on".to_owned(), some("t3:b"), some("mac")),
            ]
        );
        // 'on' still ran its coordinator thread: the move of every board to daemon dispatch
        // (0027) stood that down at the time it ran.
        let on: (String, i64, String) = conn
            .query_row(
                "SELECT agent, since, reason FROM stood_down WHERE board = 'on'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            (on.0.as_str(), on.2.as_str()),
            ("t3:b", "the board is set to daemon dispatch")
        );
        assert!(on.1 > 1_700_000_000_000, "{}", on.1);
        let thread: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM boards WHERE dispatch != 'daemon'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(thread, 0);
        let stood: Vec<(String, String, i64, String)> = conn
            .prepare(
                "SELECT board, agent, since, reason FROM stood_down WHERE board != 'on' \
                 ORDER BY board",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            stood,
            [
                (
                    "daemon".to_owned(),
                    "t3:c".to_owned(),
                    7000,
                    "the board is set to daemon dispatch".to_owned()
                ),
                (
                    "off".to_owned(),
                    "t3:a".to_owned(),
                    2000,
                    "autopilot was switched off".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn migrations_run_once_and_set_user_version() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("board.db");
        drop(open_file(&path).unwrap());
        let conn = open_file(&path).unwrap();
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(version, MIGRATIONS.len() as i64);
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
    }

    #[test]
    fn migration_lowercases_stored_repo_keys() {
        let conn = Connection::open_in_memory().unwrap();
        configure(&conn, DEFAULT_WRITER_CACHE_KIB).unwrap();
        conn.execute_batch(MIGRATIONS[0]).unwrap();
        conn.pragma_update(None, "user_version", 1).unwrap();
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 't', '', 'active', \
             '[\"github.com/MyOrg/Repo\",\"github.com/o/x\",\"github.com/myorg/repo\"]', \
             0, '[]', 0, 0); \
             INSERT INTO agents (id, handle, runtime, device, role, repo, state, last_seen, \
             created_at) VALUES ('claude:a', 'claude:a', 'claude', 'd', 'worker', \
             'github.com/MyOrg/Repo', 'idle', 0, 0); \
             INSERT INTO leases (agent, repo, glob, expires_at, created_at) \
             VALUES ('claude:a', 'github.com/MyOrg/Repo', 'src/**', 1, 0); \
             INSERT INTO touches (agent, repo, path, at) VALUES \
             ('claude:a', 'github.com/MyOrg/Repo', 'a.rs', 5), \
             ('claude:a', 'github.com/myorg/repo', 'a.rs', 3), \
             ('claude:a', 'github.com/MyOrg/Repo', 'b.rs', 1);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let one = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(
            one("SELECT repos FROM boards"),
            r#"["github.com/myorg/repo","github.com/o/x"]"#
        );
        assert_eq!(one("SELECT repo FROM agents"), "github.com/myorg/repo");
        assert_eq!(one("SELECT repo FROM leases"), "github.com/myorg/repo");
        assert_eq!(
            one(
                "SELECT group_concat(repo || ' ' || path || ' ' || at, '; ') FROM \
                 (SELECT * FROM touches ORDER BY path)"
            ),
            "github.com/myorg/repo a.rs 5; github.com/myorg/repo b.rs 1"
        );
    }

    #[test]
    fn items_resolved_before_resolved_report_take_the_reports_recorded_by_then() {
        let conn = migrated_to(15);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('f', 't', '', 'active', '[]', 0, '[]', 0, 0); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('f-1', 'f', 1, 't', '', '', 'done', 'p2', 0, 't3:a', 2, 0, 20), \
             ('f-2', 'f', 2, 't', '', '', 'done', 'p2', 0, 't3:a', 2, 0, 5), \
             ('f-3', 'f', 3, 't', '', '', 'open', 'p2', 0, 't3:a', 1, 0, 0); \
             INSERT INTO feedback (task, about, source, signature, reports, reporters, \
             last_reported_at, resolution, resolution_reason, resolved_at, resolved_by) VALUES \
             ('f-1', 'board', 'agent', 's1', 3, '[]', 30, 'declined', 'by design', 20, 'user'), \
             ('f-2', 'board', 'agent', 's2', 1, '[]', 25, 'declined', 'by design', 5, 'user'), \
             ('f-3', 'board', 'agent', 's3', 1, '[]', 10, NULL, NULL, NULL, NULL); \
             INSERT INTO feedback_reports (id, task, agent, at) VALUES \
             (1, 'f-1', 't3:a', 10), (2, 'f-2', 't3:a', 25), (3, 'f-1', 't3:b', 20), \
             (4, 'f-1', 't3:c', 30), (5, 'f-3', 't3:a', 10);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let resolved: Vec<(String, Option<i64>)> = conn
            .prepare("SELECT task, resolved_report FROM feedback ORDER BY task")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            resolved,
            [
                ("f-1".to_owned(), Some(5)),
                ("f-2".to_owned(), Some(0)),
                ("f-3".to_owned(), None)
            ]
        );
    }

    #[test]
    fn tasks_done_before_updates_count_as_seen() {
        let conn = migrated_to(9);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 't', '', 'active', '[]', 0, '[]', 0, 0);",
        )
        .unwrap();
        for (number, status, done_at) in [
            (1, "done", Some(300)),
            (2, "done", Some(100)),
            (3, "open", None),
        ] {
            conn.execute(
                "INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
                 auto, created_by, version, created_at, updated_at, done_at) \
                 VALUES (?1, 'b', ?2, 't', '', '', ?3, 'p2', 1, 't3:a', 1, 0, 0, ?4)",
                rusqlite::params![format!("b-{number}"), number, status, done_at],
            )
            .unwrap();
        }
        migrate(&conn).unwrap();
        let seen: i64 = conn
            .query_row("SELECT seen_at FROM user_seen", [], |r| r.get(0))
            .unwrap();
        assert_eq!(seen, 300);

        // A new database has nothing to count as seen.
        let fresh = Connection::open_in_memory().unwrap();
        configure(&fresh, DEFAULT_WRITER_CACHE_KIB).unwrap();
        migrate(&fresh).unwrap();
        let rows: i64 = fresh
            .query_row("SELECT count(*) FROM user_seen", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }

    #[test]
    fn asks_sent_before_their_chat_was_recorded_take_the_paired_chat() {
        let conn = migrated_to(16);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 't', '', 'active', '[]', 0, '[]', 0, 0);
             INSERT INTO telegram_chat (id, chat_id, paired_at) VALUES (1, 7, 0);
             INSERT INTO asks (id, board, agent, kind, question, options, status, created_at,
                               telegram_message_id, telegram_chat_id)
             VALUES (1, 'b', 'a', 'action', 'q', '[]', 'open', 0, 500, NULL),
                    (2, 'b', 'a', 'action', 'q', '[]', 'open', 0, 501, 8),
                    (3, 'b', 'a', 'action', 'q', '[]', 'open', 0, NULL, NULL);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let chats: Vec<Option<i64>> = conn
            .prepare("SELECT telegram_chat_id FROM asks ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(chats, [Some(7), Some(8), None]);
    }

    #[test]
    fn boards_and_asks_stored_before_temporary_boards_are_kept() {
        let conn = migrated_to(6);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 't', '', 'closed', '[]', 0, '[]', 0, 0); \
             INSERT INTO asks (id, board, task, agent, kind, question, options, status, answer, \
             answered_via, created_at, answered_at, telegram_message_id, telegram_chat_id) \
             VALUES (5, 'b', 'b-1', 't3:a', 'decision', 'Ship?', '[\"yes\"]', 'answered', \
             'yes', 'telegram', 1, 2, 77, 88);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let temporary: bool = conn
            .query_row("SELECT temporary FROM boards WHERE slug = 'b'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(!temporary);
        // Asks keep every column, and a deleted ask's id is never handed out again.
        let ask: String = conn
            .query_row(
                "SELECT concat_ws(' ', id, board, task, agent, kind, question, options, status, \
                 answer, answered_via, created_at, answered_at, telegram_message_id, \
                 telegram_chat_id) FROM asks",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            ask,
            "5 b b-1 t3:a decision Ship? [\"yes\"] answered yes telegram 1 2 77 88"
        );
        let new_ask = "INSERT INTO asks (board, agent, kind, question, options, status, \
                       created_at) VALUES ('b', 't3:a', 'action', 'Log in', '[]', 'open', 3) \
                       RETURNING id";
        conn.execute("DELETE FROM asks", []).unwrap();
        let id: i64 = conn.query_row(new_ask, [], |r| r.get(0)).unwrap();
        assert_eq!(id, 6);
        conn.execute("DELETE FROM asks", []).unwrap();
        let id: i64 = conn.query_row(new_ask, [], |r| r.get(0)).unwrap();
        assert_eq!(id, 7);
        let indexes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'asks_status'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(indexes, 1);
    }

    #[test]
    fn reads_run_on_read_only_connections_set_up_like_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("board.db")).unwrap();
        let settings = Settings::default();
        let now = DateTime::UNIX_EPOCH;
        // configure() ran: the SQL function the writer has is there.
        let proposal: bool = db
            .read(now, &settings, |cx| {
                Ok(cx
                    .db
                    .query_row("SELECT is_proposal_body('Proposal: x')", [], |r| r.get(0))?)
            })
            .unwrap();
        assert!(proposal);
        let write = db.read(now, &settings, |cx| {
            Ok(cx.db.execute("DELETE FROM devices", [])?)
        });
        assert!(
            write.is_err_and(|e| e.to_string().contains("readonly")),
            "a read wrote"
        );
    }

    #[test]
    fn a_read_connection_returned_in_a_transaction_is_rolled_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("board.db")).unwrap();
        {
            let conn = db.readers.lend();
            conn.execute_batch("BEGIN; SELECT COUNT(*) FROM boards;")
                .unwrap();
            assert!(!conn.is_autocommit());
        }
        assert!(lock(&db.readers.idle).iter().all(Connection::is_autocommit));
        for _ in 0..READERS * 2 {
            db.read(DateTime::UNIX_EPOCH, &Settings::default(), |cx| {
                cx.max_seq()
            })
            .unwrap();
        }
    }

    #[test]
    fn reads_beyond_the_pool_wait_for_a_connection() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("board.db")).unwrap();
        let (active, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..READERS * 3 {
                scope.spawn(|| {
                    db.read(DateTime::UNIX_EPOCH, &Settings::default(), |cx| {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(20));
                        active.fetch_sub(1, Ordering::SeqCst);
                        cx.max_seq()
                    })
                    .unwrap();
                });
            }
        });
        let most = most.into_inner();
        assert!((2..=READERS).contains(&most), "{most} reads at once");
    }

    #[test]
    fn newer_schema_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("board.db");
        let conn = open_file(&path).unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
        drop(conn);
        assert!(open_file(&path).is_err());
    }

    #[test]
    fn boards_paused_before_paused_at_take_the_time_of_their_last_pause() {
        let conn = migrated_to(21);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES \
             ('p', 't', '', 'paused', '[]', 0, '[]', 0, 90), \
             ('q', 't', '', 'paused', '[]', 0, '[]', 0, 9), \
             ('a', 't', '', 'active', '[]', 0, '[]', 0, 80); \
             INSERT INTO events (at, board, actor, type, payload) VALUES \
             (40, 'p', 'user', 'board_updated', '{\"fields\":[\"status\"],\"status\":\"paused\"}'), \
             (50, 'p', 'user', 'board_updated', '{\"fields\":[\"status\"],\"status\":\"active\"}'), \
             (70, 'p', 'user', 'board_updated', '{\"fields\":[\"status\"],\"status\":\"paused\"}'), \
             (90, 'p', 'user', 'board_updated', '{\"fields\":[\"goal\"]}'), \
             (60, 'a', 'user', 'board_updated', '{\"fields\":[\"status\"],\"status\":\"paused\"}');",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let paused: Vec<(String, Option<i64>)> = conn
            .prepare("SELECT slug, paused_at FROM boards ORDER BY slug")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            paused,
            [
                ("a".to_owned(), None),
                ("p".to_owned(), Some(70)),
                ("q".to_owned(), Some(9))
            ]
        );
    }

    #[test]
    fn the_search_index_takes_the_tasks_and_notes_stored_before_it() {
        let conn = migrated_to(23);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('f', 't', '', 'active', '[]', 0, '[]', 0, 0); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at, summary, blocked_reason) VALUES \
             ('f-1', 'f', 1, 'Rotate the key', 'the body', 'the check', 'done', 'p2', 0, \
              't3:a', 2, 0, 20, 'the summary', NULL), \
             ('f-2', 'f', 2, 'Second', '', '', 'blocked', 'p2', 0, 't3:a', 2, 0, 5, NULL, \
              'the reason'), \
             ('f-3', 'f', 3, 'Third', '', '', 'open', 'p2', 0, 't3:a', 1, 0, 0, NULL, NULL); \
             INSERT INTO notes (task, agent, kind, text, at) VALUES \
             ('f-2', 't3:a', 'note', 'first deployed', 1), \
             ('f-2', 't3:a', 'finding', 'then verified', 2);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let find = |query: &str| -> Vec<String> {
            conn.prepare(
                "SELECT d.task FROM task_search JOIN task_search_docs d \
                 ON d.doc = task_search.rowid WHERE task_search MATCH ?1 ORDER BY d.task",
            )
            .unwrap()
            .query_map([query], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };
        // Each stored task has its document: id, title, own text and notes, stemmed.
        for (query, tasks) in [
            ("key", vec!["f-1"]),
            ("body AND check AND summary", vec!["f-1"]),
            ("reason", vec!["f-2"]),
            ("deploy AND verify", vec!["f-2"]),
            ("third", vec!["f-3"]),
            ("\"f-3\"", vec!["f-3"]),
        ] {
            assert_eq!(find(query), tasks, "{query}");
        }
        // The triggers carry on from there.
        conn.execute_batch(
            "INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('f-4', 'f', 4, 'Fourth', 'new text', '', 'open', 'p2', 0, 't3:a', 1, 0, 0); \
             UPDATE notes SET text = 'now rewritten' WHERE text = 'first deployed'; \
             DELETE FROM notes WHERE text = 'then verified'; \
             UPDATE tasks SET status = 'doing' WHERE id = 'f-3'; \
             DELETE FROM tasks WHERE id = 'f-1';",
        )
        .unwrap();
        assert_eq!(find("fourth AND text"), vec!["f-4"]);
        assert_eq!(find("rewritten"), vec!["f-2"]);
        assert_eq!(find("deployed OR verified OR key"), Vec::<String>::new());
        assert_eq!(find("third"), vec!["f-3"]);
        let docs: i64 = conn
            .query_row("SELECT COUNT(*) FROM task_search", [], |r| r.get(0))
            .unwrap();
        assert_eq!(docs, 3);
    }

    #[test]
    fn migration_0031_backfills_legacy_usage_and_extends_devices_and_tasks() {
        let conn = migrated_to(30);
        let read_at = 1_793_966_400_000i64; // 2026-11-06T12:00:00Z
        let five_reset = "2026-11-06T14:00:00.250Z";
        let week_reset = "2026-11-09T12:00:00Z";
        let reading = serde_json::json!({
            "five_hour": { "percent": 18.5, "resets_at": five_reset },
            "seven_day": { "percent": 72.25, "resets_at": week_reset },
            "read_at": "2026-11-06T12:00:00Z",
            "device": "mac-pro",
        })
        .to_string();
        conn.execute(
            "INSERT INTO devices (name, token_hash, user, created_at) \
             VALUES ('mac-pro', 'hash-1', 0, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 't', '', 'active', '[]', 0, '[]', 0, 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) \
             VALUES ('b-1', 'b', 1, 'Legacy', '', '', 'open', 'p2', 1, 't3:a', 1, 0, 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO usage (id, reading, read_at) VALUES (1, ?1, ?2)",
            rusqlite::params![reading, read_at],
        )
        .unwrap();
        conn.execute(
            "UPDATE usage_pace SET reserve = 5.5, day_start = 1793923200000, \
             anchor = 70.0, hard_since = 1793966000000 WHERE id = 1",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO usage_weekly (read_at, percent) VALUES (1793965500000, 71.0), (?1, 72.25)",
            [read_at],
        )
        .unwrap();

        migrate(&conn).unwrap();

        // Backfilled usage bucket retains every field including subsecond reset timestamp.
        struct BackfilledBucket {
            five_hour_pct: Option<f64>,
            five_hour_resets_at: Option<i64>,
            seven_day_pct: Option<f64>,
            seven_day_resets_at: Option<i64>,
            read_at: Option<i64>,
            device: Option<String>,
            reserve_pct: Option<f64>,
            anchor_day_start: Option<i64>,
            anchor_pct: Option<f64>,
            hard_since: Option<i64>,
        }
        let bucket = conn
            .query_row(
                "SELECT five_hour_pct, five_hour_resets_at, seven_day_pct, seven_day_resets_at, \
                 read_at, device, reserve_pct, anchor_day_start, anchor_pct, hard_since \
                 FROM usage_buckets WHERE provider = 'anthropic' AND account = 'default'",
                [],
                |r| {
                    Ok(BackfilledBucket {
                        five_hour_pct: r.get(0)?,
                        five_hour_resets_at: r.get(1)?,
                        seven_day_pct: r.get(2)?,
                        seven_day_resets_at: r.get(3)?,
                        read_at: r.get(4)?,
                        device: r.get(5)?,
                        reserve_pct: r.get(6)?,
                        anchor_day_start: r.get(7)?,
                        anchor_pct: r.get(8)?,
                        hard_since: r.get(9)?,
                    })
                },
            )
            .unwrap();
        assert_eq!(bucket.five_hour_pct, Some(18.5));
        assert_eq!(
            bucket.five_hour_resets_at,
            Some(five_reset.parse::<Timestamp>().unwrap().timestamp_millis())
        );
        assert_eq!(bucket.seven_day_pct, Some(72.25));
        assert_eq!(
            bucket.seven_day_resets_at,
            Some(week_reset.parse::<Timestamp>().unwrap().timestamp_millis())
        );
        assert_eq!(bucket.read_at, Some(read_at));
        assert_eq!(bucket.device.as_deref(), Some("mac-pro"));
        assert_eq!(bucket.reserve_pct, Some(5.5));
        assert_eq!(bucket.anchor_day_start, Some(1_793_923_200_000));
        assert_eq!(bucket.anchor_pct, Some(70.0));
        assert_eq!(bucket.hard_since, Some(1_793_966_000_000));

        let samples: Vec<(i64, f64)> = conn
            .prepare(
                "SELECT at, seven_day_pct FROM usage_bucket_samples \
                 WHERE provider = 'anthropic' AND account = 'default' ORDER BY at",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(samples, [(1_793_965_500_000, 71.0), (read_at, 72.25)]);

        // Existing device gets runner defaults and NULL heartbeat_at.
        let dev: (String, i64, i64, Option<i64>, String) = conn
            .query_row(
                "SELECT role, preference, drain, heartbeat_at, taints_json \
                 FROM devices WHERE name = 'mac-pro'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(dev, ("runner".to_owned(), 0, 0, None, "[]".to_owned()));

        // Existing task gets NULL routing columns.
        let task_routing: (Option<String>, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT repo, weight, resource_units FROM tasks WHERE id = 'b-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(task_routing, (None, None, None));

        // Fresh DB leaves usage_buckets empty.
        let fresh = Connection::open_in_memory().unwrap();
        configure(&fresh, DEFAULT_WRITER_CACHE_KIB).unwrap();
        migrate(&fresh).unwrap();
        let count: i64 = fresh
            .query_row("SELECT COUNT(*) FROM usage_buckets", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn migration_0032_creates_runs_coordination_tables_and_cascades() {
        let conn = migrated_to(31);
        conn.execute_batch(
            "INSERT INTO devices (name, token_hash, user, created_at) \
             VALUES ('mac-pro', 'hash', 0, 100); \
             INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('b', 'B', '', 'active', '[]', 0, '[]', 100, 100); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) \
             VALUES ('b-1', 'b', 1, 'T', '', '', 'open', 'p2', 1, 't3:a', 1, 100, 100);",
        )
        .unwrap();
        migrate(&conn).unwrap();

        // Insert across all 5 tables introduced by 0032.
        conn.execute_batch(
            "INSERT INTO runs (id, task_id, board, kind, origin, device, runner, agent_id, state, \
             lease_expires_at, created_at, updated_at) \
             VALUES ('run-01', 'b-1', 'b', 'worker', 'managed', 'mac-pro', 'acp', 't3:a', \
                     'running', 5000, 1000, 1000); \
             INSERT INTO run_events (run_id, seq, at, kind, summary, meta_json) \
             VALUES ('run-01', 1, 1000, 'phase', 'started', '{}'); \
             INSERT INTO run_outcomes (run_id, board, task_id, device, kind, terminal_state, \
             recorded_at) VALUES ('run-01', 'b', 'b-1', 'mac-pro', 'worker', 'succeeded', 2000); \
             INSERT INTO conflict_locks (key, run_id, max_holders, acquired_at) \
             VALUES ('repo:example/app:write', 'run-01', 1, 1000); \
             INSERT INTO sticky_wakes (run_id, agent_id, device, kind, payload_json, created_at) \
             VALUES ('run-01', 't3:a', 'mac-pro', 'steer', '{\"msg\":\"hi\"}', 1000);",
        )
        .unwrap();

        // Deleting the task sets runs.task_id = NULL without deleting the run.
        conn.execute("DELETE FROM tasks WHERE id = 'b-1'", [])
            .unwrap();
        let task_id: Option<String> = conn
            .query_row("SELECT task_id FROM runs WHERE id = 'run-01'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(task_id, None);

        // Deleting the board cascades to runs and all 4 child tables.
        conn.execute("DELETE FROM boards WHERE slug = 'b'", [])
            .unwrap();
        for table in [
            "runs",
            "run_events",
            "run_outcomes",
            "conflict_locks",
            "sticky_wakes",
        ] {
            let n: i64 = conn
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(n, 0, "{table} should cascade-delete with board");
        }
    }

    #[test]
    fn migration_0035_backfills_feedback_goal_interval_and_adds_token_columns() {
        let conn = migrated_to(34);
        conn.execute_batch(
            "INSERT INTO devices (name, token_hash, user, created_at) \
             VALUES ('mac-pro', 'hash', 0, 100); \
             INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES \
             ('board-feedback', 'Feedback', 'Triage', 'active', '[]', 1, '[]', 100, 100), \
             ('factory', 'Factory', 'Ship', 'active', '[]', 1, '[]', 100, 100); \
             INSERT INTO runs (id, task_id, board, kind, origin, device, runner, state, \
             created_at, updated_at) VALUES \
             ('run-tok-1', NULL, 'factory', 'worker', 'managed', 'mac-pro', 'acp', \
              'succeeded', 1000, 2000);",
        )
        .unwrap();
        migrate(&conn).unwrap();

        let (fb_every, fb_kind): (Option<i64>, String) = conn
            .query_row(
                "SELECT goal_review_every_secs, kind FROM boards WHERE slug = 'board-feedback'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let (other_every, other_kind): (Option<i64>, String) = conn
            .query_row(
                "SELECT goal_review_every_secs, kind FROM boards WHERE slug = 'factory'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        // Migration 0037 backfills `board-feedback` to `kind = 'inbox'` and
        // `goal_review_every_secs = 0` (superseding 0035's 6h interval).
        assert_eq!((fb_every, fb_kind.as_str()), (Some(0), "inbox"));
        assert_eq!((other_every, other_kind.as_str()), (None, "project"));

        conn.execute(
            "INSERT INTO run_outcomes (run_id, board, device, kind, terminal_state, \
             tokens_in, cached_tokens, tokens_out, reasoning_tokens, recorded_at) \
             VALUES ('run-tok-1', 'factory', 'mac-pro', 'worker', 'succeeded', \
                     10000, 8000, 500, 120, 2000)",
            [],
        )
        .unwrap();
        let (cached, reasoning): (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT cached_tokens, reasoning_tokens FROM run_outcomes WHERE run_id = 'run-tok-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((cached, reasoning), (Some(8000), Some(120)));
    }

    #[test]
    fn migration_0037_backfills_ready_at_feedback_origin_and_inbox_board() {
        let conn = migrated_to(36);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             goal_review_every_secs, created_at, updated_at) VALUES \
             ('board-feedback', 'Feedback', 'Triage', 'active', '[]', 1, '[]', 21600, 100, 100), \
             ('factory', 'Factory', 'Ship', 'active', '[]', 1, '[]', NULL, 100, 100); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('factory-1', 'factory', 1, 'Open task', '', '', 'open', 'p2', 1, 't3:a', 1, 5000, 5000), \
             ('factory-2', 'factory', 2, 'Done task', '', '', 'done', 'p2', 1, 't3:a', 1, 6000, 6000), \
             ('board-feedback-1', 'board-feedback', 1, 'FB item', '', '', 'open', 'p2', 1, 't3:a', 1, 7000, 7000); \
             INSERT INTO feedback (task, about, source, signature, reports, reporters, last_reported_at) \
             VALUES ('board-feedback-1', 'board', 'agent', 'sig-1', 2, '[\"t3:a\"]', 7000);",
        )
        .unwrap();
        migrate(&conn).unwrap();

        let open_row: (String, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT origin, ready_at, cooled_at FROM tasks WHERE id = 'factory-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(open_row, ("agent".to_owned(), Some(5000), None));

        let done_ready: Option<i64> = conn
            .query_row(
                "SELECT ready_at FROM tasks WHERE id = 'factory-2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(done_ready, None);

        let fb_origin: String = conn
            .query_row(
                "SELECT origin FROM tasks WHERE id = 'board-feedback-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fb_origin, "feedback");

        let fb_board: (String, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT kind, goal_review_every_secs, curate_every_secs FROM boards WHERE slug = 'board-feedback'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(fb_board, ("inbox".to_owned(), Some(0), None));

        let proj_board: (String, Option<i64>) = conn
            .query_row(
                "SELECT kind, goal_review_every_secs FROM boards WHERE slug = 'factory'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(proj_board, ("project".to_owned(), None));
    }

    #[test]
    fn migration_backfills_device_free_units_updated_at_from_heartbeat() {
        let conn = migrated_to(46);
        conn.execute_batch(
            "INSERT INTO devices (name, token_hash, user, created_at, free_units, heartbeat_at) VALUES \
             ('runner-a', 'h1', 0, 1000, 16, 5000), \
             ('runner-b', 'h2', 0, 1000, NULL, 6000), \
             ('runner-c', 'h3', 0, 1000, NULL, NULL);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let rows: Vec<(String, Option<i64>)> = conn
            .prepare("SELECT name, free_units_updated_at FROM devices ORDER BY name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                ("runner-a".to_owned(), Some(5000)),
                ("runner-b".to_owned(), None),
                ("runner-c".to_owned(), None),
            ]
        );
    }

    #[test]
    fn migration_0049_reindexes_existing_tasks_and_notes_for_cjk_search() {
        let conn = migrated_to(48);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES ('classics', 'Classics', '', 'active', '[]', 0, '[]', 0, 0); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('classics-1', 'classics', 1, '阜阳简牍整理', '仅简体记录', '', 'open', 'p2', 0, \
              't3:a', 1, 0, 10), \
             ('classics-2', 'classics', 2, '古文整理', '出土於阜阳的石經殘片', '', 'open', 'p2', 0, \
              't3:a', 1, 0, 20), \
             ('classics-3', 'classics', 3, 'Restart daemon', 'Latin body text', '', 'open', 'p2', 0, \
              't3:a', 1, 0, 30); \
             INSERT INTO notes (task, agent, kind, text, at) VALUES \
             ('classics-2', 't3:a', 'note', '校勘衞國銘文與石經', 1), \
             ('classics-3', 't3:a', 'note', 'verified in production', 2);",
        )
        .unwrap();

        // Pre-migration (migration 0024): traditional/simplified mismatch and inside-run misses.
        let pre_match = |raw_match: &str| -> Vec<String> {
            conn.prepare(
                "SELECT d.task FROM task_search JOIN task_search_docs d \
                 ON d.doc = task_search.rowid WHERE task_search MATCH ?1 ORDER BY d.task",
            )
            .unwrap()
            .query_map([raw_match], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };
        assert_eq!(pre_match("\"阜陽\"*"), Vec::<String>::new());
        assert_eq!(pre_match("\"石经\"*"), Vec::<String>::new());
        assert_eq!(pre_match("\"阜阳\"*"), vec!["classics-1"]);

        migrate(&conn).unwrap();

        let find = |q: &str| -> Vec<String> {
            let words: Vec<String> = q.split_whitespace().map(str::to_owned).collect();
            let fts = crate::search::search_query(&words, false).unwrap();
            conn.prepare(
                "SELECT d.task FROM task_search JOIN task_search_docs d \
                 ON d.doc = task_search.rowid WHERE task_search MATCH ?1 ORDER BY d.task",
            )
            .unwrap()
            .query_map([fts], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };

        // Pre-existing tasks and notes are reindexed for script folding and inside-run matching.
        assert_eq!(find("阜陽"), vec!["classics-1", "classics-2"]);
        assert_eq!(find("阜阳"), vec!["classics-1", "classics-2"]);
        assert_eq!(find("石经"), vec!["classics-2"]);
        assert_eq!(find("石經"), vec!["classics-2"]);
        assert_eq!(find("卫国"), vec!["classics-2"]);
        assert_eq!(find("restart"), vec!["classics-3"]);

        // Post-migration triggers keep `*_han` columns synced on every write.
        conn.execute_batch(
            "INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('classics-4', 'classics', 4, '漢代簡帛', '馬王堆帛書', '', 'open', 'p2', 0, \
              't3:a', 1, 0, 40); \
             UPDATE tasks SET title = '已更新標題', body = '不再包含旧词' WHERE id = 'classics-1'; \
             UPDATE notes SET text = '校勘秦簡殘片' WHERE task = 'classics-2'; \
             DELETE FROM notes WHERE task = 'classics-3'; \
             DELETE FROM tasks WHERE id = 'classics-3';",
        )
        .unwrap();

        assert_eq!(find("汉代"), vec!["classics-4"]);
        assert_eq!(find("马王堆"), vec!["classics-4"]);
        assert_eq!(find("阜陽"), vec!["classics-2"]);
        assert_eq!(find("标题"), vec!["classics-1"]);
        assert_eq!(find("秦简"), vec!["classics-2"]);
        assert_eq!(find("卫国"), Vec::<String>::new());
        assert_eq!(find("restart"), Vec::<String>::new());

        let docs: i64 = conn
            .query_row("SELECT COUNT(*) FROM task_search", [], |r| r.get(0))
            .unwrap();
        assert_eq!(docs, 3);
    }

    #[test]
    fn migration_0052_adds_device_approver_defaulting_to_zero() {
        let conn = migrated_to(51);
        conn.execute_batch(
            "INSERT INTO devices (name, token_hash, user, created_at) VALUES \
             ('mac', 'h-mac', 0, 1000), \
             ('phone', 'h-phone', 1, 1000);",
        )
        .unwrap();
        migrate(&conn).unwrap();
        let rows: Vec<(String, i64, i64)> = conn
            .prepare("SELECT name, user, approver FROM devices ORDER BY name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            rows,
            [("mac".to_owned(), 0, 0), ("phone".to_owned(), 1, 0),]
        );
    }

    #[test]
    fn migration_0055_adds_sample_resets_at_and_backfills_usage_bucket_anchors() {
        let conn = migrated_to(54);
        conn.execute_batch(
            "INSERT INTO usage_buckets ( \
                 provider, account, seven_day_pct, seven_day_resets_at, read_at, \
                 reserve_pct, anchor_day_start, anchor_pct \
             ) VALUES \
             ('antigravity', 'default', 74.43, 1_796_068_982_000, 1_795_676_400_000, \
              5.0, 1_795_636_980_000, 61.34), \
             ('openai', 'default', 10.0, NULL, 1_795_676_400_000, 5.0, NULL, NULL); \
             INSERT INTO usage_bucket_samples (provider, account, at, seven_day_pct) \
             VALUES ('antigravity', 'default', 1_795_676_400_000, 74.43);",
        )
        .unwrap();

        migrate(&conn).unwrap();

        let sample_reset: Option<i64> = conn
            .query_row(
                "SELECT seven_day_resets_at FROM usage_bucket_samples \
                 WHERE provider = 'antigravity' AND account = 'default'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(sample_reset, None);

        let anchors: Vec<(String, String, i64, i64, f64, i64)> = conn
            .prepare(
                "SELECT provider, account, resets_at, day_start, anchor_pct, updated_at \
                 FROM usage_bucket_anchors ORDER BY provider, account",
            )
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            anchors,
            [(
                "antigravity".to_owned(),
                "default".to_owned(),
                1_796_068_982_000,
                1_795_636_980_000,
                61.34,
                1_795_676_400_000,
            )]
        );
    }

    #[test]
    fn migration_0056_withdraws_open_asks_on_closed_tasks_with_audit_events() {
        let conn = migrated_to(55);
        conn.execute_batch(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) VALUES \
             ('vps', 'VPS', '', 'active', '[]', 0, '[]', 100, 100), \
             ('investment', 'Investment', '', 'active', '[]', 0, '[]', 100, 100); \
             INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, \
             auto, created_by, version, created_at, updated_at) VALUES \
             ('vps-1', 'vps', 1, 'Dropped task', '', '', 'dropped', 'p2', 0, 't3:a', 1, 100, 200), \
             ('vps-2', 'vps', 2, 'Blocked task', '', '', 'blocked', 'p2', 0, 't3:a', 1, 100, 200), \
             ('investment-1', 'investment', 1, 'Done task', '', '', 'done', 'p2', 0, 't3:a', 1, 100, 200); \
             INSERT INTO asks (id, board, task, agent, kind, question, options, status, created_at) VALUES \
             (1, 'vps', 'vps-1', 't3:a', 'decision', 'Orphan on dropped', '[]', 'open', 100), \
             (2, 'investment', 'investment-1', 't3:a', 'decision', 'Orphan on done', '[]', 'open', 100), \
             (3, 'investment', 'investment-1', 't3:a', 'decision', 'Answered on done', '[]', 'answered', 100), \
             (4, 'vps', 'vps-1', 't3:a', 'decision', 'Already withdrawn', '[]', 'withdrawn', 100), \
             (5, 'vps', 'vps-2', 't3:a', 'decision', 'Still open on blocked', '[]', 'open', 100), \
             (6, 'vps', NULL, 't3:a', 'decision', 'Board-level open ask', '[]', 'open', 100);",
        )
        .unwrap();

        migrate(&conn).unwrap();

        let statuses: Vec<(i64, String)> = conn
            .prepare("SELECT id, status FROM asks ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            statuses,
            [
                (1, "withdrawn".to_owned()),
                (2, "withdrawn".to_owned()),
                (3, "answered".to_owned()),
                (4, "withdrawn".to_owned()),
                (5, "open".to_owned()),
                (6, "open".to_owned()),
            ]
        );

        let events: Vec<(String, String, String, Option<String>, String)> = conn
            .prepare(
                "SELECT board, actor, type, task, payload FROM events \
                 WHERE type = 'ask_withdrawn' ORDER BY seq",
            )
            .unwrap()
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(events.len(), 2, "{events:?}");

        assert_eq!(
            (
                events[0].0.as_str(),
                events[0].1.as_str(),
                events[0].2.as_str(),
                events[0].3.as_deref()
            ),
            ("vps", "server", "ask_withdrawn", Some("vps-1"))
        );
        let p0: serde_json::Value = serde_json::from_str(&events[0].4).unwrap();
        assert_eq!(
            p0,
            serde_json::json!({
                "id": 1,
                "auto": true,
                "cause": "task_dropped_backfill",
                "task_status": "dropped",
                "reason": "backfill: task vps-1 is already dropped",
            })
        );

        assert_eq!(
            (
                events[1].0.as_str(),
                events[1].1.as_str(),
                events[1].2.as_str(),
                events[1].3.as_deref()
            ),
            (
                "investment",
                "server",
                "ask_withdrawn",
                Some("investment-1")
            )
        );
        let p1: serde_json::Value = serde_json::from_str(&events[1].4).unwrap();
        assert_eq!(
            p1,
            serde_json::json!({
                "id": 2,
                "auto": true,
                "cause": "task_done_backfill",
                "task_status": "done",
                "reason": "backfill: task investment-1 is already done",
            })
        );
    }

    #[test]
    fn migration_0057_backfills_is_proposal_from_body_and_title_and_clears_stale_ready_at() {
        let conn = migrated_to(56);
        let t = 1_760_000_000_000_i64;
        conn.execute(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) \
             VALUES ('app', 'App', '', 'active', '[]', 1, '[]', ?1, ?1)",
            [t],
        )
        .unwrap();
        let insert_task =
            |id: &str, num: i64, title: &str, body: &str, auto: i64, ready_at: Option<i64>| {
                conn.execute(
                    "INSERT INTO tasks (id, board, number, title, body, acceptance, status, \
                 priority, auto, created_by, version, created_at, updated_at, ready_at) \
                 VALUES (?1, 'app', ?2, ?3, ?4, '', 'open', 'p2', ?5, 't3:a', 1, ?6, ?6, ?7)",
                    rusqlite::params![id, num, title, body, auto, t, ready_at],
                )
                .unwrap();
            };
        // 1. Classic body-prefixed proposal (auto=0).
        insert_task(
            "app-1",
            1,
            "Cache builds",
            "Proposal: cache builds",
            0,
            None,
        );
        // 2. Stranded title-prefixed proposal (body starts with "Problem:", stale ready_at).
        insert_task(
            "app-2",
            2,
            "Proposal: fix drain race",
            "Problem:\nRace on restart.",
            0,
            Some(t),
        );
        // 3. Lowercase + leading whitespace title prefix.
        insert_task(
            "app-3",
            3,
            "  proposal: deflake test",
            "Problem: flaky under load",
            0,
            Some(t),
        );
        // 4. Already-accepted proposal (auto=1): gets is_proposal=1 provenance, keeps ready_at.
        insert_task(
            "app-4",
            4,
            "Proposal: already accepted",
            "Problem: shipped to ready",
            1,
            Some(t),
        );
        // 5. Feedback item whose body starts with "Proposal:": stays is_proposal=0.
        insert_task(
            "app-5",
            5,
            "Feedback item",
            "Proposal: reporter text",
            1,
            Some(t),
        );
        conn.execute(
            "INSERT INTO feedback (task, about, source, signature, reports, reporters, last_reported_at) \
             VALUES ('app-5', 'board', 'agent', 'sig-1', 1, '[]', ?1)",
            [t],
        )
        .unwrap();
        // 6. Plain human-only task (auto=0, no prefix): stays is_proposal=0 and keeps ready_at.
        insert_task(
            "app-6",
            6,
            "Register domain",
            "User action required",
            0,
            Some(t),
        );

        conn.execute_batch(MIGRATIONS[56]).unwrap();

        let row = |id: &str| -> (bool, Option<i64>) {
            conn.query_row(
                "SELECT is_proposal, ready_at FROM tasks WHERE id = ?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        assert_eq!(row("app-1"), (true, None));
        assert_eq!(row("app-2"), (true, None));
        assert_eq!(row("app-3"), (true, None));
        assert_eq!(row("app-4"), (true, Some(t)));
        assert_eq!(row("app-5"), (false, Some(t)));
        assert_eq!(row("app-6"), (false, Some(t)));
    }

    #[test]
    fn migration_0062_adds_nullable_reason_column_to_runs() {
        let conn = migrated_to(61);
        let t = 1_760_000_000_000_i64;
        conn.execute(
            "INSERT INTO devices (name, token_hash, role, created_at) VALUES ('mac', 'h', 'runner', ?1)",
            [t],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO runs (id, kind, origin, device, runner, state, cost_units, created_at, updated_at) \
             VALUES ('run-pre0062', 'merge', 'managed', 'mac', 'deterministic', 'failed', 1, ?1, ?1)",
            [t],
        )
        .unwrap();

        migrate(&conn).unwrap();

        let existing: Option<String> = conn
            .query_row(
                "SELECT reason FROM runs WHERE id = 'run-pre0062'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(existing, None);

        conn.execute(
            "UPDATE runs SET reason = 'gh pr merge failed' WHERE id = 'run-pre0062'",
            [],
        )
        .unwrap();
        let updated: Option<String> = conn
            .query_row(
                "SELECT reason FROM runs WHERE id = 'run-pre0062'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(updated.as_deref(), Some("gh pr merge failed"));
    }

    #[test]
    fn migration_0064_adds_nullable_task_change_column_to_asks() {
        let conn = migrated_to(63);
        let t = 1_760_000_000_000_i64;
        conn.execute(
            "INSERT INTO boards (slug, title, goal, status, repos, autopilot, home_devices, \
             created_at, updated_at) \
             VALUES ('app', 'App', '', 'active', '[]', 1, '[]', ?1, ?1)",
            [t],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agents (id, handle, runtime, device, role, state, last_seen, created_at) \
             VALUES ('t3:a', 't3:a', 'claude', 'mac', 'worker', 'running', ?1, ?1)",
            [t],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO asks (board, agent, kind, question, options, status, created_at) \
             VALUES ('app', 't3:a', 'decision', 'Drop it?', '[]', 'open', ?1)",
            [t],
        )
        .unwrap();
        let ask_id = conn.last_insert_rowid();

        migrate(&conn).unwrap();

        let existing: Option<String> = conn
            .query_row(
                "SELECT task_change FROM asks WHERE id = ?1",
                [ask_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(existing, None);

        conn.execute(
            "UPDATE asks SET task_change = '{\"drop\":true}' WHERE id = ?1",
            [ask_id],
        )
        .unwrap();
        let updated: Option<String> = conn
            .query_row(
                "SELECT task_change FROM asks WHERE id = ?1",
                [ask_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(updated.as_deref(), Some("{\"drop\":true}"));
    }
}
