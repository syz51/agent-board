//! agent-board server: storage, rules, the `/v1` HTTP API with its event stream,
//! snapshot rendering, the embedded web view and the Telegram notifier.
//!
//! The binary (`board serve`, `board admin`) uses [`serve`], [`create_device`],
//! [`telegram_pair`] and [`backup`]; tests build [`app`] over a [`Db`] with a [`ManualClock`].

mod api;
mod auth;
mod clock;
mod config;
mod db;
mod device_rpc;
mod error;
mod events;
mod han_fold;
mod ops;
mod search;
mod secret_broker;
mod snapshot;
mod state;
mod store;
mod telegram;
mod text;
mod web;

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use board_proto::{BoardSlug, DeviceName};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

pub use auth::DeviceTokenKind;
pub use clock::{Clock, ManualClock, SystemClock};
pub use config::{
    AutotuneConfig, SchedulerConfig, ServerConfig, Settings, TELEGRAM_TOKEN_ENV, TelegramConfig,
};
pub use db::Db;
pub use error::Error;
pub use ops::devices::DeviceInfo;
pub use ops::health::HealthFeedbackSweepSummary;
pub use ops::leases::{globs_overlap, matching_overlap_paths};
pub use ops::pathology::PathologySweepSummary;
pub use ops::replay::{ReplayOptions, load_policy_config, replay_schedule};
pub use ops::runs::is_standard_upgrade_deploy_check;
pub use state::AppState;
#[doc(hidden)]
pub use telegram::run_telegram_checks_once;
pub use telegram::spawn_telegram;
pub use text::frame_peer_text;

/// How often expired leases are swept (and `lease_expired` recorded).
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// The HTTP application: `/healthz`, the `/v1` API and the web view.
pub fn app(state: AppState) -> axum::Router {
    api::router(state)
}

/// Runs the server until SIGTERM or Ctrl-C, then shuts down gracefully: event streams end,
/// in-flight requests finish, background tasks stop.
pub async fn serve(config: ServerConfig) -> Result<(), Error> {
    config.check()?;
    let db = Db::open_with_cache(
        &config.db,
        config.defaults.sqlite_writer_cache_kib,
        config.defaults.sqlite_reader_cache_kib,
    )?;
    let state = AppState::new(db, &config, Arc::new(SystemClock));
    let listener = TcpListener::bind(config.listen).await?;
    tracing::info!(addr = %config.listen, "board server listening");
    let mut tasks = vec![spawn_sweeper(state.clone())];
    // A token alone starts the notifier; the chat is then paired (`board admin telegram-pair`).
    let telegram = config.telegram.clone().unwrap_or_default();
    match spawn_telegram(state.clone(), telegram)? {
        Some(task) => tasks.push(task),
        None if config.telegram.is_some() => tracing::warn!(
            "telegram is configured without a token; set {TELEGRAM_TOKEN_ENV} or bot_token"
        ),
        None => {}
    }
    let stopping = state.clone();
    let served = axum::serve(listener, app(state.clone()))
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            tracing::info!("shutting down");
            stopping.shutdown();
        })
        .await;
    state.shutdown();
    for task in tasks {
        let _ = task.await;
    }
    served.map_err(Error::from)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "cannot listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::error!(%error, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

/// Runs one sweeper tick:
/// 1. Sweeps expired leases, expired runs, paused feedback board, timed board limits, and
///    timed usage reserves in one short write transaction.
/// 2. Announces passed `not_before` times, quiet reviews, and owners away from their `doing`
///    tasks, sweeps Icebox, and ends sessions marked running but long unseen in one write
///    transaction (notices come first so a notice due as a session ends still goes out).
/// 3. Prunes old run events, health samples, stale unreported schedule sources, and API error
///    records in a separate write transaction so pruning never holds the writer lock across
///    expiry or notices.
/// 4. Runs pathology detection, opt-in health feedback, read-then-write scheduler autotune,
///    per-board temporary board sweeps, and batched history pruning.
///
/// Stops early between phases if `state.stopped()` is signaled.
pub async fn sweep_once(state: &AppState) {
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    let expired_parked_secrets = state.secret_broker().drain_expired_parked(state.now());
    let secret_broker = state.secret_broker().clone();
    // Phase 1: fast lease/run/limit/reserve expirations, expired parked secret tasks,
    // and orphaned secret-parked tasks whose in-memory prompts were lost on server restart.
    let swept = state
        .write(move |cx| {
            for expired in expired_parked_secrets {
                ops::tasks::resolve_parked_secret_task(
                    cx,
                    &expired.task_id,
                    &expired.request_id,
                    &expired.label,
                    &expired.device,
                    expired.agent.as_ref(),
                    ops::tasks::SecretTaskResolution::TimedOut,
                )?;
            }
            ops::tasks::reconcile_orphaned_secret_tasks(cx, |request_id| {
                secret_broker.has_request(request_id)
            })?;
            ops::leases::sweep_expired(cx)?;
            ops::runs::sweep_expired(cx)?;
            ops::boards::resume_feedback_board(cx)?;
            ops::boards::sweep_expired_limits(cx)?;
            ops::usage::sweep_expired_reserves(cx)
        })
        .await;
    if let Err(error) = swept {
        tracing::error!(%error, "expiry sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    // Phase 2: notices, Icebox, and unseen-session expiry in one transaction so
    // notices due as a session ends still go out.
    let noticed = state
        .write(|cx| {
            ops::tasks::announce_not_before(cx)?;
            ops::tasks::announce_quiet_reviews(cx)?;
            ops::tasks::announce_idle_doing(cx)?;
            ops::tasks::sweep_icebox(cx)?;
            ops::agents::end_unseen(cx)
        })
        .await;
    if let Err(error) = noticed {
        tracing::error!(%error, "notice and session sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    // Phase 3: background pruning in its own write transaction so queued HTTP
    // heartbeats and writes can run between phases.
    let pruned = state
        .write(|cx| {
            ops::runs::prune_run_events(cx)?;
            ops::health::prune_samples(cx)?;
            ops::health::prune_stale_schedules(cx)?;
            ops::feedback::prune_signals(cx)?;
            ops::stats::prune_operational_tables(cx)?;
            Ok(())
        })
        .await;
    if let Err(error) = pruned {
        tracing::error!(%error, "pruning sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    // Run pathology detection in its own isolated write transaction so a
    // failure never blocks leases, run expiry, notices, or pruning.
    if let Err(error) = state.write(ops::pathology::sweep_pathologies).await {
        tracing::error!(%error, "pathology sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    // Opt-in health & schedule auto-feedback sweep (skipped with zero writer
    // contention when `defaults.health_feedback_enabled` is false).
    if state.settings().health_feedback_enabled
        && let Err(error) = state.write(ops::health::sweep_health_feedback).await
    {
        tracing::error!(%error, "health feedback sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    // Run automated scheduler evaluation & guardrailed self-tuning in a
    // read-then-write split so replay never holds the SQLite writer lock.
    if let Err(error) = ops::autotune::sweep_autotune_async(state).await {
        tracing::error!(%error, "scheduler autotune sweep failed");
    }
    if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
        return;
    }
    sweep_temporary(state).await;
    if let Err(error) = prune_history(state).await {
        tracing::error!(%error, "pruning old history failed");
    }
}

/// Runs [`sweep_once`] every minute until shutdown (after `settings.sweeper_initial_delay_secs`
/// so restarts do not immediately contend with reconnecting heartbeats).
///
/// The sweep of temporary boards, and the shutdown, record that the server is alive, so the
/// next run knows how long the server was down.
pub fn spawn_sweeper(state: AppState) -> JoinHandle<()> {
    tokio::spawn(async move {
        let started = state.started().timestamp_millis();
        let initial_delay = Duration::from_secs(state.settings().sweeper_initial_delay_secs);
        let mut tick =
            tokio::time::interval_at(tokio::time::Instant::now() + initial_delay, SWEEP_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = state.stopped() => {
                    let alive = state.write(move |cx| ops::boards::mark_alive(cx, started));
                    if let Err(error) = alive.await {
                        tracing::error!(%error, "recording the shutdown time failed");
                    }
                    return;
                }
                _ = tick.tick() => {
                    sweep_once(&state).await;
                }
            }
        }
    })
}

/// Batches of history one sweep prunes at most; a larger backlog waits for the next sweep.
const PRUNE_BATCHES: usize = 100;

/// Deletes events and refused claims past the stats window, one batch per transaction so
/// other writes go between them, until a batch finds none due or the server stops. Returns
/// how many events and refused claims went.
pub(crate) async fn prune_history(state: &AppState) -> Result<(usize, usize), Error> {
    let mut pruned = (0, 0);
    for _ in 0..PRUNE_BATCHES {
        if futures_util::FutureExt::now_or_never(state.stopped()).is_some() {
            break;
        }
        let (events, refusals) = state.write(|cx| ops::stats::prune_history(cx)).await?;
        pruned = (pruned.0 + events, pruned.1 + refusals);
        // An event batch can come back short while due events remain behind one dated
        // later (a clock that was ahead), so only an empty one ends the pass.
        if events == 0 && refusals < ops::stats::PRUNE_BATCH {
            break;
        }
    }
    Ok(pruned)
}

/// What one sweep of temporary boards did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TemporarySweep {
    pub closed: Vec<BoardSlug>,
    pub deleted: Vec<BoardSlug>,
    /// Boards whose transaction failed; logged, and tried again on the next sweep.
    pub failed: Vec<BoardSlug>,
}

/// Closes or deletes the temporary boards that are due, each in its own transaction. First
/// records, in a transaction of its own, that this run of the server is alive: idle time is
/// counted less the time the server was down, which is known only once this run is
/// recorded, so when that fails nothing is swept.
pub(crate) async fn sweep_temporary(state: &AppState) -> TemporarySweep {
    use ops::boards::Swept;
    let mut out = TemporarySweep::default();
    let started = state.started().timestamp_millis();
    if let Err(error) = state
        .write(move |cx| ops::boards::mark_alive(cx, started))
        .await
    {
        tracing::error!(%error, "recording that the server is alive failed; no temporary board swept");
        return out;
    }
    let due = match state.read(ops::boards::temporary_due).await {
        Ok(due) => due,
        Err(error) => {
            tracing::error!(%error, "temporary board sweep failed");
            return out;
        }
    };
    for slug in due {
        let board = slug.clone();
        match state
            .write(move |cx| ops::boards::sweep_temporary(cx, &board))
            .await
        {
            Ok(Some(Swept::Closed)) => {
                tracing::info!(board = %slug, "closed idle temporary board");
                out.closed.push(slug);
            }
            Ok(Some(Swept::Deleted)) => {
                tracing::info!(board = %slug, "deleted idle temporary board");
                out.deleted.push(slug);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::error!(board = %slug, %error, "temporary board sweep failed");
                out.failed.push(slug);
            }
        }
    }
    out
}

/// Creates a device (a user device when `user`) in the database at `db_path` and returns
/// its token, shown once. For `board admin` on the host.
pub fn create_device(db_path: &Path, name: &DeviceName, user: bool) -> Result<String, Error> {
    let kind = if user {
        DeviceTokenKind::User
    } else {
        DeviceTokenKind::Device
    };
    create_device_with_kind(db_path, name, kind)
}

/// Creates a device with an explicit [`DeviceTokenKind`] in the database at `db_path` and
/// returns its token, shown once. For `board admin` on the host.
pub fn create_device_with_kind(
    db_path: &Path,
    name: &DeviceName,
    kind: DeviceTokenKind,
) -> Result<String, Error> {
    let db = Db::open(db_path)?;
    db.create_device_with_kind(name, kind, SystemClock.now())
}

/// Creates a one-time Telegram pairing code in the database at `db_path` and returns it,
/// shown once; with `replace` the code may take over from a paired chat. For `board admin` on the host.
pub fn telegram_pair(db_path: &Path, replace: bool) -> Result<String, Error> {
    let db = Db::open(db_path)?;
    db.create_telegram_pairing(replace, SystemClock.now())
}

/// Default maximum time [`backup`] waits for another backup holding the lock file.
pub const DEFAULT_BACKUP_LOCK_TIMEOUT: Duration = Duration::from_secs(300);

const BACKUP_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Returns the advisory lock file path used to serialize backups of `db_path`.
///
/// The lock sits beside `db_path` (canonicalized when possible so symlinks and relative
/// paths targeting the same database serialize on the same inode) as `<db>.backup.lock`.
pub fn backup_lock_path(db_path: &Path) -> PathBuf {
    let base = std::fs::canonicalize(db_path).unwrap_or_else(|_| db_path.to_path_buf());
    let mut os = base.into_os_string();
    os.push(".backup.lock");
    PathBuf::from(os)
}

/// Exclusive OS advisory lock guarding `VACUUM INTO` backups of a database.
///
/// Dropping this guard truncates the holder PID (best effort) and unlocks/closes the file
/// descriptor, so the kernel releases the lock on return, error, panic, or abrupt exit.
/// The lock file itself stays on disk so concurrent waiters always lock the same inode.
struct BackupLock {
    file: std::fs::File,
}

impl Drop for BackupLock {
    fn drop(&mut self) {
        let _ = self.file.set_len(0);
        let _ = self.file.unlock();
    }
}

fn format_lock_timeout(timeout: Duration) -> String {
    if timeout.subsec_nanos() == 0 {
        format!("{}s", timeout.as_secs())
    } else if timeout.as_secs() == 0 {
        format!("{}ms", timeout.as_millis())
    } else {
        format!("{:.1}s", timeout.as_secs_f64())
    }
}

fn acquire_backup_lock(db_path: &Path, timeout: Duration) -> Result<BackupLock, Error> {
    use std::io::{Read as _, Seek as _, Write as _};
    let path = backup_lock_path(db_path);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    let started = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) => {
                let elapsed = started.elapsed();
                if elapsed >= timeout {
                    let mut raw = String::new();
                    let _ = file.rewind();
                    let _ = file.read_to_string(&mut raw);
                    let holder = match raw.trim().parse::<u32>() {
                        Ok(pid) => format!("pid {pid}"),
                        Err(_) => "another process".to_owned(),
                    };
                    return Err(Error::Config(format!(
                        "timed out after {} waiting for backup lock {} ({holder} holds it); \
                         wait for the other backup to finish or pass a larger --lock-timeout",
                        format_lock_timeout(timeout),
                        path.display(),
                    )));
                }
                let remaining = timeout.saturating_sub(elapsed);
                std::thread::sleep(remaining.min(BACKUP_LOCK_POLL_INTERVAL));
            }
            Err(std::fs::TryLockError::Error(err)) => return Err(Error::Io(err)),
        }
    }
    // Best-effort holder PID for timeout diagnostics; the kernel flock is authoritative.
    let _ = file.set_len(0);
    let _ = file.rewind();
    let _ = writeln!(file, "{}", std::process::id());
    let _ = file.flush();
    Ok(BackupLock { file })
}

/// Writes a consistent copy of the database at `db_path`, which must exist, to `out_path`
/// (`VACUUM INTO`), which must not exist yet.
///
/// Serializes concurrent backups of the same database with an exclusive advisory lock
/// beside `db_path` (waiting up to [`DEFAULT_BACKUP_LOCK_TIMEOUT`]).
pub fn backup(db_path: &Path, out_path: &Path) -> Result<(), Error> {
    backup_with_timeout(db_path, out_path, DEFAULT_BACKUP_LOCK_TIMEOUT)
}

/// Writes a consistent copy of the database at `db_path` to `out_path` (`VACUUM INTO`),
/// waiting at most `lock_timeout` for another backup of the same database to finish.
pub fn backup_with_timeout(
    db_path: &Path,
    out_path: &Path,
    lock_timeout: Duration,
) -> Result<(), Error> {
    // Opening a missing file would create an empty database and back that up.
    if !db_path.is_file() {
        return Err(Error::Config(format!(
            "{} is not a database file; pass the server's database (`db` in server.toml)",
            db_path.display()
        )));
    }
    if out_path.exists() {
        return Err(Error::Config(format!(
            "{} already exists; choose a new backup path",
            out_path.display()
        )));
    }
    let out = out_path
        .to_str()
        .ok_or_else(|| Error::Config(format!("backup path {} is not UTF-8", out_path.display())))?;
    let _lock = acquire_backup_lock(db_path, lock_timeout)?;
    // Re-check after waiting for the lock in case the previous holder wrote the same target.
    if out_path.exists() {
        return Err(Error::Config(format!(
            "{} already exists; choose a new backup path",
            out_path.display()
        )));
    }
    let conn = db::open_file(db_path)?;
    conn.execute("VACUUM INTO ?1", [out])?;
    Ok(())
}
