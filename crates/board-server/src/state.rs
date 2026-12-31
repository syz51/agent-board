use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue};
use board_proto::{DeviceName, TaskId, Timestamp};
use tokio::sync::{Semaphore, watch};

use crate::clock::{Clock, now_ms};
use crate::config::{ServerConfig, Settings};
use crate::db::{Ctx, Db};
use crate::device_rpc::DeviceRpcBroker;
use crate::error::{Error, Result, conflict, overloaded};
use crate::secret_broker::SecretBroker;

/// `Retry-After` hint (in seconds) returned when write load shedding triggers HTTP 503.
pub(crate) const OVERLOAD_RETRY_AFTER_SECS: u64 = 2;

/// Marks a write request cancelled if the caller's future is dropped before `Db::write`
/// starts its transaction.
struct CancelBeforeStart {
    cancelled: Arc<AtomicBool>,
    started: Arc<AtomicBool>,
}

impl Drop for CancelBeforeStart {
    fn drop(&mut self) {
        if !self.started.load(Ordering::Acquire) {
            self.cancelled.store(true, Ordering::Release);
        }
    }
}

/// Metadata for an in-flight `POST /v1/tasks/{id}/surface` request so a concurrent caller
/// receives an actionable `409 version_conflict` before any duplicate device RPC is issued.
#[derive(Debug, Clone)]
struct SurfaceInFlight {
    actor: String,
    device: Option<DeviceName>,
}

/// RAII guard holding the exclusive per-task in-flight surface slot on [`AppState`].
/// Automatically clears the slot on completion, error, panic, or request cancellation.
pub(crate) struct SurfaceGuard {
    in_flight: Arc<std::sync::Mutex<HashMap<TaskId, SurfaceInFlight>>>,
    task_id: TaskId,
}

impl Drop for SurfaceGuard {
    fn drop(&mut self) {
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.remove(&self.task_id);
    }
}

/// Everything a request handler needs: the database, the clock and the settings.
/// Cheap to clone.
#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

struct Inner {
    db: Db,
    db_path: PathBuf,
    clock: Arc<dyn Clock>,
    /// When this server started: it names this run in `server_runs`, from which the
    /// temporary-board sweep knows how long the server was down.
    started: Timestamp,
    settings: Settings,
    users: Vec<String>,
    trust_identity_header: bool,
    public_url: Option<String>,
    /// The build's response headers: version, commit, order stamp, and supported features.
    build: [(HeaderName, HeaderValue); 4],
    rpc: DeviceRpcBroker,
    secrets: SecretBroker,
    /// Per-task in-flight guard for `POST /v1/tasks/{id}/surface` so concurrent callers or
    /// multi-device auto-surface races fail fast before issuing duplicate `task.surface` RPCs.
    surface_in_flight: Arc<std::sync::Mutex<HashMap<TaskId, SurfaceInFlight>>>,
    shutdown: watch::Sender<bool>,
    /// Bounds total concurrent writes (1 active + `settings.max_write_waiters` queued).
    /// Excess callers fail fast with `503 Service Unavailable` + `Retry-After` without
    /// spawning blocking threads.
    write_queue: Arc<Semaphore>,
    /// Serializes blocking-pool writes so at most 1 blocking thread ever waits on SQLite's
    /// writer mutex at a time; queued callers await asynchronously and cancel cleanly.
    write_turn: Arc<Semaphore>,
    /// Fires when `read_then_write` finishes its read transaction before waiting for the
    /// writer, so tests wait on the render itself instead of polling a read counter.
    #[cfg(test)]
    after_read_then_write_read: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl AppState {
    /// Builds the state over an open database. Tests pass an in-memory database and a
    /// [`crate::ManualClock`].
    pub fn new(db: Db, config: &ServerConfig, clock: Arc<dyn Clock>) -> Self {
        let (shutdown, _) = watch::channel(false);
        let started = now_ms(clock.as_ref());
        let mut settings = config.defaults.clone();
        settings.scheduler_autotune = config.scheduler.autotune.clone();
        Self {
            inner: Arc::new(Inner {
                db,
                db_path: config.db.clone(),
                clock,
                started,
                settings,
                users: config.users.clone(),
                trust_identity_header: config.trust_identity_header,
                public_url: config
                    .public_url
                    .as_deref()
                    .map(|u| u.trim_end_matches('/').to_owned()),
                build: [
                    (
                        HeaderName::from_static(board_proto::VERSION_HEADER),
                        HeaderValue::from_static(board_proto::VERSION),
                    ),
                    (
                        HeaderName::from_static(board_proto::COMMIT_HEADER),
                        // The binary passes 12 hex digits or `unknown`; anything else is
                        // not reported.
                        HeaderValue::from_str(&config.commit)
                            .unwrap_or_else(|_| HeaderValue::from_static("unknown")),
                    ),
                    (
                        HeaderName::from_static(board_proto::BUILT_HEADER),
                        // The binary passes seconds since the epoch or `unknown`.
                        HeaderValue::from_str(&config.built)
                            .unwrap_or_else(|_| HeaderValue::from_static("unknown")),
                    ),
                    (
                        HeaderName::from_static(board_proto::FEATURES_HEADER),
                        HeaderValue::from_static(board_proto::SERVER_FEATURES),
                    ),
                ],
                rpc: DeviceRpcBroker::new(),
                secrets: SecretBroker::new(),
                surface_in_flight: Arc::new(std::sync::Mutex::new(HashMap::new())),
                shutdown,
                write_queue: Arc::new(Semaphore::new(
                    config.defaults.max_write_waiters.saturating_add(1),
                )),
                write_turn: Arc::new(Semaphore::new(1)),
                #[cfg(test)]
                after_read_then_write_read: std::sync::Mutex::new(None),
            }),
        }
    }

    /// The response headers naming this build and its supported features.
    pub(crate) fn build_headers(&self) -> &[(HeaderName, HeaderValue); 4] {
        &self.inner.build
    }

    /// The commit this build reports.
    pub(crate) fn commit(&self) -> &str {
        self.inner.build[1].1.to_str().unwrap_or("unknown")
    }

    /// The current time, truncated to the stored precision.
    pub fn now(&self) -> Timestamp {
        now_ms(self.inner.clock.as_ref())
    }

    /// When this server started, on its clock.
    pub(crate) fn started(&self) -> Timestamp {
        self.inner.started
    }

    /// Creates a device (a user device when `user`) and returns its token, shown once.
    pub fn create_device(&self, name: &board_proto::DeviceName, user: bool) -> Result<String> {
        self.inner.db.create_device(name, user, self.now())
    }

    /// Creates a device with an explicit [`DeviceTokenKind`](crate::auth::DeviceTokenKind)
    /// and returns its token, shown once.
    pub fn create_device_with_kind(
        &self,
        name: &board_proto::DeviceName,
        kind: crate::auth::DeviceTokenKind,
    ) -> Result<String> {
        self.inner
            .db
            .create_device_with_kind(name, kind, self.now())
    }

    /// Creates a one-time Telegram pairing code and returns it, shown once.
    pub fn create_telegram_pairing(&self, replace: bool) -> Result<String> {
        self.inner.db.create_telegram_pairing(replace, self.now())
    }

    /// Checks whether `task_id` currently has a standing `review: pass` decision note
    /// written after its latest move to `review` by a registered `review` run (any device)
    /// or legacy registered review judge.
    pub async fn standing_review_pass(
        &self,
        task_id: &board_proto::TaskId,
    ) -> Result<Option<board_proto::Note>> {
        let id = task_id.clone();
        self.read(move |cx| crate::ops::runs::standing_review_pass(cx, &id))
            .await
    }

    /// Ends event streams and background tasks; called on server shutdown.
    pub fn shutdown(&self) {
        self.inner.shutdown.send_replace(true);
    }

    /// Whether `device` currently has an active `GET /v1/devices/{name}/rpc/poll` long-poll.
    pub fn has_active_device_poller(&self, device: &DeviceName) -> bool {
        self.inner.rpc.has_active_poller(device)
    }

    /// Whether a live `/wait` long-poll connection is currently waiting on secret `id`.
    pub fn has_secret_waiter(&self, id: &str) -> bool {
        self.inner.secrets.has_waiter(id)
    }

    /// Resolves once [`AppState::shutdown`] has been called.
    pub(crate) async fn stopped(&self) {
        let mut rx = self.inner.shutdown.subscribe();
        // Only fails when the sender is gone, which cannot happen while `self` lives.
        let _ = rx.wait_for(|stop| *stop).await.map(|_| ());
    }

    pub(crate) fn db(&self) -> &Db {
        &self.inner.db
    }

    pub(crate) fn db_path(&self) -> &Path {
        &self.inner.db_path
    }

    pub(crate) fn settings(&self) -> &Settings {
        &self.inner.settings
    }

    pub(crate) fn is_user_login(&self, login: &str) -> bool {
        self.inner.trust_identity_header && self.inner.users.iter().any(|u| u == login)
    }

    pub(crate) fn trusts_identity_header(&self) -> bool {
        self.inner.trust_identity_header
    }

    pub(crate) fn public_url(&self) -> Option<&str> {
        self.inner.public_url.as_deref()
    }

    pub(crate) fn device_rpc(&self) -> &DeviceRpcBroker {
        &self.inner.rpc
    }

    pub(crate) fn secret_broker(&self) -> &SecretBroker {
        &self.inner.secrets
    }

    /// Acquires the exclusive per-task in-flight slot for `POST /v1/tasks/{id}/surface`.
    /// Returns `409 version_conflict` with an actionable `next` hint if another surface
    /// request for `task_id` is already running.
    pub(crate) fn try_begin_surface(
        &self,
        task_id: &TaskId,
        actor: String,
        device: Option<DeviceName>,
    ) -> Result<SurfaceGuard> {
        let mut map = self
            .inner
            .surface_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = map.get(task_id) {
            let target = existing
                .device
                .as_ref()
                .map(|d| format!(" on {d}"))
                .unwrap_or_default();
            return Err(conflict(
                format!(
                    "{task_id} is already being surfaced{target} (initiated by {})",
                    existing.actor
                ),
                format!(
                    "wait for the in-flight surface of {task_id} to complete, then run `board show {task_id}` to inspect the active interactive session"
                ),
            ));
        }
        map.insert(task_id.clone(), SurfaceInFlight { actor, device });
        Ok(SurfaceGuard {
            in_flight: Arc::clone(&self.inner.surface_in_flight),
            task_id: task_id.clone(),
        })
    }

    /// Runs a write transaction on a blocking thread, bounding queued waiters asynchronously
    /// so slow disk I/O cannot pile up `spawn_blocking` threads toward `pids_limit`.
    ///
    /// - When `max_write_waiters` are already queued behind the active writer, fails fast
    ///   with `503 Service Unavailable` (`Retry-After`) without spawning a blocking thread.
    /// - Queued callers await `write_turn` asynchronously (0 extra blocking threads); if the
    ///   caller's future is dropped before acquiring the writer mutex, the queue slot is
    ///   freed immediately and `f` never executes.
    /// - If `write_queue_timeout_secs > 0` elapses before acquiring `write_turn`, fails fast
    ///   with `503 Service Unavailable` (`Retry-After`) and `f` never executes.
    pub(crate) async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Ctx<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let queue_permit = self
            .inner
            .write_queue
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                overloaded(
                    format!(
                        "write queue is full (limit {} queued waiters)",
                        self.inner.settings.max_write_waiters
                    ),
                    OVERLOAD_RETRY_AFTER_SECS,
                )
            })?;

        let turn_permit = {
            let acquire = self.inner.write_turn.clone().acquire_owned();
            let timeout_secs = self.inner.settings.write_queue_timeout_secs;
            if timeout_secs > 0 {
                match tokio::time::timeout(Duration::from_secs(timeout_secs), acquire).await {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => return Err(Error::Internal("write queue closed".into())),
                    Err(_) => {
                        return Err(overloaded(
                            format!(
                                "timed out after {timeout_secs}s waiting for the database writer"
                            ),
                            OVERLOAD_RETRY_AFTER_SECS,
                        ));
                    }
                }
            } else {
                acquire
                    .await
                    .map_err(|_| Error::Internal("write queue closed".into()))?
            }
        };

        let cancelled = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let guard = CancelBeforeStart {
            cancelled: Arc::clone(&cancelled),
            started: Arc::clone(&started),
        };
        let state = self.clone();
        let out = tokio::task::spawn_blocking(move || {
            let _queue_permit = queue_permit;
            let _turn_permit = turn_permit;
            state.inner.db.write_if_not_cancelled(
                &cancelled,
                &started,
                || state.now(),
                &state.inner.settings,
                f,
            )
        })
        .await
        .map_err(|e| Error::Internal(format!("write task failed: {e}")))?;
        drop(guard);
        out
    }

    /// Runs a read transaction on a blocking thread.
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Ctx<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let state = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = state.now();
            state.inner.db.read(now, &state.inner.settings, f)
        })
        .await
        .map_err(|e| Error::Internal(format!("read task failed: {e}")))?
    }

    #[cfg(test)]
    pub(crate) fn write_queue_available_permits(&self) -> usize {
        self.inner.write_queue.available_permits()
    }

    #[cfg(test)]
    pub(crate) fn write_turn_available_permits(&self) -> usize {
        self.inner.write_turn.available_permits()
    }

    /// Returns a oneshot that fires as soon as the next [`AppState::read_then_write`]
    /// finishes its read transaction and before its write transaction acquires the writer.
    #[cfg(test)]
    pub(crate) fn on_read_then_write_read_done(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self
            .inner
            .after_read_then_write_read
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(tx);
        rx
    }

    /// Runs `read` in a read transaction, then `write` with its result through the bounded
    /// async write queue. The writer is held only for `write`, so the work in `read` neither
    /// waits for other writes nor makes them wait, and queued write phases cannot pile up
    /// blocking threads. Other writes may commit between the two: `write` checks whatever it
    /// relies on from `read`.
    pub(crate) async fn read_then_write<M: Send + 'static, T: Send + 'static>(
        &self,
        read: impl FnOnce(&Ctx<'_>) -> Result<M> + Send + 'static,
        write: impl FnOnce(&mut Ctx<'_>, M) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let found = self.read(read).await?;
        #[cfg(test)]
        if let Some(tx) = self
            .inner
            .after_read_then_write_read
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(());
        }
        self.write(move |cx| write(cx, found)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ManualClock;
    use board_proto::ErrorCode;

    fn test_state() -> (tempfile::TempDir, AppState) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let cfg: ServerConfig = toml::from_str(&format!(
            "db = {:?}\nlisten = \"127.0.0.1:0\"\n",
            db_path.to_str().unwrap()
        ))
        .unwrap();
        let clock = Arc::new(ManualClock::new(chrono::DateTime::UNIX_EPOCH));
        (dir, AppState::new(db, &cfg, clock))
    }

    #[test]
    fn surface_guard_blocks_same_task_allows_other_task_and_releases_on_drop() {
        let (_dir, state) = test_state();
        let task_a: TaskId = "demo-1".parse().unwrap();
        let task_b: TaskId = "demo-2".parse().unwrap();
        let dev_pro: DeviceName = "mac-pro".parse().unwrap();
        let dev_air: DeviceName = "mac-air".parse().unwrap();

        let guard_a = state
            .try_begin_surface(&task_a, "dispatch:mac-pro".into(), Some(dev_pro.clone()))
            .expect("first caller acquires slot");

        // Second concurrent caller for the same task fails fast with 409 version_conflict.
        let err = match state.try_begin_surface(&task_a, "dispatch:mac-air".into(), Some(dev_air)) {
            Ok(_) => panic!("expected conflict for duplicate in-flight surface"),
            Err(err) => err,
        };
        assert_eq!(err.code(), Some(ErrorCode::VersionConflict));
        match err {
            Error::Api(api) => {
                assert!(
                    api.message.contains("demo-1") && api.message.contains("mac-pro"),
                    "unexpected message: {}",
                    api.message
                );
                let next = api.next.as_deref().unwrap_or("");
                assert!(
                    next.contains("board show demo-1"),
                    "expected actionable next hint, got: {next}"
                );
            }
            other => panic!("expected Error::Api, got: {other:?}"),
        }

        // Different task is unaffected and acquires its own slot concurrently.
        let guard_b = state
            .try_begin_surface(&task_b, "user".into(), None)
            .expect("different task acquires independent slot");

        // Dropping guard_a frees task_a immediately for a new caller.
        drop(guard_a);
        let guard_a2 = state
            .try_begin_surface(&task_a, "user".into(), Some(dev_pro))
            .expect("slot released on drop");
        drop(guard_a2);
        drop(guard_b);
    }
}
