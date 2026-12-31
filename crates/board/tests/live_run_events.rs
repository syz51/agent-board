//! End-to-end daemon + server + client integration tests for Slice 4.2 (`agent-board-685`):
//! - Live event flushing (`Runner::poll_events` -> `POST /v1/runs/{id}/events`) with
//!   `last_event_seq` persistence across daemon restarts and live SSE streaming via
//!   `Client::stream_run_events`.
//! - Sticky `steer` and `cancel` wake execution (`POST /v1/runs/{id}/steer`,
//!   `POST /v1/runs/{id}/cancel` -> `Runner::send` / `Runner::cancel`, state transition,
//!   resource ledger + worktree cleanup, and `POST /v1/wakes/{id}/ack`).
//! - Transcript archival via `[archive]` command + offline `telemetry_outbox` exponential
//!   backoff retry + startup/reconnect reconciliation of `orphaned` runs.
//! - Regression test for `agent-board-689` preserving passive `hook.sock` rows in
//!   `resource_ledger` across `Daemon::sync_resource_ledger`.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use board::client::Client;
use board::config::{ArchiveConfig, Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::identity::RepoInfo;
use board::local_db::{LocalDb, ResourceEntry, ResourceOrigin};
use board::ops::Ctx;
use board::runner::{FakeRunner, RunEventKind, Runner, RunnerRegistry, RunnerState, RunnerStatus};
use board::sse::Eventsource;
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AgentRole, BoardSlug, CancelRunRequest, CreateBoard, CreateRun, CreateTask, DeviceName,
    Priority, RegisterAgent, RunEventKind as ProtoRunEventKind, RunEventRecord, RunKind, RunOrigin,
    RunState, Runtime, SteerRunRequest, Timestamp, UpdateBoard, UpdateRun,
};
use board_server::{AppState, Clock, Db, ManualClock, ServerConfig};
use chrono::TimeDelta;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

const REPO: &str = "github.com/org/repo";

fn t0() -> Timestamp {
    "2026-11-24T12:00:00Z".parse().unwrap()
}

#[derive(Clone, Default)]
struct FakeT3 {
    running: Vec<String>,
}

impl T3 for FakeT3 {
    async fn start_thread(
        &self,
        _: &Path,
        _: &str,
        _: &str,
        _: Option<&NewWorktree>,
        _: Option<&board::config::ThreadModel>,
    ) -> Result<String> {
        anyhow::bail!("unexpected T3 start_thread")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        anyhow::bail!("unexpected T3 send")
    }

    async fn interrupt(&self, _: &str) -> Result<()> {
        Ok(())
    }

    async fn thread_info(&self, _: &str) -> Result<Option<ThreadInfo>> {
        Ok(None)
    }

    async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
        Ok(None)
    }

    async fn thread_link(&self, _: &str) -> Result<Option<String>> {
        Ok(None)
    }

    async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
        Ok(Vec::new())
    }

    async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
        Ok(self.running.clone())
    }
}

struct TestServer {
    _dir: tempfile::TempDir,
    url: String,
    state: AppState,
    clock: ManualClock,
    user_token: String,
    server_task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.state.shutdown();
        self.server_task.abort();
    }
}

impl TestServer {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let clock = ManualClock::new(t0());
        let config = ServerConfig::new(db_path);
        let state = AppState::new(db, &config, Arc::new(clock.clone()));
        let user_dev: DeviceName = "admin-user".parse().unwrap();
        let user_token = state.create_device(&user_dev, true).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        let app = board_server::app(state.clone());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let srv = Self {
            _dir: dir,
            url,
            state,
            clock,
            user_token,
            server_task,
        };
        srv.user_client()
            .register(&RegisterAgent {
                id: "t3:admin".parse().unwrap(),
                runtime: Runtime::Antigravity,
                device: user_dev,
                role: AgentRole::Coordinator,
                title: Some("admin".into()),
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        srv
    }

    fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn advance(&self, by: TimeDelta) -> Timestamp {
        self.clock.advance(by);
        self.clock.now()
    }

    fn create_device(&self, name: &str) -> String {
        let dev: DeviceName = name.parse().unwrap();
        self.state.create_device(&dev, false).unwrap()
    }

    fn user_client(&self) -> Client {
        Client::new(
            &self.url,
            self.user_token.clone(),
            Some("t3:admin".parse().unwrap()),
            None,
        )
        .unwrap()
    }

    async fn create_autopilot_board(&self, slug: &str) -> BoardSlug {
        let user = self.user_client();
        let board = user
            .create_board(&CreateBoard {
                slug: slug.parse().unwrap(),
                title: format!("Board {slug}"),
                goal: String::new(),
                repos: vec![REPO.to_owned()],
                autopilot: false,
                home_devices: Vec::new(),
                temporary: false,
            })
            .await
            .unwrap();
        user.update_board(
            &board.slug,
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(4),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
        board.slug
    }

    async fn create_ready_task(&self, board: &BoardSlug, title: &str) -> board_proto::TaskId {
        let user = self.user_client();
        user.create_task(&CreateTask {
            board: board.clone(),
            agent: "t3:admin".parse().unwrap(),
            title: title.to_owned(),
            body: format!("Task body for {title}"),
            acceptance: "tests pass".into(),
            priority: Priority::P1,
            parent: None,
            repo: Some(REPO.into()),
            blockers: Vec::new(),
            auto: Some(true),
            claim: false,
            not_before: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            affinity: None,
            conflict_keys: Vec::new(),
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap()
        .id
    }
}

fn make_daemon(
    srv: &TestServer,
    home_dir: &Path,
    project_dir: &Path,
    device_name: &str,
    token: &str,
    runner: FakeRunner,
    archive: Option<ArchiveConfig>,
) -> Daemon {
    let home = Home::at(home_dir.to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = device_name.parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec![runner.kind().to_owned()],
        archive: archive.clone(),
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token.to_owned(), None, None).unwrap();
    let ctx = Ctx {
        home,
        config,
        device,
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = srv.clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, FakeT3::default())
        .with_runner_registry(registry)
        .with_clock(daemon_clock)
        .with_default_run_limit(6);
    if let Some(cfg) = archive {
        daemon = daemon.with_archive_config(Some(cfg));
    }
    daemon
}

#[tokio::test]
async fn live_event_flushing_sse_stream_and_restart_resume() {
    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("alpha").await;
    let _task = srv.create_ready_task(&board, "Stream live events").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let clock_ref = srv.clock.clone();
    let runner = FakeRunner::new("acp")
        .with_home(Home::at(home_dir.path().to_path_buf()))
        .with_clock(Arc::new(move || clock_ref.now()));

    let mut daemon = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        runner.clone(),
        None,
    );
    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    // Locate the claimed managed run and its FakeRunner native handle.
    // Note: `FakeRunner::spawn` emits seq 1 ("spawned ..."), which `reconcile` already flushed.
    let runs = srv
        .user_client()
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    let run_id = runs[0].id.clone();
    let spawns = runner.spawns();
    assert_eq!(spawns.len(), 1);
    let native_id = spawns[0].handle.native_id.clone();

    // Push seq 2 & seq 3 (including oversized metadata that must be truncated below
    // `RUN_EVENT_META_BYTES_MAX` instead of wedging the run) and flush via daemon.
    runner.push_event(
        &native_id,
        RunEventKind::Phase,
        "reading repository",
        BTreeMap::from([("stage".into(), "explore".into())]),
    );
    srv.advance(TimeDelta::seconds(5));
    runner.push_event(
        &native_id,
        RunEventKind::Tool,
        "cargo check",
        BTreeMap::from([("huge".into(), "x".repeat(20_000))]),
    );
    let pushed = daemon.flush_run_events(srv.now()).await.unwrap();
    assert_eq!(pushed, 2);

    // Repeating flush pushes 0 duplicates.
    assert_eq!(daemon.flush_run_events(srv.now()).await.unwrap(), 0);

    // Open a real SSE stream via `Client::stream_run_events` resuming after seq 2.
    let user = srv.user_client();
    let resp = user.stream_run_events(&run_id, Some(2)).await.unwrap();
    let mut sse = resp.bytes_stream().eventsource();
    let first_frame = tokio::time::timeout(Duration::from_secs(5), sse.next())
        .await
        .expect("backlog SSE event arrives")
        .expect("stream open")
        .unwrap();
    assert_eq!(first_frame.id, "3");
    let first_rec: RunEventRecord = serde_json::from_str(&first_frame.data).unwrap();
    assert_eq!(first_rec.seq, 3);
    assert_eq!(first_rec.kind, ProtoRunEventKind::Tool);
    assert_eq!(first_rec.summary, "cargo check");

    // Simulate daemon restart over the same `$BOARD_HOME`: `last_event_seq` reloads from
    // `daemon.db`, so only seq 4 is pushed and delivered live over SSE.
    drop(daemon);
    let mut restarted = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        runner.clone(),
        None,
    );
    srv.advance(TimeDelta::seconds(5));
    runner.push_event(
        &native_id,
        RunEventKind::Pr,
        "opened PR #7",
        BTreeMap::new(),
    );
    assert_eq!(restarted.flush_run_events(srv.now()).await.unwrap(), 1);

    let live_frame = tokio::time::timeout(Duration::from_secs(5), sse.next())
        .await
        .expect("live SSE event arrives")
        .expect("stream open")
        .unwrap();
    assert_eq!(live_frame.id, "4");
    let live_rec: RunEventRecord = serde_json::from_str(&live_frame.data).unwrap();
    assert_eq!(live_rec.seq, 4);
    assert_eq!(live_rec.kind, ProtoRunEventKind::Pr);
    assert_eq!(live_rec.summary, "opened PR #7");

    let stored = user.list_run_events(&run_id, None, None).await.unwrap();
    assert_eq!(
        stored.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );

    // Omitting `after_seq` with `limit` returns the newest `limit` events in ascending order,
    // while passing `Some(after_seq)` paginates forward.
    let tail = user.list_run_events(&run_id, None, Some(2)).await.unwrap();
    assert_eq!(tail.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3, 4]);
    let forward = user
        .list_run_events(&run_id, Some(0), Some(2))
        .await
        .unwrap();
    assert_eq!(
        forward.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );
    let page = user
        .list_run_events(&run_id, Some(1), Some(2))
        .await
        .unwrap();
    assert_eq!(page.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![2, 3]);
}

#[tokio::test]
async fn sticky_steer_and_cancel_wakes_execute_on_runner_and_clean_up() {
    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("beta").await;
    let _task = srv.create_ready_task(&board, "Steerable task").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    let clock_ref = srv.clock.clone();
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::new(move || clock_ref.now()));

    let mut daemon = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        runner.clone(),
        None,
    );
    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    let user = srv.user_client();
    let runs = user
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    let run_id = runs[0].id.clone();
    let native_id = runner.spawns()[0].handle.native_id.clone();

    // 1. Steer the active run via `POST /v1/runs/{id}/steer`.
    let steer_resp = user
        .steer_run(
            &run_id,
            &SteerRunRequest {
                message: "focus on error handling first".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(steer_resp.run_id, run_id);
    assert_eq!(steer_resp.device.as_str(), "mac-pro");

    let delivered = daemon.poll_sticky_wakes(srv.now()).await.unwrap();
    assert_eq!(delivered, 1);

    let sends = runner.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].handle.native_id, native_id);
    assert!(
        sends[0]
            .message
            .text
            .contains("focus on error handling first")
    );
    assert_eq!(sends[0].message.mode, board::t3::SendMode::Auto);
    assert!(sends[0].message.digest.is_some());

    // Queue is now empty (wake acked).
    let remaining = user
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert!(remaining.is_empty(), "{remaining:?}");

    // 2. Cancel the active run via `POST /v1/runs/{id}/cancel`.
    runner.push_event(
        &native_id,
        RunEventKind::Note,
        "last note before cancel",
        BTreeMap::new(),
    );
    let cancel_resp = user
        .cancel_run(
            &run_id,
            &CancelRunRequest {
                reason: Some("user stopped run".into()),
            },
        )
        .await
        .unwrap();
    assert!(cancel_resp.wake_id.is_some());

    let delivered = daemon.poll_sticky_wakes(srv.now()).await.unwrap();
    assert_eq!(delivered, 1);

    let cancels = runner.cancels();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].handle.native_id, native_id);
    assert_eq!(cancels[0].reason, "user stopped run");

    // Final event AND `RunEventKind::Cancelled` emitted by `runner.cancel` were both flushed
    // before removing the run, server run transitioned to `cancelled`, `resource_ledger` row
    // was removed, and wake was acked.
    let updated = user.get_run(&run_id).await.unwrap();
    assert_eq!(updated.state, RunState::Cancelled);
    let events = user.list_run_events(&run_id, None, None).await.unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.summary == "last note before cancel"),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.kind == ProtoRunEventKind::Cancelled),
        "expected RunEventKind::Cancelled emitted by runner.cancel to be flushed: {events:?}"
    );
    let local_db = LocalDb::open_for_home(&home).unwrap();
    assert!(
        local_db
            .list_resources()
            .unwrap()
            .iter()
            .all(|r| r.entry_id != format!("run:{run_id}"))
    );
    let remaining = user
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert!(remaining.is_empty(), "{remaining:?}");
}

#[tokio::test]
async fn sticky_cancel_wake_interrupts_live_t3_runner_thread_and_cleans_up() {
    use board::runner::T3Runner;
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct LiveT3 {
        live: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        interrupted: Arc<Mutex<Vec<String>>>,
    }

    impl T3 for LiveT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            let id = "t3-live-cancel-1".to_owned();
            self.live.lock().unwrap().insert(
                id.clone(),
                ThreadInfo {
                    archived: false,
                    settled: false,
                    pending_requests: 0,
                    has_open_pr: false,
                    has_watched_pr: false,
                    runtime: Runtime::Antigravity,
                    worktree: None,
                    runs: Some(1),
                    busy: true,
                },
            );
            Ok(id)
        }

        async fn send(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            self.interrupted.lock().unwrap().push(thread.to_owned());
            if let Some(info) = self.live.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.live.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(Some(RecentMessages::default()))
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .live
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, info)| info.busy && !info.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("beta-t3").await;
    let _task = srv.create_ready_task(&board, "Live T3 cancel task").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["t3".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token, None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(LiveT3::default());
    let clock_ref = srv.clock.clone();
    let runner_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let t3_runner = T3Runner::new(Arc::clone(&t3), home.clone()).with_clock(runner_clock.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(t3_runner));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(runner_clock)
        .with_default_run_limit(6);

    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    let user = srv.user_client();
    let runs = user
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    let run_id = runs[0].id.clone();

    let cancel_resp = user
        .cancel_run(
            &run_id,
            &CancelRunRequest {
                reason: Some("user cancelled live t3 run".into()),
            },
        )
        .await
        .unwrap();
    assert!(cancel_resp.wake_id.is_some());

    let delivered = daemon.poll_sticky_wakes(srv.now()).await.unwrap();
    assert_eq!(delivered, 1);

    // T3::interrupt was called on the live thread, Trail Rule entry written, server run
    // transitioned to Cancelled, resource_ledger cleaned up, and wake acked.
    assert_eq!(
        t3.interrupted.lock().unwrap().as_slice(),
        &["t3-live-cancel-1".to_owned()]
    );
    let trail_path = home.state_dir().join("runner-cancels.jsonl");
    let trail = std::fs::read_to_string(&trail_path).unwrap();
    assert!(
        trail.contains("t3-live-cancel-1") && trail.contains("user cancelled live t3 run"),
        "{trail}"
    );
    let updated = user.get_run(&run_id).await.unwrap();
    assert_eq!(updated.state, RunState::Cancelled);
    let local_db = LocalDb::open_for_home(&home).unwrap();
    assert!(
        local_db
            .list_resources()
            .unwrap()
            .iter()
            .all(|r| r.entry_id != format!("run:{run_id}"))
    );
    let remaining = user.list_device_wakes(&device).await.unwrap();
    assert!(remaining.is_empty(), "{remaining:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn transcript_archival_retries_offline_failures_and_reconciles_orphans() {
    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("gamma").await;
    let _task = srv.create_ready_task(&board, "Archive transcript").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    let script_dir = tempfile::tempdir().unwrap();
    let marker_path = script_dir.path().join("attempt_marker");
    let script_path = script_dir.path().join("archive-uploader.sh");

    // Test archive script: fails on first invocation to exercise `telemetry_outbox`
    // exponential backoff retry, then succeeds on subsequent invocations printing URI.
    let script = format!(
        "#!/bin/sh\n\
         if [ ! -f \"{marker}\" ]; then\n\
           touch \"{marker}\"\n\
           echo \"transient storage error\" >&2\n\
           exit 1\n\
         fi\n\
         if [ ! -f \"$1\" ]; then\n\
           echo \"missing file $1\" >&2\n\
           exit 2\n\
         fi\n\
         echo \"s3://archive-bucket/runs/$3/$2.jsonl\"\n",
        marker = marker_path.display(),
    );
    common::script::write_script(&script_path, &script);

    let archive_cfg = ArchiveConfig {
        enabled: true,
        command: Some(vec![
            script_path.to_string_lossy().into_owned(),
            "{file}".into(),
            "{run_id}".into(),
            "{board}".into(),
        ]),
        fetch_command: None,
        uri_prefix: Some("s3://archive-bucket/runs/".into()),
        timeout_secs: None,
    };

    let clock_ref = srv.clock.clone();
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::new(move || clock_ref.now()));
    let mut daemon = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        runner.clone(),
        Some(archive_cfg),
    );
    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    let user = srv.user_client();
    let runs = user
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    let run_id = runs[0].id.clone();
    let native_id = runner.spawns()[0].handle.native_id.clone();

    // Write local transcript file where ACP/runner stores it.
    let transcript_file = board::state::transcript_path(&home, run_id.as_str());
    std::fs::create_dir_all(transcript_file.parent().unwrap()).unwrap();
    let transcript_bytes = b"{\"seq\":1,\"kind\":\"phase\",\"summary\":\"done\"}\n";
    std::fs::write(&transcript_file, transcript_bytes).unwrap();
    let expected_sha = {
        let mut h = Sha256::new();
        h.update(transcript_bytes);
        let digest = h.finalize();
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };

    // Mark runner ended (`RunnerState::Gone`, `runs: Some(1)`) -> daemon observes terminal
    // `Succeeded` transition and enqueues archive without blocking `renew_runs`.
    runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Gone,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(project_dir.path().to_path_buf()),
            runs: Some(1),
            reason: None,
        },
    );
    daemon.renew_runs(srv.now()).await.unwrap();
    let after_first = user.get_run(&run_id).await.unwrap();
    assert_eq!(after_first.state, RunState::Succeeded);
    assert!(after_first.transcript_uri.is_none());

    // `renew_runs` enqueues without blocking on the archive command (`attempts == 0`).
    let local_db = LocalDb::open_for_home(&home).unwrap();
    let queued = local_db
        .list_telemetry_by_kind("transcript_archive")
        .unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].attempts, 0);

    // Attempt 1 fails and schedules 30s exponential backoff in `telemetry_outbox`.
    assert_eq!(daemon.flush_telemetry_outbox(srv.now()).await.unwrap(), 0);
    let queued = local_db
        .list_telemetry_by_kind("transcript_archive")
        .unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].attempts, 1);

    // Before backoff elapses, flush is a no-op.
    assert_eq!(
        daemon
            .flush_telemetry_outbox(srv.advance(TimeDelta::seconds(10)))
            .await
            .unwrap(),
        0
    );

    // Once backoff elapses, retry succeeds and records `transcript_uri` + `transcript_sha256`.
    assert_eq!(
        daemon
            .flush_telemetry_outbox(srv.advance(TimeDelta::seconds(25)))
            .await
            .unwrap(),
        1
    );
    let archived = user.get_run(&run_id).await.unwrap();
    assert_eq!(
        archived.transcript_uri.as_deref(),
        Some(format!("s3://archive-bucket/runs/gamma/{run_id}.jsonl").as_str())
    );
    assert_eq!(
        archived.transcript_sha256.as_deref(),
        Some(expected_sha.as_str())
    );
    assert!(
        local_db
            .list_telemetry_by_kind("transcript_archive")
            .unwrap()
            .is_empty()
    );

    // Best-effort orphaned run archival on startup/reconnect: create a server-side `orphaned`
    // run with a local partial transcript file and run `reconcile_orphaned_transcripts`.
    let orphan = user
        .create_run(&CreateRun {
            board: Some(board.clone()),
            task_id: None,
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".into(),
            agent_id: None,
            worktree_branch: None,
            cwd: None,
            title: Some("orphaned run".into()),
            attach_hint: None,
            cost_units: 2,
            state: Some(RunState::Running),
            policy_version: None,
            lease_ttl_secs: None,
            lease_expires_at: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    user.update_run(
        &orphan.id,
        &UpdateRun {
            state: Some(RunState::Orphaned),
            reason: Some("node went offline".into()),
            ..UpdateRun::default()
        },
    )
    .await
    .unwrap();
    let orphan_file = board::state::transcript_path(&home, orphan.id.as_str());
    let orphan_bytes = b"{\"seq\":1,\"kind\":\"note\",\"summary\":\"partial before crash\"}\n";
    std::fs::write(&orphan_file, orphan_bytes).unwrap();

    let enqueued = daemon.reconcile_orphaned_transcripts(srv.now()).await;
    assert_eq!(enqueued, 1);
    assert_eq!(daemon.flush_telemetry_outbox(srv.now()).await.unwrap(), 1);
    let archived_orphan = user.get_run(&orphan.id).await.unwrap();
    assert_eq!(
        archived_orphan.transcript_uri.as_deref(),
        Some(format!("s3://archive-bucket/runs/gamma/{}.jsonl", orphan.id).as_str())
    );
    assert!(archived_orphan.transcript_sha256.is_some());
}

#[tokio::test]
async fn sync_resource_ledger_preserves_passive_hook_rows_for_t3_and_non_t3_daemons() {
    let srv = TestServer::start().await;
    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home1 = Home::at(home_dir.path().to_path_buf());

    let seed_passive = |db: &LocalDb, now: Timestamp| {
        for (entry_id, agent_id) in [
            ("interactive:claude:c1", Some("claude:c1")),
            ("interactive:codex:x1", Some("codex:x1")),
            ("interactive:opencode:o1", Some("opencode:o1")),
            ("interactive:antigravity:a1", Some("antigravity:a1")),
            ("interactive:t3:stale-thread", Some("t3:stale-thread")),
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
    };

    // Case 1a: Headless non-T3 (`acp`) daemon with `interactive_host = None` — `reconcile`
    // must NEVER wipe passive `hook.sock` rows for any runtime (including `t3:`).
    let acp_runner = FakeRunner::new("acp").with_home(home1.clone());
    let mut acp_daemon = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        acp_runner,
        None,
    )
    .with_interactive_host(None);
    let db1 = LocalDb::open_for_home(&home1).unwrap();
    seed_passive(&db1, srv.now());
    acp_daemon.reconcile(srv.now()).await.unwrap();
    let acp_ids: Vec<String> = db1
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert!(
        acp_ids.contains(&"interactive:claude:c1".to_owned()),
        "{acp_ids:?}"
    );
    assert!(
        acp_ids.contains(&"interactive:codex:x1".to_owned()),
        "{acp_ids:?}"
    );
    assert!(
        acp_ids.contains(&"interactive:opencode:o1".to_owned()),
        "{acp_ids:?}"
    );
    assert!(
        acp_ids.contains(&"interactive:antigravity:a1".to_owned()),
        "{acp_ids:?}"
    );
    assert!(
        acp_ids.contains(&"interactive:t3:stale-thread".to_owned()),
        "{acp_ids:?}"
    );

    // Case 1b: Non-T3 (`acp`) daemon with an attached non-runner `T3Host` (0 live turns) —
    // clears stale scraped `interactive:t3:*` and legacy unprefixed rows while preserving
    // ALL passive `hook.sock` rows for other runtimes (`agent-board-1084`).
    let home_dir1b = tempfile::tempdir().unwrap();
    let home1b = Home::at(home_dir1b.path().to_path_buf());
    let acp_runner1b = FakeRunner::new("acp").with_home(home1b.clone());
    let mut acp_t3_host_daemon = make_daemon(
        &srv,
        home_dir1b.path(),
        project_dir.path(),
        "mac-pro",
        &token,
        acp_runner1b,
        None,
    );
    let db1b = LocalDb::open_for_home(&home1b).unwrap();
    seed_passive(&db1b, srv.now());
    acp_t3_host_daemon.reconcile(srv.now()).await.unwrap();
    let acp_t3_host_ids: Vec<String> = db1b
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert_eq!(
        acp_t3_host_ids,
        vec![
            "interactive:antigravity:a1",
            "interactive:claude:c1",
            "interactive:codex:x1",
            "interactive:opencode:o1",
        ]
    );

    // Case 2: T3 daemon — reconciles T3-scraped running turns under canonical
    // `interactive:t3:<thread>` (dropping stale T3/legacy rows) while preserving ALL passive
    // non-T3 `hook.sock` rows!
    let home_dir2 = tempfile::tempdir().unwrap();
    let home2 = Home::at(home_dir2.path().to_path_buf());
    std::fs::create_dir_all(home2.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config2 = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["t3".into()],
        ..Config::default()
    };
    config2
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config2.save(&home2).unwrap();
    let client2 = Client::new(&srv.url, token.clone(), None, None).unwrap();
    let ctx2 = Ctx {
        home: home2.clone(),
        config: config2,
        device,
        client: client2,
        repo: RepoInfo::default(),
        known: None,
    };
    let mut t3_daemon = Daemon::new(
        ctx2,
        FakeT3 {
            running: vec!["live-thread-9".into()],
        },
    )
    .with_default_run_limit(6);
    let db2 = LocalDb::open_for_home(&home2).unwrap();
    seed_passive(&db2, srv.now());
    t3_daemon.reconcile(srv.now()).await.unwrap();
    let t3_ids: Vec<String> = db2
        .list_resources()
        .unwrap()
        .into_iter()
        .map(|r| r.entry_id)
        .collect();
    assert_eq!(
        t3_ids,
        vec![
            "interactive:antigravity:a1",
            "interactive:claude:c1",
            "interactive:codex:x1",
            "interactive:opencode:o1",
            "interactive:t3:live-thread-9",
        ]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn archive_command_ignores_human_status_stdout_and_records_default_uri() {
    let srv = TestServer::start().await;
    let token = srv.create_device("mac-air");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());

    let board = srv.create_autopilot_board("delta").await;

    // Mimic an upload CLI like `archive-cli put {file} {uri}` that prints human status on stdout.
    let script_path = home_dir.path().join("fake-archive-cli.sh");
    common::script::write_script(
        &script_path,
        "#!/bin/sh\n\
         if [ \"$1\" != \"put\" ] || [ ! -f \"$2\" ]; then exit 2; fi\n\
         echo \"sent $2 to $3\"\n",
    );

    let archive_cfg = ArchiveConfig {
        enabled: true,
        command: Some(vec![
            script_path.to_string_lossy().into_owned(),
            "put".into(),
            "{file}".into(),
            "{uri}".into(),
        ]),
        fetch_command: None,
        uri_prefix: Some("cloud:archive/agent-board/runs".into()),
        timeout_secs: None,
    };

    let clock_ref = srv.clock.clone();
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::new(move || clock_ref.now()));
    let mut daemon = make_daemon(
        &srv,
        home_dir.path(),
        project_dir.path(),
        "mac-air",
        &token,
        runner,
        Some(archive_cfg),
    );

    let user = srv.user_client();
    let run = user
        .create_run(&CreateRun {
            board: Some(board.clone()),
            task_id: None,
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "acp".into(),
            agent_id: None,
            worktree_branch: None,
            cwd: None,
            title: Some("review delta-1".into()),
            attach_hint: None,
            cost_units: 1,
            state: Some(RunState::Running),
            policy_version: None,
            lease_ttl_secs: None,
            lease_expires_at: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    user.update_run(
        &run.id,
        &UpdateRun {
            state: Some(RunState::Succeeded),
            ..UpdateRun::default()
        },
    )
    .await
    .unwrap();

    let transcript_file = board::state::transcript_path(&home, run.id.as_str());
    std::fs::create_dir_all(transcript_file.parent().unwrap()).unwrap();
    std::fs::write(
        &transcript_file,
        b"{\"at\":\"2026-12-22T18:00:00Z\",\"dir\":\"runner\",\"payload\":{\"event\":\"done\"}}\n",
    )
    .unwrap();

    assert_eq!(daemon.reconcile_orphaned_transcripts(srv.now()).await, 1);
    assert_eq!(daemon.flush_telemetry_outbox(srv.now()).await.unwrap(), 1);

    let updated = user.get_run(&run.id).await.unwrap();
    assert_eq!(
        updated.transcript_uri.as_deref(),
        Some(format!("cloud:archive/agent-board/runs/delta/{}.jsonl", run.id).as_str())
    );
    assert!(updated.transcript_sha256.is_some());
}

#[tokio::test]
async fn board_pause_via_event_and_reconcile_cancels_managed_runs_and_interrupts_held_threads() {
    use board_proto::{
        AgentRole, AgentState, AgentStateUpdate, BoardStatus, RegisterAgent, UpdateBoard,
    };
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct PauseT3 {
        threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        interrupted: Arc<Mutex<Vec<String>>>,
        verify_trail_path: Arc<Mutex<Option<std::path::PathBuf>>>,
        trail_lines_before_interrupt: Arc<Mutex<Vec<usize>>>,
    }

    impl PauseT3 {
        fn set_busy(&self, id: &str, busy: bool) {
            self.threads.lock().unwrap().insert(
                id.to_owned(),
                ThreadInfo {
                    archived: false,
                    settled: false,
                    pending_requests: 0,
                    has_open_pr: false,
                    has_watched_pr: false,
                    runtime: Runtime::Antigravity,
                    worktree: None,
                    runs: Some(1),
                    busy,
                },
            );
        }

        fn interrupted(&self) -> Vec<String> {
            self.interrupted.lock().unwrap().clone()
        }
    }

    impl T3 for PauseT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            anyhow::bail!("unexpected start_thread")
        }

        async fn send(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            if let Some(path) = self.verify_trail_path.lock().unwrap().clone() {
                let count = std::fs::read_to_string(&path)
                    .map(|s| s.lines().count())
                    .unwrap_or(0);
                self.trail_lines_before_interrupt
                    .lock()
                    .unwrap()
                    .push(count);
            }
            self.interrupted.lock().unwrap().push(thread.to_owned());
            if let Some(info) = self.threads.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.threads.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(Some(RecentMessages::default()))
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .threads
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, i)| i.busy && !i.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let alpha = srv.create_autopilot_board("alpha").await;
    let beta = srv.create_autopilot_board("beta").await;
    let other = srv.create_autopilot_board("other").await;

    // Tasks claimed by pull-dispatched managed runs on alpha and beta.
    let _alpha_managed_task = srv.create_ready_task(&alpha, "Alpha managed run").await;
    let _beta_managed_task = srv.create_ready_task(&beta, "Beta managed run").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(16),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token, None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(PauseT3::default());
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(clock_fn)
        .with_default_run_limit(8);

    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    let user = srv.user_client();
    let runs = user
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 2, "expected managed runs on alpha and beta");
    let alpha_run = runs
        .iter()
        .find(|r| r.board.as_ref() == Some(&alpha))
        .unwrap()
        .clone();
    let beta_run = runs
        .iter()
        .find(|r| r.board.as_ref() == Some(&beta))
        .unwrap()
        .clone();

    // Register held T3 threads on mac-pro (alpha owner, delegated child, beta owner, other-board)
    // and one held T3 thread on a remote device (mac-air).
    let register_running = |id: &'static str, dev: &'static str, parent: Option<&'static str>| {
        let url = srv.url.clone();
        let tok = srv.user_token.clone();
        async move {
            let aid: board_proto::AgentId = id.parse().unwrap();
            let agent_client = Client::new(&url, tok, Some(aid.clone()), None).unwrap();
            let mut native_ids = BTreeMap::new();
            native_ids.insert("t3_thread".into(), aid.native().to_owned());
            if let Some(p) = parent {
                native_ids.insert("t3_parent".into(), p.to_owned());
            }
            agent_client
                .register(&RegisterAgent {
                    id: aid.clone(),
                    runtime: Runtime::Antigravity,
                    device: dev.parse().unwrap(),
                    role: AgentRole::Worker,
                    title: Some(id.to_owned()),
                    repo: Some(REPO.into()),
                    branch: None,
                    cwd: None,
                    native_ids,
                    forked_from: None,

                    parent_agent: None,
                    wakeable: None,
                })
                .await
                .unwrap();
            agent_client
                .set_state(
                    &aid,
                    &AgentStateUpdate {
                        state: AgentState::Running,
                        paused_until: None,
                        said: None,
                        token_usage: None,
                        stop: None,
                    },
                )
                .await
                .unwrap();
            (aid, agent_client)
        }
    };

    let (alpha_owner, alpha_owner_client) =
        register_running("t3:alpha-owner", "mac-pro", None).await;
    let (_alpha_child, _) =
        register_running("t3:alpha-child", "mac-pro", Some("alpha-owner")).await;
    let (beta_owner, beta_owner_client) = register_running("t3:beta-owner", "mac-pro", None).await;
    let (other_owner, other_owner_client) =
        register_running("t3:other-owner", "mac-pro", None).await;
    let (remote_owner, remote_owner_client) =
        register_running("t3:remote-owner", "mac-air", None).await;

    for (b, owner, owner_client, title) in [
        (
            &alpha,
            &alpha_owner,
            &alpha_owner_client,
            "Alpha interactive task",
        ),
        (
            &alpha,
            &remote_owner,
            &remote_owner_client,
            "Alpha remote task",
        ),
        (
            &beta,
            &beta_owner,
            &beta_owner_client,
            "Beta interactive task",
        ),
        (
            &other,
            &other_owner,
            &other_owner_client,
            "Other board task",
        ),
    ] {
        owner_client
            .create_task(&CreateTask {
                board: b.clone(),
                agent: owner.clone(),
                title: title.into(),
                body: "work".into(),
                acceptance: "done".into(),
                priority: Priority::P2,
                parent: None,
                repo: Some(REPO.into()),
                blockers: Vec::new(),
                auto: Some(false),
                claim: true,
                not_before: None,
                weight: None,
                resource_units: None,
                requires: Vec::new(),
                tolerations: Vec::new(),
                affinity: None,
                conflict_keys: Vec::new(),
                preferred_runner: None,
                rank: None,
                rank_top: false,
                before: None,
                after: None,
                origin: None,
                size: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
            })
            .await
            .unwrap();
    }

    for tid in [
        "alpha-owner",
        "alpha-child",
        "beta-owner",
        "other-owner",
        "remote-owner",
    ] {
        t3.set_busy(tid, true);
    }

    let cancel_trail = home.state_dir().join("runner-cancels.jsonl");
    *t3.verify_trail_path.lock().unwrap() = Some(cancel_trail.clone());

    // 1. Pause `alpha` and deliver its `board_updated` event via `on_event`.
    srv.clock.advance(chrono::TimeDelta::seconds(30));
    let pause_alpha_at = srv.now();
    user.update_board(
        &alpha,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let events = user.events(None, Some(&alpha), Some(100)).await.unwrap();
    let paused_ev = events
        .events
        .iter()
        .rev()
        .find(|e| {
            e.event_type == board_proto::EventType::BoardUpdated && e.payload["status"] == "paused"
        })
        .expect("board_updated paused event")
        .clone();

    daemon.on_event(&paused_ev, pause_alpha_at).await.unwrap();

    // Managed run on `alpha` was cancelled via Runner::cancel, server+local state updated,
    // and resource_ledger cleared; `beta` managed run stays running.
    assert_eq!(runner.cancels().len(), 1);
    assert_eq!(
        user.get_run(&alpha_run.id).await.unwrap().state,
        RunState::Cancelled
    );
    assert_eq!(
        user.get_run(&beta_run.id).await.unwrap().state,
        RunState::Running
    );
    let local_db = LocalDb::open_for_home(&home).unwrap();
    assert!(
        local_db
            .list_resources()
            .unwrap()
            .iter()
            .all(|r| r.entry_id != format!("run:{}", alpha_run.id))
    );
    assert!(
        local_db
            .list_resources()
            .unwrap()
            .iter()
            .any(|r| r.entry_id == format!("run:{}", beta_run.id))
    );

    // Held local T3 threads for `alpha` (owner + delegated child) were interrupted;
    // beta, other-board, and remote-device threads were untouched.
    let mut interrupted = t3.interrupted();
    interrupted.sort();
    assert_eq!(interrupted, vec!["alpha-child", "alpha-owner"]);
    // Trail Rule: runner-cancels.jsonl already had entries BEFORE each T3::interrupt call.
    assert!(
        t3.trail_lines_before_interrupt
            .lock()
            .unwrap()
            .iter()
            .all(|&n| n >= 2),
        "Trail Rule entry must be written before each T3::interrupt: {:?}",
        t3.trail_lines_before_interrupt.lock().unwrap()
    );
    let drops = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl")).unwrap();
    assert!(drops.contains("board_paused_cancel_run"), "{drops}");
    assert!(drops.contains("board_paused_interrupt_thread"), "{drops}");

    // 2. Pause `beta` directly on server (without delivering SSE event) and run `reconcile`.
    srv.clock.advance(chrono::TimeDelta::seconds(30));
    user.update_board(
        &beta,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    assert_eq!(runner.cancels().len(), 2);
    assert_eq!(
        user.get_run(&beta_run.id).await.unwrap().state,
        RunState::Cancelled
    );
    let local_db = LocalDb::open_for_home(&home).unwrap();
    assert!(
        local_db
            .list_resources()
            .unwrap()
            .iter()
            .all(|r| r.entry_id != format!("run:{}", beta_run.id))
    );
    let mut interrupted = t3.interrupted();
    interrupted.sort();
    assert_eq!(
        interrupted,
        vec!["alpha-child", "alpha-owner", "beta-owner"]
    );
}

#[tokio::test]
async fn board_pause_interrupts_once_per_pause_rearms_on_resume_and_respects_user_turns_after_pause()
 {
    use board::state::{AgentLocal, save_agent};
    use board_proto::{
        AgentRole, AgentState, AgentStateUpdate, BoardStatus, RegisterAgent, UpdateBoard,
    };
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct CountingT3 {
        threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        interrupted: Arc<Mutex<Vec<String>>>,
    }

    impl CountingT3 {
        fn set_busy(&self, id: &str, busy: bool) {
            self.threads.lock().unwrap().insert(
                id.to_owned(),
                ThreadInfo {
                    archived: false,
                    settled: false,
                    pending_requests: 0,
                    has_open_pr: false,
                    has_watched_pr: false,
                    runtime: Runtime::Antigravity,
                    worktree: None,
                    runs: Some(1),
                    busy,
                },
            );
        }

        fn interrupted(&self) -> Vec<String> {
            self.interrupted.lock().unwrap().clone()
        }
    }

    impl T3 for CountingT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            anyhow::bail!("unexpected start_thread")
        }

        async fn send(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            self.interrupted.lock().unwrap().push(thread.to_owned());
            if let Some(info) = self.threads.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.threads.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(Some(RecentMessages::default()))
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .threads
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, i)| i.busy && !i.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("gamma-pause").await;
    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token.clone(), None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: config.clone(),
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(CountingT3::default());
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(clock_fn.clone())
        .with_default_run_limit(6);

    let user = srv.user_client();
    let w1: board_proto::AgentId = "t3:w1".parse().unwrap();
    let w2: board_proto::AgentId = "t3:w2".parse().unwrap();
    let w1_client = Client::new(&srv.url, srv.user_token.clone(), Some(w1.clone()), None).unwrap();
    let w2_client = Client::new(&srv.url, srv.user_token.clone(), Some(w2.clone()), None).unwrap();
    for (aid, aid_client) in [(&w1, &w1_client), (&w2, &w2_client)] {
        aid_client
            .register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: device.clone(),
                role: AgentRole::Worker,
                title: Some(aid.to_string()),
                repo: Some(REPO.into()),
                branch: None,
                cwd: None,
                native_ids: BTreeMap::from([("t3_thread".into(), aid.native().to_owned())]),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        aid_client
            .create_task(&CreateTask {
                board: board.clone(),
                agent: aid.clone(),
                title: format!("Task for {aid}"),
                body: "work".into(),
                acceptance: "done".into(),
                priority: Priority::P2,
                parent: None,
                repo: Some(REPO.into()),
                blockers: Vec::new(),
                auto: Some(false),
                claim: true,
                not_before: None,
                weight: None,
                resource_units: None,
                requires: Vec::new(),
                tolerations: Vec::new(),
                affinity: None,
                conflict_keys: Vec::new(),
                preferred_runner: None,
                rank: None,
                rank_top: false,
                before: None,
                after: None,
                origin: None,
                size: None,
                expedited: None,
                wait_for_device: None,
                proposal: None,
            })
            .await
            .unwrap();
    }

    // w1 starts its turn BEFORE the pause; w2 is idle at pause time.
    let pre_pause = srv.now();
    w1_client
        .set_state(
            &w1,
            &AgentStateUpdate {
                state: AgentState::Running,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    save_agent(
        &home,
        &w1,
        &AgentLocal {
            turn_seen_at: Some(pre_pause),
            ..Default::default()
        },
    )
    .unwrap();
    t3.set_busy("w1", true);
    t3.set_busy("w2", false);

    // Pause #1 at t0 + 60s.
    srv.clock.advance(chrono::TimeDelta::seconds(60));
    let pause1_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    daemon.reconcile(pause1_at).await.unwrap();
    assert_eq!(t3.interrupted(), vec!["w1"]);

    // Even if w1 becomes busy again during the SAME pause, reconcile does not interrupt it twice.
    srv.clock.advance(chrono::TimeDelta::seconds(10));
    t3.set_busy("w1", true);
    w1_client
        .set_state(
            &w1,
            &AgentStateUpdate {
                state: AgentState::Running,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    daemon.reconcile(srv.now()).await.unwrap();
    assert_eq!(
        t3.interrupted(),
        vec!["w1"],
        "must interrupt at most once per pause"
    );

    // User starts a new turn on w2 AFTER pause #1 (`turn_seen_at > held_since` + `hold_told`).
    srv.clock.advance(chrono::TimeDelta::seconds(20));
    let user_turn_at = srv.now();
    save_agent(
        &home,
        &w2,
        &AgentLocal {
            held: true,
            held_since: Some(pause1_at),
            turn_seen_at: Some(user_turn_at),
            hold_told: true,
            ..Default::default()
        },
    )
    .unwrap();
    t3.set_busy("w2", true);
    w2_client
        .set_state(
            &w2,
            &AgentStateUpdate {
                state: AgentState::Running,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    daemon.reconcile(user_turn_at).await.unwrap();
    assert_eq!(
        t3.interrupted(),
        vec!["w1"],
        "must not interrupt a user turn started after the pause"
    );

    // Even across a daemon restart during the SAME pause spell, persisted `pause_interrupts`
    // in `daemon.db` prevents re-interrupting w1 or interrupting w2's post-pause user turn.
    drop(daemon);
    let restarted_ctx = Ctx {
        home: home.clone(),
        config: config.clone(),
        device: device.clone(),
        client: Client::new(&srv.url, token, None, None).unwrap(),
        repo: RepoInfo::default(),
        known: None,
    };
    let restarted_runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let restarted_registry = RunnerRegistry::new().with_runner(Arc::new(restarted_runner));
    let mut daemon = Daemon::new(restarted_ctx, Arc::clone(&t3))
        .with_runner_registry(restarted_registry)
        .with_clock(clock_fn)
        .with_default_run_limit(6);
    daemon.reconcile(srv.now()).await.unwrap();
    assert_eq!(
        t3.interrupted(),
        vec!["w1"],
        "daemon restart during same pause must preserve pause_interrupts"
    );

    // Resume the board -> re-arms pause interruption.
    srv.clock.advance(chrono::TimeDelta::seconds(60));
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Active),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(srv.now()).await.unwrap();
    assert!(
        !daemon.state.pause_interrupts.contains_key(&board),
        "resuming board must re-arm pause_interrupts"
    );

    // Pause #2 at t0 + 210s while both w1 and w2 have turns started before pause #2.
    srv.clock.advance(chrono::TimeDelta::seconds(60));
    let pause2_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(pause2_at).await.unwrap();

    let mut second_round: Vec<String> = t3.interrupted().into_iter().skip(1).collect();
    second_round.sort();
    assert_eq!(
        second_round,
        vec!["w1", "w2"],
        "pause #2 after resume must re-arm and interrupt pre-pause2 turns"
    );
}

#[tokio::test]
async fn daemon_interrupt_and_hook_halt_write_stop_notes_and_board_resume_wakes_stopped_threads() {
    use board::state::{AgentLocal, save_agent};
    use board_proto::{
        AgentRole, AgentState, AgentStateUpdate, AgentStopRecord, BoardStatus, RegisterAgent,
        UpdateBoard,
    };
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct RecordingT3 {
        threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        links: Arc<Mutex<BTreeMap<String, String>>>,
        interrupted: Arc<Mutex<Vec<String>>>,
        sent: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl RecordingT3 {
        fn add_thread(&self, id: &str, link: &str, busy: bool) {
            self.threads.lock().unwrap().insert(
                id.to_owned(),
                ThreadInfo {
                    archived: false,
                    settled: false,
                    pending_requests: 0,
                    has_open_pr: false,
                    has_watched_pr: false,
                    runtime: Runtime::Antigravity,
                    worktree: None,
                    runs: Some(1),
                    busy,
                },
            );
            self.links
                .lock()
                .unwrap()
                .insert(id.to_owned(), link.to_owned());
        }

        fn interrupted(&self) -> Vec<String> {
            self.interrupted.lock().unwrap().clone()
        }

        fn sent(&self) -> Vec<(String, String)> {
            self.sent.lock().unwrap().clone()
        }
    }

    impl T3 for RecordingT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            anyhow::bail!("unexpected start_thread")
        }

        async fn send(&self, thread: &str, message: &str) -> Result<()> {
            self.sent
                .lock()
                .unwrap()
                .push((thread.to_owned(), message.to_owned()));
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            self.interrupted.lock().unwrap().push(thread.to_owned());
            if let Some(info) = self.threads.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.threads.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(Some(RecentMessages::default()))
        }

        async fn thread_link(&self, thread: &str) -> Result<Option<String>> {
            Ok(self.links.lock().unwrap().get(thread).cloned())
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .threads
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, i)| i.busy && !i.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("delta-stop").await;
    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token.clone(), None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: config.clone(),
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(RecordingT3::default());
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(clock_fn)
        .with_default_run_limit(6);

    let user = srv.user_client();
    let interrupted_agent: board_proto::AgentId = "t3:int-worker".parse().unwrap();
    let interrupted_link = "https://app.t3.codes/threads/env1/int-worker";
    let hook_agent: board_proto::AgentId = "t3:hook-worker".parse().unwrap();
    let hook_link = "https://app.t3.codes/threads/env1/hook-worker";

    let int_client = Client::new(
        &srv.url,
        srv.user_token.clone(),
        Some(interrupted_agent.clone()),
        None,
    )
    .unwrap();
    let hook_client = Client::new(
        &srv.url,
        srv.user_token.clone(),
        Some(hook_agent.clone()),
        None,
    )
    .unwrap();

    for (aid, aid_client, link) in [
        (&interrupted_agent, &int_client, interrupted_link),
        (&hook_agent, &hook_client, hook_link),
    ] {
        aid_client
            .register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: device.clone(),
                role: AgentRole::Worker,
                title: Some(aid.to_string()),
                repo: Some(REPO.into()),
                branch: None,
                cwd: None,
                native_ids: BTreeMap::from([
                    ("t3_thread".into(), aid.native().to_owned()),
                    ("t3_link".into(), link.to_owned()),
                ]),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
    }

    // `int-worker` owns a task in `doing`; `hook-worker` owns a task in `doing`.
    let int_task_1 = int_client
        .create_task(&CreateTask {
            board: board.clone(),
            agent: interrupted_agent.clone(),
            title: "Task interrupted by daemon".into(),
            body: "work".into(),
            acceptance: "done".into(),
            priority: Priority::P2,
            parent: None,
            repo: Some(REPO.into()),
            blockers: Vec::new(),
            auto: Some(false),
            claim: true,
            not_before: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            affinity: None,
            conflict_keys: Vec::new(),
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();
    let hook_task = hook_client
        .create_task(&CreateTask {
            board: board.clone(),
            agent: hook_agent.clone(),
            title: "Task halted by hook closing step".into(),
            body: "work".into(),
            acceptance: "done".into(),
            priority: Priority::P2,
            parent: None,
            repo: Some(REPO.into()),
            blockers: Vec::new(),
            auto: Some(false),
            claim: true,
            not_before: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            affinity: None,
            conflict_keys: Vec::new(),
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let pre_pause = srv.now();
    save_agent(
        &home,
        &interrupted_agent,
        &AgentLocal {
            turn_seen_at: Some(pre_pause),
            ..Default::default()
        },
    )
    .unwrap();
    t3.add_thread("int-worker", interrupted_link, true);
    // `hook-worker` stops via its hook closing step rather than daemon interrupt.
    t3.add_thread("hook-worker", hook_link, false);

    // 1. Pause the board: daemon interrupts `int-worker` and server adds a stop note to its
    // `doing` task with time, cause, thread link, and `closing step ran: no`.
    srv.clock.advance(chrono::TimeDelta::seconds(30));
    let pause_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(pause_at).await.unwrap();
    assert_eq!(t3.interrupted(), vec!["int-worker"]);

    let detail = user.task(&int_task_1.id).await.unwrap();
    assert_eq!(
        detail.notes.len(),
        1,
        "{}: {:?}",
        int_task_1.id,
        detail.notes
    );
    let text = &detail.notes[0].text;
    assert!(text.contains(&pause_at.to_rfc3339()), "{text}");
    assert!(text.contains("paused"), "{text}");
    assert!(text.contains(interrupted_link), "{text}");
    assert!(text.contains("closing step ran: no"), "{text}");

    // 2. `hook-worker` finishes its hook closing step and sends its stop record to the server;
    // the server adds the stop note (`closing step ran: yes`) and emits `agent_state_changed`,
    // which `board watch` records in `pause_interrupts.stopped_threads`.
    srv.clock.advance(chrono::TimeDelta::seconds(10));
    let hook_stop_at = srv.now();
    hook_client
        .set_state(
            &hook_agent,
            &AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: Some(AgentStopRecord {
                    cause: format!("{board} paused"),
                    closing_step_ran: true,
                    at: Some(hook_stop_at),
                    thread_link: Some(hook_link.to_owned()),
                    boards: vec![board.clone()],
                }),
            },
        )
        .await
        .unwrap();
    let hook_detail = user.task(&hook_task.id).await.unwrap();
    assert_eq!(hook_detail.notes.len(), 1, "{:?}", hook_detail.notes);
    let hook_note = &hook_detail.notes[0].text;
    assert!(
        hook_note.contains(&hook_stop_at.to_rfc3339()),
        "{hook_note}"
    );
    assert!(hook_note.contains("paused"), "{hook_note}");
    assert!(hook_note.contains(hook_link), "{hook_note}");
    assert!(hook_note.contains("closing step ran: yes"), "{hook_note}");

    let events = user.events(None, None, Some(200)).await.unwrap();
    let hook_stop_ev = events
        .events
        .iter()
        .rev()
        .find(|e| {
            e.event_type == board_proto::EventType::AgentStateChanged
                && e.actor == hook_agent.as_str()
                && !e.payload["stop"].is_null()
        })
        .expect("hook stop agent_state_changed event")
        .clone();
    daemon.on_event(&hook_stop_ev, hook_stop_at).await.unwrap();

    // 3. `board resume`: resuming the board wakes BOTH stopped threads (`int-worker` and
    // `hook-worker`) with a prompt whose first step is to write its handoff and file findings
    // from its transcript before continuing.
    srv.clock.advance(chrono::TimeDelta::seconds(30));
    let resume_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Active),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let events = user.events(None, Some(&board), Some(200)).await.unwrap();
    let resume_ev = events
        .events
        .iter()
        .rev()
        .find(|e| {
            e.event_type == board_proto::EventType::BoardUpdated && e.payload["status"] == "active"
        })
        .expect("board_updated active event")
        .clone();
    daemon.on_event(&resume_ev, resume_at).await.unwrap();
    daemon.flush(resume_at).await;

    let mut sent = t3.sent();
    sent.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        sent.len(),
        2,
        "expected wake-up for both stopped threads: {sent:?}"
    );
    assert_eq!(sent[0].0, "hook-worker");
    assert_eq!(sent[1].0, "int-worker");
    for (tid, msg) in &sent {
        assert!(
            msg.contains(&format!("board {board} resumed")),
            "{tid}: {msg}"
        );
        let first_idx = msg.find("First, before continuing").expect("first step");
        let after_first = &msg[first_idx..];
        let handoff_idx = after_first.find("handoff_set").expect("handoff_set");
        let findings_idx = after_first
            .find("unfiled findings")
            .expect("unfiled findings");
        let continue_idx = after_first.find("Then continue.").expect("Then continue");
        assert!(
            handoff_idx < findings_idx && findings_idx < continue_idx,
            "{tid}: expected handoff + findings as first step before continuing: {msg}"
        );
        assert!(msg.contains("transcript"), "{tid}: {msg}");
    }
    assert!(
        sent[1].1.contains("No closing step ran"),
        "daemon-interrupted thread wake should note no closing step ran: {}",
        sent[1].1
    );
    assert!(
        sent[0].1.contains("closing step ran before stopping"),
        "hook-halted thread wake should note closing step ran: {}",
        sent[0].1
    );
}

#[tokio::test]
async fn cancelled_acp_managed_run_keeps_ended_state_while_doing_task_gets_stop_note() {
    use board_proto::{AgentState, BoardStatus, UpdateBoard};

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("acp-pause").await;
    let task = srv.create_ready_task(&board, "ACP paused work").await;

    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token, None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(FakeT3::default());
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, t3)
        .with_runner_registry(registry)
        .with_clock(clock_fn)
        .with_default_run_limit(6);

    daemon.send_heartbeat(srv.now()).await.unwrap();
    daemon.reconcile(srv.now()).await.unwrap();

    let user = srv.user_client();
    let runs = user
        .list_runs(&board_proto::RunFilter {
            origin: Some(RunOrigin::Managed),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1, "expected one ACP managed run");
    let run = &runs[0];
    let agent_id = run.agent_id.clone().expect("managed run agent_id");
    let agent_client = Client::new(
        &srv.url,
        srv.user_token.clone(),
        Some(agent_id.clone()),
        None,
    )
    .unwrap();
    agent_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("ACP worker".into()),
            repo: Some(REPO.into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    agent_client
        .claim_task(&task, false, None, false)
        .await
        .unwrap();

    srv.clock.advance(TimeDelta::seconds(30));
    let pause_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(pause_at).await.unwrap();

    let updated_run = user.get_run(&run.id).await.unwrap();
    assert_eq!(updated_run.state, RunState::Cancelled);

    let agent = user.agent_info(&agent_id).await.unwrap();
    assert_eq!(
        agent.state,
        AgentState::Ended,
        "cancelled ACP managed run must stay ended, not flip back to idle"
    );

    let detail = user.task(&task).await.unwrap();
    let stop_notes: Vec<_> = detail
        .notes
        .iter()
        .filter(|n| n.text.starts_with("Turn stopped at "))
        .collect();
    assert_eq!(stop_notes.len(), 1, "{:?}", detail.notes);
    let text = &stop_notes[0].text;
    assert!(text.contains(&pause_at.to_rfc3339()), "{text}");
    assert!(text.contains("paused"), "{text}");
    assert!(text.contains("closing step ran: no"), "{text}");
}

#[tokio::test]
async fn failed_t3_interrupt_does_not_queue_resume_wakeup() {
    use board::state::{AgentLocal, save_agent};
    use board_proto::{AgentRole, BoardStatus, RegisterAgent, UpdateBoard};
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct FailingInterruptT3 {
        threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        interrupted: Arc<Mutex<Vec<String>>>,
        sent: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl T3 for FailingInterruptT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            anyhow::bail!("unexpected start_thread")
        }

        async fn send(&self, thread: &str, message: &str) -> Result<()> {
            self.sent
                .lock()
                .unwrap()
                .push((thread.to_owned(), message.to_owned()));
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            self.interrupted.lock().unwrap().push(thread.to_owned());
            anyhow::bail!("t3 interrupt failed")
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.threads.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            Ok(Some(RecentMessages::default()))
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .threads
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, i)| i.busy && !i.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("fail-int").await;
    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token, None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(FailingInterruptT3::default());
    t3.threads.lock().unwrap().insert(
        "fail-worker".to_owned(),
        ThreadInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: true,
        },
    );
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(clock_fn)
        .with_default_run_limit(6);

    let agent_id: board_proto::AgentId = "t3:fail-worker".parse().unwrap();
    let agent_client = Client::new(
        &srv.url,
        srv.user_token.clone(),
        Some(agent_id.clone()),
        None,
    )
    .unwrap();
    agent_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("fail-worker".into()),
            repo: Some(REPO.into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::from([("t3_thread".into(), "fail-worker".into())]),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    let task = agent_client
        .create_task(&CreateTask {
            board: board.clone(),
            agent: agent_id.clone(),
            title: "Task whose interrupt fails".into(),
            body: "work".into(),
            acceptance: "done".into(),
            priority: Priority::P2,
            parent: None,
            repo: Some(REPO.into()),
            blockers: Vec::new(),
            auto: Some(false),
            claim: true,
            not_before: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            affinity: None,
            conflict_keys: Vec::new(),
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();
    save_agent(
        &home,
        &agent_id,
        &AgentLocal {
            turn_seen_at: Some(srv.now()),
            ..Default::default()
        },
    )
    .unwrap();

    let user = srv.user_client();
    srv.clock.advance(TimeDelta::seconds(30));
    let pause_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(pause_at).await.unwrap();
    assert_eq!(
        *t3.interrupted.lock().unwrap(),
        vec!["fail-worker".to_owned()]
    );
    assert!(
        user.task(&task.id).await.unwrap().notes.is_empty(),
        "failed interrupt must not write a stop note"
    );

    // Suppose the thread later finishes its turn normally (no longer busy, state=idle) and
    // the board resumes: because `T3::interrupt` failed, it must not receive a false wake-up.
    t3.threads
        .lock()
        .unwrap()
        .get_mut("fail-worker")
        .unwrap()
        .busy = false;
    agent_client
        .set_state(
            &agent_id,
            &board_proto::AgentStateUpdate {
                state: board_proto::AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    srv.clock.advance(TimeDelta::seconds(30));
    let resume_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Active),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(resume_at).await.unwrap();
    daemon.flush(resume_at).await;

    assert!(
        t3.sent.lock().unwrap().is_empty(),
        "failed T3::interrupt must not queue a resume wake-up: {:?}",
        *t3.sent.lock().unwrap()
    );
}

#[tokio::test]
async fn acp_only_daemon_read_messages_routes_t3_threads_for_timed_out_resume_wakes() {
    use board::state::{AgentLocal, save_agent};
    use board_proto::{AgentRole, BoardStatus, RegisterAgent, UpdateBoard};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Default)]
    struct TimeoutThenDeliverT3 {
        threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
        send_attempts: Arc<AtomicUsize>,
        recent_checks: Arc<AtomicUsize>,
        delivered: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl T3 for TimeoutThenDeliverT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&board::config::ThreadModel>,
        ) -> Result<String> {
            anyhow::bail!("unexpected start_thread")
        }

        async fn send(&self, thread: &str, message: &str) -> Result<()> {
            let n = self.send_attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Err(board::t3::TimedOut(format!("t3 send {thread}")).into());
            }
            self.delivered
                .lock()
                .unwrap()
                .push((thread.to_owned(), message.to_owned()));
            Ok(())
        }

        async fn interrupt(&self, thread: &str) -> Result<()> {
            if let Some(info) = self.threads.lock().unwrap().get_mut(thread) {
                info.busy = false;
            }
            Ok(())
        }

        async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
            Ok(self.threads.lock().unwrap().get(thread).cloned())
        }

        async fn recent_messages(&self, _: &str) -> Result<Option<RecentMessages>> {
            self.recent_checks.fetch_add(1, Ordering::SeqCst);
            Ok(Some(RecentMessages {
                busy: false,
                user: Vec::new(),
            }))
        }

        async fn thread_link(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
            Ok(Vec::new())
        }

        async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
            Ok(self
                .threads
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, i)| i.busy && !i.archived)
                .map(|(id, _)| id.clone())
                .collect())
        }
    }

    let srv = TestServer::start().await;
    let board = srv.create_autopilot_board("acp-read-msg").await;
    let token = srv.create_device("mac-pro");
    let home_dir = tempfile::tempdir().unwrap();
    let project_dir = tempfile::tempdir().unwrap();
    let home = Home::at(home_dir.path().to_path_buf());
    std::fs::create_dir_all(home.root()).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let mut config = Config {
        server: Some(srv.url.clone()),
        device: Some(device.clone()),
        dispatch_mode: DispatchMode::Pull,
        weight_units: Some(12),
        runners: vec!["acp".to_owned()],
        ..Config::default()
    };
    config
        .projects
        .insert(REPO.to_owned(), project_dir.path().to_path_buf());
    config.save(&home).unwrap();
    let client = Client::new(&srv.url, token, None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config,
        device: device.clone(),
        client,
        repo: RepoInfo::default(),
        known: None,
    };
    let t3 = Arc::new(TimeoutThenDeliverT3::default());
    t3.threads.lock().unwrap().insert(
        "t3-worker".to_owned(),
        ThreadInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: true,
        },
    );
    let clock_ref = srv.clock.clone();
    let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(clock_fn.clone());
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
    let mut daemon = Daemon::new(ctx, Arc::clone(&t3))
        .with_runner_registry(registry)
        .with_clock(clock_fn)
        .with_default_run_limit(6);

    let agent_id: board_proto::AgentId = "t3:t3-worker".parse().unwrap();
    let agent_client = Client::new(
        &srv.url,
        srv.user_token.clone(),
        Some(agent_id.clone()),
        None,
    )
    .unwrap();
    agent_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("t3-worker".into()),
            repo: Some(REPO.into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::from([("t3_thread".into(), "t3-worker".into())]),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    agent_client
        .create_task(&CreateTask {
            board: board.clone(),
            agent: agent_id.clone(),
            title: "T3 task on ACP-only daemon".into(),
            body: "work".into(),
            acceptance: "done".into(),
            priority: Priority::P2,
            parent: None,
            repo: Some(REPO.into()),
            blockers: Vec::new(),
            auto: Some(false),
            claim: true,
            not_before: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            affinity: None,
            conflict_keys: Vec::new(),
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();
    save_agent(
        &home,
        &agent_id,
        &AgentLocal {
            turn_seen_at: Some(srv.now()),
            ..Default::default()
        },
    )
    .unwrap();

    // Pause -> daemon interrupts `t3:t3-worker`.
    let user = srv.user_client();
    srv.clock.advance(TimeDelta::seconds(30));
    let pause_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Paused),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    daemon.reconcile(pause_at).await.unwrap();

    // Resume -> first wake send times out, queueing an unsure wake check.
    srv.clock.advance(TimeDelta::seconds(30));
    let resume_at = srv.now();
    user.update_board(
        &board,
        &UpdateBoard {
            status: Some(BoardStatus::Active),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let events = user.events(None, Some(&board), Some(200)).await.unwrap();
    let resume_ev = events
        .events
        .iter()
        .rev()
        .find(|e| {
            e.event_type == board_proto::EventType::BoardUpdated && e.payload["status"] == "active"
        })
        .expect("board_updated active event")
        .clone();
    daemon.on_event(&resume_ev, resume_at).await.unwrap();
    daemon.flush(resume_at).await;
    assert_eq!(t3.send_attempts.load(Ordering::SeqCst), 1);
    assert!(t3.delivered.lock().unwrap().is_empty());

    // After `SEND_CHECK_AFTER`, `read_messages` must route `t3:t3-worker` to `self.t3`
    // (not the ACP runner), observe the message did not arrive, and resend the wake-up.
    srv.clock
        .advance(board::daemon::SEND_CHECK_AFTER + TimeDelta::seconds(5));
    let check_at = srv.now();
    daemon.flush(check_at).await;

    assert_eq!(
        t3.recent_checks.load(Ordering::SeqCst),
        1,
        "ACP-only daemon must call self.t3.recent_messages for t3: agents"
    );
    let delivered = t3.delivered.lock().unwrap().clone();
    assert_eq!(
        delivered.len(),
        1,
        "timed-out resume wake must be resent after self.t3.recent_messages shows it missing: {delivered:?}"
    );
    assert_eq!(delivered[0].0, "t3-worker");
    assert!(
        delivered[0].1.contains(&format!("board {board} resumed")),
        "{}",
        delivered[0].1
    );
}
