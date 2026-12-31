//! End-to-end server + daemon tests for the concurrent `task_claim` vs managed worker
//! `leased`/`starting` race (`agent-board-1019`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use board::client::{Client, ErrorsQuery, error_code};
use board::config::{Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::gh::{Gh, MergeSubmit, PullRequest, Updated};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::runner::{FakeRunner, RunnerRegistry};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AgentId, AgentRole, BoardSlug, CreateBoard, CreateTask, DeviceName, DispatchClaimRequest,
    ErrorCode, EventType, Priority, RegisterAgent, RunFilter, RunKind, RunState, Runtime, TaskId,
    TaskStatus, Timestamp, UpdateBoard, UpdateRun,
};
use board_server::{AppState, Clock, Db, ManualClock, ServerConfig};
use futures_util::future::BoxFuture;
use tokio::net::TcpListener;

const REPO: &str = "github.com/org/race-repo";

fn t0() -> Timestamp {
    "2026-12-25T07:10:00Z".parse().unwrap()
}

#[derive(Clone, Default)]
struct NoopT3;

impl T3 for NoopT3 {
    async fn start_thread(
        &self,
        _: &Path,
        _: &str,
        _: &str,
        _: Option<&NewWorktree>,
        _: Option<&board::config::ThreadModel>,
    ) -> Result<String> {
        anyhow::bail!("unexpected T3 start_thread call")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        anyhow::bail!("unexpected T3 send call")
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
        Ok(Vec::new())
    }
}

#[derive(Clone, Default)]
struct NoopGh;

impl Gh for NoopGh {
    fn view<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        let pr = pr.to_owned();
        Box::pin(async move { anyhow::bail!("unexpected gh view {pr}") })
    }

    fn ready<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn update_branch<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<Updated>> {
        Box::pin(async { Ok(Updated::Done) })
    }

    fn merge<'a>(
        &'a self,
        _: &'a Path,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>> {
        Box::pin(async { Ok(MergeSubmit::Submitted) })
    }
}

fn init_git_repo(dir: &Path) -> PathBuf {
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .expect("git command");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.email", "test@example.com"]);
    run(&["config", "user.name", "Test"]);
    std::fs::write(repo.join("README.md"), "# race test\n").unwrap();
    run(&["add", "README.md"]);
    run(&["commit", "-m", "init"]);
    repo
}

fn git_worktree_count(repo: &Path) -> usize {
    let out = Command::new("git")
        .args(["worktree", "list", "--porcelain"])
        .current_dir(repo)
        .output()
        .expect("git worktree list");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout)
        .matches("worktree ")
        .count()
}

fn api_errors_count(db_path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM api_errors", [], |r| r.get(0))
        .unwrap()
}

fn daemon_local_run_state(home: &Home, run_id: &str) -> String {
    let conn = rusqlite::Connection::open(home.state_dir().join("daemon.db")).unwrap();
    conn.query_row(
        "SELECT state FROM local_runs WHERE run_id = ?1",
        [run_id],
        |r| r.get(0),
    )
    .unwrap()
}

fn daemon_resource_count(home: &Home, entry_id: &str) -> i64 {
    let conn = rusqlite::Connection::open(home.state_dir().join("daemon.db")).unwrap();
    conn.query_row(
        "SELECT COUNT(*) FROM resource_ledger WHERE entry_id = ?1",
        [entry_id],
        |r| r.get(0),
    )
    .unwrap()
}

fn read_daemon_drops(home: &Home) -> Vec<serde_json::Value> {
    let raw = std::fs::read_to_string(home.state_dir().join("daemon-drops.jsonl"))
        .expect("daemon-drops.jsonl should exist");
    raw.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("valid jsonl drop record"))
        .collect()
}

async fn create_task_on_board(
    user: &Client,
    admin: &AgentId,
    board: &BoardSlug,
    title: &str,
) -> TaskId {
    user.create_task(&CreateTask {
        board: board.clone(),
        agent: admin.clone(),
        title: title.to_owned(),
        body: String::new(),
        acceptance: String::new(),
        priority: Priority::P2,
        blockers: Vec::new(),
        auto: Some(true),
        parent: None,
        not_before: None,
        claim: false,
        repo: Some(REPO.to_owned()),
        weight: None,
        resource_units: None,
        requires: Vec::new(),
        tolerations: Vec::new(),
        conflict_keys: Vec::new(),
        affinity: None,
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

async fn register_agent(client: &Client, id: &str, device: &str, role: AgentRole) -> AgentId {
    let agent: AgentId = id.parse().unwrap();
    client
        .with_agent(Some(agent.clone()))
        .register(&RegisterAgent {
            id: agent.clone(),
            runtime: Runtime::Antigravity,
            device: device.parse().unwrap(),
            role,
            title: Some(id.to_owned()),
            repo: Some(REPO.to_owned()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    agent
}

async fn create_autopilot_board_and_task(
    user: &Client,
    admin: &AgentId,
    slug: &str,
    title: &str,
) -> (BoardSlug, TaskId) {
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
            parallel_tasks: Some(2),
            ..UpdateBoard::default()
        },
    )
    .await
    .unwrap();
    let task = user
        .create_task(&CreateTask {
            board: board.slug.clone(),
            agent: admin.clone(),
            title: title.to_owned(),
            body: String::new(),
            acceptance: String::new(),
            priority: Priority::P2,
            blockers: Vec::new(),
            auto: Some(true),
            parent: None,
            not_before: None,
            claim: false,
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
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
    (board.slug, task.id)
}

#[tokio::test]
async fn concurrent_claim_during_managed_worker_leased_and_starting_is_refused_and_worker_wins() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(db, &ServerConfig::new(db_path), Arc::new(clock.clone()));
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn({
        let app = board_server::app(state.clone());
        async move {
            let _ = axum::serve(listener, app).await;
        }
    });

    let user = Client::new(
        &url,
        user_token.clone(),
        Some("t3:admin".parse().unwrap()),
        None,
    )
    .unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let interactive = register_agent(&user, "t3:3e17", "laptop-a", AgentRole::Worker).await;
    let worker = register_agent(&user, "t3:worker1", "laptop-a", AgentRole::Worker).await;
    let interactive_client =
        Client::new(&url, daemon_token.clone(), Some(interactive.clone()), None).unwrap();
    let worker_client =
        Client::new(&url, daemon_token.clone(), Some(worker.clone()), None).unwrap();
    let daemon_client = Client::new(&url, daemon_token.clone(), None, None).unwrap();

    let (_board, task_id) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Concurrent claim race").await;

    // Daemon claims work via pull dispatch -> managed worker run starts in `leased`, agent_id=None.
    let claimed = daemon_client
        .dispatch_claim(&DispatchClaimRequest {
            device: daemon_dev.clone(),
            free_units: 4,
            memory: None,
            runners: vec!["t3".to_owned()],
            capabilities: Vec::new(),
            repos: vec![REPO.to_owned()],
            supported_kinds: vec![RunKind::Worker],
            quota_bucket: None,
            max_claims: Some(1),
        })
        .await
        .unwrap();
    assert_eq!(claimed.claimed.len(), 1);
    let run_id = claimed.claimed[0].run.id.clone();
    assert_eq!(claimed.claimed[0].run.state, RunState::Leased);
    assert!(claimed.claimed[0].run.agent_id.is_none());

    // Interactive agent races during `leased` -> refused with 409 claim_refused.
    let err_leased = interactive_client
        .claim_task(&task_id, false, None, false)
        .await
        .expect_err("interactive claim during leased must be refused");
    assert_eq!(error_code(&err_leased), Some(ErrorCode::ClaimRefused));
    assert!(err_leased.to_string().contains(run_id.as_str()));

    // Daemon moves run `leased -> starting` (still agent_id=None before T3 spawn returns).
    daemon_client
        .update_run(
            &run_id,
            &UpdateRun {
                state: Some(RunState::Starting),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Interactive agent races 11ms after `starting` -> STILL refused with 409 claim_refused!
    let err_starting = interactive_client
        .claim_task(&task_id, false, None, false)
        .await
        .expect_err("interactive claim during starting must be refused");
    assert_eq!(error_code(&err_starting), Some(ErrorCode::ClaimRefused));

    // Daemon finishes spawn and marks run `running` with assigned worker agent_id.
    daemon_client
        .update_run(
            &run_id,
            &UpdateRun {
                state: Some(RunState::Running),
                agent_id: Some(Some(worker.clone())),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Assigned managed worker claims the task cleanly without contention.
    let won = worker_client
        .claim_task(&task_id, false, None, false)
        .await
        .unwrap();
    assert_eq!(won.status, TaskStatus::Doing);
    assert_eq!(won.owner.as_ref(), Some(&worker));

    state.shutdown();
    server_task.abort();
}

#[tokio::test]
async fn daemon_aborts_and_cleans_up_worktree_without_spawning_when_server_rejects_starting() {
    let dir = tempfile::tempdir().unwrap();
    let repo = init_git_repo(dir.path());
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(
        db,
        &ServerConfig::new(db_path.clone()),
        Arc::new(clock.clone()),
    );
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    // Intercept `PATCH /v1/runs/{id} { state: "starting" }` right before the server processes it,
    // flipping the task to `doing` owned by a live peer after the daemon's client-side
    // pre-starting `GET /v1/tasks/{id}` already passed. Also record every `PATCH /v1/runs/{id}`
    // state.
    let injected_race = Arc::new(AtomicBool::new(false));
    let race_flag = Arc::clone(&injected_race);
    let race_db_path = db_path.clone();
    let patch_states: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let patch_states_mw = Arc::clone(&patch_states);
    let app = board_server::app(state.clone()).layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let race_flag = Arc::clone(&race_flag);
            let race_db_path = race_db_path.clone();
            let patch_states_mw = Arc::clone(&patch_states_mw);
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            async move {
                let req = if method == axum::http::Method::PATCH && path.starts_with("/v1/runs/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
                    let state = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|v| v.get("state").and_then(|s| s.as_str()).map(str::to_owned));
                    if state.as_deref() == Some("starting")
                        && !race_flag.swap(true, Ordering::SeqCst)
                    {
                        let conn = rusqlite::Connection::open(&race_db_path).unwrap();
                        conn.execute(
                            "UPDATE tasks SET status = 'doing', owner = 't3:peer', \
                             version = version + 1 WHERE id = 'factory-1'",
                            [],
                        )
                        .unwrap();
                    }
                    patch_states_mw.lock().unwrap().push(state);
                    Request::from_parts(parts, Body::from(bytes))
                } else {
                    req
                };
                next.run(req).await
            }
        },
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let user = Client::new(&url, user_token, Some("t3:admin".parse().unwrap()), None).unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let _peer = register_agent(&user, "t3:peer", "laptop-a", AgentRole::Worker).await;
    let (board, task_id) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Race during worktree setup")
            .await;

    let home = Home::at(dir.path().join("home"));
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), repo.clone());
    let config = Config {
        server: Some(url.clone()),
        device: Some(daemon_dev.clone()),
        weight_units: Some(4),
        reserve_runs: Some(1),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: daemon_dev.clone(),
        client: Client::new(
            &url,
            daemon_token,
            Some(AgentId::dispatch(&daemon_dev)),
            None,
        )
        .unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::clone(&daemon_clock));
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(NoopGh)
        .with_clock(daemon_clock);

    daemon.reconcile(clock.now()).await.unwrap();

    assert!(
        injected_race.load(Ordering::SeqCst),
        "test middleware must have injected the mid-startup ownership race"
    );
    assert!(
        runner.spawns().is_empty(),
        "daemon must NEVER spawn a doomed worker session after server rejects leased->starting"
    );
    assert_eq!(
        git_worktree_count(&repo),
        1,
        "daemon must clean up the created worker worktree when leased->starting is rejected"
    );

    // No redundant `PATCH /v1/runs/{id} { state: "failed" }` was sent after 409 claim_refused.
    assert_eq!(
        *patch_states.lock().unwrap(),
        vec![Some("starting".to_owned())],
        "daemon must not send a redundant PATCH state=failed after server auto-cancel"
    );

    // Zero `api_errors` recorded (neither 409 claim_refused nor 400 invalid_transition).
    assert_eq!(
        api_errors_count(&db_path),
        0,
        "expected zero api_errors rows after server auto-cancel"
    );
    let err_log = user
        .errors(&ErrorsQuery {
            limit: 50,
            ..ErrorsQuery::default()
        })
        .await
        .unwrap();
    assert!(
        err_log.signatures.is_empty(),
        "GET /v1/errors must be empty, got: {err_log:?}"
    );

    // Server auto-cancelled the run with a durable Trail Rule `run_cancelled` event.
    let runs = user
        .list_runs(&RunFilter {
            board: Some(board),
            task: Some(task_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Cancelled, "{runs:?}");
    let run_id = runs[0].id.as_str();

    // Daemon settled local_runs to Cancelled, released resource_ledger, and wrote a Trail Rule drop.
    assert_eq!(daemon_local_run_state(&home, run_id), "cancelled");
    assert_eq!(daemon_resource_count(&home, &format!("run:{run_id}")), 0);
    let drops = read_daemon_drops(&home);
    assert!(
        drops.iter().any(|d| {
            d["kind"] == "worker_server_auto_cancelled"
                && d["subject"]["run_id"] == run_id
                && d["subject"]["transition"] == "leased->starting"
        }),
        "expected worker_server_auto_cancelled Trail Rule drop, got: {drops:?}"
    );
    assert!(
        drops.iter().all(|d| d["kind"] != "pull_run_failed"),
        "unexpected pull_run_failed drop after server auto-cancel: {drops:?}"
    );

    let detail = user.task(&task_id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Doing);
    assert_eq!(
        detail.task.owner.as_ref().map(AgentId::as_str),
        Some("t3:peer")
    );
    let cancel_ev = detail
        .history
        .iter()
        .find(|e| e.event_type == EventType::RunCancelled)
        .expect("Trail Rule run_cancelled event must be recorded");
    assert_eq!(cancel_ev.payload["from"], "leased");
    assert_eq!(cancel_ev.payload["to"], "cancelled");
    assert_eq!(cancel_ev.payload["attempted_to"], "starting");
    assert_eq!(cancel_ev.payload["cause"], "task_ineligible_for_worker");
    assert_eq!(cancel_ev.payload["task_status"], "doing");
    assert_eq!(cancel_ev.payload["task_owner"], "t3:peer");

    state.shutdown();
    server_task.abort();
}

#[tokio::test]
async fn daemon_cancels_spawned_runner_and_cleans_worktree_when_server_rejects_running() {
    let dir = tempfile::tempdir().unwrap();
    let repo = init_git_repo(dir.path());
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(
        db,
        &ServerConfig::new(db_path.clone()),
        Arc::new(clock.clone()),
    );
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    // Let `leased -> starting` succeed, then flip the task to `doing` owned by `t3:peer` right
    // before the daemon sends `starting -> running` after `runner.spawn`. Record every
    // `PATCH /v1/runs/{id}` state.
    let injected_race = Arc::new(AtomicBool::new(false));
    let race_flag = Arc::clone(&injected_race);
    let race_db_path = db_path.clone();
    let patch_states: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let patch_states_mw = Arc::clone(&patch_states);
    let app = board_server::app(state.clone()).layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let race_flag = Arc::clone(&race_flag);
            let race_db_path = race_db_path.clone();
            let patch_states_mw = Arc::clone(&patch_states_mw);
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            async move {
                let req = if method == axum::http::Method::PATCH && path.starts_with("/v1/runs/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
                    let state = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|v| v.get("state").and_then(|s| s.as_str()).map(str::to_owned));
                    patch_states_mw.lock().unwrap().push(state);
                    Request::from_parts(parts, Body::from(bytes))
                } else {
                    req
                };
                let resp: Response = next.run(req).await;
                if method == axum::http::Method::PATCH
                    && path.starts_with("/v1/runs/")
                    && resp.status().is_success()
                    && !race_flag.swap(true, Ordering::SeqCst)
                {
                    let conn = rusqlite::Connection::open(&race_db_path).unwrap();
                    conn.execute(
                        "UPDATE tasks SET status = 'doing', owner = 't3:peer', \
                         version = version + 1 WHERE id = 'factory-1'",
                        [],
                    )
                    .unwrap();
                }
                resp
            }
        },
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let user = Client::new(&url, user_token, Some("t3:admin".parse().unwrap()), None).unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let _peer = register_agent(&user, "t3:peer", "laptop-a", AgentRole::Worker).await;
    let (board, task_id) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Race during runner spawn").await;

    let home = Home::at(dir.path().join("home"));
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), repo.clone());
    let config = Config {
        server: Some(url.clone()),
        device: Some(daemon_dev.clone()),
        weight_units: Some(4),
        reserve_runs: Some(1),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: daemon_dev.clone(),
        client: Client::new(
            &url,
            daemon_token,
            Some(AgentId::dispatch(&daemon_dev)),
            None,
        )
        .unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::clone(&daemon_clock));
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(NoopGh)
        .with_clock(daemon_clock);

    daemon.reconcile(clock.now()).await.unwrap();

    assert!(injected_race.load(Ordering::SeqCst));
    assert_eq!(runner.spawns().len(), 1);
    assert_eq!(
        runner.cancels().len(),
        1,
        "daemon must immediately cancel the spawned runner when starting->running is rejected"
    );
    assert_eq!(
        git_worktree_count(&repo),
        1,
        "daemon must clean up the created worker worktree after cancelling the spawned runner"
    );

    // Only `starting` and `running` PATCHes were sent — no redundant `state: "failed"` PATCH.
    assert_eq!(
        *patch_states.lock().unwrap(),
        vec![Some("starting".to_owned()), Some("running".to_owned())],
        "daemon must not send a redundant PATCH state=failed after starting->running auto-cancel"
    );

    // Zero `api_errors` recorded (neither 409 claim_refused nor 400 invalid_transition).
    assert_eq!(
        api_errors_count(&db_path),
        0,
        "expected zero api_errors rows after starting->running server auto-cancel"
    );
    let err_log = user
        .errors(&ErrorsQuery {
            limit: 50,
            ..ErrorsQuery::default()
        })
        .await
        .unwrap();
    assert!(
        err_log.signatures.is_empty(),
        "GET /v1/errors must be empty, got: {err_log:?}"
    );

    let runs = user
        .list_runs(&RunFilter {
            board: Some(board),
            task: Some(task_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Cancelled, "{runs:?}");
    let run_id = runs[0].id.as_str();

    // Daemon settled local_runs to Cancelled, released resource_ledger, and wrote a Trail Rule drop.
    assert_eq!(daemon_local_run_state(&home, run_id), "cancelled");
    assert_eq!(daemon_resource_count(&home, &format!("run:{run_id}")), 0);
    let drops = read_daemon_drops(&home);
    assert!(
        drops.iter().any(|d| {
            d["kind"] == "worker_server_auto_cancelled"
                && d["subject"]["run_id"] == run_id
                && d["subject"]["transition"] == "starting->running"
        }),
        "expected worker_server_auto_cancelled Trail Rule drop, got: {drops:?}"
    );
    assert!(
        drops.iter().all(|d| d["kind"] != "pull_run_failed"),
        "unexpected pull_run_failed drop after server auto-cancel: {drops:?}"
    );

    let detail = user.task(&task_id).await.unwrap();
    let cancel_ev = detail
        .history
        .iter()
        .find(|e| e.event_type == EventType::RunCancelled)
        .expect("Trail Rule run_cancelled event must be recorded");
    assert_eq!(cancel_ev.payload["from"], "starting");
    assert_eq!(cancel_ev.payload["to"], "cancelled");
    assert_eq!(cancel_ev.payload["attempted_to"], "running");
    assert_eq!(cancel_ev.payload["cause"], "task_ineligible_for_worker");
    assert_eq!(cancel_ev.payload["task_status"], "doing");
    assert_eq!(cancel_ev.payload["task_owner"], "t3:peer");

    state.shutdown();
    server_task.abort();
}

#[tokio::test]
async fn server_auto_cancelled_worker_does_not_stop_pull_tick_or_backoff_sibling_worker() {
    let dir = tempfile::tempdir().unwrap();
    let repo = init_git_repo(dir.path());
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(
        db,
        &ServerConfig::new(db_path.clone()),
        Arc::new(clock.clone()),
    );
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    // Inject the ownership race on whichever task the daemon fetches first; the sibling task
    // stays eligible so a single `reconcile` tick must settle the raced run cleanly, restore
    // its resource_ledger units, and continue pulling to claim & spawn the sibling without
    // `stop_pull_tick` or `llm_spawn_backoffs`.
    let raced_task: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let raced_task_mw = Arc::clone(&raced_task);
    let race_db_path = db_path.clone();
    let failed_patches = Arc::new(AtomicBool::new(false));
    let failed_patches_mw = Arc::clone(&failed_patches);
    let app = board_server::app(state.clone()).layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let raced_task_mw = Arc::clone(&raced_task_mw);
            let race_db_path = race_db_path.clone();
            let failed_patches_mw = Arc::clone(&failed_patches_mw);
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            async move {
                let req = if method == axum::http::Method::PATCH && path.starts_with("/v1/runs/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
                    let state = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|v| v.get("state").and_then(|s| s.as_str()).map(str::to_owned));
                    if state.as_deref() == Some("failed") {
                        failed_patches_mw.store(true, Ordering::SeqCst);
                    }
                    if state.as_deref() == Some("starting") {
                        let mut slot = raced_task_mw.lock().unwrap();
                        if slot.is_none() {
                            let run_id = path.trim_start_matches("/v1/runs/");
                            let conn = rusqlite::Connection::open(&race_db_path).unwrap();
                            let tid: String = conn
                                .query_row(
                                    "SELECT task_id FROM runs WHERE id = ?1",
                                    [run_id],
                                    |r| r.get(0),
                                )
                                .unwrap();
                            conn.execute(
                                "UPDATE tasks SET status = 'doing', owner = 't3:peer', \
                                 version = version + 1 WHERE id = ?1",
                                [&tid],
                            )
                            .unwrap();
                            *slot = Some(tid);
                        }
                    }
                    Request::from_parts(parts, Body::from(bytes))
                } else {
                    req
                };
                next.run(req).await
            }
        },
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let user = Client::new(&url, user_token, Some("t3:admin".parse().unwrap()), None).unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let _peer = register_agent(&user, "t3:peer", "laptop-a", AgentRole::Worker).await;
    let (board, task1) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Raced worker task").await;
    let task2 = create_task_on_board(&user, &admin, &board, "Sibling eligible worker task").await;

    let home = Home::at(dir.path().join("home"));
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), repo.clone());
    let config = Config {
        server: Some(url.clone()),
        device: Some(daemon_dev.clone()),
        weight_units: Some(4),
        reserve_runs: Some(1),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: daemon_dev.clone(),
        client: Client::new(
            &url,
            daemon_token,
            Some(AgentId::dispatch(&daemon_dev)),
            None,
        )
        .unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::clone(&daemon_clock));
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(NoopGh)
        .with_clock(daemon_clock);

    // One reconcile tick: the raced task auto-cancels cleanly and the pull loop continues in the
    // same tick (no stop_pull_tick, no llm_spawn_backoffs, resource_ledger restored) to claim
    // and spawn the sibling task!
    daemon.reconcile(clock.now()).await.unwrap();

    let raced_id: TaskId = raced_task
        .lock()
        .unwrap()
        .clone()
        .expect("middleware must have raced the first fetched task")
        .parse()
        .unwrap();
    let sibling_id = if raced_id == task1 { task2 } else { task1 };
    assert!(
        !failed_patches.load(Ordering::SeqCst),
        "must not emit any PATCH state=failed"
    );
    assert_eq!(api_errors_count(&db_path), 0);

    let runs_raced = user
        .list_runs(&RunFilter {
            board: Some(board.clone()),
            task: Some(raced_id),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_raced.len(), 1);
    assert_eq!(runs_raced[0].state, RunState::Cancelled);
    assert_eq!(
        daemon_local_run_state(&home, runs_raced[0].id.as_str()),
        "cancelled"
    );
    assert_eq!(
        daemon_resource_count(&home, &format!("run:{}", runs_raced[0].id)),
        0
    );

    let runs_sibling = user
        .list_runs(&RunFilter {
            board: Some(board),
            task: Some(sibling_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_sibling.len(),
        1,
        "sibling task must be claimed in the same reconcile tick (no stop_pull_tick/backoff)"
    );
    assert_eq!(runs_sibling[0].state, RunState::Running);
    assert_eq!(runner.spawns().len(), 1);
    assert_eq!(
        runner.spawns()[0]
            .spec
            .metadata
            .get("task")
            .map(String::as_str),
        Some(sibling_id.as_str())
    );

    state.shutdown();
    server_task.abort();
}

#[tokio::test]
async fn daemon_aborts_client_side_when_task_becomes_blocked_during_worktree_setup() {
    let dir = tempfile::tempdir().unwrap();
    let repo = init_git_repo(dir.path());
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(
        db,
        &ServerConfig::new(db_path.clone()),
        Arc::new(clock.clone()),
    );
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    // Exact `vps-612` / `agent-board-1165` window: after the daemon's initial `GET /v1/tasks/factory-1`
    // passes `worker_eligible` (while worktree creation & build-cache seeding are in progress),
    // attach an open blocker (`factory-2`) so `factory-1` stays `open` but becomes `ready=false`.
    // The daemon's client-side pre-starting re-check must catch this BEFORE `PATCH state=starting`,
    // clean up the worktree, cancel the leased run cleanly, and never spawn a worker.
    let injected_blocker = Arc::new(AtomicBool::new(false));
    let blocker_flag = Arc::clone(&injected_blocker);
    let race_db_path = db_path.clone();
    let patch_states: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let patch_states_mw = Arc::clone(&patch_states);
    let app = board_server::app(state.clone()).layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let blocker_flag = Arc::clone(&blocker_flag);
            let race_db_path = race_db_path.clone();
            let patch_states_mw = Arc::clone(&patch_states_mw);
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            async move {
                let req = if method == axum::http::Method::PATCH && path.starts_with("/v1/runs/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
                    let state = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|v| v.get("state").and_then(|s| s.as_str()).map(str::to_owned));
                    patch_states_mw.lock().unwrap().push(state);
                    Request::from_parts(parts, Body::from(bytes))
                } else {
                    req
                };
                let resp: Response = next.run(req).await;
                if method == axum::http::Method::GET
                    && path == "/v1/tasks/factory-1"
                    && !blocker_flag.swap(true, Ordering::SeqCst)
                {
                    let conn = rusqlite::Connection::open(&race_db_path).unwrap();
                    conn.execute(
                        "INSERT INTO task_blockers (task, blocker) VALUES ('factory-1', 'factory-2')",
                        [],
                    )
                    .unwrap();
                    conn.execute(
                        "UPDATE tasks SET version = version + 1 WHERE id = 'factory-1'",
                        [],
                    )
                    .unwrap();
                }
                resp
            }
        },
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let user = Client::new(&url, user_token, Some("t3:admin".parse().unwrap()), None).unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let (board, task_id) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Blocked during worktree setup")
            .await;
    // Create a manual (`auto=false`) child blocker so the dispatcher only claims `factory-1`.
    let blocker_id = user
        .create_task(&CreateTask {
            board: board.clone(),
            agent: admin.clone(),
            title: "Child blocker".to_owned(),
            body: String::new(),
            acceptance: String::new(),
            priority: Priority::P2,
            blockers: Vec::new(),
            auto: Some(false),
            parent: Some(task_id.clone()),
            not_before: None,
            claim: false,
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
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
        .id;
    assert_eq!(blocker_id.as_str(), "factory-2");

    let home = Home::at(dir.path().join("home"));
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), repo.clone());
    let config = Config {
        server: Some(url.clone()),
        device: Some(daemon_dev.clone()),
        weight_units: Some(4),
        reserve_runs: Some(1),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: daemon_dev.clone(),
        client: Client::new(
            &url,
            daemon_token,
            Some(AgentId::dispatch(&daemon_dev)),
            None,
        )
        .unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::clone(&daemon_clock));
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(NoopGh)
        .with_clock(daemon_clock);

    daemon.reconcile(clock.now()).await.unwrap();

    assert!(injected_blocker.load(Ordering::SeqCst));
    assert!(
        runner.spawns().is_empty(),
        "daemon must NOT spawn a worker when task became blocked during worktree setup"
    );
    assert_eq!(
        git_worktree_count(&repo),
        1,
        "daemon must clean up the created worker worktree after client-side readiness abort"
    );
    assert_eq!(
        *patch_states.lock().unwrap(),
        vec![Some("cancelled".to_owned())],
        "client-side pre-starting re-check must cancel the leased run without transitioning to starting"
    );
    assert_eq!(api_errors_count(&db_path), 0);

    let runs = user
        .list_runs(&RunFilter {
            board: Some(board),
            task: Some(task_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Cancelled, "{runs:?}");
    let run_id = runs[0].id.as_str();

    assert_eq!(daemon_local_run_state(&home, run_id), "cancelled");
    assert_eq!(daemon_resource_count(&home, &format!("run:{run_id}")), 0);
    let drops = read_daemon_drops(&home);
    assert!(
        drops.iter().any(|d| {
            d["kind"] == "worker_skipped_not_ready"
                && d["subject"]["run_id"] == run_id
                && d["subject"]["ready"] == false
        }),
        "expected worker_skipped_not_ready Trail Rule drop with ready=false, got: {drops:?}"
    );

    let detail = user.task(&task_id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Open);
    assert!(!detail.task.ready);
    assert_eq!(detail.task.blockers, vec![blocker_id]);

    state.shutdown();
    server_task.abort();
}

#[tokio::test]
async fn daemon_aborts_when_server_rejects_starting_for_newly_blocked_task() {
    let dir = tempfile::tempdir().unwrap();
    let repo = init_git_repo(dir.path());
    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(t0());
    let state = AppState::new(
        db,
        &ServerConfig::new(db_path.clone()),
        Arc::new(clock.clone()),
    );
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let daemon_dev: DeviceName = "laptop-a".parse().unwrap();
    let daemon_token = state.create_device(&daemon_dev, false).unwrap();

    // Narrow race window AFTER the daemon's client-side pre-starting `GET /v1/tasks/factory-1`
    // and right BEFORE the server processes `PATCH /v1/runs/{id} { state: "starting" }`:
    // attach an open blocker (`factory-2`) so `factory-1` stays `open` with `ready=false`.
    let injected_blocker = Arc::new(AtomicBool::new(false));
    let blocker_flag = Arc::clone(&injected_blocker);
    let race_db_path = db_path.clone();
    let patch_states: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let patch_states_mw = Arc::clone(&patch_states);
    let app = board_server::app(state.clone()).layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let blocker_flag = Arc::clone(&blocker_flag);
            let race_db_path = race_db_path.clone();
            let patch_states_mw = Arc::clone(&patch_states_mw);
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            async move {
                let req = if method == axum::http::Method::PATCH && path.starts_with("/v1/runs/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
                    let state = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|v| v.get("state").and_then(|s| s.as_str()).map(str::to_owned));
                    if state.as_deref() == Some("starting")
                        && !blocker_flag.swap(true, Ordering::SeqCst)
                    {
                        let conn = rusqlite::Connection::open(&race_db_path).unwrap();
                        conn.execute(
                            "INSERT INTO task_blockers (task, blocker) VALUES ('factory-1', 'factory-2')",
                            [],
                        )
                        .unwrap();
                        conn.execute(
                            "UPDATE tasks SET version = version + 1 WHERE id = 'factory-1'",
                            [],
                        )
                        .unwrap();
                    }
                    patch_states_mw.lock().unwrap().push(state);
                    Request::from_parts(parts, Body::from(bytes))
                } else {
                    req
                };
                next.run(req).await
            }
        },
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let user = Client::new(&url, user_token, Some("t3:admin".parse().unwrap()), None).unwrap();
    let admin = register_agent(&user, "t3:admin", "admin-user", AgentRole::Coordinator).await;
    let (board, task_id) =
        create_autopilot_board_and_task(&user, &admin, "factory", "Blocked at starting RPC").await;
    let blocker_id = user
        .create_task(&CreateTask {
            board: board.clone(),
            agent: admin.clone(),
            title: "Child blocker".to_owned(),
            body: String::new(),
            acceptance: String::new(),
            priority: Priority::P2,
            blockers: Vec::new(),
            auto: Some(false),
            parent: Some(task_id.clone()),
            not_before: None,
            claim: false,
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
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
        .id;
    assert_eq!(blocker_id.as_str(), "factory-2");

    let home = Home::at(dir.path().join("home"));
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), repo.clone());
    let config = Config {
        server: Some(url.clone()),
        device: Some(daemon_dev.clone()),
        weight_units: Some(4),
        reserve_runs: Some(1),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: daemon_dev.clone(),
        client: Client::new(
            &url,
            daemon_token,
            Some(AgentId::dispatch(&daemon_dev)),
            None,
        )
        .unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(Arc::clone(&daemon_clock));
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(NoopGh)
        .with_clock(daemon_clock);

    daemon.reconcile(clock.now()).await.unwrap();

    assert!(injected_blocker.load(Ordering::SeqCst));
    assert!(
        runner.spawns().is_empty(),
        "daemon must NEVER spawn a worker when server rejects leased->starting for blocked task"
    );
    assert_eq!(
        git_worktree_count(&repo),
        1,
        "daemon must clean up the created worker worktree when server rejects leased->starting"
    );
    assert_eq!(
        *patch_states.lock().unwrap(),
        vec![Some("starting".to_owned())],
        "daemon must not send a redundant PATCH state=failed after server auto-cancel"
    );
    assert_eq!(api_errors_count(&db_path), 0);

    let runs = user
        .list_runs(&RunFilter {
            board: Some(board),
            task: Some(task_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Cancelled, "{runs:?}");
    let run_id = runs[0].id.as_str();

    assert_eq!(daemon_local_run_state(&home, run_id), "cancelled");
    assert_eq!(daemon_resource_count(&home, &format!("run:{run_id}")), 0);
    let drops = read_daemon_drops(&home);
    assert!(
        drops.iter().any(|d| {
            d["kind"] == "worker_server_auto_cancelled"
                && d["subject"]["run_id"] == run_id
                && d["subject"]["transition"] == "leased->starting"
        }),
        "expected worker_server_auto_cancelled Trail Rule drop, got: {drops:?}"
    );

    let detail = user.task(&task_id).await.unwrap();
    let cancel_ev = detail
        .history
        .iter()
        .find(|e| e.event_type == EventType::RunCancelled)
        .expect("Trail Rule run_cancelled event must be recorded");
    assert_eq!(cancel_ev.payload["from"], "leased");
    assert_eq!(cancel_ev.payload["to"], "cancelled");
    assert_eq!(cancel_ev.payload["attempted_to"], "starting");
    assert_eq!(cancel_ev.payload["cause"], "task_ineligible_for_worker");
    assert_eq!(cancel_ev.payload["task_status"], "open");
    assert_eq!(cancel_ev.payload["task_ready"], false);
    assert_eq!(cancel_ev.payload["task_auto"], true);
    assert_eq!(
        cancel_ev.payload["open_blockers"],
        serde_json::json!(["factory-2"])
    );

    state.shutdown();
    server_task.abort();
}
