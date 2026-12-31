//! Multi-device pull-dispatch integration tests (`agent-board-681`, Slice 2.2).
//!
//! Spins up a real in-process `board-server` (`AppState` + `ManualClock` + SQLite WAL +
//! `axum::serve`) with two concurrent daemons (`mac-pro` with `weight_units=12`, `mac-air`
//! with `weight_units=4`) backed by `FakeRunner`, `FakeGh`, `LocalDb`, and an injectable clock.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use board::client::Client;
use board::config::{Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::gh::{
    Checks, Gh, MergeState, MergeSubmit, PrState, PullRequest, ReviewDecision, Updated,
};
use board::identity::RepoInfo;
use board::local_db::LocalRunState;
use board::ops::Ctx;
use board::runner::{FakeRunner, RunnerRegistry, RunnerState, RunnerStatus};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AddNote, AgentId, AgentRole, AgentState, AgentStateUpdate, BoardSlug, CreateAsk, CreateBoard,
    CreateRun, CreateTask, DeviceName, NoteKind, Priority, RegisterAgent, RunFilter, RunKind,
    RunOrigin, RunState, Runtime, TaskId, TaskStatus, Timestamp, UpdateBoard, UpdateRun,
    UpdateTask,
};
use board_server::{AppState, Clock, Db, ManualClock, ServerConfig};
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use tokio::net::TcpListener;

const REPO: &str = "github.com/org/repo";
const MERGE_COMMIT: &str = "abc123def456";

fn t0() -> Timestamp {
    "2026-11-24T12:00:00Z".parse().unwrap()
}

/// No-op T3 placeholder; pull-dispatch tests use `FakeRunner` in `RunnerRegistry`.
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
        anyhow::bail!("unexpected T3 start_thread call in FakeRunner pull test")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        anyhow::bail!("unexpected T3 send call in FakeRunner pull test")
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

/// Scriptable `Gh` double for testing zero-LLM `DeterministicRunner` merge flows.
#[derive(Clone, Default)]
struct FakeGh {
    prs: Arc<Mutex<BTreeMap<String, PullRequest>>>,
    calls: Arc<Mutex<Vec<String>>>,
    conflicts: Arc<AtomicBool>,
    ready_fails: Arc<AtomicBool>,
}

impl FakeGh {
    fn put(&self, pr: PullRequest) {
        self.prs.lock().unwrap().insert(pr.url.clone(), pr);
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl Gh for FakeGh {
    fn view<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("view {pr}"));
            self.prs
                .lock()
                .unwrap()
                .get(pr)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("PR {pr} not found"))
        })
    }

    fn ready<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("ready {pr}"));
            if self.ready_fails.load(Ordering::SeqCst) {
                anyhow::bail!("gh pr ready failed: permission denied");
            }
            let mut prs = self.prs.lock().unwrap();
            let entry = prs.get_mut(pr).expect("pr present");
            entry.draft = false;
            if entry.merge_state == MergeState::Waits {
                entry.merge_state = MergeState::Clean;
            }
            Ok(())
        })
    }

    fn update_branch<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<Updated>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("update-branch {pr}"));
            if self.conflicts.load(Ordering::SeqCst) {
                return Ok(Updated::Conflict);
            }
            let mut prs = self.prs.lock().unwrap();
            let entry = prs.get_mut(pr).expect("pr present");
            entry.merge_state = MergeState::Waits;
            entry.checks = Checks::Pending;
            Ok(Updated::Done)
        })
    }

    fn merge<'a>(
        &'a self,
        _: &'a Path,
        pr: &'a str,
        head: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("merge {pr} {head}"));
            let mut prs = self.prs.lock().unwrap();
            let entry = prs.get_mut(pr).expect("pr present");
            entry.state = PrState::Merged;
            entry.merge_commit = Some(MERGE_COMMIT.to_owned());
            Ok(MergeSubmit::Submitted)
        })
    }
}

/// Real in-process `board-server` over a temp SQLite WAL DB and a shared `ManualClock`.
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

    fn device_client(&self, token: &str, agent: Option<AgentId>) -> Client {
        Client::new(&self.url, token.to_owned(), agent, None).unwrap()
    }

    /// Runs one real server sweeper tick (sweeping expired run leases, sticky wakes, etc.)
    /// using the current `ManualClock` time.
    async fn run_sweeper_once(&self) {
        board_server::sweep_once(&self.state).await;
    }

    async fn create_autopilot_board(&self, slug: &str, parallel_tasks: u32) -> BoardSlug {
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
                parallel_tasks: Some(parallel_tasks),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
        board.slug
    }

    async fn add_ready_task(&self, board: &BoardSlug, title: &str) -> TaskId {
        let user = self.user_client();
        let task = user
            .create_task(&CreateTask {
                board: board.clone(),
                agent: "t3:admin".parse().unwrap(),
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
        task.id
    }
}

fn update_task_base(agent: AgentId, version: i64) -> UpdateTask {
    UpdateTask {
        agent: Some(agent.into()),
        version,
        status: None,
        title: None,
        body: None,
        acceptance: None,
        priority: None,
        blockers: None,
        blocked_reason: None,
        auto: None,
        not_before: None,
        rank: None,
        owner: None,
        reason: None,
        repo: None,
        weight: None,
        resource_units: None,
        requires: None,
        tolerations: None,
        conflict_keys: None,
        affinity: None,
        preferred_runner: None,
        size: None,
        cooled: None,
        before: None,
        after: None,
        expedited: None,
        wait_for_device: None,
        proposal: None,
        parent: None,
    }
}

struct DeviceNode {
    _dir: tempfile::TempDir,
    project: PathBuf,
    token: String,
    runner: FakeRunner,
    daemon: Daemon,
}

fn spawn_device_node(
    server: &TestServer,
    name: &str,
    weight_units: u32,
    reserve_runs: u32,
    shared_gh: Option<FakeGh>,
) -> DeviceNode {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("repo");
    std::fs::create_dir_all(&project).unwrap();
    let home = Home::at(dir.path().join("home"));
    let token = server.create_device(name);
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), project.clone());
    let config = Config {
        server: Some(server.url.clone()),
        device: Some(name.parse().unwrap()),
        weight_units: Some(weight_units),
        reserve_runs: Some(reserve_runs),
        projects,
        dispatch_mode: DispatchMode::Auto,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: name.parse().unwrap(),
        client: Client::new(&server.url, token.clone(), None, None).unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = server.clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home)
        .with_clock(Arc::clone(&daemon_clock));
    let gh = shared_gh.unwrap_or_default();
    let registry = RunnerRegistry::new().with_runner(Arc::new(runner.clone()));
    let daemon = Daemon::new(ctx, NoopT3)
        .with_runner_registry(registry)
        .with_gh(gh.clone())
        .with_clock(daemon_clock);
    DeviceNode {
        _dir: dir,
        project,
        token,
        runner,
        daemon,
    }
}

async fn make_reviewed_task(
    server: &TestServer,
    board: &BoardSlug,
    title: &str,
    pass_note: &str,
    device_name: &str,
    device_token: &str,
) -> TaskId {
    let worker_id: AgentId = format!("antigravity:worker-done-{device_name}")
        .parse()
        .unwrap();
    let reviewer_id: AgentId = format!("antigravity:reviewer-1-{device_name}")
        .parse()
        .unwrap();
    let worker_client = server.device_client(device_token, Some(worker_id.clone()));
    let reviewer_client = server.device_client(device_token, Some(reviewer_id.clone()));
    let dispatch_agent = AgentId::dispatch(&device_name.parse().unwrap());
    let dispatch_client = server.device_client(device_token, Some(dispatch_agent));

    worker_client
        .register(&RegisterAgent {
            id: worker_id.clone(),
            runtime: Runtime::Antigravity,
            device: device_name.parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker".into()),
            repo: Some(REPO.into()),
            branch: Some("task/demo".into()),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    reviewer_client
        .register(&RegisterAgent {
            id: reviewer_id.clone(),
            runtime: Runtime::Antigravity,
            device: device_name.parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("reviewer".into()),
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

    let task_id = server.add_ready_task(board, title).await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_id.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    // Worker finishes its turn (idle) so merger does not defer on running owner.
    worker_client
        .set_state(
            &worker_id,
            &AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Register a managed review run authored on `device_name` and post the standing pass note.
    let rev_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: device_name.parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(reviewer_id.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_id}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    reviewer_client
        .add_note(
            &task_id,
            &AddNote {
                agent: reviewer_id,
                kind: NoteKind::Decision,
                text: pass_note.to_owned(),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    task_id
}

fn open_pr(url: &str, head_oid: &str, merge_state: MergeState, checks: Checks) -> PullRequest {
    PullRequest {
        url: url.to_owned(),
        state: PrState::Open,
        draft: false,
        base_ref: "main".to_owned(),
        head_ref: "task/branch".to_owned(),
        head_oid: head_oid.to_owned(),
        cross_repository: false,
        merge_commit: None,
        merge_state,
        draft_mergeable: false,
        review_decision: ReviewDecision::None,
        checks,
        passed_checks: Vec::new(),
        billing_refused_checks: Vec::new(),
    }
}

#[tokio::test]
async fn shared_board_spillover_across_mac_air_and_mac_pro_with_zero_board_lease() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    let t1 = server.add_ready_task(&board, "First task").await;
    let t2 = server.add_ready_task(&board, "Second task").await;

    // mac-air: weight_units=4, reserve_runs=1 (2 reserved) => 2 free units (1 standard worker).
    // mac-pro: weight_units=12, reserve_runs=1 (2 reserved) => 10 free units.
    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, None);
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);

    // Heartbeats register both devices' capabilities, runners (including "deterministic"), repos.
    assert!(mac_air.daemon.send_heartbeat(server.now()).await.unwrap());
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    let devices = server.user_client().list_devices().await.unwrap();
    for dev_name in ["mac-air", "mac-pro"] {
        let entry = devices
            .iter()
            .find(|d| d.name.as_str() == dev_name)
            .expect("device listed");
        assert!(
            entry.runners.contains(&"deterministic".to_owned()),
            "{dev_name} must advertise deterministic runner: {:?}",
            entry.runners
        );
        assert!(
            entry.runners.contains(&"acp".to_owned()),
            "{dev_name} must advertise acp runner: {:?}",
            entry.runners
        );
    }

    // mac-air pulls first and fills its 2 free units with 1 standard worker.
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_air.runner.spawns().len(), 1);
    assert_eq!(mac_air.daemon.state.managed_runs.len(), 1);
    assert_eq!(mac_air.daemon.db().free_units(4, 2).unwrap(), 0);
    // Write-before-act local_runs row is persisted in daemon.db.
    let air_local = mac_air.daemon.db().list_active_local_runs().unwrap();
    assert_eq!(air_local.len(), 1);
    assert_eq!(air_local[0].state, LocalRunState::Running);

    // mac-pro pulls from the *same board* with zero 45m board coordinator lease!
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 1);
    assert_eq!(mac_pro.daemon.state.managed_runs.len(), 1);
    assert_eq!(mac_pro.daemon.db().free_units(12, 2).unwrap(), 8);

    // Verify both distinct tasks were claimed across the two Macs and board has NO coordinator lease.
    let board_after = server.user_client().board(&board).await.unwrap();
    assert_eq!(
        board_after.coordinator, None,
        "pull mode must not hold a 45m board coordinator lease"
    );
    let air_task = mac_air
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .task_id
        .clone()
        .unwrap();
    let pro_task = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .task_id
        .clone()
        .unwrap();
    assert_ne!(air_task, pro_task);
    assert!([t1.clone(), t2.clone()].contains(&air_task));
    assert!([t1, t2].contains(&pro_task));
    assert!(mac_air.project.exists());
}

#[tokio::test]
async fn deterministic_runner_merges_and_housekeeping_with_zero_llm_spawns() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Cross-device `pr: none` merge: reviewed on mac-pro, merged on mac-air with ZERO LLM spawns!
    let no_pr_task = make_reviewed_task(
        &server,
        &board,
        "Docs task without PR",
        "review: pass. Verified docs.\n- check: cargo test => 0\npr: none",
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        mac_air.runner.spawns().is_empty(),
        "DeterministicRunner merge must not spawn any LLM runner"
    );
    let done_detail = server.user_client().task(&no_pr_task).await.unwrap();
    assert_eq!(done_detail.task.status, TaskStatus::Done);
    assert_eq!(done_detail.task.summary.as_deref(), Some("Verified docs."));

    // 2. Mocked PR merge flow: Behind -> update-branch -> Pending (releases repo:<repo>:merge)
    //    -> Failed checks (posts finding once) -> Clean + Passed -> merge --match-head-commit -> Done!
    let pr_url = format!("https://{REPO}/pull/42");
    shared_gh.put(open_pr(
        &pr_url,
        "head-aaa111",
        MergeState::Behind,
        Checks::Passed,
    ));
    let pr_task = make_reviewed_task(
        &server,
        &board,
        "Code task with PR",
        &format!("review: pass. Looks good.\n- check: cargo test => 0\npr: {pr_url}"),
        "mac-air",
        &mac_air.token,
    )
    .await;

    // Tick 1: mac-pro claims Merge, sees Behind, calls update-branch, releases repo:<repo>:merge cleanly.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(mac_pro.runner.spawns().is_empty());
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("update-branch {pr_url}")),
        "expected update-branch call: {:?}",
        shared_gh.calls()
    );
    assert_eq!(
        server
            .user_client()
            .task(&pr_task)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Review
    );
    // Verify deferred merge parks in `waiting_external` and releases repo:<repo>:merge lock.
    let active_merges = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(pr_task.clone()),
            kind: Some(RunKind::Merge),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        active_merges.len() == 1
            && active_merges[0].state == RunState::WaitingExternal
            && active_merges[0].conflict_locks.is_empty(),
        "deferred merge must park 1 waiting_external run with repo:<repo>:merge released: {active_merges:?}"
    );

    // Tick 2: checks fail on new head -> finding note posted once across BOTH mac-pro AND
    // mac-air (cross-device deduplication via board notes, not just local merges state!).
    // Advance past the 300s server-side checks-failed cooldown between attempts so both
    // devices actually execute a merge pass.
    shared_gh.put(open_pr(
        &pr_url,
        "head-bbb222",
        MergeState::Waits,
        Checks::Failed(vec!["rust".into()]),
    ));
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    server.advance(TimeDelta::minutes(5));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let notes = server.user_client().task(&pr_task).await.unwrap().notes;
    let failed_findings: Vec<_> = notes
        .iter()
        .filter(|n| n.kind == NoteKind::Finding && n.text.contains("head-bbb222"))
        .collect();
    assert_eq!(
        failed_findings.len(),
        1,
        "failed check finding must be deduped per head_oid across devices: {notes:?}"
    );

    // Tick 3: checks pass and PR is clean -> merges with --match-head-commit and closes task Done!
    shared_gh.put(open_pr(
        &pr_url,
        "head-ccc333",
        MergeState::Clean,
        Checks::Passed,
    ));
    server.advance(TimeDelta::minutes(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(mac_pro.runner.spawns().is_empty());
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("merge {pr_url} head-ccc333")),
        "expected merge --match-head-commit call: {:?}",
        shared_gh.calls()
    );
    let closed = server.user_client().task(&pr_task).await.unwrap();
    assert_eq!(closed.task.status, TaskStatus::Done);
    assert!(
        closed.evidence.iter().any(|e| e.value == pr_url),
        "PR evidence recorded: {:?}",
        closed.evidence
    );

    // 3. Conflict PR -> posts `review: void` decision note and reopens task to `open`!
    let conflict_url = format!("https://{REPO}/pull/99");
    shared_gh.put(open_pr(
        &conflict_url,
        "head-conf",
        MergeState::Conflict,
        Checks::Passed,
    ));
    let conflict_task = make_reviewed_task(
        &server,
        &board,
        "Conflicting PR task",
        &format!("review: pass. Ship it.\npr: {conflict_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    // Deterministic-only node (no LLM runners registered) handles conflict reopen & housekeeping
    // cleanly without immediately pulling the reopened task as an LLM worker.
    let hk_node_dir = tempfile::tempdir().unwrap();
    let hk_project = hk_node_dir.path().join("repo");
    std::fs::create_dir_all(&hk_project).unwrap();
    let hk_token = server.create_device("hk-light");
    let mut hk_projects = BTreeMap::new();
    hk_projects.insert(REPO.to_owned(), hk_project);
    let hk_ctx = Ctx {
        home: Home::at(hk_node_dir.path().join("home")),
        device: "hk-light".parse().unwrap(),
        client: Client::new(&server.url, hk_token, None, None).unwrap(),
        config: Config {
            server: Some(server.url.clone()),
            device: Some("hk-light".parse().unwrap()),
            weight_units: Some(4),
            reserve_runs: Some(0),
            projects: hk_projects,
            dispatch_mode: DispatchMode::Pull,
            ..Config::default()
        },
        repo: RepoInfo::default(),
        known: None,
    };
    let hk_clock = server.clock.clone();
    let mut hk_daemon = Daemon::new(hk_ctx, NoopT3)
        .with_runner_registry(RunnerRegistry::new())
        .with_gh(shared_gh.clone())
        .with_clock(Arc::new(move || hk_clock.now()));
    hk_daemon.send_heartbeat(server.now()).await.unwrap();

    server.advance(TimeDelta::minutes(1));
    hk_daemon.reconcile(server.now()).await.unwrap();
    let reopened = server.user_client().task(&conflict_task).await.unwrap();
    assert_eq!(reopened.task.status, TaskStatus::Open);
    assert!(
        reopened
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Decision && n.text.contains("review: void")),
        "expected review: void note on conflict: {:?}",
        reopened.notes
    );
    // Clean up conflict_task so housekeeping test below has a clean slate.
    server
        .user_client()
        .update_task(
            &conflict_task,
            &UpdateTask {
                auto: Some(false),
                ..update_task_base("t3:admin".parse().unwrap(), reopened.task.version)
            },
        )
        .await
        .unwrap();

    // 4. Housekeeping: AnswerGoneAsker posts `decision` note with answer and reopens task!
    let gone_asker: AgentId = "antigravity:gone-asker-1".parse().unwrap();
    let gone_client = server.device_client(&mac_pro.token, Some(gone_asker.clone()));
    gone_client
        .register(&RegisterAgent {
            id: gone_asker.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("gone asker".into()),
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
    let ask_task = server
        .add_ready_task(&board, "Task awaiting gone asker")
        .await;
    let claimed = gone_client.task_action(&ask_task, "claim").await.unwrap();
    let ask = gone_client
        .create_ask(&CreateAsk {
            agent: gone_asker.clone(),
            board: board.clone(),
            task: Some(ask_task.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Which mode should we use?".to_owned(),
            options: vec!["Pull".into(), "Legacy".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    gone_client
        .update_task(
            &ask_task,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(gone_asker.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    // Asker ends before user answers.
    gone_client
        .set_state(
            &gone_asker,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    // User answers the ask.
    server
        .user_client()
        .answer(ask.ask.id, "Use Pull mode")
        .await
        .unwrap();

    let spawns_before = mac_pro.runner.spawns().len();
    server.advance(TimeDelta::minutes(1));
    hk_daemon.reconcile(server.now()).await.unwrap();

    assert_eq!(mac_pro.runner.spawns().len(), spawns_before);
    let hk_detail = server.user_client().task(&ask_task).await.unwrap();
    assert_eq!(hk_detail.task.status, TaskStatus::Open);
    assert_eq!(hk_detail.task.owner, None);
    assert!(
        hk_detail.notes.iter().any(|n| {
            n.kind == NoteKind::Decision
                && n.text.contains(&format!("ask #{}", ask.ask.id))
                && n.text.contains("Use Pull mode")
        }),
        "expected housekeeping decision note with answer: {:?}",
        hk_detail.notes
    );
    let hk_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(ask_task),
            kind: Some(RunKind::Housekeeping),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(hk_runs.len(), 1);
    assert_eq!(hk_runs[0].state, RunState::Succeeded);
    assert_eq!(hk_runs[0].runner, "deterministic");
}

#[tokio::test]
async fn housekeeping_answer_gone_asker_reopens_ownerless_blocked_task() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;

    let hk_node_dir = tempfile::tempdir().unwrap();
    let hk_project = hk_node_dir.path().join("repo");
    std::fs::create_dir_all(&hk_project).unwrap();
    let hk_token = server.create_device("hk-light");
    let mut hk_projects = BTreeMap::new();
    hk_projects.insert(REPO.to_owned(), hk_project);
    let hk_ctx = Ctx {
        home: Home::at(hk_node_dir.path().join("home")),
        device: "hk-light".parse().unwrap(),
        client: Client::new(&server.url, hk_token.clone(), None, None).unwrap(),
        config: Config {
            server: Some(server.url.clone()),
            device: Some("hk-light".parse().unwrap()),
            weight_units: Some(4),
            reserve_runs: Some(0),
            projects: hk_projects,
            dispatch_mode: DispatchMode::Pull,
            ..Config::default()
        },
        repo: RepoInfo::default(),
        known: None,
    };
    let hk_clock = server.clock.clone();
    let mut hk_daemon = Daemon::new(hk_ctx, NoopT3)
        .with_runner_registry(RunnerRegistry::new())
        .with_clock(Arc::new(move || hk_clock.now()));
    hk_daemon.send_heartbeat(server.now()).await.unwrap();

    let gone_asker: AgentId = "antigravity:gone-ownerless-1".parse().unwrap();
    let gone_client = server.device_client(&hk_token, Some(gone_asker.clone()));
    gone_client
        .register(&RegisterAgent {
            id: gone_asker.clone(),
            runtime: Runtime::Antigravity,
            device: "hk-light".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("gone ownerless asker".into()),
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

    // Create a blocked task with NO owner (status = blocked, owner = None).
    let ask_task = server
        .add_ready_task(&board, "Ownerless blocked task awaiting answer")
        .await;
    let initial = server.user_client().task(&ask_task).await.unwrap().task;
    let ask = gone_client
        .create_ask(&CreateAsk {
            agent: gone_asker.clone(),
            board: board.clone(),
            task: Some(ask_task.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Which target should we pick?".to_owned(),
            options: vec!["A".into(), "B".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    gone_client
        .update_task(
            &ask_task,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(gone_asker.clone(), initial.version)
            },
        )
        .await
        .unwrap();
    let blocked = server.user_client().task(&ask_task).await.unwrap().task;
    assert_eq!(blocked.status, TaskStatus::Blocked);
    assert_eq!(blocked.owner, None);
    assert!(blocked.blocked_reason.is_some());

    // Asker ends before the user answers.
    gone_client
        .set_state(
            &gone_asker,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    server
        .user_client()
        .answer(ask.ask.id, "Pick option A")
        .await
        .unwrap();

    server.advance(TimeDelta::minutes(1));
    hk_daemon.reconcile(server.now()).await.unwrap();

    let hk_detail = server.user_client().task(&ask_task).await.unwrap();
    assert_eq!(hk_detail.task.status, TaskStatus::Open);
    assert_eq!(hk_detail.task.owner, None);
    assert_eq!(hk_detail.task.blocked_reason, None);
    assert!(hk_detail.task.ready);
    assert!(
        hk_detail.notes.iter().any(|n| {
            n.kind == NoteKind::Decision
                && n.text.contains(&format!("ask #{}", ask.ask.id))
                && n.text.contains("Pick option A")
        }),
        "expected housekeeping decision note with answer: {:?}",
        hk_detail.notes
    );
    let hk_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(ask_task),
            kind: Some(RunKind::Housekeeping),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(hk_runs.len(), 1);
    assert_eq!(hk_runs[0].state, RunState::Succeeded);
    assert_eq!(hk_runs[0].runner, "deterministic");
}

#[tokio::test]
async fn fast_3m_failover_orphans_crashed_mac_pro_run_and_mac_air_recovers() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let task_id = server
        .add_ready_task(&board, "Critical failover task")
        .await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    // mac-pro claims the task and begins running.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 1);
    let pro_run_id = mac_pro
        .daemon
        .state
        .managed_runs
        .keys()
        .next()
        .unwrap()
        .clone();

    // While mac-pro holds the live lease, mac-air cannot double-claim the same task.
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert!(mac_air.runner.spawns().is_empty());

    // mac-pro crashes / closes lid (stops heartbeating). Advance clock past the 3m lease TTL!
    server.advance(TimeDelta::seconds(185));
    server.run_sweeper_once().await;

    let orphaned = server.user_client().get_run(&pro_run_id).await.unwrap();
    assert_eq!(
        orphaned.state,
        RunState::Orphaned,
        "sweeper must orphan unrenewed run after 3m"
    );
    assert!(
        orphaned.conflict_locks.is_empty(),
        "orphaned run must release conflict_locks"
    );

    // mac-air immediately pulls recovery for the same task!
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_air.runner.spawns().len(), 1);
    let air_run = mac_air
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .expect("mac-air claimed recovery run");
    assert_eq!(air_run.task_id.as_ref(), Some(&task_id));
    assert_ne!(air_run.run_id, pro_run_id);
}

#[tokio::test]
async fn sticky_wake_delivery_via_runner_send_and_ack() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let task_id = server
        .add_ready_task(&board, "Task that asks a question")
        .await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 1);

    let managed = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .clone();
    let agent_id = managed.agent_id.clone().expect("agent_id recorded on run");
    let worker_client = server.device_client(&mac_pro.token, Some(agent_id.clone()));

    // Spawned worker registers, claims task, and files an ask.
    worker_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker".into()),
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
    worker_client.task_action(&task_id, "claim").await.unwrap();
    let ask = worker_client
        .create_ask(&CreateAsk {
            agent: agent_id.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Should we enable caching?".to_owned(),
            options: vec!["Yes".into(), "No".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();

    // User answers the ask -> server enqueues sticky wake for mac-pro.
    server
        .user_client()
        .answer(ask.ask.id, "Yes, enable caching")
        .await
        .unwrap();
    let pending_before = server
        .device_client(&mac_pro.token, None)
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(pending_before.len(), 1);
    assert_eq!(pending_before[0].kind, "answered");

    // mac-pro polls sticky wakes, delivers via FakeRunner::send, and acks!
    let delivered = mac_pro
        .daemon
        .poll_sticky_wakes(server.now())
        .await
        .unwrap();
    assert_eq!(delivered, 1);

    let sends = mac_pro.runner.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].handle.native_id, managed.native_id.unwrap());
    assert!(
        sends[0].message.text.contains("Yes, enable caching"),
        "expected answer in steered text: {}",
        sends[0].message.text
    );
    assert_eq!(
        sends[0].message.mode,
        board::t3::SendMode::Auto,
        "answered sticky wake must use SendMode::Auto"
    );
    assert!(
        sends[0].message.digest.is_some(),
        "wake digest must be recorded for write-before-send"
    );

    // Sticky wake queue on server is now empty (acknowledged), and local unsure_sends is clear.
    let pending_after = server
        .device_client(&mac_pro.token, None)
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert!(pending_after.is_empty());
    assert!(mac_pro.daemon.state.unsure_wakes.is_empty());
}

#[tokio::test]
async fn thirty_second_lease_renewal_keeps_long_run_alive_and_completes_cleanly() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let _task_id = server.add_ready_task(&board, "Long running build").await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 1);

    let managed = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .clone();
    let run_id = managed.run_id.clone();
    let native_id = managed.native_id.clone().unwrap();
    let initial_exp = server
        .user_client()
        .get_run(&run_id)
        .await
        .unwrap()
        .lease_expires_at
        .expect("initial lease expiry");

    // Renew across seven 30-second heartbeat ticks (210s total, past the original 180s expiry)
    // while running the server sweeper on every tick: run must stay Running and never orphan!
    for _ in 0..7 {
        server.advance(TimeDelta::seconds(30));
        assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
        server.run_sweeper_once().await;
        let current = server.user_client().get_run(&run_id).await.unwrap();
        assert_eq!(current.state, RunState::Running);
    }
    let renewed = server.user_client().get_run(&run_id).await.unwrap();
    assert!(
        renewed.lease_expires_at.unwrap() > initial_exp + TimeDelta::seconds(180),
        "lease must advance across renewals: initial={initial_exp}, now={:?}",
        renewed.lease_expires_at
    );

    // Runner finishes its turn and returns Idle with `runs: Some(1)` (matching real T3Runner
    // and AcpRunner behavior!) -> next heartbeat transitions Run to Succeeded and frees capacity!
    mac_pro.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(mac_pro.project.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    server.advance(TimeDelta::seconds(30));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    let finished = server.user_client().get_run(&run_id).await.unwrap();
    assert_eq!(finished.state, RunState::Succeeded);
    assert!(mac_pro.daemon.state.managed_runs.is_empty());
    assert_eq!(mac_pro.daemon.db().free_units(12, 2).unwrap(), 10);
    let local = mac_pro
        .daemon
        .db()
        .get_local_run(run_id.as_str())
        .unwrap()
        .unwrap();
    assert_eq!(local.state, LocalRunState::Finished);
}

#[tokio::test]
async fn sticky_wake_timeout_prevents_duplicate_resend_and_acks_once_verified() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let task_id = server.add_ready_task(&board, "Task with slow wake").await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let managed = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .clone();
    let agent_id = managed.agent_id.clone().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(agent_id.clone()));
    worker_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker".into()),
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
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    let ask = worker_client
        .create_ask(&CreateAsk {
            agent: agent_id.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Proceed with rollout?".to_owned(),
            options: vec!["Yes".into(), "No".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(agent_id.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    // Worker goes Idle while task is Blocked -> renew_runs transitions Run to WaitingExternal
    // instead of completing it!
    mac_pro.runner.set_status(
        managed.native_id.as_deref().unwrap(),
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(mac_pro.project.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    server.advance(TimeDelta::seconds(30));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .get_run(&managed.run_id)
            .await
            .unwrap()
            .state,
        RunState::WaitingExternal
    );

    // User answers ask while send times out AFTER delivering the message to the runner.
    server
        .user_client()
        .answer(ask.ask.id, "Yes, proceed")
        .await
        .unwrap();
    mac_pro.runner.set_time_out_send(Some(true));

    // Poll 1: send times out, wake stays unacked in unsure_sends.
    assert_eq!(
        mac_pro
            .daemon
            .poll_sticky_wakes(server.now())
            .await
            .unwrap(),
        0
    );
    assert_eq!(mac_pro.runner.sends().len(), 1);
    assert!(!mac_pro.daemon.state.unsure_wakes.is_empty());

    // Poll 2 (3 seconds later): must NOT resend immediately while unsure!
    server.advance(TimeDelta::seconds(3));
    assert_eq!(
        mac_pro
            .daemon
            .poll_sticky_wakes(server.now())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        mac_pro.runner.sends().len(),
        1,
        "timed-out sticky wake must not be resent before unsure verification"
    );

    // Poll 3 (after SEND_CHECK_AFTER = 60s): verifies message arrived in runner events,
    // clears unsure_sends, and calls ack_wake without resending!
    server.advance(TimeDelta::seconds(65));
    assert_eq!(
        mac_pro
            .daemon
            .poll_sticky_wakes(server.now())
            .await
            .unwrap(),
        1
    );
    assert_eq!(mac_pro.runner.sends().len(), 1);
    assert!(mac_pro.daemon.state.unsure_wakes.is_empty());
    let remaining = server
        .device_client(&mac_pro.token, None)
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert!(remaining.is_empty());
}

#[tokio::test]
async fn expired_unconfirmed_sticky_wake_is_marked_exhausted_and_not_resent() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let task_id = server
        .add_ready_task(&board, "Task with unconfirmed expired wake")
        .await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let managed = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .unwrap()
        .clone();
    let native_id = managed.native_id.clone().unwrap();
    let agent_id = managed.agent_id.clone().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(agent_id.clone()));
    worker_client
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker".into()),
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
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    let ask = worker_client
        .create_ask(&CreateAsk {
            agent: agent_id.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Proceed with rollout?".to_owned(),
            options: vec!["Yes".into(), "No".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(agent_id.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    mac_pro.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(mac_pro.project.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    server.advance(TimeDelta::seconds(30));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .get_run(&managed.run_id)
            .await
            .unwrap()
            .state,
        RunState::WaitingExternal
    );

    // User answers ask while send times out without recording delivery, and the runner
    // reports busy so verification stays Waiting until WAKE_TTL elapses.
    server
        .user_client()
        .answer(ask.ask.id, "Yes, proceed")
        .await
        .unwrap();
    mac_pro.runner.set_time_out_send(Some(false));
    mac_pro.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::WaitingExternal,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(mac_pro.project.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    // Poll 1: send times out; sticky wake is recorded in unsure_wakes.
    assert_eq!(
        mac_pro
            .daemon
            .poll_sticky_wakes(server.now())
            .await
            .unwrap(),
        0
    );
    assert_eq!(mac_pro.runner.sends().len(), 1);
    assert!(!mac_pro.daemon.state.unsure_wakes.is_empty());

    // After SEND_CHECK_AFTER (still < WAKE_TTL), runner is busy so wake remains unconfirmed.
    server.advance(TimeDelta::seconds(65));
    mac_pro.daemon.flush(server.now()).await;
    assert_eq!(mac_pro.runner.sends().len(), 1);
    assert!(!mac_pro.daemon.state.unsure_wakes.is_empty());

    // Advance past WAKE_TTL: flush() must prune the expired sticky wake, record an
    // unsure_wake_expired Trail Rule drop, and mark the wake exhausted.
    server.advance(board::daemon::WAKE_TTL);
    mac_pro.daemon.flush(server.now()).await;
    assert!(
        mac_pro.daemon.state.unsure_wakes.is_empty(),
        "expired sticky wake must be pruned from unsure_wakes"
    );
    assert_eq!(mac_pro.runner.sends().len(), 1);

    // Even when the runner becomes idle and healthy while the server still lists the
    // unacked sticky wake for the live run, subsequent flushes and polls must NOT re-send it.
    mac_pro.runner.set_time_out_send(None);
    mac_pro.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(mac_pro.project.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    let pending = server
        .device_client(&mac_pro.token, None)
        .list_device_wakes(&"mac-pro".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(
        pending.len(),
        1,
        "expired unconfirmed wake remains unacked on server while run is live"
    );

    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.flush(server.now()).await;
    assert_eq!(
        mac_pro
            .daemon
            .poll_sticky_wakes(server.now())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        mac_pro.runner.sends().len(),
        1,
        "expired unconfirmed sticky wake must not be re-sent after pruning"
    );

    let drops_path = mac_pro._dir.path().join("home/state/daemon-drops.jsonl");
    let drops_raw = std::fs::read_to_string(&drops_path).expect("daemon-drops.jsonl exists");
    assert!(
        drops_raw.lines().any(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .is_some_and(|v| v["kind"] == "unsure_wake_expired")
        }),
        "expected unsure_wake_expired Trail Rule record in {drops_raw}"
    );
}

#[tokio::test]
async fn spawn_failure_marks_run_failed_releases_conflict_locks_and_lets_peer_claim() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;
    let task_id = server
        .add_ready_task(&board, "Retry after spawn failure")
        .await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    // mac-pro's runner fails to spawn.
    mac_pro.runner.set_fail_spawn(Some("binary missing"));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    // Server run must be marked Failed with conflict_locks released, and mac-pro's free_units restored!
    let runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs.len(),
        1,
        "single reconcile tick must stop after 1 spawn failure instead of tight-looping"
    );
    assert!(runs.iter().all(|r| r.state == RunState::Failed));
    assert!(runs.iter().all(|r| r.conflict_locks.is_empty()));
    assert_eq!(mac_pro.daemon.db().free_units(12, 2).unwrap(), 10);

    // Trail Rule drop was recorded on mac-pro.
    let drops_path = mac_pro._dir.path().join("home/state/daemon-drops.jsonl");
    let drops = std::fs::read_to_string(&drops_path).unwrap();
    assert!(drops.contains("pull_run_failed"), "{drops}");
    assert!(drops.contains("binary missing"), "{drops}");

    // mac-air immediately claims the task with zero delay!
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_air.runner.spawns().len(), 1);
    let air_run = mac_air
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .expect("mac-air claimed task after mac-pro spawn failure");
    assert_eq!(air_run.task_id.as_ref(), Some(&task_id));
}

#[tokio::test]
async fn deterministic_runner_marks_passed_draft_pr_ready_then_merges() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Draft PR on a passed task: tick 1 runs `gh pr ready` and defers (releasing the merge
    //    lock); tick 2 merges with --match-head-commit and finishes the task Done.
    let pr_url = format!("https://{REPO}/pull/101");
    let mut draft = open_pr(&pr_url, "head-draft1", MergeState::Waits, Checks::Passed);
    draft.draft = true;
    shared_gh.put(draft);
    let task_id = make_reviewed_task(
        &server,
        &board,
        "Draft PR merge test",
        &format!("review: pass. Verified.\n- check: cargo test => 0\npr: {pr_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        shared_gh.calls(),
        [format!("view {pr_url}"), format!("ready {pr_url}")]
    );
    assert_eq!(
        server
            .user_client()
            .task(&task_id)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Review
    );
    let active_merges = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Merge),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        active_merges.len() == 1
            && active_merges[0].state == RunState::WaitingExternal
            && active_merges[0].conflict_locks.is_empty(),
        "deferred draft-ready must park 1 waiting_external run with repo:<repo>:merge released: {active_merges:?}"
    );

    // Advance past PR_READ_EVERY so mac-pro retries the merge now that the PR is ready.
    server.advance(TimeDelta::minutes(3));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("merge {pr_url} head-draft1")),
        "expected merge after draft became ready: {:?}",
        shared_gh.calls()
    );
    let closed = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(closed.task.status, TaskStatus::Done);
    assert!(closed.evidence.iter().any(|e| e.value == pr_url));

    // 2. Conflicting draft PR: reopened with `review: void` without calling `ready`.
    let conflict_url = format!("https://{REPO}/pull/102");
    let mut conflict_draft = open_pr(
        &conflict_url,
        "head-draft-conf",
        MergeState::Conflict,
        Checks::Passed,
    );
    conflict_draft.draft = true;
    shared_gh.put(conflict_draft);
    let conflict_task = make_reviewed_task(
        &server,
        &board,
        "Conflicting draft PR test",
        &format!("review: pass. Verified.\npr: {conflict_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    server.advance(TimeDelta::minutes(3));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        !shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("ready {conflict_url}")),
        "conflicting draft PR must not be marked ready: {:?}",
        shared_gh.calls()
    );
    let reopened = server.user_client().task(&conflict_task).await.unwrap();
    assert_eq!(reopened.task.status, TaskStatus::Open);
    assert!(
        reopened
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Decision && n.text.starts_with("decision: review: void"))
    );
}

#[tokio::test]
async fn deterministic_runner_reopens_after_failed_checks_persistent_draft_and_waits_hold() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Failed checks hold for PR_HOLD_WAIT -> finding noted once, then pass voided & task opened.
    let pr1_url = format!("https://{REPO}/pull/201");
    shared_gh.put(open_pr(
        &pr1_url,
        "head-fail-1",
        MergeState::Clean,
        Checks::Failed(vec!["rust".into(), "docker".into()]),
    ));
    let t1 = make_reviewed_task(
        &server,
        &board,
        "Persistent red checks",
        &format!("review: pass. Verified.\npr: {pr1_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let mid = server.user_client().task(&t1).await.unwrap();
    assert_eq!(mid.task.status, TaskStatus::Review);
    assert_eq!(
        mid.notes
            .iter()
            .filter(|n| n.kind == NoteKind::Finding)
            .count(),
        1
    );

    server.advance(board::daemon::PR_HOLD_WAIT);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let reopened = server.user_client().task(&t1).await.unwrap();
    assert_eq!(reopened.task.status, TaskStatus::Open);
    assert!(reopened.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text.starts_with("decision: review: void")
            && n.text.contains("rust, docker")
    }));
    // Close t1 so it does not compete with subsequent tasks.
    server
        .user_client()
        .update_task(
            &t1,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), reopened.task.version)
            },
        )
        .await
        .unwrap();

    // 2. Persistent draft (gh pr ready fails) reopens after PR_HOLD_WAIT.
    let pr2_url = format!("https://{REPO}/pull/202");
    let mut draft = open_pr(
        &pr2_url,
        "head-draft-stuck",
        MergeState::Waits,
        Checks::Passed,
    );
    draft.draft = true;
    shared_gh.put(draft);
    shared_gh.ready_fails.store(true, Ordering::SeqCst);
    let t2 = make_reviewed_task(
        &server,
        &board,
        "Persistent draft PR",
        &format!("review: pass. Verified.\npr: {pr2_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    server.advance(TimeDelta::minutes(3));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server.user_client().task(&t2).await.unwrap().task.status,
        TaskStatus::Review
    );
    server.advance(board::daemon::PR_HOLD_WAIT);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let reopened2 = server.user_client().task(&t2).await.unwrap();
    assert_eq!(reopened2.task.status, TaskStatus::Open);
    assert!(reopened2.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text.starts_with("decision: review: void")
            && n.text.contains("draft")
    }));
    server
        .user_client()
        .update_task(
            &t2,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), reopened2.task.version)
            },
        )
        .await
        .unwrap();

    // 3. MergeState::Waits (generic hold after checks passed) reopens after PR_HOLD_WAIT.
    let pr3_url = format!("https://{REPO}/pull/203");
    shared_gh.put(open_pr(
        &pr3_url,
        "head-waits-1",
        MergeState::Waits,
        Checks::Passed,
    ));
    let t3 = make_reviewed_task(
        &server,
        &board,
        "Stuck MergeState::Waits PR",
        &format!("review: pass. Verified.\npr: {pr3_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    server.advance(TimeDelta::minutes(3));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server.user_client().task(&t3).await.unwrap().task.status,
        TaskStatus::Review
    );
    server.advance(board::daemon::PR_HOLD_WAIT);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let reopened3 = server.user_client().task(&t3).await.unwrap();
    assert_eq!(reopened3.task.status, TaskStatus::Open);
    assert!(reopened3.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text.starts_with("decision: review: void")
            && n.text.contains(&pr3_url)
    }));
}

#[tokio::test]
async fn deterministic_runner_wakes_user_for_required_review_and_resumes_on_answer() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 1).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // Task 1: human review missing -> wakes user with Action ask + blocks task;
    // answering "Approved — resume merge" returns the task to review.
    let pr1_url = format!("https://{REPO}/pull/210");
    let mut pr1 = open_pr(&pr1_url, "head-rev-1", MergeState::Waits, Checks::Passed);
    pr1.review_decision = ReviewDecision::ReviewRequired;
    shared_gh.put(pr1);
    let t1 = make_reviewed_task(
        &server,
        &board,
        "Needs human review approval",
        &format!("review: pass. Verified.\npr: {pr1_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // First read starts the hold timer without creating an ask.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server.user_client().task(&t1).await.unwrap().task.status,
        TaskStatus::Review
    );
    assert!(
        server
            .user_client()
            .asks(Some("open"), Some(&board), None)
            .await
            .unwrap()
            .is_empty()
    );

    // At PR_HOLD_WAIT: creates Action ask and moves task to blocked.
    server.advance(board::daemon::PR_HOLD_WAIT);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let blocked = server.user_client().task(&t1).await.unwrap();
    assert_eq!(blocked.task.status, TaskStatus::Blocked);
    let asks = server
        .user_client()
        .asks(Some("open"), Some(&board), None)
        .await
        .unwrap();
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0].task.as_ref(), Some(&t1));
    assert!(asks[0].question.contains("Reason: only-me"));
    assert!(
        blocked
            .task
            .blocked_reason
            .as_deref()
            .unwrap_or("")
            .contains(&format!("ask #{}", asks[0].id))
    );

    // User approves on GitHub and answers the ask -> housekeeping returns the task to review
    // while preserving the standing pass, then the next reconcile merges directly with ZERO
    // new LLM review judge spawns and closes the task Done!
    let mut pr1_approved = open_pr(&pr1_url, "head-rev-1", MergeState::Clean, Checks::Passed);
    pr1_approved.review_decision = ReviewDecision::Approved;
    shared_gh.put(pr1_approved);
    server
        .user_client()
        .answer(asks[0].id, "Approved — resume merge")
        .await
        .unwrap();
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let finished = server.user_client().task(&t1).await.unwrap();
    assert_eq!(
        finished.task.status,
        TaskStatus::Done,
        "resumed task must merge and finish Done without re-review: {finished:?}"
    );
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "must not spawn a new LLM review judge after human-review approval: {:?}",
        mac_pro.runner.spawns()
    );
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("merge {pr1_url} head-rev-1")),
        "expected merge after approval: {:?}",
        shared_gh.calls()
    );
    assert!(finished.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text.contains(&format!("ask #{}", asks[0].id))
            && n.text.contains("Approved — resume merge")
    }));

    // Task 2: answering "Reopen for a worker" voids the pass and sets the task open.
    let pr2_url = format!("https://{REPO}/pull/211");
    let mut pr2 = open_pr(&pr2_url, "head-rev-2", MergeState::Waits, Checks::Passed);
    pr2.review_decision = ReviewDecision::ReviewRequired;
    shared_gh.put(pr2);
    let t2 = make_reviewed_task(
        &server,
        &board,
        "Needs human review reopen",
        &format!("review: pass. Verified.\npr: {pr2_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    server.advance(TimeDelta::minutes(3));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    server.advance(board::daemon::PR_HOLD_WAIT);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let asks2 = server
        .user_client()
        .asks(Some("open"), Some(&board), None)
        .await
        .unwrap();
    assert_eq!(asks2.len(), 1);
    assert_eq!(asks2[0].task.as_ref(), Some(&t2));

    server
        .user_client()
        .answer(asks2[0].id, "Reopen for a worker")
        .await
        .unwrap();
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let reopened = server.user_client().task(&t2).await.unwrap();
    assert_eq!(reopened.task.status, TaskStatus::Open);
    assert!(reopened.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text.starts_with("decision: review: void")
            && n.text.contains(&format!("ask #{}", asks2[0].id))
    }));
    server
        .user_client()
        .update_task(
            &t2,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), reopened.task.version)
            },
        )
        .await
        .unwrap();

    // Task 3: an unowned blocked task with an answered dispatch:* ask cleanly moves to Open
    // via update_task (no 403 release), and an unrelated blocked_reason is never unblocked.
    let t3 = server
        .add_ready_task(&board, "Unowned dispatch ask reopen")
        .await;
    let t3_detail = server.user_client().task(&t3).await.unwrap();
    let dispatch_client =
        server.device_client(&mac_pro.token, Some("dispatch:mac-pro".parse().unwrap()));
    let ask3 = dispatch_client
        .create_ask(&CreateAsk {
            agent: "dispatch:mac-pro".parse().unwrap(),
            board: board.clone(),
            task: Some(t3.clone()),
            kind: board_proto::AskKind::Action,
            question: "Approve PR".to_owned(),
            options: vec!["Approved — resume merge".to_owned()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    server
        .user_client()
        .update_task(
            &t3,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!(
                    "waiting on ask #{}: required human review",
                    ask3.ask.id
                )),
                ..update_task_base("t3:admin".parse().unwrap(), t3_detail.task.version)
            },
        )
        .await
        .unwrap();
    server
        .user_client()
        .answer(ask3.ask.id, "Approved — resume merge")
        .await
        .unwrap();
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let t3_after = server.user_client().task(&t3).await.unwrap();
    assert_eq!(
        t3_after.task.status,
        TaskStatus::Open,
        "unowned blocked task must move to Open without 403 release: {t3_after:?}"
    );
    server
        .user_client()
        .update_task(
            &t3,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), t3_after.task.version)
            },
        )
        .await
        .unwrap();

    // Task 4: answered dispatch ask must NOT unblock a task whose blocked_reason is for a
    // different ask or has another open ask.
    let t4 = server
        .add_ready_task(&board, "Do not unblock unrelated ask")
        .await;
    let t4_detail = server.user_client().task(&t4).await.unwrap();
    let ask4a = dispatch_client
        .create_ask(&CreateAsk {
            agent: "dispatch:mac-pro".parse().unwrap(),
            board: board.clone(),
            task: Some(t4.clone()),
            kind: board_proto::AskKind::Action,
            question: "Old ask".to_owned(),
            options: vec!["Approved — resume merge".to_owned()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    let ask4b = dispatch_client
        .create_ask(&CreateAsk {
            agent: "dispatch:mac-pro".parse().unwrap(),
            board: board.clone(),
            task: Some(t4.clone()),
            kind: board_proto::AskKind::Action,
            question: "Newer open ask".to_owned(),
            options: vec!["Yes".to_owned()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    server
        .user_client()
        .update_task(
            &t4,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}: unrelated", ask4b.ask.id)),
                ..update_task_base("t3:admin".parse().unwrap(), t4_detail.task.version)
            },
        )
        .await
        .unwrap();
    server
        .user_client()
        .answer(ask4a.ask.id, "Approved — resume merge")
        .await
        .unwrap();
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let t4_after = server.user_client().task(&t4).await.unwrap();
    assert_eq!(
        t4_after.task.status,
        TaskStatus::Blocked,
        "answered old dispatch ask must not unblock task held by another ask"
    );
}

#[tokio::test]
async fn merge_hol_unclear_and_deferred_do_not_starve_other_merges() {
    let server = TestServer::start().await;
    let alpha = server.create_autopilot_board("alpha", 2).await;

    // Create a second autopilot board `beta` with its own repository so we verify
    // zero cross-board Head-of-Line blocking in a single reconcile tick.
    const BETA_REPO: &str = "github.com/org/beta";
    let user = server.user_client();
    let beta_board = user
        .create_board(&CreateBoard {
            slug: "beta".parse().unwrap(),
            title: "Board beta".to_owned(),
            goal: String::new(),
            repos: vec![BETA_REPO.to_owned()],
            autopilot: false,
            home_devices: Vec::new(),
            temporary: false,
        })
        .await
        .unwrap();
    user.update_board(
        &beta_board.slug,
        &UpdateBoard {
            autopilot: Some(true),
            parallel_tasks: Some(2),
            ..UpdateBoard::default()
        },
    )
    .await
    .unwrap();
    let beta = beta_board.slug;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. p1 unclear task on alpha (foreign PR outside alpha's repos -> MergeOutcome::Unclear).
    let unclear_task = make_reviewed_task(
        &server,
        &alpha,
        "Foreign PR unclear task",
        "review: pass. Verified.\npr: https://github.com/other/foreign/pull/37",
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    let u_detail = user.task(&unclear_task).await.unwrap();
    user.update_task(
        &unclear_task,
        &UpdateTask {
            priority: Some(Priority::P1),
            ..update_task_base("t3:admin".parse().unwrap(), u_detail.task.version)
        },
    )
    .await
    .unwrap();

    // 2. p1 failing-CI task on alpha (-> MergeOutcome::Deferred with "checks failed ...").
    let failing_pr = format!("https://{REPO}/pull/500");
    shared_gh.put(open_pr(
        &failing_pr,
        "head-red-500",
        MergeState::Waits,
        Checks::Failed(vec!["rust".into()]),
    ));
    let failing_task = make_reviewed_task(
        &server,
        &alpha,
        "Failing CI p1 task",
        &format!("review: pass. LGTM.\npr: {failing_pr}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    let f_detail = user.task(&failing_task).await.unwrap();
    user.update_task(
        &failing_task,
        &UpdateTask {
            priority: Some(Priority::P1),
            ..update_task_base("t3:admin".parse().unwrap(), f_detail.task.version)
        },
    )
    .await
    .unwrap();

    // 3. p2 clean ready PR on beta (scores BELOW both p1 tasks!).
    let ready_pr = format!("https://{BETA_REPO}/pull/42");
    shared_gh.put(open_pr(
        &ready_pr,
        "head-clean-42",
        MergeState::Clean,
        Checks::Passed,
    ));
    let ready_task = make_reviewed_task(
        &server,
        &beta,
        "Ready clean PR on beta",
        &format!("review: pass. Ship it.\npr: {ready_pr}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    let r_detail = user.task(&ready_task).await.unwrap();
    user.update_task(
        &ready_task,
        &UpdateTask {
            repo: Some(Some(BETA_REPO.to_owned())),
            ..update_task_base("t3:admin".parse().unwrap(), r_detail.task.version)
        },
    )
    .await
    .unwrap();

    // ONE single reconcile tick must process unclear_task, failing_task, AND merge ready_task!
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let ready_after = user.task(&ready_task).await.unwrap();
    assert_eq!(
        ready_after.task.status,
        TaskStatus::Done,
        "clean p2 PR on beta must merge in the very same tick despite p1 unclear/deferred tasks: {ready_after:?}"
    );
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("merge {ready_pr} head-clean-42")),
        "expected beta PR merge: {:?}",
        shared_gh.calls()
    );

    // unclear_task must complete as RunState::Succeeded with outcome status "unclear" (NEVER
    // Failed!) and post exactly ONE finding note.
    let unclear_runs = user
        .list_runs(&RunFilter {
            task: Some(unclear_task.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(unclear_runs.len(), 1, "{unclear_runs:?}");
    assert_eq!(unclear_runs[0].state, RunState::Succeeded);
    assert_eq!(
        unclear_runs[0]
            .outcome
            .as_ref()
            .and_then(|o| o.get("status"))
            .and_then(serde_json::Value::as_str),
        Some("unclear"),
        "{:?}",
        unclear_runs[0].outcome
    );
    let unclear_after = user.task(&unclear_task).await.unwrap();
    assert_eq!(unclear_after.task.status, TaskStatus::Review);
    let unclear_findings: Vec<_> = unclear_after
        .notes
        .iter()
        .filter(|n| n.kind == NoteKind::Finding && n.text.contains("unclear pr:"))
        .collect();
    assert_eq!(
        unclear_findings.len(),
        1,
        "expected exactly one finding note for unclear PR: {:?}",
        unclear_after.notes
    );

    // Reconcile again 30s later and run sweeper: NO repeat merge runs for unclear_task or
    // failing_task, NO duplicate finding note, NO Failed runs, NO spawn_fail signal!
    server.advance(TimeDelta::seconds(30));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    server.run_sweeper_once().await;

    let unclear_runs_after = user
        .list_runs(&RunFilter {
            task: Some(unclear_task.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        unclear_runs_after.len(),
        1,
        "unclear merge must stay suppressed with no retry loop: {unclear_runs_after:?}"
    );
    let failing_runs_after = user
        .list_runs(&RunFilter {
            task: Some(failing_task.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        failing_runs_after.len(),
        1,
        "checks-failed merge must stay in 300s cooldown at 30s: {failing_runs_after:?}"
    );
    let all_failed = user
        .list_runs(&RunFilter {
            state: Some(RunState::Failed),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        all_failed.is_empty(),
        "MergeOutcome::Unclear must never record Failed runs: {all_failed:?}"
    );

    // Posting a newer `review: pass` note with `pr: none` and finishing the active re-review
    // run re-offers unclear_task and finishes it!
    let reviewer_id: AgentId = "antigravity:reviewer-1-mac-pro".parse().unwrap();
    let reviewer_client = server.device_client(&mac_pro.token, Some(reviewer_id.clone()));
    reviewer_client
        .add_note(
            &unclear_task,
            &AddNote {
                agent: reviewer_id,
                kind: NoteKind::Decision,
                text: "review: pass. Corrected PR line.\npr: none".to_owned(),
            },
        )
        .await
        .unwrap();
    let dispatch_client =
        server.device_client(&mac_pro.token, Some("dispatch:mac-pro".parse().unwrap()));
    for run in user
        .list_runs(&RunFilter {
            task: Some(unclear_task.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.state.is_live())
    {
        dispatch_client
            .update_run(
                &run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
    }
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let unclear_done = user.task(&unclear_task).await.unwrap();
    assert_eq!(
        unclear_done.task.status,
        TaskStatus::Done,
        "newer review: pass note must re-offer and finish previously unclear task: {unclear_done:?}"
    );
}

#[tokio::test]
async fn pull_dispatch_runs_after_merge_review_judge_before_finishing_task() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let shared_gh = FakeGh::default();
    let pr_url = format!("https://{REPO}/pull/205");
    shared_gh.put(open_pr(
        &pr_url,
        "head-after1",
        MergeState::Clean,
        Checks::Passed,
    ));

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    let task_id = make_reviewed_task(
        &server,
        &board,
        "Deploy-checked feature",
        &format!(
            "review: pass. Feature code and unit tests pass.\ncheck: cargo test --workspace => 0\nafter merge: deploy/upgrade.sh --yes and verify /healthz\npr: {pr_url}"
        ),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // Tick 1: pull dispatch claims RunKind::Merge -> DeterministicRunner merges the PR,
    // does NOT finish the task, writes the Trail Rule handoff note, and releases the lock.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("merge {pr_url} head-after1")),
        "expected PR merge call: {:?}",
        shared_gh.calls()
    );
    let after_merge_detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(
        after_merge_detail.task.status,
        TaskStatus::Review,
        "task must stay in review until after-merge checks pass"
    );
    assert!(
        after_merge_detail.notes.iter().any(|n| {
            n.text
                .starts_with("note: merged; waiting for after-merge checks")
        }),
        "expected Trail Rule after-merge handoff note: {:?}",
        after_merge_detail.notes
    );

    // Tick 2 (or same reconcile loop): server now offers RunKind::Review ("after-merge ...")
    // and daemon spawns an LLM review judge with the AfterMerge brief.
    if mac_pro.runner.spawns().is_empty() {
        server.advance(TimeDelta::minutes(1));
        mac_pro.daemon.reconcile(server.now()).await.unwrap();
    }
    let spawns = mac_pro.runner.spawns();
    assert_eq!(
        spawns.len(),
        1,
        "expected one after-merge review spawn: {spawns:?}"
    );
    assert!(
        spawns[0].spec.title.starts_with("after-merge "),
        "unexpected title: {}",
        spawns[0].spec.title
    );
    assert!(
        spawns[0].spec.prompt.contains("## After-merge review")
            && spawns[0].spec.prompt.contains("deploy/upgrade.sh"),
        "expected AfterMerge brief: {}",
        spawns[0].spec.prompt
    );

    // Identify the spawned after-merge review run's agent id and have it post a clean
    // `review: pass` with post-merge check evidence (no `after merge:` lines).
    let active_reviews = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(active_reviews.len(), 1, "{active_reviews:?}");
    let after_run = &active_reviews[0];
    let after_agent = after_run.agent_id.clone().expect("review run has agent_id");

    let judge_client = Client::new(
        &server.url,
        mac_pro.token.clone(),
        Some(after_agent.clone()),
        None,
    )
    .unwrap();
    judge_client
        .register(&RegisterAgent {
            id: after_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Antigravity,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("main".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    judge_client
        .add_note(
            &task_id,
            &AddNote {
                agent: after_agent,
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Deployed and verified /healthz.\ncheck: deploy/upgrade.sh --yes {MERGE_COMMIT} => 0\npr: {pr_url}"
                ),
            },
        )
        .await
        .unwrap();
    server
        .user_client()
        .update_run(
            &after_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Tick 3: server offers RunKind::Merge again -> DeterministicRunner sees clean pass +
    // merged PR and finishes the task with BOTH pre-merge and post-merge check evidence!
    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let done_detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(done_detail.task.status, TaskStatus::Done);
    assert!(
        done_detail.evidence.iter().any(|e| e.value == pr_url),
        "expected PR evidence: {:?}",
        done_detail.evidence
    );
    assert!(
        done_detail
            .evidence
            .iter()
            .any(|e| e.value == "cargo test --workspace" && e.exit_code == Some(0)),
        "expected preserved pre-merge check evidence: {:?}",
        done_detail.evidence
    );
    assert!(
        done_detail.evidence.iter().any(|e| {
            e.value == format!("deploy/upgrade.sh --yes {MERGE_COMMIT}") && e.exit_code == Some(0)
        }),
        "expected post-merge check evidence: {:?}",
        done_detail.evidence
    );
}

#[tokio::test]
async fn pull_dispatch_after_merge_handles_pr_none_and_reopens_on_loop_bypass() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. `pr: none` task with `after merge:` checks -> writes handoff note (`pr: none`),
    //    runs after-merge judge, then finishes with both pre- and post-merge checks even
    //    if the after-merge pass omits the `pr:` line.
    let no_pr_task = make_reviewed_task(
        &server,
        &board,
        "Config-only post-merge check",
        "review: pass. Config verified.\ncheck: cargo check => 0\nafter merge: restart board watch on home device\npr: none",
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let mid = server.user_client().task(&no_pr_task).await.unwrap();
    assert_eq!(mid.task.status, TaskStatus::Review);
    assert!(
        mid.notes.iter().any(|n| {
            n.text
                .starts_with("note: merged; waiting for after-merge checks")
                && n.text.contains("pr: none")
        }),
        "expected pr: none handoff note: {:?}",
        mid.notes
    );
    if mac_pro.runner.spawns().is_empty() {
        server.advance(TimeDelta::minutes(1));
        mac_pro.daemon.reconcile(server.now()).await.unwrap();
    }
    assert_eq!(mac_pro.runner.spawns().len(), 1);
    let active = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(no_pr_task.clone()),
            kind: Some(RunKind::Review),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    let run1 = &active[0];
    let agent1 = run1.agent_id.clone().unwrap();
    let c1 = Client::new(
        &server.url,
        mac_pro.token.clone(),
        Some(agent1.clone()),
        None,
    )
    .unwrap();
    c1.register(&RegisterAgent {
        id: agent1.clone(),
        device: "mac-pro".parse().unwrap(),
        runtime: Runtime::Antigravity,
        role: AgentRole::Worker,
        repo: Some(REPO.to_owned()),
        branch: Some("main".to_owned()),
        cwd: None,
        title: None,
        forked_from: None,
        native_ids: BTreeMap::new(),

        parent_agent: None,
        wakeable: None,
    })
    .await
    .unwrap();
    c1.add_note(
        &no_pr_task,
        &AddNote {
            agent: agent1,
            kind: NoteKind::Decision,
            text: "review: pass. Restarted board watch.\ncheck: launchctl kickstart => 0"
                .to_owned(),
        },
    )
    .await
    .unwrap();
    server
        .user_client()
        .update_run(
            &run1.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let done = server.user_client().task(&no_pr_task).await.unwrap();
    assert_eq!(done.task.status, TaskStatus::Done);
    assert!(done.evidence.iter().any(|e| e.value == "cargo check"));
    assert!(
        done.evidence
            .iter()
            .any(|e| e.value == "launchctl kickstart")
    );

    // 2. Loop guard in pull dispatch: after PR #206 merged, if the after-merge judge still
    //    writes `after merge:` AND switches to `pr: none`, DeterministicRunner voids the
    //    pass, adds a finding, reopens the task, and releases the merge lock.
    let pr_url = format!("https://{REPO}/pull/206");
    shared_gh.put(open_pr(
        &pr_url,
        "head-loop1",
        MergeState::Clean,
        Checks::Passed,
    ));
    let loop_task = make_reviewed_task(
        &server,
        &board,
        "Loop guard pull-dispatch check",
        &format!(
            "review: pass. Code ok.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\npr: {pr_url}"
        ),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // Reconcile until the merge completes, the background `after-merge-deploy` fallback note
    // lands, and the fallback LLM `Review` judge is spawned (avoiding a race against `bg_merges`).
    for _ in 0..40 {
        server.advance(TimeDelta::minutes(1));
        mac_pro.daemon.reconcile(server.now()).await.unwrap();
        if mac_pro.runner.spawns().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let active2 = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(loop_task.clone()),
            kind: Some(RunKind::Review),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    let run2 = &active2[0];
    let agent2 = run2.agent_id.clone().unwrap();
    let c2 = Client::new(
        &server.url,
        mac_pro.token.clone(),
        Some(agent2.clone()),
        None,
    )
    .unwrap();
    c2.register(&RegisterAgent {
        id: agent2.clone(),
        device: "mac-pro".parse().unwrap(),
        runtime: Runtime::Antigravity,
        role: AgentRole::Worker,
        repo: Some(REPO.to_owned()),
        branch: Some("main".to_owned()),
        cwd: None,
        title: None,
        forked_from: None,
        native_ids: BTreeMap::new(),

        parent_agent: None,
        wakeable: None,
    })
    .await
    .unwrap();
    c2.add_note(
        &loop_task,
        &AddNote {
            agent: agent2,
            kind: NoteKind::Decision,
            // Attempts to bypass by switching `pr:` to `none` while leaving `after merge:`.
            text: "review: pass. Not deployed yet.\nafter merge: deploy/upgrade.sh --yes\npr: none"
                .to_owned(),
        },
    )
    .await
    .unwrap();
    server
        .user_client()
        .update_run(
            &run2.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let reopened = server.user_client().task(&loop_task).await.unwrap();
    assert_eq!(reopened.task.status, TaskStatus::Open);
    assert!(
        reopened
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Finding && n.text.contains("left post-merge checks unrun")),
        "{:?}",
        reopened.notes
    );
    assert!(
        reopened
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Decision && n.text.starts_with("decision: review: void")),
        "{:?}",
        reopened.notes
    );
    let active_merges = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(loop_task),
            kind: Some(RunKind::Merge),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(active_merges.is_empty(), "{active_merges:?}");
}

#[tokio::test]
async fn pull_dispatch_prepacks_worker_review_verdict_and_goal_with_static_prefix() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    server
        .user_client()
        .update_board(
            &board,
            &UpdateBoard {
                goal: Some("Zero-waste autopilot runtime.".to_owned()),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

    let shared_gh = FakeGh::default();
    let pr_url = format!("https://{REPO}/pull/77");
    shared_gh.put(PullRequest {
        url: pr_url.clone(),
        state: PrState::Open,
        draft: true,
        base_ref: "main".to_owned(),
        head_ref: "task/factory-2".to_owned(),
        head_oid: "cafebabe00112233".to_owned(),
        cross_repository: false,
        merge_commit: None,
        merge_state: MergeState::Clean,
        draft_mergeable: false,
        review_decision: ReviewDecision::None,
        checks: Checks::Passed,
        passed_checks: vec!["rust".to_owned(), "web".to_owned()],
        billing_refused_checks: Vec::new(),
    });

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 2, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Worker task: body, acceptance, and finding note must be pre-packed, without
    //    conditional Climbs/Revisits or `t3_thread_organize` on ACP runner.
    let worker_task = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            agent: "t3:admin".parse().unwrap(),
            title: "Optimize prepack pipeline".to_owned(),
            body: "Pre-pack task details for Turn 1 execution.".to_owned(),
            acceptance: "cargo test --workspace passes".to_owned(),
            priority: Priority::P1,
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
    let worker_agent: AgentId = "antigravity:seed-1".parse().unwrap();
    let seed_client = Client::new(
        &server.url,
        mac_pro.token.clone(),
        Some(worker_agent.clone()),
        None,
    )
    .unwrap();
    seed_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Antigravity,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("main".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    seed_client
        .add_note(
            &worker_task.id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Finding,
                text: "Preserve static-before-dynamic KV prefix".to_owned(),
            },
        )
        .await
        .unwrap();

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_pro.runner.spawns();
    assert_eq!(spawns.len(), 1, "{spawns:?}");
    let worker_prompt = &spawns[0].spec.prompt;
    assert!(
        worker_prompt.contains("Pre-pack task details for Turn 1 execution."),
        "{worker_prompt}"
    );
    assert!(
        worker_prompt.contains("Preserve static-before-dynamic KV prefix"),
        "{worker_prompt}"
    );
    assert!(
        !worker_prompt.contains("## Climbs")
            && !worker_prompt.contains("## Revisits")
            && !worker_prompt.contains("t3_thread_organize"),
        "non-climb/non-revisit ACP worker must omit conditional sections and t3 settle: {worker_prompt}"
    );
    let assign_idx = worker_prompt.find("## Assignment").unwrap();
    let prepack_idx = worker_prompt.find("<prepacked_board_data>").unwrap();
    assert!(assign_idx < prepack_idx);
    assert!(!worker_prompt[..assign_idx].contains(worker_task.id.as_str()));

    // Complete worker task and move a second task to `review` with PR #77 so Review judge runs.
    let active_runs = server
        .user_client()
        .list_runs(&RunFilter {
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    for run in active_runs {
        server
            .user_client()
            .update_run(
                &run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
    }
    let claimed_worker = seed_client
        .task_action(&worker_task.id, "claim")
        .await
        .unwrap();
    seed_client
        .done(
            &worker_task.id,
            &board_proto::DoneTask {
                agent: worker_agent.clone(),
                version: claimed_worker.version,
                evidence: vec![board_proto::NewEvidence {
                    kind: board_proto::EvidenceKind::Commit,
                    value: "abc1234".to_owned(),
                    exit_code: None,
                }],
                summary: Some("Shipped worker pre-packing.".to_owned()),
                take: false,
            },
        )
        .await
        .unwrap();

    // 2. Review task with PR metadata (`headRefOid`, `checks: passed`).
    let review_task = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            agent: "t3:admin".parse().unwrap(),
            title: "Verify PR prepack".to_owned(),
            body: "Check PR metadata in review brief.".to_owned(),
            acceptance: "CI passes on headRefOid".to_owned(),
            priority: Priority::P1,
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
    let claimed_review = seed_client
        .task_action(&review_task.id, "claim")
        .await
        .unwrap();
    let review_task = seed_client
        .update_task(
            &review_task.id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed_review.version)
            },
        )
        .await
        .unwrap();
    seed_client
        .add_note(
            &review_task.id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("parked in review; PR {pr_url}"),
            },
        )
        .await
        .unwrap();
    seed_client
        .set_state(
            &worker_agent,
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

    // 3. Pending p1 proposal so Verdict judge runs immediately (bypasses debounce).
    let proposal = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            agent: "t3:admin".parse().unwrap(),
            title: "Trim stale snapshots".to_owned(),
            body:
                "Proposal: drop volatile minute drift. Evidence: logs. Change: snapshot.rs. Size S."
                    .to_owned(),
            acceptance: "snapshot tests pass".to_owned(),
            priority: Priority::P1,
            blockers: Vec::new(),
            auto: Some(false),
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

    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_pro.runner.spawns();
    let review_spawn = spawns
        .iter()
        .find(|s| s.spec.metadata.get("kind").map(String::as_str) == Some("review"))
        .expect("review judge spawned");
    assert!(
        review_spawn
            .spec
            .prompt
            .contains("headRefOid: cafebabe00112233")
            && review_spawn.spec.prompt.contains("checks: passed")
            && review_spawn.spec.prompt.contains(&pr_url),
        "review judge brief must pre-pack gh.view PR metadata: {}",
        review_spawn.spec.prompt
    );
    assert!(!review_spawn.spec.prompt.contains("t3_thread_organize"));

    let verdict_spawn = spawns
        .iter()
        .find(|s| s.spec.metadata.get("kind").map(String::as_str) == Some("verdict"))
        .expect("verdict judge spawned");
    assert!(
        verdict_spawn
            .spec
            .prompt
            .contains("### Board goal\nZero-waste autopilot runtime.")
            && verdict_spawn.spec.prompt.contains(proposal.id.as_str()),
        "verdict judge brief must pre-pack board.goal: {}",
        verdict_spawn.spec.prompt
    );
    assert!(!verdict_spawn.spec.prompt.contains("t3_thread_organize"));

    // 4. Close review + proposal and finish active runs so Goal judge triggers and receives
    //    pre-packed board.goal, counts, and recently finished tasks.
    let active_runs = server
        .user_client()
        .list_runs(&RunFilter {
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    for run in active_runs {
        server
            .user_client()
            .update_run(
                &run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
    }
    server
        .user_client()
        .update_task(
            &review_task.id,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), review_task.version)
            },
        )
        .await
        .unwrap();
    server
        .user_client()
        .update_task(
            &proposal.id,
            &UpdateTask {
                status: Some(TaskStatus::Dropped),
                reason: Some("test cleanup".to_owned()),
                ..update_task_base("t3:admin".parse().unwrap(), proposal.version)
            },
        )
        .await
        .unwrap();

    server.advance(TimeDelta::minutes(1));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_pro.runner.spawns();
    let goal_spawn = spawns
        .iter()
        .find(|s| s.spec.metadata.get("kind").map(String::as_str) == Some("goal"))
        .expect("goal judge spawned");
    assert!(
        goal_spawn
            .spec
            .prompt
            .contains("### Board goal\nZero-waste autopilot runtime.")
            && goal_spawn.spec.prompt.contains(worker_task.id.as_str())
            && goal_spawn
                .spec
                .prompt
                .contains("Shipped worker pre-packing.")
            && goal_spawn
                .spec
                .prompt
                .contains("### Recently dropped tasks (14d")
            && goal_spawn.spec.prompt.contains(review_task.id.as_str()),
        "goal judge brief must pre-pack board.goal, recent done tasks, and recent dropped tasks: {}",
        goal_spawn.spec.prompt
    );
    assert!(!goal_spawn.spec.prompt.contains("t3_thread_organize"));
}

#[tokio::test]
async fn acp_pull_dispatch_preassigns_agent_id_before_spawn_for_call_one_rights() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 10, 0, None);

    // Seed a pending p1 proposal so pull dispatch claims a Verdict judge on the `acp` runner.
    let proposal = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            agent: "t3:admin".parse().unwrap(),
            title: "Proposal: verify ACP preassigned judge identity".to_owned(),
            body: "Proposal: ensure Call #1 works without explicit agent.".to_owned(),
            acceptance: String::new(),
            parent: None,
            blockers: vec![],
            priority: Priority::P1,
            auto: Some(false),
            not_before: None,
            claim: false,
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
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

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_pro.runner.spawns();
    let verdict_spawn = spawns
        .iter()
        .find(|s| s.spec.metadata.get("kind").map(String::as_str) == Some("verdict"))
        .expect("verdict judge spawned on acp runner");
    let expected_agent = format!("antigravity:{}", verdict_spawn.spec.run_id);
    assert_eq!(
        verdict_spawn
            .spec
            .metadata
            .get("agent_id")
            .map(String::as_str),
        Some(expected_agent.as_str()),
        "daemon must pre-assign antigravity:<run_id> into spec.metadata before spawn"
    );
    assert_eq!(
        verdict_spawn.handle.agent_id.as_ref().map(AgentId::as_str),
        Some(expected_agent.as_str())
    );

    // Server run is bound to the pre-assigned agent id, so Call #1 as that agent (auto-register
    // + task_update auto=true) succeeds with live managed judge rights and creates no duplicate
    // interactive run.
    let preassigned: AgentId = expected_agent.parse().unwrap();
    let judge_client = server.device_client(&mac_pro.token, Some(preassigned.clone()));
    judge_client
        .register(&RegisterAgent {
            id: preassigned.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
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
    judge_client
        .add_note(
            &proposal.id,
            &AddNote {
                agent: preassigned.clone(),
                kind: NoteKind::Decision,
                text: "verdict: accept, size S".to_owned(),
            },
        )
        .await
        .expect("pre-assigned ACP verdict judge must be able to record its verdict note");
    let accepted = judge_client
        .update_task(
            &proposal.id,
            &UpdateTask {
                auto: Some(true),
                ..update_task_base(preassigned.clone(), proposal.version)
            },
        )
        .await
        .expect("pre-assigned ACP verdict judge must hold judge rights on Call #1");
    assert!(accepted.auto);

    let runs_for_agent = server
        .user_client()
        .list_runs(&RunFilter {
            agent: Some(preassigned),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_for_agent.len(),
        1,
        "registering the pre-assigned agent must sync onto the managed run, not create an interactive duplicate: {runs_for_agent:#?}"
    );
    assert_eq!(runs_for_agent[0].origin, RunOrigin::Managed);
}

#[tokio::test]
async fn reconcile_marks_stale_local_runs_terminal_on_startup_and_server_orphan() {
    use board::local_db::LocalRunRecord;

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("ops", 2).await;
    let mut node = spawn_device_node(&server, "mac-air", 8, 1, None);
    node.daemon.send_heartbeat(server.now()).await.unwrap();

    let task = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            title: "Stale local_runs test task".to_owned(),
            body: String::new(),
            acceptance: String::new(),
            priority: Priority::P2,
            blockers: Vec::new(),
            parent: None,
            not_before: None,
            auto: Some(false),
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            claim: false,
            agent: "t3:admin".parse().unwrap(),
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let now = server.now();
    let device: DeviceName = "mac-air".parse().unwrap();

    // 1. Server run already terminal (`orphaned`) while local_runs is stuck in `running`
    //    (reproduces stale deterministic merge rows left behind on a runner).
    let srv_orphaned = server
        .user_client()
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Merge,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "deterministic".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(60),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("after-merge-deploy ops".to_owned()),
            attach_hint: None,
            cost_units: 1,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    server
        .user_client()
        .update_run(
            &srv_orphaned.id,
            &UpdateRun {
                state: Some(RunState::Orphaned),
                reason: Some("lease expired".to_owned()),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // 2. Server run still `running` on server, but local `deterministic` row has no in-process
    //    `bg_merges` handle after a daemon restart -> must close both local_runs and server run.
    let srv_live_det = server
        .user_client()
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Merge,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "deterministic".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("after-merge-deploy ops #2".to_owned()),
            attach_hint: None,
            cost_units: 1,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    // 3. Server run still `leased`, local `t3` row stuck in `intent` without `session_id`
    //    (reproduces a stuck review intent row left behind on a runner).
    let srv_intent = server
        .user_client()
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "t3".to_owned(),
            agent_id: None,
            state: Some(RunState::Leased),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("review stuck intent".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    // 4. Server run missing (404) while local `acp` row is stuck in `running` with dead pid.
    let missing_run_id = "run-000000000000000000000404";

    for rec in [
        LocalRunRecord {
            run_id: srv_orphaned.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "merge".to_owned(),
            runner: "deterministic".to_owned(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 1,
            pid: None,
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: srv_live_det.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "merge".to_owned(),
            runner: "deterministic".to_owned(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 1,
            pid: None,
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: srv_intent.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "review".to_owned(),
            runner: "t3".to_owned(),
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
        },
        LocalRunRecord {
            run_id: missing_run_id.to_owned(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "triage".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-dead".to_owned()),
            worktree_path: None,
            branch: None,
            cost_units: 1,
            pid: Some(999_999),
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
    ] {
        node.daemon.db().upsert_local_run(&rec).unwrap();
    }
    assert_eq!(node.daemon.db().list_active_local_runs().unwrap().len(), 4);

    // Startup/periodic reconcile clears all 4 stale local_runs rows cleanly.
    node.daemon.reconcile(server.now()).await.unwrap();

    assert!(
        node.daemon
            .db()
            .list_active_local_runs()
            .unwrap()
            .is_empty(),
        "expected 0 active local_runs after reconcile: {:?}",
        node.daemon.db().list_active_local_runs().unwrap()
    );
    for id in [
        srv_orphaned.id.as_str(),
        srv_live_det.id.as_str(),
        srv_intent.id.as_str(),
        missing_run_id,
    ] {
        let row = node.daemon.db().get_local_run(id).unwrap().unwrap();
        assert_eq!(
            row.state,
            LocalRunState::Orphaned,
            "expected {id} to be marked orphaned: {row:?}"
        );
        assert_eq!(row.pid, None, "pid should be cleared for {id}");
    }

    // Both locally dead runs whose server rows were still live were transitioned to `failed`.
    let live_det_after = server
        .user_client()
        .get_run(&srv_live_det.id)
        .await
        .unwrap();
    assert_eq!(live_det_after.state, RunState::Failed);
    let intent_after = server.user_client().get_run(&srv_intent.id).await.unwrap();
    assert_eq!(intent_after.state, RunState::Failed);

    // Trail Rule: every reconciled stale local_runs row wrote a drop record to daemon-drops.jsonl.
    let drops_path = node._dir.path().join("home/state/daemon-drops.jsonl");
    let drops_text = std::fs::read_to_string(&drops_path)
        .expect("reconcile_stale_local_runs must write Trail Rule records to daemon-drops.jsonl");
    let drop_entries: Vec<serde_json::Value> = drops_text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|v: &serde_json::Value| v["kind"] == "reconcile_stale_local_run")
        .collect();
    assert_eq!(
        drop_entries.len(),
        4,
        "expected 4 reconcile_stale_local_run Trail Rule entries: {drop_entries:?}"
    );
    for id in [
        srv_orphaned.id.as_str(),
        srv_live_det.id.as_str(),
        srv_intent.id.as_str(),
        missing_run_id,
    ] {
        assert!(
            drop_entries
                .iter()
                .any(|e| e["subject"]["run_id"].as_str() == Some(id)),
            "missing Trail Rule drop entry for {id}: {drop_entries:?}"
        );
    }
}

#[tokio::test]
async fn shared_pr_holds_merge_until_every_task_passes_same_head_and_holds_on_fail() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    let worker_id: AgentId = "antigravity:shared-worker".parse().unwrap();
    let reviewer_a: AgentId = "antigravity:shared-rev-a".parse().unwrap();
    let reviewer_b: AgentId = "antigravity:shared-rev-b".parse().unwrap();
    let dispatch_agent = AgentId::dispatch(&"mac-pro".parse().unwrap());
    let worker_client = server.device_client(&mac_pro.token, Some(worker_id.clone()));
    let rev_a_client = server.device_client(&mac_pro.token, Some(reviewer_a.clone()));
    let rev_b_client = server.device_client(&mac_pro.token, Some(reviewer_b.clone()));
    let dispatch_client = server.device_client(&mac_pro.token, Some(dispatch_agent.clone()));

    for (c, id, role) in [
        (&worker_client, &worker_id, AgentRole::Worker),
        (&rev_a_client, &reviewer_a, AgentRole::Worker),
        (&rev_b_client, &reviewer_b, AgentRole::Worker),
        (&dispatch_client, &dispatch_agent, AgentRole::Coordinator),
    ] {
        c.register(&RegisterAgent {
            id: id.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role,
            title: Some(id.to_string()),
            repo: Some(REPO.into()),
            branch: Some("task/shared".into()),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }
    dispatch_client
        .claim_coordinator(
            &board,
            &board_proto::ClaimCoordinator {
                device: "mac-pro".parse().unwrap(),
                agent: Some(dispatch_agent.clone()),
            },
        )
        .await
        .unwrap();

    let shared_pr = format!("https://{REPO}/pull/58");
    let head_1 = "0931f5f1234567890abcdef1234567890abcdef1";
    let head_2 = "deadbeef1234567890abcdef1234567890abcdef";
    let mut pr58 = open_pr(&shared_pr, head_1, MergeState::Clean, Checks::Passed);
    pr58.draft = true;
    shared_gh.put(pr58);

    // Park two tasks sharing PR #58.
    let task_a = server.add_ready_task(&board, "Shared PR task A").await;
    let task_b = server.add_ready_task(&board, "Shared PR task B").await;
    for tid in [&task_a, &task_b] {
        let claimed = worker_client.task_action(tid, "claim").await.unwrap();
        worker_client
            .add_note(
                tid,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Note,
                    text: format!(
                        "Opened {shared_pr} (head {head_1}) covering both {task_a} and {task_b}."
                    ),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                tid,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_task_base(worker_id.clone(), claimed.version)
                },
            )
            .await
            .unwrap();
    }
    worker_client
        .set_state(
            &worker_id,
            &AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Task A passes on head_1; Task B has NO verdict yet.
    let rev_a_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_a.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(reviewer_a.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_a}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    rev_a_client
        .add_note(
            &task_a,
            &AddNote {
                agent: reviewer_a.clone(),
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Task A looks good.\ncheck: cargo test => 0\nhead: {head_1}\npr: {shared_pr}"
                ),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_a_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // 1. Pass on task A does NOT mark draft ready or merge while task B has no verdict.
    //    (Pre-create a running review run for task B on tick 2; on tick 1 task B has no verdict.)
    let runner = board::deterministic_runner::DeterministicRunner::new();
    let board_info = server.user_client().board(&board).await.unwrap();
    let mut merges = BTreeMap::new();
    let project_for = |_: &board_proto::Task| mac_pro._dir.path().to_path_buf();

    let out_no_verdict = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_no_verdict,
            board::deterministic_runner::MergeOutcome::Deferred { ref reason, .. }
                if reason.contains(task_b.as_str()) && reason.contains("no review: pass yet")
        ),
        "expected merge held waiting on {task_b}, got {out_no_verdict:?}"
    );
    assert!(
        !shared_gh
            .calls()
            .iter()
            .any(|c| c.starts_with("merge ") || c.starts_with("ready ")),
        "must not ready or merge shared PR while sibling has no verdict: {:?}",
        shared_gh.calls()
    );

    // Repeating the same check writes NO duplicate Trail Rule hold note ("Once per cause").
    let _ = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    let detail_a = server.user_client().task(&task_a).await.unwrap();
    assert_eq!(detail_a.task.status, TaskStatus::Review);
    let hold_notes: Vec<_> = detail_a
        .notes
        .iter()
        .filter(|n| n.text.starts_with("note: merge held for shared PR"))
        .collect();
    assert_eq!(
        hold_notes.len(),
        1,
        "expected exactly 1 deduplicated hold note: {hold_notes:?}"
    );
    assert!(hold_notes[0].text.contains(task_b.as_str()));

    // 2. While task B has a running review judge, merge is STILL held and note names it.
    let rev_b_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_b.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(reviewer_b.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_b}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    let out_running_judge = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_running_judge,
            board::deterministic_runner::MergeOutcome::Deferred { ref reason, .. }
                if reason.contains(task_b.as_str()) && reason.contains("review judge running")
        ),
        "expected merge held while {task_b}'s review judge runs, got {out_running_judge:?}"
    );

    // 3. Task B fails review and is reopened (`open`): merge is STILL held, task A stays in
    //    review, and a Trail Rule note names task B and its fail verdict.
    rev_b_client
        .add_note(
            &task_b,
            &AddNote {
                agent: reviewer_b.clone(),
                kind: NoteKind::Decision,
                text: "review: fail. Two defects in PR #58.".to_owned(),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .task_action(&task_b, "release")
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_b_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Make PR ready (not draft) to prove it still won't merge on fail.
    shared_gh.put(open_pr(
        &shared_pr,
        head_1,
        MergeState::Clean,
        Checks::Passed,
    ));
    let out_failed = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_failed,
            board::deterministic_runner::MergeOutcome::Deferred { ref reason, .. }
                if reason.contains(task_b.as_str()) && reason.contains("review: fail")
        ),
        "expected merge held on {task_b} fail, got {out_failed:?}"
    );
    assert!(
        !shared_gh.calls().iter().any(|c| c.starts_with("merge ")),
        "must not merge shared PR after sibling fail: {:?}",
        shared_gh.calls()
    );
    let detail_a = server.user_client().task(&task_a).await.unwrap();
    assert_eq!(detail_a.task.status, TaskStatus::Review);
    assert!(
        detail_a
            .notes
            .iter()
            .any(|n| n.text.starts_with("note: merge held for shared PR")
                && n.text.contains(task_b.as_str())
                && n.text.contains("review: fail")),
        "expected Trail Rule hold note naming {task_b} fail: {:?}",
        detail_a.notes
    );

    // 4. An unrelated task with its own PR merges immediately on its pass as before.
    let solo_pr = format!("https://{REPO}/pull/59");
    shared_gh.put(open_pr(
        &solo_pr,
        "1234567890abcdef1234567890abcdef12345678",
        MergeState::Clean,
        Checks::Passed,
    ));
    let solo_task = make_reviewed_task(
        &server,
        &board,
        "Solo PR task",
        &format!("review: pass. Clean.\ncheck: cargo test => 0\npr: {solo_pr}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    let out_solo = runner
        .execute_merge(
            &board_info,
            &solo_task,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_solo,
            board::deterministic_runner::MergeOutcome::MergedAndDone { pr_url: Some(ref u), .. }
                if u == &solo_pr
        ),
        "solo PR must merge as before, got {out_solo:?}"
    );
    assert_eq!(
        server
            .user_client()
            .task(&solo_task)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Done
    );

    // 5. Worker fixes task B on new head_2, parks task B in review, and task B passes on
    //    head_2 while task A still only has a pass on head_1 -> merge stays held due to head mismatch!
    let claimed_b = worker_client.task_action(&task_b, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_b,
            &AddNote {
                agent: worker_id.clone(),
                kind: NoteKind::Note,
                text: format!("Pushed fix {head_2} to {shared_pr}."),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_b,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_id.clone(), claimed_b.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_id,
            &AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    shared_gh.put(open_pr(
        &shared_pr,
        head_2,
        MergeState::Clean,
        Checks::Passed,
    ));

    let rev_b_run2 = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_b.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(reviewer_b.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_b} round 2")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    rev_b_client
        .add_note(
            &task_b,
            &AddNote {
                agent: reviewer_b.clone(),
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Fixed on new head.\ncheck: cargo test => 0\nhead: {head_2}\npr: {shared_pr}"
                ),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_b_run2.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    let out_head_mismatch = runner
        .execute_merge(
            &board_info,
            &task_b,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_head_mismatch,
            board::deterministic_runner::MergeOutcome::Deferred { ref reason, .. }
                if reason.contains(task_a.as_str()) && reason.contains("differs from")
        ),
        "expected head mismatch hold naming {task_a}, got {out_head_mismatch:?}"
    );
    assert!(
        !shared_gh
            .calls()
            .iter()
            .any(|c| c.starts_with(&format!("merge {shared_pr}"))),
        "must not merge when task A passed on head_1 and task B passed on head_2"
    );

    // 6. Task A now passes on head_2 too -> shared PR merges ONCE and both tasks close Done!
    rev_a_client
        .add_note(
            &task_a,
            &AddNote {
                agent: reviewer_a.clone(),
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Re-verified on new head.\ncheck: cargo test => 0\nhead: {head_2}\npr: {shared_pr}"
                ),
            },
        )
        .await
        .unwrap();

    let out_merge_b = runner
        .execute_merge(
            &board_info,
            &task_b,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_merge_b,
            board::deterministic_runner::MergeOutcome::MergedAndDone { pr_url: Some(ref u), .. }
                if u == &shared_pr
        ),
        "expected {task_b} to merge shared PR once both passed same head, got {out_merge_b:?}"
    );
    let merge_calls: Vec<_> = shared_gh
        .calls()
        .into_iter()
        .filter(|c| *c == format!("merge {shared_pr} {head_2}"))
        .collect();
    assert_eq!(merge_calls.len(), 1);

    let out_close_a = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out_close_a,
            board::deterministic_runner::MergeOutcome::MergedAndDone { pr_url: Some(ref u), .. }
                if u == &shared_pr
        ),
        "expected {task_a} to close Done after shared PR merged, got {out_close_a:?}"
    );
    assert_eq!(
        server
            .user_client()
            .task(&task_a)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Done
    );
    assert_eq!(
        server
            .user_client()
            .task(&task_b)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Done
    );
}

#[tokio::test]
async fn shared_pr_merges_when_blocked_or_no_commit_open_task_cites_pr_in_yield_note() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon = mac_pro.daemon.with_upgrade_conf(true);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    let worker_a: AgentId = "antigravity:worker-504".parse().unwrap();
    let worker_b: AgentId = "antigravity:worker-502".parse().unwrap();
    let worker_c: AgentId = "antigravity:worker-514".parse().unwrap();
    let reviewer_a: AgentId = "antigravity:rev-504".parse().unwrap();
    let dispatch_agent = AgentId::dispatch(&"mac-pro".parse().unwrap());

    let worker_a_client = server.device_client(&mac_pro.token, Some(worker_a.clone()));
    let worker_b_client = server.device_client(&mac_pro.token, Some(worker_b.clone()));
    let worker_c_client = server.device_client(&mac_pro.token, Some(worker_c.clone()));
    let rev_a_client = server.device_client(&mac_pro.token, Some(reviewer_a.clone()));
    let dispatch_client = server.device_client(&mac_pro.token, Some(dispatch_agent.clone()));

    for (c, id, role) in [
        (&worker_a_client, &worker_a, AgentRole::Worker),
        (&worker_b_client, &worker_b, AgentRole::Worker),
        (&worker_c_client, &worker_c, AgentRole::Worker),
        (&rev_a_client, &reviewer_a, AgentRole::Worker),
        (&dispatch_client, &dispatch_agent, AgentRole::Coordinator),
    ] {
        c.register(&RegisterAgent {
            id: id.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role,
            title: Some(id.to_string()),
            repo: Some(REPO.into()),
            branch: Some("task/vps-504".into()),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    }
    dispatch_client
        .claim_coordinator(
            &board,
            &board_proto::ClaimCoordinator {
                device: "mac-pro".parse().unwrap(),
                agent: Some(dispatch_agent.clone()),
            },
        )
        .await
        .unwrap();

    let pr_url = format!("https://{REPO}/pull/321");
    let head = "0e2ceedadc31888e2e839a699987eddaf6385dd6";
    shared_gh.put(open_pr(&pr_url, head, MergeState::Clean, Checks::Passed));

    // Task A (vps-504-style): opened PR #321, parked in review, received review: pass.
    let task_a = server.add_ready_task(&board, "Vault Agent window").await;
    let claimed_a = worker_a_client.task_action(&task_a, "claim").await.unwrap();
    worker_a_client
        .add_note(
            &task_a,
            &AddNote {
                agent: worker_a.clone(),
                kind: NoteKind::Note,
                text: format!("Opened {pr_url} (head {head})."),
            },
        )
        .await
        .unwrap();
    worker_a_client
        .update_task(
            &task_a,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_a.clone(), claimed_a.version)
            },
        )
        .await
        .unwrap();
    worker_a_client
        .set_state(
            &worker_a,
            &AgentStateUpdate {
                state: AgentState::Idle,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let rev_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_a.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(reviewer_a.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_a}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    rev_a_client
        .add_note(
            &task_a,
            &AddNote {
                agent: reviewer_a.clone(),
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Clean.\ncheck: cargo test => 0\nhead: {head}\npr: {pr_url}"
                ),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Task B (vps-502-style): claimed, yielded without commits, returned to open with
    // blockers: [task_a], citing task_a's PR #321 URL and head SHA 0e2ceeda in its yield note.
    let task_b = server
        .add_ready_task(&board, "Downstream task blocked on A")
        .await;
    let claimed_b = worker_b_client.task_action(&task_b, "claim").await.unwrap();
    worker_b_client
        .add_note(
            &task_b,
            &AddNote {
                agent: worker_b.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "Yielding to {task_a} (PR #321, {pr_url}, currently in review, head 0e2ceeda)."
                ),
            },
        )
        .await
        .unwrap();
    worker_b_client
        .update_task(
            &task_b,
            &UpdateTask {
                status: Some(TaskStatus::Open),
                blockers: Some(vec![task_a.clone()]),
                ..update_task_base(worker_b.clone(), claimed_b.version)
            },
        )
        .await
        .unwrap();
    dispatch_client
        .add_note(
            &task_b,
            &AddNote {
                agent: dispatch_agent.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "removed empty worker worktree and deleted local branch task/{task_b} (worker stopped without commits)"
                ),
            },
        )
        .await
        .unwrap();

    // Task C (vps-514-style without blockers): claimed, yielded without commits, returned to
    // open citing PR #321 and short SHA 0e2ceeda in its yield note.
    let task_c = server
        .add_ready_task(&board, "Unblocked yield task citing A")
        .await;
    let claimed_c = worker_c_client.task_action(&task_c, "claim").await.unwrap();
    worker_c_client
        .add_note(
            &task_c,
            &AddNote {
                agent: worker_c.clone(),
                kind: NoteKind::Note,
                text: format!(
                    "Yielding to {task_a} (PR #321, {pr_url}, currently in review, head 0e2ceeda) due to lease overlap."
                ),
            },
        )
        .await
        .unwrap();
    worker_c_client
        .update_task(
            &task_c,
            &UpdateTask {
                status: Some(TaskStatus::Open),
                ..update_task_base(worker_c.clone(), claimed_c.version)
            },
        )
        .await
        .unwrap();

    // Executing merge for Task A must succeed immediately without holding for Task B or Task C.
    let runner = board::deterministic_runner::DeterministicRunner::new();
    let board_info = server.user_client().board(&board).await.unwrap();
    let mut merges = BTreeMap::new();
    let project_for = |_: &board_proto::Task| mac_pro._dir.path().to_path_buf();

    let out = runner
        .execute_merge(
            &board_info,
            &task_a,
            &dispatch_agent,
            &dispatch_client,
            &shared_gh,
            project_for,
            &mut merges,
            server.now(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            out,
            board::deterministic_runner::MergeOutcome::MergedAndDone { pr_url: Some(ref u), .. }
                if u == &pr_url
        ),
        "expected {task_a} to merge despite blocked/no-commit yield notes on {task_b}/{task_c}, got {out:?}"
    );
    let merge_calls: Vec<_> = shared_gh
        .calls()
        .into_iter()
        .filter(|c| *c == format!("merge {pr_url} {head}"))
        .collect();
    assert_eq!(merge_calls.len(), 1);

    let detail_a = server.user_client().task(&task_a).await.unwrap();
    assert_eq!(detail_a.task.status, TaskStatus::Done);
    assert!(
        !detail_a
            .notes
            .iter()
            .any(|n| n.text.starts_with("note: merge held for shared PR")),
        "expected no shared-PR hold note on {task_a}: {:?}",
        detail_a.notes
    );
}

#[tokio::test]
async fn pull_review_fast_spawn_failure_backs_off_across_ticks_clears_on_update_and_lets_peer_claim()
 {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 2, None);
    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    // Helper: create a task parked in `review` with an ended owner and PR note so `is_review_ready` is true.
    let worker_agent: AgentId = "claude:worker-818".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/review-818".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let make_review_ready_task = |title: &str, pr_num: u32| {
        let server = &server;
        let board = board.clone();
        let worker_agent = worker_agent.clone();
        let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
        let title = title.to_owned();
        async move {
            let task_id = server.add_ready_task(&board, &title).await;
            let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
            worker_client
                .add_note(
                    &task_id,
                    &AddNote {
                        agent: worker_agent.clone(),
                        kind: NoteKind::Note,
                        text: format!("pr: https://{REPO}/pull/{pr_num}"),
                    },
                )
                .await
                .unwrap();
            worker_client
                .update_task(
                    &task_id,
                    &UpdateTask {
                        status: Some(TaskStatus::Review),
                        ..update_task_base(worker_agent, claimed.version)
                    },
                )
                .await
                .unwrap();
            task_id
        }
    };

    let rev_peer =
        make_review_ready_task("Review handed to peer after local spawn fail", 8181).await;
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // 1. mac-pro fails to spawn the Review run -> 1 failed run, then repeated 3s reconcile ticks
    //    do NOT tight-loop re-claiming it.
    mac_pro.runner.set_fail_spawn(Some(
        "Unknown option thought_level; supported options: none.",
    ));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs_after_1 = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(rev_peer.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_after_1.len(), 1);
    assert_eq!(runs_after_1[0].state, RunState::Failed);

    for step in [3, 6, 10, 10] {
        server.advance(TimeDelta::seconds(step));
        mac_pro.daemon.reconcile(server.now()).await.unwrap();
    }
    let runs_during_backoff = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(rev_peer.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_during_backoff.len(),
        1,
        "mac-pro must back off instead of re-claiming every tick during 30s window"
    );

    // 2. Alternate eligible device mac-air is NOT blocked by mac-pro's local failure and claims
    //    the Review immediately!
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_air.runner.spawns().len(), 1);
    let air_run = mac_air
        .daemon
        .state
        .managed_runs
        .values()
        .next()
        .expect("mac-air must claim rev_peer immediately despite mac-pro spawn_backoff");
    assert_eq!(air_run.task_id.as_ref(), Some(&rev_peer));
    assert_eq!(air_run.kind, RunKind::Review);

    // 3. Second review task on mac-pro alone: verify expiry (30s -> 60s) and early clear on task update.
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/review-818-b".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    let rev_retry =
        make_review_ready_task("Review retries after expiry and task update", 8182).await;
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Fail #1 -> 30s backoff.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .list_runs(&RunFilter {
                task: Some(rev_retry.clone()),
                kind: Some(RunKind::Review),
                ..RunFilter::default()
            })
            .await
            .unwrap()
            .len(),
        1
    );

    // Advance 30s -> expiry allows fail #2 -> 60s backoff.
    server.advance(TimeDelta::seconds(30));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .list_runs(&RunFilter {
                task: Some(rev_retry.clone()),
                kind: Some(RunKind::Review),
                ..RunFilter::default()
            })
            .await
            .unwrap()
            .len(),
        2
    );

    // Still backed off at +35s inside 60s window!
    server.advance(TimeDelta::seconds(35));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .list_runs(&RunFilter {
                task: Some(rev_retry.clone()),
                kind: Some(RunKind::Review),
                ..RunFilter::default()
            })
            .await
            .unwrap()
            .len(),
        2,
        "2nd fast spawn failure must enforce 60s backoff (still held at +35s)"
    );

    // Fix spawn on mac-pro and post a task update note (then worker ends its turn) ->
    // backoff clears immediately!
    mac_pro.runner.set_fail_spawn(None);
    worker_client
        .add_note(
            &rev_retry,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: "updated PR branch after runner fix".to_owned(),
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let pro_active = mac_pro
        .daemon
        .state
        .managed_runs
        .values()
        .find(|r| r.task_id.as_ref() == Some(&rev_retry))
        .expect("task update note must clear backoff immediately so mac-pro claims rev_retry");
    assert_eq!(pro_active.kind, RunKind::Review);
}

#[tokio::test]
async fn pending_ci_merge_polls_coalesce_into_single_waiting_external_run_and_merge_on_pass_or_sha_change()
 {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("coalesce", 2).await;
    let user = server.user_client();

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();
    let mut mac_air = spawn_device_node(&server, "mac-air", 12, 1, Some(shared_gh.clone()));
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Task 1 PR starts with pending CI on sha-aaa.
    let pr1 = format!("https://{REPO}/pull/77");
    shared_gh.put(open_pr(
        &pr1,
        "sha-aaa111111111",
        MergeState::Waits,
        Checks::Pending,
    ));
    let task1 = make_reviewed_task(
        &server,
        &board,
        "Pending CI coalesced merge",
        &format!("review: pass. LGTM.\npr: {pr1}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // Poll #1 on mac-pro -> creates ONE merge run and parks it in `waiting_external`.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs1 = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs1.len(), 1, "expected 1 merge run: {runs1:?}");
    let run_id = runs1[0].id.clone();
    assert_eq!(runs1[0].state, RunState::WaitingExternal);
    assert!(
        runs1[0].conflict_locks.is_empty(),
        "waiting_external merge must release repo:<repo>:merge lock: {:?}",
        runs1[0]
    );
    let out1 = runs1[0].outcome.as_ref().expect("outcome recorded");
    assert_eq!(out1["status"], "deferred");
    assert_eq!(out1["reason"], "checks still pending");
    assert_eq!(out1["pr_head_sha"], "sha-aaa111111111");
    assert_eq!(out1["poll_count"], 1);
    let first_deferred_at = out1["first_deferred_at"]
        .as_str()
        .expect("first_deferred_at")
        .to_owned();

    // Simulate a daemon restart leaving a stale `local_runs` row while the server run is
    // legitimately parked in `waiting_external`: `reconcile_stale_local_runs` must clear the
    // local row without failing the parked server run!
    let _ = mac_pro.daemon.db().update_local_run_state(
        run_id.as_str(),
        board::local_db::LocalRunState::Running,
        None,
        server.now(),
    );
    let reconciled = mac_pro
        .daemon
        .reconcile_stale_local_runs(server.now())
        .await;
    assert_eq!(reconciled, 1, "stale local_runs row should be reconciled");
    let run_after_restart = user.get_run(&run_id).await.unwrap();
    assert_eq!(
        run_after_restart.state,
        RunState::WaitingExternal,
        "reconcile_stale_local_runs must NOT fail a parked waiting_external merge run: {run_after_restart:?}"
    );

    // Sibling PR on the SAME repo merges immediately while task1 is parked waiting on CI!
    let pr2 = format!("https://{REPO}/pull/78");
    shared_gh.put(open_pr(
        &pr2,
        "sha-clean-78",
        MergeState::Clean,
        Checks::Passed,
    ));
    let task2 = make_reviewed_task(
        &server,
        &board,
        "Sibling PR ready immediately",
        &format!("review: pass. Ship it.\npr: {pr2}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.task(&task2).await.unwrap().task.status,
        TaskStatus::Done,
        "sibling PR on same repo must merge while task1 is waiting_external"
    );

    // 2. Repeated pending polls (60s -> 180s -> 300s) across devices reuse the EXACT SAME run row!
    server.advance(TimeDelta::seconds(59));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let runs_59 = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_59.len(), 1);
    assert_eq!(
        runs_59[0].outcome.as_ref().unwrap()["poll_count"],
        1,
        "unexpected re-poll before 60s: run={:?}",
        runs_59[0]
    );

    // At +60s, mac-air re-claims the SAME run_id (cross-device!) -> poll_count=2.
    server.advance(TimeDelta::seconds(1));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let runs_60 = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_60.len(),
        1,
        "must NOT create a 2nd run row: {runs_60:?}"
    );
    assert_eq!(runs_60[0].id, run_id);
    assert_eq!(runs_60[0].state, RunState::WaitingExternal);
    assert_eq!(runs_60[0].device.as_str(), "mac-air");
    assert_eq!(runs_60[0].outcome.as_ref().unwrap()["poll_count"], 2);
    assert_eq!(
        runs_60[0].outcome.as_ref().unwrap()["first_deferred_at"],
        first_deferred_at
    );

    // At +180s, mac-pro re-claims the SAME run_id -> poll_count=3 (300s backoff).
    server.advance(TimeDelta::seconds(180));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs_240 = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_240.len(), 1);
    assert_eq!(runs_240[0].id, run_id);
    assert_eq!(runs_240[0].outcome.as_ref().unwrap()["poll_count"], 3);

    // 3. New commit SHA pushed -> resets poll_count to 1 (fast 60s backoff) on the SAME run row!
    shared_gh.put(open_pr(
        &pr1,
        "sha-bbb222222222",
        MergeState::Waits,
        Checks::Pending,
    ));
    server.advance(TimeDelta::seconds(300));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs_new_sha = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_new_sha.len(), 1);
    assert_eq!(runs_new_sha[0].id, run_id);
    let out_new = runs_new_sha[0].outcome.as_ref().unwrap();
    assert_eq!(out_new["pr_head_sha"], "sha-bbb222222222");
    assert_eq!(out_new["prev_pr_head_sha"], "sha-aaa111111111");
    assert_eq!(
        out_new["poll_count"], 1,
        "new head SHA must reset poll_count to 1 for fast 60s re-polling: {out_new}"
    );

    // 4. Only 60s later (proving backoff reset from 300s to 60s!), checks pass -> merges promptly
    //    and closes the single coalesced run as `succeeded`!
    shared_gh.put(open_pr(
        &pr1,
        "sha-bbb222222222",
        MergeState::Clean,
        Checks::Passed,
    ));
    server.advance(TimeDelta::seconds(60));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    assert_eq!(
        user.task(&task1).await.unwrap().task.status,
        TaskStatus::Done,
        "task1 must merge promptly once checks pass on new SHA"
    );
    let runs_done = user
        .list_runs(&RunFilter {
            task: Some(task1.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_done.len(),
        1,
        "entire pending-CI wait + merge must produce exactly ONE runs row: {runs_done:?}"
    );
    assert_eq!(runs_done[0].id, run_id);
    assert_eq!(runs_done[0].state, RunState::Succeeded);
    assert_eq!(
        runs_done[0].outcome.as_ref().unwrap()["status"],
        "merged_and_done"
    );
    assert_eq!(runs_done[0].outcome.as_ref().unwrap()["poll_count"], 2);
}

#[tokio::test]
async fn coalesced_failed_ci_merge_still_records_finding_and_reopens_after_pr_hold_wait() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("failhold", 2).await;
    let user = server.user_client();

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    let pr_url = format!("https://{REPO}/pull/88");
    shared_gh.put(open_pr(
        &pr_url,
        "sha-red888888888",
        MergeState::Waits,
        Checks::Failed(vec!["rust".into()]),
    ));
    let task_id = make_reviewed_task(
        &server,
        &board,
        "Failing CI timeout test",
        &format!("review: pass. LGTM.\npr: {pr_url}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // Poll #1 notes the Trail Rule finding once and parks in `waiting_external`.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs1 = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs1.len(), 1);
    let run_id = runs1[0].id.clone();
    assert_eq!(runs1[0].state, RunState::WaitingExternal);

    // Poll #2 at +5m stays coalesced on the same run row without duplicating the finding note.
    server.advance(TimeDelta::minutes(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let runs2 = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs2.len(), 1);
    assert_eq!(runs2[0].id, run_id);
    assert_eq!(runs2[0].state, RunState::WaitingExternal);
    assert_eq!(runs2[0].outcome.as_ref().unwrap()["poll_count"], 2);

    // Advance past PR_HOLD_WAIT (25m more = 30m total): pass is voided, task reopens, and the
    // single coalesced run closes cleanly as `succeeded` (`status: "reopened"`).
    server.advance(TimeDelta::minutes(25));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let detail = user.task(&task_id).await.unwrap();
    assert_eq!(
        detail.task.status,
        TaskStatus::Open,
        "task must reopen after PR_HOLD_WAIT on failing checks: {detail:?}"
    );
    let findings: Vec<_> = detail
        .notes
        .iter()
        .filter(|n| n.kind == NoteKind::Finding && n.text.contains("failed at commit"))
        .collect();
    assert_eq!(
        findings.len(),
        1,
        "expected exactly one deduplicated Trail Rule finding note: {findings:?}"
    );
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Decision && n.text.contains("review: void")),
        "expected Trail Rule review: void decision note: {:?}",
        detail.notes
    );
    let runs_final = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_final.len(), 1, "{runs_final:?}");
    assert_eq!(runs_final[0].id, run_id);
    assert_eq!(runs_final[0].state, RunState::Succeeded);
    assert_eq!(
        runs_final[0].outcome.as_ref().unwrap()["status"],
        "reopened"
    );
}

#[tokio::test]
async fn reconcile_stale_local_runs_terminates_untracked_server_active_runs_with_trail_record() {
    use board::local_db::LocalRunRecord;
    use board_proto::ConflictKeySpec;

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    let task_dropped = server.add_ready_task(&board, "Dropped claim task").await;
    let task_terminal = server
        .add_ready_task(&board, "Already terminal local task")
        .await;
    let task_merge = server.add_ready_task(&board, "Parked merge task").await;
    let task_other = server.add_ready_task(&board, "Other device task").await;

    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 1, None);
    let mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    let air_client = server.device_client(&mac_air.token, None);
    let pro_client = server.device_client(&mac_pro.token, None);
    let now = server.now();

    // 1. Server-active `leased` managed run for `mac-air` with NO `local_runs` row at all
    //    (simulates `POST /v1/dispatch/claim` committed on server just as `reconcile_logged`
    //    cancelled the reconcile future before `execute_claimed_run` wrote `local_runs`).
    let dropped_claim_run = air_client
        .create_run(&CreateRun {
            task_id: Some(task_dropped.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Leased),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("dropped in-flight claim".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: vec![ConflictKeySpec {
                key: format!("task:{task_dropped}:review"),
                max: 1,
            }],
        })
        .await
        .unwrap();
    assert_eq!(dropped_claim_run.conflict_locks.len(), 1);

    // 2. Server-active `running` managed run for `mac-air` whose `local_runs` row is ALREADY
    //    terminal (`failed`) while server sync was lost.
    let stale_terminal_run = air_client
        .create_run(&CreateRun {
            task_id: Some(task_terminal.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("already terminal local".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    mac_air
        .daemon
        .db()
        .upsert_local_run(&LocalRunRecord {
            run_id: stale_terminal_run.id.to_string(),
            task_id: Some(task_terminal.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Failed,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        })
        .unwrap();

    // 3. `queued` command run targeting `mac-air`: NOT yet claimed, must NOT be terminated.
    let queued_cmd_run = air_client
        .create_run(&CreateRun {
            task_id: None,
            board: Some(board.clone()),
            kind: RunKind::Command,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Queued),
            lease_ttl_secs: None,
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("queued command".to_owned()),
            attach_hint: None,
            cost_units: 1,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    // 4. Legitimately parked `waiting_external` deterministic merge run on `mac-air`: must NOT
    //    be terminated even with no active `local_runs` row.
    let parked_merge_run = air_client
        .create_run(&CreateRun {
            task_id: Some(task_merge.clone()),
            board: Some(board.clone()),
            kind: RunKind::Merge,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "deterministic".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("parked merge".to_owned()),
            attach_hint: None,
            cost_units: 1,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    air_client
        .update_run(
            &parked_merge_run.id,
            &UpdateRun {
                state: Some(RunState::WaitingExternal),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // 5. Server-active `leased` run owned by a different device (`mac-pro`): must NOT be touched.
    let other_device_run = pro_client
        .create_run(&CreateRun {
            task_id: Some(task_other.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Leased),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("mac-pro run".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    // Active local_runs is empty (stale_terminal_run is already terminal; dropped_claim_run has no row).
    assert!(
        mac_air
            .daemon
            .db()
            .list_active_local_runs()
            .unwrap()
            .is_empty()
    );

    let reconciled = mac_air.daemon.reconcile_stale_local_runs(now).await;
    assert_eq!(
        reconciled, 2,
        "expected 2 untracked server-active runs reconciled"
    );

    let user = server.user_client();
    let dropped_after = user.get_run(&dropped_claim_run.id).await.unwrap();
    assert_eq!(
        dropped_after.state,
        RunState::Cancelled,
        "dropped leased claim must be cancelled immediately: {dropped_after:?}"
    );
    assert!(
        dropped_after.conflict_locks.is_empty(),
        "conflict locks must be released: {dropped_after:?}"
    );

    let stale_after = user.get_run(&stale_terminal_run.id).await.unwrap();
    assert_eq!(
        stale_after.state,
        RunState::Failed,
        "server-active run with failed local row must be marked failed: {stale_after:?}"
    );

    // Untouched runs stay in their exact states.
    assert_eq!(
        user.get_run(&queued_cmd_run.id).await.unwrap().state,
        RunState::Queued
    );
    assert_eq!(
        user.get_run(&parked_merge_run.id).await.unwrap().state,
        RunState::WaitingExternal
    );
    assert_eq!(
        user.get_run(&other_device_run.id).await.unwrap().state,
        RunState::Leased
    );

    // Trail Rule: both untracked server runs wrote drop records before server mutation.
    let drops_path = mac_air._dir.path().join("home/state/daemon-drops.jsonl");
    let drops_text = std::fs::read_to_string(&drops_path)
        .expect("reconcile_stale_local_runs must write Trail Rule records to daemon-drops.jsonl");
    let drop_entries: Vec<serde_json::Value> = drops_text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|v: &serde_json::Value| v["kind"] == "reconcile_untracked_server_run")
        .collect();
    assert_eq!(
        drop_entries.len(),
        2,
        "expected 2 reconcile_untracked_server_run Trail Rule entries: {drop_entries:?}"
    );
    for id in [
        dropped_claim_run.id.as_str(),
        stale_terminal_run.id.as_str(),
    ] {
        assert!(
            drop_entries
                .iter()
                .any(|e| e["subject"]["run_id"].as_str() == Some(id)),
            "missing Trail Rule drop entry for {id}: {drop_entries:?}"
        );
    }
}

#[tokio::test]
async fn reconcile_pull_stops_claiming_when_reconcile_budget_nearly_exhausted() {
    use board::runner::{RunEvent, RunHandle, RunSpec, Runner, SteerMessage};

    #[derive(Clone)]
    struct SlowSpawnRunner {
        inner: FakeRunner,
        delay: Duration,
    }

    impl Runner for SlowSpawnRunner {
        fn kind(&self) -> &'static str {
            self.inner.kind()
        }

        fn spawn<'a>(
            &'a self,
            spec: &'a RunSpec,
            workdir: &'a Path,
        ) -> BoxFuture<'a, Result<RunHandle>> {
            let delay = self.delay;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                self.inner.spawn(spec, workdir).await
            })
        }

        fn send<'a>(
            &'a self,
            handle: &'a RunHandle,
            msg: &'a SteerMessage,
        ) -> BoxFuture<'a, Result<()>> {
            self.inner.send(handle, msg)
        }

        fn status<'a>(&'a self, handle: &'a RunHandle) -> BoxFuture<'a, Result<RunnerStatus>> {
            self.inner.status(handle)
        }

        fn cancel<'a>(
            &'a self,
            handle: &'a RunHandle,
            reason: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            self.inner.cancel(handle, reason)
        }

        fn poll_events<'a>(
            &'a self,
            handle: &'a RunHandle,
            after_seq: u64,
        ) -> BoxFuture<'a, Result<Vec<RunEvent>>> {
            self.inner.poll_events(handle, after_seq)
        }
    }

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    let _t1 = server.add_ready_task(&board, "Budget task 1").await;
    let _t2 = server.add_ready_task(&board, "Budget task 2").await;

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, None);
    let slow_runner = SlowSpawnRunner {
        inner: mac_pro.runner.clone(),
        delay: Duration::from_millis(900),
    };
    mac_pro.daemon = mac_pro
        .daemon
        .with_runner_registry(RunnerRegistry::new().with_runner(Arc::new(slow_runner)));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    // 1. When reconcile_budget is already below the 15s safety margin, reconcile_pull issues 0
    //    claims so no in-flight POST /v1/dispatch/claim risks cancellation mid-response.
    mac_pro.daemon.timing.reconcile_budget = Duration::from_secs(10);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "expected 0 spawns when remaining reconcile_budget < 15s margin"
    );
    let runs_after_tight = server
        .user_client()
        .list_runs(&RunFilter {
            device: Some("mac-pro".parse().unwrap()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        runs_after_tight.is_empty(),
        "expected 0 server runs when reconcile_budget < 15s margin: {runs_after_tight:?}"
    );

    // 2. With 800ms headroom above the 15s margin and a 900ms spawn, reconcile_pull claims
    //    task 1, crosses inside the 15s margin, and stops BEFORE claiming task 2.
    mac_pro.daemon.timing.reconcile_budget = Duration::from_millis(15_800);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        mac_pro.runner.spawns().len(),
        1,
        "expected exactly 1 claim before budget margin cutoff"
    );
    let runs_after_one = server
        .user_client()
        .list_runs(&RunFilter {
            device: Some("mac-pro".parse().unwrap()),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs_after_one.len(), 1);

    // 3. Next tick with full 90s budget claims the second task cleanly.
    mac_pro.daemon.timing.reconcile_budget = Duration::from_secs(90);
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 2);
}

#[tokio::test]
async fn pull_review_skips_acp_judge_on_conflicting_pr_and_bounces_to_conflict_rework() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let pr_url = format!("https://{REPO}/pull/8431");
    let head_oid = "fcd5a5e01234567890abcdef1234567890abcdef";
    let mut conflicting_pr = open_pr(&pr_url, head_oid, MergeState::Conflict, Checks::Passed);
    conflicting_pr.draft = true;
    conflicting_pr.head_ref = "task/conflict-843".to_owned();
    let shared_gh = FakeGh::default();
    shared_gh.put(conflicting_pr);

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 2, Some(shared_gh));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-843".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/conflict-843".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let task_id = server
        .add_ready_task(&board, "Task with conflicting draft PR")
        .await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("Opened draft PR: {pr_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Single reconcile tick: claims Review, sees explicit CONFLICTING/DIRTY via gh, skips
    // spawning the ACP review judge, records a Trail Rule `decision: review: fail (conflict
    // rework)` note, reopens the task, and routes straight to a Worker conflict-rework run.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let review_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        review_runs.len(),
        1,
        "expected exactly one cancelled review run: {review_runs:?}"
    );
    assert_eq!(review_runs[0].state, RunState::Cancelled);
    assert!(
        review_runs[0].started_at.is_none(),
        "bounced review run must never transition to running: {:?}",
        review_runs[0]
    );
    let outcome = review_runs[0]
        .outcome
        .as_ref()
        .expect("bounced review run must carry structured outcome");
    assert_eq!(outcome["status"], "conflict_rework_bounced");
    assert_eq!(outcome["skipped_llm"], true);
    assert_eq!(outcome["pr_url"], pr_url);

    let detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(
        detail.task.status,
        TaskStatus::Open,
        "conflicting PR must reopen task for worker conflict rework: {:?}",
        detail.task
    );
    assert!(
        detail.task.owner.is_none(),
        "reopened task must clear previous owner"
    );
    let fail_note = detail
        .notes
        .iter()
        .find(|n| {
            n.kind == NoteKind::Decision
                && n.agent.as_str() == "dispatch:mac-pro"
                && n.text
                    .starts_with("decision: review: fail (conflict rework)")
        })
        .unwrap_or_else(|| {
            panic!(
                "expected Trail Rule review: fail decision note from dispatch:mac-pro: {:?}",
                detail.notes
            )
        });
    assert!(fail_note.text.contains(&pr_url));
    assert!(fail_note.text.contains("fcd5a5e01234"));
    assert!(fail_note.text.contains("CONFLICTING/DIRTY"));
    assert!(fail_note.text.contains("`task/conflict-843`"));

    // Verify ZERO review judge spawns occurred and the task immediately routed to a worker
    // conflict-rework spawn carrying the conflict note in its pre-packed prompt.
    let spawns = mac_pro.runner.spawns();
    assert_eq!(
        spawns.len(),
        1,
        "expected only the worker conflict-rework spawn (0 review judge spawns): {spawns:?}"
    );
    assert!(
        !spawns[0].spec.title.starts_with("review "),
        "must not spawn an ACP review judge for a CONFLICTING/DIRTY PR: {:?}",
        spawns[0]
    );
    assert!(
        spawns[0]
            .spec
            .prompt
            .contains("review: fail (conflict rework)"),
        "worker conflict-rework prompt must carry the Trail Rule conflict note: {}",
        spawns[0].spec.prompt
    );

    let worker_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Worker),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        worker_runs.len(),
        1,
        "expected conflict rework worker run to be claimed immediately: {worker_runs:?}"
    );
    assert_eq!(worker_runs[0].state, RunState::Running);
}

#[tokio::test]
async fn pull_review_does_not_bounce_clean_unknown_merged_or_gh_error_prs() {
    let server = TestServer::start().await;
    // Two boards because per-board judge concurrency caps at JUDGES_AT_ONCE (2).
    let board_a = server.create_autopilot_board("factory-a", 4).await;
    let board_b = server.create_autopilot_board("factory-b", 4).await;

    let pr_unknown_url = format!("https://{REPO}/pull/8432");
    let pr_clean_url = format!("https://{REPO}/pull/8433");
    let pr_merged_url = format!("https://{REPO}/pull/8434");
    let pr_missing_url = format!("https://{REPO}/pull/8435");

    let shared_gh = FakeGh::default();
    // 1. Draft PR (`MergeState::Waits`, checks passed): MUST NOT bounce.
    let mut unknown_pr = open_pr(
        &pr_unknown_url,
        "aaaa1111aaaa1111",
        MergeState::Waits,
        Checks::Passed,
    );
    unknown_pr.draft = true;
    shared_gh.put(unknown_pr);

    // 2. Clean open PR (`MergeState::Clean`): MUST NOT bounce.
    shared_gh.put(open_pr(
        &pr_clean_url,
        "bbbb2222bbbb2222",
        MergeState::Clean,
        Checks::Passed,
    ));

    // 3. Already-merged PR defensively carrying `MergeState::Conflict`: MUST NOT bounce.
    let mut merged_pr = open_pr(
        &pr_merged_url,
        "cccc3333cccc3333",
        MergeState::Conflict,
        Checks::Passed,
    );
    merged_pr.state = PrState::Merged;
    merged_pr.merge_commit = Some("dddd4444dddd4444".to_owned());
    shared_gh.put(merged_pr);

    // 4. `pr_missing_url` is omitted from FakeGh so `gh.view` errors: MUST NOT bounce.

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 20, 4, Some(shared_gh));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-843-fb".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/fallback-843".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let mut tasks = Vec::new();
    for (board, title, pr_url) in [
        (&board_a, "Transient unknown PR", &pr_unknown_url),
        (&board_a, "Clean open PR", &pr_clean_url),
        (
            &board_b,
            "Merged PR with stale conflict state",
            &pr_merged_url,
        ),
        (&board_b, "Unreadable PR (gh view error)", &pr_missing_url),
    ] {
        let task_id = server.add_ready_task(board, title).await;
        let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
        worker_client
            .add_note(
                &task_id,
                &AddNote {
                    agent: worker_agent.clone(),
                    kind: NoteKind::Note,
                    text: format!("pr: {pr_url}"),
                },
            )
            .await
            .unwrap();
        worker_client
            .update_task(
                &task_id,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_task_base(worker_agent.clone(), claimed.version)
                },
            )
            .await
            .unwrap();
        tasks.push(task_id);
    }
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    assert_eq!(
        mac_pro.runner.spawns().len(),
        4,
        "all four non-conflicting/unknown/merged/error PRs must spawn ACP review judges: {:?}",
        mac_pro.runner.spawns()
    );
    for task_id in &tasks {
        let detail = server.user_client().task(task_id).await.unwrap();
        assert_eq!(
            detail.task.status,
            TaskStatus::Review,
            "{task_id} must remain in review when PR is not explicitly open+CONFLICTING/DIRTY"
        );
        assert!(
            !detail
                .notes
                .iter()
                .any(|n| n.text.contains("conflict rework")),
            "{task_id} must not receive a conflict-rework bounce note: {:?}",
            detail.notes
        );
        let runs = server
            .user_client()
            .list_runs(&RunFilter {
                task: Some(task_id.clone()),
                kind: Some(RunKind::Review),
                ..RunFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].state, RunState::Running);
    }
}

#[tokio::test]
async fn legacy_review_skips_judge_on_conflicting_pr_and_reopens_for_rework() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("legacy-rev", 2).await;
    // Register mac-pro as a home device for legacy board-lease dispatch.
    server
        .user_client()
        .update_board(
            &board,
            &UpdateBoard {
                title: None,
                goal: None,
                repos: None,
                status: None,
                autopilot: Some(true),
                home_devices: Some(vec!["mac-pro".parse().unwrap()]),
                parallel_tasks: None,
                usage_stop_at: None,
                reserve_exempt: None,
                until: None,
                temporary: None,
                verdict_judges: None,
                goal_review_every_secs: None,
                kind: None,
                curate_every_secs: None,
                deploy_mode: None,
                requires: None,
                dispatch: None,
            },
        )
        .await
        .unwrap();

    let pr_url = format!("https://{REPO}/pull/8439");
    let mut conflicting_pr = open_pr(
        &pr_url,
        "9999aaaa9999aaaa9999aaaa9999aaaa9999aaaa",
        MergeState::Conflict,
        Checks::Passed,
    );
    conflicting_pr.draft = true;
    conflicting_pr.head_ref = "task/legacy-conflict".to_owned();
    let shared_gh = FakeGh::default();
    shared_gh.put(conflicting_pr);

    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("repo");
    std::fs::create_dir_all(&project).unwrap();
    let home = Home::at(dir.path().join("home"));
    let token = server.create_device("mac-pro");
    let mut projects = BTreeMap::new();
    projects.insert(REPO.to_owned(), project);
    let config = Config {
        server: Some(server.url.clone()),
        device: Some("mac-pro".parse().unwrap()),
        weight_units: Some(12),
        reserve_runs: Some(2),
        projects,
        dispatch_mode: DispatchMode::Legacy,
        ..Config::default()
    };
    let ctx = Ctx {
        home: home.clone(),
        device: "mac-pro".parse().unwrap(),
        client: Client::new(&server.url, token.clone(), None, None).unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    let clock_ref = server.clock.clone();
    let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || clock_ref.now());
    let runner = FakeRunner::new("acp")
        .with_home(home)
        .with_clock(Arc::clone(&daemon_clock));
    let mut daemon = Daemon::new(ctx, NoopT3)
        .with_runner(runner.clone())
        .with_gh(shared_gh)
        .with_clock(daemon_clock);

    let worker_agent: AgentId = "claude:worker-legacy-843".parse().unwrap();
    let worker_client = server.device_client(&token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/legacy-conflict".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let task_id = server
        .add_ready_task(&board, "Legacy conflicting review task")
        .await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    daemon.reconcile(server.now()).await.unwrap();

    let detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(
        detail.task.status,
        TaskStatus::Open,
        "legacy review judge path must reopen conflicting PR task to open: {:?}",
        detail.task
    );
    assert!(
        detail.notes.iter().any(|n| {
            n.kind == NoteKind::Decision
                && n.agent.as_str() == "dispatch:mac-pro"
                && n.text
                    .starts_with("decision: review: fail (conflict rework)")
                && n.text.contains(&pr_url)
                && n.text.contains("9999aaaa9999")
        }),
        "expected Trail Rule review: fail (conflict rework) note: {:?}",
        detail.notes
    );
    assert!(
        runner
            .spawns()
            .iter()
            .all(|s| !s.spec.title.starts_with("review ")),
        "legacy path must not spawn a review judge for a CONFLICTING/DIRTY PR: {:?}",
        runner.spawns()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn reconcile_stale_local_runs_verifies_acp_process_identity_before_signaling() {
    use board::local_db::LocalRunRecord;
    use board::process_identity::{ProcessIdentity, capture_process_identity};
    use std::os::unix::process::CommandExt as _;

    struct SleepGuard(std::process::Child);
    impl SleepGuard {
        fn spawn() -> Self {
            Self(
                std::process::Command::new("sleep")
                    .arg("60")
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .process_group(0)
                    .spawn()
                    .expect("spawn sleep process group"),
            )
        }
        fn pid(&self) -> u32 {
            self.0.id()
        }
        fn is_running(&mut self) -> bool {
            self.0.try_wait().unwrap().is_none()
        }
    }
    impl Drop for SleepGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("ops", 2).await;
    let mut node = spawn_device_node(&server, "mac-pro", 8, 1, None);
    node.daemon.send_heartbeat(server.now()).await.unwrap();

    let task = server
        .user_client()
        .create_task(&CreateTask {
            board: board.clone(),
            title: "ACP process identity reconcile test".to_owned(),
            body: String::new(),
            acceptance: String::new(),
            priority: Priority::P2,
            blockers: Vec::new(),
            parent: None,
            not_before: None,
            auto: Some(false),
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            claim: false,
            agent: "t3:admin".parse().unwrap(),
            repo: Some(REPO.to_owned()),
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let now = server.now();
    let device: DeviceName = "mac-pro".parse().unwrap();
    let client = server.user_client();

    // 1. Server run is already terminal (cancelled) + local ACP row has MATCHING live PGID
    //    -> reconcile must verify identity and terminate the detached process group.
    let srv_match = client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(60),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("acp match".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    client
        .update_run(
            &srv_match.id,
            &UpdateRun {
                state: Some(RunState::Cancelled),
                reason: Some("cancelled on server".to_owned()),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // 2. Server run is already terminal (cancelled) + local ACP row has MISMATCHED boot session
    //    pointing at an unrelated live PGID -> must NOT signal, must reconcile & write Trail Rule.
    let srv_mismatch = client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(60),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("acp mismatch".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    client
        .update_run(
            &srv_mismatch.id,
            &UpdateRun {
                state: Some(RunState::Cancelled),
                reason: Some("cancelled before reboot".to_owned()),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // 3. Server run is still live (running) + legacy local ACP row lacks process_identity while
    //    its PID matches a live unrelated PGID -> must NOT signal, must treat process as gone
    //    (not wedge reconciliation!), and must write Trail Rule record.
    let srv_legacy = client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device,
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(300),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("acp legacy".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    let lease_exp = now + chrono::TimeDelta::minutes(5);

    let mut proc_match = SleepGuard::spawn();
    let mut proc_mismatch = SleepGuard::spawn();
    let mut proc_legacy = SleepGuard::spawn();
    let id_match = capture_process_identity(proc_match.pid()).unwrap();
    let id_mismatch_real = capture_process_identity(proc_mismatch.pid()).unwrap();

    for rec in [
        LocalRunRecord {
            run_id: srv_match.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-match".to_owned()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: Some(proc_match.pid()),
            process_identity: Some(id_match),
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: srv_mismatch.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-mismatch".to_owned()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: Some(proc_mismatch.pid()),
            process_identity: Some(ProcessIdentity {
                boot_session: "prior-boot-session".to_owned(),
                ..id_mismatch_real
            }),
            state: LocalRunState::Running,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: srv_legacy.id.to_string(),
            task_id: Some(task.id.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-legacy".to_owned()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: Some(proc_legacy.pid()),
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: Some(lease_exp),
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
    ] {
        node.daemon.db().upsert_local_run(&rec).unwrap();
    }

    let reconciled = node.daemon.reconcile_stale_local_runs(now).await;
    assert_eq!(reconciled, 3, "all 3 stale ACP rows should be reconciled");
    assert!(
        node.daemon
            .db()
            .list_active_local_runs()
            .unwrap()
            .is_empty()
    );

    // 1. Matching PGID was signaled and terminated.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while proc_match.is_running() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !proc_match.is_running(),
        "matching detached ACP PGID should have been terminated"
    );

    // 2 & 3. Mismatched and legacy PGIDs were NOT signaled (both unrelated processes stay alive).
    assert!(
        proc_mismatch.is_running(),
        "mismatched boot_session PGID must NOT be signaled"
    );
    assert!(
        proc_legacy.is_running(),
        "legacy row PGID without process_identity must NOT be signaled"
    );

    // Legacy live server run was transitioned to Orphaned instead of wedging alive forever.
    let legacy_srv_after = server.user_client().get_run(&srv_legacy.id).await.unwrap();
    assert_eq!(legacy_srv_after.state, RunState::Orphaned);

    // Trail Rule records written to state/acp-process-mismatches.jsonl for both refused PGIDs.
    let mismatch_path = node
        ._dir
        .path()
        .join("home/state/acp-process-mismatches.jsonl");
    let entries: Vec<serde_json::Value> = std::fs::read_to_string(&mismatch_path)
        .expect("reconcile_stale_local_runs must write Trail Rule mismatch records")
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(entries.iter().any(|e| {
        e["run_id"] == srv_mismatch.id.as_str()
            && e["pgid"] == proc_mismatch.pid()
            && e["reason"] == "boot_session_mismatch"
    }));
    assert!(entries.iter().any(|e| {
        e["run_id"] == srv_legacy.id.as_str()
            && e["pgid"] == proc_legacy.pid()
            && e["reason"] == "missing_process_identity"
    }));
    assert!(
        !entries.iter().any(|e| e["run_id"] == srv_match.id.as_str()),
        "matching live PGID must not write a mismatch trail entry: {entries:?}"
    );
}

#[derive(Clone, Default)]
struct ToggleT3 {
    fail_error: Arc<Mutex<Option<String>>>,
}

impl T3 for ToggleT3 {
    async fn start_thread(
        &self,
        _: &Path,
        _: &str,
        _: &str,
        _: Option<&NewWorktree>,
        _: Option<&board::config::ThreadModel>,
    ) -> Result<String> {
        anyhow::bail!("unexpected start_thread in T3 hold alert test")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        anyhow::bail!("unexpected send in T3 hold alert test")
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

    async fn running_threads(&self, _project: &Path) -> Result<Vec<String>> {
        if let Some(err) = self.fail_error.lock().unwrap().clone() {
            anyhow::bail!("{err}");
        }
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn t3_list_hold_alerts_telegram_once_across_daemon_and_server_restarts() {
    use axum::extract::State;
    use axum::routing::post;
    use board_server::{TelegramConfig, run_telegram_checks_once};

    // Fake Telegram Bot API capturing every `sendMessage` text.
    let tg_messages: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let tg_app = axum::Router::new()
        .route(
            "/botsecret-test-token/sendMessage",
            post(
                |State(msgs): State<Arc<Mutex<Vec<String>>>>,
                 axum::Json(body): axum::Json<serde_json::Value>| async move {
                    let text = body["text"].as_str().unwrap_or_default().to_owned();
                    msgs.lock().unwrap().push(text);
                    axum::Json(serde_json::json!({
                        "ok": true,
                        "result": {
                            "message_id": 1,
                            "chat": { "id": 12345, "type": "private" }
                        }
                    }))
                },
            ),
        )
        .with_state(Arc::clone(&tg_messages));
    let tg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tg_base = format!("http://{}", tg_listener.local_addr().unwrap());
    let tg_task = tokio::spawn(async move {
        let _ = axum::serve(tg_listener, tg_app).await;
    });

    let mut tg_cfg = TelegramConfig::new(12345);
    tg_cfg.bot_token = Some("secret-test-token".into());
    tg_cfg.api_base = tg_base;
    tg_cfg.stuck_after_secs = 0;
    tg_cfg.stalled_after_secs = 0;
    tg_cfg.digest_at = None;

    // Shared on-disk SQLite DB and clock so we can restart the server mid-spell.
    let srv_dir = tempfile::tempdir().unwrap();
    let db_path = srv_dir.path().join("board.db");
    let clock = ManualClock::new(t0());
    let start_server = |db_path: &PathBuf, clock: &ManualClock| {
        let db = Db::open(db_path).unwrap();
        let mut cfg = ServerConfig::new(db_path.clone());
        cfg.defaults.sweeper_initial_delay_secs = 0;
        AppState::new(db, &cfg, Arc::new(clock.clone()))
    };

    let state1 = start_server(&db_path, &clock);
    let dev_name: DeviceName = "mac-t3".parse().unwrap();
    let dev_token = state1.create_device(&dev_name, false).unwrap();
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url1 = format!("http://{}", listener1.local_addr().unwrap());
    let app1 = board_server::app(state1.clone());
    let srv_task1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, app1).await;
    });

    // Shared device home & configured project folder.
    let dev_dir = tempfile::tempdir().unwrap();
    let project = dev_dir.path().join("app-repo");
    std::fs::create_dir_all(&project).unwrap();
    let home = Home::at(dev_dir.path().join("home"));
    let t3 = ToggleT3::default();

    let build_daemon = |server_url: &str| {
        let mut projects = BTreeMap::new();
        projects.insert(REPO.to_owned(), project.clone());
        let config = Config {
            server: Some(server_url.to_owned()),
            device: Some(dev_name.clone()),
            weight_units: Some(8),
            reserve_runs: Some(1),
            projects,
            dispatch_mode: DispatchMode::Pull,
            ..Config::default()
        };
        let ctx = Ctx {
            home: home.clone(),
            device: dev_name.clone(),
            client: Client::new(server_url, dev_token.clone(), None, None).unwrap(),
            config,
            repo: RepoInfo::default(),
            known: None,
        };
        let clock_ref = clock.clone();
        let daemon_clock: Arc<dyn Fn() -> Timestamp + Send + Sync> =
            Arc::new(move || clock_ref.now());
        let runner = FakeRunner::new("t3")
            .with_home(home.clone())
            .with_clock(Arc::clone(&daemon_clock));
        let registry = RunnerRegistry::new().with_runner(Arc::new(runner));
        Daemon::new(ctx, t3.clone())
            .with_runner_registry(registry)
            .with_clock(daemon_clock)
    };

    let mut daemon1 = build_daemon(&url1);
    let project_display = project.display().to_string();

    // 1. Short T3 outage (10 min < 15 min) sends no Telegram message.
    *t3.fail_error.lock().unwrap() = Some("T3 server unreachable".into());
    assert!(daemon1.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state1, &tg_cfg).await.unwrap();
    clock.advance(TimeDelta::minutes(10));
    assert!(daemon1.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state1, &tg_cfg).await.unwrap();
    assert!(
        tg_messages.lock().unwrap().is_empty(),
        "short outage must not alert"
    );

    // T3 recovers before 15 minutes -> clears the spell and device warning.
    *t3.fail_error.lock().unwrap() = None;
    assert!(daemon1.send_heartbeat(clock.now()).await.unwrap());
    assert!(
        board::state::load_dispatcher_warnings(&home)
            .device_hold
            .is_none()
    );
    clock.advance(TimeDelta::minutes(20));
    run_telegram_checks_once(&state1, &tg_cfg).await.unwrap();
    assert!(tg_messages.lock().unwrap().is_empty());

    // 2. Lasting T3 outage (>= 15 min) sends one Telegram message naming device, project,
    //    error, and fix, and persists a device hold warning in dispatcher-warnings.json.
    *t3.fail_error.lock().unwrap() = Some("ECONNREFUSED 127.0.0.1:4100".into());
    assert!(daemon1.send_heartbeat(clock.now()).await.unwrap());
    let warn = board::state::load_dispatcher_warnings(&home)
        .device_hold
        .expect("active T3 hold should be saved in dispatcher-warnings.json");
    assert_eq!(warn.kind, "t3_list_hold");
    assert_eq!(warn.trail_file.as_deref(), Some("state/device-holds.jsonl"));
    assert!(warn.message.contains(&project_display), "{}", warn.message);

    clock.advance(TimeDelta::minutes(15));
    assert!(daemon1.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state1, &tg_cfg).await.unwrap();
    {
        let msgs = tg_messages.lock().unwrap();
        assert_eq!(msgs.len(), 1, "expected 1 alert: {msgs:?}");
        assert!(msgs[0].contains("mac-t3"), "{}", msgs[0]);
        assert!(msgs[0].contains(&project_display), "{}", msgs[0]);
        assert!(
            msgs[0].contains("ECONNREFUSED 127.0.0.1:4100"),
            "{}",
            msgs[0]
        );
        assert!(
            msgs[0].contains("Fix: start T3, or take this entry out of config.toml."),
            "{}",
            msgs[0]
        );
    }

    // 3. Daemon restart during the spell sends no second message.
    drop(daemon1);
    let mut daemon2 = build_daemon(&url1);
    clock.advance(TimeDelta::minutes(20));
    assert!(daemon2.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state1, &tg_cfg).await.unwrap();
    assert_eq!(
        tg_messages.lock().unwrap().len(),
        1,
        "daemon restart during an active spell must not send a second message"
    );

    // 4. Server restart during the spell (reopening same SQLite file) sends no second message.
    drop(daemon2);
    state1.shutdown();
    srv_task1.abort();
    drop(state1);

    let state2 = start_server(&db_path, &clock);
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url2 = format!("http://{}", listener2.local_addr().unwrap());
    let app2 = board_server::app(state2.clone());
    let srv_task2 = tokio::spawn(async move {
        let _ = axum::serve(listener2, app2).await;
    });
    let mut daemon3 = build_daemon(&url2);
    clock.advance(TimeDelta::minutes(20));
    assert!(daemon3.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state2, &tg_cfg).await.unwrap();
    assert_eq!(
        tg_messages.lock().unwrap().len(),
        1,
        "server restart during an active spell must not send a second message"
    );

    // 5. T3 lists the project again -> ends the spell; a new spell lasting >= 15 min alerts again.
    *t3.fail_error.lock().unwrap() = None;
    assert!(daemon3.send_heartbeat(clock.now()).await.unwrap());
    assert!(
        board::state::load_dispatcher_warnings(&home)
            .device_hold
            .is_none()
    );
    run_telegram_checks_once(&state2, &tg_cfg).await.unwrap();
    assert_eq!(tg_messages.lock().unwrap().len(), 1);

    clock.advance(TimeDelta::minutes(5));
    *t3.fail_error.lock().unwrap() = Some("timeout listing threads".into());
    assert!(daemon3.send_heartbeat(clock.now()).await.unwrap());
    clock.advance(TimeDelta::minutes(15));
    assert!(daemon3.send_heartbeat(clock.now()).await.unwrap());
    run_telegram_checks_once(&state2, &tg_cfg).await.unwrap();
    {
        let msgs = tg_messages.lock().unwrap();
        assert_eq!(msgs.len(), 2, "new spell after recovery should alert again");
        assert!(msgs[1].contains("timeout listing threads"), "{}", msgs[1]);
    }

    state2.shutdown();
    srv_task2.abort();
    tg_task.abort();
}

#[tokio::test]
async fn pull_review_bounces_failed_checks_at_zero_llm_cost_with_trail_rule_note() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let pr_url = format!("https://{REPO}/pull/10361");
    let head_oid = "deadbeef0123456789abcdef0123456789abcdef";
    let shared_gh = FakeGh::default();
    let mut failed_pr = open_pr(
        &pr_url,
        head_oid,
        MergeState::Waits,
        Checks::Failed(vec!["rust".to_owned(), "CodeQL".to_owned()]),
    );
    failed_pr.draft = true;
    failed_pr.head_ref = "task/ci-fail-1036".to_owned();
    shared_gh.put(failed_pr);

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 0, Some(shared_gh));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1036-fail".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/ci-fail-1036".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let task_id = server
        .add_ready_task(&board, "Task with failing CI on draft PR")
        .await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("Opened draft PR: {pr_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let review_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(review_runs.len(), 1, "{review_runs:?}");
    assert_eq!(review_runs[0].state, RunState::Cancelled);
    assert!(
        review_runs[0].started_at.is_none(),
        "bounced review must never start an LLM session"
    );
    let outcome = review_runs[0].outcome.as_ref().unwrap();
    assert_eq!(outcome["status"], "failed_checks_bounced");
    assert_eq!(outcome["skipped_llm"], true);
    assert_eq!(outcome["pr_url"], pr_url);
    assert_eq!(outcome["head_oid"], head_oid);
    assert_eq!(
        outcome["failed_checks"],
        serde_json::json!(["rust", "CodeQL"])
    );

    let detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Open);
    assert!(detail.task.owner.is_none());
    let fail_note = detail
        .notes
        .iter()
        .find(|n| {
            n.kind == NoteKind::Decision
                && n.agent.as_str() == "dispatch:mac-pro"
                && n.text
                    .starts_with("decision: review: fail (failed CI checks)")
        })
        .unwrap_or_else(|| panic!("expected Trail Rule failed CI note: {:?}", detail.notes));
    assert!(fail_note.text.contains(&pr_url), "{}", fail_note.text);
    assert!(fail_note.text.contains(head_oid), "{}", fail_note.text);
    assert!(
        fail_note.text.contains("rust, CodeQL"),
        "{}",
        fail_note.text
    );

    // Zero Review LLM spawns occurred; the reopened task routed straight to a Worker rework run.
    let spawns = mac_pro.runner.spawns();
    assert_eq!(spawns.len(), 1, "{spawns:?}");
    assert!(
        !spawns[0].spec.title.starts_with("review "),
        "must not spawn LLM review on red CI: {:?}",
        spawns[0]
    );
}

#[tokio::test]
async fn pull_review_defers_pending_ci_without_starving_siblings_and_respects_wait_cap() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 4).await;

    let pr_pending_url = format!("https://{REPO}/pull/10362");
    let pr_green_url = format!("https://{REPO}/pull/10363");
    let pr_stuck_url = format!("https://{REPO}/pull/10364");
    let pending_oid = "1111222233334444555566667777888899990000";
    let green_oid = "aaaa222233334444555566667777888899990000";
    let stuck_oid = "bbbb222233334444555566667777888899990000";

    let shared_gh = FakeGh::default();
    let mut pr_pending = open_pr(
        &pr_pending_url,
        pending_oid,
        MergeState::Waits,
        Checks::Pending,
    );
    pr_pending.draft = true;
    shared_gh.put(pr_pending);

    let mut pr_green = open_pr(&pr_green_url, green_oid, MergeState::Clean, Checks::Passed);
    pr_green.passed_checks = vec!["rust".to_owned(), "web".to_owned()];
    shared_gh.put(pr_green);

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 16, 0, Some(shared_gh.clone()));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1036-pend".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/ci-pending".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let park_task = |title: &str, url: &str| {
        let server_ref = &server;
        let board_ref = &board;
        let wc = worker_client.clone();
        let wa = worker_agent.clone();
        let title = title.to_owned();
        let url = url.to_owned();
        async move {
            let tid = server_ref.add_ready_task(board_ref, &title).await;
            let claimed = wc.task_action(&tid, "claim").await.unwrap();
            wc.add_note(
                &tid,
                &AddNote {
                    agent: wa.clone(),
                    kind: NoteKind::Note,
                    text: format!("pr: {url}"),
                },
            )
            .await
            .unwrap();
            wc.update_task(
                &tid,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_task_base(wa, claimed.version)
                },
            )
            .await
            .unwrap();
            tid
        }
    };

    let t_pending = park_task("Pending CI PR", &pr_pending_url).await;
    let t_green = park_task("Green CI sibling PR", &pr_green_url).await;
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Tick 1 (t0): t_pending defers at $0 (`review_ci_pending`), while sibling t_green STILL
    // spawns its LLM review in the same tick with `ci_verified_head` in pre-packed context!
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let pending_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_pending.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(pending_runs.len(), 1, "{pending_runs:?}");
    assert_eq!(pending_runs[0].state, RunState::Cancelled);
    assert_eq!(
        pending_runs[0].outcome.as_ref().unwrap()["status"],
        "review_ci_pending"
    );

    let spawns_t1 = mac_pro.runner.spawns();
    assert_eq!(
        spawns_t1.len(),
        1,
        "only green sibling should spawn Review: {spawns_t1:?}"
    );
    assert!(
        spawns_t1[0].spec.title.contains(t_green.as_str()),
        "{:?}",
        spawns_t1[0]
    );
    assert!(
        spawns_t1[0].spec.prompt.contains(&format!(
            "ci_verified_head: {green_oid} | passed_checks: rust, web"
        )),
        "pre-packed review prompt must clearly surface green CI on exact headRefOid: {}",
        spawns_t1[0].spec.prompt
    );

    // Tick 2 (t0 + 30s): inside 60s deferral cooldown -> server does NOT re-offer t_pending.
    server.advance(TimeDelta::seconds(30));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let pending_runs_t2 = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_pending.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        pending_runs_t2.len(),
        1,
        "t_pending must stay in server deferral cooldown at +30s"
    );

    // Tick 3 (t0 + 65s): checks settle to Passed -> t_pending spawns Review with green CI!
    let mut pr_settled = open_pr(
        &pr_pending_url,
        pending_oid,
        MergeState::Clean,
        Checks::Passed,
    );
    pr_settled.passed_checks = vec!["rust".to_owned(), "web".to_owned(), "docker".to_owned()];
    shared_gh.put(pr_settled);
    server.advance(TimeDelta::seconds(35));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let spawns_t3 = mac_pro.runner.spawns();
    assert_eq!(
        spawns_t3.len(),
        2,
        "t_pending should spawn once CI settles: {spawns_t3:?}"
    );
    assert!(
        spawns_t3[1].spec.title.contains(t_pending.as_str()),
        "{:?}",
        spawns_t3[1]
    );
    assert!(
        spawns_t3[1].spec.prompt.contains(&format!(
            "ci_verified_head: {pending_oid} | passed_checks: rust, web, docker"
        )),
        "{}",
        spawns_t3[1].spec.prompt
    );

    // Bounded cap expiry: a PR with permanently pending CI spawns Review once 15m cap expires.
    let board_b = server.create_autopilot_board("factory-b", 2).await;
    let mut pr_stuck = open_pr(&pr_stuck_url, stuck_oid, MergeState::Waits, Checks::Pending);
    pr_stuck.draft = true;
    shared_gh.put(pr_stuck);
    let t_stuck = server.add_ready_task(&board_b, "Stuck CI PR").await;
    let claimed_s = worker_client.task_action(&t_stuck, "claim").await.unwrap();
    worker_client
        .add_note(
            &t_stuck,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_stuck_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &t_stuck,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed_s.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Immediately -> deferred at $0.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 2);

    // Advance past 15-minute wait cap -> cap expires -> spawns Review so stuck CI never deadlocks!
    server.advance(TimeDelta::minutes(15) + TimeDelta::seconds(1));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let spawns_stuck = mac_pro.runner.spawns();
    assert_eq!(
        spawns_stuck.len(),
        3,
        "stuck pending CI must spawn Review once wait cap expires: {spawns_stuck:?}"
    );
    assert!(spawns_stuck[2].spec.title.contains(t_stuck.as_str()));
    assert!(
        !spawns_stuck[2].spec.prompt.contains("ci_verified_head:"),
        "pending CI must not claim ci_verified_head"
    );
}

#[tokio::test]
async fn pull_review_updates_behind_branch_before_review_and_bounces_on_conflict() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 4).await;

    let pr_behind_url = format!("https://{REPO}/pull/10365");
    let pr_behind_conflict_url = format!("https://{REPO}/pull/10366");
    let shared_gh = FakeGh::default();
    shared_gh.put(open_pr(
        &pr_behind_url,
        "aaaa1111bbbb2222cccc3333dddd4444eeee5555",
        MergeState::Behind,
        Checks::Passed,
    ));

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 16, 0, Some(shared_gh.clone()));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1036-beh".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/behind-1036".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let t_behind = server.add_ready_task(&board, "Behind PR").await;
    let claimed = worker_client.task_action(&t_behind, "claim").await.unwrap();
    worker_client
        .add_note(
            &t_behind,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_behind_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &t_behind,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // 1. Behind PR calls `gh pr update-branch` deterministically at $0 and defers Review.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        shared_gh
            .calls()
            .iter()
            .any(|c| c == &format!("update-branch {pr_behind_url}")),
        "expected gh pr update-branch call: {:?}",
        shared_gh.calls()
    );
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "must not spawn LLM review right after update-branch"
    );
    let runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_behind.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].state, RunState::Cancelled);
    assert_eq!(
        runs[0].outcome.as_ref().unwrap()["status"],
        "review_branch_updated"
    );

    // 2. Once fresh checks settle after 60s cooldown, Review spawns normally!
    let mut updated_pr = open_pr(
        &pr_behind_url,
        "ffff1111bbbb2222cccc3333dddd4444eeee5555",
        MergeState::Clean,
        Checks::Passed,
    );
    updated_pr.passed_checks = vec!["rust".to_owned()];
    shared_gh.put(updated_pr);
    server.advance(TimeDelta::seconds(61));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(mac_pro.runner.spawns().len(), 1);
    assert!(
        mac_pro.runner.spawns()[0]
            .spec
            .title
            .contains(t_behind.as_str())
    );

    // 3. Behind PR whose `gh pr update-branch` hits a conflict bounces directly at $0 to `open`.
    shared_gh.conflicts.store(true, Ordering::SeqCst);
    let mut conflict_pr = open_pr(
        &pr_behind_conflict_url,
        "99991111bbbb2222cccc3333dddd4444eeee5555",
        MergeState::Behind,
        Checks::Passed,
    );
    conflict_pr.head_ref = "task/behind-conflict".to_owned();
    shared_gh.put(conflict_pr);

    let board_b = server.create_autopilot_board("factory-b", 2).await;
    let t_conflict = server
        .add_ready_task(&board_b, "Behind PR that conflicts")
        .await;
    let claimed_c = worker_client
        .task_action(&t_conflict, "claim")
        .await
        .unwrap();
    worker_client
        .add_note(
            &t_conflict,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_behind_conflict_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &t_conflict,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed_c.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let detail_c = server.user_client().task(&t_conflict).await.unwrap();
    assert_eq!(detail_c.task.status, TaskStatus::Open);
    assert!(
        detail_c.notes.iter().any(|n| n
            .text
            .starts_with("decision: review: fail (conflict rework)")),
        "expected conflict rework bounce note: {:?}",
        detail_c.notes
    );
    let conflict_review_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_conflict.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(conflict_review_runs.len(), 1);
    assert_eq!(conflict_review_runs[0].state, RunState::Cancelled);
    assert_eq!(
        conflict_review_runs[0].outcome.as_ref().unwrap()["status"],
        "conflict_rework_bounced"
    );
}

#[tokio::test]
async fn pull_review_branch_update_extends_pending_ci_wait_anchor_and_clamps_at_cap() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 4).await;

    let pr_url = format!("https://{REPO}/pull/10367");
    let shared_gh = FakeGh::default();
    shared_gh.put(open_pr(
        &pr_url,
        "1010101010101010101010101010101010101010",
        MergeState::Behind,
        Checks::Passed,
    ));

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 16, 0, Some(shared_gh.clone()));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1036-anchor".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/behind-anchor".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    // Park task at t0 (`parked_at = t0`, default cap = 15m).
    let t0 = server.now();
    let task_id = server
        .add_ready_task(&board, "Behind PR needing extended CI wait")
        .await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("pr: {pr_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // 1. At t0 + 10m, PR is MergeState::Behind -> daemon calls `gh pr update-branch` and
    //    cancels the pre-review run on TestServer, emitting a real `EventType::RunCancelled`
    //    carrying `REVIEW_BRANCH_UPDATED_REASON_PREFIX`.
    server.advance(TimeDelta::minutes(10));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "must defer after branch update"
    );

    // 2. Fresh CI runs are now pending. Advance to t0 + 16m (past original parked_at + 15m,
    //    but inside extended anchor `(t0 + 10m) + 15m = t0 + 25m`). Must STILL defer at $0!
    shared_gh.put(open_pr(
        &pr_url,
        "2020202020202020202020202020202020202020",
        MergeState::Waits,
        Checks::Pending,
    ));
    server.advance(TimeDelta::minutes(6));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "BranchUpdated RunCancelled event must extend pending-CI wait window past parked_at + 15m"
    );
    let runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    let latest_wait = runs
        .iter()
        .find(|r| {
            r.outcome
                .as_ref()
                .and_then(|o| o.get("status"))
                .and_then(serde_json::Value::as_str)
                == Some("review_ci_pending")
        })
        .expect("expected review_ci_pending run after branch update");
    assert_eq!(
        latest_wait.outcome.as_ref().unwrap()["wait_until"],
        (t0 + TimeDelta::minutes(25)).to_rfc3339()
    );

    // 3. A second branch update at t0 + 20m (past `parked_at + 15m`) must clamp anchor at
    //    `parked_at + 15m` -> `wait_until = t0 + 30m` (never deadlocks).
    shared_gh.put(open_pr(
        &pr_url,
        "3030303030303030303030303030303030303030",
        MergeState::Behind,
        Checks::Pending,
    ));
    server.advance(TimeDelta::minutes(4)); // t0 + 20m
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(mac_pro.runner.spawns().is_empty());

    shared_gh.put(open_pr(
        &pr_url,
        "4040404040404040404040404040404040404040",
        MergeState::Waits,
        Checks::Pending,
    ));
    server.advance(TimeDelta::minutes(9)); // t0 + 29m (still < clamped t0 + 30m)
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert!(
        mac_pro.runner.spawns().is_empty(),
        "clamped wait window must still defer at t0 + 29m"
    );
    let runs_clamped = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        runs_clamped[0].outcome.as_ref().unwrap()["wait_until"],
        (t0 + TimeDelta::minutes(30)).to_rfc3339()
    );

    // 4. At t0 + 30m + 1s (past clamped cap), Review finally spawns!
    server.advance(TimeDelta::minutes(1) + TimeDelta::seconds(1));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        mac_pro.runner.spawns().len(),
        1,
        "clamped pending-CI cap must expire at parked_at + 2*cap and spawn Review"
    );
    assert!(
        mac_pro.runner.spawns()[0]
            .spec
            .title
            .contains(task_id.as_str())
    );
}

#[tokio::test]
async fn pull_review_bounces_behind_pr_with_failed_checks_without_updating_branch() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;

    let pr_url = format!("https://{REPO}/pull/10368");
    let head_oid = "feedface0123456789abcdef0123456789abcdef";
    let shared_gh = FakeGh::default();
    let mut behind_failed = open_pr(
        &pr_url,
        head_oid,
        MergeState::Behind,
        Checks::Failed(vec!["rust".to_owned(), "CodeQL".to_owned()]),
    );
    behind_failed.draft = true;
    behind_failed.head_ref = "task/behind-red-ci".to_owned();
    shared_gh.put(behind_failed);

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 0, Some(shared_gh.clone()));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1036-behfail".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/behind-red-ci".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let task_id = server.add_ready_task(&board, "Behind PR with red CI").await;
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .add_note(
            &task_id,
            &AddNote {
                agent: worker_agent.clone(),
                kind: NoteKind::Note,
                text: format!("Opened draft PR: {pr_url}"),
            },
        )
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    // Must NOT call `gh pr update-branch` when checks are already failing.
    assert!(
        !shared_gh
            .calls()
            .iter()
            .any(|c| c.starts_with("update-branch ")),
        "behind + failed CI PR must bounce instead of calling update-branch: {:?}",
        shared_gh.calls()
    );

    let review_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(review_runs.len(), 1, "{review_runs:?}");
    assert_eq!(review_runs[0].state, RunState::Cancelled);
    assert_eq!(
        review_runs[0].outcome.as_ref().unwrap()["status"],
        "failed_checks_bounced"
    );

    let detail = server.user_client().task(&task_id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Open);
    assert!(detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text
                .starts_with("decision: review: fail (failed CI checks)")
            && n.text.contains(&pr_url)
            && n.text.contains(head_oid)
            && n.text.contains("rust, CodeQL")
    }));

    // Zero Review LLM spawns occurred (only the reopened Worker rework run).
    let spawns = mac_pro.runner.spawns();
    assert_eq!(spawns.len(), 1, "{spawns:?}");
    assert!(!spawns[0].spec.title.starts_with("review "));
}

#[tokio::test]
async fn pull_review_defers_billing_refused_gha_checks_during_fallback_window_and_bounces_genuine_failures()
 {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 4).await;

    let pr_fallback_pass_url = format!("https://{REPO}/pull/10681");
    let pr_fallback_fail_url = format!("https://{REPO}/pull/10682");
    let pr_genuine_fail_url = format!("https://{REPO}/pull/10683");
    let pr_cap_expire_url = format!("https://{REPO}/pull/10684");
    let pass_oid = "ca6463420123456789abcdef0123456789abcdef";
    let fail_oid = "fb0011220123456789abcdef0123456789abcdef";
    let genuine_oid = "de0011220123456789abcdef0123456789abcdef";
    let expire_oid = "ee0011220123456789abcdef0123456789abcdef";

    let shared_gh = FakeGh::default();
    let billing_refused_pr = |url: &str, oid: &str| {
        let mut pr = open_pr(
            url,
            oid,
            MergeState::Waits,
            Checks::Failed(vec!["rust-controllers".to_owned(), "validate".to_owned()]),
        );
        pr.draft = true;
        pr.billing_refused_checks = vec!["rust-controllers".to_owned(), "validate".to_owned()];
        pr
    };

    shared_gh.put(billing_refused_pr(&pr_fallback_pass_url, pass_oid));
    shared_gh.put(billing_refused_pr(&pr_fallback_fail_url, fail_oid));

    // Genuine failure (e.g. non-billing GHA failure or mixed billing + non-billing failure
    // where `billing_refused_checks` is cleared).
    let mut pr_genuine = open_pr(
        &pr_genuine_fail_url,
        genuine_oid,
        MergeState::Waits,
        Checks::Failed(vec!["validate".to_owned(), "rust-test".to_owned()]),
    );
    pr_genuine.draft = true;
    shared_gh.put(pr_genuine);

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 16, 0, Some(shared_gh.clone()));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());

    let worker_agent: AgentId = "claude:worker-1068".parse().unwrap();
    let worker_client = server.device_client(&mac_pro.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            device: "mac-pro".parse().unwrap(),
            runtime: Runtime::Claude,
            role: AgentRole::Worker,
            repo: Some(REPO.to_owned()),
            branch: Some("task/billing-1068".to_owned()),
            cwd: None,
            title: None,
            forked_from: None,
            native_ids: BTreeMap::new(),

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();

    let park_task = |board_slug: &BoardSlug, title: &str, url: &str| {
        let server_ref = &server;
        let wc = worker_client.clone();
        let wa = worker_agent.clone();
        let board_slug = board_slug.clone();
        let title = title.to_owned();
        let url = url.to_owned();
        async move {
            let tid = server_ref.add_ready_task(&board_slug, &title).await;
            let claimed = wc.task_action(&tid, "claim").await.unwrap();
            wc.add_note(
                &tid,
                &AddNote {
                    agent: wa.clone(),
                    kind: NoteKind::Note,
                    text: format!("Opened draft PR: {url}"),
                },
            )
            .await
            .unwrap();
            wc.update_task(
                &tid,
                &UpdateTask {
                    status: Some(TaskStatus::Review),
                    ..update_task_base(wa, claimed.version)
                },
            )
            .await
            .unwrap();
            tid
        }
    };

    let t_pass = park_task(
        &board,
        "Billing-refused PR awaiting CircleCI pass",
        &pr_fallback_pass_url,
    )
    .await;
    let t_fb_fail = park_task(
        &board,
        "Billing-refused PR awaiting CircleCI fail",
        &pr_fallback_fail_url,
    )
    .await;
    let t_genuine = park_task(&board, "Genuine CI failure PR", &pr_genuine_fail_url).await;
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Tick 1 (t0):
    // - t_pass and t_fb_fail have only billing-refused 0-step GHA failures -> deferred at $0
    //   (`review_ci_pending`), staying in `review` with zero Review LLM spawns.
    // - t_genuine has a genuine non-billing failure -> bounced immediately to `open`
    //   (`failed_checks_bounced`) with Trail Rule note and zero Review LLM spawns.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    for tid in [&t_pass, &t_fb_fail] {
        let runs = server
            .user_client()
            .list_runs(&RunFilter {
                task: Some(tid.clone()),
                kind: Some(RunKind::Review),
                ..RunFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(runs.len(), 1, "{tid}: {runs:?}");
        assert_eq!(runs[0].state, RunState::Cancelled);
        assert!(runs[0].started_at.is_none());
        let outcome = runs[0].outcome.as_ref().unwrap();
        assert_eq!(outcome["status"], "review_ci_pending");
        assert_eq!(outcome["skipped_llm"], true);

        let detail = server.user_client().task(tid).await.unwrap();
        assert_eq!(
            detail.task.status,
            TaskStatus::Review,
            "{tid} must stay in review during billing-refusal fallback window"
        );
        assert!(
            !detail
                .notes
                .iter()
                .any(|n| n.text.starts_with("decision: review: fail")),
            "{tid} must not record a failed-CI bounce note: {:?}",
            detail.notes
        );
    }

    let genuine_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_genuine.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(genuine_runs.len(), 1, "{genuine_runs:?}");
    assert_eq!(
        genuine_runs[0].outcome.as_ref().unwrap()["status"],
        "failed_checks_bounced"
    );
    let genuine_detail = server.user_client().task(&t_genuine).await.unwrap();
    assert_eq!(genuine_detail.task.status, TaskStatus::Open);
    assert!(genuine_detail.notes.iter().any(|n| {
        n.kind == NoteKind::Decision
            && n.text
                .starts_with("decision: review: fail (failed CI checks)")
            && n.text.contains("validate, rust-test")
    }));
    assert!(
        !mac_pro
            .runner
            .spawns()
            .iter()
            .any(|s| s.spec.title.starts_with("review ")),
        "no Review LLM should spawn on Tick 1: {:?}",
        mac_pro.runner.spawns()
    );

    // Tick 2 (t0 + 65s):
    // - For t_pass, ci-dispatcher posted ci/circleci: validate (PENDING) while
    //   rust-controllers still awaits its fallback -> still `only_billing_refused_failures()`,
    //   continues deferring without bouncing.
    // - For t_fb_fail, CircleCI fallback genuinely failed -> `only_billing_refused_failures()`
    //   is now false -> immediately bounces to `open` (`failed_checks_bounced`).
    let mut pr_partial = billing_refused_pr(&pr_fallback_pass_url, pass_oid);
    pr_partial.checks = Checks::Failed(vec!["rust-controllers".to_owned()]);
    shared_gh.put(pr_partial);

    let mut pr_fb_failed = open_pr(
        &pr_fallback_fail_url,
        fail_oid,
        MergeState::Waits,
        Checks::Failed(vec![
            "validate".to_owned(),
            "ci/circleci: validate".to_owned(),
        ]),
    );
    pr_fb_failed.draft = true;
    shared_gh.put(pr_fb_failed);

    server.advance(TimeDelta::seconds(65));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let pass_detail_t2 = server.user_client().task(&t_pass).await.unwrap();
    assert_eq!(
        pass_detail_t2.task.status,
        TaskStatus::Review,
        "partial fallback arrival must continue deferring in review"
    );
    let fb_fail_detail = server.user_client().task(&t_fb_fail).await.unwrap();
    assert_eq!(
        fb_fail_detail.task.status,
        TaskStatus::Open,
        "genuine CircleCI fallback failure must bounce to open"
    );
    let fb_fail_runs = server
        .user_client()
        .list_runs(&RunFilter {
            task: Some(t_fb_fail.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        fb_fail_runs
            .iter()
            .any(|r| r.outcome.as_ref().and_then(|o| o["status"].as_str())
                == Some("failed_checks_bounced")),
        "expected failed_checks_bounced once CircleCI fallback failed: {fb_fail_runs:?}"
    );

    // Tick 3 (t0 + 190s, past the 2nd-step 120s adaptive deferral backoff): both CircleCI
    // fallback statuses pass -> t_pass spawns LLM Review with `ci_verified_head` in pre-packed
    // context!
    let mut pr_passed = open_pr(
        &pr_fallback_pass_url,
        pass_oid,
        MergeState::Clean,
        Checks::Passed,
    );
    pr_passed.passed_checks = vec![
        "ci/circleci: validate".to_owned(),
        "ci/circleci: rust-controllers".to_owned(),
    ];
    pr_passed.billing_refused_checks = vec!["rust-controllers".to_owned(), "validate".to_owned()];
    shared_gh.put(pr_passed);

    server.advance(TimeDelta::seconds(125));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();

    let review_spawns: Vec<_> = mac_pro
        .runner
        .spawns()
        .into_iter()
        .filter(|s| s.spec.title.starts_with("review "))
        .collect();
    assert_eq!(review_spawns.len(), 1, "{review_spawns:?}");
    assert!(
        review_spawns[0].spec.title.contains(t_pass.as_str()),
        "{:?}",
        review_spawns[0]
    );
    assert!(
        review_spawns[0].spec.prompt.contains(&format!(
            "ci_verified_head: {pass_oid} | passed_checks: ci/circleci: validate, ci/circleci: rust-controllers"
        )),
        "{}",
        review_spawns[0].spec.prompt
    );

    // Cap expiry: when billing-refused 0-step GHA checks remain unresolved past the 15-minute
    // `review_ci_wait` window, proceed to LLM review without spuriously bouncing back to a
    // worker (preserving agent-board-1039's non-bounce guarantee).
    let board_b = server
        .create_autopilot_board("factory-billing-cap", 2)
        .await;
    shared_gh.put(billing_refused_pr(&pr_cap_expire_url, expire_oid));
    let t_expire = park_task(
        &board_b,
        "Billing-refused PR whose fallback never arrives",
        &pr_cap_expire_url,
    )
    .await;
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Immediately: deferred at $0, stays in review.
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        server
            .user_client()
            .task(&t_expire)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Review
    );
    assert_eq!(
        mac_pro
            .runner
            .spawns()
            .iter()
            .filter(|s| s.spec.title.starts_with("review "))
            .count(),
        1
    );

    // Advance past 15-minute `review_ci_wait`: proceeds to LLM review without bouncing to open.
    server.advance(TimeDelta::minutes(15) + TimeDelta::seconds(1));
    assert!(mac_pro.daemon.send_heartbeat(server.now()).await.unwrap());
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let review_spawns_after: Vec<_> = mac_pro
        .runner
        .spawns()
        .into_iter()
        .filter(|s| s.spec.title.starts_with("review "))
        .collect();
    assert_eq!(
        review_spawns_after.len(),
        2,
        "billing-refused PR must proceed to LLM review once wait cap expires: {review_spawns_after:?}"
    );
    assert!(
        review_spawns_after[1]
            .spec
            .title
            .contains(t_expire.as_str())
    );
    assert!(
        !review_spawns_after[1]
            .spec
            .prompt
            .contains("ci_verified_head:"),
        "unresolved billing-refused CI must not claim ci_verified_head"
    );
    assert_eq!(
        server
            .user_client()
            .task(&t_expire)
            .await
            .unwrap()
            .task
            .status,
        TaskStatus::Review
    );
}

#[tokio::test]
async fn shared_pr_stale_head_voids_in_place_dispatches_fresh_review_and_merges() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("alpha-shared", 3).await;
    let user = server.user_client();

    let shared_pr = format!("https://{REPO}/pull/278");
    let head_1 = "08897bb9e98788c1ce733bdb92dc09a3244b907a";
    let head_2 = "b54d6d571bdb4001ada79b45d18d79df7070406f";
    let shared_gh = FakeGh::default();
    shared_gh.put(open_pr(
        &shared_pr,
        head_2,
        MergeState::Clean,
        Checks::Passed,
    ));

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // Task A passed on old head_1; Task B is still in Doing (working on head_2 fix).
    let task_a = make_reviewed_task(
        &server,
        &board,
        "Shared PR stale-pass Task A",
        &format!("review: pass. Verified A.\ncheck: pytest => 0\nhead: {head_1}\npr: {shared_pr}"),
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    let worker_b: AgentId = "antigravity:worker-b-mac-pro".parse().unwrap();
    let worker_b_client = server.device_client(&mac_pro.token, Some(worker_b.clone()));
    worker_b_client
        .register(&RegisterAgent {
            id: worker_b.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker-b".into()),
            repo: Some(REPO.into()),
            branch: Some("task/shared-b".into()),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
    let task_b = user
        .create_task(&CreateTask {
            agent: "t3:admin".parse().unwrap(),
            board: board.clone(),
            title: "Shared PR rework Task B".into(),
            body: "Fix shared PR".into(),
            acceptance: "pytest".into(),
            priority: Priority::P1,
            parent: None,
            blockers: Vec::new(),
            auto: Some(true),
            not_before: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            size: None,
            proposal: None,
            origin: None,
            rank: None,
            rank_top: false,
            claim: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
        })
        .await
        .unwrap()
        .id;
    let claimed_b = worker_b_client
        .claim_task(&task_b, false, None, false)
        .await
        .unwrap();
    worker_b_client
        .add_note(
            &task_b,
            &AddNote {
                agent: worker_b.clone(),
                kind: NoteKind::Note,
                text: format!("Working on fix commit {head_2} in {shared_pr}."),
            },
        )
        .await
        .unwrap();

    // Negative control: while Task B is still in Doing, reconciling Task A MUST hold without
    // prematurely voiding Task A's standing pass!
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let task_a_while_doing = user.task(&task_a).await.unwrap();
    assert_eq!(task_a_while_doing.task.status, TaskStatus::Review);
    assert!(
        !task_a_while_doing
            .notes
            .iter()
            .any(|n| n.text.starts_with("decision: review: void (re-review).")),
        "must not prematurely void Task A while sibling Task B is still in Doing: {:?}",
        task_a_while_doing.notes
    );
    let waiting_merges_a = user
        .list_runs(&RunFilter {
            task: Some(task_a.clone()),
            kind: Some(RunKind::Merge),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        waiting_merges_a.len(),
        1,
        "Task A merge should be parked in waiting_external while Task B is Doing: {waiting_merges_a:?}"
    );
    assert_eq!(waiting_merges_a[0].state, RunState::WaitingExternal);

    // Now Task B finishes work, moves to Review, and passes review on head_2!
    worker_b_client
        .update_task(
            &task_b,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_b.clone(), claimed_b.version)
            },
        )
        .await
        .unwrap();
    worker_b_client
        .set_state(
            &worker_b,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    let rev_b: AgentId = "antigravity:reviewer-b-mac-pro".parse().unwrap();
    let rev_b_client = server.device_client(&mac_pro.token, Some(rev_b.clone()));
    rev_b_client
        .register(&RegisterAgent {
            id: rev_b.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("reviewer-b".into()),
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
    let dispatch_client =
        server.device_client(&mac_pro.token, Some("dispatch:mac-pro".parse().unwrap()));
    let rev_b_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_b.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".into(),
            agent_id: Some(rev_b.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some(format!("review {task_b}")),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    rev_b_client
        .add_note(
            &task_b,
            &AddNote {
                agent: rev_b.clone(),
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Verified B on new head.\ncheck: pytest => 0\nhead: {head_2}\npr: {shared_pr}"
                ),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &rev_b_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Tick 1 after Task B passes on head_2: Task B's merge runs, sees Task A's stale pass
    // on head_1 while all sharing tasks are in Review, and voids Task A in place for
    // re-review (keeping Task A in Review, NOT Open).
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let task_a_voided = user.task(&task_a).await.unwrap();
    assert_eq!(
        task_a_voided.task.status,
        TaskStatus::Review,
        "stale shared-PR task must stay in Review (never released to Open)"
    );
    assert!(
        task_a_voided
            .notes
            .iter()
            .any(|n| n.text.starts_with("decision: review: void (re-review).")),
        "stale shared-PR task A must receive an in-place re-review void note: {:?}",
        task_a_voided.notes
    );
    assert!(
        !shared_gh
            .calls()
            .iter()
            .any(|c| c.starts_with(&format!("merge {shared_pr}"))),
        "must not merge before Task A re-verifies on head_2"
    );

    // Sweeper + next tick: board-server automatically cancels Task A's obsolete waiting_external
    // merge run and dispatches a fresh RunKind::Review for Task A!
    server.advance(TimeDelta::seconds(5));
    server.run_sweeper_once().await;
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let review_runs_a = user
        .list_runs(&RunFilter {
            task: Some(task_a.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        review_runs_a.len() >= 2,
        "expected board-server to automatically dispatch a fresh RunKind::Review for Task A after in-place re-review void: {review_runs_a:?}"
    );
    let fresh_rev = review_runs_a
        .iter()
        .find(|r| r.state == RunState::Running || r.state == RunState::Starting)
        .expect("fresh review run for Task A should be active");
    let fresh_rev_agent = fresh_rev
        .agent_id
        .clone()
        .expect("fresh review run should have an agent_id");
    let fresh_rev_client = server.device_client(&mac_pro.token, Some(fresh_rev_agent.clone()));
    fresh_rev_client
        .register(&RegisterAgent {
            id: fresh_rev_agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("fresh-reviewer-a".into()),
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
    fresh_rev_client
        .add_note(
            &task_a,
            &AddNote {
                agent: fresh_rev_agent,
                kind: NoteKind::Decision,
                text: format!(
                    "review: pass. Re-verified A on head_2.\ncheck: pytest => 0\nhead: {head_2}\npr: {shared_pr}"
                ),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &fresh_rev.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Next reconcile: Task A's fresh pass merges the shared PR ONCE and closes Task A;
    // advancing past Task B's merge backoff closes Task B Done as well!
    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.task(&task_a).await.unwrap().task.status,
        TaskStatus::Done,
        "Task A must merge shared PR and close Done once re-reviewed on head_2"
    );
    let merge_calls: Vec<_> = shared_gh
        .calls()
        .into_iter()
        .filter(|c| c == &format!("merge {shared_pr} {head_2}"))
        .collect();
    assert_eq!(
        merge_calls.len(),
        1,
        "shared PR must be merged exactly once"
    );

    server.advance(TimeDelta::minutes(2));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.task(&task_b).await.unwrap().task.status,
        TaskStatus::Done,
        "Task B must observe merged shared PR and close Done"
    );
}

#[tokio::test]
async fn unclear_pr_auto_bounces_once_for_rereview_then_blocks_with_ask_on_repeat() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("beta-unclear", 2).await;
    let user = server.user_client();

    let shared_gh = FakeGh::default();
    let mut mac_pro = spawn_device_node(&server, "mac-pro", 12, 1, Some(shared_gh.clone()));
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // Attempt 1: review judge writes an out-of-board PR URL.
    let task_id = make_reviewed_task(
        &server,
        &board,
        "Cross-repo PR task",
        "review: pass. Verified cross-repo change.\ncheck: true => 0\npr: https://github.com/other/external/pull/7",
        "mac-pro",
        &mac_pro.token,
    )
    .await;

    // Tick 1: Merge hits PassedPr::Unclear, posts finding + in-place re-review void (keeping
    // task in Review), and finishes RunState::Succeeded with status "unclear" (zero Failed).
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let detail_1 = user.task(&task_id).await.unwrap();
    assert_eq!(detail_1.task.status, TaskStatus::Review);
    assert!(
        detail_1
            .notes
            .iter()
            .any(|n| n.kind == NoteKind::Finding && n.text.contains("unclear pr:")),
        "expected unclear PR finding note: {:?}",
        detail_1.notes
    );
    assert!(
        detail_1
            .notes
            .iter()
            .any(|n| n.text.starts_with("decision: review: void (re-review).")),
        "expected automatic in-place re-review void on first unclear PR: {:?}",
        detail_1.notes
    );
    let failed_runs = user
        .list_runs(&RunFilter {
            state: Some(RunState::Failed),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(failed_runs.is_empty(), "must never record Failed runs");

    // Tick 2: board-server automatically dispatches a fresh RunKind::Review (NOT another
    // Merge) whose brief names `Board repos (dispatcher auto-merge scope):`!
    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let merge_runs_after_bounce = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Merge),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        merge_runs_after_bounce.len(),
        1,
        "must not re-run Merge while fresh review is pending"
    );
    let review_spawns: Vec<_> = mac_pro
        .runner
        .spawns()
        .into_iter()
        .filter(|s| s.spec.title.starts_with("review "))
        .collect();
    assert_eq!(
        review_spawns.len(),
        1,
        "expected automatic fresh review spawn after first unclear PR: {review_spawns:?}"
    );
    assert!(
        review_spawns[0]
            .spec
            .prompt
            .contains("Board repos (dispatcher auto-merge scope):"),
        "review brief must include board repos auto-merge scope: {}",
        review_spawns[0].spec.prompt
    );

    // Attempt 2 (repeat unclear PR): the re-review judge STILL outputs an out-of-board PR URL.
    let review_runs = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    let bounce_run = review_runs
        .iter()
        .find(|r| r.state == RunState::Running || r.state == RunState::Starting)
        .expect("re-review run should be active");
    let bounce_agent = bounce_run
        .agent_id
        .clone()
        .expect("re-review run should have agent_id");
    let bounce_client = server.device_client(&mac_pro.token, Some(bounce_agent.clone()));
    bounce_client
        .register(&RegisterAgent {
            id: bounce_agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("reviewer-bounce".into()),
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
    bounce_client
        .add_note(
            &task_id,
            &AddNote {
                agent: bounce_agent,
                kind: NoteKind::Decision,
                text: "review: pass. Still naming foreign PR.\ncheck: true => 0\npr: https://github.com/other/external/pull/8".into(),
            },
        )
        .await
        .unwrap();
    let dispatch_client =
        server.device_client(&mac_pro.token, Some("dispatch:mac-pro".parse().unwrap()));
    dispatch_client
        .update_run(
            &bounce_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // Tick 3: Merge detects repeated unclear PR in the same review round -> does NOT loop
    // re-reviews; instead creates an action ask and blocks the task!
    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let detail_blocked = user.task(&task_id).await.unwrap();
    assert_eq!(
        detail_blocked.task.status,
        TaskStatus::Blocked,
        "repeated unclear PR must move task to Blocked with an ask instead of stranding in Review: {detail_blocked:?}"
    );
    assert!(
        detail_blocked
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains("unclear PR")),
        "blocked_reason must cite unclear PR ask: {:?}",
        detail_blocked.task.blocked_reason
    );
    let open_asks = user.asks(Some("open"), Some(&board), None).await.unwrap();
    let ask = open_asks
        .iter()
        .find(|a| a.task.as_ref() == Some(&task_id))
        .expect("expected open action ask for repeated unclear PR");
    assert!(
        ask.question.contains("Reason: only-me"),
        "ask must cite policy reason: {}",
        ask.question
    );

    // User answers "Re-run review judge": housekeeping delivers the answer, voids the stale
    // pass in place, and returns the task to Review; a judge then posts `pr: none` and the
    // task closes Done!
    user.answer(ask.id, "Re-run review judge").await.unwrap();
    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let detail_resumed = user.task(&task_id).await.unwrap();
    assert_eq!(
        detail_resumed.task.status,
        TaskStatus::Review,
        "answering 'Re-run review judge' must return task to Review: {detail_resumed:?}"
    );
    let reviewer_id: AgentId = "antigravity:reviewer-1-mac-pro".parse().unwrap();
    let reviewer_client = server.device_client(&mac_pro.token, Some(reviewer_id.clone()));
    reviewer_client
        .add_note(
            &task_id,
            &AddNote {
                agent: reviewer_id,
                kind: NoteKind::Decision,
                text:
                    "review: pass. Merged out-of-board PR and verified.\ncheck: true => 0\npr: none"
                        .into(),
            },
        )
        .await
        .unwrap();
    for run in user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            ..RunFilter::default()
        })
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.state.is_live())
    {
        dispatch_client
            .update_run(
                &run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
    }
    server.advance(TimeDelta::seconds(5));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.task(&task_id).await.unwrap().task.status,
        TaskStatus::Done,
        "corrected pr: none pass must close the task Done"
    );
}

#[tokio::test]
async fn answered_ask_on_after_merge_blocked_task_resumes_review_and_redispatches_after_merge() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("dotfiles", 2).await;
    let user = server.user_client();

    let mut mac_pro = spawn_device_node(&server, "mac-pro", 8, 0, None);
    mac_pro.daemon.send_heartbeat(server.now()).await.unwrap();

    // 1. Ended worker parked task in `review`, pre-merge judge passed with after-merge
    //    checks, dispatcher wrote AFTER_MERGE_READY_NOTE, and after-merge judge blocked the
    //    task via an ask before exiting (reproducing `dotfiles-1172`).
    let worker_id: AgentId = "antigravity:worker-562b".parse().unwrap();
    let pre_judge_id: AgentId = "antigravity:pre-judge-1".parse().unwrap();
    let am_judge_id: AgentId = "antigravity:am-judge-0abd".parse().unwrap();
    for id in [&worker_id, &pre_judge_id, &am_judge_id] {
        server
            .device_client(&mac_pro.token, Some(id.clone()))
            .register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: "mac-pro".parse().unwrap(),
                role: AgentRole::Worker,
                title: Some(id.to_string()),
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
    }

    let task_id = server
        .add_ready_task(&board, "Apply dotfiles config after merge")
        .await;
    let worker_client = server.device_client(&mac_pro.token, Some(worker_id.clone()));
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    let in_review = worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Review),
                ..update_task_base(worker_id.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    worker_client
        .set_state(
            &worker_id,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let dispatch_client =
        server.device_client(&mac_pro.token, Some("dispatch:mac-pro".parse().unwrap()));
    dispatch_client
        .register(&RegisterAgent {
            id: "dispatch:mac-pro".parse().unwrap(),
            runtime: Runtime::Antigravity,
            device: "mac-pro".parse().unwrap(),
            role: AgentRole::Coordinator,
            title: Some("dispatch:mac-pro".into()),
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
    let pre_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".into(),
            agent_id: Some(pre_judge_id.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("pre-merge review".into()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    let pre_judge_client = server.device_client(&mac_pro.token, Some(pre_judge_id.clone()));
    let pass_note = pre_judge_client
        .add_note(
            &task_id,
            &AddNote {
                agent: pre_judge_id.clone(),
                kind: NoteKind::Decision,
                text: "review: pass. Clean PR.\ncheck: true => 0\npr: https://github.com/org/repo/pull/572\nafter merge: apply dotfiles on mac-pro".into(),
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &pre_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    dispatch_client
        .add_note(
            &task_id,
            &AddNote {
                agent: "dispatch:mac-pro".parse().unwrap(),
                kind: NoteKind::Note,
                text: format!(
                    "note: merged; waiting for after-merge checks (pass #{}):\npr: https://github.com/org/repo/pull/572\ncommit: {MERGE_COMMIT}\nbase: main\nleft: apply dotfiles on mac-pro",
                    pass_note.id
                ),
            },
        )
        .await
        .unwrap();

    let am_run = dispatch_client
        .create_run(&CreateRun {
            task_id: Some(task_id.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".into(),
            agent_id: Some(am_judge_id.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("after-merge review".into()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    let am_judge_client = server.device_client(&mac_pro.token, Some(am_judge_id.clone()));
    let ask = am_judge_client
        .create_ask(&CreateAsk {
            agent: am_judge_id.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Reason: only-me — target host offline; bring online?".into(),
            options: vec!["Bring host online and apply".into(), "Skip".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    am_judge_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}: host offline", ask.ask.id)),
                ..update_task_base(am_judge_id.clone(), in_review.version)
            },
        )
        .await
        .unwrap();
    dispatch_client
        .update_run(
            &am_run.id,
            &UpdateRun {
                state: Some(RunState::Succeeded),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    // User answers the ask after bringing the host online.
    user.answer(ask.ask.id, "Bring host online and apply")
        .await
        .unwrap();

    // Reconcile 1: housekeeping delivers the answer and moves `blocked -> review`
    // (preserving the standing `review: pass` and `AFTER_MERGE_READY_NOTE`, NOT `open`).
    server.advance(TimeDelta::seconds(10));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let resumed = user.task(&task_id).await.unwrap();
    assert_eq!(
        resumed.task.status,
        TaskStatus::Review,
        "after-merge blocked task must return to Review (not stay Blocked or reopen Open): {resumed:?}"
    );
    assert_eq!(resumed.task.owner, Some(worker_id));
    assert!(
        resumed.notes.iter().any(|n| {
            n.kind == NoteKind::Decision
                && n.text.contains(&format!("ask #{}", ask.ask.id))
                && n.text.contains("Bring host online and apply")
        }),
        "expected Trail Rule decision note recording the answer: {:?}",
        resumed.notes
    );

    // Reconcile 2: board-server immediately schedules a fresh after-merge `RunKind::Review`
    // judge (not a worker and not a pre-merge review)!
    server.advance(TimeDelta::seconds(10));
    mac_pro.daemon.reconcile(server.now()).await.unwrap();
    let am_spawns: Vec<_> = mac_pro
        .runner
        .spawns()
        .into_iter()
        .filter(|s| s.spec.title.starts_with("after-merge "))
        .collect();
    assert_eq!(
        am_spawns.len(),
        1,
        "expected fresh after-merge review judge spawn after task resumed to review: {:?}",
        mac_pro.runner.spawns()
    );
}

#[tokio::test]
async fn renew_runs_cancels_waiting_external_worker_when_task_paused_auto_false_without_open_ask() {
    let server = TestServer::start().await;
    let board = server.create_autopilot_board("vps", 1).await;
    let user = server.user_client();

    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 0, None);
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    let task_id = server
        .add_ready_task(&board, "Long-running VPS task to pause")
        .await;

    // 1. Daemon claims and spawns a managed ACP worker (holding 2 weight units).
    server.advance(TimeDelta::seconds(5));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_air.runner.spawns();
    assert_eq!(spawns.len(), 1, "expected 1 worker spawn: {spawns:?}");
    let native_id = spawns[0].handle.native_id.clone();
    let worker_runs = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Worker),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(worker_runs.len(), 1);
    let run_id = worker_runs[0].id.clone();
    let worker_agent = worker_runs[0]
        .agent_id
        .clone()
        .expect("worker run should carry agent_id");

    // Worker claims task, files an ask, parks task `blocked`, and goes `RunnerState::Idle`.
    let worker_client = server.device_client(&mac_air.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-air".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("vps worker".into()),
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
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    let ask = worker_client
        .create_ask(&CreateAsk {
            agent: worker_agent.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Pause for later or keep going?".into(),
            options: vec!["Pause for later".into(), "Keep going".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    let blocked = worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();

    mac_air.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runs: Some(1),
            workdir: None,
            reason: None,
            runtime: None,
        },
    );

    // 2. While ask is open, renew_runs moves the run to `waiting_external` and keeps it live.
    server.advance(TimeDelta::seconds(30));
    mac_air.daemon.renew_runs(server.now()).await.unwrap();
    let waiting = user.get_run(&run_id).await.unwrap();
    assert_eq!(waiting.state, RunState::WaitingExternal);
    assert!(
        mac_air.daemon.state.managed_runs.contains_key(&run_id),
        "worker with open ask must stay tracked in managed_runs"
    );

    // 3. User answers "Pause for later"; sticky wake delivers, worker sets `auto = false`
    //    (still `blocked`, no open ask), and goes `Idle` again.
    user.answer(ask.ask.id, "Pause for later").await.unwrap();
    server.advance(TimeDelta::seconds(5));
    mac_air
        .daemon
        .poll_sticky_wakes(server.now())
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                auto: Some(false),
                blocked_reason: Some("paused by user for later (WIP checkpoint kept)".into()),
                ..update_task_base(worker_agent.clone(), blocked.version)
            },
        )
        .await
        .unwrap();

    // 4. Next renew_runs cancels the waiting_external run, frees managed_runs + capacity
    //    ledger, and records a Trail Rule drop!
    server.advance(TimeDelta::seconds(30));
    mac_air.daemon.renew_runs(server.now()).await.unwrap();
    let cancelled = user.get_run(&run_id).await.unwrap();
    assert_eq!(
        cancelled.state,
        RunState::Cancelled,
        "waiting_external worker on paused auto=false task must be cancelled: {cancelled:?}"
    );
    assert!(
        cancelled
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("auto=false")),
        "expected cancellation reason citing auto=false: {cancelled:?}"
    );
    assert!(
        !mac_air.daemon.state.managed_runs.contains_key(&run_id),
        "cancelled worker must be removed from managed_runs to release capacity"
    );
    let active_runs = user
        .list_runs(&RunFilter {
            device: Some("mac-air".parse().unwrap()),
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        active_runs.is_empty(),
        "no active runs should remain holding mac-air capacity: {active_runs:?}"
    );

    // 5. Reconcile must NOT reopen the paused `auto = false` task via AnswerGoneAsker!
    server.advance(TimeDelta::seconds(30));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let still_paused = user.task(&task_id).await.unwrap();
    assert_eq!(still_paused.task.status, TaskStatus::Blocked);
    assert!(!still_paused.task.auto);
}

#[tokio::test]
async fn reconcile_preserves_waiting_worker_on_paused_task_until_pending_sticky_wakes_delivered() {
    use board::local_db::LocalRunRecord;
    use board_proto::SteerRunRequest;

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("vps", 1).await;
    let user = server.user_client();

    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 0, None);
    let t3_runner = FakeRunner::new("t3");
    let clock_ref = server.clock.clone();
    let t3_registry = RunnerRegistry::new()
        .with_runner(Arc::new(mac_air.runner.clone()))
        .with_runner(Arc::new(t3_runner.clone()));
    mac_air.daemon = Daemon::new(
        Ctx {
            home: Home::at(mac_air._dir.path().join("home")),
            device: "mac-air".parse().unwrap(),
            client: server.device_client(&mac_air.token, None),
            config: Config {
                server: Some(server.url.clone()),
                device: Some("mac-air".parse().unwrap()),
                weight_units: Some(4),
                reserve_runs: Some(0),
                projects: BTreeMap::from([(REPO.to_owned(), mac_air.project.clone())]),
                dispatch_mode: DispatchMode::Auto,
                ..Config::default()
            },
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_runner_registry(t3_registry)
    .with_gh(FakeGh::default())
    .with_clock(Arc::new(move || clock_ref.now()));
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    let task_id = server
        .add_ready_task(&board, "Paused auto=false task with incoming wakes")
        .await;

    // 1. Daemon claims and spawns a managed ACP worker.
    server.advance(TimeDelta::seconds(5));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_air.runner.spawns();
    assert_eq!(spawns.len(), 1);
    let native_id = spawns[0].handle.native_id.clone();
    let worker_runs = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Worker),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(worker_runs.len(), 1);
    let run_id = worker_runs[0].id.clone();
    let worker_agent = worker_runs[0]
        .agent_id
        .clone()
        .expect("worker run should carry agent_id");

    // Worker claims task, files an ask, parks task `blocked` with `auto = false`, and goes Idle.
    let worker_client = server.device_client(&mac_air.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-air".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("vps worker".into()),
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
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    let ask = worker_client
        .create_ask(&CreateAsk {
            agent: worker_agent.clone(),
            board: board.clone(),
            task: Some(task_id.clone()),
            kind: board_proto::AskKind::Decision,
            question: "Pause or keep going?".into(),
            options: vec!["Keep going".into(), "Pause".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                auto: Some(false),
                blocked_reason: Some(format!("waiting on ask #{}", ask.ask.id)),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    mac_air.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runs: Some(1),
            workdir: None,
            reason: None,
            runtime: None,
        },
    );

    // Move run to `waiting_external` via full `reconcile(now)` while the ask is open.
    server.advance(TimeDelta::seconds(15));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::WaitingExternal
    );

    // 2. User answers the ask (ask closes, creating an undelivered `answered` sticky wake).
    //    Full `reconcile(now)` runs `renew_runs` BEFORE `poll_sticky_wakes`: the guard must
    //    preserve the run during `renew_runs` and deliver the answer in `poll_sticky_wakes`!
    user.answer(ask.ask.id, "Keep going with fix")
        .await
        .unwrap();
    server.advance(TimeDelta::seconds(15));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::WaitingExternal,
        "reconcile(now) must NOT cancel waiting worker before delivering answered sticky wake"
    );
    assert!(
        mac_air.daemon.state.managed_runs.contains_key(&run_id),
        "worker must stay in managed_runs while answered sticky wake is delivered"
    );
    assert!(
        mac_air.runner.cancels().is_empty(),
        "runner must NOT be closed before answered sticky wake delivery"
    );
    assert!(
        mac_air
            .runner
            .sends()
            .iter()
            .any(|s| s.message.text.contains("Keep going with fix")),
        "expected answered sticky wake to be delivered in the same reconcile tick: {:?}",
        mac_air.runner.sends()
    );

    // 3. Steer wake on a `blocked` + `auto = false` task with no open ask: full `reconcile(now)`
    //    must again preserve the run through `renew_runs` and deliver the steer message!
    user.steer_run(
        &run_id,
        &SteerRunRequest {
            message: "Please save checkpoint before pausing".into(),
        },
    )
    .await
    .unwrap();
    server.advance(TimeDelta::seconds(15));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::WaitingExternal,
        "reconcile(now) must NOT cancel waiting worker before delivering steer sticky wake"
    );
    assert!(
        mac_air.runner.sends().iter().any(|s| s
            .message
            .text
            .contains("Please save checkpoint before pausing")),
        "expected steer sticky wake to be delivered in the same reconcile tick: {:?}",
        mac_air.runner.sends()
    );

    // 4. Untracked local run path (`reconcile_stale_local_runs`): a non-ACP worker in
    //    `local_runs` with a pending steer wake must NOT be cancelled until delivered.
    let untracked_agent: AgentId = "t3:untracked-wake-worker".parse().unwrap();
    let untracked_client = server.device_client(&mac_air.token, Some(untracked_agent.clone()));
    untracked_client
        .register(&RegisterAgent {
            id: untracked_agent.clone(),
            runtime: Runtime::Claude,
            device: "mac-air".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("untracked wake worker".into()),
            repo: Some(REPO.into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    let untracked_task = server
        .add_ready_task(&board, "Untracked paused task with steer wake")
        .await;
    let ut_claimed = untracked_client
        .task_action(&untracked_task, "claim")
        .await
        .unwrap();
    untracked_client
        .update_task(
            &untracked_task,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                auto: Some(false),
                blocked_reason: Some("paused".into()),
                ..update_task_base(untracked_agent.clone(), ut_claimed.version)
            },
        )
        .await
        .unwrap();
    let air_client = server.device_client(&mac_air.token, None);
    let untracked_run = air_client
        .create_run(&CreateRun {
            task_id: Some(untracked_task.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "t3".into(),
            agent_id: Some(untracked_agent.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("untracked t3 worker".into()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    air_client
        .update_run(
            &untracked_run.id,
            &UpdateRun {
                state: Some(RunState::WaitingExternal),
                lease_ttl_secs: Some(600),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();
    t3_runner.set_status(
        "t3-session-wake",
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runs: Some(1),
            workdir: None,
            reason: None,
            runtime: None,
        },
    );
    mac_air
        .daemon
        .db()
        .upsert_local_run(&LocalRunRecord {
            run_id: untracked_run.id.as_str().to_owned(),
            task_id: Some(untracked_task.clone()),
            board: board.clone(),
            kind: "worker".into(),
            runner: "t3".into(),
            session_id: Some("t3-session-wake".into()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: Some(server.now() + TimeDelta::minutes(10)),
            created_at: server.now() - TimeDelta::seconds(30),
            updated_at: server.now() - TimeDelta::seconds(5),
            meta_json: None,
        })
        .unwrap();
    let steer_resp = user
        .steer_run(
            &untracked_run.id,
            &SteerRunRequest {
                message: "hold until wake acked".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        mac_air
            .daemon
            .reconcile_stale_local_runs(server.now())
            .await,
        0,
        "reconcile_stale_local_runs must preserve untracked waiting worker while sticky wake is pending"
    );
    assert_eq!(
        user.get_run(&untracked_run.id).await.unwrap().state,
        RunState::WaitingExternal
    );

    // Ack the untracked wake; next `reconcile(now)` cancels BOTH the managed paused worker
    // (no remaining wakes) and the untracked paused worker!
    user.ack_wake(steer_resp.wake_id).await.unwrap();
    server.advance(TimeDelta::seconds(15));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::Cancelled,
        "once all sticky wakes are delivered, reconcile(now) must cancel paused auto=false worker"
    );
    assert!(
        !mac_air.daemon.state.managed_runs.contains_key(&run_id),
        "cancelled worker must be removed from managed_runs"
    );
    assert_eq!(
        user.get_run(&untracked_run.id).await.unwrap().state,
        RunState::Cancelled,
        "once untracked wake is acked, reconcile(now) must cancel untracked paused worker"
    );
}

#[tokio::test]
async fn reconcile_preserves_quota_paused_waiting_worker_on_blocked_auto_false_task() {
    use board::local_db::LocalRunRecord;

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("vps", 1).await;
    let user = server.user_client();

    let mut mac_air = spawn_device_node(&server, "mac-air", 4, 0, None);
    let t3_runner = FakeRunner::new("t3");
    let clock_ref = server.clock.clone();
    let t3_registry = RunnerRegistry::new()
        .with_runner(Arc::new(mac_air.runner.clone()))
        .with_runner(Arc::new(t3_runner.clone()));
    mac_air.daemon = Daemon::new(
        Ctx {
            home: Home::at(mac_air._dir.path().join("home")),
            device: "mac-air".parse().unwrap(),
            client: server.device_client(&mac_air.token, None),
            config: Config {
                server: Some(server.url.clone()),
                device: Some("mac-air".parse().unwrap()),
                weight_units: Some(4),
                reserve_runs: Some(0),
                projects: BTreeMap::from([(REPO.to_owned(), mac_air.project.clone())]),
                dispatch_mode: DispatchMode::Auto,
                ..Config::default()
            },
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_runner_registry(t3_registry)
    .with_gh(FakeGh::default())
    .with_clock(Arc::new(move || clock_ref.now()));
    mac_air.daemon.send_heartbeat(server.now()).await.unwrap();

    let task_id = server
        .add_ready_task(&board, "Quota-paused worker task")
        .await;

    // 1. Daemon claims and spawns a managed ACP worker.
    server.advance(TimeDelta::seconds(5));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    let spawns = mac_air.runner.spawns();
    assert_eq!(spawns.len(), 1);
    let native_id = spawns[0].handle.native_id.clone();
    let worker_runs = user
        .list_runs(&RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Worker),
            ..RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(worker_runs.len(), 1);
    let run_id = worker_runs[0].id.clone();
    let worker_agent = worker_runs[0]
        .agent_id
        .clone()
        .expect("worker run should carry agent_id");

    // Worker claims task, sets task `blocked` with `auto = false` and NO open ask, sets
    // agent `Paused` with future `paused_until`, and goes Idle.
    let worker_client = server.device_client(&mac_air.token, Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            runtime: Runtime::Antigravity,
            device: "mac-air".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("quota worker".into()),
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
    let claimed = worker_client.task_action(&task_id, "claim").await.unwrap();
    worker_client
        .update_task(
            &task_id,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                auto: Some(false),
                blocked_reason: Some("waiting on usage limit reset".into()),
                ..update_task_base(worker_agent.clone(), claimed.version)
            },
        )
        .await
        .unwrap();
    let reset_at = server.now() + TimeDelta::seconds(90);
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_at),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    mac_air.runner.set_status(
        &native_id,
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runs: Some(1),
            workdir: None,
            reason: None,
            runtime: None,
        },
    );

    // 2. Full `reconcile(now)` while `paused_until > now` must preserve the run in
    //    `WaitingExternal` (NOT cancel it!).
    server.advance(TimeDelta::seconds(30));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::WaitingExternal,
        "reconcile(now) must preserve quota-paused waiting worker while paused_until > now"
    );
    assert!(mac_air.daemon.state.managed_runs.contains_key(&run_id));
    assert!(mac_air.runner.cancels().is_empty());

    // 3. Agent marked `Ended` while future `paused_until` is still preserved on the server:
    //    full `reconcile(now)` must STILL preserve the run.
    worker_client
        .set_state(
            &worker_agent,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    server.advance(TimeDelta::seconds(30));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::WaitingExternal,
        "reconcile(now) must preserve worker when ended agent still has future paused_until"
    );

    // 4. Untracked local run path (`reconcile_stale_local_runs`): a non-ACP worker whose
    //    agent has `paused_until > now` must also be preserved.
    let untracked_agent: AgentId = "t3:untracked-quota-worker".parse().unwrap();
    let untracked_client = server.device_client(&mac_air.token, Some(untracked_agent.clone()));
    untracked_client
        .register(&RegisterAgent {
            id: untracked_agent.clone(),
            runtime: Runtime::Claude,
            device: "mac-air".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("untracked quota worker".into()),
            repo: Some(REPO.into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    let untracked_task = server
        .add_ready_task(&board, "Untracked quota-paused task")
        .await;
    let ut_claimed = untracked_client
        .task_action(&untracked_task, "claim")
        .await
        .unwrap();
    untracked_client
        .update_task(
            &untracked_task,
            &UpdateTask {
                status: Some(TaskStatus::Blocked),
                auto: Some(false),
                blocked_reason: Some("waiting on quota reset".into()),
                ..update_task_base(untracked_agent.clone(), ut_claimed.version)
            },
        )
        .await
        .unwrap();
    untracked_client
        .set_state(
            &untracked_agent,
            &AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_at),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    let air_client = server.device_client(&mac_air.token, None);
    let untracked_run = air_client
        .create_run(&CreateRun {
            task_id: Some(untracked_task.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "mac-air".parse().unwrap(),
            runner: "t3".into(),
            agent_id: Some(untracked_agent.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("untracked quota t3 worker".into()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();
    air_client
        .update_run(
            &untracked_run.id,
            &UpdateRun {
                state: Some(RunState::WaitingExternal),
                lease_ttl_secs: Some(600),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();
    t3_runner.set_status(
        "t3-session-quota",
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runs: Some(1),
            workdir: None,
            reason: None,
            runtime: None,
        },
    );
    mac_air
        .daemon
        .db()
        .upsert_local_run(&LocalRunRecord {
            run_id: untracked_run.id.as_str().to_owned(),
            task_id: Some(untracked_task.clone()),
            board: board.clone(),
            kind: "worker".into(),
            runner: "t3".into(),
            session_id: Some("t3-session-quota".into()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: Some(server.now() + TimeDelta::minutes(10)),
            created_at: server.now() - TimeDelta::seconds(30),
            updated_at: server.now() - TimeDelta::seconds(5),
            meta_json: None,
        })
        .unwrap();
    assert_eq!(
        mac_air
            .daemon
            .reconcile_stale_local_runs(server.now())
            .await,
        0,
        "reconcile_stale_local_runs must preserve untracked quota-paused worker"
    );
    assert_eq!(
        user.get_run(&untracked_run.id).await.unwrap().state,
        RunState::WaitingExternal
    );

    // 5. Once `paused_until` has passed (still `blocked`, `auto = false`, no open ask, no
    //    pending sticky wakes), full `reconcile(now)` cancels both runs and releases capacity.
    server.advance(TimeDelta::seconds(40));
    mac_air.daemon.reconcile(server.now()).await.unwrap();
    assert_eq!(
        user.get_run(&run_id).await.unwrap().state,
        RunState::Cancelled,
        "after paused_until passes, reconcile(now) must cancel paused auto=false worker"
    );
    assert!(!mac_air.daemon.state.managed_runs.contains_key(&run_id));
    assert_eq!(
        user.get_run(&untracked_run.id).await.unwrap().state,
        RunState::Cancelled,
        "after paused_until passes, reconcile(now) must cancel untracked paused worker"
    );
}

#[tokio::test]
async fn reconcile_stale_local_runs_cancels_pre_running_acp_intent_without_orphaning() {
    use board::local_db::LocalRunRecord;
    use board_proto::ConflictKeySpec;

    let server = TestServer::start().await;
    let board = server.create_autopilot_board("factory", 2).await;
    let task_leased = server
        .add_ready_task(&board, "Stuck leased ACP intent")
        .await;
    let task_starting = server
        .add_ready_task(&board, "Stuck starting ACP without session")
        .await;
    let task_running = server.add_ready_task(&board, "Dead running ACP run").await;

    let mut node = spawn_device_node(&server, "worker-host", 8, 2, None);
    let dev_client = server.device_client(&node.token, None);
    let now = server.now();

    // 1. ACP run stuck in `Leased` on server + `Intent` locally (no session handle — e.g.
    //    `reconcile_budget` timed out during slow `git fetch` / worktree prep). Must become
    //    `Cancelled`, NOT `Orphaned` (`agent-board-1210`).
    let leased_acp = dev_client
        .create_run(&CreateRun {
            task_id: Some(task_leased.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "worker-host".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Leased),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("stuck leased acp".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: vec![ConflictKeySpec {
                key: format!("task:{task_leased}:work"),
                max: 1,
            }],
        })
        .await
        .unwrap();

    // 2. ACP run stuck in `Starting` on server + `Starting` locally with no session handle.
    //    Also never launched an agent turn -> `Cancelled`, NOT `Orphaned`.
    let starting_acp = dev_client
        .create_run(&CreateRun {
            task_id: Some(task_starting.clone()),
            board: Some(board.clone()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "worker-host".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Starting),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("stuck starting acp".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    // 3. ACP run that actually reached `Running` with a session handle whose process died ->
    //    must still be marked `Orphaned`.
    let running_acp = dev_client
        .create_run(&CreateRun {
            task_id: Some(task_running.clone()),
            board: Some(board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: "worker-host".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("dead running acp".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: Vec::new(),
        })
        .await
        .unwrap();

    for rec in [
        LocalRunRecord {
            run_id: leased_acp.id.to_string(),
            task_id: Some(task_leased.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Intent,
            lease_expires_at: leased_acp.lease_expires_at,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: starting_acp.id.to_string(),
            task_id: Some(task_starting.clone()),
            board: board.clone(),
            kind: "review".to_owned(),
            runner: "acp".to_owned(),
            session_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Starting,
            lease_expires_at: starting_acp.lease_expires_at,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
        LocalRunRecord {
            run_id: running_acp.id.to_string(),
            task_id: Some(task_running.clone()),
            board: board.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-dead-running".to_owned()),
            worktree_path: None,
            branch: None,
            cost_units: 2,
            pid: Some(999_999),
            process_identity: None,
            state: LocalRunState::Running,
            lease_expires_at: running_acp.lease_expires_at,
            created_at: now,
            updated_at: now,
            meta_json: None,
        },
    ] {
        node.daemon.db().upsert_local_run(&rec).unwrap();
    }

    let reconciled = node.daemon.reconcile_stale_local_runs(now).await;
    assert_eq!(reconciled, 3);

    let user = server.user_client();
    let leased_after = user.get_run(&leased_acp.id).await.unwrap();
    assert_eq!(
        leased_after.state,
        RunState::Cancelled,
        "pre-running Leased/Intent ACP run must be Cancelled, not Orphaned: {leased_after:?}"
    );
    assert!(
        leased_after.conflict_locks.is_empty(),
        "conflict locks must be released on cancel"
    );
    assert_eq!(
        node.daemon
            .db()
            .get_local_run(leased_acp.id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Cancelled
    );

    let starting_after = user.get_run(&starting_acp.id).await.unwrap();
    assert_eq!(
        starting_after.state,
        RunState::Cancelled,
        "pre-running Starting ACP run without session handle must be Cancelled, not Orphaned: {starting_after:?}"
    );
    assert_eq!(
        node.daemon
            .db()
            .get_local_run(starting_acp.id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Cancelled
    );

    let running_after = user.get_run(&running_acp.id).await.unwrap();
    assert_eq!(
        running_after.state,
        RunState::Orphaned,
        "dead Running ACP run must remain Orphaned: {running_after:?}"
    );
    assert_eq!(
        node.daemon
            .db()
            .get_local_run(running_acp.id.as_str())
            .unwrap()
            .unwrap()
            .state,
        LocalRunState::Orphaned
    );
}
