//! End-to-end integration tests verifying multi-repo board worker worktree selection across
//! both pull-dispatch (`POST /v1/dispatch/claim`) and legacy push-dispatch (`agent-board-1161`).

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use board::client::Client;
use board::config::{Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::deterministic_runner::DeterministicRunner;
use board::gh::{
    Checks, Gh, MergeState, MergeSubmit, PrState, PullRequest, ReviewDecision, Updated,
};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::runner::{FakeRunner, Runner, RunnerRegistry};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AddNote, AgentId, AgentRole, AgentState, AgentStateUpdate, CreateBoard, CreateLeases,
    CreateRun, CreateTask, DeviceName, DoneTask, EvidenceKind, NewEvidence, NoteKind, Priority,
    RegisterAgent, RunKind, RunOrigin, RunState, Runtime, TaskSize, TaskStatus, Timestamp,
    UpdateBoard, UpdateTask,
};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use futures_util::future::BoxFuture;
use tempfile::TempDir;
use tokio::net::TcpListener;

const PRIMARY_REPO: &str = "github.com/acme/research-lab";
const SECONDARY_REPO: &str = "github.com/acme/profiler";
const PAPERS_REPO: &str = "github.com/acme/papers";

fn t0() -> Timestamp {
    "2026-12-26T00:00:00Z".parse().unwrap()
}

fn git_ok(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {} in {} failed: {}",
        args.join(" "),
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn repo_with_origin(root: &Path, name: &str, marker_file: &str) -> PathBuf {
    let origin = root.join(format!("{name}-origin.git"));
    let repo = root.join(name);
    std::fs::create_dir_all(&origin).unwrap();
    git_ok(&origin, &["init", "--bare", "-b", "main"]);
    git_ok(
        root,
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::write(repo.join(marker_file), format!("{name}\n")).unwrap();
    git_ok(&repo, &["add", marker_file]);
    git_ok(&repo, &["commit", "-m", "initial"]);
    git_ok(&repo, &["push", "-u", "origin", "main"]);
    git_ok(&repo, &["remote", "set-head", "origin", "main"]);
    repo
}

#[derive(Clone, Default)]
struct NoopGh;

impl Gh for NoopGh {
    fn view<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        Box::pin(async move { bail!("unexpected gh view {pr}") })
    }

    fn ready<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { bail!("unexpected gh ready {pr}") })
    }

    fn merge<'a>(
        &'a self,
        _: &'a Path,
        pr: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>> {
        Box::pin(async move { bail!("unexpected gh merge {pr}") })
    }

    fn update_branch<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<Updated>> {
        Box::pin(async move { bail!("unexpected gh update_branch {pr}") })
    }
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
        bail!("unexpected direct T3::start_thread")
    }

    async fn send(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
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

    async fn thread_link(&self, id: &str) -> Result<Option<String>> {
        Ok(Some(format!("https://t3.test/threads/{id}")))
    }

    async fn threads_titled(&self, _: &Path, _: &str) -> Result<Vec<ListedThread>> {
        Ok(Vec::new())
    }

    async fn running_threads(&self, _: &Path) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

#[allow(clippy::too_many_arguments)]
async fn add_task(
    client: &Client,
    agent: &AgentId,
    board: &str,
    title: &str,
    body: &str,
    repo: Option<&str>,
) -> board_proto::TaskId {
    client
        .create_task(&CreateTask {
            agent: agent.clone(),
            board: board.parse().unwrap(),
            title: title.to_owned(),
            body: body.to_owned(),
            acceptance: "cargo test passes".to_owned(),
            priority: Priority::P2,
            blockers: Vec::new(),
            auto: Some(true),
            parent: None,
            not_before: None,
            claim: false,
            repo: repo.map(str::to_owned),
            weight: Some(board_proto::ResourceWeight::Light),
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
            size: Some(TaskSize::Xs),
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn pull_dispatch_creates_worker_worktree_in_matching_secondary_repo() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let all_repos_dev: DeviceName = "mac-both".parse().unwrap();
    let all_repos_token = state.create_device(&all_repos_dev, false).unwrap();
    let primary_only_dev: DeviceName = "mac-primary-only".parse().unwrap();
    let primary_only_token = state.create_device(&primary_only_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let user_client = Client::new(&base_url, user_token, Some(admin_agent.clone()), None).unwrap();
    user_client
        .register(&RegisterAgent {
            id: admin_agent.clone(),
            runtime: Runtime::Antigravity,
            device: user_dev,
            role: AgentRole::Coordinator,
            title: Some("admin".to_owned()),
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

    user_client
        .create_board(&CreateBoard {
            slug: "research".parse().unwrap(),
            title: "Research".to_owned(),
            goal: "Multi-repo worktree dispatch".to_owned(),
            repos: vec![
                PRIMARY_REPO.to_owned(),
                SECONDARY_REPO.to_owned(),
                PAPERS_REPO.to_owned(),
            ],
            autopilot: true,
            home_devices: vec![all_repos_dev.clone(), primary_only_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"research".parse().unwrap(),
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(4),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

    // Daemon 1: only has PRIMARY_REPO configured (missing SECONDARY_REPO).
    let fake_primary_only = Arc::new(FakeRunner::new("acp"));
    let mut primary_only_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(primary_only_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    primary_only_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    let mut primary_only_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-primary-only")),
            config: primary_only_cfg,
            client: Client::new(&base_url, primary_only_token, None, None).unwrap(),
            device: primary_only_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_primary_only) as Arc<dyn Runner>),
    );
    primary_only_daemon.send_heartbeat(now).await.unwrap();

    // Daemon 2: has both PRIMARY_REPO and SECONDARY_REPO configured.
    let fake_both = Arc::new(FakeRunner::new("acp"));
    let mut both_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(all_repos_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runs_at_once: std::num::NonZeroU32::new(4),
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    both_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    both_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut both_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-both")),
            config: both_cfg,
            client: Client::new(&base_url, all_repos_token, None, None).unwrap(),
            device: all_repos_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_both) as Arc<dyn Runner>),
    );
    both_daemon.send_heartbeat(now).await.unwrap();

    // Create 3 tasks targeting SECONDARY_REPO via explicit repo, title/body inference, and lease,
    // plus 1 task targeting PRIMARY_REPO whose body mentions ordinary prose "papers".
    let t_explicit = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Handle empty input",
        "Fix parser panic",
        Some(SECONDARY_REPO),
    )
    .await;
    let t_inferred = add_task(
        &user_client,
        &admin_agent,
        "research",
        "profiler: fix crash on empty trace",
        "Follow-up to research-1",
        None,
    )
    .await;
    let t_lease = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Guard trace reader",
        "Handle truncated records in src/reader.rs",
        None,
    )
    .await;
    let lease_res = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/reader.rs".to_owned()],
            task: Some(t_lease.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();
    user_client
        .release_lease(lease_res.leases[0].id)
        .await
        .unwrap();

    // First reconcile `primary_only_daemon`: it must NOT dispatch any of the three secondary-repo
    // tasks into PRIMARY_REPO!
    primary_only_daemon.reconcile(now).await.unwrap();
    assert!(
        fake_primary_only.spawns().is_empty(),
        "primary-only host must not dispatch secondary-repo tasks into PRIMARY_REPO"
    );

    // Add a primary-repo task whose prose mentions "papers" (must stay on PRIMARY_REPO).
    let t_primary = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Cache PDF summaries",
        "When summarizing papers, cache extracted text in SQLite.",
        None,
    )
    .await;

    // Reconcile `both_daemon` to claim and spawn the 3 secondary-repo tasks, and reconcile
    // `primary_only_daemon` to claim and spawn `t_primary` in PRIMARY_REPO (load-spreading
    // prefers the idle primary-only host for `t_primary` once `both_daemon` is busy).
    both_daemon.reconcile(now).await.unwrap();
    primary_only_daemon.reconcile(now).await.unwrap();
    let mut spawns = fake_both.spawns();
    spawns.extend(fake_primary_only.spawns());
    assert_eq!(
        spawns.len(),
        4,
        "expected all 4 tasks to spawn across the two daemons; both={:?}, primary_only={:?}",
        fake_both
            .spawns()
            .iter()
            .map(|s| (s.spec.metadata.get("task"), s.workdir.display().to_string()))
            .collect::<Vec<_>>(),
        fake_primary_only
            .spawns()
            .iter()
            .map(|s| (s.spec.metadata.get("task"), s.workdir.display().to_string()))
            .collect::<Vec<_>>(),
    );

    let by_task = |tid: &board_proto::TaskId| {
        spawns
            .iter()
            .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(tid.as_str()))
            .unwrap_or_else(|| panic!("missing spawn for {tid}"))
    };

    for (label, tid) in [
        ("explicit task.repo", &t_explicit),
        ("title-inferred secondary repo", &t_inferred),
        ("lease-inferred secondary repo", &t_lease),
    ] {
        let spawn = by_task(tid);
        assert!(
            spawn.workdir.join("SECONDARY.txt").exists(),
            "{label} ({tid}) must run in a secondary-repo worktree, got {}",
            spawn.workdir.display()
        );
        assert!(
            !spawn.workdir.join("PRIMARY.txt").exists(),
            "{label} ({tid}) must NOT run in the primary-repo worktree, got {}",
            spawn.workdir.display()
        );
        assert!(
            spawn
                .spec
                .prompt
                .contains(&format!("repo: {SECONDARY_REPO}")),
            "{label} ({tid}) prompt must name {SECONDARY_REPO}"
        );
    }

    let primary_spawn = by_task(&t_primary);
    assert!(
        primary_spawn.workdir.join("PRIMARY.txt").exists(),
        "primary task must run in primary-repo worktree, got {}",
        primary_spawn.workdir.display()
    );
    assert!(
        !primary_spawn.workdir.join("SECONDARY.txt").exists(),
        "primary task must NOT run in secondary-repo worktree"
    );

    server_task.abort();
}

#[tokio::test]
async fn push_dispatch_creates_worker_worktree_in_matching_secondary_repo() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let worker_dev: DeviceName = "mac-push".parse().unwrap();
    let worker_token = state.create_device(&worker_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let user_client = Client::new(&base_url, user_token, Some(admin_agent.clone()), None).unwrap();
    user_client
        .register(&RegisterAgent {
            id: admin_agent.clone(),
            runtime: Runtime::Antigravity,
            device: user_dev,
            role: AgentRole::Coordinator,
            title: Some("admin".to_owned()),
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

    user_client
        .create_board(&CreateBoard {
            slug: "research".parse().unwrap(),
            title: "Research".to_owned(),
            goal: "Push dispatch multi-repo".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![worker_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"research".parse().unwrap(),
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(2),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut push_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(worker_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    push_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    push_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());

    let mut daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-push")),
            config: push_cfg,
            client: Client::new(&base_url, worker_token, None, None).unwrap(),
            device: worker_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>),
    );

    let t_secondary = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Fix parser crash",
        "Edit profiler/src/main.rs to guard empty traces.",
        None,
    )
    .await;

    daemon.reconcile(now).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 1, "expected 1 push-dispatched worker spawn");
    assert_eq!(
        spawns[0].spec.metadata.get("task").map(String::as_str),
        Some(t_secondary.as_str())
    );
    assert!(
        spawns[0].workdir.join("SECONDARY.txt").exists(),
        "push-dispatched worker must run in secondary repo worktree, got {}",
        spawns[0].workdir.display()
    );
    assert!(
        !spawns[0].workdir.join("PRIMARY.txt").exists(),
        "push-dispatched worker must NOT run in primary repo worktree"
    );

    server_task.abort();
}

#[derive(Clone, Default)]
struct RecordingMergedGh {
    view_dirs: Arc<Mutex<Vec<PathBuf>>>,
}

impl RecordingMergedGh {
    fn view_dirs(&self) -> Vec<PathBuf> {
        self.view_dirs.lock().unwrap().clone()
    }
}

impl Gh for RecordingMergedGh {
    fn view<'a>(&'a self, project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        let view_dirs = Arc::clone(&self.view_dirs);
        let project = project.to_path_buf();
        let pr = pr.to_owned();
        Box::pin(async move {
            view_dirs.lock().unwrap().push(project);
            Ok(PullRequest {
                url: pr,
                state: PrState::Merged,
                draft: false,
                base_ref: "main".to_owned(),
                head_ref: "task/research-1".to_owned(),
                head_oid: "1111111111111111111111111111111111111111".to_owned(),
                cross_repository: false,
                merge_commit: Some("2222222222222222222222222222222222222222".to_owned()),
                merge_state: MergeState::Clean,
                draft_mergeable: false,
                review_decision: ReviewDecision::None,
                checks: Checks::Passed,
                passed_checks: vec!["rust".to_owned()],
                billing_refused_checks: Vec::new(),
            })
        })
    }

    fn ready<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { bail!("unexpected gh ready {pr}") })
    }

    fn merge<'a>(
        &'a self,
        _: &'a Path,
        pr: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>> {
        Box::pin(async move { bail!("unexpected gh merge {pr}") })
    }

    fn update_branch<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<Updated>> {
        Box::pin(async move { bail!("unexpected gh update_branch {pr}") })
    }
}

fn review_status_update(agent: &AgentId, version: i64) -> UpdateTask {
    UpdateTask {
        agent: Some(agent.clone().into()),
        version,
        status: Some(TaskStatus::Review),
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

#[tokio::test]
async fn pull_dispatch_goal_review_uses_primary_repo_when_last_done_targeted_secondary() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let primary_only_dev: DeviceName = "mac-primary-only".parse().unwrap();
    let primary_only_token = state.create_device(&primary_only_dev, false).unwrap();
    let both_dev: DeviceName = "mac-both".parse().unwrap();
    let both_token = state.create_device(&both_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let user_client = Client::new(&base_url, user_token, Some(admin_agent.clone()), None).unwrap();
    user_client
        .register(&RegisterAgent {
            id: admin_agent.clone(),
            runtime: Runtime::Antigravity,
            device: user_dev,
            role: AgentRole::Coordinator,
            title: Some("admin".to_owned()),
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

    user_client
        .create_board(&CreateBoard {
            slug: "research".parse().unwrap(),
            title: "Research".to_owned(),
            goal: "Ship multi-repo research milestones".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![primary_only_dev.clone(), both_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    // Complete a task that explicitly targeted SECONDARY_REPO so `last_done_task` belongs to
    // SECONDARY_REPO while the board's primary repo is PRIMARY_REPO.
    let done_secondary = add_task(
        &user_client,
        &admin_agent,
        "research",
        "profiler: fix crash",
        "Fixed secondary repo crash.",
        Some(SECONDARY_REPO),
    )
    .await;
    let claimed = user_client
        .claim_task(&done_secondary, false, None, false)
        .await
        .unwrap();
    user_client
        .done(
            &done_secondary,
            &DoneTask {
                agent: admin_agent.clone(),
                version: claimed.version,
                evidence: vec![NewEvidence {
                    kind: EvidenceKind::Check,
                    value: "cargo test".to_owned(),
                    exit_code: Some(0),
                }],
                summary: Some("done".to_owned()),
                take: false,
            },
        )
        .await
        .unwrap();

    // 1. Primary-only daemon (has PRIMARY_REPO, missing SECONDARY_REPO) claims and runs Goal
    //    inside PRIMARY_REPO without cancelling or recording missing_local_project backoff.
    let fake_primary_only = Arc::new(FakeRunner::new("acp"));
    let primary_home = dir.path().join("home-primary-only");
    let mut primary_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(primary_only_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    primary_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    let mut primary_daemon = Daemon::new(
        Ctx {
            home: Home::at(primary_home.clone()),
            config: primary_cfg,
            client: Client::new(&base_url, primary_only_token, None, None).unwrap(),
            device: primary_only_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_primary_only) as Arc<dyn Runner>),
    );
    primary_daemon.send_heartbeat(now).await.unwrap();
    primary_daemon.reconcile(now).await.unwrap();

    let primary_spawns = fake_primary_only.spawns();
    assert_eq!(
        primary_spawns.len(),
        1,
        "primary-only host must spawn Goal run on primary repo"
    );
    assert!(
        primary_spawns[0].workdir.join("PRIMARY.txt").exists(),
        "Goal run must run in PRIMARY_REPO, got {}",
        primary_spawns[0].workdir.display()
    );
    assert!(
        !primary_home.join("state/daemon-drops.jsonl").exists(),
        "primary-only host must not record a missing-project drop for Goal run"
    );

    // 2. Finish a second secondary-repo task and verify a host with BOTH repos also runs the
    //    board-level Goal review inside PRIMARY_REPO (not SECONDARY_REPO).
    let goal_runs = user_client
        .list_runs(&board_proto::RunFilter {
            board: Some("research".parse().unwrap()),
            kind: Some(RunKind::Goal),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(goal_runs.len(), 1);
    user_client
        .update_run(
            &goal_runs[0].id,
            &board_proto::UpdateRun {
                state: Some(RunState::Succeeded),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let later = now + chrono::TimeDelta::hours(25);
    clock.set(later);
    let done_secondary_2 = add_task(
        &user_client,
        &admin_agent,
        "research",
        "profiler: follow-up fix",
        "Another secondary repo task.",
        Some(SECONDARY_REPO),
    )
    .await;
    let claimed_2 = user_client
        .claim_task(&done_secondary_2, false, None, false)
        .await
        .unwrap();
    user_client
        .done(
            &done_secondary_2,
            &DoneTask {
                agent: admin_agent.clone(),
                version: claimed_2.version,
                evidence: vec![NewEvidence {
                    kind: EvidenceKind::Check,
                    value: "cargo test".to_owned(),
                    exit_code: Some(0),
                }],
                summary: Some("done".to_owned()),
                take: false,
            },
        )
        .await
        .unwrap();

    let fake_both = Arc::new(FakeRunner::new("acp"));
    let mut both_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(both_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    both_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    both_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut both_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-both")),
            config: both_cfg,
            client: Client::new(&base_url, both_token, None, None).unwrap(),
            device: both_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_both) as Arc<dyn Runner>),
    );
    both_daemon.send_heartbeat(later).await.unwrap();
    both_daemon.reconcile(later).await.unwrap();

    let both_spawns = fake_both.spawns();
    assert_eq!(
        both_spawns.len(),
        1,
        "both-repos host must spawn Goal run on primary repo"
    );
    assert!(
        both_spawns[0].workdir.join("PRIMARY.txt").exists(),
        "Goal run on both-repos host must run in PRIMARY_REPO, got {}",
        both_spawns[0].workdir.display()
    );
    assert!(
        !both_spawns[0].workdir.join("SECONDARY.txt").exists(),
        "Goal run must NOT run in SECONDARY_REPO"
    );

    server_task.abort();
}

#[tokio::test]
async fn pull_dispatch_active_lease_overrides_released_lease_and_merge_honors_lease_repo() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let both_dev: DeviceName = "mac-both".parse().unwrap();
    let both_token = state.create_device(&both_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let reviewer_agent: AgentId = "antigravity:reviewer".parse().unwrap();
    let user_client = Client::new(
        &base_url,
        user_token.clone(),
        Some(admin_agent.clone()),
        None,
    )
    .unwrap();
    let reviewer_client =
        Client::new(&base_url, user_token, Some(reviewer_agent.clone()), None).unwrap();
    for (client, aid) in [
        (&user_client, &admin_agent),
        (&reviewer_client, &reviewer_agent),
    ] {
        client
            .register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: user_dev.clone(),
                role: AgentRole::Coordinator,
                title: Some("test".to_owned()),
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
    }

    user_client
        .create_board(&CreateBoard {
            slug: "research".parse().unwrap(),
            title: "Research".to_owned(),
            goal: "Lease alignment and merge repo selection".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![both_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"research".parse().unwrap(),
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(4),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

    // 1. Task with released lease in PRIMARY_REPO and active lease in SECONDARY_REPO:
    //    both server and daemon must agree on SECONDARY_REPO (never Ambiguous -> PRIMARY_REPO).
    let t_active = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Guard reader edge case",
        "Fix panic in src/lib.rs.",
        None,
    )
    .await;
    let old_lease = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: PRIMARY_REPO.to_owned(),
            globs: vec!["src/old.rs".to_owned()],
            task: Some(t_active.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();
    user_client
        .release_lease(old_lease.leases[0].id)
        .await
        .unwrap();
    let _active_lease = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/active.rs".to_owned()],
            task: Some(t_active.clone()),
            ttl_secs: Some(3600),
        })
        .await
        .unwrap();

    // 2. Task in `review` with standing `review: pass`, generic title/body, targeting
    //    SECONDARY_REPO only via lease history, to verify `execute_claimed_merge` resolves
    //    SECONDARY_REPO (and `execute_merge_with_detail_deployer` resolves via lease history).
    let t_merge = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Finish generic trace tweak",
        "Updates src/lib.rs.",
        None,
    )
    .await;
    let m_lease = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/merge.rs".to_owned()],
            task: Some(t_merge.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();
    user_client
        .release_lease(m_lease.leases[0].id)
        .await
        .unwrap();
    let claimed_m = user_client
        .claim_task(&t_merge, false, None, false)
        .await
        .unwrap();
    user_client
        .add_note(
            &t_merge,
            &AddNote {
                agent: admin_agent.clone(),
                kind: NoteKind::Note,
                text: "PR: https://github.com/acme/profiler/pull/42".to_owned(),
            },
        )
        .await
        .unwrap();
    user_client
        .update_task(
            &t_merge,
            &review_status_update(&admin_agent, claimed_m.version),
        )
        .await
        .unwrap();
    let review_run = user_client
        .create_run(&CreateRun {
            board: Some("research".parse().unwrap()),
            task_id: Some(t_merge.clone()),
            agent_id: Some(reviewer_agent.clone()),
            device: user_dev.clone(),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: Some(RunState::Running),
            cost_units: 1,
            policy_version: None,
            title: Some(format!("review {t_merge}")),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            conflict_keys: Vec::new(),
            lease_ttl_secs: None,
            lease_expires_at: None,
        })
        .await
        .unwrap();
    user_client
        .update_run(
            &review_run.id,
            &board_proto::UpdateRun {
                state: Some(RunState::Succeeded),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    reviewer_client
        .add_note(
            &t_merge,
            &AddNote {
                agent: reviewer_agent.clone(),
                kind: NoteKind::Decision,
                text: "review: pass — https://github.com/acme/profiler/pull/42 checks green"
                    .to_owned(),
            },
        )
        .await
        .unwrap();

    // First verify `execute_merge_with_detail_deployer` resolves SECONDARY_REPO purely from
    // `detail.history` (simulating an older server without `ClaimedRun.repo`).
    let detail_m = user_client.task(&t_merge).await.unwrap();
    let hist_repos = board_proto::lease_repos_from_history(&detail_m.history);
    assert_eq!(hist_repos, vec![SECONDARY_REPO.to_owned()]);

    let fake_both = Arc::new(FakeRunner::new("acp"));
    let recording_gh = RecordingMergedGh::default();
    let mut both_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(both_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runs_at_once: std::num::NonZeroU32::new(4),
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    both_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    both_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut both_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-both")),
            config: both_cfg,
            client: Client::new(&base_url, both_token, None, None).unwrap(),
            device: both_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(recording_gh.clone())
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_both) as Arc<dyn Runner>),
    );
    // Mark `admin_agent` idle so `execute_merge` does not defer on an active task owner.
    user_client
        .set_state(
            &admin_agent,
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
    both_daemon.send_heartbeat(now).await.unwrap();
    both_daemon.reconcile(now).await.unwrap();

    let spawns = fake_both.spawns();
    assert_eq!(spawns.len(), 1, "expected 1 worker spawn for {t_active}");
    assert_eq!(
        spawns[0].spec.metadata.get("task").map(String::as_str),
        Some(t_active.as_str())
    );
    assert!(
        spawns[0].workdir.join("SECONDARY.txt").exists(),
        "active secondary lease must override released primary lease, got {}",
        spawns[0].workdir.display()
    );
    assert!(
        !spawns[0].workdir.join("PRIMARY.txt").exists(),
        "worker must NOT run in PRIMARY_REPO"
    );

    let gh_dirs = recording_gh.view_dirs();
    let merge_runs = user_client
        .list_runs(&board_proto::RunFilter {
            task: Some(t_merge.clone()),
            ..board_proto::RunFilter::default()
        })
        .await
        .unwrap();
    assert!(
        !gh_dirs.is_empty(),
        "expected pull-dispatch merge to invoke gh.view for {t_merge}; runs={merge_runs:?}"
    );
    assert!(
        gh_dirs.iter().all(|p| p == &secondary_repo),
        "merge must run gh in secondary repo ({}), got {:?}",
        secondary_repo.display(),
        gh_dirs
    );
    let merged_detail = user_client.task(&t_merge).await.unwrap();
    assert_eq!(merged_detail.task.status, TaskStatus::Done);

    // 3. Also verify `execute_merge_with_detail_deployer` resolves SECONDARY_REPO directly from
    //    `TaskDetail.history` (covering older-server `ClaimedRun.repo == None` fallback).
    let t_merge_fallback = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Finish generic trace tweak 2",
        "Updates src/other.rs.",
        None,
    )
    .await;
    let fb_lease = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/other.rs".to_owned()],
            task: Some(t_merge_fallback.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();
    user_client
        .release_lease(fb_lease.leases[0].id)
        .await
        .unwrap();
    let claimed_fb = user_client
        .claim_task(&t_merge_fallback, false, None, false)
        .await
        .unwrap();
    user_client
        .add_note(
            &t_merge_fallback,
            &AddNote {
                agent: admin_agent.clone(),
                kind: NoteKind::Note,
                text: "PR: https://github.com/acme/profiler/pull/43".to_owned(),
            },
        )
        .await
        .unwrap();
    user_client
        .update_task(
            &t_merge_fallback,
            &review_status_update(&admin_agent, claimed_fb.version),
        )
        .await
        .unwrap();
    let fb_review_run = user_client
        .create_run(&CreateRun {
            board: Some("research".parse().unwrap()),
            task_id: Some(t_merge_fallback.clone()),
            agent_id: Some(reviewer_agent.clone()),
            device: user_dev.clone(),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: Some(RunState::Running),
            cost_units: 1,
            policy_version: None,
            title: Some(format!("review {t_merge_fallback}")),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            conflict_keys: Vec::new(),
            lease_ttl_secs: None,
            lease_expires_at: None,
        })
        .await
        .unwrap();
    user_client
        .update_run(
            &fb_review_run.id,
            &board_proto::UpdateRun {
                state: Some(RunState::Succeeded),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    reviewer_client
        .add_note(
            &t_merge_fallback,
            &AddNote {
                agent: reviewer_agent.clone(),
                kind: NoteKind::Decision,
                text: "review: pass — https://github.com/acme/profiler/pull/43 checks green"
                    .to_owned(),
            },
        )
        .await
        .unwrap();
    let board_info = user_client
        .board(&"research".parse().unwrap())
        .await
        .unwrap();
    let fallback_gh = RecordingMergedGh::default();
    let mut local_merges = BTreeMap::new();
    let mut projects_map = BTreeMap::new();
    projects_map.insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    projects_map.insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let outcome = DeterministicRunner::new()
        .execute_merge_with_detail_deployer(
            &board_info,
            &t_merge_fallback,
            &admin_agent,
            &user_client,
            &fallback_gh,
            &board::deterministic_runner::RealUpgradeDeployer,
            |detail| {
                let leases = board_proto::lease_repos_from_history(&detail.history);
                let target = board_proto::resolve_task_repo(
                    detail.task.repo.as_deref(),
                    &board_info.repos,
                    &detail.task.title,
                    &detail.task.body,
                    &detail.task.acceptance,
                    &leases,
                )
                .unwrap();
                projects_map.get(target.as_ref()).cloned().unwrap()
            },
            &mut local_merges,
            now,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            outcome,
            board::deterministic_runner::MergeOutcome::MergedAndDone { .. }
        ),
        "expected fallback merge to finish, got {outcome:?}"
    );
    let fb_dirs = fallback_gh.view_dirs();
    assert!(
        !fb_dirs.is_empty() && fb_dirs.iter().all(|p| p == &secondary_repo),
        "detail-based fallback merge must invoke gh in secondary repo, got {fb_dirs:?}"
    );

    server_task.abort();
}

#[tokio::test]
async fn push_dispatch_review_judge_honors_lease_repo_and_refuses_wrong_repo_fallback() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let primary_dev: DeviceName = "mac-push-primary".parse().unwrap();
    let primary_token = state.create_device(&primary_dev, false).unwrap();
    let both_dev: DeviceName = "mac-push-both".parse().unwrap();
    let both_token = state.create_device(&both_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let user_client = Client::new(&base_url, user_token, Some(admin_agent.clone()), None).unwrap();
    user_client
        .register(&RegisterAgent {
            id: admin_agent.clone(),
            runtime: Runtime::Antigravity,
            device: user_dev,
            role: AgentRole::Coordinator,
            title: Some("admin".to_owned()),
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

    user_client
        .create_board(&CreateBoard {
            slug: "research".parse().unwrap(),
            title: "Research".to_owned(),
            goal: "Push review judge multi-repo".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![primary_dev.clone(), both_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    // Task in `review` with generic text targeting SECONDARY_REPO solely via lease history,
    // marked `PR: none` so review judge can start immediately without fetching a remote PR.
    let t_rev = add_task(
        &user_client,
        &admin_agent,
        "research",
        "Check generic invariant",
        "Verify src/lib.rs.",
        None,
    )
    .await;
    let lease_res = user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/lib.rs".to_owned()],
            task: Some(t_rev.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();
    user_client
        .release_lease(lease_res.leases[0].id)
        .await
        .unwrap();
    let claimed = user_client
        .claim_task(&t_rev, false, None, false)
        .await
        .unwrap();
    user_client
        .add_note(
            &t_rev,
            &AddNote {
                agent: admin_agent.clone(),
                kind: NoteKind::Note,
                text: "PR: none (no-code check)".to_owned(),
            },
        )
        .await
        .unwrap();
    user_client
        .update_task(&t_rev, &review_status_update(&admin_agent, claimed.version))
        .await
        .unwrap();

    // 1. Primary-only push daemon (missing SECONDARY_REPO) must NOT fall back to PRIMARY_REPO
    //    and must record a Trail Rule drop (`judge_missing_project`).
    let fake_primary = Arc::new(FakeRunner::new("acp"));
    let primary_home = dir.path().join("home-push-primary");
    let mut primary_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(primary_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    primary_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    let mut primary_daemon = Daemon::new(
        Ctx {
            home: Home::at(primary_home.clone()),
            config: primary_cfg,
            client: Client::new(&base_url, primary_token, None, None).unwrap(),
            device: primary_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_primary) as Arc<dyn Runner>),
    );
    primary_daemon.reconcile(now).await.unwrap();
    assert!(
        fake_primary.spawns().is_empty(),
        "primary-only push daemon must NOT spawn secondary-repo review judge in PRIMARY_REPO"
    );
    let drops_text = std::fs::read_to_string(primary_home.join("state/daemon-drops.jsonl"))
        .expect("expected Trail Rule drop file for missing secondary review project");
    assert!(
        drops_text.contains("judge_missing_project") && drops_text.contains(SECONDARY_REPO),
        "expected judge_missing_project drop naming {SECONDARY_REPO}, got:\n{drops_text}"
    );

    // 2. Push daemon with both repos configured spawns the review judge in SECONDARY_REPO.
    let fake_both = Arc::new(FakeRunner::new("acp"));
    let mut both_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(both_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    both_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    both_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut both_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-push-both")),
            config: both_cfg,
            client: Client::new(&base_url, both_token, None, None).unwrap(),
            device: both_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_both) as Arc<dyn Runner>),
    );
    // Advance clock past primary_daemon's board dispatch lease so both_daemon acquires it.
    let later = now + chrono::TimeDelta::hours(1);
    clock.set(later);
    both_daemon.reconcile(later).await.unwrap();
    let both_spawns = fake_both.spawns();
    assert_eq!(
        both_spawns.len(),
        1,
        "expected 1 push-mode review judge spawn on both-repos daemon"
    );
    assert!(
        both_spawns[0].workdir.join("SECONDARY.txt").exists(),
        "push-mode review judge must run in SECONDARY_REPO, got {}",
        both_spawns[0].workdir.display()
    );
    assert!(
        !both_spawns[0].workdir.join("PRIMARY.txt").exists(),
        "push-mode review judge must NOT run in PRIMARY_REPO"
    );

    server_task.abort();
}

#[allow(clippy::too_many_arguments)]
async fn add_proposal(
    client: &Client,
    agent: &AgentId,
    board: &str,
    title: &str,
    body: &str,
    repo: Option<&str>,
) -> board_proto::TaskId {
    client
        .create_task(&CreateTask {
            agent: agent.clone(),
            board: board.parse().unwrap(),
            title: title.to_owned(),
            body: body.to_owned(),
            acceptance: "verdict decides".to_owned(),
            priority: Priority::P1,
            blockers: Vec::new(),
            auto: Some(false),
            parent: None,
            not_before: None,
            claim: false,
            repo: repo.map(str::to_owned),
            weight: Some(board_proto::ResourceWeight::Light),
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
            size: Some(TaskSize::S),
            expedited: None,
            wait_for_device: None,
            proposal: Some(true),
        })
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn push_dispatch_verdict_judge_partitions_by_repo_and_routes_to_matching_project() {
    let dir = TempDir::new().unwrap();
    let primary_repo = repo_with_origin(dir.path(), "research-lab", "PRIMARY.txt");
    let secondary_repo = repo_with_origin(dir.path(), "profiler", "SECONDARY.txt");
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = Arc::new(ManualClock::new(now));
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::clone(&clock) as Arc<dyn board_server::Clock>);

    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let primary_dev: DeviceName = "mac-push-verdict-primary".parse().unwrap();
    let primary_token = state.create_device(&primary_dev, false).unwrap();
    let secondary_dev: DeviceName = "mac-push-verdict-secondary".parse().unwrap();
    let secondary_token = state.create_device(&secondary_dev, false).unwrap();
    let both_dev: DeviceName = "mac-push-verdict-both".parse().unwrap();
    let both_token = state.create_device(&both_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = board_server::app(state.clone());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let admin_agent: AgentId = "t3:admin".parse().unwrap();
    let user_client = Client::new(&base_url, user_token, Some(admin_agent.clone()), None).unwrap();
    user_client
        .register(&RegisterAgent {
            id: admin_agent.clone(),
            runtime: Runtime::Antigravity,
            device: user_dev,
            role: AgentRole::Coordinator,
            title: Some("admin".to_owned()),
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

    // 1. Primary-only push daemon: must spawn only the PRIMARY_REPO proposal in PRIMARY_REPO
    //    and record a Trail Rule `judge_missing_project` drop for the SECONDARY_REPO batch
    //    without mixing secondary proposals into the primary batch.
    user_client
        .create_board(&CreateBoard {
            slug: "verdict-primary".parse().unwrap(),
            title: "Verdict Primary".to_owned(),
            goal: "Push verdict multi-repo primary-only".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![primary_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"verdict-primary".parse().unwrap(),
            &UpdateBoard {
                verdict_judges: Some(true),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
    let p_prim = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-primary",
        "Proposal: validate config defaults",
        "Proposal: check src/config.rs.",
        None,
    )
    .await;
    let p_sec_explicit = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-primary",
        "Proposal: tighten profiler ring check",
        "Proposal: fix src/ring.rs.",
        Some(SECONDARY_REPO),
    )
    .await;
    let p_sec_lease = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-primary",
        "Proposal: guard empty sample buffer",
        "Proposal: avoid panic in src/lib.rs.",
        None,
    )
    .await;
    user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/lib.rs".to_owned()],
            task: Some(p_sec_lease.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();

    let fake_primary = Arc::new(FakeRunner::new("acp"));
    let primary_home = dir.path().join("home-push-verdict-primary");
    let mut primary_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(primary_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runs_at_once: std::num::NonZeroU32::new(4),
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    primary_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    let mut primary_daemon = Daemon::new(
        Ctx {
            home: Home::at(primary_home.clone()),
            config: primary_cfg,
            client: Client::new(&base_url, primary_token, None, None).unwrap(),
            device: primary_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_primary) as Arc<dyn Runner>),
    );
    primary_daemon.reconcile(now).await.unwrap();

    let primary_spawns = fake_primary.spawns();
    assert_eq!(
        primary_spawns.len(),
        1,
        "primary-only push daemon must spawn only the PRIMARY_REPO verdict batch"
    );
    assert!(
        primary_spawns[0].workdir.join("PRIMARY.txt").exists(),
        "primary verdict judge must run in PRIMARY_REPO, got {}",
        primary_spawns[0].workdir.display()
    );
    assert!(
        primary_spawns[0].spec.prompt.contains(p_prim.as_str()),
        "primary verdict brief must include {p_prim}"
    );
    assert!(
        !primary_spawns[0]
            .spec
            .prompt
            .contains(p_sec_explicit.as_str())
            && !primary_spawns[0].spec.prompt.contains(p_sec_lease.as_str()),
        "primary verdict brief must NOT mix secondary-repo proposals into PRIMARY_REPO batch"
    );
    let primary_drops = std::fs::read_to_string(primary_home.join("state/daemon-drops.jsonl"))
        .expect("expected Trail Rule drop file for missing secondary verdict project");
    assert!(
        primary_drops.contains("judge_missing_project")
            && primary_drops.contains("\"kind\":\"verdict\"")
            && primary_drops.contains(SECONDARY_REPO),
        "expected verdict judge_missing_project drop naming {SECONDARY_REPO}, got:\n{primary_drops}"
    );

    // 2. Secondary-only push daemon: generic PRIMARY_REPO fallback proposal must NOT fall back
    //    into SECONDARY_REPO; only the SECONDARY_REPO proposal runs in SECONDARY_REPO.
    user_client
        .create_board(&CreateBoard {
            slug: "verdict-secondary".parse().unwrap(),
            title: "Verdict Secondary".to_owned(),
            goal: "Push verdict multi-repo secondary-only".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![secondary_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"verdict-secondary".parse().unwrap(),
            &UpdateBoard {
                verdict_judges: Some(true),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
    let s_prim_generic = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-secondary",
        "Proposal: generic primary fallback",
        "Proposal: clean up src/main.rs.",
        None,
    )
    .await;
    let s_sec = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-secondary",
        "Proposal: secondary repo fix",
        "Proposal: fix src/trace.rs.",
        Some(SECONDARY_REPO),
    )
    .await;

    let fake_secondary = Arc::new(FakeRunner::new("acp"));
    let secondary_home = dir.path().join("home-push-verdict-secondary");
    let mut secondary_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(secondary_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runs_at_once: std::num::NonZeroU32::new(4),
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    secondary_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut secondary_daemon = Daemon::new(
        Ctx {
            home: Home::at(secondary_home.clone()),
            config: secondary_cfg,
            client: Client::new(&base_url, secondary_token, None, None).unwrap(),
            device: secondary_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_secondary) as Arc<dyn Runner>),
    );
    secondary_daemon.reconcile(now).await.unwrap();

    let secondary_spawns = fake_secondary.spawns();
    assert_eq!(
        secondary_spawns.len(),
        1,
        "secondary-only push daemon must spawn only the SECONDARY_REPO verdict batch"
    );
    assert!(
        secondary_spawns[0].workdir.join("SECONDARY.txt").exists(),
        "secondary verdict judge must run in SECONDARY_REPO, got {}",
        secondary_spawns[0].workdir.display()
    );
    assert!(
        secondary_spawns[0].spec.prompt.contains(s_sec.as_str())
            && !secondary_spawns[0]
                .spec
                .prompt
                .contains(s_prim_generic.as_str()),
        "secondary verdict judge must contain only {s_sec}, not {s_prim_generic}"
    );
    let secondary_drops = std::fs::read_to_string(secondary_home.join("state/daemon-drops.jsonl"))
        .expect("expected Trail Rule drop file for missing primary verdict project");
    assert!(
        secondary_drops.contains("judge_missing_project")
            && secondary_drops.contains("\"kind\":\"verdict\"")
            && secondary_drops.contains(PRIMARY_REPO),
        "expected verdict judge_missing_project drop naming {PRIMARY_REPO}, got:\n{secondary_drops}"
    );

    // 3. Push daemon with both repos configured spawns two separate Verdict judges, each in
    //    its matching repository checkout and containing only that repo's proposals.
    user_client
        .create_board(&CreateBoard {
            slug: "verdict-both".parse().unwrap(),
            title: "Verdict Both".to_owned(),
            goal: "Push verdict multi-repo both repos".to_owned(),
            repos: vec![PRIMARY_REPO.to_owned(), SECONDARY_REPO.to_owned()],
            autopilot: true,
            home_devices: vec![both_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"verdict-both".parse().unwrap(),
            &UpdateBoard {
                verdict_judges: Some(true),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
    let b_prim = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-both",
        "Proposal: primary config check",
        "Proposal: update src/config.rs.",
        None,
    )
    .await;
    let b_sec_explicit = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-both",
        "Proposal: secondary profiler check",
        "Proposal: update src/ring.rs.",
        Some(SECONDARY_REPO),
    )
    .await;
    let b_sec_lease = add_proposal(
        &user_client,
        &admin_agent,
        "verdict-both",
        "Proposal: secondary lease-routed check",
        "Proposal: update src/lib.rs.",
        None,
    )
    .await;
    user_client
        .lease(&CreateLeases {
            agent: admin_agent.clone(),
            repo: SECONDARY_REPO.to_owned(),
            globs: vec!["src/lib.rs".to_owned()],
            task: Some(b_sec_lease.clone()),
            ttl_secs: Some(300),
        })
        .await
        .unwrap();

    let fake_both = Arc::new(FakeRunner::new("acp"));
    let mut both_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(both_dev.clone()),
        dispatch_mode: DispatchMode::Legacy,
        runs_at_once: std::num::NonZeroU32::new(4),
        runners: vec!["acp".to_owned(), "deterministic".to_owned()],
        ..Config::default()
    };
    both_cfg
        .projects
        .insert(PRIMARY_REPO.to_owned(), primary_repo.clone());
    both_cfg
        .projects
        .insert(SECONDARY_REPO.to_owned(), secondary_repo.clone());
    let mut both_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-push-verdict-both")),
            config: both_cfg,
            client: Client::new(&base_url, both_token, None, None).unwrap(),
            device: both_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_both) as Arc<dyn Runner>),
    );
    both_daemon.reconcile(now).await.unwrap();

    let both_spawns = fake_both.spawns();
    assert_eq!(
        both_spawns.len(),
        2,
        "both-repos push daemon must spawn two separate Verdict judges (one per repo)"
    );
    let prim_spawn = both_spawns
        .iter()
        .find(|s| s.workdir.join("PRIMARY.txt").exists())
        .expect("expected a Verdict judge spawned in PRIMARY_REPO");
    let sec_spawn = both_spawns
        .iter()
        .find(|s| s.workdir.join("SECONDARY.txt").exists())
        .expect("expected a Verdict judge spawned in SECONDARY_REPO");

    assert!(prim_spawn.spec.prompt.contains(b_prim.as_str()));
    assert!(!prim_spawn.spec.prompt.contains(b_sec_explicit.as_str()));
    assert!(!prim_spawn.spec.prompt.contains(b_sec_lease.as_str()));

    assert!(sec_spawn.spec.prompt.contains(b_sec_explicit.as_str()));
    assert!(sec_spawn.spec.prompt.contains(b_sec_lease.as_str()));
    assert!(!sec_spawn.spec.prompt.contains(b_prim.as_str()));

    let registered = user_client
        .judges(&"verdict-both".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(registered.len(), 2);
    let mut reg_sets: Vec<Vec<String>> = registered
        .into_iter()
        .map(|j| {
            let mut ids: Vec<String> = j.tasks.into_iter().map(|t| t.to_string()).collect();
            ids.sort();
            ids
        })
        .collect();
    reg_sets.sort();
    let mut expected_sec = vec![b_sec_explicit.to_string(), b_sec_lease.to_string()];
    expected_sec.sort();
    let mut expected = vec![vec![b_prim.to_string()], expected_sec];
    expected.sort();
    assert_eq!(reg_sets, expected);

    server_task.abort();
}
