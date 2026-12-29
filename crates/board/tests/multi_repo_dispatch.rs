//! End-to-end integration tests verifying multi-repo board worker worktree selection across
//! both pull-dispatch (`POST /v1/dispatch/claim`) and legacy push-dispatch (`agent-board-1161`).

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use anyhow::{Result, bail};
use board::client::Client;
use board::config::{Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::gh::{Gh, MergeSubmit, PullRequest, Updated};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::runner::{FakeRunner, Runner, RunnerRegistry};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AgentId, AgentRole, CreateBoard, CreateLeases, CreateTask, DeviceName, Priority, RegisterAgent,
    Runtime, TaskSize, Timestamp, UpdateBoard,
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
    let clock = ManualClock::new(now);
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::new(clock));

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
    let clock = ManualClock::new(now);
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::new(clock));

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
