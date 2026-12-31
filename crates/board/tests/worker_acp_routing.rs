//! End-to-end integration tests verifying that managed autopilot `RunKind::Worker` tasks
//! route to the headless `acp` runner by default, fall back to `t3` when `acp` is unavailable,
//! honor explicit `preferred_runner = "t3"`, and strictly preserve `gemini-4-neon` at
//! `thought_level = "high"` with zero model or reasoning downgrade (`agent-board-1046`).

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use anyhow::{Result, bail};
use board::client::Client;
use board::config::{Config, DispatchMode, Home, ThreadModel};
use board::daemon::Daemon;
use board::gh::{Gh, MergeSubmit, PullRequest, Updated};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::runner::{FakeRunner, Runner, RunnerRegistry};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AgentId, AgentRole, CreateBoard, CreateTask, DeviceName, Priority, RegisterAgent, RunFilter,
    RunState, Runtime, TaskSize, TaskStatus, Timestamp, UpdateBoard, UpdateRun, UpdateTask,
};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use futures_util::future::BoxFuture;
use tempfile::TempDir;
use tokio::net::TcpListener;

const REPO: &str = "github.com/syz51/agent-board";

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

fn repo_with_origin(root: &Path) -> PathBuf {
    let origin = root.join("origin.git");
    let repo = root.join("repo");
    std::fs::create_dir_all(&origin).unwrap();
    git_ok(&origin, &["init", "--bare", "-b", "main"]);
    git_ok(
        root,
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    git_ok(&repo, &["add", "README.md"]);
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
        _: Option<&ThreadModel>,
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

fn worker_high_model() -> ThreadModel {
    ThreadModel {
        provider: "antigravity".to_owned(),
        model: "gemini-4-neon".to_owned(),
        options: BTreeMap::from([("thought_level".to_owned(), "high".to_owned())]),
    }
}

#[tokio::test]
async fn autopilot_worker_routes_to_acp_preserves_gemini_4_neon_high_and_honors_t3_override_and_fallback()
 {
    let dir = TempDir::new().unwrap();
    let repo = repo_with_origin(dir.path());
    let now = t0();

    let db_path = dir.path().join("board.db");
    let db = Db::open(&db_path).unwrap();
    let clock = ManualClock::new(now);
    let mut cfg = ServerConfig::new(db_path);
    cfg.defaults.sweeper_initial_delay_secs = 0;
    let state = AppState::new(db, &cfg, Arc::new(clock));
    let user_dev: DeviceName = "admin-user".parse().unwrap();
    let user_token = state.create_device(&user_dev, true).unwrap();
    let dual_dev: DeviceName = "mac-dual".parse().unwrap();
    let t3_only_dev: DeviceName = "mac-t3-only".parse().unwrap();
    let dual_token = state.create_device(&dual_dev, false).unwrap();
    let t3_only_token = state.create_device(&t3_only_dev, false).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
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

    let board_slug = "factory".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug,
            title: "Factory".to_owned(),
            goal: "Ship autopilot worker ACP routing".to_owned(),
            repos: vec![REPO.to_owned()],
            autopilot: true,
            home_devices: vec![dual_dev.clone(), t3_only_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    user_client
        .update_board(
            &"factory".parse().unwrap(),
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(4),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

    let make_worker_task = |title: &str, preferred_runner: Option<&str>| {
        let user_client = user_client.clone();
        let admin_agent = admin_agent.clone();
        let title = title.to_owned();
        let preferred_runner = preferred_runner.map(str::to_owned);
        async move {
            user_client
                .create_task(&CreateTask {
                    agent: admin_agent,
                    board: "factory".parse().unwrap(),
                    title,
                    body: "Implement feature".to_owned(),
                    acceptance: "cargo test passes".to_owned(),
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
                    preferred_runner,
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
    };

    // Dual-runner daemon advertising ["t3", "acp", "deterministic"] with adaptive_review_effort
    // enabled (confirming adaptive judge tiering never downgrades worker model/thought_level).
    let expected_model = worker_high_model();
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let fake_t3_dual = Arc::new(FakeRunner::new("t3"));
    let mut dual_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(dual_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec![
            "t3".to_owned(),
            "acp".to_owned(),
            "deterministic".to_owned(),
        ],
        thread_model: Some(expected_model.clone()),
        adaptive_review_effort: Some(true),
        ..Config::default()
    };
    dual_cfg.projects.insert(REPO.to_owned(), repo.clone());
    let mut dual_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-dual")),
            config: dual_cfg,
            client: Client::new(&base_url, dual_token, None, None).unwrap(),
            device: dual_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new()
            .with_runner(Arc::clone(&fake_t3_dual) as Arc<dyn Runner>)
            .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>),
    );
    dual_daemon.send_heartbeat(now).await.unwrap();

    // 1. Default autopilot worker routes to ACP even when device lists "t3" first, omits T3
    //    settle instructions, uses a daemon-managed worktree, and keeps gemini-4-neon high.
    let acp_task = make_worker_task("Default worker on ACP", None).await;
    dual_daemon.reconcile(now).await.unwrap();
    let acp_spawns = fake_acp.spawns();
    assert_eq!(acp_spawns.len(), 1, "expected 1 ACP worker spawn");
    assert!(
        fake_t3_dual.spawns().is_empty(),
        "dual host must not route default worker to t3"
    );
    assert_eq!(
        acp_spawns[0].spec.metadata.get("task").map(String::as_str),
        Some(acp_task.as_str())
    );
    assert_eq!(
        acp_spawns[0].spec.model.as_ref(),
        Some(&expected_model),
        "ACP worker must strictly preserve gemini-4-neon thought_level=high"
    );
    assert!(
        acp_spawns[0].spec.worktree.is_none(),
        "ACP worker must run inside a daemon-managed worktree (workdir != project root)"
    );
    assert_ne!(
        acp_spawns[0].workdir, repo,
        "ACP worker workdir must be a managed worktree, not the shared project root"
    );
    assert!(
        !acp_spawns[0].spec.prompt.contains("t3_thread_organize"),
        "ACP worker brief must omit t3_thread_organize settle instructions"
    );

    // 2. Explicit preferred_runner = "t3" routes to T3 on the same dual host and preserves
    //    gemini-4-neon high + T3 settle instructions.
    let explicit_t3_task = make_worker_task("Explicit T3 worker", Some("t3")).await;
    dual_daemon.reconcile(now).await.unwrap();
    let t3_spawns = fake_t3_dual.spawns();
    assert_eq!(
        t3_spawns.len(),
        1,
        "expected explicit preferred_runner='t3' worker to spawn on t3"
    );
    assert_eq!(
        fake_acp.spawns().len(),
        1,
        "explicit t3 task must not spawn on acp"
    );
    assert_eq!(
        t3_spawns[0].spec.metadata.get("task").map(String::as_str),
        Some(explicit_t3_task.as_str())
    );
    assert_eq!(
        t3_spawns[0].spec.model.as_ref(),
        Some(&expected_model),
        "T3 worker must strictly preserve gemini-4-neon thought_level=high"
    );
    assert!(
        t3_spawns[0].spec.prompt.contains("t3_thread_organize"),
        "T3 worker brief must keep t3_thread_organize settle instructions"
    );

    // Cancel earlier runs on server so only the fallback task competes on the T3-only host.
    for run in user_client
        .list_runs(&RunFilter {
            active: Some(true),
            ..RunFilter::default()
        })
        .await
        .unwrap()
    {
        user_client
            .update_run(
                &run.id,
                &UpdateRun {
                    state: Some(RunState::Cancelled),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();
    }

    // 3. T3-only device (does not advertise "acp") falls back cleanly to "t3" for a default
    //    autopilot worker while preserving gemini-4-neon high.
    let fake_t3_only = Arc::new(FakeRunner::new("t3"));
    let mut t3_only_cfg = Config {
        server: Some(base_url.clone()),
        device: Some(t3_only_dev.clone()),
        dispatch_mode: DispatchMode::Pull,
        runners: vec!["t3".to_owned(), "deterministic".to_owned()],
        thread_model: Some(expected_model.clone()),
        adaptive_review_effort: Some(true),
        ..Config::default()
    };
    t3_only_cfg.projects.insert(REPO.to_owned(), repo.clone());
    let mut t3_only_daemon = Daemon::new(
        Ctx {
            home: Home::at(dir.path().join("home-t3-only")),
            config: t3_only_cfg,
            client: Client::new(&base_url, t3_only_token, None, None).unwrap(),
            device: t3_only_dev.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        NoopT3,
    )
    .with_gh(NoopGh)
    .with_runner_registry(
        RunnerRegistry::new().with_runner(Arc::clone(&fake_t3_only) as Arc<dyn Runner>),
    );
    t3_only_daemon.send_heartbeat(now).await.unwrap();

    let fallback_task = make_worker_task("Fallback worker on T3-only host", None).await;
    // Drop the two earlier tasks so the T3-only host claims `fallback_task`.
    for tid in [acp_task, explicit_t3_task] {
        let detail = user_client.task(&tid).await.unwrap();
        user_client
            .update_task(
                &tid,
                &UpdateTask {
                    agent: Some(admin_agent.clone().into()),
                    version: detail.task.version,
                    status: Some(TaskStatus::Dropped),
                    reason: Some("completed earlier assertion".to_owned()),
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
                },
            )
            .await
            .unwrap();
    }

    t3_only_daemon.reconcile(now).await.unwrap();
    let fallback_spawns = fake_t3_only.spawns();
    assert_eq!(
        fallback_spawns.len(),
        1,
        "T3-only host must fall back to t3 when acp is unavailable"
    );
    assert_eq!(
        fallback_spawns[0]
            .spec
            .metadata
            .get("task")
            .map(String::as_str),
        Some(fallback_task.as_str())
    );
    assert_eq!(
        fallback_spawns[0].spec.model.as_ref(),
        Some(&expected_model),
        "Fallback T3 worker must strictly preserve gemini-4-neon thought_level=high"
    );

    state.shutdown();
    server_task.abort();
}
