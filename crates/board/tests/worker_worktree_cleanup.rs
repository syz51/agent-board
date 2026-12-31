//! Integration tests for empty worker worktree and local `task/*` branch cleanup
//! (`agent-board-668`), covering both legacy push-dispatch (`Followed::Left` / ended without
//! claiming) and pull-dispatch (`renew_runs` for both ACP daemon-managed and T3 worktrees).

#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use board::client::Client;
use board::config::{Config, DispatchMode, Home};
use board::daemon::Daemon;
use board::gh::{Gh, MergeSubmit, PullRequest, Updated};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::runner::{FakeRunner, Runner, RunnerRegistry, RunnerState, RunnerStatus, T3Runner};
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board_proto::{
    AgentId, AgentRole, AgentState, AgentStateUpdate, BoardSlug, CreateBoard, CreateTask,
    DeviceName, DoneTask, EvidenceKind, NewEvidence, Priority, RegisterAgent, Runtime, TaskId,
    TaskStatus, Timestamp, UpdateBoard, UpdateTask,
};
use board_server::{AppState, Clock, Db, ManualClock, ServerConfig};
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use tempfile::TempDir;
use tokio::net::TcpListener;

const REPO: &str = "github.com/syz51/agent-board";

fn t0() -> Timestamp {
    "2026-12-22T12:00:00Z".parse().unwrap()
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

fn has_local_branch(repo: &Path, branch: &str) -> bool {
    Command::new("git")
        .args([
            "show-ref",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ])
        .current_dir(repo)
        .status()
        .expect("git show-ref")
        .success()
}

/// Initializes a bare `origin` remote and a cloned working repository `repo` on `main`.
fn repo_with_origin(root: &Path) -> (PathBuf, PathBuf) {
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
    (origin, repo)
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

type StartedThread = (String, Option<NewWorktree>, Option<PathBuf>);

/// Fake `T3` that actually creates a real linked git worktree under `worktree_root` when
/// `start_thread` receives `Some(NewWorktree { base, branch })`, matching real T3 behavior.
#[derive(Clone)]
struct WorktreeFakeT3 {
    worktree_root: PathBuf,
    started: Arc<Mutex<Vec<StartedThread>>>,
    threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
    running: Arc<Mutex<Vec<String>>>,
    fail_running: Arc<AtomicBool>,
    ids: Arc<Mutex<VecDeque<String>>>,
}

impl WorktreeFakeT3 {
    fn new(worktree_root: PathBuf) -> Self {
        std::fs::create_dir_all(&worktree_root).unwrap();
        Self {
            worktree_root,
            started: Arc::new(Mutex::new(Vec::new())),
            threads: Arc::new(Mutex::new(BTreeMap::new())),
            running: Arc::new(Mutex::new(Vec::new())),
            fail_running: Arc::new(AtomicBool::new(false)),
            ids: Arc::new(Mutex::new(VecDeque::from([
                "thread:project:p1:w1".to_owned(),
                "thread:project:p1:w2".to_owned(),
                "thread:project:p1:w3".to_owned(),
            ]))),
        }
    }

    fn started(&self) -> Vec<StartedThread> {
        self.started.lock().unwrap().clone()
    }

    fn set_running(&self, ids: Vec<&str>) {
        *self.running.lock().unwrap() = ids.into_iter().map(str::to_owned).collect();
    }

    fn set_thread_busy(&self, id: &str, busy: bool) {
        if let Some(info) = self.threads.lock().unwrap().get_mut(id) {
            info.busy = busy;
        }
    }

    fn insert_thread(&self, id: &str, info: ThreadInfo) {
        self.threads.lock().unwrap().insert(id.to_owned(), info);
    }
}

impl T3 for WorktreeFakeT3 {
    async fn start_thread(
        &self,
        project: &Path,
        _title: &str,
        _message: &str,
        worktree: Option<&NewWorktree>,
        _model: Option<&board::config::ThreadModel>,
    ) -> Result<String> {
        let id = self
            .ids
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| "thread:project:p1:extra".to_owned());
        let wt_path = if let Some(wt) = worktree {
            let safe = wt.branch.replace('/', "-");
            let idx = self.started.lock().unwrap().len() + 1;
            let path = self.worktree_root.join(format!("{safe}-{idx}"));
            git_ok(
                project,
                &[
                    "worktree",
                    "add",
                    "-b",
                    &wt.branch,
                    path.to_str().unwrap(),
                    &wt.base,
                ],
            );
            Some(path)
        } else {
            None
        };
        self.threads.lock().unwrap().insert(
            id.clone(),
            ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: wt_path.clone(),
                runs: Some(1),
                busy: false,
            },
        );
        self.started
            .lock()
            .unwrap()
            .push((id.clone(), worktree.cloned(), wt_path));
        Ok(id)
    }

    async fn send(&self, _thread: &str, _message: &str) -> Result<()> {
        Ok(())
    }

    async fn interrupt(&self, _thread: &str) -> Result<()> {
        Ok(())
    }

    async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
        Ok(self.threads.lock().unwrap().get(thread).cloned())
    }

    async fn recent_messages(&self, _thread: &str) -> Result<Option<RecentMessages>> {
        Ok(None)
    }

    async fn thread_link(&self, thread: &str) -> Result<Option<String>> {
        Ok(Some(format!("https://app.t3.codes/threads/{thread}")))
    }

    async fn threads_titled(&self, _project: &Path, _title: &str) -> Result<Vec<ListedThread>> {
        Ok(Vec::new())
    }

    async fn running_threads(&self, _project: &Path) -> Result<Vec<String>> {
        if self.fail_running.load(Ordering::SeqCst) {
            bail!("t3 thread list unavailable");
        }
        Ok(self.running.lock().unwrap().clone())
    }
}

struct TestHarness {
    _dir: TempDir,
    state: AppState,
    clock: ManualClock,
    url: String,
    user_token: String,
    device_token: String,
    slug: BoardSlug,
    repo: PathBuf,
    home: Home,
    task_gets: Arc<Mutex<Vec<String>>>,
    server_task: tokio::task::JoinHandle<()>,
}

impl Drop for TestHarness {
    fn drop(&mut self) {
        self.state.shutdown();
        self.server_task.abort();
    }
}

impl TestHarness {
    async fn start() -> Self {
        let dir = TempDir::new().unwrap();
        let (_origin, repo) = repo_with_origin(dir.path());
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let clock = ManualClock::new(t0());
        let mut config = ServerConfig::new(db_path);
        config.defaults.sweeper_initial_delay_secs = 0;
        let state = AppState::new(db, &config, Arc::new(clock.clone()));
        let user_dev: DeviceName = "admin-user".parse().unwrap();
        let user_token = state.create_device(&user_dev, true).unwrap();
        let worker_dev: DeviceName = "mac-test".parse().unwrap();
        let device_token = state.create_device(&worker_dev, false).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        let task_gets: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let task_gets_mw = Arc::clone(&task_gets);
        let app = board_server::app(state.clone()).layer(axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let task_gets = Arc::clone(&task_gets_mw);
                async move {
                    if req.method() == axum::http::Method::GET
                        && req.uri().path().starts_with("/v1/tasks/")
                    {
                        task_gets.lock().unwrap().push(req.uri().path().to_owned());
                    }
                    next.run(req).await
                }
            },
        ));
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let user = Client::new(
            &url,
            user_token.clone(),
            Some("t3:admin".parse().unwrap()),
            None,
        )
        .unwrap();
        user.register(&RegisterAgent {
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

        let slug: BoardSlug = "agent-board".parse().unwrap();
        user.create_board(&CreateBoard {
            slug: slug.clone(),
            title: "Agent Board".to_owned(),
            goal: "Test empty worker worktree cleanup".to_owned(),
            repos: vec![REPO.to_owned()],
            autopilot: false,
            home_devices: vec![worker_dev],
            temporary: false,
        })
        .await
        .unwrap();
        user.update_board(
            &slug,
            &UpdateBoard {
                autopilot: Some(true),
                parallel_tasks: Some(2),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();

        let home = Home::at(dir.path().join("home"));
        Self {
            _dir: dir,
            state,
            clock,
            url,
            user_token,
            device_token,
            slug,
            repo,
            home,
            task_gets,
            server_task,
        }
    }

    fn clear_task_gets(&self) {
        self.task_gets.lock().unwrap().clear();
    }

    fn task_get_count(&self, task: &TaskId) -> usize {
        let expected = format!("/v1/tasks/{task}");
        self.task_gets
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == expected)
            .count()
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

    fn device_client(&self, agent: Option<AgentId>) -> Client {
        Client::new(&self.url, self.device_token.clone(), agent, None).unwrap()
    }

    async fn create_task(&self, title: &str) -> TaskId {
        self.user_client()
            .create_task(&CreateTask {
                board: self.slug.clone(),
                agent: "t3:admin".parse().unwrap(),
                title: title.to_owned(),
                body: "body".to_owned(),
                acceptance: "acceptance".to_owned(),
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

    async fn register_and_claim(&self, agent_str: &str, task: &TaskId) -> AgentId {
        let agent: AgentId = agent_str.parse().unwrap();
        let c = self.device_client(Some(agent.clone()));
        c.register(&RegisterAgent {
            id: agent.clone(),
            runtime: Runtime::Claude,
            device: "mac-test".parse().unwrap(),
            role: AgentRole::Worker,
            title: Some("worker".to_owned()),
            repo: Some(REPO.to_owned()),
            branch: Some(format!("task/{task}")),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,

            parent_agent: None,
            wakeable: None,
        })
        .await
        .unwrap();
        c.task_action(task, "claim").await.unwrap();
        agent
    }

    fn make_legacy_daemon(&self, t3: WorktreeFakeT3) -> Daemon {
        let mut projects = BTreeMap::new();
        projects.insert(REPO.to_owned(), self.repo.clone());
        let config = Config {
            server: Some(self.url.clone()),
            device: Some("mac-test".parse().unwrap()),
            dispatch_mode: DispatchMode::Legacy,
            projects,
            ..Config::default()
        };
        let ctx = Ctx {
            home: self.home.clone(),
            config,
            client: self.device_client(None),
            device: "mac-test".parse().unwrap(),
            repo: RepoInfo::default(),
            known: None,
        };
        let clock = self.clock.clone();
        Daemon::new(ctx, t3)
            .with_gh(NoopGh)
            .with_clock(Arc::new(move || clock.now()))
    }

    fn make_pull_daemon(
        &self,
        t3: WorktreeFakeT3,
        runner: Arc<dyn Runner>,
        runner_kind: &str,
    ) -> Daemon {
        let mut projects = BTreeMap::new();
        projects.insert(REPO.to_owned(), self.repo.clone());
        let config = Config {
            server: Some(self.url.clone()),
            device: Some("mac-test".parse().unwrap()),
            dispatch_mode: DispatchMode::Pull,
            projects,
            ..Config::default()
        };
        let _ = runner_kind;
        let ctx = Ctx {
            home: self.home.clone(),
            config,
            client: self.device_client(None),
            device: "mac-test".parse().unwrap(),
            repo: RepoInfo::default(),
            known: None,
        };
        let clock = self.clock.clone();
        let registry = RunnerRegistry::new().with_runner(runner);
        Daemon::new(ctx, t3)
            .with_runner_registry(registry)
            .with_gh(NoopGh)
            .with_clock(Arc::new(move || clock.now()))
    }
}

#[tokio::test]
async fn push_dispatch_followed_left_removes_clean_empty_worktree_and_reuses_branch_name() {
    let h = TestHarness::start().await;
    let task = h.create_task("Clean lease overlap worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    // Tick 1: starts worker 1 on `task/<id>`.
    daemon.reconcile(h.clock.now()).await.unwrap();
    let started = t3.started();
    assert_eq!(started.len(), 1);
    let (thread1, wt1_spec, wt1_path) = started[0].clone();
    let wt1_spec = wt1_spec.expect("worker worktree spec");
    let wt1_path = wt1_path.expect("worker worktree dir");
    assert_eq!(wt1_spec.branch, format!("task/{task}"));
    assert!(wt1_path.exists());
    assert!(has_local_branch(&h.repo, &wt1_spec.branch));

    // Worker claims the task (so daemon observes `worker.claimed = true`), then releases it
    // back to `open` without making any commits (`Followed::Left`).
    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();

    // Tick 3: worker thread is not running -> daemon removes worktree, deletes `task/<id>`,
    // and records a board note naming the removed branch.
    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(
        !wt1_path.exists(),
        "clean empty worker worktree must be removed after Followed::Left"
    );
    assert!(
        !has_local_branch(&h.repo, &wt1_spec.branch),
        "unused local branch {} must be deleted after Followed::Left",
        wt1_spec.branch
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree")
                && n.text.contains(&wt1_spec.branch)),
        "expected board note naming removed branch, got: {:?}",
        detail.notes
    );

    // Advance past WORKER_RETRY: next worker for the task gets `task/<id>` WITHOUT a
    // `-YYYYMMDD-HHMMSS` timestamp suffix!
    h.clock
        .advance(board::daemon::WORKER_RETRY + TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();
    let started = t3.started();
    assert_eq!(started.len(), 2, "expected second worker to start");
    assert_eq!(
        started[1].1.as_ref().unwrap().branch,
        format!("task/{task}"),
        "next worker must reuse task/<id> without timestamp suffix"
    );
}

#[tokio::test]
async fn push_dispatch_followed_left_waits_for_own_thread_to_stop_then_cleans_up() {
    let h = TestHarness::start().await;
    let task = h.create_task("Delayed stop worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    // Release task back to `open` while the worker's own T3 thread is STILL running.
    t3.set_running(vec![&thread1]);
    t3.set_thread_busy(&thread1, true);
    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();

    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    // Kept while its own thread runs, with one board note explaining why.
    assert!(wt1_path.exists());
    assert!(has_local_branch(&h.repo, &branch));
    assert_eq!(daemon.state.pending_empty_worktrees.len(), 1);
    let kept_notes_1 = h
        .user_client()
        .task(&task)
        .await
        .unwrap()
        .notes
        .into_iter()
        .filter(|n| n.text.contains("kept worker worktree"))
        .count();
    assert_eq!(kept_notes_1, 1);

    // Another tick while still running does NOT spam a duplicate note.
    h.clock.advance(TimeDelta::seconds(10));
    daemon.reconcile(h.clock.now()).await.unwrap();
    let kept_notes_2 = h
        .user_client()
        .task(&task)
        .await
        .unwrap()
        .notes
        .into_iter()
        .filter(|n| n.text.contains("kept worker worktree"))
        .count();
    assert_eq!(kept_notes_2, 1);

    // Now the worker thread finishes -> next reconcile cleans up the worktree and branch,
    // freeing `task/<id>` for the retry worker.
    t3.set_running(vec![]);
    t3.set_thread_busy(&thread1, false);
    h.clock
        .advance(board::daemon::WORKER_RETRY + TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(!wt1_path.exists());
    assert!(daemon.state.pending_empty_worktrees.is_empty());
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree") && n.text.contains(&branch)),
        "expected removal note after thread finished: {:?}",
        detail.notes
    );
    let started = t3.started();
    assert_eq!(started.len(), 2);
    assert_eq!(
        started[1].1.as_ref().unwrap().branch,
        branch,
        "next worker must reuse freed branch name"
    );
}

#[tokio::test]
async fn push_dispatch_worker_ended_without_claiming_cleans_up_empty_worktree() {
    let h = TestHarness::start().await;
    let task = h.create_task("Never claimed worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    // Agent registers and immediately ends without ever claiming the task.
    let agent1: AgentId = format!("t3:{thread1}").parse().unwrap();
    let c = h.device_client(Some(agent1.clone()));
    c.register(&RegisterAgent {
        id: agent1.clone(),
        runtime: Runtime::Claude,
        device: "mac-test".parse().unwrap(),
        role: AgentRole::Worker,
        title: Some("worker".to_owned()),
        repo: Some(REPO.to_owned()),
        branch: Some(branch.clone()),
        cwd: None,
        native_ids: BTreeMap::new(),
        forked_from: None,

        parent_agent: None,
        wakeable: None,
    })
    .await
    .unwrap();
    c.set_state(
        &agent1,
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

    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(!wt1_path.exists());
    assert!(!has_local_branch(&h.repo, &branch));
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree") && n.text.contains(&branch)),
        "expected removal note for unclaimed ended worker: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn push_dispatch_keeps_dirty_worktree_with_board_note() {
    let h = TestHarness::start().await;
    let task = h.create_task("Dirty stopped worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    std::fs::write(wt1_path.join("wip.txt"), "uncommitted\n").unwrap();
    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();

    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(wt1_path.exists(), "dirty worktree must be kept");
    assert!(
        has_local_branch(&h.repo, &branch),
        "branch of dirty worktree must be kept"
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch)
                && n.text.contains("uncommitted")
        }),
        "expected board note explaining dirty worktree was kept: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn push_dispatch_keeps_unpushed_commits_with_board_note() {
    let h = TestHarness::start().await;
    let task = h.create_task("Unpushed commit worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    // Clean working tree, but 1 local unpushed commit ahead of origin/main.
    std::fs::write(wt1_path.join("local.txt"), "committed\n").unwrap();
    git_ok(&wt1_path, &["add", "local.txt"]);
    git_ok(&wt1_path, &["commit", "-m", "unpushed local work"]);

    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();

    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(
        wt1_path.exists(),
        "worktree with unpushed commits must be kept"
    );
    assert!(
        has_local_branch(&h.repo, &branch),
        "branch with unpushed commits must be kept"
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch)
                && n.text.contains("unpushed commit")
        }),
        "expected board note explaining unpushed commits: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn push_dispatch_keeps_worktree_used_by_another_live_t3_thread() {
    let h = TestHarness::start().await;
    let task = h.create_task("Shared worktree live thread").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    // Another live T3 thread is running in the same worktree.
    let other_thread = "thread:project:p1:other-live";
    t3.insert_thread(
        other_thread,
        ThreadInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Claude,
            worktree: Some(wt1_path.clone()),
            runs: Some(1),
            busy: true,
        },
    );
    t3.set_running(vec![other_thread]);

    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();

    h.clock.advance(TimeDelta::seconds(5));
    daemon.reconcile(h.clock.now()).await.unwrap();

    assert!(
        wt1_path.exists(),
        "worktree used by live T3 thread must be kept"
    );
    assert!(has_local_branch(&h.repo, &branch));
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch)
                && n.text.contains(other_thread)
        }),
        "expected board note naming live T3 thread: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn push_dispatch_failed_removal_is_recorded_and_does_not_stop_reconcile() {
    let h = TestHarness::start().await;
    let task1 = h.create_task("Broken worktree task").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon = h.make_legacy_daemon(t3.clone());

    daemon.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task1).await;
    daemon.reconcile(h.clock.now()).await.unwrap();

    // Corrupt `.git` so `git status` fails during removal, and create a second ready task.
    std::fs::write(
        wt1_path.join(".git"),
        "gitdir: /nonexistent/broken/gitdir\n",
    )
    .unwrap();
    let task2 = h.create_task("Second task must still dispatch").await;

    h.device_client(Some(agent1))
        .task_action(&task1, "release")
        .await
        .unwrap();

    h.clock.advance(TimeDelta::seconds(5));
    // Reconcile MUST succeed despite the failed worktree removal.
    daemon.reconcile(h.clock.now()).await.unwrap();

    let detail1 = h.user_client().task(&task1).await.unwrap();
    assert!(
        detail1.notes.iter().any(|n| {
            n.text.contains("could not remove empty worker worktree") && n.text.contains(&branch)
        }),
        "expected failure board note on task1: {:?}",
        detail1.notes
    );
    let events = std::fs::read_to_string(h.home.state_dir().join("worktree-events.jsonl")).unwrap();
    assert!(events.contains("\"action\":\"empty_worker_cleanup_failed\""));

    // Second ready task was dispatched in the same reconcile pass.
    let started = t3.started();
    assert_eq!(
        started.len(),
        2,
        "reconcile must keep going and start task2"
    );
    assert_eq!(
        started[1].1.as_ref().unwrap().branch,
        format!("task/{task2}")
    );
}

#[tokio::test]
async fn pull_dispatch_renew_runs_cleans_up_empty_acp_worktree_and_keeps_unpushed() {
    let h = TestHarness::start().await;
    let task_clean = h.create_task("Pull ACP clean empty worker").await;
    let task_unpushed = h.create_task("Pull ACP unpushed worker").await;

    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h.make_pull_daemon(t3, Arc::clone(&fake_acp) as Arc<dyn Runner>, "acp");

    // Reconcile 1: claims and spawns workers for both tasks in daemon-managed worktrees.
    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 2, "expected 2 pull-dispatched ACP workers");
    let spawn_clean = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_clean.as_str()))
        .expect("clean task spawn")
        .clone();
    let spawn_unpushed = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_unpushed.as_str()))
        .expect("unpushed task spawn")
        .clone();

    let branch_clean = format!("task/{task_clean}");
    let branch_unpushed = format!("task/{task_unpushed}");
    assert!(spawn_clean.workdir.exists());
    assert!(spawn_unpushed.workdir.exists());
    assert!(has_local_branch(&h.repo, &branch_clean));
    assert!(has_local_branch(&h.repo, &branch_unpushed));

    // Add 1 local unpushed commit in `task_unpushed`'s worktree.
    std::fs::write(spawn_unpushed.workdir.join("work.txt"), "unpushed\n").unwrap();
    git_ok(&spawn_unpushed.workdir, &["add", "work.txt"]);
    git_ok(
        &spawn_unpushed.workdir,
        &["commit", "-m", "unpushed pull work"],
    );

    // Both workers finish without claiming/parking (tasks remain `open`).
    for spawn in [&spawn_clean, &spawn_unpushed] {
        fake_acp.set_status(
            &spawn.handle.native_id,
            RunnerStatus {
                state: RunnerState::Succeeded,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: Some(spawn.workdir.clone()),
                runs: Some(1),
                reason: None,
            },
        );
    }

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    // Clean empty ACP worker: worktree removed, local branch deleted, board note recorded.
    assert!(
        !spawn_clean.workdir.exists(),
        "clean empty pull ACP worktree must be removed"
    );
    assert!(
        !has_local_branch(&h.repo, &branch_clean),
        "unused branch {branch_clean} must be deleted"
    );
    let clean_detail = h.user_client().task(&task_clean).await.unwrap();
    assert!(
        clean_detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree")
                && n.text.contains(&branch_clean)),
        "expected removal note on clean pull task: {:?}",
        clean_detail.notes
    );

    // Unpushed ACP worker: BOTH worktree and local branch kept even after `cleanup_ended_worktrees`.
    assert!(
        spawn_unpushed.workdir.exists(),
        "unpushed pull ACP worktree must stay intact"
    );
    assert!(
        has_local_branch(&h.repo, &branch_unpushed),
        "unpushed branch {branch_unpushed} must stay intact"
    );
    let unpushed_detail = h.user_client().task(&task_unpushed).await.unwrap();
    assert!(
        unpushed_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch_unpushed)
                && n.text.contains("unpushed commit")
        }),
        "expected unpushed kept note on pull task: {:?}",
        unpushed_detail.notes
    );

    // Next worker for `task_clean` reuses `task/<id>` without a timestamp suffix.
    let next_spec = board::worktree::worker_worktree(&h.repo, &task_clean, h.clock.now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next_spec.branch, branch_clean);
}

#[tokio::test]
async fn pull_dispatch_renew_runs_cleans_up_empty_t3_worktree_and_reuses_branch() {
    let h = TestHarness::start().await;
    let task = h.create_task("Pull T3 clean empty worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let t3_runner = Arc::new(T3Runner::new(Arc::new(t3.clone()), h.home.clone()));
    let mut daemon = h.make_pull_daemon(t3.clone(), t3_runner as Arc<dyn Runner>, "t3");

    // Reconcile 1: claims and spawns a T3 worker on `task/<id>`.
    daemon.reconcile(h.clock.now()).await.unwrap();
    let started = t3.started();
    assert_eq!(started.len(), 1);
    let (thread1, wt1_spec, wt1_path) = started[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();
    assert_eq!(branch, format!("task/{task}"));
    assert!(wt1_path.exists());
    assert!(has_local_branch(&h.repo, &branch));

    // Thread finishes idle (not busy, runs = 1) leaving task `open`.
    t3.set_thread_busy(&thread1, false);
    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    assert!(
        !wt1_path.exists(),
        "empty pull-dispatched T3 worktree must be removed"
    );
    assert!(
        !has_local_branch(&h.repo, &branch),
        "unused pull-dispatched T3 branch {branch} must be deleted"
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree") && n.text.contains(&branch)),
        "expected removal note on pull T3 task: {:?}",
        detail.notes
    );

    // Next worker reuses `task/<id>` without a timestamp suffix.
    let next_spec = board::worktree::worker_worktree(&h.repo, &task, h.clock.now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next_spec.branch, branch);
}

#[tokio::test]
async fn pull_dispatch_worker_parked_in_review_keeps_local_task_branch() {
    let h = TestHarness::start().await;
    let task = h.create_task("Pull worker parked in review").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h.make_pull_daemon(t3, Arc::clone(&fake_acp) as Arc<dyn Runner>, "acp");

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawn = fake_acp.spawns().pop().expect("worker spawn");
    let branch = format!("task/{task}");
    assert!(has_local_branch(&h.repo, &branch));

    // Worker claims and parks the task in `review` before ending.
    let agent = spawn
        .spec
        .metadata
        .get("agent_id")
        .expect("preassigned agent_id")
        .parse::<AgentId>()
        .unwrap();
    let c = h.device_client(Some(agent.clone()));
    c.register(&RegisterAgent {
        id: agent.clone(),
        runtime: Runtime::Antigravity,
        device: "mac-test".parse().unwrap(),
        role: AgentRole::Worker,
        title: Some("worker".to_owned()),
        repo: Some(REPO.to_owned()),
        branch: Some(branch.clone()),
        cwd: None,
        native_ids: BTreeMap::new(),
        forked_from: None,

        parent_agent: None,
        wakeable: None,
    })
    .await
    .unwrap();
    let claimed = c.task_action(&task, "claim").await.unwrap();
    let mut upd = update_task_base(agent, claimed.version);
    upd.status = Some(TaskStatus::Review);
    c.update_task(&task, &upd).await.unwrap();

    fake_acp.set_status(
        &spawn.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    // Standard cleanup removes the clean worktree dir, but MUST keep `task/<id>` branch
    // because the task was parked in `review` (not left open / unclaimed).
    assert!(!spawn.workdir.exists());
    assert!(
        has_local_branch(&h.repo, &branch),
        "branch of a task parked in review must be preserved"
    );
}

#[tokio::test]
async fn pending_empty_worktree_survives_daemon_restart_via_local_db() {
    let h = TestHarness::start().await;
    let task = h.create_task("Restart persistence worker").await;
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let mut daemon1 = h.make_legacy_daemon(t3.clone());

    daemon1.reconcile(h.clock.now()).await.unwrap();
    let (thread1, wt1_spec, wt1_path) = t3.started()[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();

    let agent1 = h.register_and_claim(&format!("t3:{thread1}"), &task).await;
    daemon1.reconcile(h.clock.now()).await.unwrap();

    // Release while own thread is still running -> queued into daemon.db `pending_empty_worktrees`.
    t3.set_running(vec![&thread1]);
    t3.set_thread_busy(&thread1, true);
    h.device_client(Some(agent1))
        .task_action(&task, "release")
        .await
        .unwrap();
    h.clock.advance(TimeDelta::seconds(5));
    daemon1.reconcile(h.clock.now()).await.unwrap();
    assert_eq!(daemon1.state.pending_empty_worktrees.len(), 1);
    drop(daemon1);

    // Restart daemon from the same `Home` (`daemon.db`): pending cleanup is reloaded and
    // removes the empty worktree + branch once the thread stops.
    let mut daemon2 = h.make_legacy_daemon(t3.clone());
    assert_eq!(
        daemon2.state.pending_empty_worktrees.len(),
        1,
        "pending_empty_worktrees must persist across daemon restarts in daemon.db"
    );
    t3.set_running(vec![]);
    t3.set_thread_busy(&thread1, false);
    h.clock.advance(TimeDelta::seconds(5));
    daemon2.reconcile(h.clock.now()).await.unwrap();

    assert!(!wt1_path.exists());
    assert!(!has_local_branch(&h.repo, &branch));
    assert!(daemon2.state.pending_empty_worktrees.is_empty());
}

#[tokio::test]
async fn pull_dispatch_acp_only_host_cleans_up_empty_worktree_when_t3_unavailable() {
    let h = TestHarness::start().await;
    let task = h.create_task("Pull ACP-only host empty worker").await;

    // Simulate an ACP-only / headless host where T3 is unavailable (`running_threads` fails)
    // and no T3 runner is configured in the daemon's runner registry.
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    t3.fail_running.store(true, Ordering::SeqCst);
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h.make_pull_daemon(t3, Arc::clone(&fake_acp) as Arc<dyn Runner>, "acp");

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawn = fake_acp.spawns().pop().expect("ACP worker spawn");
    let branch = format!("task/{task}");
    assert!(spawn.workdir.exists());
    assert!(has_local_branch(&h.repo, &branch));

    // Worker finishes without claiming/committing, leaving the task `open`.
    fake_acp.set_status(
        &spawn.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    assert!(
        !spawn.workdir.exists(),
        "clean empty ACP worktree on ACP-only host must be removed even when T3 is unavailable"
    );
    assert!(
        !has_local_branch(&h.repo, &branch),
        "unused branch {branch} on ACP-only host must be deleted"
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree") && n.text.contains(&branch)),
        "expected removal note on ACP-only host task: {:?}",
        detail.notes
    );
    assert!(
        !detail
            .notes
            .iter()
            .any(|n| n.text.contains("could not list live T3 threads")),
        "ACP-only host must not fail closed on T3 thread listing: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn pull_dispatch_done_or_dropped_task_with_failed_or_cancelled_run_skips_empty_worktree_cleanup()
 {
    let h = TestHarness::start().await;
    let task_done = h.create_task("Pull ACP done task with failed exit").await;
    let task_dropped = h
        .create_task("Pull ACP dropped task with cancelled run")
        .await;

    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h.make_pull_daemon(t3, Arc::clone(&fake_acp) as Arc<dyn Runner>, "acp");

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 2, "expected 2 pull-dispatched ACP workers");
    let spawn_done = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_done.as_str()))
        .expect("done task spawn")
        .clone();
    let spawn_dropped = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_dropped.as_str()))
        .expect("dropped task spawn")
        .clone();

    let branch_done = format!("task/{task_done}");
    let branch_dropped = format!("task/{task_dropped}");

    // `task_done`: worker pushes a commit to origin, another agent (`t3:admin`, e.g. a review
    // judge or admin) closes the task as `Done` (`owner != run.agent_id`), and the worker's
    // run ends with a failed runner state (e.g., non-zero process exit).
    std::fs::write(spawn_done.workdir.join("done.txt"), "pushed work\n").unwrap();
    git_ok(&spawn_done.workdir, &["add", "done.txt"]);
    git_ok(&spawn_done.workdir, &["commit", "-m", "completed work"]);
    git_ok(&spawn_done.workdir, &["push", "-u", "origin", &branch_done]);

    let cur_done = h.user_client().task(&task_done).await.unwrap().task;
    h.user_client()
        .done(
            &task_done,
            &DoneTask {
                agent: "t3:admin".parse().unwrap(),
                version: cur_done.version,
                evidence: vec![NewEvidence {
                    kind: EvidenceKind::Check,
                    value: "cargo test".to_owned(),
                    exit_code: Some(0),
                }],
                summary: Some("completed".to_owned()),
                take: false,
            },
        )
        .await
        .unwrap();

    // `task_dropped`: admin drops the task while the worker run ends Cancelled.
    let dropped_cur = h.user_client().task(&task_dropped).await.unwrap().task;
    let mut drop_upd = update_task_base("t3:admin".parse().unwrap(), dropped_cur.version);
    drop_upd.status = Some(TaskStatus::Dropped);
    drop_upd.reason = Some("superseded".to_owned());
    h.user_client()
        .update_task(&task_dropped, &drop_upd)
        .await
        .unwrap();

    fake_acp.set_status(
        &spawn_done.handle.native_id,
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_done.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_status(
        &spawn_dropped.handle.native_id,
        RunnerStatus {
            state: RunnerState::Cancelled,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_dropped.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    for (task_id, spawn, branch, label) in [
        (&task_done, &spawn_done, &branch_done, "done"),
        (&task_dropped, &spawn_dropped, &branch_dropped, "dropped"),
    ] {
        // Standard daemon-managed worktree cleanup removes the clean checkout directory,
        // without triggering empty-worker branch deletion or posting a false note.
        assert!(
            !spawn.workdir.exists(),
            "standard cleanup should still remove clean daemon-managed worktree for {label} task"
        );
        assert!(
            has_local_branch(&h.repo, branch),
            "empty-worker cleanup must not delete local branch {branch} for {label} task"
        );
        let detail = h.user_client().task(task_id).await.unwrap();
        assert!(
            !detail.notes.iter().any(|n| {
                n.text.contains("worker stopped without commits")
                    || n.text.contains("removed empty worker worktree")
                    || n.text.contains("deleted unused local branch")
            }),
            "must not post false empty-worker note on {label} task: {:?}",
            detail.notes
        );
    }
}

#[derive(Default)]
struct MockOrcaCleanupHost {
    available: AtomicBool,
    running: Mutex<Vec<String>>,
    sessions: Mutex<BTreeMap<String, board::interactive_host::SessionInfo>>,
}

impl MockOrcaCleanupHost {
    fn new(available: bool) -> Self {
        Self {
            available: AtomicBool::new(available),
            running: Mutex::new(Vec::new()),
            sessions: Mutex::new(BTreeMap::new()),
        }
    }
}

impl board::interactive_host::InteractiveHost for MockOrcaCleanupHost {
    fn kind(&self) -> &'static str {
        "orca"
    }
    fn agent_source(&self) -> board_proto::AgentSource {
        board_proto::AgentSource::Orca
    }
    fn native_id_key(&self) -> &'static str {
        "orca_session_id"
    }
    fn is_available(&self) -> BoxFuture<'_, bool> {
        let avail = self.available.load(Ordering::SeqCst);
        Box::pin(async move { avail })
    }
    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<board::interactive_host::SessionInfo>>> {
        let found = self.sessions.lock().unwrap().get(session_id).cloned();
        Box::pin(async move { Ok(found) })
    }
    fn send<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: board::t3::SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn recent_messages<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<board::interactive_host::RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }
    fn running_sessions<'a>(&'a self, _: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        let avail = self.available.load(Ordering::SeqCst);
        let ids = self.running.lock().unwrap().clone();
        Box::pin(async move {
            if !avail {
                bail!("orca CLI unreachable");
            }
            Ok(ids)
        })
    }
}

#[tokio::test]
async fn pull_dispatch_acp_worker_cleanup_preserves_worktree_with_live_orca_session() {
    let h = TestHarness::start().await;
    let task = h
        .create_task("Pull ACP worker surfaced into live Orca session")
        .await;

    let orca = Arc::new(MockOrcaCleanupHost::new(true));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            Arc::clone(&fake_acp) as Arc<dyn Runner>,
            "acp",
        )
        .with_interactive_host(Some(
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ));

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawn = fake_acp.spawns().pop().expect("ACP worker spawn");
    let branch = format!("task/{task}");
    assert!(spawn.workdir.exists());
    assert!(has_local_branch(&h.repo, &branch));

    // A surfaced live Orca session is running in the ACP worker's worktree.
    let orca_sid = "orca-surf-live-1";
    orca.running.lock().unwrap().push(orca_sid.to_owned());
    orca.sessions.lock().unwrap().insert(
        orca_sid.to_owned(),
        board::interactive_host::SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: Some(spawn.workdir.clone()),
            runs: Some(1),
            busy: true,
        },
    );

    // ACP worker stops without claiming/committing, leaving the task `open`.
    fake_acp.set_status(
        &spawn.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    assert!(
        spawn.workdir.exists(),
        "worktree used by live surfaced Orca session must be preserved"
    );
    assert!(
        has_local_branch(&h.repo, &branch),
        "branch used by live surfaced Orca session must be preserved"
    );
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch)
                && n.text.contains(orca_sid)
        }),
        "expected board note naming live Orca session: {:?}",
        detail.notes
    );
}

#[tokio::test]
async fn pull_dispatch_acp_worker_cleanup_handles_unavailable_orca_by_task_owner() {
    let h = TestHarness::start().await;
    let task_owned = h
        .create_task("Pull ACP worker owned by Orca while Orca closed")
        .await;
    let task_unowned = h
        .create_task("Pull ACP worker unowned while Orca closed")
        .await;

    let orca = Arc::new(MockOrcaCleanupHost::new(false));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            Arc::clone(&fake_acp) as Arc<dyn Runner>,
            "acp",
        )
        .with_interactive_host(Some(
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ));

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 2, "expected both ACP workers to spawn");
    let spawn_owned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_owned.as_str()))
        .expect("owned task spawn")
        .clone();
    let spawn_unowned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_unowned.as_str()))
        .expect("unowned task spawn")
        .clone();

    // Mark the managed ACP run cancelled on the server (e.g. surfaced into Orca) and have the
    // surfaced Orca session claim `task_owned`, while `task_unowned` remains `open`.
    let owned_run_id: board_proto::RunId = spawn_owned.spec.run_id.parse().unwrap();
    h.user_client()
        .update_run(
            &owned_run_id,
            &board_proto::UpdateRun {
                state: Some(board_proto::RunState::Cancelled),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let orca_owner = h
        .register_and_claim("orca:surfaced-owner-7", &task_owned)
        .await;

    // Both ACP workers fail/stop without committing while Orca desktop app is closed.
    fake_acp.set_status(
        &spawn_owned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_owned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_status(
        &spawn_unowned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_unowned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    // 1. Owned by `orca:*` while Orca is unavailable -> fail closed, keep worktree + branch.
    let branch_owned = format!("task/{task_owned}");
    assert!(
        spawn_owned.workdir.exists(),
        "worktree owned by Orca session must be preserved when Orca is unavailable"
    );
    assert!(has_local_branch(&h.repo, &branch_owned));
    let owned_detail = h.user_client().task(&task_owned).await.unwrap();
    assert!(
        owned_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(orca_owner.as_str())
                && n.text.contains("unavailable")
        }),
        "expected fail-closed board note naming Orca owner: {:?}",
        owned_detail.notes
    );

    // 2. Unowned `open` task while Orca is unavailable -> clean up empty worktree + branch.
    let branch_unowned = format!("task/{task_unowned}");
    assert!(
        !spawn_unowned.workdir.exists(),
        "unowned empty ACP worktree must still be cleaned up when Orca is closed"
    );
    assert!(!has_local_branch(&h.repo, &branch_unowned));
}

struct MockCleanupHost {
    kind: &'static str,
    source: board_proto::AgentSource,
    native_id_key: &'static str,
    available: AtomicBool,
    running: Mutex<Vec<String>>,
    sessions: Mutex<BTreeMap<String, board::interactive_host::SessionInfo>>,
}

impl MockCleanupHost {
    fn orca(available: bool) -> Self {
        Self {
            kind: "orca",
            source: board_proto::AgentSource::Orca,
            native_id_key: "orca_session_id",
            available: AtomicBool::new(available),
            running: Mutex::new(Vec::new()),
            sessions: Mutex::new(BTreeMap::new()),
        }
    }

    fn t3(available: bool) -> Self {
        Self {
            kind: "t3",
            source: board_proto::AgentSource::T3,
            native_id_key: "t3_thread",
            available: AtomicBool::new(available),
            running: Mutex::new(Vec::new()),
            sessions: Mutex::new(BTreeMap::new()),
        }
    }
}

impl board::interactive_host::InteractiveHost for MockCleanupHost {
    fn kind(&self) -> &'static str {
        self.kind
    }
    fn agent_source(&self) -> board_proto::AgentSource {
        self.source
    }
    fn native_id_key(&self) -> &'static str {
        self.native_id_key
    }
    fn is_available(&self) -> BoxFuture<'_, bool> {
        let avail = self.available.load(Ordering::SeqCst);
        Box::pin(async move { avail })
    }
    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<board::interactive_host::SessionInfo>>> {
        let found = self.sessions.lock().unwrap().get(session_id).cloned();
        Box::pin(async move { Ok(found) })
    }
    fn send<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: board::t3::SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn recent_messages<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<board::interactive_host::RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }
    fn running_sessions<'a>(&'a self, _: &'a Path) -> BoxFuture<'a, Result<Vec<String>>> {
        let avail = self.available.load(Ordering::SeqCst);
        let ids = self.running.lock().unwrap().clone();
        let kind = self.kind;
        Box::pin(async move {
            if !avail {
                bail!("{kind} host unreachable");
            }
            Ok(ids)
        })
    }
}

#[tokio::test]
async fn pull_dispatch_primary_orca_secondary_t3_protects_live_and_idle_secondary_sessions() {
    let h = TestHarness::start().await;
    let task_live = h
        .create_task("Primary Orca + secondary T3 live session protection")
        .await;
    let task_idle = h
        .create_task("Primary Orca + secondary T3 idle owner protection")
        .await;

    let orca = Arc::new(MockCleanupHost::orca(true));
    let t3 = Arc::new(MockCleanupHost::t3(true));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            Arc::clone(&fake_acp) as Arc<dyn Runner>,
            "acp",
        )
        .with_interactive_host(Some(
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ))
        .with_extra_interactive_hosts(vec![
            Arc::clone(&t3) as Arc<dyn board::interactive_host::InteractiveHost>
        ]);

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 2);
    let spawn_live = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_live.as_str()))
        .expect("live task spawn")
        .clone();
    let spawn_idle = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_idle.as_str()))
        .expect("idle task spawn")
        .clone();

    // 1. Live secondary T3 session on `task_live`'s worktree (task still `open`).
    let t3_live_sid = "thread:sec:live-1";
    t3.running.lock().unwrap().push(t3_live_sid.to_owned());
    t3.sessions.lock().unwrap().insert(
        t3_live_sid.to_owned(),
        board::interactive_host::SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Claude,
            worktree: Some(spawn_live.workdir.clone()),
            runs: Some(1),
            busy: true,
        },
    );

    // 2. Idle (not running, non-archived) secondary T3 session owns `task_idle` on its worktree.
    let idle_run_id: board_proto::RunId = spawn_idle.spec.run_id.parse().unwrap();
    h.user_client()
        .update_run(
            &idle_run_id,
            &board_proto::UpdateRun {
                state: Some(board_proto::RunState::Cancelled),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let t3_idle_sid = "thread:sec:idle-2";
    let _t3_idle_owner = h
        .register_and_claim(&format!("t3:{t3_idle_sid}"), &task_idle)
        .await;
    t3.sessions.lock().unwrap().insert(
        t3_idle_sid.to_owned(),
        board::interactive_host::SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Claude,
            worktree: Some(spawn_idle.workdir.clone()),
            runs: Some(1),
            busy: false,
        },
    );

    fake_acp.set_status(
        &spawn_live.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_live.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_status(
        &spawn_idle.handle.native_id,
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_idle.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    let branch_live = format!("task/{task_live}");
    assert!(
        spawn_live.workdir.exists(),
        "worktree used by live secondary T3 session must be preserved"
    );
    assert!(has_local_branch(&h.repo, &branch_live));
    let live_detail = h.user_client().task(&task_live).await.unwrap();
    assert!(
        live_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch_live)
                && n.text.contains("T3 thread")
                && n.text.contains(t3_live_sid)
        }),
        "expected board note naming live secondary T3 thread: {:?}",
        live_detail.notes
    );

    let branch_idle = format!("task/{task_idle}");
    assert!(
        spawn_idle.workdir.exists(),
        "worktree owned by idle secondary T3 session must be preserved"
    );
    assert!(has_local_branch(&h.repo, &branch_idle));
    let idle_detail = h.user_client().task(&task_idle).await.unwrap();
    assert!(
        idle_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch_idle)
                && n.text.contains("T3 thread")
                && n.text.contains(t3_idle_sid)
        }),
        "expected board note naming idle secondary T3 session: {:?}",
        idle_detail.notes
    );
}

#[tokio::test]
async fn pull_dispatch_primary_orca_secondary_t3_unavailable_fails_closed_for_owner_and_fetches_once()
 {
    let h = TestHarness::start().await;
    let task_owned = h
        .create_task("Primary Orca + unavailable secondary T3 owned by T3")
        .await;
    let task_unowned = h
        .create_task("Primary Orca + unavailable secondary T3 unowned")
        .await;

    let orca = Arc::new(MockCleanupHost::orca(false));
    let t3 = Arc::new(MockCleanupHost::t3(false));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            Arc::clone(&fake_acp) as Arc<dyn Runner>,
            "acp",
        )
        .with_interactive_host(Some(
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ))
        .with_extra_interactive_hosts(vec![
            Arc::clone(&t3) as Arc<dyn board::interactive_host::InteractiveHost>
        ]);

    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 2);
    let spawn_owned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_owned.as_str()))
        .expect("owned task spawn")
        .clone();
    let spawn_unowned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_unowned.as_str()))
        .expect("unowned task spawn")
        .clone();

    let owned_run_id: board_proto::RunId = spawn_owned.spec.run_id.parse().unwrap();
    h.user_client()
        .update_run(
            &owned_run_id,
            &board_proto::UpdateRun {
                state: Some(board_proto::RunState::Cancelled),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let t3_owner = h
        .register_and_claim("t3:secondary-owner-3", &task_owned)
        .await;

    fake_acp.set_status(
        &spawn_owned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_owned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_status(
        &spawn_unowned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_unowned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clear_task_gets();
    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    // Task detail must be fetched at most once inside `cleanup_or_defer_empty_worker_worktree`
    // across both unavailable hosts (+1 in `finalize_ended_managed_run_worktree` = 2 total,
    // never 3).
    assert_eq!(
        h.task_get_count(&task_unowned),
        2,
        "cleanup pass across 2 unavailable hosts must cache task detail (1 finalize + 1 sweep)"
    );
    assert_eq!(
        h.task_get_count(&task_owned),
        2,
        "cleanup pass failing closed on 2nd host must reuse cached task detail (1 finalize + 1 sweep)"
    );

    let branch_owned = format!("task/{task_owned}");
    assert!(
        spawn_owned.workdir.exists(),
        "worktree owned by secondary T3 session must be preserved when secondary T3 is unavailable"
    );
    assert!(has_local_branch(&h.repo, &branch_owned));
    let owned_detail = h.user_client().task(&task_owned).await.unwrap();
    assert!(
        owned_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(t3_owner.as_str())
                && n.text.contains("unavailable")
        }),
        "expected fail-closed board note naming secondary T3 owner: {:?}",
        owned_detail.notes
    );

    let branch_unowned = format!("task/{task_unowned}");
    assert!(
        !spawn_unowned.workdir.exists(),
        "unowned empty ACP worktree must still be cleaned up when both hosts are unavailable"
    );
    assert!(!has_local_branch(&h.repo, &branch_unowned));
}

#[tokio::test]
async fn pull_dispatch_primary_t3_secondary_orca_guards_live_unavailable_and_unowned() {
    let h = TestHarness::start().await;
    let task_live = h
        .create_task("Primary T3 + secondary Orca live session")
        .await;
    let task_owned = h
        .create_task("Primary T3 + unavailable secondary Orca owned")
        .await;
    let task_unowned = h
        .create_task("Primary T3 + unavailable secondary Orca unowned")
        .await;

    // Raise parallel_tasks so all 3 spawn in one reconcile if needed, or run in two phases.
    let t3 = Arc::new(MockCleanupHost::t3(true));
    let orca = Arc::new(MockCleanupHost::orca(true));
    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            Arc::clone(&fake_acp) as Arc<dyn Runner>,
            "acp",
        )
        .with_interactive_host(Some(
            Arc::clone(&t3) as Arc<dyn board::interactive_host::InteractiveHost>
        ))
        .with_extra_interactive_hosts(vec![
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ]);

    // Phase 1: Secondary Orca is available with a live session on `task_live`'s worktree.
    h.user_client()
        .update_board(
            &h.slug,
            &UpdateBoard {
                parallel_tasks: Some(3),
                ..UpdateBoard::default()
            },
        )
        .await
        .unwrap();
    daemon.reconcile(h.clock.now()).await.unwrap();
    let spawns = fake_acp.spawns();
    assert_eq!(spawns.len(), 3);
    let spawn_live = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_live.as_str()))
        .expect("live task spawn")
        .clone();
    let spawn_owned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_owned.as_str()))
        .expect("owned task spawn")
        .clone();
    let spawn_unowned = spawns
        .iter()
        .find(|s| s.spec.metadata.get("task").map(String::as_str) == Some(task_unowned.as_str()))
        .expect("unowned task spawn")
        .clone();

    let orca_live_sid = "orca-sec-live-4";
    orca.running.lock().unwrap().push(orca_live_sid.to_owned());
    orca.sessions.lock().unwrap().insert(
        orca_live_sid.to_owned(),
        board::interactive_host::SessionInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: Some(spawn_live.workdir.clone()),
            runs: Some(1),
            busy: true,
        },
    );
    fake_acp.set_status(
        &spawn_live.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_live.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    let branch_live = format!("task/{task_live}");
    assert!(
        spawn_live.workdir.exists(),
        "worktree used by live secondary Orca session must be preserved"
    );
    assert!(has_local_branch(&h.repo, &branch_live));
    let live_detail = h.user_client().task(&task_live).await.unwrap();
    assert!(
        live_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(&branch_live)
                && n.text.contains("orca session")
                && n.text.contains(orca_live_sid)
        }),
        "expected board note naming live secondary Orca session: {:?}",
        live_detail.notes
    );

    // Phase 2: Secondary Orca becomes unavailable. `task_owned` is owned by `orca:*`, while
    // `task_unowned` stays `open`.
    orca.available.store(false, Ordering::SeqCst);
    let owned_run_id: board_proto::RunId = spawn_owned.spec.run_id.parse().unwrap();
    h.user_client()
        .update_run(
            &owned_run_id,
            &board_proto::UpdateRun {
                state: Some(board_proto::RunState::Cancelled),
                ..board_proto::UpdateRun::default()
            },
        )
        .await
        .unwrap();
    let orca_owner = h.register_and_claim("orca:sec-owner-9", &task_owned).await;

    fake_acp.set_status(
        &spawn_owned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Failed,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_owned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    fake_acp.set_status(
        &spawn_unowned.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_unowned.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );

    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    let branch_owned = format!("task/{task_owned}");
    assert!(
        spawn_owned.workdir.exists(),
        "worktree owned by unavailable secondary Orca session must be preserved"
    );
    assert!(has_local_branch(&h.repo, &branch_owned));
    let owned_detail = h.user_client().task(&task_owned).await.unwrap();
    assert!(
        owned_detail.notes.iter().any(|n| {
            n.text.contains("kept worker worktree")
                && n.text.contains(orca_owner.as_str())
                && n.text.contains("unavailable")
        }),
        "expected fail-closed board note naming secondary Orca owner: {:?}",
        owned_detail.notes
    );

    let branch_unowned = format!("task/{task_unowned}");
    assert!(
        !spawn_unowned.workdir.exists(),
        "unowned empty ACP worktree must still be cleaned up when secondary Orca is unavailable"
    );
    assert!(!has_local_branch(&h.repo, &branch_unowned));
}

#[tokio::test]
async fn pull_dispatch_secondary_t3_worker_resolves_session_info_for_deferral_and_cleanup() {
    let h = TestHarness::start().await;
    let task = h
        .create_task("Primary Orca + secondary T3 runner worker cleanup")
        .await;

    let orca = Arc::new(MockCleanupHost::orca(false));
    let t3 = WorktreeFakeT3::new(h._dir.path().join("t3-wt"));
    let t3_runner = Arc::new(T3Runner::new(Arc::new(t3.clone()), h.home.clone()));
    let t3_host: Arc<dyn board::interactive_host::InteractiveHost> = Arc::new(
        board::interactive_host::t3::T3Host::new(Arc::new(t3.clone())),
    );
    let mut daemon = h
        .make_pull_daemon(
            WorktreeFakeT3::new(h._dir.path().join("unused-t3")),
            t3_runner as Arc<dyn Runner>,
            "t3",
        )
        .with_interactive_host(Some(
            Arc::clone(&orca) as Arc<dyn board::interactive_host::InteractiveHost>
        ))
        .with_extra_interactive_hosts(vec![t3_host]);

    daemon.reconcile(h.clock.now()).await.unwrap();
    let started = t3.started();
    assert_eq!(started.len(), 1);
    let (thread1, wt1_spec, wt1_path) = started[0].clone();
    let branch = wt1_spec.unwrap().branch;
    let wt1_path = wt1_path.unwrap();
    assert!(wt1_path.exists());
    assert!(has_local_branch(&h.repo, &branch));

    // Mark the thread still present in `running_threads` while `busy = false` so `renew_runs`
    // observes the T3 run ended and invokes `cleanup_or_defer_empty_worker_worktree`, which
    // must match the secondary T3 host as the worker's host and defer cleanup rather than
    // deleting the worktree or misclassifying it as another live thread.
    t3.set_thread_busy(&thread1, false);
    t3.set_running(vec![&thread1]);
    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    assert!(
        wt1_path.exists(),
        "secondary T3 worker worktree must be deferred while own thread is still listed running"
    );
    assert_eq!(daemon.state.pending_empty_worktrees.len(), 1);

    // Once the secondary T3 thread stops, `renew_runs` drains `pending_empty_worktrees` and
    // cleans up both the empty worktree and local branch without needing a new dispatch.
    t3.set_running(vec![]);
    h.clock.advance(TimeDelta::seconds(5));
    daemon.renew_runs(h.clock.now()).await.unwrap();

    assert!(
        !wt1_path.exists(),
        "empty secondary T3 worker worktree must be removed once thread stops"
    );
    assert!(!has_local_branch(&h.repo, &branch));
    assert!(daemon.state.pending_empty_worktrees.is_empty());
    let detail = h.user_client().task(&task).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains("removed empty worker worktree") && n.text.contains(&branch)),
        "expected removal note after secondary T3 thread stopped: {:?}",
        detail.notes
    );
}
