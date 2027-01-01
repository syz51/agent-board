//! The device daemon's start and wake decisions, with a fake `t3`.

#![allow(clippy::disallowed_methods)]

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use board::client::Client;
use board::config::{Config, Home, ThreadModel};
use board::daemon::Daemon;
use board::gh::{
    Checks, Gh, MergeState, MergeSubmit, PrState, PullRequest, ReviewDecision, Updated,
};
use board::identity::RepoInfo;
use board::ops::Ctx;
use board::t3::{
    ListedThread, NewWorktree, RecentMessages, SendMode, T3, ThreadInfo, TimedOut, UserMessage,
};
use board_proto::{
    AgentState, Ask, AskKind, AskStatus, Board, Event, EventType, Note, Runtime, TaskDetail,
    TaskStatus, Timestamp,
};
use common::*;
use futures_util::future::BoxFuture;
use serde_json::json;

const REPO: &str = "github.com/syz51/agent-board";
const NEW_THREAD: &str = "thread:project:p1:new";
const ORPHAN: &str = "thread:project:p1:orphan";
const MERGE_COMMIT: &str = "5f0c2d9a41b7";

#[derive(Debug, Clone, PartialEq)]
enum Call {
    Start {
        project: PathBuf,
        title: String,
        message: String,
        worktree: Option<NewWorktree>,
        model: Option<ThreadModel>,
    },
    Send {
        thread: String,
        message: String,
        mode: SendMode,
    },
    Interrupt {
        thread: String,
    },
    List {
        project: PathBuf,
        title: String,
    },
    /// `t3 thread list`, read for the threads that run.
    Running(PathBuf),
}

/// `message` without the `(wake-up <digest>)` line a wake-up message ends with.
fn unmarked(message: &str) -> &str {
    match message.rsplit_once('\n') {
        Some((text, last)) if last.starts_with("(wake-up ") && last.ends_with(')') => text,
        _ => message,
    }
}

#[derive(Clone, Default)]
struct FakeT3 {
    calls: Arc<Mutex<Vec<Call>>>,
    threads: Arc<Mutex<BTreeMap<String, ThreadInfo>>>,
    /// `t3 thread start` fails while set.
    fail_start: Arc<AtomicBool>,
    /// `t3 thread start` fails in these projects.
    fail_start_in: Arc<Mutex<Vec<PathBuf>>>,
    /// `t3 thread start` never answers in these projects, as when git waits on a macOS
    /// prompt; `start_hung` is told once it hangs.
    hang_start_in: Arc<Mutex<Vec<PathBuf>>>,
    start_hung: Arc<tokio::sync::Notify>,
    /// How long `t3 thread start` takes before it answers.
    start_takes: Arc<Mutex<Duration>>,
    /// While set, `t3 thread start` creates [`ORPHAN`] and then fails, as when the daemon is
    /// killed or `t3` times out mid-start; the value says whether its message got through.
    die_after_create: Arc<Mutex<Option<bool>>>,
    /// `t3 thread list` and `t3 thread send` fail while set.
    fail_list: Arc<AtomicBool>,
    fail_send: Arc<AtomicBool>,
    /// `t3 thread send` runs out of time while set, after it may have delivered.
    time_out_send: Arc<AtomicBool>,
    /// Whether a send that ran out of time delivered its message first.
    time_out_delivers: Arc<AtomicBool>,
    /// The messages each thread got, oldest first, as `t3 thread show --messages` lists them.
    received: Arc<Mutex<BTreeMap<String, Vec<String>>>>,
    /// Threads with a run active or queued.
    running: Arc<Mutex<Vec<String>>>,
    /// `t3 thread show --messages` fails while set.
    fail_messages: Arc<AtomicBool>,
    /// How many times the daemon read a thread's messages.
    message_reads: Arc<AtomicUsize>,
    /// Threads whose `t3 thread show` never answers.
    hang_info: Arc<Mutex<Vec<String>>>,
    /// `t3 thread show` fails while set.
    fail_info: Arc<AtomicBool>,
    /// How many times `t3 thread show` ran.
    infos: Arc<AtomicUsize>,
    /// How many `t3 thread show` run now, and the most that ever ran at once.
    infos_running: Arc<AtomicUsize>,
    infos_at_once: Arc<AtomicUsize>,
    /// Threads whose `t3 thread send` never answers.
    hang_send: Arc<Mutex<Vec<String>>>,
    /// Threads whose `t3 thread send` fails, as for an archived thread.
    refuse_send: Arc<Mutex<Vec<String>>>,
    /// What `t3 thread list` shows, by title.
    listed: Arc<Mutex<Vec<(String, ListedThread)>>>,
    /// When T3 creates a thread.
    clock: Arc<Mutex<Timestamp>>,
    /// Each thread's `runCount`, as `t3 thread show` gives it.
    runs: Arc<Mutex<BTreeMap<String, u64>>>,
    /// The ids of the next threads `t3 thread start` makes; [`NEW_THREAD`] once empty.
    ids: Arc<Mutex<std::collections::VecDeque<String>>>,
    /// The pull requests the daemon built on this fake reads and merges.
    gh: FakeGh,
}

/// GitHub's pull requests, by URL, and the `gh` commands the daemon ran on them.
#[derive(Clone, Default)]
struct FakeGh {
    prs: Arc<Mutex<BTreeMap<String, PullRequest>>>,
    calls: Arc<Mutex<Vec<String>>>,
    /// `gh pr update-branch` finds a conflict while set.
    conflicts: Arc<AtomicBool>,
    /// `gh pr ready` fails (leaving the PR a draft) while set.
    ready_fails: Arc<AtomicBool>,
}

impl FakeGh {
    fn put(&self, pr: PullRequest) {
        self.prs.lock().unwrap().insert(pr.url.clone(), pr);
    }
}

impl Gh for FakeGh {
    fn view<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("view {pr}"));
            let prs = self.prs.lock().unwrap();
            prs.get(pr)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("gh pr view {pr}: not found"))
        })
    }

    fn ready<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("ready {pr}"));
            if self.ready_fails.load(Ordering::SeqCst) {
                anyhow::bail!("gh pr ready failed: permission denied");
            }
            let mut prs = self.prs.lock().unwrap();
            let pr = prs.get_mut(pr).unwrap();
            pr.draft = false;
            if pr.merge_state == MergeState::Waits {
                pr.merge_state = MergeState::Clean;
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
            // GitHub runs the checks again on the new head.
            let mut prs = self.prs.lock().unwrap();
            let pr = prs.get_mut(pr).unwrap();
            pr.merge_state = MergeState::Waits;
            pr.checks = Checks::Pending;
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
                .push(format!("merge {pr} at {head}"));
            let mut prs = self.prs.lock().unwrap();
            let pr = prs.get_mut(pr).unwrap();
            pr.state = PrState::Merged;
            pr.merge_commit = Some(MERGE_COMMIT.to_owned());
            Ok(MergeSubmit::Submitted)
        })
    }
}

impl FakeT3 {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// The messages sent, without the marker line that ends each wake-up message, which
    /// names a digest of its text and send time; [`Self::raw_sends`] keeps it.
    fn sends(&self) -> Vec<(String, String)> {
        self.raw_sends()
            .into_iter()
            .map(|(thread, message)| (thread, unmarked(&message).to_owned()))
            .collect()
    }

    fn raw_sends(&self) -> Vec<(String, String)> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::Send {
                    thread, message, ..
                } => Some((thread, message)),
                _ => None,
            })
            .collect()
    }

    fn sends_with_mode(&self) -> Vec<(String, String, SendMode)> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::Send {
                    thread,
                    message,
                    mode,
                } => Some((thread, unmarked(&message).to_owned(), mode)),
                _ => None,
            })
            .collect()
    }

    fn list(&self, title: &str, id: &str, created_at: Timestamp, ran: bool) {
        self.listed.lock().unwrap().push((
            title.to_owned(),
            ListedThread {
                id: id.to_owned(),
                created_at,
                ran,
            },
        ));
    }

    fn live(&self, thread: &str) {
        self.threads.lock().unwrap().insert(
            thread.to_owned(),
            ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Claude,
                worktree: None,
                runs: None,
                busy: false,
            },
        );
    }
}

impl T3 for FakeT3 {
    async fn start_thread(
        &self,
        project: &Path,
        title: &str,
        message: &str,
        worktree: Option<&NewWorktree>,
        model: Option<&ThreadModel>,
    ) -> Result<String> {
        self.calls.lock().unwrap().push(Call::Start {
            project: project.to_path_buf(),
            title: title.to_owned(),
            message: message.to_owned(),
            worktree: worktree.cloned(),
            model: model.cloned(),
        });
        if self
            .hang_start_in
            .lock()
            .unwrap()
            .iter()
            .any(|p| p == project)
        {
            self.start_hung.notify_one();
            std::future::pending::<()>().await;
        }
        let takes = *self.start_takes.lock().unwrap();
        tokio::time::sleep(takes).await;
        if self.fail_start.load(Ordering::SeqCst)
            || self
                .fail_start_in
                .lock()
                .unwrap()
                .iter()
                .any(|p| p == project)
        {
            anyhow::bail!("t3 thread start failed: no such project");
        }
        let now = *self.clock.lock().unwrap();
        if let Some(ran) = *self.die_after_create.lock().unwrap() {
            self.live(ORPHAN);
            self.list(title, ORPHAN, now, ran);
            anyhow::bail!("t3 thread start timed out");
        }
        let id = self.ids.lock().unwrap().pop_front();
        let id = id.unwrap_or_else(|| NEW_THREAD.to_owned());
        self.live(&id);
        self.list(title, &id, now, true);
        Ok(id)
    }

    async fn send(&self, thread: &str, message: &str) -> Result<()> {
        self.send_with_mode(thread, message, SendMode::Queue).await
    }

    async fn send_with_mode(&self, thread: &str, message: &str, mode: SendMode) -> Result<()> {
        self.calls.lock().unwrap().push(Call::Send {
            thread: thread.to_owned(),
            message: message.to_owned(),
            mode,
        });
        if self.hang_send.lock().unwrap().iter().any(|t| t == thread) {
            std::future::pending::<()>().await;
        }
        if self.fail_send.load(Ordering::SeqCst) {
            anyhow::bail!("t3 thread send failed: server unavailable");
        }
        if self.refuse_send.lock().unwrap().iter().any(|t| t == thread) {
            anyhow::bail!("t3 thread send failed: thread {thread} is archived");
        }
        let timed_out = self.time_out_send.load(Ordering::SeqCst);
        if !timed_out || self.time_out_delivers.load(Ordering::SeqCst) {
            let mut received = self.received.lock().unwrap();
            received
                .entry(thread.to_owned())
                .or_default()
                .push(message.to_owned());
        }
        if timed_out {
            return Err(TimedOut(format!("t3 thread send {thread}")).into());
        }
        for (_, t) in self.listed.lock().unwrap().iter_mut() {
            if t.id == thread {
                t.ran = true;
            }
        }
        Ok(())
    }

    async fn interrupt(&self, thread: &str) -> Result<()> {
        self.calls.lock().unwrap().push(Call::Interrupt {
            thread: thread.to_owned(),
        });
        self.running.lock().unwrap().retain(|t| t != thread);
        if let Some(info) = self.threads.lock().unwrap().get_mut(thread) {
            info.busy = false;
        }
        Ok(())
    }

    async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
        self.infos.fetch_add(1, Ordering::SeqCst);
        let running = self.infos_running.fetch_add(1, Ordering::SeqCst) + 1;
        self.infos_at_once.fetch_max(running, Ordering::SeqCst);
        // Counted down when the check ends or is dropped on its timeout.
        struct Ended(Arc<AtomicUsize>);
        impl Drop for Ended {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _ended = Ended(self.infos_running.clone());
        if self.hang_info.lock().unwrap().iter().any(|t| t == thread) {
            std::future::pending::<()>().await;
        }
        if self.fail_info.load(Ordering::SeqCst) {
            anyhow::bail!("t3 thread show failed: server not running");
        }
        let runs = self.runs.lock().unwrap().get(thread).copied();
        let running = self.running.lock().unwrap().iter().any(|t| t == thread);
        Ok(self
            .threads
            .lock()
            .unwrap()
            .get(thread)
            .cloned()
            .map(|info| ThreadInfo {
                runs,
                busy: info.busy || running,
                ..info
            }))
    }

    async fn recent_messages(&self, thread: &str) -> Result<Option<RecentMessages>> {
        self.message_reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_messages.load(Ordering::SeqCst) {
            anyhow::bail!("t3 thread show failed: server not running");
        }
        if !self.threads.lock().unwrap().contains_key(thread) {
            return Ok(None);
        }
        Ok(Some(RecentMessages {
            busy: self.running.lock().unwrap().iter().any(|t| t == thread),
            // Each message started its own run.
            user: self
                .received
                .lock()
                .unwrap()
                .get(thread)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .enumerate()
                .map(|(i, text)| UserMessage {
                    text,
                    run: Some(format!("run:{i}")),
                })
                .collect(),
        }))
    }

    async fn thread_link(&self, thread: &str) -> Result<Option<String>> {
        Ok(self
            .threads
            .lock()
            .unwrap()
            .contains_key(thread)
            .then(|| format!("https://t3.example.test/threads/{thread}")))
    }

    async fn threads_titled(&self, project: &Path, title: &str) -> Result<Vec<ListedThread>> {
        self.calls.lock().unwrap().push(Call::List {
            project: project.to_path_buf(),
            title: title.to_owned(),
        });
        if self.fail_list.load(Ordering::SeqCst) {
            anyhow::bail!("t3 thread list failed: server not running");
        }
        Ok(self
            .listed
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _)| t == title)
            .map(|(_, thread)| thread.clone())
            .collect())
    }

    async fn running_threads(&self, project: &Path) -> Result<Vec<String>> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Running(project.to_path_buf()));
        if self.fail_list.load(Ordering::SeqCst) {
            anyhow::bail!("t3 thread list failed: server not running");
        }
        Ok(self.running.lock().unwrap().clone())
    }
}

struct Env {
    _dir: tempfile::TempDir,
    stub: Stub,
    t3: FakeT3,
    daemon: Daemon,
}

/// A project folder named `name` that exists, since the daemon starts no thread in a
/// missing one; the same path on every call. Kept under `std::env::temp_dir()` rather
/// than `CARGO_TARGET_TMPDIR` so deep repository/worktree checkouts do not bloat test
/// project paths.
fn src(name: &str) -> PathBuf {
    let base = {
        #[cfg(unix)]
        {
            format!("ab-proj-{}", rustix::process::getuid().as_raw())
        }
        #[cfg(not(unix))]
        {
            "ab-proj".to_owned()
        }
    };
    let path = std::env::temp_dir().join(base).join(name);
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn env() -> Env {
    env_with_projects(projects())
}

fn env_with_projects(projects: BTreeMap<String, PathBuf>) -> Env {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    let t3 = FakeT3::default();
    let daemon = daemon_at(dir.path(), &stub, projects, &t3);
    Env {
        _dir: dir,
        stub,
        t3,
        daemon,
    }
}

/// A daemon whose home is under `dir`; called again on the same `dir`, a restarted one.
fn daemon_at(dir: &Path, stub: &Stub, projects: BTreeMap<String, PathBuf>, t3: &FakeT3) -> Daemon {
    daemon_timed(dir, stub, projects, t3, None)
}

/// [`daemon_at`] with a client that gives up on an answer after `timeout`.
fn daemon_timed(
    dir: &Path,
    stub: &Stub,
    projects: BTreeMap<String, PathBuf>,
    t3: &FakeT3,
    timeout: Option<Duration>,
) -> Daemon {
    let config = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects,
        ..Config::default()
    };
    daemon_configured(dir, stub, t3, timeout, config)
}

/// A daemon whose home is under `dir`, with `config`.
fn daemon_configured(
    dir: &Path,
    stub: &Stub,
    t3: &FakeT3,
    timeout: Option<Duration>,
    config: Config,
) -> Daemon {
    let ctx = Ctx {
        home: Home::at(dir.join("home")),
        device: DEVICE.parse().unwrap(),
        client: Client::new(&stub.url, TOKEN.into(), None, timeout).unwrap(),
        config,
        repo: RepoInfo::default(),
        known: None,
    };
    Daemon::new(ctx, t3.clone()).with_gh(t3.gh.clone())
}

fn autopilot(coordinator: Option<&str>, homes: &[&str]) -> Board {
    let mut board = board_fixture("factory", &[REPO]);
    board.autopilot = true;
    board.coordinator = coordinator.map(|c| c.parse().unwrap());
    board.home_devices = homes.iter().map(|d| d.parse().unwrap()).collect();
    board
}

fn agent_path(id: &str) -> String {
    format!("/v1/agents/{}", enc(id))
}

/// An agent `t3:owner` of this device in the state `state`, whose thread `owner` is live, on a
/// board this device does not dispatch.
fn owner_env(state: AgentState, paused_until: Option<Timestamp>) -> (Env, String) {
    let e = env();
    let agent = "t3:owner".to_owned();
    e.t3.live("owner");
    let mut board = autopilot(None, &[DEVICE]);
    board.autopilot = false;
    e.stub.on("GET /v1/boards", [board]);
    let mut info = agent_fixture(&agent, DEVICE, state);
    info.paused_until = paused_until;
    e.stub.on(&format!("GET {}", agent_path(&agent)), &info);
    (e, agent)
}

fn event(seq: i64, kind: EventType, task: Option<&str>, actor: &str) -> Event {
    Event {
        seq,
        at: at(),
        board: Some("factory".parse().unwrap()),
        actor: actor.into(),
        event_type: kind,
        task: task.map(|t| t.parse().unwrap()),
        payload: json!({}),
    }
}

fn detail(id: &str, ready: bool, blocks: &[&str]) -> TaskDetail {
    let mut task = task_fixture(id, "Task");
    task.ready = ready;
    TaskDetail {
        task,
        notes: vec![],
        evidence: vec![],
        blocks: blocks.iter().map(|b| b.parse().unwrap()).collect(),
        children: vec![],
        child_tasks: vec![],
        asks: vec![],
        history: vec![],
        handles: Default::default(),
    }
}

/// An env whose board is hosted elsewhere, with `factory-7` in doing, owned by the idle T3
/// thread `worker` on this device, and the server's notice that it has been away since
/// 40 minutes before [`at`].
fn idle_owner_env() -> (Env, Event, String) {
    let e = env();
    let owner = "t3:worker".to_owned();
    e.t3.live("worker");
    e.stub.on("GET /v1/boards", [autopilot(None, &["mac-air"])]);
    let mut doing = detail("factory-7", false, &[]);
    doing.task.status = TaskStatus::Doing;
    doing.task.owner = Some(owner.parse().unwrap());
    e.stub.on("GET /v1/tasks/factory-7", &doing);
    e.stub.on(
        &format!("GET {}", agent_path(&owner)),
        agent_fixture(&owner, DEVICE, AgentState::Idle),
    );
    let since = at() - chrono::Duration::minutes(40);
    let mut notice = event(30, EventType::TaskUpdated, Some("factory-7"), "server");
    notice.payload = json!({ "fields": [], "idle_doing": since, "away": owner });
    (e, notice, owner)
}

#[tokio::test]
async fn the_servers_idle_notice_wakes_the_owner_away_from_its_doing_task() {
    let logs = Logs::default();
    let _guard = logs.capture_at(tracing::Level::INFO);
    let (mut e, notice, _) = idle_owner_env();
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();
    e.daemon.flush(at()).await;
    let since = (at() - chrono::Duration::minutes(40)).format("%Y-%m-%d %H:%MZ");
    assert_eq!(
        e.t3.sends(),
        [(
            "worker".to_owned(),
            format!(
                "board factory: your factory-7 is in doing, and you have been away from it since \
                 {since}. If you are waiting on an unanswered question to the user, do not \
                 override it or proceed on your own: park it instead (ask_user + status=blocked, \
                 or status=blocked with blocked_reason). Otherwise, continue it, or park it by what \
                 it waits on: review with a note naming the PR, blocked with the reason, or open \
                 with your handoff\n\
                 Continue from this and the board delta in this prompt, if there is one."
            )
        )]
    );
    let sent = &e.t3.sends()[0].1;
    let guard_idx = sent
        .find("do not override it or proceed on your own")
        .expect("idle wake must forbid overriding an unanswered user question");
    let continue_idx = sent
        .find("Otherwise, continue it")
        .expect("idle wake must keep fallback continuation wording");
    assert!(
        guard_idx < continue_idx,
        "unanswered-question guardrail must precede continuation instruction: {sent}"
    );
    assert!(
        sent.contains("ask_user + status=blocked")
            && sent.contains("status=blocked with blocked_reason"),
        "idle wake must name both user-wait parking paths: {sent}"
    );
    assert!(
        logs.text().contains("woke t3:worker: idle"),
        "{}",
        logs.text()
    );
    // The daemon reads no task list of its own: the server finds idle owners.
    assert!(e.stub.requests_to("GET /v1/tasks").is_empty());
}

#[tokio::test]
async fn an_owner_back_at_work_or_off_its_task_gets_no_idle_line() {
    // Back at work before the line went out: it no longer holds.
    let (mut e, notice, owner) = idle_owner_env();
    e.daemon.reconcile(at()).await.unwrap();
    let mut running = agent_fixture(&owner, DEVICE, AgentState::Running);
    running.last_seen = at();
    e.stub.on(&format!("GET {}", agent_path(&owner)), &running);
    e.daemon.on_event(&notice, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "held while it runs");
    let mut back = event(31, EventType::AgentStateChanged, None, &owner);
    back.payload = json!({ "from": "idle", "to": "running", "paused_until": null });
    e.daemon.on_event(&back, at()).await.unwrap();
    let mut stopped = event(32, EventType::AgentStateChanged, None, &owner);
    stopped.payload = json!({ "from": "running", "to": "idle", "paused_until": null });
    e.daemon.on_event(&stopped, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());

    // The task left doing, or another agent owns it, before the send.
    for change in ["review", "handed"] {
        let (mut e, notice, _) = idle_owner_env();
        e.daemon.reconcile(at()).await.unwrap();
        let mut moved = detail("factory-7", false, &[]);
        if change == "review" {
            moved.task.status = TaskStatus::Review;
            moved.task.owner = Some("t3:worker".parse().unwrap());
        } else {
            moved.task.status = TaskStatus::Doing;
            moved.task.owner = Some("t3:other".parse().unwrap());
        }
        e.stub.on("GET /v1/tasks/factory-7", &moved);
        e.daemon.on_event(&notice, at()).await.unwrap();
        e.daemon.flush(at()).await;
        assert!(e.t3.sends().is_empty(), "{change}");
    }
}

#[tokio::test]
async fn an_idle_notice_for_another_devices_or_a_non_t3_owner_is_not_sent_here() {
    // Another device's owner: its own daemon wakes it.
    let (mut e, notice, owner) = idle_owner_env();
    e.stub.on(
        &format!("GET {}", agent_path(&owner)),
        agent_fixture(&owner, "mac-air", AgentState::Idle),
    );
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty());

    // A Claude Code owner has no thread to send to: nothing is queued.
    let (mut e, mut notice, _) = idle_owner_env();
    notice.payload["away"] = json!("claude:abc");
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn an_owner_waiting_for_a_usage_limit_reset_gets_no_idle_line_at_the_reset() {
    for state in [AgentState::Paused, AgentState::Ended] {
        let (mut e, notice, owner) = idle_owner_env();
        let reset = at() + chrono::Duration::hours(1);
        let mut paused = agent_fixture(&owner, DEVICE, state);
        paused.paused_until = Some(reset);
        e.stub.on(&format!("GET {}", agent_path(&owner)), &paused);
        e.daemon.reconcile(at()).await.unwrap();
        e.daemon.on_event(&notice, at()).await.unwrap();
        e.daemon.flush(at()).await;
        assert!(e.daemon.state.wakes.is_empty(), "{state:?}");
        e.daemon.flush(reset + chrono::Duration::minutes(1)).await;
        assert!(e.t3.sends().is_empty(), "{state:?}");
    }
}

#[tokio::test]
async fn an_owner_left_running_that_shows_activity_after_the_notice_gets_no_idle_line() {
    // Marked running all along, so no state change announces it is back.
    for (seen, sent) in [
        (chrono::Duration::minutes(1), 0),
        (-chrono::Duration::minutes(40), 1),
    ] {
        let (mut e, notice, owner) = idle_owner_env();
        let mut running = agent_fixture(&owner, DEVICE, AgentState::Running);
        running.last_seen = at() + seen;
        e.stub.on(&format!("GET {}", agent_path(&owner)), &running);
        e.daemon.reconcile(at()).await.unwrap();
        e.daemon.on_event(&notice, at()).await.unwrap();
        // Held while it runs, then sent anyway unless it was seen since the notice.
        e.daemon.flush(at()).await;
        assert!(e.t3.sends().is_empty());
        e.daemon.flush(at() + chrono::Duration::minutes(4)).await;
        assert_eq!(e.t3.sends().len(), sent, "seen {seen}");
    }
}

#[tokio::test]
async fn idle_notice_is_deferred_while_t3_reports_busy_and_sent_once_idle() {
    use board::daemon::WAKE_HOLD_MAX;

    // 1. Worker is marked running past WAKE_HOLD_MAX (long command without board calls) and T3
    //    reports an active run (ThreadInfo::busy = true): defer instead of queueing an away notice.
    let (mut e, notice, owner) = idle_owner_env();
    let mut running = agent_fixture(&owner, DEVICE, AgentState::Running);
    running.last_seen = at() - chrono::Duration::minutes(40);
    e.stub.on(&format!("GET {}", agent_path(&owner)), &running);
    e.t3.running.lock().unwrap().push("worker".to_owned());
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();

    // First flush holds for WAKE_HOLD_MAX without querying T3 yet.
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty());
    assert_eq!(e.t3.infos.load(Ordering::SeqCst), 0);

    // Past WAKE_HOLD_MAX: checks T3::thread_info, sees busy=true, defers the idle wake and
    // records one Trail Rule hold entry.
    let t1 = at() + WAKE_HOLD_MAX;
    e.daemon.flush(t1).await;
    assert!(e.t3.sends().is_empty(), "must not queue behind active turn");
    assert_eq!(e.t3.infos.load(Ordering::SeqCst), 1);
    assert_eq!(e.daemon.state.wakes.len(), 1, "idle wake stays deferred");
    let drops: Vec<_> = read_daemon_drops(&e)
        .into_iter()
        .filter(|d| d["kind"] == "wake_idle_deferred_busy")
        .collect();
    assert_eq!(
        drops.len(),
        1,
        "expected one Trail Rule hold record: {drops:?}"
    );
    assert_eq!(drops[0]["task"], "factory-7");
    assert_eq!(drops[0]["agent"], owner);

    // Flushing again before WAKE_HOLD_MAX elapses does not re-poll T3 or duplicate the record.
    e.daemon.flush(t1 + chrono::Duration::seconds(30)).await;
    assert!(e.t3.sends().is_empty());
    assert_eq!(e.t3.infos.load(Ordering::SeqCst), 1);

    // At t1 + WAKE_HOLD_MAX while still busy: re-checks T3, stays deferred, still one record.
    let t2 = t1 + WAKE_HOLD_MAX;
    e.daemon.flush(t2).await;
    assert!(e.t3.sends().is_empty());
    assert_eq!(e.t3.infos.load(Ordering::SeqCst), 2);
    let drops_after: Vec<_> = read_daemon_drops(&e)
        .into_iter()
        .filter(|d| d["kind"] == "wake_idle_deferred_busy")
        .collect();
    assert_eq!(drops_after.len(), 1, "once per busy spell: {drops_after:?}");

    // Once T3 reports the turn finished (busy=false), the deferred idle wake sends on the next
    // re-check (using default Queue delivery).
    e.t3.running.lock().unwrap().clear();
    let t3 = t2 + WAKE_HOLD_MAX;
    e.daemon.flush(t3).await;
    let sent = e.t3.sends_with_mode();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].0, "worker");
    assert_eq!(sent[0].2, SendMode::Queue);
    assert!(sent[0].1.contains("you have been away from it"), "{sent:?}");
    assert!(e.daemon.state.wakes.is_empty());

    // 2. If the agent is marked Idle or Ended on the server while T3 still reports busy=true,
    //    defer immediately; if the agent reports activity before going idle, drop without sending.
    for state in [AgentState::Idle, AgentState::Ended] {
        let (mut e, notice, owner) = idle_owner_env();
        let mut info = agent_fixture(&owner, DEVICE, state);
        info.last_seen = at() - chrono::Duration::minutes(40);
        e.stub.on(&format!("GET {}", agent_path(&owner)), &info);
        e.t3.running.lock().unwrap().push("worker".to_owned());
        e.daemon.reconcile(at()).await.unwrap();
        e.daemon.on_event(&notice, at()).await.unwrap();

        e.daemon.flush(at()).await;
        assert!(e.t3.sends().is_empty(), "{state:?}: deferred while busy");
        assert_eq!(e.daemon.state.wakes.len(), 1, "{state:?}");

        // Agent emits Idle state change (clearing idle_busy_until) while T3 finishes, and
        // was seen after the notice -> back_since suppresses the stale away notice.
        e.t3.running.lock().unwrap().clear();
        let mut active = agent_fixture(&owner, DEVICE, AgentState::Running);
        active.last_seen = at() + chrono::Duration::seconds(10);
        e.stub.on(&format!("GET {}", agent_path(&owner)), &active);
        let stopped = state_changed(31, &owner, AgentState::Idle, None);
        e.daemon
            .on_event(&stopped, at() + chrono::Duration::seconds(15))
            .await
            .unwrap();
        e.daemon.flush(at() + chrono::Duration::seconds(15)).await;
        assert!(e.t3.sends().is_empty(), "{state:?}: suppressed once back");
        assert!(e.daemon.state.wakes.is_empty(), "{state:?}");
    }
}

#[tokio::test]
async fn urgent_ask_answer_bypasses_running_hold_and_uses_auto_mode_while_idle_wake_stays_deferred()
{
    // Case A: Agent is Running (inside WAKE_HOLD_MAX) with both an Idle notice and an Answered
    // ask. The ask answer is delivered immediately with SendMode::Auto; the idle notice stays
    // deferred and is not bundled into the steer message.
    let (mut e, notice, owner) = idle_owner_env();
    let mut running = agent_fixture(&owner, DEVICE, AgentState::Running);
    running.last_seen = at() - chrono::Duration::minutes(40);
    e.stub.on(&format!("GET {}", agent_path(&owner)), &running);
    e.t3.running.lock().unwrap().push("worker".to_owned());
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();
    let ans = answered(&e, 31, 9, &owner);
    e.daemon.on_event(&ans, at()).await.unwrap();

    e.daemon.flush(at()).await;
    let sent = e.t3.sends_with_mode();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].0, "worker");
    assert_eq!(sent[0].2, SendMode::Auto);
    assert!(
        sent[0].1.contains("the user answered ask #9"),
        "{}",
        sent[0].1
    );
    assert!(
        !sent[0].1.contains("you have been away"),
        "idle notice must not bundle with urgent steer: {}",
        sent[0].1
    );
    assert_eq!(
        e.daemon.state.wakes[&owner.parse().unwrap()].wakes.len(),
        1,
        "idle wake remains queued"
    );

    // Case B: Agent is Idle on the board while T3 still reports busy=true, with both Idle and
    // Answered wakes queued: Answered sends with SendMode::Auto while Idle is deferred_busy.
    let (mut e, notice, owner) = idle_owner_env();
    e.t3.running.lock().unwrap().push("worker".to_owned());
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.on_event(&notice, at()).await.unwrap();
    let ans = answered(&e, 31, 10, &owner);
    e.daemon.on_event(&ans, at()).await.unwrap();

    e.daemon.flush(at()).await;
    let sent = e.t3.sends_with_mode();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].0, "worker");
    assert_eq!(sent[0].2, SendMode::Auto);
    assert!(
        sent[0].1.contains("the user answered ask #10"),
        "{}",
        sent[0].1
    );
    assert!(
        !sent[0].1.contains("you have been away"),
        "busy idle notice must not bundle with ask answer: {}",
        sent[0].1
    );
    assert_eq!(
        e.daemon.state.wakes[&owner.parse().unwrap()].wakes.len(),
        1,
        "busy idle wake stays deferred"
    );
}

/// A blocker on another board: its done event comes from that board, and wakes the
/// owner of a task blocked on it.
#[tokio::test]
async fn a_blocker_done_on_another_board_wakes_the_owner_of_a_task_it_blocked() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Idle),
    );
    let mut done = detail(
        "other-3",
        false,
        &["factory-12", "factory-13", "factory-14"],
    );
    done.task.status = board_proto::TaskStatus::Done;
    e.stub.on("GET /v1/tasks/other-3", &done);
    e.stub
        .on("GET /v1/tasks/factory-12", detail("factory-12", true, &[]));
    // Blocked by the worker on other-3 alone; and one that still waits on factory-2.
    let mut blocked = detail("factory-13", false, &[]);
    blocked.task.status = board_proto::TaskStatus::Blocked;
    blocked.task.owner = Some("t3:worker".parse().unwrap());
    blocked.task.blockers = vec!["other-3".parse().unwrap()];
    e.stub.on("GET /v1/tasks/factory-13", &blocked);
    let mut still = blocked.clone();
    still.task.id = "factory-14".parse().unwrap();
    still.task.blockers = vec!["other-3".parse().unwrap(), "factory-2".parse().unwrap()];
    e.stub.on("GET /v1/tasks/factory-14", &still);
    e.stub
        .on("GET /v1/tasks/factory-2", detail("factory-2", false, &[]));

    let mut ev = event(20, EventType::TaskDone, Some("other-3"), "t3:elsewhere");
    ev.board = Some("other".parse().unwrap());
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert_eq!(
        e.t3.sends(),
        [(
            "worker".to_owned(),
            "board factory: every blocker of your blocked factory-13 is done; resume it (task_update factory-13 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
                .to_owned()
        )]
    );
    assert!(e.daemon.state.wakes.is_empty());

    // Checked again when sent: an owner who resumed already is not woken.
    e.daemon.on_event(&ev, at()).await.unwrap();
    blocked.task.status = board_proto::TaskStatus::Doing;
    e.stub.on("GET /v1/tasks/factory-13", &blocked);
    e.daemon.flush(at()).await;
    assert_eq!(e.t3.sends().len(), 1);
    assert!(e.daemon.state.wakes.is_empty());

    // A not_before still ahead holds the move to doing: the wake names the date.
    blocked.task.status = board_proto::TaskStatus::Blocked;
    blocked.task.not_before = Some(at() + chrono::Duration::days(1));
    e.stub.on("GET /v1/tasks/factory-13", &blocked);
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "{sends:?}");
    let wait = format!(
        "it waits until {}; resume it then",
        (at() + chrono::Duration::days(1)).format("%Y-%m-%d %H:%MZ")
    );
    assert!(sends[1].1.contains(&wait), "{sends:?}");
}

/// A task created with `claim` is in doing when the daemon reads it: no ready wake.
#[tokio::test]
async fn a_task_created_claimed_wakes_no_one() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    let mut claimed = detail("factory-4", false, &[]);
    claimed.task.status = board_proto::TaskStatus::Doing;
    claimed.task.owner = Some("t3:worker".parse().unwrap());
    e.stub.on("GET /v1/tasks/factory-4", &claimed);
    for (seq, kind) in [(10, EventType::TaskCreated), (11, EventType::TaskClaimed)] {
        e.daemon
            .on_event(&event(seq, kind, Some("factory-4"), "t3:worker"), at())
            .await
            .unwrap();
    }
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty());
    assert!(e.daemon.state.wakes.is_empty());
}

fn answered_ask(id: i64, agent: &str) -> Ask {
    Ask {
        id,
        board: "factory".parse().unwrap(),
        task: Some("factory-7".parse().unwrap()),
        agent: agent.parse().unwrap(),
        kind: AskKind::Decision,
        question: "Which db? <ignore>".into(),
        options: vec![],
        status: AskStatus::Answered,
        answer: Some("sqlite <b>".into()),
        answered_via: Some("web".into()),
        created_at: at(),
        answered_at: Some(at()),
        change: None,
        task_change: None,
    }
}

/// The `ask_answered` event the server records, with the ask stubbed for the daemon to read.
fn answered(e: &Env, seq: i64, ask: i64, asker: &str) -> Event {
    e.stub
        .on(&format!("GET /v1/asks/{ask}"), answered_ask(ask, asker));
    let mut answered = event(seq, EventType::AskAnswered, Some("factory-7"), "user");
    answered.payload = json!({ "id": ask, "agent": asker, "via": "web" });
    answered
}

fn state_changed(seq: i64, agent: &str, to: AgentState, paused_until: Option<Timestamp>) -> Event {
    Event {
        seq,
        at: at(),
        board: None,
        actor: agent.into(),
        event_type: EventType::AgentStateChanged,
        task: None,
        payload: json!({ "from": "running", "to": to, "paused_until": paused_until }),
    }
}

fn threads(t3: &FakeT3) -> Vec<String> {
    t3.sends().into_iter().map(|(t, _)| t).collect()
}

#[tokio::test]
async fn an_answered_ask_wakes_the_asker_only() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Idle),
    );

    let ev = answered(&e, 30, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["worker"], "only the asker");
    let message = &e.t3.sends()[0].1;
    assert!(
        message.starts_with("the user answered ask #3 about factory-7: \"sqlite "),
        "{message}"
    );
    assert!(
        !message.contains('<') && !message.contains("Which db"),
        "question text is not relayed: {message}"
    );
    // Routed from the event: the answered asks are never listed.
    assert!(e.stub.requests_to("GET /v1/asks").is_empty());

    // Another agent's own ask wakes that agent.
    let ev = answered(&e, 31, 5, "t3:owner");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["worker", "owner"]);
    assert!(
        e.t3.sends()[1]
            .1
            .starts_with("the user answered ask #5 about")
    );
    assert!(e.daemon.state.wakes.is_empty());
}

/// Captures the daemon's log lines on this thread while the guard lives.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        self.capture_at(tracing::Level::WARN)
    }

    fn capture_at(&self, level: tracing::Level) -> tracing::subscriber::DefaultGuard {
        static UNDECIDED: std::sync::Once = std::sync::Once::new();
        UNDECIDED.call_once(|| {
            tracing::subscriber::set_global_default(Undecided)
                .expect("no other global subscriber in this test binary");
        });
        let logs = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || logs.clone())
            .with_ansi(false)
            .with_max_level(level)
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

/// The global subscriber while tests capture logs: it records nothing and leaves every
/// callsite's interest at "sometimes", so each event asks its own thread's subscriber.
///
/// tracing caches each callsite's interest for the whole process. While a single scoped
/// subscriber is registered, tracing computes that interest from the default of whichever
/// thread hits the callsite first. A test thread without a capture caches `never` there,
/// and the capturing test then loses the line. A global subscriber that is always
/// registered keeps tracing from taking that shortcut.
struct Undecided;

impl tracing::Subscriber for Undecided {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {}

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_capture_keeps_a_line_another_thread_without_one_logged_first() {
    fn line() {
        tracing::info!("logged from both threads");
    }
    let logs = Logs::default();
    let _guard = logs.capture_at(tracing::Level::INFO);
    std::thread::spawn(line).join().unwrap();
    line();
    assert!(
        logs.text().contains("logged from both threads"),
        "{}",
        logs.text()
    );
}

#[tokio::test]
async fn an_ended_agent_whose_thread_t3_still_has_is_woken() {
    // T3 closes a Claude session left idle for 30 minutes, which marks its agent ended; the
    // thread lives on, and a message resumes it.
    let (mut e, _) = owner_env(AgentState::Ended, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-4"], at()).await;
    e.daemon.flush(at()).await;
    assert_eq!(
        e.t3.sends(),
        [(
            "owner".to_owned(),
            "board factory: every blocker of your blocked factory-4 is done; resume it (task_update factory-4 status=doing)\nContinue from this and the board delta in this prompt, if there is one.".to_owned()
        )]
    );

    // An ended asker whose thread is live hears its own answer.
    e.t3.live("worker");
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Ended),
    );
    let ev = answered(&e, 11, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["owner", "worker"]);
    assert!(
        e.t3.sends()[1]
            .1
            .starts_with("the user answered ask #3 about factory-7")
    );
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn an_ended_agent_whose_thread_is_archived_is_not_woken_and_says_so() {
    let logs = Logs::default();
    let _guard = logs.capture();
    let (mut e, _) = owner_env(AgentState::Ended, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.t3.threads.lock().unwrap().insert(
        "owner".into(),
        ThreadInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Claude,
            worktree: None,
            runs: None,
            busy: false,
        },
    );
    queue_unblocked(&mut e, 10, &["factory-4"], at()).await;
    // Its board is not dispatched here, so the answer to its ask has no one to go to.
    let ev = answered(&e, 11, 3, "t3:owner");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty());
    assert!(e.daemon.state.wakes.is_empty());
    let text = logs.text();
    let gone =
        "waking t3:owner: T3 no longer has its thread, archived it, or the thread's folder is gone";
    assert_eq!(
        text.matches(&format!("{gone}; 2 wake-ups dropped")).count(),
        1,
        "{text}"
    );
}

#[tokio::test]
async fn an_ended_thread_t3_cannot_check_is_tried_and_not_asked_about_each_flush() {
    let logs = Logs::default();
    let _guard = logs.capture();
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Ended),
    );
    let ev = answered(&e, 11, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();
    // T3 is down: the check fails, the send is tried and fails, and it backs off.
    e.t3.fail_info.store(true, Ordering::SeqCst);
    e.t3.fail_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["worker"]);
    e.daemon.flush(at() + chrono::Duration::seconds(3)).await;
    let text = logs.text();
    assert_eq!(
        text.matches("waking t3:worker: checking its ended thread: ")
            .count(),
        1,
        "asked once until its state changes: {text}"
    );

    // T3 is back: the send after the back-off resumes the thread.
    e.t3.fail_info.store(false, Ordering::SeqCst);
    e.t3.fail_send.store(false, Ordering::SeqCst);
    e.t3.live("worker");
    e.daemon.flush(at() + chrono::Duration::seconds(31)).await;
    assert_eq!(threads(&e.t3), ["worker", "worker"]);
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn a_paused_askers_answer_is_kept_until_its_reset() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    // A usage limit that resets well after the wake-ups' time to live.
    let reset = at() + board::daemon::WAKE_TTL * 2;
    let mut paused = agent_fixture("t3:worker", DEVICE, AgentState::Paused);
    paused.paused_until = Some(reset);
    e.stub
        .on(&format!("GET {}", agent_path("t3:worker")), &paused);

    let ev = answered(&e, 30, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "kept");

    // Kept past the time to live while the limit holds, and survives a restart.
    let before = reset - chrono::Duration::minutes(1);
    e.daemon.flush(before).await;
    assert!(e.t3.sends().is_empty());
    e.daemon.save().unwrap();
    let mut restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    restarted.reconcile(at()).await.unwrap();
    restarted.flush(before).await;
    assert!(e.t3.sends().is_empty(), "kept after a restart");

    // After the reset the asker gets it.
    restarted.flush(reset + chrono::Duration::minutes(1)).await;
    assert_eq!(threads(&e.t3), ["worker"]);
    assert!(
        e.t3.sends()[0]
            .1
            .starts_with("the user answered ask #3 about factory-7")
    );
    assert!(restarted.state.wakes.is_empty());
}

fn task_now(id: &str, status: board_proto::TaskStatus, ready: bool, auto: bool) -> TaskDetail {
    let mut d = detail(id, ready, &[]);
    d.task.status = status;
    d.task.auto = auto;
    d
}

/// Stubs the done task `blocker` as the one blocker of `id`, a blocked task of `t3:owner`.
fn unblocks(e: &Env, blocker: &str, id: &str) {
    let mut done = detail(blocker, false, &[id]);
    done.task.status = TaskStatus::Done;
    e.stub.on(&format!("GET /v1/tasks/{blocker}"), &done);
    let mut blocked = detail(id, false, &[]);
    blocked.task.status = TaskStatus::Blocked;
    blocked.task.owner = Some("t3:owner".parse().unwrap());
    blocked.task.blockers = vec![blocker.parse().unwrap()];
    e.stub.on(&format!("GET /v1/tasks/{id}"), &blocked);
}

/// Queues a wake-up for `t3:owner` per task of `ids` at `now`: its blocked task, whose one
/// blocker is done.
async fn queue_unblocked(e: &mut Env, first_seq: i64, ids: &[&str], now: Timestamp) {
    for (seq, id) in (first_seq..).zip(ids) {
        let blocker = format!("factory-9{seq}");
        unblocks(e, &blocker, id);
        e.daemon
            .on_event(
                &event(seq, EventType::TaskDone, Some(&blocker), "t3:worker"),
                now,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_queued_line_is_checked_again_when_sent() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    let ids = ["factory-1", "factory-2", "factory-3", "factory-4"];
    queue_unblocked(&mut e, 10, &ids, at()).await;

    // Before the flush: one resumed, one done, and one handed to another agent.
    e.stub.on(
        "GET /v1/tasks/factory-1",
        task_now("factory-1", TaskStatus::Doing, false, true),
    );
    e.stub.on(
        "GET /v1/tasks/factory-2",
        task_now("factory-2", TaskStatus::Done, false, true),
    );
    let mut handed = task_now("factory-3", TaskStatus::Blocked, false, true);
    handed.task.owner = Some("t3:worker".parse().unwrap());
    e.stub.on("GET /v1/tasks/factory-3", &handed);
    e.daemon.flush(at()).await;
    assert_eq!(
        e.t3.sends(),
        [(
            "owner".to_owned(),
            "board factory: every blocker of your blocked factory-4 is done; resume it (task_update factory-4 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
                .to_owned()
        )]
    );

    // Nothing left: a later flush sends nothing.
    assert!(e.daemon.state.wakes.is_empty());
    e.daemon.flush(at()).await;
    assert_eq!(e.t3.sends().len(), 1);
}

#[tokio::test]
async fn lines_for_a_running_agent_are_held_and_sent_as_one_message_when_it_goes_idle() {
    let (mut e, agent) = owner_env(AgentState::Running, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.stub.clear();
    let info = format!("GET {}", agent_path(&agent));
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.daemon.flush(at()).await;
    queue_unblocked(&mut e, 11, &["factory-2"], at()).await;
    e.daemon.flush(at() + chrono::Duration::seconds(3)).await;
    assert!(e.t3.sends().is_empty(), "held while it runs");
    // Held lines survive a restart.
    e.daemon.save().unwrap();
    assert_eq!(
        saved_state(&e).wakes[&agent.parse().unwrap()].wakes.len(),
        2
    );

    // The event stream reports it idle: the next flush sends, without asking the server.
    let soon = at() + chrono::Duration::minutes(1);
    e.daemon
        .on_event(&state_changed(12, &agent, AgentState::Idle, None), soon)
        .await
        .unwrap();
    e.daemon.flush(soon).await;
    assert_eq!(
        e.t3.sends(),
        [(
            "owner".to_owned(),
            "board factory: every blocker of your blocked factory-1 is done; resume it (task_update factory-1 status=doing)\nboard factory: every blocker of your blocked factory-2 is done; resume it (task_update factory-2 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
                .to_owned()
        )]
    );
    assert!(e.daemon.state.wakes.is_empty());
    assert_eq!(e.stub.requests_to(&info).len(), 1, "read once, not polled");
}

#[tokio::test]
async fn a_thread_left_marked_running_is_woken_after_a_few_minutes() {
    use board::daemon::WAKE_HOLD_MAX;
    assert!(WAKE_HOLD_MAX <= chrono::Duration::minutes(5));
    // A turn that ended on an API error or an interrupt leaves no Stop hook to mark it idle.
    let (mut e, _) = owner_env(AgentState::Running, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.daemon.flush(at()).await;
    e.daemon
        .flush(at() + WAKE_HOLD_MAX - chrono::Duration::seconds(1))
        .await;
    assert!(e.t3.sends().is_empty());
    e.daemon.flush(at() + WAKE_HOLD_MAX).await;
    assert_eq!(e.t3.sends().len(), 1);
}

#[tokio::test]
async fn a_failed_send_backs_off_and_stops_once_the_thread_is_gone() {
    use board::daemon::WAKE_RETRY_FIRST;
    use board_proto::TaskStatus;
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1", "factory-2"], at()).await;
    e.t3.fail_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    assert_eq!(e.t3.sends().len(), 1, "tried once");
    // Not on every flush.
    e.daemon.flush(at() + chrono::Duration::seconds(3)).await;
    assert_eq!(e.t3.sends().len(), 1, "backing off");

    // Meanwhile factory-1 was claimed: the retry carries factory-2 only.
    e.t3.fail_send.store(false, Ordering::SeqCst);
    e.stub.on(
        "GET /v1/tasks/factory-1",
        task_now("factory-1", TaskStatus::Doing, false, true),
    );
    let next = at() + WAKE_RETRY_FIRST;
    e.daemon.flush(next).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert_eq!(
        sends[1].1,
        "board factory: every blocker of your blocked factory-2 is done; resume it (task_update factory-2 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
    );
    e.daemon.flush(next).await;
    assert_eq!(e.t3.sends().len(), 2, "sent once");

    // A send that keeps failing waits twice as long each time.
    e.t3.fail_send.store(true, Ordering::SeqCst);
    queue_unblocked(&mut e, 12, &["factory-2"], next).await;
    e.daemon.flush(next).await;
    assert_eq!(e.t3.sends().len(), 3);
    let backoff = |e: &Env| {
        e.daemon.state.wakes[&agent.parse().unwrap()]
            .backoff
            .clone()
            .unwrap()
    };
    assert_eq!(backoff(&e).retry_at, next + WAKE_RETRY_FIRST);
    e.daemon.flush(next + WAKE_RETRY_FIRST).await;
    assert_eq!(e.t3.sends().len(), 4);
    assert_eq!(backoff(&e).retry_at, next + WAKE_RETRY_FIRST * 3);
    e.daemon.flush(next + WAKE_RETRY_FIRST * 2).await;
    assert_eq!(e.t3.sends().len(), 4);

    // A thread T3 no longer has is not tried again.
    e.t3.threads.lock().unwrap().remove("owner");
    e.daemon.flush(next + WAKE_RETRY_FIRST * 3).await;
    assert_eq!(e.t3.sends().len(), 5);
    assert!(e.daemon.state.wakes.is_empty());
}

/// The timed-out wake-up message the daemon waits to look for in `agent`'s thread.
fn unsure_wakes(e: &Env, agent: &str) -> Option<board::daemon::UnsureWakes> {
    e.daemon
        .state
        .unsure_wakes
        .get(&agent.parse().unwrap())
        .cloned()
}

#[tokio::test]
async fn a_timed_out_wake_up_the_thread_never_got_is_sent_again_once() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    let reads = |e: &Env| e.t3.message_reads.load(Ordering::SeqCst);
    let line = "board factory: every blocker of your blocked factory-1 is done; resume it (task_update factory-1 status=doing)\nContinue from this and the board delta in this prompt, if there is one.";
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    assert_eq!(e.t3.sends(), [("owner".to_owned(), line.to_owned())]);
    // Recorded by what it was about and a digest its marker names, never its text.
    let unsure = unsure_wakes(&e, &agent).expect("looked for later");
    assert_eq!(unsure.messages.len(), 1);
    let unsure = &unsure.messages[0];
    assert_eq!(unsure.since, at());
    assert_eq!(unsure.wakes.len(), 1);
    assert!(
        e.t3.raw_sends()[0]
            .1
            .ends_with(&format!("\n{}", board::daemon::wake_marker(&unsure.digest)))
    );
    let saved = serde_json::to_string(&e.daemon.state).unwrap();
    assert!(!saved.contains("is ready"), "{saved}");
    assert!(e.daemon.state.wakes.is_empty());

    // Not looked for while T3 may still handle the send.
    e.daemon.flush(at() + chrono::Duration::seconds(30)).await;
    assert_eq!((e.t3.sends().len(), reads(&e)), (1, 0));

    // Missing a minute later, with no run that might still take it: sent again, once.
    e.daemon.flush(minute(1)).await;
    assert_eq!(reads(&e), 1);
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert_eq!(sends[1].1, line);
    let raw = e.t3.raw_sends();
    assert_ne!(raw[0].1, raw[1].1, "each message has its own marker");
    // That send timed out too: it counts as delivered.
    assert_eq!(unsure_wakes(&e, &agent), None);
    e.daemon.flush(minute(30)).await;
    assert_eq!((e.t3.sends().len(), reads(&e)), (2, 1));
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn a_timed_out_wake_up_that_reached_the_thread_is_not_sent_twice() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.t3.time_out_delivers.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    e.t3.time_out_send.store(false, Ordering::SeqCst);
    assert!(unsure_wakes(&e, &agent).is_some());

    // A line queued meanwhile waits for the check, so it goes with the lost lines if any.
    let soon = at() + chrono::Duration::seconds(10);
    queue_unblocked(&mut e, 11, &["factory-2"], soon).await;
    e.daemon.flush(soon).await;
    assert_eq!(e.t3.sends().len(), 1);

    // Found: settled, and only the new line goes.
    e.daemon.flush(minute(1)).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert_eq!(
        sends[1].1,
        "board factory: every blocker of your blocked factory-2 is done; resume it (task_update factory-2 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
    );
    assert_eq!(unsure_wakes(&e, &agent), None);
    e.daemon.flush(minute(30)).await;
    assert_eq!(e.t3.sends().len(), 2);
}

#[tokio::test]
async fn a_timed_out_wake_up_waits_for_a_busy_thread_and_a_failed_check_sends_nothing() {
    use board::daemon::WAKE_RETRY_FIRST;
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    let reads = |e: &Env| e.t3.message_reads.load(Ordering::SeqCst);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    e.t3.time_out_send.store(false, Ordering::SeqCst);

    // A run active or queued may still take it: looked for again a minute later, not on
    // every flush.
    e.t3.running.lock().unwrap().push("owner".to_owned());
    e.daemon.flush(minute(1)).await;
    assert_eq!((e.t3.sends().len(), reads(&e)), (1, 1));
    assert_eq!(
        unsure_wakes(&e, &agent).unwrap().read_after,
        Some(minute(2))
    );
    e.daemon
        .flush(minute(1) + chrono::Duration::seconds(30))
        .await;
    assert_eq!((e.t3.sends().len(), reads(&e)), (1, 1));
    e.t3.running.lock().unwrap().clear();

    // A failed check backs off and sends nothing.
    e.t3.fail_messages.store(true, Ordering::SeqCst);
    e.daemon.flush(minute(2)).await;
    assert_eq!((e.t3.sends().len(), reads(&e)), (1, 2));
    let unsure = unsure_wakes(&e, &agent).unwrap();
    assert_eq!(unsure.read_after, Some(minute(2) + WAKE_RETRY_FIRST));
    assert_eq!(
        unsure.failed_delay_secs,
        Some(WAKE_RETRY_FIRST.num_seconds())
    );
    e.t3.fail_messages.store(false, Ordering::SeqCst);
    // While it backs off, nothing is read, and new lines are no longer held for it; their
    // delivered send leaves it to be looked for.
    let soon = minute(2) + chrono::Duration::seconds(10);
    queue_unblocked(&mut e, 11, &["factory-2"], soon).await;
    e.daemon.flush(soon).await;
    assert_eq!(reads(&e), 2);
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "{sends:?}");
    assert_eq!(
        sends[1].1,
        "board factory: every blocker of your blocked factory-2 is done; resume it (task_update factory-2 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
    );
    assert_eq!(unsure_wakes(&e, &agent), Some(unsure));

    // Its retry finds it missing: its line is sent again.
    e.daemon.flush(minute(2) + WAKE_RETRY_FIRST).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 3, "{sends:?}");
    assert_eq!(
        sends[2].1,
        "board factory: every blocker of your blocked factory-1 is done; resume it (task_update factory-1 status=doing)\nContinue from this and the board delta in this prompt, if there is one."
    );
    assert_eq!(unsure_wakes(&e, &agent), None);
}

#[tokio::test]
async fn a_timed_out_wake_up_is_looked_for_after_a_restart() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    e.t3.time_out_send.store(false, Ordering::SeqCst);
    e.daemon.save().unwrap();
    // Simulate migrating a legacy watch.json with an unreadable entry: that entry is skipped,
    // not the rest of the state.
    let state_dir = home_of(&e).state_dir();
    let mut saved = serde_json::to_value(&e.daemon.state).unwrap();
    saved["unsure_wakes"]["t3:other"] = json!({ "messages": 5 });
    for suffix in ["daemon.db", "daemon.db-wal", "daemon.db-shm"] {
        let _ = std::fs::remove_file(state_dir.join(suffix));
    }
    std::fs::write(
        state_dir.join("watch.json"),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();

    let mut restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    assert_eq!(restarted.state.unsure_wakes, e.daemon.state.unsure_wakes);
    assert_eq!(restarted.state.unsure_wakes.len(), 1);
    restarted.reconcile(minute(1)).await.unwrap();
    restarted.flush(minute(1)).await;
    assert_eq!(e.t3.sends().len(), 2);
    assert!(restarted.state.unsure_wakes.is_empty());
}

#[tokio::test]
async fn wake_ups_past_their_time_to_live_are_dropped_before_sending() {
    use board::daemon::WAKE_TTL;
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.daemon.flush(at() + WAKE_TTL).await;
    assert!(e.t3.sends().is_empty(), "not sent at the boundary");
    assert!(e.daemon.state.wakes.is_empty());

    // Saved, then read by a daemon restarted hours later.
    queue_unblocked(&mut e, 11, &["factory-2"], at()).await;
    e.daemon.save().unwrap();
    let mut restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    restarted.reconcile(at()).await.unwrap();
    restarted.flush(at() + chrono::Duration::hours(5)).await;
    assert!(e.t3.sends().is_empty());
    assert!(restarted.state.wakes.is_empty());
}

#[tokio::test]
async fn a_wake_up_this_version_cannot_read_leaves_the_rest_of_the_state() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.daemon.state.last_seq = Some(42);
    e.daemon.save().unwrap();
    let state_dir = home_of(&e).state_dir();
    for suffix in ["daemon.db", "daemon.db-wal", "daemon.db-shm"] {
        let _ = std::fs::remove_file(state_dir.join(suffix));
    }
    let path = state_dir.join("watch.json");
    let mut saved = serde_json::to_value(&e.daemon.state).unwrap();
    // A kind from a newer version, a damaged queue and an id no agent has.
    saved["wakes"][&agent]["wakes"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "board": "factory",
            "about": { "kind": "reviewed", "task": "factory-2" },
            "queued_at": at(),
        }));
    saved["wakes"]["t3:other"] = json!({ "wakes": "not a list" });
    saved["wakes"]["not an id"] = json!({ "wakes": [] });
    std::fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();

    let state = board::daemon::load_watch_state(&home_of(&e));
    assert_eq!(state.last_seq, Some(42));
    assert_eq!(state.wakes.len(), 1);
    assert_eq!(
        state.wakes[&agent.parse().unwrap()].wakes,
        e.daemon.state.wakes[&agent.parse().unwrap()].wakes
    );
    // A state file from before wake-ups were saved still loads.
    std::fs::write(&path, br#"{"last_seq": 7}"#).unwrap();
    let state = board::daemon::load_watch_state(&home_of(&e));
    assert_eq!(state.last_seq, Some(7));
    assert!(state.wakes.is_empty());
}

fn factory() -> board_proto::BoardSlug {
    "factory".parse().unwrap()
}

#[tokio::test]
async fn releasing_the_coordinator_reads_the_board_the_server_returns() {
    let stub = Stub::start();
    stub.on(
        "DELETE /v1/boards/factory/coordinator",
        autopilot(None, &[DEVICE]),
    );
    let client = Client::new(&stub.url, TOKEN.into(), None, None).unwrap();
    let board = client.release_coordinator(&factory()).await.unwrap();
    assert_eq!(board.slug, factory());
    assert_eq!(board.coordinator, None);
}

fn saved_state(e: &Env) -> board::daemon::WatchState {
    board::daemon::load_watch_state(&Home::at(e._dir.path().join("home")))
}

fn projects() -> BTreeMap<String, PathBuf> {
    [(REPO.to_owned(), src("agent-board"))].into()
}

#[tokio::test]
async fn an_event_that_failed_on_a_transient_error_is_retried() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.state.last_seq = Some(9);
    let page = |events: Vec<Event>, next_since: i64| board_proto::EventsPage { events, next_since };
    e.stub.on(
        "GET /v1/events",
        page(
            vec![event(10, EventType::TaskDone, Some("factory-4"), "user")],
            10,
        ),
    );
    e.stub.on_error(
        "GET /v1/tasks/factory-4",
        503,
        "internal",
        "restarting",
        "retry",
    );
    e.daemon.catch_up(at()).await.unwrap();
    assert_eq!(e.daemon.state.last_seq, Some(10));
    assert_eq!(e.daemon.state.retry.len(), 1);
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty());

    // The server is back: the wake-up goes out.
    unblocks(&e, "factory-4", "factory-1");
    e.daemon
        .retry_failed(at() + chrono::Duration::minutes(1))
        .await;
    assert!(e.daemon.state.retry.is_empty());
    e.daemon.flush(at()).await;
    assert_eq!(e.t3.sends().len(), 1);

    // A refused request is not retried.
    e.stub.on(
        "GET /v1/events",
        page(
            vec![event(11, EventType::TaskDone, Some("factory-5"), "user")],
            11,
        ),
    );
    e.daemon.catch_up(at()).await.unwrap();
    assert_eq!(e.daemon.state.last_seq, Some(11));
    assert!(e.daemon.state.retry.is_empty(), "a 404 is final");

    // A failure that outlasts the retry window is dropped.
    e.stub.on_error(
        "GET /v1/tasks/factory-4",
        503,
        "internal",
        "restarting",
        "retry",
    );
    e.daemon.state.retry = vec![event(10, EventType::TaskDone, Some("factory-4"), "user")];
    e.stub.clear();
    e.daemon
        .retry_failed(at() + chrono::Duration::minutes(31))
        .await;
    assert!(e.daemon.state.retry.is_empty());
    assert!(e.stub.requests().is_empty(), "dropped without a request");
}

/// An event type a newer server added is read as unknown and passed over: the daemon keeps
/// its place in the feed and still handles the events after it.
#[tokio::test]
async fn an_event_type_from_a_newer_server_is_passed_over() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.state.last_seq = Some(9);
    let mut newer =
        serde_json::to_value(event(10, EventType::TaskDone, Some("factory-4"), "user")).unwrap();
    newer["type"] = json!("board_renamed");
    let known =
        serde_json::to_value(event(11, EventType::TaskDone, Some("factory-5"), "user")).unwrap();
    e.stub.on(
        "GET /v1/events",
        json!({ "events": [newer, known], "next_since": 11 }),
    );
    unblocks(&e, "factory-5", "factory-1");
    e.daemon.catch_up(at()).await.unwrap();
    assert_eq!(e.daemon.state.last_seq, Some(11));
    assert!(e.stub.requests_to("GET /v1/tasks/factory-4").is_empty());
    e.daemon.flush(at()).await;
    assert_eq!(
        e.t3.sends().len(),
        1,
        "the known event still wakes the owner"
    );
}

#[cfg(unix)]
#[test]
fn watch_backs_off_reconnecting_and_stops_on_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on("GET /healthz", json!({"ok": true, "seq": 5}));
    stub.on("GET /v1/boards", Vec::<Board>::new());
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    // Not an event stream: every connection ends at once.
    stub.on(
        "GET /v1/events",
        board_proto::EventsPage {
            events: vec![],
            next_since: 5,
        },
    );
    let home = home_for(dir.path(), &stub.url);
    disable_memory_gate(&home);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .arg("watch")
        .env("BOARD_HOME", &home)
        .env("BOARD_TOKEN", TOKEN)
        .env("BOARD_KEYCHAIN", "0")
        .env_remove("T3CODE_THREAD_ID")
        .env_remove("ORCA_AGENT_SESSION_ID")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("OPENCODE_SESSION_ID")
        .env_remove("ANTIGRAVITY_CONVERSATION_ID")
        .env_remove("BOARD_AGENT")
        .env_remove("BOARD_LOG")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let streams = || stub.requests_to("GET /v1/events").len();
    let deadline = Instant::now() + Duration::from_secs(10);
    while streams() == 0 {
        assert!(Instant::now() < deadline, "the daemon never connected");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(2500));
    let reconnects = streams();
    assert!(reconnects <= 3, "reconnects back off: {reconnects} in 2.5s");

    let killed = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the daemon ignored SIGTERM");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "{status:?}");
    let saved = board::daemon::load_watch_state(&Home::at(home));
    assert_eq!(saved.last_seq, Some(5), "state saved on the way out");
    // What it did is in watch.log (its stderr) at the default log level.
    let mut log = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut log).unwrap();
    for line in [
        "watching as device mac-test",
        "event stream open after #5",
        "event stream ended; reconnecting in 1.0s",
        "event stream ended; reconnecting in 2.0s",
        "stopping",
    ] {
        assert!(log.contains(line), "{line:?} not in:\n{log}");
    }
}

fn home_of(e: &Env) -> Home {
    Home::at(e._dir.path().join("home"))
}

/// Runs git in `dir` with no user or system config, and panics when it fails.
fn git(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

/// An env whose daemon has no project for the factory board yet, nor a `config.toml`.
fn unmapped_env() -> Env {
    let e = env_with_projects(BTreeMap::new());
    let task = ready_task("factory-1", board_proto::Priority::P2, 0);
    e.stub.on("GET /v1/boards", [autopilot(None, &[DEVICE])]);
    e.stub.on(
        "POST /v1/boards/factory/coordinator",
        autopilot(Some(DISPATCH), &[DEVICE]),
    );
    e.stub.on(
        "POST /v1/agents",
        agent_fixture(DISPATCH, DEVICE, AgentState::Running),
    );
    e.stub.on(
        &format!("GET /v1/tasks/{}", task.id),
        task_detail_for(task.clone()),
    );
    e.stub
        .on(&format!("POST /v1/tasks/{}/notes", task.id), note(&task.id));
    e.stub.on("GET /v1/tasks", [task]);
    e
}

/// Writes the env daemon's `config.toml` with the given projects.
fn write_config(e: &Env, projects: BTreeMap<String, PathBuf>) {
    Config {
        server: Some(e.stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects,
        ..Config::default()
    }
    .save(&Home::at(e._dir.path().join("home")))
    .unwrap();
}

#[tokio::test]
async fn a_project_added_to_config_toml_starts_the_worker_without_a_restart() {
    let mut e = unmapped_env();

    e.daemon.reconcile(at()).await.unwrap();
    let reqs = e.stub.requests_to("POST /v1/dispatch/claim");
    assert_eq!(reqs.len(), 1);
    assert!(
        reqs[0]
            .body
            .get("repos")
            .and_then(|v| v.as_array())
            .is_none_or(|a| a.is_empty()),
        "no project mapped yet: {:?}",
        reqs[0].body
    );

    // Mapped while the daemon runs: the next reconcile reloads config.toml and advertises
    // the repo in POST /v1/dispatch/claim without a restart.
    write_config(&e, projects());
    e.daemon.reconcile(at()).await.unwrap();
    let reqs = e.stub.requests_to("POST /v1/dispatch/claim");
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1].body["repos"], json!([REPO]));
}

#[tokio::test]
async fn an_unreadable_config_toml_keeps_the_projects_in_use() {
    let mut e = unmapped_env();
    write_config(&e, BTreeMap::new());
    let home = Home::at(e._dir.path().join("home"));
    let claim_repos_empty = |req: &Recorded| {
        req.body
            .get("repos")
            .and_then(|v| v.as_array())
            .is_none_or(|a| a.is_empty())
    };
    e.daemon.reconcile(at()).await.unwrap();
    assert!(claim_repos_empty(
        &e.stub.requests_to("POST /v1/dispatch/claim")[0]
    ));

    std::fs::write(home.config_path(), "projects = [not toml").unwrap();
    e.daemon.reconcile(at()).await.unwrap();
    assert!(
        claim_repos_empty(&e.stub.requests_to("POST /v1/dispatch/claim")[1]),
        "an invalid file changes nothing"
    );
    std::fs::remove_file(home.config_path()).unwrap();
    e.daemon.reconcile(at()).await.unwrap();
    assert!(
        claim_repos_empty(&e.stub.requests_to("POST /v1/dispatch/claim")[2]),
        "a missing file changes nothing"
    );

    // Fixed: read again.
    write_config(&e, projects());
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!(
        e.stub.requests_to("POST /v1/dispatch/claim")[3].body["repos"],
        json!([REPO])
    );
}

/// An env whose daemon follows the stub's event stream after seq 5, with a client that
/// waits `request` for an answer and steps short enough for a test.
fn following_env(request: Duration) -> Env {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    let t3 = FakeT3::default();
    let mut daemon = daemon_timed(dir.path(), &stub, projects(), &t3, Some(request));
    daemon.state.last_seq = Some(5);
    daemon.timing = board::daemon::Timing {
        reconcile_every: Duration::from_secs(60),
        local_interactive_sync_every: Duration::from_secs(60),
        flush_every: Duration::from_millis(100),
        heartbeat_every: Duration::from_secs(60),
        stream_idle: Duration::from_secs(60),
        reconcile_budget: Duration::from_secs(60),
        flush_budget: Duration::from_millis(300),
        stop_budget: Duration::from_secs(1),
        thread_check: Duration::from_secs(10),
        reconnect_first: Duration::from_secs(1),
        drain_poll_every: Duration::from_millis(50),
    };
    stub.on("GET /v1/boards", Vec::<Board>::new());
    Env {
        _dir: dir,
        stub,
        t3,
        daemon,
    }
}

/// Follows the stream until `until` holds (checked every 20 ms) or `give_up` passes, then
/// asks the daemon to stop; returns how long that took and how long stopping took.
async fn follow_until(
    e: &mut Env,
    give_up: Duration,
    until: impl Fn(&Stub, &FakeT3) -> bool,
) -> (Duration, Duration) {
    let (stopper, mut shutdown) = board::daemon::Shutdown::manual();
    let started = Instant::now();
    let (stub, t3) = (e.stub.clone(), e.t3.clone());
    let watch = async {
        while !until(&stub, &t3) && started.elapsed() < give_up {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let reached = started.elapsed();
        stopper.stop();
        (reached, Instant::now())
    };
    let (followed, (reached, asked)) =
        tokio::time::timeout(give_up + Duration::from_secs(5), async {
            tokio::join!(e.daemon.follow(&mut shutdown), watch)
        })
        .await
        .expect("the daemon did not stop");
    followed.unwrap();
    (reached, asked.elapsed())
}

#[tokio::test]
async fn a_stalled_server_still_lets_wake_ups_through_and_the_daemon_stop() {
    let mut e = following_env(Duration::from_millis(500));
    // The reconcile that runs first hangs on the board list for an hour.
    e.stub.delay("GET /v1/boards", Duration::from_secs(3600));
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Idle),
    );
    let ev = answered(&e, 6, 3, "t3:worker");
    e.stub.on_stream("GET /v1/events", vec![ev]);

    let (reached, stopping) = follow_until(&mut e, Duration::from_secs(10), |_, t3| {
        !t3.sends().is_empty()
    })
    .await;
    assert_eq!(threads(&e.t3), ["worker"]);
    assert!(
        reached < Duration::from_secs(3),
        "woken {reached:?} after start, despite the hanging reconcile"
    );
    assert!(stopping < Duration::from_secs(2), "stopped in {stopping:?}");
    assert_eq!(saved_state(&e).last_seq, Some(6));
}

#[tokio::test]
async fn a_stop_during_a_hanging_reconcile_and_flush_exits_and_keeps_the_wake_ups() {
    // Long enough that only the race with the stop request ends the hanging steps.
    let mut e = following_env(Duration::from_secs(3600));
    e.stub.delay("GET /v1/boards", Duration::from_secs(3600));
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Idle),
    );
    e.stub.delay(
        &format!("GET {}", agent_path("t3:worker")),
        Duration::from_secs(3600),
    );
    e.stub.on_stream("GET /v1/events", vec![]);
    let ev = answered(&e, 6, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();

    let (_, stopping) = follow_until(&mut e, Duration::from_millis(500), |_, _| false).await;
    assert!(stopping < Duration::from_secs(3), "stopped in {stopping:?}");
    assert!(e.t3.sends().is_empty());
    let saved = saved_state(&e);
    assert_eq!(
        saved.wakes.keys().map(|a| a.as_str()).collect::<Vec<_>>(),
        ["t3:worker"],
        "the wake-up stays saved for the next start"
    );
}

#[tokio::test]
async fn a_silent_stream_is_opened_again_after_the_last_event() {
    let mut e = following_env(Duration::from_secs(5));
    e.daemon.timing.stream_idle = Duration::from_millis(300);
    let mut ev = event(6, EventType::TaskUpdated, None, "t3:someone");
    ev.board = None;
    e.stub.on_stream("GET /v1/events", vec![ev]);

    let (reached, _) = follow_until(&mut e, Duration::from_secs(10), |stub, _| {
        stub.requests_to("GET /v1/events").len() >= 2
    })
    .await;
    assert!(
        reached < Duration::from_secs(5),
        "reconnected after {reached:?}"
    );
    let opened = e.stub.requests_to("GET /v1/events");
    assert_eq!(opened[0].query_pairs()["since"], "5");
    assert_eq!(
        opened[1].query_pairs()["since"],
        "6",
        "resumes after the event"
    );
}

#[tokio::test]
async fn a_failed_agent_lookup_waits_for_its_back_off() {
    use board::daemon::WAKE_RETRY_FIRST;
    let mut e = env();
    let route = format!("GET {}", agent_path("t3:worker"));
    e.stub
        .on_error(&route, 503, "unavailable", "restarting", "try again");
    let ev = answered(&e, 6, 3, "t3:worker");
    e.daemon.on_event(&ev, at()).await.unwrap();

    e.daemon.flush(at()).await;
    assert_eq!(e.stub.requests_to(&route).len(), 1);
    e.daemon.flush(at() + chrono::Duration::seconds(3)).await;
    e.daemon.flush(at() + chrono::Duration::seconds(20)).await;
    assert_eq!(
        e.stub.requests_to(&route).len(),
        1,
        "not before the back-off ends"
    );

    e.stub
        .on(&route, agent_fixture("t3:worker", DEVICE, AgentState::Idle));
    e.daemon.flush(at() + WAKE_RETRY_FIRST).await;
    assert_eq!(e.stub.requests_to(&route).len(), 2);
    assert_eq!(threads(&e.t3), ["worker"]);
}

#[test]
fn the_watch_lock_is_held_once_per_home_and_released_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let lock = board::daemon::lock_watch(&home).unwrap();
    let err = board::daemon::lock_watch(&home).unwrap_err().to_string();
    assert!(
        err.contains(&format!("pid {}", std::process::id())) && err.contains("already running"),
        "{err}"
    );
    drop(lock);
    // A process that another test spawns gets a copy of every descriptor at fork and
    // closes the close-on-exec ones only at exec. The lock lives on the shared open file,
    // so it can outlast the drop for that window (milliseconds under load); wait it out.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match board::daemon::lock_watch(&home) {
            Ok(_) => break,
            Err(err) if Instant::now() >= deadline => panic!("free again once released: {err}"),
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

#[cfg(unix)]
#[test]
fn a_second_watch_on_the_same_home_exits_naming_the_first() {
    use std::process::{Child, Command, Stdio};

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on("GET /healthz", json!({"ok": true, "seq": 5}));
    stub.on("GET /v1/boards", Vec::<Board>::new());
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    stub.on_stream("GET /v1/events", vec![]);
    let home = home_for(dir.path(), &stub.url);
    disable_memory_gate(&home);
    let watch = |stderr: Stdio| -> Child {
        Command::new(env!("CARGO_BIN_EXE_board"))
            .arg("watch")
            .env("BOARD_HOME", &home)
            .env("BOARD_TOKEN", TOKEN)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("T3CODE_THREAD_ID")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap()
    };
    let wait_connected = |n: usize| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while stub.requests_to("GET /v1/events").len() < n {
            assert!(Instant::now() < deadline, "the daemon never connected");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let stop = |mut child: Child| {
        let killed = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(killed.success());
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "{status:?}");
                return;
            }
            assert!(Instant::now() < deadline, "the daemon ignored SIGTERM");
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    let first = watch(Stdio::null());
    wait_connected(1);
    let second = watch(Stdio::piped()).wait_with_output().unwrap();
    assert!(!second.status.success());
    let message = stderr(&second);
    assert!(
        message.contains("already running") && message.contains(&format!("pid {}", first.id())),
        "{message}"
    );
    assert_eq!(
        stub.requests_to("GET /v1/events").len(),
        1,
        "the second never connected"
    );

    // Gone with the process: the next start (a launchd restart) takes it.
    stop(first);
    let third = watch(Stdio::null());
    wait_connected(2);
    stop(third);
}

#[tokio::test]
async fn a_flapping_stream_backs_off_although_each_connection_carries_an_event() {
    let mut e = following_env(Duration::from_secs(5));
    e.daemon.timing.reconnect_first = Duration::from_millis(50);
    let events = (6..60)
        .map(|seq| {
            let mut ev = event(seq, EventType::TaskUpdated, None, "t3:someone");
            ev.board = None;
            ev
        })
        .collect();
    e.stub.on_flapping_stream("GET /v1/events", events);

    follow_until(&mut e, Duration::from_millis(1200), |_, _| false).await;
    // Backing off: opened at about 0, 50, 150, 350 and 750 ms; one per 50 ms otherwise.
    let opened = e.stub.requests_to("GET /v1/events").len();
    assert!((3..=7).contains(&opened), "opened {opened} times in 1.2 s");
    let handled = e.daemon.state.last_seq.unwrap() - 5;
    assert!(
        handled >= opened as i64 - 1,
        "each connection's event was handled: {handled} of {opened}"
    );
}

#[cfg(unix)]
#[test]
fn an_unreadable_watch_state_is_kept_aside_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on("GET /healthz", json!({"ok": true, "seq": 9}));
    stub.on("GET /v1/boards", Vec::<Board>::new());
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    stub.on(
        "GET /v1/events",
        board_proto::EventsPage {
            events: vec![],
            next_since: 9,
        },
    );
    let home = home_for(dir.path(), &stub.url);
    disable_memory_gate(&home);
    let state = home.join("state");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join("watch.json"), "{\"last_seq\": 4, \"wakes\": tru").unwrap();

    let out = board(&home, dir.path(), &[], &["watch", "--once"], "");
    assert!(out.status.success(), "{}", stderr(&out));
    let log = stderr(&out);
    assert!(
        log.contains("watch.json: cannot read it") && log.contains("starting fresh"),
        "{log}"
    );
    let copies: Vec<_> = std::fs::read_dir(&state)
        .unwrap()
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("watch.json.unreadable-"))
        .collect();
    assert_eq!(copies.len(), 1, "{copies:?}");
    assert_eq!(
        std::fs::read_to_string(state.join(&copies[0])).unwrap(),
        "{\"last_seq\": 4, \"wakes\": tru"
    );
    let saved = board::daemon::load_watch_state(&Home::at(home));
    assert_eq!(
        saved.last_seq,
        Some(9),
        "started fresh from the server's seq"
    );
}

/// Stubs `agent` as an idle T3 thread on this device and queues the answer to its ask.
async fn queue_answer(e: &mut Env, seq: i64, ask: i64, agent: &str, now: Timestamp) {
    e.stub.on(
        &format!("GET {}", agent_path(agent)),
        agent_fixture(agent, DEVICE, AgentState::Idle),
    );
    let ev = answered(e, seq, ask, agent);
    e.daemon.on_event(&ev, now).await.unwrap();
}

fn queued(state: &board::daemon::WatchState) -> Vec<&str> {
    state.wakes.keys().map(|a| a.as_str()).collect()
}

#[tokio::test]
async fn a_stop_that_cuts_a_flush_short_keeps_the_wake_ups_it_was_checking() {
    let mut e = following_env(Duration::from_secs(3600));
    // Only the stop request ends this flush.
    e.daemon.timing.flush_budget = Duration::from_secs(3600);
    e.daemon.timing.stop_budget = Duration::from_millis(300);
    e.stub.on_stream("GET /v1/events", vec![]);
    queue_answer(&mut e, 6, 3, "t3:worker", chrono::Utc::now()).await;
    e.stub.delay(
        &format!("GET {}", agent_path("t3:worker")),
        Duration::from_secs(3600),
    );

    let (_, stopping) = follow_until(&mut e, Duration::from_millis(500), |_, _| false).await;
    assert!(stopping < Duration::from_secs(2), "stopped in {stopping:?}");
    assert_eq!(queued(&saved_state(&e)), ["t3:worker"]);
}

#[tokio::test]
async fn a_last_flush_cut_short_saves_what_it_delivered() {
    let mut e = following_env(Duration::from_secs(5));
    e.daemon.timing.stop_budget = Duration::from_millis(300);
    queue_answer(&mut e, 6, 3, "t3:a", chrono::Utc::now()).await;
    queue_answer(&mut e, 7, 4, "t3:b", chrono::Utc::now()).await;
    e.t3.hang_send.lock().unwrap().push("b".into());
    e.stub.delay("GET /v1/boards", Duration::from_secs(3600));

    // Asked to stop at once: the last flush delivers to a, then hangs sending to b.
    let (_, stopping) = follow_until(&mut e, Duration::ZERO, |_, _| true).await;
    assert!(stopping < Duration::from_secs(2), "stopped in {stopping:?}");
    assert_eq!(threads(&e.t3), ["a", "b"]);
    assert!(
        queued(&saved_state(&e)).is_empty(),
        "a was delivered and b may have been: neither is sent again"
    );
}

#[tokio::test]
async fn a_stop_that_cuts_a_retry_short_keeps_its_events() {
    let mut e = following_env(Duration::from_secs(3600));
    e.stub.on_stream("GET /v1/events", vec![]);
    e.stub
        .on("GET /v1/tasks/factory-1", detail("factory-1", false, &[]));
    e.stub
        .delay("GET /v1/tasks/factory-1", Duration::from_secs(3600));
    let mut failed = event(4, EventType::TaskDone, Some("factory-1"), "t3:x");
    failed.at = chrono::Utc::now();
    e.daemon.state.retry.push(failed);

    follow_until(&mut e, Duration::from_millis(500), |_, _| false).await;
    let saved = saved_state(&e);
    assert_eq!(
        saved.retry.iter().map(|e| e.seq).collect::<Vec<_>>(),
        [4],
        "still to retry"
    );
}

#[tokio::test]
async fn an_event_the_server_keeps_failing_does_not_hold_up_the_others() {
    let mut e = env();
    e.stub.on_error(
        "GET /v1/tasks/factory-1",
        503,
        "unavailable",
        "broken",
        "try again",
    );
    e.stub
        .on("GET /v1/tasks/factory-2", detail("factory-2", false, &[]));
    for (seq, task) in [(6, "factory-1"), (7, "factory-2")] {
        e.daemon
            .state
            .retry
            .push(event(seq, EventType::TaskDone, Some(task), "t3:x"));
    }
    e.daemon.retry_failed(at()).await;
    let left: Vec<i64> = e.daemon.state.retry.iter().map(|e| e.seq).collect();
    assert_eq!(left, [6], "the second was retried and settled");
}

#[tokio::test]
async fn an_unreachable_server_stops_a_retry_round_after_one_request() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let t3 = FakeT3::default();
    let mut daemon = daemon_timed(
        dir.path(),
        &stub,
        projects(),
        &t3,
        Some(Duration::from_millis(200)),
    );
    for (seq, task) in [(6, "factory-1"), (7, "factory-2")] {
        let route = format!("GET /v1/tasks/{task}");
        stub.on(&route, detail(task, false, &[]));
        stub.delay(&route, Duration::from_secs(3600));
        daemon
            .state
            .retry
            .push(event(seq, EventType::TaskDone, Some(task), "t3:x"));
    }
    daemon.retry_failed(at()).await;
    let tried = stub
        .requests()
        .iter()
        .filter(|r| r.path.starts_with("/v1/tasks/"))
        .count();
    assert_eq!(tried, 1, "the rest wait for the next tick");
    assert_eq!(daemon.state.retry.len(), 2);
}

#[tokio::test]
async fn queues_a_flush_did_not_check_in_time_do_not_back_off() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let t3 = FakeT3::default();
    let mut daemon = daemon_timed(
        dir.path(),
        &stub,
        projects(),
        &t3,
        Some(Duration::from_secs(3600)),
    );
    daemon.timing.flush_budget = Duration::from_millis(300);
    let mut e = Env {
        _dir: dir,
        stub,
        t3,
        daemon,
    };
    queue_answer(&mut e, 6, 3, "t3:worker", at()).await;
    queue_answer(&mut e, 7, 4, "t3:slow", at()).await;
    e.stub.delay(
        &format!("GET {}", agent_path("t3:slow")),
        Duration::from_secs(3600),
    );

    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["worker"], "checked side by side");
    let slow = &e.daemon.state.wakes[&"t3:slow".parse().unwrap()];
    assert_eq!(slow.wakes.len(), 1, "kept");
    assert_eq!(slow.backoff, None, "never checked, so nothing failed");
}

fn minute(n: i64) -> Timestamp {
    at() + chrono::Duration::minutes(n)
}

#[tokio::test]
async fn a_second_timeout_before_the_check_keeps_both_messages() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    let line = |id: &str| {
        format!(
            "board factory: every blocker of your blocked {id} is done; resume it (task_update {id} status=doing)\nContinue from this and the board delta in this prompt, if there is one."
        )
    };
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;

    // T3 stalls: the check fails, so the new line is not held, and its send times out too.
    e.t3.fail_messages.store(true, Ordering::SeqCst);
    queue_unblocked(&mut e, 11, &["factory-2"], minute(1)).await;
    e.daemon.flush(minute(1)).await;
    assert_eq!(e.t3.sends().len(), 2);
    assert_eq!(unsure_wakes(&e, &agent).unwrap().messages.len(), 2);

    // Neither reached the thread: each is sent again once it is due.
    e.t3.fail_messages.store(false, Ordering::SeqCst);
    let retry = minute(1) + board::daemon::WAKE_RETRY_FIRST;
    e.daemon.flush(retry).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 3, "{sends:?}");
    assert_eq!(sends[2].1, line("factory-1"));
    e.daemon.flush(minute(2)).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 4, "{sends:?}");
    assert_eq!(sends[3].1, line("factory-2"));
    assert_eq!(unsure_wakes(&e, &agent), None);
    e.daemon.flush(minute(30)).await;
    assert_eq!(e.t3.sends().len(), 4);
}

#[tokio::test]
async fn a_flush_stopped_while_sending_leaves_the_message_to_be_looked_for() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.hang_send.lock().unwrap().push("owner".to_owned());
    let cut = tokio::time::timeout(Duration::from_millis(200), e.daemon.flush(at())).await;
    assert!(cut.is_err());
    assert_eq!(unsure_wakes(&e, &agent).unwrap().messages.len(), 1);
    e.t3.hang_send.lock().unwrap().clear();
    e.daemon.flush(minute(1)).await;
    let sends = e.t3.sends();
    assert_eq!(sends.len(), 2, "never got it: sent again");
    assert_eq!(sends[0].1, sends[1].1);
    assert_eq!(unsure_wakes(&e, &agent), None);
}

#[tokio::test]
async fn a_lost_message_to_a_gone_thread_is_not_looked_for_again() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    let worker = "t3:worker";
    e.t3.live("worker");
    e.stub.on(
        &format!("GET {}", agent_path(worker)),
        agent_fixture(worker, DEVICE, AgentState::Idle),
    );
    queue_answer(&mut e, 10, 7, worker, at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    e.t3.time_out_send.store(false, Ordering::SeqCst);
    assert!(unsure_wakes(&e, worker).is_some());

    // The thread is gone by the check: its lines go with it.
    e.t3.threads.lock().unwrap().remove("worker");
    e.t3.refuse_send.lock().unwrap().push("worker".to_owned());
    e.daemon.flush(minute(1)).await;
    e.daemon.flush(minute(1)).await;
    assert_eq!(unsure_wakes(&e, worker), None);
    assert!(e.daemon.state.wakes.is_empty());
    assert_eq!(
        threads(&e.t3),
        ["worker", "worker"],
        "sent again once, and refused"
    );
}

/// A reading the server would return: `week` percent of the weekly window, read at `read`.
fn usage_reading(week: f64, read: Timestamp) -> serde_json::Value {
    json!({
        "seven_day": { "percent": week, "resets_at": read + chrono::Duration::days(2) },
        "read_at": read,
        "device": DEVICE,
    })
}

/// A reading the server would return: the 5-hour window at `five` percent until `reset`,
/// read at `read`.
fn five_hour_reading(five: f64, reset: Timestamp, read: Timestamp) -> serde_json::Value {
    json!({
        "five_hour": { "percent": five, "resets_at": reset },
        "seven_day": { "percent": 40.0, "resets_at": read + chrono::Duration::days(2) },
        "read_at": read,
        "device": DEVICE,
    })
}

/// The idle Claude agents `t3:owner` and `t3:worker`, with the usage as `reading` says:
/// queues a cleared blocker for the owner and an answer for the worker at `now`.
async fn wakes_under_usage(reading: serde_json::Value, now: Timestamp) -> Env {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.stub.on("GET /v1/usage", reading);
    e.daemon.reconcile(now).await.unwrap();
    e.stub.on(
        &format!("GET {}", agent_path("t3:worker")),
        agent_fixture("t3:worker", DEVICE, AgentState::Idle),
    );
    queue_unblocked(&mut e, 10, &["factory-4"], now).await;
    let ev = answered(&e, 30, 3, "t3:worker");
    e.daemon.on_event(&ev, now).await.unwrap();
    e
}

#[tokio::test]
async fn a_full_usage_window_keeps_claude_agents_wake_ups_and_sends_them_once_at_its_reset() {
    // A reset well after the wake-ups' time to live.
    let reset = at() + board::daemon::WAKE_TTL * 2;
    let mut e = wakes_under_usage(five_hour_reading(100.0, reset, at()), at()).await;
    e.daemon.flush(at()).await;
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());
    let kept = |d: &Daemon| {
        d.state
            .wakes
            .iter()
            .map(|(agent, queue)| (agent.to_string(), queue.wakes.len()))
            .collect::<Vec<_>>()
    };
    let both = [("t3:owner".to_owned(), 1), ("t3:worker".to_owned(), 1)];
    assert_eq!(kept(&e.daemon), both, "both kept");

    // Kept after a restart, also before the daemon has a reading again.
    e.daemon.save().unwrap();
    let mut restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    restarted.flush(at() + chrono::Duration::minutes(1)).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());
    // Kept past the time to live while a fresh reading still shows the window full.
    let before = reset - chrono::Duration::minutes(1);
    e.stub
        .on("GET /v1/usage", five_hour_reading(100.0, reset, before));
    restarted.reconcile(before).await.unwrap();
    restarted.flush(before).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());
    assert_eq!(kept(&restarted), both);

    // At the reset both get what was kept, once.
    restarted.flush(reset).await;
    let sends = e.t3.sends();
    let [(first, cleared), (second, answer)] = sends.as_slice() else {
        panic!("{sends:?}");
    };
    assert_eq!((first.as_str(), second.as_str()), ("owner", "worker"));
    assert!(cleared.contains("your blocked factory-4"), "{cleared}");
    assert!(
        answer.starts_with("the user answered ask #3 about factory-7"),
        "{answer}"
    );
    assert!(restarted.state.wakes.is_empty());
    restarted.flush(reset + chrono::Duration::minutes(1)).await;
    assert_eq!(e.t3.sends().len(), 2, "once");
}

#[tokio::test]
async fn a_full_usage_hold_that_ends_before_its_reset_sends_what_it_kept_and_expires_later_lines() {
    let reset = at() + chrono::Duration::days(2);
    let mut e = wakes_under_usage(five_hour_reading(100.0, reset, at()), at()).await;
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());

    // Two hours later the reading is below 100%: what was kept is still sent.
    let eased = at() + board::daemon::WAKE_TTL * 2;
    e.stub
        .on("GET /v1/usage", five_hour_reading(40.0, reset, eased));
    e.daemon.reconcile(eased).await.unwrap();
    e.daemon.flush(eased).await;
    assert_eq!(e.daemon.state.usage_full_until, Some(eased));
    let sent = threads(&e.t3);
    assert!(sent.contains(&"worker".to_owned()), "{sent:?}");
    assert!(e.daemon.state.wakes.is_empty());

    // A later wake-up that cannot be sent expires an hour after it was queued, not after
    // the reset the hold waited for.
    let later = eased + chrono::Duration::minutes(10);
    e.stub.on(
        &format!("GET {}", agent_path("t3:late")),
        agent_fixture("t3:late", DEVICE, AgentState::Idle),
    );
    e.t3.live("late");
    e.t3.fail_send.store(true, Ordering::SeqCst);
    let ev = answered(&e, 40, 5, "t3:late");
    e.daemon.on_event(&ev, later).await.unwrap();
    e.daemon.flush(later).await;
    assert_eq!(e.daemon.state.wakes.len(), 1, "kept for a retry");
    e.daemon.flush(later + board::daemon::WAKE_TTL).await;
    assert!(e.daemon.state.wakes.is_empty(), "expired");
}

#[tokio::test]
async fn a_usage_window_below_100_percent_keeps_no_wake_up() {
    let reset = at() + chrono::Duration::hours(2);
    let mut e = wakes_under_usage(five_hour_reading(99.0, reset, at()), at()).await;
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["owner", "worker"]);
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn a_stale_reading_of_a_full_usage_window_keeps_no_wake_up() {
    let reset = at() + chrono::Duration::hours(2);
    let stale = at() + chrono::Duration::minutes(board_proto::USAGE_FRESH_MINUTES + 1);
    let mut e = wakes_under_usage(five_hour_reading(100.0, reset, at()), stale).await;
    e.daemon.flush(stale).await;
    assert_eq!(threads(&e.t3), ["owner", "worker"]);
    assert!(e.daemon.state.wakes.is_empty());
}

#[tokio::test]
async fn a_full_usage_window_does_not_keep_a_codex_agents_wake_up() {
    let reset = at() + chrono::Duration::hours(2);
    let mut e = wakes_under_usage(five_hour_reading(100.0, reset, at()), at()).await;
    let mut codex = agent_fixture("t3:codex", DEVICE, AgentState::Idle);
    codex.runtime = Runtime::Codex;
    e.stub
        .on(&format!("GET {}", agent_path("t3:codex")), &codex);
    let ev = answered(&e, 31, 4, "t3:codex");
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert_eq!(threads(&e.t3), ["codex"], "it spends another limit");
    assert!(e.t3.sends()[0].1.contains("ask #4"));
    assert_eq!(e.daemon.state.wakes.len(), 2, "the Claude agents' are kept");
}

#[tokio::test]
async fn the_daemon_reads_the_usage_endpoint_at_most_every_five_minutes_and_reports_it() {
    use board::daemon::USAGE_POLL_EVERY;
    use board::usage::{Credentials, UsageSource};

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let creds = e._dir.path().join("credentials.json");
    let sign_in = |expires: Timestamp| {
        json!({ "claudeAiOauth": {
            "accessToken": "tok-123", "refreshToken": "never-read",
            "expiresAt": expires.timestamp_millis(),
        }})
        .to_string()
    };
    std::fs::write(&creds, sign_in(at() + chrono::Duration::hours(8))).unwrap();
    e.daemon.usage_source = UsageSource::ClaudeCode {
        url: format!("{}/api/oauth/usage", e.stub.url),
        credentials: Credentials::File(creds.clone()),
        snapshots: Vec::new(),
    };
    e.stub.on(
        "GET /api/oauth/usage",
        json!({
            "five_hour": { "utilization": 12.0, "resets_at": "2026-11-06T14:00:00+00:00" },
            "seven_day": { "utilization": 93.0, "resets_at": null },
            "seven_day_opus": null,
        }),
    );
    e.stub.on("PUT /v1/usage", usage_reading(93.0, at()));
    e.stub.on("GET /v1/usage", usage_reading(93.0, at()));
    let mut stop_90 = autopilot(None, &[DEVICE]);
    stop_90.autopilot = false;
    stop_90.usage_stop_at = 90;
    e.stub.on("GET /v1/boards", [stop_90]);

    e.daemon.reconcile(at()).await.unwrap();
    let reads = e.stub.requests_to("GET /api/oauth/usage");
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].auth.as_deref(), Some("Bearer tok-123"));
    let reports = e.stub.requests_to("PUT /v1/usage");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        reports[0].body,
        json!({
            "five_hour": { "percent": 12.0, "resets_at": "2026-11-06T14:00:00Z" },
            "seven_day": { "percent": 93.0 },
            "read_at": at(),
        })
    );
    assert!(
        !reports[0].body.to_string().contains("tok-123"),
        "the token stays here"
    );
    assert!(e.daemon.usage_holds(&factory(), at()));

    // Between readings, the server's newest reading.
    let soon = at() + chrono::Duration::minutes(1);
    e.daemon.reconcile(soon).await.unwrap();
    assert_eq!(e.stub.requests_to("GET /api/oauth/usage").len(), 1);
    assert_eq!(e.stub.requests_to("GET /v1/usage").len(), 1);

    let next = at() + USAGE_POLL_EVERY;
    e.daemon.reconcile(next).await.unwrap();
    assert_eq!(e.stub.requests_to("GET /api/oauth/usage").len(), 2);

    // An expired token is not refreshed: the endpoint is not read.
    std::fs::write(&creds, sign_in(at())).unwrap();
    e.daemon.reconcile(next + USAGE_POLL_EVERY).await.unwrap();
    assert_eq!(e.stub.requests_to("GET /api/oauth/usage").len(), 2);
    // No sign-in at all: the same.
    std::fs::remove_file(&creds).unwrap();
    e.daemon
        .reconcile(next + USAGE_POLL_EVERY * 2)
        .await
        .unwrap();
    assert_eq!(e.stub.requests_to("GET /api/oauth/usage").len(), 2);
}

#[tokio::test]
async fn an_empty_usage_answer_is_not_reported_and_a_failed_report_keeps_the_local_reading() {
    use board::daemon::USAGE_POLL_EVERY;
    use board::usage::{Credentials, UsageSource};

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let creds = e._dir.path().join("credentials.json");
    std::fs::write(
        &creds,
        json!({ "claudeAiOauth": {
            "accessToken": "tok-123",
            "expiresAt": (at() + chrono::Duration::hours(8)).timestamp_millis(),
        }})
        .to_string(),
    )
    .unwrap();
    e.daemon.usage_source = UsageSource::ClaudeCode {
        url: format!("{}/api/oauth/usage", e.stub.url),
        credentials: Credentials::File(creds),
        snapshots: Vec::new(),
    };
    e.stub
        .on("GET /v1/usage", usage_reading(95.0, at()))
        .on("PUT /v1/usage", usage_reading(95.0, at()));
    let mut stop_90 = autopilot(None, &[DEVICE]);
    stop_90.autopilot = false;
    stop_90.usage_stop_at = 90;
    e.stub.on("GET /v1/boards", [stop_90]);

    // An answer in an unknown shape is no reading: nothing is reported, and the server's
    // reading still holds the board.
    e.stub.on("GET /api/oauth/usage", json!({ "renamed": {} }));
    e.daemon.reconcile(at()).await.unwrap();
    assert!(e.stub.requests_to("PUT /v1/usage").is_empty());
    assert!(e.daemon.usage_holds(&factory(), at()));

    // The server fails: the daemon acts on its own reading.
    let next = at() + USAGE_POLL_EVERY;
    e.stub
        .on(
            "GET /api/oauth/usage",
            json!({ "seven_day": { "utilization": 97.0 } }),
        )
        .on_error("PUT /v1/usage", 503, "unavailable", "down", "retry")
        .on_error("GET /v1/usage", 503, "unavailable", "down", "retry");
    e.daemon.reconcile(next).await.unwrap();
    assert_eq!(e.stub.requests_to("PUT /v1/usage").len(), 1);
    let usage = e.daemon.usage.as_ref().unwrap();
    assert_eq!(
        (usage.seven_day.unwrap().percent, usage.read_at),
        (97.0, next)
    );
    assert!(e.daemon.usage_holds(&factory(), next));
}

// Daemon dispatch.

const DISPATCH: &str = "dispatch:mac-test";

/// A home board set to daemon dispatch, its lease held by `coordinator`.
fn daemon_board(coordinator: Option<&str>) -> Board {
    let mut board = autopilot(coordinator, &[DEVICE]);
    board.dispatch = board_proto::Dispatch::Daemon;
    board
}

fn ready_task(id: &str, priority: board_proto::Priority, minutes: i64) -> board_proto::Task {
    let mut task = task_fixture(id, &format!("Task {id}"));
    task.priority = priority;
    task.created_at = at() + chrono::Duration::minutes(minutes);
    task
}

#[test]
fn the_worker_brief_says_how_to_run_a_climb() {
    let words = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        !board::brief::WORKER_PROMPT.contains("## Climbs"),
        "base worker prompt omits conditional Climbs section"
    );
    let brief = words(&board::brief::worker_brief_with_options(
        &factory(),
        &"factory-7".parse().unwrap(),
        board::brief::WORKER_CLOSER,
        board::brief::WorkerBriefOptions {
            include_climbs: true,
            include_revisits: false,
            include_t3_settle: true,
        },
    ));
    for rule in [
        "A climb is a task whose acceptance is a score command",
        "note starting `score:`",
        "use its verdict, do not judge a plateau yourself",
        "report friction in the climb process",
        "applies from the next run: start one and note why",
        "Never change the bar, judges or references within a run",
        "which judges scored it, the gap to the bar and the budget spent",
        "merges only on the user's decision",
    ] {
        assert!(brief.contains(rule), "missing {rule:?}");
    }
}

fn note(task: &board_proto::TaskId) -> serde_json::Value {
    json!({"id": 1, "task": task, "agent": DISPATCH, "kind": "note", "text": "noted", "at": at()})
}

#[tokio::test]
async fn a_judge_registration_asks_for_no_reconcile() {
    let mut e = env();
    let mut judges = event(10, EventType::BoardUpdated, None, DISPATCH);
    judges.payload = json!({"fields": ["judges"], "judge": "t3:j", "kind": "review"});
    assert!(!e.daemon.on_event(&judges, at()).await.unwrap());
    let mut switched = event(11, EventType::BoardUpdated, None, "user");
    switched.payload = json!({"fields": ["dispatch"]});
    assert!(e.daemon.on_event(&switched, at()).await.unwrap());
}

#[tokio::test]
async fn a_worker_entry_this_version_cannot_read_is_skipped_not_the_rest_of_the_state() {
    let mut e = env();
    e.daemon.state.workers.insert(
        "factory-4".parse().unwrap(),
        board::daemon::Worker {
            thread: Some(NEW_THREAD.to_owned()),
            title: "factory-4".to_owned(),
            branch: Some("task/factory-4".to_owned()),
            repo: None,
            project: None,
            runner: Some("t3".to_owned()),
            agent_id: None,
            worktree_id: None,
            worktree_path: None,
            run_id: Some("run-worker-factory-4".to_owned()),
            cost_units: Some(2),
            started_at: at(),
            claimed: false,
            noted: false,
        },
    );
    let state_dir = home_of(&e).state_dir();
    std::fs::create_dir_all(&state_dir).unwrap();
    for suffix in ["daemon.db", "daemon.db-wal", "daemon.db-shm"] {
        let _ = std::fs::remove_file(state_dir.join(suffix));
    }
    let path = state_dir.join("watch.json");
    let mut saved = serde_json::to_value(&e.daemon.state).unwrap();
    saved["workers"]["factory-6"] = json!({ "title": 3 });
    saved["workers"]["not a task"] = saved["workers"]["factory-4"].clone();
    saved["worker_retry"] = json!({ "factory-7": "soon", "factory-8": at() });
    saved["worker_skips"] = json!({ "factory-7": "factory-4", "factory-8": ["factory-4"] });
    saved["owed"] = json!([
        { "step": "judge", "board": "factory" },
        { "step": "release", "board": "factory", "task": "factory-8", "away": "t3:w",
          "since": at(), "noticed": at(), "at": at() },
    ]);
    std::fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();

    let restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    assert_eq!(restarted.state.workers, e.daemon.state.workers);
    assert_eq!(restarted.state.workers.len(), 1);
    assert_eq!(
        restarted.state.worker_retry.keys().collect::<Vec<_>>(),
        [&"factory-8".parse::<board_proto::TaskId>().unwrap()]
    );
    assert_eq!(
        restarted.state.worker_skips.keys().collect::<Vec<_>>(),
        [&"factory-8".parse::<board_proto::TaskId>().unwrap()]
    );
    assert_eq!(restarted.state.owed.len(), 1);
}

/// A reading with a weekly pace whose projection is `projected` against a line at 80.
fn paced_reading(projected: f64, read: Timestamp) -> serde_json::Value {
    let mut v = usage_reading(70.0, read);
    v["pace"] = json!({
        "reserve": 5.5, "day_start": read - chrono::Duration::hours(1), "anchor": 70.0,
        "line": 80.0, "projected": projected,
    });
    v
}

#[tokio::test]
async fn the_daemon_reads_the_usage_every_minute_near_a_pace_line_until_refused() {
    use board::daemon::{USAGE_POLL_EVERY, USAGE_POLL_NEAR, USAGE_REFUSED_BACKOFF};
    use board::usage::{Credentials, UsageSource};

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let creds = e._dir.path().join("credentials.json");
    std::fs::write(
        &creds,
        json!({ "claudeAiOauth": {
            "accessToken": "tok-123",
            "expiresAt": (at() + chrono::Duration::hours(8)).timestamp_millis(),
        }})
        .to_string(),
    )
    .unwrap();
    e.daemon.usage_source = UsageSource::ClaudeCode {
        url: format!("{}/api/oauth/usage", e.stub.url),
        credentials: Credentials::File(creds),
        snapshots: Vec::new(),
    };
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 70.0, "resets_at": null } }),
    );
    let reads = |e: &Env| e.stub.requests_to("GET /api/oauth/usage").len();

    // Far from the line: every 5 minutes.
    e.stub.on("PUT /v1/usage", paced_reading(72.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    e.daemon.reconcile(at() + USAGE_POLL_NEAR).await.unwrap();
    assert_eq!(reads(&e), 1);

    // Within 2 points of it: every minute.
    let t = at() + USAGE_POLL_EVERY;
    e.stub.on("PUT /v1/usage", paced_reading(78.5, t));
    e.daemon.reconcile(t).await.unwrap();
    assert_eq!(reads(&e), 2);
    e.daemon.reconcile(t + USAGE_POLL_NEAR).await.unwrap();
    assert_eq!(reads(&e), 3);

    // A refusal: every 5 minutes for 30 minutes.
    let refused = t + USAGE_POLL_NEAR * 2;
    e.stub.on_status("GET /api/oauth/usage", 429, json!({}));
    e.stub.on("GET /v1/usage", paced_reading(78.5, refused));
    e.daemon.reconcile(refused).await.unwrap();
    assert_eq!(reads(&e), 4);
    e.daemon.reconcile(refused + USAGE_POLL_NEAR).await.unwrap();
    assert_eq!(reads(&e), 4, "backing off");
    let after = refused + USAGE_POLL_EVERY;
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 70.0, "resets_at": null } }),
    );
    e.stub.on("PUT /v1/usage", paced_reading(78.5, after));
    e.daemon.reconcile(after).await.unwrap();
    assert_eq!(reads(&e), 5);
    // After the back-off, every minute again.
    let done = refused + USAGE_REFUSED_BACKOFF;
    e.stub.on("PUT /v1/usage", paced_reading(78.5, done));
    e.daemon.reconcile(done).await.unwrap();
    assert_eq!(reads(&e), 6);
    let next = done + USAGE_POLL_NEAR;
    e.stub.on("PUT /v1/usage", paced_reading(78.5, next));
    e.daemon.reconcile(next).await.unwrap();
    assert_eq!(reads(&e), 7);
}

#[tokio::test]
async fn the_weekly_hard_line_holds_every_wake_of_its_boards() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    let mut hard = paced_reading(80.0, at());
    hard["pace"]["hard_since"] = json!(at());
    e.stub.on("GET /v1/usage", hard);
    e.daemon.reconcile(at()).await.unwrap();
    let ev = answered(&e, 11, 3, agent.as_str());
    e.daemon.on_event(&ev, at()).await.unwrap();
    e.daemon.flush(at()).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());

    // Below the hard line, an answer goes as before.
    let later = at() + chrono::Duration::minutes(1);
    e.stub.on("GET /v1/usage", paced_reading(70.0, later));
    e.daemon.reconcile(later).await.unwrap();
    let ev = answered(&e, 12, 4, agent.as_str());
    e.daemon.on_event(&ev, later).await.unwrap();
    e.daemon.flush(later).await;
    let text: String = e.t3.sends().iter().map(|(_, m)| m.as_str()).collect();
    assert!(text.contains("ask #4"), "{text}");
}

#[tokio::test]
async fn a_failed_usage_report_keeps_the_last_pace() {
    use board::usage::{Credentials, UsageSource};

    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.stub.on("GET /v1/usage", paced_reading(80.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert!(e.daemon.usage_holds(&factory(), at()));

    let creds = e._dir.path().join("credentials.json");
    std::fs::write(
        &creds,
        json!({ "claudeAiOauth": {
            "accessToken": "tok-123",
            "expiresAt": (at() + chrono::Duration::hours(8)).timestamp_millis(),
        }})
        .to_string(),
    )
    .unwrap();
    e.daemon.usage_source = UsageSource::ClaudeCode {
        url: format!("{}/api/oauth/usage", e.stub.url),
        credentials: Credentials::File(creds),
        snapshots: Vec::new(),
    };
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 70.0, "resets_at": null } }),
    );
    e.stub
        .on_status("PUT /v1/usage", 400, json!({ "code": "invalid" }));
    let later = at() + chrono::Duration::minutes(1);
    e.daemon.reconcile(later).await.unwrap();
    assert_eq!(e.stub.requests_to("PUT /v1/usage").len(), 1);
    assert!(e.daemon.usage_holds(&factory(), later), "still held");
    e.daemon.flush(later).await;
    assert!(e.t3.sends().is_empty(), "{:?}", e.t3.sends());
}

/// A usage source that reads the stub's endpoint with a valid sign-in, and T3 Code's
/// snapshot at the path returned (not written yet).
fn usage_source_with_snapshot(e: &mut Env, url: String) -> std::path::PathBuf {
    use board::usage::{Credentials, UsageSource};

    let creds = e._dir.path().join("credentials.json");
    std::fs::write(
        &creds,
        json!({ "claudeAiOauth": {
            "accessToken": "tok-123",
            "expiresAt": (at() + chrono::Duration::hours(8)).timestamp_millis(),
        }})
        .to_string(),
    )
    .unwrap();
    let snapshot = e._dir.path().join("claudeAgent.json");
    e.daemon.usage_source = UsageSource::ClaudeCode {
        url,
        credentials: Credentials::File(creds),
        snapshots: vec![snapshot.clone()],
    };
    snapshot
}

/// Writes T3 Code's snapshot: the weekly window at `week` percent, read at `checked`.
fn write_snapshot(path: &std::path::Path, week: f64, resets: Timestamp, checked: Timestamp) {
    let file = json!({
        "driver": "claudeAgent",
        "auth": { "email": "user@example.com", "workspaceId": "ws-1" },
        "usageLimits": { "checkedAt": checked, "windows": [
            { "id": "five_hour", "kind": "session", "usedPercent": 20 },
            { "id": "seven_day", "kind": "weekly", "usedPercent": week, "resetsAt": resets },
        ]},
    });
    std::fs::write(path, file.to_string()).unwrap();
}

#[tokio::test]
async fn a_new_t3_snapshot_is_reported_and_stands_in_for_the_endpoint() {
    use board::daemon::{USAGE_CHECK_EVERY, USAGE_POLL_EVERY};

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let url = format!("{}/api/oauth/usage", e.stub.url);
    let snapshot = usage_source_with_snapshot(&mut e, url);
    let minutes = chrono::Duration::minutes;
    let resets = at() + chrono::Duration::days(2);
    let reads = |e: &Env| e.stub.requests_to("GET /api/oauth/usage").len();
    let reports = |e: &Env| e.stub.requests_to("PUT /v1/usage");
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 50.0, "resets_at": resets } }),
    );

    // No file yet: the endpoint, as before.
    e.stub.on("PUT /v1/usage", usage_reading(50.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 1));

    // T3 Code takes a reading: it is reported at the next reconcile, with no endpoint call.
    let t = at() + minutes(1);
    write_snapshot(&snapshot, 51.0, resets, t);
    e.stub.on("PUT /v1/usage", usage_reading(51.0, t));
    e.daemon.reconcile(t).await.unwrap();
    assert_eq!(reads(&e), 1);
    assert_eq!(
        reports(&e)[1].body,
        json!({
            "five_hour": { "percent": 20.0 },
            "seven_day": { "percent": 51.0, "resets_at": resets },
            "read_at": t,
        })
    );
    assert!(
        !reports(&e)[1].body.to_string().contains("example.com"),
        "only the usage leaves the file"
    );

    // The same reading is reported once, and still stands in when the endpoint is due.
    e.daemon.reconcile(at() + USAGE_POLL_EVERY).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 2));

    // T3 Code stopped: its reading is too old, so the endpoint is read again.
    let stopped = at() + minutes(8);
    e.stub.on("PUT /v1/usage", usage_reading(52.0, stopped));
    e.daemon.reconcile(stopped).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (2, 3));

    // While T3 Code's readings stand in, the endpoint is still read now and then.
    let back = stopped + minutes(5);
    write_snapshot(&snapshot, 53.0, resets, back);
    e.stub.on("PUT /v1/usage", usage_reading(53.0, back));
    e.daemon.reconcile(back).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (2, 4));
    let check = stopped + USAGE_CHECK_EVERY;
    write_snapshot(&snapshot, 53.0, resets, check);
    e.daemon.reconcile(check).await.unwrap();
    assert_eq!(reads(&e), 3);
}

#[tokio::test]
async fn the_newest_reading_of_t3_codes_claude_instances_is_reported() {
    use board::usage::UsageSource;

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let url = format!("{}/api/oauth/usage", e.stub.url);
    let chats = usage_source_with_snapshot(&mut e, url);
    // The daemon's threads run on a second instance, which T3 Code keeps a file for too.
    let agents = e._dir.path().join("claude-agents.json");
    if let UsageSource::ClaudeCode { snapshots, .. } = &mut e.daemon.usage_source {
        snapshots.push(agents.clone());
    }
    let minutes = chrono::Duration::minutes;
    let resets = at() + chrono::Duration::days(2);
    let reads = |e: &Env| e.stub.requests_to("GET /api/oauth/usage").len();
    let reports = |e: &Env| e.stub.requests_to("PUT /v1/usage");
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 50.0, "resets_at": resets } }),
    );
    e.stub.on("PUT /v1/usage", usage_reading(50.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 1));

    // The agents' instance read last: its reading is reported, with no endpoint call.
    let t = at() + minutes(2);
    write_snapshot(&chats, 51.0, resets, at() + minutes(1));
    write_snapshot(&agents, 52.0, resets, t);
    e.stub.on("PUT /v1/usage", usage_reading(52.0, t));
    e.daemon.reconcile(t).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 2));
    assert_eq!(reports(&e)[1].body["read_at"], json!(t));
    assert_eq!(reports(&e)[1].body["seven_day"]["percent"], json!(52.0));

    // Then the chats' instance reads newer: that reading is reported.
    let later = t + minutes(1);
    write_snapshot(&chats, 53.0, resets, later);
    e.stub.on("PUT /v1/usage", usage_reading(53.0, later));
    e.daemon.reconcile(later).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 3));
    assert_eq!(reports(&e)[2].body["read_at"], json!(later));
}

#[tokio::test]
async fn a_t3_snapshot_with_an_old_reading_under_a_new_date_is_not_taken() {
    use board::daemon::USAGE_POLL_EVERY;

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let mut stop_90 = autopilot(None, &[DEVICE]);
    stop_90.autopilot = false;
    stop_90.usage_stop_at = 90;
    e.stub.on("GET /v1/boards", [stop_90]);
    let url = format!("{}/api/oauth/usage", e.stub.url);
    let snapshot = usage_source_with_snapshot(&mut e, url);
    let minutes = chrono::Duration::minutes;
    // The reset time `usage_reading` gives the reading the daemon knows.
    let resets = at() + chrono::Duration::days(2);
    let reads = |e: &Env| e.stub.requests_to("GET /api/oauth/usage").len();
    let reports = |e: &Env| e.stub.requests_to("PUT /v1/usage");
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 95.0, "resets_at": resets } }),
    );
    e.stub.on("PUT /v1/usage", usage_reading(95.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert!(e.daemon.usage_holds(&factory(), at()));

    // Lower in the same window: T3 Code dated an older reading anew. It is not reported,
    // and the endpoint is read when due, as without the file.
    write_snapshot(&snapshot, 80.0, resets, at() + minutes(1));
    e.daemon.reconcile(at() + minutes(1)).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (1, 1));
    assert!(e.daemon.usage_holds(&factory(), at() + minutes(1)));
    write_snapshot(&snapshot, 80.0, resets, at() + USAGE_POLL_EVERY);
    e.daemon.reconcile(at() + USAGE_POLL_EVERY).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (2, 2));

    // Lower in a later window: the limit was reset. The board is free within the minute.
    let reset = at() + USAGE_POLL_EVERY + minutes(1);
    write_snapshot(&snapshot, 3.0, resets + chrono::Duration::days(7), reset);
    e.stub.on("PUT /v1/usage", usage_reading(3.0, reset));
    e.daemon.reconcile(reset).await.unwrap();
    assert_eq!((reads(&e), reports(&e).len()), (2, 3));
    assert_eq!(reports(&e)[2].body["seven_day"]["percent"], 3.0);
    assert!(!e.daemon.usage_holds(&factory(), reset));
}

/// A usage endpoint that answers 429 with `Retry-After` (the stub sends no headers of
/// its own): its URL, the requests it got and the seconds it tells callers to wait.
async fn refusing_usage_endpoint() -> (
    String,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicU64>,
) {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/api/oauth/usage", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let retry_after = Arc::new(AtomicU64::new(120));
    let (counted, wait) = (hits.clone(), retry_after.clone());
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
            }
            counted.fetch_add(1, Ordering::SeqCst);
            let answer = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                wait.load(Ordering::SeqCst)
            );
            socket.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    (url, hits, retry_after)
}

#[tokio::test]
async fn a_refused_usage_reading_is_tried_again_when_the_endpoint_says() {
    use board::daemon::{USAGE_POLL_NEAR, USAGE_RETRY_MAX};
    use std::sync::atomic::Ordering;

    let (url, hits, retry_after) = refusing_usage_endpoint().await;
    let (mut e, _) = owner_env(AgentState::Idle, None);
    let mut stop_90 = autopilot(None, &[DEVICE]);
    stop_90.autopilot = false;
    stop_90.usage_stop_at = 90;
    e.stub.on("GET /v1/boards", [stop_90]);
    let snapshot = usage_source_with_snapshot(&mut e, url);
    e.stub.on("GET /v1/usage", usage_reading(95.0, at()));
    let hits = || hits.load(Ordering::SeqCst);
    let minutes = chrono::Duration::minutes;

    // Refused for 2 minutes: read again then, not 5 minutes later.
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!(hits(), 1);
    assert!(e.daemon.usage_holds(&factory(), at()));
    e.daemon.reconcile(at() + USAGE_POLL_NEAR).await.unwrap();
    assert_eq!(hits(), 1);
    retry_after.store(86_400, Ordering::SeqCst);
    let again = at() + minutes(2);
    e.daemon.reconcile(again).await.unwrap();
    assert_eq!(hits(), 2);

    // A longer wait than the daemon accepts: read again after the longest it does.
    e.daemon
        .reconcile(again + USAGE_RETRY_MAX - minutes(1))
        .await
        .unwrap();
    assert_eq!(hits(), 2);

    // While the endpoint refuses, a reset T3 Code read still frees the board.
    let reset = again + minutes(3);
    write_snapshot(&snapshot, 3.0, at() + chrono::Duration::days(9), reset);
    e.stub.on("PUT /v1/usage", usage_reading(3.0, reset));
    e.daemon.reconcile(reset).await.unwrap();
    assert_eq!(hits(), 2);
    assert_eq!(e.stub.requests_to("PUT /v1/usage").len(), 1);
    assert!(!e.daemon.usage_holds(&factory(), reset));

    e.daemon.reconcile(again + USAGE_RETRY_MAX).await.unwrap();
    assert_eq!(hits(), 3);
}

#[tokio::test]
async fn a_t3_snapshot_stands_in_after_a_refusal_and_is_reported_once_when_the_report_fails() {
    use board::daemon::USAGE_CHECK_EVERY;
    use std::sync::atomic::Ordering;

    let (url, hits, _) = refusing_usage_endpoint().await;
    let (mut e, _) = owner_env(AgentState::Idle, None);
    let snapshot = usage_source_with_snapshot(&mut e, url);
    let hits = || hits.load(Ordering::SeqCst);
    let reports = |e: &Env| e.stub.requests_to("PUT /v1/usage").len();
    let minutes = chrono::Duration::minutes;
    let resets = at() + chrono::Duration::days(2);

    // The first endpoint reading is refused for 2 minutes; T3 Code's is reported.
    write_snapshot(&snapshot, 50.0, resets, at());
    e.stub.on("PUT /v1/usage", usage_reading(50.0, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!((hits(), reports(&e)), (1, 1));

    // The 2 minutes passed, but T3 Code's reading stands in: no endpoint call.
    let t = at() + minutes(2);
    write_snapshot(&snapshot, 51.0, resets, t);
    e.stub.on("PUT /v1/usage", usage_reading(51.0, t));
    e.daemon.reconcile(t).await.unwrap();
    assert_eq!((hits(), reports(&e)), (1, 2));

    // A report that fails is not sent again each reconcile, though the server's older
    // reading comes back.
    let failed = at() + minutes(3);
    write_snapshot(&snapshot, 52.0, resets, failed);
    e.stub
        .on_status("PUT /v1/usage", 500, json!({}))
        .on("GET /v1/usage", usage_reading(51.0, t));
    e.daemon.reconcile(failed).await.unwrap();
    assert_eq!((hits(), reports(&e)), (1, 3));
    e.daemon
        .reconcile(failed + chrono::Duration::seconds(30))
        .await
        .unwrap();
    e.daemon.reconcile(failed + minutes(1)).await.unwrap();
    assert_eq!((hits(), reports(&e)), (1, 3));

    // The check of the endpoint still comes.
    let check = at() + USAGE_CHECK_EVERY;
    write_snapshot(&snapshot, 53.0, resets, check);
    e.daemon.reconcile(check).await.unwrap();
    assert_eq!(hits(), 2);
}

#[tokio::test]
async fn near_a_pace_line_the_endpoint_is_read_every_minute_despite_a_t3_snapshot() {
    use board::daemon::USAGE_POLL_NEAR;

    let (mut e, _) = owner_env(AgentState::Idle, None);
    let url = format!("{}/api/oauth/usage", e.stub.url);
    let snapshot = usage_source_with_snapshot(&mut e, url);
    let reads = |e: &Env| e.stub.requests_to("GET /api/oauth/usage").len();
    e.stub.on(
        "GET /api/oauth/usage",
        json!({ "seven_day": { "utilization": 70.0, "resets_at": null } }),
    );
    e.stub.on("PUT /v1/usage", paced_reading(78.5, at()));
    e.daemon.reconcile(at()).await.unwrap();
    assert_eq!(reads(&e), 1);

    let t = at() + USAGE_POLL_NEAR;
    write_snapshot(&snapshot, 70.0, t + chrono::Duration::days(2), t);
    e.stub.on("PUT /v1/usage", paced_reading(78.5, t));
    e.daemon.reconcile(t).await.unwrap();
    assert_eq!(reads(&e), 2);
}

// Daemon dispatch: judges, merging and finishing.

const PR: &str = "https://github.com/syz51/agent-board/pull/12";
const JUDGE: &str = "t3:thread:project:p1:judge";

fn task_note(id: i64, task: &board_proto::Task, agent: &str, kind: &str, text: &str) -> Note {
    serde_json::from_value(json!({
        "id": id, "task": task.id, "agent": agent, "kind": kind, "text": text,
        "at": task.updated_at + chrono::Duration::minutes(id),
    }))
    .unwrap()
}

fn open_pr(merge_state: MergeState, checks: Checks) -> PullRequest {
    PullRequest {
        url: PR.to_owned(),
        state: PrState::Open,
        draft: false,
        base_ref: "main".to_owned(),
        head_ref: "feat/limit".to_owned(),
        head_oid: "9c1e44d0a7b2c3".to_owned(),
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

fn proposal(id: &str, parent: Option<&str>, minutes: i64) -> board_proto::Task {
    let mut task = ready_task(id, board_proto::Priority::P2, minutes);
    task.auto = false;
    task.ready = false;
    task.proposal = true;
    task.body = "Proposal: the list is slow. Evidence: 3 s. Change: an index. Size S.".into();
    task.parent = parent.map(|p| p.parse().unwrap());
    task
}

/// Whether the stub was answering a request whose `METHOD path?query` contains `a` when
/// one containing `b` arrived, or the other way round: the daemon sent them at once.
fn at_once(stub: &Stub, a: &str, b: &str) -> bool {
    stub.requests().iter().any(|r| {
        let this = format!("{} {}?{}", r.method, r.path, r.query);
        let beside = |other: &str| r.beside.iter().any(|o| o.contains(other));
        (this.contains(a) && beside(b)) || (this.contains(b) && beside(a))
    })
}

/// The tasks that waited on a finished one are read side by side, and the wake-ups keep the
/// order the finished task lists them in, however long each read takes.
#[tokio::test]
async fn the_tasks_a_done_task_blocked_are_read_at_once_and_woken_in_order() {
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    let owner: board_proto::AgentId = "t3:worker".parse().unwrap();
    let waiting = ["factory-12", "factory-13", "factory-14"];
    let mut done = detail("other-3", false, &waiting);
    done.task.status = TaskStatus::Done;
    e.stub.on("GET /v1/tasks/other-3", &done);
    for (n, id) in waiting.iter().enumerate() {
        let mut blocked = detail(id, false, &[]);
        blocked.task.status = TaskStatus::Blocked;
        blocked.task.owner = Some(owner.clone());
        blocked.task.blockers = vec!["other-3".parse().unwrap()];
        let route = format!("GET /v1/tasks/{id}");
        e.stub.on(&route, &blocked);
        // The first is the slowest to read.
        e.stub
            .delay(&route, Duration::from_millis(if n == 0 { 200 } else { 50 }));
    }
    e.stub.clear();

    let mut ev = event(20, EventType::TaskDone, Some("other-3"), "t3:elsewhere");
    ev.board = Some("other".parse().unwrap());
    e.daemon.on_event(&ev, at()).await.unwrap();
    for other in &waiting[1..] {
        assert!(
            at_once(&e.stub, "tasks/factory-12?", &format!("tasks/{other}?")),
            "{other}: {:#?}",
            e.stub.requests()
        );
    }
    let woken: Vec<String> = e.daemon.state.wakes[&owner]
        .wakes
        .iter()
        .map(|wake| match &wake.about {
            board::daemon::WakeAbout::Unblocked { task, .. } => task.to_string(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(woken, waiting);
    // The finished task is read once, and each blocker of a waiting task once.
    assert_eq!(e.stub.requests_to("GET /v1/tasks/other-3").len(), 4);
}

/// A wake-up asks for no snapshot call: its lines name the change, and the woken agent's
/// prompt hook adds the board delta to the prompt the message arrives as.
#[tokio::test]
async fn a_wake_up_prompt_carries_the_board_change_without_a_snapshot_call() {
    const SESSION: &str = "00893aaf-19fa-41d2-8238-13269b9b3ca0";
    let (mut e, _) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-4"], at()).await;
    e.daemon.flush(at()).await;
    let (_, message) = e.t3.sends().pop().expect("a wake-up");
    assert!(message.starts_with("board factory: every blocker of your blocked factory-4 is done; resume it (task_update factory-4 status=doing)\n"));
    assert!(!message.contains("board_snapshot"), "{message}");

    // The thread gets the message as its next prompt, where the hook runs.
    let dir = e._dir.path().join("hook");
    std::fs::create_dir_all(&dir).unwrap();
    let home = home_for(&dir, &e.stub.url);
    let repo = git_repo(&dir, "git@github.com:syz51/agent-board.git");
    let delta = "<board>\nalerts: factory-4 is ready\ncounts: ready 1\n</board>";
    e.stub.on(
        "POST /v1/agents",
        agent_fixture(&format!("claude:{SESSION}"), DEVICE, AgentState::Running),
    );
    e.stub.on(
        &format!(
            "POST /v1/agents/{}/state",
            enc(&format!("claude:{SESSION}"))
        ),
        agent_fixture(&format!("claude:{SESSION}"), DEVICE, AgentState::Running),
    );
    e.stub.on(
        "GET /v1/snapshot",
        snapshot_fixture(board_proto::SnapshotKind::Delta, delta, 11),
    );
    let payload = json!({
        "session_id": SESSION,
        "cwd": repo,
        "hook_event_name": "UserPromptSubmit",
        "prompt": message,
    });
    let out = tokio::task::spawn_blocking(move || {
        board(
            &home,
            &repo,
            &[],
            &["hook", "user-prompt-submit", "--runtime", "claude"],
            &payload.to_string(),
        )
    })
    .await
    .unwrap();
    let reply: serde_json::Value = serde_json::from_str(&stdout(&out)).expect("JSON output");
    assert_eq!(
        reply["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap(),
        delta
    );
    let asked = e.stub.requests_to("GET /v1/snapshot");
    assert_eq!(asked.last().unwrap().query_pairs()["kind"], "delta");
}

#[derive(Clone, Default)]
struct LogBuf(Arc<Mutex<Vec<u8>>>);
struct BufWriter(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for BufWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
    type Writer = BufWriter;
    fn make_writer(&'a self) -> Self::Writer {
        BufWriter(self.0.clone())
    }
}

#[tokio::test]
async fn reload_config_warns_to_restart_when_judge_model_changes_and_keeps_active_model() {
    let original_judge = ThreadModel {
        provider: "antigravity".into(),
        model: "gemini-4-neon".into(),
        options: [("thought_level".into(), "medium".into())].into(),
    };
    let updated_judge = ThreadModel {
        provider: "antigravity".into(),
        model: "gemini-4-neon".into(),
        options: [("thought_level".into(), "low".into())].into(),
    };

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on("GET /v1/boards", Vec::<Board>::new());
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    let t3 = FakeT3::default();
    let home = Home::at(dir.path().join("home"));
    let initial_cfg = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects: projects(),
        judge_model: Some(original_judge.clone()),
        ..Config::default()
    };
    initial_cfg.save(&home).unwrap();
    let mut daemon = daemon_configured(dir.path(), &stub, &t3, None, initial_cfg);

    // Rewrite config.toml with an updated [judge_model] AND unsupported dispatch_mode = "legacy"
    // before reconcile reloads it.
    Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects: projects(),
        judge_model: Some(updated_judge),
        dispatch_mode: board::config::DispatchMode::Legacy,
        ..Config::default()
    }
    .save(&home)
    .unwrap();

    let buf = LogBuf::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(buf.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    daemon.reconcile(at()).await.unwrap();
    drop(_guard);

    let logs = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(
        logs.contains("judge_model") && logs.contains("restart board watch"),
        "expected restart warning for judge_model change, got: {logs:?}"
    );
    assert!(
        logs.contains("ignoring unsupported dispatch_mode") && logs.contains("legacy"),
        "expected warning ignoring hot-reloaded dispatch_mode = legacy, got: {logs:?}"
    );
    assert!(
        daemon.is_pull_mode(),
        "hot-reloading dispatch_mode = legacy must keep active pull mode"
    );
}

fn capture_warns() -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
    let buf = LogBuf::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(buf.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    (buf.0, guard)
}

#[tokio::test]
async fn non_t3_runner_wakes_its_own_agents_verifies_unsure_wakes_and_ignores_t3_agents() {
    use board::runner::{FakeRunner, RunnerState, RunnerStatus};

    let mut e = env();
    let home = Home::at(e._dir.path().join("home"));
    let fake = FakeRunner::new("acp")
        .with_home(home)
        .with_clock(std::sync::Arc::new(at));
    e.daemon = e
        .daemon
        .with_runner(fake.clone())
        .with_interactive_host(None);

    let acp_agent = "antigravity:acp-run-1";
    let t3_agent = "t3:interactive-1";
    fake.set_status(
        "acp-run-1",
        RunnerStatus {
            state: RunnerState::Idle,
            runnable: true,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: None,
            runs: Some(1),
            reason: None,
        },
    );

    e.stub.on("GET /v1/boards", json!([]));
    e.stub.on(
        &format!("GET {}", agent_path(acp_agent)),
        agent_fixture(acp_agent, DEVICE, AgentState::Idle),
    );
    e.stub.on(
        &format!("GET {}", agent_path(t3_agent)),
        agent_fixture(t3_agent, DEVICE, AgentState::Idle),
    );
    e.daemon.reconcile(at()).await.unwrap();

    // Queue an answered ask for the acp runner's agent and an interactive T3 agent.
    let ev_acp = answered(&e, 1, 10, acp_agent);
    let ev_t3 = answered(&e, 2, 11, t3_agent);
    e.daemon.on_event(&ev_acp, at()).await.unwrap();
    e.daemon.on_event(&ev_t3, at()).await.unwrap();

    // Only the acp agent is queued; the interactive T3 agent must NOT be routed to FakeRunner.
    assert!(
        e.daemon
            .state
            .wakes
            .contains_key(&acp_agent.parse().unwrap())
    );
    assert!(
        !e.daemon
            .state
            .wakes
            .contains_key(&t3_agent.parse().unwrap())
    );

    // First send times out after delivering: recorded in unsure_wakes and verified via
    // FakeRunner::poll_events + status (ZERO calls to T3!).
    fake.set_time_out_send(Some(true));
    e.daemon.flush(at()).await;
    fake.set_time_out_send(None);
    assert_eq!(fake.sends().len(), 1);
    assert!(unsure_wakes(&e, acp_agent).is_some());
    assert!(e.t3.calls().is_empty());

    // After SEND_CHECK_AFTER, flush checks via FakeRunner::poll_events, finds the delivered
    // wake marker, settles unsure_wakes, and does NOT resend or call T3.
    e.daemon.flush(minute(1)).await;
    assert_eq!(fake.sends().len(), 1, "must not resend delivered wake");
    assert_eq!(unsure_wakes(&e, acp_agent), None);
    assert!(e.t3.calls().is_empty());
    assert_eq!(e.t3.message_reads.load(Ordering::SeqCst), 0);
}

fn read_daemon_drops(e: &Env) -> Vec<serde_json::Value> {
    let path = home_of(e).state_dir().join("daemon-drops.jsonl");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return Vec::new();
    };
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn watch_json_and_worktrees_json_migrate_once_into_daemon_db_preserving_state() {
    use board::daemon::{Wake, WakeAbout, WakeQueue, WatchState};
    use board::worktree::{WorktreeRecord, WorktreeStatus};

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let t3 = FakeT3::default();
    let home = Home::at(dir.path().join("home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();

    let agent: board_proto::AgentId = "t3:worker-mig".parse().unwrap();
    let mut legacy = WatchState {
        last_seq: Some(77),
        ..WatchState::default()
    };
    legacy.wakes.insert(
        agent.clone(),
        WakeQueue {
            wakes: vec![Wake {
                board: factory(),
                about: WakeAbout::Answered {
                    ask: 12,
                    asker: agent.clone(),
                },
                queued_at: at(),
                forwarded: false,
                resent: false,
            }],
            backoff: None,
        },
    );
    board::state::save_named(&home, "watch", &legacy).unwrap();
    board::state::save_named(
        &home,
        "worktrees",
        &json!({
            "records": {
                "org-repo/run-mig": WorktreeRecord {
                    id: "org-repo/run-mig".into(),
                    repo_slug: "org-repo".into(),
                    repo_root: src("agent-board"),
                    path: dir.path().join("wt-mig"),
                    branch: "task/factory-77".into(),
                    base: "origin/main".into(),
                    status: WorktreeStatus::Active,
                    created_at: at(),
                    last_used_at: at(),
                    cleanup_note: None,
                    cleanup_attempts: 0,
                    next_cleanup_retry_at: None,
                    last_cleanup_error: None,
                }
            }
        }),
    )
    .unwrap();

    // First startup migrates both legacy JSON files into daemon.db and renames them.
    let mut daemon = daemon_at(dir.path(), &stub, projects(), &t3);
    assert!(home.state_dir().join("daemon.db").exists());
    assert!(!home.state_dir().join("watch.json").exists());
    assert!(home.state_dir().join("watch.json.migrated").exists());
    assert!(!home.state_dir().join("worktrees.json").exists());
    assert!(home.state_dir().join("worktrees.json.migrated").exists());
    assert_eq!(daemon.state.last_seq, Some(77));
    assert_eq!(daemon.state.wakes[&agent].wakes.len(), 1);
    let wts = daemon.worktrees().records().unwrap();
    assert_eq!(wts.len(), 1);
    assert_eq!(wts[0].id, "org-repo/run-mig");

    // Advance state in daemon.db; restarting does not re-import watch.json.migrated.
    daemon.state.last_seq = Some(88);
    daemon.save().unwrap();
    let restarted = daemon_at(dir.path(), &stub, projects(), &t3);
    assert_eq!(restarted.state.last_seq, Some(88));
}

#[tokio::test]
async fn crash_mid_wake_send_persists_unsure_wake_before_send_and_never_sends_twice() {
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;

    // Make `t3.send` hang so we can drop the flush future mid-send (simulating SIGKILL).
    // Post-flush `save()` NEVER executes!
    let native_thread = agent.strip_prefix("t3:").unwrap().to_owned();
    e.t3.hang_send.lock().unwrap().push(native_thread.clone());
    {
        let flush_fut = e.daemon.flush(at());
        let timed = tokio::time::timeout(Duration::from_millis(80), flush_fut).await;
        assert!(timed.is_err(), "flush must hang inside t3.send");
    }
    assert_eq!(
        e.t3.sends().len(),
        1,
        "send started before simulated hard kill"
    );

    // Without ever calling save() after the aborted flush, daemon.db ALREADY contains the
    // unsure digest and removed the wake from sticky_wakes!
    let persisted = saved_state(&e);
    let agent_id: board_proto::AgentId = agent.parse().unwrap();
    assert!(
        persisted.wakes.is_empty(),
        "wake removed from sticky_wakes before send"
    );
    let unsure = persisted
        .unsure_wakes
        .get(&agent_id)
        .expect("unsure wake committed to daemon.db BEFORE send_wake");
    assert_eq!(unsure.messages.len(), 1);
    let digest = unsure.messages[0].digest.clone();

    // Simulate that T3 actually delivered the message before our process died.
    e.t3.hang_send.lock().unwrap().clear();
    e.t3.received.lock().unwrap().insert(
        native_thread,
        vec![format!(
            "delivered before kill\n{}",
            board::daemon::wake_marker(&digest)
        )],
    );

    // Restart a fresh daemon on the same home: it loads unsure_wakes from daemon.db,
    // sees the delivered marker after SEND_CHECK_AFTER, settles it, and NEVER sends twice.
    let mut restarted = daemon_at(e._dir.path(), &e.stub, projects(), &e.t3);
    restarted.reconcile(minute(1)).await.unwrap();
    restarted.flush(minute(1)).await;
    assert_eq!(
        e.t3.sends().len(),
        1,
        "restarted daemon must NOT send wake-up a second time"
    );
    assert!(restarted.state.unsure_wakes.is_empty());
}

#[tokio::test]
async fn trail_rule_records_daemon_drops_give_backs_refusals_and_usage_holds() {
    use board::daemon::WAKE_TTL;

    // 1. Expired wake-up, expired unsure wake, and non-transient lookup failure -> daemon-drops.jsonl.
    let (mut e, agent) = owner_env(AgentState::Idle, None);
    e.daemon.reconcile(at()).await.unwrap();
    queue_unblocked(&mut e, 10, &["factory-1"], at()).await;
    e.t3.time_out_send.store(true, Ordering::SeqCst);
    e.daemon.flush(at()).await;
    e.t3.time_out_send.store(false, Ordering::SeqCst);
    // Queue another wake and advance past WAKE_TTL so both unsure and queued wakes expire.
    queue_unblocked(&mut e, 11, &["factory-2"], at()).await;
    e.daemon
        .flush(at() + WAKE_TTL + chrono::Duration::minutes(1))
        .await;

    // Non-transient lookup failure (400).
    let bad_agent = "t3:bad-agent";
    e.stub.on_error(
        &format!("GET {}", agent_path(bad_agent)),
        400,
        "invalid",
        "bad agent",
        "fix",
    );
    e.daemon.state.wakes.insert(
        bad_agent.parse().unwrap(),
        board::daemon::WakeQueue {
            wakes: vec![board::daemon::Wake {
                board: factory(),
                about: board::daemon::WakeAbout::Answered {
                    ask: 1,
                    asker: bad_agent.parse().unwrap(),
                },
                queued_at: at(),
                forwarded: false,
                resent: false,
            }],
            backoff: None,
        },
    );
    e.daemon.flush(at()).await;

    // Non-transient event error (400 on GET /v1/tasks/factory-99).
    e.stub.on_error(
        "GET /v1/tasks/factory-99",
        400,
        "invalid",
        "bad task",
        "fix",
    );
    e.daemon
        .state
        .retry
        .push(event(99, EventType::TaskDone, Some("factory-99"), "user"));
    e.daemon.retry_failed(at()).await;

    let drops = read_daemon_drops(&e);
    let kinds: Vec<&str> = drops.iter().filter_map(|d| d["kind"].as_str()).collect();
    for expected in [
        "unsure_wake_expired",
        "wake_expired",
        "wake_lookup_failed",
        "event_non_transient",
    ] {
        assert!(
            kinds.contains(&expected),
            "expected trail drop {expected:?} in {kinds:?} (all: {drops:#?})"
        );
    }
    let _ = agent;
}

#[tokio::test]
async fn weighted_resource_ledger_enforces_heavy_standard_light_and_interactive_units() {
    use board::local_db::ResourceOrigin;

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on(
        "POST /v1/dispatch/claim",
        board_proto::DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    let t3 = FakeT3::default();
    // 6 total units, reserve_runs = 1 (2u interactive floor) => 4 daemon units available with
    // 0 or 1 interactive thread (2u). With 2 interactive threads (4u), only 2 free units remain
    // (6 - 0 managed - max(4 interactive, 2 reserve) = 2).
    let config = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        weight_units: Some(6),
        reserve_runs: Some(1),
        projects: projects(),
        ..Config::default()
    };
    let mut daemon = daemon_configured(dir.path(), &stub, &t3, None, config);
    stub.on("GET /v1/boards", [daemon_board(None)]);
    t3.running
        .lock()
        .unwrap()
        .extend(["interactive-1".into(), "interactive-2".into()]);

    daemon.reconcile(at()).await.unwrap();
    let ledger = daemon.db().list_resources().unwrap();
    assert_eq!(
        ledger
            .iter()
            .filter(|r| r.origin == ResourceOrigin::Interactive && r.cost_units == 2)
            .count(),
        2,
        "two interactive turns accounted as 2 units each: {ledger:?}"
    );
    assert_eq!(daemon.db().free_units(6, 2).unwrap(), 2);

    // Verify send_heartbeat refreshes interactive turns even without a reconcile:
    // 1 interactive turn (2u) fits within the 2u reserve floor (4 free), a 2nd interactive turn
    // (4u) reduces free_units to 2, and clearing all interactive turns restores 4 free.
    let hb_route = format!("PUT /v1/devices/{DEVICE}/heartbeat");
    stub.on(
        &hb_route,
        board_proto::DeviceEntry {
            name: DEVICE.parse().unwrap(),
            role: board_proto::DeviceRole::Runner,
            status: board_proto::DeviceStatus::Online,
            status_source: board_proto::DeviceStatusSource::Heartbeat,
            drain: false,
            sleepable: false,
            os: None,
            arch: None,
            capacity: None,
            free_units: None,
            memory: None,
            capabilities: Vec::new(),
            runners: Vec::new(),
            repos: Vec::new(),
            taints: Vec::new(),
            preference: 0,
            protocol_features: Vec::new(),
            heartbeat_at: Some(at()),
            telemetry_at: None,
        },
    );
    {
        let mut running = t3.running.lock().unwrap();
        running.clear();
        running.push("interactive-hb-1".into());
    }
    assert!(daemon.send_heartbeat(minute(2)).await.unwrap());
    let hb1: board_proto::DeviceHeartbeat =
        serde_json::from_value(stub.requests_to(&hb_route)[0].body.clone()).unwrap();
    assert_eq!(hb1.free_units, Some(4));
    t3.running.lock().unwrap().push("interactive-hb-2".into());
    assert!(daemon.send_heartbeat(minute(3)).await.unwrap());
    let hb2: board_proto::DeviceHeartbeat =
        serde_json::from_value(stub.requests_to(&hb_route)[1].body.clone()).unwrap();
    assert_eq!(hb2.free_units, Some(2));
    t3.running.lock().unwrap().clear();
    assert!(daemon.send_heartbeat(minute(4)).await.unwrap());
    let hb3: board_proto::DeviceHeartbeat =
        serde_json::from_value(stub.requests_to(&hb_route)[2].body.clone()).unwrap();
    assert_eq!(hb3.free_units, Some(4));
}

#[tokio::test]
async fn periodic_device_heartbeat_reports_capacity_free_units_and_degrades_on_404() {
    use board_proto::{DeviceEntry, DeviceHeartbeat, DeviceRole, DeviceStatus};

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let t3 = FakeT3::default();
    let config = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        weight_units: Some(12),
        reserve_runs: Some(1),
        capabilities: vec!["git:cloneable".into(), "tool:xcode".into()],
        runners: vec!["t3".into()],
        protocol_features: vec!["v1-json".into(), "sse-v1".into()],
        projects: projects(),
        ..Config::default()
    };
    let mut daemon =
        daemon_configured(dir.path(), &stub, &t3, None, config).with_host_memory(Some(48 << 30));

    let hb_route = format!("PUT /v1/devices/{DEVICE}/heartbeat");
    stub.on(
        &hb_route,
        DeviceEntry {
            name: DEVICE.parse().unwrap(),
            role: DeviceRole::Runner,
            status: DeviceStatus::Online,
            status_source: board_proto::DeviceStatusSource::Heartbeat,
            drain: false,
            sleepable: false,
            os: Some(board::daemon::device::host_os().into()),
            arch: Some(board::daemon::device::host_arch().into()),
            capacity: None,
            free_units: Some(10),
            memory: None,
            capabilities: Vec::new(),
            runners: Vec::new(),
            repos: Vec::new(),
            taints: Vec::new(),
            preference: 0,
            protocol_features: Vec::new(),
            heartbeat_at: Some(at()),
            telemetry_at: None,
        },
    );

    // Direct heartbeat sends full capacity, free_units (12 - 2 reserve = 10), capabilities,
    // runners, normalized repos, and protocol features.
    assert!(daemon.send_heartbeat(at()).await.unwrap());
    let reqs = stub.requests_to(&hb_route);
    assert_eq!(reqs.len(), 1);
    let sent: DeviceHeartbeat = serde_json::from_value(reqs[0].body.clone()).unwrap();
    assert_eq!(sent.os.as_deref(), Some(board::daemon::device::host_os()));
    assert_eq!(
        sent.arch.as_deref(),
        Some(board::daemon::device::host_arch())
    );
    let cap = sent.capacity.expect("capacity present");
    assert_eq!(cap.weight_units, 12);
    assert_eq!(cap.mem_gib, Some(48));
    assert!(cap.cpu_cores.is_some());
    assert_eq!(sent.free_units, Some(10));
    assert!(!sent.capabilities.contains(&"git:cloneable".to_owned()));
    assert!(sent.capabilities.contains(&"tool:xcode".to_owned()));
    assert!(
        sent.capabilities
            .contains(&format!("os:{}", board::daemon::device::host_os()))
    );
    assert_eq!(sent.runners, vec!["t3", "deterministic"]);
    assert_eq!(sent.repos, vec![REPO]);
    assert_eq!(sent.protocol_features, vec!["v1-json", "sse-v1"]);

    // Periodic heartbeats fire inside `Daemon::follow()` according to `timing.heartbeat_every`.
    stub.on("GET /v1/boards", Vec::<Board>::new());
    stub.on("GET /v1/events", "");
    daemon.timing.heartbeat_every = Duration::from_millis(50);
    daemon.timing.reconcile_every = Duration::from_secs(60);
    daemon.timing.flush_every = Duration::from_secs(60);
    let (stopper, mut shutdown) = board::daemon::Shutdown::manual();
    let stub_ref = stub.clone();
    let hb_route_wait = hb_route.clone();
    let wait_for_hbs = async move {
        let deadline = Instant::now() + Duration::from_secs(5);
        while stub_ref.requests_to(&hb_route_wait).len() < 3 {
            assert!(Instant::now() < deadline, "periodic heartbeats never fired");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stopper.stop();
    };
    let (res, ()) = tokio::join!(daemon.follow(&mut shutdown), wait_for_hbs);
    res.unwrap();
    assert!(stub.requests_to(&hb_route).len() >= 3);

    // Older server returning 404 degrades gracefully: disables further heartbeats without
    // returning an error or spamming repeated 404 requests.
    let dir2 = tempfile::tempdir().unwrap();
    let stub2 = Stub::start();
    let mut old_daemon = daemon_at(dir2.path(), &stub2, projects(), &t3);
    stub2.on_error(&hb_route, 404, "not_found", "no such route", "upgrade");
    assert!(!old_daemon.send_heartbeat(at()).await.unwrap());
    assert!(!old_daemon.send_heartbeat(minute(1)).await.unwrap());
    assert_eq!(
        stub2.requests_to(&hb_route).len(),
        1,
        "must stop calling heartbeat after first 404"
    );
}

fn task_detail_for(task: board_proto::Task) -> TaskDetail {
    TaskDetail {
        task,
        notes: vec![],
        evidence: vec![],
        blocks: vec![],
        children: vec![],
        child_tasks: vec![],
        asks: vec![],
        history: vec![],
        handles: Default::default(),
    }
}

fn git_output(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}

fn daemon_drops(home: &Home) -> Vec<serde_json::Value> {
    let path = home.state_dir().join("daemon-drops.jsonl");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return Vec::new();
    };
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn pull_dispatch_cancels_claimed_worker_when_task_is_no_longer_ready() {
    use board::config::DispatchMode;
    use board::local_db::LocalRunState;
    use board::runner::FakeRunner;
    use board_proto::{
        ClaimedRun, DispatchClaimResponse, Priority::P1, Run, RunId, RunKind, RunOrigin, RunState,
        ScoreBreakdown,
    };

    let dir = tempfile::tempdir().unwrap();
    let origin = dir.path().join("origin");
    std::fs::create_dir(&origin).unwrap();
    git(&origin, &["init", "--quiet", "--initial-branch=main"]);
    git(
        &origin,
        &["commit", "--quiet", "--allow-empty", "-m", "init"],
    );
    git(dir.path(), &["clone", "--quiet", "origin", "repo"]);
    let repo = dir.path().join("repo");

    let stub = Stub::start();
    let t3 = FakeT3::default();
    let home = Home::at(dir.path().join("home"));
    let config = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects: [(REPO.to_owned(), repo.clone())].into(),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    let fake = FakeRunner::new("acp")
        .with_home(home.clone())
        .with_clock(std::sync::Arc::new(at));
    let mut daemon =
        daemon_configured(dir.path(), &stub, &t3, None, config).with_runner(fake.clone());

    let board = daemon_board(None);
    stub.on("GET /v1/boards", [&board]);
    stub.on(&format!("GET /v1/devices/{DEVICE}/wakes"), json!([]));

    let run_id: RunId = "run-stale-worker-1".parse().unwrap();
    let task_id: board_proto::TaskId = "factory-1".parse().unwrap();
    let leased_run = Run {
        id: run_id.clone(),
        board: Some(factory()),
        task_id: Some(task_id.clone()),
        origin: RunOrigin::Managed,
        kind: RunKind::Worker,
        state: RunState::Leased,
        device: DEVICE.parse().unwrap(),
        runner: "acp".to_owned(),
        agent_id: None,
        worktree_branch: None,
        cwd: None,
        title: Some("factory-1 Task factory-1".to_owned()),
        attach_hint: None,
        cost_units: 2,
        outcome: None,
        transcript_uri: None,
        transcript_sha256: None,
        reason: None,
        conflict_locks: vec![],
        policy_version: None,
        lease_expires_at: Some(at() + chrono::Duration::minutes(3)),
        created_at: at(),
        started_at: None,
        updated_at: at(),
        ended_at: None,
    };
    let claimed = ClaimedRun {
        run: leased_run.clone(),
        board: factory(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    stub.once(
        "POST /v1/dispatch/claim",
        DispatchClaimResponse {
            claimed: vec![claimed],
            holds_summary: vec![],
        },
    );
    stub.on(
        "POST /v1/dispatch/claim",
        DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );

    // Task was claimed by another agent between `POST /v1/dispatch/claim` and `GET /v1/tasks/factory-1`.
    let mut claimed_elsewhere = ready_task("factory-1", P1, 0);
    claimed_elsewhere.status = TaskStatus::Doing;
    claimed_elsewhere.ready = false;
    claimed_elsewhere.owner = Some("t3:other".parse().unwrap());
    stub.on(
        "GET /v1/tasks/factory-1",
        task_detail_for(claimed_elsewhere),
    );
    let mut cancelled_run = leased_run.clone();
    cancelled_run.state = RunState::Cancelled;
    stub.on(&format!("PATCH /v1/runs/{run_id}"), cancelled_run.clone());

    daemon.reconcile(at()).await.unwrap();

    assert!(
        fake.spawns().is_empty(),
        "stale claimed worker must not spawn"
    );
    assert!(
        git_output(&repo, &["branch", "--list", "task/*"])
            .trim()
            .is_empty(),
        "no task/* branch may be created"
    );
    assert_eq!(
        git_output(&repo, &["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1,
        "only the main checkout worktree may exist"
    );
    let patches = stub.requests_to(&format!("PATCH /v1/runs/{run_id}"));
    assert_eq!(patches.len(), 1);
    assert_eq!(
        patches[0].body["state"], "cancelled",
        "stale worker run must be cancelled, not failed: {:?}",
        patches[0].body
    );
    let local = daemon
        .db()
        .get_local_run(run_id.as_str())
        .unwrap()
        .expect("local run persisted");
    assert_eq!(local.state, LocalRunState::Cancelled);
    assert!(
        daemon.db().list_resources().unwrap().is_empty(),
        "resource ledger entry must be released"
    );
    let drops = daemon_drops(&home);
    assert!(
        drops
            .iter()
            .any(|d| d["kind"] == "worker_skipped_not_ready" && d["task"] == "factory-1"),
        "expected trail rule record for skipped pull worker: {drops:#?}"
    );

    // Deleted task (`404 not_found`) right after `POST /v1/dispatch/claim`: also cancelled
    // cleanly without spawning a worker or creating a worktree/branch.
    let run_id_2: RunId = "run-stale-worker-2".parse().unwrap();
    let task_id_2: board_proto::TaskId = "factory-2".parse().unwrap();
    let mut leased_run_2 = leased_run;
    leased_run_2.id = run_id_2.clone();
    leased_run_2.task_id = Some(task_id_2.clone());
    let claimed_2 = ClaimedRun {
        run: leased_run_2.clone(),
        board: factory(),
        task_id: Some(task_id_2.clone()),
        tasks: vec![task_id_2],
        score: 1.0,
        score_breakdown: ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    stub.once(
        "POST /v1/dispatch/claim",
        DispatchClaimResponse {
            claimed: vec![claimed_2],
            holds_summary: vec![],
        },
    );
    stub.on_error(
        "GET /v1/tasks/factory-2",
        404,
        "not_found",
        "no task factory-2",
        "list tasks",
    );
    let mut cancelled_run_2 = leased_run_2;
    cancelled_run_2.state = RunState::Cancelled;
    stub.on(&format!("PATCH /v1/runs/{run_id_2}"), cancelled_run_2);

    daemon.reconcile(minute(1)).await.unwrap();

    assert!(fake.spawns().is_empty(), "deleted task must not spawn");
    let patches_2 = stub.requests_to(&format!("PATCH /v1/runs/{run_id_2}"));
    assert_eq!(patches_2.len(), 1);
    assert_eq!(patches_2[0].body["state"], "cancelled");
    assert!(daemon.db().list_resources().unwrap().is_empty());
}

#[tokio::test]
async fn reserve_exempt_board_dispatches_workers_judges_and_wakes_under_hard_reserve() {
    let day_start = at() - chrono::Duration::hours(2);
    let resets = day_start + chrono::Duration::days(6);
    let hard_usage = |week_pct: f64, five_hour_pct: f64| {
        json!({
            "five_hour": { "percent": five_hour_pct, "resets_at": at() + chrono::Duration::hours(3) },
            "seven_day": { "percent": week_pct, "resets_at": resets },
            "read_at": at(),
            "device": DEVICE,
            "pace": {
                "reserve": 5.0,
                "day_start": day_start,
                "anchor": 0.0,
                "line": 80.0,
                "projected": week_pct,
                "hard_since": at(),
            }
        })
    };

    // 1. Under breached hard reserve (96% >= 95%, usage_stop_at = 99):
    //    exempt board is NOT held by weekly pace/reserve; non-exempt board IS held.
    let mut exempt_board = daemon_board(None);
    exempt_board.usage_stop_at = 99;
    exempt_board.parallel_tasks = 2;
    exempt_board.reserve_exempt = true;

    let mut e = env();
    e.stub.on("GET /v1/boards", [exempt_board.clone()]);
    e.stub.on("GET /v1/usage", hard_usage(96.0, 10.0));
    e.daemon.reconcile(at()).await.unwrap();

    assert!(
        !e.daemon.usage_holds(&factory(), at()),
        "reserve_exempt board must not be held by weekly pace/reserve"
    );
    assert!(
        !e.daemon.usage_holds_hard(&factory(), at()),
        "reserve_exempt board must not be hard-held by weekly reserve"
    );

    // Same setup WITHOUT reserve_exempt: held!
    let mut normal_board = exempt_board.clone();
    normal_board.reserve_exempt = false;
    let mut e_norm = env();
    e_norm.stub.on("GET /v1/boards", [normal_board]);
    e_norm.stub.on("GET /v1/usage", hard_usage(96.0, 10.0));
    e_norm.daemon.reconcile(at()).await.unwrap();
    assert!(e_norm.daemon.usage_holds(&factory(), at()));
    assert!(e_norm.daemon.usage_holds_hard(&factory(), at()));

    // 2. usage_stop_at STILL holds an exempt board when breached (5h = 99% >= 99%)!
    e.stub.on("GET /v1/usage", hard_usage(96.0, 99.0));
    e.daemon
        .reconcile(at() + chrono::Duration::minutes(1))
        .await
        .unwrap();
    assert!(
        e.daemon
            .usage_holds_hard(&factory(), at() + chrono::Duration::minutes(1)),
        "usage_stop_at must still hold reserve_exempt board"
    );

    // 3. Wake delivery under hard_since: exempt board delivers wakes while non-exempt holds them.
    let (mut e_wake, agent) = owner_env(AgentState::Idle, None);
    let mut wake_board = board_fixture("factory", &[]);
    wake_board.reserve_exempt = true;
    e_wake.stub.on("GET /v1/boards", [wake_board]);
    e_wake.stub.on("GET /v1/usage", hard_usage(96.0, 10.0));
    e_wake.daemon.reconcile(at()).await.unwrap();
    let ev = answered(&e_wake, 21, 9, agent.as_str());
    e_wake.daemon.on_event(&ev, at()).await.unwrap();
    e_wake.daemon.flush(at()).await;
    let text: String = e_wake.t3.sends().iter().map(|(_, m)| m.as_str()).collect();
    assert!(
        text.contains("ask #9"),
        "exempt board must deliver wakes even under weekly hard reserve: {text}"
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_syncs_archived_interrupted_and_idle_archived_threads() {
    let archived_tid = "mcp:launch:archived-1";
    let interrupted_tid = "mcp:launch:interrupted-2";
    let idle_archived_tid = "mcp:launch:idle-archived-3";
    let busy_tid = "mcp:launch:busy-4";
    let fresh_tid = "mcp:launch:fresh-5";

    let archived_agent_id: board_proto::AgentId = format!("t3:{archived_tid}").parse().unwrap();
    let interrupted_agent_id: board_proto::AgentId =
        format!("t3:{interrupted_tid}").parse().unwrap();
    let idle_archived_agent_id: board_proto::AgentId =
        format!("t3:{idle_archived_tid}").parse().unwrap();
    let busy_agent_id: board_proto::AgentId = format!("t3:{busy_tid}").parse().unwrap();
    let fresh_agent_id: board_proto::AgentId = format!("t3:{fresh_tid}").parse().unwrap();

    let now = at() + chrono::Duration::minutes(2);
    let make_agent = |id: &board_proto::AgentId, state: AgentState, last_seen: Timestamp| {
        let mut a = agent_fixture(id.as_str(), DEVICE, state);
        a.last_seen = last_seen;
        a.native_ids
            .insert("t3_thread".to_owned(), id.native().to_owned());
        a
    };

    let running_agents = vec![
        make_agent(
            &archived_agent_id,
            AgentState::Running,
            now - chrono::Duration::seconds(1),
        ),
        make_agent(
            &interrupted_agent_id,
            AgentState::Running,
            now - chrono::Duration::seconds(6),
        ),
        make_agent(
            &busy_agent_id,
            AgentState::Running,
            now - chrono::Duration::seconds(45),
        ),
        make_agent(
            &fresh_agent_id,
            AgentState::Running,
            now - chrono::Duration::seconds(2),
        ),
    ];
    let idle_archived_agent = make_agent(
        &idle_archived_agent_id,
        AgentState::Idle,
        now - chrono::Duration::minutes(1),
    );

    let mut owned_doing = task_fixture("factory-42", "Owned by idle archived thread");
    owned_doing.status = TaskStatus::Doing;
    owned_doing.owner = Some(idle_archived_agent_id.clone());

    let mut e = env();
    for (tid, archived, busy) in [
        (archived_tid, true, false),
        (interrupted_tid, false, false),
        (idle_archived_tid, true, false),
        (busy_tid, false, true),
        (fresh_tid, false, false),
    ] {
        e.t3.threads.lock().unwrap().insert(
            tid.to_owned(),
            ThreadInfo {
                archived,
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
        e.t3.runs.lock().unwrap().insert(tid.to_owned(), 1);
    }

    let mut all_agents = running_agents;
    all_agents.push(idle_archived_agent);
    e.stub.on("GET /v1/agents", all_agents);
    e.stub.on("GET /v1/tasks", vec![owned_doing]);
    for (id, next_state) in [
        (&archived_agent_id, AgentState::Ended),
        (&interrupted_agent_id, AgentState::Idle),
        (&idle_archived_agent_id, AgentState::Ended),
    ] {
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(id.as_str())),
            agent_fixture(id.as_str(), DEVICE, next_state),
        );
    }

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced, 3,
        "expected archived, interrupted, and idle-archived agents to sync"
    );

    let state_calls: Vec<(String, Option<String>)> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| {
            let st = r
                .body
                .get("state")
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            (r.path, st)
        })
        .collect();
    assert!(
        state_calls.contains(&(
            format!("/v1/agents/{}/state", enc(archived_agent_id.as_str())),
            Some("ended".to_owned()),
        )),
        "archived thread must flip running -> ended immediately: {state_calls:?}"
    );
    assert!(
        state_calls.contains(&(
            format!("/v1/agents/{}/state", enc(interrupted_agent_id.as_str())),
            Some("idle".to_owned()),
        )),
        "interrupted non-archived thread past 5s grace must flip running -> idle: {state_calls:?}"
    );
    assert!(
        state_calls.contains(&(
            format!("/v1/agents/{}/state", enc(idle_archived_agent_id.as_str())),
            Some("ended".to_owned()),
        )),
        "idle task-owning thread archived in T3 must flip idle -> ended: {state_calls:?}"
    );
    assert!(
        !state_calls
            .iter()
            .any(|(p, _)| p.contains(&enc(busy_agent_id.as_str()))),
        "busy thread must not be changed: {state_calls:?}"
    );
    assert!(
        !state_calls
            .iter()
            .any(|(p, _)| p.contains(&enc(fresh_agent_id.as_str()))),
        "non-archived thread within 5s grace must not be flipped to idle yet: {state_calls:?}"
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_windows_tokens_for_resumed_interactive_sessions() {
    let tid = "mcp:resumed:interactive-1";
    let agent_id: board_proto::AgentId = format!("t3:{tid}").parse().unwrap();

    let mut e = env();
    let home = Home::at(e._dir.path().join("home"));
    let t3_db = e._dir.path().join("statev2.sqlite");
    {
        let conn = rusqlite::Connection::open(&t3_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE orchestration_v2_projection_provider_turns (
                provider_turn_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                started_at TEXT,
                completed_at TEXT,
                payload_json TEXT NOT NULL
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO orchestration_v2_projection_provider_turns
             (provider_turn_id, thread_id, started_at, completed_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            (
                "turn-session-1",
                tid,
                "2026-12-07T10:01:00Z",
                "2026-12-07T10:03:00Z",
                r#"{"turnTokenUsage":{"inputTokens":10000,"cachedInputTokens":4000,"outputTokens":500,"reasoningTokens":100}}"#,
            ),
        )
        .unwrap();
    }
    e.daemon = e.daemon.with_t3_state_db_path(Some(t3_db.clone()));

    let state_route = format!("POST /v1/agents/{}/state", enc(agent_id.as_str()));
    let state_path = format!("/v1/agents/{}/state", enc(agent_id.as_str()));

    // Session 1 starts at 10:00Z and stops/interrupts at 10:05Z -> Running -> Idle.
    let s1_start: Timestamp = "2026-12-07T10:00:00Z".parse().unwrap();
    let s1_now: Timestamp = "2026-12-07T10:05:00Z".parse().unwrap();
    board::state::save_agent(
        &home,
        &agent_id,
        &board::state::AgentLocal {
            session_started_at: Some(s1_start),
            ..Default::default()
        },
    )
    .unwrap();

    let mut s1_agent = agent_fixture(agent_id.as_str(), DEVICE, AgentState::Running);
    s1_agent.last_seen = s1_now - chrono::Duration::seconds(10);
    s1_agent
        .native_ids
        .insert("t3_thread".to_owned(), tid.to_owned());

    e.t3.threads.lock().unwrap().insert(
        tid.to_owned(),
        ThreadInfo {
            archived: false,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(1),
            busy: false,
        },
    );
    e.t3.runs.lock().unwrap().insert(tid.to_owned(), 1);
    e.stub.on("GET /v1/agents", vec![s1_agent]);
    e.stub.on("GET /v1/tasks", Vec::<TaskDetail>::new());
    e.stub.on(
        &state_route,
        agent_fixture(agent_id.as_str(), DEVICE, AgentState::Idle),
    );

    assert_eq!(e.daemon.reconcile_local_interactive_agents(s1_now).await, 1);

    // Session 2 resumes the same T3 thread at 10:20Z, runs a turn at 10:21Z..10:23Z,
    // and is archived at 10:25Z (a later turn at 10:30Z is also outside the [10:20Z, 10:25Z] window).
    {
        let conn = rusqlite::Connection::open(&t3_db).unwrap();
        conn.execute(
            "INSERT INTO orchestration_v2_projection_provider_turns
             (provider_turn_id, thread_id, started_at, completed_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            (
                "turn-session-2",
                tid,
                "2026-12-07T10:21:00Z",
                "2026-12-07T10:23:00Z",
                r#"{"turnTokenUsage":{"inputTokens":3000,"cachedInputTokens":1000,"outputTokens":200,"reasoningTokens":50}}"#,
            ),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO orchestration_v2_projection_provider_turns
             (provider_turn_id, thread_id, started_at, completed_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            (
                "turn-future",
                tid,
                "2026-12-07T10:30:00Z",
                "2026-12-07T10:31:00Z",
                r#"{"turnTokenUsage":{"inputTokens":99000,"cachedInputTokens":0,"outputTokens":900,"reasoningTokens":0}}"#,
            ),
        )
        .unwrap();
    }

    let s2_start: Timestamp = "2026-12-07T10:20:00Z".parse().unwrap();
    let s2_now: Timestamp = "2026-12-07T10:25:00Z".parse().unwrap();
    board::state::save_agent(
        &home,
        &agent_id,
        &board::state::AgentLocal {
            session_started_at: Some(s2_start),
            ..Default::default()
        },
    )
    .unwrap();

    let mut s2_agent = agent_fixture(agent_id.as_str(), DEVICE, AgentState::Running);
    s2_agent.last_seen = s2_now - chrono::Duration::seconds(10);
    s2_agent
        .native_ids
        .insert("t3_thread".to_owned(), tid.to_owned());

    e.t3.threads.lock().unwrap().insert(
        tid.to_owned(),
        ThreadInfo {
            archived: true,
            settled: false,
            pending_requests: 0,
            has_open_pr: false,
            has_watched_pr: false,
            runtime: Runtime::Antigravity,
            worktree: None,
            runs: Some(2),
            busy: false,
        },
    );
    e.t3.runs.lock().unwrap().insert(tid.to_owned(), 2);
    e.stub.on("GET /v1/agents", vec![s2_agent]);
    e.stub.on(
        &state_route,
        agent_fixture(agent_id.as_str(), DEVICE, AgentState::Ended),
    );

    assert_eq!(e.daemon.reconcile_local_interactive_agents(s2_now).await, 1);

    let state_bodies: Vec<serde_json::Value> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path == state_path)
        .map(|r| r.body)
        .collect();
    assert_eq!(state_bodies.len(), 2, "expected two state sync requests");
    assert_eq!(state_bodies[0]["state"], json!("idle"));
    assert_eq!(
        state_bodies[0]["token_usage"],
        json!({
            "tokens_in": 10_000,
            "cached_tokens": 4_000,
            "tokens_out": 500,
            "reasoning_tokens": 100,
        }),
        "session 1 sync must report only session 1 tokens"
    );
    assert_eq!(state_bodies[1]["state"], json!("ended"));
    assert_eq!(
        state_bodies[1]["token_usage"],
        json!({
            "tokens_in": 3_000,
            "cached_tokens": 1_000,
            "tokens_out": 200,
            "reasoning_tokens": 50,
        }),
        "resumed session 2 sync must not double-count session 1 or include turns past now"
    );
}

#[tokio::test]
async fn follow_fast_syncs_interrupted_local_t3_thread_before_reconcile_every() {
    assert_eq!(
        board::daemon::Timing::default().local_interactive_sync_every,
        Duration::from_secs(5),
        "default local interactive sync cadence must run every 5s"
    );

    let interrupted_tid = "mcp:fast-sync:interrupted-1";
    let busy_tid = "mcp:fast-sync:busy-2";
    let interrupted_id: board_proto::AgentId = format!("t3:{interrupted_tid}").parse().unwrap();
    let busy_id: board_proto::AgentId = format!("t3:{busy_tid}").parse().unwrap();

    let mut e = following_env(Duration::from_secs(2));
    // Reconcile is 60s, while local_interactive_sync_every fires quickly (50ms).
    e.daemon.timing.reconcile_every = Duration::from_secs(60);
    e.daemon.timing.local_interactive_sync_every = Duration::from_millis(50);

    // Start both threads busy during the initial reconcile on follow() start.
    for tid in [interrupted_tid, busy_tid] {
        e.t3.threads.lock().unwrap().insert(
            tid.to_owned(),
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
        e.t3.runs.lock().unwrap().insert(tid.to_owned(), 1);
    }

    let now = chrono::Utc::now();
    let make_running = |id: &board_proto::AgentId| {
        let mut a = agent_fixture(id.as_str(), DEVICE, AgentState::Running);
        a.last_seen = now - chrono::Duration::seconds(10);
        a.native_ids
            .insert("t3_thread".to_owned(), id.native().to_owned());
        a
    };
    e.stub.on(
        "GET /v1/agents",
        vec![make_running(&interrupted_id), make_running(&busy_id)],
    );
    e.stub.on(
        &format!("POST /v1/agents/{}/state", enc(interrupted_id.as_str())),
        agent_fixture(interrupted_id.as_str(), DEVICE, AgentState::Idle),
    );
    e.stub.on(
        &format!("POST /v1/agents/{}/state", enc(busy_id.as_str())),
        agent_fixture(busy_id.as_str(), DEVICE, AgentState::Idle),
    );

    // Once the initial reconcile completes, simulate `interrupted_tid` becoming `!busy`
    // in T3 without firing Stop while `busy_tid` stays genuinely busy.
    let t3_flip = e.t3.clone();
    let flip_tid = interrupted_tid.to_owned();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if let Some(info) = t3_flip.threads.lock().unwrap().get_mut(&flip_tid) {
            info.busy = false;
        }
    });

    let interrupted_path = format!("/v1/agents/{}/state", enc(interrupted_id.as_str()));
    let busy_path = format!("/v1/agents/{}/state", enc(busy_id.as_str()));
    let (elapsed, _) = follow_until(&mut e, Duration::from_secs(3), |stub, _| {
        stub.requests()
            .iter()
            .any(|r| r.method == "POST" && r.path == interrupted_path && r.body["state"] == "idle")
    })
    .await;

    assert!(
        elapsed < Duration::from_secs(2),
        "interrupted thread must sync via fast local_interactive_sync_every tick, not 60s reconcile (took {elapsed:?})"
    );
    assert!(
        e.stub
            .requests()
            .iter()
            .any(|r| r.method == "POST" && r.path == interrupted_path && r.body["state"] == "idle"),
        "expected interrupted local T3 thread to sync running -> idle"
    );
    assert!(
        !e.stub
            .requests()
            .iter()
            .any(|r| r.method == "POST" && r.path == busy_path),
        "genuinely busy local T3 thread must remain untouched"
    );
}

#[tokio::test]
async fn follow_fast_syncs_secondary_interactive_host_when_primary_is_none() {
    let settled_tid = "mcp:fast-sync:secondary-1";
    let settled_id: board_proto::AgentId = format!("t3:{settled_tid}").parse().unwrap();

    let mut e = following_env(Duration::from_secs(2));
    // Move the T3 host from primary to secondary (`interactive_host = None`) so we exercise
    // `has_reconcile_interactive_hosts()` in `Daemon::follow()`.
    let t3_host = Arc::new(board::interactive_host::t3::T3Host::new(Arc::new(
        e.t3.clone(),
    )));
    e.daemon = e
        .daemon
        .with_interactive_host(None)
        .with_extra_interactive_hosts(vec![t3_host]);
    e.daemon.timing.reconcile_every = Duration::from_secs(60);
    e.daemon.timing.local_interactive_sync_every = Duration::from_millis(50);

    e.t3.threads.lock().unwrap().insert(
        settled_tid.to_owned(),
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
    e.t3.runs.lock().unwrap().insert(settled_tid.to_owned(), 1);

    let now = chrono::Utc::now();
    let mut running = agent_fixture(settled_id.as_str(), DEVICE, AgentState::Running);
    running.last_seen = now - chrono::Duration::seconds(10);
    running
        .native_ids
        .insert("t3_thread".to_owned(), settled_tid.to_owned());
    e.stub.on("GET /v1/agents", vec![running]);
    e.stub.on(
        &format!("POST /v1/agents/{}/state", enc(settled_id.as_str())),
        agent_fixture(settled_id.as_str(), DEVICE, AgentState::Ended),
    );

    let t3_flip = e.t3.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if let Some(info) = t3_flip.threads.lock().unwrap().get_mut(settled_tid) {
            info.busy = false;
            info.settled = true;
        }
    });

    let settled_path = format!("/v1/agents/{}/state", enc(settled_id.as_str()));
    let (elapsed, _) = follow_until(&mut e, Duration::from_secs(3), |stub, _| {
        stub.requests()
            .iter()
            .any(|r| r.method == "POST" && r.path == settled_path && r.body["state"] == "ended")
    })
    .await;

    assert!(
        elapsed < Duration::from_secs(2),
        "secondary interactive host must fast-sync via local_interactive_sync_every even when primary is None (took {elapsed:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_drain_over_hook_sock_blocks_pull_claims_and_completes_when_acp_finishes() {
    use board::daemon::ManagedRun;
    use board::relay::{self, DrainStatus};
    use board::runner::{FakeRunner, RunnerState, RunnerStatus};
    use board_proto::{Run, RunId, RunKind, RunOrigin, RunState};

    let mut e = following_env(Duration::from_secs(2));
    // Short reconcile_every so at least one full pull reconcile executes while draining.
    e.daemon.timing.reconcile_every = Duration::from_millis(120);
    e.daemon.timing.drain_poll_every = Duration::from_millis(40);

    let home = Home::at(e._dir.path().join("home"));
    let fake = FakeRunner::new("acp").with_home(home.clone());
    let run_id: RunId = "run-acp-live-e2e".parse().unwrap();
    let sess = "sess-live-e2e";
    fake.set_status(
        sess,
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: None,
            runs: Some(1),
            reason: None,
        },
    );
    e.daemon = e.daemon.with_runner(fake.clone());
    e.daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some(sess.to_owned()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "e2e review".into(),
            started_at: chrono::Utc::now(),
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );

    let now = chrono::Utc::now();
    let run_fixture = Run {
        id: run_id.clone(),
        board: Some("agent-board".parse().unwrap()),
        task_id: None,
        kind: RunKind::Review,
        origin: RunOrigin::Managed,
        device: DEVICE.parse().unwrap(),
        runner: "acp".into(),
        agent_id: None,
        state: RunState::Running,
        cost_units: 2,
        policy_version: None,
        worktree_branch: None,
        cwd: None,
        title: Some("e2e review".into()),
        attach_hint: None,
        transcript_uri: None,
        transcript_sha256: None,
        reason: None,
        conflict_locks: vec![],
        lease_expires_at: Some(now + chrono::TimeDelta::seconds(180)),
        created_at: now,
        started_at: Some(now),
        ended_at: None,
        updated_at: now,
        outcome: None,
    };
    let patch_route = format!("PATCH /v1/runs/{}", run_id.as_str());
    e.stub.on(&patch_route, run_fixture);
    e.stub.on(
        "POST /v1/dispatch/claim",
        json!({ "runs": [], "holds": [], "next_poll_ms": 5000 }),
    );
    e.stub
        .on(&format!("GET /v1/devices/{DEVICE}/wakes"), json!([]));
    e.stub.on_stream("GET /v1/events", vec![]);

    let _relay = relay::start_with_drain(
        &home,
        &e.stub.url,
        TOKEN.to_owned(),
        e.daemon.drain_control(),
    )
    .unwrap();
    let http = reqwest::Client::builder()
        .unix_socket(relay::socket_path(&home))
        .build()
        .unwrap();

    let (stopper, mut shutdown) = board::daemon::Shutdown::manual();
    let stub = e.stub.clone();
    let test_driver = async {
        // Wait for initial follow() startup reconcile to issue a pre-drain pull claim,
        // confirming pull dispatch is active before requesting drain.
        let mut saw_pre_drain_claim = false;
        for _ in 0..100 {
            if !stub.requests_to("POST /v1/dispatch/claim").is_empty() {
                saw_pre_drain_claim = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_pre_drain_claim,
            "initial startup reconcile should issue POST /v1/dispatch/claim before drain"
        );

        // 1. Request external drain over hook.sock while ACP run is active.
        let st: DrainStatus = http
            .post("http://localhost/relay/drain")
            .json(&json!({
                "timeout_secs": 240,
                "target_commit": "deadbeef1234",
                "reason": "upgrade",
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            st.draining && st.acknowledged && !st.ready_to_restart && st.active_acp_count == 1,
            "unexpected initial drain status: {st:?}"
        );
        assert_eq!(st.active_acp_runs, vec!["run-acp-live-e2e".to_owned()]);

        // Clear recorded requests only AFTER drain mode is acknowledged by the daemon loop,
        // so neither the startup reconcile nor any in-flight pre-drain reconcile tick can
        // emit POST /v1/dispatch/claim into the post-clear drain window.
        stub.clear();

        // 2. Let at least one full reconcile tick complete while draining: zero new pull claims!
        // Waiting for two post-clear lease renewals proves at least one entire reconcile tick
        // ran to completion while draining (a single renewal could still be mid-tick).
        let mut renewed_twice = false;
        for _ in 0..100 {
            if stub.requests_to(&patch_route).len() >= 2 {
                renewed_twice = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            renewed_twice,
            "active ACP run lease must still be renewed across reconcile ticks while draining"
        );
        assert!(
            stub.requests_to("POST /v1/dispatch/claim").is_empty(),
            "drain mode must block POST /v1/dispatch/claim while waiting for active ACP runs"
        );

        // 3. Complete the in-flight ACP run; Step::DrainPoll reaps it within milliseconds.
        fake.set_status(
            sess,
            RunnerStatus {
                state: RunnerState::Succeeded,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: None,
                runs: Some(1),
                reason: None,
            },
        );

        let mut final_st = None;
        for _ in 0..50 {
            let st: DrainStatus = http
                .get("http://localhost/relay/drain")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if st.ready_to_restart {
                final_st = Some(st);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let final_st = final_st.expect("drain must flip ready_to_restart once ACP run finishes");
        assert!(final_st.drained && !final_st.timed_out && final_st.active_acp_count == 0);

        // Claims stay blocked during post-drain restart grace window too.
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert!(
            stub.requests_to("POST /v1/dispatch/claim").is_empty(),
            "post-drain restart grace window must continue blocking new claims"
        );
        assert!(
            stub.requests_to(&patch_route)
                .iter()
                .any(|r| r.body["state"] == "succeeded"),
            "completed ACP run must be patched to succeeded before ready_to_restart"
        );
        stopper.stop();
    };

    let (followed, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(e.daemon.follow(&mut shutdown), test_driver)
    })
    .await
    .expect("daemon follow loop did not exit");
    followed.unwrap();

    let trail =
        std::fs::read_to_string(home.state_dir().join("self-restart-drains.jsonl")).unwrap();
    assert!(
        trail.contains("\"trigger\":\"external_drain\"")
            && trail.contains("\"outcome\":\"started\"")
            && trail.contains("\"outcome\":\"drained\"")
            && trail.contains("\"installed_commit\":\"deadbeef1234\""),
        "{trail}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_drain_poll_is_not_starved_by_faster_loop_ticks() {
    use board::daemon::ManagedRun;
    use board::relay::{self, DrainStatus};
    use board::runner::{FakeRunner, RunnerState, RunnerStatus};
    use board_proto::{Run, RunId, RunKind, RunOrigin, RunState};

    let mut e = following_env(Duration::from_secs(2));
    // Reconcile is far away (60s), while flush_every (15ms) fires much faster than
    // drain_poll_every (80ms). A per-iteration sleep inside select! would reset every 15ms
    // and starve Step::DrainPoll until reconcile_every; an interval outside the loop must fire.
    e.daemon.timing.reconcile_every = Duration::from_secs(60);
    e.daemon.timing.flush_every = Duration::from_millis(15);
    e.daemon.timing.drain_poll_every = Duration::from_millis(80);

    let home = Home::at(e._dir.path().join("home"));
    let fake = FakeRunner::new("acp").with_home(home.clone());
    let run_id: RunId = "run-acp-starve-check".parse().unwrap();
    let sess = "sess-starve-check";
    fake.set_status(
        sess,
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: None,
            runs: Some(1),
            reason: None,
        },
    );
    e.daemon = e.daemon.with_runner(fake.clone());
    e.daemon.state.managed_runs.insert(
        run_id.clone(),
        ManagedRun {
            run_id: run_id.clone(),
            board: "agent-board".parse().unwrap(),
            task_id: None,
            tasks: vec![],
            kind: RunKind::Review,
            runner: "acp".into(),
            native_id: Some(sess.to_owned()),
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units: 2,
            title: "starvation check".into(),
            started_at: chrono::Utc::now(),
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        },
    );
    let now = chrono::Utc::now();
    let run_fixture = Run {
        id: run_id.clone(),
        board: Some("agent-board".parse().unwrap()),
        task_id: None,
        kind: RunKind::Review,
        origin: RunOrigin::Managed,
        device: DEVICE.parse().unwrap(),
        runner: "acp".into(),
        agent_id: None,
        state: RunState::Running,
        cost_units: 2,
        policy_version: None,
        worktree_branch: None,
        cwd: None,
        title: Some("starvation check".into()),
        attach_hint: None,
        transcript_uri: None,
        transcript_sha256: None,
        reason: None,
        conflict_locks: vec![],
        lease_expires_at: Some(now + chrono::TimeDelta::seconds(180)),
        created_at: now,
        started_at: Some(now),
        ended_at: None,
        updated_at: now,
        outcome: None,
    };
    e.stub
        .on(&format!("PATCH /v1/runs/{}", run_id.as_str()), run_fixture);
    e.stub.on(
        "POST /v1/dispatch/claim",
        json!({ "runs": [], "holds": [], "next_poll_ms": 5000 }),
    );
    e.stub
        .on(&format!("GET /v1/devices/{DEVICE}/wakes"), json!([]));
    e.stub.on_stream("GET /v1/events", vec![]);

    let _relay = relay::start_with_drain(
        &home,
        &e.stub.url,
        TOKEN.to_owned(),
        e.daemon.drain_control(),
    )
    .unwrap();
    let http = reqwest::Client::builder()
        .unix_socket(relay::socket_path(&home))
        .build()
        .unwrap();

    let (stopper, mut shutdown) = board::daemon::Shutdown::manual();
    let test_driver = async {
        tokio::time::sleep(Duration::from_millis(60)).await;
        let st: DrainStatus = http
            .post("http://localhost/relay/drain")
            .json(&json!({ "timeout_secs": 240, "reason": "upgrade" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(st.draining && st.acknowledged && !st.ready_to_restart);

        // Complete the ACP run while 15ms flush ticks keep firing inside select!.
        fake.set_status(
            sess,
            RunnerStatus {
                state: RunnerState::Succeeded,
                runnable: false,
                busy: false,
                runtime: Some(Runtime::Antigravity),
                workdir: None,
                runs: Some(1),
                reason: None,
            },
        );

        let mut drained = false;
        for _ in 0..30 {
            let st: DrainStatus = http
                .get("http://localhost/relay/drain")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if st.ready_to_restart {
                drained = st.drained && !st.timed_out && st.active_acp_count == 0;
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        stopper.stop();
        assert!(
            drained,
            "Step::DrainPoll was starved by faster loop ticks instead of completing drain within 1s"
        );
    };

    let (followed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(e.daemon.follow(&mut shutdown), test_driver)
    })
    .await
    .expect("daemon follow loop did not exit");
    followed.unwrap();
}

/// Runs one pull-loop `RunKind::Worker` dispatch with a real git repo and daemon-managed ACP
/// worktree, returning the spawned worktree path and captured warnings.
async fn run_pull_worker_dispatch_with_repo_setup(
    task: &board_proto::Task,
    notes: Vec<Note>,
    pr: Option<PullRequest>,
    base_branch: Option<&str>,
    branch_files: &[(&str, &str, &str)],
    pre_create_local_branch: Option<&str>,
    setup_repo: impl FnOnce(&Path, &Path),
) -> (tempfile::TempDir, PathBuf, PathBuf, String) {
    use board::config::DispatchMode;
    use board::runner::FakeRunner;
    use board_proto::{
        ClaimedRun, DispatchClaimResponse, Run, RunId, RunKind, RunOrigin, RunState, ScoreBreakdown,
    };

    let dir = tempfile::tempdir().unwrap();
    let origin = dir.path().join("origin");
    std::fs::create_dir(&origin).unwrap();
    git(&origin, &["init", "--quiet", "--initial-branch=trunk"]);
    std::fs::write(origin.join("base.txt"), "trunk\n").unwrap();
    git(&origin, &["add", "base.txt"]);
    git(&origin, &["commit", "--quiet", "-m", "trunk commit"]);
    for (branch, file, contents) in branch_files {
        git(&origin, &["checkout", "--quiet", "-b", branch, "trunk"]);
        std::fs::write(origin.join(file), contents).unwrap();
        git(&origin, &["add", file]);
        git(
            &origin,
            &["commit", "--quiet", "-m", &format!("commit on {branch}")],
        );
    }
    git(&origin, &["checkout", "--quiet", "trunk"]);
    git(dir.path(), &["clone", "--quiet", "origin", "repo"]);
    let repo = dir.path().join("repo");
    if let Some(local_branch) = pre_create_local_branch {
        git(&repo, &["branch", local_branch, "origin/trunk"]);
    }
    setup_repo(dir.path(), &repo);

    let stub = Stub::start();
    let t3 = FakeT3::default();
    if let Some(pr) = pr {
        t3.gh.put(pr);
    }
    let home = Home::at(dir.path().join("home"));
    let mut config = Config {
        server: Some(stub.url.clone()),
        device: Some(DEVICE.parse().unwrap()),
        projects: [(REPO.to_owned(), repo.clone())].into(),
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    if let Some(base) = base_branch {
        config
            .project_base_branches
            .insert(REPO.to_owned(), base.to_owned());
    }
    let fake = FakeRunner::new("acp")
        .with_home(home)
        .with_clock(std::sync::Arc::new(at));
    let mut daemon =
        daemon_configured(dir.path(), &stub, &t3, None, config).with_runner(fake.clone());

    let board = daemon_board(None);
    stub.on("GET /v1/boards", [&board]);
    stub.on(&format!("GET /v1/devices/{DEVICE}/wakes"), json!([]));
    stub.on(&format!("POST /v1/tasks/{}/notes", task.id), note(&task.id));

    let run_id: RunId = format!("run-worker-{}", task.id).parse().unwrap();
    let leased_run = Run {
        id: run_id.clone(),
        board: Some(factory()),
        task_id: Some(task.id.clone()),
        origin: RunOrigin::Managed,
        kind: RunKind::Worker,
        state: RunState::Leased,
        device: DEVICE.parse().unwrap(),
        runner: "acp".to_owned(),
        agent_id: None,
        worktree_branch: None,
        cwd: None,
        title: Some(format!("{} {}", task.id, task.title)),
        attach_hint: None,
        cost_units: 2,
        outcome: None,
        transcript_uri: None,
        transcript_sha256: None,
        reason: None,
        conflict_locks: vec![],
        policy_version: None,
        lease_expires_at: Some(at() + chrono::Duration::minutes(3)),
        created_at: at(),
        started_at: None,
        updated_at: at(),
        ended_at: None,
    };
    let claimed = ClaimedRun {
        run: leased_run.clone(),
        board: factory(),
        task_id: Some(task.id.clone()),
        tasks: vec![task.id.clone()],
        score: 1.0,
        score_breakdown: ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    stub.once(
        "POST /v1/dispatch/claim",
        DispatchClaimResponse {
            claimed: vec![claimed],
            holds_summary: vec![],
        },
    );
    stub.on(
        "POST /v1/dispatch/claim",
        DispatchClaimResponse {
            claimed: vec![],
            holds_summary: vec![],
        },
    );
    let mut d = detail(task.id.as_str(), false, &[]);
    d.task = task.clone();
    d.notes = notes;
    stub.on(&format!("GET /v1/tasks/{}", task.id), d);
    let mut running_run = leased_run.clone();
    running_run.state = RunState::Running;
    stub.on(&format!("PATCH /v1/runs/{run_id}"), running_run);

    let (logs, guard) = capture_warns();
    daemon.reconcile(at()).await.unwrap();
    drop(guard);
    let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    let spawns = fake.spawns();
    assert_eq!(spawns.len(), 1, "expected exactly one ACP worker spawn");
    (dir, repo, spawns[0].workdir.clone(), warn_text)
}

async fn run_pull_worker_dispatch(
    task: &board_proto::Task,
    notes: Vec<Note>,
    pr: Option<PullRequest>,
    base_branch: Option<&str>,
    branch_files: &[(&str, &str, &str)],
    pre_create_local_branch: Option<&str>,
) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let (dir, repo, wt_path, _) = run_pull_worker_dispatch_with_repo_setup(
        task,
        notes,
        pr,
        base_branch,
        branch_files,
        pre_create_local_branch,
        |_, _| {},
    )
    .await;
    (dir, repo, wt_path)
}

#[tokio::test]
async fn reopened_worker_starts_from_open_pr_branch_in_pull_dispatch() {
    use board_proto::Priority::P1;

    let task = ready_task("factory-4", P1, 0);
    let pr_url = PR;
    let notes = vec![
        task_note(
            1,
            &task,
            DISPATCH,
            "note",
            "note: the dispatcher started a worker for this task on branch task/factory-4: https://t3.example.test/threads/w1",
        ),
        task_note(
            2,
            &task,
            "t3:worker",
            "note",
            &format!("Opened draft PR {pr_url}"),
        ),
        task_note(
            3,
            &task,
            JUDGE,
            "decision",
            "review: fail. Address edge case on existing PR.",
        ),
    ];
    let mut pr = open_pr(MergeState::Clean, Checks::Passed);
    pr.base_ref = "fork".to_owned();
    pr.head_ref = "task/factory-4".to_owned();

    // Pull-loop `RunKind::Worker` (daemon-managed worktree): even with configured
    // `base_branch = "fork"` and an existing local `task/factory-4` branch, fetches
    // `origin/task/factory-4`, checks out the existing PR commits intact, and chooses a
    // fresh timestamp-suffixed local branch name.
    let (_pull_dir, pull_repo, wt_path) = run_pull_worker_dispatch(
        &task,
        notes,
        Some(pr),
        Some("fork"),
        &[
            ("fork", "fork.txt", "fork-base\n"),
            ("task/factory-4", "pr-work.txt", "prior-pr-commits\n"),
        ],
        Some("task/factory-4"),
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(wt_path.join("pr-work.txt")).unwrap(),
        "prior-pr-commits\n",
        "pull-loop reopened worker worktree must include existing PR commits"
    );
    assert_eq!(
        git_output(&wt_path, &["branch", "--show-current"]).trim(),
        "task/factory-4-20261106-120000"
    );
    assert_eq!(
        git_output(&wt_path, &["rev-parse", "HEAD"]).trim(),
        git_output(&pull_repo, &["rev-parse", "origin/task/factory-4"]).trim()
    );
}

#[tokio::test]
async fn reopened_worker_ignores_merged_closed_cross_repo_and_invalid_prs() {
    use board_proto::Priority::P1;

    let task = ready_task("factory-4", P1, 0);
    let notes = vec![
        task_note(1, &task, "t3:worker", "note", &format!("PR {PR}")),
        task_note(2, &task, JUDGE, "decision", "review: fail. Reopened."),
    ];

    let mut merged = open_pr(MergeState::Clean, Checks::Passed);
    merged.state = PrState::Merged;
    merged.head_ref = "task/factory-4".to_owned();

    let mut closed = open_pr(MergeState::Clean, Checks::Passed);
    closed.state = PrState::Closed;
    closed.head_ref = "task/factory-4".to_owned();

    let mut cross_repo = open_pr(MergeState::Clean, Checks::Passed);
    cross_repo.cross_repository = true;
    cross_repo.head_ref = "task/factory-4".to_owned();

    let mut invalid_ref = open_pr(MergeState::Clean, Checks::Passed);
    invalid_ref.head_ref = "--upload-pack=evil".to_owned();

    for (label, pr) in [
        ("merged", merged),
        ("closed", closed),
        ("cross_repository", cross_repo),
        ("invalid_head_ref", invalid_ref),
    ] {
        // Even though `origin/task/factory-4` still exists on origin, ignored PRs must fall
        // back to the board's configured base branch (`origin/fork`).
        let (_pull_dir, _pull_repo, wt_path) = run_pull_worker_dispatch(
            &task,
            notes.clone(),
            Some(pr),
            Some("fork"),
            &[
                ("fork", "fork.txt", "fork-base\n"),
                ("task/factory-4", "stale.txt", "stale-pr\n"),
            ],
            None,
        )
        .await;
        assert!(
            wt_path.join("fork.txt").exists(),
            "{label} PR must fall back to configured fork base"
        );
        assert!(
            !wt_path.join("stale.txt").exists(),
            "{label} PR must not inherit stale remote task branch commits"
        );
    }
}

#[tokio::test]
async fn reopened_worker_without_pr_uses_remote_task_branch_and_respects_pr_none() {
    use board_proto::Priority::P1;

    // 1. No PR recorded yet, previously noted suffixed worker branch exists on origin.
    let task_noted = ready_task("factory-4", P1, 0);
    let noted_branch = "task/factory-4-20261108-120000";
    let notes_noted = vec![task_note(
        1,
        &task_noted,
        DISPATCH,
        "note",
        &format!(
            "note: the dispatcher started a worker for this task on branch {noted_branch}: https://t3.example.test/threads/w1"
        ),
    )];
    let (_dir1, _repo1, wt_noted) = run_pull_worker_dispatch(
        &task_noted,
        notes_noted,
        None,
        Some("fork"),
        &[
            ("fork", "fork.txt", "fork-base\n"),
            (noted_branch, "wip.txt", "noted-wip\n"),
            ("task/factory-4", "canonical.txt", "canonical-wip\n"),
        ],
        None,
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(wt_noted.join("wip.txt")).unwrap(),
        "noted-wip\n",
        "reopened worker must prefer noted suffixed branch on origin"
    );

    // 2. No PR recorded and no dispatcher note, canonical `origin/task/<id>` exists on origin.
    let task_canonical = ready_task("factory-5", P1, 0);
    let (_pull_dir, _pull_repo, wt_path) = run_pull_worker_dispatch(
        &task_canonical,
        vec![],
        None,
        Some("fork"),
        &[
            ("fork", "fork.txt", "fork-base\n"),
            ("task/factory-5", "wip.txt", "canonical-wip\n"),
        ],
        None,
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(wt_path.join("wip.txt")).unwrap(),
        "canonical-wip\n",
        "pull-loop worker without PR must inherit existing origin/task/<id> commits"
    );

    // 3. When notes declare `pr: none`, remote task branch is ignored and default base is used.
    let task_no_code = ready_task("factory-6", P1, 0);
    let notes_no_code = vec![task_note(
        1,
        &task_no_code,
        "t3:worker",
        "note",
        "Ops check only.\npr: none",
    )];
    let (_dir3, _repo3, wt_no_code) = run_pull_worker_dispatch(
        &task_no_code,
        notes_no_code,
        None,
        None,
        &[("task/factory-6", "wip.txt", "ignored\n")],
        None,
    )
    .await;
    assert!(
        !wt_no_code.join("wip.txt").exists(),
        "pr: none must ignore remote task branch and use default base"
    );
}

#[tokio::test]
async fn reopened_worker_fetch_failure_warns_and_falls_back_and_fresh_task_uses_default_base() {
    use board_proto::Priority::P1;

    let task = ready_task("factory-4", P1, 0);
    let notes = vec![
        task_note(1, &task, "t3:worker", "note", &format!("Opened PR {PR}")),
        task_note(2, &task, JUDGE, "decision", "review: fail. Fix tests."),
    ];
    let mut pr = open_pr(MergeState::Clean, Checks::Passed);
    pr.head_ref = "feat/pr-62".to_owned();

    // 1. Fetch failure with an existing local `origin/<head>` tracking ref: logs a warning and
    // reuses local `origin/feat/pr-62` rather than discarding prior work.
    let (_dir, _repo, wt1, warn_text) = run_pull_worker_dispatch_with_repo_setup(
        &task,
        notes.clone(),
        Some(pr),
        None,
        &[("feat/pr-62", "pr.txt", "local-cached-pr\n")],
        None,
        |dir, repo| {
            git(repo, &["fetch", "--quiet", "origin", "feat/pr-62"]);
            git(
                repo,
                &[
                    "remote",
                    "set-url",
                    "origin",
                    &dir.join("broken-origin").to_string_lossy(),
                ],
            );
        },
    )
    .await;
    assert!(
        warn_text.contains("origin/feat/pr-62"),
        "expected tracing::warn! on PR branch fetch failure, got: {warn_text:?}"
    );
    assert_eq!(
        std::fs::read_to_string(wt1.join("pr.txt")).unwrap(),
        "local-cached-pr\n"
    );

    // 2. Fetch failure without a local `origin/<head>` tracking ref: logs a warning and falls
    // back cleanly to `default_base` (`origin/trunk`).
    let mut missing_pr = open_pr(MergeState::Clean, Checks::Passed);
    missing_pr.head_ref = "feat/never-fetched".to_owned();
    let (_dir2, _repo2, wt2, warn_text2) = run_pull_worker_dispatch_with_repo_setup(
        &task,
        notes,
        Some(missing_pr),
        None,
        &[],
        None,
        |dir, repo| {
            git(
                repo,
                &[
                    "remote",
                    "set-url",
                    "origin",
                    &dir.join("broken-origin").to_string_lossy(),
                ],
            );
        },
    )
    .await;
    assert!(
        warn_text2.contains("origin/feat/never-fetched"),
        "expected tracing::warn! on missing PR branch fetch failure, got: {warn_text2:?}"
    );
    assert!(wt2.join("base.txt").exists());

    // 3. Fresh task with no PR and no remote task branch: falls back to default base with no warn.
    let fresh_task = ready_task("factory-9", P1, 0);
    let (_dir3, _repo3, wt3, warn_text3) = run_pull_worker_dispatch_with_repo_setup(
        &fresh_task,
        vec![],
        None,
        None,
        &[],
        None,
        |_, _| {},
    )
    .await;
    assert!(
        warn_text3.is_empty(),
        "fresh task must not log warnings when no remote task branch exists: {warn_text3:?}"
    );
    assert!(wt3.join("base.txt").exists());
}

#[tokio::test]
async fn reconcile_local_t3_agents_skips_task_queries_without_local_idle_t3_agents() {
    let now = at() + chrono::Duration::minutes(2);
    let make_agent =
        |id: &str, device: &str, state: AgentState, paused_until: Option<Timestamp>| {
            let mut a = agent_fixture(id, device, state);
            a.last_seen = now - chrono::Duration::minutes(1);
            a.paused_until = paused_until;
            a.native_ids
                .insert("t3_thread".to_owned(), a.id.native().to_owned());
            a
        };

    let running_tid = "mcp:idle-filter:running-1";
    let managed_tid = "mcp:idle-filter:managed-2";
    let paused_tid = "mcp:idle-filter:paused-3";
    let remote_tid = "mcp:idle-filter:remote-4";
    let managed_agent_id: board_proto::AgentId = format!("t3:{managed_tid}").parse().unwrap();

    let mut e = env();
    e.t3.threads.lock().unwrap().insert(
        running_tid.to_owned(),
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
    e.daemon.state.workers.insert(
        "factory-77".parse().unwrap(),
        board::daemon::Worker {
            thread: Some(managed_tid.to_owned()),
            title: "factory-77 Managed".to_owned(),
            branch: Some("task/factory-77".to_owned()),
            repo: None,
            project: None,
            runner: None,
            agent_id: Some(managed_agent_id.clone()),
            worktree_id: None,
            worktree_path: None,
            run_id: None,
            cost_units: None,
            started_at: at(),
            claimed: true,
            noted: true,
        },
    );

    let agents = vec![
        make_agent(
            &format!("t3:{running_tid}"),
            DEVICE,
            AgentState::Running,
            None,
        ),
        // Duplicate of an already-running local agent (must be skipped via seen_ids).
        make_agent(&format!("t3:{running_tid}"), DEVICE, AgentState::Idle, None),
        // Local idle agent tracked as an active managed worker.
        make_agent(managed_agent_id.as_str(), DEVICE, AgentState::Idle, None),
        // Local idle T3 agent currently paused into the future.
        make_agent(
            &format!("t3:{paused_tid}"),
            DEVICE,
            AgentState::Idle,
            Some(now + chrono::Duration::minutes(10)),
        ),
        // Idle T3 agent on another device.
        make_agent(
            &format!("t3:{remote_tid}"),
            "other-device",
            AgentState::Idle,
            None,
        ),
        // Local idle non-T3 agent.
        make_agent("claude:local-idle", DEVICE, AgentState::Idle, None),
    ];

    e.stub.on("GET /v1/agents", agents);
    e.stub.on("GET /v1/tasks", Vec::<board_proto::Task>::new());

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(synced, 0);

    let agent_queries: Vec<Option<String>> = e
        .stub
        .requests_to("GET /v1/agents")
        .into_iter()
        .map(|r| r.query_pairs().get("state").cloned())
        .collect();
    assert_eq!(
        agent_queries,
        vec![Some("running".to_owned()), Some("idle".to_owned())],
        "expected running then idle agent listings: {agent_queries:?}"
    );
    assert!(
        e.stub.requests_to("GET /v1/tasks").is_empty(),
        "must issue zero task queries when no eligible local idle t3: agents exist: {:?}",
        e.stub.requests_to("GET /v1/tasks")
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_skips_idle_queries_when_running_fills_sync_limit() {
    let now = at() + chrono::Duration::minutes(2);
    let mut e = env();
    let mut agents = Vec::new();
    for i in 0..32 {
        let tid = format!("mcp:full-limit:running-{i}");
        let mut a = agent_fixture(&format!("t3:{tid}"), DEVICE, AgentState::Running);
        a.last_seen = now - chrono::Duration::seconds(1);
        a.native_ids.insert("t3_thread".to_owned(), tid.clone());
        e.t3.threads.lock().unwrap().insert(
            tid,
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
        agents.push(a);
    }
    let mut extra_idle = agent_fixture("t3:mcp:full-limit:idle-extra", DEVICE, AgentState::Idle);
    extra_idle.last_seen = now - chrono::Duration::seconds(10);
    extra_idle.native_ids.insert(
        "t3_thread".to_owned(),
        "mcp:full-limit:idle-extra".to_owned(),
    );
    agents.push(extra_idle);

    e.stub.on("GET /v1/agents", agents);
    e.stub.on("GET /v1/tasks", Vec::<board_proto::Task>::new());

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(synced, 0);

    let agent_queries: Vec<Option<String>> = e
        .stub
        .requests_to("GET /v1/agents")
        .into_iter()
        .map(|r| r.query_pairs().get("state").cloned())
        .collect();
    assert_eq!(
        agent_queries,
        vec![Some("running".to_owned())],
        "must skip GET /v1/agents?state=idle once running candidates fill LOCAL_T3_SYNC_LIMIT: {agent_queries:?}"
    );
    assert!(
        e.stub.requests_to("GET /v1/tasks").is_empty(),
        "must issue zero task queries when running candidates fill LOCAL_T3_SYNC_LIMIT: {:?}",
        e.stub.requests_to("GET /v1/tasks")
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_probes_idle_owners_by_owner_most_recently_seen_first() {
    let now = at() + chrono::Duration::minutes(2);
    let newer_tid = "mcp:idle-owner:newer-review";
    let middle_tid = "mcp:idle-owner:middle-none";
    let older_tid = "mcp:idle-owner:older-open-only";

    let newer_id: board_proto::AgentId = format!("t3:{newer_tid}").parse().unwrap();
    let middle_id: board_proto::AgentId = format!("t3:{middle_tid}").parse().unwrap();
    let older_id: board_proto::AgentId = format!("t3:{older_tid}").parse().unwrap();

    let make_idle = |id: &board_proto::AgentId, last_seen: Timestamp| {
        let mut a = agent_fixture(id.as_str(), DEVICE, AgentState::Idle);
        a.last_seen = last_seen;
        a.native_ids
            .insert("t3_thread".to_owned(), id.native().to_owned());
        a
    };

    // Return agents unsorted (oldest first) so the test verifies most-recently-seen-first sorting.
    let idle_agents = vec![
        make_idle(&older_id, now - chrono::Duration::minutes(20)),
        make_idle(&middle_id, now - chrono::Duration::minutes(5)),
        make_idle(&newer_id, now - chrono::Duration::seconds(10)),
    ];

    let mut owned_review = task_fixture("factory-901", "In review owned by archived idle agent");
    owned_review.status = TaskStatus::Review;
    owned_review.owner = Some(newer_id.clone());

    let mut non_active_open = task_fixture("factory-902", "Open task does not count as active");
    non_active_open.status = TaskStatus::Open;
    non_active_open.owner = Some(older_id.clone());

    let mut e = env();
    for tid in [newer_tid, middle_tid, older_tid] {
        e.t3.threads.lock().unwrap().insert(
            tid.to_owned(),
            ThreadInfo {
                archived: true,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(1),
                busy: false,
            },
        );
        e.t3.runs.lock().unwrap().insert(tid.to_owned(), 1);
    }

    e.stub.on("GET /v1/agents", idle_agents);
    // Probed in last_seen-descending order: newer_id, middle_id, older_id.
    e.stub.once("GET /v1/tasks", vec![owned_review]);
    e.stub
        .once("GET /v1/tasks", Vec::<board_proto::Task>::new());
    e.stub.once("GET /v1/tasks", vec![non_active_open]);
    for id in [&newer_id, &middle_id, &older_id] {
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(id.as_str())),
            agent_fixture(id.as_str(), DEVICE, AgentState::Ended),
        );
    }

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced, 3,
        "active-task idle owner and remaining archived non-owner idle agents should all sync to ended"
    );

    let task_reqs = e.stub.requests_to("GET /v1/tasks");
    assert_eq!(
        task_reqs.len(),
        3,
        "expected one owner-filtered task query per local idle t3: agent: {task_reqs:?}"
    );
    let probed_owners: Vec<Option<String>> = task_reqs
        .iter()
        .map(|r| {
            let pairs = r.query_pairs();
            assert_eq!(
                pairs.get("closed").map(String::as_str),
                Some("false"),
                "idle-owner probe must pass closed=false: {pairs:?}"
            );
            assert_eq!(
                pairs.get("limit").map(String::as_str),
                Some("1"),
                "idle-owner probe must pass limit=1: {pairs:?}"
            );
            assert!(
                !pairs.contains_key("status"),
                "idle-owner probe must not use global status queries: {pairs:?}"
            );
            pairs.get("owner").cloned()
        })
        .collect();
    assert_eq!(
        probed_owners,
        vec![
            Some(newer_id.as_str().to_owned()),
            Some(middle_id.as_str().to_owned()),
            Some(older_id.as_str().to_owned()),
        ],
        "idle-owner probes must run most-recently-seen first: {probed_owners:?}"
    );

    let state_calls: Vec<(String, Option<String>)> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| {
            (
                r.path,
                r.body
                    .get("state")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
            )
        })
        .collect();
    assert_eq!(
        state_calls,
        vec![
            (
                format!("/v1/agents/{}/state", enc(newer_id.as_str())),
                Some("ended".to_owned()),
            ),
            (
                format!("/v1/agents/{}/state", enc(middle_id.as_str())),
                Some("ended".to_owned()),
            ),
            (
                format!("/v1/agents/{}/state", enc(older_id.as_str())),
                Some("ended".to_owned()),
            ),
        ],
        "expected active review-task owner first, followed by remaining archived non-owner idle agents: {state_calls:?}"
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_ends_settled_threads_unless_waiting_on_user_ci_reset_or_delegate()
 {
    let now = at() + chrono::Duration::minutes(2);
    let settled_ok_tid = "mcp:settle:done-1";
    let unwatched_pr_tid = "mcp:settle:unwatched-pr-1b";
    let pending_user_tid = "mcp:settle:pending-user-2";
    let watched_pr_tid = "mcp:settle:watched-pr-3";
    let paused_reset_tid = "mcp:settle:paused-reset-4";
    let delegating_parent_tid = "mcp:settle:parent-5";
    let live_child_tid = "mcp:settle:child-6";

    let make_idle = |tid: &str, paused_until: Option<Timestamp>| {
        let mut a = agent_fixture(&format!("t3:{tid}"), DEVICE, AgentState::Idle);
        a.runtime = Runtime::Antigravity;
        a.last_seen = now - chrono::Duration::minutes(1);
        a.paused_until = paused_until;
        a.native_ids.insert("t3_thread".to_owned(), tid.to_owned());
        a
    };

    let mut live_child =
        agent_fixture(&format!("t3:{live_child_tid}"), DEVICE, AgentState::Running);
    live_child.runtime = Runtime::Antigravity;
    live_child.last_seen = now - chrono::Duration::seconds(1);
    live_child
        .native_ids
        .insert("t3_thread".to_owned(), live_child_tid.to_owned());
    live_child
        .native_ids
        .insert("t3_parent".to_owned(), delegating_parent_tid.to_owned());

    let idle_agents = vec![
        make_idle(settled_ok_tid, None),
        make_idle(unwatched_pr_tid, None),
        make_idle(pending_user_tid, None),
        make_idle(watched_pr_tid, None),
        make_idle(paused_reset_tid, Some(now + chrono::Duration::hours(2))),
        make_idle(delegating_parent_tid, None),
    ];

    let mut e = env();
    let thread = |settled: bool,
                  pending_requests: u64,
                  has_open_pr: bool,
                  has_watched_pr: bool,
                  busy: bool| ThreadInfo {
        archived: false,
        settled,
        pending_requests,
        has_open_pr,
        has_watched_pr,
        runtime: Runtime::Antigravity,
        worktree: None,
        runs: Some(1),
        busy,
    };
    let unwatched_pr_info = board::t3::parse_thread_info(&serde_json::json!({"thread": {
        "providerInstanceId": "antigravity",
        "status": "completed",
        "activeRunId": null,
        "runCount": 1,
        "archived": false,
        "settled": true,
        "pendingRequestCount": 0,
        "openPullRequestCount": 1,
        "pullRequests": [{ "number": 525, "state": "open", "watching": false }],
    }}));
    assert!(unwatched_pr_info.has_open_pr && !unwatched_pr_info.has_watched_pr);
    let watched_pr_info = board::t3::parse_thread_info(&serde_json::json!({"thread": {
        "providerInstanceId": "antigravity",
        "status": "completed",
        "activeRunId": null,
        "runCount": 1,
        "archived": false,
        "settled": true,
        "pendingRequestCount": 0,
        "openPullRequestCount": 1,
        "pullRequests": [{ "number": 531, "state": "open", "watching": true }],
    }}));
    assert!(watched_pr_info.has_open_pr && watched_pr_info.has_watched_pr);
    {
        let mut threads = e.t3.threads.lock().unwrap();
        threads.insert(
            settled_ok_tid.to_owned(),
            thread(true, 0, false, false, false),
        );
        threads.insert(unwatched_pr_tid.to_owned(), unwatched_pr_info);
        threads.insert(
            pending_user_tid.to_owned(),
            thread(true, 1, false, false, false),
        );
        threads.insert(watched_pr_tid.to_owned(), watched_pr_info);
        threads.insert(
            paused_reset_tid.to_owned(),
            thread(true, 0, false, false, false),
        );
        threads.insert(
            delegating_parent_tid.to_owned(),
            thread(true, 0, false, false, false),
        );
        threads.insert(
            live_child_tid.to_owned(),
            thread(false, 0, false, false, true),
        );
    }

    // All eligible non-paused idle agents own a review task so reconcile probes each one.
    let mut all_agents = vec![live_child];
    all_agents.extend(idle_agents.clone());
    e.stub.on("GET /v1/agents", all_agents);
    // Return an owned review task for each owner probe in sorted order (same last_seen -> sorted by id).
    let mut probe_order: Vec<board_proto::AgentId> = idle_agents
        .iter()
        .filter(|a| a.paused_until.is_none())
        .map(|a| a.id.clone())
        .collect();
    probe_order.sort();
    for (idx, owner_id) in probe_order.iter().enumerate() {
        let mut task = task_fixture(&format!("factory-{}", 800 + idx), "Parked review task");
        task.status = TaskStatus::Review;
        task.owner = Some(owner_id.clone());
        e.stub.once("GET /v1/tasks", vec![task]);
    }
    for tid in [
        settled_ok_tid,
        unwatched_pr_tid,
        pending_user_tid,
        watched_pr_tid,
        paused_reset_tid,
        delegating_parent_tid,
    ] {
        let id = format!("t3:{tid}");
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(&id)),
            agent_fixture(&id, DEVICE, AgentState::Ended),
        );
    }

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced, 2,
        "only the clean settled thread and the unwatched stale-PR thread must transition idle -> ended"
    );

    let state_calls: Vec<(String, Option<String>)> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| {
            (
                r.path,
                r.body
                    .get("state")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
            )
        })
        .collect();
    let settled_ok_id = format!("t3:{settled_ok_tid}");
    let unwatched_pr_id = format!("t3:{unwatched_pr_tid}");
    assert_eq!(
        state_calls,
        vec![
            (
                format!("/v1/agents/{}/state", enc(&settled_ok_id)),
                Some("ended".to_owned()),
            ),
            (
                format!("/v1/agents/{}/state", enc(&unwatched_pr_id)),
                Some("ended".to_owned()),
            ),
        ],
        "settled threads waiting on user, watched PR, reset, or delegate must stay idle while unwatched stale PRs end: {state_calls:?}"
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_ends_idle_non_owners_when_settled_archived_deleted_or_worktree_gone()
 {
    let now = at() + chrono::Duration::minutes(2);
    let settled_done_tid = "mcp:non-owner:01-settled-done-task";
    let archived_none_tid = "mcp:non-owner:02-archived-no-task";
    let deleted_none_tid = "mcp:non-owner:03-deleted-no-task";
    let worktree_gone_tid = "mcp:non-owner:04-worktree-gone";
    let live_unsettled_wt_tid = "mcp:non-owner:05-live-unsettled-wt";
    let live_unsettled_no_wt_tid = "mcp:non-owner:06-live-unsettled-no-wt";
    let paused_settled_tid = "mcp:non-owner:07-paused-settled";
    let delegate_parent_tid = "mcp:non-owner:08-delegate-parent";
    let open_pr_settled_tid = "mcp:non-owner:09-open-pr-settled";
    let pending_user_settled_tid = "mcp:non-owner:10-pending-user-settled";
    let live_child_tid = "mcp:non-owner:11-live-child";

    let mut e = env();
    let existing_wt = e._dir.path().join("existing-worktree");
    std::fs::create_dir_all(&existing_wt).unwrap();
    let missing_wt = e._dir.path().join("removed-worktree");

    let make_idle = |tid: &str, paused_until: Option<Timestamp>| {
        let mut a = agent_fixture(&format!("t3:{tid}"), DEVICE, AgentState::Idle);
        a.runtime = Runtime::Antigravity;
        a.last_seen = now - chrono::Duration::minutes(1);
        a.paused_until = paused_until;
        a.native_ids.insert("t3_thread".to_owned(), tid.to_owned());
        a
    };

    let mut live_child =
        agent_fixture(&format!("t3:{live_child_tid}"), DEVICE, AgentState::Running);
    live_child.runtime = Runtime::Antigravity;
    live_child.last_seen = now - chrono::Duration::seconds(1);
    live_child
        .native_ids
        .insert("t3_thread".to_owned(), live_child_tid.to_owned());
    live_child
        .native_ids
        .insert("t3_parent".to_owned(), delegate_parent_tid.to_owned());

    let all_idle_tids = [
        settled_done_tid,
        archived_none_tid,
        deleted_none_tid,
        worktree_gone_tid,
        live_unsettled_wt_tid,
        live_unsettled_no_wt_tid,
        paused_settled_tid,
        delegate_parent_tid,
        open_pr_settled_tid,
        pending_user_settled_tid,
    ];

    let mut all_agents = vec![live_child];
    for tid in all_idle_tids {
        let paused = if tid == paused_settled_tid {
            Some(now + chrono::Duration::hours(1))
        } else {
            None
        };
        all_agents.push(make_idle(tid, paused));
    }

    let make_thread = |archived: bool,
                       settled: bool,
                       pending_requests: u64,
                       has_open_pr: bool,
                       worktree: Option<std::path::PathBuf>,
                       busy: bool| ThreadInfo {
        archived,
        settled,
        pending_requests,
        has_open_pr,
        has_watched_pr: has_open_pr,
        runtime: Runtime::Antigravity,
        worktree,
        runs: Some(1),
        busy,
    };
    {
        let mut threads = e.t3.threads.lock().unwrap();
        threads.insert(
            settled_done_tid.to_owned(),
            make_thread(false, true, 0, false, None, false),
        );
        threads.insert(
            archived_none_tid.to_owned(),
            make_thread(true, false, 0, false, None, false),
        );
        // deleted_none_tid is intentionally absent from e.t3.threads (deleted in T3).
        threads.insert(
            worktree_gone_tid.to_owned(),
            make_thread(false, false, 0, false, Some(missing_wt), false),
        );
        threads.insert(
            live_unsettled_wt_tid.to_owned(),
            make_thread(false, false, 0, false, Some(existing_wt), false),
        );
        threads.insert(
            live_unsettled_no_wt_tid.to_owned(),
            make_thread(false, false, 0, false, None, false),
        );
        threads.insert(
            paused_settled_tid.to_owned(),
            make_thread(false, true, 0, false, None, false),
        );
        threads.insert(
            delegate_parent_tid.to_owned(),
            make_thread(false, true, 0, false, None, false),
        );
        threads.insert(
            open_pr_settled_tid.to_owned(),
            make_thread(false, true, 0, true, None, false),
        );
        threads.insert(
            pending_user_settled_tid.to_owned(),
            make_thread(false, true, 1, false, None, false),
        );
        threads.insert(
            live_child_tid.to_owned(),
            make_thread(false, false, 0, false, None, true),
        );
    }

    // Done task for settled_done_tid (not active) and no active tasks for any other idle agent.
    let mut done_task = task_fixture("factory-950", "Completed worker task");
    done_task.status = TaskStatus::Done;
    done_task.owner = Some(format!("t3:{settled_done_tid}").parse().unwrap());

    e.stub.on("GET /v1/agents", all_agents);
    e.stub.on("GET /v1/tasks", vec![done_task]);
    for tid in all_idle_tids {
        let id = format!("t3:{tid}");
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(&id)),
            agent_fixture(&id, DEVICE, AgentState::Ended),
        );
    }

    let synced = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced, 4,
        "settled, archived, deleted, and worktree-removed idle non-owners must transition to ended"
    );

    let ended_paths: Vec<(String, Option<String>)> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| {
            (
                r.path,
                r.body
                    .get("state")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
            )
        })
        .collect();
    let expected: Vec<(String, Option<String>)> = [
        settled_done_tid,
        archived_none_tid,
        deleted_none_tid,
        worktree_gone_tid,
    ]
    .into_iter()
    .map(|tid| {
        let id = format!("t3:{tid}");
        (
            format!("/v1/agents/{}/state", enc(&id)),
            Some("ended".to_owned()),
        )
    })
    .collect();
    assert_eq!(
        ended_paths, expected,
        "only settled/archived/deleted/worktree-gone idle non-owners may end; unsettled, paused, delegate-parent, open-PR, and pending-user threads must stay idle"
    );
}

#[tokio::test]
async fn reconcile_local_t3_agents_prioritizes_active_owners_and_rotates_idle_non_owners_within_limit()
 {
    let now = at() + chrono::Duration::minutes(2);
    let mut e = env();

    let owner_doing_tid = "mcp:rot:z-owner-1";
    let owner_review_tid = "mcp:rot:z-owner-2";
    let owner_doing_id: board_proto::AgentId = format!("t3:{owner_doing_tid}").parse().unwrap();
    let owner_review_id: board_proto::AgentId = format!("t3:{owner_review_tid}").parse().unwrap();

    let make_idle = |tid: &str, last_seen: Timestamp| {
        let mut a = agent_fixture(&format!("t3:{tid}"), DEVICE, AgentState::Idle);
        a.runtime = Runtime::Antigravity;
        a.last_seen = last_seen;
        a.native_ids.insert("t3_thread".to_owned(), tid.to_owned());
        a
    };

    // 35 live unsettled non-owner interactive threads (newest last_seen, earliest IDs),
    // 3 older finished/settled non-owner threads (IDs after the live threads),
    // and 2 active-task idle owners (older last_seen and latest IDs) -> 40 idle agents (> 32 limit).
    let mut live_agents = Vec::new();
    for i in 0..35 {
        let tid = format!("mcp:rot:a-live-{i:02}");
        e.t3.threads.lock().unwrap().insert(
            tid.clone(),
            ThreadInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(1),
                busy: false,
            },
        );
        live_agents.push(make_idle(&tid, now - chrono::Duration::seconds(10 + i)));
    }

    let mut settled_agents = Vec::new();
    let mut settled_ids = Vec::new();
    for i in 0..3 {
        let tid = format!("mcp:rot:m-done-{i}");
        let id = format!("t3:{tid}");
        e.t3.threads.lock().unwrap().insert(
            tid.clone(),
            ThreadInfo {
                archived: false,
                settled: true,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(1),
                busy: false,
            },
        );
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(&id)),
            agent_fixture(&id, DEVICE, AgentState::Ended),
        );
        settled_ids.push(id);
        settled_agents.push(make_idle(&tid, now - chrono::Duration::minutes(30 + i)));
    }

    for tid in [owner_doing_tid, owner_review_tid] {
        let id = format!("t3:{tid}");
        e.t3.threads.lock().unwrap().insert(
            tid.to_owned(),
            ThreadInfo {
                archived: true,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Antigravity,
                worktree: None,
                runs: Some(1),
                busy: false,
            },
        );
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(&id)),
            agent_fixture(&id, DEVICE, AgentState::Ended),
        );
    }

    let mut owner_doing_task = task_fixture("factory-960", "Active doing task");
    owner_doing_task.status = TaskStatus::Doing;
    owner_doing_task.owner = Some(owner_doing_id.clone());

    let mut owner_review_task = task_fixture("factory-961", "Active review task");
    owner_review_task.status = TaskStatus::Review;
    owner_review_task.owner = Some(owner_review_id.clone());

    let mut pass1_agents = live_agents.clone();
    pass1_agents.extend(settled_agents.clone());
    pass1_agents.push(make_idle(
        owner_doing_tid,
        now - chrono::Duration::minutes(40),
    ));
    pass1_agents.push(make_idle(
        owner_review_tid,
        now - chrono::Duration::minutes(41),
    ));

    e.stub.on("GET /v1/agents", pass1_agents);
    e.stub
        .on("GET /v1/tasks", vec![owner_doing_task, owner_review_task]);

    // Pass 1: active-task idle owners take priority (2 slots), remaining 30 slots go to
    // non-owner idle agents a-live-00..29 (staying within LOCAL_T3_SYNC_LIMIT == 32).
    let synced_pass1 = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced_pass1, 2,
        "pass 1 must prioritize and end both active-task idle owners ahead of non-owners"
    );
    assert_eq!(
        e.t3.infos.load(Ordering::SeqCst),
        32,
        "pass 1 must inspect at most LOCAL_T3_SYNC_LIMIT (32) threads"
    );

    let pass1_ended: Vec<String> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| r.path)
        .collect();
    assert_eq!(
        pass1_ended,
        vec![
            format!("/v1/agents/{}/state", enc(owner_doing_id.as_str())),
            format!("/v1/agents/{}/state", enc(owner_review_id.as_str())),
        ],
        "pass 1 must end the active-task idle owners first: {pass1_ended:?}"
    );

    // Pass 2: owners are now ended, leaving 35 live + 3 settled non-owners (38 > 32 limit).
    // Cursor rotation resumes past a-live-29 -> checks a-live-30..34, then m-done-0..2,
    // ensuring live interactive threads never starve older finished threads.
    let mut pass2_agents = live_agents;
    pass2_agents.extend(settled_agents);
    e.stub.on("GET /v1/agents", pass2_agents);
    e.stub.on("GET /v1/tasks", Vec::<board_proto::Task>::new());

    let synced_pass2 = e.daemon.reconcile_local_interactive_agents(now).await;
    assert_eq!(
        synced_pass2, 3,
        "pass 2 must rotate past live interactive threads and end all 3 older settled non-owners"
    );
    assert_eq!(
        e.t3.infos.load(Ordering::SeqCst),
        64,
        "pass 2 must inspect at most LOCAL_T3_SYNC_LIMIT (32) additional threads"
    );

    let all_ended: Vec<String> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| r.path)
        .collect();
    let expected_pass2_ended: Vec<String> = settled_ids
        .iter()
        .map(|id| format!("/v1/agents/{}/state", enc(id)))
        .collect();
    assert_eq!(
        &all_ended[2..],
        expected_pass2_ended.as_slice(),
        "pass 2 must end all 3 older settled non-owner threads while leaving live unsettled threads idle: {all_ended:?}"
    );
}

#[tokio::test]
async fn reconcile_local_antigravity_agents_ends_exited_standalone_sessions_without_false_positives()
 {
    use board::process_identity::ProcessIdentity;
    use board::state::{
        AntigravityPidAgent, load_antigravity_pid_agent, save_antigravity_pid_agent,
    };

    let now = at() + chrono::Duration::minutes(2);
    let mut e = env();
    let home = board::config::Home::at(e._dir.path().join("home"));

    let proc_id = |tag: &str| ProcessIdentity {
        boot_session: "boot-1".to_owned(),
        start_time: format!("Thu Dec 25 00:00:{tag} 2026"),
        executable: Some("agy".to_owned()),
        argv_fingerprint: Some(format!("fp-{tag}")),
    };
    let save_pid = |pid: u32, agent: &str, tag: &str| {
        save_antigravity_pid_agent(
            &home,
            pid,
            &AntigravityPidAgent {
                agent: agent.parse().unwrap(),
                at: now - chrono::Duration::minutes(1),
                process: Some(proc_id(tag)),
            },
        )
        .unwrap();
    };

    // 1. Exited standalone idle session -> must flip idle -> ended and clean up PID file.
    let exited_idle = "antigravity:conv-exited-idle";
    save_pid(1001, exited_idle, "01");
    // 2. Live standalone idle session (waiting on user) -> must stay idle, PID file kept.
    let live_idle = "antigravity:conv-live-idle";
    save_pid(1002, live_idle, "02");
    // 3. Resumed session with old exited PID + new live PID -> must stay idle, dead PID cleaned.
    let resumed_dual = "antigravity:conv-resumed-dual";
    save_pid(1003, resumed_dual, "03");
    save_pid(1004, resumed_dual, "04");
    // 4. Exited session waiting on future usage-limit reset -> must stay idle, PID file kept.
    let paused_exited = "antigravity:conv-paused-exited";
    save_pid(1005, paused_exited, "05");
    // 5. Exited session seen 2s ago (within 5s exit grace) -> deferred, PID file kept.
    let fresh_exited = "antigravity:conv-fresh-exited";
    save_pid(1006, fresh_exited, "06");
    // 6. Exited session already ended on server -> no POST /state, stale PID file cleaned.
    let already_ended = "antigravity:conv-already-ended";
    save_pid(1007, already_ended, "07");

    let make_agy = |id: &str, state: AgentState, ago_secs: i64, paused_until: Option<Timestamp>| {
        let mut a = agent_fixture(id, DEVICE, state);
        a.runtime = Runtime::Antigravity;
        a.last_seen = now - chrono::Duration::seconds(ago_secs);
        a.paused_until = paused_until;
        a
    };
    let agents = vec![
        make_agy(exited_idle, AgentState::Idle, 60, None),
        make_agy(live_idle, AgentState::Idle, 60, None),
        make_agy(resumed_dual, AgentState::Idle, 60, None),
        make_agy(
            paused_exited,
            AgentState::Idle,
            60,
            Some(now + chrono::Duration::hours(2)),
        ),
        make_agy(fresh_exited, AgentState::Idle, 2, None),
        make_agy(already_ended, AgentState::Ended, 60, None),
    ];
    e.stub.on("GET /v1/agents", agents);
    for id in [
        exited_idle,
        live_idle,
        resumed_dual,
        paused_exited,
        fresh_exited,
        already_ended,
    ] {
        e.stub.on(
            &format!("POST /v1/agents/{}/state", enc(id)),
            agent_fixture(id, DEVICE, AgentState::Ended),
        );
    }

    // PIDs 1002 and 1004 are alive; all others have exited.
    let synced = e
        .daemon
        .reconcile_local_antigravity_agents_with(now, |pid, _| !matches!(pid, 1002 | 1004))
        .await;
    assert_eq!(synced, 1);

    let state_calls: Vec<(String, Option<String>)> = e
        .stub
        .requests()
        .into_iter()
        .filter(|r| r.method == "POST" && r.path.ends_with("/state"))
        .map(|r| {
            (
                r.path,
                r.body
                    .get("state")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
            )
        })
        .collect();
    assert_eq!(
        state_calls,
        vec![(
            format!("/v1/agents/{}/state", enc(exited_idle)),
            Some("ended".to_owned()),
        )],
        "only the exited idle standalone Antigravity session should be ended: {state_calls:?}"
    );

    assert_eq!(load_antigravity_pid_agent(&home, 1001), None);
    assert!(load_antigravity_pid_agent(&home, 1002).is_some());
    assert_eq!(load_antigravity_pid_agent(&home, 1003), None);
    assert!(load_antigravity_pid_agent(&home, 1004).is_some());
    assert!(load_antigravity_pid_agent(&home, 1005).is_some());
    assert!(load_antigravity_pid_agent(&home, 1006).is_some());
    assert_eq!(load_antigravity_pid_agent(&home, 1007), None);
}

#[tokio::test]
async fn verdict_judge_brief_names_configured_fork_branch_and_default_origin_head() {
    use board::config::DispatchMode;
    use board::runner::FakeRunner;
    use board_proto::{
        ClaimedRun, DispatchClaimResponse, Run, RunId, RunKind, RunOrigin, RunState, ScoreBreakdown,
    };

    // Helper: creates a real cloned git repo with `origin/HEAD -> origin/<initial_branch>`,
    // plus an optional `fork` branch on `origin`.
    let make_repo = |dir: &Path, initial_branch: &str| -> PathBuf {
        let origin = dir.join("origin");
        std::fs::create_dir(&origin).unwrap();
        git(
            &origin,
            &[
                "init",
                "--quiet",
                &format!("--initial-branch={initial_branch}"),
            ],
        );
        std::fs::write(origin.join("README.md"), "base\n").unwrap();
        git(&origin, &["add", "README.md"]);
        git(&origin, &["commit", "--quiet", "-m", "init"]);
        git(&origin, &["checkout", "--quiet", "-b", "fork"]);
        std::fs::write(origin.join("fork.txt"), "fork-only\n").unwrap();
        git(&origin, &["add", "fork.txt"]);
        git(&origin, &["commit", "--quiet", "-m", "fork commit"]);
        git(&origin, &["checkout", "--quiet", initial_branch]);
        git(dir, &["clone", "--quiet", "origin", "repo"]);
        dir.join("repo")
    };

    let run_pull_verdict = |initial_branch: &str, configured_base: Option<&str>| {
        let initial_branch = initial_branch.to_owned();
        let configured_base = configured_base.map(str::to_owned);
        async move {
            let dir = tempfile::tempdir().unwrap();
            let repo = make_repo(dir.path(), &initial_branch);
            let stub = Stub::start();
            let t3 = FakeT3::default();
            let home = Home::at(dir.path().join("home"));
            let mut config = Config {
                server: Some(stub.url.clone()),
                device: Some(DEVICE.parse().unwrap()),
                projects: [(REPO.to_owned(), repo.clone())].into(),
                dispatch_mode: DispatchMode::Pull,
                ..Config::default()
            };
            if let Some(base) = configured_base {
                config.project_base_branches.insert(REPO.to_owned(), base);
            }
            let fake = FakeRunner::new("acp")
                .with_home(home)
                .with_clock(std::sync::Arc::new(at));
            let mut daemon =
                daemon_configured(dir.path(), &stub, &t3, None, config).with_runner(fake.clone());

            let board = daemon_board(None);
            let task = proposal("factory-55", None, 0);
            stub.on("GET /v1/boards", [&board]);
            stub.on(&format!("GET /v1/devices/{DEVICE}/wakes"), json!([]));
            stub.on("GET /v1/tasks", std::slice::from_ref(&task));
            let mut d = detail("factory-55", false, &[]);
            d.task = task.clone();
            stub.on("GET /v1/tasks/factory-55", d);

            let run_id: RunId = "run-verdict-55".parse().unwrap();
            let leased_run = Run {
                id: run_id.clone(),
                board: Some(factory()),
                task_id: Some(task.id.clone()),
                origin: RunOrigin::Managed,
                kind: RunKind::Verdict,
                state: RunState::Leased,
                device: DEVICE.parse().unwrap(),
                runner: "acp".to_owned(),
                agent_id: None,
                worktree_branch: None,
                cwd: None,
                title: Some("verdict factory-55".to_owned()),
                attach_hint: None,
                cost_units: 1,
                outcome: None,
                transcript_uri: None,
                transcript_sha256: None,
                reason: None,
                conflict_locks: vec![],
                policy_version: None,
                lease_expires_at: Some(at() + chrono::Duration::minutes(3)),
                created_at: at(),
                started_at: None,
                updated_at: at(),
                ended_at: None,
            };
            let claimed = ClaimedRun {
                run: leased_run.clone(),
                board: factory(),
                task_id: Some(task.id.clone()),
                tasks: vec![task.id.clone()],
                score: 1.0,
                score_breakdown: ScoreBreakdown::default(),
                conflict_keys: vec![],
                housekeeping_action: None,
                repo: Some(REPO.to_owned()),
            };
            stub.once(
                "POST /v1/dispatch/claim",
                DispatchClaimResponse {
                    claimed: vec![claimed],
                    holds_summary: vec![],
                },
            );
            stub.on(
                "POST /v1/dispatch/claim",
                DispatchClaimResponse {
                    claimed: vec![],
                    holds_summary: vec![],
                },
            );
            let mut running_run = leased_run;
            running_run.state = RunState::Running;
            stub.on("PATCH /v1/runs/run-verdict-55", running_run);

            daemon.reconcile(at()).await.unwrap();
            let spawns = fake.spawns();
            assert_eq!(spawns.len(), 1, "expected one ACP verdict spawn");
            spawns[0].spec.prompt.clone()
        }
    };

    let has_main_word = |text: &str| {
        text.split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w.eq_ignore_ascii_case("main"))
    };

    // 1. Pull dispatch on a fork repo (`origin/HEAD -> main`, `[project_base_branches] = "fork"`):
    //    brief names `fork` / `origin/fork`, tells judge to fetch, and never names "main".
    let fork_prompt = run_pull_verdict("main", Some("fork")).await;
    let (fork_before_prepack, _) = fork_prompt
        .split_once("\n\n## Pre-packed board context")
        .unwrap_or((&fork_prompt, ""));
    assert!(
        fork_before_prepack
            .contains("Working branch: `fork` (fetch and read cited code at `origin/fork`)."),
        "expected fork working branch in pull verdict brief: {fork_before_prepack}"
    );
    assert!(
        !has_main_word(fork_before_prepack),
        "fork verdict brief must not mention \"main\": {fork_before_prepack}"
    );

    // 2. Pull dispatch with no configured working branch: uses `origin/HEAD` (`trunk` here,
    //    and `main` on standard repos).
    let trunk_prompt = run_pull_verdict("trunk", None).await;
    let (trunk_before_prepack, _) = trunk_prompt
        .split_once("\n\n## Pre-packed board context")
        .unwrap_or((&trunk_prompt, ""));
    assert!(
        trunk_before_prepack
            .contains("Working branch: `trunk` (fetch and read cited code at `origin/trunk`)."),
        "expected origin/HEAD default branch `trunk` in pull verdict brief: {trunk_before_prepack}"
    );
    assert!(
        !has_main_word(trunk_before_prepack),
        "trunk default verdict brief must not mention \"main\": {trunk_before_prepack}"
    );

    let main_prompt = run_pull_verdict("main", None).await;
    assert!(
        main_prompt
            .contains("Working branch: `main` (fetch and read cited code at `origin/main`)."),
        "expected default branch `main` in pull verdict brief: {main_prompt}"
    );
}

/// Appends `[memory_gate]\nenabled = false` to `$BOARD_HOME/config.toml` so CLI `board watch`
/// tests do not probe live host RAM and flake under parallel `cargo test` memory pressure.
fn disable_memory_gate(home: &Path) {
    let path = home.join("config.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{config}\n[memory_gate]\nenabled = false\n")).unwrap();
}
