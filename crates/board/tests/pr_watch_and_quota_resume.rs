//! Unit and integration tests for Layer-4 PR watch reactor (`board pr watch` / MCP / server
//! webhook / daemon poller) and `usage_pace` quota-reset auto-resume across `T3Host`,
//! `MockHost`, `NoopHost`, `LocalDb` v5, `device_rpc`, and `Daemon`.

#![allow(clippy::disallowed_methods)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use board::cli::{Cli, Command as CliCommand, try_parse_from};
use board::config::{Config, Home};
use board::daemon::Daemon;
use board::daemon::device_rpc;
use board::gh::{
    Checks, Gh, MergeState, MergeSubmit, PrCommentItem, PrHeadCommit, PrReviewItem, PrState,
    PrWatchSnapshot, PullRequest, ReviewDecision, Updated, parse_pr_watch_snapshot,
};
use board::interactive_host::t3::T3Host;
use board::interactive_host::{
    HostCapabilities, InteractiveHost, NoopHost, RecentMessages, SessionInfo,
};
use board::local_db::{LocalDb, SCHEMA_VERSION};
use board::ops::Ctx;
use board::pr_cli::{PrCommand, execute_local, execute_local_with_hosts};
use board::pr_watch::{
    PR_WATCH_TRAIL_FILE, PrWatch, PrWatchHosts, PrWatchStatus, is_review_bot, normalize_pr_url,
    poll_due_watches, process_webhook, process_webhook_with_hosts,
};
use board::quota_resume::{
    QUOTA_RESUME_TRAIL_FILE, QuotaResetWatcher, auto_resume_limited_sessions,
};
use board::t3::{self, ListedThread, SendMode, T3, ThreadInfo};
use board_proto::{
    Agent, AgentId, AgentRole, AgentSource, AgentState, DeviceName, DeviceRpcCall, RegisterAgent,
    ReportUsage, Runtime, Timestamp, Usage, UsageWindow,
};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::future::BoxFuture;
use serde_json::json;
use tokio::net::TcpListener;

fn ts(s: &str) -> Timestamp {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn sample_pr(url: &str, head_oid: &str) -> PullRequest {
    PullRequest {
        url: url.to_owned(),
        state: PrState::Open,
        draft: false,
        base_ref: "main".to_owned(),
        head_ref: "feat/demo".to_owned(),
        head_oid: head_oid.to_owned(),
        cross_repository: false,
        merge_commit: None,
        merge_state: MergeState::Clean,
        draft_mergeable: false,
        review_decision: ReviewDecision::None,
        checks: Checks::Pending,
        passed_checks: Vec::new(),
        billing_refused_checks: Vec::new(),
    }
}

fn make_agent(
    id: &str,
    device: &str,
    state: AgentState,
    runtime: Runtime,
    paused_until: Option<Timestamp>,
    last_seen: Timestamp,
) -> Agent {
    Agent {
        id: id.parse().unwrap(),
        handle: id.to_owned(),
        device: device.parse().unwrap(),
        role: AgentRole::Worker,
        runtime,
        state,
        paused_until,
        last_seen,
        created_at: last_seen,
        boards: Vec::new(),
        native_ids: BTreeMap::new(),
        title: None,
        repo: None,
        branch: None,
        cwd: None,
        forked_from: None,
        parent_agent: None,
        wakeable: Some(true),
    }
}

// -----------------------------------------------------------------------------
// MockHost (Layer-3-agnostic non-T3 InteractiveHost, e.g. Orca / Herdr)
// -----------------------------------------------------------------------------

#[derive(Default)]
struct MockHost {
    sessions: Mutex<BTreeMap<String, SessionInfo>>,
    sent: Mutex<Vec<(String, String, SendMode)>>,
    supports_steer: bool,
    fail_send: Mutex<bool>,
}

impl MockHost {
    fn new(supports_steer: bool) -> Self {
        Self {
            sessions: Mutex::new(BTreeMap::new()),
            sent: Mutex::new(Vec::new()),
            supports_steer,
            fail_send: Mutex::new(false),
        }
    }

    fn set_session(&self, sid: &str, info: SessionInfo) {
        self.sessions.lock().unwrap().insert(sid.to_owned(), info);
    }

    fn take_sent(&self) -> Vec<(String, String, SendMode)> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }
}

fn idle_session(runs: Option<u64>) -> SessionInfo {
    SessionInfo {
        archived: false,
        settled: false,
        pending_requests: 0,
        has_open_pr: false,
        has_watched_pr: false,
        runtime: Runtime::Antigravity,
        worktree: None,
        runs,
        busy: false,
    }
}

impl InteractiveHost for MockHost {
    fn kind(&self) -> &'static str {
        "orca"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::Herder
    }

    fn native_id_key(&self) -> &'static str {
        "orca_session"
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities {
            supports_steer: self.supports_steer,
            supports_interrupt: true,
            supports_pr_link: false,
            supports_worktree_create: true,
        }
    }

    fn session_info<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        let info = self.sessions.lock().unwrap().get(session_id).cloned();
        Box::pin(async move { Ok(info) })
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        if *self.fail_send.lock().unwrap() {
            return Box::pin(async { anyhow::bail!("mock wake delivery failed") });
        }
        self.sent
            .lock()
            .unwrap()
            .push((session_id.to_owned(), message.to_owned(), mode));
        Box::pin(async { Ok(()) })
    }

    fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }
}

// -----------------------------------------------------------------------------
// FakeT3 (for testing real T3Host wrapper)
// -----------------------------------------------------------------------------

#[derive(Default)]
struct FakeT3 {
    threads: Mutex<BTreeMap<String, ThreadInfo>>,
    sent: Mutex<Vec<(String, String, SendMode)>>,
    cache_invalidations: Mutex<u32>,
}

impl FakeT3 {
    fn set_thread(&self, tid: &str, info: ThreadInfo) {
        self.threads.lock().unwrap().insert(tid.to_owned(), info);
    }

    fn take_sent(&self) -> Vec<(String, String, SendMode)> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }
}

fn idle_t3_thread(runs: Option<u64>) -> ThreadInfo {
    ThreadInfo {
        archived: false,
        settled: false,
        pending_requests: 0,
        has_open_pr: false,
        has_watched_pr: false,
        runtime: Runtime::Antigravity,
        worktree: None,
        runs,
        busy: false,
    }
}

impl T3 for FakeT3 {
    async fn start_thread(
        &self,
        _: &Path,
        _: &str,
        _: &str,
        _: Option<&board::t3::NewWorktree>,
        _: Option<&board::config::ThreadModel>,
    ) -> Result<String> {
        Ok("t3-new".to_owned())
    }

    async fn send(&self, thread: &str, message: &str) -> Result<()> {
        self.send_with_mode(thread, message, SendMode::Queue).await
    }

    async fn send_with_mode(&self, thread: &str, message: &str, mode: SendMode) -> Result<()> {
        self.sent
            .lock()
            .unwrap()
            .push((thread.to_owned(), message.to_owned(), mode));
        Ok(())
    }

    async fn interrupt(&self, _: &str) -> Result<()> {
        Ok(())
    }

    async fn thread_info(&self, thread: &str) -> Result<Option<ThreadInfo>> {
        Ok(self.threads.lock().unwrap().get(thread).cloned())
    }

    async fn recent_messages(&self, _: &str) -> Result<Option<board::t3::RecentMessages>> {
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

    fn invalidate_running_cache(&self) {
        *self.cache_invalidations.lock().unwrap() += 1;
    }
}

// -----------------------------------------------------------------------------
// FakeGh (injectable PR watch snapshot provider)
// -----------------------------------------------------------------------------

#[derive(Default)]
struct FakeGh {
    snapshots: Mutex<BTreeMap<String, PrWatchSnapshot>>,
    snapshot_calls: Mutex<usize>,
}

impl FakeGh {
    fn set(&self, snap: PrWatchSnapshot) {
        self.snapshots
            .lock()
            .unwrap()
            .insert(snap.pr.url.clone(), snap);
    }

    fn snapshot_calls(&self) -> usize {
        *self.snapshot_calls.lock().unwrap()
    }
}

impl Gh for FakeGh {
    fn view<'a>(&'a self, _: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        let res = self
            .snapshots
            .lock()
            .unwrap()
            .get(pr)
            .map(|s| s.pr.clone())
            .ok_or_else(|| anyhow::anyhow!("unknown PR {pr}"));
        Box::pin(async move { res })
    }

    fn watch_snapshot<'a>(
        &'a self,
        _: &'a Path,
        pr: &'a str,
    ) -> BoxFuture<'a, Result<PrWatchSnapshot>> {
        *self.snapshot_calls.lock().unwrap() += 1;
        let res = self
            .snapshots
            .lock()
            .unwrap()
            .get(pr)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("unknown PR {pr}"));
        Box::pin(async move { res })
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

// -----------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------

#[test]
fn pr_url_validation_and_bot_filtering() {
    assert_eq!(
        normalize_pr_url("https://github.com/syz51/agent-board/pull/580/files#diff-1").unwrap(),
        "https://github.com/syz51/agent-board/pull/580"
    );
    assert!(normalize_pr_url("http://github.com/syz51/agent-board/pull/580").is_err());
    assert!(normalize_pr_url("https://github.com/syz51/agent-board/issues/580").is_err());
    assert!(normalize_pr_url("https://github.com/syz51/agent-board/pull/0").is_err());

    let extra = vec!["my-custom-reviewer".to_owned()];
    assert!(is_review_bot("coderabbitai[bot]", false, &extra));
    assert!(is_review_bot("github-actions[bot]", false, &extra));
    assert!(is_review_bot("codecov-commenter", false, &extra));
    assert!(is_review_bot("some-service-bot", false, &extra));
    assert!(is_review_bot("normal-name", true, &extra));
    assert!(is_review_bot("My-Custom-Reviewer", false, &extra));
    assert!(!is_review_bot("syz51", false, &extra));
    assert!(!is_review_bot("alice", false, &extra));
}

#[test]
fn parse_gh_pr_watch_snapshot_extracts_reviews_comments_and_head_commit() {
    let raw = json!({
        "url": "https://github.com/syz51/agent-board/pull/901",
        "state": "OPEN",
        "isDraft": false,
        "baseRefName": "main",
        "headRefName": "task/agent-board-1059",
        "headRefOid": "1111222233334444555566667777888899990000",
        "isCrossRepository": false,
        "mergeCommit": null,
        "mergeStateStatus": "CLEAN",
        "mergeable": "MERGEABLE",
        "reviewDecision": "REVIEW_REQUIRED",
        "statusCheckRollup": [
            { "name": "rust", "status": "COMPLETED", "conclusion": "SUCCESS" }
        ],
        "reviews": [
            {
                "id": "PRR_1",
                "author": { "login": "coderabbitai[bot]", "__typename": "Bot" },
                "state": "COMMENTED",
                "body": "Nitpick from bot",
                "submittedAt": "2026-12-26T00:05:00Z"
            },
            {
                "id": "PRR_2",
                "author": { "login": "alice", "__typename": "User" },
                "state": "CHANGES_REQUESTED",
                "body": "Please add a test for human push takeover.",
                "submittedAt": "2026-12-26T00:06:00Z"
            }
        ],
        "comments": [
            {
                "id": "IC_1",
                "author": { "login": "bob", "__typename": "User" },
                "body": "Looks good after that fix!",
                "createdAt": "2026-12-26T00:07:00Z"
            }
        ],
        "commits": [
            {
                "oid": "1111222233334444555566667777888899990000",
                "messageHeadline": "feat: add pr watch reactor",
                "authors": [{ "login": "syz51", "name": "Yizhe" }]
            }
        ]
    });
    let snap = parse_pr_watch_snapshot(&raw).unwrap();
    assert_eq!(snap.pr.checks, Checks::Passed);
    assert_eq!(snap.reviews.len(), 2);
    assert!(snap.reviews[0].author_is_bot);
    assert!(!snap.reviews[1].author_is_bot);
    assert_eq!(snap.comments.len(), 1);
    let head = snap.head_commit.unwrap();
    assert_eq!(head.author_login.as_deref(), Some("syz51"));
    assert!(!head.is_merge_commit);
}

#[test]
fn clap_parses_board_pr_subcommands() {
    let parsed: Cli = try_parse_from([
        "board",
        "pr",
        "watch",
        "--device",
        "mac-pro",
        "https://github.com/syz51/agent-board/pull/580",
        "--session",
        "orca-sess-1",
        "--max-cycles",
        "4",
        "--ignore-bot",
        "my-ci-bot",
        "--resume",
        "--json",
    ])
    .unwrap();
    assert!(parsed.json);
    match parsed.command {
        CliCommand::Pr(args) => {
            assert_eq!(
                args.device.as_ref().map(DeviceName::as_str),
                Some("mac-pro")
            );
            match args.command {
                PrCommand::Watch {
                    pr_url,
                    session,
                    max_cycles,
                    ignore_bots,
                    resume,
                    ..
                } => {
                    assert_eq!(pr_url, "https://github.com/syz51/agent-board/pull/580");
                    assert_eq!(session.as_deref(), Some("orca-sess-1"));
                    assert_eq!(max_cycles, Some(4));
                    assert_eq!(ignore_bots, vec!["my-ci-bot"]);
                    assert!(resume);
                }
                other => panic!("expected Watch, got {other:?}"),
            }
        }
        other => panic!("expected Pr, got {other:?}"),
    }
}

#[test]
fn local_db_opens_schema_v5_and_persists_pr_watches_and_quota_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let (_, version) = db.pragmas().unwrap();
    assert_eq!(version, SCHEMA_VERSION);
    assert_eq!(SCHEMA_VERSION, 5);

    let t0 = ts("2026-12-26T00:00:00Z");
    let w = PrWatch::new(
        "https://github.com/syz51/agent-board/pull/77",
        "sess-1",
        Some("orca".into()),
        None,
        None,
        3,
        Vec::new(),
        t0,
    )
    .unwrap();
    db.upsert_pr_watch(&w).unwrap();
    let loaded = db.get_pr_watch(&w.pr_url, "sess-1").unwrap().unwrap();
    assert_eq!(loaded.pr_url, w.pr_url);
    assert_eq!(db.list_due_pr_watches(t0).unwrap().len(), 1);
}

#[tokio::test]
async fn pr_watch_cycle_cap_bot_filter_human_takeover_and_merge_on_mock_host() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let cfg = Config {
        pr_watch: Some(board::config::PrWatchConfig {
            enabled: true,
            poll_interval_secs: 30,
            max_cycles: 3,
            ignored_bots: vec!["custom-review-ai".into()],
        }),
        ..Config::default()
    };

    let pr_url = "https://github.com/syz51/agent-board/pull/101";
    let sid = "orca-sess-101";
    let host = MockHost::new(true);
    host.set_session(sid, idle_session(Some(1)));

    let gh = FakeGh::default();
    let mut pr = sample_pr(pr_url, "aaaa111100000000000000000000000000000001");
    gh.set(PrWatchSnapshot::from_pull_request(pr.clone()));

    let t0 = ts("2026-12-26T01:00:00Z");
    // Register watch (seeds initial baseline: Pending, head aaaa1111, runs=1).
    let reg = execute_local(
        &home,
        &db,
        Some(&host),
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some(sid.into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: false,
            no_initial_fetch: false,
        },
        t0,
    )
    .await
    .unwrap();
    assert_eq!(reg.json["status"], "active");
    assert!(host.take_sent().is_empty());

    // 1. Bot review & bot comment are filtered out (0 wakes!).
    let mut snap = PrWatchSnapshot::from_pull_request(pr.clone());
    snap.reviews.push(PrReviewItem {
        id: "bot-r-1".into(),
        author_login: "coderabbitai[bot]".into(),
        author_is_bot: true,
        state: "COMMENTED".into(),
        body: "Automated summary".into(),
        submitted_at: Some("2026-12-26T01:01:00Z".into()),
    });
    snap.comments.push(PrCommentItem {
        id: "bot-c-1".into(),
        author_login: "custom-review-ai".into(),
        author_is_bot: false,
        body: "Custom bot lint note".into(),
        created_at: Some("2026-12-26T01:01:30Z".into()),
    });
    gh.set(snap.clone());

    let t1 = t0 + TimeDelta::minutes(1);
    let r1 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t1)
        .await
        .unwrap();
    assert_eq!(r1.checked, 1);
    assert_eq!(r1.woken, 0);
    assert_eq!(r1.filtered_bots, 2);
    assert!(host.take_sent().is_empty());

    // 2. Human review wakes urgently (SendMode::Auto because MockHost supports_steer=true).
    snap.reviews.push(PrReviewItem {
        id: "human-r-1".into(),
        author_login: "alice".into(),
        author_is_bot: false,
        state: "CHANGES_REQUESTED".into(),
        body: "Fix edge case <script>".into(),
        submitted_at: Some("2026-12-26T01:02:00Z".into()),
    });
    gh.set(snap.clone());
    let t2 = t1 + TimeDelta::minutes(1);
    let r2 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t2)
        .await
        .unwrap();
    assert_eq!(r2.woken, 1);
    let sent = host.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, sid);
    assert_eq!(sent[0].2, SendMode::Auto);
    assert!(sent[0].1.contains("CHANGES_REQUESTED by @alice"));
    assert!(sent[0].1.contains("untrusted text:"));
    assert!(
        !sent[0].1.contains("<script>"),
        "angle brackets must be escaped"
    );

    // 3. Cycle cap: 3 CI/conflict cycles wake, 4th auto-pauses with 0 wakes!
    // Cycle 1: CI fails on aaaa1111.
    pr.checks = Checks::Failed(vec!["rust".into()]);
    snap.pr = pr.clone();
    gh.set(snap.clone());
    let t3 = t2 + TimeDelta::minutes(1);
    let r3 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t3)
        .await
        .unwrap();
    assert_eq!(r3.woken, 1);
    let sent = host.take_sent();
    assert!(sent[0].1.contains("[cycle 1/3]"));
    assert_eq!(sent[0].2, SendMode::Queue);

    // Agent runs a turn (runs: 1 -> 2) and pushes bbbb2222; CI fails again -> cycle 2/3.
    host.set_session(sid, idle_session(Some(2)));
    pr.head_oid = "bbbb222200000000000000000000000000000002".into();
    pr.checks = Checks::Failed(vec!["web".into()]);
    snap.pr = pr.clone();
    gh.set(snap.clone());
    let t4 = t3 + TimeDelta::minutes(1);
    let r4 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t4)
        .await
        .unwrap();
    assert_eq!(r4.woken, 1);
    assert!(host.take_sent()[0].1.contains("[cycle 2/3]"));

    // Agent runs turn (runs: 2 -> 3) and pushes cccc3333; merge conflict -> cycle 3/3.
    host.set_session(sid, idle_session(Some(3)));
    pr.head_oid = "cccc333300000000000000000000000000000003".into();
    pr.checks = Checks::Pending;
    pr.merge_state = MergeState::Conflict;
    snap.pr = pr.clone();
    gh.set(snap.clone());
    let t5 = t4 + TimeDelta::minutes(1);
    let r5 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t5)
        .await
        .unwrap();
    assert_eq!(r5.woken, 1);
    assert!(host.take_sent()[0].1.contains("[cycle 3/3]"));

    // Agent runs turn (runs: 3 -> 4) and pushes dddd4444; CI fails a 4th time -> AUTO-PAUSE!
    host.set_session(sid, idle_session(Some(4)));
    pr.head_oid = "dddd444400000000000000000000000000000004".into();
    pr.merge_state = MergeState::Clean;
    pr.checks = Checks::Failed(vec!["docker".into()]);
    snap.pr = pr.clone();
    gh.set(snap.clone());
    let t6 = t5 + TimeDelta::minutes(1);
    let r6 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t6)
        .await
        .unwrap();
    assert_eq!(r6.woken, 0);
    assert_eq!(r6.paused, 1);
    assert!(host.take_sent().is_empty());

    let paused_w = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(paused_w.status, PrWatchStatus::Paused);
    assert!(
        paused_w
            .pause_reason
            .as_deref()
            .unwrap()
            .contains("cycle_cap_reached")
    );

    // 4. Resume watch -> resets cycles -> test direct human push takeover!
    let t7 = t6 + TimeDelta::minutes(1);
    pr.checks = Checks::Pending;
    snap.pr = pr.clone();
    gh.set(snap.clone());
    execute_local(
        &home,
        &db,
        Some(&host),
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some(sid.into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: true,
            no_initial_fetch: false,
        },
        t7,
    )
    .await
    .unwrap();

    // Base-branch update merge by web-flow while session is idle must NOT trip human takeover.
    pr.head_oid = "eeee555500000000000000000000000000000005".into();
    snap.pr = pr.clone();
    snap.head_commit = Some(PrHeadCommit {
        oid: pr.head_oid.clone(),
        author_login: Some("web-flow".into()),
        author_name: Some("GitHub".into()),
        message_headline: "Merge branch 'main' into feat/demo".into(),
        is_merge_commit: true,
    });
    gh.set(snap.clone());
    let t8 = t7 + TimeDelta::minutes(1);
    let r8 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t8)
        .await
        .unwrap();
    assert_eq!(r8.paused, 0);
    assert_eq!(
        db.get_pr_watch(pr_url, sid).unwrap().unwrap().status,
        PrWatchStatus::Active
    );

    // Direct human push while session is still idle at runs=4 -> AUTO-PAUSE!
    pr.head_oid = "ffff666600000000000000000000000000000006".into();
    snap.pr = pr.clone();
    snap.head_commit = Some(PrHeadCommit {
        oid: pr.head_oid.clone(),
        author_login: Some("syz51".into()),
        author_name: Some("Yizhe".into()),
        message_headline: "fix: manual takeover commit".into(),
        is_merge_commit: false,
    });
    gh.set(snap.clone());
    let t9 = t8 + TimeDelta::minutes(1);
    let r9 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t9)
        .await
        .unwrap();
    assert_eq!(r9.paused, 1);
    assert_eq!(r9.woken, 0);
    assert!(host.take_sent().is_empty());
    let takeover_w = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(takeover_w.status, PrWatchStatus::Paused);
    assert!(
        takeover_w
            .pause_reason
            .as_deref()
            .unwrap()
            .contains("human_push_takeover")
    );

    // 5. Resume and observe PR Merged -> wakes once and stops watching.
    let t10 = t9 + TimeDelta::minutes(1);
    execute_local(
        &home,
        &db,
        Some(&host),
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some(sid.into()),
            project: None,
            task: None,
            max_cycles: None,
            ignore_bots: Vec::new(),
            resume: true,
            no_initial_fetch: true,
        },
        t10,
    )
    .await
    .unwrap();
    pr.state = PrState::Merged;
    pr.merge_commit = Some("9999888877776666555544443333222211110000".into());
    snap.pr = pr;
    gh.set(snap);
    let t11 = t10 + TimeDelta::minutes(1);
    let r11 = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t11)
        .await
        .unwrap();
    assert_eq!(r11.woken, 1);
    assert_eq!(r11.stopped, 1);
    let sent = host.take_sent();
    assert!(sent[0].1.contains("was merged"));
    assert_eq!(
        db.get_pr_watch(pr_url, sid).unwrap().unwrap().status,
        PrWatchStatus::Stopped
    );

    // Verify Trail Rule file was written with durable records.
    let trail = std::fs::read_to_string(home.state_dir().join(PR_WATCH_TRAIL_FILE)).unwrap();
    assert!(trail.contains("pr_watch_cycle_cap"), "{trail}");
    assert!(trail.contains("pr_watch_human_takeover"), "{trail}");
    assert!(trail.contains("pr_watch_bot_filtered"), "{trail}");
    assert!(trail.contains("pr_watch_woken"), "{trail}");
}

#[tokio::test]
async fn pr_watch_works_against_t3_host_and_server_webhooks_and_device_rpc() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let cfg = Config::default();

    let fake_t3 = Arc::new(FakeT3::default());
    let tid = "t3-thread-77";
    fake_t3.set_thread(tid, idle_t3_thread(Some(2)));
    let t3_host = T3Host::new(Arc::clone(&fake_t3));

    let pr_url = "https://github.com/syz51/agent-board/pull/202";
    let t0 = ts("2026-12-26T02:00:00Z");
    let mut watch = PrWatch::new(
        pr_url,
        tid,
        Some("t3".into()),
        None,
        None,
        3,
        Vec::new(),
        t0,
    )
    .unwrap();
    watch.last_head_oid = Some("aaaa000011112222333344445555666677778888".into());
    watch.last_seen_session_runs = Some(2);
    watch.last_pr_state = Some("open".into());
    db.upsert_pr_watch(&watch).unwrap();

    let gh = FakeGh::default();

    // 1. server webhook: bot issue_comment -> filtered (0 wakes) on zero-gh fast path.
    let bot_hook = json!({
        "event": "issue_comment",
        "payload": {
            "action": "created",
            "issue": {
                "html_url": pr_url,
                "pull_request": { "html_url": pr_url }
            },
            "comment": {
                "id": 9001,
                "user": { "login": "vercel[bot]", "type": "Bot" },
                "body": "Preview deployed",
                "created_at": "2026-12-26T02:01:00Z"
            }
        }
    });
    let r_bot = process_webhook(
        &home,
        &db,
        &cfg,
        &t3_host,
        &gh,
        &bot_hook,
        None,
        t0 + TimeDelta::minutes(1),
    )
    .await
    .unwrap();
    assert_eq!(r_bot.filtered_bots, 1);
    assert_eq!(r_bot.woken, 0);
    assert_eq!(gh.snapshot_calls(), 0);
    assert!(fake_t3.take_sent().is_empty());

    // 2. server webhook: check_suite completed with success -> reconciles through gh.watch_snapshot
    //    + evaluate_snapshot and wakes T3Host via InteractiveHost::wake!
    let mut pr = sample_pr(pr_url, "aaaa000011112222333344445555666677778888");
    pr.checks = Checks::Passed;
    pr.passed_checks = vec!["rust".into(), "web".into()];
    gh.set(PrWatchSnapshot::from_pull_request(pr));
    let ci_hook = json!({
        "event": "check_suite",
        "payload": {
            "action": "completed",
            "repository": { "html_url": "https://github.com/syz51/agent-board" },
            "check_suite": {
                "head_sha": "aaaa000011112222333344445555666677778888",
                "conclusion": "success",
                "app": { "name": "GitHub Actions" },
                "pull_requests": [{ "number": 202 }]
            }
        }
    });
    let r_ci = process_webhook(
        &home,
        &db,
        &cfg,
        &t3_host,
        &gh,
        &ci_hook,
        None,
        t0 + TimeDelta::minutes(2),
    )
    .await
    .unwrap();
    assert_eq!(r_ci.woken, 1);
    assert_eq!(gh.snapshot_calls(), 1);
    let sent = fake_t3.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, tid);
    assert_eq!(sent[0].2, SendMode::Queue);
    assert!(sent[0].1.contains("CI checks passed (rust, web)"));
    assert_eq!(*fake_t3.cache_invalidations.lock().unwrap(), 1);

    // 3. server webhook over device_rpc (`pr.webhook`): PR closed without merging -> wakes & stops!
    let close_call = DeviceRpcCall {
        id: "rpc-1".into(),
        method: "pr.webhook".into(),
        params: json!({
            "event": "pull_request",
            "payload": {
                "action": "closed",
                "pull_request": {
                    "html_url": pr_url,
                    "merged": false
                }
            }
        }),
        timeout_secs: 30,
    };
    let reply = device_rpc::handle_call_with_home(Some(&t3_host), &cfg, &close_call, &home).await;
    assert!(reply.ok, "{reply:?}");
    assert_eq!(reply.result.as_ref().unwrap()["woken"], 1);
    assert_eq!(reply.result.as_ref().unwrap()["stopped"], 1);
    let sent = fake_t3.take_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].1.contains("closed without merging"));
    assert_eq!(
        db.get_pr_watch(pr_url, tid).unwrap().unwrap().status,
        PrWatchStatus::Stopped
    );

    // 4. NoopHost refuses `board pr poll` with actionable `no_interactive_host` error.
    let err = execute_local(
        &home,
        &db,
        Some(&NoopHost),
        &gh,
        &cfg,
        PrCommand::Poll { pr_url: None },
        t0,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "no_interactive_host");
    assert!(err.next.is_some());
}

#[tokio::test]
async fn pr_watch_check_completed_webhook_reconciles_via_evaluate_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let cfg = Config::default();

    let host = MockHost::new(true);
    let sid = "orca-ci-reconcile";
    host.set_session(sid, idle_session(Some(1)));

    let pr_url = "https://github.com/syz51/agent-board/pull/404";
    let sha1 = "1111aaaa00000000000000000000000000000001";
    let t0 = ts("2026-12-26T03:00:00Z");

    let gh = FakeGh::default();
    let mut pr = sample_pr(pr_url, sha1);
    gh.set(PrWatchSnapshot::from_pull_request(pr.clone()));

    execute_local(
        &home,
        &db,
        Some(&host),
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some(sid.into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: false,
            no_initial_fetch: false,
        },
        t0,
    )
    .await
    .unwrap();
    assert_eq!(
        db.get_pr_watch(pr_url, sid)
            .unwrap()
            .unwrap()
            .last_checks_sig
            .as_deref(),
        Some("pending")
    );

    let check_run_hook = |name: &str, conclusion: &str, head_sha: &str| {
        json!({
            "event": "check_run",
            "payload": {
                "action": "completed",
                "repository": { "html_url": "https://github.com/syz51/agent-board" },
                "check_run": {
                    "name": name,
                    "conclusion": conclusion,
                    "head_sha": head_sha,
                    "pull_requests": [{ "number": 404 }]
                }
            }
        })
    };

    // (a) Partial check_run success while sibling PR checks remain pending must NOT wake.
    pr.checks = Checks::Pending;
    gh.set(PrWatchSnapshot::from_pull_request(pr.clone()));
    let t1 = t0 + TimeDelta::seconds(30);
    let r_partial = process_webhook(
        &home,
        &db,
        &cfg,
        &host,
        &gh,
        &check_run_hook("web", "success", sha1),
        None,
        t1,
    )
    .await
    .unwrap();
    assert_eq!(r_partial.checked, 1);
    assert_eq!(r_partial.woken, 0);
    assert_eq!(r_partial.errors, 0);
    assert!(host.take_sent().is_empty());
    let w_partial = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(w_partial.cycle_count, 0);
    assert_eq!(w_partial.wake_count, 0);
    assert_eq!(w_partial.last_checks_sig.as_deref(), Some("pending"));

    // (b) CheckCompleted failure webhook followed by poll_due_watches wakes ONCE and increments
    //     cycle_count by 1 (not 2).
    pr.checks = Checks::Failed(vec!["rust".into()]);
    gh.set(PrWatchSnapshot::from_pull_request(pr.clone()));
    let t2 = t1 + TimeDelta::seconds(30);
    let r_fail = process_webhook(
        &home,
        &db,
        &cfg,
        &host,
        &gh,
        &check_run_hook("rust", "failure", sha1),
        None,
        t2,
    )
    .await
    .unwrap();
    assert_eq!(r_fail.checked, 1);
    assert_eq!(r_fail.woken, 1);
    assert_eq!(r_fail.errors, 0);
    let sent = host.take_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].1.contains("CI checks failed (rust) [cycle 1/3]"));
    let w_after_hook = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(w_after_hook.cycle_count, 1);
    assert_eq!(w_after_hook.wake_count, 1);
    assert_eq!(w_after_hook.last_checks_sig.as_deref(), Some("failed:rust"));

    // Next poller tick sees identical failed:rust signature -> 0 wakes, cycle_count stays 1.
    let t3 = t2 + TimeDelta::minutes(2);
    let r_poll = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t3)
        .await
        .unwrap();
    assert_eq!(r_poll.checked, 1);
    assert_eq!(r_poll.woken, 0);
    assert_eq!(r_poll.paused, 0);
    assert!(host.take_sent().is_empty());
    let w_after_poll = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(w_after_poll.cycle_count, 1);
    assert_eq!(w_after_poll.wake_count, 1);
    assert_eq!(w_after_poll.last_checks_sig.as_deref(), Some("failed:rust"));

    // (c) Agent pushes a new commit; billing-refused check failure webhook consumes 0 cycles and
    //     does not double-wake on the next poll.
    let sha2 = "2222bbbb00000000000000000000000000000002";
    host.set_session(sid, idle_session(Some(2)));
    pr.head_oid = sha2.into();
    pr.checks = Checks::Failed(vec!["rust".into()]);
    pr.billing_refused_checks = vec!["rust".into()];
    gh.set(PrWatchSnapshot::from_pull_request(pr.clone()));

    let t4 = t3 + TimeDelta::seconds(30);
    let r_bill = process_webhook(
        &home,
        &db,
        &cfg,
        &host,
        &gh,
        &check_run_hook("rust", "failure", sha2),
        None,
        t4,
    )
    .await
    .unwrap();
    assert_eq!(r_bill.woken, 1);
    assert_eq!(r_bill.paused, 0);
    let sent = host.take_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].1.contains("billing/budget"));
    assert!(sent[0].1.contains("no fix cycle consumed"));
    let w_bill = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(
        w_bill.cycle_count, 1,
        "billing refusal must consume 0 cycles"
    );
    assert_eq!(w_bill.last_checks_sig.as_deref(), Some("billing:rust"));

    let t5 = t4 + TimeDelta::minutes(2);
    let r_bill_poll = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t5)
        .await
        .unwrap();
    assert_eq!(r_bill_poll.checked, 1);
    assert_eq!(r_bill_poll.woken, 0);
    assert!(host.take_sent().is_empty());
    assert_eq!(
        db.get_pr_watch(pr_url, sid).unwrap().unwrap().cycle_count,
        1
    );

    // (d) gh.watch_snapshot failure during CheckCompleted records a Trail Rule error, leaves
    //     last_checks_sig intact, and leaves next_poll_at due for the poller to recover.
    let failing_gh = FakeGh::default();
    let t6 = t5 + TimeDelta::seconds(10); // earlier than w_bill.next_poll_at (t5 + 60s)
    let r_err = process_webhook(
        &home,
        &db,
        &cfg,
        &host,
        &failing_gh,
        &check_run_hook("rust", "success", sha2),
        None,
        t6,
    )
    .await
    .unwrap();
    assert_eq!(r_err.checked, 1);
    assert_eq!(r_err.woken, 0);
    assert_eq!(r_err.errors, 1);
    assert!(host.take_sent().is_empty());
    let w_err = db.get_pr_watch(pr_url, sid).unwrap().unwrap();
    assert_eq!(w_err.status, PrWatchStatus::Active);
    assert_eq!(
        w_err.last_checks_sig.as_deref(),
        Some("billing:rust"),
        "snapshot error must not corrupt last_checks_sig"
    );
    assert_eq!(w_err.next_poll_at, Some(t6));
    assert_eq!(db.list_due_pr_watches(t6).unwrap().len(), 1);

    let trail = std::fs::read_to_string(home.state_dir().join(PR_WATCH_TRAIL_FILE)).unwrap();
    assert!(trail.contains("pr_watch_webhook_snapshot_error"), "{trail}");

    // Once gh recovers, the immediately-due poll delivers the settled CI pass once.
    pr.checks = Checks::Passed;
    pr.passed_checks = vec!["rust".into(), "web".into()];
    pr.billing_refused_checks.clear();
    gh.set(PrWatchSnapshot::from_pull_request(pr));
    let r_recover = poll_due_watches(&home, &db, &cfg, &host, &gh, None, t6)
        .await
        .unwrap();
    assert_eq!(r_recover.checked, 1);
    assert_eq!(r_recover.woken, 1);
    let sent = host.take_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].1.contains("CI checks passed (rust, web)"));
    assert_eq!(
        db.get_pr_watch(pr_url, sid)
            .unwrap()
            .unwrap()
            .last_checks_sig
            .as_deref(),
        Some("passed:rust,web")
    );
}

#[tokio::test]
async fn quota_reset_watcher_resumes_rate_limited_sessions_on_agy_window_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let device: DeviceName = "mac-air".parse().unwrap();

    let t0 = ts("2026-12-26T05:00:00Z");
    let reset_at = ts("2026-12-26T07:00:00Z");
    let next_reset = ts("2026-12-26T12:00:00Z");

    // 1. Feed full 5h window from `agy usage --json` (remaining_fraction = 0.0 -> 100% used).
    let agy_full = json!({
        "status": "SUCCESS",
        "command": {
            "data": {
                "groups": [{
                    "buckets": [
                        { "id": "gemini-5h", "remaining_fraction": 0.0, "reset_time": reset_at.to_rfc3339() },
                        { "id": "gemini-weekly", "remaining_fraction": 0.6, "reset_time": "2026-12-31T00:00:00Z" }
                    ]
                }]
            }
        }
    })
    .to_string();

    let mut watcher = QuotaResetWatcher::new();
    assert!(
        watcher
            .observe_agy_json(&agy_full, device.clone(), t0)
            .unwrap()
            .is_none()
    );

    let full_usage = Usage {
        five_hour: Some(UsageWindow {
            percent: 100.0,
            resets_at: Some(reset_at),
        }),
        seven_day: Some(UsageWindow {
            percent: 40.0,
            resets_at: Some(ts("2026-12-31T00:00:00Z")),
        }),
        read_at: t0,
        device: device.clone(),
        pace: None,
        reserve_until: None,
        reserve_prev: None,
    };

    // Test against BOTH MockHost (Herder/Orca) and T3Host!
    let mock_host = MockHost::new(true);
    mock_host.set_session("sess-paused-timed", idle_session(Some(2)));
    mock_host.set_session("sess-paused-notime", idle_session(Some(1)));
    mock_host.set_session(
        "sess-busy",
        SessionInfo {
            busy: true,
            ..idle_session(Some(1))
        },
    );
    mock_host.set_session(
        "sess-archived",
        SessionInfo {
            archived: true,
            ..idle_session(Some(1))
        },
    );

    let agents = vec![
        make_agent(
            "herder:sess-paused-timed",
            "mac-air",
            AgentState::Paused,
            Runtime::Antigravity,
            Some(reset_at),
            t0,
        ),
        make_agent(
            "herder:sess-paused-notime",
            "mac-air",
            AgentState::Paused,
            Runtime::Antigravity,
            None,
            t0,
        ),
        make_agent(
            "herder:sess-busy",
            "mac-air",
            AgentState::Paused,
            Runtime::Antigravity,
            Some(reset_at),
            t0,
        ),
        make_agent(
            "herder:sess-archived",
            "mac-air",
            AgentState::Paused,
            Runtime::Antigravity,
            Some(reset_at),
            t0,
        ),
        make_agent(
            "herder:sess-other-mac",
            "mac-pro",
            AgentState::Paused,
            Runtime::Antigravity,
            Some(reset_at),
            t0,
        ),
    ];

    // While quota is still 100% full at t0 + 1h, nobody is resumed.
    let (r_before, res_before) = auto_resume_limited_sessions(
        &home,
        &db,
        &mock_host,
        &device,
        &agents,
        Some(&full_usage),
        None,
        |_| false,
        t0 + TimeDelta::hours(1),
    )
    .await
    .unwrap();
    assert_eq!(r_before.resumed, 0);
    assert!(res_before.is_empty());

    // 2. Window refreshes at t_after = reset_at + 1m (remaining_fraction = 0.99 -> 1% used).
    let t_after = reset_at + TimeDelta::minutes(1);
    let agy_refreshed = json!({
        "five_hour": { "remaining_fraction": 0.99, "reset_time": next_reset.to_rfc3339() },
        "seven_day": { "remaining_fraction": 0.60, "reset_time": "2026-12-31T00:00:00Z" }
    })
    .to_string();
    let refresh_event = watcher
        .observe_agy_json(&agy_refreshed, device.clone(), t_after)
        .unwrap()
        .expect("should detect 5h quota window refresh");
    assert_eq!(refresh_event.window, "5h");

    let refreshed_usage = Usage {
        five_hour: Some(UsageWindow {
            percent: 1.0,
            resets_at: Some(next_reset),
        }),
        seven_day: Some(UsageWindow {
            percent: 40.0,
            resets_at: Some(ts("2026-12-31T00:00:00Z")),
        }),
        read_at: t_after,
        device: device.clone(),
        pace: None,
        reserve_until: None,
        reserve_prev: None,
    };

    let (r_after, res_after) = auto_resume_limited_sessions(
        &home,
        &db,
        &mock_host,
        &device,
        &agents,
        Some(&refreshed_usage),
        Some(&refresh_event),
        |_| false,
        t_after,
    )
    .await
    .unwrap();
    assert_eq!(r_after.resumed, 2);
    assert_eq!(r_after.skipped_busy, 1);
    assert_eq!(r_after.skipped_gone, 1);
    assert_eq!(res_after.len(), 2);

    let sent = mock_host.take_sent();
    assert_eq!(sent.len(), 2);
    for (_, msg, mode) in &sent {
        assert_eq!(*mode, SendMode::Queue);
        assert!(
            t3::is_notification_prompt(msg),
            "resume message should match rate-limit notification classifier: {msg}"
        );
        assert!(msg.contains("5h quota window refreshed"));
    }

    // 3. Re-running on the next tick does NOT double-wake (deduped via daemon.db).
    let (r_dedup, _) = auto_resume_limited_sessions(
        &home,
        &db,
        &mock_host,
        &device,
        &agents,
        Some(&refreshed_usage),
        Some(&refresh_event),
        |_| false,
        t_after + TimeDelta::minutes(1),
    )
    .await
    .unwrap();
    assert_eq!(r_dedup.resumed, 0);
    assert_eq!(r_dedup.skipped_already_resumed, 2);
    assert!(mock_host.take_sent().is_empty());

    // 4. Same quota-reset flow works identically against T3Host!
    let fake_t3 = Arc::new(FakeT3::default());
    fake_t3.set_thread("t3-limited-1", idle_t3_thread(Some(3)));
    let t3_host = T3Host::new(Arc::clone(&fake_t3));
    let t3_agents = vec![make_agent(
        "t3:t3-limited-1",
        "mac-air",
        AgentState::Ended,
        Runtime::Antigravity,
        Some(reset_at),
        t0,
    )];
    let (r_t3, _) = auto_resume_limited_sessions(
        &home,
        &db,
        &t3_host,
        &device,
        &t3_agents,
        Some(&refreshed_usage),
        Some(&refresh_event),
        |_| false,
        t_after,
    )
    .await
    .unwrap();
    assert_eq!(r_t3.resumed, 1);
    assert_eq!(fake_t3.take_sent().len(), 1);

    let trail = std::fs::read_to_string(home.state_dir().join(QUOTA_RESUME_TRAIL_FILE)).unwrap();
    assert!(trail.contains("quota_auto_resumed"), "{trail}");
}

#[tokio::test]
async fn daemon_reconcile_runs_pr_watch_and_quota_auto_resume_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let dev_name: DeviceName = "mac-test".parse().unwrap();
    let token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let srv_db = Db::open(&db_path).unwrap();
    let server_cfg = ServerConfig::new(&db_path);
    let clock = Arc::new(ManualClock::new(ts("2026-12-26T08:00:00Z")));
    let state = AppState::new(srv_db, &server_cfg, clock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(dev_name.clone()),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let client = board::client::Client::new(&format!("http://{addr}"), token, None, None).unwrap();

    // Register a paused interactive agent on MockHost whose paused_until has elapsed.
    let agent_id: AgentId = "herder:orca-resumed-1".parse().unwrap();
    let t_start = ts("2026-12-26T08:00:00Z");
    let reset_time = ts("2026-12-26T08:30:00Z");
    client
        .with_agent(Some(agent_id.clone()))
        .register(&RegisterAgent {
            id: agent_id.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("Rate limited Orca session".into()),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    client
        .with_agent(Some(agent_id.clone()))
        .set_state(
            &agent_id,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_time),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let mock_host = Arc::new(MockHost::new(true));
    mock_host.set_session("orca-resumed-1", idle_session(Some(1)));
    mock_host.set_session("orca-pr-1", idle_session(Some(2)));

    // Seed an active PR watch in the daemon's LocalDb whose CI just passed.
    let pr_url = "https://github.com/syz51/agent-board/pull/303";
    let local_db = LocalDb::open_for_home(&home).unwrap();
    let mut pr_watch = PrWatch::new(
        pr_url,
        "orca-pr-1",
        Some("orca".into()),
        None,
        None,
        3,
        Vec::new(),
        t_start,
    )
    .unwrap();
    pr_watch.last_pr_state = Some("open".into());
    pr_watch.last_checks_sig = Some("pending".into());
    pr_watch.last_head_oid = Some("1234567890abcdef1234567890abcdef12345678".into());
    pr_watch.last_seen_session_runs = Some(2);
    local_db.upsert_pr_watch(&pr_watch).unwrap();

    let gh = FakeGh::default();
    let mut pr = sample_pr(pr_url, "1234567890abcdef1234567890abcdef12345678");
    pr.checks = Checks::Passed;
    pr.passed_checks = vec!["rust".into(), "web".into()];
    gh.set(PrWatchSnapshot::from_pull_request(pr));

    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        client: client.clone(),
        device: dev_name,
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new_with_interactive_host(
        ctx,
        Some(Arc::clone(&mock_host) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_gh(gh);

    let t_after = reset_time + TimeDelta::minutes(5);
    clock.set(t_after);
    daemon.reconcile(t_after).await.unwrap();

    let sent = mock_host.take_sent();
    assert_eq!(
        sent.len(),
        2,
        "expected both quota auto-resume and PR CI pass wakes: {sent:?}"
    );
    assert!(
        sent.iter()
            .any(|(sid, msg, _)| sid == "orca-resumed-1" && msg.contains("rate limit"))
    );
    assert!(
        sent.iter()
            .any(|(sid, msg, _)| sid == "orca-pr-1" && msg.contains("CI checks passed (rust, web)"))
    );

    // Server agent state should have transitioned Paused -> Idle with paused_until cleared.
    let info = client.agent_info(&agent_id).await.unwrap();
    assert_eq!(info.state, AgentState::Idle);
    assert_eq!(info.paused_until, None);

    server.abort();
}

#[test]
fn board_pr_cli_binary_watch_list_unwatch_and_structured_json_errors() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("config.toml"), "device = \"cli-dev\"\n").unwrap();

    let bin = env!("CARGO_BIN_EXE_board");
    let run_pr = |args: &[&str]| {
        std::process::Command::new(bin)
            .env("BOARD_HOME", &home)
            .args(args)
            .output()
            .unwrap()
    };

    // 1. Register PR watch via CLI with --no-initial-fetch --json.
    let out = run_pr(&[
        "pr",
        "watch",
        "https://github.com/syz51/agent-board/pull/555",
        "--session",
        "orca-cli-1",
        "--max-cycles",
        "3",
        "--no-initial-fetch",
        "--json",
    ]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let watched: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        watched["pr_url"],
        "https://github.com/syz51/agent-board/pull/555"
    );
    assert_eq!(watched["session_id"], "orca-cli-1");
    assert_eq!(watched["status"], "active");

    // 2. List active watches via CLI.
    let out = run_pr(&["pr", "list", "--json"]);
    assert!(out.status.success());
    let listed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 1);

    // 3. Unwatch via CLI.
    let out = run_pr(&[
        "pr",
        "unwatch",
        "https://github.com/syz51/agent-board/pull/555",
        "--session",
        "orca-cli-1",
        "--json",
    ]);
    assert!(out.status.success());
    let unwatched: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(unwatched["stopped"], 1);

    // 4. Invalid PR URL produces structured { error: { code, message, next } } JSON error.
    let bad = run_pr(&["pr", "watch", "not-a-url", "--session", "s1", "--json"]);
    assert!(!bad.status.success());
    let err_j: serde_json::Value = serde_json::from_slice(&bad.stdout).unwrap();
    assert_eq!(err_j["error"]["code"], "invalid");
    assert!(err_j["error"]["next"].as_str().is_some());
}

#[test]
fn quota_reset_watcher_retains_refresh_event_until_cleared_or_next_full_spell() {
    let device: DeviceName = "mac-air".parse().unwrap();
    let t0 = ts("2026-12-26T05:00:00Z");
    let reset1 = ts("2026-12-26T07:00:00Z");
    let reset2 = ts("2026-12-26T12:00:00Z");
    let reset3 = ts("2026-12-26T17:00:00Z");

    let make_usage = |pct: f64, resets_at: Timestamp, read_at: Timestamp| Usage {
        five_hour: Some(UsageWindow {
            percent: pct,
            resets_at: Some(resets_at),
        }),
        seven_day: Some(UsageWindow {
            percent: 40.0,
            resets_at: Some(ts("2026-12-31T00:00:00Z")),
        }),
        read_at,
        device: device.clone(),
        pace: None,
        reserve_until: None,
        reserve_prev: None,
    };

    let mut watcher = QuotaResetWatcher::new();

    // Initial 100%-full spell emits nothing.
    let full1 = make_usage(100.0, reset1, t0);
    assert!(watcher.observe(Some(&full1), t0).is_none());
    assert!(watcher.latest_refresh().is_none());

    // First post-reset reading emits and retains the refresh event.
    let t_refresh1 = reset1 + TimeDelta::minutes(1);
    let post1 = make_usage(2.0, reset2, t_refresh1);
    let ev1 = watcher
        .observe(Some(&post1), t_refresh1)
        .expect("should emit refresh event on window reset");
    assert_eq!(ev1.window, "5h");
    assert_eq!(ev1.reset_at, reset1);
    assert_eq!(watcher.latest_refresh(), Some(&ev1));

    // Subsequent non-full tick retains the exact same refresh event so failed wakes can retry.
    let t_tick2 = t_refresh1 + TimeDelta::minutes(1);
    let post1_later = make_usage(5.0, reset2, t_tick2);
    let retained = watcher
        .observe(Some(&post1_later), t_tick2)
        .expect("refresh event must remain retained on subsequent non-full ticks");
    assert_eq!(retained, ev1);

    // Explicit clear_refresh drops the retained event.
    watcher.clear_refresh();
    assert!(watcher.latest_refresh().is_none());
    assert!(
        watcher
            .observe(Some(&post1_later), t_tick2 + TimeDelta::seconds(30))
            .is_none()
    );

    // Entering a new 100%-full spell and then refreshing produces a new event, which is then
    // superseded and cleared when another 100%-full spell arrives.
    let t_full2 = ts("2026-12-26T09:00:00Z");
    let full2 = make_usage(100.0, reset2, t_full2);
    assert!(watcher.observe(Some(&full2), t_full2).is_none());

    let t_refresh2 = reset2 + TimeDelta::minutes(1);
    let post2 = make_usage(1.0, reset3, t_refresh2);
    let ev2 = watcher
        .observe(Some(&post2), t_refresh2)
        .expect("should emit second refresh event");
    assert_eq!(ev2.reset_at, reset2);
    assert_eq!(watcher.latest_refresh(), Some(&ev2));

    let t_full3 = ts("2026-12-26T14:00:00Z");
    let full3 = make_usage(100.0, reset3, t_full3);
    assert!(
        watcher.observe(Some(&full3), t_full3).is_none(),
        "new 100%-full spell must clear retained refresh event"
    );
    assert!(watcher.latest_refresh().is_none());
}

#[tokio::test]
async fn daemon_quota_auto_resume_resumes_ended_rate_limited_after_restart_and_clock_skew() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let dev_name: DeviceName = "mac-test".parse().unwrap();
    let token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let srv_db = Db::open(&db_path).unwrap();
    let server_cfg = ServerConfig::new(&db_path);
    let t_start = ts("2026-12-26T08:00:00Z");
    let reset_time = ts("2026-12-26T08:30:00Z");
    let clock = Arc::new(ManualClock::new(t_start));
    let state = AppState::new(srv_db, &server_cfg, clock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(dev_name.clone()),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let client = board::client::Client::new(&format!("http://{addr}"), token, None, None).unwrap();

    // 1. Register an interactive session, pause it on quota, then mark it Ended (simulating
    //    T3 closing the idle session after 30 minutes while board-server preserves paused_until).
    let limited_ended: AgentId = "herder:ended-limited-1".parse().unwrap();
    let plain_ended: AgentId = "herder:ended-plain-1".parse().unwrap();
    for (id, title) in [
        (&limited_ended, "Rate-limited ended session"),
        (&plain_ended, "Ordinary ended session"),
    ] {
        client
            .with_agent(Some(id.clone()))
            .register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev_name.clone(),
                role: AgentRole::Worker,
                title: Some(title.into()),
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,
                parent_agent: None,
                wakeable: Some(true),
            })
            .await
            .unwrap();
    }
    client
        .with_agent(Some(limited_ended.clone()))
        .set_state(
            &limited_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_time),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    let ended_info = client
        .with_agent(Some(limited_ended.clone()))
        .set_state(
            &limited_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(ended_info.state, AgentState::Ended);
    assert_eq!(ended_info.paused_until, Some(reset_time));

    client
        .with_agent(Some(plain_ended.clone()))
        .set_state(
            &plain_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let mock_host = Arc::new(MockHost::new(true));
    mock_host.set_session("ended-limited-1", idle_session(Some(1)));
    mock_host.set_session("ended-plain-1", idle_session(Some(1)));

    let make_daemon = || {
        let ctx = Ctx {
            home: home.clone(),
            config: cfg.clone(),
            client: client.clone(),
            device: dev_name.clone(),
            repo: board::identity::RepoInfo::default(),
            known: None,
        };
        Daemon::new_with_interactive_host(
            ctx,
            Some(Arc::clone(&mock_host) as Arc<dyn InteractiveHost>),
            None,
        )
        .with_gh(FakeGh::default())
    };

    // 2. Clock skew / early tick: 10s before paused_until, even with non-full quota, nothing
    //    is resumed yet.
    let t_early = reset_time - TimeDelta::seconds(10);
    clock.set(t_early);
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 1.0,
                resets_at: Some(reset_time + TimeDelta::hours(5)),
            }),
            seven_day: Some(UsageWindow {
                percent: 25.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_early,
        })
        .await
        .unwrap();
    let mut daemon_before_restart = make_daemon();
    daemon_before_restart.reconcile(t_early).await.unwrap();
    assert!(
        mock_host.take_sent().is_empty(),
        "must not wake before paused_until elapses"
    );

    // 3. Simulate daemon restart after reset_time: fresh Daemon has QuotaResetWatcher.last == None
    //    (so refresh_event is None), yet the Ended session with paused_until <= now MUST resume.
    let t_after = reset_time + TimeDelta::minutes(1);
    clock.set(t_after);
    let mut daemon_after_restart = make_daemon();
    daemon_after_restart.reconcile(t_after).await.unwrap();

    let sent = mock_host.take_sent();
    assert_eq!(sent.len(), 1, "expected exactly 1 wake: {sent:?}");
    assert_eq!(sent[0].0, "ended-limited-1");
    assert!(sent[0].1.contains("rate limit"), "{}", sent[0].1);

    let limited_now = client.agent_info(&limited_ended).await.unwrap();
    assert_eq!(limited_now.state, AgentState::Idle);
    assert_eq!(limited_now.paused_until, None);

    let plain_now = client.agent_info(&plain_ended).await.unwrap();
    assert_eq!(plain_now.state, AgentState::Ended);
    assert_eq!(plain_now.paused_until, None);

    // 4. Subsequent tick must NOT duplicate-wake the already-resumed session.
    let t_next = t_after + TimeDelta::minutes(1);
    clock.set(t_next);
    daemon_after_restart.reconcile(t_next).await.unwrap();
    assert!(mock_host.take_sent().is_empty());

    server.abort();
}

#[tokio::test]
async fn daemon_quota_auto_resume_retries_paused_and_ended_sessions_after_transient_wake_error() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let dev_name: DeviceName = "mac-test".parse().unwrap();
    let token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let srv_db = Db::open(&db_path).unwrap();
    let server_cfg = ServerConfig::new(&db_path);
    let t_full = ts("2026-12-26T08:00:00Z");
    let reset_time = ts("2026-12-26T08:30:00Z");
    let next_reset = ts("2026-12-26T13:30:00Z");
    let clock = Arc::new(ManualClock::new(t_full));
    let state = AppState::new(srv_db, &server_cfg, clock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(dev_name.clone()),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let client = board::client::Client::new(&format!("http://{addr}"), token, None, None).unwrap();

    // Register:
    // - `paused_notime`: Paused with paused_until=None (requires QuotaRefreshEvent).
    // - `ended_timed`: Paused with paused_until=reset_time, then Ended (preserves paused_until).
    let paused_notime: AgentId = "herder:paused-notime-retry".parse().unwrap();
    let ended_timed: AgentId = "herder:ended-timed-retry".parse().unwrap();
    for id in [&paused_notime, &ended_timed] {
        client
            .with_agent(Some(id.clone()))
            .register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev_name.clone(),
                role: AgentRole::Worker,
                title: Some("Retry test session".into()),
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,
                parent_agent: None,
                wakeable: Some(true),
            })
            .await
            .unwrap();
    }
    client
        .with_agent(Some(paused_notime.clone()))
        .set_state(
            &paused_notime,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    client
        .with_agent(Some(ended_timed.clone()))
        .set_state(
            &ended_timed,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_time),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    client
        .with_agent(Some(ended_timed.clone()))
        .set_state(
            &ended_timed,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let mock_host = Arc::new(MockHost::new(true));
    mock_host.set_session("paused-notime-retry", idle_session(Some(1)));
    mock_host.set_session("ended-timed-retry", idle_session(Some(1)));

    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        client: client.clone(),
        device: dev_name.clone(),
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new_with_interactive_host(
        ctx,
        Some(Arc::clone(&mock_host) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_gh(FakeGh::default());

    // 1. Report 100%-full quota and reconcile so QuotaResetWatcher observes the full spell.
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 100.0,
                resets_at: Some(reset_time),
            }),
            seven_day: Some(UsageWindow {
                percent: 40.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_full,
        })
        .await
        .unwrap();
    daemon.reconcile(t_full).await.unwrap();
    assert!(mock_host.take_sent().is_empty());

    // 2. Quota resets, but InteractiveHost::wake fails transiently on the refresh tick.
    let t_refresh = reset_time + TimeDelta::minutes(1);
    clock.set(t_refresh);
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 1.0,
                resets_at: Some(next_reset),
            }),
            seven_day: Some(UsageWindow {
                percent: 40.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_refresh,
        })
        .await
        .unwrap();
    *mock_host.fail_send.lock().unwrap() = true;
    daemon.reconcile(t_refresh).await.unwrap();
    assert!(mock_host.take_sent().is_empty());

    // 3. On the next tick, wake recovers. Because QuotaResetWatcher retains the latest
    //    QuotaRefreshEvent and check_quota_auto_resume still queries state=ended&has_paused_until=true,
    //    BOTH sessions retry and succeed.
    *mock_host.fail_send.lock().unwrap() = false;
    let t_retry = t_refresh + TimeDelta::minutes(1);
    clock.set(t_retry);
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 3.0,
                resets_at: Some(next_reset),
            }),
            seven_day: Some(UsageWindow {
                percent: 40.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_retry,
        })
        .await
        .unwrap();
    daemon.reconcile(t_retry).await.unwrap();

    let mut woken_ids: Vec<String> = mock_host
        .take_sent()
        .into_iter()
        .map(|(sid, _, _)| sid)
        .collect();
    woken_ids.sort();
    assert_eq!(woken_ids, ["ended-timed-retry", "paused-notime-retry"]);

    assert_eq!(
        client.agent_info(&paused_notime).await.unwrap().state,
        AgentState::Idle
    );
    let ended_after = client.agent_info(&ended_timed).await.unwrap();
    assert_eq!(ended_after.state, AgentState::Idle);
    assert_eq!(ended_after.paused_until, None);

    // 4. Register a brand-new Paused(paused_until=None) session AFTER the refresh; neither the
    //    already-resumed sessions nor the newly paused session should be woken on the next tick.
    let t_after_post = t_retry + TimeDelta::minutes(1);
    clock.set(t_after_post);
    let paused_later: AgentId = "herder:paused-after-reset".parse().unwrap();
    client
        .with_agent(Some(paused_later.clone()))
        .register(&RegisterAgent {
            id: paused_later.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name,
            role: AgentRole::Worker,
            title: Some("Paused for user after reset".into()),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    client
        .with_agent(Some(paused_later.clone()))
        .set_state(
            &paused_later,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    mock_host.set_session("paused-after-reset", idle_session(Some(1)));

    let t_final = t_after_post + TimeDelta::minutes(1);
    clock.set(t_final);
    daemon.reconcile(t_final).await.unwrap();
    assert!(
        mock_host.take_sent().is_empty(),
        "must not duplicate-wake resumed sessions or wake sessions paused after reset"
    );

    let trail = std::fs::read_to_string(home.state_dir().join(QUOTA_RESUME_TRAIL_FILE)).unwrap();
    assert!(trail.contains("quota_resume_wake_failed"), "{trail}");
    assert!(trail.contains("quota_auto_resumed"), "{trail}");

    server.abort();
}

#[tokio::test]
async fn daemon_poll_pr_watches_routes_secondary_host_and_skips_none_and_unmatched() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let dev_name: DeviceName = "dual-host-mac".parse().unwrap();
    let cfg = Config {
        device: Some(dev_name.clone()),
        ..Config::default()
    };

    let t0 = ts("2026-12-26T10:00:00Z");
    let sha = "abcdef0123456789abcdef0123456789abcdef01";

    let seed_watch = |db: &LocalDb, pr_url: &str, sid: &str, host_kind: Option<&str>| {
        let mut w = PrWatch::new(
            pr_url,
            sid,
            host_kind.map(str::to_owned),
            None,
            None,
            3,
            Vec::new(),
            t0,
        )
        .unwrap();
        w.last_pr_state = Some("open".into());
        w.last_checks_sig = Some("pending".into());
        w.last_head_oid = Some(sha.into());
        w.last_seen_session_runs = Some(1);
        db.upsert_pr_watch(&w).unwrap();
    };

    // 1. Primary = Orca (MockHost), Extra = [NoopHost ("none"), T3Host ("t3")].
    let orca = Arc::new(MockHost::new(true));
    let fake_t3 = Arc::new(FakeT3::default());
    let t3 = Arc::new(T3Host::new(Arc::clone(&fake_t3)));

    orca.set_session("orca-pri-1", idle_session(Some(1)));
    orca.set_session("legacy-pri-1", idle_session(Some(1)));
    fake_t3.set_thread("t3-sec-1", idle_t3_thread(Some(1)));
    fake_t3.set_thread("t3-prefixed-2", idle_t3_thread(Some(1)));

    let pr_t3_kind = "https://github.com/syz51/agent-board/pull/901";
    let pr_t3_prefix = "https://github.com/syz51/agent-board/pull/902";
    let pr_orca_pri = "https://github.com/syz51/agent-board/pull/903";
    let pr_legacy = "https://github.com/syz51/agent-board/pull/904";
    let pr_none = "https://github.com/syz51/agent-board/pull/905";
    let pr_unattached = "https://github.com/syz51/agent-board/pull/906";

    seed_watch(&db, pr_t3_kind, "t3-sec-1", Some("t3"));
    seed_watch(&db, pr_t3_prefix, "t3:t3-prefixed-2", None);
    seed_watch(&db, pr_orca_pri, "orca-pri-1", Some("orca"));
    seed_watch(&db, pr_legacy, "legacy-pri-1", None);
    seed_watch(&db, pr_none, "noop-sess", Some("none"));
    seed_watch(&db, pr_unattached, "herdr-sess", Some("herdr"));

    let gh = FakeGh::default();
    for url in [
        pr_t3_kind,
        pr_t3_prefix,
        pr_orca_pri,
        pr_legacy,
        pr_none,
        pr_unattached,
    ] {
        let mut pr = sample_pr(url, sha);
        pr.checks = Checks::Passed;
        pr.passed_checks = vec!["rust".into()];
        gh.set(PrWatchSnapshot::from_pull_request(pr));
    }

    let dummy_client =
        board::client::Client::new("http://127.0.0.1:9", "tok".into(), None, None).unwrap();
    let ctx = Ctx {
        home: home.clone(),
        config: cfg.clone(),
        client: dummy_client.clone(),
        device: dev_name.clone(),
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new_with_interactive_host(
        ctx,
        Some(Arc::clone(&orca) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![
        Arc::new(NoopHost) as Arc<dyn InteractiveHost>,
        Arc::clone(&t3) as Arc<dyn InteractiveHost>,
    ])
    .with_gh(gh);

    let report = daemon
        .poll_pr_watches(t0 + TimeDelta::minutes(1))
        .await
        .unwrap();
    assert_eq!(report.checked, 6);
    assert_eq!(report.woken, 4);
    assert_eq!(report.errors, 0);

    // Secondary T3Host received ONLY the two T3 watches (raw + stripped native from t3:<id>).
    let mut t3_woken: Vec<String> = fake_t3
        .take_sent()
        .into_iter()
        .map(|(sid, _, _)| sid)
        .collect();
    t3_woken.sort();
    assert_eq!(t3_woken, ["t3-prefixed-2", "t3-sec-1"]);
    assert_eq!(
        db.get_pr_watch(pr_t3_kind, "t3-sec-1")
            .unwrap()
            .unwrap()
            .host_kind
            .as_deref(),
        Some("t3")
    );
    assert_eq!(
        db.get_pr_watch(pr_t3_prefix, "t3:t3-prefixed-2")
            .unwrap()
            .unwrap()
            .host_kind
            .as_deref(),
        Some("t3")
    );

    // Primary Orca received ONLY the Orca watch + legacy unset watch (never T3, none, or herdr).
    let mut orca_woken: Vec<String> = orca
        .take_sent()
        .into_iter()
        .map(|(sid, _, _)| sid)
        .collect();
    orca_woken.sort();
    assert_eq!(orca_woken, ["legacy-pri-1", "orca-pri-1"]);

    // Unmatched watches ("none" and unattached "herdr") preserved watermarks & recorded trail.
    let w_none = db.get_pr_watch(pr_none, "noop-sess").unwrap().unwrap();
    assert_eq!(w_none.last_checks_sig.as_deref(), Some("pending"));
    assert_eq!(w_none.wake_count, 0);
    let w_herdr = db
        .get_pr_watch(pr_unattached, "herdr-sess")
        .unwrap()
        .unwrap();
    assert_eq!(w_herdr.last_checks_sig.as_deref(), Some("pending"));
    assert_eq!(w_herdr.wake_count, 0);
    let trail = std::fs::read_to_string(home.state_dir().join(PR_WATCH_TRAIL_FILE)).unwrap();
    assert!(trail.contains("pr_watch_host_unmatched"), "{trail}");

    // 2. Reversed topology: Primary = T3Host, Extra = [Orca (MockHost)].
    let pr_orca_sec = "https://github.com/syz51/agent-board/pull/907";
    orca.set_session("orca-sec-1", idle_session(Some(1)));
    seed_watch(&db, pr_orca_sec, "orca-sec-1", Some("orca"));
    let gh2 = FakeGh::default();
    let mut pr2 = sample_pr(pr_orca_sec, sha);
    pr2.checks = Checks::Passed;
    pr2.passed_checks = vec!["web".into()];
    gh2.set(PrWatchSnapshot::from_pull_request(pr2));

    let ctx2 = Ctx {
        home: home.clone(),
        config: cfg.clone(),
        client: dummy_client.clone(),
        device: dev_name.clone(),
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon_t3_pri = Daemon::new_with_interactive_host(
        ctx2,
        Some(Arc::clone(&t3) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::clone(&orca) as Arc<dyn InteractiveHost>])
    .with_gh(gh2);

    let report2 = daemon_t3_pri
        .poll_pr_watches(t0 + TimeDelta::minutes(1))
        .await
        .unwrap();
    assert_eq!(report2.woken, 1);
    assert!(fake_t3.take_sent().is_empty());
    let orca_sent = orca.take_sent();
    assert_eq!(orca_sent.len(), 1);
    assert_eq!(orca_sent[0].0, "orca-sec-1");

    // 3. Primary = NoopHost ("none"), Extra = [T3Host]: explicit T3 wakes T3Host, legacy does NOT.
    let dir3 = tempfile::tempdir().unwrap();
    let home3 = Home::at(dir3.path().to_path_buf());
    let db3 = LocalDb::open_for_home(&home3).unwrap();
    let pr_t3_only = "https://github.com/syz51/agent-board/pull/908";
    let pr_legacy_noop = "https://github.com/syz51/agent-board/pull/909";
    seed_watch(&db3, pr_t3_only, "t3-sec-1", Some("t3"));
    seed_watch(&db3, pr_legacy_noop, "legacy-no-primary", None);
    let gh3 = FakeGh::default();
    for url in [pr_t3_only, pr_legacy_noop] {
        let mut pr = sample_pr(url, sha);
        pr.checks = Checks::Passed;
        pr.passed_checks = vec!["rust".into()];
        gh3.set(PrWatchSnapshot::from_pull_request(pr));
    }
    let ctx3 = Ctx {
        home: home3.clone(),
        config: cfg,
        client: dummy_client,
        device: dev_name,
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon_noop_pri = Daemon::new_with_interactive_host(
        ctx3,
        Some(Arc::new(NoopHost) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::clone(&t3) as Arc<dyn InteractiveHost>])
    .with_gh(gh3);

    let report3 = daemon_noop_pri
        .poll_pr_watches(t0 + TimeDelta::minutes(1))
        .await
        .unwrap();
    assert_eq!(report3.checked, 2);
    assert_eq!(report3.woken, 1);
    let t3_sent3 = fake_t3.take_sent();
    assert_eq!(t3_sent3.len(), 1);
    assert_eq!(t3_sent3[0].0, "t3-sec-1");
    assert_eq!(
        db3.get_pr_watch(pr_legacy_noop, "legacy-no-primary")
            .unwrap()
            .unwrap()
            .wake_count,
        0
    );
}

#[tokio::test]
async fn pr_watch_webhook_and_device_rpc_route_to_matching_attached_host() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().to_path_buf());
    let db = LocalDb::open_for_home(&home).unwrap();
    let cfg = Config::default();

    let orca = MockHost::new(true);
    let fake_t3 = Arc::new(FakeT3::default());
    let t3 = T3Host::new(Arc::clone(&fake_t3));
    orca.set_session("orca-hook-1", idle_session(Some(3)));
    fake_t3.set_thread("t3-hook-1", idle_t3_thread(Some(7)));

    let pr_url = "https://github.com/syz51/agent-board/pull/910";
    let sha = "1234567890abcdef1234567890abcdef12345678";
    let t0 = ts("2026-12-26T11:00:00Z");

    let gh = FakeGh::default();
    gh.set(PrWatchSnapshot::from_pull_request(sample_pr(pr_url, sha)));

    let extras: [&dyn InteractiveHost; 2] = [&NoopHost, &t3];
    let hosts = PrWatchHosts::new(Some(&orca), &extras);

    // 1. Register a secondary-host T3 watch via `t3:<id>` when Orca is primary:
    //    must strip prefix, stamp host_kind = "t3", and seed baseline runs from T3Host (7).
    execute_local_with_hosts(
        &home,
        &db,
        hosts,
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some("t3:t3-hook-1".into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: false,
            no_initial_fetch: false,
        },
        t0,
    )
    .await
    .unwrap();
    let reg_t3 = db.get_pr_watch(pr_url, "t3-hook-1").unwrap().unwrap();
    assert_eq!(reg_t3.host_kind.as_deref(), Some("t3"));
    assert_eq!(reg_t3.last_seen_session_runs, Some(7));

    // Resuming with bare session id must preserve existing secondary host_kind = "t3"
    // rather than clobbering it with primary "orca".
    execute_local_with_hosts(
        &home,
        &db,
        hosts,
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some("t3-hook-1".into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: true,
            no_initial_fetch: true,
        },
        t0,
    )
    .await
    .unwrap();
    assert_eq!(
        db.get_pr_watch(pr_url, "t3-hook-1")
            .unwrap()
            .unwrap()
            .host_kind
            .as_deref(),
        Some("t3")
    );

    // Also register a primary Orca watch + an unattached herdr watch on the same PR.
    execute_local_with_hosts(
        &home,
        &db,
        hosts,
        &gh,
        &cfg,
        PrCommand::Watch {
            pr_url: pr_url.into(),
            session: Some("orca-hook-1".into()),
            project: None,
            task: None,
            max_cycles: Some(3),
            ignore_bots: Vec::new(),
            resume: false,
            no_initial_fetch: false,
        },
        t0,
    )
    .await
    .unwrap();
    let mut w_herdr = PrWatch::new(
        pr_url,
        "herdr-hook-1",
        Some("herdr".into()),
        None,
        None,
        3,
        Vec::new(),
        t0,
    )
    .unwrap();
    w_herdr.last_pr_state = Some("open".into());
    db.upsert_pr_watch(&w_herdr).unwrap();

    // 2. Direct `process_webhook_with_hosts` for a human review comment wakes each watch on its own host.
    let comment_hook = json!({
        "event": "issue_comment",
        "payload": {
            "action": "created",
            "issue": {
                "html_url": pr_url,
                "pull_request": { "html_url": pr_url }
            },
            "comment": {
                "id": 4242,
                "user": { "login": "alice", "type": "User" },
                "body": "Please add a dual-host test.",
                "created_at": "2026-12-26T11:01:00Z"
            }
        }
    });
    let report = process_webhook_with_hosts(
        &home,
        &db,
        &cfg,
        hosts,
        &gh,
        &comment_hook,
        None,
        t0 + TimeDelta::minutes(1),
    )
    .await
    .unwrap();
    assert_eq!(report.checked, 3);
    assert_eq!(report.woken, 2);
    assert_eq!(report.errors, 0);

    let t3_sent = fake_t3.take_sent();
    assert_eq!(t3_sent.len(), 1);
    assert_eq!(t3_sent[0].0, "t3-hook-1");
    assert!(t3_sent[0].1.contains("alice"));

    let orca_sent = orca.take_sent();
    assert_eq!(orca_sent.len(), 1);
    assert_eq!(orca_sent[0].0, "orca-hook-1");
    assert!(orca_sent[0].1.contains("alice"));

    // 3. `device_rpc` `pr.webhook` (PR merged) routes to BOTH primary Orca and secondary T3Host.
    let merge_call = DeviceRpcCall {
        id: "rpc-dual-1".into(),
        method: "pr.webhook".into(),
        params: json!({
            "event": "pull_request",
            "payload": {
                "action": "closed",
                "pull_request": {
                    "html_url": pr_url,
                    "merged": true,
                    "merge_commit_sha": "fedcba9876543210fedcba9876543210fedcba98"
                }
            }
        }),
        timeout_secs: 30,
    };
    let reply =
        device_rpc::handle_call_with_home_and_hosts(Some(&orca), &extras, &cfg, &merge_call, &home)
            .await;
    assert!(reply.ok, "{reply:?}");
    assert_eq!(reply.result.as_ref().unwrap()["woken"], 2);
    assert_eq!(reply.result.as_ref().unwrap()["stopped"], 2);

    let t3_merge = fake_t3.take_sent();
    assert_eq!(t3_merge.len(), 1);
    assert_eq!(t3_merge[0].0, "t3-hook-1");
    assert!(t3_merge[0].1.contains("merged"));

    let orca_merge = orca.take_sent();
    assert_eq!(orca_merge.len(), 1);
    assert_eq!(orca_merge[0].0, "orca-hook-1");
    assert!(orca_merge[0].1.contains("merged"));

    // Unattached herdr watch remained active (not stopped or misrouted to primary Orca) with trail.
    assert_eq!(
        db.get_pr_watch(pr_url, "herdr-hook-1")
            .unwrap()
            .unwrap()
            .status,
        PrWatchStatus::Active
    );
    let trail = std::fs::read_to_string(home.state_dir().join(PR_WATCH_TRAIL_FILE)).unwrap();
    assert!(trail.contains("pr_watch_host_unmatched"), "{trail}");
}

#[tokio::test]
async fn daemon_quota_auto_resume_nudges_sessions_across_primary_and_extra_interactive_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let dev_name: DeviceName = "mac-dual".parse().unwrap();
    let token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let srv_db = Db::open(&db_path).unwrap();
    let server_cfg = ServerConfig::new(&db_path);
    let t_full = ts("2026-12-26T10:00:00Z");
    let reset_time = ts("2026-12-26T10:30:00Z");
    let next_reset = ts("2026-12-26T15:30:00Z");
    let clock = Arc::new(ManualClock::new(t_full));
    let state = AppState::new(srv_db, &server_cfg, clock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(dev_name.clone()),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let client = board::client::Client::new(&format!("http://{addr}"), token, None, None).unwrap();

    // Register sessions across BOTH the primary host (`herder:` / MockHost) and the secondary
    // host (`t3:` / T3Host attached via `extra_interactive_hosts`).
    let primary_paused: AgentId = "herder:primary-paused".parse().unwrap();
    let secondary_paused: AgentId = "t3:secondary-paused".parse().unwrap();
    let secondary_ended: AgentId = "t3:secondary-ended".parse().unwrap();
    let secondary_busy: AgentId = "t3:secondary-busy".parse().unwrap();
    for id in [
        &primary_paused,
        &secondary_paused,
        &secondary_ended,
        &secondary_busy,
    ] {
        client
            .with_agent(Some(id.clone()))
            .register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev_name.clone(),
                role: AgentRole::Worker,
                title: Some("Dual-host quota resume session".into()),
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,
                parent_agent: None,
                wakeable: Some(true),
            })
            .await
            .unwrap();
    }

    for id in [&primary_paused, &secondary_paused] {
        client
            .with_agent(Some(id.clone()))
            .set_state(
                id,
                &board_proto::AgentStateUpdate {
                    state: AgentState::Paused,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();
    }
    for id in [&secondary_ended, &secondary_busy] {
        client
            .with_agent(Some(id.clone()))
            .set_state(
                id,
                &board_proto::AgentStateUpdate {
                    state: AgentState::Paused,
                    paused_until: Some(reset_time),
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();
    }
    client
        .with_agent(Some(secondary_ended.clone()))
        .set_state(
            &secondary_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    let primary_host = Arc::new(MockHost::new(true));
    primary_host.set_session("primary-paused", idle_session(Some(1)));

    let fake_t3 = Arc::new(FakeT3::default());
    fake_t3.set_thread("secondary-paused", idle_t3_thread(Some(1)));
    fake_t3.set_thread("secondary-ended", idle_t3_thread(Some(1)));
    let mut busy_thread = idle_t3_thread(Some(1));
    busy_thread.busy = true;
    fake_t3.set_thread("secondary-busy", busy_thread);
    let secondary_host: Arc<dyn InteractiveHost> = Arc::new(T3Host::new(Arc::clone(&fake_t3)));

    let ctx = Ctx {
        home: home.clone(),
        config: cfg,
        client: client.clone(),
        device: dev_name.clone(),
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new_with_interactive_host(
        ctx,
        Some(Arc::clone(&primary_host) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![
        Arc::new(NoopHost) as Arc<dyn InteractiveHost>,
        secondary_host,
    ])
    .with_gh(FakeGh::default());

    // 1. Report 100%-full quota so QuotaResetWatcher tracks the full spell; nothing wakes yet.
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 100.0,
                resets_at: Some(reset_time),
            }),
            seven_day: Some(UsageWindow {
                percent: 30.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_full,
        })
        .await
        .unwrap();
    daemon.reconcile(t_full).await.unwrap();
    assert!(primary_host.take_sent().is_empty());
    assert!(fake_t3.take_sent().is_empty());

    // 2. Quota window resets; reconcile wakes eligible sessions on BOTH primary and secondary hosts.
    let t_refresh = reset_time + TimeDelta::minutes(1);
    clock.set(t_refresh);
    client
        .report_usage(&ReportUsage {
            five_hour: Some(UsageWindow {
                percent: 2.0,
                resets_at: Some(next_reset),
            }),
            seven_day: Some(UsageWindow {
                percent: 30.0,
                resets_at: Some(ts("2026-12-31T00:00:00Z")),
            }),
            read_at: t_refresh,
        })
        .await
        .unwrap();
    daemon.reconcile(t_refresh).await.unwrap();

    let primary_sent = primary_host.take_sent();
    assert_eq!(
        primary_sent.len(),
        1,
        "primary host wakes: {primary_sent:?}"
    );
    assert_eq!(primary_sent[0].0, "primary-paused");
    assert!(
        primary_sent[0].1.contains("rate limit"),
        "{}",
        primary_sent[0].1
    );

    let mut secondary_sent: Vec<String> = fake_t3
        .take_sent()
        .into_iter()
        .map(|(sid, _, _)| sid)
        .collect();
    secondary_sent.sort();
    assert_eq!(secondary_sent, ["secondary-ended", "secondary-paused"]);

    for id in [&primary_paused, &secondary_paused, &secondary_ended] {
        let info = client.agent_info(id).await.unwrap();
        assert_eq!(info.state, AgentState::Idle, "expected {id} to become Idle");
        assert_eq!(
            info.paused_until, None,
            "expected {id} paused_until cleared"
        );
    }
    assert_eq!(
        client.agent_info(&secondary_busy).await.unwrap().state,
        AgentState::Paused
    );

    // 3. Direct check_quota_auto_resume aggregates QuotaResumeReport across both hosts.
    //    Register an additional primary paused-with-future-paused_until session (then ended before
    //    its reset time) and un-busy the secondary session so both hosts contribute to one pass.
    let second_reset = t_refresh + TimeDelta::minutes(1);
    let primary_ended: AgentId = "herder:primary-ended".parse().unwrap();
    client
        .with_agent(Some(primary_ended.clone()))
        .register(&RegisterAgent {
            id: primary_ended.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name,
            role: AgentRole::Worker,
            title: Some("Primary ended session".into()),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    client
        .with_agent(Some(primary_ended.clone()))
        .set_state(
            &primary_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(second_reset),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    client
        .with_agent(Some(primary_ended.clone()))
        .set_state(
            &primary_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    primary_host.set_session("primary-ended", idle_session(Some(1)));
    fake_t3.set_thread("secondary-busy", idle_t3_thread(Some(1)));

    let t_second = second_reset + TimeDelta::seconds(30);
    clock.set(t_second);
    let report = daemon.check_quota_auto_resume(t_second).await.unwrap();
    assert_eq!(report.checked, 2);
    assert_eq!(report.resumed, 2);
    assert_eq!(report.skipped_busy, 0);
    assert_eq!(report.errors, 0);

    let primary_sent_2 = primary_host.take_sent();
    assert_eq!(primary_sent_2.len(), 1);
    assert_eq!(primary_sent_2[0].0, "primary-ended");
    let secondary_sent_2 = fake_t3.take_sent();
    assert_eq!(secondary_sent_2.len(), 1);
    assert_eq!(secondary_sent_2[0].0, "secondary-busy");

    let trail = std::fs::read_to_string(home.state_dir().join(QUOTA_RESUME_TRAIL_FILE)).unwrap();
    assert!(trail.contains("\"host_kind\":\"orca\""), "{trail}");
    assert!(trail.contains("\"host_kind\":\"t3\""), "{trail}");

    server.abort();
}

#[tokio::test]
async fn daemon_quota_auto_resume_skips_noop_primary_and_uses_extra_interactive_host() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server.db");
    let dev_name: DeviceName = "mac-extra-only".parse().unwrap();
    let token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let srv_db = Db::open(&db_path).unwrap();
    let server_cfg = ServerConfig::new(&db_path);
    let t_before = ts("2026-12-26T10:50:00Z");
    let reset_time = ts("2026-12-26T11:00:00Z");
    let t_after = reset_time + TimeDelta::minutes(1);
    let clock = Arc::new(ManualClock::new(t_before));
    let state = AppState::new(srv_db, &server_cfg, clock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.root()).unwrap();
    let cfg = Config {
        server: Some(format!("http://{addr}")),
        device: Some(dev_name.clone()),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let client = board::client::Client::new(&format!("http://{addr}"), token, None, None).unwrap();

    let secondary_ended: AgentId = "t3:extra-only-ended".parse().unwrap();
    client
        .with_agent(Some(secondary_ended.clone()))
        .register(&RegisterAgent {
            id: secondary_ended.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("Extra-only host session".into()),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    client
        .with_agent(Some(secondary_ended.clone()))
        .set_state(
            &secondary_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Paused,
                paused_until: Some(reset_time),
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();
    client
        .with_agent(Some(secondary_ended.clone()))
        .set_state(
            &secondary_ended,
            &board_proto::AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                token_usage: None,
                stop: None,
            },
        )
        .await
        .unwrap();

    // Primary is NoopHost (`kind == "none"`), while extra_interactive_hosts holds a real T3Host.
    let fake_t3 = Arc::new(FakeT3::default());
    fake_t3.set_thread("extra-only-ended", idle_t3_thread(Some(1)));
    let ctx = Ctx {
        home: home.clone(),
        config: cfg.clone(),
        client: client.clone(),
        device: dev_name.clone(),
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut daemon = Daemon::new_with_interactive_host(
        ctx,
        Some(Arc::new(NoopHost) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::new(T3Host::new(Arc::clone(&fake_t3)))])
    .with_gh(FakeGh::default());

    clock.set(t_after);
    let report = daemon.check_quota_auto_resume(t_after).await.unwrap();
    assert_eq!(report.checked, 1);
    assert_eq!(report.resumed, 1);
    let sent = fake_t3.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "extra-only-ended");
    let info = client.agent_info(&secondary_ended).await.unwrap();
    assert_eq!(info.state, AgentState::Idle);
    assert_eq!(info.paused_until, None);

    // When all attached hosts are NoopHost (`kind == "none"`), check_quota_auto_resume is a no-op.
    let noop_ctx = Ctx {
        home,
        config: cfg,
        client,
        device: dev_name,
        repo: board::identity::RepoInfo::default(),
        known: None,
    };
    let mut noop_daemon = Daemon::new_with_interactive_host(
        noop_ctx,
        Some(Arc::new(NoopHost) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::new(NoopHost) as Arc<dyn InteractiveHost>])
    .with_gh(FakeGh::default());
    let noop_report = noop_daemon.check_quota_auto_resume(t_after).await.unwrap();
    assert_eq!(noop_report, Default::default());

    server.abort();
}
