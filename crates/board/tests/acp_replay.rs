//! Deterministic integration tests replaying sanitized recorded Antigravity ACP JSON-RPC
//! transcripts at the leaf stdio transport boundary (`ReplayAcpTransport`) through unmodified
//! production `AcpRunner`, `LocalDb` (SQLite), `TranscriptWriter`, `transcript::parse_acp_jsonl`,
//! hook env/limit checks, and `Daemon` + `board_server::Db` (SQLite) reconciliation.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use board::acp_replay::{ReplayAcpTransport, SanitizeOptions, sanitize_transcript_jsonl};
use board::acp_runner::{
    AGENT_BOARD_HOOKS_ENV, AcpRunner, AcpSpawnRequest, AcpTransport, BOARD_AGENT_ENV,
    BOARD_MANAGED_ENV, BOARD_TASK_ENV, read_acp_transcript_token_usage,
};
use board::client::Client;
use board::config::{AcpPermissionPolicy, AcpRunnerConfig, Config, Home, ThreadModel};
use board::daemon::{Daemon, ManagedRun};
use board::gh::{Gh, MergeSubmit, PullRequest, Updated};
use board::hook;
use board::identity::RepoInfo;
use board::local_db::{LocalDb, LocalRunState};
use board::ops::Ctx;
use board::runner::{
    Clock, RunEventKind, RunHandle, RunSpec, RunTokenUsage, Runner, RunnerRegistry, RunnerState,
    SteerMessage,
};
use board::state;
use board::t3::{ListedThread, NewWorktree, RecentMessages, T3, ThreadInfo};
use board::transcript::{EntryKind, parse_acp_jsonl};
use board_proto::{
    AgentId, AgentRole, BoardSlug, CreateBoard, CreateRun, CreateTask, DeviceName, Priority,
    RegisterAgent, RunId, RunKind, RunOrigin, RunState, Runtime, TaskId, TaskSize, Timestamp,
};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio::sync::{Barrier, Notify};

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/acp_transcripts")
        .join(name)
}

fn fixed_clock(ts: &str) -> Clock {
    let parsed: Timestamp = ts.parse().unwrap();
    Arc::new(move || parsed)
}

async fn wait_for<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if pred().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met within {timeout:?}");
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
        bail!("unexpected T3::start_thread")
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

struct ReplayDaemonHarness {
    _dir: TempDir,
    home: Home,
    workdir: PathBuf,
    now: Timestamp,
    device: DeviceName,
    client: Client,
    db: LocalDb,
    board: BoardSlug,
    task_id: TaskId,
    server_task: tokio::task::JoinHandle<()>,
}

impl Drop for ReplayDaemonHarness {
    fn drop(&mut self) {
        self.server_task.abort();
    }
}

impl ReplayDaemonHarness {
    async fn start(ts: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let workdir = dir.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();
        let now: Timestamp = ts.parse().unwrap();

        let server_db_path = dir.path().join("board.db");
        let server_db = Db::open(&server_db_path).unwrap();
        let clock = ManualClock::new(now);
        let mut srv_cfg = ServerConfig::new(server_db_path);
        srv_cfg.defaults.sweeper_initial_delay_secs = 0;
        let app_state = AppState::new(server_db, &srv_cfg, Arc::new(clock));

        let dev: DeviceName = "replay-host".parse().unwrap();
        let token = app_state.create_device(&dev, true).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let app = board_server::app(app_state);
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let admin_agent: AgentId = "antigravity:replay-admin".parse().unwrap();
        let client = Client::new(&base_url, token, Some(admin_agent.clone()), None).unwrap();
        client
            .register(&RegisterAgent {
                id: admin_agent.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role: AgentRole::Coordinator,
                title: Some("replay-admin".to_owned()),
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

        let board: BoardSlug = "factory".parse().unwrap();
        client
            .create_board(&CreateBoard {
                slug: board.clone(),
                title: "Factory".to_owned(),
                goal: "Replay ACP transcripts through full daemon + SQLite stack".to_owned(),
                repos: vec!["github.com/example/replay".to_owned()],
                autopilot: true,
                home_devices: vec![dev.clone()],
                temporary: false,
            })
            .await
            .unwrap();

        let task = client
            .create_task(&CreateTask {
                agent: admin_agent,
                board: board.clone(),
                title: "Replay test task".to_owned(),
                body: "Exercise ACP replay".to_owned(),
                acceptance: "cargo test --package board passes".to_owned(),
                priority: Priority::P2,
                blockers: Vec::new(),
                auto: Some(true),
                parent: None,
                not_before: None,
                claim: false,
                repo: Some("github.com/example/replay".to_owned()),
                weight: None,
                resource_units: None,
                requires: Vec::new(),
                tolerations: Vec::new(),
                conflict_keys: Vec::new(),
                affinity: None,
                preferred_runner: Some("acp".to_owned()),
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
            .unwrap();

        let db = LocalDb::open_for_home(&home).unwrap();

        Self {
            _dir: dir,
            home,
            workdir,
            now,
            device: dev,
            client,
            db,
            board,
            task_id: task.id,
            server_task,
        }
    }

    async fn create_server_run(&self, title: &str, agent_id: Option<&AgentId>) -> RunId {
        let run = self
            .client
            .create_run(&CreateRun {
                task_id: Some(self.task_id.clone()),
                board: Some(self.board.clone()),
                kind: RunKind::Worker,
                origin: RunOrigin::Managed,
                device: self.device.clone(),
                runner: "acp".to_owned(),
                agent_id: agent_id.cloned(),
                state: Some(RunState::Running),
                lease_ttl_secs: None,
                lease_expires_at: Some(self.now + TimeDelta::minutes(5)),
                worktree_branch: Some("task/replay".to_owned()),
                cwd: Some(self.workdir.to_string_lossy().into_owned()),
                title: Some(title.to_owned()),
                attach_hint: None,
                cost_units: 2,
                policy_version: None,
                conflict_keys: Vec::new(),
            })
            .await
            .unwrap();
        run.id
    }

    async fn renew_managed_run(
        &self,
        runner: Arc<AcpRunner>,
        run_id: &RunId,
        title: &str,
        handle: &RunHandle,
    ) {
        let cfg = Config {
            device: Some(self.device.clone()),
            ..Config::default()
        };
        let mut daemon = Daemon::new(
            Ctx {
                home: self.home.clone(),
                config: cfg,
                client: self.client.clone(),
                device: self.device.clone(),
                repo: RepoInfo::default(),
                known: None,
            },
            NoopT3,
        )
        .with_gh(NoopGh)
        .with_runner_registry(RunnerRegistry::new().with_runner(runner as Arc<dyn Runner>));

        daemon.state.managed_runs.insert(
            run_id.clone(),
            ManagedRun {
                run_id: run_id.clone(),
                board: self.board.clone(),
                kind: RunKind::Worker,
                task_id: Some(self.task_id.clone()),
                tasks: vec![self.task_id.clone()],
                runner: "acp".to_owned(),
                native_id: Some(handle.native_id.clone()),
                agent_id: handle.resolve_agent_id().ok(),
                repo: Some("github.com/example/replay".to_owned()),
                project: None,
                worktree_id: None,
                worktree_path: Some(self.workdir.clone()),
                branch: Some("task/replay".to_owned()),
                cost_units: 2,
                title: title.to_owned(),
                started_at: self.now - TimeDelta::seconds(30),
                last_renewed_at: Some(self.now - TimeDelta::seconds(10)),
                lease_expires_at: Some(self.now + TimeDelta::minutes(5)),
                noted: false,
                waiting_external: false,
                last_event_seq: 0,
            },
        );

        daemon.renew_runs(self.now).await.unwrap();
    }
}

#[tokio::test]
async fn normal_completion_replays_through_acp_runner_local_db_transcript_hooks_and_daemon() {
    let h = ReplayDaemonHarness::start("2026-12-28T10:00:00Z").await;
    let transport =
        Arc::new(ReplayAcpTransport::from_file(&fixture_path("normal_completion.jsonl")).unwrap());
    let runner = Arc::new(
        AcpRunner::new(
            AcpRunnerConfig {
                permission_policy: AcpPermissionPolicy::Allow,
                ..AcpRunnerConfig::default()
            },
            h.home.clone(),
            h.db.clone(),
        )
        .with_clock(fixed_clock("2026-12-28T10:00:00Z"))
        .with_transport(Arc::clone(&transport) as _),
    );

    let explicit_agent: AgentId = "antigravity:worker-normal".parse().unwrap();
    let run_id = h
        .create_server_run("Replay normal completion", Some(&explicit_agent))
        .await;
    let spec = RunSpec {
        run_id: run_id.as_str().to_owned(),
        title: "Replay normal completion".to_owned(),
        prompt: "Implement the sanitized replay fixture test and verify cargo test passes."
            .to_owned(),
        model: Some(ThreadModel {
            provider: "antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            options: BTreeMap::from([("thought_level".to_owned(), "medium".to_owned())]),
        }),
        worktree: None,
        metadata: BTreeMap::from([
            ("board".to_owned(), h.board.as_str().to_owned()),
            ("task_id".to_owned(), h.task_id.as_str().to_owned()),
            ("kind".to_owned(), "worker".to_owned()),
            ("agent_id".to_owned(), explicit_agent.as_str().to_owned()),
        ]),
    };

    let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
    assert_eq!(handle.native_id, "sess-normal-1");
    assert_eq!(
        handle.resolve_agent_id().unwrap().as_str(),
        "antigravity:worker-normal"
    );

    wait_for(Duration::from_secs(5), || async {
        runner.status(&handle).await.unwrap().state == RunnerState::Idle
    })
    .await;

    // 1. Leaf stdio observations: handshake, config option, prompt, permission answer, and hook env.
    assert_eq!(transport.spawn_count(), 1);
    assert!(transport.saw_method("initialize"));
    assert!(transport.saw_method("session/new"));
    assert!(transport.saw_method("session/set_config_option"));
    assert!(transport.saw_method("session/prompt"));
    let obs = &transport.observations()[0];
    assert_eq!(
        obs.env.get(AGENT_BOARD_HOOKS_ENV).map(String::as_str),
        Some("off")
    );
    assert_eq!(
        obs.env.get(BOARD_MANAGED_ENV).map(String::as_str),
        Some("1")
    );
    assert_eq!(
        obs.env.get(BOARD_AGENT_ENV).map(String::as_str),
        Some("antigravity:worker-normal")
    );
    assert_eq!(
        obs.env.get(BOARD_TASK_ENV).map(String::as_str),
        Some(h.task_id.as_str())
    );
    // Feed the exact child env produced by AcpRunner into the production hook gate.
    assert!(hook::hooks_disabled_by_env(|k| obs.env.get(k).cloned()));

    // Verify `session/request_permission` (id 701) was answered with `allow-always`.
    let perm_reply = obs
        .client_messages
        .iter()
        .find(|m| m.get("id").and_then(Value::as_u64) == Some(701))
        .expect("expected permission response on leaf stdin");
    assert_eq!(
        perm_reply
            .pointer("/result/outcome/optionId")
            .and_then(Value::as_str),
        Some("allow-always")
    );

    // 2. Usage accounting (authoritative prompt result, normalized Antigravity shape).
    let expected_usage = RunTokenUsage {
        tokens_in: 53_800,
        cached_tokens: 38_400,
        tokens_out: 1_850,
        reasoning_tokens: 920,
    };
    assert_eq!(
        runner.collect_token_usage(&handle).await,
        Some(expected_usage)
    );
    assert!(expected_usage.warm_cache_hit());

    // 3. Raw transcript written by production TranscriptWriter parses cleanly and matches usage.
    let transcript_path = state::transcript_path(&h.home, run_id.as_str());
    let raw_transcript = std::fs::read_to_string(&transcript_path).unwrap();
    let parsed = parse_acp_jsonl(&raw_transcript);
    assert!(
        parsed
            .entries
            .iter()
            .any(|e| matches!(e.kind, EntryKind::Tool) && e.body.contains("42 passed")),
        "parsed transcript should contain tool_call output: {:?}",
        parsed.entries
    );
    assert!(
        parsed.entries.iter().any(|e| {
            matches!(e.kind, EntryKind::Assistant)
                && e.body
                    .contains("Implemented the replay fixture and verified all 42 tests pass.")
        }),
        "parsed transcript should coalesce streamed assistant message chunks"
    );
    assert_eq!(
        read_acp_transcript_token_usage(&transcript_path),
        Some(expected_usage)
    );

    // 4. LocalDb persistence.
    let local_row = h.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(local_row.session_id.as_deref(), Some("sess-normal-1"));
    assert_eq!(local_row.task_id.as_ref(), Some(&h.task_id));

    // 5. Full Daemon reconciliation -> server SQLite persistence (`runs` table).
    h.renew_managed_run(
        Arc::clone(&runner),
        &run_id,
        "Replay normal completion",
        &handle,
    )
    .await;

    let server_run = h.client.get_run(&run_id).await.unwrap();
    assert_eq!(server_run.state, RunState::Succeeded);
    let outcome = server_run
        .outcome
        .as_ref()
        .expect("server run outcome should contain token usage");
    assert_eq!(
        outcome.pointer("/tokens_in").and_then(Value::as_u64),
        Some(53_800)
    );
    assert_eq!(
        outcome.pointer("/cached_tokens").and_then(Value::as_u64),
        Some(38_400)
    );
    assert_eq!(
        outcome.pointer("/tokens_out").and_then(Value::as_u64),
        Some(1_850)
    );
    assert_eq!(
        outcome.pointer("/reasoning_tokens").and_then(Value::as_u64),
        Some(920)
    );
    assert_eq!(
        outcome.pointer("/warm_cache_hit").and_then(Value::as_bool),
        Some(true)
    );

    let finished_local = h.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(finished_local.state, LocalRunState::Finished);
}

#[tokio::test]
async fn quota_429_stop_replays_error_trail_local_db_usage_limit_hook_and_daemon_failure() {
    let h = ReplayDaemonHarness::start("2026-12-28T11:00:00Z").await;
    let transport =
        Arc::new(ReplayAcpTransport::from_file(&fixture_path("quota_429_stop.jsonl")).unwrap());
    let runner = Arc::new(
        AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
            .with_clock(fixed_clock("2026-12-28T11:00:00Z"))
            .with_cancel_grace(Duration::from_millis(50))
            .with_transport(Arc::clone(&transport) as _),
    );

    let run_id = h.create_server_run("Replay quota 429 stop", None).await;
    let spec = RunSpec {
        run_id: run_id.as_str().to_owned(),
        title: "Replay quota 429 stop".to_owned(),
        prompt: "Audit crates/board/src/daemon.rs for quota handling.".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([
            ("board".to_owned(), h.board.as_str().to_owned()),
            ("task_id".to_owned(), h.task_id.as_str().to_owned()),
        ]),
    };

    let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
    wait_for(Duration::from_secs(5), || async {
        runner.status(&handle).await.unwrap().state == RunnerState::Failed
    })
    .await;

    let status = runner.status(&handle).await.unwrap();
    assert!(!status.runnable);
    let reason = status.reason.as_deref().expect("expected 429 error reason");
    assert!(
        reason.contains("429") && reason.contains("RESOURCE_EXHAUSTED"),
        "{reason}"
    );
    // Production hook usage-limit classifier recognizes the replayed 429 error message.
    assert!(hook::is_usage_limit(&[Some(reason)]));

    // Partial usage captured from `usage_update._meta.antigravity.turnUsage` before the 429 error.
    let expected_partial = RunTokenUsage {
        tokens_in: 18_800,
        cached_tokens: 12_000,
        tokens_out: 400,
        reasoning_tokens: 210,
    };
    assert_eq!(
        runner.collect_token_usage(&handle).await,
        Some(expected_partial)
    );

    // LocalDb persisted Failed state and raw transcript recorded stderr + RPC error.
    let local_row = h.db.get_local_run(run_id.as_str()).unwrap().unwrap();
    assert_eq!(local_row.state, LocalRunState::Failed);
    let transcript_path = state::transcript_path(&h.home, run_id.as_str());
    let raw_transcript = std::fs::read_to_string(&transcript_path).unwrap();
    assert!(raw_transcript.contains("HTTP 429 RESOURCE_EXHAUSTED"));
    assert_eq!(
        read_acp_transcript_token_usage(&transcript_path),
        Some(expected_partial)
    );

    // Daemon settles the failed run and persists the 429 reason + partial tokens in server SQLite.
    h.renew_managed_run(
        Arc::clone(&runner),
        &run_id,
        "Replay quota 429 stop",
        &handle,
    )
    .await;

    let server_run = h.client.get_run(&run_id).await.unwrap();
    assert_eq!(server_run.state, RunState::Failed);
    assert!(
        server_run
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("429") && r.contains("RESOURCE_EXHAUSTED")),
        "server run reason should preserve 429 detail: {:?}",
        server_run.reason
    );
    let outcome = server_run
        .outcome
        .as_ref()
        .expect("server run outcome should preserve partial token usage");
    assert_eq!(
        outcome.pointer("/tokens_in").and_then(Value::as_u64),
        Some(18_800)
    );
}

#[tokio::test]
async fn cancel_stop_reason_and_live_mid_turn_cancel_persist_trail_local_db_and_daemon_cancelled() {
    // Part A: recorded `stopReason: "cancelled"` flow.
    {
        let h = ReplayDaemonHarness::start("2026-12-28T12:00:00Z").await;
        let transport = Arc::new(
            ReplayAcpTransport::from_file(&fixture_path("cancel_stop_reason.jsonl")).unwrap(),
        );
        let runner = Arc::new(
            AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
                .with_clock(fixed_clock("2026-12-28T12:00:00Z"))
                .with_cancel_grace(Duration::from_millis(50))
                .with_transport(Arc::clone(&transport) as _),
        );

        let run_id = h
            .create_server_run("Replay stopReason cancelled", None)
            .await;
        let spec = RunSpec {
            run_id: run_id.as_str().to_owned(),
            title: "Replay stopReason cancelled".to_owned(),
            prompt: "Run full workspace benchmark suite.".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), h.board.as_str().to_owned())]),
        };

        let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
        wait_for(Duration::from_secs(5), || async {
            runner.status(&handle).await.unwrap().state == RunnerState::Cancelled
        })
        .await;

        let local_row = h.db.get_local_run(run_id.as_str()).unwrap().unwrap();
        assert_eq!(local_row.state, LocalRunState::Cancelled);
        assert_eq!(
            runner.collect_token_usage(&handle).await,
            Some(RunTokenUsage {
                tokens_in: 21_500,
                cached_tokens: 12_000,
                tokens_out: 410,
                reasoning_tokens: 280,
            })
        );
        let cancel_trail =
            std::fs::read_to_string(h.home.state_dir().join("runner-cancels.jsonl")).unwrap();
        assert!(cancel_trail.contains("stop_reason_cancelled"));

        h.renew_managed_run(
            Arc::clone(&runner),
            &run_id,
            "Replay stopReason cancelled",
            &handle,
        )
        .await;
        let server_run = h.client.get_run(&run_id).await.unwrap();
        assert_eq!(server_run.state, RunState::Cancelled);
    }

    // Part B: live `AcpRunner::cancel()` mid-turn at a deterministic `WaitForCancel` pause point.
    {
        let h = ReplayDaemonHarness::start("2026-12-28T12:30:00Z").await;
        let cancel_ready = Arc::new(Notify::new());
        let transport = Arc::new(
            ReplayAcpTransport::from_file(&fixture_path("cancel_live_mid_turn.jsonl"))
                .unwrap()
                .with_cancel_ready(Arc::clone(&cancel_ready)),
        );
        let runner = Arc::new(
            AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
                .with_clock(fixed_clock("2026-12-28T12:30:00Z"))
                .with_cancel_grace(Duration::from_millis(50))
                .with_transport(Arc::clone(&transport) as _),
        );

        let run_id = h
            .create_server_run("Replay live mid-turn cancel", None)
            .await;
        let spec = RunSpec {
            run_id: run_id.as_str().to_owned(),
            title: "Replay live mid-turn cancel".to_owned(),
            prompt: "Long running verification sweep.".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), h.board.as_str().to_owned())]),
        };

        let ready_fut = cancel_ready.notified();
        tokio::pin!(ready_fut);
        let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
        // Wait deterministically until pre-cancel updates have been streamed and received.
        tokio::time::timeout(Duration::from_secs(5), ready_fut)
            .await
            .expect("replay reached WaitForCancel");
        wait_for(Duration::from_secs(5), || async {
            runner
                .poll_events(&handle, 0)
                .await
                .unwrap()
                .iter()
                .any(|e| e.kind == RunEventKind::Tool)
        })
        .await;

        runner
            .cancel(&handle, "operator requested cancel")
            .await
            .unwrap();

        assert!(transport.saw_method("session/cancel"));
        assert!(transport.observations()[0].cancel_received);
        assert_eq!(
            runner.status(&handle).await.unwrap().state,
            RunnerState::Cancelled
        );
        assert_eq!(
            h.db.get_local_run(run_id.as_str()).unwrap().unwrap().state,
            LocalRunState::Cancelled
        );
        let cancel_trail =
            std::fs::read_to_string(h.home.state_dir().join("runner-cancels.jsonl")).unwrap();
        assert!(cancel_trail.contains("operator requested cancel"));

        h.renew_managed_run(
            Arc::clone(&runner),
            &run_id,
            "Replay live mid-turn cancel",
            &handle,
        )
        .await;
        let server_run = h.client.get_run(&run_id).await.unwrap();
        assert_eq!(server_run.state, RunState::Cancelled);
        assert_eq!(
            server_run.reason.as_deref(),
            Some("operator requested cancel")
        );
    }
}

#[tokio::test]
async fn tool_errors_replay_recoverable_edit_test_cycle_and_loop_guard_cancellation() {
    // Part A: recoverable tool failure (`exit code 101`) -> edit -> passing re-run.
    {
        let h = ReplayDaemonHarness::start("2026-12-28T13:00:00Z").await;
        let transport =
            Arc::new(ReplayAcpTransport::from_file(&fixture_path("tool_errors.jsonl")).unwrap());
        let runner = Arc::new(
            AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
                .with_clock(fixed_clock("2026-12-28T13:00:00Z"))
                .with_loop_guard_threshold(4)
                .with_transport(Arc::clone(&transport) as _),
        );

        let run_id = h
            .create_server_run("Replay recoverable tool error", None)
            .await;
        let spec = RunSpec {
            run_id: run_id.as_str().to_owned(),
            title: "Replay recoverable tool error".to_owned(),
            prompt: "Fix the compile error in crates/board/src/ops.rs and verify tests.".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), h.board.as_str().to_owned())]),
        };

        let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
        wait_for(Duration::from_secs(5), || async {
            runner.status(&handle).await.unwrap().state == RunnerState::Idle
        })
        .await;

        let raw_transcript =
            std::fs::read_to_string(state::transcript_path(&h.home, run_id.as_str())).unwrap();
        let parsed = parse_acp_jsonl(&raw_transcript);
        let exit_codes: Vec<i32> = parsed.entries.iter().filter_map(|e| e.exit_code).collect();
        assert_eq!(exit_codes, vec![101, 0]);

        h.renew_managed_run(
            Arc::clone(&runner),
            &run_id,
            "Replay recoverable tool error",
            &handle,
        )
        .await;
        assert_eq!(
            h.client.get_run(&run_id).await.unwrap().state,
            RunState::Succeeded
        );
    }

    // Part B: identical consecutive failing tool calls trip production LoopGuard.
    {
        let h = ReplayDaemonHarness::start("2026-12-28T13:30:00Z").await;
        let transport = Arc::new(
            ReplayAcpTransport::from_file(&fixture_path("tool_error_loop_guard.jsonl")).unwrap(),
        );
        let runner = Arc::new(
            AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
                .with_clock(fixed_clock("2026-12-28T13:30:00Z"))
                .with_loop_guard_threshold(4)
                .with_cancel_grace(Duration::from_millis(50))
                .with_transport(Arc::clone(&transport) as _),
        );

        let run_id = h.create_server_run("Replay loop guard trip", None).await;
        let spec = RunSpec {
            run_id: run_id.as_str().to_owned(),
            title: "Replay loop guard trip".to_owned(),
            prompt: "Run broken command repeatedly.".to_owned(),
            model: None,
            worktree: None,
            metadata: BTreeMap::from([("board".to_owned(), h.board.as_str().to_owned())]),
        };

        let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
        wait_for(Duration::from_secs(5), || async {
            runner.status(&handle).await.unwrap().state == RunnerState::Failed
        })
        .await;

        let st = runner.status(&handle).await.unwrap();
        assert!(
            st.reason
                .as_deref()
                .is_some_and(|r| r.contains("ACP loop guard tripped after 4/4")),
            "unexpected loop guard reason: {:?}",
            st.reason
        );
        assert!(transport.saw_method("session/cancel"));
        assert!(transport.observations()[0].cancel_received);
        assert_eq!(
            h.db.get_local_run(run_id.as_str()).unwrap().unwrap().state,
            LocalRunState::Failed
        );
        let cancel_trail =
            std::fs::read_to_string(h.home.state_dir().join("runner-cancels.jsonl")).unwrap();
        assert!(cancel_trail.contains("loop_guard"));

        h.renew_managed_run(
            Arc::clone(&runner),
            &run_id,
            "Replay loop guard trip",
            &handle,
        )
        .await;
        let server_run = h.client.get_run(&run_id).await.unwrap();
        assert_eq!(server_run.state, RunState::Failed);
        assert!(
            server_run
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("ACP loop guard tripped after 4/4"))
        );
    }
}

#[tokio::test]
async fn compaction_usage_and_multi_spawn_session_load_resume_accumulate_tokens_accurately() {
    let h = ReplayDaemonHarness::start("2026-12-28T14:00:00Z").await;
    let transport =
        Arc::new(ReplayAcpTransport::from_file(&fixture_path("compaction_usage.jsonl")).unwrap());
    let runner = Arc::new(
        AcpRunner::new(AcpRunnerConfig::default(), h.home.clone(), h.db.clone())
            .with_clock(fixed_clock("2026-12-28T14:00:00Z"))
            .with_transport(Arc::clone(&transport) as _),
    );

    let run_id = h
        .create_server_run("Replay compaction and multi-spawn resume", None)
        .await;
    let spec = RunSpec {
        run_id: run_id.as_str().to_owned(),
        title: "Replay compaction and multi-spawn resume".to_owned(),
        prompt: "Survey the entire codebase and summarize architecture.".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([("board".to_owned(), h.board.as_str().to_owned())]),
    };

    // Turn 1: context climbs -> compacts -> completes -> Spawn 1 exits cleanly when idle.
    let handle = runner.spawn(&spec, &h.workdir).await.unwrap();
    wait_for(Duration::from_secs(5), || async {
        h.db.get_local_run(run_id.as_str())
            .unwrap()
            .is_some_and(|r| r.state == LocalRunState::Finished)
    })
    .await;

    let turn1_usage = RunTokenUsage {
        tokens_in: 149_000, // 25_000 + 120_000 + 4_000 (bare 184_000 watermark NOT double-counted)
        cached_tokens: 120_000,
        tokens_out: 2_400,
        reasoning_tokens: 1_100,
    };
    assert_eq!(runner.collect_token_usage(&handle).await, Some(turn1_usage));
    assert_eq!(transport.spawn_count(), 1);

    // Turn 2: send() respawns Spawn 2, resumes via `session/load`, and accumulates Turn 2 usage.
    runner
        .send(
            &handle,
            &SteerMessage::new("Follow-up turn: verify warm cache accounting after resume."),
        )
        .await
        .unwrap();
    wait_for(Duration::from_secs(5), || async {
        let st = runner.status(&handle).await.unwrap();
        st.state == RunnerState::Idle && st.runs == Some(2)
    })
    .await;

    assert_eq!(transport.spawn_count(), 2);
    assert!(transport.saw_method("session/load"));

    let cumulative_usage = RunTokenUsage {
        tokens_in: 205_000,      // 149_000 + (8_000 + 48_000)
        cached_tokens: 168_000,  // 120_000 + 48_000
        tokens_out: 3_300,       // 2_400 + 900
        reasoning_tokens: 1_450, // 1_100 + 350
    };
    assert_eq!(
        runner.collect_token_usage(&handle).await,
        Some(cumulative_usage)
    );
    assert!(cumulative_usage.warm_cache_hit());

    // Transcript-derived token usage matches in-memory cumulative usage to the exact token.
    let transcript_path = state::transcript_path(&h.home, run_id.as_str());
    assert_eq!(
        read_acp_transcript_token_usage(&transcript_path),
        Some(cumulative_usage)
    );

    // Daemon persists cumulative post-compaction + post-resume usage into server SQLite.
    h.renew_managed_run(
        Arc::clone(&runner),
        &run_id,
        "Replay compaction and multi-spawn resume",
        &handle,
    )
    .await;
    let server_run = h.client.get_run(&run_id).await.unwrap();
    assert_eq!(server_run.state, RunState::Succeeded);
    let outcome = server_run
        .outcome
        .as_ref()
        .expect("server run outcome should persist cumulative usage");
    assert_eq!(
        outcome.pointer("/tokens_in").and_then(Value::as_u64),
        Some(205_000)
    );
    assert_eq!(
        outcome.pointer("/cached_tokens").and_then(Value::as_u64),
        Some(168_000)
    );
    assert_eq!(
        outcome.pointer("/tokens_out").and_then(Value::as_u64),
        Some(3_300)
    );
    assert_eq!(
        outcome.pointer("/reasoning_tokens").and_then(Value::as_u64),
        Some(1_450)
    );
}

#[tokio::test]
async fn sanitizer_scrubs_secrets_paths_emails_and_replays_cleanly() {
    let fake_gh_pat = format!("{}{}", "ghp_", "1234567890abcdef123456");
    let fake_board_tok = format!("{}{}", "board_tok_", "abcdef1234567890");
    let prompt_record = serde_json::json!({
        "at": "2026-12-28T15:00:04Z",
        "dir": "client",
        "run_id": "run-real-secret-99",
        "session_id": "real-uuid-abcdef123456",
        "payload": {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": "real-uuid-abcdef123456",
                "prompt": [{
                    "type": "text",
                    "text": format!(
                        "Contact alice@private.corp with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig and {fake_gh_pat} and {fake_board_tok} in /Users/alice/.config/secrets.toml"
                    )
                }]
            }
        }
    })
    .to_string();
    let raw = [
        r#"{"at":"2026-12-28T15:00:00Z","dir":"client","run_id":"run-real-secret-99","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}}"#,
        r#"{"at":"2026-12-28T15:00:01Z","dir":"agent","run_id":"run-real-secret-99","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}}"#,
        r#"{"at":"2026-12-28T15:00:02Z","dir":"client","run_id":"run-real-secret-99","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/Users/alice/.local/share/agent-board/worktrees/github.com-org-private/run-real-secret-99","mcpServers":[],"apiKey":"super-secret-api-key"}}}"#,
        r#"{"at":"2026-12-28T15:00:03Z","dir":"agent","run_id":"run-real-secret-99","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"result":{"sessionId":"real-uuid-abcdef123456"}}}"#,
        prompt_record.as_str(),
        r#"{"at":"2026-12-28T15:00:05Z","dir":"agent","run_id":"run-real-secret-99","session_id":"real-uuid-abcdef123456","payload":{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"real-uuid-abcdef123456","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Checked /Users/alice/.local/share/agent-board/worktrees/github.com-org-private/run-real-secret-99/src/lib.rs for alice@private.corp"}}}}}"#,
        r#"{"at":"2026-12-28T15:00:06Z","dir":"agent","run_id":"run-real-secret-99","session_id":"real-uuid-abcdef123456","payload":{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn","usage":{"inputTokens":5000,"cachedReadTokens":15000,"cachedWriteTokens":0,"outputTokens":320,"thoughtTokens":110,"totalTokens":20320}}}}"#,
    ]
    .join("\n");

    let sanitized = sanitize_transcript_jsonl(
        &raw,
        &SanitizeOptions {
            run_id: "run-sanitized-check".to_owned(),
            session_id_prefix: "sess-clean".to_owned(),
            ..SanitizeOptions::default()
        },
    )
    .unwrap();

    // Every sensitive literal must be completely absent from the sanitized fixture.
    for forbidden in [
        "run-real-secret-99",
        "real-uuid-abcdef123456",
        "super-secret-api-key",
        "eyJhbGciOiJIUzI1NiJ9",
        fake_gh_pat.as_str(),
        fake_board_tok.as_str(),
        "/Users/alice",
        "alice@private.corp",
    ] {
        assert!(
            !sanitized.contains(forbidden),
            "sanitized transcript leaked `{forbidden}`:\n{sanitized}"
        );
    }

    // Safe replacements and ACP token telemetry keys must remain intact.
    assert!(sanitized.contains("sess-clean-1"));
    assert!(sanitized.contains("/workspace/repo/src/lib.rs"));
    assert!(sanitized.contains("/workspace/home/.config/secrets.toml"));
    assert!(sanitized.contains("user@example.com"));
    assert!(sanitized.contains("Bearer [REDACTED]"));
    assert!(sanitized.contains("[REDACTED_TOKEN]"));
    assert!(sanitized.contains("\"inputTokens\":5000"));
    assert!(sanitized.contains("\"cachedReadTokens\":15000"));

    // Sanitized JSONL must replay cleanly through production AcpRunner + LocalDb.
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let workdir = dir.path().join("workdir");
    std::fs::create_dir_all(&workdir).unwrap();
    let db = LocalDb::open_for_home(&home).unwrap();
    let transport = Arc::new(ReplayAcpTransport::from_jsonl(&sanitized).unwrap());
    let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db)
        .with_clock(fixed_clock("2026-12-28T15:00:00Z"))
        .with_transport(transport);

    let handle = runner
        .spawn(
            &RunSpec {
                run_id: "run-sanitized-replay".to_owned(),
                title: "Sanitized replay check".to_owned(),
                prompt: "Verify sanitized replay".to_owned(),
                model: None,
                worktree: None,
                metadata: BTreeMap::new(),
            },
            &workdir,
        )
        .await
        .unwrap();
    assert_eq!(handle.native_id, "sess-clean-1");
    wait_for(Duration::from_secs(5), || async {
        runner.status(&handle).await.unwrap().state == RunnerState::Idle
    })
    .await;
    assert_eq!(
        runner.collect_token_usage(&handle).await,
        Some(RunTokenUsage {
            tokens_in: 20_000,
            cached_tokens: 15_000,
            tokens_out: 320,
            reasoning_tokens: 110,
        })
    );
}

#[test]
fn sanitizer_handles_multibyte_utf8_around_token_and_path_boundaries() {
    let fake_gh_pat = format!("{}{}", "ghp_", "9876543210fedcba987654");
    let fake_board_tok = format!("{}{}", "board_tok_", "fedcba0987654321");
    // Exercise multi-byte UTF-8 characters (em-dash, ellipsis, box-drawing, CJK, emoji)
    // specifically aligned so byte index `i + 7` lands inside multi-byte sequences
    // (e.g. "abcdef—" where '—' spans bytes 6..9), alongside Bearer and prefixed tokens.
    let multibyte_text = format!(
        "abcdef— 123456… ─你好世界🚀✨ 状态：bearer eyJhbGciOiJIUzI1NiJ9.payload.sig—完成 —{fake_gh_pat}… ({fake_board_tok}) /Users/alice/docs/笔记.md alice@private.corp"
    );
    let record = serde_json::json!({
        "at": "2026-12-28T15:30:00Z",
        "dir": "agent",
        "run_id": "run-utf8-raw",
        "session_id": "sess-utf8-raw",
        "payload": {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sess-utf8-raw",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {
                        "type": "text",
                        "text": multibyte_text,
                    }
                }
            }
        }
    })
    .to_string();

    let sanitized = sanitize_transcript_jsonl(&record, &SanitizeOptions::default()).unwrap();

    for forbidden in [
        "run-utf8-raw",
        "sess-utf8-raw",
        "eyJhbGciOiJIUzI1NiJ9",
        fake_gh_pat.as_str(),
        fake_board_tok.as_str(),
        "/Users/alice",
        "alice@private.corp",
    ] {
        assert!(
            !sanitized.contains(forbidden),
            "sanitized UTF-8 transcript leaked `{forbidden}`:\n{sanitized}"
        );
    }

    let parsed: Value = serde_json::from_str(sanitized.trim()).unwrap();
    let text = parsed
        .pointer("/payload/params/update/content/text")
        .and_then(Value::as_str)
        .unwrap();
    assert!(text.contains("abcdef— 123456… ─你好世界🚀✨"));
    assert!(text.contains("状态：Bearer [REDACTED]—完成"));
    assert!(text.contains("—[REDACTED_TOKEN]… ([REDACTED_TOKEN])"));
    assert!(text.contains("/workspace/home/docs/笔记.md"));
    assert!(text.contains("user@example.com"));
}

#[tokio::test]
async fn mid_turn_crash_and_session_load_fallback_replay_preserve_trail_and_failure_detail() {
    // Part A: mid-turn crash (transcript ends before prompt response with stderr diagnostics).
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let workdir = dir.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();
        let db = LocalDb::open_for_home(&home).unwrap();

        let crash_jsonl = [
            r#"{"at":"2026-12-28T16:00:00Z","dir":"client","run_id":"run-crash","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}}"#,
            r#"{"at":"2026-12-28T16:00:01Z","dir":"agent","run_id":"run-crash","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}}"#,
            r#"{"at":"2026-12-28T16:00:02Z","dir":"client","run_id":"run-crash","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace/repo","mcpServers":[]}}}"#,
            r#"{"at":"2026-12-28T16:00:03Z","dir":"agent","run_id":"run-crash","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-crash-1"}}}"#,
            r#"{"at":"2026-12-28T16:00:04Z","dir":"client","run_id":"run-crash","session_id":"sess-crash-1","payload":{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"sess-crash-1","prompt":[{"type":"text","text":"Do work"}]}}}"#,
            r#"{"at":"2026-12-28T16:00:05Z","dir":"stderr","run_id":"run-crash","session_id":"sess-crash-1","payload":{"line":"fatal: unexpected EOF from upstream backend"}}"#,
        ]
        .join("\n");

        let transport = Arc::new(ReplayAcpTransport::from_jsonl(&crash_jsonl).unwrap());
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db.clone())
            .with_clock(fixed_clock("2026-12-28T16:00:00Z"))
            .with_cancel_grace(Duration::from_millis(50))
            .with_transport(transport);

        let handle = runner
            .spawn(
                &RunSpec {
                    run_id: "run-crash-1".to_owned(),
                    title: "Crash replay".to_owned(),
                    prompt: "Do work".to_owned(),
                    model: None,
                    worktree: None,
                    metadata: BTreeMap::new(),
                },
                &workdir,
            )
            .await
            .unwrap();
        wait_for(Duration::from_secs(5), || async {
            runner.status(&handle).await.unwrap().state == RunnerState::Failed
        })
        .await;

        let st = runner.status(&handle).await.unwrap();
        assert!(
            st.reason.as_deref().is_some_and(
                |r| r.contains("ACP process exited mid-turn") && r.contains("exit status: 1")
            ),
            "unexpected crash reason: {:?}",
            st.reason
        );
        assert_eq!(
            db.get_local_run("run-crash-1").unwrap().unwrap().state,
            LocalRunState::Failed
        );
    }

    // Part B: multi-spawn `session/load` error triggers Trail Rule record + fallback to `session/new`.
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let workdir = dir.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();
        let db = LocalDb::open_for_home(&home).unwrap();

        let fallback_jsonl = [
            r#"{"at":"2026-12-28T16:10:00Z","dir":"client","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}}"#,
            r#"{"at":"2026-12-28T16:10:01Z","dir":"agent","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}}"#,
            r#"{"at":"2026-12-28T16:10:02Z","dir":"client","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace/repo","mcpServers":[]}}}"#,
            r#"{"at":"2026-12-28T16:10:03Z","dir":"agent","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-fb-1"}}}"#,
            r#"{"at":"2026-12-28T16:10:04Z","dir":"client","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"sess-fb-1","prompt":[{"type":"text","text":"Turn 1"}]}}}"#,
            r#"{"at":"2026-12-28T16:10:05Z","dir":"agent","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}}"#,
            // Spawn 2: session/load rejected -> fallback to session/new -> Turn 2 completes.
            r#"{"at":"2026-12-28T16:11:00Z","dir":"client","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}}"#,
            r#"{"at":"2026-12-28T16:11:01Z","dir":"agent","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}}"#,
            r#"{"at":"2026-12-28T16:11:02Z","dir":"client","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"sess-fb-1","cwd":"/workspace/repo","mcpServers":[]}}}"#,
            r#"{"at":"2026-12-28T16:11:03Z","dir":"agent","run_id":"run-fb","session_id":"sess-fb-1","payload":{"jsonrpc":"2.0","id":2,"error":{"code":-32601,"message":"session/load unsupported"}}}"#,
            r#"{"at":"2026-12-28T16:11:04Z","dir":"client","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":3,"method":"session/new","params":{"cwd":"/workspace/repo","mcpServers":[]}}}"#,
            r#"{"at":"2026-12-28T16:11:05Z","dir":"agent","run_id":"run-fb","session_id":null,"payload":{"jsonrpc":"2.0","id":3,"result":{"sessionId":"sess-fb-2"}}}"#,
            r#"{"at":"2026-12-28T16:11:06Z","dir":"client","run_id":"run-fb","session_id":"sess-fb-2","payload":{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"sess-fb-2","prompt":[{"type":"text","text":"Turn 2"}]}}}"#,
            r#"{"at":"2026-12-28T16:11:07Z","dir":"agent","run_id":"run-fb","session_id":"sess-fb-2","payload":{"jsonrpc":"2.0","id":4,"result":{"stopReason":"end_turn"}}}"#,
        ]
        .join("\n");

        let transport = Arc::new(ReplayAcpTransport::from_jsonl(&fallback_jsonl).unwrap());
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home.clone(), db.clone())
            .with_clock(fixed_clock("2026-12-28T16:10:00Z"))
            .with_transport(Arc::clone(&transport) as _);

        let handle = runner
            .spawn(
                &RunSpec {
                    run_id: "run-fb-1".to_owned(),
                    title: "Fallback replay".to_owned(),
                    prompt: "Turn 1".to_owned(),
                    model: None,
                    worktree: None,
                    metadata: BTreeMap::new(),
                },
                &workdir,
            )
            .await
            .unwrap();
        wait_for(Duration::from_secs(5), || async {
            db.get_local_run("run-fb-1")
                .unwrap()
                .is_some_and(|r| r.state == LocalRunState::Finished)
        })
        .await;

        runner
            .send(&handle, &SteerMessage::new("Turn 2"))
            .await
            .unwrap();
        wait_for(Duration::from_secs(5), || async {
            let st = runner.status(&handle).await.unwrap();
            st.state == RunnerState::Idle && st.runs == Some(2)
        })
        .await;

        assert_eq!(transport.spawn_count(), 2);
        assert!(transport.saw_method("session/load"));
        assert_eq!(
            db.get_local_run("run-fb-1")
                .unwrap()
                .unwrap()
                .session_id
                .as_deref(),
            Some("sess-fb-2")
        );
        let fallback_trail =
            std::fs::read_to_string(home.state_dir().join("acp-fallbacks.jsonl")).unwrap();
        assert!(fallback_trail.contains("session_load_unsupported"));
        assert!(fallback_trail.contains("sess-fb-1"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_ready_wakes_deterministically_on_multi_thread_when_notified_polled_late() {
    // Case A: `ready_fut` is pinned before `runner.spawn()` without calling `enable()`, and is
    // only polled after `WaitForCancel` has already fired on a worker thread.
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let workdir = dir.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();
        let db = LocalDb::open_for_home(&home).unwrap();

        let cancel_ready = Arc::new(Notify::new());
        let transport = Arc::new(
            ReplayAcpTransport::from_file(&fixture_path("cancel_live_mid_turn.jsonl"))
                .unwrap()
                .with_cancel_ready(Arc::clone(&cancel_ready)),
        );
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db)
            .with_clock(fixed_clock("2026-12-28T12:30:00Z"))
            .with_cancel_grace(Duration::from_millis(50))
            .with_transport(Arc::clone(&transport) as _);

        let ready_fut = cancel_ready.notified();
        tokio::pin!(ready_fut);
        let handle = runner
            .spawn(
                &RunSpec {
                    run_id: "run-mt-pinned-late".to_owned(),
                    title: "Multi-thread late-polled pinned cancel_ready".to_owned(),
                    prompt: "Long running verification sweep.".to_owned(),
                    model: None,
                    worktree: None,
                    metadata: BTreeMap::new(),
                },
                &workdir,
            )
            .await
            .unwrap();

        // Wait until the final pre-cancel `usage_update` step has been flushed and processed, then
        // yield briefly so `drive_replay_spawn` reaches `WaitForCancel` before `ready_fut` is
        // polled.
        wait_for(Duration::from_secs(5), || async {
            runner.collect_token_usage(&handle).await.is_some()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        tokio::time::timeout(Duration::from_secs(2), ready_fut)
            .await
            .expect("pinned notified() must wake from stored permit even when polled late");

        runner
            .cancel(&handle, "multi-thread late-polled cancel")
            .await
            .unwrap();
        assert!(transport.saw_method("session/cancel"));
        assert!(transport.observations()[0].cancel_received);
        assert_eq!(
            runner.status(&handle).await.unwrap().state,
            RunnerState::Cancelled
        );
    }

    // Case B: `cancel_ready.notified().await` is created strictly after `WaitForCancel` fires.
    {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let workdir = dir.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();
        let db = LocalDb::open_for_home(&home).unwrap();

        let cancel_ready = Arc::new(Notify::new());
        let transport = Arc::new(
            ReplayAcpTransport::from_file(&fixture_path("cancel_live_mid_turn.jsonl"))
                .unwrap()
                .with_cancel_ready(Arc::clone(&cancel_ready)),
        );
        let runner = AcpRunner::new(AcpRunnerConfig::default(), home, db)
            .with_clock(fixed_clock("2026-12-28T12:30:00Z"))
            .with_cancel_grace(Duration::from_millis(50))
            .with_transport(Arc::clone(&transport) as _);

        let handle = runner
            .spawn(
                &RunSpec {
                    run_id: "run-mt-post-fire".to_owned(),
                    title: "Multi-thread post-fire cancel_ready".to_owned(),
                    prompt: "Long running verification sweep.".to_owned(),
                    model: None,
                    worktree: None,
                    metadata: BTreeMap::new(),
                },
                &workdir,
            )
            .await
            .unwrap();

        wait_for(Duration::from_secs(5), || async {
            runner.collect_token_usage(&handle).await.is_some()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        tokio::time::timeout(Duration::from_secs(2), cancel_ready.notified())
            .await
            .expect("notified().await created after WaitForCancel must wake from stored permit");

        runner
            .cancel(&handle, "multi-thread post-fire cancel")
            .await
            .unwrap();
        assert!(transport.saw_method("session/cancel"));
        assert!(transport.observations()[0].cancel_received);
        assert_eq!(
            runner.status(&handle).await.unwrap().state,
            RunnerState::Cancelled
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_spawns_keep_spawn_index_aligned_with_observations() {
    const SPAWN_COUNT: usize = 16;

    let mut lines = Vec::with_capacity(SPAWN_COUNT * 2);
    for i in 0..SPAWN_COUNT {
        lines.push(format!(
            r#"{{"at":"2026-12-28T17:00:{i:02}Z","dir":"client","run_id":"run-c-{i}","session_id":null,"payload":{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":1}}}}}}"#
        ));
        lines.push(format!(
            r#"{{"at":"2026-12-28T17:00:{i:02}Z","dir":"agent","run_id":"run-c-{i}","session_id":null,"payload":{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}}}"#
        ));
    }
    let transport = Arc::new(ReplayAcpTransport::from_jsonl(&lines.join("\n")).unwrap());

    let dir = tempfile::tempdir().unwrap();
    let workdir = Arc::new(dir.path().to_path_buf());
    let config = Arc::new(AcpRunnerConfig::default());
    let barrier = Arc::new(Barrier::new(SPAWN_COUNT));

    let mut handles = Vec::with_capacity(SPAWN_COUNT);
    for i in 0..SPAWN_COUNT {
        let transport = Arc::clone(&transport);
        let workdir = Arc::clone(&workdir);
        let config = Arc::clone(&config);
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let run_id = format!("concurrent-run-{i}");
            let env = BTreeMap::new();
            barrier.wait().await;
            let mut streams = transport
                .spawn(AcpSpawnRequest {
                    workdir: workdir.as_path(),
                    run_id: &run_id,
                    env: &env,
                    board_agent: None,
                    board_task: None,
                    config: &config,
                })
                .unwrap();
            let cancel_msg = format!(
                "{{\"jsonrpc\":\"2.0\",\"method\":\"session/cancel\",\"params\":{{\"tag\":\"{run_id}\"}}}}\n"
            );
            streams.stdin.write_all(cancel_msg.as_bytes()).await.unwrap();
            streams.stdin.flush().await.unwrap();
            streams.stdin.shutdown().await.unwrap();
            let _ = streams.control.teardown(Duration::from_millis(50)).await;
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // Exhausted spawn fails without mutating spawn_count or observations.
    let extra_env = BTreeMap::new();
    assert!(
        transport
            .spawn(AcpSpawnRequest {
                workdir: workdir.as_path(),
                run_id: "overflow-run",
                env: &extra_env,
                board_agent: None,
                board_task: None,
                config: &config,
            })
            .is_err()
    );

    let observations = transport.observations();
    assert_eq!(transport.spawn_count(), SPAWN_COUNT);
    assert_eq!(observations.len(), SPAWN_COUNT);
    for (idx, obs) in observations.iter().enumerate() {
        assert_eq!(obs.spawn_index, idx);
        assert!(obs.teardown_called);
        assert!(obs.cancel_received);
        assert!(
            obs.client_messages.iter().any(|msg| {
                msg.pointer("/params/tag").and_then(Value::as_str) == Some(obs.run_id.as_str())
            }),
            "observation #{idx} for {} missing its own tagged cancel message: {:?}",
            obs.run_id,
            obs.client_messages
        );
    }
}
