//! End-to-end integration tests for Layer-3-agnostic task surfacing (`agent-board-1067`):
//! - Verified end-to-end with `T3RpcHost<T3Cli>` (fake `t3` CLI) against a real in-process
//!   `board-server`, real local git repository + existing worker worktree (`task/<id>`),
//!   lossless ACP transcript file, open `ask_user`, handoff, and active managed ACP run.
//! - Verifies shared `main` is never touched, takeover brief carries task/ask/handoff/diff/
//!   transcript context, task ownership transfers cleanly to the interactive session with a
//!   durable Trail Rule note, active managed run receives a cancel wake, autopilot dispatch
//!   is held while owned interactively, and settling the interactive thread cleanly releases
//!   the task (to `open` when asks are resolved, or `blocked` when open asks remain).
//! - Verifies optional `[interactive_host] auto_surface_ask_reasons` policy and Layer-3-agnostic
//!   operation with a non-T3 `MockOrcaHost` + `board task surface` CLI parsing.

#![allow(clippy::disallowed_methods)]

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use board::cli::{Cli, Command as CliCommand, try_parse_from};
use board::client::{Client, LeaseQuery};
use board::config::{Config, Home, InteractiveHostConfig, InteractiveHostKind};
use board::daemon::{Daemon, Shutdown, device_rpc};
use board::identity::RepoInfo;
use board::interactive_host::t3::rpc_host;
use board::interactive_host::{
    HostCapabilities, InteractiveHost, LaunchOptions, RecentMessages, SessionDetail, SessionInfo,
};
use board::ops::Ctx;
use board::t3::{SendMode, T3Cli};
use board::task_surface::{TaskCommand, format_surface_output};
use board_proto::{
    AgentId, AgentRole, AgentSource, AskKind, BoardSlug, CreateAsk, CreateBoard, CreateLeases,
    CreateRun, CreateTask, DeviceHeartbeat, DeviceName, DispatchClaimRequest, EventType, Priority,
    PutHandoff, RegisterAgent, RunKind, RunOrigin, RunState, Runtime, SurfaceTaskRequest,
    TaskStatus, UpdateRun, UpdateTask,
};
use board_server::{AppState, Clock as _, Db, ManualClock, ServerConfig};
use chrono::Utc;
use futures_util::future::BoxFuture;
use tokio::net::TcpListener;
use tokio::sync::watch;

struct TestServer {
    base_url: String,
    user_token: String,
    device_token: String,
    clock: Arc<ManualClock>,
    _task: tokio::task::JoinHandle<()>,
}

async fn start_server(dir: &Path, device_name: &str) -> TestServer {
    let db_path = dir.join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let device_token =
        board_server::create_device(&db_path, &device_name.parse::<DeviceName>().unwrap(), false)
            .unwrap();
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::clone(&clock) as Arc<_>);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });
    TestServer {
        base_url: format!("http://{addr}"),
        user_token,
        device_token,
        clock,
        _task: task,
    }
}

fn git_ok(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_git_repo_with_worker_worktree(root: &Path, task_branch: &str) -> (PathBuf, PathBuf) {
    let repo = root.join("agent-board");
    std::fs::create_dir_all(&repo).unwrap();
    git_ok(&repo, &["init", "-b", "main"]);
    git_ok(&repo, &["config", "user.name", "Test"]);
    git_ok(&repo, &["config", "user.email", "test@example.com"]);
    std::fs::write(repo.join("README.md"), "# demo\n").unwrap();
    git_ok(&repo, &["add", "."]);
    git_ok(&repo, &["commit", "-m", "initial"]);

    let wt = root.join("worker-wt");
    git_ok(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            task_branch,
            wt.to_str().unwrap(),
            "main",
        ],
    );
    std::fs::write(wt.join("feature.rs"), "pub fn work() {}\n").unwrap();
    git_ok(&wt, &["add", "feature.rs"]);
    git_ok(&wt, &["commit", "-m", "wip worker commit"]);
    // Also leave an uncommitted change in the worker worktree so takeover brief captures it.
    std::fs::write(wt.join("uncommitted.txt"), "draft notes\n").unwrap();
    (repo, wt)
}

#[cfg(unix)]
#[tokio::test]
async fn surface_task_end_to_end_with_t3_host_worktree_ask_handoff_transcript_and_autopilot_hold() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir().join("transcripts")).unwrap();

    let server = start_server(dir.path(), "mac-pro").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();

    let board_slug: BoardSlug = "demo".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Demo Board".into(),
            goal: "Ship sovereign cockpit handoff".into(),
            repos: vec!["github.com/syz51/agent-board".into()],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:run-surface-worker".parse().unwrap();
    let acp_client = dev_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("ACP Worker".into()),
            repo: Some("github.com/syz51/agent-board".into()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    let task = acp_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Design new cockpit surface".into(),
            body: "Detailed task body for interactive steering.".into(),
            acceptance: "Passes cargo test and web check.".into(),
            priority: Priority::P1,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: acp_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: Some("github.com/syz51/agent-board".into()),
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let task_branch = format!("task/{}", task.id);
    let (repo_path, worker_wt) = init_git_repo_with_worker_worktree(dir.path(), &task_branch);

    // Refresh ACP worker registration with its branch and worktree, claim task, write handoff,
    // create active managed run, write lossless JSONL transcript, create open ask, and park blocked.
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("ACP Worker".into()),
            repo: Some("github.com/syz51/agent-board".into()),
            branch: Some(task_branch.clone()),
            cwd: Some(worker_wt.display().to_string()),
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    let claimed = acp_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();

    acp_client
        .put_handoff(
            &acp_agent,
            &PutHandoff {
                now: "Implemented core worktree inspection in feature.rs".into(),
                next: "Need user decision on deep-link format before finalizing".into(),
                blockers: "Waiting on ask about design choice".into(),
                version: None,
            },
        )
        .await
        .unwrap();

    let created_run = dev_client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(board_slug.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: device.clone(),
            runner: "acp".into(),
            agent_id: Some(acp_agent.clone()),
            worktree_branch: Some(task_branch.clone()),
            cwd: Some(worker_wt.display().to_string()),
            title: Some("worker run".into()),
            attach_hint: None,
            cost_units: 2,
            state: Some(RunState::Running),
            lease_ttl_secs: Some(180),
            lease_expires_at: None,
            policy_version: None,
            conflict_keys: vec![],
        })
        .await
        .unwrap();
    dev_client
        .update_run(
            &created_run.id,
            &UpdateRun {
                state: Some(RunState::WaitingExternal),
                ..UpdateRun::default()
            },
        )
        .await
        .unwrap();

    let transcript_file = home
        .state_dir()
        .join("transcripts")
        .join(format!("{}.jsonl", created_run.id));
    std::fs::write(
        &transcript_file,
        "{\"dir\":\"agent\",\"payload\":{\"method\":\"session/update\"}}\n",
    )
    .unwrap();

    let ask = acp_client
        .create_ask(&CreateAsk {
            board: board_slug.clone(),
            task: Some(task.id.clone()),
            agent: acp_agent.clone(),
            kind: AskKind::Decision,
            question: "Should the cockpit link prefer https or custom scheme?\nReason: design"
                .into(),
            options: vec![
                "Prefer https with fallback".into(),
                "Always custom scheme".into(),
            ],
            change: None,
        })
        .await
        .unwrap()
        .ask;

    acp_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(acp_agent.clone().into()),
                version: claimed.version,
                status: Some(TaskStatus::Blocked),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: Some(format!("waiting on ask #{}", ask.id)),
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
            },
        )
        .await
        .unwrap();

    // Heartbeat the device so it advertises `device-rpc-v1` and this repo.
    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                capabilities: vec![],
                runners: vec!["t3".into(), "acp".into()],
                repos: vec!["github.com/syz51/agent-board".into()],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    // Fake `t3` CLI wrapped in real `T3RpcHost<T3Cli>`.
    // Use a distinct newly-created T3 worktree and branch (not the prior ACP worker's `worker_wt`)
    // to verify `handle_task_surface_rpc_at` reads and records the new session's real worktree.
    let t3_wt = dir.path().join("t3-surface-wt");
    std::fs::create_dir_all(&t3_wt).unwrap();
    let t3_branch = format!("{task_branch}-surfaced");
    let args_log = dir.path().join("t3-start-args.txt");
    let prompt_log = dir.path().join("t3-start-prompt.txt");
    let show_log = dir.path().join("t3-show-calls.txt");
    let settled_flag = dir.path().join("t3-settled.flag");
    let fake_t3 = dir.path().join("t3");
    common::script::write_script(
        &fake_t3,
        &format!(
            r#"#!/bin/sh
cmd="$1 $2"
shift 2
case "$cmd" in
  "thread start")
    printf '%s\n' "$@" > '{}'
    cat > '{}'
    echo '{{"threadId":"thr-surface-1"}}'
    ;;
  "thread show")
    echo "show" >> '{}'
    if [ -f '{}' ]; then
      settled="true"
      status="idle"
    else
      settled="false"
      status="running"
    fi
    echo "{{\"thread\":{{\"threadId\":\"thr-surface-1\",\"title\":\"Surfaced\",\"status\":\"$status\",\"activeRunId\":null,\"runCount\":1,\"archived\":false,\"settled\":$settled,\"worktreePath\":\"{}\",\"branch\":\"{}\",\"link\":\"https://app.t3.codes/threads/env-1/thr-surface-1\"}},\"messages\":[]}}"
    ;;
  *)
    echo "unexpected t3 cmd: $cmd" >&2
    exit 1
    ;;
esac
"#,
            args_log.display(),
            prompt_log.display(),
            show_log.display(),
            settled_flag.display(),
            t3_wt.display(),
            t3_branch
        ),
    );

    let mut cfg = Config {
        server: Some(server.base_url.clone()),
        device: Some(device.clone()),
        t3_bin: Some(fake_t3.clone()),
        ..Config::default()
    };
    cfg.projects
        .insert("github.com/syz51/agent-board".into(), repo_path.clone());

    let t3_host: Arc<dyn InteractiveHost> = rpc_host(T3Cli::locate(Some(&fake_t3)));
    let (_cfg_tx, cfg_rx) = watch::channel(cfg.clone());
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        dev_client.clone(),
        device.clone(),
        cfg_rx,
        Some(Arc::clone(&t3_host)),
        home.clone(),
        shutdown,
    );

    // Surface the task via `POST /v1/tasks/{id}/surface` (same endpoint used by CLI and Web UI).
    let resp = user_client
        .surface_task(
            &task.id,
            &SurfaceTaskRequest {
                device: None,
                ask_id: Some(ask.id),
            },
        )
        .await
        .unwrap();

    assert_eq!(resp.device, device);
    assert_eq!(resp.host_kind, "t3");
    assert_eq!(resp.session_id, "thr-surface-1");
    assert_eq!(resp.agent_id.as_str(), "t3:thr-surface-1");
    assert_eq!(
        resp.deep_link.as_deref(),
        Some("https://app.t3.codes/threads/env-1/thr-surface-1")
    );
    // Must record the newly created T3 session worktree & branch (not the stale ACP `worker_wt`),
    // and invoke `t3 thread show` only once via `read_session`.
    assert_eq!(resp.worktree.as_deref(), Some(t3_wt.to_str().unwrap()));
    assert_ne!(resp.worktree.as_deref(), Some(worker_wt.to_str().unwrap()));
    assert_eq!(resp.branch.as_deref(), Some(t3_branch.as_str()));
    assert_eq!(
        std::fs::read_to_string(&show_log).unwrap().lines().count(),
        1,
        "surface should invoke `t3 thread show` once via read_session"
    );
    let agents = user_client.agents(None).await.unwrap();
    let surfaced_agent = agents
        .iter()
        .find(|a| a.id == resp.agent_id)
        .expect("registered surfaced T3 agent");
    assert_eq!(
        surfaced_agent.cwd.as_deref(),
        Some(t3_wt.to_str().unwrap()),
        "registered interactive agent cwd must match the newly created T3 worktree"
    );
    assert_eq!(
        surfaced_agent.branch.as_deref(),
        Some(t3_branch.as_str()),
        "registered interactive agent branch must match the newly created T3 branch"
    );
    assert_eq!(
        resp.transcript_path.as_deref(),
        Some(transcript_file.to_str().unwrap())
    );
    assert_eq!(resp.ask_id, Some(ask.id));
    assert_eq!(resp.previous_owner.as_ref(), Some(&acp_agent));
    assert!(resp.note_id.is_some());
    assert_eq!(resp.task.status, TaskStatus::Doing);
    assert_eq!(resp.task.owner.as_ref(), Some(&resp.agent_id));
    assert_eq!(resp.task.blocked_reason, None);

    // Shared `main` checkout MUST remain completely untouched and clean.
    assert_eq!(
        git_ok(&repo_path, &["branch", "--show-current"]).trim(),
        "main"
    );
    assert_eq!(git_ok(&repo_path, &["status", "--porcelain"]).trim(), "");

    // Verify `T3Host` received `--worktree task/<id>` (never `--local`) and full takeover brief.
    let recorded_args = std::fs::read_to_string(&args_log).unwrap();
    assert!(
        recorded_args.contains("--worktree") && recorded_args.contains(&task_branch),
        "expected T3 launch to base on existing worker branch {task_branch}, got args:\n{recorded_args}"
    );
    assert!(
        !recorded_args.contains("--local"),
        "T3 launch must never use --local on shared main, got args:\n{recorded_args}"
    );

    let brief = std::fs::read_to_string(&prompt_log).unwrap();
    assert!(brief.contains(&task.id.to_string()));
    assert!(brief.contains("Should the cockpit link prefer https or custom scheme?"));
    assert!(brief.contains("Implemented core worktree inspection in feature.rs"));
    assert!(brief.contains("feature.rs"));
    assert!(brief.contains("uncommitted.txt"));
    assert!(brief.contains(transcript_file.to_str().unwrap()));

    // Verify durable Trail Rule note was recorded on the task.
    let detail = user_client.task(&task.id).await.unwrap();
    let note = detail
        .notes
        .iter()
        .find(|n| Some(n.id) == resp.note_id)
        .expect("durable surface Trail Rule note");
    assert!(note.text.contains("thr-surface-1"));
    assert!(
        note.text
            .contains("https://app.t3.codes/threads/env-1/thr-surface-1")
    );
    assert!(
        note.text.contains(t3_wt.to_str().unwrap()),
        "Trail Rule note must record the newly created T3 worktree, got:\n{}",
        note.text
    );
    assert!(
        !note.text.contains(worker_wt.to_str().unwrap()),
        "Trail Rule note must not record the stale ACP worker worktree, got:\n{}",
        note.text
    );
    assert!(note.text.contains(transcript_file.to_str().unwrap()));

    // Verify the previous active managed ACP run received a `cancel` sticky wake.
    let wakes = dev_client.list_device_wakes(&device).await.unwrap();
    assert!(
        wakes
            .iter()
            .any(|w| w.run_id.as_ref() == Some(&created_run.id) && w.kind == "cancel"),
        "expected cancel sticky wake for superseded ACP run, got {wakes:?}"
    );

    // Verify autopilot dispatch is HELD (does not claim the surfaced task while owned interactively).
    let claim_resp = dev_client
        .dispatch_claim(&DispatchClaimRequest {
            device: device.clone(),
            free_units: 4,
            runners: vec!["acp".into(), "t3".into()],
            capabilities: vec![],
            repos: vec!["github.com/syz51/agent-board".into()],
            supported_kinds: vec![RunKind::Worker],
            quota_bucket: None,
            max_claims: Some(4),
        })
        .await
        .unwrap();
    assert!(
        claim_resp
            .claimed
            .iter()
            .all(|c| c.run.task_id.as_ref() != Some(&task.id)),
        "autopilot must not dispatch surfaced task while owned interactively: {:?}",
        claim_resp.claimed
    );

    // Now test clean release when the interactive session settles:
    // Case A: settle while open ask is still unanswered -> parks as `blocked` (not spinning autopilot).
    std::fs::write(&settled_flag, "1").unwrap();
    server.clock.advance(chrono::TimeDelta::seconds(30));
    let mut daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: home.clone(),
            config: cfg.clone(),
            client: dev_client.clone(),
            device: device.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        Some(Arc::clone(&t3_host)),
        None,
    );
    daemon.reconcile_local_t3_agents(server.clock.now()).await;

    let after_unanswered_settle = user_client.task(&task.id).await.unwrap();
    assert_eq!(after_unanswered_settle.task.status, TaskStatus::Blocked);
    assert!(
        after_unanswered_settle
            .task
            .blocked_reason
            .as_deref()
            .unwrap_or("")
            .contains(&format!("ask #{}", ask.id))
    );

    // Case B: surface again, answer the ask, settle the thread -> releases cleanly to `open` for autopilot!
    std::fs::remove_file(&settled_flag).unwrap();
    let resp2 = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp2.task.status, TaskStatus::Doing);
    assert_eq!(resp2.task.owner.as_ref(), Some(&resp2.agent_id));

    user_client
        .answer(ask.id, "Prefer https with fallback")
        .await
        .unwrap();
    std::fs::write(&settled_flag, "1").unwrap();
    server.clock.advance(chrono::TimeDelta::seconds(30));
    daemon.reconcile_local_t3_agents(server.clock.now()).await;

    let after_resolved_settle = user_client.task(&task.id).await.unwrap();
    assert_eq!(after_resolved_settle.task.status, TaskStatus::Open);
    assert_eq!(after_resolved_settle.task.owner, None);
    assert!(
        after_resolved_settle
            .notes
            .iter()
            .any(|n| n.text.contains("released") && n.text.contains("back to open for autopilot")),
        "expected durable Trail Rule release note"
    );

    stopper.stop();
    let _ = rpc_handle.await;
}

#[cfg(unix)]
#[tokio::test]
async fn surface_task_cli_binary_multi_device_fallback_and_validation_guards() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let acp_dev_token =
        board_server::create_device(&db_path, &"pure-acp".parse::<DeviceName>().unwrap(), false)
            .unwrap();
    let t3_dev_token =
        board_server::create_device(&db_path, &"mac-t3".parse::<DeviceName>().unwrap(), false)
            .unwrap();

    let clock = Arc::new(ManualClock::new(Utc::now()));
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::clone(&clock) as Arc<_>);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let user_client = Client::new(&base_url, user_token.clone(), None, None).unwrap();
    let acp_dev_client = Client::new(&base_url, acp_dev_token.clone(), None, None).unwrap();
    let t3_dev_client = Client::new(&base_url, t3_dev_token.clone(), None, None).unwrap();
    let acp_dev: DeviceName = "pure-acp".parse().unwrap();
    let t3_dev: DeviceName = "mac-t3".parse().unwrap();

    let board_slug: BoardSlug = "fleet".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Fleet Board".into(),
            goal: "Verify fallback and CLI".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![acp_dev.clone(), t3_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let worker_agent: AgentId = "acp:worker-1".parse().unwrap();
    let worker_client = acp_dev_client.with_agent(Some(worker_agent.clone()));
    worker_client
        .register(&RegisterAgent {
            id: worker_agent.clone(),
            runtime: Runtime::Acp,
            device: acp_dev.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    let task = worker_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Fallback surface target".into(),
            body: "Should skip pure-acp and surface on mac-t3.".into(),
            acceptance: "Surfaced cleanly.".into(),
            priority: Priority::P2,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: worker_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    // 1. Ordinary worker agent token is forbidden from surfacing a task.
    let worker_err = worker_client
        .surface_task(
            &task.id,
            &SurfaceTaskRequest {
                device: Some(acp_dev.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        board::client::error_code(&worker_err),
        Some(board_proto::ErrorCode::Forbidden)
    );

    // 2. Heartbeat both devices: pure-acp (higher free_units, NoopHost) and mac-t3 (T3Host).
    acp_dev_client
        .device_heartbeat(
            &acp_dev,
            &DeviceHeartbeat {
                os: Some("linux".into()),
                arch: Some("x86_64".into()),
                capacity: None,
                free_units: Some(16),
                capabilities: vec![],
                runners: vec!["acp".into()],
                repos: vec![],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();
    t3_dev_client
        .device_heartbeat(
            &t3_dev,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                capabilities: vec![],
                runners: vec!["t3".into(), "acp".into()],
                repos: vec![],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let project_dir = dir.path().join("fleet-proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    let fake_t3 = dir.path().join("t3-bin");
    common::script::write_script(
        &fake_t3,
        r#"#!/bin/sh
cmd="$1 $2"
shift 2
case "$cmd" in
  "thread start")
    cat > /dev/null
    echo '{"threadId":"thr-fallback-7"}'
    ;;
  "thread show")
    echo '{"thread":{"threadId":"thr-fallback-7","title":"Fallback","status":"running","activeRunId":"r1","runCount":1,"archived":false,"settled":false,"link":"https://app.t3.codes/threads/env-2/thr-fallback-7"},"messages":[]}'
    ;;
  *)
    exit 1
    ;;
esac
"#,
    );

    let acp_home = Home::at(dir.path().join("acp-home"));
    let t3_home = Home::at(dir.path().join("t3-home"));
    std::fs::create_dir_all(acp_home.state_dir()).unwrap();
    std::fs::create_dir_all(t3_home.state_dir()).unwrap();

    let acp_cfg = Config {
        device: Some(acp_dev.clone()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::None,
            ..Default::default()
        }),
        ..Config::default()
    };
    let mut t3_cfg = Config {
        device: Some(t3_dev.clone()),
        t3_bin: Some(fake_t3.clone()),
        ..Config::default()
    };
    t3_cfg
        .board_projects
        .insert(board_slug.clone(), project_dir.clone());

    let (_tx1, rx1) = watch::channel(acp_cfg);
    let (_tx2, rx2) = watch::channel(t3_cfg);
    let (stopper1, shutdown1) = Shutdown::manual();
    let (stopper2, shutdown2) = Shutdown::manual();
    let h1 = device_rpc::spawn_with_home(acp_dev_client, acp_dev, rx1, None, acp_home, shutdown1);
    let h2 = device_rpc::spawn_with_home(
        t3_dev_client,
        t3_dev.clone(),
        rx2,
        Some(rpc_host(T3Cli::locate(Some(&fake_t3)))),
        t3_home,
        shutdown2,
    );

    // 3. Real `board task surface <id> --json` CLI binary invocation with auto-device selection:
    //    must transparently skip `pure-acp` (NoopHost) and launch on `mac-t3`!
    let cli_home = dir.path().join("cli-home");
    std::fs::create_dir_all(&cli_home).unwrap();
    std::fs::write(
        cli_home.join("config.toml"),
        format!("server = {:?}\ndevice = \"cli-user\"\n", base_url),
    )
    .unwrap();
    std::fs::write(cli_home.join("token"), &user_token).unwrap();

    let out = tokio::task::spawn_blocking({
        let cli_home = cli_home.clone();
        let tid = task.id.to_string();
        move || {
            Command::new(env!("CARGO_BIN_EXE_board"))
                .env("BOARD_HOME", &cli_home)
                .args(["task", "surface", &tid, "--json"])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "board task surface failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["device"], "mac-t3");
    assert_eq!(json["host_kind"], "t3");
    assert_eq!(json["session_id"], "thr-fallback-7");
    assert_eq!(
        json["deep_link"],
        "https://app.t3.codes/threads/env-2/thr-fallback-7"
    );

    // 4. Closed task cannot be surfaced (409 invalid_transition).
    let current = user_client.task(&task.id).await.unwrap().task;
    user_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: None,
                version: current.version,
                status: Some(TaskStatus::Dropped),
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
                reason: Some("no longer needed".into()),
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
            },
        )
        .await
        .unwrap();
    let closed_err = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap_err();
    assert_eq!(
        board::client::error_code(&closed_err),
        Some(board_proto::ErrorCode::InvalidTransition)
    );

    stopper1.stop();
    stopper2.stop();
    let _ = h1.await;
    let _ = h2.await;
}

#[derive(Default)]
struct MockOrcaHost {
    launched: Mutex<Vec<String>>,
}

impl InteractiveHost for MockOrcaHost {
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
            supports_steer: true,
            supports_interrupt: true,
            supports_pr_link: false,
            supports_worktree_create: true,
        }
    }

    fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async { Ok(None) })
    }

    fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }

    fn session_link<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        let link = format!("orca://session/{session_id}");
        Box::pin(async move { Ok(Some(link)) })
    }

    fn read_session<'a>(
        &'a self,
        _: &'a str,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        Box::pin(async { Ok(None) })
    }

    fn launch_session<'a>(
        &'a self,
        _: &'a Path,
        prompt: &'a str,
        _: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        self.launched.lock().unwrap().push(prompt.to_owned());
        Box::pin(async { Ok("orca-99".to_owned()) })
    }
}

#[tokio::test]
async fn auto_surface_policy_and_non_t3_interactive_host_work_end_to_end() {
    // 1. Config parsing: default off, opt-in list parsed cleanly.
    let default_cfg: Config = toml::from_str("").unwrap();
    assert!(default_cfg.auto_surface_ask_reasons().is_empty());

    let opt_in_cfg: Config = toml::from_str(
        r#"
[interactive_host]
kind = "t3"
auto_surface_ask_reasons = ["design", "intent"]
"#,
    )
    .unwrap();
    assert_eq!(opt_in_cfg.auto_surface_ask_reasons(), &["design", "intent"]);

    // 2. CLI parsing for `board task surface <id> [--device <alias>] [--ask-id <n>]`.
    let parsed: Cli = try_parse_from([
        "board",
        "--json",
        "task",
        "surface",
        "agent-board-1067",
        "--device",
        "mac-pro",
        "--ask-id",
        "42",
    ])
    .unwrap();
    assert!(parsed.json);
    match parsed.command {
        CliCommand::Task(TaskCommand::Surface { id, device, ask_id }) => {
            assert_eq!(id.as_str(), "agent-board-1067");
            assert_eq!(device.as_ref().map(DeviceName::as_str), Some("mac-pro"));
            assert_eq!(ask_id, Some(42));
        }
        other => panic!("unexpected command: {other:?}"),
    }

    // 3. End-to-end auto-surface using a non-T3 InteractiveHost (`MockOrcaHost`).
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("plain-board-project");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "orca-box").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "orca-box".parse().unwrap();

    let board_slug: BoardSlug = "orca-demo".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Orca Demo".into(),
            goal: "Verify Layer-3-agnostic auto-surface".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:run-orca-1".parse().unwrap();
    let acp_client = dev_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    let task = acp_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Clarify UX intent".into(),
            body: "Need interactive discussion.".into(),
            acceptance: "Resolved with user.".into(),
            priority: Priority::P2,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: acp_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let cost_ask = acp_client
        .create_ask(&CreateAsk {
            board: board_slug.clone(),
            task: Some(task.id.clone()),
            agent: acp_agent.clone(),
            kind: AskKind::Decision,
            question: "Approve $100 spend?\nReason: cost".into(),
            options: vec!["Approve".into()],
            change: None,
        })
        .await
        .unwrap()
        .ask;

    let design_ask = acp_client
        .create_ask(&CreateAsk {
            board: board_slug.clone(),
            task: Some(task.id.clone()),
            agent: acp_agent.clone(),
            kind: AskKind::Decision,
            question: "Which workflow layout should we use?\nReason: design".into(),
            options: vec!["Single panel".into(), "Split view".into()],
            change: None,
        })
        .await
        .unwrap()
        .ask;

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                capabilities: vec![],
                runners: vec!["acp".into()],
                repos: vec![],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let mut cfg = Config {
        server: Some(server.base_url.clone()),
        device: Some(device.clone()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::Orca,
            auto_surface_ask_reasons: vec!["design".into(), "intent".into()],
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let mock_orca = Arc::new(MockOrcaHost::default());
    let orca_host: Arc<dyn InteractiveHost> = mock_orca.clone();
    let (_cfg_tx, cfg_rx) = watch::channel(cfg.clone());
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        dev_client.clone(),
        device.clone(),
        cfg_rx,
        Some(Arc::clone(&orca_host)),
        home.clone(),
        shutdown,
    );

    let mut daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: home.clone(),
            config: cfg.clone(),
            client: dev_client.clone(),
            device: device.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        Some(Arc::clone(&orca_host)),
        None,
    );

    // Non-matching reason ("cost") is NOT auto-surfaced.
    assert!(
        !daemon
            .try_auto_surface_ask(cost_ask.id, &task.id)
            .await
            .unwrap()
    );
    assert!(mock_orca.launched.lock().unwrap().is_empty());

    // Matching reason ("design") IS auto-surfaced cleanly through the daemon's own device token.
    assert!(
        daemon
            .try_auto_surface_ask(design_ask.id, &task.id)
            .await
            .unwrap()
    );
    assert_eq!(mock_orca.launched.lock().unwrap().len(), 1);

    // Idempotent deduplication: second call for same ask id does nothing.
    assert!(
        !daemon
            .try_auto_surface_ask(design_ask.id, &task.id)
            .await
            .unwrap()
    );

    let surfaced_detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(surfaced_detail.task.status, TaskStatus::Doing);
    assert_eq!(
        surfaced_detail.task.owner.as_ref().map(AgentId::as_str),
        Some("herder:orca-99")
    );
    assert!(
        surfaced_detail
            .notes
            .iter()
            .any(|n| n.text.contains("orca://session/orca-99"))
    );

    // Verify human-readable CLI formatting helper.
    let sample_out = format_surface_output(&board_proto::SurfaceTaskResponse {
        task: surfaced_detail.task,
        device: device.clone(),
        host_kind: "orca".into(),
        session_id: "orca-99".into(),
        agent_id: "herder:orca-99".parse().unwrap(),
        deep_link: Some("orca://session/orca-99".into()),
        project: Some("orca-demo".into()),
        worktree: None,
        branch: None,
        transcript_path: None,
        ask_id: Some(design_ask.id),
        note_id: Some(1),
        previous_owner: Some(acp_agent),
    });
    assert!(sample_out.text.contains("surfaced"));
    assert!(sample_out.text.contains("orca://session/orca-99"));

    stopper.stop();
    let _ = rpc_handle.await;
}

type FaultRule = Option<(axum::http::Method, String, axum::http::StatusCode)>;

struct FaultyTestServer {
    base_url: String,
    user_token: String,
    device_token: String,
    clock: Arc<ManualClock>,
    fault: Arc<Mutex<FaultRule>>,
    _task: tokio::task::JoinHandle<()>,
}

async fn start_faulty_server(dir: &Path, device_name: &str) -> FaultyTestServer {
    let db_path = dir.join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let device_token =
        board_server::create_device(&db_path, &device_name.parse::<DeviceName>().unwrap(), false)
            .unwrap();
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::clone(&clock) as Arc<_>);
    let fault: Arc<Mutex<FaultRule>> = Arc::new(Mutex::new(None));
    let fault_layer = Arc::clone(&fault);
    let router = board_server::app(state).layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let fault = Arc::clone(&fault_layer);
            async move {
                let matched = {
                    let guard = fault.lock().unwrap();
                    guard.as_ref().and_then(|(method, path, status)| {
                        if req.method() == method && req.uri().path() == path {
                            Some(*status)
                        } else {
                            None
                        }
                    })
                };
                if let Some(status) = matched {
                    let code = if status == axum::http::StatusCode::CONFLICT {
                        "version_conflict"
                    } else {
                        "internal"
                    };
                    return axum::response::Response::builder()
                        .status(status)
                        .header(axum::http::header::CONTENT_TYPE, "application/json")
                        .body(axum::body::Body::from(format!(
                            r#"{{"code":"{code}","message":"injected test failure"}}"#
                        )))
                        .unwrap();
                }
                next.run(req).await
            }
        },
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    FaultyTestServer {
        base_url: format!("http://{addr}"),
        user_token,
        device_token,
        clock,
        fault,
        _task: task,
    }
}

struct ControllableHost {
    next_id: Mutex<usize>,
    settled: Mutex<bool>,
}

impl ControllableHost {
    fn new() -> Self {
        Self {
            next_id: Mutex::new(0),
            settled: Mutex::new(false),
        }
    }

    fn set_settled(&self, value: bool) {
        *self.settled.lock().unwrap() = value;
    }
}

impl InteractiveHost for ControllableHost {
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
        HostCapabilities::default()
    }

    fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        let settled = *self.settled.lock().unwrap();
        Box::pin(async move {
            Ok(Some(SessionInfo {
                archived: false,
                settled,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Acp,
                worktree: None,
                runs: Some(1),
                busy: !settled,
            }))
        })
    }

    fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }

    fn session_link<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        let link = format!("orca://session/{session_id}");
        Box::pin(async move { Ok(Some(link)) })
    }

    fn read_session<'a>(
        &'a self,
        _: &'a str,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        Box::pin(async { Ok(None) })
    }

    fn launch_session<'a>(
        &'a self,
        _: &'a Path,
        _: &'a str,
        _: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        let mut n = self.next_id.lock().unwrap();
        *n += 1;
        let id = format!("sess-{}", *n);
        Box::pin(async move { Ok(id) })
    }
}

#[tokio::test]
async fn surfaced_session_reconcile_defers_ended_on_fetch_or_transition_failure_and_retries_cleanly()
 {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_faulty_server(dir.path(), "mac-box").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-box".parse().unwrap();

    let board_slug: BoardSlug = "reconcile-demo".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Reconcile Demo".into(),
            goal: "Verify surfaced reconcile retries on failure".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:worker-retry".parse().unwrap();
    let acp_client = dev_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    let task = acp_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Retry surfaced reconcile".into(),
            body: "Task body".into(),
            acceptance: "Clean retry".into(),
            priority: Priority::P1,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: acp_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: None,
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();

    let ask = acp_client
        .create_ask(&CreateAsk {
            board: board_slug.clone(),
            task: Some(task.id.clone()),
            agent: acp_agent.clone(),
            kind: AskKind::Decision,
            question: "Pick direction?\nReason: design".into(),
            options: vec!["A".into(), "B".into()],
            change: None,
        })
        .await
        .unwrap()
        .ask;

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                capabilities: vec![],
                runners: vec!["acp".into()],
                repos: vec![],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let mut cfg = Config {
        server: Some(server.base_url.clone()),
        device: Some(device.clone()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::Orca,
            auto_surface_ask_reasons: vec![],
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let host_impl = Arc::new(ControllableHost::new());
    let host: Arc<dyn InteractiveHost> = host_impl.clone();
    let (_cfg_tx, cfg_rx) = watch::channel(cfg.clone());
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        dev_client.clone(),
        device.clone(),
        cfg_rx,
        Some(Arc::clone(&host)),
        home.clone(),
        shutdown,
    );

    let mut daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: home.clone(),
            config: cfg.clone(),
            client: dev_client.clone(),
            device: device.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        Some(Arc::clone(&host)),
        None,
    );

    // Surface the task into sess-1 while ask is still open.
    let resp1 = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp1.task.status, TaskStatus::Doing);
    assert_eq!(resp1.task.owner.as_ref(), Some(&resp1.agent_id));

    host_impl.set_settled(true);
    server.clock.advance(chrono::TimeDelta::seconds(30));

    // 1. Fetch failure (GET /v1/tasks/{id} -> 503): must NOT mark agent Ended and must NOT write a note.
    *server.fault.lock().unwrap() = Some((
        axum::http::Method::GET,
        format!("/v1/tasks/{}", task.id),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
    ));
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        0
    );
    *server.fault.lock().unwrap() = None;

    let agents = user_client.agents(None).await.unwrap();
    let a1 = agents.iter().find(|a| a.id == resp1.agent_id).unwrap();
    assert_eq!(a1.state, board_proto::AgentState::Running);
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Doing);
    assert_eq!(detail.task.owner.as_ref(), Some(&resp1.agent_id));
    assert!(
        detail
            .notes
            .iter()
            .all(|n| !n.text.contains("parked") && !n.text.contains("released")),
        "no Trail Rule note should be written when task fetch fails"
    );

    // 2. Transition failure (PATCH /v1/tasks/{id} -> 409 Conflict): must defer Ended and write zero false notes.
    *server.fault.lock().unwrap() = Some((
        axum::http::Method::PATCH,
        format!("/v1/tasks/{}", task.id),
        axum::http::StatusCode::CONFLICT,
    ));
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        0
    );
    *server.fault.lock().unwrap() = None;

    let agents = user_client.agents(None).await.unwrap();
    let a1 = agents.iter().find(|a| a.id == resp1.agent_id).unwrap();
    assert_eq!(a1.state, board_proto::AgentState::Running);
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Doing);
    assert_eq!(detail.task.owner.as_ref(), Some(&resp1.agent_id));
    assert!(
        detail
            .notes
            .iter()
            .all(|n| !n.text.contains("parked") && !n.text.contains("released")),
        "no Trail Rule note should be written when update_task fails"
    );

    // 3. Retry once PATCH succeeds: parks blocked, writes exactly one note, marks agent Ended.
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        1
    );
    let agents = user_client.agents(None).await.unwrap();
    let a1 = agents.iter().find(|a| a.id == resp1.agent_id).unwrap();
    assert_eq!(a1.state, board_proto::AgentState::Ended);
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Blocked);
    assert_eq!(
        detail
            .notes
            .iter()
            .filter(|n| n.text.contains("parked") && n.text.contains("as blocked"))
            .count(),
        1
    );

    // 4. Answer ask, surface again into sess-2, fail POST /v1/tasks/{id}/release with 500:
    //    must defer Ended and write zero release notes.
    host_impl.set_settled(false);
    let resp2 = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    user_client.answer(ask.id, "A").await.unwrap();
    host_impl.set_settled(true);
    server.clock.advance(chrono::TimeDelta::seconds(30));

    *server.fault.lock().unwrap() = Some((
        axum::http::Method::POST,
        format!("/v1/tasks/{}/release", task.id),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
    ));
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        0
    );
    *server.fault.lock().unwrap() = None;

    let agents = user_client.agents(None).await.unwrap();
    let a2 = agents.iter().find(|a| a.id == resp2.agent_id).unwrap();
    assert_eq!(a2.state, board_proto::AgentState::Running);
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Doing);
    assert_eq!(detail.task.owner.as_ref(), Some(&resp2.agent_id));
    assert!(
        detail
            .notes
            .iter()
            .all(|n| !n.text.contains("released") && !n.text.contains("back to open")),
        "no Trail Rule release note should be written when release fails"
    );

    // 5. Retry once release succeeds: releases to open, writes exactly one release note, marks agent Ended.
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        1
    );
    let agents = user_client.agents(None).await.unwrap();
    let a2 = agents.iter().find(|a| a.id == resp2.agent_id).unwrap();
    assert_eq!(a2.state, board_proto::AgentState::Ended);
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Open);
    assert_eq!(detail.task.owner, None);
    assert_eq!(
        detail
            .notes
            .iter()
            .filter(|n| n.text.contains("released") && n.text.contains("back to open for autopilot"))
            .count(),
        1
    );

    // 6. Nonexistent surfaced_task (404 NotFound): does NOT block marking agent Ended.
    let orphan_agent: AgentId = "herder:sess-missing".parse().unwrap();
    let mut native_ids = BTreeMap::new();
    native_ids.insert("orca_session".into(), "sess-missing".into());
    native_ids.insert("surfaced_task".into(), "reconcile-demo-9999".into());
    dev_client
        .with_agent(Some(orphan_agent.clone()))
        .register(&RegisterAgent {
            id: orphan_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: None,
            cwd: None,
            native_ids,
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();
    server.clock.advance(chrono::TimeDelta::seconds(30));
    assert_eq!(
        daemon.reconcile_local_t3_agents(server.clock.now()).await,
        1
    );
    let agents = user_client.agents(None).await.unwrap();
    let orphan = agents.iter().find(|a| a.id == orphan_agent).unwrap();
    assert_eq!(orphan.state, board_proto::AgentState::Ended);

    stopper.stop();
    let _ = rpc_handle.await;
}

#[tokio::test]
async fn surface_task_clears_wait_for_device_and_releases_previous_owner_leases() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let device: DeviceName = "mac-box".parse().unwrap();
    let sleep_device: DeviceName = "sleep-box".parse().unwrap();
    let device_token = board_server::create_device(&db_path, &device, false).unwrap();
    let sleep_token = board_server::create_device(&db_path, &sleep_device, false).unwrap();

    let clock = Arc::new(ManualClock::new(Utc::now()));
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::clone(&clock) as Arc<_>);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let _server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let user_client = Client::new(&base_url, user_token, None, None).unwrap();
    let dev_client = Client::new(&base_url, device_token, None, None).unwrap();
    let sleep_client = Client::new(&base_url, sleep_token, None, None).unwrap();

    let board_slug: BoardSlug = "surface-invariants".parse().unwrap();
    let repo = "github.com/syz51/agent-board".to_owned();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Surface Invariants".into(),
            goal: "Verify commit_surface clears wait_for_device/ready_at and releases old leases"
                .into(),
            repos: vec![repo.clone()],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:worker-leased".parse().unwrap();
    let acp_client = dev_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: device.clone(),
            role: AgentRole::Worker,
            title: None,
            repo: Some(repo.clone()),
            branch: None,
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: Some(false),
        })
        .await
        .unwrap();

    // Task 1: claimed by ACP worker with path leases, then parked blocked on `wait_for_device`.
    let task = acp_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Waiting task with leases".into(),
            body: "Task body".into(),
            acceptance: "Passes invariants".into(),
            priority: Priority::P1,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: acp_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: Some(repo.clone()),
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();
    let claimed = acp_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();

    // Acquire a task-scoped lease and an unrelated (unscoped) lease for the same worker.
    let task_lease = acp_client
        .lease(&CreateLeases {
            agent: acp_agent.clone(),
            repo: repo.clone(),
            globs: vec!["crates/board-server/src/ops/tasks.rs".into()],
            task: Some(task.id.clone()),
            ttl_secs: Some(600),
        })
        .await
        .unwrap();
    assert_eq!(task_lease.leases.len(), 1);
    let unrelated_lease = acp_client
        .lease(&CreateLeases {
            agent: acp_agent.clone(),
            repo: repo.clone(),
            globs: vec!["docs/README.md".into()],
            task: None,
            ttl_secs: Some(600),
        })
        .await
        .unwrap();
    assert_eq!(unrelated_lease.leases.len(), 1);

    // Park task blocked waiting on `sleep-box` (sets wait_for_device + wait_resume_status).
    let parked = acp_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(acp_agent.clone().into()),
                version: claimed.version,
                status: Some(TaskStatus::Blocked),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: Some("waiting for sleep-box".into()),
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
                wait_for_device: Some(Some(sleep_device.clone())),
                proposal: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(parked.wait_for_device.as_ref(), Some(&sleep_device));

    // Task 2: open task with `ready_at` set, to verify `commit_surface` also clears `ready_at`.
    let open_task = acp_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Open ready task".into(),
            body: "Body".into(),
            acceptance: "Acceptance".into(),
            priority: Priority::P2,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: acp_agent.clone(),
            claim: false,
            not_before: None,
            rank: None,
            repo: Some(repo.clone()),
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
            affinity: None,
            preferred_runner: None,
            origin: None,
            size: None,
            rank_top: false,
            before: None,
            after: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        })
        .await
        .unwrap();
    assert!(open_task.ready_at.is_some());

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                capabilities: vec![],
                runners: vec!["acp".into()],
                repos: vec![repo.clone()],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let mut cfg = Config {
        server: Some(base_url.clone()),
        device: Some(device.clone()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::Orca,
            auto_surface_ask_reasons: vec![],
        }),
        ..Config::default()
    };
    cfg.projects.insert(repo.clone(), project_dir);

    let host: Arc<dyn InteractiveHost> = Arc::new(ControllableHost::new());
    let (_cfg_tx, cfg_rx) = watch::channel(cfg);
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        dev_client.clone(),
        device.clone(),
        cfg_rx,
        Some(Arc::clone(&host)),
        home,
        shutdown,
    );

    // Surface Task 1: must clear `wait_for_device` / `wait_resume_status` / `ready_at` and release
    // the previous owner's leases on `task.id` with a `lease_released` trail event.
    let resp = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp.task.status, TaskStatus::Doing);
    assert_eq!(resp.task.owner.as_ref(), Some(&resp.agent_id));
    assert_eq!(resp.task.wait_for_device, None);
    assert_eq!(resp.task.ready_at, None);
    assert_eq!(resp.task.blocked_reason, None);

    // Subsequent update on the surfaced `doing` task succeeds cleanly (invariant holds).
    let updated = dev_client
        .with_agent(Some(resp.agent_id.clone()))
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(resp.agent_id.clone().into()),
                version: resp.task.version,
                status: None,
                title: None,
                body: None,
                acceptance: None,
                priority: Some(Priority::P2),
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
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.status, TaskStatus::Doing);
    assert_eq!(updated.priority, Priority::P2);
    assert_eq!(updated.wait_for_device, None);

    // Heartbeating `sleep-box` does not disturb the surfaced task.
    sleep_client
        .device_heartbeat(
            &sleep_device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(2),
                capabilities: vec![],
                runners: vec!["acp".into()],
                repos: vec![repo.clone()],
                protocol_features: vec!["v1-json".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();
    let after_hb = user_client.task(&task.id).await.unwrap();
    assert_eq!(after_hb.task.status, TaskStatus::Doing);
    assert_eq!(after_hb.task.owner.as_ref(), Some(&resp.agent_id));
    assert_eq!(after_hb.task.wait_for_device, None);

    // Previous owner's task-scoped lease is released; its unrelated lease stays intact.
    let remaining_task_leases = user_client
        .leases(&LeaseQuery {
            task: Some(task.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        remaining_task_leases.is_empty(),
        "expected previous owner's task leases to be released, got {remaining_task_leases:?}"
    );
    let remaining_acp_leases = user_client
        .leases(&LeaseQuery {
            agent: Some(acp_agent.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(remaining_acp_leases.len(), 1);
    assert_eq!(remaining_acp_leases[0].glob, "docs/README.md");

    // Newly surfaced interactive session can lease the exact same file with zero conflicts.
    let new_lease = dev_client
        .with_agent(Some(resp.agent_id.clone()))
        .lease(&CreateLeases {
            agent: resp.agent_id.clone(),
            repo: repo.clone(),
            globs: vec!["crates/board-server/src/ops/tasks.rs".into()],
            task: Some(task.id.clone()),
            ttl_secs: Some(600),
        })
        .await
        .unwrap();
    assert!(
        new_lease.conflicts.is_empty(),
        "expected zero lease conflicts after surface released previous owner's leases, got {:?}",
        new_lease.conflicts
    );

    // Verify `lease_released` trail event was emitted on the board for the released lease.
    let release_events = user_client
        .events_filtered(
            None,
            Some(&board_slug),
            &[EventType::LeaseReleased],
            Some(50),
        )
        .await
        .unwrap();
    assert!(
        release_events.events.iter().any(|ev| {
            ev.task.as_ref() == Some(&task.id)
                && ev.actor == resp.agent_id.as_str()
                && ev.payload.get("agent").and_then(|v| v.as_str()) == Some(acp_agent.as_str())
                && ev.payload.get("glob").and_then(|v| v.as_str())
                    == Some("crates/board-server/src/ops/tasks.rs")
        }),
        "expected lease_released trail event for {} on {}, got {:?}",
        acp_agent,
        task.id,
        release_events.events
    );

    // Surface Task 2 (open with `ready_at` set): must clear `ready_at`.
    let resp_open = user_client
        .surface_task(&open_task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp_open.task.status, TaskStatus::Doing);
    assert_eq!(resp_open.task.ready_at, None);
    assert_eq!(resp_open.task.wait_for_device, None);

    stopper.stop();
    let _ = rpc_handle.await;
}
