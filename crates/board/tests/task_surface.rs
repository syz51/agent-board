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
            task_change: None,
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
                parent: None,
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
                memory: None,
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
            memory: None,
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
    daemon
        .reconcile_local_interactive_agents(server.clock.now())
        .await;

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
    daemon
        .reconcile_local_interactive_agents(server.clock.now())
        .await;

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
                memory: None,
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
                memory: None,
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
                parent: None,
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
            task_change: None,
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
            task_change: None,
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
                memory: None,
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
            ..Default::default()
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
    let orca_agents = user_client.agents(None).await.unwrap();
    let surfaced_orca = orca_agents
        .iter()
        .find(|a| a.id.as_str() == "herder:orca-99")
        .expect("registered surfaced Orca agent");
    assert_eq!(
        surfaced_orca.runtime,
        Runtime::Antigravity,
        "Orca host without session_info runtime must default to Runtime::Antigravity, never Runtime::Acp"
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
        worktree_id: None,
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
            task_change: None,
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
                memory: None,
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
            ..Default::default()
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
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
                parent: None,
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
                memory: None,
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
            ..Default::default()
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
                parent: None,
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
                memory: None,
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

struct GatedHost {
    prefix: &'static str,
    host_kind: &'static str,
    source: AgentSource,
    launches: Arc<std::sync::atomic::AtomicUsize>,
    gated: Arc<std::sync::atomic::AtomicBool>,
    fail_remaining: Arc<std::sync::atomic::AtomicUsize>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl GatedHost {
    fn new(prefix: &'static str, gated: bool, fail_remaining: usize) -> Self {
        Self::with_host(prefix, "orca", AgentSource::Herder, gated, fail_remaining)
    }

    fn with_host(
        prefix: &'static str,
        host_kind: &'static str,
        source: AgentSource,
        gated: bool,
        fail_remaining: usize,
    ) -> Self {
        Self {
            prefix,
            host_kind,
            source,
            launches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            gated: Arc::new(std::sync::atomic::AtomicBool::new(gated)),
            fail_remaining: Arc::new(std::sync::atomic::AtomicUsize::new(fail_remaining)),
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn launch_count(&self) -> usize {
        self.launches.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set_gated(&self, gated: bool) {
        self.gated.store(gated, std::sync::atomic::Ordering::SeqCst);
    }
}

impl InteractiveHost for GatedHost {
    fn kind(&self) -> &'static str {
        self.host_kind
    }

    fn agent_source(&self) -> AgentSource {
        self.source
    }

    fn native_id_key(&self) -> &'static str {
        "orca_session"
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities::default()
    }

    fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async {
            Ok(Some(SessionInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: Runtime::Acp,
                worktree: None,
                runs: Some(1),
                busy: true,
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
        let link = format!("https://cockpit.example/sessions/{session_id}");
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
        let n = self
            .launches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        let prefix = self.prefix;
        let gated = self.gated.load(std::sync::atomic::Ordering::SeqCst);
        let entered = Arc::clone(&self.entered);
        let release = Arc::clone(&self.release);
        let should_fail = self
            .fail_remaining
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |cur| cur.checked_sub(1),
            )
            .is_ok();
        Box::pin(async move {
            entered.notify_waiters();
            if gated {
                release.notified().await;
            }
            if should_fail {
                anyhow::bail!("simulated interactive host launch error #{n}");
            }
            Ok(format!("{prefix}-sess-{n}"))
        })
    }
}

#[tokio::test]
async fn concurrent_surface_task_launches_once_rejects_second_and_guards_already_surfaced() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "mac-pro").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();

    let board_slug: BoardSlug = "race-demo".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Race Demo".into(),
            goal: "Verify concurrent POST /v1/tasks/{id}/surface guard".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:worker-race".parse().unwrap();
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
            title: "Concurrent surface race".into(),
            body: "Test concurrent surface guard.".into(),
            acceptance: "Single launch only.".into(),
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
            question: "Pick architecture?\nReason: design".into(),
            options: vec!["A".into(), "B".into()],
            change: None,
            task_change: None,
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
                memory: None,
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
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let host_impl = Arc::new(GatedHost::new("pro", true, 0));
    let host: Arc<dyn InteractiveHost> = host_impl.clone();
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

    // 1. Start caller 1 and wait until it is deterministically inside `task.surface` RPC.
    let entered = host_impl.entered.notified();
    let c1 = user_client.clone();
    let tid = task.id.clone();
    let aid = ask.id;
    let first = tokio::spawn(async move {
        c1.surface_task(
            &tid,
            &SurfaceTaskRequest {
                device: None,
                ask_id: Some(aid),
            },
        )
        .await
    });
    entered.await;
    assert_eq!(host_impl.launch_count(), 1);

    // 2. Concurrent caller 2 fails fast with 409 version_conflict + actionable next hint,
    //    without ever triggering a second `task.surface` device RPC.
    let second_err = user_client
        .surface_task(
            &task.id,
            &SurfaceTaskRequest {
                device: None,
                ask_id: Some(ask.id),
            },
        )
        .await
        .unwrap_err();
    let second_srv = second_err
        .chain()
        .find_map(|c| c.downcast_ref::<board::client::ServerError>())
        .expect("expected structured ServerError");
    assert_eq!(second_srv.status, reqwest::StatusCode::CONFLICT);
    assert_eq!(second_srv.code(), board_proto::ErrorCode::VersionConflict);
    assert!(
        second_srv
            .error
            .next
            .as_deref()
            .unwrap_or("")
            .contains(&format!("board show {}", task.id)),
        "expected actionable next hint, got {:?}",
        second_srv.error
    );
    assert_eq!(
        host_impl.launch_count(),
        1,
        "losing concurrent caller must not invoke task.surface RPC"
    );

    // 3. Release caller 1 so it commits cleanly.
    host_impl.release.notify_waiters();
    let resp1 = first.await.unwrap().unwrap();
    assert_eq!(resp1.task.status, TaskStatus::Doing);
    assert_eq!(resp1.task.owner.as_ref(), Some(&resp1.agent_id));

    // 4. Sequential caller 3 arriving AFTER caller 1 dropped its in-flight guard is still
    //    rejected by `prepare_surface` with 409 version_conflict naming the existing session.
    let third_err = user_client
        .surface_task(
            &task.id,
            &SurfaceTaskRequest {
                device: None,
                ask_id: Some(ask.id),
            },
        )
        .await
        .unwrap_err();
    let third_srv = third_err
        .chain()
        .find_map(|c| c.downcast_ref::<board::client::ServerError>())
        .expect("expected structured ServerError");
    assert_eq!(third_srv.status, reqwest::StatusCode::CONFLICT);
    assert_eq!(third_srv.code(), board_proto::ErrorCode::VersionConflict);
    let third_next = third_srv.error.next.as_deref().unwrap_or("");
    assert!(
        third_next.contains(resp1.agent_id.as_str())
            && third_next.contains("mac-pro")
            && third_next.contains("https://cockpit.example/sessions/pro-sess-1")
            && third_next.contains(&format!("board release {}", task.id)),
        "expected existing session details in next hint, got: {third_next}"
    );
    assert_eq!(
        host_impl.launch_count(),
        1,
        "already-surfaced task must be rejected before issuing device RPC"
    );

    // 5. After releasing the task, surfacing succeeds cleanly again.
    dev_client
        .with_agent(Some(resp1.agent_id.clone()))
        .task_action(&task.id, "release")
        .await
        .unwrap();
    host_impl.set_gated(false);
    let resp2 = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp2.session_id, "pro-sess-2");
    assert_eq!(host_impl.launch_count(), 2);

    stopper.stop();
    let _ = rpc_handle.await;
}

#[tokio::test]
async fn commit_surface_rejects_when_interactive_owner_takes_task_during_rpc_window() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "mac-pro").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();

    let board_slug: BoardSlug = "commit-guard".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Commit Guard".into(),
            goal: "Protect interactive owner transition during RPC window".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let creator: AgentId = "acp:creator".parse().unwrap();
    let creator_client = dev_client.with_agent(Some(creator.clone()));
    creator_client
        .register(&RegisterAgent {
            id: creator.clone(),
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

    let task = creator_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Task taken mid-RPC".into(),
            body: "Body".into(),
            acceptance: "Acceptance".into(),
            priority: Priority::P1,
            parent: None,
            blockers: vec![],
            auto: Some(true),
            agent: creator,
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

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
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
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let host_impl = Arc::new(GatedHost::new("pro", true, 0));
    let host: Arc<dyn InteractiveHost> = host_impl.clone();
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

    // Pause `surface_task` while it is mid-RPC.
    let entered = host_impl.entered.notified();
    let c1 = user_client.clone();
    let tid = task.id.clone();
    let surface_fut =
        tokio::spawn(async move { c1.surface_task(&tid, &SurfaceTaskRequest::default()).await });
    entered.await;

    // During the RPC window, a live interactive Claude session claims the task.
    let human_agent: AgentId = "claude:human-takeover".parse().unwrap();
    let human_client = dev_client.with_agent(Some(human_agent.clone()));
    let mut human_native = BTreeMap::new();
    human_native.insert(
        "session_link".into(),
        "https://claude.example/sessions/human-takeover".into(),
    );
    human_client
        .register(&RegisterAgent {
            id: human_agent.clone(),
            runtime: Runtime::Claude,
            device: device.clone(),
            role: AgentRole::Worker,
            title: Some("Interactive human".into()),
            repo: None,
            branch: None,
            cwd: None,
            native_ids: human_native,
            forked_from: None,
            parent_agent: None,
            wakeable: Some(true),
        })
        .await
        .unwrap();
    human_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();

    // Resume RPC; `commit_surface` must reject with 409 version_conflict and keep `human_agent`.
    host_impl.release.notify_waiters();
    let err = surface_fut.await.unwrap().unwrap_err();
    let srv = err
        .chain()
        .find_map(|c| c.downcast_ref::<board::client::ServerError>())
        .expect("expected structured ServerError");
    assert_eq!(srv.status, reqwest::StatusCode::CONFLICT);
    assert_eq!(srv.code(), board_proto::ErrorCode::VersionConflict);
    let next = srv.error.next.as_deref().unwrap_or("");
    assert!(
        next.contains("claude:human-takeover")
            && next.contains("https://claude.example/sessions/human-takeover"),
        "expected interactive owner details in next hint, got: {next}"
    );

    let after = user_client.task(&task.id).await.unwrap().task;
    assert_eq!(after.status, TaskStatus::Doing);
    assert_eq!(
        after.owner.as_ref(),
        Some(&human_agent),
        "commit_surface must not overwrite live interactive owner"
    );

    stopper.stop();
    let _ = rpc_handle.await;
}

#[tokio::test]
async fn multi_device_auto_surface_contention_launches_single_session_without_error() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let pro_dev: DeviceName = "mac-pro".parse().unwrap();
    let air_dev: DeviceName = "mac-air".parse().unwrap();
    let mini_dev: DeviceName = "mac-mini".parse().unwrap();
    let pro_token = board_server::create_device(&db_path, &pro_dev, false).unwrap();
    let air_token = board_server::create_device(&db_path, &air_dev, false).unwrap();
    let mini_token = board_server::create_device(&db_path, &mini_dev, false).unwrap();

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
    let pro_client = Client::new(&base_url, pro_token, None, None).unwrap();
    let air_client = Client::new(&base_url, air_token, None, None).unwrap();
    let mini_client = Client::new(&base_url, mini_token, None, None).unwrap();

    let board_slug: BoardSlug = "fleet-surface".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Fleet Surface".into(),
            goal: "Verify multi-device auto-surface contention".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![pro_dev.clone(), air_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:worker-multi".parse().unwrap();
    let acp_client = pro_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: pro_dev.clone(),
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
            title: "Design ask across fleet".into(),
            body: "Body".into(),
            acceptance: "Acceptance".into(),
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
            agent: acp_agent,
            kind: AskKind::Decision,
            question: "Should we adopt split panes?\nReason: design".into(),
            options: vec!["Yes".into(), "No".into()],
            change: None,
            task_change: None,
        })
        .await
        .unwrap()
        .ask;

    for (client, dev) in [
        (&pro_client, &pro_dev),
        (&air_client, &air_dev),
        (&mini_client, &mini_dev),
    ] {
        client
            .device_heartbeat(
                dev,
                &DeviceHeartbeat {
                    os: Some("macos".into()),
                    arch: Some("aarch64".into()),
                    capacity: None,
                    free_units: Some(4),
                    memory: None,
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
    }

    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let mk_cfg = |dev: &DeviceName| {
        let mut cfg = Config {
            server: Some(base_url.clone()),
            device: Some(dev.clone()),
            interactive_host: Some(InteractiveHostConfig {
                kind: InteractiveHostKind::Orca,
                auto_surface_ask_reasons: vec!["design".into()],
                ..Default::default()
            }),
            ..Config::default()
        };
        cfg.board_projects
            .insert(board_slug.clone(), project_dir.clone());
        cfg
    };

    let pro_home = Home::at(dir.path().join("pro-home"));
    let air_home = Home::at(dir.path().join("air-home"));
    let mini_home = Home::at(dir.path().join("mini-home"));
    for h in [&pro_home, &air_home, &mini_home] {
        std::fs::create_dir_all(h.state_dir()).unwrap();
    }

    let pro_cfg = mk_cfg(&pro_dev);
    let air_cfg = mk_cfg(&air_dev);
    let mini_cfg = mk_cfg(&mini_dev);

    let pro_host_impl = Arc::new(GatedHost::new("pro", true, 0));
    let air_host_impl = Arc::new(GatedHost::new("air", false, 0));
    // Use a distinct host source (`t3` vs `herder`) on Mini so it passes the local same-source
    // pre-check and hits the server's `prepare_surface` 409 version_conflict guard directly.
    let mini_host_impl = Arc::new(GatedHost::with_host(
        "mini",
        "t3",
        AgentSource::T3,
        false,
        0,
    ));
    let pro_host: Arc<dyn InteractiveHost> = pro_host_impl.clone();
    let air_host: Arc<dyn InteractiveHost> = air_host_impl.clone();
    let mini_host: Arc<dyn InteractiveHost> = mini_host_impl.clone();

    let (_p_tx, p_rx) = watch::channel(pro_cfg.clone());
    let (_a_tx, a_rx) = watch::channel(air_cfg.clone());
    let (_m_tx, m_rx) = watch::channel(mini_cfg.clone());
    let (p_stop, p_down) = Shutdown::manual();
    let (a_stop, a_down) = Shutdown::manual();
    let (m_stop, m_down) = Shutdown::manual();

    let p_rpc = device_rpc::spawn_with_home(
        pro_client.clone(),
        pro_dev.clone(),
        p_rx,
        Some(Arc::clone(&pro_host)),
        pro_home.clone(),
        p_down,
    );
    let a_rpc = device_rpc::spawn_with_home(
        air_client.clone(),
        air_dev.clone(),
        a_rx,
        Some(Arc::clone(&air_host)),
        air_home.clone(),
        a_down,
    );
    let m_rpc = device_rpc::spawn_with_home(
        mini_client.clone(),
        mini_dev.clone(),
        m_rx,
        Some(Arc::clone(&mini_host)),
        mini_home.clone(),
        m_down,
    );

    let mut pro_daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: pro_home,
            config: pro_cfg,
            client: pro_client,
            device: pro_dev,
            repo: RepoInfo::default(),
            known: None,
        },
        Some(pro_host),
        None,
    );
    let mut air_daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: air_home,
            config: air_cfg,
            client: air_client,
            device: air_dev,
            repo: RepoInfo::default(),
            known: None,
        },
        Some(air_host),
        None,
    );
    let mut mini_daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: mini_home,
            config: mini_cfg,
            client: mini_client,
            device: mini_dev,
            repo: RepoInfo::default(),
            known: None,
        },
        Some(mini_host),
        None,
    );

    // 1. Pro begins auto-surfacing and enters `task.surface` RPC.
    let pro_entered = pro_host_impl.entered.notified();
    let tid = task.id.clone();
    let aid = ask.id;
    let pro_task = tokio::spawn(async move { pro_daemon.try_auto_surface_ask(aid, &tid).await });
    pro_entered.await;

    // 2. Air races concurrently for the same ask -> hits 409 version_conflict from in-flight
    //    guard and handles it cleanly as `Ok(false)` (no error, no launch).
    assert!(
        !air_daemon
            .try_auto_surface_ask(ask.id, &task.id)
            .await
            .unwrap(),
        "concurrent losing daemon must handle 409 conflict cleanly as Ok(false)"
    );
    assert_eq!(air_host_impl.launch_count(), 0);

    // 3. Release Pro so its interactive session commits.
    pro_host_impl.release.notify_waiters();
    assert!(pro_task.await.unwrap().unwrap());
    assert_eq!(pro_host_impl.launch_count(), 1);

    // 4. Mini arrives after Pro finishes -> hits 409 version_conflict (or owner check) and
    //    handles it cleanly as `Ok(false)` with zero launches.
    assert!(
        !mini_daemon
            .try_auto_surface_ask(ask.id, &task.id)
            .await
            .unwrap()
    );
    assert_eq!(mini_host_impl.launch_count(), 0);

    // Exactly one interactive session launched across all 3 devices and zero failure notes.
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Doing);
    assert_eq!(
        detail.task.owner.as_ref().map(AgentId::as_str),
        Some("herder:pro-sess-1")
    );
    assert!(
        detail
            .notes
            .iter()
            .all(|n| !n.text.contains("Auto-surface failed")),
        "409 contention must not write failure Trail Rule notes: {:?}",
        detail.notes
    );

    p_stop.stop();
    a_stop.stop();
    m_stop.stop();
    let _ = tokio::join!(p_rpc, a_rpc, m_rpc);
}

#[tokio::test]
async fn auto_surface_real_failure_records_trail_note_and_bounds_retries() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "mac-pro").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();

    let board_slug: BoardSlug = "retry-surface".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Retry Surface".into(),
            goal: "Verify Trail Rule note and bounded retries on auto-surface failure".into(),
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

    let mk_task_and_ask = |title: &'static str| {
        let acp_client = acp_client.clone();
        let board_slug = board_slug.clone();
        let acp_agent = acp_agent.clone();
        async move {
            let task = acp_client
                .create_task(&CreateTask {
                    board: board_slug.clone(),
                    title: title.into(),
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
                    board: board_slug,
                    task: Some(task.id.clone()),
                    agent: acp_agent,
                    kind: AskKind::Decision,
                    question: "Clarify design?\nReason: design".into(),
                    options: vec!["A".into(), "B".into()],
                    change: None,
                    task_change: None,
                })
                .await
                .unwrap()
                .ask;
            (task, ask)
        }
    };

    let (task_recover, ask_recover) = mk_task_and_ask("Transiently failing auto-surface").await;
    let (task_capped, ask_capped) = mk_task_and_ask("Persistently failing auto-surface").await;

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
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
            auto_surface_ask_reasons: vec!["design".into()],
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug, project_dir);

    // Fail first 2 launches, then succeed on attempt 3.
    let host_impl = Arc::new(GatedHost::new("retry", false, 2));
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
            home,
            config: cfg,
            client: dev_client,
            device,
            repo: RepoInfo::default(),
            known: None,
        },
        Some(host),
        None,
    );

    // Attempt 1 & 2 fail with ClaimRefused (real RPC error): each writes a durable Trail Rule
    // note and leaves the ask eligible to retry.
    assert!(
        daemon
            .try_auto_surface_ask(ask_recover.id, &task_recover.id)
            .await
            .is_err()
    );
    assert!(
        daemon
            .try_auto_surface_ask(ask_recover.id, &task_recover.id)
            .await
            .is_err()
    );
    let detail_mid = user_client.task(&task_recover.id).await.unwrap();
    let fail_notes: Vec<&str> = detail_mid
        .notes
        .iter()
        .map(|n| n.text.as_str())
        .filter(|t| t.contains("Auto-surface failed"))
        .collect();
    assert_eq!(
        fail_notes.len(),
        2,
        "expected 2 durable Trail Rule failure notes, got: {fail_notes:?}"
    );
    assert!(fail_notes[0].contains("attempt 1/3") && fail_notes[0].contains("retryable"));
    assert!(fail_notes[1].contains("attempt 2/3") && fail_notes[1].contains("retryable"));

    // Attempt 3 succeeds and marks ask done.
    assert!(
        daemon
            .try_auto_surface_ask(ask_recover.id, &task_recover.id)
            .await
            .unwrap()
    );
    let detail_done = user_client.task(&task_recover.id).await.unwrap();
    assert_eq!(detail_done.task.status, TaskStatus::Doing);
    assert_eq!(
        detail_done.task.owner.as_ref().map(AgentId::as_str),
        Some("herder:retry-sess-3")
    );

    // Persistent failure hits the 3-attempt cap and stops retrying on attempt 4.
    host_impl
        .fail_remaining
        .store(10, std::sync::atomic::Ordering::SeqCst);
    let before_cap = host_impl.launch_count();
    for _ in 0..3 {
        assert!(
            daemon
                .try_auto_surface_ask(ask_capped.id, &task_capped.id)
                .await
                .is_err()
        );
    }
    assert_eq!(host_impl.launch_count(), before_cap + 3);
    assert!(
        !daemon
            .try_auto_surface_ask(ask_capped.id, &task_capped.id)
            .await
            .unwrap(),
        "attempt 4 must be suppressed once retry cap is reached"
    );
    assert_eq!(host_impl.launch_count(), before_cap + 3);
    let detail_capped = user_client.task(&task_capped.id).await.unwrap();
    assert!(
        detail_capped
            .notes
            .iter()
            .any(|n| n.text.contains("max attempts reached (3/3)")),
        "expected final Trail Rule note recording max attempts reached: {:?}",
        detail_capped.notes
    );

    stopper.stop();
    let _ = rpc_handle.await;
}

struct ConfigurableOrcaHost {
    next_session_id: Mutex<String>,
    reported_runtime: Mutex<Option<Runtime>>,
}

impl InteractiveHost for ConfigurableOrcaHost {
    fn kind(&self) -> &'static str {
        "orca"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::Orca
    }

    fn native_id_key(&self) -> &'static str {
        "orca_session_id"
    }

    fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        let runtime = *self.reported_runtime.lock().unwrap();
        Box::pin(async move {
            Ok(runtime.map(|rt| SessionInfo {
                archived: false,
                settled: false,
                pending_requests: 0,
                has_open_pr: false,
                has_watched_pr: false,
                runtime: rt,
                worktree: None,
                runs: Some(1),
                busy: true,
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
        let sid = self.next_session_id.lock().unwrap().clone();
        Box::pin(async move { Ok(sid) })
    }
}

#[tokio::test]
async fn surface_task_propagates_orca_session_runtime_and_falls_back_to_antigravity() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("orca-runtime-project");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "orca-modern").await;
    let legacy_token = board_server::create_device(
        &dir.path().join("board.db"),
        &"orca-legacy".parse::<DeviceName>().unwrap(),
        false,
    )
    .unwrap();

    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let modern_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let legacy_client = Client::new(&server.base_url, legacy_token, None, None).unwrap();
    let modern_dev: DeviceName = "orca-modern".parse().unwrap();
    let legacy_dev: DeviceName = "orca-legacy".parse().unwrap();

    let board_slug: BoardSlug = "orca-rt".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Orca Runtime".into(),
            goal: "Verify Orca surface runtime propagation".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![modern_dev.clone(), legacy_dev.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:run-orca-rt".parse().unwrap();
    let acp_client = modern_client.with_agent(Some(acp_agent.clone()));
    acp_client
        .register(&RegisterAgent {
            id: acp_agent.clone(),
            runtime: Runtime::Acp,
            device: modern_dev.clone(),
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

    let mk_task = |title: &str| CreateTask {
        board: board_slug.clone(),
        title: title.into(),
        body: "Surface runtime propagation test.".into(),
        acceptance: "Registers expected runtime.".into(),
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
    };

    let t_claude = acp_client
        .create_task(&mk_task("Orca Claude session"))
        .await
        .unwrap();
    let t_antigravity = acp_client
        .create_task(&mk_task("Orca Antigravity session"))
        .await
        .unwrap();
    let t_legacy_omitted = acp_client
        .create_task(&mk_task("Older daemon omitting runtime"))
        .await
        .unwrap();
    let t_unknown_runtime = acp_client
        .create_task(&mk_task("Future daemon unknown runtime"))
        .await
        .unwrap();

    for (client, dev) in [(&modern_client, &modern_dev), (&legacy_client, &legacy_dev)] {
        client
            .device_heartbeat(
                dev,
                &DeviceHeartbeat {
                    os: Some("macos".into()),
                    arch: Some("aarch64".into()),
                    capacity: None,
                    free_units: Some(4),
                    memory: None,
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
    }

    let mut cfg = Config {
        server: Some(server.base_url.clone()),
        device: Some(modern_dev.clone()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::Orca,
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let orca_impl = Arc::new(ConfigurableOrcaHost {
        next_session_id: Mutex::new("sess-claude-1".to_owned()),
        reported_runtime: Mutex::new(Some(Runtime::Claude)),
    });
    let orca_host: Arc<dyn InteractiveHost> = orca_impl.clone();
    let (_cfg_tx, cfg_rx) = watch::channel(cfg);
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        modern_client.clone(),
        modern_dev.clone(),
        cfg_rx,
        Some(orca_host),
        home,
        shutdown,
    );

    // 1. Orca session reporting Runtime::Claude via session_info registers as Runtime::Claude.
    let resp_claude = user_client
        .surface_task(
            &t_claude.id,
            &SurfaceTaskRequest {
                device: Some(modern_dev.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp_claude.agent_id.as_str(), "orca:sess-claude-1");

    // 2. Orca session reporting Runtime::Antigravity registers as Runtime::Antigravity.
    *orca_impl.next_session_id.lock().unwrap() = "sess-agy-2".to_owned();
    *orca_impl.reported_runtime.lock().unwrap() = Some(Runtime::Antigravity);
    let resp_agy = user_client
        .surface_task(
            &t_antigravity.id,
            &SurfaceTaskRequest {
                device: Some(modern_dev.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp_agy.agent_id.as_str(), "orca:sess-agy-2");

    // 3. Older daemon omitting `runtime` in raw `task.surface` RPC reply falls back to Antigravity.
    let legacy_poll_client = legacy_client.clone();
    let legacy_poll_dev = legacy_dev.clone();
    let legacy_responder = tokio::spawn(async move {
        let mut handled = 0usize;
        while handled < 2 {
            let calls = legacy_poll_client
                .poll_device_rpc(&legacy_poll_dev, 5)
                .await
                .unwrap();
            for call in calls {
                assert_eq!(call.method, "task.surface");
                assert_eq!(call.timeout_secs, board_proto::DEVICE_RPC_TIMEOUT_SECS_MAX);
                handled += 1;
                let result = if handled == 1 {
                    serde_json::json!({
                        "host_kind": "orca",
                        "agent_source": "orca",
                        "native_id_key": "orca_session_id",
                        "session_id": "legacy-sess-3",
                        "agent_id": "orca:legacy-sess-3",
                    })
                } else {
                    serde_json::json!({
                        "host_kind": "orca",
                        "agent_source": "orca",
                        "native_id_key": "orca_session_id",
                        "session_id": "future-sess-4",
                        "agent_id": "orca:future-sess-4",
                        "runtime": "future_harness",
                    })
                };
                legacy_poll_client
                    .reply_device_rpc(
                        &legacy_poll_dev,
                        &call.id,
                        &board_proto::DeviceRpcReply {
                            ok: true,
                            result: Some(result),
                            error: None,
                        },
                    )
                    .await
                    .unwrap();
            }
        }
    });

    let resp_legacy = user_client
        .surface_task(
            &t_legacy_omitted.id,
            &SurfaceTaskRequest {
                device: Some(legacy_dev.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp_legacy.agent_id.as_str(), "orca:legacy-sess-3");

    // 4. Future daemon reporting an unknown runtime string falls back cleanly to Antigravity.
    let resp_unknown = user_client
        .surface_task(
            &t_unknown_runtime.id,
            &SurfaceTaskRequest {
                device: Some(legacy_dev.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp_unknown.agent_id.as_str(), "orca:future-sess-4");

    legacy_responder.await.unwrap();

    let agents = user_client.agents(None).await.unwrap();
    let runtime_of = |id: &str| {
        agents
            .iter()
            .find(|a| a.id.as_str() == id)
            .unwrap_or_else(|| panic!("missing agent {id}"))
            .runtime
    };
    assert_eq!(runtime_of("orca:sess-claude-1"), Runtime::Claude);
    assert_eq!(runtime_of("orca:sess-agy-2"), Runtime::Antigravity);
    assert_eq!(runtime_of("orca:legacy-sess-3"), Runtime::Antigravity);
    assert_eq!(runtime_of("orca:future-sess-4"), Runtime::Antigravity);

    stopper.stop();
    let _ = rpc_handle.await;
}

#[tokio::test]
async fn dual_host_reconcile_closes_secondary_interactive_runs_on_real_server() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MapHost {
        kind: &'static str,
        source: AgentSource,
        native_key: &'static str,
        sessions: Mutex<BTreeMap<String, SessionInfo>>,
        calls: AtomicUsize,
    }

    impl MapHost {
        fn new(kind: &'static str, source: AgentSource, native_key: &'static str) -> Self {
            Self {
                kind,
                source,
                native_key,
                sessions: Mutex::new(BTreeMap::new()),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl InteractiveHost for MapHost {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn agent_source(&self) -> AgentSource {
            self.source
        }
        fn native_id_key(&self) -> &'static str {
            self.native_key
        }
        fn session_info<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let info = self.sessions.lock().unwrap().get(sid).cloned();
            Box::pin(async move { Ok(info) })
        }
        fn send<'a>(&'a self, _: &'a str, _: &'a str, _: SendMode) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn interrupt<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn recent_messages<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
            Box::pin(async { Ok(None) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let device: DeviceName = "dual-mac".parse().unwrap();
    let server = start_server(dir.path(), device.as_str()).await;

    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();

    let orca = Arc::new(MapHost::new("orca", AgentSource::Orca, "orca_session_id"));
    let t3 = Arc::new(MapHost::new("t3", AgentSource::T3, "t3_thread"));

    let active_runs_for = |client: Client, agent_id: AgentId| async move {
        client
            .list_runs(&board_proto::RunFilter {
                agent: Some(agent_id),
                origin: Some(RunOrigin::Interactive),
                active: Some(true),
                ..Default::default()
            })
            .await
            .unwrap()
    };

    // --- Scenario A: Primary = Orca, Secondary = T3 ---
    let mut daemon = Daemon::new_with_interactive_host(
        Ctx {
            home: home.clone(),
            config: Config {
                server: Some(server.base_url.clone()),
                device: Some(device.clone()),
                interactive_host: Some(InteractiveHostConfig {
                    kind: InteractiveHostKind::Orca,
                    ..Default::default()
                }),
                ..Default::default()
            },
            client: dev_client.clone(),
            device: device.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        Some(Arc::clone(&orca) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::clone(&t3) as Arc<dyn InteractiveHost>]);

    // With zero local t3: agents registered, secondary T3 host receives zero session_info RPCs.
    assert_eq!(
        daemon
            .reconcile_local_interactive_agents(server.clock.now())
            .await,
        0
    );
    assert_eq!(t3.calls.load(Ordering::SeqCst), 0);

    // Register two local t3: sessions in state=running (creating live run-interactive-* rows):
    // 1. `t3_settled` settles without delivering a Stop hook -> Ended + run closed.
    // 2. `t3_interrupted` finishes turn (!busy, runs=1) without Stop hook -> Idle + run closed.
    let t3_settled: AgentId = "t3:mcp:settled-air-1".parse().unwrap();
    let t3_interrupted: AgentId = "t3:mcp:interrupted-air-2".parse().unwrap();
    for agent in [&t3_settled, &t3_interrupted] {
        dev_client
            .with_agent(Some(agent.clone()))
            .register(&RegisterAgent {
                id: agent.clone(),
                runtime: Runtime::Antigravity,
                device: device.clone(),
                role: AgentRole::Worker,
                title: None,
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::from([("t3_thread".into(), agent.native().to_owned())]),
                forked_from: None,
                parent_agent: None,
                wakeable: Some(true),
            })
            .await
            .unwrap();
        assert_eq!(
            active_runs_for(user_client.clone(), agent.clone())
                .await
                .len(),
            1,
            "registered running {agent} must have an active interactive run before reconcile"
        );
    }

    t3.sessions.lock().unwrap().insert(
        t3_settled.native().to_owned(),
        SessionInfo {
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
    t3.sessions.lock().unwrap().insert(
        t3_interrupted.native().to_owned(),
        SessionInfo {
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
    server.clock.advance(chrono::TimeDelta::seconds(10));

    let synced = daemon
        .reconcile_local_interactive_agents(server.clock.now())
        .await;
    assert_eq!(synced, 2);
    assert_eq!(
        orca.calls.load(Ordering::SeqCst),
        0,
        "primary Orca host must receive zero session_info RPCs when no local orca: agents exist"
    );

    let agents = user_client.agents(None).await.unwrap();
    assert_eq!(
        agents.iter().find(|a| a.id == t3_settled).unwrap().state,
        board_proto::AgentState::Ended
    );
    assert_eq!(
        agents
            .iter()
            .find(|a| a.id == t3_interrupted)
            .unwrap()
            .state,
        board_proto::AgentState::Idle
    );
    assert!(
        active_runs_for(user_client.clone(), t3_settled.clone())
            .await
            .is_empty(),
        "settled secondary t3: session's interactive run must be closed"
    );
    let interrupted_runs = active_runs_for(user_client.clone(), t3_interrupted.clone()).await;
    assert_eq!(
        interrupted_runs.len(),
        1,
        "idle non-settled t3: session retains its interactive run in waiting_external"
    );
    assert_eq!(
        interrupted_runs[0].state,
        RunState::WaitingExternal,
        "non-busy secondary t3: session's interactive run must leave state=running for waiting_external"
    );

    // --- Scenario B: Primary = T3, Secondary = Orca ---
    let mut daemon_t3_primary = Daemon::new_with_interactive_host(
        Ctx {
            home,
            config: Config {
                server: Some(server.base_url.clone()),
                device: Some(device.clone()),
                interactive_host: Some(InteractiveHostConfig {
                    kind: InteractiveHostKind::T3,
                    ..Default::default()
                }),
                ..Default::default()
            },
            client: dev_client.clone(),
            device: device.clone(),
            repo: RepoInfo::default(),
            known: None,
        },
        Some(Arc::clone(&t3) as Arc<dyn InteractiveHost>),
        None,
    )
    .with_extra_interactive_hosts(vec![Arc::clone(&orca) as Arc<dyn InteractiveHost>]);

    // Register two local orca: sessions in state=running (creating live run-interactive-* rows):
    // 1. `orca_closed`: closed in Orca (archived = true) -> Ended + interactive run closed.
    // 2. `orca_deleted`: unknown to Orca (session_info = None, native_ids has orca_session_id)
    //    -> Ended + interactive run closed.
    let orca_closed: AgentId = "orca:11111111-2222-3333-4444-555555555555".parse().unwrap();
    let orca_deleted: AgentId = "orca:66666666-7777-8888-9999-aaaaaaaaaaaa".parse().unwrap();
    for agent in [&orca_closed, &orca_deleted] {
        dev_client
            .with_agent(Some(agent.clone()))
            .register(&RegisterAgent {
                id: agent.clone(),
                runtime: Runtime::Antigravity,
                device: device.clone(),
                role: AgentRole::Worker,
                title: None,
                repo: None,
                branch: None,
                cwd: None,
                native_ids: BTreeMap::from([("orca_session_id".into(), agent.native().to_owned())]),
                forked_from: None,
                parent_agent: None,
                wakeable: Some(true),
            })
            .await
            .unwrap();
        assert_eq!(
            active_runs_for(user_client.clone(), agent.clone())
                .await
                .len(),
            1,
            "registered running {agent} must have an active interactive run before reconcile"
        );
    }

    orca.sessions.lock().unwrap().insert(
        orca_closed.native().to_owned(),
        SessionInfo {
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
    // `orca_deleted` intentionally absent from `orca.sessions` -> returns Ok(None).
    server.clock.advance(chrono::TimeDelta::seconds(10));

    let synced_orca = daemon_t3_primary
        .reconcile_local_interactive_running_agents(server.clock.now())
        .await;
    assert_eq!(synced_orca, 2);

    let agents = user_client.agents(None).await.unwrap();
    assert_eq!(
        agents.iter().find(|a| a.id == orca_closed).unwrap().state,
        board_proto::AgentState::Ended
    );
    assert_eq!(
        agents.iter().find(|a| a.id == orca_deleted).unwrap().state,
        board_proto::AgentState::Ended
    );
    assert!(
        active_runs_for(user_client.clone(), orca_closed.clone())
            .await
            .is_empty(),
        "closed secondary orca: session's interactive run must be closed"
    );
    assert!(
        active_runs_for(user_client.clone(), orca_deleted.clone())
            .await
            .is_empty(),
        "deleted secondary orca: session's interactive run must be closed"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn surface_task_cli_preserves_original_403_when_user_home_has_approver_token() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let dev_name: DeviceName = "workstation-pro".parse().unwrap();
    let dev_token = board_server::create_device(&db_path, &dev_name, false).unwrap();
    let approver_token = board_server::create_device_with_kind(
        &db_path,
        &"workstation-approver".parse::<DeviceName>().unwrap(),
        board_server::DeviceTokenKind::Approver,
    )
    .unwrap();
    let user_token = board_server::create_device(
        &db_path,
        &"workstation-user".parse::<DeviceName>().unwrap(),
        true,
    )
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
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    // 1. Verify server-side auth boundary stays intact: approver token is still rejected with 403.
    let approver_client = Client::new(&base_url, approver_token.clone(), None, None).unwrap();
    let missing_id: board_proto::TaskId = "app-999999".parse().unwrap();
    let direct_err = approver_client
        .surface_task(&missing_id, &SurfaceTaskRequest::default())
        .await
        .unwrap_err();
    assert_eq!(
        board::client::error_code(&direct_err),
        Some(board_proto::ErrorCode::Forbidden)
    );
    assert!(
        format!("{direct_err:#}")
            .contains("approver tokens may only call approved-change endpoints"),
        "approver token must remain rejected on task.surface: {direct_err:#}"
    );

    let dev_home = dir.path().join("dev-home");
    let approver_home = dir.path().join("approver-user-home");
    let real_user_home = dir.path().join("real-user-home");
    for (home_dir, device_str, token) in [
        (&dev_home, "workstation-pro", &dev_token),
        (&approver_home, "workstation-approver", &approver_token),
        (&real_user_home, "workstation-user", &user_token),
    ] {
        std::fs::create_dir_all(home_dir).unwrap();
        std::fs::write(
            home_dir.join("config.toml"),
            format!("server = {:?}\ndevice = {:?}\n", base_url, device_str),
        )
        .unwrap();
        std::fs::write(home_dir.join("token"), token).unwrap();
    }

    // 2. `board task surface app-999999 --json` with device token in BOARD_HOME and scoped
    //    --approver token in BOARD_USER_HOME: preserves original 403 (`only the user may do this`),
    //    does NOT mask it with `approver tokens may only call approved-change endpoints`, and
    //    surfaces actionable guidance with `--device workstation-pro` and `--user`.
    let out_masked_check = tokio::task::spawn_blocking({
        let dev_home = dev_home.clone();
        let approver_home = approver_home.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_board"))
                .env("BOARD_HOME", &dev_home)
                .env("BOARD_USER_HOME", &approver_home)
                .env_remove("BOARD_TOKEN")
                .args(["task", "surface", "app-999999", "--json"])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!out_masked_check.status.success());
    let stderr = String::from_utf8_lossy(&out_masked_check.stderr);
    assert!(
        stderr.contains("only the user may do this"),
        "must preserve original 403 context, got: {stderr}"
    );
    assert!(
        !stderr.contains("approver tokens may only call approved-change endpoints"),
        "must not mask original 403 with approver-token rejection, got: {stderr}"
    );
    assert!(
        stderr.contains("--device workstation-pro"),
        "must guide caller toward --device <own-device>, got: {stderr}"
    );
    assert!(
        stderr.contains("--user"),
        "must guide caller toward a --user token, got: {stderr}"
    );

    // 3. Same BOARD_HOME + approver BOARD_USER_HOME with `--device workstation-pro` passes auth
    //    via own_daemon_self and reaches 404 not_found (proving --device works as guided).
    let out_own_device = tokio::task::spawn_blocking({
        let dev_home = dev_home.clone();
        let approver_home = approver_home.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_board"))
                .env("BOARD_HOME", &dev_home)
                .env("BOARD_USER_HOME", &approver_home)
                .env_remove("BOARD_TOKEN")
                .args([
                    "task",
                    "surface",
                    "app-999999",
                    "--device",
                    "workstation-pro",
                    "--json",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!out_own_device.status.success());
    let own_stderr = String::from_utf8_lossy(&out_own_device.stderr);
    assert!(
        own_stderr.contains("not_found"),
        "--device workstation-pro must pass auth and reach not_found, got: {own_stderr}"
    );

    // 4. Same BOARD_HOME with a real `--user` token in BOARD_USER_HOME retries transparently and
    //    reaches 404 not_found.
    let out_real_user = tokio::task::spawn_blocking({
        let dev_home = dev_home.clone();
        let real_user_home = real_user_home.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_board"))
                .env("BOARD_HOME", &dev_home)
                .env("BOARD_USER_HOME", &real_user_home)
                .env_remove("BOARD_TOKEN")
                .args(["task", "surface", "app-999999", "--json"])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!out_real_user.status.success());
    let user_stderr = String::from_utf8_lossy(&out_real_user.stderr);
    assert!(
        user_stderr.contains("not_found"),
        "real --user home fallback must pass auth and reach not_found, got: {user_stderr}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn surface_task_orca_requests_reveal_and_returns_worktree_id() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();

    // Initialize a real git repo so `task.surface` exercises `orca worktree create --activate`.
    let repo_dir = dir.path().join("orca-repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.email", "test@example.com"][..],
        &["config", "user.name", "Test User"][..],
    ] {
        let st = Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success());
    }
    std::fs::write(repo_dir.join("README.md"), "# demo\n").unwrap();
    for args in [&["add", "."][..], &["commit", "-m", "init"][..]] {
        let st = Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success());
    }

    let wt_dir = dir.path().join("orca-wt-surfaced");
    std::fs::create_dir_all(&wt_dir).unwrap();
    let expected_wt_id = format!("repo-orca-1::{}", wt_dir.display());
    let orca_log = dir.path().join("orca-surface.log");
    let mock_orca = dir.path().join("mock-orca");
    common::script::write_script(
        &mock_orca,
        &format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "worktree create")
    printf '%s\n' '{{"id":"wc1","ok":true,"result":{{"launch":{{"outcome":{{"kind":"structured","orcaSessionId":"orca_session_id:aaaa9999-1111-2222-3333-bbbb44445555"}}}}}}}}'
    ;;
  "agent show")
    printf '%s\n' '{{"id":"as1","ok":true,"result":{{"orcaSessionId":"orca_session_id:aaaa9999-1111-2222-3333-bbbb44445555","kind":"chat","places":[{{"orcaSessionId":"orca_session_id:aaaa9999-1111-2222-3333-bbbb44445555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"{wt_id}","workspace":"task-surface","hostId":"local","title":"Surfaced chat","updatedAt":1798235331423}}]}}}}'
    ;;
  *)
    echo "unexpected orca invocation: $@" >&2
    exit 1
    ;;
esac
"#,
            log = orca_log.display(),
            wt_id = expected_wt_id,
        ),
    );

    let server = start_server(dir.path(), "orca-mac").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "orca-mac".parse().unwrap();
    let board_slug: BoardSlug = "orca-wt".parse().unwrap();

    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Orca WorktreeId".into(),
            goal: "Verify Orca --activate and worktree_id propagation".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let acp_agent: AgentId = "acp:run-orca-wt".parse().unwrap();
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
            title: "Reveal Orca worktree chat".into(),
            body: "Should pass --activate and return worktree_id.".into(),
            acceptance: "Surface response includes worktree_id.".into(),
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

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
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
            orca_bin: Some(mock_orca.clone()),
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), repo_dir);

    let orca_host: Arc<dyn InteractiveHost> =
        Arc::new(board::interactive_host::orca::OrcaHost::new(&mock_orca));
    let (_cfg_tx, cfg_rx) = watch::channel(cfg);
    let (stopper, shutdown) = Shutdown::manual();
    let rpc_handle = device_rpc::spawn_with_home(
        dev_client,
        device.clone(),
        cfg_rx,
        Some(orca_host),
        home,
        shutdown,
    );

    let resp = user_client
        .surface_task(
            &task.id,
            &SurfaceTaskRequest {
                device: Some(device.clone()),
                ask_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(resp.host_kind, "orca");
    assert_eq!(resp.session_id, "aaaa9999-1111-2222-3333-bbbb44445555");
    assert_eq!(resp.worktree_id.as_deref(), Some(expected_wt_id.as_str()));
    assert_eq!(
        resp.worktree.as_deref(),
        Some(wt_dir.display().to_string().as_str())
    );

    let formatted = format_surface_output(&resp);
    assert!(
        formatted
            .text
            .contains(&format!("worktree_id: {expected_wt_id}")),
        "CLI output must include worktree_id: {expected_wt_id}"
    );
    assert_eq!(
        formatted.json["worktree_id"].as_str(),
        Some(expected_wt_id.as_str())
    );

    let detail = user_client.task(&task.id).await.unwrap();
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains(&format!("worktree_id: {expected_wt_id}"))),
        "Trail Rule note must record worktree_id"
    );

    let invocations: Vec<String> = std::fs::read_to_string(&orca_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert!(
        invocations
            .iter()
            .any(|l| l.starts_with("worktree create ") && l.contains("--activate")),
        "task.surface must pass --activate to `orca worktree create`: {invocations:?}"
    );
    assert!(
        !invocations.iter().any(|l| l.starts_with("agent read ")),
        "task.surface read_session(..., 0) must not invoke unnecessary `orca agent read`: {invocations:?}"
    );

    stopper.stop();
    let _ = rpc_handle.await;
}

#[tokio::test]
async fn surface_task_rejects_unaccepted_proposal_in_prepare_and_commit() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    std::fs::create_dir_all(home.state_dir()).unwrap();
    let project_dir = dir.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    let server = start_server(dir.path(), "mac-pro").await;
    let user_client = Client::new(&server.base_url, server.user_token.clone(), None, None).unwrap();
    let dev_client =
        Client::new(&server.base_url, server.device_token.clone(), None, None).unwrap();
    let device: DeviceName = "mac-pro".parse().unwrap();

    let board_slug: BoardSlug = "prop-surface".parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: board_slug.clone(),
            title: "Proposal Surface".into(),
            goal: "Block surfacing unaccepted proposals into doing".into(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![device.clone()],
            temporary: false,
        })
        .await
        .unwrap();

    let proposer: AgentId = "acp:proposer".parse().unwrap();
    let proposer_client = dev_client.with_agent(Some(proposer.clone()));
    proposer_client
        .register(&RegisterAgent {
            id: proposer.clone(),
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

    let task = proposer_client
        .create_task(&CreateTask {
            board: board_slug.clone(),
            title: "Proposal: unaccepted surface test".into(),
            body: "Proposal: body".into(),
            acceptance: "Acceptance".into(),
            priority: Priority::P2,
            parent: None,
            blockers: vec![],
            auto: Some(false),
            agent: proposer,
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
            proposal: Some(true),
        })
        .await
        .unwrap();
    assert_eq!(task.status, TaskStatus::Open);
    assert!(!task.auto);
    assert_eq!(task.is_proposal, Some(true));

    dev_client
        .device_heartbeat(
            &device,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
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
            ..Default::default()
        }),
        ..Config::default()
    };
    cfg.board_projects.insert(board_slug.clone(), project_dir);

    let host_impl = Arc::new(GatedHost::new("pro", true, 0));
    let host: Arc<dyn InteractiveHost> = host_impl.clone();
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

    // 1. `prepare_surface` rejects an unaccepted proposal before launching any RPC.
    let err = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap_err();
    let srv = err
        .chain()
        .find_map(|c| c.downcast_ref::<board::client::ServerError>())
        .expect("expected structured ServerError");
    assert_eq!(srv.status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(srv.code(), board_proto::ErrorCode::InvalidTransition);
    assert!(
        srv.error.message.contains("proposal not yet accepted"),
        "expected unaccepted proposal error, got: {}",
        srv.error.message
    );
    assert!(
        srv.error.next.as_deref().is_some_and(|n| !n.is_empty()),
        "expected actionable next hint on unaccepted proposal error"
    );
    assert_eq!(
        host_impl.launch_count(),
        0,
        "prepare_surface must reject unaccepted proposal before invoking task.surface RPC"
    );
    let after_prepare = user_client.task(&task.id).await.unwrap().task;
    assert_eq!(after_prepare.status, TaskStatus::Open);
    assert!(after_prepare.owner.is_none());

    // 2. Accept the proposal so `prepare_surface` passes, then unaccept it during the RPC
    //    window so `commit_surface` must reject it and leave the task open/unowned.
    let accepted = user_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: None,
                version: after_prepare.version,
                status: None,
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: Some(true),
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
            },
        )
        .await
        .unwrap();
    assert!(accepted.auto);
    assert_eq!(accepted.is_proposal, Some(true));

    let entered = host_impl.entered.notified();
    let c1 = user_client.clone();
    let tid = task.id.clone();
    let surface_fut =
        tokio::spawn(async move { c1.surface_task(&tid, &SurfaceTaskRequest::default()).await });
    entered.await;

    let reverted = user_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: None,
                version: accepted.version,
                status: None,
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: Some(false),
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
            },
        )
        .await
        .unwrap();
    assert!(!reverted.auto);
    assert_eq!(reverted.is_proposal, Some(true));

    host_impl.release.notify_waiters();
    let commit_err = surface_fut.await.unwrap().unwrap_err();
    let commit_srv = commit_err
        .chain()
        .find_map(|c| c.downcast_ref::<board::client::ServerError>())
        .expect("expected structured ServerError from commit_surface");
    assert_eq!(commit_srv.status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(commit_srv.code(), board_proto::ErrorCode::InvalidTransition);
    assert!(
        commit_srv
            .error
            .message
            .contains("proposal not yet accepted"),
        "expected unaccepted proposal error from commit_surface, got: {}",
        commit_srv.error.message
    );
    assert!(
        commit_srv
            .error
            .next
            .as_deref()
            .is_some_and(|n| !n.is_empty()),
        "expected actionable next hint from commit_surface"
    );

    let after_commit = user_client.task(&task.id).await.unwrap().task;
    assert_eq!(
        after_commit.status,
        TaskStatus::Open,
        "commit_surface must not transition an unaccepted proposal into doing"
    );
    assert!(
        after_commit.owner.is_none(),
        "commit_surface must not assign an owner to an unaccepted proposal"
    );

    // 3. Accepting the proposal again allows surfacing into doing.
    user_client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: None,
                version: after_commit.version,
                status: None,
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
                auto: Some(true),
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
            },
        )
        .await
        .unwrap();
    host_impl.set_gated(false);
    let resp = user_client
        .surface_task(&task.id, &SurfaceTaskRequest::default())
        .await
        .unwrap();
    assert_eq!(resp.task.id, task.id);
    let surfaced = user_client.task(&task.id).await.unwrap().task;
    assert_eq!(surfaced.status, TaskStatus::Doing);
    assert_eq!(surfaced.owner.as_ref(), Some(&resp.agent_id));

    stopper.stop();
    let _ = rpc_handle.await;
}
