//! End-to-end tests for the Layer-3-agnostic `board host` CLI facade (Contract A):
//! - All 7 subcommands (`info`, `projects`, `sessions`, `launch`, `send`, `read`, `interrupt`)
//!   locally against `T3Host`, `MockHost`, and `NoopHost` / `kind = "none" | "orca" | "herdr"`
//! - All 7 subcommands remotely over `device_rpc` (`--device <alias>`) against a real
//!   in-process `board_server` and `daemon::device_rpc` bridge
//! - CLI binary invocations with `--json`, `--flag=<val>` leading-hyphen values, and structured
//!   `{ error: { code, message, next } }` domain errors (including `session_not_found` and
//!   `no_interactive_host`).

#![allow(clippy::disallowed_methods)]

mod common;

use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use board::cli::{Cli, Command as CliCommand, try_parse_from};
use board::config::{Config, InteractiveHostConfig, InteractiveHostKind};
use board::host_cli::{HostCommand, execute_local, execute_remote_with_host};
use board::interactive_host::remote::RemoteInteractiveHost;
use board::interactive_host::t3::rpc_host;
use board::interactive_host::{
    HostCapabilities, InteractiveHost, LaunchOptions, NoopHost, RecentMessages, SessionDetail,
    SessionInfo, SessionMessage, SessionSummary,
};
use board::t3::{SendMode, T3Cli};
use board_proto::{AgentSource, DeviceHeartbeat, DeviceName};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use chrono::Utc;
use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::net::TcpListener;

#[derive(Debug, PartialEq, Eq)]
struct LaunchedCall {
    prompt: String,
    title: Option<String>,
    worktree_base: Option<String>,
    local: bool,
}

#[derive(Default)]
struct MockHost {
    launched: Mutex<Vec<LaunchedCall>>,
    sent: Mutex<Vec<(String, String, SendMode)>>,
    interrupted: Mutex<Vec<String>>,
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
            supports_steer: true,
            supports_interrupt: true,
            supports_pr_link: false,
            supports_worktree_create: true,
        }
    }

    fn session_info<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async { Ok(None) })
    }

    fn send<'a>(&'a self, sid: &'a str, msg: &'a str, mode: SendMode) -> BoxFuture<'a, Result<()>> {
        self.sent
            .lock()
            .unwrap()
            .push((sid.to_owned(), msg.to_owned(), mode));
        Box::pin(async { Ok(()) })
    }

    fn interrupt<'a>(&'a self, sid: &'a str) -> BoxFuture<'a, Result<()>> {
        self.interrupted.lock().unwrap().push(sid.to_owned());
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }

    fn list_project_sessions<'a>(
        &'a self,
        _: &'a Path,
    ) -> BoxFuture<'a, Result<Option<Vec<SessionSummary>>>> {
        Box::pin(async {
            Ok(Some(vec![
                SessionSummary {
                    session_id: "orca-busy-1".into(),
                    title: "Active refactor".into(),
                    status: "running".into(),
                    busy: true,
                    updated_at: "2026-12-25T12:00:00Z".into(),
                    settled: false,
                    open_prs: 1,
                    parent_session_id: None,
                    cwd: Some("/tmp/wt-busy".into()),
                    deep_link: Some("orca://session/orca-busy-1".into()),
                },
                SessionSummary {
                    session_id: "orca-idle-2".into(),
                    title: "Done audit".into(),
                    status: "idle".into(),
                    busy: false,
                    updated_at: "2026-12-25T11:00:00Z".into(),
                    settled: true,
                    open_prs: 0,
                    parent_session_id: None,
                    cwd: None,
                    deep_link: None,
                },
            ]))
        })
    }

    fn read_session<'a>(
        &'a self,
        sid: &'a str,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<SessionDetail>>> {
        let sid = sid.to_owned();
        Box::pin(async move {
            if sid != "orca-busy-1" {
                return Ok(None);
            }
            Ok(Some(SessionDetail {
                session_id: sid,
                title: "Active refactor".into(),
                status: "running".into(),
                busy: true,
                archived: false,
                settled: false,
                run_count: Some(3),
                runtime: None,
                worktree: Some("/tmp/wt-busy".into()),
                worktree_id: None,
                branch: Some("feat/contract-a".into()),
                updated_at: Some("2026-12-25T12:00:00Z".into()),
                deep_link: Some("orca://session/orca-busy-1".into()),
                messages: vec![
                    SessionMessage {
                        role: "user".into(),
                        text: "Implement Contract A".into(),
                        run_id: Some("r1".into()),
                    },
                    SessionMessage {
                        role: "assistant".into(),
                        text: "Working on host CLI now.".into(),
                        run_id: Some("r1".into()),
                    },
                ],
            }))
        })
    }

    fn launch_session<'a>(
        &'a self,
        _: &'a Path,
        prompt: &'a str,
        options: &'a LaunchOptions<'a>,
    ) -> BoxFuture<'a, Result<String>> {
        self.launched.lock().unwrap().push(LaunchedCall {
            prompt: prompt.to_owned(),
            title: options.title.map(str::to_owned),
            worktree_base: options.worktree_base.map(str::to_owned),
            local: options.local,
        });
        Box::pin(async { Ok("orca-new-3".to_owned()) })
    }

    fn send_remote_message<'a>(
        &'a self,
        sid: &'a str,
        msg: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        self.send_remote_message_with_mode(sid, msg, SendMode::Queue)
    }

    fn send_remote_message_with_mode<'a>(
        &'a self,
        sid: &'a str,
        msg: &'a str,
        mode: SendMode,
    ) -> BoxFuture<'a, Result<bool>> {
        if sid != "orca-busy-1" {
            return Box::pin(async { Ok(false) });
        }
        self.sent
            .lock()
            .unwrap()
            .push((sid.to_owned(), msg.to_owned(), mode));
        Box::pin(async { Ok(true) })
    }
}

#[test]
fn clap_accepts_consumer_flags_with_leading_hyphens_and_device_positions() {
    let parsed: Cli = try_parse_from([
        "board",
        "host",
        "launch",
        "--device",
        "mac-pro",
        "--project",
        "agent-board",
        "--prompt=-leading dash prompt",
        "--title=-leading title",
        "--worktree",
        "none",
        "--json",
    ])
    .unwrap();
    assert!(parsed.json);
    match parsed.command {
        CliCommand::Host(h) => {
            assert_eq!(h.device.as_ref().map(DeviceName::as_str), Some("mac-pro"));
            match h.command {
                HostCommand::Launch {
                    project,
                    prompt,
                    title,
                    worktree,
                    ..
                } => {
                    assert_eq!(project, "agent-board");
                    assert_eq!(prompt, "-leading dash prompt");
                    assert_eq!(title.as_deref(), Some("-leading title"));
                    assert_eq!(worktree.as_deref(), Some("none"));
                }
                other => panic!("expected launch, got {other:?}"),
            }
        }
        other => panic!("expected host, got {other:?}"),
    }

    let send_parsed: Cli = try_parse_from([
        "board",
        "host",
        "--device",
        "mac-air",
        "send",
        "sess-42",
        "--message=-steer now",
        "--steer",
        "--json",
    ])
    .unwrap();
    match send_parsed.command {
        CliCommand::Host(h) => {
            assert_eq!(h.device.as_ref().map(DeviceName::as_str), Some("mac-air"));
            match h.command {
                HostCommand::Send {
                    session_id,
                    message,
                    steer,
                    ..
                } => {
                    assert_eq!(session_id, "sess-42");
                    assert_eq!(message, "-steer now");
                    assert!(steer);
                }
                other => panic!("expected send, got {other:?}"),
            }
        }
        other => panic!("expected host, got {other:?}"),
    }
}

#[tokio::test]
async fn execute_local_covers_mock_host_and_noop_host() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("demo");
    std::fs::create_dir_all(repo.join(".git/refs/remotes/origin")).unwrap();
    std::fs::write(
        repo.join(".git/refs/remotes/origin/HEAD"),
        "ref: refs/remotes/origin/main\n",
    )
    .unwrap();

    let mut cfg = Config {
        device: Some("mac-local".parse().unwrap()),
        ..Config::default()
    };
    cfg.projects
        .insert("github.com/acme/demo".into(), repo.clone());

    let mock = MockHost::default();

    // 1. info
    let info = execute_local(Some(&mock), &cfg, HostCommand::Info)
        .await
        .unwrap();
    assert_eq!(info.json["kind"], "orca");
    assert_eq!(info.json["device"], "mac-local");
    assert_eq!(info.json["available"], true);
    assert_eq!(info.json["capabilities"]["supports_steer"], true);
    assert_eq!(info.json["capabilities"]["supports_pr_link"], false);

    // 2. projects
    let projs = execute_local(Some(&mock), &cfg, HostCommand::Projects)
        .await
        .unwrap();
    let arr = projs.json.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["id"], "github.com/acme/demo");
    assert_eq!(arr[0]["name"], "demo");
    assert_eq!(arr[0]["root_path"], repo.display().to_string());
    assert_eq!(arr[0]["default_branch"], "main");

    // 3. sessions (--active vs all)
    let all_sessions = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Sessions {
            project: Some("demo".into()),
            active: false,
            limit: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(all_sessions.json.as_array().unwrap().len(), 2);

    let active_sessions = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Sessions {
            project: None,
            active: true,
            limit: None,
        },
    )
    .await
    .unwrap();
    let active_arr = active_sessions.json.as_array().unwrap();
    assert_eq!(active_arr.len(), 1);
    assert_eq!(active_arr[0]["session_id"], "orca-busy-1");
    assert_eq!(active_arr[0]["agent_id"], "herder:orca-busy-1");
    assert_eq!(active_arr[0]["host_kind"], "orca");
    assert_eq!(active_arr[0]["cwd"], "/tmp/wt-busy");
    assert_eq!(active_arr[0]["deep_link"], "orca://session/orca-busy-1");

    // 4. launch
    let launched = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Launch {
            project: "demo".into(),
            prompt: "-hello world".into(),
            title: Some("Start task".into()),
            worktree: Some("origin/main".into()),
            branch: None,
            wait_secs: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(launched.json["session_id"], "orca-new-3");
    assert_eq!(launched.json["agent_id"], "herder:orca-new-3");
    assert_eq!(launched.json["host_kind"], "orca");
    assert_eq!(launched.json["status"], "starting");
    assert_eq!(
        mock.launched.lock().unwrap().as_slice(),
        &[LaunchedCall {
            prompt: "-hello world".to_owned(),
            title: Some("Start task".to_owned()),
            worktree_base: Some("origin/main".to_owned()),
            local: false,
        }]
    );

    // 5. send (--steer) & missing session
    let sent = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Send {
            session_id: "orca-busy-1".into(),
            message: "-change course".into(),
            steer: true,
            wait_secs: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(sent.json["session_id"], "orca-busy-1");
    assert_eq!(sent.json["delivered"], true);
    assert_eq!(sent.json["status"], "steered");
    assert_eq!(
        mock.sent.lock().unwrap().as_slice(),
        &[(
            "orca-busy-1".to_owned(),
            "-change course".to_owned(),
            SendMode::Steer,
        )]
    );

    let miss_send = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Send {
            session_id: "missing-99".into(),
            message: "hi".into(),
            steer: false,
            wait_secs: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(miss_send.code, "session_not_found");
    assert!(miss_send.next.is_some());

    // 6. read
    let read = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Read {
            session_id: "orca-busy-1".into(),
            messages: Some(5),
            max_chars: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.json["session_id"], "orca-busy-1");
    assert_eq!(read.json["agent_id"], "herder:orca-busy-1");
    assert_eq!(read.json["cwd"], "/tmp/wt-busy");
    assert_eq!(read.json["deep_link"], "orca://session/orca-busy-1");
    assert_eq!(read.json["last_message"], "Working on host CLI now.");
    assert_eq!(read.json["messages"].as_array().unwrap().len(), 2);

    // 7. interrupt
    let interrupted = execute_local(
        Some(&mock),
        &cfg,
        HostCommand::Interrupt {
            session_id: "orca-busy-1".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(interrupted.json["session_id"], "orca-busy-1");
    assert_eq!(interrupted.json["interrupted"], true);
    assert_eq!(interrupted.json["status"], "interrupted");
    assert_eq!(interrupted.json["title"], "Active refactor");
    assert_eq!(
        mock.interrupted.lock().unwrap().as_slice(),
        &["orca-busy-1"]
    );

    // 8. NoopHost & kind = "none" graceful behavior
    let noop_cfg = Config {
        device: Some("mac-acp".parse().unwrap()),
        interactive_host: Some(InteractiveHostConfig {
            kind: InteractiveHostKind::None,
            ..Default::default()
        }),
        ..Config::default()
    };
    let noop_info = execute_local(Some(&NoopHost), &noop_cfg, HostCommand::Info)
        .await
        .unwrap();
    assert_eq!(noop_info.json["kind"], "none");
    assert_eq!(noop_info.json["available"], false);
    assert_eq!(noop_info.json["capabilities"]["supports_steer"], false);

    let noop_err = execute_local(Some(&NoopHost), &noop_cfg, HostCommand::Projects)
        .await
        .unwrap_err();
    assert_eq!(noop_err.code, "no_interactive_host");
    assert!(
        noop_err
            .next
            .as_deref()
            .is_some_and(|n| n.contains("--device")),
        "{noop_err:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn board_host_binary_and_device_rpc_work_end_to_end_with_t3_host_and_none() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("agent-board");
    std::fs::create_dir_all(repo.join(".git/refs/remotes/origin")).unwrap();
    std::fs::write(
        repo.join(".git/refs/remotes/origin/HEAD"),
        "ref: refs/remotes/origin/main\n",
    )
    .unwrap();

    let args_log = dir.path().join("t3-args.log");
    let fake_t3 = dir.path().join("fake-t3");
    common::script::write_script(
        &fake_t3,
        &format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "thread list")
    printf '%s\n' '[{{"threadId":"thr-1","title":"Ship Contract A","status":"running","updatedAt":"2026-12-25T12:00:00Z","worktreePath":"{repo}","link":"https://t3.local/thr-1"}}]'
    ;;
  "thread show")
    if [ "$6" = "thr-missing" ]; then
      echo "Thread thr-missing is no longer available." >&2
      exit 1
    fi
    printf '%s\n' '{{"thread":{{"threadId":"thr-1","title":"Ship Contract A","status":"running","activeRunId":"r1","runCount":1,"worktreePath":"{repo}","branch":"main","updatedAt":"2026-12-25T12:00:00Z","link":"https://t3.local/thr-1"}},"messages":[{{"role":"user","runId":"r1","text":"hi"}},{{"role":"assistant","runId":"r1","text":"on it"}}]}}'
    ;;
  "thread start")
    cat > /dev/null
    printf '%s\n' '{{"threadId":"thr-launched-9"}}'
    ;;
  "thread send")
    cat > /dev/null
    if echo "$@" | grep -q "thr-missing"; then
      echo "unknown thread thr-missing" >&2
      exit 1
    fi
    exit 0
    ;;
  "thread interrupt")
    printf '%s\n' '{{"interrupted":true}}'
    ;;
  *)
    echo "unexpected args: $@" >&2
    exit 1
    ;;
esac
"#,
            log = args_log.display(),
            repo = repo.display(),
        ),
    );

    // 1. Subprocess binary test: local `board host` with T3Host configured in BOARD_HOME.
    let board_home = dir.path().join("board-home-t3");
    std::fs::create_dir_all(&board_home).unwrap();
    let cfg_toml = format!(
        "device = \"mac-t3\"\nt3_bin = {:?}\n\n[interactive_host]\nkind = \"t3\"\n\n[projects]\n\"github.com/syz51/agent-board\" = {:?}\n",
        fake_t3.display().to_string(),
        repo.display().to_string(),
    );
    std::fs::write(board_home.join("config.toml"), cfg_toml).unwrap();

    let run_bin = |home: &Path, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_board"))
            .env("BOARD_HOME", home)
            .args(args)
            .output()
            .unwrap()
    };

    let info_out = run_bin(&board_home, &["host", "info", "--json"]);
    assert!(
        info_out.status.success(),
        "{}",
        String::from_utf8_lossy(&info_out.stderr)
    );
    let info_json: Value = serde_json::from_slice(&info_out.stdout).unwrap();
    assert_eq!(info_json["kind"], "t3");
    assert_eq!(info_json["device"], "mac-t3");
    assert_eq!(info_json["available"], true);
    assert_eq!(info_json["capabilities"]["supports_steer"], true);
    assert_eq!(info_json["capabilities"]["supports_interrupt"], true);
    assert_eq!(info_json["capabilities"]["supports_pr_link"], true);
    assert_eq!(info_json["capabilities"]["supports_worktree_create"], true);

    let projs_out = run_bin(&board_home, &["host", "projects", "--json"]);
    assert!(projs_out.status.success());
    let projs_json: Value = serde_json::from_slice(&projs_out.stdout).unwrap();
    assert_eq!(projs_json[0]["id"], "github.com/syz51/agent-board");
    assert_eq!(projs_json[0]["name"], "agent-board");
    assert_eq!(projs_json[0]["default_branch"], "main");

    let sess_out = run_bin(&board_home, &["host", "sessions", "--active", "--json"]);
    assert!(sess_out.status.success());
    let sess_json: Value = serde_json::from_slice(&sess_out.stdout).unwrap();
    assert_eq!(sess_json[0]["session_id"], "thr-1");
    assert_eq!(sess_json[0]["agent_id"], "t3:thr-1");
    assert_eq!(sess_json[0]["host_kind"], "t3");
    assert_eq!(sess_json[0]["deep_link"], "https://t3.local/thr-1");

    let launch_out = run_bin(
        &board_home,
        &[
            "host",
            "launch",
            "--project",
            "agent-board",
            "--prompt=-dash prompt",
            "--worktree",
            "none",
            "--json",
        ],
    );
    assert!(
        launch_out.status.success(),
        "{}",
        String::from_utf8_lossy(&launch_out.stderr)
    );
    let launch_json: Value = serde_json::from_slice(&launch_out.stdout).unwrap();
    assert_eq!(launch_json["session_id"], "thr-launched-9");
    assert_eq!(launch_json["agent_id"], "t3:thr-launched-9");

    let send_out = run_bin(
        &board_home,
        &[
            "host",
            "send",
            "thr-1",
            "--message=-steer msg",
            "--steer",
            "--json",
        ],
    );
    assert!(
        send_out.status.success(),
        "{}",
        String::from_utf8_lossy(&send_out.stderr)
    );
    let send_json: Value = serde_json::from_slice(&send_out.stdout).unwrap();
    assert_eq!(send_json["delivered"], true);
    assert_eq!(send_json["status"], "steered");

    let read_out = run_bin(
        &board_home,
        &["host", "read", "thr-1", "--messages", "4", "--json"],
    );
    assert!(read_out.status.success());
    let read_json: Value = serde_json::from_slice(&read_out.stdout).unwrap();
    assert_eq!(read_json["session_id"], "thr-1");
    assert_eq!(read_json["last_message"], "on it");

    let int_out = run_bin(&board_home, &["host", "interrupt", "thr-1", "--json"]);
    assert!(int_out.status.success());
    let int_json: Value = serde_json::from_slice(&int_out.stdout).unwrap();
    assert_eq!(int_json["interrupted"], true);
    assert_eq!(int_json["status"], "interrupted");

    // Permanent session_not_found returns structured JSON error with code + next.
    let miss_out = run_bin(&board_home, &["host", "read", "thr-missing", "--json"]);
    assert!(!miss_out.status.success());
    let miss_json: Value = serde_json::from_slice(&miss_out.stdout).unwrap();
    assert_eq!(miss_json["error"]["code"], "session_not_found");
    assert!(miss_json["error"]["next"].as_str().is_some());

    // 2. Subprocess binary test: `kind = "none"` reports available=false on info and
    //    actionable `no_interactive_host` JSON error on operational subcommands.
    let board_home_none = dir.path().join("board-home-none");
    std::fs::create_dir_all(&board_home_none).unwrap();
    std::fs::write(
        board_home_none.join("config.toml"),
        "device = \"mac-headless\"\n[interactive_host]\nkind = \"none\"\n",
    )
    .unwrap();
    let none_info = run_bin(&board_home_none, &["host", "info", "--json"]);
    assert!(none_info.status.success());
    let none_info_json: Value = serde_json::from_slice(&none_info.stdout).unwrap();
    assert_eq!(none_info_json["kind"], "none");
    assert_eq!(none_info_json["available"], false);

    let none_sessions = run_bin(&board_home_none, &["host", "sessions", "--json"]);
    assert!(!none_sessions.status.success());
    let none_err_json: Value = serde_json::from_slice(&none_sessions.stdout).unwrap();
    assert_eq!(none_err_json["error"]["code"], "no_interactive_host");
    assert!(none_err_json["error"]["next"].as_str().is_some());

    // 2b. Unattached `kind = "herdr"` and offline `kind = "orca"` / `"t3"` (missing binary).
    {
        let hdir = dir.path().join("board-home-herdr");
        std::fs::create_dir_all(&hdir).unwrap();
        std::fs::write(
            hdir.join("config.toml"),
            "device = \"mac-herdr\"\n[interactive_host]\nkind = \"herdr\"\n",
        )
        .unwrap();
        let info = run_bin(&hdir, &["host", "info", "--json"]);
        assert!(info.status.success());
        let info_j: Value = serde_json::from_slice(&info.stdout).unwrap();
        assert_eq!(info_j["kind"], "herdr");
        assert_eq!(info_j["available"], false);

        let sess = run_bin(&hdir, &["host", "sessions", "--json"]);
        assert!(!sess.status.success());
        let err_j: Value = serde_json::from_slice(&sess.stdout).unwrap();
        assert_eq!(err_j["error"]["code"], "host_unavailable");
        assert!(err_j["error"]["next"].as_str().is_some());
    }

    let missing_orca_home = dir.path().join("board-home-orca-offline");
    std::fs::create_dir_all(&missing_orca_home).unwrap();
    std::fs::write(
        missing_orca_home.join("config.toml"),
        format!(
            "device = \"mac-orca-offline\"\n[interactive_host]\nkind = \"orca\"\norca_bin = {:?}\n[projects]\n\"github.com/syz51/agent-board\" = {:?}\n",
            dir.path().join("does-not-exist-orca").display().to_string(),
            repo.display().to_string(),
        ),
    )
    .unwrap();
    let orca_offline_info = run_bin(&missing_orca_home, &["host", "info", "--json"]);
    assert!(orca_offline_info.status.success());
    let orca_offline_info_j: Value = serde_json::from_slice(&orca_offline_info.stdout).unwrap();
    assert_eq!(orca_offline_info_j["kind"], "orca");
    assert_eq!(orca_offline_info_j["available"], false);
    assert_eq!(
        orca_offline_info_j["capabilities"]["supports_interrupt"],
        false
    );
    assert_eq!(orca_offline_info_j["capabilities"]["supports_steer"], true);

    let orca_offline_sess = run_bin(&missing_orca_home, &["host", "sessions", "--json"]);
    assert!(!orca_offline_sess.status.success());
    let orca_offline_err_j: Value = serde_json::from_slice(&orca_offline_sess.stdout).unwrap();
    assert_eq!(orca_offline_err_j["error"]["code"], "host_offline");
    assert!(orca_offline_err_j["error"]["next"].as_str().is_some());

    let missing_t3_home = dir.path().join("board-home-t3-offline");
    std::fs::create_dir_all(&missing_t3_home).unwrap();
    std::fs::write(
        missing_t3_home.join("config.toml"),
        format!(
            "device = \"mac-offline\"\nt3_bin = {:?}\n[interactive_host]\nkind = \"t3\"\n[projects]\n\"github.com/syz51/agent-board\" = {:?}\n",
            dir.path().join("does-not-exist-t3").display().to_string(),
            repo.display().to_string(),
        ),
    )
    .unwrap();
    let offline_info = run_bin(&missing_t3_home, &["host", "info", "--json"]);
    assert!(offline_info.status.success());
    let offline_info_j: Value = serde_json::from_slice(&offline_info.stdout).unwrap();
    assert_eq!(offline_info_j["kind"], "t3");
    assert_eq!(offline_info_j["available"], false);

    let offline_sess = run_bin(&missing_t3_home, &["host", "sessions", "--json"]);
    assert!(!offline_sess.status.success());
    let offline_err_j: Value = serde_json::from_slice(&offline_sess.stdout).unwrap();
    assert_eq!(offline_err_j["error"]["code"], "host_offline");
    assert!(offline_err_j["error"]["next"].as_str().is_some());

    // 3. Remote `device_rpc` round-trip through real in-process board_server + device_rpc::spawn.
    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let runner_token = board_server::create_device(
        &db_path,
        &"mac-remote".parse::<DeviceName>().unwrap(),
        false,
    )
    .unwrap();
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::new(ManualClock::new(Utc::now())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let remote_dev: DeviceName = "mac-remote".parse().unwrap();
    let runner_client =
        board::client::Client::new(&server_url, runner_token.clone(), None, None).unwrap();
    runner_client
        .device_heartbeat(
            &remote_dev,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(8),
                memory: None,
                capabilities: vec!["os:macos".into()],
                runners: vec!["t3".into()],
                repos: vec!["github.com/syz51/agent-board".into()],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let mut remote_cfg = Config {
        device: Some(remote_dev.clone()),
        t3_bin: Some(fake_t3.clone()),
        ..Config::default()
    };
    remote_cfg
        .projects
        .insert("github.com/syz51/agent-board".into(), repo);
    let (_cfg_tx, cfg_rx) = tokio::sync::watch::channel(remote_cfg);
    let (stopper, shutdown) = board::daemon::Shutdown::manual();
    let rpc_handle = board::daemon::device_rpc::spawn(
        runner_client,
        remote_dev.clone(),
        cfg_rx,
        Some(rpc_host(T3Cli::locate(Some(&fake_t3)))),
        shutdown,
    );

    let user_client =
        board::client::Client::new(&server_url, user_token.clone(), None, None).unwrap();
    let remote = RemoteInteractiveHost::new(user_client);

    let r_info = execute_remote_with_host(&remote, remote_dev.clone(), HostCommand::Info)
        .await
        .unwrap();
    assert_eq!(r_info.json["kind"], "t3");
    assert_eq!(r_info.json["device"], "mac-remote");
    assert_eq!(r_info.json["available"], true);

    let r_projs = execute_remote_with_host(&remote, remote_dev.clone(), HostCommand::Projects)
        .await
        .unwrap();
    assert_eq!(r_projs.json[0]["name"], "agent-board");

    let r_sess = execute_remote_with_host(
        &remote,
        remote_dev.clone(),
        HostCommand::Sessions {
            project: Some("agent-board".into()),
            active: true,
            limit: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(r_sess.json[0]["session_id"], "thr-1");
    assert_eq!(r_sess.json[0]["agent_id"], "t3:thr-1");

    let r_launch = execute_remote_with_host(
        &remote,
        remote_dev.clone(),
        HostCommand::Launch {
            project: "agent-board".into(),
            prompt: "remote launch".into(),
            title: None,
            worktree: Some("none".into()),
            branch: None,
            wait_secs: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(r_launch.json["session_id"], "thr-launched-9");
    assert_eq!(r_launch.json["device"], "mac-remote");

    let r_send = execute_remote_with_host(
        &remote,
        remote_dev.clone(),
        HostCommand::Send {
            session_id: "thr-1".into(),
            message: "remote steer".into(),
            steer: true,
            wait_secs: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(r_send.json["delivered"], true);
    assert_eq!(r_send.json["status"], "steered");

    let r_read = execute_remote_with_host(
        &remote,
        remote_dev.clone(),
        HostCommand::Read {
            session_id: "thr-1".into(),
            messages: Some(4),
            max_chars: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(r_read.json["session_id"], "thr-1");
    assert_eq!(r_read.json["last_message"], "on it");

    let r_int = execute_remote_with_host(
        &remote,
        remote_dev.clone(),
        HostCommand::Interrupt {
            session_id: "thr-1".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(r_int.json["interrupted"], true);
    assert_eq!(r_int.json["status"], "interrupted");

    // 4. Real `board host --device mac-remote` binary routing over device_rpc (user token vs forbidden device token).
    let remote_cli_home = dir.path().join("board-home-remote-cli");
    std::fs::create_dir_all(&remote_cli_home).unwrap();
    std::fs::write(
        remote_cli_home.join("config.toml"),
        format!("server = {:?}\ndevice = \"cli-user\"\n", server_url),
    )
    .unwrap();

    let bin_remote_info = tokio::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .env("BOARD_HOME", &remote_cli_home)
        .env("BOARD_TOKEN", &user_token)
        .args(["host", "info", "--device", "mac-remote", "--json"])
        .output()
        .await
        .unwrap();
    assert!(
        bin_remote_info.status.success(),
        "{}",
        String::from_utf8_lossy(&bin_remote_info.stderr)
    );
    let bin_remote_info_j: Value = serde_json::from_slice(&bin_remote_info.stdout).unwrap();
    assert_eq!(bin_remote_info_j["kind"], "t3");
    assert_eq!(bin_remote_info_j["device"], "mac-remote");
    assert_eq!(bin_remote_info_j["available"], true);

    let bin_remote_forbid = tokio::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .env("BOARD_HOME", &remote_cli_home)
        .env("BOARD_TOKEN", &runner_token)
        .args(["host", "info", "--device", "mac-remote", "--json"])
        .output()
        .await
        .unwrap();
    assert!(!bin_remote_forbid.status.success());
    let forbid_j: Value = serde_json::from_slice(&bin_remote_forbid.stdout).unwrap();
    assert_eq!(forbid_j["error"]["code"], "forbidden");
    assert!(forbid_j["error"]["next"].as_str().is_some());

    stopper.stop();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), rpc_handle).await;
}

#[tokio::test]
async fn remote_host_falls_back_to_legacy_t3_rpc_methods_on_older_daemons() {
    use board_proto::DeviceRpcReply;
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let legacy_token = board_server::create_device(
        &db_path,
        &"legacy-mac".parse::<DeviceName>().unwrap(),
        false,
    )
    .unwrap();
    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::new(ManualClock::new(Utc::now())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let legacy_dev: DeviceName = "legacy-mac".parse().unwrap();
    let legacy_client = board::client::Client::new(&server_url, legacy_token, None, None).unwrap();
    legacy_client
        .device_heartbeat(
            &legacy_dev,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
                capabilities: vec!["os:macos".into()],
                runners: vec!["t3".into()],
                repos: vec!["github.com/syz51/agent-board".into()],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    // Simulate an older daemon that rejects `host.*` with "unknown device RPC method"
    // and only implements legacy `t3.*`.
    let legacy_poller = tokio::spawn({
        let legacy_client = legacy_client.clone();
        let legacy_dev = legacy_dev.clone();
        async move {
            for _ in 0..4 {
                let calls = legacy_client
                    .poll_device_rpc(&legacy_dev, 5)
                    .await
                    .unwrap_or_default();
                for call in calls {
                    let reply = match call.method.as_str() {
                        "t3.projects.list" => DeviceRpcReply {
                            ok: true,
                            result: Some(json!({
                                "projects": [{
                                    "name": "agent-board",
                                    "key": "github.com/syz51/agent-board",
                                    "path": "/tmp/agent-board",
                                    "kind": "repo"
                                }]
                            })),
                            error: None,
                        },
                        other => DeviceRpcReply {
                            ok: false,
                            result: None,
                            error: Some(format!("unknown device RPC method {other:?}")),
                        },
                    };
                    let _ = legacy_client
                        .reply_device_rpc(&legacy_dev, &call.id, &reply)
                        .await;
                }
            }
        }
    });

    let user_client =
        board::client::Client::new(&server_url, user_token.clone(), None, None).unwrap();
    let remote = RemoteInteractiveHost::new(user_client);
    let listed = remote.list_projects(Some(legacy_dev)).await.unwrap();
    assert_eq!(listed.projects.len(), 1);
    assert_eq!(listed.projects[0].name, "agent-board");
    assert_eq!(listed.projects[0].id, "github.com/syz51/agent-board");
    assert_eq!(listed.projects[0].path, "/tmp/agent-board");

    legacy_poller.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn board_host_cli_works_end_to_end_with_orca_host_and_environment() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("agent-board");
    std::fs::create_dir_all(repo.join(".git/refs/remotes/origin")).unwrap();
    std::fs::write(
        repo.join(".git/refs/remotes/origin/HEAD"),
        "ref: refs/remotes/origin/main\n",
    )
    .unwrap();
    let log = dir.path().join("orca-cli.log");
    let fake_orca = dir.path().join("fake-orca");
    common::script::write_script(
        &fake_orca,
        &format!(
            r#"#!/bin/sh
echo "$@" >> '{log}'
case "$1 $2" in
  "status --json"|"status --environment")
    printf '%s\n' '{{"id":"1","ok":true,"result":{{"runtime":{{"reachable":true,"state":"ready"}},"graph":{{"state":"ready"}}}}}}'
    ;;
  "repo list")
    printf '%s\n' '{{"id":"2","ok":true,"result":{{"repos":[{{"id":"repo-1","path":"{repo}","displayName":"agent-board"}}]}}}}'
    ;;
  "agent list")
    printf '%s\n' '{{"id":"3","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-1::{repo}","workspace":"main","title":"Orca session","updatedAt":1798235331423}}],"truncated":false}}}}'
    ;;
  "agent show")
    printf '%s\n' '{{"id":"4","ok":true,"result":{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","places":[{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-1::{repo}","workspace":"main","hostId":"local","title":"Orca session","updatedAt":1798235331423}}]}}}}'
    ;;
  "agent read")
    printf '%s\n' '{{"id":"5","ok":true,"result":{{"orcaSessionId":"orca_session_id:11111111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","source":"chat","state":"working","entries":[{{"kind":"message","role":"user","text":"hello orca"}},{{"kind":"message","role":"assistant","text":"ready on air"}}],"limited":false}}}}'
    ;;
  "agent launch")
    printf '%s\n' '{{"id":"6","ok":true,"result":{{"outcome":{{"kind":"structured","sessionId":"22222222-3333-4444-5555-666666666666"}}}}}}'
    ;;
  "agent send")
    printf '%s\n' '{{"id":"7","ok":true,"result":{{"status":"accepted","receipt":{{"v":1,"kind":"chat","orcaSessionId":"$3","requestId":"req-1","delivery":"admitted_submitted"}}}}}}'
    ;;
  *)
    echo "unexpected: $@" >&2
    exit 1
    ;;
esac
"#,
            log = log.display(),
            repo = repo.display(),
        ),
    );

    let board_home = dir.path().join("board-home-orca");
    std::fs::create_dir_all(&board_home).unwrap();
    std::fs::write(
        board_home.join("config.toml"),
        format!(
            "device = \"mac-pro\"\n[interactive_host]\nkind = \"orca\"\norca_bin = {:?}\nenvironment = \"laptop-air\"\n[projects]\n\"github.com/syz51/agent-board\" = {:?}\n",
            fake_orca.display().to_string(),
            repo.display().to_string(),
        ),
    )
    .unwrap();

    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_board"))
            .env("BOARD_HOME", &board_home)
            .args(args)
            .output()
            .unwrap()
    };

    let info = run(&["host", "info", "--json"]);
    assert!(
        info.status.success(),
        "{}",
        String::from_utf8_lossy(&info.stderr)
    );
    let info_j: Value = serde_json::from_slice(&info.stdout).unwrap();
    assert_eq!(info_j["kind"], "orca");
    assert_eq!(info_j["available"], true);
    assert_eq!(info_j["capabilities"]["supports_steer"], true);
    assert_eq!(info_j["capabilities"]["supports_interrupt"], false);
    assert_eq!(info_j["capabilities"]["supports_pr_link"], true);
    assert_eq!(info_j["capabilities"]["supports_worktree_create"], true);

    let sessions = run(&["host", "sessions", "--json"]);
    assert!(
        sessions.status.success(),
        "{}",
        String::from_utf8_lossy(&sessions.stderr)
    );
    let sess_j: Value = serde_json::from_slice(&sessions.stdout).unwrap();
    assert_eq!(
        sess_j[0]["session_id"],
        "11111111-2222-3333-4444-555555555555"
    );
    assert_eq!(
        sess_j[0]["agent_id"],
        "orca:11111111-2222-3333-4444-555555555555"
    );
    assert_eq!(sess_j[0]["host_kind"], "orca");

    let launched = run(&[
        "host",
        "launch",
        "--project",
        "agent-board",
        "--prompt",
        "ping air",
        "--worktree",
        "none",
        "--json",
    ]);
    assert!(
        launched.status.success(),
        "{}",
        String::from_utf8_lossy(&launched.stderr)
    );
    let launch_j: Value = serde_json::from_slice(&launched.stdout).unwrap();
    assert_eq!(
        launch_j["session_id"],
        "22222222-3333-4444-5555-666666666666"
    );
    assert_eq!(
        launch_j["agent_id"],
        "orca:22222222-3333-4444-5555-666666666666"
    );

    let sent = run(&[
        "host",
        "send",
        "11111111-2222-3333-4444-555555555555",
        "--message",
        "steer now",
        "--steer",
        "--json",
    ]);
    assert!(
        sent.status.success(),
        "{}",
        String::from_utf8_lossy(&sent.stderr)
    );
    let sent_j: Value = serde_json::from_slice(&sent.stdout).unwrap();
    assert_eq!(sent_j["delivered"], true);
    assert_eq!(sent_j["status"], "steered");

    let read = run(&[
        "host",
        "read",
        "11111111-2222-3333-4444-555555555555",
        "--json",
    ]);
    assert!(
        read.status.success(),
        "{}",
        String::from_utf8_lossy(&read.stderr)
    );
    let read_j: Value = serde_json::from_slice(&read.stdout).unwrap();
    assert_eq!(read_j["last_message"], "ready on air");

    let interrupted = run(&[
        "host",
        "interrupt",
        "11111111-2222-3333-4444-555555555555",
        "--json",
    ]);
    assert!(!interrupted.status.success());
    let int_err: Value = serde_json::from_slice(&interrupted.stdout).unwrap();
    assert_eq!(int_err["error"]["code"], "unsupported");
    assert!(int_err["error"]["next"].as_str().is_some());

    let recorded = std::fs::read_to_string(&log).unwrap();
    assert!(
        recorded.contains("--environment laptop-air --json"),
        "{recorded}"
    );
}

#[cfg(unix)]
#[test]
fn board_host_cli_projects_includes_orca_only_repos_and_resolves_them() {
    let dir = tempfile::tempdir().unwrap();
    let haishitown = dir.path().join("haishitown");
    let orca_plugins = dir.path().join("orca-plugins");
    let hidden_repo = dir.path().join("hidden-repo");
    for repo in [&haishitown, &orca_plugins, &hidden_repo] {
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    }

    let fake_orca = dir.path().join("fake-orca-projects");
    common::script::write_script(
        &fake_orca,
        &format!(
            r#"#!/bin/sh
case "$1 $2" in
  "repo list")
    printf '%s\n' '{{"id":"r1","ok":true,"result":{{"repos":[{{"id":"repo-h","path":"{haishitown}","displayName":"haishitown","kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/haishitown"}}}},{{"id":"repo-p","path":"{orca_plugins}","displayName":"orca-plugins","kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/orca-plugins"}}}},{{"id":"repo-x","path":"{hidden}","displayName":"hidden-repo","hiddenAt":1798299999999,"kind":"git","gitRemoteIdentity":{{"canonicalKey":"github.com/acme/hidden-repo"}}}},{{"id":"repo-ssh","path":"/srv/remote","displayName":"remote-ssh","executionHostId":"ssh:box-1","kind":"git"}}]}}}}'
    ;;
  "agent list")
    printf '%s\n' '{{"id":"a1","ok":true,"result":{{"agents":[{{"orcaSessionId":"orca_session_id:aaaa1111-2222-3333-4444-555555555555","kind":"chat","agent":"antigravity","state":"working","worktreeId":"repo-p::{orca_plugins}","workspace":"main","title":"Plugin sidebar","updatedAt":1798235331423}}],"truncated":false}}}}'
    ;;
  "agent launch")
    printf '%s\n' '{{"id":"l1","ok":true,"result":{{"outcome":{{"kind":"structured","sessionId":"bbbb1111-2222-3333-4444-555555555555"}}}}}}'
    ;;
  *)
    echo "unexpected: $@" >&2
    exit 1
    ;;
esac
"#,
            haishitown = haishitown.display(),
            orca_plugins = orca_plugins.display(),
            hidden = hidden_repo.display(),
        ),
    );

    let board_home = dir.path().join("board-home-orca-projects");
    std::fs::create_dir_all(&board_home).unwrap();
    // Only `haishitown` is in config.toml; `orca-plugins` exists only in Orca.
    std::fs::write(
        board_home.join("config.toml"),
        format!(
            "device = \"mac-pro\"\n[interactive_host]\nkind = \"orca\"\norca_bin = {:?}\n[projects]\n\"github.com/acme/haishitown\" = {:?}\n",
            fake_orca.display().to_string(),
            haishitown.display().to_string(),
        ),
    )
    .unwrap();

    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_board"))
            .env("BOARD_HOME", &board_home)
            .args(args)
            .output()
            .unwrap()
    };

    let projects = run(&["host", "projects", "--json"]);
    assert!(
        projects.status.success(),
        "{}",
        String::from_utf8_lossy(&projects.stderr)
    );
    let projs_j: Value = serde_json::from_slice(&projects.stdout).unwrap();
    let arr = projs_j.as_array().unwrap();
    assert_eq!(arr.len(), 2, "{projs_j}");
    assert_eq!(arr[0]["name"], "haishitown");
    assert_eq!(arr[0]["id"], "github.com/acme/haishitown");
    assert_eq!(arr[1]["name"], "orca-plugins");
    assert_eq!(arr[1]["id"], "github.com/acme/orca-plugins");
    assert_eq!(arr[1]["root_path"], orca_plugins.display().to_string());
    assert_eq!(arr[1]["default_branch"], "main");

    let sessions = run(&["host", "sessions", "--project", "orca-plugins", "--json"]);
    assert!(
        sessions.status.success(),
        "{}",
        String::from_utf8_lossy(&sessions.stderr)
    );
    let sess_j: Value = serde_json::from_slice(&sessions.stdout).unwrap();
    assert_eq!(
        sess_j[0]["session_id"],
        "aaaa1111-2222-3333-4444-555555555555"
    );
    assert_eq!(sess_j[0]["project"], "orca-plugins");

    let launched = run(&[
        "host",
        "launch",
        "--project",
        "orca-plugins",
        "--prompt",
        "inspect sidebar",
        "--worktree",
        "none",
        "--json",
    ]);
    assert!(
        launched.status.success(),
        "{}",
        String::from_utf8_lossy(&launched.stderr)
    );
    let launch_j: Value = serde_json::from_slice(&launched.stdout).unwrap();
    assert_eq!(
        launch_j["session_id"],
        "bbbb1111-2222-3333-4444-555555555555"
    );
    assert_eq!(launch_j["project"], "orca-plugins");
}

#[cfg(unix)]
#[tokio::test]
async fn remote_host_user_home_fallback_propagates_retry_errors_and_preserves_approver_403() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("agent-board");
    std::fs::create_dir_all(repo.join(".git/refs/remotes/origin")).unwrap();
    std::fs::write(
        repo.join(".git/refs/remotes/origin/HEAD"),
        "ref: refs/remotes/origin/main\n",
    )
    .unwrap();

    let fake_t3 = dir.path().join("fake-t3");
    common::script::write_script(
        &fake_t3,
        r#"#!/bin/sh
case "$1 $2" in
  "thread show")
    echo "Thread thr-missing is no longer available." >&2
    exit 1
    ;;
  *)
    echo "unexpected args: $@" >&2
    exit 1
    ;;
esac
"#,
    );

    let db_path = dir.path().join("board.db");
    let user_token =
        board_server::create_device(&db_path, &"cli-user".parse::<DeviceName>().unwrap(), true)
            .unwrap();
    let approver_token = board_server::create_device_with_kind(
        &db_path,
        &"cli-approver".parse::<DeviceName>().unwrap(),
        board_server::DeviceTokenKind::Approver,
    )
    .unwrap();
    let runner_token = board_server::create_device(
        &db_path,
        &"mac-remote".parse::<DeviceName>().unwrap(),
        false,
    )
    .unwrap();

    let db = Db::open(&db_path).unwrap();
    let server_cfg: ServerConfig = toml::from_str(&format!(
        "db = {:?}\nlisten = \"127.0.0.1:0\"\nusers = [\"tester@example.com\"]\n",
        db_path.to_str().unwrap()
    ))
    .unwrap();
    let state = AppState::new(db, &server_cfg, Arc::new(ManualClock::new(Utc::now())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, board_server::app(state)).await;
    });

    let remote_dev: DeviceName = "mac-remote".parse().unwrap();
    let runner_client =
        board::client::Client::new(&server_url, runner_token.clone(), None, None).unwrap();
    runner_client
        .device_heartbeat(
            &remote_dev,
            &DeviceHeartbeat {
                os: Some("macos".into()),
                arch: Some("aarch64".into()),
                capacity: None,
                free_units: Some(4),
                memory: None,
                capabilities: vec!["os:macos".into()],
                runners: vec!["t3".into()],
                repos: vec!["github.com/syz51/agent-board".into()],
                protocol_features: vec!["v1-json".into(), "device-rpc-v1".into()],
                t3_list_holds: None,
                harness_list_holds: None,
            },
        )
        .await
        .unwrap();

    let mut remote_cfg = Config {
        device: Some(remote_dev.clone()),
        t3_bin: Some(fake_t3.clone()),
        ..Config::default()
    };
    remote_cfg
        .projects
        .insert("github.com/syz51/agent-board".into(), repo);
    let (_cfg_tx, cfg_rx) = tokio::sync::watch::channel(remote_cfg);
    let (stopper, shutdown) = board::daemon::Shutdown::manual();
    let rpc_handle = board::daemon::device_rpc::spawn(
        runner_client,
        remote_dev.clone(),
        cfg_rx,
        Some(rpc_host(T3Cli::locate(Some(&fake_t3)))),
        shutdown,
    );

    let dev_home = dir.path().join("dev-home");
    let user_home = dir.path().join("user-home");
    let approver_home = dir.path().join("approver-home");
    for (home_dir, device_str, token) in [
        (&dev_home, "mac-remote", &runner_token),
        (&user_home, "cli-user", &user_token),
        (&approver_home, "cli-approver", &approver_token),
    ] {
        std::fs::create_dir_all(home_dir).unwrap();
        std::fs::write(
            home_dir.join("config.toml"),
            format!("server = {:?}\ndevice = {:?}\n", server_url, device_str),
        )
        .unwrap();
        std::fs::write(home_dir.join("token"), token).unwrap();
    }

    // 1. Failing RPC on valid `--user` fallback returns the real `session_not_found` error
    //    rather than discarding it and returning the stale initial `forbidden` error.
    let missing_session = tokio::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .env("BOARD_HOME", &dev_home)
        .env("BOARD_USER_HOME", &user_home)
        .env_remove("BOARD_TOKEN")
        .args([
            "host",
            "read",
            "thr-missing",
            "--device",
            "mac-remote",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(!missing_session.status.success());
    let missing_j: Value = serde_json::from_slice(&missing_session.stdout).unwrap();
    assert_eq!(
        missing_j["error"]["code"], "session_not_found",
        "must propagate retry RPC error instead of stale forbidden: {missing_j}"
    );
    assert!(missing_j["error"]["next"].as_str().is_some());

    // 2. Server-side error on valid `--user` fallback (unknown device) also propagates.
    let unknown_device = tokio::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .env("BOARD_HOME", &dev_home)
        .env("BOARD_USER_HOME", &user_home)
        .env_remove("BOARD_TOKEN")
        .args(["host", "info", "--device", "no-such-device", "--json"])
        .output()
        .await
        .unwrap();
    assert!(!unknown_device.status.success());
    let unknown_j: Value = serde_json::from_slice(&unknown_device.stdout).unwrap();
    assert_eq!(
        unknown_j["error"]["code"], "not_found",
        "must propagate unknown-device error instead of stale forbidden: {unknown_j}"
    );

    // 3. Scoped `--approver` token in BOARD_USER_HOME preserves the original 403 (`only the user
    //    may do this`) instead of masking it with the approver-token rejection message.
    let approver_fallback = tokio::process::Command::new(env!("CARGO_BIN_EXE_board"))
        .env("BOARD_HOME", &dev_home)
        .env("BOARD_USER_HOME", &approver_home)
        .env_remove("BOARD_TOKEN")
        .args([
            "host",
            "read",
            "thr-missing",
            "--device",
            "mac-remote",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(!approver_fallback.status.success());
    let approver_j: Value = serde_json::from_slice(&approver_fallback.stdout).unwrap();
    assert_eq!(approver_j["error"]["code"], "forbidden", "{approver_j}");
    let msg = approver_j["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("only the user may do this"),
        "must preserve original 403 message, got: {approver_j}"
    );
    assert!(
        !msg.contains("approver tokens may only call approved-change endpoints"),
        "must not mask original 403 with approver rejection, got: {approver_j}"
    );

    stopper.stop();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), rpc_handle).await;
}
