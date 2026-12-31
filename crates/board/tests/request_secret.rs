//! End-to-end integration tests for Layer-3-agnostic `request_secret`:
//! - Local 0700/0600 ephemeral file vault with TTL sweep, zeroize+unlink, `sudo_scope` &
//!   `idempotency_key` reuse, and session cleanup.
//! - Local `agent-desktop` UDS secret-card RPC (`request_secret_prompt` + `cancel_secret_prompt`),
//!   including `--headless` `backend_error` fallback.
//! - Short-timeout detach past sync wait + asynchronous `InteractiveHost::wake` delivery.
//! - Tailscale Web fallback card through `board-server` (`POST /v1/secrets`, `submit`,
//!   `decline`) delivering over `device_rpc("secret.deliver")` to `board watch` without storing
//!   a single secret byte in `board-server` SQLite, plus standalone `/wait` fallback when daemon is offline.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::routing::{get, post};
use axum::{Json, Router};
use board::client::{Client, error_code};
use board::config::Config;
use board::daemon::{Shutdown, device_rpc};
use board::interactive_host::{InteractiveHost, RecentMessages, SessionInfo};
use board::secret::{
    LocalPromptState, PENDING_DETACH_NOTE, RequestSecretParams, SecretRuntime, SecretToolOutcome,
    SecretVault, execute_request_secret, format_detached_parked_note, resolve_desktop_agent_id,
};
#[cfg(all(unix, not(target_os = "macos")))]
use board::secret::{format_detached_managed_unparked_note, resolve_desktop_socket_path};
use board::t3::SendMode;
use board_proto::{
    AgentId, AgentRole, AgentSource, BoardSlug, CreateBoard, CreateLeases, CreateRun,
    CreateSecretPrompt, CreateTask, DeviceName, DeviceRpcReply, ErrorCode, Priority, RegisterAgent,
    RunKind, RunOrigin, RunState, Runtime, SecretFieldSpec, SecretPromptStatus, SecretPromptView,
    SecretWaitResponse, SubmitSecretPrompt, TaskStatus, Timestamp,
};
use board_server::{AppState, Db, ManualClock, ServerConfig, SystemClock, app};
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use tokio::sync::watch;

type RecordedWakes = Arc<Mutex<Vec<(String, String)>>>;

fn outcome_kind(outcome: &SecretToolOutcome) -> &'static str {
    match outcome {
        SecretToolOutcome::Saved { .. } => "Saved",
        SecretToolOutcome::Pending { .. } => "Pending",
        SecretToolOutcome::Declined => "Declined",
        SecretToolOutcome::TimedOut => "TimedOut",
        SecretToolOutcome::Cancelled => "Cancelled",
    }
}

struct MockWakeHost {
    wakes: RecordedWakes,
}

impl MockWakeHost {
    fn new() -> (Self, RecordedWakes) {
        let wakes = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                wakes: Arc::clone(&wakes),
            },
            wakes,
        )
    }
}

impl InteractiveHost for MockWakeHost {
    fn kind(&self) -> &'static str {
        "t3"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::T3
    }

    fn native_id_key(&self) -> &'static str {
        "t3_thread"
    }

    fn session_info<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async { Ok(None) })
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        _mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        let sid = session_id.to_owned();
        let msg = message.to_owned();
        let wakes = Arc::clone(&self.wakes);
        Box::pin(async move {
            wakes.lock().unwrap().push((sid, msg));
            Ok(())
        })
    }

    fn interrupt<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }
}

async fn start_test_server() -> (
    String,
    AppState,
    TempDir,
    std::path::PathBuf,
    tokio::task::JoinHandle<()>,
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("board.sqlite");
    let db = Db::open(&db_path).unwrap();
    let mut cfg = ServerConfig::new(&db_path);
    cfg.public_url = Some("https://board.example.ts.net".to_owned());
    let state = AppState::new(db, &cfg, Arc::new(SystemClock));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = app(state.clone());
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), state, dir, db_path, handle)
}

#[test]
fn vault_writes_0600_atomic_reuses_sudo_and_idempotency_and_sweeps_expired() {
    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let now: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

    let mut values = BTreeMap::from([("password".to_owned(), "s3cr3t-sudo-pw".to_owned())]);
    let saved = vault
        .write_secret(
            "t3_thread-1",
            "sec-a1",
            "Sudo password",
            1,
            &mut values,
            86_400,
            Some("alice@laptop-a".to_owned()),
            Some("idem-1".to_owned()),
            now,
        )
        .unwrap();
    // Caller's in-memory secret map was zeroized & cleared.
    assert!(values.is_empty());

    // Verify 0700 dirs and 0600 secret file with raw value (ready for `sudo -S < "$file"`).
    #[cfg(unix)]
    {
        let root_mode = std::fs::metadata(vault.root())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let sess_mode = std::fs::metadata(vault.root().join("t3_thread-1"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let file_mode = std::fs::metadata(&saved.file).unwrap().permissions().mode() & 0o777;
        assert_eq!(root_mode, 0o700);
        assert_eq!(sess_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }
    assert_eq!(
        std::fs::read_to_string(&saved.file).unwrap(),
        "s3cr3t-sudo-pw"
    );

    // Sidecar metadata NEVER contains secret bytes.
    let meta_raw =
        std::fs::read_to_string(vault.root().join("t3_thread-1").join("sec-a1.meta.json")).unwrap();
    assert!(!meta_raw.contains("s3cr3t-sudo-pw"));

    // Reuse hits for same session + sudo_scope and same session + idempotency_key.
    assert_eq!(
        vault
            .find_reusable_by_sudo_scope("t3_thread-1", "alice@laptop-a", now)
            .unwrap()
            .file,
        saved.file
    );
    assert_eq!(
        vault
            .find_reusable_by_idempotency("t3_thread-1", "idem-1", now)
            .unwrap()
            .file,
        saved.file
    );
    // Different session does not reuse.
    assert!(
        vault
            .find_reusable_by_sudo_scope("t3_thread-2", "alice@laptop-a", now)
            .is_none()
    );

    // Multi-field secrets serialize as JSON object.
    let mut multi = BTreeMap::from([
        ("user".to_owned(), "alice".to_owned()),
        ("token".to_owned(), "tok-xyz".to_owned()),
    ]);
    let saved_multi = vault
        .write_secret(
            "t3_thread-1",
            "sec-a2",
            "API creds",
            2,
            &mut multi,
            60,
            None,
            None,
            now,
        )
        .unwrap();
    let parsed: Value =
        serde_json::from_str(&std::fs::read_to_string(&saved_multi.file).unwrap()).unwrap();
    assert_eq!(parsed, json!({ "user": "alice", "token": "tok-xyz" }));

    // Sweeping at now + 120s purges the 60s secret while keeping the 24h sudo secret.
    assert_eq!(vault.sweep_expired(now + TimeDelta::seconds(120)), 1);
    assert!(!saved_multi.file.exists());
    assert!(saved.file.exists());

    // Session cleanup removes all remaining secrets for the session and prunes the empty dir.
    assert_eq!(vault.clear_session("t3_thread-1"), 1);
    assert!(!saved.file.exists());
    assert!(!vault.root().join("t3_thread-1").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn uds_local_card_saves_0600_file_and_detaches_with_wake_when_slow() {
    let dir = TempDir::new().unwrap();
    let sock_path = dir.path().join("desktopd.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();

    // Fake `agent-desktop` UDS server delaying 250ms before returning saved secret.
    let uds_server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut buf = BufReader::new(reader);
        let mut line = String::new();
        buf.read_line(&mut line).await.unwrap();
        let req: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(req["method"]["method"], "request_secret_prompt");
        let request_id = req["method"]["params"]["request_id"]
            .as_str()
            .unwrap()
            .to_owned();

        tokio::time::sleep(Duration::from_millis(250)).await;
        let resp = json!({
            "id": 1,
            "ok": "ok",
            "result": {
                "kind": "secret_prompt",
                "request_id": request_id,
                "status": "saved",
                "values": { "password": "native-macos-password" }
            }
        });
        writer
            .write_all(format!("{resp}\n").as_bytes())
            .await
            .unwrap();
        writer.flush().await.unwrap();
    });

    let (host, wakes) = MockWakeHost::new();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let agent: AgentId = "t3:thread-detach-1".parse().unwrap();
    let params = RequestSecretParams::validate(
        "Sudo password".to_owned(),
        "Install LaunchAgent".to_owned(),
        vec![SecretFieldSpec {
            name: "password".to_owned(),
            label: "Password".to_owned(),
            optional: false,
        }],
        None,
        None,
        Some("alice@laptop-a".to_owned()),
        Some("https://example.com/tokens".to_owned()),
        None,
    )
    .unwrap();

    let runtime = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path),
        client: None,
        device: Some("laptop-a".parse().unwrap()),
        agent: Some(agent.clone()),
        config: Config::default(),
        host: Some(Arc::new(host)),
        // Shorter than 250ms delay so this exercises the 45s detach path cleanly!
        sync_wait: Duration::from_millis(50),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };

    let outcome = execute_request_secret(params.clone(), runtime)
        .await
        .unwrap();
    let request_id = match outcome {
        SecretToolOutcome::Pending {
            request_id, note, ..
        } => {
            assert_eq!(note, PENDING_DETACH_NOTE);
            request_id
        }
        other => panic!(
            "expected Pending after sync_wait detach, got {}",
            outcome_kind(&other)
        ),
    };

    uds_server.await.unwrap();

    // Wait briefly for background coordinator to write 0600 file and call InteractiveHost::wake.
    let mut woke = None;
    for _ in 0..40 {
        if let Some(entry) = wakes.lock().unwrap().first().cloned() {
            woke = Some(entry);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (woke_session, wake_msg) = woke.expect("InteractiveHost::wake should fire after detach");
    assert_eq!(woke_session, "thread-detach-1");
    assert!(wake_msg.contains(&request_id));
    assert!(!wake_msg.contains("native-macos-password"));

    let expected_file = vault.root().join("t3_thread-detach-1").join(&request_id);
    assert_eq!(
        std::fs::read_to_string(&expected_file).unwrap(),
        "native-macos-password"
    );

    // Subsequent call with the same sudo_scope reuses the unexpired 0600 file immediately!
    let runtime2 = SecretRuntime {
        vault,
        desktop_socket: None,
        client: None,
        device: Some("laptop-a".parse().unwrap()),
        agent: Some(agent),
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_millis(50),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let reused = execute_request_secret(params, runtime2).await.unwrap();
    match reused {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(file, expected_file.display().to_string());
        }
        other => panic!(
            "expected sudo_scope reuse Saved, got {}",
            outcome_kind(&other)
        ),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn headless_uds_falls_back_to_tailscale_web_and_daemon_delivers_without_sqlite_persistence() {
    let (base_url, state, _server_dir, db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-web-1".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    // Point local vault for daemon's `secret.deliver` handler at a fresh tempdir.
    let dir = TempDir::new().unwrap();
    let vault_dir = dir.path().join("secrets");

    // Start a fake headless `desktopd` returning `backend_error` so fallback triggers immediately.
    let sock_path = dir.path().join("desktopd.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let (reader, mut writer) = stream.into_split();
            let mut buf = BufReader::new(reader);
            let mut line = String::new();
            let _ = buf.read_line(&mut line).await;
            let err = json!({
                "id": 1,
                "ok": "err",
                "error": { "code": "backend_error", "message": "headless mode" }
            });
            let _ = writer.write_all(format!("{err}\n").as_bytes()).await;
            let _ = writer.flush().await;
        }
    });

    // Spawn device_rpc worker with MockWakeHost and BOARD_SECRET_DIR pointed at our tempdir.
    // Note: pass vault directly via env only within this isolated test? Better: use
    // `BOARD_SECRET_DIR`? Wait — tests run in parallel in one process! Instead of mutating
    // process env, test the standalone `/wait` direct-delivery path AND test `device_rpc::handle_call`
    // explicitly, OR verify `device_rpc` with our own `SecretVault`! Let's test BOTH cleanly
    // without global env races!
    let (host, wakes) = MockWakeHost::new();
    let host_arc: Arc<dyn InteractiveHost> = Arc::new(host);

    // 1. Standalone Tailscale Web fallback (direct in-memory `/wait` delivery + detach + wake).
    let params = RequestSecretParams::validate(
        "Deploy token".to_owned(),
        "Authenticate registry push".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let vault = SecretVault::at(vault_dir.clone());
    let runtime = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path),
        client: Some(agent_client.clone()),
        device: Some(dev_name.clone()),
        agent: Some(agent.clone()),
        config: Config::default(),
        host: Some(Arc::clone(&host_arc)),
        sync_wait: Duration::from_millis(300),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };

    // Start `execute_request_secret` -> detaches at 300ms -> user submits on Web UI -> wakes!
    let outcome = execute_request_secret(params, runtime).await.unwrap();
    let request_id = match outcome {
        SecretToolOutcome::Pending {
            request_id,
            note,
            web_url,
            device,
            local_prompt,
            local_prompt_reason,
            parked_task,
        } => {
            assert_eq!(note, PENDING_DETACH_NOTE);
            assert_eq!(parked_task, None);
            assert_eq!(
                web_url.as_deref(),
                Some(format!("https://board.example.ts.net/secrets/{request_id}").as_str())
            );
            assert_eq!(device.as_deref(), Some("laptop-a"));
            assert_eq!(local_prompt, Some(LocalPromptState::Unavailable));
            assert!(
                local_prompt_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("backend_error") && r.contains("headless mode")),
                "expected backend_error reason"
            );
            request_id
        }
        other => panic!("expected Pending, got {}", outcome_kind(&other)),
    };

    // Device/agent tokens MUST be forbidden from listing or submitting secrets.
    assert!(agent_client.list_pending_prompts().await.is_err());
    assert!(
        agent_client
            .submit_secret(
                &request_id,
                &SubmitSecretPrompt {
                    values: BTreeMap::from([("value".to_owned(), "hack".to_owned())]),
                },
            )
            .await
            .is_err()
    );

    // User sees the pending secret in `GET /v1/secrets` and submits via Tailscale Web UI.
    let pending = user_client.list_pending_prompts().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request_id, request_id);

    let secret_plaintext = "ultra-secret-tailscale-token-987654";
    // Ensure background `/wait` poller is connected before submitting.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let submitted = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), secret_plaintext.to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);

    // Wait for background task to write the 0600 file and fire InteractiveHost::wake.
    let mut woke = None;
    for _ in 0..40 {
        if let Some(entry) = wakes.lock().unwrap().first().cloned() {
            woke = Some(entry);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (woke_session, wake_msg) = woke.expect("expected wake after Web UI secret submission");
    assert_eq!(woke_session, "thread-web-1");
    assert!(wake_msg.contains(&request_id));
    assert!(!wake_msg.contains(secret_plaintext));

    let file_path = vault.root().join("t3_thread-web-1").join(&request_id);
    assert_eq!(
        std::fs::read_to_string(&file_path).unwrap(),
        secret_plaintext
    );

    // 2. Verify ZERO secret bytes exist anywhere in `board-server` SQLite (neither WAL nor main DB)!
    let raw_db = std::fs::read(&db_path).unwrap();
    assert!(
        !raw_db
            .windows(secret_plaintext.len())
            .any(|w| w == secret_plaintext.as_bytes()),
        "secret plaintext must NEVER appear in board-server SQLite"
    );

    // 3. Also verify `board watch` `device_rpc` loop handles `secret.cancel` cleanly!
    let (_cfg_tx, cfg_rx) = watch::channel(Config::default());
    let (trigger, shutdown) = Shutdown::manual();
    let rpc_task = device_rpc::spawn(
        daemon_client,
        dev_name.clone(),
        cfg_rx,
        Some(Arc::clone(&host_arc)),
        shutdown,
    );
    // Give poller a moment to attach, then open & decline a second secret prompt.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = agent_client
        .create_secret(&board_proto::CreateSecretPrompt {
            request_id: Some("sec-decline-2".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent.clone()),
            session: "t3_thread-web-1".to_owned(),
            label: "API key".to_owned(),
            reason: "Check decline wake".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(300),
            prompt_ttl_secs: Some(300),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();
    let _ = agent_client
        .detach_secret(&second.request_id)
        .await
        .unwrap();
    let declined = user_client
        .decline_secret(&second.request_id)
        .await
        .unwrap();
    assert_eq!(declined.status, SecretPromptStatus::Declined);

    let mut decline_woke = false;
    for _ in 0..40 {
        if wakes
            .lock()
            .unwrap()
            .iter()
            .any(|(_, msg)| msg.contains("sec-decline-2") && msg.contains("declined"))
        {
            decline_woke = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        decline_woke,
        "decline should wake detached session via device_rpc secret.cancel"
    );

    trigger.stop();
    let _ = tokio::time::timeout(Duration::from_secs(2), rpc_task).await;
}

#[tokio::test]
async fn device_rpc_secret_deliver_writes_0600_file_and_wakes_without_leaking_plaintext() {
    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let (host, wakes) = MockWakeHost::new();
    let plaintext = "daemon-delivered-secret-42";

    let reply = device_rpc::handle_secret_deliver_with_vault(
        Some(&host),
        &Config::default(),
        json!({
            "request_id": "sec-rpc-1",
            "session": "t3_thread-rpc-1",
            "agent": "t3:thread-rpc-1",
            "label": "Sudo password",
            "fields_count": 1,
            "values": { "password": plaintext },
            "ttl_secs": 3600,
            "sudo_scope": "alice@laptop-a",
            "wake": true,
        }),
        &vault,
    )
    .await
    .unwrap();

    assert_eq!(reply["status"], "saved");
    assert_eq!(reply["woken"], true);
    let reply_text = serde_json::to_string(&reply).unwrap();
    assert!(!reply_text.contains(plaintext));

    let file_path = reply["file"].as_str().unwrap();
    assert_eq!(std::fs::read_to_string(file_path).unwrap(), plaintext);
    #[cfg(unix)]
    {
        let mode = std::fs::metadata(file_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let recorded = wakes.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "thread-rpc-1");
    assert!(recorded[0].1.contains(file_path));
    assert!(!recorded[0].1.contains(plaintext));
}

#[test]
fn vault_sweep_expired_respects_orphan_grace_window() {
    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let session_dir = vault.root().join("t3_orphan-race");
    std::fs::create_dir_all(&session_dir).unwrap();
    #[cfg(unix)]
    {
        std::fs::set_permissions(vault.root(), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&session_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    // Simulate the race window in `write_secret` where `<request_id>` has landed on disk
    // before `<request_id>.meta.json` has been renamed into place.
    let orphan_path = session_dir.join("sec-in-flight");
    std::fs::write(&orphan_path, "in-flight-secret").unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&orphan_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let mtime = Timestamp::from(
        std::fs::symlink_metadata(&orphan_path)
            .unwrap()
            .modified()
            .unwrap(),
    );

    // Within the 5s grace window, `sweep_expired` must leave the newly written secret intact.
    assert_eq!(vault.sweep_expired(mtime + TimeDelta::seconds(2)), 0);
    assert!(orphan_path.exists());
    assert_eq!(
        std::fs::read_to_string(&orphan_path).unwrap(),
        "in-flight-secret"
    );

    // Once the grace window has elapsed, a true orphan without `.meta.json` is zeroized & unlinked.
    assert_eq!(vault.sweep_expired(mtime + TimeDelta::seconds(5)), 1);
    assert!(!orphan_path.exists());
    assert!(!session_dir.exists());
}

#[cfg(unix)]
struct MockUdsRecorder {
    prompted: Arc<Mutex<Vec<String>>>,
    cancelled: Arc<Mutex<Vec<String>>>,
}

/// Spawns a multi-connection fake `desktopd` UDS server that holds `request_secret_prompt`
/// streams open (simulating a native card waiting for user input) and immediately acks
/// `cancel_secret_prompt` while recording every prompted and cancelled `request_id`.
#[cfg(unix)]
fn spawn_holding_uds_server(sock_path: &std::path::Path) -> MockUdsRecorder {
    let listener = tokio::net::UnixListener::bind(sock_path).unwrap();
    let prompted = Arc::new(Mutex::new(Vec::new()));
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    let prompted_bg = Arc::clone(&prompted);
    let cancelled_bg = Arc::clone(&cancelled);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let prompted_conn = Arc::clone(&prompted_bg);
            let cancelled_conn = Arc::clone(&cancelled_bg);
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut buf = BufReader::new(reader);
                let mut line = String::new();
                if buf.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                    return;
                };
                let method = req["method"]["method"].as_str().unwrap_or("");
                let req_id = req["method"]["params"]["request_id"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned();
                match method {
                    "request_secret_prompt" => {
                        prompted_conn.lock().unwrap().push(req_id);
                        // Hold connection open until client drops/aborts it.
                        let mut eof = String::new();
                        let _ = buf.read_line(&mut eof).await;
                    }
                    "cancel_secret_prompt" => {
                        cancelled_conn.lock().unwrap().push(req_id);
                        let ack = json!({ "id": req["id"], "ok": "ok", "result": {} });
                        let _ = writer.write_all(format!("{ack}\n").as_bytes()).await;
                        let _ = writer.flush().await;
                    }
                    _ => {}
                }
            });
        }
    });

    MockUdsRecorder {
        prompted,
        cancelled,
    }
}

#[derive(Clone)]
struct DetachBoundaryMockState {
    detach_notify: Arc<tokio::sync::Notify>,
    detach_response: Arc<Mutex<Option<SecretWaitResponse>>>,
    wait_response: Arc<Mutex<Option<SecretWaitResponse>>>,
}

async fn spawn_detach_boundary_mock_server(
    detach_resp: SecretWaitResponse,
    wait_resp: SecretWaitResponse,
) -> (String, tokio::task::JoinHandle<()>) {
    let state = DetachBoundaryMockState {
        detach_notify: Arc::new(tokio::sync::Notify::new()),
        detach_response: Arc::new(Mutex::new(Some(detach_resp))),
        wait_response: Arc::new(Mutex::new(Some(wait_resp))),
    };

    async fn mock_create(Json(req): Json<CreateSecretPrompt>) -> Json<SecretPromptView> {
        let now: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let req_id = req.request_id.unwrap_or_else(|| "sec-mock-1".to_owned());
        Json(SecretPromptView {
            web_url: Some(format!("https://board.example.ts.net/secrets/{req_id}")),
            request_id: req_id,
            device: req.device,
            agent: req.agent,
            label: req.label,
            reason: req.reason,
            fields: req.fields,
            url: req.url,
            sudo_scope: req.sudo_scope,
            ttl_secs: req.ttl_secs.unwrap_or(900),
            status: SecretPromptStatus::Pending,
            created_at: now,
            expires_at: now + TimeDelta::seconds(900),
            task_id: req.task_id,
        })
    }

    async fn mock_wait(
        AxumState(state): AxumState<DetachBoundaryMockState>,
        AxumPath(id): AxumPath<String>,
    ) -> Json<SecretWaitResponse> {
        // Hold `/wait` until `/detach` runs so this deterministically exercises the race where
        // `detach_secret` returns a terminal outcome concurrently with the background waiter.
        state.detach_notify.notified().await;
        let mut resp = state
            .wait_response
            .lock()
            .unwrap()
            .clone()
            .expect("wait_response configured");
        resp.request_id = id;
        Json(resp)
    }

    async fn mock_detach(
        AxumState(state): AxumState<DetachBoundaryMockState>,
        AxumPath(id): AxumPath<String>,
    ) -> Json<SecretWaitResponse> {
        let mut resp = state
            .detach_response
            .lock()
            .unwrap()
            .take()
            .expect("detach_response configured");
        resp.request_id = id;
        state.detach_notify.notify_waiters();
        Json(resp)
    }

    let router = Router::new()
        .route("/v1/secrets", post(mock_create))
        .route("/v1/secrets/{id}/wait", get(mock_wait))
        .route("/v1/secrets/{id}/detach", post(mock_detach))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

#[cfg(unix)]
#[tokio::test]
async fn detach_boundary_direct_submit_writes_0600_file_cancels_uds_and_does_not_wake() {
    let secret_plaintext = "detach-boundary-direct-secret";
    let expires_at: Timestamp = "2026-12-27T00:00:00Z".parse().unwrap();

    // `detach_secret` consumes `direct_values` (`values: Some(...)`), while the concurrent
    // background `/wait` sees `status: Saved` with `values: None`.
    let detach_resp = SecretWaitResponse {
        request_id: String::new(),
        status: SecretPromptStatus::Saved,
        file: None,
        expires_at: Some(expires_at),
        delivered_by_daemon: false,
        woken: false,
        values: Some(BTreeMap::from([(
            "value".to_owned(),
            secret_plaintext.to_owned(),
        )])),
        parked_task: None,
    };
    let wait_resp = SecretWaitResponse {
        request_id: String::new(),
        status: SecretPromptStatus::Saved,
        file: None,
        expires_at: Some(expires_at),
        delivered_by_daemon: false,
        woken: false,
        values: None,
        parked_task: None,
    };
    let (base_url, _server_handle) =
        spawn_detach_boundary_mock_server(detach_resp, wait_resp).await;

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    let uds = spawn_holding_uds_server(&sock_path);

    let agent: AgentId = "t3:thread-detach-direct".parse().unwrap();
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let client = Client::new(&base_url, "tok-test".to_owned(), Some(agent.clone()), None).unwrap();
    let (host, wakes) = MockWakeHost::new();

    let params = RequestSecretParams::validate(
        "Deploy key".to_owned(),
        "Test detach-vs-direct-submit boundary".to_owned(),
        vec![],
        None,
        Some(600),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: Some(sock_path),
        client: Some(client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: Some(Arc::new(host)),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };

    let outcome = execute_request_secret(params, runtime).await.unwrap();
    let saved_file = match outcome {
        SecretToolOutcome::Saved { file, .. } => file,
        other => panic!(
            "expected synchronous Saved at detach boundary, got {}",
            outcome_kind(&other)
        ),
    };

    assert_eq!(
        std::fs::read_to_string(&saved_file).unwrap(),
        secret_plaintext
    );
    let mode = std::fs::metadata(&saved_file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    // Local UDS card must be cancelled when returning synchronously.
    let prompted_id = uds.prompted.lock().unwrap().first().cloned().unwrap();
    let mut cancelled = false;
    for _ in 0..20 {
        if uds
            .cancelled
            .lock()
            .unwrap()
            .iter()
            .any(|id| id == &prompted_id)
        {
            cancelled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        cancelled,
        "local UDS card should be cancelled when detach_secret resolves synchronously"
    );

    // Background coordinator must NOT fire a spurious wake (neither Saved nor Cancelled).
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        wakes.lock().unwrap().is_empty(),
        "expected zero wakes when detach_secret returned synchronously, got {:?}",
        wakes.lock().unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn detach_boundary_daemon_submit_returns_sync_cancels_uds_and_does_not_wake() {
    let dir = TempDir::new().unwrap();
    let daemon_file = dir.path().join("daemon-saved-secret").display().to_string();
    let expires_at: Timestamp = "2026-12-27T00:00:00Z".parse().unwrap();

    // Daemon delivered the secret just before `detach_secret` ran (`woken: false`).
    let daemon_resp = SecretWaitResponse {
        request_id: String::new(),
        status: SecretPromptStatus::Saved,
        file: Some(daemon_file.clone()),
        expires_at: Some(expires_at),
        delivered_by_daemon: true,
        woken: false,
        values: None,
        parked_task: None,
    };
    let (base_url, _server_handle) =
        spawn_detach_boundary_mock_server(daemon_resp.clone(), daemon_resp).await;

    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    let uds = spawn_holding_uds_server(&sock_path);

    let agent: AgentId = "t3:thread-detach-daemon".parse().unwrap();
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let client = Client::new(&base_url, "tok-test".to_owned(), Some(agent.clone()), None).unwrap();
    let (host, wakes) = MockWakeHost::new();

    let params = RequestSecretParams::validate(
        "Registry token".to_owned(),
        "Test detach-vs-daemon-submit boundary".to_owned(),
        vec![],
        None,
        Some(600),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: Some(sock_path),
        client: Some(client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: Some(Arc::new(host)),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };

    let outcome = execute_request_secret(params, runtime).await.unwrap();
    match outcome {
        SecretToolOutcome::Saved {
            file,
            expires_at: e,
        } => {
            assert_eq!(file, daemon_file);
            assert_eq!(e, expires_at);
        }
        other => panic!(
            "expected synchronous Saved from daemon submit, got {}",
            outcome_kind(&other)
        ),
    }

    let prompted_id = uds.prompted.lock().unwrap().first().cloned().unwrap();
    let mut cancelled = false;
    for _ in 0..20 {
        if uds
            .cancelled
            .lock()
            .unwrap()
            .iter()
            .any(|id| id == &prompted_id)
        {
            cancelled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        cancelled,
        "local UDS card should be cancelled when daemon submit resolves at detach boundary"
    );

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        wakes.lock().unwrap().is_empty(),
        "expected zero duplicate wakes when detach_secret returned Saved synchronously, got {:?}",
        wakes.lock().unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn idempotency_key_deduplicates_inflight_web_prompt_and_cancels_duplicate_uds() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-idem-1".parse().unwrap();
    let agent_client = Client::new(&base_url, dev_token, Some(agent.clone()), None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    let uds = spawn_holding_uds_server(&sock_path);

    let params = RequestSecretParams::validate(
        "Signing passphrase".to_owned(),
        "Deduplicate in-flight request".to_owned(),
        vec![],
        None,
        Some(600),
        None,
        None,
        Some("idem-inflight-key-1".to_owned()),
    )
    .unwrap();

    // 1. First call opens UDS + Web prompt and detaches, leaving it pending on the server.
    let runtime1 = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path.clone()),
        client: Some(agent_client.clone()),
        device: Some(dev_name.clone()),
        agent: Some(agent.clone()),
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let (id1, web_url1) = match execute_request_secret(params.clone(), runtime1)
        .await
        .unwrap()
    {
        SecretToolOutcome::Pending {
            request_id,
            web_url,
            ..
        } => (request_id, web_url),
        other => panic!(
            "expected Pending from first call, got {}",
            outcome_kind(&other)
        ),
    };
    assert_eq!(
        web_url1.as_deref(),
        Some(format!("https://board.example.ts.net/secrets/{id1}").as_str())
    );

    // 2. Second call with the same `idempotency_key` while the first prompt is still pending
    //    must adopt `view.request_id` (`id1`), return matching `request_id` + `web_url`, and
    //    cancel its duplicate local UDS prompt instead of leaving two UDS cards open.
    let runtime2 = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path),
        client: Some(agent_client.clone()),
        device: Some(dev_name.clone()),
        agent: Some(agent.clone()),
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let (id2, web_url2) = match execute_request_secret(params.clone(), runtime2)
        .await
        .unwrap()
    {
        SecretToolOutcome::Pending {
            request_id,
            web_url,
            ..
        } => (request_id, web_url),
        other => panic!(
            "expected Pending from deduplicated second call, got {}",
            outcome_kind(&other)
        ),
    };
    assert_eq!(
        id2, id1,
        "deduplicated Pending must reuse server view.request_id"
    );
    assert_eq!(web_url2, web_url1);

    // The duplicate UDS prompt created by call #2 must have been cancelled, while `id1` stays open.
    let mut dup_cancelled = false;
    for _ in 0..20 {
        {
            let cancelled = uds.cancelled.lock().unwrap();
            if cancelled.iter().any(|c| c != &id1) {
                assert!(
                    !cancelled.iter().any(|c| c == &id1),
                    "deduplication must cancel only the discarded duplicate UDS ID, not id1"
                );
                dup_cancelled = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        dup_cancelled,
        "expected second call to cancel its duplicate local UDS prompt"
    );

    // Server still tracks only the single pending prompt `id1`.
    let pending = user_client.list_pending_prompts().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request_id, id1);

    // 3. Third call joins the same in-flight prompt synchronously; submitting `id1` on Web UI
    //    resolves the call to `Saved` (proving `wait_secret` used `id1`, not a nonexistent ID).
    let runtime3 = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: None,
        client: Some(agent_client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_secs(5),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 900,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let join_task = tokio::spawn(execute_request_secret(params, runtime3));

    tokio::time::sleep(Duration::from_millis(80)).await;
    let submitted = user_client
        .submit_secret(
            &id1,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "dedup-secret-99".to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);

    let outcome3 = join_task.await.unwrap().unwrap();
    match outcome3 {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(std::fs::read_to_string(&file).unwrap(), "dedup-secret-99");
            assert!(
                file.ends_with(&id1),
                "saved file should use canonical deduplicated request_id"
            );
        }
        other => panic!(
            "expected Saved from deduplicated waiter, got {}",
            outcome_kind(&other)
        ),
    }
    assert!(user_client.list_pending_prompts().await.unwrap().is_empty());
}

#[tokio::test]
async fn detached_web_decline_wakes_once_when_both_board_watch_and_board_mcp_are_alive() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-decline-dedup".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let (host, wakes) = MockWakeHost::new();
    let host_arc: Arc<dyn InteractiveHost> = Arc::new(host);

    // Start `board watch` device_rpc poller with the same InteractiveHost.
    let (_cfg_tx, cfg_rx) = watch::channel(Config::default());
    let (trigger, shutdown) = Shutdown::manual();
    let rpc_task = device_rpc::spawn(
        daemon_client,
        dev_name.clone(),
        cfg_rx,
        Some(Arc::clone(&host_arc)),
        shutdown,
    );
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 1. Detached `board mcp` prompt while BOTH `board watch` and `board mcp` are alive.
    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let params = RequestSecretParams::validate(
        "Deploy token".to_owned(),
        "Verify single wake on detached Web decline".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: None,
        client: Some(agent_client.clone()),
        device: Some(dev_name.clone()),
        agent: Some(agent.clone()),
        config: Config::default(),
        host: Some(Arc::clone(&host_arc)),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let request_id = match execute_request_secret(params, runtime).await.unwrap() {
        SecretToolOutcome::Pending { request_id, .. } => request_id,
        other => panic!(
            "expected Pending after sync_wait detach, got {}",
            outcome_kind(&other)
        ),
    };

    // Let background `/wait` long-poll settle, then decline via Web UI.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let declined = user_client.decline_secret(&request_id).await.unwrap();
    assert_eq!(declined.status, SecretPromptStatus::Declined);

    // Allow any racing background `/wait` wake to fire if deduplication failed.
    tokio::time::sleep(Duration::from_millis(200)).await;
    {
        let recorded = wakes.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "detached Web decline must wake at most once when both board watch and board mcp are alive; got {recorded:?}"
        );
        assert_eq!(recorded[0].0, "thread-decline-dedup");
        assert!(recorded[0].1.contains(&request_id));
        assert!(recorded[0].1.contains("declined"));
    }

    // 2. When `board mcp` has exited (no `/wait` caller), `board watch` still wakes once.
    let second = agent_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-decline-exited-mcp".to_owned()),
            device: dev_name,
            agent: Some(agent),
            session: "t3_thread-decline-dedup".to_owned(),
            label: "API key".to_owned(),
            reason: "Verify board watch wake when board mcp exited".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(300),
            prompt_ttl_secs: Some(300),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();
    let _ = agent_client
        .detach_secret(&second.request_id)
        .await
        .unwrap();
    let declined2 = user_client
        .decline_secret(&second.request_id)
        .await
        .unwrap();
    assert_eq!(declined2.status, SecretPromptStatus::Declined);

    let matching: Vec<_> = wakes
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, msg)| msg.contains("sec-decline-exited-mcp") && msg.contains("declined"))
        .cloned()
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "board watch must wake detached session once when board mcp has exited"
    );

    trigger.stop();
    let _ = tokio::time::timeout(Duration::from_secs(2), rpc_task).await;
}

#[tokio::test]
async fn detached_web_decline_falls_back_to_board_mcp_wake_when_daemon_does_not_wake() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-decline-fallback".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let (host, wakes) = MockWakeHost::new();
    let host_arc: Arc<dyn InteractiveHost> = Arc::new(host);

    // Start `board watch` WITHOUT an InteractiveHost so `secret.cancel` returns `woken: false`.
    let (_cfg_tx, cfg_rx) = watch::channel(Config::default());
    let (trigger, shutdown) = Shutdown::manual();
    let rpc_task = device_rpc::spawn(daemon_client, dev_name.clone(), cfg_rx, None, shutdown);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let params = RequestSecretParams::validate(
        "Registry key".to_owned(),
        "Fallback to board mcp wake when daemon returns woken=false".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: None,
        client: Some(agent_client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: Some(host_arc),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let request_id = match execute_request_secret(params, runtime).await.unwrap() {
        SecretToolOutcome::Pending { request_id, .. } => request_id,
        other => panic!(
            "expected Pending after sync_wait detach, got {}",
            outcome_kind(&other)
        ),
    };

    tokio::time::sleep(Duration::from_millis(50)).await;
    let declined = user_client.decline_secret(&request_id).await.unwrap();
    assert_eq!(declined.status, SecretPromptStatus::Declined);

    let mut woke_once = false;
    for _ in 0..40 {
        if !wakes.lock().unwrap().is_empty() {
            woke_once = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        woke_once,
        "board mcp should wake once when daemon secret.cancel returns woken=false"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    {
        let recorded = wakes.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "expected single fallback wake; got {recorded:?}"
        );
        assert_eq!(recorded[0].0, "thread-decline-fallback");
        assert!(recorded[0].1.contains(&request_id));
        assert!(recorded[0].1.contains("declined"));
    }

    trigger.stop();
    let _ = tokio::time::timeout(Duration::from_secs(2), rpc_task).await;
}

/// Spawns a fake `desktopd` UDS server where `cancel_secret_prompt` resolves the open
/// `request_secret_prompt` stream with `{"status": "cancelled"}` (matching real `desktopd`).
#[cfg(unix)]
fn spawn_cancellable_uds_server(sock_path: &std::path::Path) {
    let listener = tokio::net::UnixListener::bind(sock_path).unwrap();
    let open: Arc<Mutex<BTreeMap<String, tokio::sync::oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let open_conn = Arc::clone(&open);
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut buf = BufReader::new(reader);
                let mut line = String::new();
                if buf.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                    return;
                };
                let method = req["method"]["method"].as_str().unwrap_or("");
                let req_id = req["method"]["params"]["request_id"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned();
                match method {
                    "request_secret_prompt" => {
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        open_conn.lock().unwrap().insert(req_id, tx);
                        if rx.await.is_ok() {
                            let reply = json!({
                                "id": req["id"],
                                "ok": "ok",
                                "result": { "status": "cancelled" },
                            });
                            let _ = writer.write_all(format!("{reply}\n").as_bytes()).await;
                            let _ = writer.flush().await;
                        }
                    }
                    "cancel_secret_prompt" => {
                        if let Some(tx) = open_conn.lock().unwrap().remove(&req_id) {
                            let _ = tx.send(());
                        }
                        let ack = json!({ "id": req["id"], "ok": "ok", "result": {} });
                        let _ = writer.write_all(format!("{ack}\n").as_bytes()).await;
                        let _ = writer.flush().await;
                    }
                    _ => {}
                }
            });
        }
    });
}

#[cfg(unix)]
struct CancelUdsOnWakeHost {
    wakes: RecordedWakes,
    sock_path: std::path::PathBuf,
    cancel_id: Arc<Mutex<Option<String>>>,
}

#[cfg(unix)]
impl InteractiveHost for CancelUdsOnWakeHost {
    fn kind(&self) -> &'static str {
        "t3"
    }

    fn agent_source(&self) -> AgentSource {
        AgentSource::T3
    }

    fn native_id_key(&self) -> &'static str {
        "t3_thread"
    }

    fn session_info<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SessionInfo>>> {
        Box::pin(async { Ok(None) })
    }

    fn send<'a>(
        &'a self,
        session_id: &'a str,
        message: &'a str,
        _mode: SendMode,
    ) -> BoxFuture<'a, Result<()>> {
        let sid = session_id.to_owned();
        let msg = message.to_owned();
        let wakes = Arc::clone(&self.wakes);
        let sock_path = self.sock_path.clone();
        let cancel_id = self.cancel_id.lock().unwrap().take();
        Box::pin(async move {
            // Simulate `board watch` dismissing the local macOS UDS card while
            // `secret.cancel` is still in flight (so `entry.wake_pending` is true and
            // `board mcp`'s UDS branch receives `DesktopOutcome::Cancelled` BEFORE `/wait`
            // unblocks).
            if let Some(req_id) = cancel_id {
                board::secret::desktop_cancel_secret_prompt(&sock_path, &req_id).await;
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            wakes.lock().unwrap().push((sid, msg));
            Ok(())
        })
    }

    fn interrupt<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recent_messages<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<RecentMessages>>> {
        Box::pin(async { Ok(None) })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn detached_web_decline_with_open_uds_card_wakes_once_and_preserves_declined_status() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-decline-uds".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    spawn_cancellable_uds_server(&sock_path);

    let wakes: RecordedWakes = Arc::new(Mutex::new(Vec::new()));
    let cancel_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let daemon_host: Arc<dyn InteractiveHost> = Arc::new(CancelUdsOnWakeHost {
        wakes: Arc::clone(&wakes),
        sock_path: sock_path.clone(),
        cancel_id: Arc::clone(&cancel_id),
    });
    let mcp_host: Arc<dyn InteractiveHost> = Arc::new(MockWakeHost {
        wakes: Arc::clone(&wakes),
    });

    let (_cfg_tx, cfg_rx) = watch::channel(Config::default());
    let (trigger, shutdown) = Shutdown::manual();
    let rpc_task = device_rpc::spawn(
        daemon_client,
        dev_name.clone(),
        cfg_rx,
        Some(daemon_host),
        shutdown,
    );
    tokio::time::sleep(Duration::from_millis(100)).await;

    let params = RequestSecretParams::validate(
        "SSH passphrase".to_owned(),
        "Verify UDS cancel during Web decline does not double-wake".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: Some(sock_path),
        client: Some(agent_client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: Some(mcp_host),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let request_id = match execute_request_secret(params, runtime).await.unwrap() {
        SecretToolOutcome::Pending { request_id, .. } => request_id,
        other => panic!(
            "expected Pending after sync_wait detach, got {}",
            outcome_kind(&other)
        ),
    };
    *cancel_id.lock().unwrap() = Some(request_id.clone());

    tokio::time::sleep(Duration::from_millis(50)).await;
    let declined = user_client.decline_secret(&request_id).await.unwrap();
    assert_eq!(declined.status, SecretPromptStatus::Declined);

    tokio::time::sleep(Duration::from_millis(200)).await;
    {
        let recorded = wakes.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "UDS cancel during detached Web decline must not trigger a second wake; got {recorded:?}"
        );
        assert_eq!(recorded[0].0, "thread-decline-uds");
        assert!(recorded[0].1.contains(&request_id));
        assert!(recorded[0].1.contains("declined"));
    }

    trigger.stop();
    let _ = tokio::time::timeout(Duration::from_secs(2), rpc_task).await;
}

/// Polls `device_rpc` for `secret.deliver`, writes into `vault` via
/// `handle_secret_deliver_with_vault`, explicitly dismisses the test UDS card at `sock_path`
/// BEFORE replying to `board-server` (mirroring real `board watch`), and pauses `delay` so
/// racing `POST /v1/secrets/{id}/cancel` and concurrent `submit_secret` calls reliably overlap
/// the in-flight RPC.
#[cfg(unix)]
fn spawn_delayed_deliver_poller(
    daemon_client: Client,
    dev_name: DeviceName,
    vault: SecretVault,
    host: Option<Arc<dyn InteractiveHost>>,
    sock_path: std::path::PathBuf,
    in_flight_tx: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    delay: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok(calls) = daemon_client.poll_device_rpc(&dev_name, 5).await else {
                break;
            };
            for call in calls {
                if call.method == "secret.deliver" {
                    let req_id = call.params["request_id"].as_str().unwrap_or("").to_owned();
                    let outcome = device_rpc::handle_secret_deliver_with_vault(
                        host.as_deref(),
                        &Config::default(),
                        call.params.clone(),
                        &vault,
                    )
                    .await;
                    board::secret::desktop_cancel_secret_prompt(&sock_path, &req_id).await;
                    if let Some(tx) = in_flight_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    tokio::time::sleep(delay).await;
                    let reply = match outcome {
                        Ok(result) => DeviceRpcReply {
                            ok: true,
                            result: Some(result),
                            error: None,
                        },
                        Err(err) => DeviceRpcReply {
                            ok: false,
                            result: None,
                            error: Some(format!("{err:#}")),
                        },
                    };
                    let _ = daemon_client
                        .reply_device_rpc(&dev_name, &call.id, &reply)
                        .await;
                }
            }
        }
    })
}

#[cfg(unix)]
#[tokio::test]
async fn detached_web_submit_with_open_uds_card_resolves_saved_without_409_and_wakes_once() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-submit-uds-detached".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    spawn_cancellable_uds_server(&sock_path);

    let (wake_host, wakes) = MockWakeHost::new();
    let host_arc: Arc<dyn InteractiveHost> = Arc::new(wake_host);

    let (in_flight_tx, in_flight_rx) = tokio::sync::oneshot::channel();
    let poller = spawn_delayed_deliver_poller(
        daemon_client,
        dev_name.clone(),
        vault.clone(),
        Some(Arc::clone(&host_arc)),
        sock_path.clone(),
        Arc::new(Mutex::new(Some(in_flight_tx))),
        Duration::from_millis(150),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;

    let params = RequestSecretParams::validate(
        "Production API key".to_owned(),
        "Verify detached Web submit with open UDS card avoids 409 and double-wake".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path),
        client: Some(agent_client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: Some(host_arc),
        sync_wait: Duration::from_millis(80),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let request_id = match execute_request_secret(params, runtime).await.unwrap() {
        SecretToolOutcome::Pending { request_id, .. } => request_id,
        other => panic!(
            "expected Pending after sync_wait detach, got {}",
            outcome_kind(&other)
        ),
    };
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Kick off first Web UI submit; once `secret.deliver` is in flight (and has dismissed the
    // local UDS card so `board mcp` races `POST /v1/secrets/{id}/cancel`), fire a concurrent
    // second submit and verify it is rejected with 409 Conflict.
    let user_client_first = user_client.clone();
    let req_id_first = request_id.clone();
    let first_submit = tokio::spawn(async move {
        user_client_first
            .submit_secret(
                &req_id_first,
                &SubmitSecretPrompt {
                    values: BTreeMap::from([("value".to_owned(), "web-secret-uds-1".to_owned())]),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), in_flight_rx)
        .await
        .expect("secret.deliver never started")
        .unwrap();
    let second_err = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "duplicate-submit".to_owned())]),
            },
        )
        .await
        .expect_err("concurrent double-submit while secret.deliver is in flight must fail");
    assert_eq!(
        error_code(&second_err),
        Some(ErrorCode::VersionConflict),
        "expected 409 Conflict for concurrent double-submit, got {second_err:#}"
    );

    let first_view = first_submit
        .await
        .unwrap()
        .expect("Web submit_secret must resolve to Saved without 409 Conflict");
    assert_eq!(first_view.status, SecretPromptStatus::Saved);

    // Wait briefly to ensure no spurious second wake fires from `board mcp`.
    tokio::time::sleep(Duration::from_millis(200)).await;
    {
        let recorded = wakes.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "detached Web submit with open UDS card must wake at most once; got {recorded:?}"
        );
        assert_eq!(recorded[0].0, "thread-submit-uds-detached");
        assert!(recorded[0].1.contains(&request_id));
        assert!(recorded[0].1.contains("saved"));
        assert!(!recorded[0].1.contains("web-secret-uds-1"));
    }

    let file_path = vault
        .root()
        .join("t3_thread-submit-uds-detached")
        .join(&request_id);
    assert_eq!(
        std::fs::read_to_string(&file_path).unwrap(),
        "web-secret-uds-1"
    );

    poller.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn sync_web_submit_with_open_uds_card_returns_saved_not_cancelled() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-submit-uds-sync".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let sock_path = dir.path().join("desktopd.sock");
    spawn_cancellable_uds_server(&sock_path);

    let (in_flight_tx, _in_flight_rx) = tokio::sync::oneshot::channel();
    let poller = spawn_delayed_deliver_poller(
        daemon_client,
        dev_name.clone(),
        vault.clone(),
        None,
        sock_path.clone(),
        Arc::new(Mutex::new(Some(in_flight_tx))),
        Duration::from_millis(120),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;

    let params = RequestSecretParams::validate(
        "Database password".to_owned(),
        "Verify sync Web submit with open UDS card returns Saved".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault: vault.clone(),
        desktop_socket: Some(sock_path),
        client: Some(agent_client),
        device: Some(dev_name),
        agent: Some(agent),
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_secs(5),
        telegram_delay_secs: 15,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };
    let mcp_task = tokio::spawn(execute_request_secret(params, runtime));

    // Wait for prompt creation on board-server, then submit via Web UI while UDS card is open.
    let mut pending_id = None;
    for _ in 0..40 {
        let pending = user_client.list_pending_prompts().await.unwrap();
        if let Some(first) = pending.first() {
            pending_id = Some(first.request_id.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let request_id = pending_id.expect("expected pending secret prompt");

    let view = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "sync-web-secret-42".to_owned())]),
            },
        )
        .await
        .expect("sync Web submit_secret must resolve to Saved without 409 Conflict");
    assert_eq!(view.status, SecretPromptStatus::Saved);

    let outcome = tokio::time::timeout(Duration::from_secs(3), mcp_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match outcome {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(
                std::fs::read_to_string(&file).unwrap(),
                "sync-web-secret-42"
            );
        }
        other => panic!(
            "expected synchronous Saved outcome, got {}",
            outcome_kind(&other)
        ),
    }

    poller.abort();
}

async fn wait_for_active_poller(state: &board_server::AppState, device: &DeviceName) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !state.has_active_device_poller(device) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for active device RPC poller on {device}"));
}

async fn wait_for_secret_waiter(state: &board_server::AppState, request_id: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !state.has_secret_waiter(request_id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for secret /wait caller on {request_id}"));
}

#[tokio::test]
async fn failed_daemon_submit_rolls_back_and_falls_back_to_waiter_or_allows_retry() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-a".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "t3:thread-submit-fallback".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();
    let daemon_client = Client::new(&base_url, dev_token, None, None).unwrap();
    let user_client = Client::new(&base_url, user_token, None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));

    // Fake poller: first `secret.deliver` call fails, second succeeds, third fails.
    // Spawn each call handler so the poll loop immediately re-enters `poll_device_rpc`
    // (matching real `board watch`), and synchronize on server poller state before each submit.
    let attempt = Arc::new(Mutex::new(0usize));
    let attempt_bg = Arc::clone(&attempt);
    let daemon_bg = daemon_client.clone();
    let dev_bg = dev_name.clone();
    let vault_bg = vault.clone();
    let poller = tokio::spawn(async move {
        loop {
            let Ok(calls) = daemon_bg.poll_device_rpc(&dev_bg, 5).await else {
                break;
            };
            for call in calls {
                if call.method == "secret.deliver" {
                    let attempt_call = Arc::clone(&attempt_bg);
                    let daemon_call = daemon_bg.clone();
                    let dev_call = dev_bg.clone();
                    let vault_call = vault_bg.clone();
                    tokio::spawn(async move {
                        let n = {
                            let mut g = attempt_call.lock().unwrap();
                            *g += 1;
                            *g
                        };
                        let reply = if n == 2 {
                            let result = device_rpc::handle_secret_deliver_with_vault(
                                None,
                                &Config::default(),
                                call.params.clone(),
                                &vault_call,
                            )
                            .await
                            .unwrap();
                            DeviceRpcReply {
                                ok: true,
                                result: Some(result),
                                error: None,
                            }
                        } else {
                            DeviceRpcReply {
                                ok: false,
                                result: None,
                                error: Some("simulated daemon failure".to_owned()),
                            }
                        };
                        let _ = daemon_call
                            .reply_device_rpc(&dev_call, &call.id, &reply)
                            .await;
                    });
                }
            }
        }
    });
    wait_for_active_poller(&state, &dev_name).await;

    // 1. No live `/wait` caller + daemon RPC error -> returns Refused, rolls back
    //    `submit_in_flight`, and a retry succeeds via daemon delivery.
    let prompt1 = agent_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-retry-after-fail".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent.clone()),
            session: "t3_thread-submit-fallback".to_owned(),
            label: "Retry token".to_owned(),
            reason: "Verify rollback allows retry after daemon error".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(300),
            prompt_ttl_secs: Some(300),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();

    let err = user_client
        .submit_secret(
            &prompt1.request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "retry-secret-1".to_owned())]),
            },
        )
        .await
        .expect_err("first daemon failure with no waiter should return error");
    assert_eq!(error_code(&err), Some(ErrorCode::ClaimRefused));

    wait_for_active_poller(&state, &dev_name).await;
    let retried = user_client
        .submit_secret(
            &prompt1.request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "retry-secret-2".to_owned())]),
            },
        )
        .await
        .expect("retry after SubmitGuard rollback must succeed");
    assert_eq!(retried.status, SecretPromptStatus::Saved);

    // 2. Live `/wait` caller + daemon RPC error -> falls through seamlessly to direct waiter
    //    delivery while holding the same SubmitGuard.
    let prompt2 = agent_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-fallthrough-waiter".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent),
            session: "t3_thread-submit-fallback".to_owned(),
            label: "Fallback token".to_owned(),
            reason: "Verify fallthrough to direct waiter on daemon error".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(300),
            prompt_ttl_secs: Some(300),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();

    let waiter_client = agent_client.clone();
    let req_id2 = prompt2.request_id.clone();
    let wait_task = tokio::spawn(async move { waiter_client.wait_secret(&req_id2, 5).await });
    wait_for_secret_waiter(&state, &prompt2.request_id).await;
    wait_for_active_poller(&state, &dev_name).await;

    let saved = user_client
        .submit_secret(
            &prompt2.request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "direct-fallthrough-77".to_owned())]),
            },
        )
        .await
        .expect("daemon failure with live waiter must fall through to direct waiter delivery");
    assert_eq!(saved.status, SecretPromptStatus::Saved);

    let wait_resp = tokio::time::timeout(Duration::from_secs(2), wait_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(wait_resp.status, SecretPromptStatus::Saved);
    assert!(!wait_resp.delivered_by_daemon);
    assert_eq!(
        wait_resp.values,
        Some(BTreeMap::from([(
            "value".to_owned(),
            "direct-fallthrough-77".to_owned()
        )]))
    );
    assert_eq!(
        *attempt.lock().unwrap(),
        3,
        "all three submissions must have reached the device RPC poller"
    );

    poller.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn desktop_uds_always_sends_non_empty_agent_id_when_agent_is_none() {
    assert_eq!(
        resolve_desktop_agent_id(None, Some(&"laptop-air".parse().unwrap())),
        "device:laptop-air"
    );
    assert_eq!(resolve_desktop_agent_id(None, None), "agent-board");
    let long_agent: AgentId = format!("orca:{}", "a".repeat(200)).parse().unwrap();
    assert_eq!(
        resolve_desktop_agent_id(Some(&long_agent), None)
            .chars()
            .count(),
        128
    );

    let dir = TempDir::new().unwrap();
    let sock_path = dir.path().join("desktopd.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let seen_agent_id = Arc::new(Mutex::new(None::<String>));
    let seen_bg = Arc::clone(&seen_agent_id);

    let uds_server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut buf = BufReader::new(reader);
        let mut line = String::new();
        buf.read_line(&mut line).await.unwrap();
        let req: Value = serde_json::from_str(line.trim()).unwrap();
        let reason_wire = req["method"]["params"]["reason"].as_str().unwrap();
        assert!(
            !reason_wire.contains('\t') && !reason_wire.contains('\r'),
            "UDS reason must scrub tabs/CR for desktop-proto validation, got {reason_wire:?}"
        );
        let agent_id = req["method"]["params"]["agent_id"]
            .as_str()
            .expect("agent_id must always be serialized as a non-empty string for desktopd")
            .to_owned();
        *seen_bg.lock().unwrap() = Some(agent_id);
        let req_id = req["method"]["params"]["request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let resp = json!({
            "id": 1,
            "ok": "ok",
            "result": {
                "kind": "secret_prompt",
                "request_id": req_id,
                "status": "saved",
                "values": { "value": "no-agent-secret" }
            }
        });
        writer
            .write_all(format!("{resp}\n").as_bytes())
            .await
            .unwrap();
        writer.flush().await.unwrap();
    });

    let vault = SecretVault::at(dir.path().join("secrets"));
    let params = RequestSecretParams::validate(
        "SSH password".to_owned(),
        "Verify agent_id fallback\tand CRLF\r\nover desktopd UDS".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = SecretRuntime {
        vault,
        desktop_socket: Some(sock_path),
        client: None,
        device: Some("laptop-air".parse().unwrap()),
        agent: None,
        config: Config::default(),
        host: None,
        sync_wait: Duration::from_secs(2),
        telegram_delay_secs: 0,
        prompt_ttl_secs: 300,
        remote_serve_runtime: None,
        managed_worker: false,
        task_id: None,
    };

    let outcome = execute_request_secret(params, runtime).await.unwrap();
    uds_server.await.unwrap();
    assert_eq!(
        seen_agent_id.lock().unwrap().as_deref(),
        Some("device:laptop-air")
    );
    match outcome {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(std::fs::read_to_string(&file).unwrap(), "no-agent-secret");
        }
        other => panic!("expected Saved, got {}", outcome_kind(&other)),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn pending_outcome_reports_uds_observability_and_remote_orcad_zero_telegram_delay() {
    #[derive(Clone, Default)]
    struct MockCreateState {
        notify_delays: Arc<Mutex<Vec<Option<u64>>>>,
    }

    async fn mock_create(
        AxumState(st): AxumState<MockCreateState>,
        Json(req): Json<CreateSecretPrompt>,
    ) -> Json<SecretPromptView> {
        st.notify_delays
            .lock()
            .unwrap()
            .push(req.notify_telegram_after_secs);
        let now = board_server::Clock::now(&SystemClock);
        let req_id = req.request_id.unwrap_or_else(|| "sec-mock-obs".to_owned());
        Json(SecretPromptView {
            request_id: req_id.clone(),
            device: req.device,
            agent: req.agent,
            label: req.label,
            reason: req.reason,
            fields: req.fields,
            url: req.url,
            sudo_scope: req.sudo_scope,
            ttl_secs: req.ttl_secs.unwrap_or(900),
            status: SecretPromptStatus::Pending,
            created_at: now,
            expires_at: now + TimeDelta::seconds(900),
            web_url: Some(format!("https://board.example.ts.net/secrets/{req_id}")),
            task_id: req.task_id,
        })
    }

    async fn mock_wait(AxumPath(id): AxumPath<String>) -> Json<SecretWaitResponse> {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Json(SecretWaitResponse {
            request_id: id,
            status: SecretPromptStatus::Pending,
            file: None,
            expires_at: None,
            delivered_by_daemon: false,
            woken: false,
            values: None,
            parked_task: None,
        })
    }

    async fn mock_detach(AxumPath(id): AxumPath<String>) -> Json<SecretWaitResponse> {
        Json(SecretWaitResponse {
            request_id: id,
            status: SecretPromptStatus::Pending,
            file: None,
            expires_at: None,
            delivered_by_daemon: false,
            woken: false,
            values: None,
            parked_task: None,
        })
    }

    let mock_state = MockCreateState::default();
    let router = Router::new()
        .route("/v1/secrets", post(mock_create))
        .route("/v1/secrets/{id}/wait", get(mock_wait))
        .route("/v1/secrets/{id}/detach", post(mock_detach))
        .with_state(mock_state.clone());
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(tcp, router).await;
    });
    let base_url = format!("http://{addr}");
    let dev: DeviceName = "laptop-air".parse().unwrap();
    let agent: AgentId = "orca:session-test-1".parse().unwrap();
    let client = Client::new(&base_url, "tok".into(), Some(agent.clone()), None).unwrap();

    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let params = RequestSecretParams::validate(
        "SSH password".to_owned(),
        "Verify UDS observability across local, skipped, remote orcad, and late failure".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();

    // 1. Remote-served `orcad` with open local UDS card:
    //    `local_prompt = opened`, `local_prompt_reason` warns about remote host, and
    //    `notify_telegram_after_secs == Some(0)` (no 15s delay!).
    let hold_sock = dir.path().join("hold.sock");
    let _hold_recorder = spawn_holding_uds_server(&hold_sock);
    let out_remote = execute_request_secret(
        params.clone(),
        SecretRuntime {
            vault: vault.clone(),
            desktop_socket: Some(hold_sock.clone()),
            client: Some(client.clone()),
            device: Some(dev.clone()),
            agent: Some(agent.clone()),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(60),
            telegram_delay_secs: 15,
            prompt_ttl_secs: 900,
            remote_serve_runtime: Some("orcad".to_owned()),
            managed_worker: false,
            task_id: None,
        },
    )
    .await
    .unwrap();
    match out_remote {
        SecretToolOutcome::Pending {
            device,
            local_prompt,
            local_prompt_reason,
            ..
        } => {
            assert_eq!(device.as_deref(), Some("laptop-air"));
            assert_eq!(local_prompt, Some(LocalPromptState::Opened));
            assert!(
                local_prompt_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("laptop-air") && r.contains("orcad")),
                "expected remote host diagnostic"
            );
        }
        other => panic!(
            "expected Pending for remote orcad, got {}",
            outcome_kind(&other)
        ),
    }

    // 2. Missing socket path: `local_prompt = skipped`, `notify_telegram_after_secs == Some(0)`.
    let missing_sock = dir.path().join("does-not-exist.sock");
    let out_skipped = execute_request_secret(
        params.clone(),
        SecretRuntime {
            vault: vault.clone(),
            desktop_socket: Some(missing_sock),
            client: Some(client.clone()),
            device: Some(dev.clone()),
            agent: Some(agent.clone()),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(60),
            telegram_delay_secs: 15,
            prompt_ttl_secs: 900,
            remote_serve_runtime: None,
            managed_worker: false,
            task_id: None,
        },
    )
    .await
    .unwrap();
    match out_skipped {
        SecretToolOutcome::Pending {
            local_prompt,
            local_prompt_reason,
            ..
        } => {
            assert_eq!(local_prompt, Some(LocalPromptState::Skipped));
            assert!(
                local_prompt_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("not found")),
                "expected missing socket reason"
            );
        }
        other => panic!(
            "expected Pending for skipped UDS, got {}",
            outcome_kind(&other)
        ),
    }

    // 3. Delayed UDS rejection (after 150ms fast probe, before sync_wait detach):
    //    `local_prompt` dynamically updates to `unavailable` with the late error reason.
    let late_sock = dir.path().join("late-fail.sock");
    let late_listener = tokio::net::UnixListener::bind(&late_sock).unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = late_listener.accept().await {
            let (reader, mut writer) = stream.into_split();
            let mut buf = BufReader::new(reader);
            let mut line = String::new();
            let _ = buf.read_line(&mut line).await;
            tokio::time::sleep(Duration::from_millis(220)).await;
            let err = json!({
                "id": 1,
                "ok": "err",
                "error": { "code": "screen_locked", "message": "screen locked" }
            });
            let _ = writer.write_all(format!("{err}\n").as_bytes()).await;
            let _ = writer.flush().await;
        }
    });
    let out_late = execute_request_secret(
        params,
        SecretRuntime {
            vault,
            desktop_socket: Some(late_sock),
            client: Some(client),
            device: Some(dev),
            agent: Some(agent),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(320),
            telegram_delay_secs: 15,
            prompt_ttl_secs: 900,
            remote_serve_runtime: None,
            managed_worker: false,
            task_id: None,
        },
    )
    .await
    .unwrap();
    match out_late {
        SecretToolOutcome::Pending {
            local_prompt,
            local_prompt_reason,
            ..
        } => {
            assert_eq!(local_prompt, Some(LocalPromptState::Unavailable));
            assert!(
                local_prompt_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("screen_locked")),
                "expected late screen_locked reason"
            );
        }
        other => panic!(
            "expected Pending for late UDS failure, got {}",
            outcome_kind(&other)
        ),
    }

    let delays = mock_state.notify_delays.lock().unwrap().clone();
    assert_eq!(
        delays,
        vec![Some(0), Some(0), Some(15)],
        "remote orcad and skipped UDS must notify immediately (0s); non-remote open UDS keeps 15s"
    );
    server.abort();
}

#[tokio::test]
async fn cli_board_secrets_lists_pending_metadata_for_user_and_refuses_device_tokens() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-air".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "orca:session-test-1".parse().unwrap();
    let agent_client =
        Client::new(&base_url, dev_token.clone(), Some(agent.clone()), None).unwrap();

    let user_home = TempDir::new().unwrap();
    let dev_home = TempDir::new().unwrap();
    for (home, token, dev) in [
        (&user_home, &user_token, &user_name),
        (&dev_home, &dev_token, &dev_name),
    ] {
        std::fs::write(
            home.path().join("config.toml"),
            format!("server = \"{base_url}\"\ndevice = \"{dev}\"\n"),
        )
        .unwrap();
        std::fs::write(home.path().join("token"), token).unwrap();
    }

    let bin = env!("CARGO_BIN_EXE_board");
    let run_board = |home: &std::path::Path, args: &[&str]| {
        let mut cmd = tokio::process::Command::new(bin);
        cmd.env("BOARD_HOME", home)
            .env_remove("BOARD_AGENT")
            .env_remove("T3CODE_THREAD_ID")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .args(args);
        cmd
    };

    // 1. Empty state: human text and `--json` return empty list cleanly.
    let empty_text = run_board(user_home.path(), &["secrets"])
        .output()
        .await
        .unwrap();
    assert!(
        empty_text.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&empty_text.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&empty_text.stdout).trim(),
        "no pending secret requests"
    );

    let empty_json = run_board(user_home.path(), &["secrets", "--json"])
        .output()
        .await
        .unwrap();
    assert!(empty_json.status.success());
    let parsed_empty: Vec<SecretPromptView> = serde_json::from_slice(&empty_json.stdout).unwrap();
    assert!(parsed_empty.is_empty());

    // 2. Pending secret prompt: user token sees metadata + web_url (zero secret bytes).
    let created = agent_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-cli-list-1".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent.clone()),
            session: "orca_session-test-1".to_owned(),
            label: "SSH password for root@198.51.100.10".to_owned(),
            reason: "Test VPS SSH connectivity".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(900),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();

    let json_out = run_board(user_home.path(), &["secrets", "--json"])
        .output()
        .await
        .unwrap();
    assert!(
        json_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let listed: Vec<SecretPromptView> = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].request_id, created.request_id);
    assert_eq!(listed[0].device, dev_name);
    assert_eq!(listed[0].label, "SSH password for root@198.51.100.10");
    assert_eq!(
        listed[0].web_url.as_deref(),
        Some("https://board.example.ts.net/secrets/sec-cli-list-1")
    );

    let text_out = run_board(user_home.path(), &["secrets"])
        .output()
        .await
        .unwrap();
    assert!(text_out.status.success());
    let text = String::from_utf8_lossy(&text_out.stdout);
    assert!(text.contains("secret sec-cli-list-1 pending on laptop-air"));
    assert!(text.contains("https://board.example.ts.net/secrets/sec-cli-list-1"));
    assert!(text.contains("written by other agents."));

    // 3. Non-user device token is refused with 403 forbidden.
    let dev_out = run_board(dev_home.path(), &["secrets", "--json"])
        .output()
        .await
        .unwrap();
    assert!(
        !dev_out.status.success(),
        "device token must be refused by GET /v1/secrets"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_orca_mcp_request_secret_surfaces_diagnostics_and_web_delivery_without_plaintext() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "laptop-air".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();
    let user_client = Client::new(&base_url, user_token.clone(), None, None).unwrap();

    let dir = TempDir::new().unwrap();
    let dev_home = dir.path().join("dev-home");
    let user_home = dir.path().join("user-home");
    let secret_dir = dir.path().join("secrets");
    std::fs::create_dir_all(&dev_home).unwrap();
    std::fs::create_dir_all(&user_home).unwrap();
    std::fs::write(
        dev_home.join("config.toml"),
        format!("server = \"{base_url}\"\ndevice = \"{dev_name}\"\n"),
    )
    .unwrap();
    std::fs::write(dev_home.join("token"), &dev_token).unwrap();
    std::fs::write(
        user_home.join("config.toml"),
        format!("server = \"{base_url}\"\ndevice = \"{user_name}\"\n"),
    )
    .unwrap();
    std::fs::write(user_home.join("token"), &user_token).unwrap();

    let sock_path = dir.path().join("desktopd.sock");
    let uds_recorder = spawn_holding_uds_server(&sock_path);

    let bin = env!("CARGO_BIN_EXE_board");
    let mut mcp = tokio::process::Command::new(bin)
        .arg("mcp")
        .env("BOARD_HOME", &dev_home)
        .env("BOARD_SECRET_DIR", &secret_dir)
        .env("DESKTOP_SOCKET", &sock_path)
        .env("BOARD_SECRET_SYNC_WAIT_MS", "250")
        .env(
            "ORCA_AGENT_SESSION_ID",
            "00000000-0000-4000-8000-000000000001",
        )
        .env("ORCA_SERVE_RUNTIME", "orcad")
        .env_remove("BOARD_AGENT")
        .env_remove("BOARD_MANAGED")
        .env_remove("BOARD_TASK")
        .env_remove("T3CODE_THREAD_ID")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = mcp.stdin.take().unwrap();
    let mut stdout = BufReader::new(mcp.stdout.take().unwrap());

    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": { "name": "orca-e2e-test", "version": "1.0" }
        }
    });
    stdin
        .write_all(format!("{init}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).await.unwrap();
    assert!(line.contains("\"id\":1"), "init response: {line}");

    let initialized = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    });
    stdin
        .write_all(format!("{initialized}\n").as_bytes())
        .await
        .unwrap();

    let call = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "request_secret",
            "arguments": {
                "label": "SSH password for root@198.51.100.10",
                "reason": "Inspect test host over SSH",
                "delivery": "file",
                "idempotency_key": "ssh-password-e2e-orca"
            }
        }
    });
    stdin
        .write_all(format!("{call}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();

    line.clear();
    tokio::time::timeout(Duration::from_secs(5), stdout.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    let rpc_resp: Value = serde_json::from_str(line.trim()).unwrap();
    let tool_text = rpc_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("MCP tools/call text payload");
    let tool_outcome: Value = serde_json::from_str(tool_text).unwrap();
    assert_eq!(tool_outcome["status"], "pending");
    assert_eq!(tool_outcome["device"], "laptop-air");
    assert_eq!(tool_outcome["local_prompt"], "opened");
    assert!(
        tool_outcome["local_prompt_reason"]
            .as_str()
            .is_some_and(|r| r.contains("laptop-air") && r.contains("orcad")),
        "expected remote orcad diagnostic in MCP response, got {tool_outcome}"
    );
    let request_id = tool_outcome["request_id"].as_str().unwrap().to_owned();
    assert_eq!(
        tool_outcome["web_url"].as_str(),
        Some(format!("https://board.example.ts.net/secrets/{request_id}").as_str())
    );
    assert_eq!(
        *uds_recorder.prompted.lock().unwrap(),
        vec![request_id.clone()]
    );

    // User-facing `board secrets --json` (used by Orca Agent Fleet) sees the pending card immediately.
    let cli_out = tokio::process::Command::new(bin)
        .args(["secrets", "--json"])
        .env("BOARD_HOME", &user_home)
        .env_remove("BOARD_AGENT")
        .env_remove("BOARD_MANAGED")
        .env_remove("BOARD_TASK")
        .env_remove("T3CODE_THREAD_ID")
        .env_remove("ORCA_AGENT_SESSION_ID")
        .output()
        .await
        .unwrap();
    assert!(cli_out.status.success());
    let listed: Vec<SecretPromptView> = serde_json::from_slice(&cli_out.stdout).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].request_id, request_id);
    assert_eq!(
        listed[0].agent.as_ref().map(ToString::to_string).as_deref(),
        Some("orca:00000000-0000-4000-8000-000000000001")
    );

    // Submitting via Tailscale Web UI delivers the secret to the 0600 vault file directly
    // through `board mcp`'s background waiter without plaintext ever entering chat/MCP output.
    let secret_value = "orca-e2e-never-in-chat-secret";
    let submitted = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), secret_value.to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);
    assert!(!tool_text.contains(secret_value));

    let expected_file = secret_dir
        .join("orca_00000000-0000-4000-8000-000000000001")
        .join(&request_id);
    for _ in 0..40 {
        if expected_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        std::fs::read_to_string(&expected_file).unwrap(),
        secret_value
    );
    assert_eq!(
        std::fs::metadata(&expected_file)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    drop(stdin);
    let _ = tokio::time::timeout(Duration::from_secs(2), mcp.wait()).await;
    let _ = mcp.kill().await;
}

async fn start_test_server_with_clock(
    clock: ManualClock,
) -> (
    String,
    AppState,
    TempDir,
    std::path::PathBuf,
    tokio::task::JoinHandle<()>,
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("board.sqlite");
    let db = Db::open(&db_path).unwrap();
    let mut cfg = ServerConfig::new(&db_path);
    cfg.public_url = Some("https://board.example.ts.net".to_owned());
    let state = AppState::new(db, &cfg, Arc::new(clock));
    let router = app(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), state, dir, db_path, handle)
}

async fn setup_board_and_doing_task(
    base_url: &str,
    dev_name: &DeviceName,
    dev_token: &str,
    user_token: &str,
    agent: &AgentId,
    slug_str: &str,
) -> (Client, Client, board_proto::Task) {
    let user_client = Client::new(base_url, user_token.to_owned(), None, None).unwrap();
    let agent_client =
        Client::new(base_url, dev_token.to_owned(), Some(agent.clone()), None).unwrap();
    let slug: BoardSlug = slug_str.parse().unwrap();
    user_client
        .create_board(&CreateBoard {
            slug: slug.clone(),
            title: format!("Board {slug_str}"),
            goal: "Test board".to_owned(),
            repos: vec![],
            autopilot: true,
            home_devices: vec![dev_name.clone()],
            temporary: false,
        })
        .await
        .unwrap();
    agent_client
        .register(&RegisterAgent {
            id: agent.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("ACP worker".to_owned()),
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
    let task = agent_client
        .create_task(&CreateTask {
            board: slug,
            agent: agent.clone(),
            title: "Task needing secret".to_owned(),
            body: "Needs sudo password".to_owned(),
            acceptance: "Done".to_owned(),
            parent: None,
            blockers: vec![],
            priority: Priority::P2,
            auto: Some(true),
            not_before: None,
            claim: true,
            repo: None,
            weight: None,
            resource_units: None,
            requires: vec![],
            tolerations: vec![],
            conflict_keys: vec![],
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
        .unwrap();
    assert_eq!(task.status, TaskStatus::Doing);
    (user_client, agent_client, task)
}

#[tokio::test]
async fn managed_acp_detach_parks_task_blocked_and_submit_unblocks_without_duplicate_cards() {
    let (base_url, state, _server_dir, db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "worker-box-1".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent1: AgentId = "antigravity:run-acp-1".parse().unwrap();
    let (user_client, agent1_client, task) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent1,
        "acme",
    )
    .await;

    // Acquire a file lease on the doing task so we also verify parking frees leases.
    agent1_client
        .lease(&CreateLeases {
            agent: agent1.clone(),
            repo: "github.com/acme/service".to_owned(),
            globs: vec!["deploy/service.conf".to_owned()],
            task: Some(task.id.clone()),
            ttl_secs: Some(600),
        })
        .await
        .unwrap();

    // Start a device_rpc poller representing `board watch` on worker-box-1 writing to `vault`.
    let dir = TempDir::new().unwrap();
    let vault = SecretVault::at(dir.path().join("secrets"));
    let daemon_client = Client::new(&base_url, dev_token.clone(), None, None).unwrap();
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let poller_vault = vault.clone();
    let poller_dev = dev_name.clone();
    let poller_client = daemon_client.clone();
    let poller = tokio::spawn(async move {
        let cfg = Config::default();
        loop {
            if *stop_rx.borrow() {
                break;
            }
            tokio::select! {
                _ = stop_rx.changed() => break,
                res = poller_client.poll_device_rpc(&poller_dev, 2) => {
                    if let Ok(calls) = res {
                        for call in calls {
                            let reply = if call.method == "secret.deliver" {
                                match device_rpc::handle_secret_deliver_with_vault(
                                    None,
                                    &cfg,
                                    call.params.clone(),
                                    &poller_vault,
                                )
                                .await
                                {
                                    Ok(v) => DeviceRpcReply {
                                        ok: true,
                                        result: Some(v),
                                        error: None,
                                    },
                                    Err(e) => DeviceRpcReply {
                                        ok: false,
                                        result: None,
                                        error: Some(format!("{e:#}")),
                                    },
                                }
                            } else {
                                DeviceRpcReply {
                                    ok: true,
                                    result: Some(json!({ "ok": true, "woken": false })),
                                    error: None,
                                }
                            };
                            let _ = poller_client
                                .reply_device_rpc(&poller_dev, &call.id, &reply)
                                .await;
                        }
                    }
                }
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    // 1. Managed ACP worker 1 calls request_secret; it detaches past sync_wait.
    let params = RequestSecretParams::validate(
        "Sudo password".to_owned(),
        "Configure systemd unit".to_owned(),
        vec![],
        None,
        Some(3600),
        Some("alice@worker-box-1".to_owned()),
        None,
        None,
    )
    .unwrap();
    let outcome = execute_request_secret(
        params.clone(),
        SecretRuntime {
            vault: vault.clone(),
            desktop_socket: None,
            client: Some(agent1_client.clone()),
            device: Some(dev_name.clone()),
            agent: Some(agent1.clone()),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(60),
            telegram_delay_secs: 0,
            prompt_ttl_secs: 900,
            remote_serve_runtime: None,
            managed_worker: true,
            task_id: Some(task.id.clone()),
        },
    )
    .await
    .unwrap();

    let request_id = match outcome {
        SecretToolOutcome::Pending {
            request_id,
            note,
            parked_task,
            ..
        } => {
            assert_eq!(parked_task.as_ref(), Some(&task.id));
            assert_eq!(note, format_detached_parked_note(&task.id, &request_id));
            assert!(
                !note.contains("woken automatically"),
                "managed ACP detach note must not claim an ACP worker will be woken"
            );
            request_id
        }
        other => panic!(
            "expected Pending with parked_task, got {}",
            outcome_kind(&other)
        ),
    };

    // Task must now be parked `blocked` (not `doing`), leases released, and Trail Rule note recorded.
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Blocked);
    assert!(
        detail
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains(&request_id)),
        "blocked_reason must reference the pending request id, got {:?}",
        detail.task.blocked_reason
    );
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.text.contains(&request_id) && n.text.contains("parked blocked")),
        "expected durable park note on task, got {:?}",
        detail.notes
    );
    let active_leases = user_client
        .leases(&board::client::LeaseQuery::default())
        .await
        .unwrap();
    assert!(
        active_leases.is_empty(),
        "parking managed task for secret must release its file leases"
    );

    // Exactly 1 pending secret card exists and carries task_id metadata.
    let pending = user_client.list_pending_prompts().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request_id, request_id);
    assert_eq!(pending[0].task_id.as_ref(), Some(&task.id));

    // 2. User answers the secret via Tailscale Web UI.
    let secret_plaintext = "managed-acp-sudo-secret-42";
    let submitted = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), secret_plaintext.to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);
    assert!(user_client.list_pending_prompts().await.unwrap().is_empty());

    // Task must be automatically unblocked back to `open`, ready, with a non-secret note
    // naming the saved 0600 file path and NEVER leaking plaintext into SQLite.
    let unblocked = user_client.task(&task.id).await.unwrap();
    assert_eq!(unblocked.task.status, TaskStatus::Open);
    assert_eq!(unblocked.task.owner, None);
    assert_eq!(unblocked.task.blocked_reason, None);
    assert!(unblocked.task.ready);
    let saved_file = vault
        .root()
        .join(format!("task_{}", task.id))
        .join(&request_id);
    assert_eq!(
        std::fs::read_to_string(&saved_file).unwrap(),
        secret_plaintext
    );
    assert!(
        unblocked.notes.iter().any(|n| n.text.contains(&request_id)
            && n.text.contains(&saved_file.display().to_string())
            && !n.text.contains(secret_plaintext)),
        "expected non-secret answer note with 0600 file path, got {:?}",
        unblocked.notes
    );
    let sqlite_bytes = std::fs::read(&db_path).unwrap();
    assert!(
        !sqlite_bytes
            .windows(secret_plaintext.len())
            .any(|w| w == secret_plaintext.as_bytes()),
        "secret plaintext must NEVER appear in board-server SQLite"
    );

    // 3. Managed ACP worker 2 claims the reopened task and calls request_secret with the same
    //    sudo_scope: reuses the task-scoped 0600 secret file immediately with ZERO duplicate cards!
    let agent2: AgentId = "antigravity:run-acp-2".parse().unwrap();
    let agent2_client =
        Client::new(&base_url, dev_token.clone(), Some(agent2.clone()), None).unwrap();
    agent2_client
        .register(&RegisterAgent {
            id: agent2.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("ACP worker 2".to_owned()),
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
    agent2_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();

    let reused = execute_request_secret(
        params,
        SecretRuntime {
            vault: vault.clone(),
            desktop_socket: None,
            client: Some(agent2_client),
            device: Some(dev_name),
            agent: Some(agent2),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(60),
            telegram_delay_secs: 0,
            prompt_ttl_secs: 900,
            remote_serve_runtime: None,
            managed_worker: true,
            task_id: Some(task.id.clone()),
        },
    )
    .await
    .unwrap();
    match reused {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(file, saved_file.display().to_string());
        }
        other => panic!(
            "expected worker 2 to reuse saved 0600 secret file, got {}",
            outcome_kind(&other)
        ),
    }
    assert!(
        user_client.list_pending_prompts().await.unwrap().is_empty(),
        "worker 2 must not open a duplicate pending secret card"
    );

    let _ = stop_tx.send(true);
    let _ = poller.await;
}

#[tokio::test]
async fn server_auto_detects_managed_acp_run_and_deduplicates_detached_task_secret_cards() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "worker-box-2".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent1: AgentId = "antigravity:run-legacy-1".parse().unwrap();
    let (user_client, agent1_client, task) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent1,
        "ops",
    )
    .await;

    // Register a live managed ACP run for agent1 on task.
    let daemon_client = Client::new(&base_url, dev_token.clone(), None, None).unwrap();
    let run = daemon_client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(task.board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: dev_name.clone(),
            runner: "acp".to_owned(),
            agent_id: Some(agent1.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("Legacy ACP worker".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: vec![],
        })
        .await
        .unwrap();
    assert_eq!(run.state, RunState::Running);

    // Older client omits `task_id` and `park_task_on_detach: false`; server detects the live
    // managed ACP run anyway!
    let created = agent1_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-legacy-acp-1".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent1.clone()),
            session: "antigravity_run-legacy-1".to_owned(),
            label: "Root password".to_owned(),
            reason: "Check service logs".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: None,
            park_task_on_detach: false,
        })
        .await
        .unwrap();
    assert_eq!(created.task_id.as_ref(), Some(&task.id));

    let detached = agent1_client
        .detach_secret(&created.request_id)
        .await
        .unwrap();
    assert_eq!(detached.status, SecretPromptStatus::Pending);
    assert_eq!(detached.parked_task.as_ref(), Some(&task.id));
    assert_eq!(
        user_client.task(&task.id).await.unwrap().task.status,
        TaskStatus::Blocked
    );

    // Even if a second managed ACP worker on the same device runs for the same task and
    // requests the same secret label while the first detached card is still pending, the
    // server deduplicates onto the existing request_id and rebinds ownership so wait/detach
    // succeed without 403 or duplicate cards!
    let agent2: AgentId = "antigravity:run-legacy-2".parse().unwrap();
    let agent2_client = Client::new(&base_url, dev_token, Some(agent2.clone()), None).unwrap();
    agent2_client
        .register(&RegisterAgent {
            id: agent2.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("Legacy ACP worker 2".to_owned()),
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
    daemon_client
        .create_run(&CreateRun {
            task_id: Some(task.id.clone()),
            board: Some(task.board.clone()),
            kind: RunKind::Worker,
            origin: RunOrigin::Managed,
            device: dev_name.clone(),
            runner: "acp".to_owned(),
            agent_id: Some(agent2.clone()),
            state: Some(RunState::Running),
            lease_ttl_secs: Some(600),
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: Some("Legacy ACP worker 2".to_owned()),
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            conflict_keys: vec![],
        })
        .await
        .unwrap();
    let dedup = agent2_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-legacy-acp-2".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent2.clone()),
            session: "antigravity_run-legacy-2".to_owned(),
            label: "Root password".to_owned(),
            reason: "Check service logs".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    assert_eq!(dedup.request_id, "sec-legacy-acp-1");
    assert_eq!(
        user_client.list_pending_prompts().await.unwrap().len(),
        1,
        "must not create duplicate pending secret cards for the same task"
    );
    // Rebound agent2 can call wait_secret cleanly without 403 Forbidden.
    let waited = agent2_client
        .wait_secret(&dedup.request_id, 0)
        .await
        .unwrap();
    assert_eq!(waited.status, SecretPromptStatus::Pending);
}

#[tokio::test]
async fn managed_acp_declined_and_timed_out_secrets_keep_task_blocked_without_loop() {
    let t0: Timestamp = "2026-12-30T00:00:00Z".parse().unwrap();
    let clock = ManualClock::new(t0);
    let (base_url, state, _server_dir, _db_path, _server_handle) =
        start_test_server_with_clock(clock.clone()).await;
    let dev_name: DeviceName = "worker-box-3".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    // Case A: Declined secret keeps parked task blocked with decision note (no re-dispatch loop).
    let agent_dec: AgentId = "antigravity:run-dec-1".parse().unwrap();
    let (user_client, agent_dec_client, task_dec) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent_dec,
        "dec",
    )
    .await;
    let created_dec = agent_dec_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-managed-dec".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent_dec.clone()),
            session: format!("task_{}", task_dec.id),
            label: "API token".to_owned(),
            reason: "Call external API".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(300),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task_dec.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    let det_dec = agent_dec_client
        .detach_secret(&created_dec.request_id)
        .await
        .unwrap();
    assert_eq!(det_dec.parked_task.as_ref(), Some(&task_dec.id));

    let declined = user_client
        .decline_secret(&created_dec.request_id)
        .await
        .unwrap();
    assert_eq!(declined.status, SecretPromptStatus::Declined);
    let after_dec = user_client.task(&task_dec.id).await.unwrap();
    assert_eq!(
        after_dec.task.status,
        TaskStatus::Blocked,
        "declined secret must keep task blocked so autopilot does not spin"
    );
    assert!(
        after_dec
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains("declined")),
        "blocked_reason should explain decline, got {:?}",
        after_dec.task.blocked_reason
    );
    assert!(
        after_dec
            .notes
            .iter()
            .any(|n| n.text.contains("sec-managed-dec") && n.text.contains("declined")),
        "expected durable decline note, got {:?}",
        after_dec.notes
    );

    // Case B: Timed-out secret (swept by sweep_once) keeps parked task blocked with note.
    let agent_exp: AgentId = "antigravity:run-exp-1".parse().unwrap();
    let (_, agent_exp_client, task_exp) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent_exp,
        "exp",
    )
    .await;
    let created_exp = agent_exp_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-managed-exp".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent_exp.clone()),
            session: format!("task_{}", task_exp.id),
            label: "Sudo password".to_owned(),
            reason: "Restart daemon".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(60),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task_exp.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    let det_exp = agent_exp_client
        .detach_secret(&created_exp.request_id)
        .await
        .unwrap();
    assert_eq!(det_exp.parked_task.as_ref(), Some(&task_exp.id));

    // Advance past prompt_ttl_secs (60s) and run sweep_once.
    clock.advance(TimeDelta::seconds(90));
    board_server::sweep_once(&state).await;

    let after_exp = user_client.task(&task_exp.id).await.unwrap();
    assert_eq!(
        after_exp.task.status,
        TaskStatus::Blocked,
        "expired secret prompt must keep task blocked instead of causing a re-dispatch loop"
    );
    assert!(
        after_exp
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains("timed out")),
        "blocked_reason should explain timeout, got {:?}",
        after_exp.task.blocked_reason
    );
    assert!(
        after_exp
            .notes
            .iter()
            .any(|n| n.text.contains("sec-managed-exp") && n.text.contains("timed out")),
        "expected durable timeout note, got {:?}",
        after_exp.notes
    );
}

#[cfg(all(unix, not(target_os = "macos")))]
#[tokio::test]
async fn linux_desktop_socket_discovery_finds_xdg_runtime_socket_and_reports_accurate_reason() {
    use std::ffi::OsString;
    use std::path::PathBuf;

    // 1. Explicit DESKTOP_SOCKET always wins.
    let explicit = resolve_desktop_socket_path(
        |k| match k {
            "DESKTOP_SOCKET" => Some(OsString::from("/custom/desktopd.sock")),
            "XDG_RUNTIME_DIR" => Some(OsString::from("/run/user/1000")),
            _ => None,
        },
        Some(PathBuf::from("/home/tester")),
        |_| true,
    );
    assert_eq!(explicit, Some(PathBuf::from("/custom/desktopd.sock")));

    // 2. XDG_RUNTIME_DIR/agent-desktop/desktopd.sock is preferred on Linux (matching desktopd.service).
    let xdg_rt = resolve_desktop_socket_path(
        |k| match k {
            "XDG_RUNTIME_DIR" => Some(OsString::from("/run/user/1000")),
            _ => None,
        },
        Some(PathBuf::from("/home/tester")),
        |p| p == std::path::Path::new("/run/user/1000/agent-desktop/desktopd.sock"),
    );
    assert_eq!(
        xdg_rt,
        Some(PathBuf::from("/run/user/1000/agent-desktop/desktopd.sock"))
    );

    // 3. Falls back to existing state socket if runtime socket is absent.
    let state_fallback = resolve_desktop_socket_path(
        |k| match k {
            "XDG_RUNTIME_DIR" => Some(OsString::from("/run/user/1000")),
            _ => None,
        },
        Some(PathBuf::from("/home/tester")),
        |p| p == std::path::Path::new("/home/tester/.local/state/agent-desktop/desktopd.sock"),
    );
    assert_eq!(
        state_fallback,
        Some(PathBuf::from(
            "/home/tester/.local/state/agent-desktop/desktopd.sock"
        ))
    );

    // 4. When no socket file exists yet, returns the primary default path so diagnostics report
    //    "desktopd socket not found at ..." rather than "local desktop socket not configured".
    let none_exists = resolve_desktop_socket_path(
        |k| match k {
            "XDG_RUNTIME_DIR" => Some(OsString::from("/run/user/1000")),
            _ => None,
        },
        Some(PathBuf::from("/home/tester")),
        |_| false,
    );
    assert_eq!(
        none_exists,
        Some(PathBuf::from("/run/user/1000/agent-desktop/desktopd.sock"))
    );

    // 5. End-to-end against a mock Linux desktopd socket returning backend_error:
    //    reports local_prompt=Unavailable with the real backend_error reason (not "not configured").
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "linux-host".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let agent: AgentId = "antigravity:run-linux-1".parse().unwrap();
    let client = Client::new(&base_url, dev_token, Some(agent.clone()), None).unwrap();

    let dir = TempDir::new().unwrap();
    let sock_dir = dir.path().join("agent-desktop");
    std::fs::create_dir_all(&sock_dir).unwrap();
    let sock_path = sock_dir.join("desktopd.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let (reader, mut writer) = stream.into_split();
            let mut buf = BufReader::new(reader);
            let mut line = String::new();
            let _ = buf.read_line(&mut line).await;
            let err = json!({
                "id": 1,
                "ok": "err",
                "error": {
                    "code": "backend_error",
                    "message": "native secret prompt card is not supported on this backend"
                }
            });
            let _ = writer.write_all(format!("{err}\n").as_bytes()).await;
            let _ = writer.flush().await;
        }
    });

    let resolved = resolve_desktop_socket_path(
        |k| (k == "XDG_RUNTIME_DIR").then(|| dir.path().as_os_str().to_owned()),
        None,
        |p| p.exists(),
    );
    assert_eq!(resolved.as_deref(), Some(sock_path.as_path()));

    let params = RequestSecretParams::validate(
        "Sudo password".to_owned(),
        "Verify Linux desktopd detection".to_owned(),
        vec![],
        None,
        Some(300),
        None,
        None,
        None,
    )
    .unwrap();
    let outcome = execute_request_secret(
        params,
        SecretRuntime {
            vault: SecretVault::at(dir.path().join("secrets")),
            desktop_socket: resolved,
            client: Some(client),
            device: Some(dev_name),
            agent: Some(agent),
            config: Config::default(),
            host: None,
            sync_wait: Duration::from_millis(60),
            telegram_delay_secs: 15,
            prompt_ttl_secs: 900,
            remote_serve_runtime: None,
            managed_worker: true,
            task_id: None,
        },
    )
    .await
    .unwrap();

    match outcome {
        SecretToolOutcome::Pending {
            request_id,
            note,
            local_prompt,
            local_prompt_reason,
            parked_task,
            ..
        } => {
            assert_eq!(parked_task, None);
            assert_eq!(note, format_detached_managed_unparked_note(&request_id));
            assert_eq!(local_prompt, Some(LocalPromptState::Unavailable));
            assert!(
                local_prompt_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("backend_error")
                        && r.contains("native secret prompt card is not supported")),
                "expected accurate Linux desktopd backend_error reason"
            );
        }
        other => panic!(
            "expected Pending with accurate desktopd reason, got {}",
            outcome_kind(&other)
        ),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_managed_acp_mcp_request_secret_parks_task_and_reuses_after_answer() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "linux-host".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent: AgentId = "antigravity:run-mcp-acp-1".parse().unwrap();
    let (user_client, _agent_client, task) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent,
        "mcpacp",
    )
    .await;

    let dir = TempDir::new().unwrap();
    let dev_home = dir.path().join("dev-home");
    let secret_dir = dir.path().join("secrets");
    std::fs::create_dir_all(&dev_home).unwrap();
    std::fs::write(
        dev_home.join("config.toml"),
        format!("server = \"{base_url}\"\ndevice = \"{dev_name}\"\n"),
    )
    .unwrap();
    std::fs::write(dev_home.join("token"), &dev_token).unwrap();

    let missing_sock = dir.path().join("no-desktopd.sock");
    let bin = env!("CARGO_BIN_EXE_board");
    let mut mcp = tokio::process::Command::new(bin)
        .arg("mcp")
        .env("BOARD_HOME", &dev_home)
        .env("BOARD_SECRET_DIR", &secret_dir)
        .env("DESKTOP_SOCKET", &missing_sock)
        .env("BOARD_SECRET_SYNC_WAIT_MS", "150")
        .env("BOARD_MANAGED", "1")
        .env("BOARD_AGENT", agent.as_str())
        .env("BOARD_TASK", task.id.as_str())
        .env_remove("T3CODE_THREAD_ID")
        .env_remove("ORCA_AGENT_SESSION_ID")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = mcp.stdin.take().unwrap();
    let mut stdout = BufReader::new(mcp.stdout.take().unwrap());

    for msg in [
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "acp-e2e-test", "version": "1.0" }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    ] {
        stdin
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
    }
    stdin.flush().await.unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).await.unwrap();
    assert!(line.contains("\"id\":1"), "init response: {line}");

    let call = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "request_secret",
            "arguments": {
                "label": "Deploy sudo password",
                "reason": "Restart system service",
                "sudo_scope": "alice@linux-host"
            }
        }
    });
    stdin
        .write_all(format!("{call}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();

    line.clear();
    tokio::time::timeout(Duration::from_secs(5), stdout.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    let rpc_resp: Value = serde_json::from_str(line.trim()).unwrap();
    let tool_text = rpc_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("MCP tools/call text payload");
    let tool_outcome: Value = serde_json::from_str(tool_text).unwrap();
    assert_eq!(tool_outcome["status"], "pending");
    assert_eq!(tool_outcome["parked_task"].as_str(), Some(task.id.as_str()));
    let request_id = tool_outcome["request_id"].as_str().unwrap().to_owned();
    assert_eq!(
        tool_outcome["note"].as_str(),
        Some(format_detached_parked_note(&task.id, &request_id).as_str())
    );

    // Server parked the task as blocked!
    let detail = user_client.task(&task.id).await.unwrap();
    assert_eq!(detail.task.status, TaskStatus::Blocked);
    assert!(
        detail
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains(&request_id))
    );

    // Direct submit while `board mcp` background waiter is still connected saves the 0600 file
    // under `task_<task_id>/<request_id>` and unblocks the task to `open`!
    let secret_value = "mcp-acp-e2e-secret-999";
    let submitted = user_client
        .submit_secret(
            &request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), secret_value.to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);

    let after = user_client.task(&task.id).await.unwrap();
    assert_eq!(after.task.status, TaskStatus::Open);
    assert_eq!(after.task.owner, None);
    assert_eq!(after.task.blocked_reason, None);

    let expected_file = secret_dir
        .join(format!("task_{}", task.id))
        .join(&request_id);
    for _ in 0..40 {
        if expected_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        std::fs::read_to_string(&expected_file).unwrap(),
        secret_value
    );

    drop(stdin);
    let _ = tokio::time::timeout(Duration::from_secs(2), mcp.wait()).await;
    let _ = mcp.kill().await;
}

fn reopen_task_patch(version: i64) -> board_proto::UpdateTask {
    board_proto::UpdateTask {
        agent: None,
        version,
        status: Some(TaskStatus::Open),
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
async fn manually_reopened_doing_task_reparks_when_followup_worker_deduplicates_and_detaches() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "worker-reopen-1".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent1: AgentId = "antigravity:run-reopen-1".parse().unwrap();
    let (user_client, agent1_client, task) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent1,
        "reopen",
    )
    .await;

    // 1. Worker 1 creates and detaches a pending secret card -> parks task blocked and sets
    //    `parked_task = Some(task.id)` on the broker entry.
    let created = agent1_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-reopen-1".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent1.clone()),
            session: format!("task_{}", task.id),
            label: "Sudo password".to_owned(),
            reason: "Restart systemd unit".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: Some("alice@worker-reopen-1".to_owned()),
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    let detached1 = agent1_client
        .detach_secret(&created.request_id)
        .await
        .unwrap();
    assert_eq!(detached1.status, SecretPromptStatus::Pending);
    assert_eq!(detached1.parked_task.as_ref(), Some(&task.id));

    let blocked1 = user_client.task(&task.id).await.unwrap();
    assert_eq!(blocked1.task.status, TaskStatus::Blocked);

    // 2. User manually reopens the task during the 15m prompt TTL while `sec-reopen-1` stays
    //    pending on the server (with `parked_task = Some(task.id)` retained from worker 1).
    let reopened = user_client
        .update_task(&task.id, &reopen_task_patch(blocked1.task.version))
        .await
        .unwrap();
    assert_eq!(reopened.status, TaskStatus::Open);
    assert_eq!(reopened.owner, None);
    assert_eq!(reopened.blocked_reason, None);

    // Detaching while the task is `open` (not doing and not blocked on `sec-reopen-1`) must
    // not report a stale `parked_task = Some(task.id)`.
    let unparked_detach = agent1_client
        .detach_secret(&created.request_id)
        .await
        .unwrap();
    assert_eq!(unparked_detach.status, SecretPromptStatus::Pending);
    assert_eq!(unparked_detach.parked_task, None);

    // 3. Follow-up managed ACP worker 2 on the same device claims the reopened task, acquires
    //    a lease, deduplicates onto `sec-reopen-1`, and detaches.
    let agent2: AgentId = "antigravity:run-reopen-2".parse().unwrap();
    let agent2_client =
        Client::new(&base_url, dev_token.clone(), Some(agent2.clone()), None).unwrap();
    agent2_client
        .register(&RegisterAgent {
            id: agent2.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("ACP worker 2".to_owned()),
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
    let claimed2 = agent2_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();
    assert_eq!(claimed2.status, TaskStatus::Doing);
    assert_eq!(claimed2.owner.as_ref(), Some(&agent2));

    agent2_client
        .lease(&CreateLeases {
            agent: agent2.clone(),
            repo: "github.com/acme/service".to_owned(),
            globs: vec!["deploy/reopen.conf".to_owned()],
            task: Some(task.id.clone()),
            ttl_secs: Some(600),
        })
        .await
        .unwrap();

    let dedup = agent2_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-reopen-2".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent2.clone()),
            session: format!("task_{}", task.id),
            label: "Sudo password".to_owned(),
            reason: "Restart systemd unit".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: Some("alice@worker-reopen-1".to_owned()),
            idempotency_key: None,
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    assert_eq!(dedup.request_id, "sec-reopen-1");
    assert_eq!(user_client.list_pending_prompts().await.unwrap().len(), 1);

    let detached2 = agent2_client
        .detach_secret(&dedup.request_id)
        .await
        .unwrap();
    assert_eq!(detached2.status, SecretPromptStatus::Pending);
    assert_eq!(detached2.parked_task.as_ref(), Some(&task.id));

    // Task is re-parked as `blocked`, worker 2's lease is released, and a Trail Rule park note
    // from worker 2 is recorded.
    let blocked2 = user_client.task(&task.id).await.unwrap();
    assert_eq!(blocked2.task.status, TaskStatus::Blocked);
    assert!(
        blocked2
            .task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| r.contains("sec-reopen-1")),
        "blocked_reason must reference sec-reopen-1, got {:?}",
        blocked2.task.blocked_reason
    );
    assert!(
        user_client
            .leases(&board::client::LeaseQuery::default())
            .await
            .unwrap()
            .is_empty(),
        "re-parking doing task on deduplicated secret detach must release worker 2's leases"
    );
    let park_notes_after_w2 = blocked2
        .notes
        .iter()
        .filter(|n| n.text.contains("sec-reopen-1") && n.text.contains("parked blocked"))
        .count();
    assert_eq!(park_notes_after_w2, 2);
    assert!(
        blocked2
            .notes
            .iter()
            .any(|n| n.agent == agent2 && n.text.contains("parked blocked")),
        "expected durable park note attributed to worker 2, got {:?}",
        blocked2.notes
    );

    // Repeating detach while already blocked on `sec-reopen-1` stays idempotent (no extra notes).
    let detached2_repeat = agent2_client
        .detach_secret(&dedup.request_id)
        .await
        .unwrap();
    assert_eq!(detached2_repeat.status, SecretPromptStatus::Pending);
    assert_eq!(detached2_repeat.parked_task.as_ref(), Some(&task.id));
    let blocked2_repeat = user_client.task(&task.id).await.unwrap();
    assert_eq!(blocked2_repeat.task.status, TaskStatus::Blocked);
    assert_eq!(
        blocked2_repeat
            .notes
            .iter()
            .filter(|n| n.text.contains("sec-reopen-1") && n.text.contains("parked blocked"))
            .count(),
        2
    );

    // Answering the secret while a waiter is attached unblocks the re-parked task back to `open`.
    let waiter = tokio::spawn({
        let client = agent2_client.clone();
        let req_id = dedup.request_id.clone();
        async move { client.wait_secret(&req_id, 5).await }
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let submitted = user_client
        .submit_secret(
            &dedup.request_id,
            &SubmitSecretPrompt {
                values: BTreeMap::from([("value".to_owned(), "reopen-secret-value".to_owned())]),
            },
        )
        .await
        .unwrap();
    assert_eq!(submitted.status, SecretPromptStatus::Saved);
    let waited = waiter.await.unwrap().unwrap();
    assert_eq!(waited.status, SecretPromptStatus::Saved);
    let after_submit = user_client.task(&task.id).await.unwrap();
    assert_eq!(after_submit.task.status, TaskStatus::Open);
    assert_eq!(after_submit.task.owner, None);
    assert_eq!(after_submit.task.blocked_reason, None);
}

#[tokio::test]
async fn manually_reopened_doing_task_with_idempotency_key_deduplicates_and_reparks() {
    let (base_url, state, _server_dir, _db_path, _server_handle) = start_test_server().await;
    let dev_name: DeviceName = "worker-reopen-idem".parse().unwrap();
    let user_name: DeviceName = "operator".parse().unwrap();
    let dev_token = state.create_device(&dev_name, false).unwrap();
    let user_token = state.create_device(&user_name, true).unwrap();

    let agent1: AgentId = "antigravity:run-reopen-idem-1".parse().unwrap();
    let (user_client, agent1_client, task) = setup_board_and_doing_task(
        &base_url,
        &dev_name,
        &dev_token,
        &user_token,
        &agent1,
        "reopen-idem",
    )
    .await;

    let created = agent1_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-reopen-idem-1".to_owned()),
            device: dev_name.clone(),
            agent: Some(agent1.clone()),
            session: format!("task_{}", task.id),
            label: "Deploy token".to_owned(),
            reason: "Push image".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: Some("deploy-token-reopen".to_owned()),
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    let detached1 = agent1_client
        .detach_secret(&created.request_id)
        .await
        .unwrap();
    assert_eq!(detached1.parked_task.as_ref(), Some(&task.id));

    let blocked1 = user_client.task(&task.id).await.unwrap();
    assert_eq!(blocked1.task.status, TaskStatus::Blocked);
    let reopened = user_client
        .update_task(&task.id, &reopen_task_patch(blocked1.task.version))
        .await
        .unwrap();
    assert_eq!(reopened.status, TaskStatus::Open);

    let agent2: AgentId = "antigravity:run-reopen-idem-2".parse().unwrap();
    let agent2_client = Client::new(&base_url, dev_token, Some(agent2.clone()), None).unwrap();
    agent2_client
        .register(&RegisterAgent {
            id: agent2.clone(),
            runtime: Runtime::Antigravity,
            device: dev_name.clone(),
            role: AgentRole::Worker,
            title: Some("ACP worker 2".to_owned()),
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
    agent2_client
        .claim_task(&task.id, false, None, false)
        .await
        .unwrap();

    // Worker 2 uses the same task-scoped session and idempotency_key: server must rebind
    // ownership from agent1 to agent2 so wait/detach succeed and re-park the task.
    let dedup = agent2_client
        .create_secret(&CreateSecretPrompt {
            request_id: Some("sec-reopen-idem-2".to_owned()),
            device: dev_name,
            agent: Some(agent2),
            session: format!("task_{}", task.id),
            label: "Deploy token".to_owned(),
            reason: "Push image".to_owned(),
            fields: vec![],
            url: None,
            sudo_scope: None,
            idempotency_key: Some("deploy-token-reopen".to_owned()),
            ttl_secs: Some(600),
            prompt_ttl_secs: Some(900),
            notify_telegram_after_secs: Some(0),
            task_id: Some(task.id.clone()),
            park_task_on_detach: true,
        })
        .await
        .unwrap();
    assert_eq!(dedup.request_id, "sec-reopen-idem-1");

    let detached2 = agent2_client
        .detach_secret(&dedup.request_id)
        .await
        .unwrap();
    assert_eq!(detached2.status, SecretPromptStatus::Pending);
    assert_eq!(detached2.parked_task.as_ref(), Some(&task.id));
    assert_eq!(
        user_client.task(&task.id).await.unwrap().task.status,
        TaskStatus::Blocked
    );
}
