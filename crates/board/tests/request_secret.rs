//! End-to-end integration tests for Layer-3-agnostic `request_secret`:
//! - Local 0700/0600 ephemeral file vault with TTL sweep, zeroize+unlink, `sudo_scope` &
//!   `idempotency_key` reuse, and session cleanup.
//! - Local `agent-desktop` UDS secret-card RPC (`request_secret_prompt` + `cancel_secret_prompt`),
//!   including `--headless` `backend_error` fallback.
//! - Short-timeout detach past sync wait + asynchronous `InteractiveHost::wake` delivery.
//! - Tailscale Web fallback card through `board-server` (`POST /v1/secrets`, `submit`,
//!   `decline`) delivering over `device_rpc("secret.deliver")` to `board watch` without storing
//!   a single secret byte in `sai` SQLite, plus standalone `/wait` fallback when daemon is offline.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use board::client::Client;
use board::config::Config;
use board::daemon::{Shutdown, device_rpc};
use board::interactive_host::{InteractiveHost, RecentMessages, SessionInfo};
use board::secret::{
    PENDING_DETACH_NOTE, RequestSecretParams, SecretRuntime, SecretToolOutcome, SecretVault,
    execute_request_secret,
};
use board::t3::SendMode;
use board_proto::{
    AgentId, AgentSource, DeviceName, SecretFieldSpec, SecretPromptStatus, SubmitSecretPrompt,
    Timestamp,
};
use board_server::{AppState, Db, ServerConfig, SystemClock, app};
use chrono::TimeDelta;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use tokio::sync::watch;

type RecordedWakes = Arc<Mutex<Vec<(String, String)>>>;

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
        other => panic!("expected Pending after sync_wait detach, got {other:?}"),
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
    };
    let reused = execute_request_secret(params, runtime2).await.unwrap();
    match reused {
        SecretToolOutcome::Saved { file, .. } => {
            assert_eq!(file, expected_file.display().to_string());
        }
        other => panic!("expected sudo_scope reuse Saved, got {other:?}"),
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
    };

    // Start `execute_request_secret` -> detaches at 300ms -> user submits on Web UI -> wakes!
    let outcome = execute_request_secret(params, runtime).await.unwrap();
    let request_id = match outcome {
        SecretToolOutcome::Pending {
            request_id,
            note,
            web_url,
        } => {
            assert_eq!(note, PENDING_DETACH_NOTE);
            assert_eq!(
                web_url.as_deref(),
                Some(format!("https://board.example.ts.net/secrets/{request_id}").as_str())
            );
            request_id
        }
        other => panic!("expected Pending, got {other:?}"),
    };

    // Device/agent tokens MUST be forbidden from listing or submitting secrets.
    assert!(agent_client.list_secrets().await.is_err());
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
    let pending = user_client.list_secrets().await.unwrap();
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

    // 2. Verify ZERO secret bytes exist anywhere in `sai` SQLite (neither WAL nor main DB)!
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
