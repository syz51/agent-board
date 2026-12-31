//! The device daemon's hook relay: hooks reach the server through `$BOARD_HOME/run/hook.sock`
//! with the caller's agent and the daemon's token, and call the server directly when the
//! relay is gone, of another build, or on an earlier login.

#![allow(clippy::disallowed_methods)]

mod common;

use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use board::config::Home;
use board::relay;
use board_proto::{AgentState, SnapshotKind, TouchResult};
use common::*;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const AGENT: &str = "claude:00893aaf-19fa-41d2-8238-13269b9b3ca0";
const SESSION: &str = "00893aaf-19fa-41d2-8238-13269b9b3ca0";
/// The relay's token, unlike the one hooks would send directly ([`TOKEN`]).
const DAEMON_TOKEN: &str = "daemon-device-token-9876543210";
/// Debug-only hook budgets for relay tests: prevent busy CI runners from tripping the
/// 100 ms relay probe or 1.5 s hook budget while exercising the real relay path.
const RELAY_HOOK_ENV: [(&str, &str); 4] = [
    (board::hook::SHARE_ENV, "1500"),
    (relay::PROBE_ENV, "5000"),
    ("BOARD_LOG", "board=debug"),
    ("NO_COLOR", "1"),
];
/// Hook env for tests that deliberately exercise the default 100 ms [`relay`] probe timeout
/// against a stalled relay, while keeping local steps from starving the direct fallback.
const DEFAULT_PROBE_HOOK_ENV: [(&str, &str); 3] = [
    (board::hook::SHARE_ENV, "1500"),
    ("BOARD_LOG", "board=debug"),
    ("NO_COLOR", "1"),
];

struct Env {
    _dir: tempfile::TempDir,
    stub: Stub,
    home: PathBuf,
    repo: PathBuf,
    ran: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

/// Maximum Unix domain socket path length in bytes (excluding NUL): 103 on macOS/BSD
/// (`sun_path` is 104 bytes) and 107 on Linux (`sun_path` is 108 bytes). Use the smaller
/// bound so `<dir>/board-home/run/hook.sock` always fits regardless of `$TMPDIR`.
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 103;
const TEMPDIR_PREFIX: &str = ".tmp";
const TEMPDIR_RAND_BYTES: usize = 6;

/// Chooses the parent directory for a relay test tempdir so
/// `<parent>/.tmpXXXXXX/board-home/run/hook.sock` fits within [`MAX_UNIX_SOCKET_PATH_BYTES`].
/// Uses `preferred` when it fits, and falls back to `/tmp` when `$TMPDIR` is too long.
fn relay_temp_base(preferred: &Path) -> PathBuf {
    let sample = format!("{TEMPDIR_PREFIX}{}", "X".repeat(TEMPDIR_RAND_BYTES));
    let sample_socket = preferred
        .join(sample)
        .join("board-home")
        .join("run")
        .join("hook.sock");
    if sample_socket.as_os_str().len() <= MAX_UNIX_SOCKET_PATH_BYTES {
        preferred.to_path_buf()
    } else {
        PathBuf::from("/tmp")
    }
}

fn relay_tempdir() -> tempfile::TempDir {
    let base = relay_temp_base(&std::env::temp_dir());
    tempfile::Builder::new()
        .prefix(TEMPDIR_PREFIX)
        .rand_bytes(TEMPDIR_RAND_BYTES)
        .tempdir_in(base)
        .unwrap()
}

fn env() -> Env {
    let dir = relay_tempdir();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:syz51/agent-board.git");
    stub.on(
        "POST /v1/agents",
        agent_fixture(AGENT, DEVICE, AgentState::Running),
    )
    .on(
        &format!("POST /v1/agents/{}/state", enc(AGENT)),
        agent_fixture(AGENT, DEVICE, AgentState::Running),
    )
    .on(
        "GET /v1/snapshot",
        snapshot_fixture(SnapshotKind::Delta, "<board>\nalerts: x\n</board>", 9),
    )
    .on("POST /v1/touches", TouchResult { overlaps: vec![] });
    Env {
        _dir: dir,
        stub,
        home,
        repo,
        ran: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
    }
}

/// Waits until the relay at `path` answers `GET /relay` for `server`.
async fn wait_for_relay(path: &Path, server: &str) {
    for _ in 0..200 {
        if relay::connect(path, server).await.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the relay at {} never answered /relay", path.display());
}

impl Env {
    fn home(&self) -> Home {
        Home::at(self.home.clone())
    }

    /// Starts a relay to the stub, waits for its warm-up requests and `/relay` route, then
    /// forgets the warm-up requests.
    async fn relay(&self) -> relay::Relay {
        let relay = relay::start(&self.home(), &self.stub.url, DAEMON_TOKEN.to_owned()).unwrap();
        for _ in 0..200 {
            if self.stub.requests_to("GET /healthz").len() >= 2 {
                wait_for_relay(relay.path(), &self.stub.url).await;
                self.stub.clear();
                return relay;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the relay never warmed its connections");
    }

    /// Runs a hook off the runtime's workers with CI-resilient debug probe and server-share
    /// budgets; `token` is the hook's own `BOARD_TOKEN` (empty: none).
    async fn hook(&self, event: &'static str, payload: Value, token: &str) -> String {
        self.hook_with_env(event, payload, token, &RELAY_HOOK_ENV)
            .await
    }

    /// Runs a hook off the runtime's workers with explicit extra environment variables.
    async fn hook_with_env(
        &self,
        event: &'static str,
        payload: Value,
        token: &str,
        extra: &[(&'static str, &'static str)],
    ) -> String {
        let (home, repo, token) = (self.home.clone(), self.repo.clone(), token.to_owned());
        let ran = self.ran.clone();
        let extra = extra.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut env: Vec<(&str, &str)> = Vec::with_capacity(extra.len() + 1);
            env.extend(extra);
            env.push(("BOARD_TOKEN", &token));
            let out = board(
                &home,
                &repo,
                &env,
                &["hook", event, "--runtime", "claude"],
                &payload.to_string(),
            );
            let text = stdout(&out);
            let log = stderr(&out);
            ran.lock().unwrap().push(format!(
                "{event}: {}, stdout {text:?}\n{}",
                out.status,
                log.trim_end()
            ));
            assert_eq!(out.status.code(), Some(0), "{log}");
            text
        })
        .await
        .unwrap()
    }

    /// The hooks run so far in this test, with their exit status, stdout, and debug log.
    fn ran(&self) -> String {
        self.ran.lock().unwrap().join("\n---\n")
    }

    fn prompt(&self) -> Value {
        json!({
            "session_id": SESSION,
            "cwd": self.repo,
            "hook_event_name": "UserPromptSubmit",
            "prompt": "continue",
        })
    }

    fn edit(&self) -> Value {
        json!({
            "session_id": SESSION,
            "cwd": self.repo,
            "hook_event_name": "PostToolUse",
            "tool_name": "Edit",
            "tool_input": {"file_path": self.repo.join("src/lib.rs")},
            "tool_use_id": "toolu_01",
        })
    }

    fn breaker(&self) -> Option<Value> {
        let text = std::fs::read(self.home.join("state/offline.json")).ok()?;
        serde_json::from_slice(&text).ok()
    }

    /// Bearer tokens the stub received, in order.
    fn tokens(&self) -> Vec<String> {
        self.stub
            .requests()
            .into_iter()
            .map(|r| r.auth.unwrap_or_default())
            .collect()
    }

    /// A private `run/` directory, as a daemon leaves it.
    fn run_dir(&self) -> PathBuf {
        let dir = self.home.join("run");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

fn http(socket: &Path) -> reqwest::Client {
    reqwest::Client::builder()
        .unix_socket(socket)
        .build()
        .unwrap()
}

fn url(path: &str) -> String {
    format!("http://relay.invalid{path}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_socket_is_private_and_replaced_and_removed_with_the_relay() {
    let e = env();
    // A directory left too open and a socket file left by a daemon that died.
    let dir = e.home.join("run");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    drop(std::os::unix::net::UnixListener::bind(dir.join("hook.sock")).unwrap());

    let relay = e.relay().await;
    assert_eq!(relay.path(), dir.join("hook.sock"));
    assert_eq!(mode(&dir), 0o700, "only its user may enter the directory");
    let meta = std::fs::symlink_metadata(relay.path()).unwrap();
    assert!(meta.file_type().is_socket());
    assert_eq!(mode(relay.path()), 0o600);
    assert_eq!(relay::safe_socket(&e.home()).as_deref(), Some(relay.path()));
    // The relay answers with this build and its server; a hook of another server passes.
    assert!(relay::connect(relay.path(), &e.stub.url).await.is_some());
    assert!(
        relay::connect(relay.path(), "https://other.invalid")
            .await
            .is_none()
    );

    // A directory others may enter is not trusted, nor one in a home others may write.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
    assert_eq!(relay::safe_socket(&e.home()), None);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&e.home, std::fs::Permissions::from_mode(0o777)).unwrap();
    assert_eq!(relay::safe_socket(&e.home()), None);
    std::fs::set_permissions(&e.home, std::fs::Permissions::from_mode(0o755)).unwrap();

    let path = relay.path().to_owned();
    drop(relay);
    assert!(!path.exists(), "a stopped relay removes its socket");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hooks_use_the_relay_with_their_own_agent_and_the_daemons_token() {
    let e = env();
    let _relay = e.relay().await;
    let before = e.stub.connections();

    // No token of its own: the relay holds the device's.
    // First non-SessionStart hook proactively registers before state + snapshot (3 requests).
    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert!(text.contains("alerts: x"), "{text}");
    // The agent's first PostToolUse (already registered): touches, then the heartbeat and
    // the alerts at once, then the handoff check (its tasks in doing and its handoff, at once).
    let text = e.hook("post-tool-use", e.edit(), "").await;
    assert!(text.contains("alerts: x"), "{text}");

    let requests = e.stub.requests();
    let routes: Vec<String> = requests
        .iter()
        .map(|r| format!("{} {}", r.method, r.path))
        .collect();
    assert_eq!(routes.len(), 8, "{routes:?}");
    assert_eq!(routes[0], "POST /v1/agents");
    assert_eq!(e.stub.requests_to("POST /v1/agents").len(), 1);
    for r in &requests {
        assert_eq!(r.agent.as_deref(), Some(AGENT), "the caller's agent");
        assert_eq!(
            r.auth.as_deref(),
            Some(format!("Bearer {DAEMON_TOKEN}").as_str())
        );
    }
    assert_eq!(
        e.stub.requests_to("POST /v1/touches")[0].body["paths"],
        json!(["src/lib.rs"])
    );
    // The relay keeps two connections warm, enough for a heartbeat and a snapshot at once.
    assert!(
        e.stub.connections() - before <= 1,
        "{} new connections",
        e.stub.connections() - before
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_with_its_own_token_calls_the_server_directly() {
    let e = env();
    let _relay = e.relay().await;
    let text = e.hook("user-prompt-submit", e.prompt(), TOKEN).await;
    assert!(text.contains("alerts: x"), "{text}");
    assert_eq!(e.tokens(), vec![format!("Bearer {TOKEN}"); 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_forwards_only_hook_requests_for_the_named_agent() {
    let e = env();
    let relay = e.relay().await;
    let http = http(relay.path());

    // Another agent's state, a route hooks never call, and no agent at all: refused.
    let other = enc("claude:someone-else");
    let refused = [
        http.post(url(&format!("/v1/agents/{other}/state")))
            .header("x-board-agent", AGENT)
            .json(&json!({"state": "running"})),
        http.post(url("/v1/tasks/agent-board-1/claim"))
            .header("x-board-agent", AGENT)
            .json(&json!({"agent": AGENT})),
        http.get(url("/v1/snapshot?kind=alerts")),
    ];
    for req in refused {
        let resp = req.send().await.unwrap();
        assert!(resp.status().is_client_error(), "{}", resp.status());
        assert_eq!(resp.headers()[relay::RELAY_HEADER], "refused");
    }
    assert!(e.stub.requests().is_empty(), "nothing reached the server");

    // What the caller sends besides its agent and body stays behind; the server's build
    // headers come back.
    e.stub.build_stamped("0.0.1", "0123456789ab", Some("123"));
    let resp = http
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .header("authorization", "Bearer someone-elses-token")
        .header("tailscale-user-login", "user@example.com")
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let headers = resp.headers();
    assert_eq!(
        [
            board_proto::VERSION_HEADER,
            board_proto::COMMIT_HEADER,
            board_proto::BUILT_HEADER,
        ]
        .map(|name| headers[name].to_str().unwrap()),
        ["0.0.1", "0123456789ab", "123"]
    );
    let sent = &e.stub.requests()[0];
    assert_eq!(sent.agent.as_deref(), Some(AGENT));
    assert_eq!(
        sent.auth.as_deref(),
        Some(format!("Bearer {DAEMON_TOKEN}").as_str())
    );
    assert_eq!(sent.query_pairs()["kind"], "alerts");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_follows_a_new_login() {
    let e = env();
    let relay = e.relay().await;
    let http = http(relay.path());
    // `board login` rewrites the config and stores a new token (here in the token file).
    let config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(e.home.join("config.toml"), format!("{config}\n")).unwrap();
    std::fs::write(e.home.join("token"), "rotated-token\n").unwrap();
    let resp = http
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    assert_eq!(e.tokens(), vec!["Bearer rotated-token".to_owned()]);

    // A login to another server: the relay reports it, and the hook passes it by.
    let other = config.replace(&e.stub.url, "https://other.invalid");
    std::fs::write(e.home.join("config.toml"), other).unwrap();
    let status: relay::Status = http
        .get(url("/relay"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.server, "https://other.invalid");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hooks_call_the_server_directly_when_the_relay_is_gone() {
    let e = env();
    // A socket left by a daemon that died: safe to use, but it refuses connections.
    let path = e.run_dir().join("hook.sock");
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    assert!(relay::safe_socket(&e.home()).is_some());
    assert!(relay::connect(&path, &e.stub.url).await.is_none());

    let text = e.hook("user-prompt-submit", e.prompt(), TOKEN).await;
    assert!(text.contains("alerts: x"), "{text}");
    assert_eq!(
        e.tokens(),
        vec![format!("Bearer {TOKEN}"); 3],
        "called directly with the hook's own token"
    );
    assert_eq!(e.breaker(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_reports_an_unreachable_or_slow_server() {
    let e = env();
    // A slow server: the relay gives up first and says so.
    let relay = e.relay().await;
    e.stub.hang(Duration::from_secs(4));
    let resp = http(relay.path())
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 504);
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "slow");
    drop(relay);

    // A server that refuses connections: the hook judges it unreachable, as directly.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(
        e.home.join("config.toml"),
        config.replace(&e.stub.url, &dead),
    )
    .unwrap();
    let relay = relay::start(&e.home(), &dead, DAEMON_TOKEN.to_owned()).unwrap();
    wait_for_relay(relay.path(), &dead).await;
    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert_eq!(text, "", "no cached snapshot to show\n{}", e.ran());
    let breaker = e
        .breaker()
        .unwrap_or_else(|| panic!("the breaker opened\n{}", e.ran()));
    assert!(breaker["until"].is_string(), "{breaker}");
}

/// Stands in for a relay that answers its status and then dies: it drops every other
/// request unanswered.
async fn dying_relay(listener: tokio::net::UnixListener, server: String) {
    let status = serde_json::to_string(&json!({
        "version": board_proto::VERSION,
        "commit": board::COMMIT,
        "server": server,
    }))
    .unwrap();
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            continue;
        };
        let status = status.clone();
        tokio::spawn(async move {
            let mut buf = Vec::new();
            loop {
                let mut chunk = [0u8; 4096];
                let Ok(n) = stream.read(&mut chunk).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
                let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                buf.drain(..end + 4);
                if !head.starts_with("GET /relay ") {
                    // Gone mid-hook.
                    return;
                }
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{status}",
                    status.len()
                );
                if stream.write_all(answer.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relay_dying_mid_hook_trips_nothing() {
    let e = env();
    let path = e.run_dir().join("hook.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    tokio::spawn(dying_relay(listener, e.stub.url.clone()));
    wait_for_relay(&path, &e.stub.url).await;
    // A token the hook would call the server with directly, had it passed the relay by.
    std::fs::write(e.home.join("token"), format!("{TOKEN}\n")).unwrap();

    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert_eq!(text, "", "no cached snapshot to show\n{}", e.ran());
    assert!(e.stub.requests().is_empty());
    assert_eq!(
        e.breaker(),
        None,
        "a failing relay says nothing about the server"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relay_too_busy_to_accept_costs_no_hook_its_answer() {
    let e = env();
    // The relay on a runtime of its own, which the test can keep from accepting.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let relay = {
        let _on = runtime.enter();
        relay::start(&e.home(), &e.stub.url, DAEMON_TOKEN.to_owned()).unwrap()
    };
    let (stall, stalled) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let driver = std::thread::spawn(move || {
        runtime.block_on(async move {
            stalled.await.unwrap();
            // Busy: nothing on this runtime runs, so nothing is accepted.
            resumed.recv().unwrap();
            stopped.await.unwrap();
        });
    });
    wait_for_relay(relay.path(), &e.stub.url).await;
    for _ in 0..200 {
        if e.stub.requests_to("GET /healthz").len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // A token the hook calls the server with once it passes the relay by.
    std::fs::write(e.home.join("token"), format!("{TOKEN}\n")).unwrap();
    stall.send(()).unwrap();
    e.stub.clear();

    // Exercise the default 100 ms probe timeout so the hook passes the stalled relay by.
    let text = e
        .hook_with_env(
            "user-prompt-submit",
            e.prompt(),
            "",
            &DEFAULT_PROBE_HOOK_ENV,
        )
        .await;
    assert!(text.contains("alerts: x"), "{text}\n{}", e.ran());
    assert_eq!(
        e.tokens(),
        vec![format!("Bearer {TOKEN}"); 3],
        "called directly with the hook's own token"
    );
    assert_eq!(e.breaker(), None);

    // The relay then meets the probe's closed connection: counted, and still serving.
    resume.send(()).unwrap();
    let mut serving = false;
    for _ in 0..200 {
        // macOS has no credentials for a closed connection; Linux keeps them and serves it.
        if (!cfg!(target_os = "macos") || relay.early_closes() == 1)
            && relay::connect(relay.path(), &e.stub.url).await.is_some()
        {
            serving = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        serving,
        "{} early closes; the relay must count the probe's and serve again",
        relay.early_closes()
    );
    stop.send(()).unwrap();
    driver.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_passively_accounts_interactive_sessions_in_daemon_db_without_extra_roundtrips() {
    use board::local_db::{LocalDb, LocalRunRecord, LocalRunState, ResourceOrigin};

    let e = env();
    e.stub
        .on(
            "POST /v1/agents",
            agent_fixture(AGENT, DEVICE, AgentState::Running),
        )
        .on("GET /v1/runs", json!([]));
    let relay = e.relay().await;
    let http = http(relay.path());

    // 1. SessionStart (`POST /v1/agents`) passively inserts an interactive entry into daemon.db
    //    with zero extra upstream requests.
    let text = e
        .hook(
            "session-start",
            json!({
                "session_id": SESSION,
                "cwd": e.repo,
                "hook_event_name": "SessionStart",
                "source": "startup",
            }),
            "",
        )
        .await;
    assert!(text.contains("alerts: x"), "{text}\n{}", e.ran());
    let routes: Vec<String> = e
        .stub
        .requests()
        .into_iter()
        .map(|r| format!("{} {}", r.method, r.path))
        .collect();
    assert_eq!(
        routes,
        ["POST /v1/agents", "GET /v1/snapshot"],
        "zero extra round-trips on SessionStart"
    );

    let db = LocalDb::open_path(&LocalDb::path_for(&e.home())).unwrap();
    let entries = db.list_resources().unwrap();
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0].entry_id, format!("interactive:{AGENT}"));
    assert_eq!(entries[0].origin, ResourceOrigin::Interactive);
    assert_eq!(entries[0].agent_id.as_deref(), Some(AGENT));
    assert_eq!(entries[0].cost_units, 2);
    assert_eq!(db.active_units().unwrap(), 2);

    // 2. Stop (`idle`) immediately removes the interactive entry so autopilot capacity is freed.
    e.stub.clear();
    let _ = e
        .hook(
            "stop",
            json!({
                "session_id": SESSION,
                "cwd": e.repo,
                "hook_event_name": "Stop",
            }),
            "",
        )
        .await;
    assert_eq!(
        e.stub.requests().len(),
        1,
        "Stop sends only POST /v1/agents/{{id}}/state"
    );
    assert!(
        db.list_resources().unwrap().is_empty(),
        "idle session must release local resource_ledger weight"
    );
    assert_eq!(db.active_units().unwrap(), 0);

    // 3. UserPromptSubmit (`running`) re-adds the interactive entry; SessionEnd (`ended`) removes it.
    let _ = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert_eq!(db.active_units().unwrap(), 2);

    let _ = e
        .hook(
            "session-end",
            json!({
                "session_id": SESSION,
                "cwd": e.repo,
                "hook_event_name": "SessionEnd",
            }),
            "",
        )
        .await;
    assert!(db.list_resources().unwrap().is_empty());

    // 4. An agent already tracked as a managed run in `local_runs` must NOT be double-counted
    //    as an interactive entry in `resource_ledger`.
    let managed_thread = "thread-managed-99";
    let managed_agent = format!("t3:{managed_thread}");
    let now = chrono::Utc::now();
    db.upsert_local_run(&LocalRunRecord {
        run_id: "run-managed-99".to_owned(),
        task_id: Some("factory-1".parse().unwrap()),
        board: "factory".parse().unwrap(),
        kind: "worker".to_owned(),
        runner: "t3".to_owned(),
        session_id: Some(managed_thread.to_owned()),
        worktree_path: None,
        branch: Some("task/factory-1".to_owned()),
        cost_units: 2,
        pid: None,
        process_identity: None,
        state: LocalRunState::Running,
        lease_expires_at: None,
        created_at: now,
        updated_at: now,
        meta_json: None,
    })
    .unwrap();
    e.stub.on(
        &format!("POST /v1/agents/{}/state", enc(&managed_agent)),
        agent_fixture(&managed_agent, DEVICE, AgentState::Running),
    );
    let resp = http
        .post(url("/v1/agents"))
        .header("x-board-agent", &managed_agent)
        .json(&json!({
            "id": managed_agent,
            "runtime": "claude",
            "device": DEVICE,
        }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let resp = http
        .post(url(&format!("/v1/agents/{}/state", enc(&managed_agent))))
        .header("x-board-agent", &managed_agent)
        .json(&json!({ "state": "running" }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    assert!(
        db.list_resources().unwrap().is_empty(),
        "managed local_runs agent must not be added as an interactive resource_ledger entry"
    );

    // 5. GET /v1/runs is allowed through hook.sock, while POST /v1/runs is refused.
    let ok = http
        .get(url("/v1/runs?origin=interactive"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    assert!(ok.status().is_success(), "{}", ok.status());
    let denied = http
        .post(url("/v1/runs"))
        .header("x-board-agent", AGENT)
        .json(&json!({ "kind": "interactive", "device": DEVICE, "runner": "t3" }))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 403);
    assert_eq!(denied.headers()[relay::RELAY_HEADER], "refused");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relayed_beat_and_fetch_registers_once_and_retries_both_on_not_found() {
    let e = env();
    let _relay = e.relay().await;
    let state_route = format!("POST /v1/agents/{}/state", enc(AGENT));

    // 1. Fresh unregistered agent: proactively registers BEFORE parallel state + snapshot
    //    (zero 404s).
    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert!(text.contains("alerts: x"), "{text}\n{}", e.ran());
    let routes: Vec<String> = e
        .stub
        .requests()
        .into_iter()
        .map(|r| format!("{} {}", r.method, r.path))
        .collect();
    assert_eq!(routes.len(), 3, "{routes:?}");
    assert_eq!(routes[0], "POST /v1/agents");
    assert_eq!(e.stub.requests_to("POST /v1/agents").len(), 1);
    assert_eq!(e.stub.requests_to(&state_route).len(), 1);
    assert_eq!(e.stub.requests_to("GET /v1/snapshot").len(), 1);

    // 2. Now that local.registered == true, simulate server state reset returning parallel
    //    404 not_found on both state and snapshot: must register once and retry both.
    e.stub.clear();
    e.stub.once_error(
        &state_route,
        404,
        "not_found",
        &format!("agent {AGENT} is not registered"),
    );
    e.stub.once_error(
        "GET /v1/snapshot",
        404,
        "not_found",
        &format!("agent {AGENT} is not registered"),
    );

    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert!(
        text.contains("alerts: x"),
        "relayed prompt should recover from parallel not_found and return snapshot: {text}\n{}",
        e.ran()
    );
    assert_eq!(
        e.stub.requests_to("POST /v1/agents").len(),
        1,
        "parallel not_found must register only once"
    );
    assert_eq!(
        e.stub.requests_to(&state_route).len(),
        2,
        "state post must retry once"
    );
    assert_eq!(
        e.stub.requests_to("GET /v1/snapshot").len(),
        2,
        "snapshot fetch must retry once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_drain_endpoint_validates_and_coordinates_with_daemon_control() {
    use board::relay::{DrainControl, DrainOutcome, DrainStatus};
    use std::sync::Arc;

    let e = env();
    let drain = Arc::new(DrainControl::new());
    let _relay = relay::start_with_drain(
        &e.home(),
        &e.stub.url,
        DAEMON_TOKEN.to_owned(),
        Arc::clone(&drain),
    )
    .unwrap();
    let http = reqwest::Client::builder()
        .unix_socket(e.run_dir().join("hook.sock"))
        .build()
        .unwrap();

    // 1. Initial GET /relay/drain reports idle state (not forwarded to server).
    let st: DrainStatus = http
        .get(url("/relay/drain"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!st.draining && !st.ready_to_restart && st.active_acp_count == 0);
    assert!(
        e.stub.requests_to("GET /relay/drain").is_empty(),
        "drain endpoint must stay local to hook.sock"
    );

    // 2. Invalid requests are rejected with 400 + x-board-relay: refused, and oversized bodies
    // are rejected with 413 + x-board-relay: refused.
    for bad in [
        r#"{"timeout_secs": -1}"#,
        r#"{"timeout_secs": 601}"#,
        r#"{"unknown_field": true}"#,
        r#"not json"#,
    ] {
        let resp = http
            .post(url("/relay/drain"))
            .header("content-type", "application/json")
            .body(bad)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "body={bad}");
        assert_eq!(resp.headers()[relay::RELAY_HEADER], "refused");
    }
    let oversized = format!(r#"{{"reason":"{}"}}"#, "a".repeat(5000));
    let resp = http
        .post(url("/relay/drain"))
        .header("content-type", "application/json")
        .body(oversized)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 413, "oversized drain body must return 413");
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "refused");

    // 3. Valid POST /relay/drain with an attached daemon wakes it immediately and waits for ack.
    drain.set_attached(true);
    let drain_bg = Arc::clone(&drain);
    let responder = tokio::spawn(async move {
        drain_bg.notify_handle().notified().await;
        let snap = drain_bg.snapshot().expect("drain cycle must be active");
        assert_eq!(snap.timeout_secs, 240);
        assert_eq!(snap.target_commit.as_deref(), Some("abcdef123456"));
        assert_eq!(snap.reason, "upgrade");
        drain_bg.record_progress(snap.epoch, true, vec!["run-acp-live".to_owned()]);
    });

    let st: DrainStatus = http
        .post(url("/relay/drain"))
        .json(&json!({
            "timeout_secs": 240,
            "target_commit": "abcdef123456",
            "reason": "upgrade",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    responder.await.unwrap();
    assert!(st.draining && st.acknowledged && !st.ready_to_restart);
    assert_eq!(st.active_acp_runs, vec!["run-acp-live".to_owned()]);
    assert_eq!(st.active_acp_count, 1);

    // 4. Once daemon finishes drain, GET /relay/drain reports `ready_to_restart: true`.
    let snap = drain.snapshot().unwrap();
    drain.finish(
        snap.epoch,
        DrainOutcome::Drained,
        vec![],
        true,
        chrono::Utc::now(),
    );
    let st: DrainStatus = http
        .get(url("/relay/drain"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(st.draining && st.acknowledged && st.ready_to_restart && st.drained && !st.timed_out);
    assert_eq!(st.active_acp_count, 0);
}

/// Stands in for a relay whose `/relay` status probe is delayed by `probe_delay` (as on a
/// busy CI runner), then forwards requests to `server` with `DAEMON_TOKEN`.
async fn slow_probe_relay(
    listener: tokio::net::UnixListener,
    server: String,
    probe_delay: Duration,
) {
    let status = serde_json::to_string(&json!({
        "version": board_proto::VERSION,
        "commit": board::COMMIT,
        "server": server,
    }))
    .unwrap();
    let upstream = reqwest::Client::new();
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            continue;
        };
        let status = status.clone();
        let server = server.clone();
        let upstream = upstream.clone();
        tokio::spawn(async move {
            let mut buf = Vec::new();
            loop {
                let mut chunk = [0u8; 4096];
                let Ok(n) = stream.read(&mut chunk).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
                let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                let content_len: usize = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let body_start = end + 4;
                while buf.len() < body_start + content_len {
                    let Ok(n) = stream.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = buf[body_start..body_start + content_len].to_vec();
                buf.drain(..body_start + content_len);
                let mut parts = head.lines().next().unwrap_or_default().split_whitespace();
                let method = parts.next().unwrap_or_default();
                let target = parts.next().unwrap_or_default();
                if method == "GET" && target == relay::STATUS_PATH {
                    tokio::time::sleep(probe_delay).await;
                    let answer = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{status}",
                        status.len()
                    );
                    if stream.write_all(answer.as_bytes()).await.is_err() {
                        return;
                    }
                    continue;
                }
                let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
                let mut req = upstream
                    .request(method, format!("{server}{target}"))
                    .bearer_auth(DAEMON_TOKEN)
                    .header("content-type", "application/json")
                    .body(body);
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':')
                        && k.eq_ignore_ascii_case(board_proto::AGENT_HEADER)
                    {
                        req = req.header(board_proto::AGENT_HEADER, v.trim());
                    }
                }
                let Ok(resp) = req.send().await else {
                    return;
                };
                let code = resp.status();
                let resp_bytes = resp.bytes().await.unwrap_or_default();
                let answer = format!(
                    "HTTP/1.1 {} {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                    code.as_u16(),
                    code.canonical_reason().unwrap_or("OK"),
                    resp_bytes.len()
                );
                if stream.write_all(answer.as_bytes()).await.is_err()
                    || stream.write_all(&resp_bytes).await.is_err()
                {
                    return;
                }
            }
        });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(
    not(debug_assertions),
    ignore = "release builds ignore the relay probe override"
)]
async fn debug_probe_override_prevents_empty_hook_output_when_relay_probe_lags() {
    let e = env();
    let path = e.run_dir().join("hook.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    // Simulate a loaded CI runner delaying `/relay` past the 100 ms production probe.
    tokio::spawn(slow_probe_relay(
        listener,
        e.stub.url.clone(),
        Duration::from_millis(180),
    ));

    let payload = json!({
        "session_id": SESSION,
        "cwd": e.repo,
        "hook_event_name": "SessionStart",
        "source": "startup",
    });

    // Without the debug probe override (and with no direct token), the 100 ms probe times
    // out and the fail-open hook exits 0 with empty stdout — reproducing the CI flake.
    let empty = e
        .hook_with_env(
            "session-start",
            payload.clone(),
            "",
            &DEFAULT_PROBE_HOOK_ENV,
        )
        .await;
    assert_eq!(
        empty,
        "",
        "default 100 ms probe must time out against a 180 ms relay\n{}",
        e.ran()
    );
    assert!(
        e.stub.requests().is_empty(),
        "timed-out probe must not reach the server without a token"
    );

    // With BOARD_RELAY_PROBE_MS set (as `Env::hook` does in relay tests), the hook waits
    // past the transient lag and completes SessionStart through the relay.
    let text = e.hook("session-start", payload, "").await;
    assert!(text.contains("alerts: x"), "{text}\n{}", e.ran());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_absorbs_transient_502_on_snapshot_without_tripping_breaker() {
    let e = env();
    e.stub
        .once_error("GET /v1/snapshot", 502, "internal", "bad gateway");
    let _relay = e.relay().await;
    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert!(
        text.contains("alerts: x"),
        "expected transient 502 on GET /v1/snapshot to retry cleanly: {text}\n{}",
        e.ran()
    );
    assert_eq!(
        e.breaker(),
        None,
        "recovered transient 502 must not open the offline breaker"
    );
    let snap_reqs = e.stub.requests_to("GET /v1/snapshot");
    assert_eq!(
        snap_reqs.len(),
        2,
        "relay should retry GET /v1/snapshot once after transient 502"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_absorbs_transient_early_eof_without_tripping_breaker() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Local TCP proxy that passes `/healthz` warm-up requests straight through and drops
    // ONLY the first `/v1/snapshot` request before forwarding, deterministically exercising
    // the relay's transient EOF retry without racing `keep_warm`.
    let e = env();
    let target: std::net::SocketAddr = e.stub.url.strip_prefix("http://").unwrap().parse().unwrap();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let snapshot_attempts = std::sync::Arc::new(AtomicUsize::new(0));
    let snapshot_bg = std::sync::Arc::clone(&snapshot_attempts);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = proxy.accept().await else {
                break;
            };
            let snapshot_bg = std::sync::Arc::clone(&snapshot_bg);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let Ok(n) = inbound.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let head = String::from_utf8_lossy(&buf[..n]);
                if head.starts_with("GET /healthz") {
                    // Reply with `Connection: close` so `keep_warm` does not leave a live
                    // keep-alive tunnel that bypasses our `/v1/snapshot` inspection below.
                    let _ = inbound
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: 2\r\n\r\n{}",
                        )
                        .await;
                    return;
                }
                if head.starts_with("GET /v1/snapshot")
                    && snapshot_bg.fetch_add(1, Ordering::SeqCst) == 0
                {
                    // Close immediately before sending any response (simulates transient EOF/reset).
                    drop(inbound);
                    return;
                }
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                    if outbound.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });

    let config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(
        e.home.join("config.toml"),
        config.replace(&e.stub.url, &proxy_url),
    )
    .unwrap();
    let relay = relay::start(&e.home(), &proxy_url, DAEMON_TOKEN.to_owned()).unwrap();
    wait_for_relay(relay.path(), &proxy_url).await;

    let http = http(relay.path());
    let resp = http
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        snapshot_attempts.load(Ordering::SeqCst),
        2,
        "relay should retry GET /v1/snapshot once after transient EOF"
    );
    proxy_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_does_not_retry_blackholed_connect_timeout() {
    // A listener that accepts TCP but never answers TLS causes `UPSTREAM_CONNECT` (500ms) to
    // time out (`is_connect() && is_timeout()`). The relay must return `unreachable` after
    // ONE connect budget without retrying, so hooks with a 500ms-900ms server share still
    // classify it as `unreachable` rather than `slow`.
    let e = env();
    let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let blackhole_url = format!("https://{}", blackhole.local_addr().unwrap());
    let config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(
        e.home.join("config.toml"),
        config.replace(&e.stub.url, &blackhole_url),
    )
    .unwrap();
    let relay = relay::start(&e.home(), &blackhole_url, DAEMON_TOKEN.to_owned()).unwrap();
    wait_for_relay(relay.path(), &blackhole_url).await;

    let started = std::time::Instant::now();
    let resp = http(relay.path())
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(resp.status(), 502);
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "unreachable");
    assert!(
        elapsed < Duration::from_millis(900),
        "blackholed connect timeout must not double-wait via retry; took {elapsed:?}"
    );
    drop(blackhole);
}

#[test]
fn relay_temp_base_falls_back_to_tmp_when_socket_would_exceed_sun_len() {
    let short = Path::new("/tmp/short");
    assert_eq!(relay_temp_base(short), short);

    // `/.tmpXXXXXX/board-home/run/hook.sock` is 36 bytes, so a 67-byte base yields a
    // 103-byte socket path (max valid on macOS) and a 68-byte base yields 104 bytes.
    let fits_exact = PathBuf::from(format!("/tmp/{}", "a".repeat(62)));
    assert_eq!(fits_exact.as_os_str().len(), 67);
    assert_eq!(relay_temp_base(&fits_exact), fits_exact);
    let fits_trailing_slash = PathBuf::from(format!("/tmp/{}/", "a".repeat(62)));
    assert_eq!(relay_temp_base(&fits_trailing_slash), fits_trailing_slash);

    let too_long_by_one = PathBuf::from(format!("/tmp/{}", "a".repeat(63)));
    assert_eq!(too_long_by_one.as_os_str().len(), 68);
    assert_eq!(relay_temp_base(&too_long_by_one), Path::new("/tmp"));

    let long_tmpdir = Path::new(
        "/tmp/a-very-long-temp-directory-path-exceeding-seventy-five-characters-for-testing",
    );
    assert_eq!(relay_temp_base(long_tmpdir), Path::new("/tmp"));

    // Verify `relay_tempdir()` actually produces a bindable socket path and cleans up on drop.
    let dir = relay_tempdir();
    let root = dir.path().to_path_buf();
    let run_dir = root.join("board-home").join("run");
    std::fs::create_dir_all(&run_dir).unwrap();
    let sock = run_dir.join("hook.sock");
    assert!(
        sock.as_os_str().len() <= MAX_UNIX_SOCKET_PATH_BYTES,
        "socket path {} ({} bytes) exceeds {MAX_UNIX_SOCKET_PATH_BYTES}",
        sock.display(),
        sock.as_os_str().len()
    );
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    drop(listener);
    drop(dir);
    assert!(!root.exists(), "relay tempdir must be removed on drop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_does_not_retry_post_after_mid_request_error() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let e = env();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let touch_attempts = std::sync::Arc::new(AtomicUsize::new(0));
    let note_attempts = std::sync::Arc::new(AtomicUsize::new(0));
    let touch_bg = std::sync::Arc::clone(&touch_attempts);
    let note_bg = std::sync::Arc::clone(&note_attempts);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = proxy.accept().await else {
                break;
            };
            let touch_bg = std::sync::Arc::clone(&touch_bg);
            let note_bg = std::sync::Arc::clone(&note_bg);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let Ok(n) = inbound.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let head = String::from_utf8_lossy(&buf[..n]);
                if head.starts_with("GET /healthz") {
                    let _ = inbound
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: 2\r\n\r\n{}",
                        )
                        .await;
                    return;
                }
                if head.starts_with("POST /v1/touches") {
                    touch_bg.fetch_add(1, Ordering::SeqCst);
                    // Drop the connection after receiving the POST (simulating a mid-request
                    // disconnect where the server may already have applied the write).
                    drop(inbound);
                    return;
                }
                if head.starts_with("POST /v1/tasks/agent-board-1/notes") {
                    note_bg.fetch_add(1, Ordering::SeqCst);
                    drop(inbound);
                }
            });
        }
    });

    let config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(
        e.home.join("config.toml"),
        config.replace(&e.stub.url, &proxy_url),
    )
    .unwrap();
    let relay = relay::start(&e.home(), &proxy_url, DAEMON_TOKEN.to_owned()).unwrap();
    wait_for_relay(relay.path(), &proxy_url).await;

    let http = http(relay.path());
    let resp = http
        .post(url("/v1/touches"))
        .header("x-board-agent", AGENT)
        .json(&json!({"agent": AGENT, "repo": "github.com/syz51/agent-board", "paths": ["src/lib.rs"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502);
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "unreachable");
    assert_eq!(
        touch_attempts.load(Ordering::SeqCst),
        1,
        "relay must not resend POST /v1/touches after a mid-request disconnect"
    );

    let resp = http
        .post(url("/v1/tasks/agent-board-1/notes"))
        .header("x-board-agent", AGENT)
        .json(&json!({"agent": AGENT, "kind": "note", "text": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502);
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "unreachable");
    assert_eq!(
        note_attempts.load(Ordering::SeqCst),
        1,
        "relay must not resend POST /v1/tasks/{{id}}/notes after a mid-request disconnect"
    );
    proxy_task.abort();
}

/// Stands in for a relay that answers `GET /relay` cleanly and refuses every `/v1/*`
/// request with `403` + `x-board-relay: refused`.
async fn refusing_relay(
    listener: tokio::net::UnixListener,
    server: String,
    refusals: std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::Ordering;

    let status = serde_json::to_string(&json!({
        "version": board_proto::VERSION,
        "commit": board::COMMIT,
        "server": server,
    }))
    .unwrap();
    let refused_body = "the hook relay forwards only the requests hooks make for their own agent; call the server directly";
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            continue;
        };
        let status = status.clone();
        let refusals = std::sync::Arc::clone(&refusals);
        tokio::spawn(async move {
            let mut buf = Vec::new();
            loop {
                let mut chunk = [0u8; 4096];
                let Ok(n) = stream.read(&mut chunk).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
                let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                let content_len: usize = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let body_start = end + 4;
                while buf.len() < body_start + content_len {
                    let Ok(n) = stream.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                buf.drain(..body_start + content_len);
                let answer = if head.starts_with("GET /relay ") {
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{status}",
                        status.len()
                    )
                } else {
                    refusals.fetch_add(1, Ordering::SeqCst);
                    format!(
                        "HTTP/1.1 403 Forbidden\r\n{}: refused\r\ncontent-type: text/plain\r\ncontent-length: {}\r\n\r\n{refused_body}",
                        relay::RELAY_HEADER,
                        refused_body.len()
                    )
                };
                if stream.write_all(answer.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_the_relay_refuses_falls_back_directly_or_leaves_a_trail_record() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let e = env();
    let path = e.run_dir().join("hook.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let refusals = std::sync::Arc::new(AtomicUsize::new(0));
    let relay_task = tokio::spawn(refusing_relay(
        listener,
        e.stub.url.clone(),
        std::sync::Arc::clone(&refusals),
    ));
    wait_for_relay(&path, &e.stub.url).await;

    // 1. With a device token file on disk, the hook falls back directly to the server when
    //    the relay refuses a request and delivers the answer cleanly.
    let token_path = e.home.join("token");
    std::fs::write(&token_path, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert!(
        text.contains("alerts: x"),
        "hook must fall back directly on relay refusal: {text}\n{}",
        e.ran()
    );
    assert!(
        refusals.load(Ordering::SeqCst) >= 1,
        "hook must have tried the relay first"
    );
    assert_eq!(
        e.tokens(),
        vec![format!("Bearer {TOKEN}"); 3],
        "fallback requests must reach the server directly with the device token"
    );
    assert_eq!(e.breaker(), None);
    let trail_path = e.home.join("state/relay-refusals.jsonl");
    assert!(
        !trail_path.exists(),
        "no drop record needed when direct fallback succeeded"
    );

    // 2. Without a device token for direct fallback, the hook leaves a durable Trail Rule
    //    record in `$BOARD_HOME/state/relay-refusals.jsonl` without tripping the breaker.
    std::fs::remove_file(&token_path).unwrap();
    e.stub.clear();
    let before_refusals = refusals.load(Ordering::SeqCst);
    let text = e.hook("user-prompt-submit", e.prompt(), "").await;
    assert_eq!(text, "", "{}", e.ran());
    assert!(
        refusals.load(Ordering::SeqCst) > before_refusals,
        "second hook must also hit the refusing relay"
    );
    assert!(e.stub.requests().is_empty());
    assert_eq!(e.breaker(), None);
    let lines: Vec<Value> = std::fs::read_to_string(&trail_path)
        .unwrap_or_else(|err| panic!("missing {}: {err}\n{}", trail_path.display(), e.ran()))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 1, "{lines:?}");
    let rec = &lines[0];
    assert_eq!(rec["kind"], "hook_relay_refused");
    assert_eq!(rec["event"], "UserPromptSubmit");
    assert_eq!(rec["agent"], AGENT);
    assert!(rec["at"].is_string(), "{rec}");
    assert!(
        rec["fallback_error"]
            .as_str()
            .unwrap()
            .contains("no device token"),
        "{rec}"
    );
    assert_eq!(rec["input"]["prompt"], "continue");

    relay_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relays_503_refusal_text_matches_its_per_request_reload_behaviour() {
    let e = env();
    let relay = e.relay().await;
    let http = http(relay.path());

    // Break `config.toml` so `Login::load` fails on the next request.
    let original_config = std::fs::read_to_string(e.home.join("config.toml")).unwrap();
    std::fs::write(e.home.join("config.toml"), "not = [valid toml").unwrap();

    let resp = http.get(url("/relay")).send().await.unwrap();
    assert_eq!(resp.status(), 503);
    assert_eq!(resp.headers()[relay::RELAY_HEADER], "refused");
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains("until board watch is restarted"),
        "503 refusal text must not claim board watch needs a restart: {body:?}"
    );
    assert!(
        body.contains("until the login can be loaded again"),
        "503 refusal text should match per-request reload behaviour: {body:?}"
    );

    // Fix `config.toml` (changing length so coarse-mtime filesystems also detect the edit)
    // and supply a token file WITHOUT restarting the relay: the very next `GET /relay`
    // reloads the login and answers 200, and forwarded requests use the reloaded token.
    let token_path = e.home.join("token");
    std::fs::write(&token_path, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(e.home.join("config.toml"), format!("{original_config}\n")).unwrap();

    let resp = http.get(url("/relay")).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let status: relay::Status = resp.json().await.unwrap();
    assert_eq!(status.server, e.stub.url);

    let resp = http
        .get(url("/v1/snapshot?kind=alerts"))
        .header("x-board-agent", AGENT)
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    assert_eq!(e.tokens(), vec![format!("Bearer {TOKEN}")]);
}
