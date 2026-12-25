//! End-to-end CLI + server integration tests for non-LLM `script:<name>` identities
//! (`agent-board-997`): registration via `--agent script:<name> --register`, board
//! `feedback`/`add`/`ls`/`note`, and complete exclusion from interactive runs and
//! scheduler token/zero-token telemetry.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use board_proto::{
    AgentId, AgentState, AgentStateUpdate, CreateBoard, DeviceName, RunFilter, Timestamp,
};
use board_server::{AppState, Db, ManualClock, ServerConfig};
use common::{board, stderr, stdout};
use serde_json::Value;
use tokio::net::TcpListener;

fn t0() -> Timestamp {
    "2026-12-25T00:00:00Z".parse().unwrap()
}

fn home_for_device(dir: &std::path::Path, server: &str, device: &str) -> PathBuf {
    let home = dir.join("board-home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("config.toml"),
        format!("server = \"{server}\"\ndevice = \"{device}\"\n"),
    )
    .unwrap();
    home
}

struct RealServer {
    _dir: tempfile::TempDir,
    url: String,
    state: AppState,
    user_token: String,
    device_token: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for RealServer {
    fn drop(&mut self) {
        self.state.shutdown();
        self.handle.abort();
    }
}

impl RealServer {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let clock = Arc::new(ManualClock::new(t0()));
        let config = ServerConfig::new(db_path);
        let state = AppState::new(db, &config, clock.clone());
        let admin_dev: DeviceName = "admin-mac".parse().unwrap();
        let user_token = state.create_device(&admin_dev, true).unwrap();
        let script_dev: DeviceName = "mac-cron".parse().unwrap();
        let device_token = state.create_device(&script_dev, false).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        let app = board_server::app(state.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let srv = Self {
            _dir: dir,
            url,
            state,
            user_token,
            device_token,
            handle,
        };
        let admin_client =
            board::client::Client::new(&srv.url, srv.user_token.clone(), None, None).unwrap();
        admin_client
            .create_board(&CreateBoard {
                slug: "factory".parse().unwrap(),
                title: "Factory".into(),
                goal: String::new(),
                repos: vec!["github.com/org/dotfiles".into()],
                autopilot: false,
                home_devices: vec![],
                temporary: false,
            })
            .await
            .unwrap();
        srv
    }

    fn admin_client(&self) -> board::client::Client {
        board::client::Client::new(&self.url, self.user_token.clone(), None, None).unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_script_agent_registers_operates_and_skips_interactive_runs() {
    let srv = RealServer::start().await;
    let work = tempfile::tempdir().unwrap();
    let home = home_for_device(work.path(), &srv.url, "mac-cron");
    let cwd = work.path();
    let env = [("BOARD_TOKEN", srv.device_token.as_str())];
    let script_id = "script:config-sync";

    // 1. Unknown script agent without --register is refused with a hint naming script:<name>.
    let refused = board(
        &home,
        cwd,
        &env,
        &[
            "--agent", script_id, "feedback", "--about", "board", "drift",
        ],
        "",
    );
    assert!(!refused.status.success());
    let err = stderr(&refused);
    assert!(err.contains("does not know"), "{err}");
    assert!(err.contains("--register"), "{err}");
    assert!(err.contains("script:<name>"), "{err}");

    // 2. First call with --register registers `script:config-sync` and submits feedback.
    let fb = board(
        &home,
        cwd,
        &env,
        &[
            "--agent",
            script_id,
            "--register",
            "--json",
            "feedback",
            "--about",
            "board",
            "--activity",
            "operate",
            "config-sync detected drift",
        ],
        "",
    );
    assert!(fb.status.success(), "feedback failed: {}", stderr(&fb));
    let fb_json: Value = serde_json::from_str(&stdout(&fb)).unwrap();
    assert_eq!(fb_json["task"]["created_by"], script_id);

    // 3. Subsequent CLI calls (`add`, `ls`, `note`) work with `--agent script:config-sync`.
    let added = board(
        &home,
        cwd,
        &env,
        &[
            "--agent",
            script_id,
            "--json",
            "add",
            "Reconcile launchd plist",
            "--board",
            "factory",
            "--body",
            "Deterministic sync found a stale plist.",
            "--auto",
            "false",
        ],
        "",
    );
    assert!(added.status.success(), "add failed: {}", stderr(&added));
    let added_json: Value = serde_json::from_str(&stdout(&added)).unwrap();
    let task_id = added_json["id"].as_str().unwrap().to_owned();
    assert_eq!(added_json["created_by"], script_id);

    let listed = board(
        &home,
        cwd,
        &env,
        &["--agent", script_id, "--json", "ls", "--board", "factory"],
        "",
    );
    assert!(listed.status.success(), "ls failed: {}", stderr(&listed));
    let listed_json: Value = serde_json::from_str(&stdout(&listed)).unwrap();
    assert!(
        listed_json
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["id"] == task_id),
        "expected {task_id} in ls output: {listed_json}"
    );

    let noted = board(
        &home,
        cwd,
        &env,
        &[
            "--agent",
            script_id,
            "--json",
            "note",
            &task_id,
            "verified on hourly tick",
        ],
        "",
    );
    assert!(noted.status.success(), "note failed: {}", stderr(&noted));
    let noted_json: Value = serde_json::from_str(&stdout(&noted)).unwrap();
    assert_eq!(noted_json["agent"], script_id);

    // 4. Verify registered agent record keeps readable handle `script:config-sync`.
    let admin = srv.admin_client();
    let parsed_script_id: AgentId = script_id.parse().unwrap();
    let agent = admin.agent_info(&parsed_script_id).await.unwrap();
    assert_eq!(agent.handle, script_id);

    // 5. Transition `script:config-sync` to `ended` and revive it via another CLI note;
    //    confirm zero runs and zero run_outcomes/telemetry rows across the whole lifecycle.
    admin
        .with_agent(Some(parsed_script_id.clone()))
        .set_state(
            &parsed_script_id,
            &AgentStateUpdate {
                state: AgentState::Ended,
                paused_until: None,
                said: None,
                stop: None,
                token_usage: None,
            },
        )
        .await
        .unwrap();
    let revived = board(
        &home,
        cwd,
        &env,
        &[
            "--agent",
            script_id,
            "note",
            &task_id,
            "next cron invocation revived agent",
        ],
        "",
    );
    assert!(
        revived.status.success(),
        "revived note failed: {}",
        stderr(&revived)
    );

    let runs = admin.list_runs(&RunFilter::default()).await.unwrap();
    assert!(
        runs.is_empty(),
        "script agent must never create interactive runs: {runs:?}"
    );

    let stats = admin.scheduler_stats(7, None, None).await.unwrap();
    assert_eq!(stats.runs_total, 0, "{stats:?}");
    assert_eq!(stats.runs_with_tokens, 0, "{stats:?}");
    assert!(stats.runs_by_kind.is_empty(), "{stats:?}");
    assert!(stats.tokens_by_kind.is_empty(), "{stats:?}");
}
