//! Integration tests for Antigravity ACP / shell identity resolution across `board` CLI,
//! `board mcp` over stdio, and `AcpRunner` child -> `board mcp` grandchild propagation.

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use board_proto::{Handoff, Note, NoteKind, TaskStatus};
use common::*;
use serde_json::{Value, json};

struct Mcp {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
}

impl Mcp {
    fn spawn(home: &Path, cwd: &Path, extra_env: &[(&str, &str)]) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_board"));
        command
            .arg("mcp")
            .current_dir(cwd)
            .env("BOARD_HOME", home)
            .env("BOARD_TOKEN", TOKEN)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("T3CODE_THREAD_ID")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (k, v) in extra_env {
            command.env(k, v);
        }
        let mut child = command.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            lines,
        }
    }

    fn send(&mut self, message: Value) {
        writeln!(self.stdin, "{message}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn request(&mut self, id: i64, method: &str, params: Value) -> Value {
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        loop {
            let line = self
                .lines
                .recv_timeout(Duration::from_secs(20))
                .expect("an answer from the MCP server");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["id"] == id {
                assert!(message.get("error").is_none(), "{message}");
                return message["result"].clone();
            }
        }
    }

    fn init(&mut self) {
        self.request(
            1,
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "antigravity-test", "version": "1.0"}
            }),
        );
        self.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    }

    fn call(&mut self, id: i64, name: &str, arguments: Value) -> Value {
        self.request(
            id,
            "tools/call",
            json!({"name": name, "arguments": arguments}),
        )
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn text(result: &Value) -> &str {
    assert_ne!(
        result.get("isError"),
        Some(&Value::Bool(true)),
        "expected tool success, got: {result}"
    );
    result["content"][0]["text"].as_str().unwrap()
}

fn stub_mutating_routes(stub: &Stub, agent_id: &str) {
    // Unknown before first call, so `ensure_registered` registers with Runtime::Antigravity.
    stub.on_error(
        &format!("GET /v1/agents/{}", enc(agent_id)),
        404,
        "not_found",
        "agent not found",
        "register first",
    );
    stub.on(
        "POST /v1/agents",
        agent_fixture(agent_id, DEVICE, board_proto::AgentState::Running),
    );
    stub.on("GET /v1/boards", [board_fixture("factory", &[])]);
    stub.on("GET /v1/boards/factory", board_fixture("factory", &[]));
    stub.on(
        "GET /v1/agents",
        [agent_fixture(
            agent_id,
            DEVICE,
            board_proto::AgentState::Running,
        )],
    );

    let mut claimed = task_fixture("factory-12", "Fix Antigravity MCP identity");
    claimed.status = TaskStatus::Doing;
    claimed.owner = Some(agent_id.parse().unwrap());
    stub.on("POST /v1/tasks/factory-12/claim", &claimed);

    let mut updated = claimed.clone();
    updated.status = TaskStatus::Review;
    updated.version = 2;
    stub.on(
        "GET /v1/tasks/factory-12",
        board_proto::TaskDetail {
            task: claimed.clone(),
            notes: vec![],
            evidence: vec![],
            blocks: vec![],
            children: vec![],
            child_tasks: vec![],
            asks: vec![],
            history: vec![],
            handles: Default::default(),
        },
    );
    stub.on("PATCH /v1/tasks/factory-12", &updated);
    stub.on(
        "POST /v1/tasks/factory-12/notes",
        Note {
            id: 7,
            task: "factory-12".parse().unwrap(),
            agent: agent_id.parse().unwrap(),
            kind: NoteKind::Note,
            text: "PR ready".into(),
            at: at(),
        },
    );
    stub.on_error(
        &format!("GET /v1/agents/{}/handoff", enc(agent_id)),
        404,
        "not_found",
        "no handoff",
        "put handoff",
    );
    stub.on(
        &format!("PUT /v1/agents/{}/handoff", enc(agent_id)),
        Handoff {
            agent: agent_id.parse().unwrap(),
            now: "fixing identity".into(),
            next: "open PR".into(),
            blockers: String::new(),
            version: 1,
            updated_at: at(),
            last_change_at: Some(at()),
        },
    );

    stub.on(
        "POST /v1/feedback/board-feedback-1240/resolve",
        task_fixture("board-feedback-1240", "MCP lacks agent id"),
    );
}

#[test]
fn mcp_resolves_board_agent_env_and_mutates_without_explicit_agent() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let agent_id = "antigravity:run-acp-1";
    stub_mutating_routes(&stub, agent_id);
    let home = home_for(dir.path(), &stub.url);
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    // Mirrors dispatcher-launched Antigravity ACP: `board mcp` inherits `BOARD_AGENT` from
    // `AcpRunner`, with NO `ANTIGRAVITY_CONVERSATION_ID` and NO `--agent`.
    let mut mcp = Mcp::spawn(&home, &cwd, &[("BOARD_AGENT", agent_id)]);
    mcp.init();

    let status = mcp.call(2, "board_status", json!({"board": "factory"}));
    let status_text = text(&status);
    assert!(
        status_text.contains(&format!("you: {agent_id}")),
        "board_status must report pre-assigned antigravity id: {status_text}"
    );
    assert!(
        !status_text.contains("no agent id"),
        "board_status must not report device-only: {status_text}"
    );

    // Every mutating tool succeeds without an explicit `agent` parameter.
    text(&mcp.call(3, "task_claim", json!({"id": "factory-12"})));
    text(&mcp.call(
        4,
        "task_update",
        json!({"id": "factory-12", "status": "review"}),
    ));
    text(&mcp.call(
        5,
        "task_note",
        json!({"id": "factory-12", "text": "PR ready"}),
    ));
    text(&mcp.call(
        6,
        "handoff_set",
        json!({"now": "fixing identity", "next": "open PR"}),
    ));
    text(&mcp.call(
        7,
        "feedback_resolve",
        json!({
            "id": "board-feedback-1240",
            "kind": "fixed",
            "task": "factory-12",
            "reason": "resolved",
        }),
    ));

    let reg = stub.requests_to("POST /v1/agents");
    assert_eq!(reg.len(), 1, "agent registered once on first call");
    assert_eq!(reg[0].body["id"], agent_id);
    assert_eq!(reg[0].body["runtime"], "antigravity");
    assert_eq!(reg[0].agent.as_deref(), Some(agent_id));

    for route in [
        "POST /v1/tasks/factory-12/claim",
        "PATCH /v1/tasks/factory-12",
        "POST /v1/tasks/factory-12/notes",
        &format!("PUT /v1/agents/{}/handoff", enc(agent_id)),
        "POST /v1/feedback/board-feedback-1240/resolve",
    ] {
        let reqs = stub.requests_to(route);
        assert_eq!(reqs.len(), 1, "expected 1 request to {route}");
        assert_eq!(
            reqs[0].agent.as_deref(),
            Some(agent_id),
            "{route} must carry X-Board-Agent"
        );
    }
}

#[test]
fn cli_and_mcp_resolve_antigravity_conversation_id_and_keep_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let standalone_id = "antigravity:conv-shell-1";
    let preassigned_id = "antigravity:run-acp-2";
    let t3_id = "t3:thread-1";

    for id in [standalone_id, preassigned_id, t3_id] {
        stub.on(
            &format!("GET /v1/agents/{}", enc(id)),
            agent_fixture(id, DEVICE, board_proto::AgentState::Running),
        );
    }
    stub.on("GET /v1/boards", [board_fixture("factory", &[])]);
    stub.on("GET /v1/boards/factory", board_fixture("factory", &[]));
    stub.on("GET /v1/agents", Vec::<board_proto::Agent>::new());
    let mut claimed = task_fixture("factory-12", "Shell task");
    claimed.status = TaskStatus::Doing;
    claimed.owner = Some(standalone_id.parse().unwrap());
    stub.on("POST /v1/tasks/factory-12/claim", &claimed);

    let home = home_for(dir.path(), &stub.url);
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    // 1. Standalone Antigravity shell: ANTIGRAVITY_CONVERSATION_ID resolves antigravity:<id>.
    let out = board(
        &home,
        &cwd,
        &[("ANTIGRAVITY_CONVERSATION_ID", "conv-shell-1")],
        &["status", "--board", "factory"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        stdout(&out).contains(&format!("you: {standalone_id}")),
        "{}",
        stdout(&out)
    );
    let out = board(
        &home,
        &cwd,
        &[("ANTIGRAVITY_CONVERSATION_ID", "conv-shell-1")],
        &["claim", "factory-12"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/tasks/factory-12/claim")[0]
            .agent
            .as_deref(),
        Some(standalone_id)
    );

    // 2. Dispatched ACP shell: BOARD_AGENT wins over ANTIGRAVITY_CONVERSATION_ID so shell CLI
    //    and `board mcp` share one registered identity.
    let out = board(
        &home,
        &cwd,
        &[
            ("BOARD_AGENT", preassigned_id),
            ("ANTIGRAVITY_CONVERSATION_ID", "conv-acp-uuid"),
        ],
        &["status", "--board", "factory"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        stdout(&out).contains(&format!("you: {preassigned_id}")),
        "{}",
        stdout(&out)
    );

    // 3. T3 thread hosting Antigravity: T3CODE_THREAD_ID wins over both.
    let out = board(
        &home,
        &cwd,
        &[
            ("T3CODE_THREAD_ID", "thread-1"),
            ("BOARD_AGENT", preassigned_id),
            ("ANTIGRAVITY_CONVERSATION_ID", "conv-shell-1"),
        ],
        &["status", "--board", "factory"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        stdout(&out).contains(&format!("you: {t3_id}")),
        "{}",
        stdout(&out)
    );

    // 4. Standalone MCP with ANTIGRAVITY_CONVERSATION_ID also resolves automatically.
    let mut mcp = Mcp::spawn(
        &home,
        &cwd,
        &[("ANTIGRAVITY_CONVERSATION_ID", "conv-shell-1")],
    );
    mcp.init();
    let status = mcp.call(2, "board_status", json!({"board": "factory"}));
    assert!(
        text(&status).contains(&format!("you: {standalone_id}")),
        "{}",
        text(&status)
    );

    // 5. Missing agent id error text mentions Antigravity.
    let out = board(&home, &cwd, &[], &["claim", "factory-12"], "");
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("no agent id") && err.contains("Antigravity"),
        "{err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn acp_runner_propagates_board_agent_to_board_mcp_grandchild_and_scrubs_ambient_env() {
    use board::acp_runner::AcpRunner;
    use board::config::{AcpRunnerConfig, Home};
    use board::local_db::LocalDb;
    use board::runner::{RunSpec, Runner as _};

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let agent_id = "antigravity:run-acp-e2e";
    stub_mutating_routes(&stub, agent_id);
    let home_path = home_for(dir.path(), &stub.url);
    let home = Home::at(home_path.clone());
    let db = LocalDb::open_for_home(&home).unwrap();
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();

    // Mock ACP agent that spawns the real `board mcp` binary without `--agent` or
    // `ANTIGRAVITY_CONVERSATION_ID` (matching Antigravity ACP's startup MCP spawn) and runs
    // `board_status` + `task_claim` over stdio.
    let board_bin = env!("CARGO_BIN_EXE_board");
    let mcp_out = dir.path().join("mcp-out.jsonl");
    let env_check = dir.path().join("env-check.txt");
    let script_path = dir.path().join("mock-acp-mcp.sh");
    let script = format!(
        r#"#!/bin/sh
printf 'T3=%s|AG=%s|BA=%s' "${{T3CODE_THREAD_ID:-}}" "${{ANTIGRAVITY_CONVERSATION_ID:-}}" "${{BOARD_AGENT:-}}" > "{env_check}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"acp-conv-99"}}}}'
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      {{
        printf '%s\n' '{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2024-11-05","capabilities":{{}},"clientInfo":{{"name":"acp","version":"1"}}}}}}'
        printf '%s\n' '{{"jsonrpc":"2.0","method":"notifications/initialized"}}'
        printf '%s\n' '{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"board_status","arguments":{{"board":"factory"}}}}}}'
        printf '%s\n' '{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"task_claim","arguments":{{"id":"factory-12"}}}}}}'
        printf '%s\n' '{{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{{"name":"feedback_resolve","arguments":{{"id":"board-feedback-1240","kind":"fixed","task":"factory-12","reason":"resolved"}}}}}}'
      }} | "{board_bin}" mcp > "{mcp_out}" 2>/dev/null
      printf '%s\n' "{{\"jsonrpc\":\"2.0\",\"id\":${{id}},\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
  esac
done
"#,
        env_check = env_check.display(),
        board_bin = board_bin,
        mcp_out = mcp_out.display(),
    );
    common::script::write_script(&script_path, &script);

    let mut cfg = AcpRunnerConfig {
        bin: Some(script_path),
        ..AcpRunnerConfig::default()
    };
    cfg.env.insert(
        "BOARD_HOME".to_owned(),
        home_path.to_string_lossy().into_owned(),
    );
    cfg.env.insert("BOARD_TOKEN".to_owned(), TOKEN.to_owned());
    cfg.env.insert("BOARD_KEYCHAIN".to_owned(), "0".to_owned());

    let runner = AcpRunner::new(cfg, home, db);
    let spec = RunSpec {
        run_id: "run-acp-e2e".to_owned(),
        title: "agent-board-694 e2e".to_owned(),
        prompt: "verify mcp".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([("agent_id".to_owned(), agent_id.to_owned())]),
    };

    let handle = runner.spawn(&spec, &workdir).await.unwrap();
    assert_eq!(handle.resolve_agent_id().unwrap().as_str(), agent_id);

    let timeout = Duration::from_secs(30);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let status = runner.status(&handle).await.unwrap();
        if !status.busy {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "ACP turn did not finish within {timeout:?}; last status: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(
        std::fs::read_to_string(&env_check).unwrap(),
        format!("T3=|AG=|BA={agent_id}"),
        "AcpRunner must scrub ambient T3/Antigravity env and inject BOARD_AGENT"
    );

    let mcp_lines = std::fs::read_to_string(&mcp_out).unwrap();
    assert!(
        mcp_lines.contains(&format!("you: {agent_id}")),
        "grandchild board mcp must report pre-assigned identity: {mcp_lines}"
    );
    assert!(
        !mcp_lines.contains("no agent id"),
        "grandchild board mcp must not report no agent id: {mcp_lines}"
    );
    assert_eq!(
        stub.requests_to("POST /v1/tasks/factory-12/claim")[0]
            .agent
            .as_deref(),
        Some(agent_id)
    );
    assert_eq!(
        stub.requests_to("POST /v1/feedback/board-feedback-1240/resolve")[0]
            .agent
            .as_deref(),
        Some(agent_id)
    );
}

#[cfg(unix)]
struct MockAgyHarness {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
    pid: u32,
}

#[cfg(unix)]
impl MockAgyHarness {
    /// Spawns a symlinked `/bin/sh` named `agy` that hosts a long-lived `board mcp`
    /// process alongside `board hook --runtime antigravity` invocations under the same
    /// ancestor `agy` PID.
    fn spawn(dir: &Path, home: &Path, cwd: &Path, extra_env: &[(&str, &str)]) -> Self {
        let agy_bin = dir.join("agy");
        if !agy_bin.exists() {
            std::os::unix::fs::symlink("/bin/sh", &agy_bin).unwrap();
        }
        let mcp_in = dir.join("mcp.in");
        let mcp_out = dir.join("mcp.out");
        let status = Command::new("mkfifo")
            .args([&mcp_in, &mcp_out])
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo failed");

        let board_bin = env!("CARGO_BIN_EXE_board");
        let script = format!(
            r#"
"{board_bin}" mcp < "{mcp_in}" > "{mcp_out}" 2>/dev/null &
mcp_pid=$!
exec 3>"{mcp_in}"
exec 4<"{mcp_out}"
printf 'READY %s\n' "$$"
while IFS= read -r line; do
  cmd=${{line%% *}}
  rest=${{line#* }}
  case "$cmd" in
    mcp_send)
      printf '%s\n' "$rest" >&3
      ;;
    mcp_recv)
      IFS= read -r reply <&4
      printf '%s\n' "$reply"
      ;;
    hook)
      event=${{rest%% *}}
      payload=${{rest#* }}
      printf '%s' "$payload" | "{board_bin}" hook "$event" --runtime antigravity >/dev/null 2>&1
      printf 'HOOK_OK\n'
      ;;
    quit)
      break
      ;;
  esac
done
exec 3>&-
exec 4<&-
wait "$mcp_pid" 2>/dev/null || true
"#,
            board_bin = board_bin,
            mcp_in = mcp_in.display(),
            mcp_out = mcp_out.display(),
        );

        let mut command = Command::new(&agy_bin);
        command
            .arg("-c")
            .arg(script)
            .current_dir(cwd)
            .env("BOARD_HOME", home)
            .env("BOARD_TOKEN", TOKEN)
            .env("BOARD_KEYCHAIN", "0")
            .env_remove("T3CODE_THREAD_ID")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("ANTIGRAVITY_APP_DATA_DIR")
            .env_remove("BOARD_AGENT")
            .env_remove("AGENT_BOARD_HOOKS")
            .env_remove("BOARD_MANAGED")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (k, v) in extra_env {
            command.env(k, v);
        }
        let mut child = command.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let ready = lines
            .recv_timeout(Duration::from_secs(20))
            .expect("mock agy ready");
        let pid: u32 = ready
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected ready line: {ready:?}"))
            .parse()
            .unwrap();
        Self {
            child,
            stdin,
            lines,
            pid,
        }
    }

    fn mcp_send(&mut self, message: Value) {
        writeln!(self.stdin, "mcp_send {message}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn mcp_request(&mut self, id: i64, method: &str, params: Value) -> Value {
        self.mcp_send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        loop {
            writeln!(self.stdin, "mcp_recv").unwrap();
            self.stdin.flush().unwrap();
            let line = self
                .lines
                .recv_timeout(Duration::from_secs(20))
                .expect("MCP response from mock agy");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["id"] == id {
                assert!(message.get("error").is_none(), "{message}");
                return message["result"].clone();
            }
        }
    }

    fn mcp_init(&mut self) {
        self.mcp_request(
            1,
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "agy-standalone-test", "version": "1.0"}
            }),
        );
        self.mcp_send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    }

    fn mcp_call(&mut self, id: i64, name: &str, arguments: Value) -> Value {
        self.mcp_request(
            id,
            "tools/call",
            json!({"name": name, "arguments": arguments}),
        )
    }

    fn hook(&mut self, event: &str, payload: Value) {
        writeln!(self.stdin, "hook {event} {payload}").unwrap();
        self.stdin.flush().unwrap();
        let reply = self
            .lines
            .recv_timeout(Duration::from_secs(20))
            .expect("hook completion from mock agy");
        assert_eq!(reply, "HOOK_OK");
    }
}

#[cfg(unix)]
impl Drop for MockAgyHarness {
    fn drop(&mut self) {
        let _ = writeln!(self.stdin, "quit");
        let _ = self.stdin.flush();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
#[test]
fn standalone_agy_hook_to_mcp_pid_handoff_resolves_agent_dynamically() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let conv1 = "antigravity:conv-standalone-1";
    let conv2 = "antigravity:conv-standalone-2";

    stub.on(
        "POST /v1/agents",
        agent_fixture(conv1, DEVICE, board_proto::AgentState::Running),
    );
    stub.on(
        "GET /v1/snapshot",
        json!({"kind": "full", "seq": 1, "at": at(), "text": "snapshot"}),
    );
    stub.on(
        &format!("GET /v1/agents/{}", enc(conv1)),
        agent_fixture(conv1, DEVICE, board_proto::AgentState::Running),
    );
    stub.on(
        &format!("PATCH /v1/agents/{}", enc(conv1)),
        agent_fixture(conv1, DEVICE, board_proto::AgentState::Ended),
    );
    // conv2 is not pre-known on GET so `board mcp` auto-registers it with Runtime::Antigravity.
    stub.on_error(
        &format!("GET /v1/agents/{}", enc(conv2)),
        404,
        "not_found",
        "agent not found",
        "register first",
    );
    stub.on(
        &format!("PATCH /v1/agents/{}", enc(conv2)),
        agent_fixture(conv2, DEVICE, board_proto::AgentState::Ended),
    );
    stub.on("GET /v1/boards", [board_fixture("factory", &[])]);
    stub.on("GET /v1/boards/factory", board_fixture("factory", &[]));
    stub.on(
        "POST /v1/boards/factory/join",
        board_fixture("factory", &[]),
    );
    stub.on(
        "GET /v1/agents",
        [agent_fixture(
            conv1,
            DEVICE,
            board_proto::AgentState::Running,
        )],
    );
    stub.on(
        "POST /v1/tasks/factory-12/notes",
        Note {
            id: 9,
            task: "factory-12".parse().unwrap(),
            agent: conv1.parse().unwrap(),
            kind: NoteKind::Note,
            text: "from standalone agy".into(),
            at: at(),
        },
    );

    let home_path = home_for(dir.path(), &stub.url);
    let home = board::config::Home::at(home_path.clone());
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    // Seed one stale PID mapping (>7 days old) and one fresh peer PID mapping.
    let stale_rec = board::state::AntigravityPidAgent {
        agent: "antigravity:stale".parse().unwrap(),
        at: at(),
        process: None,
    };
    let fresh_rec = board::state::AntigravityPidAgent {
        agent: "antigravity:peer-fresh".parse().unwrap(),
        at: at(),
        process: None,
    };
    board::state::save_antigravity_pid_agent(&home, 999_999, &stale_rec).unwrap();
    board::state::save_antigravity_pid_agent(&home, 888_888, &fresh_rec).unwrap();
    let stale_file = home.state_dir().join("antigravity-pids/999999.json");
    std::fs::File::options()
        .write(true)
        .open(&stale_file)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_000_000))
        .unwrap();

    // 1. Spawn `agy` which boots `board mcp` BEFORE any hook runs (no session env vars).
    let mut agy = MockAgyHarness::spawn(dir.path(), &home_path, &cwd, &[]);
    agy.mcp_init();

    // Seed a PID file for `agy.pid` with a mismatched boot_session (simulating PID reuse
    // or reboot): `board mcp` must fail closed and stay device-only.
    board::state::save_antigravity_pid_agent(
        &home,
        agy.pid,
        &board::state::AntigravityPidAgent {
            agent: "antigravity:dead-from-prior-boot".parse().unwrap(),
            at: at(),
            process: Some(board::process_identity::ProcessIdentity {
                boot_session: "other-boot-session".into(),
                start_time: "2020-01-01T00:00:00Z".into(),
                executable: Some("/usr/local/bin/agy".into()),
                argv_fingerprint: Some("stale-fp".into()),
            }),
        },
    )
    .unwrap();
    let pre_status = agy.mcp_call(2, "board_status", json!({"board": "factory"}));
    assert!(
        text(&pre_status).contains("no agent id"),
        "mismatched ProcessIdentity must fail closed to device-only: {}",
        text(&pre_status)
    );
    let pre_join = agy.mcp_call(3, "board_join", json!({"board": "factory"}));
    assert_eq!(pre_join.get("isError"), Some(&Value::Bool(true)));
    assert!(
        pre_join["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("no agent id"),
        "{pre_join}"
    );

    // 2. Standalone Antigravity SessionStart hook runs under the same `agy` PID.
    agy.hook(
        "session-start",
        json!({
            "conversationId": "conv-standalone-1",
            "workspacePath": cwd,
        }),
    );

    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, 999_999),
        None,
        "SessionStart must prune stale PID mappings"
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, 888_888),
        Some(fresh_rec),
        "SessionStart must keep fresh PID mappings"
    );
    let live_rec = board::state::load_antigravity_pid_agent(&home, agy.pid).unwrap();
    assert_eq!(live_rec.agent.as_str(), conv1);
    assert!(
        live_rec.process.is_some(),
        "SessionStart must persist kernel ProcessIdentity for ancestor agy PID"
    );

    // 3. Explicit subagent hook under the same `agy` PID must NOT overwrite the parent mapping.
    agy.hook(
        "session-start",
        json!({
            "conversationId": "conv-subagent-1",
            "agentId": "sub-1",
            "workspacePath": cwd,
        }),
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(conv1.to_owned())
    );

    // 4. The SAME already-running `board mcp` resolves `antigravity:conv-standalone-1`
    //    dynamically and succeeds on mutating tools without explicit `agent=`.
    let post_status = agy.mcp_call(4, "board_status", json!({"board": "factory"}));
    assert!(
        text(&post_status).contains(&format!("you: {conv1}")),
        "{}",
        text(&post_status)
    );
    text(&agy.mcp_call(5, "board_join", json!({"board": "factory"})));
    text(&agy.mcp_call(
        6,
        "task_note",
        json!({"id": "factory-12", "text": "from standalone agy"}),
    ));

    let joins = stub.requests_to("POST /v1/boards/factory/join");
    assert_eq!(joins.len(), 1);
    assert_eq!(joins[0].agent.as_deref(), Some(conv1));
    let notes = stub.requests_to("POST /v1/tasks/factory-12/notes");
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].agent.as_deref(), Some(conv1));

    // 5. A new top-level conversation on the same `agy` PID updates the handoff via
    //    UserPromptSubmit (PreInvocation) and `board mcp` picks it up on the next tool call.
    agy.hook(
        "user-prompt-submit",
        json!({
            "conversationId": "conv-standalone-2",
            "hookEventName": "PreInvocation",
            "workspacePath": cwd,
        }),
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(conv2.to_owned())
    );
    text(&agy.mcp_call(
        7,
        "task_note",
        json!({"id": "factory-12", "text": "second conversation"}),
    ));
    let notes = stub.requests_to("POST /v1/tasks/factory-12/notes");
    assert_eq!(notes.len(), 2);
    assert_eq!(notes[1].agent.as_deref(), Some(conv2));

    // 5b. A standalone subagent SessionStart (WITHOUT explicit agentId) arriving after
    //     conv2 runs `invoke_subagent` must NOT overwrite conv2's PID mapping, and its
    //     subsequent PostToolUse / Stop hooks must NOT register a zombie peer.
    agy.hook(
        "post-tool-use",
        json!({
            "conversationId": "conv-standalone-2",
            "workspacePath": cwd,
            "toolCall": {"id": "tc-sub", "name": "invoke_subagent", "args": {}}
        }),
    );
    agy.hook(
        "session-start",
        json!({
            "conversationId": "conv-subagent-implicit",
            "workspacePath": cwd,
        }),
    );
    agy.hook(
        "post-tool-use",
        json!({
            "conversationId": "conv-subagent-implicit",
            "workspacePath": cwd,
            "toolCall": {"id": "tc-sub-1", "name": "read_file", "args": {"Path": "README.md"}}
        }),
    );
    agy.hook(
        "stop",
        json!({
            "conversationId": "conv-subagent-implicit",
            "workspacePath": cwd,
        }),
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(conv2.to_owned()),
        "implicit standalone subagent SessionStart must not hijack parent PID mapping"
    );
    assert!(
        !stub
            .requests_to("POST /v1/agents")
            .iter()
            .any(|req| req.body["id"] == "antigravity:conv-subagent-implicit"),
        "implicit standalone subagent must not register a zombie peer on the server"
    );

    // 6. Stale SessionEnd for conv1 leaves conv2's mapping intact; SessionEnd for conv2
    //    clears the mapping and returns `board mcp` to device-only.
    agy.hook(
        "session-end",
        json!({"conversationId": "conv-standalone-1", "workspacePath": cwd}),
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(conv2.to_owned())
    );
    agy.hook(
        "session-end",
        json!({"conversationId": "conv-standalone-2", "workspacePath": cwd}),
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid),
        None
    );
    let end_status = agy.mcp_call(8, "board_status", json!({"board": "factory"}));
    assert!(
        text(&end_status).contains("no agent id"),
        "{}",
        text(&end_status)
    );

    // 7. A PID file naming a non-Antigravity source (e.g. `t3:*`) is ignored (fail closed),
    //    even if its ProcessIdentity matches.
    board::state::save_antigravity_pid_agent(
        &home,
        agy.pid,
        &board::state::AntigravityPidAgent {
            agent: "t3:spoofed-thread".parse().unwrap(),
            at: at(),
            process: live_rec.process,
        },
    )
    .unwrap();
    let spoof_status = agy.mcp_call(9, "board_status", json!({"board": "factory"}));
    assert!(
        text(&spoof_status).contains("no agent id"),
        "non-Antigravity PID mapping must be ignored: {}",
        text(&spoof_status)
    );
}

#[cfg(unix)]
#[test]
fn nested_agy_ignores_inherited_t3_and_runtime_session_envs_for_hook_and_mcp_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let nested_id = "antigravity:nested-conv-1";

    stub.on(
        "POST /v1/agents",
        agent_fixture(nested_id, DEVICE, board_proto::AgentState::Running),
    );
    stub.on(
        "GET /v1/snapshot",
        json!({"kind": "full", "seq": 1, "at": at(), "text": "snapshot"}),
    );
    stub.on(
        &format!("GET /v1/agents/{}", enc(nested_id)),
        agent_fixture(nested_id, DEVICE, board_proto::AgentState::Running),
    );
    stub.on("GET /v1/boards", [board_fixture("factory", &[])]);
    stub.on("GET /v1/boards/factory", board_fixture("factory", &[]));
    stub.on("GET /v1/agents", Vec::<board_proto::Agent>::new());
    stub.on(
        "POST /v1/boards/factory/join",
        board_fixture("factory", &[]),
    );

    let home_path = home_for(dir.path(), &stub.url);
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    // Outer `agy` (with NO `T3CODE_THREAD_ID`, only inherited `CLAUDE_CODE_SESSION_ID`
    // and `BOARD_AGENT`) launches an inner `agy` that boots `board mcp` before its
    // `SessionStart` hook runs. Before `SessionStart`, `board mcp` must fail closed to
    // device-only (never falling back to outer `BOARD_AGENT` / `CLAUDE_CODE_SESSION_ID`);
    // after `SessionStart`, `board_join` must act as `antigravity:nested-conv-1`.
    let agy_bin = dir.path().join("agy");
    std::os::unix::fs::symlink("/bin/sh", &agy_bin).unwrap();
    let board_bin = env!("CARGO_BIN_EXE_board");
    let pre_mcp_out = dir.path().join("nested-pre-mcp.jsonl");
    let mcp_out = dir.path().join("nested-mcp.jsonl");
    let inner_script = format!(
        r#"
{{
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2024-11-05","capabilities":{{}},"clientInfo":{{"name":"nested-agy","version":"1"}}}}}}'
  printf '%s\n' '{{"jsonrpc":"2.0","method":"notifications/initialized"}}'
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"board_status","arguments":{{"board":"factory"}}}}}}'
}} | "{board_bin}" mcp > "{pre_mcp_out}" 2>/dev/null
printf '{{"conversationId":"nested-conv-1","workspacePath":"{cwd}"}}' \
  | "{board_bin}" hook session-start --runtime antigravity >/dev/null 2>&1
printf '{{"conversationId":"nested-conv-1","workspacePath":"{cwd}","toolCall":{{"id":"tc-nested-sub","name":"invoke_subagent","args":{{}}}}}}' \
  | "{board_bin}" hook post-tool-use --runtime antigravity >/dev/null 2>&1
printf '{{"conversationId":"nested-sub-1","workspacePath":"{cwd}"}}' \
  | "{board_bin}" hook session-start --runtime antigravity >/dev/null 2>&1
printf '{{"conversationId":"nested-sub-1","workspacePath":"{cwd}","toolCall":{{"id":"tc-nested-sub-1","name":"read_file","args":{{"Path":"README.md"}}}}}}' \
  | "{board_bin}" hook post-tool-use --runtime antigravity >/dev/null 2>&1
printf '{{"conversationId":"nested-sub-1","workspacePath":"{cwd}"}}' \
  | "{board_bin}" hook session-end --runtime antigravity >/dev/null 2>&1
{{
  printf '%s\n' '{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2024-11-05","capabilities":{{}},"clientInfo":{{"name":"nested-agy","version":"1"}}}}}}'
  printf '%s\n' '{{"jsonrpc":"2.0","method":"notifications/initialized"}}'
  printf '%s\n' '{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"board_join","arguments":{{"board":"factory"}}}}}}'
}} | "{board_bin}" mcp > "{mcp_out}" 2>/dev/null
true
"#,
        cwd = cwd.display(),
        board_bin = board_bin,
        pre_mcp_out = pre_mcp_out.display(),
        mcp_out = mcp_out.display(),
    );
    let outer_script = format!(
        r#""{agy}" -c '{inner}'; true"#,
        agy = agy_bin.display(),
        inner = inner_script.replace('\'', r#"'\''"#),
    );

    let out = Command::new(&agy_bin)
        .arg("-c")
        .arg(outer_script)
        .current_dir(&cwd)
        .env("BOARD_HOME", &home_path)
        .env("BOARD_TOKEN", TOKEN)
        .env("BOARD_KEYCHAIN", "0")
        .env_remove("T3CODE_THREAD_ID")
        .env_remove("ORCA_AGENT_SESSION_ID")
        .env("CLAUDE_CODE_SESSION_ID", "outer-claude-sess")
        .env("BOARD_AGENT", "antigravity:outer-board-agent")
        .env_remove("OPENCODE_SESSION_ID")
        .env_remove("ANTIGRAVITY_CONVERSATION_ID")
        .env_remove("ANTIGRAVITY_APP_DATA_DIR")
        .env_remove("AGENT_BOARD_HOOKS")
        .env_remove("BOARD_MANAGED")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));

    let pre_mcp = std::fs::read_to_string(&pre_mcp_out).unwrap();
    assert!(
        pre_mcp.contains("no agent id"),
        "nested agy board mcp must fail closed before SessionStart rather than borrowing outer env: {pre_mcp}"
    );
    let joins = stub.requests_to("POST /v1/boards/factory/join");
    assert_eq!(
        joins.len(),
        1,
        "mcp output: {}",
        std::fs::read_to_string(&mcp_out).unwrap()
    );
    assert_eq!(
        joins[0].agent.as_deref(),
        Some(nested_id),
        "nested agy must use its verified PID handoff id, not inherited parent env vars"
    );
    assert!(
        !stub
            .requests_to("POST /v1/agents")
            .iter()
            .any(|req| req.body["id"] == "antigravity:nested-sub-1"),
        "implicit subagent SessionEnd in nested agy must not register a zombie peer"
    );
    assert_eq!(
        board::state::load_session(
            &board::config::Home::at(home_path),
            board_proto::Runtime::Antigravity,
            "nested-sub-1",
        ),
        None,
        "subagent SessionEnd must clean up its session cache file"
    );
}

#[cfg(unix)]
#[test]
fn standalone_antigravity_caches_transcript_provenance_without_rereading_transcript() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let primary_sess = "conv-standalone-primary-cache";
    let primary_agent = format!("antigravity:{primary_sess}");
    let primary_state_path = format!("POST /v1/agents/{}/state", enc(&primary_agent));
    let sub_sess = "conv-standalone-sub-cache";
    let sub_agent = format!("antigravity:{sub_sess}");

    stub.on(
        "POST /v1/agents",
        agent_fixture(&primary_agent, DEVICE, board_proto::AgentState::Running),
    );
    stub.on(
        &primary_state_path,
        agent_fixture(&primary_agent, DEVICE, board_proto::AgentState::Running),
    );
    stub.on(
        "GET /v1/snapshot",
        json!({"kind": "delta", "seq": 1, "at": at(), "text": ""}),
    );

    let home_path = home_for(dir.path(), &stub.url);
    let home = board::config::Home::at(home_path.clone());
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    let primary_line = json!({
        "step_index": 0,
        "source": "USER_EXPLICIT",
        "type": "USER_INPUT",
        "content": "<USER_REQUEST>standalone work</USER_REQUEST>"
    })
    .to_string();
    let subagent_line = json!({
        "step_index": 0,
        "source": "SYSTEM",
        "type": "SYSTEM_MESSAGE",
        "content": "[Message] timestamp=2030-01-01T10:00:00Z sender=parent-conv content=helper"
    })
    .to_string();

    let primary_transcript = dir.path().join("standalone-primary.jsonl");
    let sub_transcript = dir.path().join("standalone-sub.jsonl");
    std::fs::write(&primary_transcript, format!("{primary_line}\n")).unwrap();
    std::fs::write(&sub_transcript, format!("{subagent_line}\n")).unwrap();

    let mut agy = MockAgyHarness::spawn(dir.path(), &home_path, &cwd, &[]);

    // 1. Standalone primary classifies USER_INPUT once and caches Primary in SessionLocal.
    agy.hook(
        "user-prompt-submit",
        json!({
            "conversationId": primary_sess,
            "transcriptPath": primary_transcript,
            "workspacePath": cwd,
            "initialNumSteps": 1,
            "hookEventName": "PreInvocation",
        }),
    );
    assert_eq!(
        board::state::load_session(&home, board_proto::Runtime::Antigravity, primary_sess)
            .and_then(|s| s.antigravity_transcript),
        Some(board::state::AntigravityTranscriptProvenance::Primary)
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(primary_agent.clone())
    );

    // Overwrite primary transcript with a Subagent envelope: Stop must still use cached Primary
    // and report Idle to the server without re-reading transcript.jsonl.
    std::fs::write(&primary_transcript, format!("{subagent_line}\n")).unwrap();
    stub.clear();
    agy.hook(
        "stop",
        json!({
            "conversationId": primary_sess,
            "transcriptPath": primary_transcript,
            "workspacePath": cwd,
            "hookEventName": "Stop",
        }),
    );
    assert_eq!(
        stub.requests_to(&primary_state_path).len(),
        1,
        "standalone primary Stop must use cached Primary provenance"
    );

    // 2. Standalone subagent classifies SYSTEM_MESSAGE once and caches Subagent in SessionLocal.
    //    Also verify standalone SessionStart prunes stale session cache files (>7d old) even
    //    when `env_identity_applies` is false.
    let stale_sess = "conv-standalone-stale-orphan";
    board::state::save_session(
        &home,
        board_proto::Runtime::Antigravity,
        stale_sess,
        &board::state::SessionLocal {
            antigravity_transcript: Some(board::state::AntigravityTranscriptProvenance::Primary),
            ..Default::default()
        },
    )
    .unwrap();
    let stale_path = home
        .state_dir()
        .join("sessions")
        .join(format!("antigravity-{stale_sess}.json"));
    let stale_file = std::fs::File::options()
        .write(true)
        .open(&stale_path)
        .unwrap();
    stale_file
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_577_836_800))
        .unwrap();

    stub.clear();
    agy.hook(
        "session-start",
        json!({
            "conversationId": sub_sess,
            "transcriptPath": sub_transcript,
            "workspacePath": cwd,
            "hookEventName": "SessionStart",
        }),
    );
    assert_eq!(
        board::state::load_session(&home, board_proto::Runtime::Antigravity, stale_sess),
        None,
        "standalone Antigravity SessionStart must prune stale session cache files"
    );
    assert_eq!(
        board::state::load_session(&home, board_proto::Runtime::Antigravity, sub_sess)
            .and_then(|s| s.antigravity_transcript),
        Some(board::state::AntigravityTranscriptProvenance::Subagent)
    );

    // Overwrite subagent transcript with USER_INPUT: subsequent hooks must stay suppressed,
    // keep the parent's PID mapping intact, and never register a zombie peer.
    std::fs::write(&sub_transcript, format!("{primary_line}\n")).unwrap();
    agy.hook(
        "post-tool-use",
        json!({
            "conversationId": sub_sess,
            "transcriptPath": sub_transcript,
            "workspacePath": cwd,
            "toolCall": {"id": "tc-sub-cache", "name": "read_file", "args": {"Path": "README.md"}},
        }),
    );
    agy.hook(
        "user-prompt-submit",
        json!({
            "conversationId": sub_sess,
            "transcriptPath": sub_transcript,
            "workspacePath": cwd,
            "initialNumSteps": 2,
            "hookEventName": "PreInvocation",
        }),
    );
    agy.hook(
        "stop",
        json!({
            "conversationId": sub_sess,
            "transcriptPath": sub_transcript,
            "workspacePath": cwd,
            "hookEventName": "Stop",
        }),
    );
    agy.hook(
        "session-end",
        json!({
            "conversationId": sub_sess,
            "transcriptPath": sub_transcript,
            "workspacePath": cwd,
            "hookEventName": "SessionEnd",
        }),
    );
    assert!(
        !stub
            .requests_to("POST /v1/agents")
            .iter()
            .any(|req| req.body["id"] == sub_agent),
        "cached standalone subagent must not register a zombie peer"
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid)
            .map(|rec| rec.agent.as_str().to_owned()),
        Some(primary_agent),
        "cached standalone subagent must not hijack parent PID mapping"
    );
    assert_eq!(
        board::state::load_session(&home, board_proto::Runtime::Antigravity, sub_sess),
        None,
        "subagent SessionEnd must remove its cached session file"
    );

    // 3. Standalone primary SessionEnd removes both PID mapping and session cache file.
    agy.hook(
        "session-end",
        json!({
            "conversationId": primary_sess,
            "workspacePath": cwd,
            "hookEventName": "SessionEnd",
        }),
    );
    assert_eq!(
        board::state::load_session(&home, board_proto::Runtime::Antigravity, primary_sess),
        None,
        "standalone primary SessionEnd must clean up its cached session file"
    );
    assert_eq!(
        board::state::load_antigravity_pid_agent(&home, agy.pid),
        None
    );
}
