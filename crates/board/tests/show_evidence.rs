//! End-to-end CLI (`board show`) and MCP (`task_show`) tests for full vs. compact
//! evidence rendering.

#![allow(clippy::disallowed_methods)]

mod common;

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use board_proto::{EVIDENCE_VALUE_CHARS_MAX, Evidence, EvidenceKind, TaskDetail, TaskStatus};
use common::*;
use serde_json::{Value, json};

const ME: &str = "t3:thread-1";

fn evidence_task_detail(id: &str, evidence: Vec<Evidence>) -> TaskDetail {
    let mut task = task_fixture(id, &format!("Audit {id}"));
    task.status = TaskStatus::Done;
    TaskDetail {
        task,
        notes: vec![],
        evidence,
        blocks: vec![],
        children: vec![],
        child_tasks: vec![],
        asks: vec![],
        history: vec![],
        handles: Default::default(),
    }
}

fn check_evidence(value: String, exit_code: i32) -> Evidence {
    Evidence {
        kind: EvidenceKind::Check,
        value,
        exit_code: Some(exit_code),
        agent: ME.parse().unwrap(),
        at: at(),
    }
}

fn commit_evidence(value: String) -> Evidence {
    Evidence {
        kind: EvidenceKind::Commit,
        value,
        exit_code: None,
        agent: ME.parse().unwrap(),
        at: at(),
    }
}

fn setup_stub() -> (
    tempfile::TempDir,
    Stub,
    std::path::PathBuf,
    std::path::PathBuf,
    String,
    String,
    String,
) {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, board_proto::AgentState::Running),
    );
    let home = home_for(dir.path(), &stub.url);
    let cwd = dir.path().join("work");
    std::fs::create_dir_all(&cwd).unwrap();

    let cmd_500 = format!(
        "cargo test --workspace --filter audit_evidence_ {}_TAIL_500",
        "v".repeat(
            500 - "cargo test --workspace --filter audit_evidence_ ".len() - "_TAIL_500".len()
        )
    );
    assert_eq!(cmd_500.chars().count(), 500);

    let cmd_max = format!(
        "cargo test --max-cap {}_TAIL_MAX",
        "m".repeat(EVIDENCE_VALUE_CHARS_MAX - "cargo test --max-cap ".len() - "_TAIL_MAX".len())
    );
    assert_eq!(cmd_max.chars().count(), EVIDENCE_VALUE_CHARS_MAX);

    let short_sha = "0123456789abcdef0123456789abcdef01234567".to_owned();

    stub.on(
        "GET /v1/tasks/factory-1",
        evidence_task_detail(
            "factory-1",
            vec![
                check_evidence(cmd_500.clone(), 0),
                commit_evidence(short_sha.clone()),
            ],
        ),
    );
    stub.on(
        "GET /v1/tasks/factory-2",
        evidence_task_detail("factory-2", vec![check_evidence(cmd_max.clone(), 0)]),
    );

    (dir, stub, home, cwd, cmd_500, cmd_max, short_sha)
}

#[test]
fn cli_board_show_prints_full_evidence_for_one_task_and_marks_cut_in_compact_several() {
    let (_dir, _stub, home, cwd, cmd_500, cmd_max, short_sha) = setup_stub();

    // Single-id `board show <id>` prints 500-char and max-cap evidence values in full.
    let out = board(
        &home,
        &cwd,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["show", "factory-1"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains(&cmd_500),
        "500-char evidence must print whole:\n{text}"
    );
    assert!(text.contains(&short_sha), "{text}");
    assert!(!text.contains("(full: task_show"), "{text}");

    let out_max = board(
        &home,
        &cwd,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["show", "factory-2"],
        "",
    );
    assert!(out_max.status.success(), "{}", stderr(&out_max));
    let text_max = stdout(&out_max);
    assert!(
        text_max.contains(&cmd_max),
        "{EVIDENCE_VALUE_CHARS_MAX}-char evidence must print whole:\n{text_max}"
    );
    assert!(!text_max.contains("(full: task_show"), "{text_max}");

    // Compact several-id `board show <id1> <id2>` cuts >80-char evidence with `task_show <id>`.
    let batch = board(
        &home,
        &cwd,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["show", "factory-1", "factory-2"],
        "",
    );
    assert!(batch.status.success(), "{}", stderr(&batch));
    let batch_text = stdout(&batch);
    assert!(!batch_text.contains("_TAIL_500"), "{batch_text}");
    assert!(!batch_text.contains("_TAIL_MAX"), "{batch_text}");
    assert!(
        batch_text.contains("…\" (full: task_show factory-1) exit 0 "),
        "{batch_text}"
    );
    assert!(
        batch_text.contains("…\" (full: task_show factory-2) exit 0 "),
        "{batch_text}"
    );
    let commit_line = batch_text
        .lines()
        .find(|l| l.starts_with("evidence commit "))
        .expect("short commit line");
    assert!(commit_line.contains(&short_sha), "{commit_line}");
    assert!(!commit_line.contains("task_show"), "{commit_line}");

    // `--detailed` several-id prints every evidence value in full.
    let detailed = board(
        &home,
        &cwd,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["show", "factory-1", "factory-2", "--detailed"],
        "",
    );
    assert!(detailed.status.success(), "{}", stderr(&detailed));
    let detailed_text = stdout(&detailed);
    assert!(detailed_text.contains(&cmd_500), "{detailed_text}");
    assert!(detailed_text.contains(&cmd_max), "{detailed_text}");
    assert!(
        !detailed_text.contains("(full: task_show"),
        "{detailed_text}"
    );
}

struct Mcp {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
}

impl Mcp {
    fn start(home: &std::path::Path, cwd: &std::path::Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_board"))
            .arg("mcp")
            .current_dir(cwd)
            .env("BOARD_HOME", home)
            .env("BOARD_TOKEN", TOKEN)
            .env("BOARD_KEYCHAIN", "0")
            .env("T3CODE_THREAD_ID", "thread-1")
            .env_remove("ORCA_AGENT_SESSION_ID")
            .env_remove("CLAUDE_CODE_SESSION_ID")
            .env_remove("OPENCODE_SESSION_ID")
            .env_remove("ANTIGRAVITY_CONVERSATION_ID")
            .env_remove("BOARD_AGENT")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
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
        let mut mcp = Self {
            child,
            stdin,
            lines,
        };
        mcp.request(
            0,
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"},
            }),
        );
        mcp.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        mcp
    }

    fn send(&mut self, msg: Value) {
        writeln!(self.stdin, "{msg}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn request(&mut self, id: i64, method: &str, params: Value) -> Value {
        self.send(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }));
        loop {
            let line = self
                .lines
                .recv_timeout(Duration::from_secs(20))
                .expect("MCP response");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["id"] == id {
                assert!(message.get("error").is_none(), "{message}");
                return message["result"].clone();
            }
        }
    }

    fn call(&mut self, id: i64, name: &str, arguments: Value) -> String {
        let result = self.request(
            id,
            "tools/call",
            json!({ "name": name, "arguments": arguments }),
        );
        result["content"][0]["text"].as_str().unwrap().to_owned()
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn mcp_task_show_prints_full_evidence_for_one_id_and_marks_cut_in_compact_several() {
    let (_dir, _stub, home, cwd, cmd_500, cmd_max, short_sha) = setup_stub();
    let mut mcp = Mcp::start(&home, &cwd);

    // Single-id via `id` prints full evidence.
    let single = mcp.call(1, "task_show", json!({"id": "factory-1"}));
    assert!(single.contains(&cmd_500), "{single}");
    assert!(single.contains(&short_sha), "{single}");
    assert!(!single.contains("(full: task_show"), "{single}");

    // Single-id via `ids: [id]` also routes to the single-task view and prints full evidence.
    let single_via_ids = mcp.call(2, "task_show", json!({"ids": ["factory-2"]}));
    assert!(single_via_ids.contains(&cmd_max), "{single_via_ids}");
    assert!(
        !single_via_ids.contains("(full: task_show"),
        "{single_via_ids}"
    );

    // Compact several-id cuts >80-char evidence and ends each cut value with `(full: task_show <id>)`.
    let compact = mcp.call(3, "task_show", json!({"ids": ["factory-1", "factory-2"]}));
    assert!(!compact.contains("_TAIL_500"), "{compact}");
    assert!(!compact.contains("_TAIL_MAX"), "{compact}");
    assert!(
        compact.contains("…\" (full: task_show factory-1) exit 0 "),
        "{compact}"
    );
    assert!(
        compact.contains("…\" (full: task_show factory-2) exit 0 "),
        "{compact}"
    );
    let commit_line = compact
        .lines()
        .find(|l| l.starts_with("evidence commit "))
        .expect("short commit line");
    assert!(commit_line.contains(&short_sha), "{commit_line}");
    assert!(!commit_line.contains("task_show"), "{commit_line}");

    // Several-id with `detailed: true` prints every evidence value in full.
    let detailed = mcp.call(
        4,
        "task_show",
        json!({"ids": ["factory-1", "factory-2"], "detailed": true}),
    );
    assert!(detailed.contains(&cmd_500), "{detailed}");
    assert!(detailed.contains(&cmd_max), "{detailed}");
    assert!(!detailed.contains("(full: task_show"), "{detailed}");
}
