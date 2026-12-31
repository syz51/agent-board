//! End-to-end shell tests for `deploy/deploy-train.sh` against stubbed `upgrade.sh`,
//! stubbed `board` CLI, a real temporary git repository, and a local HTTP `/healthz` server.

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread;

use serde_json::Value;
use tempfile::TempDir;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

struct TrainFixture {
    _dir: TempDir,
    repo: PathBuf,
    script: PathBuf,
    config: PathBuf,
    state_file: PathBuf,
    upgrade_stub: PathBuf,
    upgrade_calls: PathBuf,
    board_stub: PathBuf,
    board_calls: PathBuf,
    commits: Vec<String>,
}

impl TrainFixture {
    fn new() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();
        let repo = root.join("repo");
        fs::create_dir_all(repo.join("deploy")).expect("create deploy dir");

        let src_script = repo_root().join("deploy/deploy-train.sh");
        let script = repo.join("deploy/deploy-train.sh");
        fs::copy(&src_script, &script).expect("copy deploy-train.sh");
        set_exec(&script);

        // Initialize a real git repository with 4 sequential commits: c0, c1, c2, c3.
        run_git(&repo, &["init", "-b", "main"]);
        run_git(&repo, &["config", "user.name", "Test User"]);
        run_git(&repo, &["config", "user.email", "test@example.com"]);
        let mut commits = Vec::new();
        for i in 0..4 {
            fs::write(repo.join("file.txt"), format!("rev {i}\n")).expect("write file");
            run_git(&repo, &["add", "file.txt"]);
            run_git(&repo, &["commit", "-m", &format!("commit {i}: change {i}")]);
            let sha = run_git(&repo, &["rev-parse", "HEAD"]);
            commits.push(sha);
        }

        let config = root.join("upgrade.conf");
        fs::write(&config, "server board-server\ndevice local\n").expect("write upgrade.conf");

        let state_file = root.join("state/deploy-train.jsonl");
        let upgrade_stub = root.join("stub-upgrade.sh");
        let upgrade_calls = root.join("upgrade.calls");
        let board_stub = root.join("stub-board.sh");
        let board_calls = root.join("board.calls");

        let fixture = Self {
            _dir: dir,
            repo,
            script,
            config,
            state_file,
            upgrade_stub,
            upgrade_calls,
            board_stub,
            board_calls,
            commits,
        };
        fixture.write_board_stub("", r#"{"id":"agent-board-9999"}"#);
        fixture
    }

    fn write_upgrade_stub(&self, body: &str) {
        let full = format!(
            "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s\\n' \"$*\" >> {:?}\n{body}\n",
            self.upgrade_calls.to_string_lossy()
        );
        fs::write(&self.upgrade_stub, full).expect("write upgrade stub");
        set_exec(&self.upgrade_stub);
    }

    fn write_board_stub(&self, ls_stdout: &str, add_stdout: &str) {
        let full = format!(
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             printf '%s\\n' \"$*\" | tr '\\n' ' ' >> {calls:?}\n\
             printf '\\n' >> {calls:?}\n\
             case \"${{1:-}}\" in\n\
             ls)\n\
                 cat <<'EOF_LS'\n\
{ls_stdout}\n\
EOF_LS\n\
                 ;;\n\
             add)\n\
                 printf '%s\\n' {add_stdout:?}\n\
                 ;;\n\
             note)\n\
                 printf '%s\\n' '{{\"id\":1}}'\n\
                 ;;\n\
             *)\n\
                 echo \"unexpected board command: $*\" >&2\n\
                 exit 1\n\
                 ;;\n\
             esac\n",
            calls = self.board_calls.to_string_lossy(),
        );
        fs::write(&self.board_stub, full).expect("write board stub");
        set_exec(&self.board_stub);
    }

    fn run(&self, extra_args: &[&str]) -> Output {
        Command::new(&self.script)
            .arg("--config")
            .arg(&self.config)
            .arg("--state-file")
            .arg(&self.state_file)
            .args(extra_args)
            .env("BOARD_UPGRADE_SCRIPT", &self.upgrade_stub)
            .env("BOARD_BIN", &self.board_stub)
            .env("BOARD_AGENT", "script:deploy-train-test")
            .current_dir(&self.repo)
            .output()
            .expect("run deploy-train.sh")
    }

    fn upgrade_calls(&self) -> Vec<String> {
        read_lines(&self.upgrade_calls)
    }

    fn board_calls(&self) -> Vec<String> {
        read_lines(&self.board_calls)
    }

    fn state_records(&self) -> Vec<Value> {
        read_lines(&self.state_file)
            .into_iter()
            .map(|line| {
                serde_json::from_str::<Value>(&line)
                    .unwrap_or_else(|e| panic!("invalid JSONL line ({e}): {line}"))
            })
            .collect()
    }
}

fn set_exec(path: &Path) {
    let mut perms = fs::metadata(path).expect("metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod +x");
}

fn run_git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .expect("git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn read_lines(path: &Path) -> Vec<String> {
    match fs::read_to_string(path) {
        Ok(text) => text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(str::to_owned)
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn spawn_health_server(body: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind health listener");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    format!("http://127.0.0.1:{}/healthz", addr.port())
}

#[test]
fn dry_run_prints_batched_plan_without_applying_or_writing_state() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c3 = &f.commits[3];
    let c0_s = &c0[..12];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
echo "upgrade to {c3_s} (main, {c3})"
echo "  pending commits (3):"
echo "    {c3_s} commit 3: change 3"
echo "  server board-server: {c0_s} (running {c0_s}) -> {c3_s}"
echo "  device local: {c0_s} -> {c3_s}"
echo "plan only: nothing changed. Run again with --yes to apply."
"#
    ));

    let out = f.run(&["--dry-run", "main"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout}\nstderr={stderr}");
    assert!(
        stdout.contains("deploy-train (dry-run): would run: deploy/upgrade.sh --yes")
            && stdout.contains("--ci --skip-unreachable main (3 pending commit(s)"),
        "unexpected dry-run stdout: {stdout}"
    );
    assert_eq!(f.upgrade_calls().len(), 1, "dry-run must only run plan");
    assert!(
        !f.upgrade_calls()[0].contains("--yes"),
        "plan call must not pass --yes: {:?}",
        f.upgrade_calls()
    );
    assert!(f.board_calls().is_empty(), "dry-run must not call board");
    assert!(!f.state_file.exists(), "dry-run must not create state file");
}

#[test]
fn noop_when_fleet_already_current_skips_ci_and_deploy() {
    let f = TrainFixture::new();
    let c3 = &f.commits[3];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
echo "upgrade to {c3_s} (main, {c3})"
echo "  server board-server: {c3_s} (already there)"
echo "  device local: {c3_s} (already there; board watch already running {c3_s})"
echo "plan only: nothing changed. Run again with --yes to apply."
"#
    ));

    let out = f.run(&["main"]);
    assert!(out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("fleet already at"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert_eq!(f.upgrade_calls().len(), 1);
    assert!(f.board_calls().is_empty());
    assert!(!f.state_file.exists());

    // With --record-noop, writes a durable noop Trail Rule record.
    let out2 = f.run(&["--record-noop", "main"]);
    assert!(out2.status.success());
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "noop");
    assert_eq!(records[0]["from_sha"], c3.as_str());
    assert_eq!(records[0]["to_sha"], c3.as_str());
    assert_eq!(records[0]["pending_commits_count"], 0);
    assert_eq!(records[0]["exit_code"], 0);
}

#[test]
fn batched_deploy_covers_all_merged_commits_verifies_health_and_records_trail() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c3 = &f.commits[3];
    let c0_s = &c0[..12];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "ci: workflow run 42 succeeded for {c3_s}"
    echo "done: the server runs {c3_s}; device revisions:"
    echo "  local: {c3_s} (was {c0_s})"
else
    echo "upgrade to {c3_s} (main, {c3})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c3_s}"
    echo "  device local: {c0_s} -> {c3_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let health_url = spawn_health_server(format!(r#"{{"ok":true,"commit":"{c3_s}"}}"#));
    let out = f.run(&["--health-url", &health_url, "main"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout}\nstderr={stderr}");

    let calls = f.upgrade_calls();
    assert_eq!(calls.len(), 2, "expected plan + apply: {calls:?}");
    assert!(!calls[0].contains("--yes"));
    assert!(
        calls[1].contains("--yes")
            && calls[1].contains("--ci")
            && calls[1].contains("--skip-unreachable"),
        "unexpected apply call: {}",
        calls[1]
    );
    assert!(
        f.board_calls().is_empty(),
        "successful deploy train must use zero LLM wakeups / board calls: {:?}",
        f.board_calls()
    );

    let records = f.state_records();
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["status"], "deployed");
    assert_eq!(rec["actor"], "script:deploy-train-test");
    assert_eq!(rec["from_sha"], c0.as_str());
    assert_eq!(rec["to_sha"], c3.as_str());
    assert_eq!(rec["pending_commits_count"], 3);
    assert_eq!(rec["pending_commits"].as_array().unwrap().len(), 3);
    assert_eq!(rec["exit_code"], 0);
    assert_eq!(rec["health_ok"], true);
    assert!(rec["failure_task"].is_null());
}

#[test]
fn ci_advancing_main_updates_deployed_sha_and_commit_list_in_trail() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c3 = &f.commits[3];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "ci: workflow run 99 built newer main commit {c3_s} ({c3}); upgrading to it"
    echo "done: the server runs {c3_s}; device revisions:"
    echo "  local: {c3_s} (was {c0_s})"
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "  device local: {c0_s} -> {c2_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let out = f.run(&["main"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["to_sha"], c3.as_str());
    assert_eq!(records[0]["pending_commits_count"], 3);
}

#[test]
fn skip_unreachable_exit_3_records_hosts_without_waking_llm() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "done: the server runs {c2_s}; device revisions:"
    echo "  local: {c2_s} (was {c0_s})"
    echo "  laptop-air: left out (ssh could not connect)"
    echo "left out because ssh could not connect: laptop-air. Once they answer, run: deploy/upgrade.sh --yes {c2}"
    exit 3
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "  device laptop-air: left out (ssh could not connect)"
    echo "plan only: nothing changed. Run again with --yes to apply."
    exit 3
fi
"#
    ));

    let out = f.run(&["main"]);
    assert_eq!(out.status.code(), Some(3));
    assert!(
        f.board_calls().is_empty(),
        "exit 3 (skipped unreachable) must not wake an LLM: {:?}",
        f.board_calls()
    );
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "deployed_with_skipped");
    assert_eq!(records[0]["exit_code"], 3);
    assert_eq!(
        records[0]["skipped_hosts"],
        serde_json::json!(["laptop-air"])
    );
    assert_eq!(
        records[0]["catch_up_command"],
        format!("deploy/upgrade.sh --yes {c2}")
    );
    assert!(records[0]["failure_task"].is_null());
}

#[test]
fn min_commits_defers_and_records_trail_without_applying() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];

    f.write_upgrade_stub(&format!(
        r#"
echo "upgrade to {c2_s} (main, {c2})"
echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
echo "plan only: nothing changed. Run again with --yes to apply."
"#
    ));

    let out = f.run(&["--min-commits", "3", "main"]);
    assert!(out.status.success());
    assert_eq!(f.upgrade_calls().len(), 1, "must not apply below threshold");
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "deferred_min_commits");
    assert_eq!(records[0]["pending_commits_count"], 2);
}

#[test]
fn lock_contention_defers_with_exit_75_without_filing_failure_task() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "upgrade: could not take the upgrade lock on board-server (other@host holds /opt/agent-board/.git/agent-board-upgrade.lock)" >&2
    exit 1
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let out = f.run(&["main"]);
    assert_eq!(out.status.code(), Some(75));
    assert!(
        f.board_calls().is_empty(),
        "lock contention must not file a failure task: {:?}",
        f.board_calls()
    );
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "deferred_lock");
    assert_eq!(records[0]["exit_code"], 75);
    assert!(records[0]["failure_task"].is_null());
}

#[test]
fn deploy_failure_wakes_llm_once_and_deduplicates_repeat_failures() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "upgrade: the server upgrade stopped: docker pull failed" >&2
    exit 1
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    // First failure: no open "Deploy train failed" task -> files one p1 auto task.
    f.write_board_stub(
        r#"agent-board-8888 open p2 "Unrelated failed check""#,
        r#"{"id":"agent-board-9999"}"#,
    );
    let out1 = f.run(&["main"]);
    assert_eq!(out1.status.code(), Some(1));

    let calls1 = f.board_calls();
    assert_eq!(calls1.len(), 2, "expected ls + add: {calls1:?}");
    assert!(calls1[0].starts_with("ls --agent script:deploy-train-test --register"));
    assert!(
        calls1[1].starts_with("add Deploy train failed:")
            && calls1[1].contains("--board agent-board")
            && calls1[1].contains("--priority p1")
            && calls1[1].contains("--auto true")
            && calls1[1].contains("--requires deploy:upgrade-conf"),
        "unexpected board add call: {}",
        calls1[1]
    );

    // Second failure: open "Deploy train failed" task already exists -> appends finding note.
    f.write_board_stub(
        "agent-board-8888 open p2 \"Unrelated failed check\"\nagent-board-9999 open p1 \"Deploy train failed: old..new (deploy_failed, exit 1)\"",
        r#"{"id":"agent-board-should-not-create"}"#,
    );
    let out2 = f.run(&["main"]);
    assert_eq!(out2.status.code(), Some(1));

    let calls2 = f.board_calls();
    assert_eq!(calls2.len(), 4, "expected ls + note on repeat: {calls2:?}");
    assert!(
        calls2[3].starts_with(
            "note agent-board-9999 --agent script:deploy-train-test --register --kind finding"
        ),
        "expected deduplicated finding note on existing task: {}",
        calls2[3]
    );

    let records = f.state_records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["status"], "deploy_failed");
    assert_eq!(records[0]["failure_task"], "agent-board-9999");
    assert_eq!(records[1]["status"], "deploy_failed");
    assert_eq!(records[1]["failure_task"], "agent-board-9999");
}

#[test]
fn health_check_failure_records_trail_and_escalates() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "done: the server runs {c2_s}; device revisions:"
    echo "  local: {c2_s} (was {c0_s})"
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let health_url = spawn_health_server(r#"{"ok":true,"commit":"000000000000"}"#.to_owned());
    let out = f.run(&["--health-url", &health_url, "main"]);
    assert_eq!(out.status.code(), Some(1));

    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "health_failed");
    assert_eq!(records[0]["health_ok"], false);
    assert_eq!(records[0]["failure_task"], "agent-board-9999");
}

#[test]
fn plan_failure_and_no_file_on_failure_record_trail() {
    let f = TrainFixture::new();
    f.write_upgrade_stub(
        r#"
echo "upgrade: could not read the server's revision: ssh timeout" >&2
exit 1
"#,
    );

    // With --no-file-on-failure: records plan_failed trail without calling board.
    let out1 = f.run(&["--no-file-on-failure", "main"]);
    assert_eq!(out1.status.code(), Some(1));
    assert!(f.board_calls().is_empty());

    // Without --no-file-on-failure: escalates plan_failed as p2.
    let out2 = f.run(&["main"]);
    assert_eq!(out2.status.code(), Some(1));
    let calls = f.board_calls();
    assert_eq!(calls.len(), 2, "expected ls + add: {calls:?}");
    assert!(
        calls[1].contains("--priority p2") && calls[1].contains("plan_failed"),
        "expected p2 plan_failed escalation: {}",
        calls[1]
    );

    let records = f.state_records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["status"], "plan_failed");
    assert!(records[0]["failure_task"].is_null());
    assert_eq!(records[1]["status"], "plan_failed");
    assert_eq!(records[1]["failure_task"], "agent-board-9999");
}

#[test]
fn rejects_invalid_arguments_without_invoking_upgrade() {
    let f = TrainFixture::new();
    f.write_upgrade_stub("exit 0");

    for bad_args in [
        &["--unknown-flag"][..],
        &["--ci", "--build", "main"][..],
        &["--min-commits", "abc", "main"][..],
        &["--board", "Bad Board!", "main"][..],
        &["--health-url", "ftp://invalid", "main"][..],
        &["not-a-valid-rev"][..],
    ] {
        let out = f.run(bad_args);
        assert!(
            !out.status.success(),
            "expected failure for {bad_args:?}, got success"
        );
    }
    assert!(
        f.upgrade_calls().is_empty(),
        "invalid args must fail before invoking upgrade.sh"
    );
}

#[test]
fn ci_advancing_main_updates_sha_on_failure_without_done_line() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c2 = &f.commits[2];
    let c3 = &f.commits[3];
    let c0_s = &c0[..12];
    let c2_s = &c2[..12];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "ci: workflow run 99 built newer main commit {c3_s} ({c3}); upgrading to it"
    echo "upgrade: the server upgrade stopped: docker pull failed" >&2
    exit 1
else
    echo "upgrade to {c2_s} (main, {c2})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c2_s}"
    echo "  device local: {c0_s} -> {c2_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let out = f.run(&["main"]);
    assert_eq!(out.status.code(), Some(1));

    let records = f.state_records();
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["status"], "deploy_failed");
    assert_eq!(rec["from_sha"], c0.as_str());
    assert_eq!(rec["to_sha"], c3.as_str());
    assert_eq!(rec["pending_commits_count"], 3);
    assert_eq!(rec["pending_commits"].as_array().unwrap().len(), 3);
    assert_eq!(rec["failure_task"], "agent-board-9999");

    let board_calls = f.board_calls();
    assert_eq!(board_calls.len(), 2, "expected ls + add: {board_calls:?}");
    assert!(
        board_calls[1].contains(&format!("Deploy train failed: {c0_s}..{c3_s}"))
            && board_calls[1].contains("3 pending commit(s)"),
        "failure task must reference CI-advanced commit {c3_s}: {}",
        board_calls[1]
    );
}

#[test]
fn json_quote_escapes_backslashes_quotes_tabs_and_newlines_portably() {
    let f = TrainFixture::new();
    let c0 = &f.commits[0];
    let c0_s = &c0[..12];

    // Add a commit whose subject contains backslashes, double quotes, a tab, and ampersand.
    let tricky_subject = "fix: keep C:\\path\\to\\\"file\"\t&\t\\\\tail\\";
    fs::write(f.repo.join("file.txt"), "rev tricky\n").expect("write file");
    run_git(&f.repo, &["add", "file.txt"]);
    run_git(&f.repo, &["commit", "-m", tricky_subject]);
    let c_tricky = run_git(&f.repo, &["rev-parse", "HEAD"]);
    let c_tricky_s = &c_tricky[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    printf 'line1: path=C:\\Users\\dev\\a\\\\b\\ "quoted" & \tcol2\r\nline2: trailing\\\n' >&2
    exit 1
else
    echo "upgrade to {c_tricky_s} (main, {c_tricky})"
    echo "  server board-server: {c0_s} (running {c0_s}) -> {c_tricky_s}"
    echo "  device local: {c0_s} -> {c_tricky_s}"
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    let out = f.run(&["--no-file-on-failure", "main"]);
    assert_eq!(out.status.code(), Some(1));

    let records = f.state_records();
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["status"], "deploy_failed");

    let commits = rec["pending_commits"]
        .as_array()
        .expect("pending_commits array");
    assert!(
        commits
            .iter()
            .filter_map(Value::as_str)
            .any(|s| s.ends_with(tricky_subject)),
        "expected tricky commit subject to round-trip cleanly through JSON: {commits:?}"
    );

    let output_tail = rec["output_tail"].as_str().expect("output_tail string");
    assert_eq!(
        output_tail,
        "line1: path=C:\\Users\\dev\\a\\\\b\\ \"quoted\" & \tcol2\r\nline2: trailing\\"
    );
}

#[test]
fn no_restart_local_is_passed_to_plan_and_skips_apply_when_already_at_rev() {
    let f = TrainFixture::new();
    let c3 = &f.commits[3];
    let c3_s = &c3[..12];

    f.write_upgrade_stub(&format!(
        r#"
if [[ " $* " == *" --yes "* ]]; then
    echo "done: the server runs {c3_s}; device revisions:"
    echo "  local: {c3_s} (was {c3_s})"
else
    echo "upgrade to {c3_s} (main, {c3})"
    echo "  server board-server: {c3_s} (already there)"
    if [[ " $* " == *" --no-restart-local "* ]]; then
        echo "  device local: {c3_s} (already there; local board watch restart skipped)"
    else
        echo "  device local: {c3_s} (already there; board watch restarts)"
    fi
    echo "plan only: nothing changed. Run again with --yes to apply."
fi
"#
    ));

    // With --no-restart-local: Phase 1 passes --no-restart-local, sees no work needed, skips Phase 2.
    let out = f.run(&["--no-restart-local", "--record-noop", "main"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout}\nstderr={stderr}");

    let calls = f.upgrade_calls();
    assert_eq!(
        calls.len(),
        1,
        "must not invoke Phase 2 apply when --no-restart-local makes fleet current: {calls:?}"
    );
    assert!(
        calls[0].contains("--no-restart-local") && !calls[0].contains("--yes"),
        "Phase 1 plan must pass --no-restart-local: {}",
        calls[0]
    );
    let records = f.state_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "noop");

    // Without --no-restart-local: board watch restart still triggers Phase 2 apply.
    let out2 = f.run(&["main"]);
    assert!(out2.status.success());
    let calls2 = f.upgrade_calls();
    assert_eq!(
        calls2.len(),
        3,
        "expected plan + apply without --no-restart-local: {calls2:?}"
    );
    let records2 = f.state_records();
    assert_eq!(records2.len(), 2);
    assert_eq!(records2[1]["status"], "deployed");
}

#[test]
fn launchd_example_plist_matches_installer_and_passes_plutil() {
    let example = repo_root().join("deploy/dev.agent-board.deploy-train.plist.example");
    let text = fs::read_to_string(&example).expect("read example plist");
    assert!(text.contains("<string>dev.agent-board.deploy-train</string>"));
    assert!(text.contains("<string>--record-noop</string>"));
    assert!(text.contains("<integer>21600</integer>"));
    assert!(text.contains("<integer>8192</integer>"));
    assert!(text.contains("<key>RunAtLoad</key>\n  <false/>"));

    // Installer output for placeholder `/Users/you` must match the committed template verbatim.
    let installer = repo_root().join("deploy/install-deploy-train-launchd.sh");
    let rendered = Command::new(&installer)
        .args([
            "--repo",
            "/Users/you/agent-board",
            "--config",
            "/Users/you/.config/agent-board/upgrade.conf",
            "--board-home",
            "/Users/you/.local/share/agent-board",
            "--health-url",
            "https://board-host.your-tailnet.ts.net/healthz",
            "--min-commits",
            "0",
            "main",
        ])
        .env("HOME", "/Users/you")
        .output()
        .expect("render example plist via installer");
    assert!(
        rendered.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&rendered.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&rendered.stdout),
        text,
        "deploy/dev.agent-board.deploy-train.plist.example drifted from deploy/install-deploy-train-launchd.sh output"
    );

    if cfg!(target_os = "macos") {
        let out = Command::new("plutil")
            .args(["-lint"])
            .arg(&example)
            .output()
            .expect("run plutil -lint");
        assert!(
            out.status.success(),
            "example plist failed plutil -lint: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn install_deploy_train_launchd_renders_escapes_and_writes_valid_plist() {
    let dir = TempDir::new().expect("tempdir");
    let repo = dir.path().join("repo & dev");
    fs::create_dir_all(repo.join("deploy")).expect("create deploy dir");
    let train_script = repo.join("deploy/deploy-train.sh");
    fs::write(&train_script, "#!/usr/bin/env bash\nexit 0\n").expect("write stub train");
    set_exec(&train_script);

    let installer = repo_root().join("deploy/install-deploy-train-launchd.sh");
    let plist_out = dir
        .path()
        .join("LaunchAgents/dev.agent-board.deploy-train.plist");
    let config = dir.path().join("cfg/upgrade & prod.conf");
    let board_home = dir.path().join("board & home");

    // Stdout mode prints plist without writing file.
    let dry = Command::new(&installer)
        .args([
            "--repo",
            repo.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
            "--board-home",
            board_home.to_str().unwrap(),
            "--health-url",
            "https://board-host.example.ts.net/healthz",
            "--min-commits",
            "0",
            "--interval",
            "14400",
            "main",
        ])
        .env("HOME", dir.path())
        .output()
        .expect("run installer stdout mode");
    let stdout = String::from_utf8_lossy(&dry.stdout);
    let stderr = String::from_utf8_lossy(&dry.stderr);
    assert!(dry.status.success(), "stdout={stdout}\nstderr={stderr}");
    assert!(!plist_out.exists(), "stdout mode must not write plist");
    assert!(stdout.contains("<string>dev.agent-board.deploy-train</string>"));
    assert!(stdout.contains("repo &amp; dev/deploy/deploy-train.sh"));
    assert!(stdout.contains("upgrade &amp; prod.conf"));
    assert!(stdout.contains("board &amp; home"));
    assert!(stdout.contains("<string>https://board-host.example.ts.net/healthz</string>"));
    assert!(stdout.contains("<string>--min-commits</string>\n    <string>0</string>"));
    assert!(stdout.contains("<string>--record-noop</string>"));
    assert!(stdout.contains("<integer>14400</integer>"));
    assert!(stdout.contains("<integer>8192</integer>"));
    assert!(stdout.contains("<key>RunAtLoad</key>\n  <false/>"));

    // --write writes atomically and passes plutil -lint on macOS.
    let write_out = Command::new(&installer)
        .args([
            "--repo",
            repo.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
            "--board-home",
            board_home.to_str().unwrap(),
            "--health-url",
            "https://board-host.example.ts.net/healthz",
            "--min-commits",
            "0",
            "--interval",
            "14400",
            "--no-record-noop",
            "--run-at-load",
            "--plist",
            plist_out.to_str().unwrap(),
            "--write",
            "main",
        ])
        .env("HOME", dir.path())
        .output()
        .expect("run installer --write");
    assert!(
        write_out.status.success(),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&write_out.stdout),
        String::from_utf8_lossy(&write_out.stderr)
    );
    let written = fs::read_to_string(&plist_out).expect("read written plist");
    assert!(!written.contains("--record-noop"));
    assert!(written.contains("<key>RunAtLoad</key>\n  <true/>"));
    if cfg!(target_os = "macos") {
        let lint = Command::new("plutil")
            .args(["-lint"])
            .arg(&plist_out)
            .output()
            .expect("plutil -lint");
        assert!(
            lint.status.success(),
            "written plist failed plutil -lint: {}",
            String::from_utf8_lossy(&lint.stderr)
        );
    }
}

#[test]
fn launchd_exit_wrapper_normalizes_3_and_75_and_preserves_failures_and_args() {
    let dir = TempDir::new().expect("tempdir");
    let repo = dir.path().join("repo with spaces & chars");
    fs::create_dir_all(repo.join("deploy")).expect("create deploy dir");
    let args_log = dir.path().join("args.log");
    let train_script = repo.join("deploy/deploy-train.sh");
    fs::write(
        &train_script,
        format!(
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {:?}\nexit \"${{STUB_EXIT:-0}}\"\n",
            args_log.to_string_lossy()
        ),
    )
    .expect("write stub train");
    set_exec(&train_script);

    let config = dir.path().join("cfg/upgrade & prod.conf");
    let installer = repo_root().join("deploy/install-deploy-train-launchd.sh");
    let plist_out = dir.path().join("agent.plist");
    let write_out = Command::new(&installer)
        .args([
            "--repo",
            repo.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
            "--board-home",
            dir.path().to_str().unwrap(),
            "--plist",
            plist_out.to_str().unwrap(),
            "--write",
            "main",
        ])
        .env("HOME", dir.path())
        .output()
        .expect("write plist");
    assert!(
        write_out.status.success(),
        "{}",
        String::from_utf8_lossy(&write_out.stderr)
    );

    // Extract the ProgramArguments array directly from the rendered plist.
    let plist_text = fs::read_to_string(&plist_out).expect("read plist");
    let prog_block = plist_text
        .split("<key>ProgramArguments</key>")
        .nth(1)
        .and_then(|s| s.split("</array>").next())
        .expect("ProgramArguments array");
    let program_args: Vec<String> = prog_block
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            trimmed
                .strip_prefix("<string>")
                .and_then(|s| s.strip_suffix("</string>"))
                .map(|s| {
                    s.replace("&quot;", "\"")
                        .replace("&apos;", "'")
                        .replace("&lt;", "<")
                        .replace("&gt;", ">")
                        .replace("&amp;", "&")
                })
        })
        .collect();
    assert!(
        program_args.len() >= 6,
        "unexpected ProgramArguments: {program_args:?}"
    );

    for (stub_exit, expected_exit) in [(0, 0), (3, 0), (75, 0), (1, 1), (2, 2)] {
        let out = Command::new(&program_args[0])
            .args(&program_args[1..])
            .env("STUB_EXIT", stub_exit.to_string())
            .output()
            .expect("execute ProgramArguments");
        assert_eq!(
            out.status.code(),
            Some(expected_exit),
            "stub exit {stub_exit} should map to {expected_exit}, stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Verify special characters and spaces in --config survived intact without shell expansion.
    let recorded_args = read_lines(&args_log);
    assert!(
        recorded_args
            .iter()
            .any(|arg| arg == config.to_str().unwrap()),
        "config path with spaces/& did not round-trip intact: {recorded_args:?}"
    );
}

#[test]
fn install_deploy_train_launchd_rejects_invalid_arguments() {
    let dir = TempDir::new().expect("tempdir");
    let installer = repo_root().join("deploy/install-deploy-train-launchd.sh");
    let repo = repo_root();

    for bad_args in [
        &["--unknown-flag"][..],
        &["--interval", "30"][..],
        &["--interval", "abc"][..],
        &["--min-commits", "abc"][..],
        &["--health-url", "ftp://bad"][..],
        &["--board", "Bad Board!"][..],
        &["--label", "bad/label"][..],
        &["--repo", "relative/path"][..],
        &["--config", "relative/upgrade.conf"][..],
        &["--board-home", "relative/board-home"][..],
        &["--log", "relative/deploy-train.log"][..],
        &["--plist", "relative/agent.plist"][..],
        &["--no-ci", "--build"][..],
        &["not-a-valid-rev"][..],
    ] {
        let out = Command::new(&installer)
            .args(["--repo", repo.to_str().unwrap()])
            .args(bad_args)
            .env("HOME", dir.path())
            .output()
            .expect("run installer with bad args");
        assert!(
            !out.status.success(),
            "expected failure for {bad_args:?}, got success: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}
