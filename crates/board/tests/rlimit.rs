//! OS-level integration tests for raising soft `RLIMIT_NOFILE` in `board watch` and `AcpRunner`.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use board::acp_runner::AcpRunner;
use board::config::{AcpPermissionPolicy, AcpRunnerConfig, Home};
use board::local_db::LocalDb;
use board::rlimit::{NOFILE_SOFT_TARGET, NofileRaiseOutcome, raise_nofile_soft_limit};
use board::runner::{RunSpec, Runner};
use board_proto::Timestamp;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// Serializes tests in this integration binary that temporarily mutate the process-global
/// soft `RLIMIT_NOFILE`.
static NOFILE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct RestoreNofile(Rlimit);

impl Drop for RestoreNofile {
    fn drop(&mut self) {
        let _ = setrlimit(Resource::Nofile, self.0);
    }
}

fn lower_soft_nofile_to_256_locked() -> (RestoreNofile, Rlimit) {
    let original = getrlimit(Resource::Nofile);
    let restore = RestoreNofile(original);
    let lowered = Rlimit {
        current: Some(256),
        maximum: original.maximum,
    };
    setrlimit(Resource::Nofile, lowered).expect("lowering soft RLIMIT_NOFILE to 256");
    assert_eq!(getrlimit(Resource::Nofile).current, Some(256));
    (restore, original)
}

fn expected_min_raised(original: Rlimit) -> u64 {
    let hard = original.maximum.unwrap_or(NOFILE_SOFT_TARGET);
    NOFILE_SOFT_TARGET.min(hard)
}

fn write_nofile_probe_acp_script(dir: &Path) -> PathBuf {
    let path = dir.join("fake-acp-nofile");
    let script = r#"#!/bin/sh
set -u
STATE_DIR="${FAKE_ACP_DIR:?}"
mkdir -p "$STATE_DIR"
ulimit -Sn > "$STATE_DIR/child_nofile"
extract_id() {
    printf '%s\n' "$1" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p'
}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":false}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"acp-nofile-1"}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
            exit 0
            ;;
    esac
done
"#;
    std::fs::write(&path, script).unwrap();
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path
}

#[test]
fn raise_nofile_soft_limit_raises_from_256_and_preserves_higher_limits() {
    let _guard = NOFILE_LOCK.blocking_lock();
    let (_restore, original) = lower_soft_nofile_to_256_locked();
    let expected = expected_min_raised(original);

    let outcome = raise_nofile_soft_limit(NOFILE_SOFT_TARGET)
        .expect("raising soft RLIMIT_NOFILE from 256 must not fail with EINVAL");
    match outcome {
        NofileRaiseOutcome::Raised {
            previous, current, ..
        } => {
            assert_eq!(previous, 256);
            assert!(
                current >= expected.min(4096),
                "expected raised limit >= {}, got {current}",
                expected.min(4096)
            );
            assert_eq!(getrlimit(Resource::Nofile).current, Some(current));
        }
        other => panic!("expected Raised outcome, got {other:?}"),
    }

    // Calling again once already at or above target is a no-op.
    let second = raise_nofile_soft_limit(NOFILE_SOFT_TARGET).unwrap();
    assert!(
        matches!(second, NofileRaiseOutcome::Unchanged { .. }),
        "expected Unchanged on second call, got {second:?}"
    );

    // A limit already higher than NOFILE_SOFT_TARGET is never lowered.
    if let Some(orig_cur) = original.current
        && orig_cur > NOFILE_SOFT_TARGET
    {
        setrlimit(Resource::Nofile, original).unwrap();
        let preserved = raise_nofile_soft_limit(NOFILE_SOFT_TARGET).unwrap();
        assert_eq!(
            preserved,
            NofileRaiseOutcome::Unchanged {
                current: original.current,
                maximum: original.maximum,
            }
        );
        assert_eq!(getrlimit(Resource::Nofile).current, Some(orig_cur));
    }
}

#[tokio::test]
async fn acp_runner_child_inherits_raised_nofile_from_256() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("board-home"));
    let state_dir = dir.path().join("acp-state");
    let workdir = dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let script = write_nofile_probe_acp_script(dir.path());

    let db = LocalDb::open_for_home(&home).unwrap();
    let mut env = BTreeMap::new();
    env.insert(
        "FAKE_ACP_DIR".to_owned(),
        state_dir.to_string_lossy().into_owned(),
    );
    let cfg = AcpRunnerConfig {
        bin: Some(script.clone()),
        args: vec![],
        env,
        permission_policy: AcpPermissionPolicy::Allow,
        turn_timeout_secs: 30,
        cancel_grace_secs: 2,
        ..AcpRunnerConfig::default()
    };
    let ts: Timestamp = "2026-12-23T00:00:00Z".parse().unwrap();
    let runner = AcpRunner::new(cfg, home, db).with_clock(Arc::new(move || ts));

    let _guard = NOFILE_LOCK.lock().await;
    let (_restore, original) = lower_soft_nofile_to_256_locked();
    let expected = expected_min_raised(original);

    let spec = RunSpec {
        run_id: "run-nofile-test".to_owned(),
        title: "Check inherited RLIMIT_NOFILE".to_owned(),
        prompt: "ping".to_owned(),
        model: None,
        worktree: None,
        metadata: BTreeMap::from([
            ("board".to_owned(), "agent-board".to_owned()),
            ("task_id".to_owned(), "agent-board-961".to_owned()),
        ]),
    };
    let handle = runner
        .spawn(&spec, &workdir)
        .await
        .expect("AcpRunner::spawn should succeed after raising soft RLIMIT_NOFILE");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let nofile_file = state_dir.join("child_nofile");
    while !nofile_file.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let _ = runner.close(&handle).await;

    let raw = std::fs::read_to_string(&nofile_file)
        .expect("ACP child should have recorded its inherited ulimit -Sn");
    let trimmed = raw.trim();
    if trimmed != "unlimited" {
        let child_nofile: u64 = trimmed
            .parse()
            .unwrap_or_else(|e| panic!("unexpected ulimit -Sn output {trimmed:?}: {e}"));
        assert!(
            child_nofile >= expected.min(4096),
            "ACP child inherited soft RLIMIT_NOFILE={child_nofile}, expected >= {}",
            expected.min(4096)
        );
    }
}

#[test]
fn board_watch_raises_soft_nofile_when_started_at_256() {
    let _guard = NOFILE_LOCK.blocking_lock();
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    std::fs::create_dir_all(&home).unwrap();
    // Point at an unused localhost port so `board watch --once` fails fast after startup
    // rlimit adjustment without touching any real server.
    std::fs::write(
        home.join("config.toml"),
        "server = \"http://127.0.0.1:1\"\ndevice = \"test-device\"\ntoken = \"test-token\"\n",
    )
    .unwrap();

    let original = getrlimit(Resource::Nofile);
    let expected = expected_min_raised(original);
    let board_bin = env!("CARGO_BIN_EXE_board");
    let out = Command::new("/bin/sh")
        .args([
            "-c",
            "ulimit -Sn 256 && exec \"$1\" watch --once",
            "sh",
            board_bin,
        ])
        .env("BOARD_HOME", &home)
        .env("BOARD_LOG", "board::daemon=info")
        .env("NO_COLOR", "1")
        .output()
        .expect("spawning board watch --once under ulimit -Sn 256");

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("raised soft RLIMIT_NOFILE") && stderr.contains("previous=256"),
        "expected board watch to raise soft RLIMIT_NOFILE from 256 without EINVAL; stderr:\n{stderr}"
    );
    let raised_current: u64 = stderr
        .split_once("current=")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|tok| tok.parse().ok())
        .unwrap_or_else(|| panic!("missing current=<n> in board watch stderr:\n{stderr}"));
    assert!(
        raised_current >= expected.min(4096),
        "expected board watch raised RLIMIT_NOFILE >= {}, got {raised_current}; stderr:\n{stderr}",
        expected.min(4096)
    );
    assert!(
        !stderr.contains("could not raise soft RLIMIT_NOFILE"),
        "board watch failed to raise soft RLIMIT_NOFILE; stderr:\n{stderr}"
    );
}
