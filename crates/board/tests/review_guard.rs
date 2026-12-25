//! End-to-end CLI tests for the pre-review git guard on `board update <id> --status review`.

#![allow(clippy::disallowed_methods)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;

use board_proto::{Note, NoteKind, TaskDetail, TaskStatus};
use common::*;

const ME: &str = "t3:worker-1044";

struct GuardEnv {
    _dir: tempfile::TempDir,
    stub: Stub,
    home: PathBuf,
    seed: PathBuf,
    work: PathBuf,
    plain_dir: PathBuf,
}

fn git_cmd(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("LC_ALL", "C")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} in {} failed:\nstdout: {}\nstderr: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

fn setup_env() -> GuardEnv {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, board_proto::AgentState::Running),
    );
    let home = home_for(dir.path(), &stub.url);
    let plain_dir = dir.path().join("outside-git");
    std::fs::create_dir_all(&plain_dir).unwrap();

    let origin = dir.path().join("origin.git");
    let seed = dir.path().join("seed");
    let work = dir.path().join("work");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::create_dir_all(&seed).unwrap();

    git_cmd(&origin, &["init", "--bare", "-q"]);
    git_cmd(&seed, &["init", "-q", "-b", "main"]);
    git_cmd(&seed, &["config", "user.email", "test@example.com"]);
    git_cmd(&seed, &["config", "user.name", "Test"]);
    std::fs::write(seed.join("app.rs"), "pub fn run() -> i32 {\n    1\n}\n").unwrap();
    git_cmd(&seed, &["add", "."]);
    git_cmd(&seed, &["commit", "-q", "-m", "initial"]);
    git_cmd(
        &seed,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    git_cmd(&seed, &["push", "-q", "-u", "origin", "main"]);
    git_cmd(&origin, &["symbolic-ref", "HEAD", "refs/heads/main"]);

    let cloned = Command::new("git")
        .args([
            "clone",
            "-q",
            origin.to_str().unwrap(),
            work.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(cloned.status.success(), "git clone failed");
    git_cmd(&work, &["config", "user.email", "test@example.com"]);
    git_cmd(&work, &["config", "user.name", "Test"]);

    GuardEnv {
        _dir: dir,
        stub,
        home,
        seed,
        work,
        plain_dir,
    }
}

fn stub_task(stub: &Stub, id: &str, notes: Vec<Note>) {
    let mut task = task_fixture(id, "Implement guard");
    task.status = TaskStatus::Doing;
    task.owner = Some(ME.parse().unwrap());
    let detail = TaskDetail {
        task: task.clone(),
        notes,
        evidence: Vec::new(),
        blocks: Vec::new(),
        children: Vec::new(),
        child_tasks: Vec::new(),
        asks: Vec::new(),
        history: Vec::new(),
        handles: Default::default(),
    };
    let mut parked = task;
    parked.status = TaskStatus::Review;
    parked.version += 1;
    stub.on(&format!("GET /v1/tasks/{id}"), detail);
    stub.on(&format!("PATCH /v1/tasks/{id}"), parked);
}

impl GuardEnv {
    fn run_in(&self, cwd: &Path, args: &[&str]) -> std::process::Output {
        board(
            &self.home,
            cwd,
            &[("T3CODE_THREAD_ID", "worker-1044")],
            args,
            "",
        )
    }
}

#[test]
fn update_status_review_refuses_whitespace_and_merge_conflicts_and_allows_escape_hatch() {
    let e = setup_env();
    stub_task(&e.stub, "factory-44", Vec::new());

    // 1. Branch with trailing whitespace: refused locally without sending PATCH.
    git_cmd(&e.work, &["checkout", "-q", "-b", "task/factory-44"]);
    std::fs::write(
        e.work.join("app.rs"),
        "pub fn run() -> i32 {   \n    2\n}\n",
    )
    .unwrap();
    git_cmd(&e.work, &["commit", "-q", "-am", "add trailing whitespace"]);

    let out = e.run_in(&e.work, &["update", "factory-44", "--status", "review"]);
    assert!(
        !out.status.success(),
        "expected refusal, stdout={}",
        stdout(&out)
    );
    let err = stderr(&out);
    assert!(err.contains("git diff --check origin/main...HEAD"), "{err}");
    assert!(err.contains("trailing whitespace"), "{err}");
    assert!(err.contains("next: "), "{err}");
    assert!(err.contains("--skip-git-check"), "{err}");
    assert!(
        e.stub.requests_to("PATCH /v1/tasks/factory-44").is_empty(),
        "refusal must happen locally before PATCH"
    );

    // 2. Non-review update on the same branch is NOT blocked by the guard.
    let out = e.run_in(&e.work, &["update", "factory-44", "--title", "Still WIP"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(e.stub.requests_to("PATCH /v1/tasks/factory-44").len(), 1);

    // 3. Fix whitespace, then push a conflicting commit to origin/main (without fetching in work).
    std::fs::write(e.work.join("app.rs"), "pub fn run() -> i32 {\n    2\n}\n").unwrap();
    git_cmd(&e.work, &["commit", "-q", "-am", "fix trailing whitespace"]);

    std::fs::write(e.seed.join("app.rs"), "pub fn run() -> i32 {\n    99\n}\n").unwrap();
    git_cmd(&e.seed, &["commit", "-q", "-am", "conflicting main change"]);
    git_cmd(&e.seed, &["push", "-q", "origin", "main"]);

    let out = e.run_in(&e.work, &["update", "factory-44", "--status", "review"]);
    assert!(!out.status.success(), "expected conflict refusal");
    let err = stderr(&out);
    assert!(
        err.contains("git merge-tree --write-tree origin/main HEAD"),
        "{err}"
    );
    assert!(err.contains("app.rs"), "{err}");
    assert!(
        err.contains("git fetch origin main && git merge origin/main"),
        "{err}"
    );
    assert_eq!(
        e.stub.requests_to("PATCH /v1/tasks/factory-44").len(),
        1,
        "conflict refusal must not send PATCH"
    );

    // 4. `--skip-git-check` bypasses the guard cleanly for non-code/offline edge cases.
    let out = e.run_in(
        &e.work,
        &[
            "update",
            "factory-44",
            "--status",
            "review",
            "--skip-git-check",
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(e.stub.requests_to("PATCH /v1/tasks/factory-44").len(), 2);

    // 5. Merge origin/main, resolve conflict, and park cleanly without `--skip-git-check`.
    let merge = Command::new("git")
        .args(["-C", e.work.to_str().unwrap(), "merge", "origin/main"])
        .output()
        .unwrap();
    assert!(!merge.status.success(), "expected real merge conflict");
    std::fs::write(e.work.join("app.rs"), "pub fn run() -> i32 {\n    101\n}\n").unwrap();
    git_cmd(&e.work, &["add", "app.rs"]);
    git_cmd(&e.work, &["commit", "-q", "-m", "resolve conflict"]);

    let out = e.run_in(&e.work, &["update", "factory-44", "--status", "review"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(e.stub.requests_to("PATCH /v1/tasks/factory-44").len(), 3);
}

#[test]
fn update_status_review_skips_pr_none_tasks_and_outside_git_repo() {
    let e = setup_env();
    // Dirty the branch with trailing whitespace so the guard would refuse if it ran.
    git_cmd(&e.work, &["checkout", "-q", "-b", "task/factory-45"]);
    std::fs::write(
        e.work.join("app.rs"),
        "pub fn run() -> i32 {   \n    2\n}\n",
    )
    .unwrap();
    git_cmd(&e.work, &["commit", "-q", "-am", "whitespace issue"]);

    // Task declaring `pr: none` in notes passes even inside the failing worktree.
    stub_task(
        &e.stub,
        "factory-45",
        vec![Note {
            id: 1,
            task: "factory-45".parse().unwrap(),
            agent: ME.parse().unwrap(),
            kind: NoteKind::Note,
            text: "Verified runtime metrics.\npr: none".to_owned(),
            at: at(),
        }],
    );
    let out = e.run_in(&e.work, &["update", "factory-45", "--status", "review"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(e.stub.requests_to("PATCH /v1/tasks/factory-45").len(), 1);

    // Outside a git repo: passes cleanly without running git checks.
    stub_task(&e.stub, "factory-46", Vec::new());
    let out = e.run_in(
        &e.plain_dir,
        &["update", "factory-46", "--status", "review"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(e.stub.requests_to("PATCH /v1/tasks/factory-46").len(), 1);
}
