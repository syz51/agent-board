//! `board lease` warnings name each overlapping lease's task, its status and its holder.

#![allow(clippy::disallowed_methods)]

mod common;

use board_proto::{AgentState, Lease, LeaseResult, TaskDetail, TaskStatus};
use chrono::{TimeDelta, Utc};
use common::*;

const ME: &str = "t3:thread-1";
const PEER: &str = "t3:thread:delegated-task:command%3Amcp%3Apeer";

fn lease(id: i64, agent: &str, task: Option<&str>, glob: &str) -> Lease {
    Lease {
        id,
        agent: agent.parse().unwrap(),
        task: task.map(|t| t.parse().unwrap()),
        repo: "github.com/acme/web".into(),
        glob: glob.into(),
        expires_at: Utc::now() + TimeDelta::minutes(30),
        created_at: None,
    }
}

#[test]
fn overlaps_name_the_task_its_status_and_the_holders_handle() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/web.git");
    for name in ["src/a.rs", "src/b.rs", "src/c.rs"] {
        std::fs::write(repo.join(name), "// tracked\n").unwrap();
    }
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["add", "src/a.rs", "src/b.rs", "src/c.rs"])
            .status()
            .unwrap()
            .success()
    );

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    let mut peer = agent_fixture(PEER, DEVICE, AgentState::Idle);
    peer.handle = "t3:4600".into();
    stub.on(&format!("GET /v1/agents/{}", enc(PEER)), peer);
    let mut task = task_fixture("acme-7", "Review keeps leases");
    task.status = TaskStatus::Review;
    stub.on(
        "GET /v1/tasks/acme-7",
        TaskDetail {
            task,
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
    stub.on(
        "GET /v1/boards/acme",
        board_fixture("acme", &["github.com/acme/web"]),
    );
    stub.on(
        "GET /v1/tasks/acme-8",
        TaskDetail {
            task: task_fixture("acme-8", "Edit web"),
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
    // acme-9 and the other holder have no stub: their lookups fail, and the lease call
    // still succeeds, printing the bare ids.
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![lease(90, ME, Some("acme-8"), "src/**")],
            conflicts: vec![
                lease(86, PEER, Some("acme-7"), "src/a.rs"),
                lease(87, "t3:gone", Some("acme-9"), "src/b.rs"),
                lease(88, PEER, None, "src/c.rs"),
            ],
            later_conflicts: vec![],
            warning: None,
        },
    );

    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "src/**", "--task", "acme-8"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 4, "{text}");
    let expected = [
        (
            "! overlaps earlier lease #86 github.com/acme/web \"src/a.rs\" for acme-7 (review) by t3:4600 expires in ",
            " -> earlier lease holds (t3:4600 on acme-7): stop or narrow your globs (unless the overlap is only append-only/generated paths or their diff touches only disjoint hunks)",
        ),
        (
            "! overlaps earlier lease #87 github.com/acme/web \"src/b.rs\" for acme-9 by t3:gone expires in ",
            " -> earlier lease holds (t3:gone on acme-9): stop or narrow your globs (unless the overlap is only append-only/generated paths or their diff touches only disjoint hunks)",
        ),
        (
            "! overlaps earlier lease #88 github.com/acme/web \"src/c.rs\" for no task by t3:4600 expires in ",
            " -> earlier lease holds (t3:4600): stop or narrow your globs (unless the overlap is only append-only/generated paths or their diff touches only disjoint hunks)",
        ),
    ];
    for (line, (prefix, suffix)) in lines[1..].iter().zip(expected) {
        assert!(line.starts_with(prefix), "{line}");
        assert!(line.ends_with(suffix), "{line}");
    }
    // One lookup per distinct task and holder.
    assert_eq!(stub.requests_to("GET /v1/tasks/acme-7").len(), 1);
    assert_eq!(
        stub.requests_to(&format!("GET /v1/agents/{}", enc(PEER)))
            .len(),
        1
    );
}

#[test]
fn renewing_an_earlier_lease_says_earlier_lease_holds_over_a_later_peer() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/web.git");

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    let mut peer = agent_fixture(PEER, DEVICE, AgentState::Running);
    peer.handle = "t3:9999".into();
    stub.on(&format!("GET /v1/agents/{}", enc(PEER)), peer);
    let mut task = task_fixture("acme-54", "Later overlapping task");
    task.status = TaskStatus::Doing;
    stub.on(
        "GET /v1/tasks/acme-54",
        TaskDetail {
            task,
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
    stub.on(
        "GET /v1/boards/acme",
        board_fixture("acme", &["github.com/acme/web"]),
    );
    stub.on(
        "GET /v1/tasks/acme-43",
        TaskDetail {
            task: task_fixture("acme-43", "Earlier lease task"),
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
    let now = Utc::now();
    let mut mine = lease(40, ME, Some("acme-43"), "src/a.rs");
    mine.created_at = Some(now - TimeDelta::minutes(10));
    let mut theirs = lease(55, PEER, Some("acme-54"), "src/**");
    theirs.created_at = Some(now - TimeDelta::minutes(2));
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![mine],
            conflicts: vec![theirs],
            later_conflicts: vec![55],
            warning: None,
        },
    );

    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "src/a.rs", "--task", "acme-43"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(
        lines[1].starts_with(
            "! overlaps later lease #55 github.com/acme/web \"src/**\" for acme-54 (doing) by t3:9999 expires in "
        ),
        "{}",
        lines[1]
    );
    assert!(
        lines[1].ends_with(" -> your earlier lease holds; note acme-54 and go on"),
        "{}",
        lines[1]
    );
}

#[test]
fn lease_dir_leases_in_that_repo_and_errors_with_next_step() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo_a = git_repo(dir.path(), "git@github.com:acme/web.git");

    let other_dir = tempfile::tempdir().unwrap();
    let repo_b = git_repo(other_dir.path(), "git@github.com:acme/skills.git");

    let no_origin_dir = tempfile::tempdir().unwrap();
    let no_origin = no_origin_dir.path().join("local-only");
    std::fs::create_dir_all(&no_origin).unwrap();
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&no_origin)
            .args(["init", "-q", "-b", "main"])
            .status()
            .unwrap()
            .success()
    );
    let not_a_repo = tempfile::tempdir().unwrap();
    let file_path = not_a_repo.path().join("file.txt");
    std::fs::write(&file_path, "x").unwrap();

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    let mut skills_lease = lease(91, ME, Some("acme-8"), "scripts/**");
    skills_lease.repo = "github.com/acme/skills".into();
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![skills_lease],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );

    // Valid --dir in another checkout leases in that checkout's repo.
    let repo_b_str = repo_b.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "scripts/**",
            "--task",
            "acme-8",
            "--dir",
            &repo_b_str,
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/skills"
    );
    stub.clear();

    // Nonexistent directory errors with a next step and sends no lease request.
    stub.clear();
    let missing = dir.path().join("does-not-exist");
    let missing_str = missing.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--dir", &missing_str],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("does not exist") && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // Regular file (not a directory) and a path traversing a file both report not a directory.
    let file_str = file_path.to_string_lossy().into_owned();
    for bad in [file_str.clone(), format!("{file_str}/sub")] {
        let out = board(
            &home,
            &repo_a,
            &[("T3CODE_THREAD_ID", "thread-1")],
            &["lease", "scripts/**", "--dir", &bad],
            "",
        );
        assert!(!out.status.success());
        let err = stderr(&out);
        assert!(
            err.contains("not a directory") && err.contains("--dir"),
            "{bad}: {err}"
        );
    }

    // Leading `~` in --dir expands against HOME (important for MCP callers without a shell).
    stub.clear();
    let other_home = other_dir.path().to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1"), ("HOME", &other_home)],
        &["lease", "scripts/**", "--task", "acme-8", "--dir", "~/repo"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/skills"
    );
    stub.clear();

    // Directory outside any git repo errors with a next step.
    let not_repo_str = not_a_repo.path().to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--dir", &not_repo_str],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("not in a git repo") && err.contains("--dir"),
        "{err}"
    );

    // Origin-less git repo passed explicitly in --dir leases under its `local://<name>` key,
    // and a linked worktree of it resolves to the same main-repo local key.
    stub.clear();
    let mut local_lease = lease(92, ME, Some("acme-8"), "scripts/**");
    local_lease.repo = "local://local-only".into();
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![local_lease],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );
    let no_origin_str = no_origin.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "scripts/**",
            "--task",
            "acme-8",
            "--dir",
            &no_origin_str,
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "local://local-only"
    );

    // Running from cwd inside the origin-less repo leases under `local://local-only`.
    stub.clear();
    stub.on(
        "GET /v1/boards/acme",
        board_fixture("acme", &["local://local-only"]),
    );
    stub.on(
        "GET /v1/tasks/acme-8",
        TaskDetail {
            task: task_fixture("acme-8", "Local lease task"),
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
    let out = board(
        &home,
        &no_origin,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--task", "acme-8"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "local://local-only"
    );

    // Linked worktree of the origin-less repo also leases under `local://local-only`.
    for args in [
        &["config", "user.email", "test@example.com"][..],
        &["config", "user.name", "Test"],
    ] {
        assert!(
            std::process::Command::new("git")
                .arg("-C")
                .arg(&no_origin)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    std::fs::write(no_origin.join("README.md"), "hi\n").unwrap();
    for args in [&["add", "."][..], &["commit", "-q", "-m", "init"]] {
        assert!(
            std::process::Command::new("git")
                .arg("-C")
                .arg(&no_origin)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    let no_origin_wt = no_origin_dir.path().join("task-wt-123");
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&no_origin)
            .args([
                "worktree",
                "add",
                "-q",
                "-b",
                "task/wt-123",
                no_origin_wt.to_str().unwrap(),
            ])
            .status()
            .unwrap()
            .success()
    );
    stub.clear();
    let wt_str = no_origin_wt.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--task", "acme-8", "--dir", &wt_str],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "local://local-only"
    );

    // An origin-less repo whose folder name cannot form a `local://<name>` key errors clearly.
    stub.clear();
    let bad_name_repo = no_origin_dir.path().join("bad repo name");
    std::fs::create_dir_all(&bad_name_repo).unwrap();
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&bad_name_repo)
            .args(["init", "-q", "-b", "main"])
            .status()
            .unwrap()
            .success()
    );
    let bad_name_str = bad_name_repo.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_a,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "scripts/**",
            "--task",
            "acme-8",
            "--dir",
            &bad_name_str,
        ],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("no valid repo key") && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());
}

#[test]
fn lease_without_origin_uses_task_repo_or_single_board_repo() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let scratch = tempfile::tempdir().unwrap();

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    stub.on(
        "GET /v1/boards/acme",
        board_fixture("acme", &["github.com/acme/web"]),
    );
    stub.on(
        "GET /v1/tasks/acme-8",
        TaskDetail {
            task: task_fixture("acme-8", "Web task"),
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
    stub.on(
        "GET /v1/tasks/acme-8",
        TaskDetail {
            task: task_fixture("acme-8", "Edit web"),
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
    stub.on(
        "GET /v1/boards/multi",
        board_fixture("multi", &["github.com/acme/web", "github.com/acme/skills"]),
    );
    let mut routed = task_fixture("multi-2", "Edit skills");
    routed.repo = Some("github.com/acme/skills".into());
    stub.on(
        "GET /v1/tasks/multi-2",
        TaskDetail {
            task: routed,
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
    stub.on(
        "GET /v1/tasks/multi-3",
        TaskDetail {
            task: task_fixture("multi-3", "Ambiguous multi"),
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
    stub.on("GET /v1/boards/empty", board_fixture("empty", &[]));
    stub.on(
        "GET /v1/tasks/empty-1",
        TaskDetail {
            task: task_fixture("empty-1", "No repo"),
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
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![lease(92, ME, Some("acme-8"), "src/**")],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );

    // Outside any repo, --task on a single-repo board resolves that board's repo.
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "src/**", "--task", "acme-8"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    // On a multi-repo board, task.repo overrides board.repos.
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--task", "multi-2"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/skills"
    );
    stub.clear();

    // Multi-repo board with no task.repo errors naming the repos and --dir.
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--task", "multi-3"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("covers several repos")
            && err.contains("github.com/acme/skills")
            && err.contains("--dir"),
        "{err}"
    );

    // Board with no repos errors naming --dir.
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "scripts/**", "--task", "empty-1"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("lists no repo") && err.contains("--dir"),
        "{err}"
    );

    // No --task and no --dir outside a repo errors naming --dir and task.
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("--dir") && err.contains("task"), "{err}");

    // A non-NotFound error reading the task propagates instead of silently falling back to board.repos.
    stub.on_error(
        "GET /v1/tasks/acme-9",
        500,
        "internal",
        "database busy",
        "try again",
    );
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "src/**", "--task", "acme-9"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("database busy"), "{err}");
    assert!(stub.requests_to("POST /v1/leases").is_empty());
}

#[test]
fn leases_list_shows_holder_task_glob_and_expiry_and_json() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/web.git");

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    let mut peer = agent_fixture(PEER, DEVICE, AgentState::Running);
    peer.handle = "t3:peer".into();
    stub.on(&format!("GET /v1/agents/{}", enc(PEER)), peer);
    let mut task = task_fixture("acme-7", "List test");
    task.status = TaskStatus::Doing;
    stub.on(
        "GET /v1/tasks/acme-7",
        TaskDetail {
            task,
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
    stub.on(
        "GET /v1/leases",
        vec![
            lease(101, PEER, Some("acme-7"), "src/api.rs"),
            lease(102, ME, None, "main-merge"),
        ],
    );

    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["leases", "--board", "acme"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(
        lines[0].starts_with(
            "lease #101 github.com/acme/web \"src/api.rs\" for acme-7 (doing) by t3:peer expires in "
        ),
        "{}",
        lines[0]
    );
    assert!(
        lines[1].starts_with(
            "lease #102 github.com/acme/web \"main-merge\" for no task by t3:thre expires in "
        ),
        "{}",
        lines[1]
    );
    let q = stub.requests_to("GET /v1/leases")[0].query_pairs();
    assert_eq!(q["board"], "acme");
    assert!(!q.contains_key("mine"));

    // --mine and --json forward mine=true and emit the JSON array of leases.
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["leases", "--mine", "--task", "acme-7", "--json"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let q = stub.requests_to("GET /v1/leases")[0].query_pairs();
    assert_eq!(q["mine"], "true");
    assert_eq!(q["task"], "acme-7");
    let parsed: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(parsed.as_array().unwrap().len(), 2);

    // Empty lease list prints "no leases".
    stub.on("GET /v1/leases", Vec::<Lease>::new());
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["leases"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out).trim(), "no leases");
}

#[test]
fn unlease_and_lease_release_drop_by_id_or_glob() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/web.git");

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    stub.on_status("DELETE /v1/leases/42", 204, "");
    stub.on_status("DELETE /v1/leases/43", 204, "");

    // `board unlease 42` and `board lease --release #43` call DELETE directly without listing.
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["unlease", "42"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out).trim(), "released lease #42");
    assert_eq!(stub.requests_to("DELETE /v1/leases/42").len(), 1);
    assert!(stub.requests_to("GET /v1/leases").is_empty());

    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--release", "#43", "--json"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&stdout(&out)).unwrap(),
        serde_json::json!({ "released": [43] })
    );
    assert_eq!(stub.requests_to("DELETE /v1/leases/43").len(), 1);

    // Releasing by glob looks up caller's active leases and deletes the matching id.
    stub.clear();
    stub.on("GET /v1/leases", vec![lease(42, ME, None, "main-merge")]);
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["unlease", "main-merge"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stdout(&out).trim(),
        "released lease #42 github.com/acme/web \"main-merge\""
    );
    assert_eq!(
        stub.requests_to("GET /v1/leases")[0].query_pairs()["mine"],
        "true"
    );
    assert_eq!(stub.requests_to("DELETE /v1/leases/42").len(), 1);

    // Unknown glob errors with an actionable hint and sends no DELETE.
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--release", "does-not-exist"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("no active lease matching \"does-not-exist\"")
            && err.contains("board leases --mine"),
        "{err}"
    );
    assert!(stub.requests_to("DELETE /v1/leases/42").is_empty());

    // Duplicate glob across two repos is disambiguated by current repo, and refused when outside both.
    let mut other_repo_lease = lease(43, ME, None, "main-merge");
    other_repo_lease.repo = "github.com/acme/ops".into();
    stub.on(
        "GET /v1/leases",
        vec![lease(42, ME, None, "main-merge"), other_repo_lease],
    );
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["unlease", "main-merge"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stub.requests_to("DELETE /v1/leases/42").len(), 1);

    let neutral = tempfile::tempdir().unwrap();
    stub.clear();
    let out = board(
        &home,
        neutral.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["unlease", "main-merge"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("multiple active leases match \"main-merge\"")
            && err.contains("#42")
            && err.contains("#43"),
        "{err}"
    );
    // `board lease release 42`, `board lease release #43 --json`, and `board lease release main-merge`
    // work as ergonomic aliases for `board unlease` / `board lease --release`.
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "release", "42"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out).trim(), "released lease #42");
    assert_eq!(stub.requests_to("DELETE /v1/leases/42").len(), 1);
    assert!(stub.requests_to("GET /v1/leases").is_empty());

    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "release", "#43", "--json"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&stdout(&out)).unwrap(),
        serde_json::json!({ "released": [43] })
    );
    assert_eq!(stub.requests_to("DELETE /v1/leases/43").len(), 1);

    stub.clear();
    stub.on("GET /v1/leases", vec![lease(42, ME, None, "main-merge")]);
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "release", "main-merge"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stdout(&out).trim(),
        "released lease #42 github.com/acme/web \"main-merge\""
    );
    assert_eq!(stub.requests_to("DELETE /v1/leases/42").len(), 1);

    // `board lease release` without targets reports clear usage guidance (no lease created).
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "release"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("board lease release <id|glob>")
            && err.contains("board unlease")
            && err.contains("--force"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());
}

#[test]
fn lease_refuses_subcommand_word_when_no_path_exists_and_allows_existing_or_force() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/web.git");

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![lease(99, ME, None, "list")],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );

    // Mistyped subcommands like `board lease list agent-board` refuse without creating leases.
    for word in ["list", "ls", "show", "rm"] {
        stub.clear();
        let out = board(
            &home,
            &repo,
            &[("T3CODE_THREAD_ID", "thread-1")],
            &["lease", word, "agent-board"],
            "",
        );
        assert!(!out.status.success(), "{word} should be refused");
        let err = stderr(&out);
        assert!(
            err.contains("looks like a subcommand")
                && err.contains("board leases")
                && err.contains("board unlease")
                && err.contains("--force"),
            "{word}: {err}"
        );
        assert!(
            stub.requests_to("POST /v1/leases").is_empty(),
            "{word} must not create a lease"
        );
    }

    // `--force` overrides the guard when genuinely leasing a non-existent path (including `release`).
    for word in ["list", "release"] {
        stub.clear();
        let out = board(
            &home,
            &repo,
            &[("T3CODE_THREAD_ID", "thread-1")],
            &["lease", "--force", word],
            "",
        );
        assert!(out.status.success(), "{word}: {}", stderr(&out));
        assert_eq!(stub.requests_to("POST /v1/leases").len(), 1);
    }

    // A non-subcommand sentinel like `main-merge` works without `--force`.
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "main-merge"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stub.requests_to("POST /v1/leases").len(), 1);

    // If a file or directory named `list` actually exists in the checkout, it is allowed.
    std::fs::write(repo.join("list"), "real file\n").unwrap();
    stub.clear();
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "list"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stub.requests_to("POST /v1/leases").len(), 1);
}

#[test]
fn lease_board_validates_checkout_and_task_and_resolves_single_repo_board() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo_web = git_repo(dir.path(), "git@github.com:acme/web.git");
    let skills_dir = tempfile::tempdir().unwrap();
    let repo_skills = git_repo(skills_dir.path(), "git@github.com:acme/skills.git");
    let scratch = tempfile::tempdir().unwrap();

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    stub.on(
        "GET /v1/boards/acme",
        board_fixture("acme", &["github.com/acme/web"]),
    );
    stub.on(
        "GET /v1/tasks/acme-8",
        TaskDetail {
            task: task_fixture("acme-8", "Web task"),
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
    stub.on(
        "GET /v1/boards/multi",
        board_fixture("multi", &["github.com/acme/web", "github.com/acme/skills"]),
    );
    stub.on("GET /v1/boards/empty", board_fixture("empty", &[]));
    stub.on_error(
        "GET /v1/boards/missing",
        404,
        "not_found",
        "board missing not found",
        "check `board boards`",
    );
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![lease(95, ME, Some("acme-8"), "src/**")],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );

    // 1. Matching checkout + --board succeeds.
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    // 2. Matching checkout + --board + matching --task succeeds.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "--task", "acme-8", "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let req = &stub.requests_to("POST /v1/leases")[0];
    assert_eq!(req.body["repo"], "github.com/acme/web");
    assert_eq!(req.body["task"], "acme-8");

    // 3. Mismatched --board and --task fails before hitting the server.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "multi", "--task", "acme-8", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("acme-8")
            && err.contains("belongs to board acme")
            && err.contains("--board multi"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());
    assert!(stub.requests_to("GET /v1/boards/multi").is_empty());

    // 4. Mismatched current checkout repo vs --board fails clearly.
    stub.clear();
    let out = board(
        &home,
        &repo_skills,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("github.com/acme/skills")
            && err.contains("not in board acme")
            && err.contains("github.com/acme/web")
            && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 5. Explicit --dir matching --board succeeds even when cwd is in another repo.
    stub.clear();
    let repo_web_str = repo_web.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_skills,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "--dir", &repo_web_str, "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    // 6. Explicit --dir outside --board fails clearly.
    stub.clear();
    let repo_skills_str = repo_skills.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "--board",
            "acme",
            "--dir",
            &repo_skills_str,
            "src/**",
        ],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("github.com/acme/skills")
            && err.contains("not in board acme")
            && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 7. Checkout against a board with no repos fails clearly.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "empty", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("github.com/acme/web")
            && err.contains("empty")
            && err.contains("lists no repos")
            && err.contains("drop --board"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 8. Outside any git repo, --board on a single-repo board resolves that repo.
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    // 9. Outside any git repo, --board on a multi-repo board errors naming the repos and --dir.
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "multi", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("covers several repos")
            && err.contains("github.com/acme/web")
            && err.contains("github.com/acme/skills")
            && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 10. Outside any git repo, --board on a board with no repos errors naming --dir.
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "empty", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("lists no repo") && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 11. Unknown --board propagates the server's 404 without posting leases.
    stub.clear();
    let out = board(
        &home,
        scratch.path(),
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "missing", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("board missing not found"), "{err}");
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 12. --board conflicts with --release.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "acme", "--release", "42"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("--release"), "{err}");
}

#[test]
fn lease_task_infers_repo_from_another_checkout_or_errors_on_ambiguous_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo_web = git_repo(dir.path(), "git@github.com:acme/web.git");
    let ops_dir = tempfile::tempdir().unwrap();
    let repo_ops = git_repo(ops_dir.path(), "git@github.com:acme/ops.git");

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    stub.on(
        "GET /v1/boards/dotfiles",
        board_fixture("dotfiles", &["github.com/acme/dotfiles"]),
    );
    stub.on(
        "GET /v1/tasks/dotfiles-1207",
        TaskDetail {
            task: task_fixture("dotfiles-1207", "Update zsh config"),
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
    stub.on(
        "GET /v1/boards/multi",
        board_fixture("multi", &["github.com/acme/web", "github.com/acme/skills"]),
    );
    let mut routed = task_fixture("multi-2", "Edit skills");
    routed.repo = Some("github.com/acme/skills".into());
    stub.on(
        "GET /v1/tasks/multi-2",
        TaskDetail {
            task: routed,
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
    stub.on(
        "GET /v1/tasks/multi-3",
        TaskDetail {
            task: task_fixture("multi-3", "Ambiguous multi"),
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
    stub.on("GET /v1/boards/empty", board_fixture("empty", &[]));
    stub.on(
        "GET /v1/tasks/empty-1",
        TaskDetail {
            task: task_fixture("empty-1", "Repo-less board task"),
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
    let mut dotfiles_lease = lease(96, ME, Some("dotfiles-1207"), "zshrc");
    dotfiles_lease.repo = "github.com/acme/dotfiles".into();
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![dotfiles_lease],
            conflicts: vec![],
            later_conflicts: vec![],
            warning: None,
        },
    );

    // 1. Running `board lease --task dotfiles-1207 zshrc` from another repo (`web`) infers
    //    `github.com/acme/dotfiles` from the task's single-repo board instead of leasing `web`.
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "dotfiles-1207", "zshrc"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/dotfiles"
    );

    // 2. Same works when `--board dotfiles` is also passed from another repo.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "--board",
            "dotfiles",
            "--task",
            "dotfiles-1207",
            "zshrc",
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/dotfiles"
    );

    // 3. Explicit `task.repo` overrides cwd even when cwd is another repo on the same board.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "multi-2", "scripts/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/skills"
    );

    // 4. Multi-repo board with `task.repo = None` uses cwd when cwd is one of the board's repos.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "multi-3", "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    // 5. Multi-repo board with `task.repo = None` errors clearly when cwd is an unrelated repo.
    stub.clear();
    let out = board(
        &home,
        &repo_ops,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "multi-3", "src/**"],
        "",
    );
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("github.com/acme/ops")
            && err.contains("multi-3")
            && err.contains("board multi")
            && err.contains("github.com/acme/web")
            && err.contains("github.com/acme/skills")
            && err.contains("--dir"),
        "{err}"
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 6. Explicit `--dir` still overrides `--task` repo inference.
    stub.clear();
    let repo_ops_str = repo_ops.to_string_lossy().into_owned();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &[
            "lease",
            "--task",
            "dotfiles-1207",
            "--dir",
            &repo_ops_str,
            "deploy/**",
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/ops"
    );

    // 7. Repo-less board (`empty`) falls back to cwd when `--board` is omitted, and still
    //    errors when `--board empty` is passed explicitly.
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "empty-1", "src/**"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stub.requests_to("POST /v1/leases")[0].body["repo"],
        "github.com/acme/web"
    );

    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--board", "empty", "--task", "empty-1", "src/**"],
        "",
    );
    assert!(!out.status.success());
    assert!(stderr(&out).contains("lists no repos"), "{}", stderr(&out));
    assert!(stub.requests_to("POST /v1/leases").is_empty());

    // 8. A file named `list` in cwd does not exempt `board lease --task dotfiles-1207 list`
    //    because the lease targets `dotfiles`, not cwd (`web`).
    std::fs::write(repo_web.join("list"), "web local file\n").unwrap();
    stub.clear();
    let out = board(
        &home,
        &repo_web,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "--task", "dotfiles-1207", "list"],
        "",
    );
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("looks like a subcommand"),
        "{}",
        stderr(&out)
    );
    assert!(stub.requests_to("POST /v1/leases").is_empty());
}

#[test]
fn lease_overlap_reports_tracked_files_matching_both_globs_or_none() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::process::{Command, Stdio};

    let dir = tempfile::tempdir().unwrap();
    let stub = Stub::start();
    let home = home_for(dir.path(), &stub.url);
    let repo = git_repo(dir.path(), "git@github.com:acme/guwen.git");

    std::fs::create_dir_all(repo.join("research/texts")).unwrap();
    std::fs::create_dir_all(repo.join("research/scripts")).unwrap();
    std::fs::write(repo.join("research/texts/shiji.md"), "# shiji\n").unwrap();
    std::fs::write(repo.join("research/scripts/search.py"), "# py\n").unwrap();
    // Untracked file matching both globs must not be reported as a tracked match.
    std::fs::write(repo.join("research/texts/search_untracked.md"), "# tmp\n").unwrap();
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args([
                "add",
                "research/texts/shiji.md",
                "research/scripts/search.py"
            ])
            .status()
            .unwrap()
            .success()
    );

    stub.on(
        &format!("GET /v1/agents/{}", enc(ME)),
        agent_fixture(ME, DEVICE, AgentState::Running),
    );
    let mut peer = agent_fixture(PEER, DEVICE, AgentState::Running);
    peer.handle = "t3:3333".into();
    stub.on(&format!("GET /v1/agents/{}", enc(PEER)), peer);
    stub.on(
        "GET /v1/boards/guwen",
        board_fixture("guwen", &["github.com/acme/guwen"]),
    );
    for (id, title) in [("guwen-29", "Texts"), ("guwen-33", "Search")] {
        stub.on(
            &format!("GET /v1/tasks/{id}"),
            TaskDetail {
                task: task_fixture(id, title),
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
    }

    let now = Utc::now();
    let mut mine = lease(90, ME, Some("guwen-29"), "research/texts/*.md");
    mine.repo = "github.com/acme/guwen".into();
    mine.created_at = Some(now);
    let mut theirs = lease(52, PEER, Some("guwen-33"), "research/**/search*");
    theirs.repo = "github.com/acme/guwen".into();
    theirs.created_at = Some(now - TimeDelta::minutes(5));
    stub.on(
        "POST /v1/leases",
        LeaseResult {
            leases: vec![mine],
            conflicts: vec![theirs],
            later_conflicts: vec![],
            warning: None,
        },
    );

    let call_mcp_lease_paths = || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_board"))
            .arg("mcp")
            .current_dir(&repo)
            .env("BOARD_HOME", &home)
            .env("BOARD_DEVICE", DEVICE)
            .env("BOARD_TOKEN", TOKEN)
            .env("T3CODE_THREAD_ID", "thread-1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout_reader = BufReader::new(child.stdout.take().unwrap());
        let init = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"}
            }
        });
        writeln!(stdin, "{init}").unwrap();
        writeln!(
            stdin,
            "{}",
            serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
        )
        .unwrap();
        writeln!(
            stdin,
            "{}",
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "lease_paths",
                    "arguments": {"globs": ["research/texts/*.md"], "task": "guwen-29"}
                }
            })
        )
        .unwrap();
        stdin.flush().unwrap();
        drop(stdin);
        let mut line = String::new();
        let mut mcp_text = String::new();
        while stdout_reader.read_line(&mut line).unwrap() > 0 {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line)
                && v["id"] == 2
            {
                mcp_text = v["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                break;
            }
            line.clear();
        }
        let _ = child.wait();
        mcp_text
    };

    // 1. No tracked file matches both globs (CLI + MCP lease_paths).
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "research/texts/*.md", "--task", "guwen-29"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains("(possible overlap; no current file matches both)")
            && text.contains(
                "earlier lease holds (t3:3333 on guwen-33): note the overlap and go on unless you will create a file matching their lease"
            ),
        "{text}"
    );
    assert!(!text.contains("search_untracked.md"), "{text}");
    let mcp_none = call_mcp_lease_paths();
    assert!(
        mcp_none.contains("(possible overlap; no current file matches both)"),
        "{mcp_none}"
    );

    // 2. One tracked file matches both globs (CLI + MCP lease_paths).
    std::fs::write(repo.join("research/texts/search.md"), "# search\n").unwrap();
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["add", "research/texts/search.md"])
            .status()
            .unwrap()
            .success()
    );
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "research/texts/*.md", "--task", "guwen-29"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains("(matching file: research/texts/search.md)")
            && text
                .contains("earlier lease holds (t3:3333 on guwen-33): stop or narrow your globs"),
        "{text}"
    );
    let mcp_one = call_mcp_lease_paths();
    assert!(
        mcp_one.contains("(matching file: research/texts/search.md)"),
        "{mcp_one}"
    );

    // 3. More than 5 tracked files match both globs -> names first 5 and summarizes the rest.
    for i in 1..=6 {
        let name = format!("research/texts/search_{i}.md");
        std::fs::write(repo.join(&name), "# s\n").unwrap();
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(["add", &name])
                .status()
                .unwrap()
                .success()
        );
    }
    let out = board(
        &home,
        &repo,
        &[("T3CODE_THREAD_ID", "thread-1")],
        &["lease", "research/texts/*.md", "--task", "guwen-29"],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains(
            "(matching 7 files: research/texts/search.md, research/texts/search_1.md, research/texts/search_2.md, research/texts/search_3.md, research/texts/search_4.md (+2 more))"
        ),
        "{text}"
    );
    assert!(!text.contains("search_5.md"), "{text}");
}
