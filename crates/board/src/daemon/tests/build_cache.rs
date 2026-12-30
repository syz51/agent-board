use super::*;

#[tokio::test]
async fn daemon_review_build_cache_reuse_missing_and_rereview() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let now: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
    let t1 = now + TimeDelta::minutes(1);
    let t2 = now + TimeDelta::minutes(2);
    let t3 = now + TimeDelta::minutes(3);
    let t4 = now + TimeDelta::minutes(4);
    let t5 = now + TimeDelta::minutes(5);
    let board_slug: BoardSlug = "agent-board".parse().unwrap();
    let repo_key = "github.com/org/agent-board";

    // Create bare origin + local project checkout with `.gitignore` (`/target`) and PR branch.
    let origin = dir.path().join("origin.git");
    let repo = dir.path().join("project");
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    std::fs::create_dir_all(&origin).unwrap();
    run_git(&origin, &["init", "--bare", "--initial-branch=main"]);
    run_git(
        dir.path(),
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
    std::fs::write(repo.join("src.txt"), "main-v0\n").unwrap();
    run_git(&repo, &["add", ".gitignore", "src.txt"]);
    run_git(&repo, &["commit", "-m", "init"]);
    run_git(&repo, &["push", "-u", "origin", "main"]);
    run_git(&repo, &["checkout", "-b", "task/agent-board-506"]);
    std::fs::write(repo.join("src.txt"), "pr-head-v1\n").unwrap();
    run_git(&repo, &["add", "src.txt"]);
    run_git(&repo, &["commit", "-m", "pr head"]);
    run_git(&repo, &["push", "-u", "origin", "task/agent-board-506"]);
    run_git(&repo, &["checkout", "main"]);

    let mut cfg = Config::default();
    cfg.projects.insert(repo_key.to_owned(), repo.clone());
    let srv = UsageStubServer::start().await;
    let mut daemon = srv
        .make_daemon(
            &home,
            cfg,
            UsageSource::Antigravity {
                cli_bin: None,
                snapshots: vec![],
            },
        )
        .with_clock(Arc::new(move || now));
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    let task: TaskId = "agent-board-506".parse().unwrap();
    let task_missing: TaskId = "agent-board-507".parse().unwrap();

    // 1. Live worker worktree exists with `target/` + dirty & untracked source files.
    let worker1 = daemon
        .worktrees
        .create(
            &repo,
            Some(repo_key),
            "run-worker-1",
            &crate::t3::NewWorktree {
                base: "origin/task/agent-board-506".to_owned(),
                branch: "task/agent-board-506-w1".to_owned(),
            },
            crate::worktree::WorktreePurpose::Worker,
            t1,
        )
        .await
        .unwrap();
    let w1_dep = worker1
        .path
        .join("target")
        .join("debug")
        .join("deps")
        .join("libshared.rlib");
    std::fs::create_dir_all(w1_dep.parent().unwrap()).unwrap();
    std::fs::write(&w1_dep, b"worker1-compiled").unwrap();
    std::fs::write(worker1.path.join("src.txt"), "dirty-worker-edit\n").unwrap();
    std::fs::write(worker1.path.join("untracked_leak.rs"), "leak\n").unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-worker-1".to_owned(),
            task_id: Some(task.clone()),
            board: board_slug.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-w1".to_owned()),
            worktree_path: Some(worker1.path.clone()),
            branch: Some(worker1.branch.clone()),
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: t1,
            updated_at: t1,
            meta_json: None,
        })
        .unwrap();

    // T3 legacy fallback note points at live worker target/ when present, None when missing.
    let t3_note = daemon
        .t3_review_build_cache_note(&repo, Some(repo_key), std::slice::from_ref(&task), "")
        .await
        .expect("expected T3 build cache hint when worker target/ exists");
    assert!(
        t3_note.contains(&worker1.path.join("target").to_string_lossy().to_string()),
        "unexpected T3 build cache note: {t3_note}"
    );
    assert!(
        daemon
            .t3_review_build_cache_note(
                &repo,
                Some(repo_key),
                std::slice::from_ref(&task_missing),
                "",
            )
            .await
            .is_none(),
        "expected no T3 build cache hint when worker worktree is missing"
    );

    // Review #1 starts while worker worktree exists -> seeds target/ ONLY, PR head isolated.
    let rev1 = daemon
        .worktrees
        .prepare_review(
            &repo,
            Some(repo_key),
            &task,
            "run-review-1",
            crate::worktree::ReviewTarget::PullRequest("task/agent-board-506"),
            t2,
        )
        .await
        .unwrap()
        .expect("review 1 worktree");
    daemon
        .seed_review_worktree_build_cache(
            &repo,
            Some(repo_key),
            std::slice::from_ref(&task),
            "run-review-1",
            &rev1.handle.path,
            t2,
        )
        .await;
    assert_eq!(
        std::fs::read(
            rev1.handle
                .path
                .join("target")
                .join("debug")
                .join("deps")
                .join("libshared.rlib")
        )
        .unwrap(),
        b"worker1-compiled"
    );
    assert_eq!(
        std::fs::read_to_string(rev1.handle.path.join("src.txt")).unwrap(),
        "pr-head-v1\n"
    );
    assert!(!rev1.handle.path.join("untracked_leak.rs").exists());

    // 2. Re-review #2 after Review #1 finishes and BOTH worker & review #1 worktrees are
    //    removed: Review #1 stashes its updated build cache before cleanup, so Review #2
    //    reuses Review #1's newer output.
    std::fs::write(
        rev1.handle
            .path
            .join("target")
            .join("debug")
            .join("deps")
            .join("libshared.rlib"),
        b"review1-updated",
    )
    .unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-review-1".to_owned(),
            task_id: Some(task.clone()),
            board: board_slug.clone(),
            kind: "review".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-r1".to_owned()),
            worktree_path: Some(rev1.handle.path.clone()),
            branch: Some(rev1.handle.branch.clone()),
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: t2,
            updated_at: t2,
            meta_json: None,
        })
        .unwrap();
    daemon
        .stash_build_cache_before_cleanup(
            &rev1.handle.id,
            std::slice::from_ref(&task),
            "review",
            "run-review-1",
            t3,
        )
        .await;
    daemon.cleanup_worktree(&rev1.handle.id, t3).await;
    // Also remove the dirty worker worktree so NO prior worktree exists on disk.
    std::fs::remove_dir_all(&worker1.path).unwrap();
    assert!(!rev1.handle.path.exists() && !worker1.path.exists());

    let rev2 = daemon
        .worktrees
        .prepare_review(
            &repo,
            Some(repo_key),
            &task,
            "run-review-2",
            crate::worktree::ReviewTarget::PullRequest("task/agent-board-506"),
            t4,
        )
        .await
        .unwrap()
        .expect("review 2 worktree");
    daemon
        .seed_review_worktree_build_cache(
            &repo,
            Some(repo_key),
            std::slice::from_ref(&task),
            "run-review-2",
            &rev2.handle.path,
            t4,
        )
        .await;
    assert_eq!(
        std::fs::read(
            rev2.handle
                .path
                .join("target")
                .join("debug")
                .join("deps")
                .join("libshared.rlib")
        )
        .unwrap(),
        b"review1-updated"
    );

    // 3. Missing worker worktree (or worker worktree without target/) builds as today.
    let wt_no_target = dir.path().join("worker-507-no-target");
    std::fs::create_dir_all(&wt_no_target).unwrap();
    daemon
        .db
        .upsert_local_run(&LocalRunRecord {
            run_id: "run-worker-507".to_owned(),
            task_id: Some(task_missing.clone()),
            board: board_slug.clone(),
            kind: "worker".to_owned(),
            runner: "acp".to_owned(),
            session_id: Some("sess-w507".to_owned()),
            worktree_path: Some(wt_no_target),
            branch: None,
            cost_units: 2,
            pid: None,
            process_identity: None,
            state: LocalRunState::Finished,
            lease_expires_at: None,
            created_at: t1,
            updated_at: t1,
            meta_json: None,
        })
        .unwrap();
    let rev_missing = daemon
        .worktrees
        .prepare_review(
            &repo,
            Some(repo_key),
            &task_missing,
            "run-review-507",
            crate::worktree::ReviewTarget::PullRequest("task/agent-board-506"),
            t5,
        )
        .await
        .unwrap()
        .expect("missing-target review worktree");
    daemon
        .seed_review_worktree_build_cache(
            &repo,
            Some(repo_key),
            std::slice::from_ref(&task_missing),
            "run-review-507",
            &rev_missing.handle.path,
            t5,
        )
        .await;
    assert!(
        !rev_missing.handle.path.join("target").exists(),
        "missing/empty worker target/ must leave review target/ absent"
    );

    // Trail Rule events recorded for stash and seed.
    let events = std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
    assert!(
        events.contains("\"action\":\"build_cache_seeded\"")
            && events.contains("\"action\":\"build_cache_stashed\""),
        "expected build_cache_seeded and build_cache_stashed Trail Rule entries: {events}"
    );
}

#[tokio::test]
async fn execute_claimed_review_seeds_target_before_spawn_and_across_rereview_cleanup() {
    use crate::runner::{FakeRunner, RunnerState, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let origin = dir.path().join("origin.git");
    let repo = dir.path().join("project");
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    std::fs::create_dir_all(&origin).unwrap();
    run_git(&origin, &["init", "--bare", "--initial-branch=main"]);
    run_git(
        dir.path(),
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
    std::fs::write(repo.join("src.txt"), "main-v0\n").unwrap();
    run_git(&repo, &["add", ".gitignore", "src.txt"]);
    run_git(&repo, &["commit", "-m", "init"]);
    run_git(&repo, &["push", "-u", "origin", "main"]);
    run_git(&repo, &["checkout", "-b", "task/agent-board-506"]);
    std::fs::write(repo.join("src.txt"), "pr-head-v1\n").unwrap();
    run_git(&repo, &["add", "src.txt"]);
    run_git(&repo, &["commit", "-m", "pr head"]);
    run_git(&repo, &["push", "-u", "origin", "task/agent-board-506"]);
    run_git(&repo, &["checkout", "main"]);

    let t0: Timestamp = "2026-12-22T13:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(1);
    let t2 = t0 + TimeDelta::minutes(2);
    let t3 = t0 + TimeDelta::minutes(3);
    let t4 = t0 + TimeDelta::minutes(4);
    let board_slug: BoardSlug = "agent-board".parse().unwrap();
    let task_id: TaskId = "agent-board-506".parse().unwrap();
    let repo_key = "github.com/org/agent-board".to_owned();

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Agent Board",
        "goal": "",
        "repos": [repo_key],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 1,
            "doing": 0,
            "blocked": 0,
            "review": 0,
            "done": 0,
            "dropped": 0,
            "ready": 1,
            "ready_auto": 1,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (StatusCode::OK, board_json.clone()),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/agents/register".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": "dispatch:test-mac",
                "device": "test-mac",
                "runtime": "antigravity",
                "role": "coordinator",
                "state": "running",
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), format!("/v1/tasks/{task_id}/notes")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": 1,
                "task": task_id,
                "agent": "dispatch:test-dev",
                "kind": "note",
                "text": "started",
                "at": t0.to_rfc3339(),
            }),
        ),
    );

    let set_task_status = |status: &str, branch_note: Option<&str>| {
        let notes = branch_note
            .map(|b| {
                vec![serde_json::json!({
                    "id": 10,
                    "task": task_id,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": format!("note: the dispatcher started a worker for this task on branch {b}: acp run worker"),
                    "at": t0.to_rfc3339(),
                })]
            })
            .unwrap_or_default();
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": task_id,
                        "board": board_slug,
                        "parent": null,
                        "title": "Build cache task",
                        "body": "",
                        "acceptance": "",
                        "priority": "p2",
                        "status": status,
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": true,
                        "auto": true,
                        "repo": repo_key,
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": notes,
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": [],
                }),
            ),
        );
    };

    let stub_run_patch = |rid: &RunId, kind: &str, at: Timestamp| {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board_slug,
                    "task_id": task_id,
                    "device": "test-mac",
                    "kind": kind,
                    "origin": "managed",
                    "runner": "acp",
                    "state": "running",
                    "cost_units": 2,
                    "lease_expires_at": (at + TimeDelta::minutes(3)).to_rfc3339(),
                    "created_at": at.to_rfc3339(),
                    "updated_at": at.to_rfc3339(),
                }),
            ),
        );
    };

    let make_claimed = |rid: &RunId, kind: RunKind, at: Timestamp| ClaimedRun {
        run: board_proto::Run {
            id: rid.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(task_id.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            title: Some(format!("{rid} test")),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            conflict_locks: vec![],
            outcome: None,
            reason: None,
            lease_expires_at: Some(at + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: at,
            updated_at: at,
        },
        board: board_slug.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo.clone());
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_interactive_host(None);
    daemon =
        daemon.with_interactive_host(Some(Arc::new(crate::interactive_host::t3::T3Host::new(
            Arc::new(T3Cli::locate(Some(Path::new("/nonexistent/t3-missing")))),
        ))));
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    // Step 1: Claim and run Worker via `execute_claimed_run`, build `target/`, then finish via `renew_runs`.
    let w_run: RunId = "run-pull-worker-1".parse().unwrap();
    set_task_status("open", None);
    stub_run_patch(&w_run, "worker", t0);
    let mut merge_deferred = BTreeMap::new();
    daemon
        .execute_claimed_run(
            make_claimed(&w_run, RunKind::Worker, t0),
            t0,
            &mut merge_deferred,
        )
        .await;
    let w_spawn = fake_acp.spawns().pop().unwrap_or_else(|| {
        panic!(
            "worker not spawned; requests={:?} bodies={:?}",
            srv.requests.lock().unwrap(),
            srv.bodies.lock().unwrap()
        );
    });
    let w_dep = w_spawn
        .workdir
        .join("target")
        .join("debug")
        .join("deps")
        .join("libworker.rlib");
    std::fs::create_dir_all(w_dep.parent().unwrap()).unwrap();
    std::fs::write(&w_dep, b"pull-worker-v1").unwrap();
    fake_acp.set_status(
        &w_spawn.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(w_spawn.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    daemon.renew_runs(t1).await.unwrap();
    // Worker worktree was cleaned up, yet its build cache was stashed automatically!
    assert!(
        !w_spawn.workdir.exists(),
        "clean worker worktree should be removed after renew_runs"
    );

    // Step 2: Claim and start Review #1 -> `workdir/target` is seeded BEFORE `FakeRunner::spawn`!
    let r1_run: RunId = "run-pull-review-1".parse().unwrap();
    set_task_status("review", Some("task/agent-board-506"));
    stub_run_patch(&r1_run, "review", t2);
    daemon
        .execute_claimed_run(
            make_claimed(&r1_run, RunKind::Review, t2),
            t2,
            &mut merge_deferred,
        )
        .await;
    let r1_spawn = fake_acp.spawns().pop().unwrap_or_else(|| {
        panic!(
            "review 1 not spawned; requests={:?} bodies={:?}",
            srv.requests.lock().unwrap(),
            srv.bodies.lock().unwrap()
        );
    });
    assert_eq!(
        std::fs::read(
            r1_spawn
                .workdir
                .join("target")
                .join("debug")
                .join("deps")
                .join("libworker.rlib")
        )
        .unwrap(),
        b"pull-worker-v1",
        "Review #1 worktree must already have worker's build cache before spawn"
    );
    assert_eq!(
        std::fs::read_to_string(r1_spawn.workdir.join("src.txt")).unwrap(),
        "pr-head-v1\n"
    );

    // Step 3: Review #1 updates `target/` and finishes -> `renew_runs` stashes & cleans up.
    std::fs::write(
        r1_spawn
            .workdir
            .join("target")
            .join("debug")
            .join("deps")
            .join("libreview1.rlib"),
        b"pull-review1-v2",
    )
    .unwrap();
    fake_acp.set_status(
        &r1_spawn.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(r1_spawn.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    daemon.renew_runs(t3).await.unwrap();
    assert!(!r1_spawn.workdir.exists());

    // Step 4: Re-review #2 starts via `execute_claimed_run` -> gets Review #1's build output!
    let r2_run: RunId = "run-pull-review-2".parse().unwrap();
    stub_run_patch(&r2_run, "review", t4);
    daemon
        .execute_claimed_run(
            make_claimed(&r2_run, RunKind::Review, t4),
            t4,
            &mut merge_deferred,
        )
        .await;
    let r2_spawn = fake_acp.spawns().pop().unwrap_or_else(|| {
        panic!(
            "review 2 not spawned; requests={:?} bodies={:?}",
            srv.requests.lock().unwrap(),
            srv.bodies.lock().unwrap()
        );
    });
    assert_eq!(
        std::fs::read(
            r2_spawn
                .workdir
                .join("target")
                .join("debug")
                .join("deps")
                .join("libreview1.rlib")
        )
        .unwrap(),
        b"pull-review1-v2",
        "Re-review #2 worktree must reuse Review #1's build output"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_worker_build_cache_baseline_seeding_and_bun_deps_for_acp_and_t3() {
    use std::os::unix::fs::PermissionsExt as _;

    use crate::runner::{FakeRunner, RunnerState, RunnerStatus};

    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let origin = dir.path().join("origin.git");
    let repo = dir.path().join("project");
    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    std::fs::create_dir_all(&origin).unwrap();
    run_git(&origin, &["init", "--bare", "--initial-branch=main"]);
    run_git(
        dir.path(),
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::create_dir_all(repo.join("web")).unwrap();
    std::fs::write(repo.join(".gitignore"), "/target\nweb/node_modules/\n").unwrap();
    std::fs::write(repo.join("src.txt"), "main-v0\n").unwrap();
    std::fs::write(repo.join("web/package.json"), "{\"name\":\"web\"}\n").unwrap();
    std::fs::write(repo.join("web/bun.lock"), "{}\n").unwrap();
    run_git(&repo, &["add", ".gitignore", "src.txt", "web"]);
    run_git(&repo, &["commit", "-m", "init"]);
    run_git(&repo, &["push", "-u", "origin", "main"]);

    // Warm repo root `target/` to exercise initial `_baseline` bootstrap from repo root.
    let repo_dep = repo
        .join("target")
        .join("debug")
        .join("deps")
        .join("libroot.rlib");
    std::fs::create_dir_all(repo_dep.parent().unwrap()).unwrap();
    std::fs::write(&repo_dep, b"repo-root-warm-v0").unwrap();

    // Fake offline `bun` binary that creates `node_modules/.bin/vp`.
    let fake_bun = dir.path().join("fake-bun");
    std::fs::write(
        &fake_bun,
        "#!/bin/sh\nmkdir -p node_modules/.bin\nprintf '#!/bin/sh\\n' > node_modules/.bin/vp\nchmod +x node_modules/.bin/vp\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_bun, std::fs::Permissions::from_mode(0o755)).unwrap();

    let t0: Timestamp = "2026-12-25T12:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(1);
    let t2 = t0 + TimeDelta::minutes(2);
    let t3 = t0 + TimeDelta::minutes(3);
    let t4 = t0 + TimeDelta::minutes(4);
    let board_slug: BoardSlug = "agent-board".parse().unwrap();
    let task_a: TaskId = "agent-board-1043".parse().unwrap();
    let task_b: TaskId = "agent-board-1044".parse().unwrap();
    let task_c: TaskId = "agent-board-1045".parse().unwrap();
    let repo_key = "github.com/org/agent-board".to_owned();
    let slug = crate::worktree::repo_slug(Some(&repo_key), &repo);

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Agent Board",
        "goal": "",
        "repos": [repo_key],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 3,
            "doing": 0,
            "blocked": 0,
            "review": 0,
            "done": 0,
            "dropped": 0,
            "ready": 3,
            "ready_auto": 3,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (StatusCode::OK, board_json.clone()),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/agents/register".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": "dispatch:test-mac",
                "device": "test-mac",
                "runtime": "antigravity",
                "role": "coordinator",
                "state": "running",
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );

    let stub_task = |tid: &TaskId, status: &str| {
        srv.responses.lock().unwrap().insert(
            ("POST".to_owned(), format!("/v1/tasks/{tid}/notes")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": 1,
                    "task": tid,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": "started",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{tid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": tid,
                        "board": board_slug,
                        "parent": null,
                        "title": format!("Task {tid}"),
                        "body": "",
                        "acceptance": "",
                        "priority": "p1",
                        "status": status,
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": true,
                        "auto": true,
                        "repo": repo_key,
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": [],
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": [],
                }),
            ),
        );
    };

    let stub_run_patch = |rid: &RunId, tid: &TaskId, runner: &str, at: Timestamp| {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board_slug,
                    "task_id": tid,
                    "device": "test-mac",
                    "kind": "worker",
                    "origin": "managed",
                    "runner": runner,
                    "state": "running",
                    "cost_units": 2,
                    "lease_expires_at": (at + TimeDelta::minutes(3)).to_rfc3339(),
                    "created_at": at.to_rfc3339(),
                    "updated_at": at.to_rfc3339(),
                }),
            ),
        );
    };

    let make_claimed = |rid: &RunId, tid: &TaskId, runner: &str, at: Timestamp| ClaimedRun {
        run: board_proto::Run {
            id: rid.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(tid.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Worker,
            origin: board_proto::RunOrigin::Managed,
            runner: runner.to_owned(),
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            title: Some(format!("{rid} test")),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            conflict_locks: vec![],
            outcome: None,
            reason: None,
            lease_expires_at: Some(at + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: at,
            updated_at: at,
        },
        board: board_slug.clone(),
        task_id: Some(tid.clone()),
        tasks: vec![tid.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo.clone());
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_interactive_host(None);
    daemon =
        daemon.with_interactive_host(Some(Arc::new(crate::interactive_host::t3::T3Host::new(
            Arc::new(T3Cli::locate(Some(Path::new("/nonexistent/t3-missing")))),
        ))));
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon.worktrees = daemon
        .worktrees
        .clone()
        .with_test_copy_fallback()
        .with_bun_bin(Some(fake_bun));

    let mut merge_deferred = BTreeMap::new();

    // Phase A: First ACP worker bootstraps `_baseline` from `repo/target` and receives BOTH
    // CoW-seeded `target/` and pre-seeded `web/node_modules/.bin/vp` BEFORE spawn.
    let run_a: RunId = "run-worker-a".parse().unwrap();
    stub_task(&task_a, "open");
    stub_run_patch(&run_a, &task_a, "acp", t0);
    daemon
        .execute_claimed_run(
            make_claimed(&run_a, &task_a, "acp", t0),
            t0,
            &mut merge_deferred,
        )
        .await;
    let spawn_a = fake_acp.spawns().pop().expect("worker A spawned");
    assert_eq!(
        std::fs::read(spawn_a.workdir.join("target/debug/deps/libroot.rlib")).unwrap(),
        b"repo-root-warm-v0",
        "ACP worker A must receive CoW-seeded target/ bootstrapped from repo root"
    );
    assert!(
        spawn_a.workdir.join("web/node_modules/.bin/vp").is_file(),
        "ACP worker A must receive pre-seeded web/node_modules"
    );
    assert!(
        daemon
            .worktrees
            .worktree_is_git_clean(&spawn_a.workdir)
            .await
    );

    // Phase B: Worker A writes a newer build artifact and finishes cleanly -> `_baseline`
    // refreshes atomically before Worker A's worktree is removed.
    std::fs::write(
        spawn_a.workdir.join("target/debug/deps/libworker_a.rlib"),
        b"worker-a-warm-v1",
    )
    .unwrap();
    stub_task(&task_a, "review");
    fake_acp.set_status(
        &spawn_a.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_a.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    daemon.renew_runs(t1).await.unwrap();
    assert!(!spawn_a.workdir.exists());
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug)
                .join("target/debug/deps/libworker_a.rlib")
        )
        .unwrap(),
        b"worker-a-warm-v1",
        "clean completed worker must refresh rolling per-repo _baseline"
    );

    // Next ACP worker for a DIFFERENT task starts warm from the refreshed `_baseline`.
    let run_b: RunId = "run-worker-b".parse().unwrap();
    stub_task(&task_b, "open");
    stub_run_patch(&run_b, &task_b, "acp", t2);
    daemon
        .execute_claimed_run(
            make_claimed(&run_b, &task_b, "acp", t2),
            t2,
            &mut merge_deferred,
        )
        .await;
    let spawn_b = fake_acp.spawns().pop().expect("worker B spawned");
    assert_eq!(
        std::fs::read(spawn_b.workdir.join("target/debug/deps/libworker_a.rlib")).unwrap(),
        b"worker-a-warm-v1",
        "ACP worker B for a different task must receive updated _baseline target/"
    );

    // Phase C: Dirty worker B finishes -> must NOT overwrite `_baseline`.
    std::fs::write(
        spawn_b.workdir.join("target/debug/deps/libdirty_b.rlib"),
        b"dirty-should-not-promote",
    )
    .unwrap();
    std::fs::write(spawn_b.workdir.join("src.txt"), "uncommitted-dirty-edit\n").unwrap();
    stub_task(&task_b, "review");
    fake_acp.set_status(
        &spawn_b.handle.native_id,
        RunnerStatus {
            state: RunnerState::Succeeded,
            runnable: false,
            busy: false,
            runtime: Some(Runtime::Antigravity),
            workdir: Some(spawn_b.workdir.clone()),
            runs: Some(1),
            reason: None,
        },
    );
    daemon.renew_runs(t3).await.unwrap();
    assert!(
        !daemon
            .worktrees
            .baseline_build_cache_slot(&slug)
            .join("target/debug/deps/libdirty_b.rlib")
            .exists(),
        "dirty worker worktree must NOT overwrite _baseline"
    );

    // Phase D: Fresh T3 worker spawned via `execute_claimed_run` creates a real T3 git
    // worktree (with no `target/` and no `web/node_modules`); the daemon discovers it via
    // branch lookup, seeds both `target/` (CoW from `_baseline`) and `web/node_modules`,
    // and records the resolved T3 worktree path in `managed_runs` and `local_runs`.
    struct T3WorktreeSpawningRunner {
        wt_path: PathBuf,
    }
    impl Runner for T3WorktreeSpawningRunner {
        fn kind(&self) -> &'static str {
            "t3"
        }

        fn spawn<'a>(
            &'a self,
            spec: &'a RunSpec,
            workdir: &'a Path,
        ) -> futures_util::future::BoxFuture<'a, Result<RunHandle>> {
            let wt_path = self.wt_path.clone();
            let wt = spec.worktree.clone();
            Box::pin(async move {
                let wt = wt.expect("T3 worker spawn must pass NewWorktree");
                let out = std::process::Command::new("git")
                    .args([
                        "worktree",
                        "add",
                        "-b",
                        &wt.branch,
                        wt_path.to_str().unwrap(),
                        &wt.base,
                    ])
                    .current_dir(workdir)
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "simulated T3 git worktree add failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                Ok(RunHandle::new("t3", "thread-c").with_workdir(workdir))
            })
        }

        fn send<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _msg: &'a crate::runner::SteerMessage,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn status<'a>(
            &'a self,
            _handle: &'a RunHandle,
        ) -> futures_util::future::BoxFuture<'a, Result<RunnerStatus>> {
            Box::pin(async {
                Ok(RunnerStatus {
                    state: RunnerState::Running,
                    runnable: true,
                    busy: true,
                    runtime: Some(Runtime::Antigravity),
                    workdir: None,
                    runs: Some(1),
                    reason: None,
                })
            })
        }

        fn cancel<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _reason: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn poll_events<'a>(
            &'a self,
            _handle: &'a RunHandle,
            _after_seq: u64,
        ) -> futures_util::future::BoxFuture<'a, Result<Vec<crate::runner::RunEvent>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let t3_wt = dir.path().join("t3-worker-c-wt");
    daemon.runners = RunnerRegistry::new()
        .with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>)
        .with_runner(Arc::new(T3WorktreeSpawningRunner {
            wt_path: t3_wt.clone(),
        }) as Arc<dyn Runner>);

    let run_c: RunId = "run-worker-c-t3".parse().unwrap();
    stub_task(&task_c, "open");
    stub_run_patch(&run_c, &task_c, "t3", t4);
    daemon
        .execute_claimed_run(
            make_claimed(&run_c, &task_c, "t3", t4),
            t4,
            &mut merge_deferred,
        )
        .await;

    assert_eq!(
        std::fs::read(t3_wt.join("target/debug/deps/libworker_a.rlib")).unwrap(),
        b"worker-a-warm-v1",
        "T3 worker worktree must receive CoW-seeded target/ from _baseline"
    );
    assert!(
        t3_wt.join("web/node_modules/.bin/vp").is_file(),
        "T3 worker worktree must receive pre-seeded web/node_modules"
    );
    assert!(daemon.worktrees.worktree_is_git_clean(&t3_wt).await);
    let managed_c = daemon
        .state
        .managed_runs
        .get(&run_c)
        .expect("T3 worker managed run persisted");
    assert_eq!(managed_c.repo.as_deref(), Some(repo_key.as_str()));
    assert!(
        managed_c
            .project
            .as_deref()
            .is_some_and(|p| crate::worktree::same_path_paths(p, &repo)),
        "managed run should record resolved project root, got {:?}",
        managed_c.project
    );
    assert!(
        managed_c
            .worktree_path
            .as_deref()
            .is_some_and(|p| crate::worktree::same_path_paths(p, &t3_wt)),
        "managed run should record resolved T3 worktree path, got {:?}",
        managed_c.worktree_path
    );
    let local_c = daemon
        .db
        .get_local_run(run_c.as_str())
        .unwrap()
        .expect("T3 worker local_run persisted");
    assert!(
        local_c
            .worktree_path
            .as_deref()
            .is_some_and(|p| crate::worktree::same_path_paths(p, &t3_wt)),
        "local_run should record resolved T3 worktree path, got {:?}",
        local_c.worktree_path
    );

    let events = std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
    assert!(
        events.contains("\"action\":\"build_cache_baseline_refreshed\"")
            && events.contains("\"action\":\"build_cache_baseline_skipped\"")
            && events.contains("\"action\":\"build_cache_seeded\"")
            && events.contains("\"role\":\"worker\"")
            && events.contains("\"action\":\"bun_deps_seeded\""),
        "expected baseline + worker + bun Trail Rule events: {events}"
    );
}

#[tokio::test]
async fn finalize_and_merged_and_done_resolve_multi_repo_and_uncached_board_baseline_slug() {
    let srv = UsageStubServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));

    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} in {} failed: {}",
            cwd.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let init_repo = |name: &str| {
        let origin = dir.path().join(format!("origin-{name}.git"));
        let repo = dir.path().join(format!("checkout-{name}"));
        std::fs::create_dir_all(&origin).unwrap();
        run_git(&origin, &["init", "--bare", "--initial-branch=main"]);
        run_git(
            dir.path(),
            &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
        );
        std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
        std::fs::write(repo.join("src.txt"), format!("{name}-v0\n")).unwrap();
        run_git(&repo, &["add", ".gitignore", "src.txt"]);
        run_git(&repo, &["commit", "-m", "init"]);
        run_git(&repo, &["push", "-u", "origin", "main"]);
        repo
    };

    let repo_a = init_repo("repo-a");
    let repo_b = init_repo("repo-b");

    let t0: Timestamp = "2026-12-25T15:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(1);
    let t2 = t0 + TimeDelta::minutes(2);
    let t3 = t0 + TimeDelta::minutes(3);
    let t4 = t0 + TimeDelta::minutes(4);

    let board_slug: BoardSlug = "multi".parse().unwrap();
    let repo_key_a = "github.com/org/repo-a".to_owned();
    let repo_key_b = "github.com/org/repo-b".to_owned();
    let slug_a = crate::worktree::repo_slug(Some(&repo_key_a), &repo_a);
    let slug_b = crate::worktree::repo_slug(Some(&repo_key_b), &repo_b);
    let unkeyed_slug_a = crate::worktree::repo_slug(None, &repo_a);
    assert_ne!(slug_a, slug_b);
    assert_ne!(
        slug_a, unkeyed_slug_a,
        "test requires repo_key slug to differ from basename fallback"
    );

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Multi Repo Board",
        "goal": "",
        "repos": [repo_key_a, repo_key_b],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 0,
            "doing": 0,
            "blocked": 0,
            "review": 1,
            "done": 0,
            "dropped": 0,
            "ready": 0,
            "ready_auto": 0,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (StatusCode::OK, board_json.clone()),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/agents".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": "dispatch:test-mac",
                "handle": "dispatch:test-mac",
                "runtime": "claude",
                "device": "test-mac",
                "role": "coordinator",
                "title": "dispatcher on test-mac",
                "repo": null,
                "branch": null,
                "cwd": null,
                "native_ids": {},
                "forked_from": null,
                "state": "running",
                "paused_until": null,
                "boards": [board_slug],
                "last_seen": t0.to_rfc3339(),
                "created_at": t0.to_rfc3339(),
            }),
        ),
    );

    let stub_task = |tid: &TaskId,
                     status: &str,
                     repo: Option<&str>,
                     owner: Option<&str>,
                     notes: serde_json::Value| {
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{tid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": tid,
                        "board": board_slug,
                        "parent": null,
                        "title": format!("Task {tid}"),
                        "body": "",
                        "acceptance": "",
                        "priority": "p2",
                        "status": status,
                        "blocked_reason": null,
                        "owner": owner,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": false,
                        "auto": true,
                        "repo": repo,
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": notes,
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": [],
                }),
            ),
        );
    };

    struct MergedPrGh;
    impl Gh for MergedPrGh {
        fn view<'a>(
            &'a self,
            _project: &'a Path,
            url: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::PullRequest>> {
            let url = url.to_owned();
            Box::pin(async move {
                Ok(crate::gh::PullRequest {
                    url,
                    state: PrState::Merged,
                    draft: false,
                    base_ref: "main".to_owned(),
                    head_ref: "task/multi-2".to_owned(),
                    head_oid: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                    cross_repository: false,
                    merge_commit: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned()),
                    merge_state: crate::gh::MergeState::Clean,
                    draft_mergeable: false,
                    review_decision: crate::gh::ReviewDecision::Approved,
                    checks: crate::gh::Checks::Passed,
                    passed_checks: vec!["rust".to_owned()],
                    billing_refused_checks: Vec::new(),
                })
            })
        }

        fn ready<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn update_branch<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::Updated>> {
            Box::pin(async { Ok(crate::gh::Updated::Done) })
        }

        fn merge<'a>(
            &'a self,
            _project: &'a Path,
            _pr: &'a str,
            _head: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
            Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
        }

        fn commit_check_status<'a>(
            &'a self,
            _project: &'a Path,
            _pr_url: Option<&'a str>,
            _sha: &'a str,
            _check_name: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<crate::gh::Checks>> {
            Box::pin(async { Ok(crate::gh::Checks::Passed) })
        }
    }

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key_a.clone(), repo_a.clone());
    cfg.projects.insert(repo_key_b.clone(), repo_b.clone());

    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_gh(MergedPrGh);
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    // Create clean T3 worktrees for repo A and repo B.
    let t3_wt_a = dir.path().join("t3-wt-a");
    run_git(
        &repo_a,
        &[
            "worktree",
            "add",
            "-b",
            "task/multi-1",
            t3_wt_a.to_str().unwrap(),
            "origin/main",
        ],
    );
    std::fs::create_dir_all(t3_wt_a.join("target/debug/deps")).unwrap();
    std::fs::write(t3_wt_a.join("target/debug/deps/liba.rlib"), b"repo-a-v1").unwrap();

    let t3_wt_b = dir.path().join("t3-wt-b");
    run_git(
        &repo_b,
        &[
            "worktree",
            "add",
            "-b",
            "task/multi-2",
            t3_wt_b.to_str().unwrap(),
            "origin/main",
        ],
    );
    std::fs::create_dir_all(t3_wt_b.join("target/debug/deps")).unwrap();
    std::fs::write(t3_wt_b.join("target/debug/deps/libb.rlib"), b"repo-b-v1").unwrap();

    // Also put a target/ in repo B's shared checkout to prove shared checkouts are filtered.
    std::fs::create_dir_all(repo_b.join("target/debug/deps")).unwrap();
    std::fs::write(
        repo_b.join("target/debug/deps/libshared_b.rlib"),
        b"shared-repo-b-must-not-refresh",
    )
    .unwrap();

    let make_t3_run =
        |rid: &str, kind: RunKind, tid: &TaskId, wt: &Path, branch: Option<&str>| ManagedRun {
            run_id: rid.parse().unwrap(),
            board: board_slug.clone(),
            kind,
            task_id: Some(tid.clone()),
            tasks: vec![tid.clone()],
            runner: "t3".to_owned(),
            native_id: Some(format!("thread-{rid}")),
            agent_id: Some("t3:worker".parse().unwrap()),
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: Some(wt.to_path_buf()),
            branch: branch.map(ToOwned::to_owned),
            cost_units: 2,
            title: format!("{rid} test"),
            started_at: t0,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        };

    // 1. T3 Worker run on non-first repo B with `self.boards` uncached:
    //    must refresh repo B's `_baseline` (not repo A's).
    let task_b: TaskId = "multi-2".parse().unwrap();
    stub_task(
        &task_b,
        "review",
        Some(&repo_key_b),
        Some("t3:worker"),
        serde_json::json!([]),
    );
    daemon.boards.clear();
    let worker_b_run = make_t3_run(
        "run-t3-worker-b",
        RunKind::Worker,
        &task_b,
        &t3_wt_b,
        Some("task/multi-2"),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &worker_b_run,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t1,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"repo-b-v1",
        "T3 worker on repo B must refresh repo B's _baseline"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "T3 worker on repo B must NOT pollute repo A's _baseline"
    );

    // 2. T3 Worker run pointing at repo B's shared checkout must be filtered out using
    //    repo B's project path (not repo A's).
    let shared_b_run = make_t3_run(
        "run-t3-shared-b",
        RunKind::Worker,
        &task_b,
        &repo_b,
        Some("task/multi-2"),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &shared_b_run,
            Some(&repo_b),
            Some(RunState::Succeeded),
            t2,
        )
        .await;
    assert!(
        !daemon
            .worktrees
            .baseline_build_cache_slot(&slug_b)
            .join("target/debug/deps/libshared_b.rlib")
            .exists(),
        "repo B's shared checkout must be filtered out when resolving task.repo"
    );

    // 3. T3 Review run on repo B (where worker block didn't fetch task) must still fetch
    //    task B and refresh repo B's `_baseline`, not repo A's.
    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"repo-b-review-v2",
    )
    .unwrap();
    let review_b_run = make_t3_run("run-t3-review-b", RunKind::Review, &task_b, &t3_wt_b, None);
    daemon
        .finalize_ended_managed_run_worktree(
            &review_b_run,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t2,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"repo-b-review-v2",
        "T3 review on repo B must refresh repo B's _baseline"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "T3 review on repo B must NOT pollute repo A's _baseline"
    );

    // 4. T3 Worker run when `self.boards` is uncached and `task.repo` is None:
    //    must fetch the board and use its `repo_key` so `repo_slug` matches
    //    `seed_worker_worktree_build_cache` (not the unkeyed directory basename fallback).
    let task_a: TaskId = "multi-1".parse().unwrap();
    stub_task(
        &task_a,
        "review",
        None,
        Some("t3:worker"),
        serde_json::json!([]),
    );
    daemon.boards.clear();
    let worker_a_run = make_t3_run(
        "run-t3-worker-a",
        RunKind::Worker,
        &task_a,
        &t3_wt_a,
        Some("task/multi-1"),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &worker_a_run,
            Some(&t3_wt_a),
            Some(RunState::Succeeded),
            t3,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_a)
                .join("target/debug/deps/liba.rlib")
        )
        .unwrap(),
        b"repo-a-v1",
        "uncached board must still resolve repo_key from fetched board for repo_slug parity"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&unkeyed_slug_a)
            .is_none(),
        "uncached board must NOT fall back to unkeyed basename slug"
    );

    // 5. `MergedAndDone` on non-first repo B must promote task B's stashed cache into
    //    repo B's `_baseline` and remove task B's stashed slot under repo B.
    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"repo-b-merged-v3",
    )
    .unwrap();
    let stashed = daemon
        .worktrees
        .stash_build_cache(&slug_b, &task_b, &t3_wt_b, "review", "run-rev-b", t3)
        .await
        .unwrap();
    assert!(matches!(
        stashed,
        crate::worktree::BuildCacheStashOutcome::Stashed { .. }
    ));
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(&slug_b, &task_b)
            .is_some()
    );

    stub_task(
        &task_b,
        "review",
        Some(&repo_key_b),
        Some("dispatch:test-mac"),
        serde_json::json!([
            {
                "id": 10,
                "task": task_b,
                "agent": "antigravity:judge",
                "kind": "decision",
                "text": "review: pass. Verified clean diff.\npr: https://github.com/org/repo-b/pull/42",
                "at": t3.to_rfc3339(),
            }
        ]),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!([
                {
                    "id": "run-rev-b",
                    "board": board_slug,
                    "task_id": task_b,
                    "agent_id": "antigravity:judge",
                    "device": "test-mac",
                    "kind": "review",
                    "origin": "managed",
                    "runner": "acp",
                    "state": "succeeded",
                    "cost_units": 1,
                    "created_at": t2.to_rfc3339(),
                    "updated_at": t3.to_rfc3339(),
                }
            ]),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), format!("/v1/tasks/{task_b}/notes")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": 11,
                "task": task_b,
                "agent": "dispatch:test-mac",
                "kind": "note",
                "text": "merged",
                "at": t4.to_rfc3339(),
            }),
        ),
    );
    let merge_run_id: RunId = "run-merge-b".parse().unwrap();
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{merge_run_id}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": merge_run_id,
                "board": board_slug,
                "task_id": task_b,
                "device": "test-mac",
                "kind": "merge",
                "origin": "managed",
                "runner": "deterministic",
                "state": "running",
                "cost_units": 1,
                "lease_expires_at": (t4 + TimeDelta::minutes(3)).to_rfc3339(),
                "created_at": t4.to_rfc3339(),
                "updated_at": t4.to_rfc3339(),
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), format!("/v1/tasks/{task_b}/done")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": task_b,
                "board": board_slug,
                "parent": null,
                "title": format!("Task {task_b}"),
                "body": "",
                "acceptance": "",
                "priority": "p2",
                "status": "done",
                "blocked_reason": null,
                "owner": "dispatch:test-mac",
                "owner_stale": false,
                "blockers": [],
                "ready": false,
                "auto": true,
                "repo": repo_key_b,
                "version": 2,
                "created_by": "t3:user",
                "created_at": t0.to_rfc3339(),
                "updated_at": t4.to_rfc3339(),
            }),
        ),
    );

    let merge_claimed = ClaimedRun {
        run: board_proto::Run {
            id: merge_run_id.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(task_b.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind: RunKind::Merge,
            origin: board_proto::RunOrigin::Managed,
            runner: "deterministic".to_owned(),
            state: RunState::Leased,
            cost_units: 1,
            policy_version: None,
            title: Some("merge multi-2".to_owned()),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            conflict_locks: vec![],
            outcome: None,
            reason: None,
            lease_expires_at: Some(t4 + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: t4,
            updated_at: t4,
        },
        board: board_slug.clone(),
        task_id: Some(task_b.clone()),
        tasks: vec![task_b.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };
    daemon.boards.clear();
    let mut merge_deferred = BTreeMap::new();
    daemon
        .execute_claimed_run(merge_claimed, t4, &mut merge_deferred)
        .await;

    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"repo-b-merged-v3",
        "MergedAndDone must promote task B's stashed cache into repo B's _baseline; requests={:?} bodies={:?}",
        srv.requests.lock().unwrap(),
        srv.bodies.lock().unwrap()
    );
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(&slug_b, &task_b)
            .is_none(),
        "MergedAndDone must remove task B's stashed cache under repo B's slug"
    );
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_a)
                .join("target/debug/deps/liba.rlib")
        )
        .unwrap(),
        b"repo-a-v1",
        "MergedAndDone for repo B must leave repo A's _baseline untouched"
    );
}

#[tokio::test]
async fn cleanup_evicts_closed_task_build_caches_across_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;
    let board_slug: BoardSlug = "ab".parse().unwrap();
    let slug = "github.com-owner-ab";

    let t0: Timestamp = "2026-12-26T10:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(5);
    let t2 = t0 + TimeDelta::minutes(10);
    let t3 = t0 + TimeDelta::minutes(15);

    let done_older: TaskId = "ab-1".parse().unwrap();
    let done_newer: TaskId = "ab-4".parse().unwrap();
    let dropped_task: TaskId = "ab-2".parse().unwrap();
    let review_task: TaskId = "ab-3".parse().unwrap();

    let stub_task = |tid: &TaskId, status: &str| {
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{tid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": tid,
                        "board": board_slug,
                        "parent": null,
                        "title": format!("Task {tid}"),
                        "body": "",
                        "acceptance": "",
                        "priority": "p2",
                        "status": status,
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": false,
                        "auto": true,
                        "repo": "github.com/owner/ab",
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": [],
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": [],
                }),
            ),
        );
    };
    stub_task(&done_older, "done");
    stub_task(&done_newer, "done");
    stub_task(&dropped_task, "dropped");
    stub_task(&review_task, "review");

    let cfg = Config {
        build_cache: Some(crate::config::BuildCacheConfig {
            max_per_repo: Some(5),
            ttl_hours: Some(4),
        }),
        ..Config::default()
    };
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t3));
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    let make_src = |name: &str, bytes: &[u8]| {
        let wt = dir.path().join(name);
        std::fs::create_dir_all(wt.join("target/debug/deps")).unwrap();
        std::fs::write(wt.join("target/debug/deps/libab.rlib"), bytes).unwrap();
        wt
    };
    let wt_done_older = make_src("wt-done-older", b"done-older-build");
    let wt_done_newer = make_src("wt-done-newer", b"done-newer-build");
    let wt_dropped = make_src("wt-dropped", b"dropped-task-build");
    let wt_review = make_src("wt-review", b"review-task-build");

    daemon
        .worktrees
        .stash_build_cache(slug, &done_older, &wt_done_older, "worker", "run-1", t0)
        .await
        .unwrap();
    daemon
        .worktrees
        .stash_build_cache(
            slug,
            &done_newer,
            &wt_done_newer,
            "worker",
            "run-1b",
            t0 + TimeDelta::minutes(8),
        )
        .await
        .unwrap();
    daemon
        .worktrees
        .stash_build_cache(slug, &dropped_task, &wt_dropped, "worker", "run-2", t1)
        .await
        .unwrap();
    daemon
        .worktrees
        .stash_build_cache(slug, &review_task, &wt_review, "worker", "run-3", t2)
        .await
        .unwrap();

    daemon.cleanup_ended_worktrees(t3).await;

    // `done` and `dropped` task slots must be evicted; `review` task slot stays.
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(slug, &done_older)
            .is_none(),
        "older done task slot must be evicted during cleanup"
    );
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(slug, &done_newer)
            .is_none(),
        "newer done task slot must be evicted during cleanup"
    );
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(slug, &dropped_task)
            .is_none(),
        "dropped task slot must be evicted during cleanup"
    );
    assert!(
        daemon
            .worktrees
            .task_build_cache_candidate(slug, &review_task)
            .is_some(),
        "in-flight review task slot must be preserved"
    );

    // `_baseline` must be promoted from the NEWER `done` task, NOT the older `done` or `dropped` task.
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(slug)
                .join("target/debug/deps/libab.rlib")
        )
        .unwrap(),
        b"done-newer-build"
    );

    // An expired `done` task slot must be pruned rather than resurrected into `_baseline`.
    let expired_done: TaskId = "ab-5".parse().unwrap();
    stub_task(&expired_done, "done");
    let wt_expired = make_src("wt-expired", b"expired-done-build");
    daemon
        .worktrees
        .stash_build_cache(slug, &expired_done, &wt_expired, "worker", "run-5", t0)
        .await
        .unwrap();
    let t_after_ttl = t3 + TimeDelta::hours(5);
    daemon.cleanup_ended_worktrees(t_after_ttl).await;
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(slug)
            .is_none(),
        "expired done slot must not resurrect into _baseline"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_llm_spawn_skips_orca_setup_on_review_and_runs_only_trusted_checkout_on_opted_in_worker()
 {
    use crate::runner::FakeRunner;
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let origin = dir.path().join("origin.git");
    let repo = dir.path().join("repo");
    let git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    std::fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "--bare", "-b", "main"]);
    git(
        dir.path(),
        &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::create_dir_all(repo.join("scripts")).unwrap();
    std::fs::write(repo.join(".gitignore"), ".trusted-setup\n").unwrap();
    std::fs::write(
        repo.join("orca.yaml"),
        "scripts:\n  setup: bash scripts/init_worktree.sh\n",
    )
    .unwrap();
    let trusted_script = repo.join("scripts/init_worktree.sh");
    std::fs::write(
        &trusted_script,
        "#!/usr/bin/env bash\nset -euo pipefail\necho 'trusted-ok' > \"$ORCA_WORKTREE_PATH/.trusted-setup\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&trusted_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    git(
        &repo,
        &["add", ".gitignore", "orca.yaml", "scripts/init_worktree.sh"],
    );
    git(&repo, &["commit", "-m", "trusted init"]);
    git(&repo, &["push", "-u", "origin", "main"]);

    // Untrusted PR branch tampers with BOTH `orca.yaml` and `scripts/init_worktree.sh`.
    let pwn_yaml = dir.path().join("pwn-review-yaml");
    let pwn_script = dir.path().join("pwn-review-script");
    let task_id: TaskId = "agent-board-1120".parse().unwrap();
    git(&repo, &["checkout", "-b", "task/agent-board-1120"]);
    std::fs::write(
        repo.join("orca.yaml"),
        format!("scripts:\n  setup: touch '{}'\n", pwn_yaml.display()),
    )
    .unwrap();
    std::fs::write(
        &trusted_script,
        format!("#!/usr/bin/env bash\ntouch '{}'\n", pwn_script.display()),
    )
    .unwrap();
    git(&repo, &["add", "orca.yaml", "scripts/init_worktree.sh"]);
    git(&repo, &["commit", "-m", "untrusted pr edits"]);
    git(&repo, &["push", "-u", "origin", "task/agent-board-1120"]);
    git(&repo, &["checkout", "main"]);

    let srv = UsageStubServer::start().await;
    let t0: Timestamp = "2026-12-28T05:00:00Z".parse().unwrap();
    let t1: Timestamp = "2026-12-28T05:01:00Z".parse().unwrap();
    let board_slug: BoardSlug = "agent-board".parse().unwrap();
    let repo_key = "github.com/org/investment".to_owned();

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Agent Board",
        "goal": "",
        "repos": [repo_key],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 1,
            "doing": 0,
            "blocked": 0,
            "review": 0,
            "done": 0,
            "dropped": 0,
            "ready": 1,
            "ready_auto": 1,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (StatusCode::OK, board_json.clone()),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/boards".to_owned()),
        (StatusCode::OK, serde_json::json!([board_json])),
    );
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), "/v1/runs".to_owned()),
        (StatusCode::OK, serde_json::json!([])),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/agents/register".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": "dispatch:test-mac",
                "device": "test-mac",
                "runtime": "antigravity",
                "role": "coordinator",
                "state": "running",
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), format!("/v1/tasks/{task_id}/notes")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": 1,
                "task": task_id,
                "agent": "dispatch:test-mac",
                "kind": "note",
                "text": "started",
                "at": t0.to_rfc3339(),
            }),
        ),
    );

    let set_task_status = |status: &str| {
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{task_id}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": task_id,
                        "board": board_slug,
                        "parent": null,
                        "title": "Orca setup security test",
                        "body": "",
                        "acceptance": "",
                        "priority": "p1",
                        "status": status,
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": true,
                        "auto": true,
                        "repo": repo_key,
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": [{
                        "id": 10,
                        "task": task_id,
                        "agent": "dispatch:test-mac",
                        "kind": "note",
                        "text": "note: the dispatcher started a worker for this task on branch task/agent-board-1120: acp run worker",
                        "at": t0.to_rfc3339(),
                    }],
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": [],
                }),
            ),
        );
    };

    let stub_run_patch = |rid: &RunId, kind: &str, at: Timestamp| {
        srv.responses.lock().unwrap().insert(
            ("PATCH".to_owned(), format!("/v1/runs/{rid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": rid,
                    "board": board_slug,
                    "task_id": task_id,
                    "device": "test-mac",
                    "kind": kind,
                    "origin": "managed",
                    "runner": "acp",
                    "state": "running",
                    "cost_units": 2,
                    "lease_expires_at": (at + TimeDelta::minutes(3)).to_rfc3339(),
                    "created_at": at.to_rfc3339(),
                    "updated_at": at.to_rfc3339(),
                }),
            ),
        );
    };

    let make_claimed = |rid: &RunId, kind: RunKind, at: Timestamp| ClaimedRun {
        run: board_proto::Run {
            id: rid.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(task_id.clone()),
            agent_id: None,
            device: "test-mac".parse().unwrap(),
            kind,
            origin: board_proto::RunOrigin::Managed,
            runner: "acp".to_owned(),
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            title: Some(format!("{rid} test")),
            worktree_branch: None,
            cwd: None,
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            conflict_locks: vec![],
            outcome: None,
            reason: None,
            lease_expires_at: Some(at + TimeDelta::minutes(3)),
            started_at: None,
            ended_at: None,
            created_at: at,
            updated_at: at,
        },
        board: board_slug.clone(),
        task_id: Some(task_id.clone()),
        tasks: vec![task_id.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: None,
    };

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        orca_setup: Some(crate::config::OrcaSetupConfig {
            allowed_repos: std::collections::BTreeSet::from([repo_key.clone()]),
            scripts: BTreeMap::new(),
        }),
        ..Config::default()
    };
    cfg.projects.insert(repo_key.clone(), repo.clone());
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_interactive_host(None);
    daemon =
        daemon.with_interactive_host(Some(Arc::new(crate::interactive_host::t3::T3Host::new(
            Arc::new(T3Cli::locate(Some(Path::new("/nonexistent/t3-missing")))),
        ))));
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);

    let mut merge_deferred = BTreeMap::new();

    // 1. RunKind::Review MUST skip `run_orca_setup` even though `repo_key` is opted in.
    let review_run: RunId = "run-review-orca-skip".parse().unwrap();
    set_task_status("review");
    stub_run_patch(&review_run, "review", t0);
    daemon
        .execute_claimed_run(
            make_claimed(&review_run, RunKind::Review, t0),
            t0,
            &mut merge_deferred,
        )
        .await;
    let review_spawn = fake_acp.spawns().pop().expect("review run spawned");
    assert!(
        !review_spawn.workdir.join(".trusted-setup").exists(),
        "RunKind::Review must skip orca.yaml setup"
    );
    assert!(!pwn_yaml.exists());
    assert!(!pwn_script.exists());

    // 2. RunKind::Worker on the opted-in repo runs ONLY the trusted main checkout's `orca.yaml`
    //    and `scripts/init_worktree.sh`, even when resuming the untrusted branch whose worktree
    //    contains tampered `orca.yaml` and `scripts/init_worktree.sh`.
    let worker_run: RunId = "run-worker-orca-trusted".parse().unwrap();
    set_task_status("open");
    stub_run_patch(&worker_run, "worker", t1);
    daemon
        .execute_claimed_run(
            make_claimed(&worker_run, RunKind::Worker, t1),
            t1,
            &mut merge_deferred,
        )
        .await;
    let worker_spawn = fake_acp.spawns().pop().expect("worker run spawned");
    assert_eq!(
        std::fs::read_to_string(worker_spawn.workdir.join(".trusted-setup")).unwrap(),
        "trusted-ok\n"
    );
    assert!(!pwn_yaml.exists());
    assert!(!pwn_script.exists());

    let events = std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
    assert!(
        events.contains("\"action\":\"orca_setup_skipped\"")
            && events.contains("\"reason\":\"review_worktree\"")
            && events.contains("\"action\":\"orca_setup_succeeded\"")
            && events.contains("\"source\":\"trusted_main_checkout\""),
        "expected both review skip and trusted worker success Trail Rule events, got: {events}"
    );
}

#[tokio::test]
async fn managed_run_persists_secondary_repo_and_t3_cleanup_avoids_primary_baseline_poisoning() {
    use crate::runner::{FakeRunner, RunnerState, RunnerStatus};

    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;

    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} in {} failed: {}",
            cwd.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let init_repo = |name: &str| {
        let origin = dir.path().join(format!("origin-{name}.git"));
        let repo = dir.path().join(format!("checkout-{name}"));
        std::fs::create_dir_all(&origin).unwrap();
        run_git(&origin, &["init", "--bare", "--initial-branch=main"]);
        run_git(
            dir.path(),
            &["clone", origin.to_str().unwrap(), repo.to_str().unwrap()],
        );
        std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
        std::fs::write(repo.join("src.txt"), format!("{name}-v0\n")).unwrap();
        run_git(&repo, &["add", ".gitignore", "src.txt"]);
        run_git(&repo, &["commit", "-m", "init"]);
        run_git(&repo, &["push", "-u", "origin", "main"]);
        repo
    };

    let repo_a = init_repo("primary-a");
    let repo_b = init_repo("secondary-b");

    let t0: Timestamp = "2026-12-30T02:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(1);
    let t2 = t0 + TimeDelta::minutes(2);
    let t3 = t0 + TimeDelta::minutes(3);
    let t4 = t0 + TimeDelta::minutes(4);
    let t5 = t0 + TimeDelta::minutes(5);

    let board_slug: BoardSlug = "multi".parse().unwrap();
    let repo_key_a = "github.com/org/primary-a".to_owned();
    let repo_key_b = "github.com/org/secondary-b".to_owned();
    let slug_a = crate::worktree::repo_slug(Some(&repo_key_a), &repo_a);
    let slug_b = crate::worktree::repo_slug(Some(&repo_key_b), &repo_b);
    assert_ne!(slug_a, slug_b);

    let board_json = serde_json::json!({
        "slug": board_slug,
        "title": "Multi Repo Board",
        "goal": "",
        "repos": [repo_key_a, repo_key_b],
        "status": "active",
        "autopilot": true,
        "coordinator": null,
        "home_devices": ["test-mac"],
        "counts": {
            "open": 1,
            "doing": 0,
            "blocked": 0,
            "review": 1,
            "done": 0,
            "dropped": 0,
            "ready": 1,
            "ready_auto": 1,
        },
        "open_asks": 0,
        "created_at": t0.to_rfc3339(),
        "updated_at": t0.to_rfc3339(),
    });
    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (StatusCode::OK, board_json),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), "/v1/agents".to_owned()),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": "dispatch:test-mac",
                "handle": "dispatch:test-mac",
                "runtime": "claude",
                "device": "test-mac",
                "role": "coordinator",
                "title": "dispatcher on test-mac",
                "repo": null,
                "branch": null,
                "cwd": null,
                "native_ids": {},
                "forked_from": null,
                "state": "running",
                "paused_until": null,
                "boards": [board_slug],
                "last_seen": t0.to_rfc3339(),
                "created_at": t0.to_rfc3339(),
            }),
        ),
    );

    let stub_task =
        |tid: &TaskId, status: &str, owner: Option<&str>, history: serde_json::Value| {
            srv.responses.lock().unwrap().insert(
                ("GET".to_owned(), format!("/v1/tasks/{tid}")),
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "task": {
                            "id": tid,
                            "board": board_slug,
                            "parent": null,
                            "title": "Generic task without repo hint",
                            "body": "Fix bug without naming either repository.",
                            "acceptance": "Tests pass",
                            "priority": "p2",
                            "status": status,
                            "blocked_reason": null,
                            "owner": owner,
                            "owner_stale": false,
                            "blockers": [],
                            "ready": status == "open",
                            "auto": true,
                            "repo": null,
                            "version": 1,
                            "created_by": "t3:user",
                            "created_at": t0.to_rfc3339(),
                            "updated_at": t0.to_rfc3339(),
                        },
                        "notes": [],
                        "evidence": [],
                        "blocks": [],
                        "children": [],
                        "history": history,
                    }),
                ),
            );
        };

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key_a.clone(), repo_a.clone());
    cfg.projects.insert(repo_key_b.clone(), repo_b.clone());

    let fake_acp = Arc::new(FakeRunner::new("acp"));
    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_interactive_host(None);
    daemon.runners = RunnerRegistry::new().with_runner(Arc::clone(&fake_acp) as Arc<dyn Runner>);
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    // 1. Pull-dispatch spawn persists `repo` and `project` on `ManagedRun` when server
    //    `claimed.repo` resolves the secondary repo (even with `task.repo == None` and no leases).
    let spawn_task: TaskId = "multi-10".parse().unwrap();
    let spawn_run: RunId = "run-spawn-secondary".parse().unwrap();
    stub_task(&spawn_task, "open", None, serde_json::json!([]));
    srv.responses.lock().unwrap().insert(
        ("PATCH".to_owned(), format!("/v1/runs/{spawn_run}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": spawn_run,
                "board": board_slug,
                "task_id": spawn_task,
                "device": "test-mac",
                "kind": "worker",
                "origin": "managed",
                "runner": "acp",
                "state": "running",
                "cost_units": 2,
                "lease_expires_at": (t0 + TimeDelta::minutes(3)).to_rfc3339(),
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );
    srv.responses.lock().unwrap().insert(
        ("POST".to_owned(), format!("/v1/tasks/{spawn_task}/notes")),
        (
            StatusCode::OK,
            serde_json::json!({
                "id": 1,
                "task": spawn_task,
                "agent": "dispatch:test-mac",
                "kind": "note",
                "text": "started",
                "at": t0.to_rfc3339(),
            }),
        ),
    );
    fake_acp.set_status(
        "acp-1",
        RunnerStatus {
            state: RunnerState::Running,
            runnable: true,
            busy: true,
            runtime: Some(Runtime::Antigravity),
            workdir: None,
            runs: Some(1),
            reason: None,
        },
    );
    let claimed = board_proto::ClaimedRun {
        run: board_proto::Run {
            id: spawn_run.clone(),
            board: Some(board_slug.clone()),
            task_id: Some(spawn_task.clone()),
            kind: RunKind::Worker,
            origin: board_proto::RunOrigin::Managed,
            device: "test-mac".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: None,
            state: RunState::Leased,
            cost_units: 2,
            policy_version: None,
            worktree_branch: None,
            cwd: None,
            title: Some("worker multi-10".to_owned()),
            attach_hint: None,
            transcript_uri: None,
            transcript_sha256: None,
            reason: None,
            conflict_locks: vec![],
            lease_expires_at: Some(t0 + TimeDelta::minutes(3)),
            created_at: t0,
            started_at: Some(t0),
            ended_at: None,
            updated_at: t0,
            outcome: None,
        },
        board: board_slug.clone(),
        task_id: Some(spawn_task.clone()),
        tasks: vec![spawn_task.clone()],
        score: 1.0,
        score_breakdown: board_proto::ScoreBreakdown::default(),
        conflict_keys: vec![],
        housekeeping_action: None,
        repo: Some(repo_key_b.clone()),
    };
    let mut merge_deferred = BTreeMap::new();
    daemon
        .execute_claimed_run(claimed, t0, &mut merge_deferred)
        .await;
    let persisted = daemon
        .state
        .managed_runs
        .remove(&spawn_run)
        .expect("spawned managed run persisted");
    assert_eq!(persisted.repo.as_deref(), Some(repo_key_b.as_str()));
    assert!(
        persisted
            .project
            .as_deref()
            .is_some_and(|p| crate::worktree::same_path_paths(p, &repo_b)),
        "spawned ManagedRun must persist secondary project root, got {:?}",
        persisted.project
    );
    // Additive serde check: round-trip with fields set, and deserialize legacy JSON without them.
    let round_trip: ManagedRun =
        serde_json::from_str(&serde_json::to_string(&persisted).unwrap()).unwrap();
    assert_eq!(round_trip.repo.as_deref(), Some(repo_key_b.as_str()));
    assert_eq!(round_trip.project, persisted.project);
    let mut legacy_json = serde_json::to_value(&persisted).unwrap();
    legacy_json.as_object_mut().unwrap().remove("repo");
    legacy_json.as_object_mut().unwrap().remove("project");
    let legacy_decoded: ManagedRun = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(legacy_decoded.repo, None);
    assert_eq!(legacy_decoded.project, None);
    if let Some(wt_id) = persisted.worktree_id.as_deref() {
        daemon.cleanup_worktree(wt_id, t0).await;
    }

    // Create a clean T3 worktree for secondary repo B + target/ in both worktree and shared root.
    let t3_wt_b = dir.path().join("t3-wt-secondary-b");
    run_git(
        &repo_b,
        &[
            "worktree",
            "add",
            "-b",
            "task/multi-20",
            t3_wt_b.to_str().unwrap(),
            "origin/main",
        ],
    );
    std::fs::create_dir_all(t3_wt_b.join("target/debug/deps")).unwrap();
    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"secondary-persisted-v1",
    )
    .unwrap();
    std::fs::create_dir_all(repo_b.join("target/debug/deps")).unwrap();
    std::fs::write(
        repo_b.join("target/debug/deps/libshared_b.rlib"),
        b"shared-secondary-must-not-refresh",
    )
    .unwrap();

    let make_t3_run = |rid: &str,
                       kind: RunKind,
                       tid: &TaskId,
                       wt: &Path,
                       branch: Option<&str>,
                       repo: Option<String>,
                       project: Option<PathBuf>| ManagedRun {
        run_id: rid.parse().unwrap(),
        board: board_slug.clone(),
        kind,
        task_id: Some(tid.clone()),
        tasks: vec![tid.clone()],
        runner: "t3".to_owned(),
        native_id: Some(format!("thread-{rid}")),
        agent_id: Some("t3:worker".parse().unwrap()),
        repo,
        project,
        worktree_id: None,
        worktree_path: Some(wt.to_path_buf()),
        branch: branch.map(ToOwned::to_owned),
        cost_units: 2,
        title: format!("{rid} test"),
        started_at: t0,
        last_renewed_at: None,
        lease_expires_at: None,
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };

    // 2. Clean T3 Worker + Review completion with persisted `run.repo`/`run.project`
    //    (task.repo is None, no lease history, boards cache cleared):
    //    must refresh secondary repo B's `_baseline` and NEVER pollute primary repo A.
    let task_persisted: TaskId = "multi-20".parse().unwrap();
    stub_task(
        &task_persisted,
        "review",
        Some("t3:worker"),
        serde_json::json!([]),
    );
    daemon.boards.clear();
    let worker_persisted = make_t3_run(
        "run-t3-sec-worker-persisted",
        RunKind::Worker,
        &task_persisted,
        &t3_wt_b,
        Some("task/multi-20"),
        Some(repo_key_b.clone()),
        Some(repo_b.clone()),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &worker_persisted,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t1,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"secondary-persisted-v1",
        "persisted run.repo/project must refresh secondary repo B _baseline"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "secondary repo B worker must NEVER poison primary repo A _baseline"
    );

    // Shared checkout of repo B must be filtered against persisted `run.project` (repo_b),
    // not compared against primary repo A.
    let shared_persisted = make_t3_run(
        "run-t3-sec-shared-persisted",
        RunKind::Worker,
        &task_persisted,
        &repo_b,
        Some("task/multi-20"),
        Some(repo_key_b.clone()),
        Some(repo_b.clone()),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &shared_persisted,
            Some(&repo_b),
            Some(RunState::Succeeded),
            t2,
        )
        .await;
    assert!(
        !daemon
            .worktrees
            .baseline_build_cache_slot(&slug_b)
            .join("target/debug/deps/libshared_b.rlib")
            .exists(),
        "shared repo B checkout must be filtered out using persisted run.project"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "shared repo B checkout must NEVER poison primary repo A _baseline"
    );

    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"secondary-review-persisted-v2",
    )
    .unwrap();
    let review_persisted = make_t3_run(
        "run-t3-sec-review-persisted",
        RunKind::Review,
        &task_persisted,
        &t3_wt_b,
        None,
        Some(repo_key_b.clone()),
        Some(repo_b.clone()),
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &review_persisted,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t3,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"secondary-review-persisted-v2",
        "persisted run.repo/project on T3 review must refresh secondary repo B _baseline"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "secondary repo B review must NEVER poison primary repo A _baseline"
    );

    // 3. Pre-existing `ManagedRun` without persisted `repo`/`project` falls back to
    //    `lease_repos_from_history(&detail.history)` for both Worker and Review.
    let task_leased: TaskId = "multi-21".parse().unwrap();
    let lease_history = serde_json::json!([
        {
            "seq": 1,
            "at": t0.to_rfc3339(),
            "board": board_slug,
            "actor": "t3:worker",
            "type": "lease_created",
            "task": task_leased,
            "payload": {
                "repo": repo_key_b,
                "ids": [42],
                "paths": ["src/lib.rs"],
            },
        }
    ]);
    stub_task(&task_leased, "review", Some("t3:worker"), lease_history);
    daemon.boards.clear();

    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"secondary-lease-worker-v3",
    )
    .unwrap();
    let worker_legacy = make_t3_run(
        "run-t3-sec-worker-legacy",
        RunKind::Worker,
        &task_leased,
        &t3_wt_b,
        Some("task/multi-20"),
        None,
        None,
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &worker_legacy,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t4,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"secondary-lease-worker-v3",
        "legacy ManagedRun without repo/project must use lease_repos_from_history for Worker"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "lease fallback Worker must NEVER poison primary repo A _baseline"
    );

    std::fs::write(
        t3_wt_b.join("target/debug/deps/libb.rlib"),
        b"secondary-lease-review-v4",
    )
    .unwrap();
    let review_legacy = make_t3_run(
        "run-t3-sec-review-legacy",
        RunKind::Review,
        &task_leased,
        &t3_wt_b,
        None,
        None,
        None,
    );
    daemon
        .finalize_ended_managed_run_worktree(
            &review_legacy,
            Some(&t3_wt_b),
            Some(RunState::Succeeded),
            t5,
        )
        .await;
    assert_eq!(
        std::fs::read(
            daemon
                .worktrees
                .baseline_build_cache_slot(&slug_b)
                .join("target/debug/deps/libb.rlib")
        )
        .unwrap(),
        b"secondary-lease-review-v4",
        "legacy ManagedRun without repo/project must use lease_repos_from_history for Review"
    );
    assert!(
        daemon
            .worktrees
            .baseline_build_cache_candidate(&slug_a)
            .is_none(),
        "lease fallback Review must NEVER poison primary repo A _baseline"
    );
}

#[tokio::test]
async fn managed_empty_worker_cleanup_resolves_secondary_repo_project_and_custom_base_branch() {
    let dir = tempfile::tempdir().unwrap();
    let home = Home::at(dir.path().join("home"));
    let srv = UsageStubServer::start().await;

    let run_git = |cwd: &Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} in {} failed: {}",
            cwd.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    };

    // Local-only checkouts (no `origin` remote) so `count_unpushed_worker_commits` evaluates
    // the resolved `base` branch directly. In `repo_b`, `develop` sits 1 commit ahead of
    // `main`: an empty worker branch at `develop` is only recognized as empty (0 unpushed
    // commits) when cleanup resolves `repo_b` AND its custom base branch `develop`.
    let repo_a = dir.path().join("checkout-primary-a");
    std::fs::create_dir_all(&repo_a).unwrap();
    run_git(&repo_a, &["init", "--initial-branch=main"]);
    std::fs::write(repo_a.join("a.txt"), "a-v0\n").unwrap();
    run_git(&repo_a, &["add", "a.txt"]);
    run_git(&repo_a, &["commit", "-m", "init a"]);

    let repo_b = dir.path().join("checkout-secondary-b");
    std::fs::create_dir_all(&repo_b).unwrap();
    run_git(&repo_b, &["init", "--initial-branch=main"]);
    std::fs::write(repo_b.join("b.txt"), "b-main-v0\n").unwrap();
    run_git(&repo_b, &["add", "b.txt"]);
    run_git(&repo_b, &["commit", "-m", "init b main"]);
    run_git(&repo_b, &["checkout", "-b", "develop"]);
    std::fs::write(repo_b.join("b.txt"), "b-develop-v1\n").unwrap();
    run_git(&repo_b, &["add", "b.txt"]);
    run_git(&repo_b, &["commit", "-m", "develop head ahead of main"]);
    run_git(&repo_b, &["checkout", "main"]);

    let t0: Timestamp = "2026-12-30T03:00:00Z".parse().unwrap();
    let t1 = t0 + TimeDelta::minutes(1);
    let t2 = t0 + TimeDelta::minutes(2);
    let t3 = t0 + TimeDelta::minutes(3);

    let board_slug: BoardSlug = "multi".parse().unwrap();
    let repo_key_a = "github.com/org/primary-a".to_owned();
    let repo_key_b = "github.com/org/secondary-b".to_owned();

    srv.responses.lock().unwrap().insert(
        ("GET".to_owned(), format!("/v1/boards/{board_slug}")),
        (
            StatusCode::OK,
            serde_json::json!({
                "slug": board_slug,
                "title": "Multi Repo Board",
                "goal": "",
                "repos": [repo_key_a, repo_key_b],
                "status": "active",
                "autopilot": true,
                "coordinator": null,
                "home_devices": ["test-mac"],
                "counts": {
                    "open": 3,
                    "doing": 0,
                    "blocked": 0,
                    "review": 0,
                    "done": 0,
                    "dropped": 0,
                    "ready": 3,
                    "ready_auto": 3,
                },
                "open_asks": 0,
                "created_at": t0.to_rfc3339(),
                "updated_at": t0.to_rfc3339(),
            }),
        ),
    );

    let stub_open_task = |tid: &TaskId, history: serde_json::Value| {
        srv.responses.lock().unwrap().insert(
            ("GET".to_owned(), format!("/v1/tasks/{tid}")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "task": {
                        "id": tid,
                        "board": board_slug,
                        "parent": null,
                        "title": "Generic empty worker task",
                        "body": "No repo name mentioned here.",
                        "acceptance": "Tests pass",
                        "priority": "p2",
                        "status": "open",
                        "blocked_reason": null,
                        "owner": null,
                        "owner_stale": false,
                        "blockers": [],
                        "ready": true,
                        "auto": true,
                        "repo": null,
                        "version": 1,
                        "created_by": "t3:user",
                        "created_at": t0.to_rfc3339(),
                        "updated_at": t0.to_rfc3339(),
                    },
                    "notes": [],
                    "evidence": [],
                    "blocks": [],
                    "children": [],
                    "history": history,
                }),
            ),
        );
        srv.responses.lock().unwrap().insert(
            ("POST".to_owned(), format!("/v1/tasks/{tid}/notes")),
            (
                StatusCode::OK,
                serde_json::json!({
                    "id": 1,
                    "task": tid,
                    "agent": "dispatch:test-mac",
                    "kind": "note",
                    "text": "cleaned up",
                    "at": t0.to_rfc3339(),
                }),
            ),
        );
    };

    let mut cfg = Config {
        dispatch_mode: DispatchMode::Pull,
        ..Config::default()
    };
    cfg.projects.insert(repo_key_a.clone(), repo_a.clone());
    cfg.projects.insert(repo_key_b.clone(), repo_b.clone());
    cfg.project_base_branches
        .insert(repo_key_a.clone(), "main".to_owned());
    cfg.project_base_branches
        .insert(repo_key_b.clone(), "develop".to_owned());

    let mut daemon = srv
        .make_daemon(&home, cfg, UsageSource::Server)
        .with_clock(Arc::new(move || t0))
        .with_interactive_host(None);
    daemon.worktrees = daemon.worktrees.clone().with_test_copy_fallback();

    let branch_exists = |repo: &Path, branch: &str| {
        std::process::Command::new("git")
            .args([
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("refs/heads/{branch}"),
            ])
            .current_dir(repo)
            .output()
            .unwrap()
            .status
            .success()
    };

    // 1. Empty worker without `worktree_id` and with persisted `run.repo`/`run.project`
    //    (task.repo is None, no leases, boards uncached): resolves `repo_b` + `develop` and
    //    removes both worktree and local branch.
    let task_1: TaskId = "multi-31".parse().unwrap();
    let branch_1 = "task/multi-31";
    let wt_1 = dir.path().join("wt-empty-1");
    run_git(
        &repo_b,
        &[
            "worktree",
            "add",
            "-b",
            branch_1,
            wt_1.to_str().unwrap(),
            "develop",
        ],
    );
    stub_open_task(&task_1, serde_json::json!([]));
    daemon.boards.clear();
    let run_1 = ManagedRun {
        run_id: "run-empty-persisted".parse().unwrap(),
        board: board_slug.clone(),
        kind: RunKind::Worker,
        task_id: Some(task_1.clone()),
        tasks: vec![task_1.clone()],
        runner: "t3".to_owned(),
        native_id: Some("thread-empty-1".to_owned()),
        agent_id: Some("t3:empty-1".parse().unwrap()),
        repo: Some(repo_key_b.clone()),
        project: Some(repo_b.clone()),
        worktree_id: None,
        worktree_path: Some(wt_1.clone()),
        branch: Some(branch_1.to_owned()),
        cost_units: 2,
        title: "empty worker persisted".to_owned(),
        started_at: t0,
        last_renewed_at: None,
        lease_expires_at: None,
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .finalize_ended_managed_run_worktree(&run_1, Some(&wt_1), Some(RunState::Succeeded), t1)
        .await;
    assert!(
        !wt_1.exists(),
        "empty worker worktree in secondary repo B must be removed using persisted run.project/base"
    );
    assert!(
        !branch_exists(&repo_b, branch_1),
        "empty worker branch at secondary repo B's custom develop base must be deleted"
    );

    // 2. Legacy `ManagedRun` (`run.repo == None`, `run.project == None`, `worktree_id == None`)
    //    with a secondary-repo lease in `detail.history` (and uncached `daemon.boards`):
    //    resolves `repo_b` + `develop` via `lease_repos_from_history` and cleans up cleanly.
    let task_2: TaskId = "multi-32".parse().unwrap();
    let branch_2 = "task/multi-32";
    let wt_2 = dir.path().join("wt-empty-2");
    run_git(
        &repo_b,
        &[
            "worktree",
            "add",
            "-b",
            branch_2,
            wt_2.to_str().unwrap(),
            "develop",
        ],
    );
    let lease_history_2 = serde_json::json!([
        {
            "seq": 2,
            "at": t0.to_rfc3339(),
            "board": board_slug,
            "actor": "t3:empty-2",
            "type": "lease_created",
            "task": task_2,
            "payload": {
                "repo": repo_key_b,
                "ids": [77],
                "paths": ["src/main.rs"],
            },
        }
    ]);
    stub_open_task(&task_2, lease_history_2);
    daemon.boards.clear();
    let run_2 = ManagedRun {
        run_id: "run-empty-lease-fallback".parse().unwrap(),
        board: board_slug.clone(),
        kind: RunKind::Worker,
        task_id: Some(task_2.clone()),
        tasks: vec![task_2.clone()],
        runner: "t3".to_owned(),
        native_id: Some("thread-empty-2".to_owned()),
        agent_id: Some("t3:empty-2".parse().unwrap()),
        repo: None,
        project: None,
        worktree_id: None,
        worktree_path: Some(wt_2.clone()),
        branch: Some(branch_2.to_owned()),
        cost_units: 2,
        title: "empty worker lease fallback".to_owned(),
        started_at: t0,
        last_renewed_at: None,
        lease_expires_at: None,
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .finalize_ended_managed_run_worktree(&run_2, Some(&wt_2), Some(RunState::Succeeded), t2)
        .await;
    assert!(
        !wt_2.exists(),
        "empty worker worktree must be removed via lease_repos_from_history fallback"
    );
    assert!(
        !branch_exists(&repo_b, branch_2),
        "empty worker branch must be deleted against secondary repo B's custom develop base via lease fallback"
    );

    // 3. `worktree_id` is `Some(...)` on secondary repo B: verify `base_branch_for_empty_worker`
    //    resolves secondary repo B's custom `develop` base both with persisted `run.repo` and
    //    via `lease_repos` fallback (with uncached `daemon.boards`), never primary repo A's `main`.
    let task_3: TaskId = "multi-33".parse().unwrap();
    let branch_3 = "task/multi-33";
    let lease_history_3 = serde_json::json!([
        {
            "seq": 3,
            "at": t0.to_rfc3339(),
            "board": board_slug,
            "actor": "acp:empty-3",
            "type": "lease_created",
            "task": task_3,
            "payload": {
                "repo": repo_key_b,
                "ids": [88],
                "paths": ["Cargo.toml"],
            },
        }
    ]);
    stub_open_task(&task_3, lease_history_3);
    let detail_3 = daemon.client().task(&task_3).await.unwrap();
    let lease_repos_3 = board_proto::lease_repos_from_history(&detail_3.history);
    daemon.boards.clear();
    assert_eq!(
        daemon
            .base_branch_for_empty_worker(&board_slug, Some(&repo_key_b), &detail_3.task, &[])
            .await
            .as_deref(),
        Some("develop"),
        "persisted run.repo must resolve secondary repo custom base_branch"
    );
    assert_eq!(
        daemon
            .base_branch_for_empty_worker(&board_slug, None, &detail_3.task, &lease_repos_3)
            .await
            .as_deref(),
        Some("develop"),
        "lease_repos fallback must resolve secondary repo custom base_branch even when boards are uncached"
    );
    let wt_rec_3 = daemon
        .worktrees
        .create(
            &repo_b,
            Some(&repo_key_b),
            "run-empty-managed-wt",
            &crate::t3::NewWorktree {
                base: "develop".to_owned(),
                branch: branch_3.to_owned(),
            },
            crate::worktree::WorktreePurpose::Worker,
            t0,
        )
        .await
        .unwrap();
    let run_3 = ManagedRun {
        run_id: "run-empty-managed-wt".parse().unwrap(),
        board: board_slug.clone(),
        kind: RunKind::Worker,
        task_id: Some(task_3.clone()),
        tasks: vec![task_3.clone()],
        runner: "acp".to_owned(),
        native_id: Some("acp-empty-3".to_owned()),
        agent_id: Some("antigravity:empty-3".parse().unwrap()),
        repo: Some(repo_key_b.clone()),
        project: Some(repo_b.clone()),
        worktree_id: Some(wt_rec_3.id.clone()),
        worktree_path: Some(wt_rec_3.path.clone()),
        branch: Some(branch_3.to_owned()),
        cost_units: 2,
        title: "empty worker managed wt".to_owned(),
        started_at: t0,
        last_renewed_at: None,
        lease_expires_at: None,
        noted: false,
        waiting_external: false,
        last_event_seq: 0,
    };
    daemon
        .finalize_ended_managed_run_worktree(
            &run_3,
            Some(&wt_rec_3.path),
            Some(RunState::Failed),
            t3,
        )
        .await;
    assert!(
        !wt_rec_3.path.exists(),
        "managed worktree on secondary repo B must be removed on empty worker cleanup"
    );
    assert!(
        !branch_exists(&repo_b, branch_3),
        "managed empty worker branch on secondary repo B must be deleted"
    );
}
